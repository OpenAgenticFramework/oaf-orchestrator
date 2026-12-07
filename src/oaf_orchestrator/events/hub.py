# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The reader side of ADR 0015: one ``LISTEN`` connection per process and a hub per run.

**One listener per process (rule 6).** ``EventHubs`` holds exactly one direct psycopg connection
that ``LISTEN``s on the coalescer's channel, whatever the number of runs or subscribers. It is
started by the first subscription (or the public listener's start-up) and closed with the listener.

**A hub per (tenant, run).** A hub reads ``seq > cursor`` from the table **once** per wake-up and
fans what it read out in memory to every subscriber. It is woken by a pointer for its run, by a
reconnect of the listener (catch-up, rule 6), by a backstop timer every 2 s always, and -- while
the listener is down -- every 0.25 s. It never moves its cursor on a pointer, only on rows read,
so a lost or early ``NOTIFY`` costs latency, never an event.

**Losing the listener loses nothing.** A ``NOTIFY`` sent while the listener is down is gone; the
events it pointed at are not. On every reconnect every hub reads from its last seen seq again, and
in between the hubs poll. A silently dead connection (no reset) is found by a probe every 0.5 s with
a 1 s timeout.

**The tenant wall applies to every read.** A hub is keyed by the subscriber's tenant, and it reads
with a subscriber's **own** credential through ``scoped_transaction``: row-level security admits
only that tenant's rows. Every event is checked against each subscriber's tenant and run once more
before it is queued. The ``NOTIFY`` payload names a run UUID and a seq, never a tenant or data. A
subscriber whose credential the database refuses is ended, and the read is retried with another.

**Every subscriber is re-checked on its own credential.** A hub reads a page with one subscriber's
credential and hands it to all of them, so that one read cannot vouch for the others. Before a
subscriber is handed a row, and at least every ``recheck_s`` (3 s, the platform's revocation
freshness bound) while it is open, its own credential is checked: live by M01, known to the
database, and allowed to read this run (the run is behind its wall, and a ``run`` credential may
read only its own run). One that fails is ended with ``credential``, as a refused read is, and is
handed nothing more. A check that could not be made counts as a failure: the stream ends and the
client resumes, rather than a revoked credential being served on a guess.

**A slow subscriber is dropped, not buffered without bound.** Its queue holds ``queue_max`` events;
past that the stream ends and the client resumes from the table with ``Last-Event-ID``. A hub with
no subscribers is evicted at once.
"""

import asyncio
import contextvars
import logging
import time
from dataclasses import dataclass, field
from typing import Any

import psycopg
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m09_orchestrator import EventBatch
from oaf_kernel.db import scoped_transaction
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import to_uuid
from oaf_kernel.run_events import EventCursor, RunEvent
from oaf_kernel.streams import CredentialLiveness
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.events.coalescer import CHANNEL, conninfo_of, parse_payload
from oaf_orchestrator.events.store import current_epoch, read_events, run_visible

logger = logging.getLogger("oaf_orchestrator.events.hub")

__all__ = ["LISTENER_APPLICATION", "EventHubs", "StreamEnded", "Subscription"]

#: The default ``application_name`` of the listener connection: what an operator (and the gate)
#: counts. One process has one listener, so one process's connections carry one of these.
LISTENER_APPLICATION = "oaf-orchestrator-listener"
#: Rows per hub read.
PAGE = 500
#: The longest a subscriber is served on a credential check (the revocation freshness bound).
RECHECK_S = 3.0
#: The longest one subscriber's check may take, well inside the bound; past it the check fails.
CHECK_TIMEOUT_S = 1.0


class StreamEnded(Exception):
    """The hub ended this subscription: ``reset`` (epoch change), ``slow`` (queue full),
    ``credential`` (refused by the database) or ``closed`` (the listener is shutting down)."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(eq=False)
class Subscription:
    """One open stream's place in a hub."""

    ctx: TenantContext
    run_id: str
    #: The seq the client resumed after; where a new hub starts reading.
    position: int
    queue: "asyncio.Queue[RunEvent]"
    #: The highest seq queued, so a read that overlaps the last one queues nothing twice.
    queued: int = 0
    ended: str | None = None
    #: When its own credential last passed the check; never, until the hub first checks it.
    checked_at: float = float("-inf")
    _woken: asyncio.Event = field(default_factory=asyncio.Event)

    def deliver(self, event: RunEvent) -> None:
        if self.ended is not None or event.seq <= self.queued:
            return
        try:
            self.queue.put_nowait(event)
        except asyncio.QueueFull:
            self.end("slow")
            return
        self.queued = event.seq
        self._woken.set()

    def end(self, reason: str) -> None:
        """Cut the subscription off. What it had queued is thrown away: a subscriber cut off for
        its credential must not drain rows it was handed before the cut."""
        if self.ended is None:
            self.ended = reason
            while not self.queue.empty():
                self.queue.get_nowait()
            self._woken.set()

    async def next(self, timeout: float) -> RunEvent | None:
        """The next event, ``None`` after ``timeout`` with nothing, or ``StreamEnded``. An ended
        subscription raises before anything else, whatever is left in its queue."""
        while True:
            if self.ended is not None:
                raise StreamEnded(self.ended)
            if not self.queue.empty():
                return self.queue.get_nowait()
            self._woken.clear()
            try:
                await asyncio.wait_for(self._woken.wait(), timeout)
            except TimeoutError:
                if self.queue.empty() and self.ended is None:
                    return None


class _Hub:
    """The fan-out for one (tenant, run)."""

    def __init__(self, hubs: "EventHubs", tenant_id: str, run_id: str) -> None:
        self.hubs = hubs
        self.tenant_id = tenant_id
        self.run_id = run_id
        self.run_hex = to_uuid(run_id, "run").hex
        self.subscribers: list[Subscription] = []
        self.cursor: int | None = None
        self.epoch: int | None = None
        self.wake = asyncio.Event()
        self.task: asyncio.Task[None] | None = None
        #: Pages read from the table, as ``connects`` counts the listener's connections. What a
        #: hub delivers it has read, so this says whether a wake-up was served at all -- a
        #: question no arrival time answers, since a hub that read nothing and a hub that read
        #: and found nothing look the same from a stream.
        self.reads = 0

    def start(self) -> None:
        # A context of its own: a hub outlives the request that created it and must not carry
        # that request's bound credential or published connection.
        self.task = asyncio.get_running_loop().create_task(
            self._run(), context=contextvars.Context()
        )

    async def _run(self) -> None:
        last_read = time.monotonic()
        while self.subscribers:
            interval = self.hubs.backstop_s if self.hubs.listening else self.hubs.down_poll_s
            due = max(0.0, interval - (time.monotonic() - last_read))
            # Woken at least twice per re-check interval, so an idle stream of a revoked
            # credential is ended within the bound too, not only at its next row. A wake-up
            # for the check alone reads nothing: the backstop keeps its own cadence.
            woken = True
            try:
                await asyncio.wait_for(self.wake.wait(), min(due, self.hubs.recheck_s / 2))
            except TimeoutError:
                woken = False
            self.wake.clear()
            try:
                await self._recheck()
                if woken or time.monotonic() - last_read >= interval:
                    last_read = time.monotonic()
                    await self._read()
            except Exception as exc:  # noqa: BLE001 -- the database may be away; read again
                logger.warning("hub read failed: %s", type(exc).__name__)

    async def _read(self) -> None:
        while self.subscribers:
            start = (
                self.cursor
                if self.cursor is not None
                else min(s.position for s in self.subscribers)
            )
            batch = await self._read_as_someone(start)
            if batch is None:
                return
            self.reads += 1
            if batch.reset:
                # The stream was rebuilt under another epoch (rule 8): every subscriber is told,
                # and the hub forgets its position.
                for sub in list(self.subscribers):
                    sub.end("reset")
                self.cursor, self.epoch = None, None
                return
            # Nobody is handed a row on a check older than the bound -- the reader included.
            await self._recheck()
            for event in batch.items:
                for sub in self.subscribers:
                    if (
                        sub.ended is None
                        and event.tenant_id == sub.ctx.tenant_id
                        and event.run_id == sub.run_id
                    ):
                        sub.deliver(event)
                self.cursor = event.seq
            self._drop_ended()
            if len(batch.items) < PAGE:
                return

    async def _recheck(self) -> None:
        """Check every subscriber whose last check is older than the bound, all at once and each
        within ``check_timeout_s``; end those that fail. A check that times out has failed: one
        stalled check must neither hold the others up nor keep its subscriber served."""
        now = time.monotonic()
        due = [
            sub
            for sub in self.subscribers
            if sub.ended is None and now - sub.checked_at >= self.hubs.recheck_s
        ]
        if due:
            passed = await asyncio.gather(*(self._check(sub) for sub in due))
            for sub, ok in zip(due, passed, strict=True):
                if ok:
                    sub.checked_at = now
                else:
                    sub.end("credential")
        self._drop_ended()

    async def _check(self, sub: Subscription) -> bool:
        try:
            return await asyncio.wait_for(self.hubs.may_read(sub), self.hubs.check_timeout_s)
        except TimeoutError:
            logger.warning("subscriber check timed out")
            return False

    async def _read_as_someone(self, start: int) -> EventBatch | None:
        """One page after ``start``, read with a current subscriber's own credential."""
        for sub in list(self.subscribers):
            if sub.ended is not None:
                continue
            try:
                async with scoped_transaction(self.hubs.engine, sub.ctx) as conn:
                    if self.epoch is None:
                        self.epoch = await current_epoch(conn)
                    return await read_events(
                        conn,
                        self.tenant_id,
                        self.run_id,
                        EventCursor(self.epoch, start),
                        PAGE,
                    )
            except ApiError as exc:
                if exc.status == 401:
                    # This credential is dead: end its stream and read as someone else.
                    sub.end("credential")
                    continue
                raise
        self._drop_ended()
        return None

    def _drop_ended(self) -> None:
        for sub in [s for s in self.subscribers if s.ended is not None]:
            self.hubs.unsubscribe(sub)


class EventHubs:
    """This process's ``LISTEN`` connection and its hubs."""

    def __init__(
        self,
        engine: AsyncEngine,
        *,
        liveness: CredentialLiveness | None = None,
        recheck_s: float = RECHECK_S,
        check_timeout_s: float = CHECK_TIMEOUT_S,
        conninfo: str | None = None,
        application_name: str = LISTENER_APPLICATION,
        backstop_s: float = 2.0,
        down_poll_s: float = 0.25,
        probe_s: float = 0.5,
        probe_timeout_s: float = 1.0,
        queue_max: int = 1000,
    ) -> None:
        self.engine = engine
        #: M01's liveness check; ``None`` leaves the database's own refusal of a revoked or
        #: expired credential as the only liveness check.
        self._liveness = liveness
        self.recheck_s = recheck_s
        self.check_timeout_s = check_timeout_s
        self._conninfo = conninfo or conninfo_of(engine)
        #: The ``application_name`` this instance's listener connects with. A process serves one
        #: set of hubs, so the default is what an operator and the gate count. An instance that
        #: shares a database with another's -- several test workers on one database -- takes a
        #: name of its own, so that counting or killing "the listener" reaches the connection it
        #: means and never a peer's.
        self.application_name = application_name
        self.backstop_s = backstop_s
        self.down_poll_s = down_poll_s
        self._probe_s = probe_s
        self._probe_timeout_s = probe_timeout_s
        self._queue_max = queue_max
        self._hubs: dict[tuple[str, str], _Hub] = {}
        self._by_run: dict[str, set[_Hub]] = {}
        self._listener: asyncio.Task[None] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._ready: asyncio.Event | None = None
        #: Whether the ``LISTEN`` connection is up now.
        self.listening = False
        #: Times the listener connected, and how long it was deaf before each reconnect.
        self.connects = 0
        self.deaf_s: list[float] = []

    # --- subscriptions ---------------------------------------------------------------------

    def subscribe(
        self, ctx: TenantContext, run_id: str, position: EventCursor | None
    ) -> Subscription:
        """Register for live events of ``run_id``; the caller reads its backlog **after** this
        (contract M9 section 3), and drops what it already sent."""
        self.start()
        sub = Subscription(
            ctx=ctx,
            run_id=run_id,
            position=0 if position is None else position.seq,
            queue=asyncio.Queue(maxsize=self._queue_max),
        )
        key = (ctx.tenant_id, run_id)
        hub = self._hubs.get(key)
        if hub is None:
            hub = _Hub(self, ctx.tenant_id, run_id)
            self._hubs[key] = hub
            self._by_run.setdefault(hub.run_hex, set()).add(hub)
            hub.subscribers.append(sub)
            hub.start()
        else:
            hub.subscribers.append(sub)
        hub.wake.set()
        return sub

    def unsubscribe(self, sub: Subscription) -> None:
        """Leave the hub; a hub left with no subscriber is evicted at once."""
        key = (sub.ctx.tenant_id, sub.run_id)
        hub = self._hubs.get(key)
        if hub is None:
            return
        if sub in hub.subscribers:
            hub.subscribers.remove(sub)
        if not hub.subscribers:
            del self._hubs[key]
            peers = self._by_run.get(hub.run_hex)
            if peers is not None:
                peers.discard(hub)
                if not peers:
                    del self._by_run[hub.run_hex]
            hub.wake.set()  # its loop sees no subscribers and ends

    async def read(
        self, ctx: TenantContext, run_id: str, after: EventCursor | None, limit: int
    ) -> EventBatch:
        """A stream's backlog page, read with that stream's own credential."""
        async with scoped_transaction(self.engine, ctx) as conn:
            return await read_events(conn, ctx.tenant_id, run_id, after, limit)

    async def may_read(self, sub: Subscription) -> bool:
        """Whether ``sub``'s own credential may still read its run: live by M01, accepted by the
        database, the run behind its wall, and its own run if it is a ``run`` credential."""
        ctx = sub.ctx
        if ctx.credential == "run" and ctx.actor.id != sub.run_id:
            return False
        try:
            if self._liveness is not None and not await self._liveness.is_credential_live(ctx):
                return False
            async with scoped_transaction(self.engine, ctx) as conn:
                return await run_visible(conn, sub.run_id)
        except ApiError as exc:
            if exc.status in (401, 403, 404):
                return False
            logger.warning("subscriber check failed: %s", exc.code)
            return False
        except Exception as exc:  # noqa: BLE001 -- could not look is not "allowed"
            logger.warning("subscriber check failed: %s", type(exc).__name__)
            return False

    @property
    def hub_count(self) -> int:
        return len(self._hubs)

    # --- the listener ----------------------------------------------------------------------

    def start(self) -> None:
        """Start the one listener of this instance, if it is not running on this loop."""
        loop = asyncio.get_running_loop()
        if self._listener is not None and not self._listener.done() and self._loop is loop:
            return
        self._loop = loop
        self._ready = asyncio.Event()
        self._listener = loop.create_task(self._listen(), context=contextvars.Context())

    async def wait_listening(self, timeout: float = 10.0) -> None:
        """Until the listener has connected once (tests and the gate)."""
        self.start()
        assert self._ready is not None
        await asyncio.wait_for(self._ready.wait(), timeout)

    def _wake_all(self) -> None:
        for hub in self._hubs.values():
            hub.wake.set()

    def _dispatch(self, payload: str) -> None:
        for run_hex, seq in parse_payload(payload).items():
            for hub in self._by_run.get(run_hex, ()):
                if hub.cursor is None or seq > hub.cursor:
                    hub.wake.set()

    async def _listen(self) -> None:
        down_since: float | None = time.monotonic()
        backoff = 0.05
        while True:
            conn: psycopg.AsyncConnection[Any] | None = None
            try:
                conn = await psycopg.AsyncConnection.connect(
                    self._conninfo, autocommit=True, application_name=self.application_name
                )
                await conn.execute(f"LISTEN {CHANNEL}")
                self.listening = True
                self.connects += 1
                if down_since is not None and self.connects > 1:
                    deaf = time.monotonic() - down_since
                    self.deaf_s.append(deaf)
                    logger.warning(
                        "listener connected (#%d); deaf for %d ms", self.connects, deaf * 1000
                    )
                down_since = None
                backoff = 0.05
                assert self._ready is not None
                self._ready.set()
                # Catch up: whatever was notified while deaf is read from the table now (rule 6).
                self._wake_all()
                while True:
                    async for note in conn.notifies(timeout=self._probe_s):
                        self._dispatch(note.payload)
                    # A silently dead connection never raises in ``notifies``: probe it.
                    await asyncio.wait_for(conn.execute("SELECT 1"), self._probe_timeout_s)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 -- reconnect whatever broke
                logger.warning("listener lost: %s", type(exc).__name__)
            finally:
                was = self.listening
                self.listening = False
                if was and down_since is None:
                    down_since = time.monotonic()
                    # Hubs switch to the 0.25 s down-poll now, not at their next backstop tick.
                    self._wake_all()
                if conn is not None:
                    try:
                        await conn.close()
                    except Exception:  # noqa: BLE001 -- closing a broken connection
                        pass
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 1.0)

    async def aclose(self) -> None:
        """Stop the listener and every hub; open streams end with ``closed``."""
        for hub in list(self._hubs.values()):
            for sub in list(hub.subscribers):
                sub.end("closed")
                self.unsubscribe(sub)
            if hub.task is not None:
                hub.task.cancel()
        listener, self._listener = self._listener, None
        if listener is not None:
            listener.cancel()
            try:
                await listener
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        self.listening = False
