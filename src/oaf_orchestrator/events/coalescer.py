# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The coalescer: one ``NOTIFY``-bearing commit per ~20 ms, after the state commits (ADR 0015).

**Writer contract, rules 1-2.** A state transition inserts its events with ``insert_events`` in its
own transaction and sends no ``NOTIFY`` there. The pointer ``run_id:seq`` is handed over only once
that transaction has **committed**, and this process's coalescer then sends every pointer it holds
in one transaction of its own, on its own connection, with ``synchronous_commit=off``, at most once
per window. A ``NOTIFY`` lost to a crash is covered by the hubs' backstop poll (rule 6).

**How "after the commit" is known without touching every transaction.** ``insert_events`` notes its
pointer on the connection (``note_pointer``). Three hooks on SQLAlchemy move it on:

* ``commit`` on the connection marks what was noted as committed; ``rollback`` drops it, so
  a transition that rolls back is never announced;
* ``checkin`` of the pool connection hands the committed pointers to the coalescer. A pool
  connection is checked in only after its transaction has ended, so by then the commit has
  returned -- the ``commit`` hook alone fires *before* the database commits, and a reader woken
  that early would read nothing and wait for the backstop.

A pointer whose commit then failed is harmless: a hub reads ``seq > cursor`` from the table and
never moves its cursor on a pointer, so a pointer to nothing reads nothing.

**The payload names no tenant.** It is the run's UUID and a seq, comma-joined and chunked under the
8000-byte ``NOTIFY`` limit. Who may read the run is decided by the tenant wall when a hub reads,
never by the notification.

**One per process.** ``configure`` binds this process's coalescer to a database URL (the first
call wins); the task that sends starts on the first pointer and stops with ``aclose``. A process
that never configured one drops its pointers, and its readers fall back to the backstop poll.
"""

import asyncio
import contextvars
import logging
import time
from collections.abc import Iterable, Mapping
from typing import Any

import psycopg
from sqlalchemy import event
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from sqlalchemy.pool import Pool

logger = logging.getLogger("oaf_orchestrator.events.coalescer")

__all__ = [
    "CHANNEL",
    "MAX_PAYLOAD_BYTES",
    "Coalescer",
    "chunk_payloads",
    "configure",
    "conninfo_of",
    "note_pointer",
    "parse_payload",
    "process_coalescer",
]

#: The one channel run-event pointers travel on.
CHANNEL = "oaf_run_events"
#: Under Postgres' 8000-byte ``NOTIFY`` payload limit (7999 accepted, ADR 0015 Measurements).
MAX_PAYLOAD_BYTES = 7900
#: The coalescing window: at most one notifying commit per window per process (rule 2).
WINDOW_S = 0.02
#: How long a failed send waits before it is tried again.
_RETRY_S = 0.2

_PENDING = "oaf_event_pointers_pending"
_COMMITTED = "oaf_event_pointers_committed"


def conninfo_of(engine: AsyncEngine) -> str:
    """A libpq URL for a direct psycopg connection with the engine's own login and options."""
    url = engine.sync_engine.url.set(drivername="postgresql")
    return url.render_as_string(hide_password=False)


def chunk_payloads(pointers: Mapping[str, int]) -> list[str]:
    """``run:seq`` pairs, comma-joined, each payload under :data:`MAX_PAYLOAD_BYTES`."""
    chunks: list[str] = []
    current: list[str] = []
    size = 0
    for run, seq in pointers.items():
        item = f"{run}:{seq}"
        extra = len(item) + (1 if current else 0)
        if current and size + extra > MAX_PAYLOAD_BYTES:
            chunks.append(",".join(current))
            current, size = [], 0
            extra = len(item)
        current.append(item)
        size += extra
    if current:
        chunks.append(",".join(current))
    return chunks


def parse_payload(payload: str) -> dict[str, int]:
    """The pointers in one payload, by run UUID (hex, no dashes). Malformed items are skipped: a
    pointer is a hint to read, never data, so a bad one costs at most a wasted read."""
    found: dict[str, int] = {}
    for item in payload.split(","):
        run, _, seq = item.partition(":")
        if len(run) != 32 or not seq.isdigit():
            continue
        try:
            int(run, 16)
        except ValueError:
            continue
        found[run] = max(found.get(run, 0), int(seq))
    return found


# --- the after-commit hand-off -----------------------------------------------------------------


def note_pointer(conn: AsyncConnection, run_uuid: str, seq: int) -> None:
    """Called by ``insert_events`` inside the state transaction: announce ``run:seq`` once this
    transaction has committed, and never if it rolls back."""
    _install_hooks()
    pending: dict[str, int] = conn.info.setdefault(_PENDING, {})
    key = run_uuid.replace("-", "")
    pending[key] = max(pending.get(key, 0), seq)


def _on_commit(conn: Connection) -> None:
    info = conn.info
    pending = info.pop(_PENDING, None)
    if pending:
        committed: dict[str, int] = info.setdefault(_COMMITTED, {})
        for run, seq in pending.items():
            committed[run] = max(committed.get(run, 0), seq)


def _on_rollback(conn: Connection) -> None:
    if conn.invalidated:
        # The connection was lost mid-transaction (oaf-orchestrator#69). Reading ``info`` now
        # raises ``PendingRollbackError``, which would replace the error that says the connection
        # was lost; nothing pending on it can be committed any more, and check-in drops it.
        return
    conn.info.pop(_PENDING, None)


def _on_checkin(_dbapi_connection: Any, record: Any) -> None:
    if record is None:
        return
    info = record.info
    info.pop(_PENDING, None)
    committed = info.pop(_COMMITTED, None)
    if committed:
        _process.offer(committed)


_hooks_installed = False


def _install_hooks() -> None:
    """The three hooks, once per process, on every engine and pool (see the module docstring)."""
    global _hooks_installed
    if _hooks_installed:
        return
    event.listen(Engine, "commit", _on_commit)
    event.listen(Engine, "rollback", _on_rollback)
    event.listen(Pool, "checkin", _on_checkin)
    _hooks_installed = True


# --- the coalescer -----------------------------------------------------------------------------


class Coalescer:
    """Sends the pointers it is offered, at most one notifying commit per window."""

    def __init__(
        self, *, window_s: float = WINDOW_S, channel: str = CHANNEL, close_timeout_s: float = 5.0
    ) -> None:
        self._window_s = window_s
        self._close_timeout_s = close_timeout_s
        self._channel = channel
        self._conninfo: str | None = None
        self._pending: dict[str, int] = {}
        self._wake: asyncio.Event | None = None
        self._task: asyncio.Task[None] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._conn: psycopg.AsyncConnection[Any] | None = None
        self._closing = False
        #: Notifying commits sent, for the gates' report.
        self.commits = 0

    @property
    def configured(self) -> bool:
        return self._conninfo is not None

    def configure(self, conninfo: str) -> None:
        """Bind to a database; the first binding in a process wins."""
        _install_hooks()
        if self._conninfo is None:
            self._conninfo = conninfo

    def offer(self, pointers: Mapping[str, int]) -> None:
        """Committed pointers, from the pool's check-in. Never blocks and never raises."""
        if self._conninfo is None or not pointers:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        for run, seq in pointers.items():
            self._pending[run] = max(self._pending.get(run, 0), seq)
        if self._task is None or self._task.done() or self._loop is not loop:
            self._start(loop)
        assert self._wake is not None
        self._wake.set()

    def _start(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        self._closing = False
        self._conn = None
        self._wake = asyncio.Event()
        # A context of its own: the task outlives the request whose check-in started it, and must
        # not carry that request's bound credential or published connection.
        self._task = loop.create_task(self._run(), context=contextvars.Context())

    async def _run(self) -> None:
        assert self._wake is not None
        last = 0.0
        while True:
            await self._wake.wait()
            self._wake.clear()
            # Wait out the rest of the window after the previous notifying commit (rule 2); a
            # closing coalescer sends what it holds at once.
            delay = last + self._window_s - time.monotonic()
            if delay > 0 and not self._closing:
                await asyncio.sleep(delay)
            batch, self._pending = self._pending, {}
            if not batch:
                if self._closing:
                    return
                continue
            sent = False
            try:
                await self._send(batch)
                sent = True
            except Exception as exc:  # noqa: BLE001 -- kept and sent again, never dropped
                logger.warning("coalescer notify failed: %s", type(exc).__name__)
                await self._drop_connection()
                if self._closing:
                    # ``aclose`` sends what is left in its final flush.
                    return
                await asyncio.sleep(_RETRY_S)
                self._wake.set()
                continue
            finally:
                # Whatever stopped the send -- an error, or a cancel while it stalled -- the batch
                # goes back, so the final flush in ``aclose`` carries it.
                if not sent:
                    self._put_back(batch)
            last = time.monotonic()
            if self._closing and not self._pending:
                return

    def _put_back(self, batch: Mapping[str, int]) -> None:
        """A batch whose send failed goes back into what is pending, merged with anything offered
        since, so the next send -- or the final flush -- carries it."""
        for run, seq in batch.items():
            self._pending[run] = max(self._pending.get(run, 0), seq)

    async def _send(self, batch: Mapping[str, int]) -> None:
        conn = await self._connection()
        async with conn.transaction():
            for payload in chunk_payloads(batch):
                await conn.execute("SELECT pg_notify(%s, %s)", (self._channel, payload))
        self.commits += 1

    async def _connection(self) -> psycopg.AsyncConnection[Any]:
        if self._conn is None or self._conn.closed:
            assert self._conninfo is not None
            conn = await psycopg.AsyncConnection.connect(
                self._conninfo, autocommit=True, application_name="oaf-orchestrator-coalescer"
            )
            # Rule 2: the coalescer's commits carry only NOTIFY, and a lost one is covered by
            # the backstop, so they do not wait for the WAL flush.
            await conn.execute("SET synchronous_commit = off")
            self._conn = conn
        return self._conn

    async def _drop_connection(self) -> None:
        conn, self._conn = self._conn, None
        if conn is not None:
            try:
                await conn.close()
            except Exception:  # noqa: BLE001 -- closing a broken connection
                pass

    async def flush(self) -> None:
        """Send what is pending now (tests and shutdown)."""
        if self._pending and self._conninfo is not None:
            batch, self._pending = self._pending, {}
            try:
                await self._send(batch)
            except Exception:
                await self._drop_connection()
                self._put_back(batch)
                raise

    async def aclose(self) -> None:
        """Send what is pending, then stop the task and close the connection.

        The task is asked to finish rather than cancelled: a cancel landing inside a send would
        drop the batch it had already taken -- the last events of a process, announced by nobody.
        """
        task, self._task = self._task, None
        if task is not None and not task.done() and task.get_loop() is _running_loop():
            self._closing = True
            assert self._wake is not None
            self._wake.set()
            try:
                await asyncio.wait_for(asyncio.shield(task), self._close_timeout_s)
            except (TimeoutError, Exception):  # noqa: BLE001 -- covered by the backstop
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):  # noqa: BLE001
                    pass
                # A send cancelled mid-statement leaves its connection unusable: start afresh.
                await self._drop_connection()
        try:
            await asyncio.wait_for(self.flush(), self._close_timeout_s)
        except Exception as exc:  # noqa: BLE001 -- covered by the backstop
            logger.warning("coalescer final flush failed: %s", type(exc).__name__)
        await self._drop_connection()


def _running_loop() -> asyncio.AbstractEventLoop | None:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


_process = Coalescer()


def process_coalescer() -> Coalescer:
    """This process's coalescer."""
    return _process


def configure(engines: Iterable[AsyncEngine]) -> Coalescer:
    """Bind this process's coalescer to the first of ``engines``; the first binding wins."""
    for engine in engines:
        _process.configure(conninfo_of(engine))
        break
    return _process
