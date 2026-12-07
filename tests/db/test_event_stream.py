# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The live event path of ADR 0015: the coalescer, the one ``LISTEN`` connection, the hubs and the
SSE stream (oaf-orchestrator#55), against the real database.

Each test that is about *live* delivery runs its hubs with the backstop and the down-poll pushed
out to a minute, so the only way an event can arrive inside the test's window is the path the test
names: the coalescer's ``NOTIFY``, or the listener's catch-up after a reconnect. A test that passed
by polling would otherwise look like one that passed by notification.

**Three things wake a hub, and a window is only about one of them** (oaf-orchestrator#74). The
backstop is a minute away, so what is left is a pointer dispatched by the listener, the catch-up
after a reconnect, and -- the one that is easy to forget -- the read the hub's own subscription
wakes. That first read is *in flight* while the stream is still yielding its backlog from the
reader's own query, so an append made at that moment is picked up by it: no notification, no
backstop, and a delivery that says nothing about either. A test that opens a window waits for
that read to land and the hub's read count to hold still (:func:`hub_settled`), and then reads
the paths where they happen rather than inferring them from an arrival time: the hub's ``reads``
for whether it read the table at all, :func:`record_pointers` for the pointers the listener
dispatched, ``connects`` with ``listening`` for the reconnects -- a listener that dropped and has
not come back raises neither counter, and its loss has already woken every hub.

**One listener name per test.** Several test workers share this database, so a query that counts
or kills ``oaf-orchestrator-listener`` reaches every worker's listener, not this test's. Each
instance of the hubs here takes a name of its own (:func:`hubs_for`), so the listener-loss test
cuts down its own listener and no peer's.
"""

import asyncio
import contextlib
import uuid
from collections.abc import AsyncIterator
from typing import Any

import httpx
import pytest
from oaf_kernel.contracts.m09_orchestrator import RunEventIn
from oaf_kernel.db import scoped_transaction
from oaf_kernel.run_events import RunEvent
from pydantic import SecretStr
from sqlalchemy import make_url
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.app import create_app
from oaf_orchestrator.events import coalescer as coalescer_module
from oaf_orchestrator.events.coalescer import CHANNEL, Coalescer, conninfo_of, parse_payload
from oaf_orchestrator.events.hub import LISTENER_APPLICATION, EventHubs
from oaf_orchestrator.events.sse import run_event_stream
from oaf_orchestrator.events.store import insert_events
from oaf_orchestrator.settings import Settings
from tests.db.support import start_request, wiring
from tests.dbfixtures import Credential, Rows
from tests.sse_client import frames, serve

QUIET = {"backstop_s": 60.0, "down_poll_s": 60.0}
LOG = RunEventIn(type="run.log.appended", payload={"line": "x"})


async def running_run(app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: Any):
    """A run at generation 1 with a planted box credential, and the session that started it."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request(key=uuid.uuid4().hex))
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'running', fencing = 1, "
        "lease_expires_at = now() + interval '5 minutes' WHERE id = %s",
        (run.id.partition("_")[2],),
    )
    box = rows.run_credential_for(run.id, caller.tenant_id)
    return kit, caller, run, box


@pytest.fixture
async def process_coalescer(app_engine: AsyncEngine) -> AsyncIterator[Coalescer]:
    """A fresh coalescer standing in as this process's, bound to the test database."""
    fresh = Coalescer()
    fresh.configure(conninfo_of(app_engine))
    saved = coalescer_module._process
    coalescer_module._process = fresh
    try:
        yield fresh
    finally:
        coalescer_module._process = saved
        await fresh.aclose()


@contextlib.asynccontextmanager
async def hubs_for(engine: AsyncEngine, **kw: Any) -> AsyncIterator[EventHubs]:
    """One test's hubs, with a listener ``application_name`` of its own unless it names one.

    The database is shared -- by this file's other tests, and by every other worker of a parallel
    run. ``pg_stat_activity`` is not: a count or a ``pg_terminate_backend`` on
    ``oaf-orchestrator-listener`` reaches all of them at once, which is how the listener-loss test
    below knocked other streams' listeners down and handed them a catch-up read in the middle of
    somebody else's window.
    """
    kw.setdefault("application_name", f"{LISTENER_APPLICATION}-test-{uuid.uuid4().hex[:12]}")
    hubs = EventHubs(engine, **kw)
    await hubs.wait_listening()
    try:
        yield hubs
    finally:
        await hubs.aclose()


def hub_of(hubs: EventHubs, tenant_id: str, run_id: str) -> Any:
    """The hub serving this (tenant, run), or ``None``: its cursor is how far it has read the
    table, which is not what the stream has sent (the reader reads its backlog itself), and its
    ``reads`` is whether it read at all."""
    return hubs._hubs.get((tenant_id, run_id))


async def hub_settled(hubs: EventHubs, tenant_id: str, run_id: str, through: int) -> int:
    """Wait until this (tenant, run)'s hub has read the table through ``through`` and its read
    count has held still across a sample, and answer with that count.

    The read the hub's own subscription woke has then landed, which is the point: an append made
    while it is in flight is picked up by it, and a window opened on that delivery measures
    neither the notification nor the backstop (see this module's docstring).

    What it does **not** prove is that no read is in flight now -- a count that held still for
    100 ms is not an idle hub. The caller that needs that gets it from the hub's own loop: with
    the polls a minute away, a hub reads again only if something sets its wake, and the loop
    clears that wake before the read this waited for. So a test that has silenced the coalescer
    and holds a listener that has not dropped is reading a hub that will not read again.
    """

    def read_through() -> bool:
        hub = hub_of(hubs, tenant_id, run_id)
        return hub is not None and hub.cursor is not None and hub.cursor >= through

    assert await until(read_through, 5), "the hub never read its backlog"
    reads = -1
    for _ in range(20):  # bounded: with the polls a minute away a hub stops reading at once
        hub = hub_of(hubs, tenant_id, run_id)
        assert hub is not None
        if hub.reads == reads:
            return reads
        reads = hub.reads
        await asyncio.sleep(0.1)
    raise AssertionError(f"the hub has not stopped reading: {reads} reads")


def record_pointers(monkeypatch: Any, run_hex: str) -> list[int]:
    """The seqs of the pointers the listener dispatches for one run, in order.

    The live path is observed where it enters the process -- a ``NOTIFY`` the listener read and
    handed to the hubs -- rather than inferred from when an event turned up in a stream.
    """
    seen: list[int] = []
    dispatch = EventHubs._dispatch

    def recording(self: EventHubs, payload: str) -> None:
        seen.extend(seq for run, seq in parse_payload(payload).items() if run == run_hex)
        dispatch(self, payload)

    monkeypatch.setattr(EventHubs, "_dispatch", recording)
    return seen


async def collect(stream: AsyncIterator[bytes], seqs: list[int], frames_seen: list[bytes]) -> None:
    async for chunk in stream:
        frames_seen.append(chunk)
        for line in chunk.decode().splitlines():
            if line.startswith("id: "):
                seqs.append(int(line[4:].partition(".")[2]))


async def until(predicate: Any, timeout: float) -> bool:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.02)
    return bool(predicate())


def listeners(su: Any, application_name: str) -> int:
    """Listener connections of one hubs instance; never another worker's (see ``hubs_for``)."""
    row = su.execute(
        "SELECT count(*) FROM pg_stat_activity WHERE application_name = %s",
        (application_name,),
    ).fetchone()
    return int(row[0])


# --- the writer side ---------------------------------------------------------------------------


async def test_pointer_is_handed_over_after_commit_and_never_on_rollback(
    app_engine, worker_engine, rows: Rows, su, monkeypatch
) -> None:
    """Writer contract rules 1-2: the pointer reaches the coalescer once the event is committed --
    visible to another connection at that moment -- and a rolled-back transition never does."""
    kit, caller, run, box = await running_run(app_engine, worker_engine, rows, su)
    run_hex = run.id.partition("_")[2]
    offered: list[tuple[dict[str, int], int]] = []

    class Recorder(Coalescer):
        def offer(self, pointers: Any) -> None:
            # What another connection sees at the moment of the hand-off.
            row = su.execute(
                "SELECT coalesce(max(seq), 0) FROM m09_orchestrator.run_events WHERE run_id = %s",
                (run_hex,),
            ).fetchone()
            offered.append((dict(pointers), int(row[0])))

    monkeypatch.setattr(coalescer_module, "_process", Recorder())

    await kit.service.append_events(box.context(), run.id, 1, [LOG, LOG])
    assert offered == [({run_hex: 3}, 3)], offered  # queued=1, then 2 and 3, all committed

    offered.clear()
    with pytest.raises(RuntimeError):
        async with scoped_transaction(app_engine, caller.context()) as conn:
            await insert_events(conn, caller.tenant_id, run.id, [LOG], caller.context().actor)
            raise RuntimeError("the transition fails")
    assert offered == []
    # And no NOTIFY was sent inside a state transaction: the hand-off is the only way out.


async def test_coalescer_merges_a_window_into_one_notifying_commit(app_engine) -> None:
    """Pointers offered inside one window go out in one notifying commit, on a connection with
    ``synchronous_commit=off``."""
    import psycopg

    fresh = Coalescer(window_s=0.2)
    fresh.configure(conninfo_of(app_engine))
    listener = await psycopg.AsyncConnection.connect(conninfo_of(app_engine), autocommit=True)
    try:
        await listener.execute(f"LISTEN {CHANNEL}")
        a, b, c = (uuid.uuid4().hex for _ in range(3))
        fresh.offer({a: 1})
        await asyncio.sleep(0.05)  # the first goes out at once and opens a window
        fresh.offer({b: 4})
        fresh.offer({c: 9, b: 5})
        got = []
        async for note in listener.notifies(timeout=2.0, stop_after=2):
            got.append(note.payload)
        assert got[0] == f"{a}:1"
        assert sorted(got[1].split(",")) == sorted([f"{b}:5", f"{c}:9"])
        # Counted once the commit has returned, which can be just after its NOTIFY is read.
        assert await until(lambda: fresh.commits == 2, 2), fresh.commits
        assert fresh._conn is not None
        setting = await (await fresh._conn.execute("SHOW synchronous_commit")).fetchone()
        assert setting is not None and setting[0] == "off"
    finally:
        await listener.close()
        await fresh.aclose()


# --- the reader side ---------------------------------------------------------------------------


async def test_one_listen_connection_for_many_runs_and_subscribers(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """Rule 6: one ``LISTEN`` connection per process, whatever is subscribed."""
    _kit, caller, run1, _box = await running_run(app_engine, worker_engine, rows, su)
    _kit2, caller2, run2, _box2 = await running_run(app_engine, worker_engine, rows, su)
    async with hubs_for(app_engine, **QUIET) as hubs:
        name = hubs.application_name
        subs = [
            hubs.subscribe(caller.context(), run1.id, None),
            hubs.subscribe(caller.context(), run1.id, None),
            hubs.subscribe(caller2.context(), run2.id, None),
        ]
        assert hubs.hub_count == 2
        # Exactly one, not one more than before: the name is this instance's, so the count is
        # about this instance and a peer's listener cannot stand in for it.
        assert listeners(su, name) == 1
        for sub in subs:
            hubs.unsubscribe(sub)
        assert hubs.hub_count == 0  # idle hubs are evicted at once
    assert await until(lambda: listeners(su, name) == 0, 5)


async def test_live_event_arrives_by_notification_not_by_polling(
    app_engine, worker_engine, rows: Rows, su, process_coalescer, monkeypatch
) -> None:
    """An appended event reaches an open stream well inside a second with the backstop a minute
    away, and the pointer that carried it is read off the listener: the coalescer's ``NOTIFY`` did
    deliver it, rather than being the only explanation left for an arrival time."""
    kit, caller, run, box = await running_run(app_engine, worker_engine, rows, su)
    pointers = record_pointers(monkeypatch, run.id.partition("_")[2])
    seqs: list[int] = []
    seen: list[bytes] = []
    async with hubs_for(app_engine, **QUIET) as hubs:
        task = asyncio.create_task(
            collect(run_event_stream(hubs, caller.context(), run.id, None), seqs, seen)
        )
        try:
            assert await until(lambda: seqs == [1], 5), seqs  # the backlog: run.run.queued
            assert seen[0] == b"retry: 1000\n\n"
            # The hub's backlog read has landed, so the delivery below needed a wake-up of its
            # own; the two assertions after it are what is left to account for one.
            await hub_settled(hubs, caller.tenant_id, run.id, 1)
            await kit.service.append_events(box.context(), run.id, 1, [LOG])
            assert await until(lambda: seqs == [1, 2], 1.0), seqs
            # The pointer for seq 2 reached the hubs -- waited for, not read the instant the
            # event arrived, since the coalescer's window puts the two milliseconds apart. Not an
            # exact list: the run's first event is announced before this listener exists, so
            # whether that pointer is ever read is a race this test is not about.
            assert await until(lambda: 2 in pointers, 2.0), pointers
            # And the listener held throughout, so no reconnect's catch-up read could have
            # carried it: a drop that came back counts a connect, one still down is not listening.
            assert (hubs.connects, hubs.listening) == (1, True), hubs.deaf_s
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


async def test_without_the_coalescer_nothing_arrives_until_the_backstop(
    app_engine, worker_engine, rows: Rows, su, process_coalescer, monkeypatch
) -> None:
    """The negative control of the test above: with the coalescer planted out no pointer is sent,
    so the one path that could deliver inside the window is shut and nothing arrives.

    The window measures the notification rather than the scheduler, which is what made this flake
    (oaf-orchestrator#74). The read this subscription itself wakes is settled before the window
    opens instead of raced inside it -- an append landing while that read is in flight is picked
    up by it, and arrives for a reason the window does not name. Then the window is checked
    against the paths themselves rather than against the clock alone: no pointer for this run
    reached the listener, and the hub did not read the table at all, which is every wake-up there
    is. Plant the coalescer back in and the pointer arrives and is read, which fails all three.
    """
    monkeypatch.setattr(Coalescer, "offer", lambda self, pointers: None)
    kit, caller, run, box = await running_run(app_engine, worker_engine, rows, su)
    pointers = record_pointers(monkeypatch, run.id.partition("_")[2])
    seqs: list[int] = []
    async with hubs_for(app_engine, **QUIET) as hubs:
        task = asyncio.create_task(
            collect(run_event_stream(hubs, caller.context(), run.id, None), seqs, [])
        )
        try:
            assert await until(lambda: seqs == [1], 5), seqs
            reads = await hub_settled(hubs, caller.tenant_id, run.id, 1)
            await kit.service.append_events(box.context(), run.id, 1, [LOG])
            assert not await until(lambda: len(seqs) > 1, 1.5), seqs
            assert pointers == [], pointers  # the delivery path, read where it enters the process
            # And the hub did not read the table at all, which covers every wake-up at once: no
            # pointer, no catch-up after a reconnect, no backstop. A hub delivers what it reads,
            # so that is the claim to make. A read here says the window measured some other
            # wake-up, so the message names the listener's state: a drop that has not reconnected
            # yet has already woken every hub while leaving ``connects`` and ``deaf_s`` alone.
            hub = hub_of(hubs, caller.tenant_id, run.id)
            assert hub.reads == reads, (
                f"the hub read inside the window ({hub.reads - reads} times; listening: "
                f"{hubs.listening}, connects: {hubs.connects}): it measured some other wake-up"
            )
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


async def test_lost_listener_catches_up_from_the_last_seen_event(
    app_engine, worker_engine, rows: Rows, su, process_coalescer
) -> None:
    """The ``LISTEN`` connection is killed and kept down while events are written, so every one
    of their notifications is lost. On reconnect the hub reads from its last seen seq: every event
    arrives, in order, exactly once. With the polls a minute away nothing else could deliver."""
    kit, caller, run, box = await running_run(app_engine, worker_engine, rows, su)
    seqs: list[int] = []
    async with hubs_for(app_engine, **QUIET) as hubs:
        task = asyncio.create_task(
            collect(run_event_stream(hubs, caller.context(), run.id, None), seqs, [])
        )
        try:
            assert await until(lambda: seqs == [1], 5), seqs
            reads = await hub_settled(hubs, caller.tenant_id, run.id, 1)
            good = hubs._conninfo
            # Nothing listens on port 1: the listener cannot reconnect until this is undone.
            hubs._conninfo = make_url(good).set(port=1).render_as_string(hide_password=False)
            # This instance's listener and nobody else's: the name is its own, so a peer test --
            # or a parallel worker on this same database -- keeps its listener and its window.
            su.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE application_name = %s",
                (hubs.application_name,),
            )
            assert await until(lambda: not hubs.listening, 5)
            # Losing the listener wakes every hub at once, so that they switch to the down-poll.
            # Wait for that read rather than for a stretch of wall clock: an append made while it
            # is in flight is read by it, and the claim below would be about that read instead of
            # about the catch-up (oaf-orchestrator#74).
            hub = hub_of(hubs, caller.tenant_id, run.id)
            assert await until(lambda: hub.reads > reads, 5), "the loss woke no read"
            for _ in range(5):
                await kit.service.append_events(box.context(), run.id, 1, [LOG])
            await asyncio.sleep(0.5)
            assert seqs == [1], "delivered while deaf: something other than the catch-up ran"
            hubs._conninfo = good
            assert await until(lambda: seqs == [1, 2, 3, 4, 5, 6], 5), seqs
            assert hubs.connects == 2 and len(hubs.deaf_s) == 1
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task


async def test_event_fanout_never_crosses_tenants(
    app_engine, worker_engine, rows: Rows, su, process_coalescer
) -> None:
    """Contract M9 section 7. Another tenant's subscriber on the same run id -- planted straight
    into the hubs, past the route's ``run.not_found`` -- is fed nothing: its hub reads through the
    wall with its own credential, and the wall admits none of the run's rows."""
    kit, caller, run, box = await running_run(app_engine, worker_engine, rows, su)
    stranger = rows.credential("session")  # a tenant of its own
    async with hubs_for(app_engine, backstop_s=0.2, down_poll_s=0.2) as hubs:
        mine = hubs.subscribe(caller.context(), run.id, None)
        theirs = hubs.subscribe(stranger.context(), run.id, None)
        assert hubs.hub_count == 2  # keyed by tenant, never shared
        await kit.service.append_events(box.context(), run.id, 1, [LOG, LOG])
        got: list[RunEvent] = []
        while len(got) < 3:
            event = await mine.next(5)
            assert event is not None
            got.append(event)
        assert [e.seq for e in got] == [1, 2, 3]
        await asyncio.sleep(1.0)  # five backstop reads
        assert theirs.queue.empty() and theirs.queued == 0


# --- the route ---------------------------------------------------------------------------------


def _app(app_engine: AsyncEngine, kit: Any, **hub_kw: float) -> Any:
    return create_app(
        Settings(),
        engine=app_engine,
        service=kit.service,
        hubs=EventHubs(app_engine, **hub_kw),
    )


def _headers(token: str, caller: Credential, **extra: str) -> dict[str, str]:
    return {"Authorization": f"Service {token}", **caller.behalf(), **extra}


async def _read(base: str, path: str, headers: dict[str, str], want: int) -> list[Any]:
    got = []
    async with (
        httpx.AsyncClient(base_url=base, timeout=10) as client,
        client.stream("GET", path, headers=headers) as response,
    ):
        assert response.status_code == 200, response.status_code
        assert response.headers["content-type"].startswith("text/event-stream")
        assert response.headers["x-accel-buffering"] == "no"
        async for frame in frames(response):
            got.append(frame)
            if len(got) >= want:
                break
    return got


async def test_sse_resume_by_last_event_id_no_gap_no_duplicate(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """The route end to end: ``retry: 1000`` first, ids ``<epoch>.<seq>``, and a resume with
    ``Last-Event-ID`` sends exactly the events after it."""
    kit, caller, run, box = await running_run(app_engine, worker_engine, rows, su)
    await kit.service.append_events(box.context(), run.id, 1, [LOG] * 4)  # seqs 1..5
    token = rows.service("api")
    async with serve(_app(app_engine, kit)) as base:
        path = f"/v1/runs/{run.id}/events/stream"
        first = await _read(base, path, _headers(token, caller), 6)
        assert first[0].retry == 1000
        assert [f.id for f in first[1:]] == ["1.1", "1.2", "1.3", "1.4", "1.5"]
        assert first[1].event == "run.run.queued"
        resumed = asyncio.create_task(
            _read(base, path, _headers(token, caller, **{"Last-Event-ID": "1.3"}), 5)
        )
        await asyncio.sleep(0.5)
        await kit.service.append_events(box.context(), run.id, 1, [LOG, LOG])  # 6, 7
        again = await asyncio.wait_for(resumed, 10)
        assert [f.id for f in again[1:]] == ["1.4", "1.5", "1.6", "1.7"]


async def test_sse_epoch_change_sends_reset(app_engine, worker_engine, rows: Rows, su) -> None:
    """A ``Last-Event-ID`` from another epoch is answered with ``event: reset``, not a resume."""
    kit, caller, run, _box = await running_run(app_engine, worker_engine, rows, su)
    token = rows.service("api")
    su.execute("UPDATE m09_orchestrator.event_epoch SET epoch = epoch + 1")
    try:
        async with serve(_app(app_engine, kit)) as base:
            got = await _read(
                base,
                f"/v1/runs/{run.id}/events/stream",
                _headers(token, caller, **{"Last-Event-ID": "1.1"}),
                2,
            )
        assert got[1].event == "reset" and got[1].id is None
    finally:
        su.execute("UPDATE m09_orchestrator.event_epoch SET epoch = epoch - 1")


@pytest.mark.parametrize("bad", ["", "7", "1.2.3", "a.b", "-1.2", "1.99999999999999999999"])
async def test_malformed_last_event_id_is_400(
    app_engine, worker_engine, rows: Rows, su, bad: str
) -> None:
    kit, caller, run, _box = await running_run(app_engine, worker_engine, rows, su)
    token = rows.service("api")
    transport = httpx.ASGITransport(app=_app(app_engine, kit))
    async with httpx.AsyncClient(transport=transport, base_url="http://o") as client:
        response = await client.get(
            f"/v1/runs/{run.id}/events/stream",
            headers=_headers(token, caller, **{"Last-Event-ID": bad}),
        )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "run.event_cursor_invalid"


async def test_stream_of_another_tenants_run_is_not_found_and_a_box_is_refused(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    kit, _caller, run, box = await running_run(app_engine, worker_engine, rows, su)
    stranger = rows.credential("session")
    token = rows.service("api")
    transport = httpx.ASGITransport(app=_app(app_engine, kit))
    async with httpx.AsyncClient(transport=transport, base_url="http://o") as client:
        other = await client.get(
            f"/v1/runs/{run.id}/events/stream", headers=_headers(token, stranger)
        )
        own_box = await client.get(f"/v1/runs/{run.id}/events/stream", headers=_headers(token, box))
    assert (other.status_code, other.json()["error"]["code"]) == (404, "run.not_found")
    assert (own_box.status_code, own_box.json()["error"]["code"]) == (
        403,
        "auth.credential_kind_not_accepted",
    )


async def test_a_dead_credential_gets_no_stream(app_engine, worker_engine, rows: Rows, su) -> None:
    """The stream is guarded by M01's liveness check before its first byte."""
    kit, caller, run, _box = await running_run(app_engine, worker_engine, rows, su)
    kit.identity.dead.add(caller.hash)
    token = rows.service("api")
    transport = httpx.ASGITransport(app=_app(app_engine, kit))
    async with httpx.AsyncClient(transport=transport, base_url="http://o") as client:
        response = await client.get(
            f"/v1/runs/{run.id}/events/stream", headers=_headers(token, caller)
        )
    assert (response.status_code, response.json()["error"]["code"]) == (
        401,
        "auth.unauthenticated",
    )


# --- per-subscriber credential checks (round 1) -------------------------------------------------


async def _consume(sub: Any, seen: list[tuple[float, int]]) -> None:
    from oaf_orchestrator.events.hub import StreamEnded

    loop = asyncio.get_running_loop()
    while True:
        try:
            event = await sub.next(0.2)
        except StreamEnded:
            return
        if event is not None:
            seen.append((loop.time(), event.seq))


@pytest.mark.parametrize("revoked_by", ["m01", "database"])
async def test_a_revoked_subscriber_stops_within_the_bound(
    app_engine, worker_engine, rows: Rows, su, process_coalescer, revoked_by: str
) -> None:
    """Two subscribers of one tenant on one run; one's credential is revoked mid-stream. It is
    handed nothing later than the 3 s freshness bound after the revocation and its stream ends,
    while the other keeps receiving. The page each hub read is read with one credential, so
    without a check per subscriber the revoked one would go on being fed."""
    kit, caller, run, box = await running_run(app_engine, worker_engine, rows, su)
    tenant = uuid.UUID(caller.tenant_id.partition("_")[2])
    other = rows.credential("session", tenant=tenant)
    loop = asyncio.get_running_loop()
    a_seen: list[tuple[float, int]] = []
    b_seen: list[tuple[float, int]] = []
    async with hubs_for(app_engine, liveness=kit.identity, backstop_s=0.2, down_poll_s=0.2) as hubs:
        bound = hubs.recheck_s
        a = hubs.subscribe(caller.context(), run.id, None)
        b = hubs.subscribe(other.context(), run.id, None)
        consumers = [
            asyncio.create_task(_consume(a, a_seen)),
            asyncio.create_task(_consume(b, b_seen)),
        ]
        try:
            stop_at = loop.time() + 1.5 + bound + 2.0
            revoked_at = None
            while loop.time() < stop_at:
                await kit.service.append_events(box.context(), run.id, 1, [LOG])
                if revoked_at is None and loop.time() > stop_at - bound - 2.0:
                    assert b_seen, "the subscriber received nothing before its revocation"
                    if revoked_by == "m01":
                        kit.identity.dead.add(other.hash)
                    else:
                        su.execute(
                            "UPDATE oaf.credentials SET revoked = true WHERE hash = %s",
                            (other.hash,),
                        )
                    revoked_at = loop.time()
                await asyncio.sleep(0.1)
            await asyncio.sleep(0.5)
        finally:
            for task in consumers:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
    assert revoked_at is not None
    late = [seq for at, seq in b_seen if at > revoked_at + bound + 0.3]
    assert late == [], f"handed {len(late)} event(s) past the bound after revocation"
    assert b.ended == "credential"
    assert any(at > revoked_at + bound + 0.3 for at, _seq in a_seen), "the live one was cut too"
    assert a.ended != "credential"  # "closed" only, by the hubs shutting down


async def test_a_subscriber_that_may_not_read_the_run_is_handed_nothing(
    app_engine, worker_engine, rows: Rows, su, process_coalescer
) -> None:
    """Same tenant, but a run credential of another run: the wall admits the tenant, the own-run
    rule does not. Planted straight into the hubs, past the route, it is handed no row."""
    kit, caller, run, box = await running_run(app_engine, worker_engine, rows, su)
    _kit2, _caller2, run2, _box2 = await running_run(app_engine, worker_engine, rows, su)
    tenant_box = rows.run_credential_for(run2.id, caller.tenant_id)
    async with hubs_for(app_engine, backstop_s=0.2, down_poll_s=0.2) as hubs:
        mine = hubs.subscribe(caller.context(), run.id, None)
        stray = hubs.subscribe(tenant_box.context(), run.id, None)
        await kit.service.append_events(box.context(), run.id, 1, [LOG])
        got = [await mine.next(5), await mine.next(5)]
        assert [e.seq for e in got if e is not None] == [1, 2]
        await asyncio.sleep(0.5)
        assert stray.queue.empty() and stray.queued == 0
        assert stray.ended == "credential"


async def test_a_send_that_fails_during_shutdown_is_flushed(app_engine) -> None:
    """A batch whose send fails while the coalescer closes is put back and sent by the final
    flush, never dropped."""
    import psycopg

    class FailsOnce(Coalescer):
        failed = 0

        async def _send(self, batch: Any) -> None:
            if self._closing and not self.failed:
                self.failed += 1
                raise OSError("planted: the send fails once during shutdown")
            await super()._send(batch)

    fresh = FailsOnce(window_s=0.5)
    fresh.configure(conninfo_of(app_engine))
    listener = await psycopg.AsyncConnection.connect(conninfo_of(app_engine), autocommit=True)
    try:
        await listener.execute(f"LISTEN {CHANNEL}")
        a, b = uuid.uuid4().hex, uuid.uuid4().hex
        fresh.offer({a: 1})
        await asyncio.sleep(0.05)  # sent; the window is now open for 0.5 s
        fresh.offer({b: 2})  # held in the window
        await fresh.aclose()
        assert fresh.failed == 1
        got = []
        async for note in listener.notifies(timeout=2.0, stop_after=2):
            got.append(note.payload)
        assert got == [f"{a}:1", f"{b}:2"]
    finally:
        await listener.close()
        await fresh.aclose()


# --- round 2 ------------------------------------------------------------------------------------


async def test_a_cut_off_subscriber_drains_nothing_it_had_queued(
    app_engine, worker_engine, rows: Rows, su, process_coalescer
) -> None:
    """A slow subscriber with rows queued is revoked: once it is cut off it receives nothing
    more, not even what was queued before the cut."""
    from oaf_orchestrator.events.hub import StreamEnded

    kit, caller, run, box = await running_run(app_engine, worker_engine, rows, su)
    async with hubs_for(
        app_engine, liveness=kit.identity, recheck_s=0.5, backstop_s=0.2, down_poll_s=0.2
    ) as hubs:
        slow = hubs.subscribe(caller.context(), run.id, None)
        await kit.service.append_events(box.context(), run.id, 1, [LOG] * 3)
        assert await until(lambda: slow.queue.qsize() == 4, 5), slow.queue.qsize()
        kit.identity.dead.add(caller.hash)
        assert await until(lambda: slow.ended == "credential", 3)
        with pytest.raises(StreamEnded):
            await slow.next(0.1)
        assert slow.queue.empty()


async def test_a_stalled_check_cuts_its_subscriber_off_without_holding_the_others(
    app_engine, worker_engine, rows: Rows, su, process_coalescer, monkeypatch
) -> None:
    """Checks run at once, each within ``check_timeout_s``. Two subscribers whose checks stall
    are both cut off inside one timeout (one after the other would take two), and a third whose
    check answers keeps receiving."""
    kit, caller, run, box = await running_run(app_engine, worker_engine, rows, su)
    tenant = uuid.UUID(caller.tenant_id.partition("_")[2])
    stalled = {rows.credential("session", tenant=tenant).hash for _ in range(2)}
    stalled_creds = sorted(stalled)
    original = EventHubs.may_read

    async def may_read(self: EventHubs, sub: Any) -> bool:
        if sub.ctx.credential_hash.get_secret_value() in stalled:
            await asyncio.sleep(60)
        return await original(self, sub)

    monkeypatch.setattr(EventHubs, "may_read", may_read)
    loop = asyncio.get_running_loop()
    async with hubs_for(app_engine, check_timeout_s=1.0, backstop_s=0.2, down_poll_s=0.2) as hubs:
        live = hubs.subscribe(caller.context(), run.id, None)
        stuck = []
        for hashed in stalled_creds:
            ctx = caller.context().model_copy(update={"credential_hash": SecretStr(hashed)})
            stuck.append(hubs.subscribe(ctx, run.id, None))
        began = loop.time()
        assert await until(lambda: all(s.ended == "credential" for s in stuck), 5)
        took = loop.time() - began
        assert took < 1.8, f"the stalled checks took {took:.2f} s: not run at once"
        assert all(s.queued == 0 for s in stuck)
        await kit.service.append_events(box.context(), run.id, 1, [LOG])
        got = [await live.next(5), await live.next(5)]
        assert [e.seq for e in got if e is not None] == [1, 2]
        assert live.ended is None


async def test_a_send_cancelled_while_stalled_is_flushed(app_engine) -> None:
    """A send that stalls past the close timeout is cancelled; its batch goes back and the final
    flush sends it."""
    import psycopg

    class StallsOnce(Coalescer):
        stalled = 0

        async def _send(self, batch: Any) -> None:
            if self._closing and not self.stalled:
                self.stalled += 1
                await asyncio.sleep(60)
            await super()._send(batch)

    fresh = StallsOnce(window_s=0.5, close_timeout_s=0.3)
    fresh.configure(conninfo_of(app_engine))
    listener = await psycopg.AsyncConnection.connect(conninfo_of(app_engine), autocommit=True)
    try:
        await listener.execute(f"LISTEN {CHANNEL}")
        a, b = uuid.uuid4().hex, uuid.uuid4().hex
        fresh.offer({a: 1})
        await asyncio.sleep(0.05)
        fresh.offer({b: 2})  # held in the window, then stalls in the closing send
        await fresh.aclose()
        assert fresh.stalled == 1
        got = []
        async for note in listener.notifies(timeout=2.0, stop_after=2):
            got.append(note.payload)
        assert got == [f"{a}:1", f"{b}:2"]
    finally:
        await listener.close()
        await fresh.aclose()
