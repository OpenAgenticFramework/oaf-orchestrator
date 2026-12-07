# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The run worker when its database peer goes away mid-run (oaf-orchestrator#69).

glue#72's chaos suite found the worker hung for good once the database peer it was talking to
disappeared: the connection a run was driving had no bound on any wait, so ``run_once`` never
returned and nothing was claimed again. These are measured here:

* the worker's connections carry their bounds, read back from a live connection;
* a peer that vanishes without a word -- a database container taken off its network in the middle
  of a statement -- fails that statement within the bound, where an unbounded connection waits;
* a connection cut under the worker's read of the run's stream costs the run nothing: the worker
  reconnects and carries on under the same claim;
* the heartbeat stops the drive on its own, within the lease, whenever it cannot be sure the
  claim is still held -- a renewal cut in flight, stuck behind a lock or answered too late, the
  question after a refused renewal left unanswered, any other failure of the task -- and then
  writes nothing: the run is left to the reaper, requeued, and finished by a later claim. A
  refused renewal stops ``advance`` at once, before its reason is known. The write fence is the
  backstop, not the mechanism;
* a database that stays unreachable for longer than the lease costs the worker the run, not the
  process: it gives the claim up within the lease, keeps claiming, and claims the run again once
  the reaper has requeued it.

For most of these the peer is a TCP proxy in front of the test database. Cutting closes a
connection through it, and new ones are taken as before, which is the database coming
back (on a new address, as far as the old connections can tell). A peer that answers nothing at
all is the kernel's to detect -- the keepalives and the TCP user timeout -- and a proxy in this
process cannot play it, because its own sockets acknowledge everything: that one is a throwaway
``postgres:16`` container (the image the database job already runs), reached on its bridge address
and then disconnected from the bridge.
"""

import asyncio
import contextlib
import os
import shutil
import subprocess
import threading
import time
import uuid
from collections.abc import AsyncIterator, Iterator, Sequence
from pathlib import Path

import psycopg
import pytest
from oaf_kernel.contracts.m09_orchestrator import RunEventIn
from oaf_kernel.db import create_engine
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator import worker_main
from oaf_orchestrator.settings import Settings
from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows, _require_database

#: The worker's lease, margin and renewal bound in these tests, in place of production's 30, 5 and
#: 5 seconds: the claim counts as held until a renewal's send time + LEASE_S - MARGIN_S.
LEASE_S = 2.0
MARGIN_S = 0.5
RENEW_TIMEOUT_S = 0.4
RENEW_EVERY_S = 0.1
#: When the heartbeat must have given up once its claim stopped being certain: one interval, the
#: renewal's own bound plus the worker's extra second, and room for a loaded runner.
GIVE_UP_WITHIN_S = RENEW_EVERY_S + RENEW_TIMEOUT_S + 1.0 + 2.0
REAP_EVERY_S = 0.2
LOOP_SETTINGS = Settings(idle_poll_s=0.05, reap_every_s=REAP_EVERY_S)


def as_uuid(run_id: str) -> str:
    return run_id.partition("_")[2]


def row_of(su, run_id: str) -> tuple[str, int, object]:
    row = su.execute(
        "SELECT status, fencing, lease_expires_at FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert row is not None
    return row


async def until(check, within_s: float, what: str) -> None:
    """Poll ``check`` until it is true; fail the test once ``within_s`` has passed."""
    deadline = time.monotonic() + within_s
    while time.monotonic() < deadline:
        if check():
            return
        await asyncio.sleep(0.05)
    pytest.fail(f"not within {within_s} s: {what}")


class PeerProxy:
    """A TCP proxy in front of the test database that can cut every connection through it.

    ``cut_on(pattern)`` cuts the connection that sends bytes containing ``pattern``, the moment it
    does -- before they reach the server, so the statement that carried them is in flight and its
    answer never comes. ``cut_now()`` cuts every connection at once. While ``refusing`` is set,
    new connections are closed as soon as they arrive: the database is unreachable.
    """

    def __init__(self, host: str, port: int) -> None:
        self._upstream = (host, port)
        self._pairs: set[tuple[asyncio.StreamWriter, asyncio.StreamWriter]] = set()
        self._pattern: bytes | None = None
        self._delay: tuple[bytes, float] | None = None
        self._server: asyncio.Server | None = None
        self.refusing = False
        self.cuts = 0
        self.delayed = 0
        self.port = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]

    async def close(self) -> None:
        self.cut_now()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    def cut_on(self, pattern: bytes) -> None:
        self._pattern = pattern

    def delay_reply_to(self, pattern: bytes, seconds: float) -> None:
        """Hold the server's answer to the next statement carrying ``pattern`` for ``seconds``:
        the statement runs at once, and its answer arrives late."""
        self._delay = (pattern, seconds)

    def cut_now(self) -> None:
        self._pattern = None
        for client, upstream in list(self._pairs):
            client.transport.abort()
            upstream.transport.abort()
        self._pairs.clear()
        self.cuts += 1

    async def _accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self.refusing:
            writer.transport.abort()
            return
        try:
            up_reader, up_writer = await asyncio.open_connection(*self._upstream)
        except OSError:
            writer.transport.abort()
            return
        pair = (writer, up_writer)
        self._pairs.add(pair)
        held = [0.0]  # the loop time until which the server's answers on this pair are held
        await asyncio.gather(
            self._pipe(reader, up_writer, watch=True, held=held, pair=pair),
            self._pipe(up_reader, writer, watch=False, held=held, pair=pair),
            return_exceptions=True,
        )
        self._pairs.discard(pair)
        for side in pair:
            side.transport.abort()

    async def _pipe(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        watch: bool,
        held: list[float],
        pair: tuple[asyncio.StreamWriter, asyncio.StreamWriter],
    ) -> None:
        loop = asyncio.get_running_loop()
        while chunk := await reader.read(65536):
            if watch and self._pattern is not None and self._pattern in chunk:
                self._pattern = None
                self._pairs.discard(pair)
                for side in pair:
                    side.transport.abort()
                self.cuts += 1
                return
            if watch and self._delay is not None and self._delay[0] in chunk:
                held[0] = loop.time() + self._delay[1]
                self._delay = None
                self.delayed += 1
            if not watch and held[0] > loop.time():
                await asyncio.sleep(held[0] - loop.time())
            writer.write(chunk)
            await writer.drain()


class Watched:
    """The worker as ``worker_main`` drives it, counting the runs it finished driving -- returned
    or raised -- so a test can tell when it has given a claim up."""

    def __init__(self, worker) -> None:
        self._worker = worker
        self.given_up = 0

    async def run_once(self) -> str | None:
        try:
            return await self._worker.run_once()
        finally:
            self.given_up += 1

    async def apply_deadlines(self) -> int:
        return await self._worker.apply_deadlines()

    async def reap_expired(self) -> Sequence[object]:
        return await self._worker.reap_expired()


def _worker_url(host: str, port: int) -> str:
    """``oaf_worker`` at ``host:port``, in clear text so the proxy can see the statements."""
    url, secrets_dir = _require_database()
    password = (Path(secrets_dir) / "oaf_worker.password").read_text().strip()
    built = make_url(url).set(
        drivername="postgresql+psycopg",
        username="oaf_worker",
        password=password,
        host=host,
        port=port,
        query={"sslmode": "disable"},
    )
    return built.render_as_string(hide_password=False)


def _worker_settings(url: str) -> Settings:
    return Settings(
        env="dev",
        database_url=SecretStr(url),
        worker_name="oaf-orchestrator-worker-69",
        idle_poll_s=0.05,
        reap_every_s=REAP_EVERY_S,
    )


@pytest.fixture
async def proxy() -> AsyncIterator[PeerProxy]:
    url, _ = _require_database()
    parsed = make_url(url)
    peer = PeerProxy(parsed.host or "127.0.0.1", parsed.port or 5432)
    await peer.start()
    try:
        yield peer
    finally:
        await peer.close()


@pytest.fixture
async def proxied_engine(proxy: PeerProxy) -> AsyncIterator[AsyncEngine]:
    """The worker's engine as ``worker_main`` builds it, through the proxy. One difference: no
    server-side prepared statements, so every statement's text crosses the proxy and ``cut_on``
    can find it."""
    settings = _worker_settings(_worker_url("127.0.0.1", proxy.port))
    built = create_engine(
        settings.database_conninfo_url(),
        pool_pre_ping=True,
        connect_args={**worker_main.worker_connect_args(settings), "prepare_threshold": None},
    )
    try:
        yield built
    finally:
        await built.dispose()


@contextlib.asynccontextmanager
async def serving(settings: Settings, worker: Watched) -> AsyncIterator[asyncio.Task[None]]:
    task = asyncio.create_task(worker_main._loop(settings, worker))
    try:
        yield task
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await asyncio.wait_for(task, timeout=10)


# --- the bounds ---------------------------------------------------------------------------------


async def test_the_workers_connections_carry_every_bound(mint: str) -> None:
    """``create_worker_engine``: the server applies the statement and idle-in-transaction
    timeouts to the worker's session, and the connection was opened with the connect timeout,
    the keepalives and the TCP user timeout. Without the last three a peer that vanished is
    waited on for ever (the kernel retransmits for about fifteen minutes and an idle socket is
    never probed); without the first two a stuck server is."""
    url, _ = _require_database()
    parsed = make_url(url)
    engine = worker_main.create_worker_engine(
        _worker_settings(_worker_url(parsed.host or "127.0.0.1", parsed.port or 5432))
    )
    try:
        async with engine.connect() as conn:
            assert (await conn.execute(text("SHOW statement_timeout"))).scalar_one() == "1min"
            assert (
                await conn.execute(text("SHOW idle_in_transaction_session_timeout"))
            ).scalar_one() == "1min"
            assert (
                await conn.execute(text("SHOW application_name"))
            ).scalar_one() == "oaf-orchestrator-worker-69"
            raw = await conn.get_raw_connection()
            opened = raw.driver_connection.info.get_parameters()
            await conn.rollback()
    finally:
        await engine.dispose()
    assert opened.get("connect_timeout") == "10"
    assert opened.get("keepalives") == "1"
    assert opened.get("keepalives_idle") == "5"
    assert opened.get("keepalives_interval") == "5"
    assert opened.get("keepalives_count") == "3"
    assert opened.get("tcp_user_timeout") == "20000"


# --- a peer that vanishes ---------------------------------------------------------------------

#: How long the vanished peer's statement may take to fail: the keepalives' and the TCP user
#: timeout's 20 seconds, with room for a loaded runner. An unbounded connection is still waiting.
VANISHED_WITHIN_S = 45


def _docker(*args: str, timeout: float = 120) -> str:
    done = subprocess.run(
        ["docker", *args], check=True, capture_output=True, text=True, timeout=timeout
    )
    return done.stdout.strip()


@pytest.fixture
def vanishing_peer() -> Iterator[tuple[str, str]]:
    """A throwaway Postgres on the default bridge: its container name and its address."""
    if shutil.which("docker") is None:
        if os.environ.get("CI") == "true":
            pytest.fail("the vanished-peer test needs docker")
        pytest.skip("the vanished-peer test needs docker")
    name = f"oaf-orch69-peer-{uuid.uuid4().hex[:10]}"
    _docker("run", "-d", "--rm", "--name", name, "-e", "POSTGRES_PASSWORD=postgres", "postgres:16")
    try:
        address = _docker("inspect", "-f", "{{.NetworkSettings.Networks.bridge.IPAddress}}", name)
        deadline = time.monotonic() + 60
        while True:
            ready = subprocess.run(
                ["docker", "exec", name, "pg_isready", "-U", "postgres", "-h", "127.0.0.1"],
                capture_output=True,
                timeout=30,
            )
            if ready.returncode == 0:
                break
            if time.monotonic() > deadline:
                pytest.fail("the throwaway Postgres did not become ready")
            time.sleep(0.5)
        yield name, address
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, timeout=60)


def test_a_peer_that_vanishes_mid_statement_fails_it_within_the_bound(vanishing_peer) -> None:
    """The case glue#72 found, at the socket: the statement is sent, then the peer's address goes
    away without a FIN or a reset. With the worker's options the statement fails (measured on
    the runner host: 20.6 s); with none it was still waiting after 120 s. Run on a thread so a
    connection that never answers cannot hold the test."""
    name, address = vanishing_peer
    options = worker_main.worker_connect_args(Settings(worker_name="oaf-orchestrator-worker-69"))
    conn = psycopg.connect(
        host=address, port=5432, user="postgres", password="postgres", dbname="postgres", **options
    )
    outcome: dict[str, object] = {}

    def statement() -> None:
        started = time.monotonic()
        try:
            conn.execute("SELECT pg_sleep(30)")
            outcome["answer"] = "returned"
        except psycopg.OperationalError:
            outcome["answer"] = "raised"
        outcome["took"] = time.monotonic() - started

    waiting = threading.Thread(target=statement, daemon=True)
    waiting.start()
    time.sleep(1)  # the statement is on the wire
    _docker("network", "disconnect", "bridge", name)
    waiting.join(timeout=VANISHED_WITHIN_S)
    assert outcome.get("answer") == "raised", f"still waiting after {VANISHED_WITHIN_S} s"
    took = outcome["took"]
    assert isinstance(took, float) and took < VANISHED_WITHIN_S


# --- a cut connection ---------------------------------------------------------------------------


def _kit(app_engine, engine, **overrides):
    options = {
        "poll_s": 0.05,
        "renew_every_s": RENEW_EVERY_S,
        "lease_s": LEASE_S,
        "renew_timeout_s": RENEW_TIMEOUT_S,
        "lease_margin_s": MARGIN_S,
    }
    return wiring(app_engine, engine, **{**options, **overrides})


async def test_a_connection_cut_under_a_stream_read_costs_the_run_nothing(
    app_engine, proxied_engine, proxy: PeerProxy, rows: Rows, mint: str, su
) -> None:
    """The cut lands while ``advance``'s first statement (``_PAST_LIMIT``) is in flight. The worker
    reconnects: the run keeps its claim, the lease is renewed again after the cut, and the loop is
    still running."""
    caller = rows.credential("session")
    kit = _kit(app_engine, proxied_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    worker = Watched(kit.worker)
    async with serving(LOOP_SETTINGS, worker) as loop:
        await until(lambda: row_of(su, run.id)[0] == "running", 10, "the run started")
        _, fencing, _ = row_of(su, run.id)
        proxy.cut_on(b"past_run_time")
        await until(lambda: proxy.cuts == 1, 10, "the statement crossed the proxy")
        cut_at = su.execute("SELECT now()").fetchone()[0]
        # Renewed after the cut: A74 sets the lease 30 s past the moment it ran.
        await until(
            lambda: (
                row_of(su, run.id)[2] is not None
                and su.execute(
                    "SELECT %s::timestamptz > %s::timestamptz + interval '30 seconds'",
                    (row_of(su, run.id)[2], cut_at),
                ).fetchone()[0]
            ),
            10,
            "the lease was renewed after the cut",
        )
        assert not loop.done()
        assert row_of(su, run.id)[:2] == ("running", fencing)
        assert worker.given_up == 0


# --- the heartbeat stops the drive ----------------------------------------------------------------


async def _driving(kit, run_id: str, su):
    """Claim ``run_id`` and drive it on a task of its own: the claim, and the task."""
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run_id
    driving = asyncio.create_task(kit.worker.drive(active))
    await until(lambda: row_of(su, run_id)[0] == "running", 10, "the run started")
    return active, driving


async def _ends(driving: asyncio.Task[None], within_s: float) -> None:
    """The drive stopped advancing and finished its run end; any error it raised is fine."""
    with contextlib.suppress(Exception):
        await asyncio.wait_for(driving, timeout=within_s)
    assert driving.done(), "the drive kept advancing after the claim was given up"


async def _abandoned(active, driving, su, run_id: str, fencing: int) -> None:
    """The claim was abandoned, the drive ended, and nothing was written to the run."""
    await until(lambda: active.abandoned, GIVE_UP_WITHIN_S, "the claim was abandoned")
    assert active.verdict is None and not active.parked
    await _ends(driving, 15)
    assert row_of(su, run_id)[:2] == ("running", fencing), "an uncertain claim wrote an outcome"


async def test_a_renewal_cut_in_flight_leaves_the_run_to_a_later_claim(
    app_engine, proxied_engine, proxy: PeerProxy, rows: Rows, mint: str, su
) -> None:
    """Round 2: a renewal that fails is not an outcome. The claim is abandoned with nothing
    written; once the lease lapses the reaper requeues the run, and the next claim finishes it."""
    caller = rows.credential("session")
    kit = _kit(app_engine, proxied_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    su.execute(
        "UPDATE m09_orchestrator.runs SET max_attempts = 2 WHERE id = %s", (as_uuid(run.id),)
    )
    active, driving = await _driving(kit, run.id, su)
    fencing = active.claim.fencing
    proxy.cut_on(b"renew_run_lease")
    await until(lambda: proxy.cuts == 1, 10, "the renewal crossed the proxy")
    await _abandoned(active, driving, su, run.id, fencing)

    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (as_uuid(run.id),),
    )
    reaped = await kit.worker.reap_expired()
    assert [(r.run_id, r.outcome) for r in reaped] == [(run.id, "requeued")]
    again, finishing = await _driving(kit, run.id, su)
    assert again.claim.attempt == 2 and again.claim.fencing > fencing
    await kit.service.append_events(
        again.ctx,
        again.run_id,
        again.claim.fencing,
        [RunEventIn(type="run.engine.finished", payload={})],
    )
    await _ends(finishing, 15)
    assert row_of(su, run.id)[0] == "succeeded"


async def test_a_renewal_stuck_behind_a_lock_stops_the_drive_inside_the_lease(
    app_engine, proxied_engine, rows: Rows, mint: str, su
) -> None:
    """Round 1: with only the connection's 60-second statement timeout, a renewal waiting on a
    lock on the run's row sat past the lease. Its own bound runs out while the lock is still
    held, and the claim is abandoned."""
    caller = rows.credential("session")
    kit = _kit(app_engine, proxied_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    active, driving = await _driving(kit, run.id, su)
    url, _ = _require_database()
    with psycopg.connect(url) as holder:  # not autocommit: the lock lasts until rollback
        holder.execute(
            "SELECT 1 FROM m09_orchestrator.runs WHERE id = %s FOR UPDATE", (as_uuid(run.id),)
        )
        await until(lambda: active.abandoned, GIVE_UP_WITHIN_S, "the claim was abandoned")
        holder.rollback()
    await _abandoned(active, driving, su, run.id, active.claim.fencing)


async def test_a_renewal_wait_never_runs_past_the_held_lease(
    app_engine, proxied_engine, proxy: PeerProxy, rows: Rows, mint: str, su
) -> None:
    """Round 2: the wait for a renewal is capped at the time the claim is held, less the margin
    -- here 2 - 0.5 - 0.1 - 0.5, about 0.9 s -- however long ``renew_timeout_s`` + 1 (1.4 s)
    would allow. One renewal's answer is held 1.15 s: past the cap, so the claim is abandoned.
    Uncapped, the late answer would be taken and the renewals would carry on."""
    caller = rows.credential("session")
    kit = _kit(app_engine, proxied_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    active, driving = await _driving(kit, run.id, su)
    await asyncio.sleep(1.0)  # renewals on time: the claim holds
    assert not active.abandoned and active.verdict is None
    proxy.delay_reply_to(b"renew_run_lease", 1.15)
    await until(lambda: proxy.delayed == 1, 10, "a renewal crossed the proxy")
    await _abandoned(active, driving, su, run.id, active.claim.fencing)


async def test_a_refused_renewal_stops_the_drive_before_its_reason_is_known(
    app_engine, worker_engine, rows: Rows, mint: str, su, monkeypatch
) -> None:
    """Round 2: from the moment A74 refuses the renewal, nothing is advanced -- not while the
    heartbeat is still asking whether the run is waiting. The refusal is a newer generation the
    superuser writes; the answer "not waiting" is definite, so the claim ends ``lease_lost``."""
    caller = rows.credential("session")
    kit = _kit(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    advance = kit.worker.advance
    # A pass that began after the refusal and still read the run. A pass already reading when the
    # refusal landed is allowed to finish; the next one must stop at once.
    advanced_after_refusal = [0]
    asked = asyncio.Event()

    async def counted(active):
        refused = active.suspect
        more = await advance(active)
        if refused and more:
            advanced_after_refusal[0] += 1
        return more

    async def slow_answer(_active):
        asked.set()
        await asyncio.sleep(0.6)
        return False

    monkeypatch.setattr(kit.worker, "advance", counted)
    monkeypatch.setattr(kit.worker, "_waiting_or_raise", slow_answer)
    active, driving = await _driving(kit, run.id, su)
    su.execute(
        "UPDATE m09_orchestrator.runs SET fencing = fencing + 1 WHERE id = %s", (as_uuid(run.id),)
    )
    await until(asked.is_set, GIVE_UP_WITHIN_S, "the heartbeat asked whether the run waits")
    await until(lambda: active.verdict is not None, 5, "the refusal was settled")
    assert advanced_after_refusal[0] == 0, "the drive advanced while the refusal was settled"
    assert active.verdict == ("failed", "lease_lost", None) and not active.abandoned
    await _ends(driving, 10)


@pytest.mark.parametrize("how", ["unanswered", "cut"])
async def test_an_unsettled_refusal_abandons_the_claim(
    app_engine, proxied_engine, proxy: PeerProxy, rows: Rows, mint: str, su, monkeypatch, how
) -> None:
    """Round 1 and 2: after a refused renewal, the waiting question has its own one-second bound;
    unanswered in time, or failed on a lost connection, the claim is abandoned -- neither parked
    nor ended -- and the drive stops."""
    caller = rows.credential("session")
    kit = _kit(app_engine, proxied_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    if how == "unanswered":

        async def never(_active):
            await asyncio.sleep(30)
            return True

        monkeypatch.setattr(kit.worker, "_waiting_or_raise", never)
    active, driving = await _driving(kit, run.id, su)
    if how == "cut":
        proxy.cut_on(b"SELECT status, fencing FROM m09_orchestrator.runs")
    refused_at = time.monotonic()
    su.execute(
        "UPDATE m09_orchestrator.runs SET fencing = fencing + 1 WHERE id = %s", (as_uuid(run.id),)
    )
    await until(lambda: active.abandoned, GIVE_UP_WITHIN_S, "the claim was abandoned")
    if how == "unanswered":
        # The heartbeat's own one-second bound, not the drive's backstop a second later: one
        # renewal interval, the bound, and slack well short of the backstop's two seconds.
        assert time.monotonic() - refused_at < RENEW_EVERY_S + 1.0 + 0.6
    await _abandoned(active, driving, su, run.id, active.claim.fencing + 1)


async def test_any_failure_of_the_heartbeat_abandons_the_claim(
    app_engine, worker_engine, rows: Rows, mint: str, su, monkeypatch
) -> None:
    """Whatever the heartbeat trips on, the task ends with the claim abandoned and the drive
    stopped -- never by dying with the run still being advanced, and never with a failed run."""
    caller = rows.credential("session")
    kit = _kit(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())

    async def broken(_active, _wait_s):
        raise RuntimeError("a defect in the renewal")

    monkeypatch.setattr(kit.worker, "_renew_within", broken)
    active, driving = await _driving(kit, run.id, su)
    await _abandoned(active, driving, su, run.id, active.claim.fencing)


# --- a database gone for longer than the lease ---------------------------------------------------


async def test_a_database_gone_past_the_lease_costs_the_claim_and_the_run_is_claimed_again(
    app_engine, proxied_engine, proxy: PeerProxy, rows: Rows, mint: str, su
) -> None:
    """Issue 69's *done when*: the worker gives the claim up within the lease, keeps claiming,
    and once the reaper has requeued the run it claims it again -- the next attempt, at a new
    generation."""
    caller = rows.credential("session")
    kit = _kit(app_engine, proxied_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    su.execute(
        "UPDATE m09_orchestrator.runs SET max_attempts = 2 WHERE id = %s", (as_uuid(run.id),)
    )
    worker = Watched(kit.worker)
    async with serving(LOOP_SETTINGS, worker) as loop:
        await until(lambda: row_of(su, run.id)[0] == "running", 10, "the run started")
        _, fencing, _ = row_of(su, run.id)

        proxy.refusing = True
        proxy.cut_now()
        lost_at = time.monotonic()
        # ``>= 1``: once the claim is given up the loop keeps asking for runs, and every refused
        # claim counts too.
        await until(lambda: worker.given_up >= 1, LEASE_S + 5, "the worker gave the claim up")
        assert time.monotonic() - lost_at <= LEASE_S + 5
        assert not loop.done(), "the claim loop stopped"
        # Nothing reached the run while the database was unreachable.
        assert row_of(su, run.id)[:2] == ("running", fencing)

        # The database is back; the run's 30-second lease is moved into the past rather than
        # waited out, as the reaper's own tests do.
        proxy.refusing = False
        su.execute(
            "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
            "WHERE id = %s",
            (as_uuid(run.id),),
        )
        await until(
            lambda: row_of(su, run.id)[0] == "running" and row_of(su, run.id)[1] > fencing,
            2 * REAP_EVERY_S + 5,
            "the requeued run was claimed again",
        )
        assert not loop.done()
        attempt = su.execute(
            "SELECT attempt FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(run.id),)
        ).fetchone()
        assert attempt is not None and attempt[0] == 2
