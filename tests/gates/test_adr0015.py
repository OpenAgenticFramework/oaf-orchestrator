# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""ADR 0015's gates 1, 3 and 4, against M9's event store as built.

* **Gate 4** -- few writers on few runs at 200 events/s, on the target disk -- is measured here
  through the box's real write path (``RunService.append_events``: the claim's run credential, the
  fenced check, ``insert_events`` in the state transaction, the ``run_seq`` row locked to the
  commit), with 2-4 writer processes on 1-2 runs. Its clauses: the writers held at least 190/s of
  the 200/s asked; every acknowledged event is stored, ``seq`` contiguous; and **no state
  transaction carried a ``NOTIFY``** (writer contract rules 1 and 5), read from the statements the
  writers actually sent. If one event per transaction does not hold 190/s, the same load is measured
  batched per rule 4 (four events of one transition per transaction), as the ADR allows.
* **Gate 1** -- listener loss on a quiet host, with the coalescer at ``synchronous_commit=off``
  (scenario R2). Writer processes append through the box's real path with their own coalescer;
  two API processes (``api_proc``, stand-ins for two pods) each hold their one ``LISTEN``
  connection and serve the real ``streamRunEvents``; SSE clients read the stream as a browser
  does. Ten seconds in, both listeners are killed from the database side. Its clauses: exactly one
  listener per API process; both killed and both back; p95 write-to-client latency at most 1 s
  with the writers holding 95 % of the rate; every client got every stored event of its run
  exactly once, in order. It prints ``deliveries over 1 s`` and the listeners' deaf time. With the
  coalescer planted out (``no_coalescer``) only the 2 s backstop delivers, and the latency clause
  fails.
* **Gate 3** -- failover epoch handling -- stays deferred until an install runs a promotable replica
  (ADR 0015 gate 3).
"""

import asyncio
import contextlib
import multiprocessing
import socket
import time
import uuid
from typing import Any

import httpx
import psycopg
import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.events.hub import LISTENER_APPLICATION
from tests.dbfixtures import Credential, Rows
from tests.gates.api_proc import api_entry
from tests.gates.harness import (
    GateViolation,
    WriterJob,
    quick,
    record,
    start_runs,
    writer_entry,
)
from tests.gates.worker_proc import build
from tests.sse_client import frames

TARGET = 200.0
FLOOR = 190.0
DURATION_S = 10.0


G1_TARGET = 200.0
G1_WRITERS = 8
G1_RUNS = 4
G1_CLIENTS_PER_RUN = 3
G1_API = 2
G1_DURATION_S = 20.0
G1_KILL_AT_S = 10.0
G1_P95_MS = 1000.0


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _listeners(su: psycopg.Connection) -> int:
    row = su.execute(
        "SELECT count(*) FROM pg_stat_activity WHERE application_name = %s",
        (LISTENER_APPLICATION,),
    ).fetchone()
    assert row is not None
    return int(row[0])


def _kill_listeners(su: psycopg.Connection) -> int:
    rows = su.execute(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = %s",
        (LISTENER_APPLICATION,),
    ).fetchall()
    return sum(1 for row in rows if row[0])


class _Client:
    """One SSE client: reads its run's stream, resumes with ``Last-Event-ID`` if it is cut."""

    def __init__(self, base: str, run_id: str, headers: dict[str, str]) -> None:
        self.base = base
        self.path = f"/v1/runs/{run_id}/events/stream"
        self.headers = headers
        self.seqs: list[int] = []
        self.latencies: list[float] = []
        #: (receive time, latency) of every delivery over 1 s, to say when they happened.
        self.late: list[tuple[float, float]] = []
        self.reconnects = 0
        self.problems: list[str] = []
        self.ready = asyncio.Event()

    async def run(self) -> None:
        async with httpx.AsyncClient(
            base_url=self.base, timeout=httpx.Timeout(None, connect=10)
        ) as client:
            while True:
                headers = dict(self.headers)
                if self.seqs:
                    headers["Last-Event-ID"] = f"1.{self.seqs[-1]}"
                try:
                    async with client.stream("GET", self.path, headers=headers) as response:
                        if response.status_code != 200:
                            self.problems.append(f"status {response.status_code}")
                            return
                        async for frame in frames(response):
                            if frame.retry is not None:
                                self.ready.set()
                                continue
                            if frame.event == "reset" or frame.id is None:
                                self.problems.append(f"unexpected frame {frame.event}")
                                continue
                            now = time.time()
                            self.seqs.append(int(frame.id.partition(".")[2]))
                            stamp = frame.json().get("payload", {}).get("t")
                            if isinstance(stamp, int | float):
                                self.latencies.append(now - stamp)
                                if now - stamp > 1.0:
                                    self.late.append((now, now - stamp))
                except (httpx.HTTPError, OSError):
                    pass
                self.reconnects += 1
                await asyncio.sleep(0.3)


async def test_gate_1_listener_loss_quiet_host(
    app_engine: AsyncEngine, su: psycopg.Connection, rows: Rows, caller: Credential, outside
) -> None:
    """Scenario R2: both API processes' listeners killed mid-stream, nothing lost, p95 <= 1 s."""
    duration = 8.0 if quick() else G1_DURATION_S
    kill_at = 4.0 if quick() else G1_KILL_AT_S
    token = rows.service("api")
    headers = {"Authorization": f"Service {token}", **caller.behalf()}
    ctx = multiprocessing.get_context("spawn")
    stats_out = ctx.Queue()
    stop_apis = ctx.Event()
    ports = [_free_port() for _ in range(G1_API)]
    apis = [
        ctx.Process(target=api_entry, args=(port, stats_out, stop_apis), daemon=True)
        for port in ports
    ]
    for proc in apis:
        proc.start()
    worker, _runner, _services, engines = build(autostart=False)
    claims: list[Any] = []
    clients: list[_Client] = []
    tasks: list[asyncio.Task[None]] = []
    writers: list[Any] = []
    problems: list[str] = []
    numbers: dict[str, Any] = {}
    try:
        async with httpx.AsyncClient(timeout=2) as probe:
            for port in ports:
                for _ in range(300):
                    with contextlib.suppress(httpx.HTTPError):
                        if (await probe.get(f"http://127.0.0.1:{port}/healthz")).status_code == 200:
                            break
                    await asyncio.sleep(0.1)
                else:
                    raise RuntimeError(f"setup: API process on {port} did not start")
        for _ in range(100):
            if await asyncio.to_thread(_listeners, su) == G1_API:
                break
            await asyncio.sleep(0.1)

        script = {"actions": [{"kind": "succeed"}], "max_attempts": 1}
        ids = await start_runs(app_engine, caller, [script] * G1_RUNS)
        for _ in ids:
            active = await worker.claim_and_start()
            assert active is not None and active.run_id in ids, "setup: claimed another run"
            claims.append(active)

        for i, claim in enumerate(claims):
            for j in range(G1_CLIENTS_PER_RUN):
                port = ports[(i * G1_CLIENTS_PER_RUN + j) % G1_API]
                clients.append(_Client(f"http://127.0.0.1:{port}", claim.run_id, headers))
        # The claim each client reads, in the clients' order.
        per_client = [cl for cl in claims for _ in range(G1_CLIENTS_PER_RUN)]
        tasks = [asyncio.create_task(client.run()) for client in clients]
        await asyncio.wait_for(asyncio.gather(*(c.ready.wait() for c in clients)), 30)
        # Exactly one LISTEN connection per process, with every client subscribed.
        numbers["listeners"] = await asyncio.to_thread(_listeners, su)
        if numbers["listeners"] != G1_API:
            problems.append(f"{numbers['listeners']} listeners for {G1_API} API processes")

        start_at = time.time() + 2.0
        out = ctx.Queue()
        for i in range(G1_WRITERS):
            claim = claims[i % G1_RUNS]
            job = WriterJob(
                tenant_id=claim.ctx.tenant_id,
                run_id=claim.run_id,
                token=claim.claim.run_token.get_secret_value(),
                fencing=claim.claim.fencing,
                rate=G1_TARGET / G1_WRITERS,
                batch=1,
                start_at=start_at,
                duration_s=duration,
                coalesce=True,
            )
            proc = ctx.Process(target=writer_entry, args=(job, out), daemon=True)
            proc.start()
            writers.append(proc)

        await asyncio.sleep(max(0.0, start_at + kill_at - time.time()))
        killed_wall = time.time()
        killed_at = time.monotonic()
        numbers["killed"] = await asyncio.to_thread(_kill_listeners, su)
        back = None
        while time.monotonic() - killed_at < 15:
            if await asyncio.to_thread(_listeners, su) == G1_API:
                back = time.monotonic() - killed_at
                break
            await asyncio.sleep(0.01)
        numbers["reconnected_ms"] = None if back is None else round(back * 1000, 1)
        if numbers["killed"] != G1_API:
            problems.append(f"killed {numbers['killed']} listeners, expected {G1_API}")
        if back is None:
            problems.append("the listeners did not come back within 15 s")

        results = [await asyncio.to_thread(out.get, True, duration + 120) for _ in writers]
        acked = sum(r["acked"] for r in results)
        rate = acked / max(r["elapsed"] for r in results)

        stored: dict[str, list[int]] = {}
        deadline = time.monotonic() + 15
        while True:
            for claim in claims:
                found = su.execute(
                    "SELECT seq FROM m09_orchestrator.run_events WHERE run_id = %s ORDER BY seq",
                    (uuid.UUID(claim.run_id.partition("_")[2]),),
                ).fetchall()
                stored[claim.run_id] = [int(row[0]) for row in found]
            behind = [
                c
                for c, claim in zip(clients, per_client, strict=True)
                if len(c.seqs) < len(stored[claim.run_id])
            ]
            if not behind or time.monotonic() > deadline:
                break
            await asyncio.sleep(0.25)

        latencies = sorted(lat for c in clients for lat in c.latencies)
        p95 = latencies[int(len(latencies) * 0.95) - 1] * 1000 if latencies else None
        over = sum(1 for lat in latencies if lat > 1.0)
        numbers.update(
            rate=f"{rate:.1f}/s",
            acked=acked,
            deliveries=len(latencies),
            p50_ms=round(latencies[len(latencies) // 2] * 1000, 1) if latencies else None,
            p95_ms=None if p95 is None else round(p95, 1),
            max_ms=round(latencies[-1] * 1000, 1) if latencies else None,
            over_1s=over,
            reconnects=sum(c.reconnects for c in clients),
        )
        # When the late deliveries were received, in seconds after the kill.
        late = sorted(round(at - killed_wall, 2) for c in clients for at, _lat in c.late)
        if late:
            numbers["late_after_kill_s"] = f"{late[0]}..{late[-1]}"
        if rate < 0.95 * G1_TARGET:
            problems.append(f"writers held {rate:.1f}/s of {G1_TARGET:.0f}/s")
        if p95 is None or p95 > G1_P95_MS:
            problems.append(
                f"latency p95 {None if p95 is None else round(p95, 1)} ms over "
                f"{G1_P95_MS:.0f} ms ({over} over 1 s)"
            )
        incomplete = 0
        for client, claim in zip(clients, per_client, strict=True):
            want = stored[claim.run_id]
            if want != list(range(1, len(want) + 1)):
                problems.append(f"{claim.run_id}: stored seqs not contiguous")
            if client.seqs != want or client.problems:
                incomplete += 1
        numbers["complete"] = f"{len(clients) - incomplete}/{len(clients)}"
        if incomplete:
            problems.append(f"{incomplete} client(s) missed, repeated or reordered events")
    finally:
        for task in tasks:
            task.cancel()
        for task in tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        for proc in writers:
            proc.join(10)
        stop_apis.set()
        deaf: list[Any] = []
        for _ in apis:
            with contextlib.suppress(Exception):
                deaf.append(await asyncio.to_thread(stats_out.get, True, 20))
        for proc in apis:
            proc.join(10)
            if proc.is_alive():
                proc.kill()
        for claim in claims:
            await worker._stop_heartbeat(claim)
        for engine in engines:
            await engine.dispose()
    numbers["listener_deaf_ms"] = sorted(ms for d in deaf for ms in d["deaf_ms"])
    record("gate_1_listener_loss", "FAIL" if problems else "PASS", **numbers)
    if problems:
        raise GateViolation("gate 1: " + "; ".join(problems) + f" {numbers}")


def test_gate_3_failover_epoch() -> None:
    """Deferred by ADR 0015 itself until an install runs a promotable replica."""
    record("gate_3_failover_epoch", "DEFERRED")
    pytest.skip("deferred: ADR 0015 gate 3 waits for an install with a promotable replica")


async def _measure(
    app_engine: AsyncEngine,
    caller: Any,
    su: psycopg.Connection,
    writers: int,
    runs: int,
    batch: int,
) -> dict[str, Any]:
    """``writers`` processes over ``runs`` claimed runs, ``TARGET`` events/s between them."""
    worker, _runner, _services, engines = build(autostart=False)
    claims = []
    try:
        # One attempt: once its writers are done and its lease runs out, a worker's reaper fails
        # the run rather than queueing it for a later claim.
        script = {"actions": [{"kind": "succeed"}], "max_attempts": 1}
        ids = await start_runs(app_engine, caller, [script] * runs)
        for _ in ids:
            active = await worker.claim_and_start()
            assert active is not None and active.run_id in ids, "setup: claimed another run"
            claims.append(active)
        start_at = time.time() + 3.0
        ctx = multiprocessing.get_context("spawn")
        out = ctx.Queue()
        procs = []
        for i in range(writers):
            claim = claims[i % runs]
            job = WriterJob(
                tenant_id=claim.ctx.tenant_id,
                run_id=claim.run_id,
                token=claim.claim.run_token.get_secret_value(),
                fencing=claim.claim.fencing,
                rate=TARGET / writers,
                batch=batch,
                start_at=start_at,
                duration_s=DURATION_S,
            )
            proc = ctx.Process(target=writer_entry, args=(job, out), daemon=True)
            proc.start()
            procs.append(proc)
        results = [await asyncio.to_thread(out.get, True, DURATION_S + 120) for _ in procs]
        for proc in procs:
            proc.join(10)
    finally:
        for claim in claims:
            await worker._stop_heartbeat(claim)
        for engine in engines:
            await engine.dispose()
    acked = sum(r["acked"] for r in results)
    elapsed = max(r["elapsed"] for r in results)
    trips = sorted(t for r in results for t in r["trips"])
    stored_ok = True
    for claim in claims:
        rows = su.execute(
            "SELECT count(*), min(seq), max(seq) FROM m09_orchestrator.run_events "
            "WHERE run_id = %s",
            (uuid.UUID(claim.run_id.partition("_")[2]),),
        ).fetchone()
        assert rows is not None
        count, low, high = rows
        stored_ok = stored_ok and count == high - low + 1
    logged = su.execute(
        "SELECT count(*) FROM m09_orchestrator.run_events WHERE type = 'run.log.appended' "
        "AND run_id = ANY(%s)",
        ([uuid.UUID(c.run_id.partition("_")[2]) for c in claims],),
    ).fetchone()
    assert logged is not None
    return {
        "rate": acked / elapsed,
        "acked": acked,
        "stored": int(logged[0]),
        "contiguous": stored_ok,
        "p95_ms": round(trips[int(len(trips) * 0.95) - 1] * 1000, 1) if trips else None,
        "notifies": sum(len(r["notifies"]) for r in results),
    }


async def test_gate_4_few_writers_200_per_second(
    app_engine: AsyncEngine, su: psycopg.Connection, caller, outside
) -> None:
    """2 writers on 1 run, then 4 writers on 2 runs, 200 events/s for 10 s each."""
    problems: list[str] = []
    lines = []
    for writers, runs in ((2, 1), (4, 2)):
        held = None
        for batch in (1, 4):
            found = await _measure(app_engine, caller, su, writers, runs, batch)
            lines.append(
                f"{writers}w/{runs}r batch={batch} rate={found['rate']:.1f}/s "
                f"p95={found['p95_ms']}ms acked={found['acked']} stored={found['stored']} "
                f"contiguous={found['contiguous']} notifies={found['notifies']}"
            )
            if found["notifies"]:
                problems.append(f"{writers}w/{runs}r: {found['notifies']} NOTIFY in state txns")
            if found["stored"] != found["acked"] or not found["contiguous"]:
                problems.append(f"{writers}w/{runs}r: stored {found['stored']} of {found['acked']}")
            if found["rate"] >= FLOOR:
                held = batch
                break
        if held is None:
            problems.append(f"{writers}w/{runs}r: under {FLOOR:.0f}/s unbatched and batched")
    record("gate_4_few_writers", "FAIL" if problems else "PASS", detail=" | ".join(lines))
    if problems:
        raise GateViolation("gate 4: " + "; ".join(problems) + " [" + " | ".join(lines) + "]")
