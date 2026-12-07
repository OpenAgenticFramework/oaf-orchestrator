# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The gate suites' harness: worker processes, starting runs, the reaper's liveness, and verdicts.

**The reaper is the production one.** Every worker process runs ``worker_main._loop``, whose lease
reaper sweeps A21 on the worker's own login every ``OAF_REAP_EVERY_S`` (oaf-orchestrator#54); the
harness runs no reaper of its own. Until oaf-orchestrator#77 it did, as ``oaf_maint``, which A21 has
refused since 0003j, and the worker processes' own reaper died after its first pass on a missing
setting -- so the gates that needed a reaper failed, and those that only needed it to be *there*
(gate (b): a live worker's run is never reaped) passed against none. :func:`reaper_liveness` now
makes that a violation: a gate run with workers fails unless their sweeps were seen throughout.

**Verdicts are taken on ``executions``**, not on effects, as ADR 0013 takes them: an idempotent
target hides a double execution that the effect count never shows. Every assertion that is an
invariant raises :class:`GateViolation`, whose text starts ``GATE VIOLATION``, so that gate (f)
can tell a suite that failed on its invariant from one that failed to run at all.
"""

import asyncio
import multiprocessing
import os
import time
import uuid
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, StartRunRequest
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.diagnostic.definition import DIAGNOSTIC_DEFINITION, with_diagnostic
from oaf_orchestrator.runs.service import RunService
from tests.db.support import ScopedIdentity
from tests.dbfixtures import Credential
from tests.fakes import DIAGNOSTIC_IMAGE, CallLog, StubAgents
from tests.gates.workflows import GateWorkflows

__all__ = [
    "GateViolation",
    "WorkerPool",
    "check",
    "quick",
    "reaper_liveness",
    "reaps_of",
    "record",
    "start_runs",
    "wait_terminal",
]

TERMINAL = ("succeeded", "failed", "cancelled", "timed_out")


class GateViolation(AssertionError):
    """An ADR gate's invariant did not hold."""

    def __init__(self, message: str) -> None:
        super().__init__(f"GATE VIOLATION: {message}")


def quick() -> bool:
    """``OAF_GATE_QUICK=1``: the smallest schedule that still catches its planted fault, for the
    sub-runs gate (f) makes. Never set for the run whose results are recorded."""
    return os.environ.get("OAF_GATE_QUICK") == "1"


def record(gate: str, verdict: str, **numbers: Any) -> None:
    """One line per gate in ``OAF_GATE_RESULTS``, if set: what the result file is built from."""
    path = os.environ.get("OAF_GATE_RESULTS")
    if not path:
        return
    mutation = os.environ.get("OAF_GATE_MUTATION") or "none"
    detail = " ".join(f"{k}={v}" for k, v in numbers.items())
    stamp = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    with Path(path).open("a") as out:
        out.write(f"{stamp} {gate} mutation={mutation} {verdict} {detail}\n")


# --- worker processes ---------------------------------------------------------------------------


def _worker_entry() -> None:
    from tests.gates.worker_proc import main

    main()


@dataclass
class Life:
    """One worker process's life, on this process's monotonic clock."""

    pid: int
    began: float
    ended: float | None = None

    def seconds(self) -> float:
        return (self.ended if self.ended is not None else time.monotonic()) - self.began


@dataclass
class WorkerPool:
    """``n`` worker processes, restarted when one dies -- a container's restart policy."""

    n: int
    restart: bool = True
    procs: list[Any] = field(default_factory=list)
    deaths: int = 0
    #: Every process this pool started, by pid, for :func:`reaper_liveness`.
    lives: dict[int, Life] = field(default_factory=dict)
    _task: "asyncio.Task[None] | None" = None

    def _spawn(self) -> Any:
        proc = multiprocessing.get_context("spawn").Process(target=_worker_entry, daemon=True)
        proc.start()
        self.lives[proc.pid] = Life(pid=proc.pid, began=time.monotonic())
        return proc

    def _ended(self, proc: Any) -> None:
        life = self.lives.get(proc.pid)
        if life is not None and life.ended is None:
            life.ended = time.monotonic()

    async def __aenter__(self) -> "WorkerPool":
        self.start()
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.stop()

    def start(self) -> None:
        self.procs = [self._spawn() for _ in range(self.n)]
        self._task = asyncio.create_task(self._supervise())

    async def _supervise(self) -> None:
        while True:
            await asyncio.sleep(0.2)
            for i, proc in enumerate(self.procs):
                if not proc.is_alive():
                    self._ended(proc)
                    self.deaths += 1
                    if self.restart:
                        self.procs[i] = self._spawn()

    def kill_all(self) -> None:
        """``SIGKILL`` every worker and stop restarting them: the platform is down."""
        self.restart = False
        for proc in self.procs:
            if proc.is_alive():
                proc.kill()
        for proc in self.procs:
            proc.join(10)
            self._ended(proc)

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        for proc in self.procs:
            if proc.is_alive():
                proc.terminate()
        end = time.monotonic() + 5
        for proc in self.procs:
            proc.join(max(0.0, end - time.monotonic()))
            if proc.is_alive():
                proc.kill()
                proc.join(5)
            self._ended(proc)


# --- the reaper's liveness ---------------------------------------------------------------------


def reap_every_s() -> float:
    """The worker processes' sweep interval: production's setting, read as they read it."""
    from tests.gates.worker_proc import gate_settings

    return gate_settings().reap_every_s


def reaper_liveness(su: psycopg.Connection, *pools: WorkerPool) -> list[str]:
    """The reaper was live while the gate's workers ran, or the violations that say it was not.

    Two rules, on the sweeps the worker processes recorded (``GateWorker.reap_expired``; one that
    raised records nothing):

    * at least one sweep returned during the gate: a reaper that is refused, or never scheduled,
      shows none;
    * every process that lived three intervals swept at least twice, and at most two passes short
      of one per interval (a database restart costs a pass or two): a reaper loop that died after
      its first pass shows one.
    """
    every = reap_every_s()
    counts = {
        int(pid): int(n)
        for pid, n in su.execute("SELECT pid, count(*) FROM oaf_gate.sweeps GROUP BY pid")
    }
    lives = [life for pool in pools for life in pool.lives.values()]
    problems: list[str] = []
    total = sum(counts.get(life.pid, 0) for life in lives)
    if total == 0:
        problems.append(
            f"reaper not live: no lease sweep returned in {len(lives)} worker process(es)"
        )
    for life in lives:
        span = life.seconds()
        if span < 3 * every:
            continue
        want = max(2, int(span // every) - 2)
        got = counts.get(life.pid, 0)
        if got < want:
            problems.append(
                f"reaper not live: worker {life.pid} lived {span:.0f} s and swept {got} time(s), "
                f"at least {want} expected every {every:g} s"
            )
    return problems


def reaps_of(su: psycopg.Connection, run_ids: list[str]) -> Counter[str]:
    """How many times the workers' sweeps reaped each of ``run_ids``."""
    rows = su.execute(
        "SELECT r, count(*) FROM oaf_gate.sweeps, unnest(reaped) AS r WHERE r = ANY(%s) GROUP BY r",
        (run_ids,),
    ).fetchall()
    return Counter({str(r): int(n) for r, n in rows})


def sweep_count(su: psycopg.Connection) -> int:
    row = su.execute("SELECT count(*) FROM oaf_gate.sweeps").fetchone()
    assert row is not None
    return int(row[0])


# --- runs ---------------------------------------------------------------------------------------


def service(app_engine: AsyncEngine) -> RunService:
    return RunService(
        engine=app_engine,
        identity=ScopedIdentity(log=CallLog()),
        agents=StubAgents(),
        descriptors=with_diagnostic((), DIAGNOSTIC_IMAGE),
        workflows=GateWorkflows(),
    )


async def start_runs(
    app_engine: AsyncEngine,
    caller: Credential,
    scripts: Iterable[dict[str, Any] | str],
) -> list[str]:
    """Queue one run per script, as an admin starts one (``startRun``): a diagnostic run for a
    script, a workflow run of version 1 for a gate workflow's id (``tests/gates/workflows.py``)."""
    runs = service(app_engine)
    ids: list[str] = []
    for script in scripts:
        if isinstance(script, str):
            request = StartRunRequest(
                definition=DefinitionRef(kind="workflow", id=script, version=1),
                input={"items": [{"n": 0}]},
                idempotency_key=f"gate-{uuid.uuid4().hex}",
            )
        else:
            request = StartRunRequest(
                definition=DIAGNOSTIC_DEFINITION,
                input=script,
                idempotency_key=f"gate-{uuid.uuid4().hex}",
            )
        run = await runs.start_run(caller.context(), request)
        ids.append(run.id)
    return ids


def plan(su: psycopg.Connection, run_id: str, point: str, fencing: int = 1) -> None:
    """Kill the process that holds ``run_id`` at ``point``, in the claim at ``fencing``."""
    su.execute(
        "INSERT INTO oaf_gate.plans (run_id, fencing, point) VALUES (%s, %s, %s)",
        (run_id, fencing, point),
    )


def statuses(su: psycopg.Connection, run_ids: list[str]) -> dict[str, tuple[Any, ...]]:
    found = su.execute(
        "SELECT id, status, status_reason, limit_hit, attempt, fencing "
        "FROM m09_orchestrator.runs WHERE id = ANY(%s)",
        ([uuid.UUID(r.partition("_")[2]) for r in run_ids],),
    ).fetchall()
    return {f"run_{row[0].hex}": tuple(row[1:]) for row in found}


async def wait_terminal(
    su: psycopg.Connection, run_ids: list[str], timeout_s: float
) -> dict[str, tuple[Any, ...]]:
    """Poll until every run is terminal; a run still going at the deadline is a violation (the
    ADR's "never stuck in running")."""
    deadline = time.monotonic() + timeout_s
    while True:
        found = statuses(su, run_ids)
        if len(found) == len(run_ids) and all(v[0] in TERMINAL for v in found.values()):
            return found
        if time.monotonic() > deadline:
            stuck = Counter(v[0] for v in found.values() if v[0] not in TERMINAL)
            raise GateViolation(f"runs not terminal after {timeout_s:.0f} s: {dict(stuck)}")
        await asyncio.sleep(0.5)


async def wait_for(
    su: psycopg.Connection, sql: str, params: tuple[Any, ...], timeout_s: float
) -> None:
    """Poll until ``sql`` answers true."""
    deadline = time.monotonic() + timeout_s
    while True:
        row = su.execute(sql, params).fetchone()
        if row is not None and row[0]:
            return
        if time.monotonic() > deadline:
            raise GateViolation(f"condition not reached in {timeout_s:.0f} s: {sql.split()[0:6]}")
        await asyncio.sleep(0.25)


def executions(su: psycopg.Connection, run_id: str) -> dict[int, int]:
    rows = su.execute(
        "SELECT step, count(*) FROM oaf_gate.executions WHERE run_id = %s GROUP BY step",
        (run_id,),
    ).fetchall()
    return {int(step): int(n) for step, n in rows}


def effect_calls(su: psycopg.Connection, run_id: str) -> dict[int, int]:
    rows = su.execute(
        "SELECT step, count(*) FROM oaf_gate.effect_calls WHERE run_id = %s GROUP BY step",
        (run_id,),
    ).fetchall()
    return {int(step): int(n) for step, n in rows}


def kills(su: psycopg.Connection, run_id: str) -> list[str]:
    rows = su.execute(
        "SELECT point FROM oaf_gate.kills WHERE run_id = %s ORDER BY at", (run_id,)
    ).fetchall()
    return [row[0] for row in rows]


def event_count(su: psycopg.Connection, run_id: str, type_: str) -> int:
    row = su.execute(
        "SELECT count(*) FROM m09_orchestrator.run_events WHERE run_id = %s AND type = %s",
        (uuid.UUID(run_id.partition("_")[2]), type_),
    ).fetchone()
    assert row is not None
    return int(row[0])


def check(
    su: psycopg.Connection,
    run_id: str,
    *,
    status: str,
    exec_expected: dict[int, int],
    effects_expected: dict[int, int],
    label: str,
) -> None:
    """The run's outcome, every step's ``executions`` and every side effect's raw call count, each
    exactly as the schedule allows."""
    found = statuses(su, [run_id])[run_id]
    if found[0] != status:
        raise GateViolation(f"{label}: {run_id} ended {found[:2]}, expected {status}")
    seen = executions(su, run_id)
    if seen != exec_expected:
        raise GateViolation(f"{label}: {run_id} executions {seen}, schedule allows {exec_expected}")
    calls = effect_calls(su, run_id)
    if calls != effects_expected:
        raise GateViolation(f"{label}: {run_id} effect calls {calls}, expected {effects_expected}")


# --- ADR 0015 gate 4: writer processes --------------------------------------------------------


@dataclass(frozen=True)
class WriterJob:
    """One writer process's share: its run, its claim, its rate. ``token`` is the claim's run
    credential; it reaches the child over ``multiprocessing``'s pipe, never on a command line."""

    tenant_id: str
    run_id: str
    token: str
    fencing: int
    rate: float
    batch: int
    start_at: float
    duration_s: float
    #: ADR 0015 gate 1: run this process's coalescer, as a production process does, and stamp
    #: each event with the time taken before its state transaction starts (the latency origin).
    coalesce: bool = False


def writer_entry(job: WriterJob, out: Any) -> None:
    """A box's ``appendRunEvents`` at a fixed rate, through the real service; reports how many
    events were acknowledged, the round trips, and every ``NOTIFY`` its statements carried."""
    asyncio.run(_write(job, out))


async def _write(job: WriterJob, out: Any) -> None:
    import re

    from oaf_kernel.contracts.m09_orchestrator import RunEventIn
    from pydantic import SecretStr
    from sqlalchemy import event

    from tests.dbfixtures import _engine_for
    from tests.gates import mutations
    from tests.gates.box import box_context

    mutations.apply(mutations.active())
    engine = _engine_for("oaf_app")
    notifies: list[str] = []
    pattern = re.compile(r"\bNOTIFY\b|pg_notify", re.IGNORECASE)

    def seen(_conn: Any, _cursor: Any, statement: str, *_rest: Any) -> None:
        if pattern.search(statement):
            notifies.append(statement.split()[0])

    event.listen(engine.sync_engine, "before_cursor_execute", seen)
    if job.coalesce:
        from oaf_orchestrator.events import coalescer

        coalescer.configure([engine])
    runs = service(engine)
    ctx = box_context(job.tenant_id, job.run_id, SecretStr(job.token))
    events = [RunEventIn(type="run.log.appended", payload={"line": "g4"})] * job.batch
    acked = 0
    trips: list[float] = []
    interval = job.batch / job.rate
    await asyncio.sleep(max(0.0, job.start_at - time.time()))
    began = time.time()
    k = 0
    while True:
        due = began + k * interval
        if due - began >= job.duration_s:
            break
        await asyncio.sleep(max(0.0, due - time.time()))
        t0 = time.perf_counter()
        if job.coalesce:
            stamp = time.time()
            events = [
                RunEventIn(type="run.log.appended", payload={"line": "g1", "t": stamp})
            ] * job.batch
        await runs.append_events(ctx, job.run_id, job.fencing, events)
        trips.append(time.perf_counter() - t0)
        acked += job.batch
        k += 1
    elapsed = time.time() - began
    if job.coalesce:
        from oaf_orchestrator.events import coalescer

        await coalescer.process_coalescer().aclose()
    await engine.dispose()
    out.put({"acked": acked, "elapsed": elapsed, "trips": trips, "notifies": notifies})
