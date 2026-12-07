# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""ADR 0013's conditions, (a)-(g), against M9's real engine: M9's permanent suite.

ADR 0013 accepted a small engine of our own on Postgres **conditionally**: it stands only while
these gates are green against the engine as built, and the Temporal fallback (owner decision D13)
is taken if they are not green by the end of the phase 2 milestone. So every test here drives the
real thing -- ``oaf.claim_run``, the lease and its renewal, ``oaf.claim_expired_runs``, the worker
loop and its run-end order, the fenced append, the operation ledger and A15 -- on the platform's
Postgres, with worker **processes** that are killed with ``SIGKILL``. What stands in is the box and
the outside world (``tests/gates/box.py`` says exactly how). The lease reaper is the worker
processes' own, on production's schedule, and every gate that runs workers also fails if it was not
live while they ran (``harness.reaper_liveness``, oaf-orchestrator#77).

Run alone: ``OAF_GATES=1 uv run pytest tests/gates -v``; each planted fault with
``OAF_GATE_MUTATION=<name>`` (``tests/gates/mutations.py``) must make its gate fail.
"""

import asyncio
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m09_orchestrator import (
    OperationIntent,
    OperationOutcome,
    PendingActionAnswer,
    RunEventIn,
)
from oaf_kernel.errors import ApiError
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.diagnostic.definition import with_diagnostic
from oaf_orchestrator.pending.service import PendingActionService
from tests.db.support import ScopedIdentity
from tests.dbfixtures import Credential, Rows
from tests.fakes import DIAGNOSTIC_IMAGE, CallLog
from tests.gates.box import GATE_SCHEMA, GATE_TABLES, KILL_POINTS, Outside, args_digest, box_context
from tests.gates.harness import (
    GateViolation,
    WorkerPool,
    check,
    effect_calls,
    event_count,
    executions,
    kills,
    plan,
    quick,
    reaper_liveness,
    reaps_of,
    record,
    start_runs,
    statuses,
    sweep_count,
    wait_for,
    wait_terminal,
)
from tests.gates.worker_proc import build
from tests.gates.workflows import CRASHING, SLOW_45, SLOW_90, TIMER, TIMER_FOR_S, workflow_exec
from tests.gates.workflows import STANDARD as WF_STANDARD

RECONCILE = "diag.effect.reconcile"
LOG = {"kind": "emit_log", "line": "gate"}
SUCCEED = {"kind": "succeed"}


def effect(tool: str = RECONCILE, **extra: Any) -> dict[str, Any]:
    return {"kind": "side_effect", "tool": tool, **extra}


#: The script most gates run: a plain step, a ledgered side effect, a plain step, the end.
STANDARD = {"actions": [LOG, effect(), LOG, SUCCEED], "max_attempts": 3}
STANDARD_EXEC = {0: 1, 1: 1, 2: 1, 3: 1}
STANDARD_EFFECTS = {1: 1}


def verdict(gate: str, problems: list[str], **numbers: Any) -> None:
    """Record the gate's line and raise every violation it found, not only the first."""
    record(gate, "FAIL" if problems else "PASS", violations=len(problems), **numbers)
    if problems:
        shown = "; ".join(problems[:5])
        raise GateViolation(f"{gate}: {len(problems)} violation(s): {shown}")


def collect(problems: list[str], **kwargs: Any) -> None:
    try:
        check(**kwargs)
    except GateViolation as found:
        problems.append(str(found).removeprefix("GATE VIOLATION: "))


# --- (a) racing workers -------------------------------------------------------------------------


async def test_gate_a_racing_workers(
    app_engine: AsyncEngine, su: psycopg.Connection, caller, outside
) -> None:
    """Two worker processes claim from the same set of runs, at least 100 per repetition, five
    repetitions. Every step's ``executions`` is exactly what the schedule allows, never more.

    One run in five crashes its box at its last step on every attempt, with ``max_attempts`` 2:
    the schedule allows that step exactly two executions and the run ends ``failed``
    (``box_exited``). That is the case ``max_attempts_plus_one`` breaks.
    """
    reps, per_rep = (1, 10) if quick() else (5, 100)
    crashing = {"actions": [effect(), {"kind": "crash"}], "max_attempts": 2}
    problems: list[str] = []
    total = 0
    for rep in range(reps):
        scripts = [crashing if i % 5 == 4 else STANDARD for i in range(per_rep)]
        ids = await start_runs(app_engine, caller, scripts)
        async with WorkerPool(2) as pool:
            await wait_terminal(su, ids, timeout_s=600)
        problems += [f"rep {rep}: {found}" for found in reaper_liveness(su, pool)]
        for run_id, script in zip(ids, scripts, strict=True):
            if script is crashing:
                collect(
                    problems,
                    su=su,
                    run_id=run_id,
                    status="failed",
                    exec_expected={0: 1, 1: 2},
                    effects_expected={0: 1},
                    label=f"rep {rep}",
                )
            else:
                collect(
                    problems,
                    su=su,
                    run_id=run_id,
                    status="succeeded",
                    exec_expected=STANDARD_EXEC,
                    effects_expected=STANDARD_EFFECTS,
                    label=f"rep {rep}",
                )
        total += len(ids)
    verdict(
        "gate_a_racing_workers",
        problems,
        runs=total,
        repetitions=reps,
        workers=2,
        sweeps=sweep_count(su),
    )


# --- (b) lease heartbeat ------------------------------------------------------------------------


async def test_gate_b_lease_heartbeat_slow_step_not_rerun(
    app_engine: AsyncEngine, su: psycopg.Connection, caller, outside
) -> None:
    """A step of 90 s on a 30 s lease, the reaper running throughout: the live worker renews the
    lease, so the step's body runs once, the run is never reclaimed and nothing reports it lost.
    The reaper is shown live for the whole step, or the gate measured nothing."""
    seconds = 45 if quick() else 90
    script = {"actions": [LOG, {"kind": "sleep", "seconds": seconds}, SUCCEED], "max_attempts": 3}
    (run_id,) = await start_runs(app_engine, caller, [script])
    async with WorkerPool(2) as pool:
        await wait_terminal(su, [run_id], timeout_s=seconds + 120)
    problems = reaper_liveness(su, pool)
    collect(
        problems,
        su=su,
        run_id=run_id,
        status="succeeded",
        exec_expected={0: 1, 1: 1, 2: 1},
        effects_expected={},
        label="slow step",
    )
    _status, _reason, _limit, attempt, fencing = statuses(su, [run_id])[run_id]
    if (attempt, fencing) != (1, 1):
        problems.append(f"reclaimed: attempt {attempt}, generation {fencing}")
    if lost := event_count(su, run_id, "run.box.lost"):
        problems.append(f"{lost} run.box.lost event(s)")
    verdict(
        "gate_b_lease_heartbeat",
        problems,
        step_s=seconds,
        lease_s=30,
        attempt=attempt,
        sweeps=sweep_count(su),
    )


# --- (c) fencing reaches the box and the ledger -------------------------------------------------


async def _supersede(su: psycopg.Connection, worker: Any, active: Any) -> Any:
    """The claim's lease runs out (moved to the past rather than waited 30 s for), the real reaper
    -- the worker's own sweep, on its own login, as its loop calls it -- requeues the run, and the
    next claim takes it at the next generation."""
    await worker._stop_heartbeat(active)
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (uuid.UUID(active.run_id.partition("_")[2]),),
    )
    reaped = await worker.reap_expired()
    outcome = [r.outcome for r in reaped if r.run_id == active.run_id]
    assert outcome == ["requeued"], f"setup: the sweep reaped {outcome} of the superseded claim"
    following = await worker.claim_and_start()
    assert following is not None and following.run_id == active.run_id
    return following


def _intent(run_id: str, fencing: int, tool: str, step: int = 0) -> OperationIntent:
    from tests.gates.box import _pin

    return OperationIntent(
        run_id=run_id,
        step_id=f"diag:{step}",
        item_index=0,
        tool=_pin(tool),
        fencing=fencing,
        args_digest=args_digest({"n": step}),
    )


async def test_gate_c_fencing_reaches_box_and_ledger(
    app_engine: AsyncEngine,
    su: psycopg.Connection,
    caller,
    outside,
) -> None:
    """The claim's generation is in the box's spec and on every ledger write; a write replayed from
    a superseded claim is refused -- by the ledger, the event append and the box report -- with
    ``run_operation.stale_fencing``, and nothing it carried is recorded."""
    worker, runner, services, engines = build(autostart=False)
    problems: list[str] = []
    try:
        (run_id,) = await start_runs(
            app_engine, caller, [{"actions": [effect(), SUCCEED], "max_attempts": 3}]
        )
        first = await worker.claim_and_start()
        assert first is not None and first.run_id == run_id
        spec1 = runner.specs[-1]
        if spec1.fencing != first.claim.fencing:
            problems.append(
                f"box spec carries generation {spec1.fencing}, claim {first.claim.fencing}"
            )
        box1 = box_context(first.ctx.tenant_id, run_id, spec1.run_token)
        stale = first.claim.fencing
        decision = await services.ledger.begin_operation(box1, _intent(run_id, stale, RECONCILE))
        assert decision.action == "proceed", decision
        recorded = su.execute(
            "SELECT fencing FROM m09_orchestrator.operation_ledger WHERE key = %s",
            (decision.key,),
        ).fetchone()
        if recorded is None or recorded[0] != stale:
            problems.append(f"ledger entry records generation {recorded}, claim {stale}")

        second = await _supersede(su, worker, first)
        spec2 = runner.specs[-1]
        if spec2.fencing != stale + 1 or second.claim.fencing != stale + 1:
            problems.append(f"next claim at {second.claim.fencing}, spec {spec2.fencing}")
        box2 = box_context(second.ctx.tenant_id, run_id, spec2.run_token)
        done = OperationOutcome(state="succeeded", result={"replayed": True})
        finished = [RunEventIn(type="run.engine.finished", payload={})]
        replays = {
            "complete_operation": lambda: services.ledger.complete_operation(
                box2, decision.key, stale, done, run_id=run_id
            ),
            "begin_operation": lambda: services.ledger.begin_operation(
                box2, _intent(run_id, stale, RECONCILE)
            ),
            "append_events": lambda: services.runs.append_events(box2, run_id, stale, finished),
            "report_box_state": lambda: services.runs.report_box_state(
                box2, run_id, stale, "exited", "replayed"
            ),
        }
        for name, replay in replays.items():
            try:
                await replay()
            except ApiError as exc:
                if exc.code != "run_operation.stale_fencing":
                    problems.append(f"{name} replay refused as {exc.code}, not stale_fencing")
            else:
                problems.append(f"{name} replay from generation {stale} was accepted")
        # The superseded box's own credential: refused, whichever check refuses it first.
        try:
            await services.ledger.complete_operation(box1, decision.key, stale, done, run_id=run_id)
        except Exception:  # noqa: BLE001 -- any refusal is the answer
            pass
        else:
            problems.append("the superseded credential's completion was accepted")

        state = su.execute(
            "SELECT state, result FROM m09_orchestrator.operation_ledger WHERE key = %s",
            (decision.key,),
        ).fetchone()
        if state is None or state[0] == "succeeded" or state[1] is not None:
            problems.append(f"ledger entry after the replays: {state}")
        if event_count(su, run_id, "run.engine.finished"):
            problems.append("a replayed run.engine.finished was stored")
        if await services.runs.claim_is_current(run_id, stale):
            problems.append("the superseded claim still answers current")
        if not await services.runs.claim_is_current(run_id, stale + 1):
            problems.append("the current claim answers not current")
        await worker._stop_heartbeat(second)
    finally:
        for engine in engines:
            await engine.dispose()
    verdict("gate_c_fencing", problems, replays=5)


# --- (d) timers ---------------------------------------------------------------------------------


def _parked(run_ids: list[str]) -> tuple[str, tuple[Any, ...]]:
    return (
        "SELECT count(*) = %s FROM m09_orchestrator.runs "
        "WHERE id = ANY(%s) AND status = 'waiting' AND lease_owner IS NULL",
        (len(run_ids), [uuid.UUID(r.partition("_")[2]) for r in run_ids]),
    )


async def test_gate_d_timers_wake_once_after_downtime(
    app_engine: AsyncEngine, su: psycopg.Connection, caller, outside
) -> None:
    """Approval deadlines and run-time limits that pass while every worker is down wake their runs
    once, after the restart (Gaps G19):

    1. a waiting run whose approval deadline (outcome ``reject``) passed in the downtime resumes
       once -- one ``run.pending_action.rejected``, one ``run.run.resumed`` -- and succeeds;
    2. a waiting run whose time limit passed in the downtime is timed out once, naming
       ``max_run_time``, its open action cancelled with it;
    3. a running run whose worker was killed and whose time limit passed before the restart is
       reclaimed and timed out once, and the reclaim starts no box.

    Two workers come back together, so each deadline is offered to two A15 callers at once.
    """
    n = 1 if quick() else 5
    deadline_s = 15
    approval = {
        "actions": [
            LOG,
            {"kind": "wait_for_approval", "deadline_s": deadline_s, "deadline_outcome": "reject"},
            LOG,
            SUCCEED,
        ],
        "max_attempts": 3,
    }
    limited_wait = {
        "actions": [LOG, {"kind": "wait_for_approval"}, SUCCEED],
        "limits": {"run_time_s": deadline_s},
        "max_attempts": 3,
    }
    sleeper = {
        "actions": [LOG, {"kind": "sleep", "seconds": 120}, SUCCEED],
        "limits": {"run_time_s": deadline_s},
        "max_attempts": 2,
    }
    waiting = await start_runs(app_engine, caller, [approval] * n + [limited_wait] * n)
    running = await start_runs(app_engine, caller, [sleeper] * n)
    first = WorkerPool(n + 2)
    first.start()
    try:
        sql, params = _parked(waiting)
        await wait_for(su, sql, params, timeout_s=60)
        await wait_for(
            su,
            "SELECT count(DISTINCT run_id) = %s FROM oaf_gate.executions WHERE step = 1 "
            "AND run_id = ANY(%s)",
            (n, running),
            timeout_s=60,
        )
    finally:
        first.kill_all()
        await first.stop()
    down_at = su.execute("SELECT clock_timestamp()").fetchone()[0]  # type: ignore[index]
    # Past every deadline, and past the killed claims' 30 s leases so the reaper requeues them.
    await asyncio.sleep(max(deadline_s + 3, 35))
    up_at = su.execute("SELECT clock_timestamp()").fetchone()[0]  # type: ignore[index]
    async with WorkerPool(2) as second:
        ended = await wait_terminal(su, waiting + running, timeout_s=90 if quick() else 180)

    problems = reaper_liveness(su, first, second)
    # The running runs' claims died with their workers: only the reaper puts them back.
    reaped = reaps_of(su, running)
    problems += [
        f"{run_id}: its lapsed lease was never reaped" for run_id in running if not reaped[run_id]
    ]
    for run_id in waiting[:n]:
        answered = su.execute(
            "SELECT answered_at FROM m09_orchestrator.pending_actions WHERE run_id = %s",
            (uuid.UUID(run_id.partition("_")[2]),),
        ).fetchone()
        assert answered is not None and answered[0] > down_at, "setup: applied before downtime"
        if ended[run_id][0] != "succeeded":
            problems.append(f"{run_id} ended {ended[run_id][:2]} after its deadline")
        for type_ in ("run.pending_action.rejected", "run.run.resumed"):
            if (count := event_count(su, run_id, type_)) != 1:
                problems.append(f"{run_id}: {count} x {type_}")
        if answered[0] < up_at:
            problems.append(f"{run_id}: deadline applied at {answered[0]}, before the restart")
    for run_id in waiting[n:] + running:
        if ended[run_id][:3] != ("timed_out", "max_run_time", "max_run_time"):
            problems.append(f"{run_id} ended {ended[run_id][:3]}, expected timed out max_run_time")
        if (count := event_count(su, run_id, "run.run.timed_out")) != 1:
            problems.append(f"{run_id}: {count} x run.run.timed_out")
    for run_id in waiting[n:]:
        ended_at = su.execute(
            "SELECT ended_at FROM m09_orchestrator.runs WHERE id = %s",
            (uuid.UUID(run_id.partition("_")[2]),),
        ).fetchone()
        assert ended_at is not None and ended_at[0] > down_at, "setup: timed out before downtime"
        if (count := event_count(su, run_id, "run.pending_action.cancelled")) != 1:
            problems.append(f"{run_id}: {count} x run.pending_action.cancelled")
    restarted_boxes = sum(executions(su, r).get(1, 0) > 1 for r in running)
    for run_id in running:
        # Issue 56: the reclaim of a run already past its limit starts no box. The first claim's
        # box is the run's only ``run.run.started``, and its step 1 never starts a second time.
        if (count := event_count(su, run_id, "run.run.started")) != 1:
            problems.append(f"{run_id}: {count} x run.run.started, a box started past its limit")
        if (count := executions(su, run_id).get(1, 0)) != 1:
            problems.append(f"{run_id}: step 1 started {count} x, a box ran past its limit")
    verdict(
        "gate_d_timers",
        problems,
        runs=len(waiting) + len(running),
        downtime_s=round((up_at - down_at).total_seconds()),
        boxes_restarted_past_limit=restarted_boxes,
        sweeps=sweep_count(su),
        reaped=sum(reaped.values()),
    )


async def test_gate_d_timers_wake_once_after_downtime_workflow(
    app_engine: AsyncEngine, su: psycopg.Connection, caller, outside
) -> None:
    """Gate (d) for workflow runs (oaf-orchestrator#10): a ``logic.wait`` timer that passes while
    every worker is down wakes its run once, after the restart. While it waits the run holds no
    claim and no box; it resumes in a fresh box (a second ``run.run.started``), each box step runs
    once, the timer's ``waits`` row is resolved once and after the restart, and the run succeeds.

    Two workers come back together, so each timer is offered to two A15 callers at once.
    """
    n = 1 if quick() else 5
    runs = await start_runs(app_engine, caller, [TIMER] * n)
    first = WorkerPool(n + 2)
    first.start()
    try:
        sql, params = _parked(runs)
        await wait_for(su, sql, params, timeout_s=60)
    finally:
        first.kill_all()
        await first.stop()
    down_at = su.execute("SELECT clock_timestamp()").fetchone()[0]  # type: ignore[index]
    await asyncio.sleep(TIMER_FOR_S + 3)
    up_at = su.execute("SELECT clock_timestamp()").fetchone()[0]  # type: ignore[index]
    async with WorkerPool(2) as second:
        ended = await wait_terminal(su, runs, timeout_s=90 if quick() else 180)

    problems = reaper_liveness(su, first, second)
    for run_id in runs:
        if ended[run_id][0] != "succeeded":
            problems.append(f"{run_id} ended {ended[run_id][:2]} after its timer")
        for type_, expected in (
            ("run.run.waiting", 1),
            ("run.run.resumed", 1),
            ("run.run.started", 2),
        ):
            if (count := event_count(su, run_id, type_)) != expected:
                problems.append(f"{run_id}: {count} x {type_}, expected {expected}")
        if (seen := executions(su, run_id)) != {0: 1, 1: 1}:
            problems.append(f"{run_id}: box steps ran {seen}, expected each once")
        timers = su.execute(
            "SELECT state, resolved_at FROM m09_orchestrator.waits "
            "WHERE run_id = %s AND kind = 'timer'",
            (uuid.UUID(run_id.partition("_")[2]),),
        ).fetchall()
        if len(timers) != 1 or timers[0][0] != "resolved":
            problems.append(f"{run_id}: timer waits {timers}, expected one resolved")
        elif timers[0][1] < up_at:
            problems.append(f"{run_id}: timer woken at {timers[0][1]}, before the restart")
    verdict(
        "gate_d_timers_workflow",
        problems,
        runs=len(runs),
        downtime_s=round((up_at - down_at).total_seconds()),
        sweeps=sweep_count(su),
    )


# --- (e) chaos ----------------------------------------------------------------------------------

#: Executions each kill point allows the standard script, with the kill in the first claim.
CHAOS_EXEC = {
    "before_box": STANDARD_EXEC,
    "in_step": {0: 1, 1: 2, 2: 1, 3: 1},
    "after_effect": {0: 1, 1: 2, 2: 1, 3: 1},
    "before_commit": {0: 1, 1: 1, 2: 1, 3: 2},
    "after_commit": STANDARD_EXEC,
}


async def test_gate_e_chaos_every_transition(
    app_engine: AsyncEngine, su: psycopg.Connection, caller, outside
) -> None:
    """The worker process is killed (``SIGKILL``) at each of the five transitions -- before the box
    starts, while it runs (after the ledger said proceed, before the effect), after the effect,
    after the box exits but before the commit, after the commit -- ten times each. Every run ends
    ``succeeded``, every step's ``executions`` is exactly what its kill allows, and the side effect
    was made exactly once."""
    points = os.environ.get("OAF_GATE_POINTS", ",".join(KILL_POINTS)).split(",")
    reps = 1 if quick() else 10
    chosen = [p for p in points for _ in range(reps)]
    ids = await start_runs(app_engine, caller, [STANDARD] * len(chosen))
    for run_id, point in zip(ids, chosen, strict=True):
        plan(su, run_id, point)
    pool = WorkerPool(8)
    async with pool:
        await wait_terminal(su, ids, timeout_s=600)
    problems = reaper_liveness(su, pool)
    reaped = reaps_of(su, ids)
    for run_id, point in zip(ids, chosen, strict=True):
        assert kills(su, run_id) == [point], f"setup: the {point} kill of {run_id} did not fire"
        # A kill before the commit leaves a lapsed lease that only the reaper puts back.
        if point != "after_commit" and not reaped[run_id]:
            problems.append(f"{point}: {run_id}'s lapsed lease was never reaped")
        collect(
            problems,
            su=su,
            run_id=run_id,
            status="succeeded",
            exec_expected=CHAOS_EXEC[point],
            effects_expected=STANDARD_EFFECTS,
            label=point,
        )
    verdict(
        "gate_e_chaos_every_transition",
        problems,
        runs=len(ids),
        points=len(points),
        repetitions=reps,
        worker_deaths=pool.deaths,
        sweeps=sweep_count(su),
        reaped=sum(reaped.values()),
    )


async def test_gate_e_postgres_restart_mid_step(app_engine: AsyncEngine) -> None:
    """Postgres is restarted while every run is inside a step (a sleep between two ledgered side
    effects), with the workers up. Every run still ends ``succeeded``; each side effect was made
    exactly once; no step ran more often than the run was claimed.

    This test holds no connection of its own across the restart -- not even the fixtures' -- so a
    connection the restart killed cannot fail it on teardown; it opens a fresh one after.
    """
    container = os.environ.get("OAF_GATE_PG_CONTAINER")
    if not container:
        pytest.fail("set OAF_GATE_PG_CONTAINER to the gate database's container")
    url = os.environ["OAF_TEST_DATABASE_URL"]
    n = 2 if quick() else 4
    script = {
        "actions": [LOG, effect(), {"kind": "sleep", "seconds": 8}, effect(), SUCCEED],
        "max_attempts": 3,
    }
    before = psycopg.connect(url, autocommit=True)
    caller = _fresh_caller(before)
    ids = await start_runs(app_engine, caller, [script] * n)
    pool = WorkerPool(n)
    async with pool:
        await wait_for(
            before,
            "SELECT count(DISTINCT run_id) = %s FROM oaf_gate.executions WHERE step = 2 "
            "AND run_id = ANY(%s)",
            (n, ids),
            timeout_s=90,
        )
        mid_step = before.execute(
            "SELECT count(*) FROM oaf_gate.executions WHERE step = 3 AND run_id = ANY(%s)",
            (ids,),
        ).fetchone()
        assert mid_step == (0,), "setup: a run left the step before the restart"
        before.close()
        restarted = await asyncio.to_thread(
            subprocess.run,
            ["docker", "restart", "-t", "1", container],
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert restarted.returncode == 0, restarted.stderr
        after = await _reconnect(url)
        try:
            ended = await wait_terminal(after, ids, timeout_s=300)
            problems: list[str] = []
            for run_id in ids:
                attempt = ended[run_id][3]
                if ended[run_id][0] != "succeeded":
                    problems.append(f"{run_id} ended {ended[run_id][:2]}")
                calls = effect_calls(after, run_id)
                if calls != {1: 1, 3: 1}:
                    problems.append(f"{run_id} effect calls {calls}")
                over = {s: c for s, c in executions(after, run_id).items() if c > attempt}
                if over:
                    problems.append(f"{run_id} steps over its {attempt} claim(s): {over}")
            problems += reaper_liveness(after, pool)
            swept = sweep_count(after)
        finally:
            Rows(after).cleanup()
            _drop_caller(after, caller)
            after.close()
    verdict(
        "gate_e_postgres_restart_mid_step",
        problems,
        runs=n,
        worker_deaths=pool.deaths,
        attempts=",".join(str(ended[r][3]) for r in ids),
        sweeps=swept,
    )


def _fresh_caller(conn: psycopg.Connection) -> Credential:
    """The fixtures' setup, on a connection this test owns: the outside world's tables, an admin's
    session and its tenant's active link."""
    conn.execute(GATE_SCHEMA)
    conn.execute(f"TRUNCATE {GATE_TABLES}")
    rows = Rows(conn)
    rows.cleanup()
    found = rows.credential("session")
    conn.execute(
        "INSERT INTO oaf.tenant_links (tenant_id, state) VALUES (%s, 'active') "
        "ON CONFLICT (tenant_id) DO UPDATE SET state = 'active'",
        (uuid.UUID(found.tenant_id.partition("_")[2]),),
    )
    return found


def _drop_caller(conn: psycopg.Connection, caller: Credential) -> None:
    conn.execute("DELETE FROM oaf.credentials WHERE hash = %s", (caller.hash,))
    conn.execute(
        "DELETE FROM oaf.tenant_links WHERE tenant_id = %s",
        (uuid.UUID(caller.tenant_id.partition("_")[2]),),
    )


async def _reconnect(url: str) -> psycopg.Connection:
    end = time.monotonic() + 60
    while True:
        try:
            return psycopg.connect(url, autocommit=True)
        except psycopg.OperationalError:
            if time.monotonic() > end:
                raise
            await asyncio.sleep(1)


# --- (f) mutation controls and the negative control ----------------------------------------------

#: Each of ADR 0013's three mutations, and the quick selection of the suite that must catch it.
CONTROLS = {
    "advance_before_box": ("test_gate_e_chaos_every_transition", {"OAF_GATE_POINTS": "in_step"}),
    "drop_fencing": ("test_gate_c_fencing_reaches_box_and_ledger", {}),
    "max_attempts_plus_one": ("test_gate_a_racing_workers", {}),
    "workflow_drop_fencing": ("test_gate_c_workflow_fencing_reaches_step_work", {}),
}


def _sub_suite(test: str, extra: dict[str, str], mutation: str | None) -> tuple[int, str]:
    """This file's ``test`` in a fresh pytest process, quick, under ``mutation``."""
    env = {**os.environ, **extra, "OAF_GATES": "1", "OAF_GATE_QUICK": "1"}
    env.pop("OAF_GATE_MUTATION", None)
    if mutation is not None:
        env["OAF_GATE_MUTATION"] = mutation
    done = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            str(Path(__file__)),
            "-q",
            "-p",
            "no:cacheprovider",
            "-k",
            test,
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=1200,
    )
    return done.returncode, done.stdout + done.stderr


def _must_fail(mutation: str, test: str, extra: dict[str, str]) -> list[str]:
    problems: list[str] = []
    clean_rc, clean_out = _sub_suite(test, extra, None)
    if clean_rc != 0:
        problems.append(f"{test} (quick) does not pass clean, rc {clean_rc}: {clean_out[-800:]}")
    rc, out = _sub_suite(test, extra, mutation)
    if rc != 1 or "GATE VIOLATION" not in out:
        problems.append(f"{mutation}: {test} did not fail on its invariant (rc {rc}): {out[-800:]}")
    record(f"control_{mutation}", "CAUGHT" if not problems else "MISSED", test=test, rc=rc)
    return problems


def test_gate_f_mutation_controls_fail_the_suite() -> None:
    """Each of the three deliberate bugs makes the suite fail -- on a ``GATE VIOLATION``, not on a
    setup error -- and the same selection passes without it."""
    if os.environ.get("OAF_GATE_MUTATION"):
        pytest.fail("gate (f) plants its own mutations; run it with OAF_GATE_MUTATION unset")
    problems: list[str] = []
    for mutation, (test, extra) in CONTROLS.items():
        problems += _must_fail(mutation, test, extra)
    if problems:
        raise GateViolation("; ".join(problems))


def test_negative_control_stub_engine_fails() -> None:
    """The spike's negative control: an engine that keeps the queue and no progress (its ledger
    records nothing, a new claim is handed no history) fails the chaos gate."""
    if os.environ.get("OAF_GATE_MUTATION"):
        pytest.fail(
            "the negative control plants its own engine; run it with OAF_GATE_MUTATION unset"
        )
    problems = _must_fail(
        "stub_engine", "test_gate_e_chaos_every_transition", {"OAF_GATE_POINTS": "after_effect"}
    )
    if problems:
        raise GateViolation("; ".join(problems))


# --- (a), (b), (c), (e) with workflow runs (oaf-orchestrator#9) --------------------------------
#
# The same conditions against a workflow run, whose steps are handed out by ``get_step_work`` and
# recorded by ``report_step_result`` on its frontier (``runs.program_counter``). Gate (d)'s
# workflow form is the ``logic.wait`` timer (oaf-orchestrator#10); human nodes are #12.


async def test_gate_a_racing_workers_workflow(
    app_engine: AsyncEngine, su: psycopg.Connection, caller, outside
) -> None:
    """Two worker processes race over workflow runs. A step whose report committed is never run
    again; one run in five crashes its box at its second step on every claim, so that step runs
    exactly once per claim the run is allowed and the run ends ``failed``."""
    from oaf_orchestrator.runs.service import WORKFLOW_MAX_ATTEMPTS

    reps, per_rep = (1, 10) if quick() else (5, 100)
    problems: list[str] = []
    total = 0
    for rep in range(reps):
        scripts = [CRASHING if i % 5 == 4 else WF_STANDARD for i in range(per_rep)]
        ids = await start_runs(app_engine, caller, scripts)
        async with WorkerPool(2) as pool:
            await wait_terminal(su, ids, timeout_s=600)
        problems += [f"rep {rep}: {found}" for found in reaper_liveness(su, pool)]
        for run_id, script in zip(ids, scripts, strict=True):
            crashing = script == CRASHING
            collect(
                problems,
                su=su,
                run_id=run_id,
                status="failed" if crashing else "succeeded",
                exec_expected={0: 1, 1: WORKFLOW_MAX_ATTEMPTS}
                if crashing
                else workflow_exec(WF_STANDARD),
                effects_expected={},
                label=f"rep {rep} workflow",
            )
        total += len(ids)
    verdict(
        "gate_a_racing_workers_workflow",
        problems,
        runs=total,
        repetitions=reps,
        workers=2,
        sweeps=sweep_count(su),
    )


async def test_gate_b_lease_heartbeat_slow_step_not_rerun_workflow(
    app_engine: AsyncEngine, su: psycopg.Connection, caller, outside
) -> None:
    """A workflow box step of 90 s on a 30 s lease: renewed throughout, run once, not reclaimed."""
    seconds, workflow = (45, SLOW_45) if quick() else (90, SLOW_90)
    (run_id,) = await start_runs(app_engine, caller, [workflow])
    async with WorkerPool(2) as pool:
        await wait_terminal(su, [run_id], timeout_s=seconds + 120)
    problems = reaper_liveness(su, pool)
    collect(
        problems,
        su=su,
        run_id=run_id,
        status="succeeded",
        exec_expected=workflow_exec(workflow),
        effects_expected={},
        label="slow workflow step",
    )
    _status, _reason, _limit, attempt, fencing = statuses(su, [run_id])[run_id]
    if (attempt, fencing) != (1, 1):
        problems.append(f"reclaimed: attempt {attempt}, generation {fencing}")
    if lost := event_count(su, run_id, "run.box.lost"):
        problems.append(f"{lost} run.box.lost event(s)")
    verdict("gate_b_lease_heartbeat_workflow", problems, step_s=seconds, lease_s=30)


async def test_gate_c_workflow_fencing_reaches_step_work(
    app_engine: AsyncEngine, su: psycopg.Connection, caller, outside
) -> None:
    """A workflow box of a superseded claim is refused by ``get_step_work`` and
    ``report_step_result`` with ``run_operation.stale_fencing``, and nothing it reported moves the
    frontier; the next claim is handed the same unreported step as a new attempt."""
    from oaf_kernel.contracts.m09_orchestrator import StepResult

    worker, runner, services, engines = build(autostart=False)
    problems: list[str] = []
    try:
        (run_id,) = await start_runs(app_engine, caller, [WF_STANDARD])
        first = await worker.claim_and_start()
        assert first is not None and first.run_id == run_id
        spec1 = runner.specs[-1]
        if (spec1.kind, spec1.fencing) != ("workflow", first.claim.fencing):
            problems.append(
                f"box spec {spec1.kind} at {spec1.fencing}, claim {first.claim.fencing}"
            )
        box1 = box_context(first.ctx.tenant_id, run_id, spec1.run_token)
        stale = first.claim.fencing
        step = await services.runs.get_step_work(box1, run_id, stale, "gate-1")
        assert step is not None and step.node_id == "s0", step
        frontier = su.execute(
            "SELECT program_counter FROM m09_orchestrator.runs WHERE id = %s",
            (uuid.UUID(run_id.partition("_")[2]),),
        ).fetchone()

        second = await _supersede(su, worker, first)
        spec2 = runner.specs[-1]
        box2 = box_context(second.ctx.tenant_id, run_id, spec2.run_token)
        result = StepResult(
            status="succeeded", outputs={"main": [{"n": 0}]}, error=None, duration_ms=1, tokens=None
        )
        replays = {
            "report_step_result": lambda: services.runs.report_step_result(
                box2, run_id, step.step_id, stale, result
            ),
            "get_step_work": lambda: services.runs.get_step_work(box2, run_id, stale, "gate-2"),
        }
        for name, replay in replays.items():
            try:
                await replay()
            except ApiError as exc:
                if exc.code != "run_operation.stale_fencing":
                    problems.append(f"{name} replay refused as {exc.code}, not stale_fencing")
            else:
                problems.append(f"{name} replay from generation {stale} was accepted")
        after = su.execute(
            "SELECT program_counter FROM m09_orchestrator.runs WHERE id = %s",
            (uuid.UUID(run_id.partition("_")[2]),),
        ).fetchone()
        if after != frontier:
            problems.append("a superseded claim's step work moved the frontier")
        if event_count(su, run_id, "run.step.succeeded") > 1:  # the trigger's own, only
            problems.append("a superseded claim's step result was recorded")
        again = await services.runs.get_step_work(box2, run_id, second.claim.fencing, "gate-3")
        if again is None or again.step_id != step.step_id or again.attempt != step.attempt + 1:
            problems.append(f"the next claim was handed {again}, not {step.step_id} again")
        await worker._stop_heartbeat(second)
    finally:
        for engine in engines:
            await engine.dispose()
    verdict("gate_c_fencing_workflow", problems, replays=len(replays))


#: Executions each kill point allows the standard workflow, with the kill in the first claim. A
#: kill "in_step" fires at the first step, before its report: that step runs again. Every other kill
#: lands where the frontier already records what ran.
WORKFLOW_CHAOS_EXEC = {
    "before_box": workflow_exec(WF_STANDARD),
    "in_step": {0: 2, 1: 1, 2: 1},
    "after_effect": workflow_exec(WF_STANDARD),
    "before_commit": workflow_exec(WF_STANDARD),
    "after_commit": workflow_exec(WF_STANDARD),
}


async def test_gate_e_chaos_every_transition_workflow(
    app_engine: AsyncEngine, su: psycopg.Connection, caller, outside
) -> None:
    """The worker process is killed at each transition of a workflow run -- before the box, inside
    a step before its report, after a report committed, before the run end commits, after it --
    ten times each. Every run succeeds and every step ran exactly as often as its kill allows."""
    points = os.environ.get("OAF_GATE_POINTS", ",".join(KILL_POINTS)).split(",")
    reps = 1 if quick() else 10
    chosen = [p for p in points for _ in range(reps)]
    ids = await start_runs(app_engine, caller, [WF_STANDARD] * len(chosen))
    for run_id, point in zip(ids, chosen, strict=True):
        plan(su, run_id, point)
    pool = WorkerPool(8)
    async with pool:
        await wait_terminal(su, ids, timeout_s=600)
    problems = reaper_liveness(su, pool)
    reaped = reaps_of(su, ids)
    for run_id, point in zip(ids, chosen, strict=True):
        assert kills(su, run_id) == [point], f"setup: the {point} kill of {run_id} did not fire"
        if point != "after_commit" and not reaped[run_id]:
            problems.append(f"{point}: {run_id}'s lapsed lease was never reaped")
        collect(
            problems,
            su=su,
            run_id=run_id,
            status="succeeded",
            exec_expected=WORKFLOW_CHAOS_EXEC[point],
            effects_expected={},
            label=f"{point} workflow",
        )
    verdict(
        "gate_e_chaos_every_transition_workflow",
        problems,
        runs=len(ids),
        points=len(points),
        repetitions=reps,
        worker_deaths=pool.deaths,
    )


# --- (g) the operation ledger -------------------------------------------------------------------


async def test_gate_g_outcome_unknown_per_tool_class(
    app_engine: AsyncEngine,
    su: psycopg.Connection,
    caller,
    outside,
) -> None:
    """An outcome-unknown test per write/act tool class, each in its two cases -- the effect
    happened and its answer was lost with the claim, or it never happened -- through a real claim
    loss: the keyed tool is reconciled and re-sent under its key (the target applies it once), the
    reconcile tool is looked up and made only if it never happened, and the tool with neither is
    never retried automatically: the run waits for a person."""
    url = os.environ["OAF_TEST_DATABASE_URL"]
    outside = Outside(url)
    problems: list[str] = []
    cases = [
        (tool, happened)
        for tool in ("diag.effect.keyed", RECONCILE, "diag.effect.plain")
        for happened in (True, False)
    ]
    for tool, happened in cases:
        worker, _runner, services, engines = build(autostart=False)
        try:
            (run_id,) = await start_runs(
                app_engine, caller, [{"actions": [effect(tool), SUCCEED], "max_attempts": 3}]
            )
            first = await worker.claim_and_start()
            assert first is not None and first.run_id == run_id, "setup: claimed another run"
            box1 = box_context(first.ctx.tenant_id, run_id, first.claim.run_token)
            decision = await services.ledger.begin_operation(
                box1, _intent(run_id, first.claim.fencing, tool)
            )
            assert decision.action == "proceed", decision
            if happened:
                await outside.effect(run_id, 0, decision.key, first.claim.fencing)
            second = await _supersede(su, worker, first)
            box2 = box_context(second.ctx.tenant_id, run_id, second.claim.run_token)
            label = f"{tool} {'happened' if happened else 'never happened'}"
            again = await services.ledger.begin_operation(
                box2, _intent(run_id, second.claim.fencing, tool)
            )
            if tool == "diag.effect.plain":
                kind = (
                    su.execute(
                        "SELECT kind FROM m09_orchestrator.pending_actions WHERE id = %s",
                        (uuid.UUID(str(again.pending_action_id).partition("_")[2]),),
                    ).fetchone()
                    if again.pending_action_id
                    else None
                )
                if again.action != "await_approval" or kind is None or kind[0] != "unknown_outcome":
                    problems.append(f"{label}: answered {again.action}, not a person's question")
            else:
                if again.action != "reconcile":
                    problems.append(f"{label}: answered {again.action}, not reconcile")
                else:
                    if tool == "diag.effect.keyed":
                        found: Any = await outside.effect(
                            run_id, 0, again.key, second.claim.fencing
                        )
                    else:
                        found = await outside.lookup(again.key)
                    await services.ledger.complete_operation(
                        box2,
                        again.key,
                        second.claim.fencing,
                        OperationOutcome(state="reconciled", result=found),
                        run_id=run_id,
                    )
                    if found is None:
                        last = await services.ledger.begin_operation(
                            box2, _intent(run_id, second.claim.fencing, tool)
                        )
                        if last.action != "proceed":
                            problems.append(f"{label}: after nothing was found, {last.action}")
                        await outside.effect(run_id, 0, last.key, second.claim.fencing)
            records = su.execute(
                "SELECT count(*) FROM oaf_gate.effects WHERE run_id = %s", (run_id,)
            ).fetchone()
            raw = effect_calls(su, run_id).get(0, 0)
            if tool == "diag.effect.plain":
                if raw != (1 if happened else 0):
                    problems.append(f"{label}: {raw} effect call(s) before a person answered")
            elif records is None or records[0] != 1:
                problems.append(f"{label}: {records} effect record(s)")
            elif tool == RECONCILE and raw != 1:
                problems.append(f"{label}: {raw} effect call(s)")
            await worker._stop_heartbeat(second)
        finally:
            for engine in engines:
                await engine.dispose()
    verdict("gate_g_ledger", problems, cases=len(cases))


async def test_e6_a_call_that_succeeded_then_timed_out_is_not_repeated(
    app_engine: AsyncEngine, su: psycopg.Connection, caller, rows, outside
) -> None:
    """Exit check E6, end to end with workers: the side effect is made, then its answer times out
    (the box reports an unknown outcome under the claim that made the call), and the call is not
    made again -- per tool class, as the ledger rules it:

    * ``diag.effect.keyed`` is reconciled by sending it again under its key, which the target
      applies once: one effect;
    * ``diag.effect.reconcile`` and ``diag.effect.plain`` cannot be believed "not found" while the
      call may still be in flight in the same box, so the run waits for a person; a person says
      do not retry, the run resumes in a fresh box and finishes, and the call was made once.
    """
    classes = ("diag.effect.keyed", RECONCILE, "diag.effect.plain")
    scripts = [
        {"actions": [LOG, effect(tool, then="time_out_after_call"), SUCCEED], "max_attempts": 3}
        for tool in classes
    ]
    ids = await start_runs(app_engine, caller, scripts)
    by_tool = dict(zip(classes, ids, strict=True))
    pending = PendingActionService(
        engine=app_engine,
        identity=ScopedIdentity(log=CallLog()),
        descriptors=with_diagnostic((), DIAGNOSTIC_IMAGE),
    )
    person = rows.credential("session", tenant=uuid.UUID(caller.tenant_id.partition("_")[2]))
    problems: list[str] = []
    async with WorkerPool(2) as pool:
        for tool in classes[1:]:
            run_uuid = uuid.UUID(by_tool[tool].partition("_")[2])
            await wait_for(
                su,
                "SELECT count(*) = 1 FROM m09_orchestrator.pending_actions "
                "WHERE run_id = %s AND kind = 'unknown_outcome' AND status = 'open'",
                (run_uuid,),
                timeout_s=60,
            )
            asked = su.execute(
                "SELECT id FROM m09_orchestrator.pending_actions WHERE run_id = %s",
                (run_uuid,),
            ).fetchone()
            assert asked is not None
            await pending.answer_pending_action(
                person.context(),
                f"pact_{asked[0].hex}",
                PendingActionAnswer(decision="reject"),
            )
        ended = await wait_terminal(su, ids, timeout_s=120)
    problems += reaper_liveness(su, pool)
    for tool, run_id in by_tool.items():
        if ended[run_id][0] != "succeeded":
            problems.append(f"{tool}: ended {ended[run_id][:2]}")
        records = su.execute(
            "SELECT count(*) FROM oaf_gate.effects WHERE run_id = %s", (run_id,)
        ).fetchone()
        raw = effect_calls(su, run_id).get(1, 0)
        if records != (1,):
            problems.append(f"{tool}: {records} effect record(s)")
        if tool != "diag.effect.keyed" and raw != 1:
            problems.append(f"{tool}: the call was made {raw} times")
    verdict("e6_succeeded_then_timed_out", problems, runs=len(ids))
