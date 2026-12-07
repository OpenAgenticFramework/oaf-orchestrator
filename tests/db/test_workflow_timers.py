# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Timer waits of workflow runs (oaf-orchestrator#10 slice 2; contract M9 *Waiting*, R6, 0003s).

A ``logic.wait`` with ``for_s`` or ``until`` parks its step. The lease holder writes a ``timer``
row in ``waits`` in the transaction that stores the frontier; a run with nothing left but timers
goes ``waiting`` and its claim gives the box up. A15 (``oaf.enqueue_due_waits()``) wakes each due
timer once, on the wall clock, also after a downtime, and queues the run; the next claim resumes
the step and starts a fresh box only if a box step follows.
"""

import asyncio
import uuid
from collections.abc import Callable, Iterator

import psycopg
import pytest
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, StartRunRequest, StepResult

from tests.db.support import wiring
from tests.dbfixtures import Rows
from tests.fakes import WORKFLOW_ID, frozen_workflow
from tests.interpreter.support import edge, node


@pytest.fixture
def links(su: psycopg.Connection) -> Iterator[Callable[[str], None]]:
    """A15 reads only tenants M1's copy marks active (``oaf.tenant_links``); removed after."""
    planted: list[uuid.UUID] = []

    def active(tenant_id: str) -> None:
        tenant = uuid.UUID(tenant_id.partition("_")[2])
        su.execute(
            "INSERT INTO oaf.tenant_links (tenant_id, state) VALUES (%s, 'active') "
            "ON CONFLICT (tenant_id) DO UPDATE SET state = EXCLUDED.state",
            (tenant,),
        )
        planted.append(tenant)

    yield active
    if planted:
        su.execute("DELETE FROM oaf.tenant_links WHERE tenant_id = ANY(%s)", (planted,))


def start(key: str = "wf-timer") -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(kind="workflow", id=WORKFLOW_ID, version=1),
        input={"items": [{"n": 1}]},
        idempotency_key=key,
    )


def box_wait_box(**wait: object) -> object:
    """A box step, the wait, then another box step."""
    return frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("before", "data.set", fields={"at": "'before'"}),
            node("wait", "logic.wait", mode="all_items", **wait),
            node("after", "data.set", fields={"at": "'after'"}),
        ],
        [edge("manual", "before"), edge("before", "wait"), edge("wait", "after")],
    )


def platform_wait(**wait: object) -> object:
    return frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("wait", "logic.wait", mode="all_items", **wait),
            node("end", "logic.merge", inputs=1),
        ],
        [edge("manual", "wait"), edge("wait", "end", "main", "in_1")],
    )


#: A run that kept its claim while it waits never leaves ``drive``: bounded, so that fails.
DRIVE_S = 60


def uid(run_id: str) -> str:
    return run_id.partition("_")[2]


def run_row(su, run_id: str, columns: str) -> tuple:
    found = su.execute(
        f"SELECT {columns} FROM m09_orchestrator.runs WHERE id = %s", (uid(run_id),)
    ).fetchone()
    assert found is not None
    return found


def timers(su, run_id: str) -> list[tuple]:
    return su.execute(
        "SELECT state, outcome, wake_at > clock_timestamp() + interval '50 minutes' "
        "FROM m09_orchestrator.waits WHERE run_id = %s AND kind = 'timer' ORDER BY created_at",
        (uid(run_id),),
    ).fetchall()


def events(su, run_id: str, type_: str) -> list[dict]:
    return [
        r[0]
        for r in su.execute(
            "SELECT payload FROM m09_orchestrator.run_events WHERE run_id = %s AND type = %s "
            "ORDER BY seq",
            (uid(run_id), type_),
        ).fetchall()
    ]


def pass_downtime(su, run_id: str) -> None:
    """Every worker was down past the wake time: moved into the past on the database's clock."""
    su.execute(
        "UPDATE m09_orchestrator.waits SET wake_at = clock_timestamp() - interval '1 minute' "
        "WHERE run_id = %s AND kind = 'timer'",
        (uid(run_id),),
    )


def done(items: list[dict]) -> StepResult:
    return StepResult(
        status="succeeded", outputs={"main": items}, error=None, duration_ms=1, tokens=None
    )


async def test_a_run_waiting_on_a_timer_holds_no_box_and_resumes_in_a_fresh_one(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    """The done-when of oaf-orchestrator#10: while the timer waits the run holds no box (M10's
    ``get_box`` reports the first box gone, and no other was started), no claim and no lease;
    woken once after a downtime, it resumes in a fresh box."""
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(box_wait_box(for_s=3600))
    run = await kit.service.start_run(caller.context(), start())

    first = await kit.worker.claim_and_start()
    assert first is not None and first.box_id is not None
    step = await kit.service.get_step_work(first.ctx, run.id, first.claim.fencing, "k1")
    assert step is not None and step.node_id == "before"
    await kit.service.report_step_result(
        first.ctx, run.id, step.step_id, first.claim.fencing, done([{"n": 1, "at": "before"}])
    )
    await asyncio.wait_for(kit.worker.drive(first), DRIVE_S)

    # Waiting on the timer: no lease, no box, the box it had stopped.
    assert run_row(su, run.id, "status, lease_owner, box_id") == ("waiting", None, None)
    assert timers(su, run.id) == [("open", None, True)]
    [waiting] = events(su, run.id, "run.run.waiting")
    assert waiting["wait_kind"] == "timer" and "wake_at" in waiting
    box = await kit.runner.runner.get_box(first.ctx, first.box_id)
    assert box.status == "gone"
    assert [s.run_id for s in kit.runner.specs].count(run.id) == 1

    # Not due yet: A15 leaves it, and there is nothing for a worker to claim.
    await kit.worker.apply_deadlines()
    assert run_row(su, run.id, "status") == ("waiting",)
    assert await kit.worker.claim_and_start() is None

    pass_downtime(su, run.id)
    # Two A15 callers at once, as two workers coming back together: woken once.
    await asyncio.gather(kit.worker.apply_deadlines(), kit.worker.apply_deadlines())
    await kit.worker.apply_deadlines()
    assert timers(su, run.id) == [("resolved", "succeeded", False)]
    assert run_row(su, run.id, "status, status_reason") == ("queued", "resumed")

    second = await kit.worker.claim_and_start()
    assert second is not None and second.box_id is not None
    assert second.box_id != first.box_id  # a fresh box
    [resumed] = events(su, run.id, "run.run.resumed")
    assert resumed["wait_kind"] == "timer" and resumed["box_id"] == second.box_id
    step = await kit.service.get_step_work(second.ctx, run.id, second.claim.fencing, "k2")
    assert step is not None and step.node_id == "after"
    await kit.service.report_step_result(
        second.ctx, run.id, step.step_id, second.claim.fencing, done([{"n": 1, "at": "after"}])
    )
    await asyncio.wait_for(kit.worker.drive(second), DRIVE_S)
    assert run_row(su, run.id, "status") == ("succeeded",)
    (pc,) = run_row(su, run.id, "program_counter")
    assert pc["parked"] == [] and pc["effects"] == []
    # Woken once: a later A15 pass finds nothing to wake and the step ran once.
    await kit.worker.apply_deadlines()
    assert timers(su, run.id) == [("resolved", "succeeded", False)]
    assert len(events(su, run.id, "run.run.resumed")) == 1
    assert len([p for p in events(su, run.id, "run.step.started") if p["node_id"] == "after"]) == 1


async def test_an_until_in_the_past_wakes_at_the_next_sweep_with_no_box(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    """``until`` is the wake time itself. A platform-only run waits and resumes without any box."""
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(platform_wait(until='"2020-01-01T00:00:00Z"'))
    run = await kit.service.start_run(caller.context(), start())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)
    assert run_row(su, run.id, "status, lease_owner") == ("waiting", None)
    [waiting] = events(su, run.id, "run.run.waiting")
    assert waiting["wake_at"].startswith("2020-01-01")

    await kit.worker.apply_deadlines()
    again = await kit.worker.claim_and_start()
    assert again is not None
    await asyncio.wait_for(kit.worker.drive(again), DRIVE_S)
    assert run_row(su, run.id, "status, status_reason") == ("succeeded", None)
    assert "start_box" not in kit.log.operations()
    [resumed] = events(su, run.id, "run.run.resumed")
    assert resumed["wait_kind"] == "timer"


async def test_a_timer_of_a_run_that_ended_first_is_abandoned(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(platform_wait(for_s=3600))
    run = await kit.service.start_run(caller.context(), start())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)
    assert run_row(su, run.id, "status") == ("waiting",)

    await kit.service.cancel_run(caller.context(), run.id, None)
    pass_downtime(su, run.id)
    await kit.worker.apply_deadlines()
    assert timers(su, run.id) == [("abandoned", None, False)]
    assert run_row(su, run.id, "status") == ("cancelled",)
    assert await kit.worker.claim_and_start() is None
