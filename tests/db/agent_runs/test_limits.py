# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Review focus 2, the time half (P3-5b): an agent in a loop of failing tool calls hits its
``max_run_time`` and stops cleanly, the run naming that limit, its box destroyed.

The steps half is the engine's (oaf-engines Task 5) and the spend half the broker's (oaf-runner Task
5e). Here the limit is two real seconds on the database's clock: no clock is moved and no row is
aged, so the test measures the worker's own enforcement path end to end.
"""

import asyncio

from oaf_kernel.contracts.m09_orchestrator import RunEventIn

from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows


def _failing_call(n: int) -> list[RunEventIn]:
    step = f"step-{n}"
    return [
        RunEventIn(
            type="run.tool_call.started",
            payload={"step_id": step, "tool_id": "tool.planted.fetch", "schema_version": 1},
        ),
        RunEventIn(
            type="run.tool_call.completed",
            payload={
                "step_id": step,
                "tool_id": "tool.planted.fetch",
                "schema_version": 1,
                "output": {"error": {"code": "tool.failed", "message": "planted"}},
            },
        ),
    ]


async def test_each_limit_ends_the_run_naming_that_limit(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, max_run_time_s=2)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run.id
    await kit.service.append_events(
        active.ctx,
        run.id,
        active.claim.fencing,
        [RunEventIn(type="run.engine.started", payload={})],
    )
    driving = asyncio.create_task(kit.worker.drive(active))
    # The agent keeps calling a tool that keeps failing, and never finishes on its own.
    calls = 0
    while not driving.done() and calls < 200:
        try:
            await kit.service.append_events(
                active.ctx, run.id, active.claim.fencing, _failing_call(calls)
            )
        except Exception:
            break  # the run ended under the box: its appends are refused from here on
        calls += 1
        await asyncio.sleep(0.05)
    await asyncio.wait_for(driving, timeout=10)

    ended = await kit.service.get_run(caller.context(), run.id)
    assert (ended.status, ended.limit_hit, ended.status_reason) == (
        "timed_out",
        "max_run_time",
        "max_run_time",
    )
    events = (await kit.service.read_events(caller.context(), run.id, None, 500)).items
    assert events[-1].type == "run.run.timed_out" and events[-1].payload["limit"] == "max_run_time"
    assert calls >= 2, "the loop never ran: the run ended before the agent called anything"
    # Stopped cleanly: the box is gone, before the credentials, and no second box was started.
    assert kit.log.operations().count("start_box") == 1
    # The run-end order, read from the run-end calls alone. The box loop above appends tool calls
    # concurrently with the run end, and each append reads the run's pinned tools (``get_frozen``)
    # before its transaction refuses it as ended -- so one such read can land after the
    # revocations. That read is the box's, not the run end's, and is not part of the order.
    run_end = {"stop_box", "revoke_broker_tokens", "revoke_run_credential"}
    assert [op for op in kit.log.after("start_box") if op in run_end] == [
        "stop_box",
        "revoke_broker_tokens",
        "revoke_run_credential",
    ]
    box_id = kit.log.calls[kit.log.operations().index("stop_box")][2]
    assert (await kit.runner.runner.get_box(active.ctx, str(box_id))).status == "gone"


async def test_a_run_inside_its_limit_finishes(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """The negative control: the same failing calls inside the limit, then the engine finishes."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, max_run_time_s=60)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    events = [RunEventIn(type="run.engine.started", payload={})]
    events += [e for n in range(3) for e in _failing_call(n)]
    events.append(RunEventIn(type="run.engine.finished", payload={}))
    await kit.service.append_events(active.ctx, run.id, active.claim.fencing, events)
    await asyncio.wait_for(kit.worker.drive(active), timeout=10)
    assert (await kit.service.get_run(caller.context(), run.id)).status == "succeeded"
