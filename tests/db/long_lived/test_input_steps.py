# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A long-lived run counts ``max_steps`` per input (contract M9 section 2 *A long-lived run's
current input*, oaf-runner#94) against a real database.

Two of the names are the kernel's M09 names for the amendment:
``test_input_starts_only_on_first_acceptance_of_a_received_input`` and
``test_model_calls_used_counts_from_the_current_input``. The box is played by the test with the
claim's own run credential, as ``oaf-box`` calls ``appendRunEvents``. What M9 tells M10 is read
from the recording runner (``inputs_begun``), which sits over the kernel's ``FakeRunner`` and so
also passes its box and fencing checks.
"""

import asyncio
from typing import Any

import pytest
from oaf_kernel.contracts.m09_orchestrator import RunEventIn
from oaf_kernel.db import scoped_transaction
from oaf_kernel.errors import ApiError
from oaf_kernel.internal import current_connection

from oaf_orchestrator.engine.worker import ActiveRun
from tests.db.support import AGENT_ID, Wiring, start_request, wiring
from tests.dbfixtures import Rows
from tests.fakes import PROVIDER_ID, frozen_agent

#: The long-lived agent's pause (M06's least, one second) and how long the tests wait for it.
AGENT_IDLE_S = 1
AGENT_QUIET_S = 1.3
STARTED = ("run.llm_call.started", {"provider": PROVIDER_ID, "requested_model": "a-model"})


def accepted(seq: int) -> tuple[str, dict[str, Any]]:
    return ("run.input.accepted", {"seq": seq})


async def box_says(kit: Wiring, active: ActiveRun, *said: tuple[str, dict[str, Any]]) -> None:
    await kit.service.append_events(
        active.ctx,
        active.run_id,
        active.claim.fencing,
        [RunEventIn(type=t, payload=p) for t, p in said],
    )


async def long_lived_run(kit: Wiring, ctx: Any) -> tuple[str, ActiveRun]:
    kit.agents.publish(AGENT_ID, 1, frozen_agent(long_lived=True, idle_pause_s=AGENT_IDLE_S))
    run = await kit.service.start_run(ctx, start_request())
    assert run.long_lived is True
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run.id and active.verdict is None
    return run.id, active


async def test_input_starts_only_on_first_acceptance_of_a_received_input(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """An input starts on the first acceptance of a row a person queued, and M9 tells M10 with
    its count. A never-received ``seq``, a smaller one and a run credential's own ``send_input``
    start nothing: a box cannot make an input for itself."""
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    run_id, box = await long_lived_run(kit, ctx)
    spec = kit.runner.specs[-1]
    assert (spec.input_seq, spec.model_calls_used) == (None, 0)  # no current input yet

    # The box cannot queue an input for itself.
    with pytest.raises(ApiError):
        await kit.service.send_input(box.ctx, run_id, {"message": "planted by the box"})
    # Accepting a seq nobody queued starts nothing, and tells M10 nothing.
    await box_says(kit, box, accepted(1), STARTED)
    assert kit.runner.inputs_begun == []

    for n in (1, 2):
        await kit.service.send_input(ctx, run_id, {"message": f"planted {n}"})
    # Input 1 was accepted before it was queued: that acceptance marked nothing, so this one
    # starts it, with the calls after it (none yet).
    await box_says(kit, box, accepted(1))
    assert kit.runner.inputs_begun == [(box.box_id, box.claim.fencing, 1, 0)]
    await box_says(kit, box, STARTED, STARTED)
    # A repeat names the current input: M10 is told M9's count, which only brings it in line.
    await box_says(kit, box, accepted(1))
    assert kit.runner.inputs_begun[-1] == (box.box_id, box.claim.fencing, 1, 2)
    await box_says(kit, box, accepted(2))
    assert kit.runner.inputs_begun[-1] == (box.box_id, box.claim.fencing, 2, 0)
    told = len(kit.runner.inputs_begun)
    # A smaller seq, and one nobody sent, start nothing and tell M10 nothing.
    await box_says(kit, box, accepted(1), accepted(7))
    assert len(kit.runner.inputs_begun) == told
    await kit.worker._stop_heartbeat(box)


async def test_model_calls_used_counts_from_the_current_input(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """A box resumed mid-input (here after an idle pause, then a new input) carries the current
    input's ``seq`` and only that input's calls, never zero and never the run's total."""
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    run_id, first = await long_lived_run(kit, ctx)
    await kit.service.send_input(ctx, run_id, {"message": "one"})
    await box_says(kit, first, accepted(1), STARTED, STARTED, STARTED)
    await box_says(kit, first, ("run.output.produced", {"answer": "first answer"}))
    await asyncio.sleep(AGENT_QUIET_S)
    await kit.worker.drive(first)  # paused: no box

    await kit.service.send_input(ctx, run_id, {"message": "two"})
    second = await kit.worker.claim_and_start()
    assert second is not None and second.run_id == run_id
    spec = kit.runner.specs[-1]
    # Input 2 is not accepted yet: the box continues input 1's budget (3 calls), not the run's.
    assert (spec.input_seq, spec.model_calls_used) == (1, 3)
    await box_says(kit, second, accepted(1))  # the resumed box retakes input 1: no new input
    assert kit.runner.inputs_begun[-1][2:] == (1, 3)
    await box_says(kit, second, accepted(2), STARTED)
    # The call reported in the same batch, after the start, is input 2's.
    assert kit.runner.inputs_begun[-1] == (second.box_id, second.claim.fencing, 2, 1)
    await kit.worker._stop_heartbeat(second)


async def test_a_failed_begin_input_never_fails_the_append(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """M10 unreachable: the append still answers and its events are stored; the broker keeps
    counting the earlier input (fail closed). The next box start carries the right count."""
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    run_id, box = await long_lived_run(kit, ctx)
    await kit.service.send_input(ctx, run_id, {"message": "one"})
    kit.runner.fail_begin_input = 2  # the call and its one retry
    await box_says(kit, box, accepted(1), STARTED)
    assert kit.runner.inputs_begun == []
    stored = su.execute(
        "SELECT count(*) FROM m09_orchestrator.run_events WHERE type = 'run.input.accepted'"
    ).fetchone()
    assert stored is not None and stored[0] >= 1
    # The retry inside the bound: one refusal, then M10 is told.
    kit.runner.fail_begin_input = 1
    await box_says(kit, box, accepted(1))
    assert kit.runner.inputs_begun == [(box.box_id, box.claim.fencing, 1, 1)]
    await kit.worker._stop_heartbeat(box)


async def test_a_one_shot_run_keeps_its_run_wide_count(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """A one-shot agent run has no inputs, so its box never names one and nothing is told."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run.id
    assert kit.runner.specs[-1].input_seq is None
    await box_says(kit, active, STARTED, accepted(1))
    assert kit.runner.inputs_begun == []
    await kit.worker._stop_heartbeat(active)


async def test_the_broker_is_told_inside_a_published_transaction(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """Both doors publish the box's transaction around the handler and commit after it returns
    (the internal listener's adapter, the gateway route). The append must still read its own
    acceptance and tell M10 before it answers."""
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    run_id, box = await long_lived_run(kit, ctx)
    await kit.service.send_input(ctx, run_id, {"message": "one"})
    async with scoped_transaction(app_engine, box.ctx) as conn:
        token = current_connection.set(conn)
        try:
            await box_says(kit, box, accepted(1), STARTED)
            # Told before the commit, with the count this transaction can see: its own call.
            assert kit.runner.inputs_begun == [(box.box_id, box.claim.fencing, 1, 1)]
        finally:
            current_connection.reset(token)
    await kit.worker._stop_heartbeat(box)
