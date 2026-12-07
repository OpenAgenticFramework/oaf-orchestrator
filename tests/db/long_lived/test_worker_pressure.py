# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Idle long-lived runs cannot hold every worker, and an ended assistant conversation ends its run
(oaf-orchestrator#147; contract M09 *Amendments (2026-11-26, oaf-orchestrator#147)*).

Measured on 2026-11-26: two workers held by two idle assistant conversations (onboarding, never
ended, and the agent builder) while the person's first agent run stayed ``queued``. A worker drives
one claimed run at a time, so each ``ActiveRun`` claimed here stands for one worker of the pool.
"""

import asyncio
from typing import Any

from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, StartRunRequest
from oaf_kernel.db import no_tenant_transaction
from sqlalchemy import text

from tests.db.long_lived.test_pause_resume import (
    as_uuid,
    box_says,
    claimed,
    long_lived,
    row,
)
from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows
from tests.fakes import ASSISTANT_MODEL

#: The run's own idle period: long, so only the pressure rule can pause within a test.
OWN_IDLE_S = 600.0
#: The pressure rule's grace and the queue wait that triggers it, shortened for the test.
GRACE_S = 0.4
WAIT_S = 0.2


def assistant_start(key: str, mode: str = "onboarding") -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(kind="assistant", id="assistant", version=2),
        input={"mode": mode, "target_id": None, "model": ASSISTANT_MODEL.model_dump(mode="json")},
        conversation_id="cnv_" + key,
        idempotency_key=key,
    )


async def answered(kit: Any, active: Any, ctx: Any, seq: int) -> None:
    """One message sent and answered: the run is then idle once its stream goes quiet."""
    assert (await kit.service.send_input(ctx, active.run_id, {"message": "hi"})).seq == seq
    await box_says(
        kit,
        active,
        ("run.input.accepted", {"seq": seq}),
        ("run.output.produced", {"answer": "hello"}),
    )


async def test_the_worker_login_reads_the_queue_depth(worker_engine) -> None:
    """0004b: ``oaf_worker`` may execute A30, which the pressure rule reads."""
    async with no_tenant_transaction(worker_engine) as conn:
        found = (await conn.execute(text("SELECT depth FROM oaf.queue_depth()"))).one()
    assert found.depth >= 0


async def test_idle_long_lived_run_pauses_early_while_a_run_waits(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(
        app_engine,
        worker_engine,
        idle_pause_s=OWN_IDLE_S,
        pressure_idle_s=GRACE_S,
        pressure_wait_s=WAIT_S,
    )
    run = await kit.service.start_run(ctx, long_lived(key="pressure-1"))
    active = await claimed(kit, run.id)
    await answered(kit, active, ctx, 1)
    # Idle past the grace with nothing queued: its own ten minutes still apply, however long the
    # worker looks (two looks, a wait apart, so a started clock would have run out).
    await asyncio.sleep(GRACE_S + 0.1)
    assert await kit.worker.advance(active) is True
    await asyncio.sleep(WAIT_S + 0.1)
    assert await kit.worker.advance(active) is True
    assert kit.runner.snapshots == [] and not active.parked
    # A run waits for a worker: once it has waited, the idle run gives its worker up.
    waiting = await kit.service.start_run(ctx, start_request(key="agent-1"))
    # The worker measures the wait itself: its first look starts the clock.
    assert await kit.worker.advance(active) is True
    await asyncio.sleep(WAIT_S + 0.1)
    assert await kit.worker.advance(active) is False
    assert active.parked and len(kit.runner.snapshots) == 1
    await kit.worker.drive(active)
    assert row(su, run.id, "status", "status_reason") == ("waiting", "paused")
    # The waiting run is the next claim, and the paused one resumes on its next message.
    nxt = await claimed(kit, waiting.id)
    assert nxt.run_id == waiting.id
    assert (await kit.service.send_input(ctx, run.id, {"message": "back"})).seq == 2
    assert row(su, run.id, "status", "status_reason") == ("queued", "resumed")


async def test_a_busy_run_is_not_paused_by_the_pressure(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """Pressure shortens the idle period; it never pauses a run with an input still owed."""
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(
        app_engine,
        worker_engine,
        idle_pause_s=OWN_IDLE_S,
        pressure_idle_s=GRACE_S,
        pressure_wait_s=WAIT_S,
    )
    run = await kit.service.start_run(ctx, long_lived(key="busy-1"))
    active = await claimed(kit, run.id)
    await kit.service.send_input(ctx, run.id, {"message": "working on it"})
    await box_says(kit, active, ("run.input.accepted", {"seq": 1}))
    await kit.service.start_run(ctx, start_request(key="agent-busy"))
    await asyncio.sleep(GRACE_S + 0.1)
    # Two looks a wait apart, so the pressure is on by the second: still not paused, it is busy.
    assert await kit.worker.advance(active) is True
    await asyncio.sleep(WAIT_S + 0.1)
    assert await kit.worker.advance(active) is True
    assert kit.runner.snapshots == [] and not active.parked


async def test_n_workers_and_n_plus_one_idle_conversations_still_start_a_run(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The issue's test: two workers each holding an idle long-lived run, a third idle one queued
    behind them, and then an agent run. Within the grace the held ones pause and the queue moves:
    the agent run is claimed in seconds, not after the runs' own ten minutes."""
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(
        app_engine,
        worker_engine,
        idle_pause_s=OWN_IDLE_S,
        pressure_idle_s=GRACE_S,
        pressure_wait_s=WAIT_S,
    )
    held = []
    for key in ("conv-a", "conv-b"):
        run = await kit.service.start_run(ctx, long_lived(key=key))
        active = await claimed(kit, run.id)
        await answered(kit, active, ctx, 1)
        held.append(active)
    third = await kit.service.start_run(ctx, long_lived(key="conv-c"))
    agent = await kit.service.start_run(ctx, start_request(key="agent-first-chat"))
    loop = asyncio.get_running_loop()
    began = loop.time()
    deadline = began + 10
    while any(not a.parked for a in held) and loop.time() < deadline:
        for a in held:
            if not a.parked:
                await kit.worker.advance(a)
        await asyncio.sleep(0.05)
    for a in held:
        assert a.parked, "an idle run still holds its worker"
        await kit.worker.drive(a)
    # Two workers free: the queue moves in order, the agent run included.
    first = await kit.worker.claim_and_start()
    second = await kit.worker.claim_and_start()
    assert {first.run_id, second.run_id} == {third.id, agent.id}
    assert loop.time() - began < 5
    assert row(su, agent.id, "status")[0] == "running"


async def test_assistant_run_of_an_ended_conversation_ends_at_idle(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    kit.assistant.limits = kit.assistant.limits.model_copy(update={"idle_pause_s": 1})
    run = await kit.service.start_run(ctx, assistant_start("onb-1"))
    active = await claimed(kit, run.id)
    assert active.assistant and active.idle_pause_s == 1
    await answered(kit, active, ctx, 1)
    # The wizard completed during that answer: M15 now says the conversation ended.
    kit.assistant.closed.add(run.id)
    await asyncio.sleep(1.3)
    await kit.worker.drive(active)
    assert row(su, run.id, "status", "status_reason") == ("succeeded", "conversation_closed")
    assert kit.runner.snapshots == []
    assert ("m10", "stop_box", active.box_id) in kit.log.calls


async def test_an_open_assistant_conversation_pauses_at_its_own_short_idle(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Not ended: asked once, then paused at the definition's idle period, not the worker's."""
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    kit.assistant.limits = kit.assistant.limits.model_copy(update={"idle_pause_s": 1})
    run = await kit.service.start_run(ctx, assistant_start("build-1", "build_agent"))
    active = await claimed(kit, run.id)
    await answered(kit, active, ctx, 1)
    await asyncio.sleep(1.3)
    await kit.worker.drive(active)
    assert row(su, run.id, "status", "status_reason") == ("waiting", "paused")
    asked = [c for c in kit.log.calls if c[:2] == ("m15", "get_assistant_definition")]
    assert len(asked) >= 2  # the claim's, and at least the one at idle
    assert not active.verdict


async def test_an_ended_conversation_ends_its_run_at_a_claim_without_a_box(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(ctx, assistant_start("onb-2"))
    kit.assistant.closed.add(run.id)
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run.id
    await kit.worker.drive(active)
    assert row(su, run.id, "status", "status_reason") == ("succeeded", "conversation_closed")
    assert "start_box" not in kit.log.operations()
    assert "revoke_run_credential" in kit.log.operations()


async def test_input_racing_the_end_is_refused_by_m9(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Round 2 of the contract: between M9's decision to end an assistant run and its terminal
    write, an input by any door (here ``sendRunInput`` directly) is refused, never accepted and
    left unanswered on a ``succeeded`` run."""
    from oaf_kernel.db import scoped_transaction
    from oaf_kernel.errors import ApiError

    from oaf_orchestrator.long_lived.pause import mark_closing

    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    kit.assistant.limits = kit.assistant.limits.model_copy(update={"idle_pause_s": 1})
    run = await kit.service.start_run(ctx, assistant_start("onb-race"))
    active = await claimed(kit, run.id)
    await answered(kit, active, ctx, 1)
    await asyncio.sleep(1.3)
    async with scoped_transaction(worker_engine, active.ctx) as conn:
        assert await mark_closing(conn, run.id, active.claim.fencing, 1) is True
    assert row(su, run.id, "status", "status_reason") == ("running", "conversation_closed")
    try:
        await kit.service.send_input(ctx, run.id, {"message": "too late"})
    except ApiError as refused:
        assert refused.code == "run.not_accepting_input"
    else:
        raise AssertionError("an input to a run M9 is ending was accepted")
    count = su.execute(
        "SELECT count(*) FROM m09_orchestrator.run_inputs WHERE run_id = %s",
        (as_uuid(run.id),),
    ).fetchone()
    assert count is not None and count[0] == 1


async def test_a_resumed_run_does_not_read_as_long_waiting(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A run queued again keeps its old ``queued_at``; the wait is the worker's own observation,
    so an idle run is not paused in the moment before a free worker takes the resumed one."""
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(
        app_engine,
        worker_engine,
        idle_pause_s=OWN_IDLE_S,
        pressure_idle_s=GRACE_S,
        pressure_wait_s=5.0,
    )
    run = await kit.service.start_run(ctx, long_lived(key="idle-seen"))
    active = await claimed(kit, run.id)
    await answered(kit, active, ctx, 1)
    old = await kit.service.start_run(ctx, start_request(key="old-queued"))
    # As a resumed run reads: queued again, its queued_at an hour old.
    su.execute(
        "UPDATE m09_orchestrator.runs SET queued_at = now() - interval '1 hour' WHERE id = %s",
        (as_uuid(old.id),),
    )
    await asyncio.sleep(GRACE_S + 0.2)
    assert await kit.worker.advance(active) is True
    assert not active.parked


async def test_a_cancel_leaves_the_closing_mark(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Round 3 of the contract: a cancel between the mark and the terminal write does not replace
    the mark, which is what refuses input until the run has ended."""
    from oaf_kernel.db import scoped_transaction

    from oaf_orchestrator.long_lived.pause import mark_closing

    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    kit.assistant.limits = kit.assistant.limits.model_copy(update={"idle_pause_s": 1})
    run = await kit.service.start_run(ctx, assistant_start("onb-cancel"))
    active = await claimed(kit, run.id)
    await answered(kit, active, ctx, 1)
    await asyncio.sleep(1.3)
    async with scoped_transaction(worker_engine, active.ctx) as conn:
        assert await mark_closing(conn, run.id, active.claim.fencing, 1) is True
    await kit.service.cancel_run(ctx, run.id, "changed my mind")
    assert row(su, run.id, "status", "status_reason") == ("running", "conversation_closed")


# --- a discarded conversation (OpenAgenticFramework#664) ------------------------------------------


async def inputs_of(su: Any, run_id: str) -> int:
    found = su.execute(
        "SELECT count(*) FROM m09_orchestrator.run_inputs WHERE run_id = %s", (as_uuid(run_id),)
    ).fetchone()
    assert found is not None
    return int(found[0])


async def refused_input(kit: Any, ctx: Any, run_id: str) -> str:
    from oaf_kernel.errors import ApiError

    try:
        await kit.service.send_input(ctx, run_id, {"message": "after the discard"})
    except ApiError as refused:
        return refused.code
    raise AssertionError("an input to a run whose conversation was discarded was accepted")


async def test_input_to_an_idle_run_asked_to_cancel_is_refused(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Discard cancels the run. Its box is up and idle, so the cancel waits for its lease holder;
    a direct ``sendRunInput`` in that window is refused, never accepted and left unanswered."""
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(ctx, assistant_start("disc-idle", "build_agent"))
    active = await claimed(kit, run.id)
    await answered(kit, active, ctx, 1)
    await kit.service.cancel_run(ctx, run.id, "conversation_discarded")
    assert row(su, run.id, "status", "status_reason") == ("running", "cancel_requested")
    assert await refused_input(kit, ctx, run.id) == "run.not_accepting_input"
    assert await inputs_of(su, run.id) == 1
    await kit.worker.drive(active)
    assert row(su, run.id, "status")[0] == "cancelled"
    assert await refused_input(kit, ctx, run.id) == "run.not_accepting_input"


async def test_a_paused_run_of_a_discarded_conversation_takes_no_input_and_starts_no_box(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    kit.assistant.limits = kit.assistant.limits.model_copy(update={"idle_pause_s": 1})
    run = await kit.service.start_run(ctx, assistant_start("disc-paused", "build_agent"))
    active = await claimed(kit, run.id)
    await answered(kit, active, ctx, 1)
    await asyncio.sleep(1.3)
    await kit.worker.drive(active)
    assert row(su, run.id, "status", "status_reason") == ("waiting", "paused")
    await kit.service.cancel_run(ctx, run.id, "conversation_discarded")
    assert row(su, run.id, "status")[0] == "cancelled"
    assert await refused_input(kit, ctx, run.id) == "run.not_accepting_input"
    assert await kit.worker.claim_and_start() is None


async def test_a_paused_run_woken_after_its_conversation_closed_ends_without_a_box(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The backstop, with the cancel not made: an input wakes the paused run, and its next claim
    reads ``assistant.conversation_closed`` and ends it with no box."""
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    kit.assistant.limits = kit.assistant.limits.model_copy(update={"idle_pause_s": 1})
    run = await kit.service.start_run(ctx, assistant_start("disc-woken", "build_agent"))
    active = await claimed(kit, run.id)
    await answered(kit, active, ctx, 1)
    await asyncio.sleep(1.3)
    await kit.worker.drive(active)
    assert row(su, run.id, "status", "status_reason") == ("waiting", "paused")
    kit.assistant.closed.add(run.id)
    kit.log.calls.clear()
    await kit.service.send_input(ctx, run.id, {"message": "woken"})
    woken = await kit.worker.claim_and_start()
    assert woken is not None and woken.run_id == run.id
    await kit.worker.drive(woken)
    assert row(su, run.id, "status", "status_reason") == ("succeeded", "conversation_closed")
    assert "start_box" not in kit.log.operations()


async def test_an_open_action_of_a_discarded_conversation_resumes_no_work(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The card an assistant asked goes with its run: once the run is cancelled no answer is taken
    and nothing is left to claim. Without the cancel (the backstop), an answer wakes the run and
    its claim ends it with no box."""
    from oaf_kernel.errors import ApiError

    from tests.db.test_pending import APPROVE, action_row, colleague, form, pending_service

    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    for key, cancelled in (("disc-card", True), ("disc-card-2", False)):
        run = await kit.service.start_run(ctx, assistant_start(key, "build_agent"))
        active = await claimed(kit, run.id)
        made = await pending.create_pending_action(active.ctx, form(run.id))
        await kit.worker.drive(active)
        assert row(su, run.id, "status")[0] == "waiting"
        kit.assistant.closed.add(run.id)
        kit.log.calls.clear()
        if cancelled:
            await kit.service.cancel_run(ctx, run.id, "conversation_discarded")
            assert action_row(su, made.id)[0] == "cancelled"
            try:
                await pending.answer_pending_action(
                    colleague(rows, caller).context(), made.id, APPROVE
                )
            except ApiError as refused:
                assert refused.code == "pending_action.already_answered"
            else:
                raise AssertionError("a cancelled action was answered")
            assert await kit.worker.claim_and_start() is None
            assert row(su, run.id, "status")[0] == "cancelled"
        else:
            await pending.answer_pending_action(colleague(rows, caller).context(), made.id, APPROVE)
            woken = await kit.worker.claim_and_start()
            assert woken is not None and woken.run_id == run.id
            await kit.worker.drive(woken)
            assert row(su, run.id, "status", "status_reason") == (
                "succeeded",
                "conversation_closed",
            )
        assert "start_box" not in kit.log.operations()
