# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The assistant's changes: ``assistant_change``, ``consume_approved_action`` and who may answer
(P3-5d; contract M9 section 2, R12, R14, R25, R26).

The assistant's own run kind is M15's and is not on the pinned kernel (oaf-kernel#29): an agent run
stands in for it. Everything measured here is M9's and the same for either: the creator is a run,
the binding is M06's ``approval_view``, and only the run that created an action consumes it.
"""

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from oaf_kernel.contracts.m01_identity import TargetRef
from oaf_kernel.contracts.m08_workflows import ApprovalView as WorkflowApprovalView
from oaf_kernel.contracts.m08_workflows import DiffEntry
from oaf_kernel.contracts.m09_orchestrator import (
    ConfirmedCall,
    PendingActionAnswer,
    PendingActionCreate,
)
from oaf_kernel.errors import ApiError

from oaf_orchestrator.engine.worker import ActiveRun
from oaf_orchestrator.pending.deadlines import apply_due_deadlines
from tests.db.gate.conftest import APPROVE, REJECT, Gate, agent, as_uuid
from tests.db.test_pending import pass_the_deadline

TARGET = "agt_" + "e" * 32
CALL = ConfirmedCall(
    operation_id="updateAgentDraft", target_kind="agent", target_id=TARGET, revision=4
)


def _change(run_id: str | None, call: ConfirmedCall = CALL, **extra: Any) -> PendingActionCreate:
    return PendingActionCreate.model_validate(
        {
            "kind": "assistant_change",
            "run_id": run_id,
            "subject": "Rename the agent",
            "description": "the assistant's own words about the change",
            "confirms": call.model_dump(),
            **extra,
        }
    )


def _codes(raised: pytest.ExceptionInfo[ApiError]) -> tuple[str, int]:
    return raised.value.code, raised.value.status


async def _asked(gate: Gate, key: str = "ac-1", **extra: Any) -> tuple[str, ActiveRun, Any]:
    """The run asks to change ``TARGET`` at its current draft revision 4."""
    gate.kit.agents.draft(TARGET, 4, "sha256:draft-4", "- old\n+ new")
    run_id, active = await gate.start(agent(), key=key)
    created = await gate.pending.create_pending_action(active.ctx, _change(run_id, **extra))
    return run_id, active, created


async def _resumed_after(gate: Gate, active: ActiveRun, action_id: str, answer: Any) -> ActiveRun:
    """The starter answers (the person the run acts for); the run resumes in a fresh claim."""
    await gate.kit.worker.drive(active)
    await gate.pending.answer_pending_action(gate.caller.context(), action_id, answer)
    nxt = await gate.kit.worker.claim_and_start()
    assert nxt is not None and nxt.run_id == active.run_id
    return nxt


async def test_assistant_change_shows_platform_rendered_diff(gate: Gate) -> None:
    run_id, active, created = await _asked(gate)
    assert created.change_diff == "- old\n+ new"  # M06's diff, not the assistant's text
    assert created.change_diff != created.description
    assert created.content_hash == "sha256:draft-4"
    assert created.confirms == CALL
    assert (created.created_by_kind, created.created_by_run) == ("run", run_id)
    shown = await gate.pending.get_pending_action(gate.caller.context(), created.id)
    assert (shown.change_diff, shown.content_hash) == ("- old\n+ new", "sha256:draft-4")
    assert ("m06", "approval_view", f"{TARGET}:4") in gate.kit.log.calls
    await gate.settle(active)


async def test_the_confirmation_read_carries_the_served_operation_and_the_target(
    gate: Gate,
) -> None:
    """oaf-orchestrator#99 (oaf-kernel#236): the read M9 makes to bind the draft names the
    operation it serves and the one target the action confirms, which is all M1 admits it on."""
    run_id, active, _ = await _asked(gate)
    assert gate.kit.agents.served == [
        ("createPendingAction", TargetRef(kind="agent", id=TARGET)),
    ]
    await gate.settle(active)


async def test_assistant_change_binds_a_workflow_draft_through_m08(gate: Gate) -> None:
    """Workflows (M08, phase 4): the same binding, through M08's ``approval_view``; its node-level
    diff is stored as M08 rendered it, and a stale revision is refused, storing nothing."""
    workflow_id = "wf_" + "f" * 32
    entry = DiffEntry(target="node", id="n1", change="added", after={"kind": "core.code"})
    gate.kit.workflows.draft(
        workflow_id, 3, WorkflowApprovalView(content_hash="sha256:wf-3", diff=[entry])
    )
    run_id, active = await gate.start(agent())
    call = ConfirmedCall(
        operation_id="publishWorkflow", target_kind="workflow", target_id=workflow_id, revision=3
    )
    created = await gate.pending.create_pending_action(active.ctx, _change(run_id, call))
    assert created.content_hash == "sha256:wf-3"
    assert created.change_diff is not None
    assert json.loads(created.change_diff) == [entry.model_dump(mode="json")]
    assert gate.kit.workflows.served == [
        ("createPendingAction", TargetRef(kind="workflow", id=workflow_id)),
    ]
    stale = call.model_copy(update={"revision": 2})
    with pytest.raises(ApiError) as refused:
        await gate.pending.create_pending_action(active.ctx, _change(run_id, stale))
    assert _codes(refused) == ("pending_action.changed_since_approval", 409)
    await gate.settle(active)


async def test_assistant_change_refuses_a_target_no_module_binds(gate: Gate) -> None:
    """Only agents (M06) and workflows (M08) have an ``approval_view``; nothing else is stored."""
    gate.kit.agents.draft(TARGET, 4, "sha256:draft-4", "- old\n+ new")
    run_id, active = await gate.start(agent())
    other = CALL.model_copy(update={"target_kind": "template"})
    with pytest.raises(ApiError) as refused:
        await gate.pending.create_pending_action(active.ctx, _change(run_id, other))
    assert _codes(refused) == ("request.validation", 400)
    # And ``confirms`` on any other kind would be shown as if it bound a call.
    with pytest.raises(ApiError) as stray:
        await gate.pending.create_pending_action(
            active.ctx,
            PendingActionCreate(
                kind="form", run_id=run_id, subject="s", description="d", confirms=CALL
            ),
        )
    assert _codes(stray) == ("request.validation", 400)
    assert gate.su.execute(
        "SELECT count(*) FROM m09_orchestrator.pending_actions WHERE run_id = %s",
        (as_uuid(run_id),),
    ).fetchone() == (0,)
    await gate.settle(active)


async def test_on_behalf_of_user_may_answer_the_assistants_action(gate: Gate) -> None:
    run_id, active, created = await _asked(gate)
    await gate.kit.worker.drive(active)
    # Never the run's own credential (R12) ...
    with pytest.raises(ApiError) as own:
        await gate.pending.answer_pending_action(active.ctx, created.id, APPROVE)
    assert _codes(own) == ("auth.forbidden", 403)
    # ... and the person it acts for may.
    answered = await gate.pending.answer_pending_action(gate.caller.context(), created.id, APPROVE)
    assert answered.status == "approved" and answered.answered_by_kind == "session"
    assert answered.answered_by is not None
    assert answered.answered_by.id == gate.caller.context().actor.id


async def test_run_credential_cannot_answer_any_pending_action(gate: Gate) -> None:
    """Not its own action, not another run's, and it lists none (R12)."""
    _, active, created = await _asked(gate)
    _, box, theirs = await _asked(gate, key="ac-2")
    for ctx in (active.ctx, box.ctx):
        for action_id in (created.id, theirs.id):
            with pytest.raises(ApiError) as refused:
                await gate.pending.answer_pending_action(ctx, action_id, APPROVE)
            assert _codes(refused) == ("auth.forbidden", 403)
    await gate.settle(active)
    await gate.settle(box)


async def test_approved_assistant_change_is_signalled_to_assistant_run(gate: Gate) -> None:
    run_id, active, created = await _asked(gate)
    resumed = await _resumed_after(gate, active, created.id, APPROVE)
    signalled = [p for t, p in gate.events(run_id) if t == "run.input.received"]
    assert signalled == [
        {
            "run_id": run_id,
            "seq": 1,
            "pending_action_id": created.id,
            "approved_action_id": created.id,
        }
    ]
    inputs = await gate.kit.service.list_inputs(resumed.ctx, run_id, resumed.claim.fencing, 0)
    assert [(i.seq, i.payload) for i in inputs] == [(1, {"approved_action_id": created.id})]
    await gate.settle(resumed)
    # A rejected change signals nothing.
    other, box, rejected = await _asked(gate, key="ac-2")
    again = await _resumed_after(gate, box, rejected.id, REJECT)
    assert [t for t, _ in gate.events(other)].count("run.input.received") == 0
    assert await gate.kit.service.list_inputs(again.ctx, other, again.claim.fencing, 0) == []
    await gate.settle(again)


async def test_an_approval_already_used_is_listed_with_nothing_to_answer(gate: Gate) -> None:
    """OpenAgenticFramework#750: the approval's input is read only after the turn that was running
    ends, and by then that turn may have used the action. Listed as it was queued, it started a
    turn on an action already used (measured on the owner's tester: three such turns in one
    build). Listed empty, the engine finishes it without a model call (``carried nothing``)."""
    run_id, active, created = await _asked(gate)
    resumed = await _resumed_after(gate, active, created.id, APPROVE)
    await gate.pending.consume_approved_action(resumed.ctx, created.id, CALL, "sha256:draft-4")
    inputs = await gate.kit.service.list_inputs(resumed.ctx, run_id, resumed.claim.fencing, 0)
    assert [(i.seq, i.payload) for i in inputs] == [(1, {})]
    # The input itself is kept as queued: only what the box is handed changes.
    stored = gate.su.execute(
        "SELECT payload FROM m09_orchestrator.run_inputs WHERE run_id = %s AND seq = 1",
        (as_uuid(run_id),),
    ).fetchone()
    assert stored is not None and stored[0] == {"approved_action_id": created.id}
    await gate.settle(resumed)


async def test_consume_approved_action_once_for_its_call_only(gate: Gate) -> None:
    run_id, active, created = await _asked(gate)
    # Open: nothing to consume yet.
    with pytest.raises(ApiError) as early:
        await gate.pending.consume_approved_action(active.ctx, created.id, CALL, "sha256:draft-4")
    assert _codes(early) == ("pending_action.not_approved", 403)
    box = await _resumed_after(gate, active, created.id, APPROVE)
    for elsewhere in (
        CALL.model_copy(update={"revision": 5}),
        CALL.model_copy(update={"operation_id": "publishAgent"}),
        CALL.model_copy(update={"target_id": "agt_" + "f" * 32}),
    ):
        with pytest.raises(ApiError) as refused:
            await gate.pending.consume_approved_action(
                box.ctx, created.id, elsewhere, "sha256:draft-4"
            )
        assert _codes(refused) == ("pending_action.not_approved", 403)
    # Another run of the tenant, and a person, consume nothing.
    _, other = await gate.start(agent(), key="ac-3")
    with pytest.raises(ApiError) as theirs:
        await gate.pending.consume_approved_action(other.ctx, created.id, CALL, "sha256:draft-4")
    assert _codes(theirs) == ("pending_action.not_approved", 403)
    with pytest.raises(ApiError) as person:
        await gate.pending.consume_approved_action(
            gate.caller.context(), created.id, CALL, "sha256:draft-4"
        )
    assert _codes(person) == ("auth.forbidden", 403)
    # An id that names nothing answers as another run's would.
    with pytest.raises(ApiError) as missing:
        await gate.pending.consume_approved_action(
            box.ctx, "pact_" + "0" * 32, CALL, "sha256:draft-4"
        )
    assert _codes(missing) == ("pending_action.not_approved", 403)
    await gate.pending.consume_approved_action(box.ctx, created.id, CALL, "sha256:draft-4")
    with pytest.raises(ApiError) as twice:
        await gate.pending.consume_approved_action(box.ctx, created.id, CALL, "sha256:draft-4")
    assert _codes(twice) == ("pending_action.already_used", 409)
    assert (await gate.pending.get_pending_action(gate.caller.context(), created.id)).used_at
    await gate.settle(box)
    await gate.settle(other)


async def test_consume_compares_the_request_digest_only_when_the_approval_binds_one(
    gate: Gate,
) -> None:
    """oaf-kernel#204, oaf-api#527: an approval bound to one request body admits that body only; an
    approval that binds none still admits its call when the receiving module sends a digest."""
    approved_body, other_body = "a" * 64, "b" * 64
    bound_call = CALL.model_copy(update={"request_digest": approved_body})
    _, active, created = await _asked(gate, call=bound_call)
    box = await _resumed_after(gate, active, created.id, APPROVE)
    for elsewhere in (
        bound_call.model_copy(update={"request_digest": other_body}),
        bound_call.model_copy(update={"request_digest": None}),
    ):
        with pytest.raises(ApiError) as refused:
            await gate.pending.consume_approved_action(
                box.ctx, created.id, elsewhere, "sha256:draft-4"
            )
        assert _codes(refused) == ("pending_action.not_approved", 403)
    assert gate.action(created.id)[2] is None
    await gate.pending.consume_approved_action(box.ctx, created.id, bound_call, "sha256:draft-4")
    await gate.settle(box)

    _, active, unbound = await _asked(gate, key="ac-unbound")
    box = await _resumed_after(gate, active, unbound.id, APPROVE)
    recomputed = CALL.model_copy(update={"request_digest": other_body})
    await gate.pending.consume_approved_action(box.ctx, unbound.id, recomputed, "sha256:draft-4")
    assert (await gate.pending.get_pending_action(gate.caller.context(), unbound.id)).used_at
    await gate.settle(box)


async def test_consume_refused_for_a_rejected_change(gate: Gate) -> None:
    """A person said no: answered by a person, by the right run, for this call -- and refused."""
    _, active, created = await _asked(gate)
    box = await _resumed_after(gate, active, created.id, REJECT)
    with pytest.raises(ApiError) as refused:
        await gate.pending.consume_approved_action(box.ctx, created.id, CALL, "sha256:draft-4")
    assert _codes(refused) == ("pending_action.not_approved", 403)
    assert gate.action(created.id)[1:3] == ("rejected", None)
    await gate.settle(box)


async def test_consume_refused_when_draft_changed_since_approval(gate: Gate) -> None:
    run_id, active, created = await _asked(gate)
    box = await _resumed_after(gate, active, created.id, APPROVE)
    # Written after the approval: same operation, target and revision, another draft.
    with pytest.raises(ApiError) as changed:
        await gate.pending.consume_approved_action(
            box.ctx, created.id, CALL, "sha256:draft-4-edited"
        )
    assert _codes(changed) == ("pending_action.changed_since_approval", 409)
    assert gate.action(created.id)[2] is None
    # And a revision that is not the current draft cannot be put up for approval at all.
    with pytest.raises(ApiError) as not_current:
        await gate.pending.create_pending_action(
            box.ctx, _change(run_id, CALL.model_copy(update={"revision": 3}))
        )
    assert _codes(not_current) == ("pending_action.changed_since_approval", 409)
    await gate.settle(box)


async def test_assistant_change_cannot_be_approved_by_deadline(
    gate: Gate, worker_engine: Any, links: Any
) -> None:
    later = datetime.now(UTC) + timedelta(hours=1)
    gate.kit.agents.draft(TARGET, 4, "sha256:draft-4", "- old\n+ new")
    run_id, active = await gate.start(agent())
    with pytest.raises(ApiError) as yes:
        await gate.pending.create_pending_action(
            active.ctx, _change(run_id, deadline=later, deadline_outcome="approve")
        )
    assert _codes(yes) == ("pending_action.deadline_outcome_not_allowed", 403)
    created = await gate.pending.create_pending_action(
        active.ctx, _change(run_id, deadline=later, deadline_outcome="reject")
    )
    await gate.kit.worker.drive(active)
    links(gate.caller.tenant_id)
    pass_the_deadline(gate.su, created.id)
    assert await apply_due_deadlines(worker_engine) == 1
    assert gate.action(created.id)[1] == "rejected"
    box = await gate.kit.worker.claim_and_start()
    assert box is not None and box.run_id == run_id
    with pytest.raises(ApiError) as never:
        await gate.pending.consume_approved_action(box.ctx, created.id, CALL, "sha256:draft-4")
    assert _codes(never) == ("pending_action.not_approved", 403)
    await gate.settle(box)


async def test_consume_refused_for_an_approval_not_given_by_a_person(gate: Gate) -> None:
    """Approved, but by a deadline (an action a person created may carry ``approve``): never
    consumable, R25. Planted on the row, since no answer path can write it for a run's action."""
    run_id, active, created = await _asked(gate)
    await gate.kit.worker.drive(active)
    gate.su.execute(
        "UPDATE m09_orchestrator.pending_actions SET status = 'approved', "
        "answered_by_kind = 'deadline', answered_at = now() WHERE id = %s",
        (as_uuid(created.id),),
    )
    gate.su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'queued', lease_owner = NULL, "
        "lease_expires_at = NULL, box_id = NULL WHERE id = %s",
        (as_uuid(run_id),),
    )
    box = await gate.kit.worker.claim_and_start()
    assert box is not None and box.run_id == run_id
    with pytest.raises(ApiError) as refused:
        await gate.pending.consume_approved_action(box.ctx, created.id, CALL, "sha256:draft-4")
    assert _codes(refused) == ("pending_action.not_approved", 403)
    await gate.settle(box)


async def test_form_from_a_run_answers_approve_or_reject(gate: Gate) -> None:
    """Gaps 7: the assistant's connection request is a ``form`` its person approves or rejects."""
    for decision in ("approve", "reject"):
        run_id, active = await gate.start(agent(), key=f"form-{decision}")
        made = await gate.pending.create_pending_action(
            active.ctx,
            PendingActionCreate(
                kind="form",
                run_id=run_id,
                subject="Connect GitHub",
                description="The assistant asks to connect an account.",
                form_schema={"type": "object"},
            ),
        )
        await gate.kit.worker.drive(active)
        answered = await gate.pending.answer_pending_action(
            gate.caller.context(), made.id, PendingActionAnswer(decision=decision)
        )
        assert answered.status == ("approved" if decision == "approve" else "rejected")
        resumed = await gate.kit.worker.claim_and_start()  # either answer resumes the run
        assert resumed is not None and resumed.run_id == run_id
        await gate.settle(resumed)
