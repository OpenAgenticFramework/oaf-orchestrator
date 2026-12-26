# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A ``tool_approval`` shows the call it gates, and only to a reader of the run's events
(OpenAgenticFramework#27, contract M9 *Amendments (2026-12-25)*).

The two kernel names are run here under their own names, against a real ledger row. Every "not
shown" below sits beside a read that does show the call, so none passes because nothing was stored.
"""

import json
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient
from oaf_kernel.contracts.m09_orchestrator import (
    OperationIntent,
    PendingActionFilter,
    ProposedCall,
    args_digest,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.pagination import PageParams

from oaf_orchestrator.app import create_app
from oaf_orchestrator.engine.worker import ActiveRun
from oaf_orchestrator.settings import Settings
from tests.db.gate.conftest import APPROVE, Gate, agent, as_uuid, pin, tool, use
from tests.dbfixtures import Rows

SEND = tool("notes.send")
OTHER = tool("notes.other")
#: What a reader without the run's data must never be sent.
PLANTED = "planted@example.com"
#: Shaped as a platform credential is, and nobody's.
CREDENTIAL = f"oafr_ten_{'0' * 32}_{'a' * 64}"
ARGS: dict[str, Any] = {"to": PLANTED, "channel": 1234567890123456789, "body": {"text": "hi é"}}


def calling(
    gate: Gate, active: ActiveRun, args: dict[str, Any], *, found: Any = SEND
) -> OperationIntent:
    intent = gate.intent(active, pin(found), args=args_digest(args))
    return OperationIntent.model_validate(
        intent.model_dump()
        | {"proposed_call": ProposedCall(schema_version=found.schema_version, input=args)}
    )


async def gated(gate: Gate, active: ActiveRun, args: dict[str, Any], **kw: Any) -> str:
    decided = await gate.ledger.begin_operation(active.ctx, calling(gate, active, args, **kw))
    assert decided.action == "await_approval" and decided.pending_action_id is not None
    return decided.pending_action_id


async def test_tool_approval_shows_its_approver_the_call_it_gates(gate: Gate, rows: Rows) -> None:
    gate.describe(SEND, OTHER)
    run_id, active = await gate.start(agent(use(SEND), use(OTHER)))
    action_id = await gated(gate, active, ARGS)
    await gate.kit.worker.drive(active)  # parks the run
    # A second run waits too: each card shows its own entry's call.
    _, other = await gate.start(agent(use(SEND), use(OTHER)), key="gate-2")
    second_id = await gated(gate, other, {"n": 2}, found=OTHER)
    await gate.kit.worker.drive(other)

    tenant = as_uuid(gate.caller.tenant_id)
    call = None
    for kind in ("session", "api_key"):
        reader = rows.credential(kind, tenant=tenant)
        read = await gate.pending.get_pending_action(reader.context(), action_id)
        call = read.proposed_call
        assert call is not None and (call.tool_id, call.schema_version) == ("notes.send", 1)
        assert json.loads(call.arguments) == ARGS and '"channel":1234567890123456789' in (
            call.arguments
        )
        assert call.args_digest == args_digest(ARGS) and not call.masked
    second = await gate.pending.get_pending_action(gate.approver.context(), second_id)
    assert second.proposed_call is not None and second.proposed_call.arguments == '{"n":2}'

    # Never in a list, nor to another tenant.
    listed = await gate.pending.list_pending_actions(
        gate.approver.context(), PendingActionFilter(run_id=run_id), PageParams()
    )
    assert [a.id for a in listed.items] == [action_id]
    assert all(a.proposed_call is None for a in listed.items)
    with pytest.raises(ApiError) as stranger:
        await gate.pending.get_pending_action(rows.credential("session").context(), action_id)
    assert stranger.value.status == 404
    # Nor in an event M9 wrote about it, nor in the card's own words.
    assert "run.run.waiting" in [t for t, _ in gate.events(run_id)]
    assert PLANTED not in json.dumps([p for _, p in gate.events(run_id)])
    assert PLANTED not in listed.items[0].model_dump_json()

    # Kept until the approval is used, then gone with the stored call.
    approved = await gate.pending.answer_pending_action(gate.approver.context(), action_id, APPROVE)
    assert approved.proposed_call == call
    resumed = await gate.kit.worker.claim_and_start()
    assert resumed is not None and resumed.run_id == run_id
    own = await gate.pending.get_pending_action(resumed.ctx, action_id)
    assert own.id == action_id and own.proposed_call is None  # a run asks ``getOperation``
    assert (
        await gate.ledger.begin_operation(resumed.ctx, calling(gate, resumed, ARGS))
    ).action == ("proceed")
    used = await gate.pending.get_pending_action(gate.approver.context(), action_id)
    assert used.status == "approved" and used.proposed_call is None
    await gate.settle(resumed)


async def test_an_approval_link_reads_the_action_and_never_its_call(gate: Gate, rows: Rows) -> None:
    """A link is opened from an email or a chat and reads no run event, so what it is sent has no
    argument and does not say there is one. Read as it is served, over the route."""
    gate.describe(SEND)
    _, active = await gate.start(agent(use(SEND)))
    action_id = await gated(gate, active, ARGS)
    tenant = as_uuid(gate.caller.tenant_id)
    app = create_app(
        Settings(), engine=gate.pending._engine, service=gate.kit.service, pending=gate.pending
    )
    seen = {}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://o") as client:
        for kind in ("approval_link", "session"):
            headers = {
                "Authorization": f"Service {rows.service('api')}",
                **rows.credential(kind, tenant=tenant).behalf(),
            }
            read = await client.get(f"/v1/pending-actions/{action_id}", headers=headers)
            assert read.status_code == 200, read.text
            seen[kind] = read
        link = {
            "Authorization": f"Service {rows.service('api')}",
            **rows.credential("approval_link", tenant=tenant).behalf(),
        }
        answered = await client.post(f"/v1/pending-actions/{action_id}/approve", headers=link)
        assert answered.status_code == 200, answered.text
    assert json.loads(seen["session"].json()["proposed_call"]["arguments"]) == ARGS  # the control
    for body in (seen["approval_link"], answered):
        assert body.json()["id"] == action_id
        assert "proposed_call" not in body.json() and PLANTED not in body.text
    await gate.settle(active)


async def test_tool_approval_shows_no_call_its_run_does_not_keep(gate: Gate) -> None:
    """A summary-only run stores no call, so its card has none; nor has the card of an engine that
    sent none. The control is the same call in a run that keeps its data."""
    gate.describe(SEND)
    shown = []
    for n, (summary_only, sent) in enumerate(((True, True), (False, False), (False, True))):
        run_id, active = await gate.start(agent(use(SEND)), key=f"kept-{n}")
        gate.su.execute(
            "UPDATE m09_orchestrator.runs SET summary_only = %s WHERE id = %s",
            (summary_only, as_uuid(run_id)),
        )
        if sent:
            action_id = await gated(gate, active, ARGS)
        else:
            decided = await gate.begin(active, pin(SEND), args=args_digest(ARGS))
            assert decided.pending_action_id is not None
            action_id = decided.pending_action_id
        stored = gate.su.execute(
            "SELECT proposed_call IS NOT NULL FROM m09_orchestrator.operation_ledger "
            "WHERE run_id = %s",
            (as_uuid(run_id),),
        ).fetchone()
        read = await gate.pending.get_pending_action(gate.approver.context(), action_id)
        assert stored is not None
        shown.append((stored[0], read.proposed_call is not None))
        await gate.kit.worker.drive(active)
    assert shown == [(False, False), (False, False), (True, True)]


async def test_a_stored_call_that_is_not_the_approved_one_is_not_shown(
    gate: Gate, caplog: pytest.LogCaptureFixture
) -> None:
    """The digest is what an approval binds. A row whose call no longer hashes to it is withheld
    and logged without a word of the call; put back, it is shown again."""
    gate.describe(SEND)
    run_id, active = await gate.start(agent(use(SEND)))
    action_id = await gated(gate, active, ARGS)
    ctx = gate.approver.context()

    def store(args: dict[str, Any]) -> None:
        gate.su.execute(
            "UPDATE m09_orchestrator.operation_ledger SET proposed_call = %s::jsonb "
            "WHERE run_id = %s",
            (json.dumps({"schema_version": 1, "input": args}), as_uuid(run_id)),
        )

    store(ARGS | {"to": "other@example.com"})
    withheld = await gate.pending.get_pending_action(ctx, action_id)
    assert withheld.tool_id == "notes.send" and withheld.proposed_call is None
    said = [r.getMessage() for r in caplog.records if action_id in r.getMessage()]
    assert len(said) == 1 and "example.com" not in said[0]
    store(ARGS)
    back = await gate.pending.get_pending_action(ctx, action_id)
    assert back.proposed_call is not None
    await gate.settle(active)


async def test_a_platform_credential_in_the_call_is_masked_and_said_to_be(gate: Gate) -> None:
    gate.describe(SEND)
    _, active = await gate.start(agent(use(SEND)))
    action_id = await gated(gate, active, ARGS | {"auth": f"Bearer {CREDENTIAL}"})
    read = await gate.pending.get_pending_action(gate.approver.context(), action_id)
    assert read.proposed_call is not None and read.proposed_call.masked
    shown = json.loads(read.proposed_call.arguments)
    assert shown == ARGS | {"auth": "Bearer [secret]"}
    await gate.settle(active)
