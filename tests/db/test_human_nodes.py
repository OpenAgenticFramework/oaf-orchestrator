# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Human nodes on the database (oaf-orchestrator#12; M09 section 9 *Approvals and forms*, R16, R25).

A ``human.approval`` or ``human.form`` parks its step: the lease holder creates a
``workflow_approval`` or ``form`` pending action in the transaction that stores the frontier
(0003v keys it by the ask), the run waits holding no box and no claim, its recipients are sent the
action once that transaction has committed, and an answer -- a person's, a link's, or a deadline's
through A15 -- puts the run back in the queue for a fresh claim that resumes the step.

The worker, the service, A15 and the fake M10 are the real wiring of ``tests/db/support.py``; M13
is a recorder (``RecordingNotifications``).
"""

import asyncio
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
from httpx import ASGITransport, AsyncClient
from oaf_kernel.contracts.m09_orchestrator import (
    DefinitionRef,
    PendingActionAnswer,
    PendingActionCreate,
    StartRunRequest,
    StepResult,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.app import create_app
from oaf_orchestrator.pending.service import PendingActionService
from oaf_orchestrator.settings import Settings
from tests.db.support import Wiring, wiring
from tests.dbfixtures import Credential, Rows
from tests.fakes import WORKFLOW_ID, descriptor, frozen_workflow
from tests.interpreter.support import edge, node

#: A run that kept its claim while it waits never leaves ``drive``: bounded, so that fails.
DRIVE_S = 60
SCHEMA = {
    "type": "object",
    "properties": {"name": {"type": "string"}},
    "required": ["name"],
    "additionalProperties": False,
}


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


# --- graphs ---------------------------------------------------------------------------------------


def decided(slug: str = "human.approval", **ask: Any) -> Any:
    """Platform only: the trigger, the human node, and one node on each of its two ports."""
    yes = "approved" if slug == "human.approval" else "submitted"
    return frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("ask", slug, **{"subject": "Ship it?", "mode": "all_items", **ask}),
            node("yes", "logic.merge", inputs=1),
            node("no", "logic.merge", inputs=1),
        ],
        [
            edge("manual", "ask"),
            edge("ask", "yes", yes, "in_1"),
            edge("ask", "no", "rejected", "in_1"),
        ],
    )


def box_ask_box(**ask: Any) -> Any:
    """A box step, the approval, then another box step on ``approved``."""
    return frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("before", "data.set", fields={"at": "'before'"}),
            node("ask", "human.approval", **{"subject": "Ship it?", "mode": "all_items", **ask}),
            node("after", "data.set", fields={"at": "'after'"}),
        ],
        [
            edge("manual", "before"),
            edge("before", "ask"),
            edge("ask", "after", "approved", "main"),
        ],
    )


def start(key: str, items: list[dict[str, Any]] | None = None) -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(kind="workflow", id=WORKFLOW_ID, version=1),
        input={"items": items or [{"n": 1}]},
        idempotency_key=key,
    )


def done(items: list[dict[str, Any]]) -> StepResult:
    return StepResult(
        status="succeeded", outputs={"main": items}, error=None, duration_ms=1, tokens=None
    )


# --- reading the database -------------------------------------------------------------------------


def uid(prefixed: str) -> str:
    return prefixed.partition("_")[2]


def run_row(su: psycopg.Connection, run_id: str, columns: str) -> tuple[Any, ...]:
    found = su.execute(
        f"SELECT {columns} FROM m09_orchestrator.runs WHERE id = %s", (uid(run_id),)
    ).fetchone()
    assert found is not None
    return tuple(found)


def actions(su: psycopg.Connection, run_id: str) -> list[tuple[Any, ...]]:
    """``(id, kind, status, ask_key, deadline_outcome, answered_by_kind)`` in ask order."""
    rows = su.execute(
        "SELECT id, kind, status, ask_key, deadline_outcome, answered_by_kind "
        "FROM m09_orchestrator.pending_actions WHERE run_id = %s ORDER BY ask_key",
        (uid(run_id),),
    ).fetchall()
    return [(from_uuid(r[0], "pact"), *r[1:]) for r in rows]


def events(su: psycopg.Connection, run_id: str, type_: str) -> list[dict[str, Any]]:
    return [
        r[0]
        for r in su.execute(
            "SELECT payload FROM m09_orchestrator.run_events WHERE run_id = %s AND type = %s "
            "ORDER BY seq",
            (uid(run_id), type_),
        ).fetchall()
    ]


def outputs(su: psycopg.Connection, run_id: str, node_id: str) -> list[Any]:
    """Every succeeded step record of the node: its output items."""
    return [
        r[0]
        for r in su.execute(
            "SELECT output FROM m09_orchestrator.steps "
            "WHERE run_id = %s AND node_id = %s AND status = 'succeeded' ORDER BY started_at",
            (uid(run_id), node_id),
        ).fetchall()
    ]


def skipped(su: psycopg.Connection, run_id: str) -> set[str]:
    return {
        r[0]
        for r in su.execute(
            "SELECT node_id FROM m09_orchestrator.steps WHERE run_id = %s AND status = 'skipped'",
            (uid(run_id),),
        ).fetchall()
    }


def pass_the_deadline(su: psycopg.Connection, action_id: str) -> None:
    """Every worker was down past the deadline: moved into the past on the database's clock."""
    su.execute(
        "UPDATE m09_orchestrator.pending_actions SET deadline = now() - interval '1 minute' "
        "WHERE id = %s",
        (uid(action_id),),
    )


# --- driving ---------------------------------------------------------------------------------


def pending_for(app_engine: AsyncEngine, kit: Wiring) -> PendingActionService:
    return PendingActionService(
        engine=app_engine, identity=kit.identity, descriptors=(descriptor(can_resume=True),)
    )


def colleague(rows: Rows, of: Credential, kind: str = "session") -> Credential:
    return rows.credential(kind, tenant=uuid.UUID(uid(of.tenant_id)))  # type: ignore[arg-type]


async def claim_and_drive(kit: Wiring) -> Any:
    active = await kit.worker.claim_and_start()
    assert active is not None
    await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)
    return active


APPROVE = PendingActionAnswer(decision="approve", comment="looks right")
REJECT = PendingActionAnswer(decision="reject", comment="not today")


# --- the tests -------------------------------------------------------------------------------


async def test_approval_waits_without_box_and_resumes_on_approve(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The done-when: a waiting approval holds no box and no claim; its answer resumes the run in
    a fresh claim, and a fresh box for the box step after it."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(box_ask_box())
    run = await kit.service.start_run(caller.context(), start("wf-approve"))

    first = await kit.worker.claim_and_start()
    assert first is not None and first.box_id is not None
    step = await kit.service.get_step_work(first.ctx, run.id, first.claim.fencing, "k1")
    assert step is not None and step.node_id == "before"
    await kit.service.report_step_result(
        first.ctx, run.id, step.step_id, first.claim.fencing, done([{"n": 1, "at": "before"}])
    )
    await asyncio.wait_for(kit.worker.drive(first), DRIVE_S)

    # Waiting for a person: no lease, no box, the box it had stopped.
    assert run_row(su, run.id, "status, lease_owner, box_id") == ("waiting", None, None)
    [(action_id, kind, status, key, outcome, _)] = actions(su, run.id)
    assert (kind, status, outcome) == ("workflow_approval", "open", None)
    assert key is not None and key.endswith(":all")
    [waiting] = events(su, run.id, "run.run.waiting")
    assert waiting["wait_kind"] == "pending_action"
    assert waiting["pending_action_id"] == action_id
    assert (await kit.runner.runner.get_box(first.ctx, first.box_id)).status == "gone"
    assert await kit.worker.claim_and_start() is None  # nothing to claim while it waits

    answer = await pending_for(app_engine, kit).answer_pending_action(
        colleague(rows, caller).context(), action_id, APPROVE
    )
    assert answer.status == "approved"
    assert run_row(su, run.id, "status, status_reason") == ("queued", "resumed")

    second = await kit.worker.claim_and_start()
    assert second is not None and second.box_id is not None
    assert second.box_id != first.box_id  # a fresh box, in a fresh claim
    assert second.claim.fencing > first.claim.fencing
    step = await kit.service.get_step_work(second.ctx, run.id, second.claim.fencing, "k2")
    assert step is not None and step.node_id == "after"
    [item] = step.items
    assert isinstance(item, dict)
    assert item["approval"]["decision"] == "approved"
    assert item["approval"]["comment"] == "looks right"
    assert item["approval"]["by"]["kind"] == "session"
    await kit.service.report_step_result(
        second.ctx, run.id, step.step_id, second.claim.fencing, done([{"n": 1, "at": "after"}])
    )
    await asyncio.wait_for(kit.worker.drive(second), DRIVE_S)
    assert run_row(su, run.id, "status") == ("succeeded",)
    (pc,) = run_row(su, run.id, "program_counter")
    assert pc["parked"] == [] and pc["effects"] == []


async def test_reject_routes_to_rejected_port(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A rejection sends the items out of ``rejected`` with ``approval``; ``approved`` is a branch
    not taken. A platform-only run never starts a box, waiting or not."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(decided())
    run = await kit.service.start_run(caller.context(), start("wf-reject", [{"n": 1}, {"n": 2}]))
    await claim_and_drive(kit)
    assert run_row(su, run.id, "status, lease_owner") == ("waiting", None)
    [(action_id, *_)] = actions(su, run.id)

    by = colleague(rows, caller)
    await pending_for(app_engine, kit).answer_pending_action(by.context(), action_id, REJECT)
    await claim_and_drive(kit)

    assert run_row(su, run.id, "status") == ("succeeded",)
    approval = {
        "decision": "rejected",
        "comment": "not today",
        "by": {"kind": "session", "id": f"usr_{by.subject.hex}"},
    }
    assert outputs(su, run.id, "no") == [
        [{"n": 1, "approval": approval}, {"n": 2, "approval": approval}]
    ]
    assert "yes" in skipped(su, run.id) and outputs(su, run.id, "yes") == []
    assert "start_box" not in kit.log.operations()


async def test_deadline_reject_routes_rejected_and_fail_run_fails(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    """A deadline applies the pinned node's outcome, once, also after a downtime: ``reject``
    resumes the run on ``rejected`` (answered by ``deadline``), ``fail_run`` fails it."""
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(decided(deadline_s=1800, deadline_outcome="reject"))
    rejected = await kit.service.start_run(caller.context(), start("wf-dl-reject"))
    await claim_and_drive(kit)
    [(action_id, _, _, _, outcome, _)] = actions(su, rejected.id)
    assert outcome == "reject"
    [waiting] = events(su, rejected.id, "run.run.waiting")
    assert "wake_at" in waiting

    await kit.worker.apply_deadlines()  # not due yet
    assert run_row(su, rejected.id, "status") == ("waiting",)
    pass_the_deadline(su, action_id)
    await asyncio.gather(kit.worker.apply_deadlines(), kit.worker.apply_deadlines())
    [(_, _, status, _, _, by_kind)] = actions(su, rejected.id)
    assert (status, by_kind) == ("rejected", "deadline")
    await claim_and_drive(kit)
    assert run_row(su, rejected.id, "status") == ("succeeded",)
    [[item]] = outputs(su, rejected.id, "no")
    assert item["approval"]["decision"] == "rejected"
    assert item["approval"]["by"]["kind"] == "deadline"

    kit.workflows.publish(decided(deadline_s=1800, deadline_outcome="fail_run"))
    failing = await kit.service.start_run(caller.context(), start("wf-dl-fail"))
    await claim_and_drive(kit)
    [(action_id, _, _, _, outcome, _)] = actions(su, failing.id)
    assert outcome == "fail_run"
    pass_the_deadline(su, action_id)
    await kit.worker.apply_deadlines()
    assert run_row(su, failing.id, "status, status_reason") == ("failed", "pending_action_timeout")
    assert actions(su, failing.id)[0][2] == "expired"
    assert await kit.worker.claim_and_start() is None


async def test_run_created_approval_deadline_approve_refused(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """R25: a timeout is never a yes. A node pinned with ``approve`` fails at its step and asks
    nobody; a run's own ``createPendingAction`` with ``approve`` is refused; and the table refuses
    the combination for a run-created action whatever wrote it."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(decided(deadline_s=600, deadline_outcome="approve"))
    run = await kit.service.start_run(caller.context(), start("wf-dl-approve"))
    await claim_and_drive(kit)
    assert run_row(su, run.id, "status") == ("failed",)
    [failed] = events(su, run.id, "run.engine.failed")
    assert failed["code"] == "pending_action.deadline_outcome_not_allowed"
    assert actions(su, run.id) == []
    assert kit.notifications.sent == []

    # The run's own create, through the service, with its run credential, while its box runs.
    kit.workflows.publish(box_ask_box())
    other = await kit.service.start_run(caller.context(), start("wf-dl-other"))
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == other.id
    later = datetime.now(UTC) + timedelta(minutes=10)
    with pytest.raises(ApiError) as refused:
        await pending_for(app_engine, kit).create_pending_action(
            active.ctx,
            PendingActionCreate(
                kind="workflow_approval",
                run_id=other.id,
                subject="s",
                description="d",
                deadline=later,
                deadline_outcome="approve",
            ),
        )
    assert (refused.value.code, refused.value.status) == (
        "pending_action.deadline_outcome_not_allowed",
        403,
    )
    with pytest.raises(psycopg.errors.CheckViolation):
        su.execute(
            "INSERT INTO m09_orchestrator.pending_actions (tenant_id, id, kind, run_id, "
            "created_by_kind, created_by_run, subject, description, deadline, deadline_outcome, "
            "ask_key) VALUES (%s, %s, 'workflow_approval', %s, 'run', %s, 's', 'd', "
            "now() + interval '1 hour', 'approve', 'k')",
            (
                uuid.UUID(uid(caller.tenant_id)),
                uuid.uuid4(),
                uuid.UUID(uid(other.id)),
                uuid.UUID(uid(other.id)),
            ),
        )


async def test_form_values_become_output_item(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A form's submitted values are the item out of ``submitted``, through the public
    ``submitPendingActionForm`` the gateway forwards."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(
        decided("human.form", form_schema=SCHEMA, description="For {{ items[0].n }}")
    )
    run = await kit.service.start_run(caller.context(), start("wf-form", [{"n": 7}]))
    await claim_and_drive(kit)
    [(action_id, kind, *_)] = actions(su, run.id)
    assert kind == "form"
    pending = pending_for(app_engine, kit)
    shown = await pending.get_pending_action(caller.context(), action_id)
    assert shown.form_schema == SCHEMA and shown.subject == "Ship it?"

    app = create_app(Settings(), engine=app_engine, service=kit.service, pending=pending)
    person = colleague(rows, caller)
    headers = {"Authorization": f"Service {rows.service('api')}", **person.behalf()}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://o") as client:
        answered = await client.post(
            f"/v1/pending-actions/{action_id}/submit",
            json={"values": {"name": "Ada"}, "comment": "filled"},
            headers=headers,
        )
    assert answered.status_code == 200, answered.text
    assert answered.json()["form_values"] == {"name": "Ada"}
    assert answered.json()["status"] == "approved"

    await claim_and_drive(kit)
    assert run_row(su, run.id, "status") == ("succeeded",)
    assert outputs(su, run.id, "yes") == [[{"name": "Ada"}]]
    assert "no" in skipped(su, run.id)


async def test_form_invalid_values_refused(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Values the node's ``form_schema`` does not accept are ``pending_action.form_invalid`` and
    change nothing, in process and over the route; a bare approval of a node's form is refused
    too, since it carries no values to become the item."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(decided("human.form", form_schema=SCHEMA))
    run = await kit.service.start_run(caller.context(), start("wf-form-bad"))
    await claim_and_drive(kit)
    [(action_id, *_)] = actions(su, run.id)
    pending = pending_for(app_engine, kit)
    person = colleague(rows, caller).context()
    for values in ({"name": 5}, {}, {"name": "x", "other": 1}, None):
        with pytest.raises(ApiError) as invalid:
            await pending.answer_pending_action(
                person, action_id, PendingActionAnswer(decision="submit", form_values=values)
            )
        assert (invalid.value.code, invalid.value.status) == ("pending_action.form_invalid", 422)
    with pytest.raises(ApiError) as bare:
        await pending.answer_pending_action(person, action_id, APPROVE)
    assert bare.value.code == "pending_action.form_invalid"

    app = create_app(Settings(), engine=app_engine, service=kit.service, pending=pending)
    headers = {
        "Authorization": f"Service {rows.service('api')}",
        **colleague(rows, caller).behalf(),
    }
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://o") as client:
        refused = await client.post(
            f"/v1/pending-actions/{action_id}/submit",
            json={"values": {"name": 5}},
            headers=headers,
        )
    assert (
        refused.status_code == 422
        and refused.json()["error"]["code"] == "pending_action.form_invalid"
    )
    assert actions(su, run.id)[0][2] == "open"
    assert run_row(su, run.id, "status") == ("waiting",)


async def test_recipients_notified_once_per_action(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Once per item asks one action per item, each sent to the node's recipients exactly once --
    not again when the run resumes for the first answer and waits again for the second. With no
    recipients, the run's starter is told. The run waits for every one of its actions."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    named = [f"usr_{'a' * 32}", f"usr_{'b' * 32}"]
    kit.workflows.publish(decided(mode="per_item", recipients=named, description="n={{ item.n }}"))
    run = await kit.service.start_run(caller.context(), start("wf-notify", [{"n": 1}, {"n": 2}]))
    await claim_and_drive(kit)
    asked = actions(su, run.id)
    assert [a[3].rsplit(":", 1)[1] for a in asked] == ["0", "1"]
    assert sorted(kit.notifications.sent) == sorted(
        (a[0], tuple(named), "pending_action.notify.workflow_approval", {"subject": "Ship it?"})
        for a in asked
    )
    descriptions = {
        r[0]
        for r in su.execute(
            "SELECT description FROM m09_orchestrator.pending_actions WHERE run_id = %s",
            (uid(run.id),),
        ).fetchall()
    }
    assert descriptions == {"n=1", "n=2"}

    pending = pending_for(app_engine, kit)
    person = colleague(rows, caller).context()
    await pending.answer_pending_action(person, asked[1][0], APPROVE)
    await claim_and_drive(kit)  # resumes, finds the first still open, waits again
    assert run_row(su, run.id, "status, lease_owner") == ("waiting", None)
    assert len(kit.notifications.sent) == 2  # nobody is told twice
    await pending.answer_pending_action(person, asked[0][0], REJECT)
    await claim_and_drive(kit)
    assert run_row(su, run.id, "status") == ("succeeded",)
    [[yes]] = outputs(su, run.id, "yes")
    [[no]] = outputs(su, run.id, "no")
    assert yes["n"] == 2 and no["n"] == 1
    assert len(kit.notifications.sent) == 2

    # No recipients named: the person who started the run.
    kit.notifications.sent.clear()
    kit.workflows.publish(decided())
    default = await kit.service.start_run(caller.context(), start("wf-notify-default"))
    await claim_and_drive(kit)
    [(action_id, *_)] = actions(su, default.id)
    assert kit.notifications.sent == [
        (
            action_id,
            (f"usr_{caller.subject.hex}",),
            "pending_action.notify.workflow_approval",
            {"subject": "Ship it?"},
        )
    ]


async def test_approval_survives_orchestrator_restart(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Every process is restarted while the run waits -- new service, worker and pending-action
    service, every pooled connection closed -- and the approval still resumes it, once."""
    caller = rows.credential("session")
    before = wiring(app_engine, worker_engine)
    before.workflows.publish(decided())
    run = await before.service.start_run(caller.context(), start("wf-restart"))
    await claim_and_drive(before)
    assert run_row(su, run.id, "status") == ("waiting",)
    [(action_id, *_)] = actions(su, run.id)
    del before
    await app_engine.dispose()
    await worker_engine.dispose()

    after = wiring(app_engine, worker_engine)
    after.workflows.publish(decided())
    await pending_for(app_engine, after).answer_pending_action(
        colleague(rows, caller).context(), action_id, APPROVE
    )
    await asyncio.gather(after.worker.run_once(), after.worker.run_once())
    for _ in range(50):
        if run_row(su, run.id, "status")[0] == "succeeded":
            break
        await asyncio.sleep(0.1)
    assert run_row(su, run.id, "status") == ("succeeded",)
    assert len(events(su, run.id, "run.run.resumed")) == 1
    assert len(outputs(su, run.id, "yes")) == 1
    assert after.notifications.sent == []  # the action was asked, and told, before the restart
    assert await after.worker.claim_and_start() is None


async def test_approval_link_answers_its_own_action_and_never_submits(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """R16: a chat or email link reads and answers its own action through M1, under the operation
    it serves, and is recorded as ``approval_link``; it never submits a form, and no other route
    admits it at the gateway's door."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(decided())
    run = await kit.service.start_run(caller.context(), start("wf-link"))
    await claim_and_drive(kit)
    [(action_id, *_)] = actions(su, run.id)
    link = colleague(rows, caller, "approval_link")
    pending = pending_for(app_engine, kit)

    app = create_app(Settings(), engine=app_engine, service=kit.service, pending=pending)
    headers = {"Authorization": f"Service {rows.service('api')}", **link.behalf()}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://o") as client:
        read = await client.get(f"/v1/pending-actions/{action_id}", headers=headers)
        assert read.status_code == 200, read.text
        submit = await client.post(
            f"/v1/pending-actions/{action_id}/submit", json={"values": {}}, headers=headers
        )
        assert submit.status_code == 403
        runs = await client.get("/v1/runs", headers=headers)
        assert runs.status_code == 403
        assert runs.json()["error"]["code"] == "auth.credential_kind_not_accepted"
        approved = await client.post(f"/v1/pending-actions/{action_id}/approve", headers=headers)
        assert approved.status_code == 200, approved.text
    assert approved.json()["answered_by_kind"] == "approval_link"
    served = [op for op in kit.identity.operations if op is not None]
    # The read; then the answer's ownership check (spends nothing); then the answer itself.
    assert served == ["getPendingAction", "getPendingAction", "approvePendingAction"]
    assert ("pending_action.answer", "pending_action", action_id) in kit.identity.targets

    await claim_and_drive(kit)
    assert run_row(su, run.id, "status") == ("succeeded",)


async def test_a_link_cannot_probe_an_action_that_is_not_its_own(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """M1 is asked whether the action is the link's own before M9 looks it up: another run's
    action, an id never issued and the link's own once answered all get the same
    ``auth.forbidden``, and the action's own refusals (not found, already answered) never show."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(decided())
    run = await kit.service.start_run(caller.context(), start("wf-probe-other"))
    await claim_and_drive(kit)
    [(foreign, *_)] = actions(su, run.id)
    never = "pact_" + "e" * 32
    kit.identity.refuse_targets |= {foreign, never}
    link = colleague(rows, caller, "approval_link").context()
    pending = pending_for(app_engine, kit)
    for target in (foreign, never):
        before = len(kit.identity.operations)
        for decision in ("approve", "reject"):
            with pytest.raises(ApiError) as refused:
                await pending.answer_pending_action(
                    link, target, PendingActionAnswer(decision=decision)
                )
            assert (refused.value.code, refused.value.status) == ("auth.forbidden", 403)
        # Only the ownership check was asked; no answer operation was ever served.
        assert kit.identity.operations[before:] == ["getPendingAction", "getPendingAction"]
    assert actions(su, run.id)[0][2] == "open"
