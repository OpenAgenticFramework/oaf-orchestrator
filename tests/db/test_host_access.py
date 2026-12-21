# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The broker's site questions and the person's answer (OpenAgenticFramework#55), against the
real database.

``ask_host`` is measured on a claimed, running agent run, asked with the claim's own credential and
fencing, as the broker asks through the runner. The card is the run's memory: asked again it
answers from the card, whatever the fencing; two asks at once make one card; a card born with no
time left is denied on the spot; under any mode but ``ask`` nothing is made at all.
"""

import asyncio
import uuid
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m09_orchestrator import (
    PendingActionAnswer,
    PendingActionCreate,
    PendingActionFilter,
    host_access_deadline,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.pagination import PageParams
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.engine.worker import ActiveRun
from oaf_orchestrator.host_access import HOST_ACCESS_DESCRIPTION, HostAccessService
from oaf_orchestrator.pending import PendingActionService
from tests.db.support import AGENT_ID, Wiring, start_request, wiring
from tests.db.test_run_settings import code, public
from tests.dbfixtures import Credential, Rows
from tests.fakes import descriptor


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


def set_mode(su: psycopg.Connection, tenant: str, mode: str) -> None:
    su.execute(
        "INSERT INTO m09_orchestrator.web_access_settings (tenant_id, mode) VALUES (%s, %s) "
        "ON CONFLICT (tenant_id) DO UPDATE SET mode = EXCLUDED.mode",
        (as_uuid(tenant), mode),
    )


@dataclass
class World:
    kit: Wiring
    hosts: HostAccessService
    pending: PendingActionService
    caller: Credential
    su: psycopg.Connection

    async def running(self, *, key: str = "idem-host-1", message: str | None = None) -> ActiveRun:
        run = await self.kit.service.start_run(
            self.caller.context(), start_request(key=key, message=message)
        )
        active = await self.kit.worker.claim_and_start()
        assert active is not None and active.run_id == run.id
        return active

    async def ask(self, active: ActiveRun, host: str) -> Any:
        return await self.hosts.ask_host(active.ctx, active.run_id, active.claim.fencing, host)

    def cards(self, run_id: str) -> list[tuple[Any, ...]]:
        return [
            tuple(row)
            for row in self.su.execute(
                "SELECT id, host, status, answered_by_kind, host_scope "
                "FROM m09_orchestrator.pending_actions WHERE run_id = %s ORDER BY created_at",
                (as_uuid(run_id),),
            ).fetchall()
        ]

    def run(self, run_id: str) -> tuple[Any, ...]:
        row = self.su.execute(
            "SELECT status, refused_hosts, denied_hosts FROM m09_orchestrator.runs WHERE id = %s",
            (as_uuid(run_id),),
        ).fetchone()
        assert row is not None
        return tuple(row)


def make_world(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    *,
    mode: str | None = "ask",
    max_run_time_s: int | None = None,
) -> World:
    caller = rows.credential("session")
    if mode is not None:
        set_mode(su, caller.tenant_id, mode)
    kit = wiring(app_engine, worker_engine, max_run_time_s=max_run_time_s)
    pending = PendingActionService(
        engine=app_engine,
        identity=kit.identity,
        descriptors=(descriptor(can_resume=True),),
        agents=kit.agents,
        host_grants=kit.agents,
    )
    return World(kit, HostAccessService(engine=app_engine), pending, caller, su)


@pytest.fixture
def world(app_engine, worker_engine, rows: Rows, su, mint: str) -> World:
    return make_world(app_engine, worker_engine, rows, su)


# --- ask_host -----------------------------------------------------------------------------------


async def test_a_new_host_opens_one_card_and_answers_pending(world: World) -> None:
    active = await world.running()
    first = await world.ask(active, "mistral.ai")
    again = await world.ask(active, "mistral.ai")
    assert (first.answer, again.answer) == ("pending", "pending")
    assert first.action_id is not None and again.action_id == first.action_id

    listed = await world.pending.list_pending_actions(
        world.caller.context(), PendingActionFilter(kind="host_access"), PageParams(limit=10)
    )
    [card] = listed.items
    assert card.id == first.action_id and card.status == "open"
    assert card.subject == f"Agent {AGENT_ID} wants to open mistral.ai"
    assert card.description == HOST_ACCESS_DESCRIPTION
    assert card.deadline_outcome == "reject"
    started = world.su.execute(
        "SELECT started_at + max_run_time_s * interval '1 second', clock_timestamp() "
        "FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(active.run_id),),
    ).fetchone()
    assert started is not None
    expected = host_access_deadline(started[1], started[0])
    assert card.deadline is not None
    assert abs(card.deadline - expected) < timedelta(seconds=2)
    assert world.run(active.run_id)[0] == "running"


async def test_two_polls_at_once_make_one_card(world: World) -> None:
    """Review Focus 2: one card, both answers name it."""
    active = await world.running()
    answers = await asyncio.gather(world.ask(active, "x.example"), world.ask(active, "x.example"))
    assert [a.answer for a in answers] == ["pending", "pending"]
    assert answers[0].action_id == answers[1].action_id is not None
    assert len(world.cards(active.run_id)) == 1


async def test_several_hosts_each_get_their_own_card(world: World) -> None:
    active = await world.running()
    a = await world.ask(active, "a.example")
    b = await world.ask(active, "b.example")
    assert a.action_id != b.action_id
    assert [c[1] for c in world.cards(active.run_id)] == ["a.example", "b.example"]


async def test_a_typed_host_is_allowed_without_a_card(world: World) -> None:
    active = await world.running(message="summarise https://mistral.ai/news please")
    answer = await world.ask(active, "mistral.ai")
    assert (answer.answer, answer.action_id) == ("allowed", None)
    assert world.cards(active.run_id) == []
    # A host the person did not type still gets its card.
    assert (await world.ask(active, "other.example")).answer == "pending"


@pytest.mark.parametrize("mode", ["listed_only", "any_public", "none", None])
async def test_outside_ask_every_host_is_denied_without_a_card(
    app_engine, worker_engine, rows: Rows, su, mint: str, mode: str | None
) -> None:
    world = make_world(app_engine, worker_engine, rows, su, mode=mode)
    active = await world.running()
    if mode is None:
        # A run frozen with no mode: one started before 0004g in a workspace with no row, which
        # reads ``listed_only``. A workspace with no row now freezes ``ask`` (#176).
        su.execute(
            "UPDATE m09_orchestrator.runs SET web_access = NULL WHERE id = %s",
            (as_uuid(active.run_id),),
        )
    answer = await world.ask(active, "x.example")
    assert (answer.answer, answer.action_id) == ("denied", None)
    assert world.cards(active.run_id) == []


async def test_a_card_born_at_its_deadline_is_denied_at_once(
    app_engine, worker_engine, rows: Rows, su, mint: str
) -> None:
    """Review Focus 5: under a minute of run left, the card is rejected by its deadline on the
    same call, its host denied; nobody can approve it."""
    world = make_world(app_engine, worker_engine, rows, su, max_run_time_s=30)
    active = await world.running()
    answer = await world.ask(active, "late.example")
    assert answer.answer == "denied" and answer.action_id is not None
    [card] = world.cards(active.run_id)
    assert card[2:4] == ("rejected", "deadline")
    assert world.run(active.run_id)[2] == ["late.example"]
    assert (await world.ask(active, "late.example")).answer == "denied"
    with pytest.raises(ApiError) as raised:
        await world.pending.answer_pending_action(
            rows.credential("session", tenant=as_uuid(world.caller.tenant_id)).context(),
            answer.action_id,
            approve(),
        )
    assert raised.value.code in ("pending_action.already_answered", "pending_action.expired")


async def test_a_stale_fencing_or_an_ended_run_opens_no_card(world: World) -> None:
    active = await world.running()
    with pytest.raises(ApiError) as raised:
        await world.hosts.ask_host(active.ctx, active.run_id, active.claim.fencing + 1, "x.example")
    assert raised.value.code == "run_operation.stale_fencing"
    world.su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'succeeded', ended_at = now(), "
        "lease_owner = NULL, lease_expires_at = NULL, box_id = NULL WHERE id = %s",
        (as_uuid(active.run_id),),
    )
    with pytest.raises(ApiError) as raised:
        await world.ask(active, "x.example")
    assert raised.value.code == "run.ended"
    assert world.cards(active.run_id) == []


async def test_another_runs_credential_is_refused(world: World, rows: Rows) -> None:
    active = await world.running()
    other = await world.kit.service.start_run(
        world.caller.context(), start_request(key="other-run")
    )
    stranger = rows.run_credential_for(other.id, world.caller.tenant_id)
    for attempt in (
        lambda: world.hosts.ask_host(
            stranger.context(), active.run_id, active.claim.fencing, "x.example"
        ),
        lambda: world.hosts.ask_host(
            world.caller.context(), active.run_id, active.claim.fencing, "x.example"
        ),
    ):
        with pytest.raises(ApiError) as raised:
            await attempt()
        assert raised.value.code == "auth.forbidden"
    assert world.cards(active.run_id) == []


async def test_a_session_cannot_create_a_host_access_card(world: World) -> None:
    active = await world.running()
    for ctx in (world.caller.context(), active.ctx):
        with pytest.raises(ApiError) as raised:
            await world.pending.create_pending_action(
                ctx,
                PendingActionCreate.model_validate(
                    {
                        "kind": "host_access",
                        "run_id": active.run_id,
                        "subject": "s",
                        "description": "d",
                    }
                ),
            )
        assert raised.value.code == "pending_action.kind_not_allowed"


async def test_report_host_refused_records_once_and_caps_at_64(world: World) -> None:
    active = await world.running()
    hosts = [f"h{i}.example" for i in range(70)]
    for host in [*hosts, "h0.example"]:
        await world.hosts.report_host_refused(active.ctx, active.run_id, active.claim.fencing, host)
    assert world.run(active.run_id)[1] == hosts[:64]
    shown = await world.kit.service.get_run(world.caller.context(), active.run_id)
    assert shown.refused_hosts == tuple(hosts[:64])


async def test_report_host_refused_from_a_stale_box_is_refused(world: World) -> None:
    active = await world.running()
    with pytest.raises(ApiError) as raised:
        await world.hosts.report_host_refused(
            active.ctx, active.run_id, active.claim.fencing + 1, "x.example"
        )
    assert raised.value.code == "run_operation.stale_fencing"
    assert world.run(active.run_id)[1] == []


def approve(host_scope: str | None = None) -> PendingActionAnswer:
    body: dict[str, Any] = {"decision": "approve"}
    if host_scope is not None:
        body["host_scope"] = host_scope
    return PendingActionAnswer.model_validate(body)


# --- answering the card -------------------------------------------------------------------------


def person(rows: Rows, world: World, kind: str = "session") -> Credential:
    """Someone of the run's workspace who answers its cards."""
    return rows.credential(kind, tenant=as_uuid(world.caller.tenant_id))  # type: ignore[arg-type]


def reject(host_scope: str | None = None) -> PendingActionAnswer:
    body: dict[str, Any] = {"decision": "reject"}
    if host_scope is not None:
        body["host_scope"] = host_scope
    return PendingActionAnswer.model_validate(body)


async def test_allow_once_answers_allowed_and_stores_no_grant(world: World, rows: Rows) -> None:
    active = await world.running()
    asked = await world.ask(active, "x.example")
    await world.pending.answer_pending_action(
        person(rows, world).context(), asked.action_id, approve()
    )
    again = await world.ask(active, "x.example")
    assert (again.answer, again.action_id) == ("allowed", asked.action_id)
    assert world.kit.agents.grants_added == []
    [card] = world.cards(active.run_id)
    assert card[2:] == ("approved", "session", "once")


async def test_allow_always_stores_the_grant_then_answers_allowed(world: World, rows: Rows) -> None:
    active = await world.running()
    asked = await world.ask(active, "x.example")
    answerer = person(rows, world)
    await world.pending.answer_pending_action(
        answerer.context(), asked.action_id, approve("always")
    )
    assert world.kit.agents.grants_added == [
        (answerer.context().actor.id, AGENT_ID, "x.example", active.run_id)
    ]
    assert (await world.ask(active, "x.example")).answer == "allowed"
    assert world.cards(active.run_id)[0][4] == "always"


async def test_always_refused_by_m06_leaves_the_card_open(world: World, rows: Rows) -> None:
    """Review Focus 3: a person without edit rights on the agent answers Always. M06 refuses,
    the answer fails, and nothing moved: the card is open, no grant, the box still waits."""
    active = await world.running()
    asked = await world.ask(active, "x.example")
    world.kit.agents.refuse_grants.add(AGENT_ID)
    with pytest.raises(ApiError) as raised:
        await world.pending.answer_pending_action(
            person(rows, world).context(), asked.action_id, approve("always")
        )
    assert raised.value.code == "auth.forbidden"
    assert world.cards(active.run_id)[0][2:] == ("open", None, None)
    assert world.kit.agents.grants_added == []
    assert (await world.ask(active, "x.example")).answer == "pending"


async def test_deny_answers_denied_and_records_the_host(world: World, rows: Rows) -> None:
    active = await world.running()
    asked = await world.ask(active, "x.example")
    await world.pending.answer_pending_action(
        person(rows, world).context(), asked.action_id, reject()
    )
    assert (await world.ask(active, "x.example")).answer == "denied"
    shown = await world.kit.service.get_run(world.caller.context(), active.run_id)
    assert shown.denied_hosts == ("x.example",)
    assert world.cards(active.run_id)[0][4] is None


async def test_host_scope_on_another_kind_or_on_a_reject_is_refused(
    world: World, rows: Rows
) -> None:
    active = await world.running()
    asked = await world.ask(active, "x.example")
    form = await world.pending.create_pending_action(
        world.caller.context(),
        PendingActionCreate.model_validate({"kind": "form", "subject": "s", "description": "d"}),
    )
    for action_id, answer in ((form.id, approve("once")), (asked.action_id, reject("once"))):
        with pytest.raises(ApiError) as raised:
            await world.pending.answer_pending_action(
                person(rows, world).context(), action_id, answer
            )
        assert raised.value.code == "pending_action.host_scope_invalid"
    assert world.cards(active.run_id)[0][2] == "open"


async def test_always_on_a_workflow_runs_card_is_refused(world: World, rows: Rows) -> None:
    """A grant is an agent's: a workflow run's card can be allowed once, never always."""
    active = await world.running()
    asked = await world.ask(active, "x.example")
    world.su.execute(
        "UPDATE m09_orchestrator.runs SET definition_kind = 'workflow' WHERE id = %s",
        (as_uuid(active.run_id),),
    )
    with pytest.raises(ApiError) as raised:
        await world.pending.answer_pending_action(
            person(rows, world).context(), asked.action_id, approve("always")
        )
    assert raised.value.code == "pending_action.host_scope_invalid"
    assert world.kit.agents.grants_added == []


async def test_always_through_an_approval_link_is_refused_before_the_link_is_asked(
    world: World, rows: Rows
) -> None:
    active = await world.running()
    asked = await world.ask(active, "x.example")
    world.kit.log.calls.clear()
    with pytest.raises(ApiError) as raised:
        await world.pending.answer_pending_action(
            person(rows, world, "approval_link").context(), asked.action_id, approve("always")
        )
    assert raised.value.code == "auth.forbidden"
    assert not [c for c in world.kit.log.calls if c[:2] == ("m01", "authorize")]
    assert world.cards(active.run_id)[0][2] == "open"


async def test_an_answer_after_the_deadline_is_expired(world: World, rows: Rows) -> None:
    active = await world.running()
    asked = await world.ask(active, "x.example")
    world.su.execute(
        "UPDATE m09_orchestrator.pending_actions SET deadline = now() - interval '1 minute' "
        "WHERE id = %s",
        (as_uuid(asked.action_id),),
    )
    with pytest.raises(ApiError) as raised:
        await world.pending.answer_pending_action(
            person(rows, world).context(), asked.action_id, approve()
        )
    assert raised.value.code == "pending_action.expired"


async def test_answering_a_card_leaves_the_run_running(world: World, rows: Rows) -> None:
    active = await world.running()
    allowed = await world.ask(active, "a.example")
    denied = await world.ask(active, "b.example")
    await world.pending.answer_pending_action(
        person(rows, world).context(), allowed.action_id, approve()
    )
    await world.pending.answer_pending_action(
        person(rows, world).context(), denied.action_id, reject()
    )
    status = world.su.execute(
        "SELECT status, status_reason FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(active.run_id),),
    ).fetchone()
    assert status is not None and tuple(status) == ("running", None)


async def test_the_public_approve_takes_a_host_scope(
    world: World, rows: Rows, app_engine: AsyncEngine
) -> None:
    active = await world.running()
    asked = await world.ask(active, "x.example")
    answerer = person(rows, world)
    path = f"/v1/pending-actions/{asked.action_id}/approve"
    status, body = await public(
        app_engine, world.kit, rows, answerer, "POST", path, {"host_scope": "sometimes"}
    )
    assert (status, code(body)) == (422, "request.validation")
    status, body = await public(
        app_engine, world.kit, rows, answerer, "POST", path, {"host_scope": "always"}
    )
    assert status == 200, body
    assert [g[2] for g in world.kit.agents.grants_added] == ["x.example"]
