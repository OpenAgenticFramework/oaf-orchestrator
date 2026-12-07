# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The workspace's act-without-asking setting, as M9 decides what it waives
(OpenAgenticFramework#572; contract M09 *Amendments (2026-11-27, OpenAgenticFramework#572)*).

M15 states the setting on ``AssistantDefinition.act_without_asking``; this module waives with its
own lists, and only for a run whose own row is an assistant run. Every test reads the decision from
the database (the ledger row, the pending action row), never from a return value alone.
"""

from __future__ import annotations

import importlib
import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m07_engines import MemoryBinding
from oaf_kernel.contracts.m09_orchestrator import (
    ConfirmedCall,
    OperationIntent,
    PendingActionCreate,
    ProposedCall,
    args_digest,
)
from oaf_kernel.contracts.m15_assistant import (
    ASSISTANT_TOOLS,
    ActWithoutAsking,
    AssistantDefinition,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid
from psycopg import sql
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.db import joined_or_new
from oaf_orchestrator.ledger import OperationLedgerService
from oaf_orchestrator.ledger.gate import ACT_WITHOUT_ASKING_TOOLS
from oaf_orchestrator.long_lived.resume import list_inputs_after
from oaf_orchestrator.pending import PendingActionService
from tests.db.support import wiring
from tests.db.test_assistant_run_pins import (
    ASSISTANT_LIMITS,
    ASSISTANT_PROVIDER,
    FakeTools,
    _insert_run,
    _pin,
)
from tests.dbfixtures import Rows
from tests.fakes import NeverPublished, descriptor, draft_call

pytestmark = pytest.mark.anyio

setting_answer = importlib.import_module(
    "oaf_orchestrator.migrations.versions.0004c_setting_answer"
)

RESUMABLE = (descriptor(can_resume=True),)
ADMIN = "usr_" + "a" * 32
OWN = "agt_" + "e" * 32
OTHER = "agt_" + "f" * 32
TOOLS = (
    "agents.create",
    "agents.update_draft",
    "agents.request_publish",
    "connections.request_setup",
)


class _Setting:
    """M15's port with the workspace setting as a switch the test flips mid-run."""

    def __init__(self, *, on: bool, targets: tuple[str, ...] = (OWN,)) -> None:
        self.on = on
        self.targets = targets
        self.pins = tuple(_pin(name) for name in TOOLS)
        self.reads = 0

    async def get_assistant_definition(self, ctx: Any, run_id: str) -> AssistantDefinition:
        self.reads += 1
        return AssistantDefinition(
            prompt="you are the assistant",
            platform_tools={name: ASSISTANT_TOOLS[name] for name in TOOLS},
            tool_pins=list(self.pins),
            memory_binding=MemoryBinding(
                kind="assistant_conversation", conversation_id="asc_" + "c" * 32
            ),
            limits=ASSISTANT_LIMITS,
            provider_ref=ASSISTANT_PROVIDER,
            act_without_asking=(
                ActWithoutAsking(
                    enabled_by=ADMIN,
                    enabled_at=datetime(2026, 11, 27, tzinfo=UTC),
                    targets=list(self.targets),
                )
                if self.on
                else None
            ),
        )


def _world(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
    *,
    kind: str = "assistant",
    on: bool = True,
    untrusted: bool = False,
) -> Any:
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, kind)
    su.execute(
        "UPDATE m09_orchestrator.runs SET fencing = 1, engine_id = %s, engine_version = %s, "
        "untrusted_input_seen = %s WHERE id = %s",
        (RESUMABLE[0].engine_id, RESUMABLE[0].version, untrusted, run),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.run_seq (tenant_id, run_id, seq) VALUES (%s, %s, 0)",
        (tenant, run),
    )
    su.commit()
    kit = wiring(app_engine, worker_engine)
    kit.agents.draft(OWN, 4, "sha256:own-4", "- old\n+ new")
    kit.agents.draft(OTHER, 2, "sha256:other-2", "- a\n+ b")
    m15 = _Setting(on=on)
    ledger = OperationLedgerService(
        engine=app_engine,
        descriptors=RESUMABLE,
        agents=kit.agents,
        tools=FakeTools(),
        identity=kit.identity,
        assistant=m15,
        agent_changes=NeverPublished(),
        workflow_changes=NeverPublished(),
    )
    pending = PendingActionService(
        engine=app_engine,
        identity=kit.identity,
        descriptors=RESUMABLE,
        agents=kit.agents,
        workflows=kit.workflows,
        assistant=m15,
    )
    run_id = from_uuid(run, "run")
    ctx = rows.run_credential_for(run_id, from_uuid(tenant, "ten")).context()
    items = iter(range(100))

    async def begin(tool_id: str, args: dict[str, Any] | None = None) -> Any:
        item = next(items)
        call: dict[str, Any] = (
            draft_call(tool_id)
            if args is None
            else {
                "args_digest": args_digest(args),
                "proposed_call": ProposedCall(schema_version=1, input=args),
            }
        )
        return await ledger.begin_operation(
            ctx,
            OperationIntent(
                run_id=run_id,
                step_id="s1",
                item_index=item,
                tool=next(p for p in m15.pins if p.tool_id == tool_id),
                fencing=1,
                **call,
            ),
        )

    async def ask(target: str = OWN, revision: int = 4, operation: str = "publishAgent") -> Any:
        return await pending.create_pending_action(
            ctx,
            PendingActionCreate(
                kind="assistant_change",
                run_id=run_id,
                subject="Publish this agent",
                description="the assistant's words",
                confirms=ConfirmedCall(
                    operation_id=operation, target_kind="agent", target_id=target, revision=revision
                ),
            ),
        )

    return m15, pending, ctx, run_id, begin, ask


def _row(su: psycopg.Connection, action_id: str) -> tuple[Any, ...]:
    su.commit()
    row = su.execute(
        "SELECT status, answered_by_kind, answered_by_actor_kind, answered_by_actor_id, used_at "
        "FROM m09_orchestrator.pending_actions WHERE id = %s",
        (uuid.UUID(action_id.partition("_")[2]),),
    ).fetchone()
    assert row is not None
    return tuple(row)


def _events(su: psycopg.Connection, run_id: str) -> list[tuple[str, dict[str, Any]]]:
    su.commit()
    return [
        (t, p)
        for t, p in su.execute(
            "SELECT type, payload FROM m09_orchestrator.run_events WHERE run_id = %s ORDER BY seq",
            (uuid.UUID(run_id.partition("_")[2]),),
        ).fetchall()
    ]


def _status(su: psycopg.Connection, run_id: str) -> str:
    su.commit()
    row = su.execute(
        "SELECT status FROM m09_orchestrator.runs WHERE id = %s",
        (uuid.UUID(run_id.partition("_")[2]),),
    ).fetchone()
    assert row is not None
    return str(row[0])


async def test_the_list_is_this_modules_and_excludes_connection_setup() -> None:
    assert "connections.request_setup" not in ACT_WITHOUT_ASKING_TOOLS
    assert {
        "agents.create",
        "workflows.create",
        "agents.request_publish",
    } <= ACT_WITHOUT_ASKING_TOOLS


@pytest.mark.parametrize("untrusted", [False, True])
async def test_waives_tool_approval_for_an_assistant_runs_section_3_tools(
    untrusted: bool,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    _m15, _pending, _ctx, run_id, begin, _ask = _world(
        app_engine, worker_engine, su, rows, untrusted=untrusted
    )
    for tool_id in ("agents.create", "agents.update_draft"):
        decided = await begin(tool_id)
        assert decided.action == "proceed" and decided.pending_action_id is None, tool_id
    marked = [p for t, p in _events(su, run_id) if t == "run.operation.intended"]
    assert len(marked) == 2
    assert all(p.get("approval") == "act_without_asking" for p in marked), marked
    assert all(p.get("enabled_by") == ADMIN for p in marked), marked


@pytest.mark.parametrize("untrusted", [False, True])
@pytest.mark.parametrize("on", [False, True])
async def test_connection_setup_asks_no_call_approval_with_the_setting_on_or_off(
    on: bool,
    untrusted: bool,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    """OpenAgenticFramework#667: the request and its status read (one tool, two ledger keys)
    proceed, as nobody's waiver; the form itself still waits for a person, and a create with the
    setting off still asks, so this is not a gate that stopped asking."""
    _m15, pending, ctx, run_id, begin, _ask = _world(
        app_engine, worker_engine, su, rows, on=on, untrusted=untrusted
    )
    asked = {"connection_kind": "gmail", "reason": "to read the mail"}
    first = await begin("connections.request_setup", asked)
    assert first.action == "proceed" and first.pending_action_id is None
    # What the proceeding call does: the form a person answers, which holds the run.
    form = await pending.create_pending_action(
        ctx,
        PendingActionCreate(
            kind="form",
            run_id=run_id,
            subject="Connect an account: gmail",
            description="to read the mail",
            form_schema={"type": "object", "x-oaf-connection-kind": "gmail"},
        ),
    )
    assert form.status == "open" and _row(su, form.id)[1] is None
    assert _status(su, run_id) == "waiting"
    # The answer resumes the run, whose next box reads it back with the action's id.
    su.execute(
        "UPDATE m09_orchestrator.pending_actions SET status = 'rejected', "
        "answered_by_kind = 'session', answered_by_actor_kind = 'user', "
        "answered_by_actor_id = %s, answered_at = now() WHERE id = %s",
        (ADMIN, uuid.UUID(form.id.partition("_")[2])),
    )
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'running' WHERE id = %s",
        (uuid.UUID(run_id.partition("_")[2]),),
    )
    su.commit()
    second = await begin("connections.request_setup", {**asked, "action_id": form.id})
    assert second.action == "proceed" and second.pending_action_id is None
    assert second.key != first.key, "the status read was not its own ledger entry"
    read = await pending.get_pending_action(ctx, form.id)
    assert read.id == form.id and read.status == "rejected"
    marked = [p for t, p in _events(su, run_id) if t == "run.operation.intended"]
    assert len(marked) == 2
    assert all(p.get("approval") != "act_without_asking" for p in marked), marked
    assert all("enabled_by" not in p for p in marked), marked
    # The control: with the setting off another write still asks.
    create = await begin("agents.create")
    assert (create.pending_action_id is None) is on


async def test_off_the_same_tools_ask(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """The control: without the setting, creating asks, so the test above measures the setting."""
    _m15, _pending, _ctx, _run_id, begin, _ask = _world(
        app_engine, worker_engine, su, rows, on=False
    )
    assert (await begin("agents.create")).pending_action_id is not None


async def test_answers_the_assistant_change_bound_to_its_revision_and_hash(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    _m15, pending, ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    created = await ask()
    assert created.status == "approved"
    assert created.content_hash == "sha256:own-4"
    assert _row(su, created.id)[:4] == ("approved", "setting", "user", ADMIN)
    assert _status(su, run_id) == "running", "the run was put in waiting"
    events = _events(su, run_id)
    approved = [p for t, p in events if t == "run.pending_action.approved"]
    assert approved and approved[0]["approval"] == "act_without_asking"
    assert approved[0]["enabled_by"] == ADMIN
    assert [p for t, p in events if t == "run.input.received"][0]["approved_action_id"] == (
        created.id
    )
    call = ConfirmedCall(
        operation_id="publishAgent", target_kind="agent", target_id=OWN, revision=4
    )
    # Another revision, operation or target is not the approved call.
    for elsewhere in (
        call.model_copy(update={"revision": 5}),
        call.model_copy(update={"operation_id": "startAgentTestRun"}),
        call.model_copy(update={"target_id": OTHER}),
    ):
        with pytest.raises(ApiError) as refused:
            await pending.consume_approved_action(ctx, created.id, elsewhere, "sha256:own-4")
        assert refused.value.code == "pending_action.not_approved"
    # A draft changed since is refused; then the approved call is used once.
    with pytest.raises(ApiError) as stale:
        await pending.consume_approved_action(ctx, created.id, call, "sha256:moved")
    assert stale.value.code == "pending_action.changed_since_approval"
    await pending.consume_approved_action(ctx, created.id, call, "sha256:own-4")
    with pytest.raises(ApiError) as twice:
        await pending.consume_approved_action(ctx, created.id, call, "sha256:own-4")
    assert twice.value.code == "pending_action.already_used"


async def test_an_approval_answered_at_creation_and_used_is_listed_empty(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """OpenAgenticFramework#750: the tool that asked is told the action is approved and calls again
    at once with its id, in the same turn. The input queued at creation is read only after that
    turn ends: listed as queued, it started a second turn on an action already used ("That approval
    was already used", measured on the owner's tester). Listed empty, no turn starts for it."""
    _m15, pending, ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    created = await ask()
    assert created.status == "approved"

    async def listed() -> list[tuple[int, dict[str, Any]]]:
        async with joined_or_new(app_engine, ctx) as conn:
            return [(i.seq, i.payload) for i in await list_inputs_after(conn, run_id, 0)]

    # The control: an approval not yet used is still handed to the run, so a turn calls it.
    assert await listed() == [(1, {"approved_action_id": created.id})]
    call = ConfirmedCall(
        operation_id="publishAgent", target_kind="agent", target_id=OWN, revision=4
    )
    await pending.consume_approved_action(ctx, created.id, call, "sha256:own-4")
    assert await listed() == [(1, {})]


async def test_does_not_answer_a_publish_of_another_target(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    _m15, _pending, _ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    created = await ask(target=OTHER, revision=2)
    assert created.status == "open"
    assert _row(su, created.id)[1] is None
    assert _status(su, run_id) == "waiting"


async def test_never_answers_for_a_non_assistant_run(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """An agent run's card stays open even with a definition port that says the setting is on:
    the run's kind is read from M9's own row."""
    _m15, _pending, _ctx, run_id, _begin, ask = _world(
        app_engine, worker_engine, su, rows, kind="agent"
    )
    created = await ask()
    assert created.status == "open"
    assert _status(su, run_id) == "waiting"


async def test_turned_off_mid_run_asks_again(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    m15, _pending, _ctx, _run_id, begin, ask = _world(app_engine, worker_engine, su, rows)
    assert (await begin("agents.create")).pending_action_id is None
    answered = await ask()
    assert answered.status == "approved"
    m15.on = False
    assert (await begin("agents.create")).pending_action_id is not None
    # The one answered before stays approved and bound.
    assert _row(su, answered.id)[:2] == ("approved", "setting")


async def test_turned_off_the_next_card_waits_for_a_person(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    m15, _pending, _ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    m15.on = False
    created = await ask()
    assert created.status == "open" and _status(su, run_id) == "waiting"


async def test_a_form_and_a_workflow_approval_stay_open(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    _m15, pending, ctx, run_id, _begin, _ask = _world(app_engine, worker_engine, su, rows)
    form = await pending.create_pending_action(
        ctx,
        PendingActionCreate(
            kind="form", run_id=run_id, subject="Connect", description="set up a connection"
        ),
    )
    assert form.status == "open"
    assert _row(su, form.id)[1] is None


async def test_the_schema_refuses_a_setting_answer_on_anything_else(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    _m15, pending, ctx, run_id, _begin, _ask = _world(app_engine, worker_engine, su, rows)
    form = await pending.create_pending_action(
        ctx,
        PendingActionCreate(kind="form", run_id=run_id, subject="s", description="d"),
    )
    su.commit()
    with pytest.raises(psycopg.errors.CheckViolation):
        su.execute(
            "UPDATE m09_orchestrator.pending_actions SET status = 'approved', "
            "answered_by_kind = 'setting', answered_at = now() WHERE id = %s",
            (uuid.UUID(form.id.partition("_")[2]),),
        )
    su.rollback()


class _Malformed(_Setting):
    """A definition whose setting carries one target this module does not recognise."""

    async def get_assistant_definition(self, ctx: Any, run_id: str) -> Any:
        self.reads += 1
        return SimpleNamespace(
            act_without_asking=SimpleNamespace(enabled_by=ADMIN, targets=[OWN, {"unexpected": 1}])
        )


async def test_an_unrecognised_target_leaves_every_card_for_a_person(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """The whole setting is validated before any of it is used: a well-formed own target beside
    a malformed entry is not answered."""
    _m15, pending, ctx, run_id, _begin, _ask = _world(app_engine, worker_engine, su, rows)
    pending._assistant = _Malformed(on=True)  # the port this service reads the setting from
    created = await pending.create_pending_action(
        ctx,
        PendingActionCreate(
            kind="assistant_change",
            run_id=run_id,
            subject="Publish this agent",
            description="d",
            confirms=ConfirmedCall(
                operation_id="publishAgent", target_kind="agent", target_id=OWN, revision=4
            ),
        ),
    )
    assert created.status == "open"
    assert _status(su, run_id) == "waiting"


async def test_the_rollback_completes_with_setting_rows_present(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """0004c's downgrade, run as the table's owner in a transaction that is rolled back: a
    ``setting`` row the owner cannot see under the forced wall is still mapped to the person's
    answer it stood for, with the comment saying so, and the old check is restored validated."""
    _m15, _pending, _ctx, _run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    created = await ask()
    action = uuid.UUID(created.id.partition("_")[2])
    su.commit()
    owner = su.execute(
        "SELECT tableowner FROM pg_tables "
        "WHERE schemaname = 'm09_orchestrator' AND tablename = 'pending_actions'"
    ).fetchone()
    assert owner is not None
    # **One transaction, always rolled back.** ``su`` autocommits, so each statement would
    # otherwise commit on its own and leave the downgrade applied to the database every later
    # test runs on (measured: the row read ``session`` after the "rollback").
    with su.transaction(force_rollback=True):
        # As the table's owner, the role the migration runs as, not as the superuser. Whether
        # that owner sees every tenant's rows through the forced wall depends on the policies the
        # schema grants its owner, so the downgrade lifts the force itself rather than relying on
        # either; what matters is that the mapping below reaches the row.
        su.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(owner[0])))
        for statement in setting_answer.DOWN:
            su.execute(statement)
        su.execute("RESET ROLE")
        row = su.execute(
            "SELECT status, answered_by_kind, answered_by_actor_id, comment "
            "FROM m09_orchestrator.pending_actions WHERE id = %s",
            (action,),
        ).fetchone()
        assert row == ("approved", "session", ADMIN, "(answered by act_without_asking)"), row
        with pytest.raises(psycopg.errors.CheckViolation), su.transaction():
            su.execute(
                "UPDATE m09_orchestrator.pending_actions SET answered_by_kind = 'setting' "
                "WHERE id = %s",
                (action,),
            )
    # Rolled back: the upgrade's schema is in place again.
    assert _row(su, created.id)[1] == "setting"


async def test_the_gate_waives_nothing_for_a_malformed_setting(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """The gate reads the setting through the same validator as pending actions: a malformed
    target makes the whole setting unrecognised, so creating asks."""

    class _BadTargets(_Setting):
        async def get_assistant_definition(self, ctx: Any, run_id: str) -> Any:
            real = await super().get_assistant_definition(ctx, run_id)
            return SimpleNamespace(
                tool_pins=real.tool_pins,
                tool_settings={},
                act_without_asking=SimpleNamespace(enabled_by=ADMIN, targets=[OWN, 7]),
            )

    m15, _pending, _ctx, _run_id, begin, _ask = _world(app_engine, worker_engine, su, rows)
    bad = _BadTargets(on=True)
    m15.get_assistant_definition = bad.get_assistant_definition  # type: ignore[method-assign]
    decided = await begin("agents.create")
    assert decided.pending_action_id is not None, "a malformed setting waived the approval"


_GOOD: dict[str, Any] = {
    "enabled_by": ADMIN,
    "enabled_at": datetime(2026, 11, 27, tzinfo=UTC),
    "targets": [OWN],
}


async def test_waiver_of_accepts_the_contracts_shape() -> None:
    from oaf_orchestrator.act_without_asking import waiver_of

    waiver = waiver_of(SimpleNamespace(act_without_asking=SimpleNamespace(**_GOOD)))
    assert waiver is not None and waiver.enabled_by == ADMIN and waiver.targets == {OWN}
    assert waiver_of(SimpleNamespace()) is None
    assert waiver_of(SimpleNamespace(act_without_asking=None)) is None


@pytest.mark.parametrize(
    "change",
    [
        {"enabled_by": None},
        {"enabled_at": None},
        {"targets": None},
        {"enabled_by": 7},
        {"enabled_by": "someone"},
        {"enabled_at": "2026-11-27T00:00:00Z"},
        {"enabled_at": datetime(2026, 11, 27)},  # naive: not an aware datetime
        {"targets": "agt_" + "e" * 32},
        {"targets": [OWN, {"unexpected": 1}]},
        {"targets": [OWN, "agt_short"]},
        {"extra": "field"},
    ],
    ids=lambda c: next(iter(c)) + "=" + repr(next(iter(c.values())))[:20],
)
async def test_waiver_of_fails_closed_on_any_field(change: dict[str, Any]) -> None:
    """Each field missing (``None`` drops it), of the wrong type or format, or an extra field:
    the whole setting is refused."""
    from oaf_orchestrator.act_without_asking import waiver_of

    fields = {**_GOOD, **change}
    fields = {k: v for k, v in fields.items() if v is not None}
    assert waiver_of(SimpleNamespace(act_without_asking=SimpleNamespace(**fields))) is None
