# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A first build, and building without asking, as M9 decides what they waive
(OpenAgenticFramework#591; contract M09 *Amendments (2026-11-27, OpenAgenticFramework#591)*).

M15 states a build conversation's facts on ``AssistantDefinition.build_waiver``; this module waives
with its own lists, only for a run whose own row is an assistant run. Every test reads the decision
from the database (the ledger row, the pending action row, the run's events).
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m05_tools import CatalogueApprovalViewRequest, CatalogueImportView
from oaf_kernel.contracts.m07_engines import MemoryBinding
from oaf_kernel.contracts.m08_workflows import ApprovalView as WorkflowApprovalView
from oaf_kernel.contracts.m08_workflows import DiffEntry
from oaf_kernel.contracts.m09_orchestrator import (
    ConfirmedCall,
    ConfirmedCatalogueImport,
    OperationIntent,
    PendingActionCreate,
)
from oaf_kernel.contracts.m15_assistant import (
    ASSISTANT_TOOLS,
    ActWithoutAsking,
    AssistantDefinition,
    BuildWaiver,
    ChangeWaiver,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.act_without_asking import build_facts_of
from oaf_orchestrator.ledger import OperationLedgerService
from oaf_orchestrator.ledger.gate import FIRST_BUILD_TOOLS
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
from tests.fakes import descriptor

pytestmark = pytest.mark.anyio

RESUMABLE = (descriptor(can_resume=True),)
OWNER = "usr_" + "b" * 32
ADMIN = "usr_" + "a" * 32
NEW = "agt_" + "1" * 32  # created by this conversation, never published
SHIPPED = "agt_" + "2" * 32  # created by this conversation, published since
HANDED = "agt_" + "3" * 32  # not created by this conversation
FLOW = "wf_" + "4" * 32  # a workflow this conversation created, never published
TOOLS = ("agents.create", "workflows.create", "agents.update_draft", "agents.request_publish")
SWITCHED_ON = datetime(2026, 11, 27, 9, tzinfo=UTC)
SLUG = "github"  # a catalogue entry
IMPORT_HASH = "c" * 64


class _Catalogue:
    """M05's ``catalogue_approval_view``, recording each request; ``eligible`` is what M05 answers
    for ``first_build_eligible``, and ``stale`` refuses the revision as M05 does."""

    def __init__(self) -> None:
        self.eligible = True
        self.stale = False
        self.requests: list[CatalogueApprovalViewRequest] = []

    async def catalogue_approval_view(
        self, ctx: Any, request: CatalogueApprovalViewRequest
    ) -> CatalogueImportView:
        self.requests.append(request)
        if self.stale:
            raise ApiError("pending_action.changed_since_approval", status=409)
        return CatalogueImportView(
            content_hash=IMPORT_HASH,
            diff=f"Add {len(request.operations)} operations of {request.slug}",
            first_build_eligible=self.eligible,
        )


class _Build:
    """M15's port for a build conversation, with the switch and the facts as knobs."""

    def __init__(self) -> None:
        self.build = True
        self.switch: datetime | None = None
        self.created: list[str] = [NEW, SHIPPED, FLOW]
        self.unpublished: list[str] = [NEW, FLOW]
        self.workspace_targets: list[str] | None = None
        self.pins = tuple(_pin(name) for name in TOOLS)
        #: A change conversation's switch while on (OpenAgenticFramework#634).
        self.change: ChangeWaiver | None = None

    async def get_assistant_definition(self, ctx: Any, run_id: str) -> AssistantDefinition:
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
                None
                if self.workspace_targets is None
                else ActWithoutAsking(
                    enabled_by=ADMIN, enabled_at=SWITCHED_ON, targets=self.workspace_targets
                )
            ),
            build_waiver=(
                BuildWaiver(
                    owner=OWNER,
                    created=list(self.created),
                    unpublished=list(self.unpublished),
                    without_asking_at=self.switch,
                )
                if self.build
                else None
            ),
            change_waiver=self.change,
        )


def _world(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
    *,
    kind: str = "assistant",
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
    for agent in (NEW, SHIPPED, HANDED, FLOW):
        # FLOW is drafted as an agent too, so a mis-kinded call binds and reaches the waiver
        # decision rather than being refused earlier for a reason this file does not test.
        kit.agents.draft(agent, 3, f"sha256:{agent[-4:]}-3", "- a\n+ b")
    entry = DiffEntry(target="node", id="n1", change="added", after={"kind": "core.code"})
    kit.workflows.draft(FLOW, 3, WorkflowApprovalView(content_hash="sha256:flow-3", diff=[entry]))
    m15 = _Build()
    catalogue = _Catalogue()
    # Reached through ``m15`` so the tuple every test unpacks stays the same.
    m15.catalogue = catalogue  # type: ignore[attr-defined]
    m15.workflows = kit.workflows  # type: ignore[attr-defined]
    ledger = OperationLedgerService(
        engine=app_engine,
        descriptors=RESUMABLE,
        agents=kit.agents,
        tools=FakeTools(),
        identity=kit.identity,
        assistant=m15,
    )
    pending = PendingActionService(
        engine=app_engine,
        identity=kit.identity,
        descriptors=RESUMABLE,
        agents=kit.agents,
        workflows=kit.workflows,
        assistant=m15,
        catalogue=catalogue,
    )
    run_id = from_uuid(run, "run")
    ctx = rows.run_credential_for(run_id, from_uuid(tenant, "ten")).context()
    items = iter(range(100))

    async def begin(tool_id: str) -> Any:
        item = next(items)
        return await ledger.begin_operation(
            ctx,
            OperationIntent(
                run_id=run_id,
                step_id="s1",
                item_index=item,
                tool=next(p for p in m15.pins if p.tool_id == tool_id),
                fencing=1,
                args_digest=f"a{item}",
            ),
        )

    async def ask(
        target: str,
        operation: str,
        kind: str = "agent",
        catalogue_import: ConfirmedCatalogueImport | None = None,
        request_digest: str | None = None,
    ) -> Any:
        return await pending.create_pending_action(
            ctx,
            PendingActionCreate(
                kind="assistant_change",
                run_id=run_id,
                subject="the assistant asks",
                description="the assistant's words",
                confirms=ConfirmedCall(
                    operation_id=operation,
                    target_kind=kind,
                    target_id=target,
                    revision=3,
                    request_digest=request_digest,
                ),
                catalogue_import=catalogue_import,
            ),
        )

    return m15, pending, ctx, run_id, begin, ask


def _row(su: psycopg.Connection, action_id: str) -> tuple[Any, ...]:
    su.commit()
    row = su.execute(
        "SELECT status, answered_by_kind, answered_by_actor_kind, answered_by_actor_id "
        "FROM m09_orchestrator.pending_actions WHERE id = %s",
        (uuid.UUID(action_id.partition("_")[2]),),
    ).fetchone()
    assert row is not None
    return tuple(row)


def _events(su: psycopg.Connection, run_id: str, kind: str) -> list[dict[str, Any]]:
    su.commit()
    return [
        p
        for (p,) in su.execute(
            "SELECT payload FROM m09_orchestrator.run_events WHERE run_id = %s AND type = %s "
            "ORDER BY seq",
            (uuid.UUID(run_id.partition("_")[2]), kind),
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


async def test_the_first_build_list_is_the_two_create_tools() -> None:
    assert frozenset({"agents.create", "workflows.create"}) == FIRST_BUILD_TOOLS


@pytest.mark.parametrize("untrusted", [False, True])
async def test_first_build_waives_the_create_tools_only_in_a_build_conversation(
    untrusted: bool,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    m15, _pending, _ctx, run_id, begin, _ask = _world(
        app_engine, worker_engine, su, rows, untrusted=untrusted
    )
    for tool_id in ("agents.create", "workflows.create"):
        decided = await begin(tool_id)
        assert decided.action == "proceed" and decided.pending_action_id is None, tool_id
    marked = _events(su, run_id, "run.operation.intended")
    assert [p.get("approval") for p in marked] == ["first_build", "first_build"]
    assert all(p.get("enabled_by") == OWNER for p in marked), marked
    # The control: a change conversation carries no build waiver, and creating asks again.
    m15.build = False
    assert (await begin("agents.create")).pending_action_id is not None


async def test_first_build_answers_the_test_run_of_an_unpublished_target(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    _m15, pending, ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    created = await ask(NEW, "startAgentTestRun")
    assert created.status == "approved"
    assert _row(su, created.id) == ("approved", "setting", "user", OWNER)
    assert _status(su, run_id) == "running", "the run was put in waiting"
    approved = _events(su, run_id, "run.pending_action.approved")
    assert approved[-1]["approval"] == "first_build" and approved[-1]["enabled_by"] == OWNER
    call = ConfirmedCall(
        operation_id="startAgentTestRun", target_kind="agent", target_id=NEW, revision=3
    )
    await pending.consume_approved_action(ctx, created.id, call, f"sha256:{NEW[-4:]}-3")
    with pytest.raises(ApiError) as twice:
        await pending.consume_approved_action(ctx, created.id, call, f"sha256:{NEW[-4:]}-3")
    assert twice.value.code == "pending_action.already_used"


async def test_first_build_answers_a_workflows_test_run_and_the_switch_its_publish(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """The workflow operations, positively: the kind binding admits a ``wf_`` target named as a
    workflow, so a regression that left them open would fail here."""
    m15, _pending, _ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    tested = await ask(FLOW, "startWorkflowTestRun", "workflow")
    assert tested.status == "approved" and _row(su, tested.id)[1:] == ("setting", "user", OWNER)
    m15.switch = SWITCHED_ON
    published = await ask(FLOW, "publishWorkflow", "workflow")
    assert published.status == "approved"
    named = [p["approval"] for p in _events(su, run_id, "run.pending_action.approved")]
    assert named == ["first_build", "build_without_asking"]


async def test_first_build_keeps_exactly_one_card_at_the_first_publish(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    _m15, _pending, _ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    created = await ask(NEW, "publishAgent")
    assert created.status == "open"
    assert _row(su, created.id)[1] is None
    assert _status(su, run_id) == "waiting"


async def test_build_without_asking_answers_publish_and_test_run_of_created_targets(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    m15, _pending, _ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    m15.switch = SWITCHED_ON
    answered = [
        await ask(NEW, "publishAgent"),
        await ask(SHIPPED, "publishAgent"),
        await ask(SHIPPED, "startAgentTestRun"),
        await ask(NEW, "startAgentTestRun"),
    ]
    assert [a.status for a in answered] == ["approved"] * 4
    assert all(_row(su, a.id)[1:] == ("setting", "user", OWNER) for a in answered)
    named = [p["approval"] for p in _events(su, run_id, "run.pending_action.approved")]
    # The first matching rule decides: an unpublished target's test run needs no switch.
    assert named == [
        "build_without_asking",
        "build_without_asking",
        "build_without_asking",
        "first_build",
    ]


@pytest.mark.parametrize(
    ("switch", "target", "operation"),
    [
        # Switch off: a published target's test run, and a handed target's, wait for a person.
        (False, SHIPPED, "startAgentTestRun"),
        (False, HANDED, "startAgentTestRun"),
        # Switch on: a target the conversation did not create still waits.
        (True, HANDED, "publishAgent"),
        # An agent operation naming a workflow the conversation created is not answered: the
        # operation binds the target's kind.
        (True, FLOW, "publishAgent"),
        (False, FLOW, "startAgentTestRun"),
    ],
    ids=lambda v: v if isinstance(v, str) else ("on" if v else "off"),
)
async def test_build_waiver_never_answers_another_target(
    switch: bool,
    target: str,
    operation: str,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    """One card per run: an open card puts the run in ``waiting``, so each case has its own."""
    m15, _pending, _ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    m15.switch = SWITCHED_ON if switch else None
    created = await ask(target, operation)
    assert created.status == "open"
    assert _row(su, created.id)[1] is None
    assert _status(su, run_id) == "waiting"


async def test_the_operation_binds_the_kind_for_the_workspace_setting_too(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    m15, _pending, _ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    m15.build = False
    m15.workspace_targets = [NEW, FLOW]
    # The control first, while the run is not waiting: the same setting answers its agent target.
    assert (await ask(NEW, "publishAgent")).status == "approved"
    mis_kinded = await ask(FLOW, "publishAgent")
    assert mis_kinded.status == "open" and _status(su, run_id) == "waiting"


async def test_build_waiver_never_reaches_a_non_assistant_run(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    m15, _pending, _ctx, run_id, _begin, ask = _world(
        app_engine, worker_engine, su, rows, kind="agent"
    )
    m15.switch = SWITCHED_ON
    created = await ask(NEW, "startAgentTestRun")
    assert created.status == "open" and _status(su, run_id) == "waiting"


_GOOD: dict[str, Any] = {
    "owner": OWNER,
    "created": [NEW, FLOW],
    "unpublished": [NEW],
    "without_asking_at": None,
}


async def test_build_facts_of_accepts_the_contracts_shape() -> None:
    facts = build_facts_of(SimpleNamespace(build_waiver=SimpleNamespace(**_GOOD)))
    assert facts is not None and facts.owner == OWNER and facts.unpublished == {NEW}
    assert build_facts_of(SimpleNamespace()) is None
    assert build_facts_of(SimpleNamespace(build_waiver=None)) is None


@pytest.mark.parametrize(
    "change",
    [
        {"owner": "someone"},
        {"owner": 7},
        {"created": None},
        {"created": "agt_" + "1" * 32},
        {"created": [NEW, "agt_short"]},
        {"unpublished": [HANDED]},  # not within created
        {"without_asking_at": "2026-11-27T09:00:00Z"},
        {"without_asking_at": datetime(2026, 11, 27)},  # naive
        {"extra": "field"},
    ],
    ids=lambda c: next(iter(c)) + "=" + repr(next(iter(c.values())))[:20],
)
async def test_build_facts_of_fails_closed_on_any_field(change: dict[str, Any]) -> None:
    fields = {**_GOOD, **change}
    fields = {k: v for k, v in fields.items() if not (v is None and k == "created")}
    assert build_facts_of(SimpleNamespace(build_waiver=SimpleNamespace(**fields))) is None


def _import(for_target: str | None, connection: str | None = None) -> dict[str, Any]:
    """``ask`` arguments for an assistant's import of ``SLUG`` (OpenAgenticFramework#598)."""
    return {
        "target": SLUG,
        "operation": "importApiFromCatalogue",
        "kind": "api_catalogue_entry",
        "catalogue_import": ConfirmedCatalogueImport(
            operations=("repos/list", "issues/list"),
            connection_id=connection,
            for_target_id=for_target,
        ),
    }


def _stored(su: psycopg.Connection, action_id: str) -> tuple[Any, ...]:
    su.commit()
    row = su.execute(
        "SELECT content_hash, change_diff, confirms FROM m09_orchestrator.pending_actions "
        "WHERE id = %s",
        (uuid.UUID(action_id.partition("_")[2]),),
    ).fetchone()
    assert row is not None
    return tuple(row)


async def test_import_assistant_change_is_bound_through_m05_approval_view(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    m15, pending, ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    m15.build = False  # nothing answers it: a person approves the card
    created = await ask(**_import(NEW))
    assert created.status == "open"
    (request,) = m15.catalogue.requests
    assert (request.slug, request.revision) == (SLUG, 3)
    assert request.operations == ("repos/list", "issues/list") and request.for_target_id == NEW
    assert request.operation_id == "createPendingAction"
    assert (request.confirmed_target.kind, request.confirmed_target.id) == (
        "api_catalogue_entry",
        SLUG,
    )
    content_hash, diff, confirms = _stored(su, created.id)
    assert content_hash == IMPORT_HASH and diff == "Add 2 operations of github"
    assert confirms["target_kind"] == "api_catalogue_entry" and confirms["target_id"] == SLUG
    # A stale settings revision binds nothing.
    m15.catalogue.stale = True
    with pytest.raises(ApiError) as stale:
        await pending.create_pending_action(
            ctx,
            PendingActionCreate(
                kind="assistant_change",
                run_id=run_id,
                subject="s",
                description="d",
                confirms=ConfirmedCall(
                    operation_id="importApiFromCatalogue",
                    target_kind="api_catalogue_entry",
                    target_id=SLUG,
                    revision=3,
                ),
                catalogue_import=_import(NEW)["catalogue_import"],
            ),
        )
    assert stale.value.code == "pending_action.changed_since_approval"
    assert _status(su, run_id) == "waiting"


async def test_act_without_asking_answers_an_import_whatever_the_targets(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    m15, pending, ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    m15.build = False
    m15.workspace_targets = [HANDED]  # names neither the entry nor the import's target
    m15.catalogue.eligible = False  # a connection-backed write import: the setting still answers
    created = await ask(**_import(SHIPPED, connection="con_" + "9" * 32))
    assert created.status == "approved"
    assert _row(su, created.id) == ("approved", "setting", "user", ADMIN)
    assert _status(su, run_id) == "running"
    approved = _events(su, run_id, "run.pending_action.approved")
    assert approved[-1]["approval"] == "act_without_asking"
    call = ConfirmedCall(
        operation_id="importApiFromCatalogue",
        target_kind="api_catalogue_entry",
        target_id=SLUG,
        revision=3,
    )
    await pending.consume_approved_action(ctx, created.id, call, IMPORT_HASH)


async def test_build_waiver_answers_only_a_first_build_eligible_import_for_an_unpublished_target(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    _m15, _pending, _ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    created = await ask(**_import(NEW))
    assert created.status == "approved"
    assert _row(su, created.id) == ("approved", "setting", "user", OWNER)
    approved = _events(su, run_id, "run.pending_action.approved")
    assert approved[-1]["approval"] == "first_build" and approved[-1]["enabled_by"] == OWNER


@pytest.mark.parametrize(
    ("eligible", "target", "connection", "switch"),
    [
        (False, NEW, None, False),  # M05: a write operation, or one needing a connection
        (True, NEW, "con_" + "9" * 32, False),  # a connection named
        (True, SHIPPED, None, False),  # a published target
        (True, HANDED, None, False),  # a target this conversation did not create
        (True, None, None, False),  # no target at all
        (False, SHIPPED, None, True),  # the per-build switch never answers an import
    ],
    ids=["ineligible", "connection", "published", "handed", "no-target", "switch-on"],
)
async def test_build_waiver_keeps_the_card_for_a_connection_backed_or_published_target_import(
    eligible: bool,
    target: str | None,
    connection: str | None,
    switch: bool,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    m15, _pending, _ctx, run_id, _begin, ask = _world(app_engine, worker_engine, su, rows)
    m15.catalogue.eligible = eligible
    m15.switch = SWITCHED_ON if switch else None
    created = await ask(**_import(target, connection))
    assert created.status == "open"
    assert _row(su, created.id)[1] is None
    assert _status(su, run_id) == "waiting"
