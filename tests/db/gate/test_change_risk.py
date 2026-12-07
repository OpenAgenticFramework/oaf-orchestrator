# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The change-risk gate (OpenAgenticFramework#597; contract M09 *Changing a target that has been
published*): an assistant run's change of a target that has ever been published asks a person only
when it widens what the target can do or reach, the classification is M06's and M08's (stood in for
here by the kernel's own ``classify_call``), and it is stored on the entry for the write boundary.

Every test reads the decision from the database (the ledger row, the pending action, the events).
"""

from __future__ import annotations

import uuid
from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m05_tools import ToolUseSetting
from oaf_kernel.contracts.m06_agents import ChangeClass
from oaf_kernel.contracts.m07_engines import MemoryBinding
from oaf_kernel.contracts.m09_orchestrator import (
    OperationIntent,
    ProposedCall,
    args_digest,
    classify_call,
)
from oaf_kernel.contracts.m15_assistant import (
    ASSISTANT_TOOLS,
    ActWithoutAsking,
    AssistantDefinition,
    BuildWaiver,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.ledger import OperationLedgerService
from tests.db.gate.test_first_build import ADMIN, NEW, OWNER, RESUMABLE, SWITCHED_ON, _Build
from tests.db.support import wiring
from tests.db.test_assistant_run_pins import (
    ASSISTANT_LIMITS,
    ASSISTANT_PROVIDER,
    FakeTools,
    _insert_run,
    _pin,
)
from tests.dbfixtures import Rows

pytestmark = pytest.mark.anyio

LIVE = "agt_" + "5" * 32  # published, then changed through the assistant
FLOW = "wf_" + "6" * 32  # a published workflow
OTHER = "agt_" + "7" * 32  # published, outside the setting's targets
TOOLS = (
    "agents.update_draft",
    "agents.add_tool",
    "agents.request_publish",
    "workflows.set_mapping",
)
#: The draft edits the assistant's tools make without a per-call approval (M15's tool settings).
EXEMPT = {"agents.update_draft", "agents.add_tool", "workflows.set_mapping"}


class _Classifier:
    """M06's or M08's ``classify_change``: the kernel's ``classify_call`` over a draft held here,
    and whether the target has ever been published. ``refuse`` makes it fail."""

    def __init__(self, drafts: dict[str, dict[str, Any]], published: set[str]) -> None:
        self.drafts = drafts
        self.published = published
        self.refuse = False
        self.refuse_with: ApiError = ApiError("agent.not_found", status=404)
        self.asked: list[tuple[str, str]] = []

    async def classify_change(
        self, ctx: Any, target_id: str, operation_id: str, body: dict[str, Any]
    ) -> ChangeClass:
        self.asked.append((target_id, operation_id))
        if self.refuse:
            raise self.refuse_with
        key = "agent_id" if target_id.startswith("agt_") else "workflow_id"
        elements = classify_call(operation_id, self.drafts[target_id], body, key)
        ever = target_id in self.published
        return ChangeClass(
            elements=elements,
            card=ever and any(e.risky for e in elements),
            ever_published=ever,
            revision=4,
        )


def _world(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> Any:
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, "assistant")
    su.execute(
        "UPDATE m09_orchestrator.runs SET fencing = 1, engine_id = %s, engine_version = %s "
        "WHERE id = %s",
        (RESUMABLE[0].engine_id, RESUMABLE[0].version, run),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.run_seq (tenant_id, run_id, seq) VALUES (%s, %s, 0)",
        (tenant, run),
    )
    su.commit()
    kit = wiring(app_engine, worker_engine)
    m15 = _Build()
    m15.build = True
    m15.pins = tuple(_pin(name) for name in TOOLS)
    m15.created = [NEW]
    m15.unpublished = [NEW]

    async def definition(ctx: Any, run_id: str) -> Any:
        # This file's own tools: the pins and the platform tools are validated against each other,
        # so the first-build file's definition is not reused.
        return AssistantDefinition(
            prompt="you are the assistant",
            platform_tools={name: ASSISTANT_TOOLS[name] for name in TOOLS},
            tool_pins=list(m15.pins),
            tool_settings={name: ToolUseSetting(approval_off=True) for name in EXEMPT},
            memory_binding=MemoryBinding(
                kind="assistant_conversation", conversation_id="asc_" + "c" * 32
            ),
            limits=ASSISTANT_LIMITS,
            provider_ref=ASSISTANT_PROVIDER,
            act_without_asking=(
                None
                if m15.workspace_targets is None
                else ActWithoutAsking(
                    enabled_by=ADMIN, enabled_at=SWITCHED_ON, targets=m15.workspace_targets
                )
            ),
            build_waiver=(
                BuildWaiver(owner=OWNER, created=[NEW], unpublished=[NEW], without_asking_at=None)
                if m15.build
                else None
            ),
            change_waiver=m15.change,
        )

    m15.get_assistant_definition = definition  # type: ignore[method-assign]
    agent_draft = {
        "prompt": "p",
        "max_steps": 10,
        "max_spend": "5",
        "allowed_hosts": [],
        "tools": [],
    }
    drafts = {LIVE: dict(agent_draft), OTHER: dict(agent_draft), NEW: dict(agent_draft)}
    flow_draft = {
        "graph": {
            "nodes": [{"id": "a", "kind": "core.code"}, {"id": "b", "kind": "core.code"}],
            "edges": [{"from_node": "a", "from_port": "main", "to_node": "b", "to_port": "main"}],
        }
    }
    agents = _Classifier(drafts, {LIVE, OTHER})
    workflows = _Classifier({FLOW: flow_draft}, {FLOW})
    ledger = OperationLedgerService(
        engine=app_engine,
        descriptors=RESUMABLE,
        agents=kit.agents,
        tools=FakeTools(),
        identity=kit.identity,
        assistant=m15,
        agent_changes=agents,
        workflow_changes=workflows,
    )
    run_id = from_uuid(run, "run")
    ctx = rows.run_credential_for(run_id, from_uuid(tenant, "ten")).context()
    items = iter(range(100))

    async def begin(tool_id: str, args: dict[str, Any] | None) -> Any:
        item = next(items)
        pin = next(p for p in m15.pins if p.tool_id == tool_id)
        proposed = None if args is None else ProposedCall(schema_version=1, input=args)
        decided = await ledger.begin_operation(
            ctx,
            OperationIntent(
                run_id=run_id,
                step_id="s1",
                item_index=item,
                tool=pin,
                fencing=1,
                args_digest=args_digest(args) if args is not None else f"a{item}",
                proposed_call=proposed,
            ),
        )
        if decided.pending_action_id is not None:
            # The card puts the run in ``waiting``; the next call is a fresh question.
            # One open question per run: this one is set aside so the next call can ask.
            su.execute(
                "UPDATE m09_orchestrator.pending_actions SET status = 'cancelled', "
                "answered_at = now() WHERE id = %s",
                (uuid.UUID(decided.pending_action_id.partition("_")[2]),),
            )
            su.execute("UPDATE m09_orchestrator.runs SET status = 'running' WHERE id = %s", (run,))
            su.commit()
        return decided

    return m15, ledger, ctx, run, run_id, begin, agents, workflows


def _risk(su: psycopg.Connection, run: uuid.UUID, item: int) -> Any:
    su.commit()
    row = su.execute(
        "SELECT change_risk FROM m09_orchestrator.operation_ledger "
        "WHERE run_id = %s AND item_index = %s",
        (run, item),
    ).fetchone()
    return None if row is None else row[0]


def _update(agent: str, **changes: Any) -> dict[str, Any]:
    return {"agent_id": agent, "changes": changes}


async def test_change_risk_asks_only_for_what_widens_reach(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    _m15, _ledger, _ctx, run, _run_id, begin, _a, _w = _world(app_engine, worker_engine, su, rows)
    quiet = [
        _update(LIVE, prompt="reworded", guidelines="be brief"),
        _update(LIVE, max_steps=5),
        _update(LIVE, creativity=0.2, max_tokens=500, summary_only=True),
    ]
    for item, args in enumerate(quiet):
        decided = await begin("agents.update_draft", args)
        assert (decided.action, decided.pending_action_id) == ("proceed", None), args
        assert _risk(su, run, item) is None
    asks = [
        ("agents.update_draft", _update(LIVE, allowed_hosts=["api.example.com"]), "allowed_hosts"),
        ("agents.update_draft", _update(LIVE, max_spend="9"), "max_spend"),
        (
            "agents.update_draft",
            _update(LIVE, model={"provider_id": "p", "model_name": "m"}),
            "model",
        ),
        ("agents.add_tool", {"agent_id": LIVE, "tool_id": "web.fetch"}, "tools"),
        (
            "workflows.set_mapping",
            {
                "workflow_id": FLOW,
                "edge": {"from_node": "a", "to_node": "b"},
                "value": {"x": "{{ a.y }}"},
            },
            "graph",
        ),
    ]
    for offset, (tool, args, element) in enumerate(asks, start=len(quiet)):
        decided = await begin(tool, args)
        assert decided.action == "await_approval" and decided.pending_action_id, (tool, args)
        stored = _risk(su, run, offset)
        assert stored["target"] == args.get("agent_id", args.get("workflow_id"))
        assert stored["revision"] == 4 and stored.get("waived_by") is None
        assert element in [c["element"] for c in stored["changes"]], stored
        su.commit()
        (description,) = su.execute(
            "SELECT description FROM m09_orchestrator.pending_actions WHERE id = %s",
            (uuid.UUID(decided.pending_action_id.partition("_")[2]),),
        ).fetchone()
        assert element in description


async def test_change_risk_never_applies_to_a_first_build_target(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    _m15, _ledger, _ctx, run, _run_id, begin, agents, _w = _world(
        app_engine, worker_engine, su, rows
    )
    decided = await begin("agents.update_draft", _update(NEW, allowed_hosts=["x.example.com"]))
    assert (decided.action, decided.pending_action_id) == ("proceed", None)
    assert agents.asked == [] and _risk(su, run, 0) is None


async def test_change_risk_fails_closed(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    _m15, _ledger, _ctx, run, _run_id, begin, agents, workflows = _world(
        app_engine, worker_engine, su, rows
    )

    async def refused(tool: str, args: dict[str, Any] | None) -> tuple[str, int]:
        with pytest.raises(ApiError) as caught:
            await begin(tool, args)
        return caught.value.code, caught.value.status

    assert await refused("agents.update_draft", None) == ("platform.unavailable", 503)
    assert await refused("agents.update_draft", _update(FLOW, prompt="x")) == (
        "request.validation",
        400,
    )
    assert await refused("workflows.set_mapping", {"workflow_id": LIVE, "node_id": "a"}) == (
        "request.validation",
        400,
    )
    # A target M06 cannot find for the run's user is its own 404, which the box can read and
    # tell the model, never a 503 (OpenAgenticFramework#642); any other failure is still 503.
    agents.refuse = True
    assert await refused("agents.update_draft", _update(LIVE, prompt="x")) == (
        "agent.not_found",
        404,
    )
    agents.refuse_with = ApiError("platform.unavailable", status=503)
    assert await refused("agents.update_draft", _update(LIVE, prompt="x")) == (
        "platform.unavailable",
        503,
    )
    agents.refuse_with = ApiError("workflow.not_found", status=404)
    assert await refused("agents.update_draft", _update(LIVE, prompt="x")) == (
        "platform.unavailable",
        503,
    )
    workflows.refuse = True
    workflows.refuse_with = ApiError("workflow.not_found", status=404)
    mapping = {"workflow_id": FLOW, "edge": {"from_node": "a", "to_node": "b"}, "value": {}}
    assert await refused("workflows.set_mapping", mapping) == ("workflow.not_found", 404)
    su.commit()
    (count,) = su.execute(
        "SELECT count(*) FROM m09_orchestrator.operation_ledger WHERE run_id = %s", (run,)
    ).fetchone()
    (asked,) = su.execute(
        "SELECT count(*) FROM m09_orchestrator.pending_actions WHERE run_id = %s", (run,)
    ).fetchone()
    assert (count, asked) == (0, 0)


async def test_workspace_setting_waives_change_risk_only_on_its_targets(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    m15, _ledger, _ctx, run, run_id, begin, _a, _w = _world(app_engine, worker_engine, su, rows)
    m15.workspace_targets = [LIVE]
    hosts = {"allowed_hosts": ["api.example.com"]}
    waived = await begin("agents.update_draft", _update(LIVE, **hosts))
    assert (waived.action, waived.pending_action_id) == ("proceed", None)
    stored = _risk(su, run, 0)
    assert stored["waived_by"] == "setting" and stored["target"] == LIVE
    su.commit()
    payloads = [
        p
        for (p,) in su.execute(
            "SELECT payload FROM m09_orchestrator.run_events WHERE run_id = %s "
            "AND type = 'run.operation.intended' ORDER BY seq",
            (run,),
        ).fetchall()
    ]
    assert payloads[-1]["approval"] == "change_risk" and payloads[-1]["enabled_by"] == ADMIN
    # Outside its targets the setting waives nothing: the same edit asks.
    outside = await begin("agents.update_draft", _update(OTHER, **hosts))
    assert outside.action == "await_approval" and outside.pending_action_id
    assert _risk(su, run, 1).get("waived_by") is None
    assert OWNER  # the build's owner is not who the setting answers in the name of
    assert run_id


async def test_an_approved_card_records_who_approved_it_for_the_write(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    _m15, ledger, ctx, run, _run_id, begin, _a, _w = _world(app_engine, worker_engine, su, rows)
    args = _update(LIVE, allowed_hosts=["api.example.com"])
    asked = await begin("agents.update_draft", args)
    assert asked.pending_action_id
    entry = await ledger.get_operation(ctx, asked.key)
    assert entry.change_risk is not None and entry.change_risk.approved_by_kind is None
    assert not entry.change_risk.authorises()
    su.execute(
        "UPDATE m09_orchestrator.pending_actions SET status = 'approved', "
        "answered_by_kind = 'session', answered_at = now() WHERE id = %s",
        (uuid.UUID(asked.pending_action_id.partition("_")[2]),),
    )
    su.commit()
    # The same call asked again under its key: the approval is spent and the call proceeds.
    pin = next(p for p in _m15.pins if p.tool_id == "agents.update_draft")
    again = await ledger.begin_operation(
        ctx,
        OperationIntent(
            run_id=entry.run_id,
            step_id="s1",
            item_index=0,
            tool=pin,
            fencing=1,
            args_digest=args_digest(args),
            proposed_call=ProposedCall(schema_version=1, input=args),
        ),
    )
    assert again.action == "proceed"
    served = await ledger.get_operation(ctx, asked.key)
    assert served.change_risk is not None
    assert served.change_risk.approved_by_kind == "session" and served.change_risk.authorises()
    assert served.change_risk.target == LIVE
    assert _risk(su, run, 0)["approved_by_kind"] == "session"
