# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""*Change and publish without asking* in a change conversation, as M9 decides what it waives
(OpenAgenticFramework#634; contract M09 *Amendments (2026-11-28, OpenAgenticFramework#634)*).

M15 states the switch on ``AssistantDefinition.change_waiver`` only while it is on; this module
waives, for the conversation's one target and that target's kind only, the change-risk
``tool_approval`` (recorded ``waived_by: setting``) and the test-run and publish
``assistant_change``. Every test reads the decision from the database.
"""

from __future__ import annotations

from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m09_orchestrator import ConfirmedCall, ConfirmedCatalogueImport
from oaf_kernel.contracts.m15_assistant import BuildWaiver, ChangeWaiver
from oaf_kernel.errors import ApiError
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.act_without_asking import build_facts_of, change_facts_of
from tests.db.gate import test_change_risk as risk
from tests.db.gate import test_first_build as build
from tests.dbfixtures import Rows

pytestmark = pytest.mark.anyio

HOSTS = {"allowed_hosts": ["api.example.com"]}


def _switch(target: str, kind: str = "agent") -> ChangeWaiver:
    return ChangeWaiver(
        owner=build.OWNER, target_kind=kind, target_id=target, without_asking_at=build.SWITCHED_ON
    )


async def test_change_waiver_waives_change_risk_only_on_its_target(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    m15, _ledger, _ctx, run, run_id, begin, _a, _w = risk._world(
        app_engine, worker_engine, su, rows
    )
    m15.build = False
    m15.change = _switch(risk.LIVE)
    waived = await begin("agents.update_draft", risk._update(risk.LIVE, **HOSTS))
    assert (waived.action, waived.pending_action_id) == ("proceed", None)
    stored = risk._risk(su, run, 0)
    assert stored["waived_by"] == "setting" and stored["target"] == risk.LIVE
    assert "allowed_hosts" in [c["element"] for c in stored["changes"]]
    marked = build._events(su, run_id, "run.operation.intended")[-1]
    assert marked["approval"] == "change_risk" and marked["waived"] == "change_without_asking"
    assert marked["enabled_by"] == build.OWNER
    # Another published agent: the switch is for the conversation's one target.
    other = await begin("agents.update_draft", risk._update(risk.OTHER, **HOSTS))
    assert other.action == "await_approval" and other.pending_action_id
    assert risk._risk(su, run, 1).get("waived_by") is None
    # A workflow waiver never covers an agent tool's call, nor the reverse.
    m15.change = _switch(risk.FLOW, "workflow")
    again = await begin("agents.update_draft", risk._update(risk.LIVE, **HOSTS))
    assert again.action == "await_approval" and again.pending_action_id
    mapping = {
        "workflow_id": risk.FLOW,
        "edge": {"from_node": "a", "to_node": "b"},
        "value": {"x": "{{ a.y }}"},
    }
    flow = await begin("workflows.set_mapping", mapping)
    assert (flow.action, flow.pending_action_id) == ("proceed", None)
    assert risk._risk(su, run, 3)["waived_by"] == "setting"


async def test_change_waiver_answers_test_run_and_publish_of_its_target(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    m15, pending, ctx, run_id, _begin, ask = build._world(app_engine, worker_engine, su, rows)
    m15.build = False
    m15.change = _switch(build.HANDED)
    tested = await ask(build.HANDED, "startAgentTestRun")
    published = await ask(build.HANDED, "publishAgent")
    for action in (tested, published):
        assert action.status == "approved"
        assert build._row(su, action.id) == ("approved", "setting", "user", build.OWNER)
    assert build._status(su, run_id) == "running", "the run was put in waiting"
    approved = build._events(su, run_id, "run.pending_action.approved")
    assert [p["approval"] for p in approved] == ["change_without_asking"] * 2
    assert all(p["enabled_by"] == build.OWNER for p in approved)
    call = ConfirmedCall(
        operation_id="publishAgent", target_kind="agent", target_id=build.HANDED, revision=3
    )
    digest = f"sha256:{build.HANDED[-4:]}-3"
    await pending.consume_approved_action(ctx, published.id, call, digest)
    with pytest.raises(ApiError) as twice:
        await pending.consume_approved_action(ctx, published.id, call, digest)
    assert twice.value.code == "pending_action.already_used"


@pytest.mark.parametrize("case", ["another_target", "kind_mismatch", "import", "both_waivers"])
async def test_change_waiver_never_answers_another_target_or_an_import(
    case: str,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    """One card per run: an open card puts the run in ``waiting``, so each case has its own."""
    m15, _pending, _ctx, run_id, _begin, ask = build._world(app_engine, worker_engine, su, rows)
    m15.build = False
    m15.change = _switch(build.HANDED)
    if case == "another_target":
        created = await ask(build.NEW, "publishAgent")
    elif case == "kind_mismatch":
        # FLOW named as an agent: the operation binds the kind before the waiver is read.
        m15.change = _switch(build.FLOW, "workflow")
        created = await ask(build.FLOW, "publishAgent")
    elif case == "import":
        created = await ask(
            build.SLUG,
            "importApiFromCatalogue",
            "api_catalogue_entry",
            ConfirmedCatalogueImport(operations=["repos/list-for-org"], for_target_id=build.HANDED),
        )
    else:
        # A definition carrying both waivers is one M15 never emits: neither waives.
        m15.build = True
        m15.created, m15.unpublished, m15.switch = [build.HANDED], [], build.SWITCHED_ON
        created = await ask(build.HANDED, "publishAgent")
    assert created.status == "open"
    assert build._row(su, created.id)[1] is None
    assert build._status(su, run_id) == "waiting"


async def test_change_waiver_turned_off_mid_run_asks_again(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    m15, _pending, _ctx, _run_id, _begin, ask = build._world(app_engine, worker_engine, su, rows)
    m15.build = False
    m15.change = _switch(build.HANDED)
    answered = await ask(build.HANDED, "startAgentTestRun")
    assert answered.status == "approved"
    m15.change = None
    later = await ask(build.HANDED, "publishAgent")
    assert later.status == "open"
    # The action answered before stays approved and bound.
    assert build._row(su, answered.id)[0] == "approved"


async def test_change_facts_of_fails_closed() -> None:
    switch = _switch(build.HANDED)

    class _Definition:
        def __init__(self, **fields: Any) -> None:
            self.build_waiver = fields.get("build_waiver")
            self.change_waiver = fields.get("change_waiver")

    facts = change_facts_of(_Definition(change_waiver=switch))
    assert facts is not None and facts.target_id == build.HANDED  # the control
    assert change_facts_of(_Definition()) is None
    wrong_kind = {**switch.model_dump(), "target_kind": "workflow"}
    no_time = {**switch.model_dump(), "without_asking_at": None}
    short_owner = {**switch.model_dump(), "owner": "usr_1"}
    for fields in (wrong_kind, no_time, short_owner, {**switch.model_dump(), "extra": 1}):
        assert change_facts_of(_Definition(change_waiver=fields)) is None, fields
    both = _Definition(
        change_waiver=switch,
        build_waiver=BuildWaiver(owner=build.OWNER, created=[], unpublished=[]),
    )
    assert change_facts_of(both) is None and build_facts_of(both) is None
