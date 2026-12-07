# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Who answers a trigger card without a person (OpenAgenticFramework#657; contract M09 *Amendments
(2026-11-28, OpenAgenticFramework#657)* point 2): the rules that waive a change-risk card, and
nothing of a build's."""

from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m08_workflows import triggers_request_digest
from oaf_kernel.contracts.m09_orchestrator import ConfirmedCall
from oaf_kernel.errors import ApiError
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.ledger.gate import ACT_WITHOUT_ASKING_TOOLS, EXEMPTABLE_TOOLS
from tests.db.gate import test_first_build as build
from tests.db.gate.test_change_without_asking import _switch
from tests.dbfixtures import Rows

pytestmark = pytest.mark.anyio

OPERATIONS = ("startWorkflowTriggers", "stopWorkflowTriggers")


def _live_world(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> Any:
    world = build._world(app_engine, worker_engine, su, rows)
    world[0].workflows.current[build.FLOW] = 2
    return world


async def _ask(ask: Any, operation: str) -> Any:
    return await ask(build.FLOW, operation, "workflow", request_digest=triggers_request_digest(2))


async def test_the_gate_never_raises_a_second_card_for_the_request_tool() -> None:
    assert "workflows.request_triggers" in ACT_WITHOUT_ASKING_TOOLS & EXEMPTABLE_TOOLS


@pytest.mark.parametrize("operation", OPERATIONS)
async def test_workspace_setting_answers_a_triggers_card_only_on_its_targets(
    operation: str,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    m15, pending, ctx, run_id, _begin, ask = _live_world(app_engine, worker_engine, su, rows)
    m15.build = False
    m15.workspace_targets = [build.FLOW]
    answered = await _ask(ask, operation)
    assert build._row(su, answered.id) == ("approved", "setting", "user", build.ADMIN)
    assert build._status(su, run_id) == "running"
    approved = build._events(su, run_id, "run.pending_action.approved")
    assert approved[-1]["approval"] == "act_without_asking"
    # Bound as a person's approval is: the direction and the version, used once.
    call = ConfirmedCall(
        operation_id=operation,
        target_kind="workflow",
        target_id=build.FLOW,
        revision=3,
        request_digest=triggers_request_digest(2),
    )
    other = OPERATIONS[1 - OPERATIONS.index(operation)]
    for wrong in (
        call.model_copy(update={"operation_id": other}),
        call.model_copy(update={"request_digest": triggers_request_digest(3)}),
        call.model_copy(update={"request_digest": None}),
    ):
        with pytest.raises(ApiError) as refused:
            await pending.consume_approved_action(ctx, answered.id, wrong, "sha256:flow-3")
        assert refused.value.code == "pending_action.not_approved"
    await pending.consume_approved_action(ctx, answered.id, call, "sha256:flow-3")
    with pytest.raises(ApiError) as twice:
        await pending.consume_approved_action(ctx, answered.id, call, "sha256:flow-3")
    assert twice.value.code == "pending_action.already_used"
    m15.workspace_targets = [build.NEW]
    assert (await _ask(ask, operation)).status == "open"


async def test_change_waiver_answers_a_triggers_card_of_its_target(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    m15, _pending, _ctx, run_id, _begin, ask = _live_world(app_engine, worker_engine, su, rows)
    m15.build = False
    m15.change = _switch(build.FLOW, "workflow")
    answered = await _ask(ask, "stopWorkflowTriggers")
    assert build._row(su, answered.id) == ("approved", "setting", "user", build.OWNER)
    approved = build._events(su, run_id, "run.pending_action.approved")
    assert approved[-1]["approval"] == "change_without_asking"
    m15.change = _switch(build.HANDED)
    assert (await _ask(ask, "stopWorkflowTriggers")).status == "open"


@pytest.mark.parametrize("switch", [None, build.SWITCHED_ON])
@pytest.mark.parametrize("unpublished", [True, False])
async def test_build_waiver_never_answers_a_triggers_card(
    switch: Any,
    unpublished: bool,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    m15, _pending, _ctx, run_id, _begin, ask = _live_world(app_engine, worker_engine, su, rows)
    m15.switch = switch
    m15.created = [build.FLOW]
    m15.unpublished = [build.FLOW] if unpublished else []
    created = await _ask(ask, "startWorkflowTriggers")
    assert created.status == "open" and build._row(su, created.id)[1] is None
    assert build._status(su, run_id) == "waiting"


async def test_the_stored_title_is_the_platforms_and_the_words_are_kept(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    m15, _pending, _ctx, _run_id, _begin, ask = _live_world(app_engine, worker_engine, su, rows)
    m15.build = False
    created = await _ask(ask, "stopWorkflowTriggers")
    assert created.subject == "Stop the triggers of published version 2"
    assert created.description == "the assistant's words"
