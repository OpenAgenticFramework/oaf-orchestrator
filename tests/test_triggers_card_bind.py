# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A trigger card's binding and title (OpenAgenticFramework#657): M08's view of the live version,
and a title M09 writes from it. No database: ``bind_view`` is the whole of it."""

from typing import Any

import pytest
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m08_workflows import (
    ApprovalView,
    DiffEntry,
    triggers_card_diff,
    triggers_request_digest,
)
from oaf_kernel.contracts.m09_orchestrator import ConfirmedCall
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id

from oaf_orchestrator.pending.assistant_change import bind_view
from tests.fakes import StubWorkflows
from tests.support import run_context_for

pytestmark = pytest.mark.anyio

FLOW = "wf_" + "d" * 32


def _ctx() -> TenantContext:
    return run_context_for(new_id("run"))


def _call(operation: str, **change: Any) -> ConfirmedCall:
    return ConfirmedCall.model_validate(
        {
            "operation_id": operation,
            "target_kind": "workflow",
            "target_id": FLOW,
            "revision": 3,
            "request_digest": triggers_request_digest(2),
            **change,
        }
    )


def _workflows(live: int | None = 2) -> StubWorkflows:
    m08 = StubWorkflows()
    draft = DiffEntry(target="node", id="n1", change="added", after={"kind": "core.code"})
    m08.draft(FLOW, 3, ApprovalView(content_hash="sha256:flow-3", diff=[draft]))
    if live is not None:
        m08.current[FLOW] = live
    return m08


@pytest.mark.parametrize(
    ("operation", "verb"), [("startWorkflowTriggers", "Start"), ("stopWorkflowTriggers", "Stop")]
)
async def test_a_triggers_cards_title_is_the_platforms(operation: str, verb: str) -> None:
    m08 = _workflows()
    bound = await bind_view(None, m08, _ctx(), _call(operation))
    assert bound.title == f"{verb} the triggers of published version 2"
    assert bound.content_hash == "sha256:flow-3" and '"version":2' in bound.diff
    assert "core.code" not in bound.diff  # not the draft's edits
    assert m08.cards == [(operation, triggers_request_digest(2))]


async def test_a_triggers_card_sends_its_binding_to_the_view_and_no_other_card_does() -> None:
    m08 = _workflows()
    published = await bind_view(None, m08, _ctx(), _call("publishWorkflow"))
    assert published.title is None and "core.code" in published.diff
    assert m08.cards == [(None, None)]


@pytest.mark.parametrize("digest", [None, triggers_request_digest(1)])
async def test_a_card_not_bound_to_the_live_version_is_refused(digest: str | None) -> None:
    with pytest.raises(ApiError) as refused:
        await bind_view(
            None, _workflows(), _ctx(), _call("stopWorkflowTriggers", request_digest=digest)
        )
    assert refused.value.code == "pending_action.changed_since_approval"
    with pytest.raises(ApiError) as stopped:
        await bind_view(None, _workflows(live=None), _ctx(), _call("stopWorkflowTriggers"))
    assert stopped.value.code == "pending_action.changed_since_approval"


async def test_a_trigger_operation_on_anything_but_a_workflow_is_refused() -> None:
    call = _call("stopWorkflowTriggers", target_kind="agent", target_id="agt_" + "d" * 32)
    with pytest.raises(ApiError) as refused:
        await bind_view(None, _workflows(), _ctx(), call)
    assert refused.value.code == "request.validation"


@pytest.mark.parametrize(
    "diff",
    [
        [],
        [DiffEntry(target="node", id="n1", change="added", after={"version": 2})],
        [DiffEntry(target="setting", id="triggers", change="changed", after={"version": 2})],
        [
            DiffEntry(
                target="node",
                id="triggers",
                change="changed",
                after={"version": 2, "enabled": False},
            )
        ],
        [*triggers_card_diff("stopWorkflowTriggers", 2)] * 2,
        [
            DiffEntry(
                target="setting",
                id="triggers",
                change="changed",
                after={"version": 2, "enabled": True},  # the other direction
            )
        ],
    ],
)
async def test_a_view_that_is_not_this_cards_binds_nothing(diff: list[DiffEntry]) -> None:
    class Other:
        async def approval_view(self, *args: Any, **kwargs: Any) -> ApprovalView:
            return ApprovalView(content_hash="h", diff=diff)

    with pytest.raises(ApiError) as refused:
        await bind_view(None, Other(), _ctx(), _call("stopWorkflowTriggers"))  # type: ignore[arg-type]
    assert refused.value.code == "platform.unavailable"
