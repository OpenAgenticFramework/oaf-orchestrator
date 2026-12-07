# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``logic.subworkflow`` (M09 section 9; Task 3b): awaited or detached."""

from oaf_kernel.contracts.m09_orchestrator import DefinitionRef

from tests.interpreter.parking import settle, start, with_fields
from tests.interpreter.support import edge, graph, node

CHILD_WF = "wf_" + "c" * 32


def _graph(awaited: bool | None = None):
    settings = {} if awaited is None else {"awaited": awaited}
    g = graph(
        [
            node("t", "trigger.manual"),
            node("s", "logic.subworkflow", mode="all_items", **settings),
            node("after", "data.set"),
        ],
        [edge("t", "s"), edge("s", "after")],
    )
    return with_fields(g, **{"workflow_pins": {"s": {"workflow_id": CHILD_WF, "version": 2}}})


def test_awaited_subworkflow_output_becomes_items():
    interp, m9, box = start(_graph(), [{"a": 1}, {"a": 2}])
    [request] = m9.requests
    assert request.definition == DefinitionRef(kind="workflow", id=CHILD_WF, version=2)
    assert request.input == {"items": [{"a": 1}, {"a": 2}]}
    assert request.parent is not None and request.parent.awaited
    assert interp.frontier.outcome is None
    interp.child_ended("run_child_1", "succeeded", {"items": [{"b": 1}, {"b": 2}, {"b": 3}]})
    settle(interp, m9, box)
    assert interp.frontier.outputs["s"] == [{"b": 1}, {"b": 2}, {"b": 3}]
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "succeeded"


def test_detached_subworkflow_returns_run_id_at_once():
    interp, m9, _ = start(_graph(awaited=False), [{"a": 1}])
    [request] = m9.requests
    assert request.parent is not None and request.parent.awaited is False
    assert interp.frontier.outputs["s"] == [{"run": "run_child_1"}]
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "succeeded"
    # A detached child's end is not the parent's business.
    assert interp.child_ended("run_child_1", "failed", None) is False


def test_a_failed_awaited_subworkflow_is_a_failed_step():
    interp, m9, box = start(_graph(), [{"a": 1}])
    interp.child_ended("run_child_1", "failed", None)
    settle(interp, m9, box)
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "failed"
