# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Error workflows (P4S-21, Gaps G13; Task 3b)."""

from oaf_kernel.contracts.m09_orchestrator import DefinitionRef

from tests.interpreter.parking import start, with_fields
from tests.interpreter.support import edge, graph, node, run_scope

ERR_WF = "wf_" + "e" * 32


def _failing(**update):
    g = graph(
        [node("t", "trigger.manual"), node("boom", "logic.stop_error", message="it broke")],
        [edge("t", "boom")],
    )
    return with_fields(g, **{"error_workflow": {"workflow_id": ERR_WF, "version": 4}, **update})


def test_error_workflow_started_detached_on_failure():
    interp, m9, _ = start(_failing(), [{"a": 1}])
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "failed"
    [request] = m9.requests
    assert m9.purposes == ["error_workflow"]
    assert request.definition == DefinitionRef(kind="workflow", id=ERR_WF, version=4)
    assert request.parent is not None and request.parent.awaited is False
    g = _failing()
    assert request.input == {
        "failed_run_id": run_scope().id,
        "workflow_id": g.workflow_id,
        "version": g.version,
        "node_id": "boom",
        "error": {"code": "stop_error", "message": "it broke"},
    }


def test_error_workflow_failure_starts_no_further_error_workflow():
    interp, m9, _ = start(_failing(), [{"a": 1}], error_workflow_run=True)
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "failed"
    assert m9.requests == []


def test_a_test_run_and_a_run_with_no_error_workflow_start_none():
    snapshot = _failing(version=None, test_snapshot_id="wts_" + "d" * 32)
    _, m9, _ = start(snapshot, [{"a": 1}])
    assert m9.requests == []
    _, m9, _ = start(_failing(error_workflow=None), [{"a": 1}])
    assert m9.requests == []


def test_a_succeeded_run_starts_none():
    g = graph([node("t", "trigger.manual"), node("d", "data.set")], [edge("t", "d")])
    g = with_fields(g, **{"error_workflow": {"workflow_id": ERR_WF, "version": 4}})
    interp, m9, _ = start(g, [{"a": 1}])
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "succeeded"
    assert m9.requests == []


def test_a_run_of_a_test_tree_starts_no_error_workflow_and_its_children_are_test_runs():
    """``test=True`` without a snapshot id: a child of a test run, which runs a published version
    but is still part of the test."""
    interp, m9, _ = start(_failing(), [{"a": 1}], test=True)
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "failed"
    assert m9.requests == []

    from tests.interpreter.test_agent_nodes import _agent_graph

    _, m9, _ = start(_agent_graph(), [{"text": "x"}], test=True)
    assert [r.test for r in m9.requests] == [True]
    _, m9, _ = start(_agent_graph(), [{"text": "x"}])
    assert [r.test for r in m9.requests] == [False]


def test_a_run_that_fails_while_steps_are_parked_starts_nothing_for_them():
    """A sub-workflow and a failing step become ready in the same pump: the run fails, and the
    child start the parked sub-workflow asked for is dropped with it -- only the error workflow is
    left for the lease holder."""
    from oaf_orchestrator.interpreter.interpreter import Interpreter
    from tests.interpreter.support import LIBRARY, THRESHOLD

    g = graph(
        [
            node("t", "trigger.manual"),
            node("s", "logic.subworkflow", mode="all_items"),
            node("boom", "logic.stop_error", message="it broke"),
        ],
        [edge("t", "s"), edge("t", "boom")],
    )
    g = with_fields(
        g,
        workflow_pins={"s": {"workflow_id": "wf_" + "c" * 32, "version": 2}},
        error_workflow={"workflow_id": ERR_WF, "version": 4},
    )
    interp = Interpreter.start(
        g, run_scope(), LIBRARY, [{"a": 1}], item_reference_threshold_bytes=THRESHOLD
    )
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "failed"
    effects = interp.take_effects()
    assert [e.purpose for e in effects] == ["error_workflow"]
    assert interp.frontier.parked == []
