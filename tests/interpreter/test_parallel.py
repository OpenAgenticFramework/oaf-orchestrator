# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Independent ready nodes are dispatched together, breadth first."""

from oaf_orchestrator.interpreter.interpreter import Interpreter
from tests.interpreter.support import LIBRARY, THRESHOLD, edge, graph, node, run, run_scope


def _two_branches():  # type: ignore[no-untyped-def]
    return graph(
        [
            node("manual", "trigger.manual"),
            node("a1", "data.set", fields={"a": "1"}),
            node("a2", "data.set", fields={"a": "2"}),
            node("b1", "data.set", fields={"b": "1"}),
            node("b2", "data.set", fields={"b": "2"}),
        ],
        [edge("manual", "a1"), edge("a1", "a2"), edge("manual", "b1"), edge("b1", "b2")],
    )


def test_independent_branches_run_in_parallel() -> None:
    interp = Interpreter.start(
        _two_branches(),
        run_scope(),
        LIBRARY,
        [{"x": 1}],
        item_reference_threshold_bytes=THRESHOLD,
    )
    # Both branches' first steps are ready before either has run.
    assert [a.node_id for a in interp.frontier.box_queue] == ["a1", "b1"]

    view = run(_two_branches(), [{"x": 1}])
    starts = [n for kind, n in view.box.log if kind == "start"]
    # b1 starts before a1's successor: neither branch waits for the other to finish.
    assert starts == ["a1", "b1", "a2", "b2"]
    assert view.status == "succeeded"
