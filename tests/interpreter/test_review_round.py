# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Item failures before, through and around the box: no side effect under ``stop``, the right input
index on every error item, mapping failures into a loop, and the switch's first true case."""

from typing import Any

from tests.interpreter.support import edge, graph, node, run


def _set_on(on_error: str):  # type: ignore[no-untyped-def]
    return graph(
        [
            node("manual", "trigger.manual"),
            node("set", "data.set", fields={"x": "item.a"}, on_error=on_error),
            node("handler", "data.set", fields={"handled": "true"}),
        ],
        [edge("manual", "set"), edge("set", "handler", "error")],
    )


def test_stop_fails_the_node_before_the_box_sees_any_item() -> None:
    # Item 1's settings fail. Under stop the node fails before any side effect: item 0 is never
    # given to the box.
    view = run(_set_on("stop"), [{"a": 1}, {"b": 2}])
    assert view.status == "failed"
    assert view.frontier.outcome is not None
    assert view.frontier.outcome.reason == "expression.field_missing"
    assert view.box.assignments == []


def test_continue_and_error_edge_still_queue_the_items_that_resolved() -> None:
    view = run(_set_on("continue"), [{"a": 1}, {"b": 2}])
    assert view.status == "succeeded"
    assert view.step_input("set") == [{"a": 1}]
    out = view.output("set")
    assert out[0] == {"a": 1, "x": 1}
    assert out[1]["error"]["item_index"] == 1

    view = run(_set_on("error_edge"), [{"a": 1}, {"b": 2}])
    assert view.step_input("set") == [{"a": 1}]
    assert [i["error"]["item_index"] for i in view.step_input("handler")] == [1]


def test_box_item_errors_name_the_input_item_not_the_box_position() -> None:
    # Item 1 fails its edge mapping, so the box is given items 0 and 2. Its errors at box positions
    # 0 and 1 are input items 0 and 2.
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("code", "data.code", source="raise", on_error="continue"),
        ],
        [edge("manual", "code", a="item.a")],
    )
    view = run(g, [{"a": 1}, {"b": 2}, {"a": 3}])
    assert view.status == "succeeded"
    assert view.step_input("code") == [{"a": 1}, {"a": 3}]
    errors = [i["error"] for i in view.output("code")]
    assert [(e["item_index"], e["code"]) for e in errors] == [
        (0, "step.code_error"),
        (1, "expression.field_missing"),
        (2, "step.code_error"),
    ]


def _loop_with_mapping(on_error: str):  # type: ignore[no-untyped-def]
    return graph(
        [
            node("manual", "trigger.manual"),
            node("each", "logic.loop", on_error=on_error),
            node("pass", "logic.merge", inputs=1),
            node("handler", "data.set", fields={"handled": "true"}),
        ],
        [
            edge("manual", "each", n="item.n"),
            edge("each", "pass", "body", "in_1"),
            edge("pass", "each", to_port="loop_back"),
            edge("each", "handler", "error"),
        ],
    )


def test_mapping_failures_into_a_loop_follow_its_on_error() -> None:
    items: list[dict[str, Any]] = [{"n": 1}, {"x": 2}]

    view = run(_loop_with_mapping("stop"), items)
    assert view.status == "failed"
    assert view.frontier.outcome is not None
    assert view.frontier.outcome.reason == "expression.field_missing"

    view = run(_loop_with_mapping("continue"), items)
    assert view.status == "succeeded"
    done = view.output("each")
    assert done[0] == {"n": 1}
    assert done[1]["error"]["code"] == "expression.field_missing"
    assert done[1]["error"]["item_index"] == 1
    assert len(done) == 2

    view = run(_loop_with_mapping("error_edge"), items)
    assert view.status == "succeeded"
    assert view.output("each") == [{"n": 1}]
    assert [i["error"]["item_index"] for i in view.step_input("handler")] == [1]

    # Every item failed its mapping: nothing iterates, and the errors still go somewhere.
    view = run(_loop_with_mapping("continue"), [{"x": 1}])
    assert view.status == "succeeded"
    assert [i["error"]["item_index"] for i in view.output("each")] == [0]


def test_switch_stops_at_the_first_true_case() -> None:
    # The second case would fail on these items; it is never evaluated, because the first holds.
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("route", "logic.switch", cases=["item.n == 1", "item.missing == 1"]),
            node("one", "data.set", fields={"p": "1"}),
            node("two", "data.set", fields={"p": "2"}),
        ],
        [
            edge("manual", "route"),
            edge("route", "one", "case_1"),
            edge("route", "two", "case_2"),
        ],
    )
    view = run(g, [{"n": 1}, {"n": 1}])
    assert view.status == "succeeded"
    assert [i["n"] for i in view.step_input("one")] == [1, 1]
    assert view.skipped().get("two") == "branch_not_taken"
