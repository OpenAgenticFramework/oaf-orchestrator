# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``logic.loop``: the body once per item, results on ``done`` in input order."""

import contextlib
import sys
from collections.abc import Iterator

from tests.interpreter.support import edge, graph, node, run


def _loop():  # type: ignore[no-untyped-def]
    return graph(
        [
            node("manual", "trigger.manual"),
            node("each", "logic.loop"),
            node("double", "data.set", fields={"doubled": "item.n * 2"}),
            node("keep_small", "data.filter", keep="item.n < 10"),
            node("after", "data.set", fields={"done": "true"}),
        ],
        [
            edge("manual", "each"),
            edge("each", "double", "body"),
            edge("double", "keep_small"),
            edge("keep_small", "each", to_port="loop_back"),
            edge("each", "after", "done"),
        ],
    )


def test_loop_over_three_items_collects_three_results_in_order() -> None:
    view = run(_loop(), [{"n": 3}, {"n": 1}, {"n": 2}])
    assert view.output("each") == [
        {"n": 3, "doubled": 6},
        {"n": 1, "doubled": 2},
        {"n": 2, "doubled": 4},
    ]
    # The body ran once per item, one item at a time.
    assert [s.items for s in view.box.assignments if s.node_id == "double"] == [
        [{"n": 3}],
        [{"n": 1}],
        [{"n": 2}],
    ]
    assert [i["done"] for i in view.output("after")] == [True, True, True]
    assert view.frontier.loop_stack == []
    assert view.status == "succeeded"


def test_an_iteration_whose_body_drops_its_item_adds_no_result() -> None:
    view = run(_loop(), [{"n": 1}, {"n": 20}, {"n": 2}])
    assert [i["n"] for i in view.output("each")] == [1, 2]
    assert view.status == "succeeded"


def test_loop_over_no_items_emits_empty_done_and_skips_the_body() -> None:
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("none", "data.filter", keep="false"),
            node("each", "logic.loop", always_run=True),
            node("double", "data.set", fields={"doubled": "item.n * 2"}),
            node("after", "data.set", fields={"done": "true"}, always_run=True),
        ],
        [
            edge("manual", "none"),
            edge("none", "each"),
            edge("each", "double", "body"),
            edge("double", "each", to_port="loop_back"),
            edge("each", "after", "done"),
        ],
    )
    view = run(g, [{"n": 1}])
    assert view.output("each") == []
    assert view.skipped() == {"double": "branch_not_taken"}
    assert view.step_input("after") == []
    assert view.status == "succeeded"


def test_each_iteration_starts_from_clean_edges() -> None:
    """A branch and a merge inside the body: the second iteration must not see the first one's
    edge states, or the merge resolves early on a stale arrival and drops the item."""
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("each", "logic.loop"),
            node("check", "logic.if", condition="item.ok"),
            node("a", "data.set", fields={"path": "'a'"}),
            node("b", "data.set", fields={"path": "'b'"}),
            node("merge", "logic.merge", inputs=2),
        ],
        [
            edge("manual", "each"),
            edge("each", "check", "body"),
            edge("check", "a", "true"),
            edge("check", "b", "false"),
            edge("a", "merge", to_port="in_1"),
            edge("b", "merge", to_port="in_2"),
            edge("merge", "each", to_port="loop_back"),
        ],
    )
    view = run(g, [{"ok": True}, {"ok": False}, {"ok": True}])
    assert view.output("each") == [
        {"ok": True, "path": "a"},
        {"ok": False, "path": "b"},
        {"ok": True, "path": "a"},
    ]


MAX_ITEMS = 10_000  # the built-list bound (ADR 0003, Gaps G3): the most items a node can hold


def test_a_platform_only_body_over_the_item_bound_stays_off_the_call_stack() -> None:
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("each", "logic.loop"),
            node("check", "logic.if", condition="item.ok"),
            node("gate", "logic.merge", inputs=1),
        ],
        [
            edge("manual", "each"),
            edge("each", "check", "body"),
            edge("check", "gate", "true", "in_1"),
            edge("gate", "each", to_port="loop_back"),
        ],
    )
    items = [{"ok": n % 2 == 0, "n": n} for n in range(MAX_ITEMS)]
    with _low_recursion_limit():
        view = run(g, items)
    assert view.status == "succeeded"
    assert len(view.output("each")) == MAX_ITEMS // 2


def test_a_long_chain_of_skips_stays_off_the_call_stack() -> None:
    chain = [node(f"n{i}", "data.set", fields={"x": "1"}) for i in range(499)]
    g = graph(
        [node("manual", "trigger.manual"), node("none", "data.filter", keep="false"), *chain],
        [
            edge("manual", "none"),
            edge("none", "n0"),
            *[edge(f"n{i}", f"n{i + 1}") for i in range(498)],
        ],
    )
    with _low_recursion_limit():
        view = run(g, [{"a": 1}])
    assert view.status == "succeeded"
    assert len(view.skipped()) == 499


def test_the_loop_back_edge_mapping_is_applied() -> None:
    def looped(on_error: str):  # type: ignore[no-untyped-def]
        return graph(
            [
                node("manual", "trigger.manual"),
                node("each", "logic.loop", on_error=on_error),
                node("pass", "logic.merge", inputs=1),
            ],
            [
                edge("manual", "each"),
                edge("each", "pass", "body", "in_1"),
                edge("pass", "each", to_port="loop_back", seen="item.n * 10"),
            ],
        )

    view = run(looped("stop"), [{"n": 1}, {"n": 2}])
    assert view.output("each") == [{"seen": 10}, {"seen": 20}]

    view = run(looped("continue"), [{"n": 1}, {"x": 2}])
    assert view.output("each")[0] == {"seen": 10}
    assert view.output("each")[1]["error"]["code"] == "expression.field_missing"

    view = run(looped("stop"), [{"n": 1}, {"x": 2}])
    assert view.status == "failed"
    assert view.frontier.outcome is not None
    assert view.frontier.outcome.reason == "expression.field_missing"


@contextlib.contextmanager
def _low_recursion_limit() -> Iterator[None]:
    """Far below what a recursive walk of these graphs needs, well above what a loop does."""
    before = sys.getrecursionlimit()
    sys.setrecursionlimit(400)
    try:
        yield
    finally:
        sys.setrecursionlimit(before)
