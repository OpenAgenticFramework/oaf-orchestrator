# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``logic.merge``: waits for every incoming branch, delivered or skipped; port order. Focus 2."""

from tests.interpreter.support import edge, graph, node, run


def _fork():  # type: ignore[no-untyped-def]
    return graph(
        [
            node("manual", "trigger.manual"),
            node("check", "logic.if", condition="item.ok"),
            node("a", "data.set", fields={"path": "'a'"}),
            node("b", "data.set", fields={"path": "'b'"}),
            node("merge", "logic.merge", inputs=2),
        ],
        [
            edge("manual", "check"),
            edge("check", "a", "true"),
            edge("check", "b", "false"),
            edge("a", "merge", to_port="in_1"),
            edge("b", "merge", to_port="in_2"),
        ],
    )


def test_merge_proceeds_when_other_branch_skipped() -> None:
    view = run(_fork(), [{"ok": True}])
    assert view.states["b"] == "skipped"
    assert view.states["merge"] == "done"
    assert view.output("merge") == [{"ok": True, "path": "a"}]
    assert view.frontier.waiting_merges["merge"] == {"in_1": "delivered", "in_2": "skipped"}
    # It proceeded inside the pass that skipped b: no tick, no timer, no time limit involved.
    assert view.status == "succeeded"


def test_merge_appends_in_port_order_not_arrival_order() -> None:
    # b's branch finishes first (in_2), a's second (in_1): the merge still lists in_1 first.
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("check", "logic.if", condition="item.ok"),
            node("slow", "data.set", fields={"step": "1"}),
            node("a", "data.set", fields={"step": "2"}),
            node("b", "data.set", fields={"step": "3"}),
            node("merge", "logic.merge", inputs=2),
        ],
        [
            edge("manual", "check"),
            edge("check", "slow", "true"),
            edge("slow", "a"),
            edge("check", "b", "false"),
            edge("a", "merge", to_port="in_1"),
            edge("b", "merge", to_port="in_2"),
        ],
    )
    view = run(g, [{"ok": True, "n": 1}, {"ok": False, "n": 2}])
    order = [n for kind, n in view.box.log if kind == "finish"]
    assert order.index("b") < order.index("a")
    assert [i["n"] for i in view.output("merge")] == [1, 2]


def test_merge_with_every_input_skipped_is_skipped() -> None:
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("filter", "data.filter", keep="false"),
            node("a", "data.set", fields={"x": "1"}),
            node("b", "data.set", fields={"x": "2"}),
            node("merge", "logic.merge", inputs=2),
        ],
        [
            edge("manual", "filter"),
            edge("filter", "a"),
            edge("filter", "b"),
            edge("a", "merge", to_port="in_1"),
            edge("b", "merge", to_port="in_2"),
        ],
    )
    view = run(g, [{"v": 1}])
    assert view.skipped() == {"a": "no_items", "b": "no_items", "merge": "upstream_skipped"}
