# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Skips (P4S-15): no items, a branch not taken, everything upstream skipped. Review focus 1."""

import pytest

from tests.interpreter.parking import settle, start
from tests.interpreter.support import RunView, edge, graph, node, run


def _quiet_day(always_run: bool):  # type: ignore[no-untyped-def]
    return graph(
        [
            node("manual", "trigger.manual"),
            node("filter", "data.filter", keep="item.a > 5"),
            node("set", "data.set", fields={"seen": "true"}, always_run=always_run),
            node("respond", "output.respond_webhook", status=200),
        ],
        [edge("manual", "filter"), edge("filter", "set"), edge("set", "respond")],
    )


def test_zero_items_skip_node_and_downstream_unless_always_run() -> None:
    view = run(_quiet_day(always_run=False), [{"a": 1}])
    assert view.states == {
        "manual": "done",
        "filter": "done",
        "set": "skipped",
        "respond": "skipped",
    }
    assert view.status == "succeeded"
    assert view.skipped() == {"set": "no_items", "respond": "upstream_skipped"}

    view = run(_quiet_day(always_run=True), [{"a": 1}])
    assert view.states["set"] == "done"
    assert view.step_input("set") == []  # it ran, with an empty list
    # It delivered nothing, so the node after it has no items (and is not set to always run).
    assert view.skipped() == {"respond": "no_items"}
    assert view.status == "succeeded"


def test_branch_not_taken_is_its_own_reason() -> None:
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("check", "logic.if", condition="item.ok"),
            node("yes", "data.set", fields={"y": "1"}),
            node("no", "data.set", fields={"n": "1"}),
            node("after_no", "data.set", fields={"m": "1"}),
        ],
        [
            edge("manual", "check"),
            edge("check", "yes", "true"),
            edge("check", "no", "false"),
            edge("no", "after_no"),
        ],
    )
    view = run(g, [{"ok": True}])
    assert view.skipped() == {"no": "branch_not_taken", "after_no": "upstream_skipped"}
    assert view.states["yes"] == "done"


def test_other_triggers_are_not_run_and_hold_nothing_up() -> None:
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("hook", "trigger.webhook"),
            node("merge", "logic.merge", inputs=2),
        ],
        [edge("manual", "merge", to_port="in_1"), edge("hook", "merge", to_port="in_2")],
    )
    view = run(g, [{"a": 1}])
    assert view.states["merge"] == "done" and view.output("merge") == [{"a": 1}]
    assert view.status == "succeeded"


def _approval(slug: str, yes: str):  # type: ignore[no-untyped-def]
    extra = {"form_schema": {"type": "object"}} if slug == "human.form" else {}
    return graph(
        [
            node("manual", "trigger.manual"),
            node("ask", slug, subject="Ship it?", mode="all_items", **extra),
            node("ship", "data.set", fields={"shipped": "true"}, always_run=True),
            node("drop", "data.set", fields={"dropped": "true"}, always_run=True),
        ],
        [edge("manual", "ask"), edge("ask", "ship", yes), edge("ask", "drop", "rejected")],
    )


@pytest.mark.parametrize(
    ("slug", "yes"), [("human.approval", "approved"), ("human.form", "submitted")]
)
def test_a_rejection_leaves_the_other_decision_port_not_taken(slug: str, yes: str) -> None:
    """oaf-orchestrator#105: a decided human node chose one port. On a rejection the ``approved``
    (or ``submitted``) port is not taken, so an ``always_run`` node after it is skipped
    ``branch_not_taken`` rather than run with ``[]``; and on an approval, the ``rejected`` one."""
    interp, m9, box = start(_approval(slug, yes), [{"n": 1}])
    [ask] = [e for e in m9.events if e.kind == "pending_action"]
    assert interp.action_answered(ask.key, "rejected", comment="no")
    settle(interp, m9, box)
    view = RunView(interp, box, interp.events)
    assert view.status == "succeeded"
    assert view.skipped() == {"ship": "branch_not_taken"}
    assert view.states["drop"] == "done"

    interp, m9, box = start(_approval(slug, yes), [{"n": 1}])
    [ask] = [e for e in m9.events if e.kind == "pending_action"]
    assert interp.action_answered(ask.key, yes, values={})
    settle(interp, m9, box)
    view = RunView(interp, box, interp.events)
    assert view.skipped() == {"drop": "branch_not_taken"}
    assert view.states["ship"] == "done"
