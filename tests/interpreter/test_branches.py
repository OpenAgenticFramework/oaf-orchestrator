# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``logic.if`` and ``logic.switch``: each item out of exactly one port; expression errors are
per item."""

import pytest

from oaf_orchestrator.interpreter.graph import Graph
from tests.interpreter.support import edge, graph, node, run


def test_switch_sends_each_item_out_of_one_port() -> None:
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("route", "logic.switch", cases=["item.n == 1", "item.n >= 1"]),
            node("one", "data.set", fields={"port": "'case_1'"}),
            node("two", "data.set", fields={"port": "'case_2'"}),
            node("other", "data.set", fields={"port": "'default'"}),
        ],
        [
            edge("manual", "route"),
            edge("route", "one", "case_1"),
            edge("route", "two", "case_2"),
            edge("route", "other", "default"),
        ],
    )
    view = run(g, [{"n": 1}, {"n": 2}, {"n": 0}, {"n": 3}])
    # n=1 matches both cases: the first true case wins, so it leaves by case_1 only.
    assert [i["n"] for i in view.output("one")] == [1]
    assert [i["n"] for i in view.output("two")] == [2, 3]
    assert [i["n"] for i in view.output("other")] == [0]
    routed = [i["n"] for port in ("one", "two", "other") for i in view.output(port)]
    assert sorted(routed) == [0, 1, 2, 3]  # every item out of exactly one port


def _vip(on_error: str):  # type: ignore[no-untyped-def]
    return graph(
        [
            node("manual", "trigger.manual"),
            node("check", "logic.if", condition="item.vip", on_error=on_error),
            node("yes", "data.set", fields={"y": "1"}),
            node("no", "data.set", fields={"n": "1"}),
            node("handler", "data.set", fields={"handled": "true"}),
        ],
        [
            edge("manual", "check"),
            edge("check", "yes", "true"),
            edge("check", "no", "false"),
            edge("check", "handler", "error"),
        ],
    )


ITEMS = [{"id": 1, "vip": True}, {"id": 2, "vip": False}, {"id": 3}]


def test_expression_error_is_node_error_for_that_item() -> None:
    # continue: items 1 and 2 are routed, item 3 becomes an error item on the normal output --
    # for logic.if that is ``false``, the port an item takes when the condition does not hold, so it
    # reaches that port's edges instead of being dropped.
    view = run(_vip("continue"), ITEMS)
    assert view.status == "succeeded"
    assert [i["id"] for i in view.step_input("yes")] == [1]
    to_no = view.step_input("no")
    assert [i.get("id") for i in to_no] == [2, None]
    error = to_no[1]
    assert error["error"] == {
        "code": "expression.field_missing",
        "message": 'field "vip" not found in item 2; item has: id',
        "node_id": "check",
        "item_index": 2,
    }
    assert view.skipped().get("handler") == "branch_not_taken"

    # error_edge: the error item goes out of the error port, to its handler.
    view = run(_vip("error_edge"), ITEMS)
    assert view.status == "succeeded"
    assert [i["error"]["item_index"] for i in view.step_input("handler")] == [2]

    # stop: the run fails naming the step; the good items do not go on.
    view = run(_vip("stop"), ITEMS)
    assert view.status == "failed"
    outcome = view.frontier.outcome
    assert outcome is not None and outcome.reason == "expression.field_missing"
    (failed,) = [p for t, p in view.events if t == "run.step.failed"]
    assert outcome.failed_step == failed["step_id"]
    assert view.box.assignments == []


def test_stop_error_fails_the_run_with_its_message() -> None:
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("halt", "logic.stop_error", message="order {{ items[0].id }} is invalid"),
        ],
        [edge("manual", "halt")],
    )
    view = run(g, [{"id": 7}])
    assert view.status == "failed"
    (failed,) = [p for t, p in view.events if t == "run.step.failed"]
    assert failed["error"] == {"code": "stop_error", "message": "order 7 is invalid"}
    assert view.frontier.outcome is not None
    assert view.frontier.outcome.failed_step == failed["step_id"]


def test_box_item_errors_follow_on_error() -> None:
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("code", "data.code", source="raise", on_error="continue"),
        ],
        [edge("manual", "code")],
    )
    view = run(g, [{"a": 1}, {"a": 2}])
    assert view.status == "succeeded"
    assert [i["error"]["item_index"] for i in view.output("code")] == [0, 1]
    assert view.box.assignments[0].code is not None


def test_switch_continue_sends_error_items_out_of_default() -> None:
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("route", "logic.switch", cases=["item.n == 1"], on_error="continue"),
            node("one", "data.set", fields={"p": "1"}),
            node("other", "data.set", fields={"p": "0"}),
        ],
        [
            edge("manual", "route"),
            edge("route", "one", "case_1"),
            edge("route", "other", "default"),
        ],
    )
    view = run(g, [{"n": 1}, {"m": 2}])
    assert [i.get("n") for i in view.step_input("one")] == [1]
    (failed,) = view.step_input("other")
    assert failed["error"]["code"] == "expression.field_missing"
    assert failed["error"]["item_index"] == 1


def _triage(condition: str) -> Graph:
    # The "Webhook triage" shape of OpenAgenticFramework#555 (node ids and kinds from the exit log).
    # The items are flat {text, priority}: the same run's other three tests grade conditions on
    # item.priority and passed, which a wrapped payload would have failed on a missing field.
    return graph(
        [
            node("start", "trigger.webhook"),
            node("is_urgent", "logic.if", condition=condition),
            node("to_oncall", "data.set", fields={"route": "'oncall'", "urgent": "true"}),
            node("to_queue", "data.set", fields={"route": "'queue'", "urgent": "false"}),
        ],
        [
            edge("start", "is_urgent"),
            edge("is_urgent", "to_oncall", "true"),
            edge("is_urgent", "to_queue", "false"),
        ],
    )


OUTAGE = [{"text": "Checkout OUTAGE in the EU", "priority": "low"}]


@pytest.mark.parametrize(
    "condition",
    [
        "item.priority == 'high' || item.text.lower().contains('outage')",
        "item.priority == 'high' || lower(item.text).contains('outage')",
        "item.priority == 'high' || item.text.matches('(?i)outage')",
    ],
)
def test_a_true_condition_runs_only_the_true_branch(condition: str) -> None:
    view = run(_triage(condition), OUTAGE)
    assert view.status == "succeeded"
    assert view.output("to_oncall") == [{**OUTAGE[0], "route": "oncall", "urgent": True}]
    assert view.skipped() == {"to_queue": "branch_not_taken"}


def test_a_case_sensitive_condition_sends_an_upper_case_outage_to_the_false_branch() -> None:
    # The condition the assistant's summary describes: "outage" or "Outage", never "OUTAGE". The
    # item leaves by false and ``to_oncall`` is skipped. A skipped step is stored ``skipped``, and
    # M9 ``get_step_items`` reads only a succeeded one (``_STEP_OUTPUT``), so grading ``to_oncall``
    # is ``run.step_not_found``: the workflow's answer, not a lookup fault.
    view = run(
        _triage(
            "item.priority == 'high' || item.text.contains('outage') "
            "|| item.text.contains('Outage')"
        ),
        OUTAGE,
    )
    assert view.status == "succeeded"
    assert view.output("to_queue") == [{**OUTAGE[0], "route": "queue", "urgent": False}]
    assert view.skipped() == {"to_oncall": "branch_not_taken"}
    assert not [a for a in view.box.assignments if a.node_id == "to_oncall"]
