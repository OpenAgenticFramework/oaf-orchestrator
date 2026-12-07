# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``logic.wait`` (M09 section 9; Task 3b): timer and event waits, holding no box."""

from tests.interpreter.parking import settle, start
from tests.interpreter.support import edge, graph, node


def _graph(vars_=None, **settings):
    return graph(
        [
            node("t", "trigger.manual"),
            node("w", "logic.wait", mode="all_items", **settings),
            node("d", "data.set"),
        ],
        [edge("t", "w"), edge("w", "d")],
        **(vars_ or {}),
    )


def test_timer_wait_holds_no_box_and_wakes_once_after_downtime():
    interp, m9, box = start(_graph(for_s=3600), [{"a": 1}])
    [timer] = m9.timers
    assert timer.for_s == 3600 and timer.due_at is None
    f = interp.frontier
    assert f.outcome is None and f.box_queue == [] and f.assigned is None
    assert box.assignments == []  # no box step was given while waiting
    # Another wait's wake does not resume this one.
    assert interp.wait_due(timer.key + "-other") is False
    assert interp.frontier.outcome is None and box.assignments == []
    # Woken (however late), the run goes on, and into a box step only now.
    assert interp.wait_due(timer.key) is True
    settle(interp, m9, box)
    assert [a.node_id for a in box.assignments] == ["d"]
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "succeeded"
    # A second wake of the same timer finds nothing.
    assert interp.wait_due(timer.key) is False


def test_until_is_an_absolute_time():
    interp, m9, _ = start(_graph(until='"2026-12-01T09:00:00Z"'), [{"a": 1}])
    [timer] = m9.timers
    assert timer.due_at == "2026-12-01T09:00:00+00:00" and timer.for_s is None

    bad, _, _ = start(_graph(until='"next tuesday"'), [{"a": 1}])
    assert bad.frontier.outcome is not None and bad.frontier.outcome.reason == "wait_until_invalid"


def test_event_wait_resumes_on_matching_input_only():
    interp, m9, box = start(_graph({"order": 7}, event_key="order-{{ vars.order }}"), [{"a": 7}])
    [wait] = m9.events
    assert wait.event_key == "order-7"
    assert interp.event_received("order-8", {"paid": True}) is False
    assert interp.frontier.outcome is None
    assert interp.event_received("order-7", {"paid": True}) is True
    settle(interp, m9, box)
    assert interp.frontier.outputs["w"] == [{"a": 7, "event": {"paid": True}}]


def test_a_wait_with_no_or_two_settings_fails_the_run():
    none, _, _ = start(_graph(), [{"a": 1}])
    assert (
        none.frontier.outcome is not None and none.frontier.outcome.reason == "wait_setting_invalid"
    )
    two, _, _ = start(_graph(for_s=1, event_key="x"), [{"a": 1}])
    assert (
        two.frontier.outcome is not None and two.frontier.outcome.reason == "wait_setting_invalid"
    )
