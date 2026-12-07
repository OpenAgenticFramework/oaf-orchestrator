# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``output.respond_webhook`` (oaf-orchestrator#13; M09 section 9 *Respond to webhook*, P4S-26).

The interpreter half: the first respond node reached writes ``Frontier.response`` (status, the
allow-listed headers, the body its mapping resolves), a later one is skipped ``already_responded``,
and the run carries on after responding. The database half -- ``await_trigger_response`` answering
it, the last node's output when there is none, and the 202 while the run waits for a person -- is
``tests/db/test_respond_webhook.py``.
"""

from typing import Any

from oaf_kernel.contracts.m09_orchestrator import TriggerResponse

from tests.interpreter.support import edge, graph, node, run


def respond(node_id: str = "r", **settings: Any) -> dict[str, Any]:
    return node(node_id, "output.respond_webhook", mode="all_items", **settings)


def test_first_respond_node_reached_answers() -> None:
    """``if`` sends one item each way, so both responders run: the one reached first (the
    ``true`` branch, dispatched first) answers; the other is a skip that answers nothing."""
    g = graph(
        [
            node("hook", "trigger.webhook"),
            node("check", "logic.if", condition="item.n == 1"),
            respond(
                "yes", status=201, body={"fields": {"branch": "'yes'", "count": "size(items)"}}
            ),
            respond("no", status=409, body="{'branch': 'no'}"),
        ],
        [
            edge("hook", "check"),
            edge("check", "yes", "true"),
            edge("check", "no", "false"),
        ],
    )
    view = run(g, [{"n": 1}, {"n": 2}])
    assert view.status == "succeeded"
    assert view.frontier.response == {
        "status": 201,
        "headers": {},
        "body": {"branch": "yes", "count": 1},
    }
    assert view.skipped() == {"no": "already_responded"}
    assert view.states == {"hook": "done", "check": "done", "yes": "done", "no": "skipped"}
    # The skip is its own step record: no ``started`` for it, so no running row is left behind.
    started = {p["node_id"] for t, p in view.events if t == "run.step.started"}
    assert "no" not in started and "yes" in started


def test_one_cel_expression_is_the_whole_body() -> None:
    g = graph(
        [node("hook", "trigger.webhook"), respond(body="{'total': items.map(i, i.n).size()}")],
        [edge("hook", "r")],
    )
    view = run(g, [{"n": 1}, {"n": 2}, {"n": 3}])
    assert view.frontier.response == {"status": 200, "headers": {}, "body": {"total": 3}}


def test_the_response_drops_every_header_outside_the_allow_list() -> None:
    """The issue's done-when: a ``Set-Cookie`` in the node's mapping never reaches the reply;
    ``Content-Type`` and ``Cache-Control`` do, lower-cased, and the reply is still sent."""
    g = graph(
        [
            node("hook", "trigger.webhook"),
            respond(
                headers={
                    "Content-Type": "application/json",
                    "Cache-Control": "no-store",
                    "Set-Cookie": "session=stolen; Path=/",
                    "X-Forwarded-For": "10.0.0.1",
                },
                body={"fields": {"ok": "true"}},
            ),
        ],
        [edge("hook", "r")],
    )
    view = run(g, [{"n": 1}])
    assert view.status == "succeeded"
    stored = view.frontier.response
    assert stored is not None
    assert stored["headers"] == {"content-type": "application/json", "cache-control": "no-store"}
    assert "set-cookie" not in {k.lower() for k in stored["headers"]}
    # What the frontier holds is a reply as it stands, without another validation pass.
    assert TriggerResponse.model_construct(**stored).headers == stored["headers"]


def test_run_continues_after_responding() -> None:
    """The responder passes its items on ``main``: the box steps after it run, and the run's own
    output is the last node's, not the reply."""
    g = graph(
        [
            node("hook", "trigger.webhook"),
            respond(status=202, body={"fields": {"accepted": "true"}}),
            node("after", "data.set", fields={"done": "true"}),
        ],
        [edge("hook", "r"), edge("r", "after")],
    )
    view = run(g, [{"n": 1}])
    assert view.frontier.response == {"status": 202, "headers": {}, "body": {"accepted": True}}
    assert [a.node_id for a in view.box.assignments] == ["after"]
    assert view.status == "succeeded"
    assert view.frontier.outcome is not None
    assert view.frontier.outcome.output == {"items": [{"n": 1, "done": True}]}


def test_a_no_op_responder_does_not_cut_its_branch() -> None:
    """Inside a loop, iteration two reaches the responder again: skipped, and the step after it
    still runs for that iteration."""
    g = graph(
        [
            node("hook", "trigger.webhook"),
            node("each", "logic.loop"),
            respond(body="{'first': true}"),
            node("after", "data.set", fields={"seen": "true"}),
        ],
        [
            edge("hook", "each"),
            edge("each", "r", "body"),
            edge("r", "after"),
            edge("after", "each", "main", "loop_back"),
        ],
    )
    view = run(g, [{"n": 1}, {"n": 2}])
    assert view.status == "succeeded"
    assert view.frontier.response == {"status": 200, "headers": {}, "body": {"first": True}}
    skips = [p for t, p in view.events if t == "run.step.skipped"]
    assert [(p["node_id"], p["reason"]) for p in skips] == [("r", "already_responded")]
    assert [a.node_id for a in view.box.assignments] == ["after", "after"]
    assert view.output("each") == [{"n": 1, "seen": True}, {"n": 2, "seen": True}]


def test_a_body_that_fails_answers_nothing_and_follows_on_error() -> None:
    g = graph(
        [node("hook", "trigger.webhook"), respond(body={"fields": {"x": "item.missing"}})],
        [edge("hook", "r")],
    )
    view = run(g, [{"n": 1}])
    assert view.status == "failed"
    assert view.frontier.response is None


def test_a_status_no_reply_can_carry_fails_the_step() -> None:
    g = graph([node("hook", "trigger.webhook"), respond(status=700)], [edge("hook", "r")])
    view = run(g, [{"n": 1}])
    assert view.status == "failed"
    assert view.frontier.outcome is not None
    assert view.frontier.outcome.reason == "respond_invalid"
    assert view.frontier.response is None


def test_without_a_respond_node_nothing_is_written_to_the_frontier() -> None:
    g = graph([node("hook", "trigger.webhook"), node("d", "data.set")], [edge("hook", "d")])
    view = run(g, [{"n": 1}])
    assert view.status == "succeeded" and view.frontier.response is None
