# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Retries and on-error choices of box steps (oaf-orchestrator#11; M09 section 9, P4S-4, P4S-25).

The real interpreter, with the box played by each test: a failed attempt goes back to the box as a
new attempt of the same step after the node's back-off, parked as a timer (no box while it waits),
and ``on_error`` is applied only to the last attempt's failed items.
"""

from typing import Any

from oaf_kernel.contracts.m08_workflows import RetryPolicy
from oaf_kernel.contracts.m09_orchestrator import StepError, StepResult

from oaf_orchestrator.interpreter.errors import retry_delay_s, should_retry
from oaf_orchestrator.interpreter.frontier import Effect
from oaf_orchestrator.interpreter.interpreter import Interpreter
from tests.interpreter.support import LIBRARY, THRESHOLD, edge, graph, node, run_scope

ITEMS = [{"n": 1}, {"n": 2}, {"n": 3}]


def _graph(on_error: str = "stop", **retry: Any):  # type: ignore[no-untyped-def]
    nodes = [
        node("manual", "trigger.manual"),
        node(
            "fetch",
            "data.code",
            source="def run(item): return item",
            on_error=on_error,
            retry=retry or None,
        ),
        node("after", "logic.merge", inputs=1),
    ]
    edges = [edge("manual", "fetch"), edge("fetch", "after", "main", "in_1")]
    if on_error == "error_edge":
        nodes.append(node("handler", "logic.merge", inputs=1))
        edges.append(edge("fetch", "handler", "error", "in_1"))
    return graph(nodes, edges)


def _start(g) -> Interpreter:  # type: ignore[no-untyped-def]
    return Interpreter.start(
        g, run_scope(), LIBRARY, ITEMS, item_reference_threshold_bytes=THRESHOLD
    )


def _failed_items(ok: list[dict[str, Any]], bad: list[int]) -> StepResult:
    return StepResult(
        status="failed",
        outputs={"main": ok},
        error=None,
        item_errors=[
            StepError(code="step.tool_error", message="planted", item_index=i) for i in bad
        ],
        duration_ms=1,
        tokens=None,
    )


def _whole_step_error() -> StepResult:
    return StepResult(
        status="failed",
        outputs={},
        error=StepError(code="step.timeout", message="planted", item_index=None),
        duration_ms=1,
        tokens=None,
    )


def _timers(interp: Interpreter) -> list[Effect]:
    return [e for e in interp.take_effects() if e.kind == "timer"]


def _wake(interp: Interpreter, effect: Effect) -> None:
    """What the store does with a timer effect, then A15 and the next pass: woken once."""
    assert interp.wait_due(effect.key)


def test_retry_count_and_backoff_follow_policy() -> None:
    interp = _start(_graph(count=3, backoff="exponential", delay_s=5, max_delay_s=12))
    delays: list[int | None] = []
    seen: list[tuple[str, int]] = []
    for _ in range(4):
        step = interp.next_box_step(1)
        assert step is not None and step.node_id == "fetch"
        seen.append((step.step_id, step.attempt))
        interp.report(step.step_id, 1, _whole_step_error())
        if interp.frontier.outcome is not None:
            break
        # Waiting for the back-off: nothing for the box, the step parked as a retry timer.
        assert interp.next_box_step(1) is None
        (parked,) = interp.frontier.parked
        assert parked.kind == "timer" and parked.retry
        (timer,) = _timers(interp)
        delays.append(timer.for_s)
        _wake(interp, timer)
    # count=3: four attempts of the same step, then on_error (stop) names it.
    assert [a for _, a in seen] == [1, 2, 3, 4]
    assert len({s for s, _ in seen}) == 1
    # Exponential from delay_s, capped at max_delay_s: 5, 10, then 20 capped to 12.
    assert delays == [5, 10, 12]
    outcome = interp.frontier.outcome
    assert outcome is not None and outcome.status == "failed"
    assert outcome.failed_step == seen[0][0] and outcome.reason == "step.timeout"
    failed = [p for t, p in interp.events if t == "run.step.failed"]
    assert [p["will_retry"] for p in failed] == [True, True, True, False]
    assert [p["attempt"] for p in failed] == [1, 2, 3, 4]


def test_fixed_backoff_and_no_retry_by_default() -> None:
    fixed = RetryPolicy(count=2, backoff="fixed", delay_s=7, max_delay_s=3600)
    assert [retry_delay_s(fixed, used) for used in range(2)] == [7, 7]
    assert [should_retry(fixed, used) for used in range(3)] == [True, True, False]
    # The default (P4S-4, Gaps G12): count 0, so a failure is final at once.
    assert not should_retry(RetryPolicy(), 0)
    interp = _start(_graph())
    step = interp.next_box_step(1)
    assert step is not None
    interp.report(step.step_id, 1, _whole_step_error())
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "failed"
    assert interp.frontier.parked == [] and _timers(interp) == []


def test_a_new_claim_is_a_new_attempt_but_not_a_retry() -> None:
    interp = _start(_graph(count=1, backoff="fixed", delay_s=1))
    lost = interp.next_box_step(1)
    assert lost is not None
    taken_over = interp.next_box_step(2)  # the box was lost; a new claim gets the step again
    assert taken_over is not None and taken_over.attempt == 2
    interp.report(taken_over.step_id, 2, _whole_step_error())
    # The one retry is still there: the lost box did not use it.
    (timer,) = _timers(interp)
    _wake(interp, timer)
    again = interp.next_box_step(2)
    assert again is not None and (again.step_id, again.attempt) == (lost.step_id, 3)


def test_a_retry_reruns_every_item_and_the_last_attempt_counts() -> None:
    interp = _start(_graph(on_error="continue", count=1, backoff="fixed", delay_s=1))
    first = interp.next_box_step(1)
    assert first is not None
    interp.report(first.step_id, 1, _failed_items([{"n": 1}, {"n": 3}], [1]))
    assert "fetch" not in interp.frontier.outputs  # the first attempt's successes are not kept
    (timer,) = _timers(interp)
    _wake(interp, timer)
    second = interp.next_box_step(1)
    assert second is not None and second.items == ITEMS  # all of them again
    interp.report(second.step_id, 1, _failed_items([{"n": 2}, {"n": 3}], [0]))
    out = interp.frontier.outputs["fetch"]
    assert out[:2] == [{"n": 2}, {"n": 3}]
    assert out[2]["error"]["item_index"] == 0


def test_on_error_continue_emits_error_item() -> None:
    interp = _start(_graph(on_error="continue"))
    step = interp.next_box_step(1)
    assert step is not None
    interp.report(step.step_id, 1, _failed_items([{"n": 1}, {"n": 3}], [1]))
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "succeeded"
    # The successes kept on the normal output, then one error item for the failed one.
    assert interp.frontier.outputs["after"] == [
        {"n": 1},
        {"n": 3},
        {
            "error": {
                "code": "step.tool_error",
                "message": "The tool returned an error.",
                "node_id": "fetch",
                "item_index": 1,
            }
        },
    ]


def test_on_error_edge_routes_to_error_port() -> None:
    interp = _start(_graph(on_error="error_edge"))
    step = interp.next_box_step(1)
    assert step is not None
    interp.report(step.step_id, 1, _failed_items([{"n": 1}, {"n": 3}], [1]))
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "succeeded"
    assert interp.frontier.outputs["after"] == [{"n": 1}, {"n": 3}]
    (err,) = interp.frontier.outputs["handler"]
    assert err["error"]["node_id"] == "fetch" and err["error"]["item_index"] == 1


def test_on_error_stop_fails_run_naming_step() -> None:
    interp = _start(_graph(on_error="stop"))
    step = interp.next_box_step(1)
    assert step is not None
    interp.report(step.step_id, 1, _failed_items([{"n": 1}, {"n": 3}], [1]))
    outcome = interp.frontier.outcome
    assert outcome is not None and outcome.status == "failed"
    assert (outcome.failed_step, outcome.failed_node) == (step.step_id, "fetch")
    assert outcome.reason == "step.tool_error"
    assert "after" not in interp.frontier.states


def test_a_limit_hit_is_never_retried() -> None:
    interp = _start(_graph(count=5, backoff="fixed", delay_s=1))
    step = interp.next_box_step(1)
    assert step is not None
    hit = StepResult(status="limit_hit", outputs={}, error=None, duration_ms=1, tokens=None)
    interp.report(step.step_id, 1, hit)
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "timed_out"
    assert _timers(interp) == []
