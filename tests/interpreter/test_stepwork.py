# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The step-work loop over the frontier: one box step per claim, repeat-safe, fenced, resumable."""

import pytest
from oaf_kernel.contracts.m09_orchestrator import StepResult

from oaf_orchestrator.interpreter.frontier import Frontier
from oaf_orchestrator.interpreter.interpreter import Interpreter, StaleStep, advance
from tests.interpreter.support import (
    LIBRARY,
    THRESHOLD,
    FakeBox,
    drive,
    edge,
    graph,
    node,
    run_scope,
)


def _chain():  # type: ignore[no-untyped-def]
    return graph(
        [
            node("manual", "trigger.manual"),
            node("check", "logic.if", condition="item.n > 1"),
            node("big", "data.set", fields={"size": "'big'"}),
            node("small", "data.set", fields={"size": "'small'"}),
            node("merge", "logic.merge", inputs=2),
            node("sort", "data.sort", key="item.n"),
        ],
        [
            edge("manual", "check"),
            edge("check", "big", "true"),
            edge("check", "small", "false"),
            edge("big", "merge", to_port="in_1"),
            edge("small", "merge", to_port="in_2"),
            edge("merge", "sort"),
        ],
    )


ITEMS = [{"n": 3}, {"n": 1}, {"n": 2}]


def _start() -> Interpreter:
    return Interpreter.start(
        _chain(), run_scope(), LIBRARY, ITEMS, item_reference_threshold_bytes=THRESHOLD
    )


def _ok(items: list[dict[str, object]]) -> StepResult:
    return StepResult(
        status="succeeded", outputs={"main": items}, error=None, duration_ms=1, tokens=None
    )


def test_a_repeat_answers_the_same_step_and_a_new_claim_retries_it() -> None:
    interp = _start()
    first = interp.next_box_step(1)
    assert first is not None
    assert interp.next_box_step(1) == first
    retried = interp.next_box_step(2)
    assert retried is not None and (retried.step_id, retried.attempt) == (first.step_id, 2)


def test_only_the_step_assigned_to_this_claim_is_accepted() -> None:
    interp = _start()
    step = interp.next_box_step(1)
    assert step is not None
    with pytest.raises(StaleStep):  # the wrong claim
        interp.report(step.step_id, 2, _ok([]))
    with pytest.raises(StaleStep):  # a step never assigned
        interp.report("stp_" + "f" * 32, 1, _ok([]))
    interp.report(step.step_id, 1, _ok(list(step.items)))  # type: ignore[arg-type]
    with pytest.raises(StaleStep):  # advanced once; a second report is refused
        interp.report(step.step_id, 1, _ok([]))


def test_a_resumed_frontier_finishes_exactly_as_an_uninterrupted_run() -> None:
    whole = _start()
    drive(whole, FakeBox())

    part = _start()
    box = FakeBox()
    step = part.next_box_step(1)
    assert step is not None
    stored = part.frontier.model_dump_json()  # what the engine would write to program_counter
    resumed = Interpreter(
        _chain(),
        run_scope(),
        LIBRARY,
        Frontier.model_validate_json(stored),
        item_reference_threshold_bytes=THRESHOLD,
    )
    drive(resumed, box, fencing=1)

    assert resumed.frontier.outcome == whole.frontier.outcome
    # The same steps, by the same ids: ids come from the run and the activation count, not chance.
    whole_ids = [p["step_id"] for _, p in whole.events if "step_id" in p]
    resumed_ids = [p["step_id"] for _, p in resumed.events if "step_id" in p]
    assert resumed_ids and resumed_ids == whole_ids[-len(resumed_ids) :]
    assert resumed.frontier.outputs == whole.frontier.outputs
    assert resumed.frontier.outcome is not None
    assert [i["n"] for i in resumed.frontier.outcome.output["items"]] == [1, 2, 3]  # type: ignore[index]


def test_advance_is_pure_over_the_frontier() -> None:
    interp = _start()
    step = interp.next_box_step(1)
    assert step is not None
    before = interp.frontier.model_dump()
    after, events = advance(
        _chain(),
        run_scope(),
        LIBRARY,
        interp.frontier,
        step.step_id,
        1,
        _ok(list(step.items)),  # type: ignore[arg-type]
        item_reference_threshold_bytes=THRESHOLD,
    )
    assert interp.frontier.model_dump() == before  # the input is untouched
    assert after.assigned is None and after != interp.frontier
    assert "run.step.succeeded" in {t for t, _ in events}


def test_limit_hit_ends_the_run_timed_out() -> None:
    interp = _start()
    step = interp.next_box_step(1)
    assert step is not None
    interp.report(
        step.step_id,
        1,
        StepResult(status="limit_hit", outputs={}, error=None, duration_ms=1, tokens=None),
    )
    assert interp.frontier.outcome is not None
    assert interp.frontier.outcome.status == "timed_out"
    assert interp.next_box_step(1) is None


def test_a_retry_with_the_same_key_gets_the_same_assignment_even_after_its_report() -> None:
    interp = _start()
    first = interp.next_box_step(1, "k1")
    assert first is not None
    interp.report(first.step_id, 1, _ok(list(first.items)))  # type: ignore[arg-type]
    # The answer to k1 was lost and the box asks again with k1: the same assignment, never the
    # step that came next.
    again = interp.next_box_step(1, "k1")
    assert again == first
    following = interp.next_box_step(1, "k2")
    assert following is not None and following.step_id != first.step_id
    # A key remembered at an earlier generation is not this claim's answer.
    assert interp.next_box_step(2, "k1") != first


def test_the_frontier_remembers_a_bounded_number_of_keys() -> None:
    from oaf_orchestrator.interpreter.frontier import ISSUED_KEYS

    interp = _start()
    for n in range(ISSUED_KEYS + 5):
        interp.next_box_step(1, f"k{n}")
    assert len(interp.frontier.issued) == ISSUED_KEYS
    assert "k0" not in interp.frontier.issued
