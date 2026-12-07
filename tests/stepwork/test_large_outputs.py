# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Lists over the item-reference threshold (oaf-orchestrator#11; M09 section 9, P4S-17, P4S-18).

The real interpreter with a small threshold. A port the box stored through M18 travels as its
``ItemsRef`` and is never read back: into a box step that can take it unread, and into the run's
output. Anything that would have to read it is ``expression.limit_exceeded``
(``items_by_reference``), and a list M9 itself would carry over the threshold is
``step.output_too_large``. The done-when is checked on every frontier, event and assignment here:
nothing holds a list over the threshold.
"""

import json
from typing import Any

import pytest
from oaf_kernel.contracts.m09_orchestrator import ItemsRef, StepResult, port_inline_bytes

from oaf_orchestrator.interpreter.interpreter import InlineOverThreshold, Interpreter
from tests.interpreter.support import LIBRARY, edge, graph, node, run_scope

THRESHOLD = 400  # bytes: a few small items fit, a long list does not
REF = ItemsRef(file_id="file_" + "a" * 32, count=50_000, size_bytes=30_000_000)
SMALL = [{"n": 1}, {"n": 2}]
BIG = [{"n": i, "pad": "x" * 20} for i in range(40)]  # over THRESHOLD as compact JSON


def _start(g, items=SMALL) -> Interpreter:  # type: ignore[no-untyped-def]
    return Interpreter.start(
        g, run_scope(), LIBRARY, items, item_reference_threshold_bytes=THRESHOLD
    )


def _by_ref() -> StepResult:
    return StepResult(
        status="succeeded", outputs={"main": REF}, error=None, duration_ms=1, tokens=None
    )


def _no_list_over_threshold(interp: Interpreter) -> None:
    """The done-when: no list in the frontier or in any event payload is over the threshold."""

    def walk(value: Any) -> None:
        if isinstance(value, list):
            assert port_inline_bytes(value) <= THRESHOLD, "a list over the threshold is kept"
            for v in value:
                walk(v)
        elif isinstance(value, dict):
            for v in value.values():
                walk(v)

    walk(interp.frontier.model_dump(mode="json"))
    for _, payload in interp.events:
        walk(payload)


def _producer_then(consumer: dict[str, Any], *, mapping: dict[str, str] | None = None):  # type: ignore[no-untyped-def]
    port = "in_1" if consumer["kind"]["slug"] == "logic.merge" else "main"
    return graph(
        [node("manual", "trigger.manual"), node("produce", "data.code", source="x"), consumer],
        [
            edge("manual", "produce"),
            edge("produce", consumer["id"], "main", port, **(mapping or {})),
        ],
    )


def test_output_over_threshold_stored_as_file_and_passed_by_reference() -> None:
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("produce", "data.code", source="def run(items): ...", mode="all_items"),
            node("consume", "data.code", source="def run(items): ...", mode="all_items"),
        ],
        [edge("manual", "produce"), edge("produce", "consume")],
    )
    interp = _start(g)
    first = interp.next_box_step(1)
    assert first is not None and first.node_id == "produce"
    interp.report(first.step_id, 1, _by_ref())
    # Held as the reference: on the edge, in the node's refs, in the event -- never read back.
    (succeeded,) = [
        p for t, p in interp.events if t == "run.step.succeeded" and p["node_id"] == "produce"
    ]
    assert succeeded["output"] == [] and succeeded["output_refs"] == {"main": REF.model_dump()}
    assert interp.frontier.output_refs["produce"] == {"main": REF}

    second = interp.next_box_step(1)
    assert second is not None and second.node_id == "consume"
    assert second.items == REF  # the box is given the reference, unread
    assert isinstance(second.resolved_settings, dict)
    (started,) = [
        p for t, p in interp.events if t == "run.step.started" and p["node_id"] == "consume"
    ]
    assert started["input"] == [] and started["input_ref"] == REF.model_dump()

    interp.report(second.step_id, 1, _by_ref())
    outcome = interp.frontier.outcome
    assert outcome is not None and outcome.status == "succeeded"
    assert outcome.output == {"items": [], "items_refs": [REF.model_dump()]}
    _no_list_over_threshold(interp)
    # The frontier as stored: a reference, no list over the threshold (P4S-17).
    assert REF.file_id in json.dumps(interp.frontier.model_dump(mode="json"))


def test_inline_output_over_threshold_refused() -> None:
    interp = _start(_producer_then(node("end", "logic.merge", inputs=1)))
    step = interp.next_box_step(1)
    assert step is not None
    before = interp.frontier.model_dump(mode="json")
    inline = StepResult(
        status="succeeded", outputs={"main": BIG}, error=None, duration_ms=1, tokens=None
    )
    with pytest.raises(InlineOverThreshold) as refused:
        interp.report(step.step_id, 1, inline)
    assert refused.value.port == "main"
    # Nothing advanced: the step is still the one assigned, and may be reported by reference.
    assert interp.frontier.model_dump(mode="json") == before
    interp.report(step.step_id, 1, _by_ref())


def test_items_expression_on_reference_list_is_limit_exceeded() -> None:
    consumer = node("count", "data.set", mode="all_items", fields={"total": "items.size()"})
    interp = _start(_producer_then(consumer))
    step = interp.next_box_step(1)
    assert step is not None
    interp.report(step.step_id, 1, _by_ref())
    assert interp.next_box_step(1) is None  # the consumer never reaches the box
    outcome = interp.frontier.outcome
    assert outcome is not None and outcome.status == "failed"
    assert outcome.reason == "expression.limit_exceeded"
    assert outcome.failed_node == "count"
    assert outcome.error == {"code": "expression.limit_exceeded", "message": "items_by_reference"}
    _no_list_over_threshold(interp)


@pytest.mark.parametrize(
    ("consumer", "mapping"),
    [
        (node("check", "logic.if", condition="item.n > 1", on_error="continue"), None),
        (node("code", "data.code", source="x", on_error="continue"), {"m": "item.n"}),
        (node("set", "data.set", fields={"m": "item.n"}, on_error="continue"), None),
        (node("merge", "logic.merge", inputs=1, on_error="continue"), None),
    ],
    ids=["platform_node", "mapped_edge", "per_item_setting", "platform_node_no_expression"],
)
def test_a_node_that_must_read_a_reference_list_gets_one_error_by_its_on_error(
    consumer: dict[str, Any], mapping: dict[str, str] | None
) -> None:
    interp = _start(_producer_then(consumer, mapping=mapping))
    step = interp.next_box_step(1)
    assert step is not None
    interp.report(step.step_id, 1, _by_ref())
    assert interp.next_box_step(1) is None
    out = interp.frontier.outputs[consumer["id"]]
    assert out == [
        {
            "error": {
                "code": "expression.limit_exceeded",
                "message": "items_by_reference",
                "node_id": consumer["id"],
                "item_index": None,
            }
        }
    ]
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "succeeded"


def test_a_list_m9_would_carry_over_the_threshold_fails_the_step() -> None:
    g = graph(
        [node("manual", "trigger.manual"), node("end", "logic.merge", inputs=1)],
        [edge("manual", "end", "main", "in_1")],
    )
    interp = _start(g, BIG)
    outcome = interp.frontier.outcome
    assert outcome is not None and outcome.status == "failed"
    assert (outcome.reason, outcome.failed_node) == ("step.output_too_large", "manual")
    _no_list_over_threshold(interp)
    # Under the threshold the same graph succeeds: the threshold, not the graph, decides.
    assert _start(g, SMALL).frontier.outcome.status == "succeeded"  # type: ignore[union-attr]


def test_a_summary_only_run_keeps_no_reference_in_its_events() -> None:
    from oaf_kernel.contracts.m09_orchestrator import RunEventIn

    from oaf_orchestrator.runs.service import without_data

    succeeded = RunEventIn(
        type="run.step.succeeded",
        payload={"step_id": "s", "node_id": "n", "output": [], "output_refs": {"main": {}}},
    )
    started = RunEventIn(
        type="run.step.started", payload={"step_id": "s", "input": [], "input_ref": {}}
    )
    assert without_data(succeeded).payload == {"step_id": "s", "node_id": "n"}
    assert without_data(started).payload == {"step_id": "s"}


def test_the_threshold_is_measured_over_every_port_together() -> None:
    """Each port under the threshold, both together over it: the node's emitted list (what the
    frontier, the event and the step row hold) is the one measured."""
    interp = _start(_producer_then(node("end", "logic.merge", inputs=1)))
    step = interp.next_box_step(1)
    assert step is not None
    half, rest = BIG[:9], BIG[9:18]  # about 300 bytes each, 600 together
    assert port_inline_bytes(half) <= THRESHOLD and port_inline_bytes(rest) <= THRESHOLD
    two_ports = StepResult(
        status="succeeded",
        outputs={"main": half, "other": rest},
        error=None,
        duration_ms=1,
        tokens=None,
    )
    interp.report(step.step_id, 1, two_ports)
    outcome = interp.frontier.outcome
    assert outcome is not None and outcome.status == "failed"
    assert (outcome.reason, outcome.failed_node) == ("step.output_too_large", "produce")
    _no_list_over_threshold(interp)


def test_a_loop_fails_at_the_iteration_that_takes_its_results_over_the_threshold() -> None:
    """Checked as results accumulate: the frame is never stored over the threshold, and the
    loop fails at that iteration rather than after its last."""
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("each", "logic.loop"),
            node("pass", "logic.merge", inputs=1),
        ],
        [
            edge("manual", "each"),
            edge("each", "pass", "body", "in_1"),
            edge("pass", "each", to_port="loop_back", pad="'" + "y" * 60 + "'"),
        ],
    )
    items = [{"n": i} for i in range(20)]
    interp = _start(g, items)
    outcome = interp.frontier.outcome
    assert outcome is not None and outcome.status == "failed"
    assert outcome.reason == "step.output_too_large"
    iterations = [p for t, p in interp.events if t == "run.step.started" and p["node_id"] == "pass"]
    assert 1 < len(iterations) < len(items)  # failed at the crossing, not at the end
    assert interp.frontier.loop_stack == []
    _no_list_over_threshold(interp)


def test_items_spelled_in_a_string_or_selected_as_a_field_is_not_a_read() -> None:
    """The reads are found from the parsed expression's identifiers: a literal ``'items'`` and a
    field ``vars.items`` need no items, so the box takes the stored list unread."""
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("produce", "data.code", source="x"),
            node(
                "label",
                "data.set",
                mode="all_items",
                fields={"word": "'items and item'", "count": "vars.items"},
            ),
        ],
        [edge("manual", "produce"), edge("produce", "label")],
        items=3,
    )
    interp = _start(g)
    step = interp.next_box_step(1)
    assert step is not None
    interp.report(step.step_id, 1, _by_ref())
    label = interp.next_box_step(1)
    assert label is not None and label.node_id == "label" and label.items == REF
    assert label.resolved_settings == {"fields": {"word": "items and item", "count": 3}}
