# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A webhook's body is one item (OpenAgenticFramework#768).

The assistant bench's ``webhook_order_total``: a caller posts one order, ``{"order_id": ...,
"items": [...]}``, and the workflow answers its count and total. The run's input went through the
``startRun`` rule (``{"items": [...]}`` is a list of items), so the order's own ``items`` became
two workflow items, ``order_id`` was dropped, and the step meant to total the order answered
``count 0, total 0``. These run the real ``interpreter_for`` over a run state as ``load_state``
builds it: a triggered delivery, and a test run (no trigger reference) of the same version.

The total is computed by the ``data.code`` source the kernel's recipe gives (run here in-process
by ``CodeBox``, in place of the box's runner), and answered by the real ``output.respond_webhook``
evaluation, so the assertion is on what the caller would read.
"""

from dataclasses import dataclass
from typing import Any

from oaf_kernel.contracts.m09_orchestrator import StepAssignment, StepResult

from oaf_orchestrator.interpreter.expressions import RunScope
from oaf_orchestrator.interpreter.graph import Graph
from oaf_orchestrator.interpreter.store import (
    ITEM_LIST_ENTRIES,
    WorkflowState,
    input_items,
    interpreter_for,
)
from tests.interpreter.support import STARTED_AT, THRESHOLD, FakeBox, RunView, drive, edge, graph
from tests.interpreter.support import node as make_node

ORDER = {"items": [{"price": 2}, {"price": 3}]}
TRIGGER = {
    "kind": "trigger",
    "id": "trg_" + "4" * 32,
    "firing_key": "delivery:k1",
    "node_id": "hook",
}

#: Per item: the whole order is the item, so the step reads its ``items`` field.
TOTAL = (
    "def run(item):\n"
    "    rows = item.get('items', [])\n"
    "    return {'count': len(rows), 'total': sum(r['price'] for r in rows)}\n"
)


@dataclass
class CodeBox(FakeBox):
    """``FakeBox``, except that ``data.code`` runs its source's ``run`` per item."""

    def execute(self, step: StepAssignment) -> StepResult:
        if step.node_kind.slug != "data.code" or step.code is None:
            return super().execute(step)
        self.assignments.append(step)
        scope: dict[str, Any] = {}
        exec(step.code.source, scope)  # noqa: S102 - the test's own planted source
        items = step.items
        assert isinstance(items, list)
        return StepResult(
            status="succeeded",
            outputs={"main": [scope["run"](dict(i)) for i in items]},
            error=None,
            item_errors=[],
            duration_ms=1,
            tokens=None,
        )


def order_total(entry: str = "trigger.webhook") -> Graph:
    return graph(
        [
            make_node("hook", entry),
            make_node("sum", "data.code", source=TOTAL),
            make_node(
                "reply",
                "output.respond_webhook",
                mode="all_items",
                body={"fields": {"count": "items[0].count", "total": "items[0].total"}},
            ),
        ],
        [edge("hook", "sum"), edge("sum", "reply")],
    )


def state(
    run_input: dict[str, Any],
    trigger: dict[str, str] | None,
    *,
    started_by_workflow: bool = False,
) -> WorkflowState:
    return WorkflowState(
        frontier=None,
        definition_id="wf_" + "0" * 32,
        definition_version=1,
        test_snapshot_id=None,
        scope=RunScope(
            id="run_" + "1" * 32, workflow_version=1, started_at=STARTED_AT, trigger=trigger
        ),
        input=run_input,
        summary_only=False,
        threshold_bytes=THRESHOLD,
        started_by_workflow=started_by_workflow,
    )


def start(g: Graph, s: WorkflowState) -> RunView:
    interp = interpreter_for(g, s)
    box = CodeBox()
    drive(interp, box)
    return RunView(interp, box, interp.events)


def test_webhook_delivery_is_one_item_and_totals_five() -> None:
    """The issue's done-when: the body ``{"items": [{"price": 2}, {"price": 3}]}`` is the
    trigger's one output item, exactly as posted, and the order's total is 5."""
    view = start(order_total(), state(ORDER, TRIGGER))
    assert view.status == "succeeded"
    assert view.output("hook") == [ORDER]
    assert view.step_input("sum") == [ORDER]
    assert view.frontier.response == {
        "status": 200,
        "headers": {},
        "body": {"count": 2, "total": 5},
    }


def test_webhook_test_run_is_one_item_too() -> None:
    """The assistant tests a webhook workflow with a test run, which has no trigger reference and
    starts at the version's first trigger node: the same body is still one item. The bench's own
    order, with ``order_id`` beside ``items``, keeps every field."""
    order = {"order_id": "A-17", "items": [{"price": 1.5}, {"price": 4}]}
    view = start(order_total(), state(order, None))
    assert view.output("hook") == [order]
    assert view.frontier.response == {
        "status": 200,
        "headers": {},
        "body": {"count": 2, "total": 5.5},
    }


def test_api_entry_still_splits_an_items_list() -> None:
    """Control: a ``startRun`` of a ``trigger.api`` workflow keeps the oaf-orchestrator#9 rule,
    ``{"items": [...]}`` is a list of items, so the rule is the entry's kind and not the input."""
    view = start(order_total("trigger.api"), state(ORDER, None))
    assert view.output("hook") == ORDER["items"]
    assert view.step_input("sum") == ORDER["items"]


def test_only_caller_list_entries_split() -> None:
    """Which entry kinds read ``items`` as a list: the three whose input is a caller's items
    (``startRun`` and a parent workflow). Every other trigger is one item, whatever it carries."""
    assert ITEM_LIST_ENTRIES == {"trigger.api", "trigger.manual", "trigger.workflow"}
    for kind in ("trigger.webhook", "trigger.schedule", "trigger.watcher", "trigger.email"):
        assert input_items(ORDER, kind) == [ORDER], kind
    for kind in sorted(ITEM_LIST_ENTRIES):
        assert input_items(ORDER, kind) == ORDER["items"], kind
    # An input whose ``items`` is not a list of objects is one item on every entry.
    assert input_items({"items": [1, 2]}, "trigger.api") == [{"items": [1, 2]}]


def test_the_bound_webhook_node_decides_not_the_first_trigger() -> None:
    """A version whose first trigger node is ``trigger.manual`` and whose webhook node comes
    second: a delivery bound to the webhook node is one item, so the kind looked up is the
    entry's, not the first trigger's. Control: a ``startRun`` of the same version starts at the
    manual node and splits."""
    g = graph(
        [
            make_node("manual", "trigger.manual"),
            make_node("on_manual", "data.set", fields={"via": "'manual'"}),
            make_node("hook", "trigger.webhook"),
            make_node("on_hook", "data.set", fields={"via": "'hook'"}),
        ],
        [edge("manual", "on_manual"), edge("hook", "on_hook")],
    )
    hooked = start(g, state(ORDER, TRIGGER))
    assert hooked.output("hook") == [ORDER]
    assert hooked.output("on_hook") == [{**ORDER, "via": "hook"}]
    manual = start(g, state(ORDER, None))
    assert manual.output("manual") == ORDER["items"]


def test_a_child_run_splits_its_parents_items_at_any_entry() -> None:
    """A run another workflow started always has the parent's ``{"items": [...]}`` as input. A
    called version with no ``trigger.workflow`` node starts at its first trigger, here a webhook,
    and still receives the parent's items one by one."""
    view = start(order_total(), state(ORDER, None, started_by_workflow=True))
    assert view.output("hook") == ORDER["items"]
