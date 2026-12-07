# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Where a workflow run starts (M09 section 9 *Entry node*; oaf-orchestrator#104).

These run the real ``interpreter_for`` and interpreter over a run state as ``load_state`` builds
it. A triggered start's trigger reference carries ``node_id``, which ``start_triggered_run`` took
from M11's binding (``tests/db/test_triggered.py`` holds that half); here the question is only
which node the run then starts at, and that no other branch runs.
"""

from typing import Any

from oaf_orchestrator.interpreter.expressions import RunScope
from oaf_orchestrator.interpreter.graph import Graph
from oaf_orchestrator.interpreter.store import WorkflowState, interpreter_for
from tests.interpreter.support import (
    STARTED_AT,
    THRESHOLD,
    FakeBox,
    RunView,
    drive,
    edge,
    graph,
    node,
)

TRIGGER_ID = "trg_" + "4" * 32


def two_triggers() -> Graph:
    """A schedule trigger node, then a webhook trigger node, each on its own branch: the shape the
    issue names, where the first trigger node in graph order is not the one that fires."""
    return graph(
        [
            node("schedule", "trigger.schedule"),
            node("on_schedule", "data.set", fields={"branch": "'schedule'"}),
            node("webhook", "trigger.webhook"),
            node("on_webhook", "data.set", fields={"branch": "'webhook'"}),
        ],
        [edge("schedule", "on_schedule"), edge("webhook", "on_webhook")],
    )


def triggered(node_id: str | None) -> dict[str, str]:
    reference = {"kind": "trigger", "id": TRIGGER_ID, "firing_key": "delivery:k1"}
    if node_id is not None:
        reference["node_id"] = node_id
    return reference


def state(
    *, trigger: dict[str, str] | None = None, started_by_workflow: bool = False
) -> WorkflowState:
    return WorkflowState(
        frontier=None,
        definition_id="wf_" + "0" * 32,
        definition_version=1,
        test_snapshot_id=None,
        scope=RunScope(
            id="run_" + "1" * 32, workflow_version=1, started_at=STARTED_AT, trigger=trigger
        ),
        input={"body": "outside"},
        summary_only=False,
        threshold_bytes=THRESHOLD,
        started_by_workflow=started_by_workflow,
    )


def start(g: Graph, s: WorkflowState) -> RunView:
    interp = interpreter_for(g, s)
    box = FakeBox()
    drive(interp, box)
    return RunView(interp, box, interp.events)


def ran(view: RunView) -> list[str]:
    """The box steps the run executed, in order."""
    return [a.node_id for a in view.box.assignments]


def test_triggered_start_begins_at_the_bound_source_node() -> None:
    """A webhook firing of a workflow whose first trigger node is a schedule runs the webhook's
    branch, with the firing's input, and the schedule's branch runs nothing."""
    view = start(two_triggers(), state(trigger=triggered("webhook")))
    assert view.status == "succeeded"
    assert ran(view) == ["on_webhook"]
    assert view.output("on_webhook") == [{"body": "outside", "branch": "webhook"}]
    assert "on_schedule" not in view.frontier.outputs
    # Control: the schedule's own firing runs the schedule's branch, so the node decides.
    other = start(two_triggers(), state(trigger=triggered("schedule")))
    assert ran(other) == ["on_schedule"]


def test_triggered_start_resolves_only_the_other_trigger_nodes_as_not_run() -> None:
    """Every other trigger node is resolved as not run, so its branch is skipped and nothing waits
    on it; the started node is the only trigger activated."""
    g = graph(
        [
            node("schedule", "trigger.schedule"),
            node("on_schedule", "data.set", fields={"branch": "'schedule'"}),
            node("manual", "trigger.manual"),
            node("on_manual", "data.set", fields={"branch": "'manual'"}),
            node("webhook", "trigger.webhook"),
            node("on_webhook", "data.set", fields={"branch": "'webhook'"}),
        ],
        [
            edge("schedule", "on_schedule"),
            edge("manual", "on_manual"),
            edge("webhook", "on_webhook"),
        ],
    )
    view = start(g, state(trigger=triggered("webhook")))
    assert view.status == "succeeded"
    assert ran(view) == ["on_webhook"]
    assert view.skipped() == {"on_schedule": "upstream_skipped", "on_manual": "upstream_skipped"}
    activated = {p["node_id"] for t, p in view.events if t == "run.step.started"}
    assert not activated & {"schedule", "manual", "on_schedule", "on_manual"}, activated


def test_triggered_start_source_node_missing_from_version_fails_the_run() -> None:
    """A node id the frozen version lacks, or one that is not a trigger node, fails the run with
    ``no_entry_trigger``; it never falls back to the first trigger node."""
    for missing in ("gone", "on_webhook"):
        view = start(two_triggers(), state(trigger=triggered(missing)))
        outcome = view.frontier.outcome
        assert outcome is not None
        assert (outcome.status, outcome.reason) == ("failed", "no_entry_trigger"), missing
        assert ran(view) == [], missing


def test_triggered_start_without_source_node_starts_at_first_trigger_node() -> None:
    """A trigger that names no node (a workflow trigger made by ``createTrigger``) keeps the
    version's first trigger node, as before."""
    view = start(two_triggers(), state(trigger=triggered(None)))
    assert ran(view) == ["on_schedule"]


def _api_graph(*kinds: str) -> Graph:
    nodes: list[dict[str, Any]] = []
    edges: list[dict[str, Any]] = []
    for n, slug in enumerate(kinds):
        nodes += [
            node(f"t{n}", slug),
            node(f"after_t{n}", "data.set", fields={"from": f"'{slug}'"}),
        ]
        edges.append(edge(f"t{n}", f"after_t{n}"))
    return graph(nodes, edges)


def test_start_run_workflow_begins_at_its_api_trigger_node() -> None:
    """A ``startRun`` (no trigger reference) starts at the version's ``trigger.api`` node, else its
    ``trigger.manual`` node, else its first trigger node."""
    api = start(_api_graph("trigger.schedule", "trigger.manual", "trigger.api"), state())
    assert ran(api) == ["after_t2"]
    manual = start(_api_graph("trigger.schedule", "trigger.manual"), state())
    assert ran(manual) == ["after_t1"]
    first = start(_api_graph("trigger.schedule", "trigger.webhook"), state())
    assert ran(first) == ["after_t0"]


def test_child_run_begins_at_its_workflow_trigger_node() -> None:
    """A run another workflow started begins at its ``trigger.workflow`` node, even where the
    version also has a ``trigger.api`` node an API start would take."""
    g = _api_graph("trigger.api", "trigger.workflow")
    assert ran(start(g, state(started_by_workflow=True))) == ["after_t1"]
    # Control: the same version started through the API takes its api node.
    assert ran(start(g, state())) == ["after_t0"]
