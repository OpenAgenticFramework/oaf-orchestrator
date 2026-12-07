# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Graphs, a fake box and a driver for the interpreter tests.

The driver runs the **real** interpreter. Only the box is faked: ``FakeBox`` executes the data
kinds over the settings the interpreter resolved, as the step executor does -- it never evaluates
an expression -- and logs when each step starts and finishes, so a test can read the order.
"""

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from oaf_kernel.contracts.m09_orchestrator import StepAssignment, StepError, StepResult

from oaf_orchestrator.interpreter.expressions import CelExpressionLibrary, RunScope
from oaf_orchestrator.interpreter.frontier import Frontier
from oaf_orchestrator.interpreter.graph import Graph
from oaf_orchestrator.interpreter.interpreter import Event, Interpreter

# The kernel's library, one for the whole test session: its worker processes start on first use.
LIBRARY = CelExpressionLibrary()


STARTED_AT = datetime(2026, 11, 18, 9, 30, tzinfo=UTC)
THRESHOLD = 10 * 1_048_576
FENCING = 1

DEFAULT_MODE = {
    "trigger": "all_items",
    "logic.if": "per_item",
    "logic.switch": "per_item",
    "logic.loop": "all_items",
    "logic.merge": "all_items",
    "logic.stop_error": "all_items",
    "data.sort": "all_items",
    "data.aggregate": "all_items",
}


def node(node_id: str, slug: str, **settings: Any) -> dict[str, Any]:
    on_error = settings.pop("on_error", "stop")
    always_run = settings.pop("always_run", False)
    retry = settings.pop("retry", None)
    group = slug.split(".", 1)[0]
    mode = settings.pop("mode", DEFAULT_MODE.get(slug, DEFAULT_MODE.get(group, "per_item")))
    out = {
        "id": node_id,
        "kind": {"slug": slug, "version": 1},
        "settings": settings,
        "position": {"x": 0, "y": 0},
        "mode": mode,
        "on_error": on_error,
        "always_run": always_run,
    }
    if retry is not None:
        out["retry"] = retry  # M08 ``RetryPolicy`` (P4S-4)
    return out


def edge(
    src: str, dst: str, from_port: str = "main", to_port: str = "main", **mapping: str
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "from_node": src,
        "from_port": from_port,
        "to_node": dst,
        "to_port": to_port,
    }
    if mapping:
        out["mapping"] = {"fields": mapping}
    return out


def graph(
    nodes: list[dict[str, Any]], edges: list[dict[str, Any]], *, version: int = 1, **vars_: Any
) -> Graph:
    return Graph.from_frozen(
        {
            "workflow_id": "wf_" + "0" * 32,
            "version": version,
            "test_snapshot_id": None,
            "name": "planted",
            "nodes": nodes,
            "edges": edges,
            "settings": {"vars": vars_},
        }
    )


def run_scope(run_id: str = "run_" + "1" * 32) -> RunScope:
    return RunScope(id=run_id, workflow_version=1, started_at=STARTED_AT, trigger=None)


@dataclass
class FakeBox:
    log: list[tuple[str, str]] = field(default_factory=list)
    assignments: list[StepAssignment] = field(default_factory=list)

    def execute(self, step: StepAssignment) -> StepResult:
        self.assignments.append(step)
        self.log.append(("start", step.node_id))
        items = step.items
        assert isinstance(items, list)
        slug = step.node_kind.slug
        outputs: list[dict[str, Any]] = []
        errors: list[StepError] = []
        settings = step.resolved_settings
        if slug in {"data.set", "data.map"}:
            assert isinstance(settings, list)
            for item, resolved in zip(items, settings, strict=True):
                fields = resolved.get("fields", {})
                outputs.append({**item, **fields} if slug == "data.set" else dict(fields))
        elif slug == "data.filter":
            assert isinstance(settings, list)
            outputs = [i for i, r in zip(items, settings, strict=True) if r.get("keep") is True]
        elif slug == "data.sort":
            assert isinstance(settings, list)
            order = sorted(range(len(items)), key=lambda n: settings[n]["key"])
            outputs = [items[n] for n in order]
        elif slug == "data.code" and step.code is not None and "raise" in step.code.source:
            errors = [
                StepError(code="step.code_error", message="planted", item_index=n)
                for n in range(len(items))
            ]
        else:
            outputs = [dict(i) for i in items]
        self.log.append(("finish", step.node_id))
        return StepResult(
            status="failed" if errors else "succeeded",
            outputs={"main": outputs} if outputs or not errors else {},
            error=None,
            item_errors=errors,
            duration_ms=1,
            tokens=None,
        )


@dataclass
class RunView:
    interp: Interpreter
    box: FakeBox
    events: list[Event]

    @property
    def frontier(self) -> Frontier:
        return self.interp.frontier

    @property
    def states(self) -> dict[str, str]:
        return dict(self.frontier.states)

    @property
    def status(self) -> str:
        outcome = self.frontier.outcome
        return "running" if outcome is None else outcome.status

    def output(self, node_id: str) -> list[dict[str, Any]]:
        return self.frontier.outputs[node_id]

    def step_input(self, node_id: str) -> list[dict[str, Any]]:
        steps = [a for a in self.box.assignments if a.node_id == node_id]
        assert steps, node_id
        items = steps[-1].items
        assert isinstance(items, list)
        return items

    def skipped(self) -> dict[str, str]:
        return {p["node_id"]: p["reason"] for t, p in self.events if t == "run.step.skipped"}


def drive(interp: Interpreter, box: FakeBox, *, fencing: int = FENCING, limit: int = 200) -> None:
    for _ in range(limit):
        step = interp.next_box_step(fencing)
        if step is None:
            return
        interp.report(step.step_id, fencing, box.execute(step))
    raise AssertionError("the run did not settle")


def run(
    g: Graph,
    items: list[dict[str, Any]],
    *,
    exprs: CelExpressionLibrary | None = None,
    box: FakeBox | None = None,
) -> RunView:
    box = box or FakeBox()
    interp = Interpreter.start(
        g, run_scope(), exprs or LIBRARY, items, item_reference_threshold_bytes=THRESHOLD
    )
    drive(interp, box)
    return RunView(interp, box, interp.events)
