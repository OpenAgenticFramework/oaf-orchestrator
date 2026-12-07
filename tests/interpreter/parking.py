# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A fake of the lease holder's half of parked steps: it performs the frontier's effects the way M9
would -- starting each run once per idempotency key -- and remembers them, so a test can end a
child, fire a timer or send an event, and read what was asked for."""

from dataclasses import dataclass, field
from typing import Any

from oaf_kernel.contracts.m09_orchestrator import StartRunRequest

from oaf_orchestrator.interpreter.frontier import Effect
from oaf_orchestrator.interpreter.graph import Graph
from oaf_orchestrator.interpreter.interpreter import Interpreter
from tests.interpreter.support import LIBRARY, THRESHOLD, FakeBox, drive, run_scope


@dataclass
class FakeM9:
    started: dict[str, str] = field(default_factory=dict)  # idempotency key -> run id
    requests: list[StartRunRequest] = field(default_factory=list)
    purposes: list[str] = field(default_factory=list)
    timers: list[Effect] = field(default_factory=list)
    events: list[Effect] = field(default_factory=list)

    def perform(self, interp: Interpreter) -> None:
        new: dict[str, str] = {}
        for effect in interp.take_effects():
            if effect.kind == "start_run":
                assert effect.request is not None
                if effect.key not in self.started:
                    self.started[effect.key] = f"run_child_{len(self.started) + 1}"
                    self.requests.append(StartRunRequest.model_validate(effect.request))
                    self.purposes.append(effect.purpose)
                new[effect.key] = self.started[effect.key]
            elif effect.kind == "timer":
                self.timers.append(effect)
            else:
                self.events.append(effect)
        if new:
            interp.children_started(new)


def start(
    g: Graph,
    items: list[dict[str, Any]],
    *,
    m9: FakeM9 | None = None,
    box: FakeBox | None = None,
    error_workflow_run: bool = False,
    test: bool = False,
) -> tuple[Interpreter, FakeM9, FakeBox]:
    m9 = m9 or FakeM9()
    box = box or FakeBox()
    interp = Interpreter.start(
        g,
        run_scope(),
        LIBRARY,
        items,
        item_reference_threshold_bytes=THRESHOLD,
        error_workflow_run=error_workflow_run,
        test=test,
    )
    settle(interp, m9, box)
    return interp, m9, box


def settle(interp: Interpreter, m9: FakeM9, box: FakeBox) -> None:
    """Perform effects and run box steps until nothing more happens without an outside event."""
    for _ in range(50):
        m9.perform(interp)
        before = (len(interp.events), interp.frontier.outcome)
        drive(interp, box)
        m9.perform(interp)
        if (len(interp.events), interp.frontier.outcome) == before and not interp.frontier.effects:
            return
    raise AssertionError("the run did not settle")


def with_fields(g: Graph, **fields: Any) -> Graph:
    """The graph with more frozen-version fields (pins, an error workflow), validated."""
    return Graph.from_frozen({**g.model_dump(mode="json"), **fields})
