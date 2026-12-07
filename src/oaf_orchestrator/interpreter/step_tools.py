# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""What a box step is given of its node's tool (M09 *Amendments (2026-11-29,
OpenAgenticFramework#671)* item 1).

The interpreter decides which step is next and reads nothing outside itself, so a tool node's
answer is resolved by its caller, outside the run's lock (``runs/step_tools.py``), and handed in by
node id. A node with no answer yet is ``StepToolNeeded``, raised before the frontier changes: the
caller rolls back, resolves that node and asks again.
"""

from dataclasses import dataclass

from oaf_kernel.contracts.m09_orchestrator import StepError, StepRoute, ToolPin

__all__ = ["NO_TOOL", "StepTool", "StepToolNeeded"]


@dataclass(frozen=True)
class StepTool:
    """A node's own pin and the routes of its own connection, or why the step cannot run."""

    pin: ToolPin | None = None
    routes: tuple[StepRoute, ...] = ()
    #: Set: the step is not handed out and ends with this error, by its node's ``on_error``.
    refusal: StepError | None = None


#: A node with no pin of its own: no tool, no route, and nothing to ask.
NO_TOOL = StepTool()


class StepToolNeeded(Exception):
    """The next box step's node has a tool nobody resolved. Nothing has changed."""

    def __init__(self, node_id: str) -> None:
        super().__init__(node_id)
        self.node_id = node_id
