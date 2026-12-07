# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``logic.loop``: its body section once per item, results collected in input order.

The loop has inputs ``main`` and ``loop_back`` and outputs ``body`` and ``done`` (M08 catalogue).
An activation on ``main`` pushes a ``LoopFrame`` onto the frontier's ``loop_stack`` and sends the
first item out of ``body``. When every ``loop_back`` edge has resolved for that iteration, whatever
they delivered is appended to the frame's results, the body section's edge states are cleared, and
the next item goes out. After the last item the frame is popped and its results go out of ``done``,
in input order, because iterations run one at a time. A loop over no items sends ``[]`` out of
``done`` at once and never takes ``body``.
"""

from oaf_orchestrator.interpreter.frontier import Frontier, LoopFrame
from oaf_orchestrator.interpreter.graph import Graph

__all__ = ["clear_section", "frame_of", "loop_back_ports"]

loop_back_ports = frozenset({"loop_back"})


def frame_of(frontier: Frontier, loop_id: str) -> LoopFrame | None:
    return next((f for f in reversed(frontier.loop_stack) if f.node_id == loop_id), None)


def clear_section(graph: Graph, frontier: Frontier, loop_id: str) -> None:
    """Forget the last iteration: the edges into the body section and back into the loop, and the
    section's node states, so each node of the section runs again for the next item."""
    section = graph.loop_body(loop_id)
    for index, edge in enumerate(graph.edges):
        if edge.to_node in section or (edge.to_node == loop_id and edge.to_port == "loop_back"):
            frontier.edges.pop(str(index), None)
    for node_id in section:
        frontier.states.pop(node_id, None)
        frontier.skip_reasons.pop(node_id, None)
        frontier.waiting_merges.pop(node_id, None)
        frontier.output_refs.pop(node_id, None)
