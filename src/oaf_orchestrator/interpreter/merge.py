# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""When a node's inputs are resolved, and what it receives.

A node runs once **every** incoming edge is resolved: delivered, not taken, or skipped. It never
waits for anything else, so a merge whose other branch was skipped proceeds as soon as the
delivering branch is done -- it does not wait for the run's time limit (review focus 2).

* An ordinary node receives the items of its delivered edges, appended in graph order.
* ``logic.merge`` resolves per input port (``in_1`` … ``in_<n>``): a port is delivered when any of
  its edges delivered, skipped when all were skipped or not taken. Its items are appended in
  **port order** (M09 section 9). The per-port picture is the frontier's ``waiting_merges``.
* A node none of whose inputs delivered is skipped: ``branch_not_taken`` when every input was a
  branch not taken, ``upstream_skipped`` otherwise (P4S-15).
"""

from dataclasses import dataclass, field
from typing import Any, Literal

from oaf_kernel.contracts.m09_orchestrator import ItemsRef

from oaf_orchestrator.interpreter.frontier import EdgeState, Frontier
from oaf_orchestrator.interpreter.graph import Edge, Graph

__all__ = ["Inputs", "resolve_inputs"]


@dataclass
class Inputs:
    """``None`` from ``resolve_inputs`` means "not yet"; otherwise one of these."""

    delivered: list[tuple[Edge, list[dict[str, Any]]]] = field(default_factory=list)
    #: Aligned with ``delivered``: the list each edge delivered by reference, if any (P4S-17).
    refs: list[ItemsRef | None] = field(default_factory=list)
    skip_reason: Literal["branch_not_taken", "upstream_skipped"] | None = None


def _edge_key(graph: Graph, edge: Edge) -> str:
    return str(graph.edges.index(edge))


def resolve_inputs(
    graph: Graph, frontier: Frontier, node_id: str, ports: frozenset[str] | None = None
) -> Inputs | None:
    """The node's inputs once every incoming edge (on ``ports``, when given) is resolved."""
    edges = [e for e in graph.incoming(node_id) if ports is None or e.to_port in ports]
    states = [frontier.edges.get(_edge_key(graph, e)) for e in edges]
    node = graph.node(node_id)
    if node.kind.slug == "logic.merge":
        _record_arrivals(graph, frontier, node_id, edges, states)
    if not edges or any(s is None for s in states):
        return None
    resolved = [(e, s) for e, s in zip(edges, states, strict=True) if s is not None]
    if node.kind.slug == "logic.merge":
        order = {p: i for i, p in enumerate(graph.merge_ports(node_id))}
        resolved.sort(key=lambda pair: order.get(pair[0].to_port, len(order)))
    delivered = [(e, s.items) for e, s in resolved if s.status == "delivered"]
    if delivered:
        refs = [s.ref for _, s in resolved if s.status == "delivered"]
        return Inputs(delivered=delivered, refs=refs)
    every_branch = all(s.status == "not_taken" for _, s in resolved)
    return Inputs(skip_reason="branch_not_taken" if every_branch else "upstream_skipped")


def _record_arrivals(
    graph: Graph,
    frontier: Frontier,
    node_id: str,
    edges: list[Edge],
    states: list[EdgeState | None],
) -> None:
    """``waiting_merges``: each input port that has delivered, or whose every edge was skipped or
    not taken. A port still waiting on an edge is absent."""
    arrivals: dict[str, Literal["delivered", "skipped"]] = {}
    for port in graph.merge_ports(node_id):
        mine = [s for e, s in zip(edges, states, strict=True) if e.to_port == port]
        if any(s is not None and s.status == "delivered" for s in mine):
            arrivals[port] = "delivered"
        elif mine and all(s is not None for s in mine):
            arrivals[port] = "skipped"
    frontier.waiting_merges[node_id] = arrivals
