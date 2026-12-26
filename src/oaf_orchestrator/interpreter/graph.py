# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The frozen workflow graph as the interpreter reads it.

The fields are M08's ``FrozenWorkflow``, ``Node``, ``Edge`` and ``Mapping`` (contract M08 section 2;
the kernel's types since oaf-kernel#194), read with ``extra="ignore"`` so a whole ``FrozenWorkflow``
-- the kernel model or its JSON -- parses, and the fields the interpreter does not use (positions)
pass by. It is a reading model with the lookups the interpreter needs, not a
second contract: ``Graph.from_frozen`` takes the kernel's ``FrozenWorkflow``.

Port and step facts are the catalogue's (M08 *The node-kind catalogue, version 1*): which kinds the
orchestrator executes itself (*platform*) and which are given to the box (*box*, P4S-15), and the
input ports of ``logic.merge`` and ``logic.loop``.
"""

from collections.abc import Iterable, Mapping
from functools import cached_property
from typing import Any, Literal

from oaf_kernel.contracts.m08_workflows import RetryPolicy
from oaf_kernel.contracts.m09_orchestrator import ToolPin
from pydantic import AliasChoices, BaseModel, ConfigDict, Field

__all__ = [
    "BOX_GROUPS",
    "Edge",
    "Graph",
    "Node",
    "NodeKind",
    "PortMapping",
    "TOOL_KINDS",
    "is_box_kind",
]

_READ = ConfigDict(frozen=True, extra="ignore")

# P4S-15: tool, data and the box output kinds run in the box; every other kind is a platform step.
BOX_GROUPS = frozenset({"tool", "data"})
_PLATFORM_OUTPUTS = frozenset({"output.respond_webhook"})
# The kinds whose step is given its node's tool pin. For ``output.webhook`` M08 pins the platform's
# ``http.request`` (oaf-api#17); a version frozen before that has no pin, and its step none.
TOOL_KINDS = frozenset({"tool.call", "output.webhook", "output.message"})


def is_box_kind(slug: str) -> bool:
    group = slug.split(".", 1)[0]
    return group in BOX_GROUPS or (group == "output" and slug not in _PLATFORM_OUTPUTS)


class NodeKind(BaseModel):
    model_config = _READ

    slug: str
    version: int


class Node(BaseModel):
    model_config = _READ

    id: str
    kind: NodeKind
    settings: dict[str, Any] = {}
    mode: Literal["per_item", "all_items"]
    on_error: Literal["stop", "continue", "error_edge"] = "stop"
    always_run: bool = False
    #: P4S-4: M08's policy, opt-in (``count`` 0 unless the builder set it); applied to box steps
    #: (``interpreter/errors.py``).
    retry: RetryPolicy = RetryPolicy()


class PortMapping(BaseModel):
    model_config = _READ

    fields: dict[str, str]


class Edge(BaseModel):
    model_config = _READ

    from_node: str
    from_port: str
    to_node: str
    to_port: str
    mapping: PortMapping | None = None


class _Settings(BaseModel):
    model_config = _READ

    vars: dict[str, Any] = {}


class VersionPin(BaseModel):
    """A pinned version (M06 ``AgentVersionRef``, M08 ``WorkflowVersionRef``) as the graph holds
    it: the id under either of its names, and the version."""

    model_config = ConfigDict(frozen=True, extra="ignore", populate_by_name=True)

    id: str = Field(validation_alias=AliasChoices("id", "agent_id", "workflow_id"))
    version: int


class Graph(BaseModel):
    """One frozen version (or test snapshot): its nodes, edges and ``vars``."""

    model_config = ConfigDict(frozen=True, extra="ignore", ignored_types=(cached_property,))

    workflow_id: str
    version: int | None
    test_snapshot_id: str | None = None
    nodes: list[Node]
    edges: list[Edge]
    settings: _Settings = _Settings()
    # Task 3b: what agent, sub-workflow and error-workflow steps start, pinned at publish.
    agent_pins: dict[str, VersionPin] = {}
    workflow_pins: dict[str, VersionPin] = {}
    error_workflow: VersionPin | None = None
    # P4S-39: the minimal-engine version this version pinned for each ``agent.quick`` node, at the
    # freeze. A quick agent names no engine itself, so this is the only record of the one its
    # settings were admitted against, and the one its box must start on. Empty for a version frozen
    # before the field existed, and a quick node with no entry is one no box can start for.
    quick_agent_engines: dict[str, str] = {}
    # OpenAgenticFramework#671: the M05 version each tool node runs, and every connection a node of
    # this version binds (what the run's scope and its box's routes were made from).
    tool_pins: dict[str, ToolPin] = {}
    bound_connections: list[str] = []

    @classmethod
    def from_frozen(cls, frozen: Mapping[str, Any] | BaseModel) -> "Graph":
        raw = frozen.model_dump(mode="json") if isinstance(frozen, BaseModel) else dict(frozen)
        return cls.model_validate(raw)

    @cached_property
    def by_id(self) -> dict[str, Node]:
        return {n.id: n for n in self.nodes}

    def node(self, node_id: str) -> Node:
        return self.by_id[node_id]

    def tool_pin(self, node_id: str) -> ToolPin | None:
        """The node's **own** pin, or ``None``: a node of no tool kind is given none, whatever the
        version says."""
        node = self.by_id.get(node_id)
        if node is None or node.kind.slug not in TOOL_KINDS:
            return None
        return self.tool_pins.get(node_id)

    def connection_of(self, node_id: str) -> str | None:
        """The connection the node itself names, or ``None`` when it names none. A value that is not
        a string names a connection nobody binds (``""``), never "none"."""
        value = self.node(node_id).settings.get("connection_id")
        if value is None:
            return None
        return value if isinstance(value, str) else ""

    def incoming(self, node_id: str) -> list[Edge]:
        """Edges into the node, in graph order: the order delivered items are appended in."""
        return [e for e in self.edges if e.to_node == node_id]

    def outgoing(self, node_id: str, port: str | None = None) -> list[Edge]:
        return [
            e
            for e in self.edges
            if e.from_node == node_id and (port is None or e.from_port == port)
        ]

    def entry_nodes(self) -> list[Node]:
        return [n for n in self.nodes if n.kind.slug.startswith("trigger.")]

    def merge_ports(self, node_id: str) -> list[str]:
        """``logic.merge``'s inputs ``in_1`` … ``in_<n>``, in port order."""
        count = int(self.node(node_id).settings.get("inputs", 2))
        return [f"in_{i}" for i in range(1, count + 1)]

    def loop_body(self, loop_id: str) -> frozenset[str]:
        """The inner section of a ``logic.loop``: every node reachable from its ``body`` port
        without passing back through the loop node (the section ends at ``loop_back``)."""
        seen: set[str] = set()
        todo = [e.to_node for e in self.outgoing(loop_id, "body")]
        while todo:
            current = todo.pop()
            if current == loop_id or current in seen:
                continue
            seen.add(current)
            todo.extend(e.to_node for e in self.outgoing(current))
        return frozenset(seen)

    def edges_within(self, nodes: Iterable[str]) -> list[Edge]:
        inside = set(nodes)
        return [e for e in self.edges if e.to_node in inside]
