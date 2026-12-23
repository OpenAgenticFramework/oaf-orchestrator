# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The frontier: everything a workflow run's position is, as one JSON value.

P4S-16: ``runs.program_counter`` holds a JSON frontier -- ``ready`` (node activations with their
input items), ``waiting_merges`` (merge node -> the input ports that delivered or were skipped) and
``loop_stack`` (loop node, index, total, collected results) -- advanced in the transaction that
records the step's outcome and its events, only by the lease holder (ADR 0013). This module is the
value; ``interpreter.py`` is what advances it.

**Resume is deterministic** because the frontier holds every input to the next decision: the edge
states (what each edge delivered, or that it was skipped or not taken), the activation counter that
step ids are derived from, the outputs that the ``node.<id>`` scope reads, and the step given to the
box. Loading the same frontier against the same frozen graph and run scope yields the same next
steps with the same ids; nothing reads a clock or a random source.

Beyond the contract's three named parts it keeps, under their own keys, what those three need to be
recomputed from (``edges``, ``outputs``, ``states``, ``seq``, ``box_queue``, ``assigned``,
``outcome``). That is a ruling of this repository: P4S-16 names the parts, not an exhaustive list.
"""

import hashlib
from typing import Any, Literal

from oaf_kernel.contracts.m09_orchestrator import ItemsRef
from pydantic import BaseModel, ConfigDict, Field

__all__ = [
    "Ask",
    "Assigned",
    "ChildCall",
    "Effect",
    "Parked",
    "EdgeState",
    "Frontier",
    "ISSUED_KEYS",
    "Issued",
    "LoopFrame",
    "NodeActivation",
    "Outcome",
    "PendingError",
    "step_id_for",
]

_MODEL = ConfigDict(extra="forbid")

NodeState = Literal["done", "skipped", "failed"]
SkipReason = Literal["no_items", "branch_not_taken", "upstream_skipped", "already_responded"]


def step_id_for(run_id: str, seq: int) -> str:
    """A step id derived from the run and the activation's number, so a resumed run names the
    same step the same way (``stp_`` and 32 hex characters, the boundary id shape)."""
    return "stp_" + hashlib.sha256(f"{run_id}:{seq}".encode()).hexdigest()[:32]


class EdgeState(BaseModel):
    model_config = _MODEL

    status: Literal["delivered", "not_taken", "skipped"]
    items: list[dict[str, Any]] = Field(default_factory=list)
    #: The port's list as the box stored it (P4S-17): the frontier holds the reference, never the
    #: items. Delivered before ``items`` (the error items ``continue`` adds), when both are set.
    ref: ItemsRef | None = None


class PendingError(BaseModel):
    """An item that failed before its node ran (an edge mapping or a setting): its error is
    applied by the node's ``on_error`` when the node completes."""

    model_config = _MODEL

    item_index: int
    code: str
    message: str


class NodeActivation(BaseModel):
    model_config = _MODEL

    step_id: str
    node_id: str
    items: list[dict[str, Any]]
    errors: list[PendingError] = Field(default_factory=list)
    # The input index of each entry of ``items`` (None: the same position). Items that failed
    # before the box are dropped from ``items``, so a box error at position n names input item
    # ``item_indexes[n]``; every ``PendingError`` is already in input indexes.
    item_indexes: list[int] | None = None
    attempt: int = 1
    #: The box step's input by reference (P4S-17): ``items`` is then empty and the box is given
    #: this ``ItemsRef``.
    items_ref: ItemsRef | None = None
    #: How many of the node's ``RetryPolicy.count`` this step has used (P4S-4). Separate from
    #: ``attempt``, which a new claim also moves on: a lost box is not a failed attempt.
    retries: int = 0
    #: An agent node with ``keep_source`` on (oaf-orchestrator#9): each entry of ``items`` as its
    #: edge delivered it, before the mapping, at the same position. ``None`` for every other node,
    #: and then left out of the stored frontier, so the version before this one still reads it.
    sources: list[dict[str, Any]] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )

    def input_index(self, position: int) -> int:
        indexes = self.item_indexes
        return position if indexes is None or position >= len(indexes) else indexes[position]


class LoopFrame(BaseModel):
    model_config = _MODEL

    node_id: str
    step_id: str | None = None  # the loop's own activation
    index: int
    total: int
    items: list[dict[str, Any]]
    results: list[dict[str, Any]] = Field(default_factory=list)
    errors: list[dict[str, Any]] = Field(default_factory=list)  # error_edge: out of ``error``
    # continue: error items of inputs that failed their mapping into the loop; they follow the
    # collected results on ``done``.
    input_errors: list[dict[str, Any]] = Field(default_factory=list)
    #: The size so far of everything the loop will emit -- ``results``, ``errors`` and
    #: ``input_errors`` together, as one list (``errors.inline_bytes_of``) -- kept as items are
    #: collected, so an iteration that takes it over the threshold fails before it is stored.
    collected_bytes: int = 0


class Assigned(BaseModel):
    """The box step given to a claim and not yet reported (M09 *Assignment is idempotent*)."""

    model_config = _MODEL

    fencing: int
    activation: NodeActivation


class Issued(BaseModel):
    """What ``get_step_work`` answered under one idempotency key (P4S-18 *Assignment is
    idempotent*): a retry with the same key at the same generation is given this assignment again,
    even once the step has been reported, never the next step."""

    model_config = _MODEL

    fencing: int
    assignment: dict[str, Any]


#: How many keys the frontier remembers per generation; the oldest is forgotten first. A box retries
#: its last request, so a handful is plenty, and the frontier is never grown by every step's key.
ISSUED_KEYS = 16


class Outcome(BaseModel):
    """How the run ended, once it has: the status M9 writes and what it names."""

    model_config = _MODEL

    status: Literal["succeeded", "failed", "timed_out"]
    reason: str | None = None
    failed_step: str | None = None
    output: dict[str, Any] | None = None
    #: The node whose step failed, and its error: what an error workflow is told (Task 3b).
    failed_node: str | None = None
    error: dict[str, Any] | None = None


class ChildCall(BaseModel):
    """One child run a parked platform step started or will start (Task 3b): an agent node's per
    item, a sub-workflow's one. ``key`` is the start's idempotency key, derived from the step, its
    attempt and the item, so a resumed run asks M9 for the same child."""

    model_config = _MODEL

    key: str
    item_index: int
    request: dict[str, Any]  # M09 StartRunRequest, as JSON
    run_id: str | None = None  # once M9 started it
    status: str | None = None  # once it ended
    output: dict[str, Any] | None = None
    #: The code M9 refused the start with (no child was created): the item fails with it.
    refused: str | None = None
    #: The step error's text for that refusal when M9 gave one that names what to fix (an agent
    #: input that misses its schema names the fields, OpenAgenticFramework#645); else the code.
    refused_message: str | None = None


class Ask(BaseModel):
    """One pending action a human node asked (Task 5): once for all the step's items, or once per
    item. ``key`` is derived from the step, its attempt and the item, and is stored on the action
    row (``pending_actions.ask_key``, 0003v), so a resumed run never asks twice."""

    model_config = _MODEL

    key: str
    #: Positions in the activation's ``items`` this action decides.
    item_indexes: list[int]
    action_id: str | None = None  # ``pact_<hex>``, once the lease holder created it
    #: Once answered: ``approved``, ``rejected`` or ``submitted`` (the item's port), or
    #: ``timed_out`` (a ``fail_run`` deadline: the run fails at the step).
    decision: str | None = None
    comment: str | None = None
    by: dict[str, Any] | None = None
    values: dict[str, Any] | None = None


class Parked(BaseModel):
    """A platform step waiting without a box (M09 section 9, *Waiting*): for its child runs
    (``children``), for a timer, for an event, or for the people its pending actions ask
    (``pending_action``, Task 5). The run resumes it through the interpreter's
    ``children_started`` / ``child_ended`` / ``wait_due`` / ``event_received`` /
    ``action_answered``."""

    model_config = _MODEL

    activation: NodeActivation
    kind: Literal["children", "timer", "event", "pending_action"]
    children: list[ChildCall] = Field(default_factory=list)
    asks: list[Ask] = Field(default_factory=list)
    awaited: bool = True
    wait_key: str | None = None
    event_key: str | None = None
    #: The ``waits`` row the lease holder wrote for a timer or an event (``wait_<hex>``), set by the
    #: caller in the transaction that performed the effect; how a later pass finds whether A15
    #: woke the timer or ``sendRunInput`` resolved the event.
    wait_id: str | None = None
    #: A box step's retry delay (P4S-4): a ``timer`` like ``logic.wait``'s, written and woken the
    #: same way, after which the step goes back to the box as its next attempt.
    retry: bool = False


class Effect(BaseModel):
    """Something the interpreter needs done outside itself, in the transaction that stores the
    frontier (ADR 0013 point 5): the caller performs it and clears ``Frontier.effects``.

    * ``start_run``: start ``request`` (a child run, awaited or detached, or an error workflow);
      the caller answers ``children_started`` with the run id it got.
    * ``timer``: write a ``timer`` wait due at ``due_at`` (RFC 3339), or ``for_s`` seconds after the
      transaction's wall clock; ``oaf.enqueue_due_waits()`` wakes it once (``wait_due``).
    * ``event``: write an ``event`` wait for ``event_key``; ``sendRunInput`` with that key resumes
      it (``event_received``).
    * ``pending_action``: create the ``workflow_approval`` or ``form`` action ``request`` describes
      (Task 5), its deadline ``due_at`` or ``for_s`` seconds after the transaction's wall clock;
      the caller stores the action's id on the ask ``key`` names and notifies its recipients
      after the transaction commits; ``action_answered`` resumes it.
    """

    model_config = _MODEL

    kind: Literal["start_run", "timer", "event", "pending_action"]
    key: str
    #: ``error_workflow``: the run this starts is an error workflow, so the caller starts its
    #: interpreter with ``error_workflow_run=True`` and its own failure starts none (G13).
    purpose: Literal["child", "error_workflow"] = "child"
    step_id: str | None = None
    request: dict[str, Any] | None = None
    due_at: str | None = None
    for_s: int | None = None
    event_key: str | None = None


class Frontier(BaseModel):
    model_config = _MODEL

    ready: list[NodeActivation] = Field(default_factory=list)
    waiting_merges: dict[str, dict[str, Literal["delivered", "skipped"]]] = Field(
        default_factory=dict
    )
    loop_stack: list[LoopFrame] = Field(default_factory=list)
    # What the three parts above are recomputed from; keyed by the edge's index in the frozen graph.
    edges: dict[str, EdgeState] = Field(default_factory=dict)
    outputs: dict[str, list[dict[str, Any]]] = Field(default_factory=dict)
    states: dict[str, NodeState] = Field(default_factory=dict)
    skip_reasons: dict[str, SkipReason] = Field(default_factory=dict)
    box_queue: list[NodeActivation] = Field(default_factory=list)
    assigned: Assigned | None = None
    issued: dict[str, Issued] = Field(default_factory=dict)
    seq: int = 0
    last_output: list[dict[str, Any]] = Field(default_factory=list)
    #: Ports whose list is held by reference (P4S-17), per node; ``outputs`` keeps the node's
    #: inline items only, and ``node.<id>`` is not offered for a node listed here.
    output_refs: dict[str, dict[str, ItemsRef]] = Field(default_factory=dict)
    last_output_refs: list[ItemsRef] = Field(default_factory=list)
    #: The files the run's ``output.artifact`` steps saved, in order: the run's output lists them
    #: in ``file_ids`` whatever later steps do with the items (M08 node table).
    artifact_file_ids: list[str] = Field(default_factory=list)
    #: The files of the awaited children that ended, which the agent items carry: never the run's
    #: own, so the run's output does not list them in ``file_ids`` (M09 section 4,
    #: OpenAgenticFramework#37).
    child_file_ids: list[str] = Field(default_factory=list)
    outcome: Outcome | None = None
    # Task 3b: platform steps waiting without a box, and what the caller must do with this frontier.
    parked: list[Parked] = Field(default_factory=list)
    effects: list[Effect] = Field(default_factory=list)
    #: Set at start for a run that is itself an error workflow: its failure starts none (G13).
    error_workflow_run: bool = False
    #: Set at start for a test run, and for any run descended from one: it starts no error
    #: workflow, and every child it starts is a test run too.
    test: bool = False
    #: Task 5b: the webhook reply the first ``output.respond_webhook`` reached wrote
    #: (``TriggerResponse`` as JSON, headers already allow-listed); ``await_trigger_response``
    #: answers it once stored, whether or not the run has ended. None: no respond node ran yet.
    response: dict[str, Any] | None = None
