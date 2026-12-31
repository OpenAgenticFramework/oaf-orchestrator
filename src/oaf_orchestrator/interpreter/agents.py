# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Agent nodes, quick agents, sub-workflows and error workflows (M09 section 9; Task 3b).

All three node kinds are platform steps that start **child runs** and, when awaited, park without a
box until M9 says the children ended. The interpreter stays pure: it never starts a run itself. It
writes an ``Effect`` per run to start into the frontier, the caller (the lease holder) starts them
in the transaction that stores that frontier and answers ``children_started``, and the end of each
awaited child arrives through ``child_ended``.

* **``agent.published`` / ``agent.quick``** run **once per item**. The incoming edge mapping builds
  ``{task, fields?, files?}`` -- or, for a published agent, ``{input}``
  (OpenAgenticFramework#645): an item whose ``input`` is an object starts the child with that
  object as its structured input,
  which M9 fills with the agent's defaults and checks against its ``input_schema``; ``task`` is
  then not needed. Each item starts one awaited child (``ParentLink(run_id, awaited=True,
  node_id)``), with the node's ``thread_key`` when it rendered to a non-empty text (P4S-10). A
  published node starts the version M08 pinned (``agent_pins``); a quick agent's run is
  ``DefinitionRef(kind="quick_agent", id=<workflow>, version=<version>, node_id=<node>)``, or the
  test snapshot's id for a test run. Each output item is exactly ``{answer, data, files, run}``,
  plus ``source`` -- the item before the edge's mapping -- when the node's ``keep_source`` is on
  (oaf-orchestrator#9); a child that did not succeed is a failed item for the node's ``on_error``.
* **``logic.subworkflow``** runs **once for all items**: one child of the pinned version whose
  entry ``trigger.workflow`` receives the items. Awaited (the default), its output items become the
  node's; detached, the node emits ``{run}`` as soon as M9 has started the child.
* **Error workflows** (P4S-21, Gaps G13): when a run fails, the frozen error-workflow version starts
  as a **detached** run with ``{failed_run_id, workflow_id, version, node_id, error}``. An error
  workflow's own failure starts none, and neither does any run of a test tree (started with
  ``test=True``, descended from such a run -- its children are started ``test=True`` -- or a test
  snapshot).

The idempotency key of each start is the step, its attempt and the item, so a resumed run (the same
frontier) asks M9 for the same child rather than a second one.
"""

from typing import TYPE_CHECKING, Any

from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, ParentLink, StartRunRequest
from oaf_kernel.expressions.render import render_value

from oaf_orchestrator.interpreter.frontier import (
    ChildCall,
    Effect,
    NodeActivation,
    Parked,
    PendingError,
)
from oaf_orchestrator.interpreter.graph import Node
from oaf_orchestrator.interpreter.mapping import ItemFailure

if TYPE_CHECKING:
    from oaf_orchestrator.interpreter.interpreter import Interpreter

__all__ = [
    "AGENT_INPUT_INVALID",
    "AGENT_KINDS",
    "AGENT_MESSAGE_MISSING",
    "KINDS",
    "agent_item",
    "error_workflow_effect",
    "finish_children",
    "keeps_source",
    "start",
]

AGENT_KINDS = frozenset({"agent.published", "agent.quick"})
KINDS = AGENT_KINDS | {"logic.subworkflow"}

_ENDED = frozenset({"succeeded", "failed", "cancelled", "timed_out"})

#: What a step whose child has no pin says (OpenAgenticFramework#704). The code alone reached the
#: run page and the assistant as "agent_not_pinned"; a test of a draft whose agent was not
#: published yet is where it happens, and the fix is to publish the child first.
NOT_PINNED: dict[str, str] = {
    "agent_not_pinned": (
        "The agent this step calls has no published version this run can use. Publish it, or "
        "choose an agent that is published, then run the test again."
    ),
    "workflow_not_pinned": (
        "The workflow this step calls has no published version this run can use. Publish it, or "
        "choose a workflow that is published, then run the test again."
    ),
}


def keeps_source(node: Node) -> bool:
    """Whether each answer of this node carries the item it came from (M08 ``keep_source``)."""
    return node.kind.slug in AGENT_KINDS and node.settings.get("keep_source") is True


def _key(activation: NodeActivation, index: int) -> str:
    return f"{activation.step_id}:{activation.attempt}:{index}"


def _agent_definition(interp: "Interpreter", node: Node) -> DefinitionRef:
    g = interp.graph
    if node.kind.slug == "agent.published":
        pin = g.agent_pins.get(node.id)
        if pin is None:
            raise LookupError("agent_not_pinned")
        return DefinitionRef(kind="agent", id=pin.id, version=pin.version)
    if g.test_snapshot_id is not None:
        return DefinitionRef(
            kind="quick_agent",
            id=g.workflow_id,
            test_snapshot_id=g.test_snapshot_id,
            node_id=node.id,
        )
    return DefinitionRef(kind="quick_agent", id=g.workflow_id, version=g.version, node_id=node.id)


def _structured(node: Node, item: dict[str, Any]) -> bool:
    """Whether the item starts its child with structured input (OpenAgenticFramework#645): a
    published agent's item whose mapped ``input`` is an object. A quick agent has no input schema,
    so its child's input is always the message."""
    return node.kind.slug == "agent.published" and isinstance(item.get("input"), dict)


def _task_text(task: Any) -> str:
    """A mapped ``task`` as the child's message. Every value that is not already a text goes
    through the renderer a ``{{ ... }}`` hole uses (oaf-orchestrator#54), so a number reads the way
    the rest of a workflow writes it: ``str`` sent a whole double as ``51125724.0`` and anything
    from 1e16 up in exponent notation, which is wrong for an id that goes back into a URL.
    ``_message_failures`` asks the same question of the same text."""
    return task if isinstance(task, str) else render_value(task)


def _agent_input(node: Node, item: dict[str, Any]) -> dict[str, Any]:
    """The child agent's run input: the mapped ``input`` object as sent for a structured item
    (M9 applies the defaults and the schema check at the start), else ``{message, fields?, files?}``
    from the mapped ``{task, fields?, files?}``. ``files`` is where a person's own start of an
    agent puts its attached files, so an agent step is given them the same way."""
    if _structured(node, item):
        return dict(item["input"])
    out: dict[str, Any] = {"message": _task_text(item.get("task", ""))}
    if item.get("fields") is not None:
        out["fields"] = item["fields"]
    if item.get("files"):
        out["files"] = item["files"]
    return out


#: The step error of an agent item whose mapped ``task`` -- the child's message -- is missing or
#: blank (OpenAgenticFramework#534). Starting the child anyway gave a run that could only end
#: ``engine.gave_up`` with nothing to say about the mapping that caused it.
AGENT_MESSAGE_MISSING = "step.agent_message_missing"
#: The step error of a published agent's item whose mapped ``input`` is not an object
#: (OpenAgenticFramework#645).
AGENT_INPUT_INVALID = "step.agent_input_invalid"


def _message_failures(
    node: Node, items: list[dict[str, Any]], skipped: set[int]
) -> list[ItemFailure]:
    """The items whose incoming mapping gave no message: ``task`` absent, null, or a value whose
    text form is blank (the form ``_agent_input`` sends). A structured item needs no ``task``; a
    published agent's item whose ``input`` is present but not an object fails on its own code."""
    failures: list[ItemFailure] = []
    for index, item in enumerate(items):
        if index in skipped or _structured(node, item):
            continue
        if node.kind.slug == "agent.published" and "input" in item:
            failures.append(
                ItemFailure(
                    index,
                    AGENT_INPUT_INVALID,
                    f'the agent step "{node.id}" got an input that is not an object: map "input" '
                    "to an object of the agent's input fields, for example "
                    'input = {"title": item.title}',
                    {"node_id": node.id, "field": "input"},
                )
            )
            continue
        task = item.get("task")
        if task is not None and _task_text(task).strip():
            continue
        # No value and no field name of the item: with no edge mapping its keys are data.
        reason = "gave an empty task" if "task" in item else "has no task field"
        failures.append(
            ItemFailure(
                index,
                AGENT_MESSAGE_MISSING,
                f'the agent step "{node.id}" got no message: the mapping on '
                f'its incoming connection {reason}. Map the message into "task", for example '
                "task = item.question",
                {"node_id": node.id, "field": "task"},
            )
        )
    return failures


def start(interp: "Interpreter", node: Node, activation: NodeActivation) -> None:
    """Start the node's children and park it, or fail its items when they cannot start."""
    test = interp.frontier.test or interp.graph.test_snapshot_id is not None
    parent = ParentLink(run_id=interp.run.id, awaited=True, node_id=node.id)
    calls: list[ChildCall] = []
    failures: list[ItemFailure] = []
    awaited = True
    if node.kind.slug in AGENT_KINDS:
        try:
            definition = _agent_definition(interp, node)
        except LookupError as missing:
            code = str(missing)
            interp._fail_at(activation, code, message=NOT_PINNED.get(code))
            return
        settings, setting_failures = interp._resolved(node, activation.items)
        failures.extend(setting_failures)
        skipped = {f.item_index for f in setting_failures}
        message_failures = _message_failures(node, activation.items, skipped)
        failures.extend(message_failures)
        if node.on_error == "stop" and (failures or activation.errors):
            # oaf-orchestrator#105: an item that failed its settings (or its edge mapping) under
            # ``stop`` fails the step before any child starts, as a loop and a box step do.
            interp._complete_platform(node, activation, {}, failures)
            return
        # ``per_item``: a list aligned with the items that resolved. ``all_items``: one dict for
        # the whole step, which every item's child uses.
        sent = [i for i in range(len(activation.items)) if i not in skipped]
        per_item = settings if isinstance(settings, list) else [settings] * len(sent)
        by_index = dict(zip(sent, per_item, strict=True))
        unsent = {f.item_index for f in message_failures}
        for index, item in enumerate(activation.items):
            if index in skipped:
                continue
            thread = str(by_index[index].get("thread_key") or "").strip()
            if index in unsent:
                continue
            request = StartRunRequest(
                definition=definition,
                input=_agent_input(node, item),
                test=test,
                parent=parent,
                thread_key=thread or None,
                idempotency_key=_key(activation, index),
            )
            calls.append(_call(activation, index, request))
    else:  # logic.subworkflow
        pin = interp.graph.workflow_pins.get(node.id)
        if pin is None:
            interp._fail_at(
                activation, "workflow_not_pinned", message=NOT_PINNED["workflow_not_pinned"]
            )
            return
        awaited = node.settings.get("awaited", True) is not False
        request = StartRunRequest(
            definition=DefinitionRef(kind="workflow", id=pin.id, version=pin.version),
            input={"items": [dict(i) for i in activation.items]},
            test=test,
            parent=parent.model_copy(update={"awaited": awaited}),
            idempotency_key=_key(activation, 0),
        )
        calls.append(_call(activation, 0, request))
    if not calls:
        # Every item failed before a child could start: complete with those failures.
        interp._complete_platform(node, activation, {}, failures)
        return
    # ``activation.errors`` are in input indexes and ``failures`` in positions of
    # ``activation.items``, which an edge-mapping failure has already shortened.
    activation.errors.extend(
        PendingError(
            item_index=activation.input_index(f.item_index), code=f.code, message=f.message
        )
        for f in failures
    )
    interp._park(
        Parked(activation=activation, kind="children", children=calls, awaited=awaited),
        [
            Effect(kind="start_run", key=c.key, step_id=activation.step_id, request=c.request)
            for c in calls
        ],
    )


def _call(activation: NodeActivation, index: int, request: StartRunRequest) -> ChildCall:
    return ChildCall(
        key=_key(activation, index), item_index=index, request=request.model_dump(mode="json")
    )


def agent_item(call: ChildCall, source: dict[str, Any] | None = None) -> dict[str, Any]:
    """An agent node's output item for a succeeded child: exactly ``{answer, data, files, run}``,
    plus ``source`` when the node keeps the item it was given.

    ``files`` are the child's files as ``FileRef``s, which its run end recorded (M18's
    ``get_file`` under the child's own credential, OpenAgenticFramework#37). A child whose run end
    could not look one up names it by id only; it is still carried under ``$file``, the key
    ``oaf.read_file`` reads, and the parent's box may read it (M18 rule 7)."""
    output = call.output or {}
    recorded = [f for f in output.get("files") or [] if isinstance(f, dict)]
    by_id = {f.get("$file"): f for f in recorded}
    ids = [f for f in output.get("file_ids") or [] if isinstance(f, str)]
    files = [by_id.get(f) or {"$file": f} for f in ids]
    files += [f for f in recorded if f.get("$file") not in ids]
    item = {
        "answer": output.get("answer"),
        "data": output.get("data"),
        "files": list(files),
        "run": call.run_id,
    }
    if source is not None:
        item["source"] = source
    return item


def _refusal_message(call: ChildCall) -> str:
    return call.refused_message or f"the child run could not start: {call.refused}"


def finish_children(
    node: Node, parked: Parked
) -> tuple[dict[str, list[dict[str, Any]]], list[ItemFailure]] | None:
    """The node's outputs once every child it waits for is known, else ``None``."""
    calls = parked.children
    if not parked.awaited:
        if any(c.run_id is None and c.refused is None for c in calls):
            return None
        refused = [
            ItemFailure(c.item_index, c.refused, _refusal_message(c), {})
            for c in calls
            if c.refused is not None
        ]
        return {"main": [{"run": c.run_id} for c in calls if c.run_id is not None]}, refused
    if any(c.status not in _ENDED for c in calls):
        return None
    items: list[dict[str, Any]] = []
    failures: list[ItemFailure] = []
    # By position in the activation's ``items``, as ``ChildCall.item_index`` is. None when the node
    # keeps none, or when the version before ``sources`` parked the step.
    sources = parked.activation.sources
    for call in sorted(calls, key=lambda c: c.item_index):
        if call.refused is not None:
            failures.append(
                ItemFailure(
                    call.item_index,
                    call.refused,
                    _refusal_message(call),
                    {},
                )
            )
        elif call.status != "succeeded":
            failures.append(
                ItemFailure(
                    call.item_index,
                    "run.child_failed",
                    f"the child run {call.run_id} ended {call.status}",
                    {"run": call.run_id},
                )
            )
        elif node.kind.slug in AGENT_KINDS:
            items.append(agent_item(call, None if sources is None else sources[call.item_index]))
        else:
            produced = (call.output or {}).get("items", [])
            items.extend(dict(i) for i in produced if isinstance(i, dict))
    return {"main": items}, failures


def error_workflow_effect(interp: "Interpreter") -> Effect | None:
    """The detached error-workflow start for a failed run, or ``None`` when there is none to start:
    no error workflow pinned, a test run, or a run that is itself an error workflow (G13)."""
    g, f = interp.graph, interp.frontier
    outcome = f.outcome
    if (
        outcome is None
        or outcome.status != "failed"
        or g.error_workflow is None
        or g.test_snapshot_id is not None
        or f.test
        or f.error_workflow_run
    ):
        return None
    request = StartRunRequest(
        definition=DefinitionRef(
            kind="workflow", id=g.error_workflow.id, version=g.error_workflow.version
        ),
        input={
            "failed_run_id": interp.run.id,
            "workflow_id": g.workflow_id,
            "version": g.version,
            "node_id": outcome.failed_node,
            "error": outcome.error or {"code": outcome.reason},
        },
        parent=ParentLink(run_id=interp.run.id, awaited=False),
        idempotency_key=f"{interp.run.id}:error_workflow",
    )
    return Effect(
        kind="start_run",
        key=request.idempotency_key,
        purpose="error_workflow",
        step_id=outcome.failed_step,
        request=request.model_dump(mode="json"),
    )
