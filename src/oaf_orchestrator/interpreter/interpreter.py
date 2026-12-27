# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The workflow interpreter: start a run's frontier, run its platform steps, hand out its box steps,
and advance on each reported result (M09 section 9; design 6.8 "M9 is the interpreter").

``Interpreter`` is pure over its inputs: the frozen graph, the run scope, the evaluator and the
frontier. It reads no clock and no database and calls nothing outside this package, so the same
frontier always advances the same way (deterministic resume) and the caller decides where the
result goes. In the engine (slice 2) that caller is the lease holder, which writes the new frontier
into ``runs.program_counter`` together with the step's outcome and the events returned here, in one
transaction (ADR 0013 point 5; persist before notify).

**What advances the frontier.** An edge is resolved when its source completes (it delivered the
port's items, or the port was a branch not taken) or is skipped. A node whose inputs are all
resolved either becomes a ready activation or is skipped (``merge.py``). Ready platform activations
run in the same pass, in order; ready box activations queue for ``next_box_step``. Independent
ready nodes are therefore dispatched together, breadth first: neither branch of a fork waits for
the other to finish. The box takes one step at a time (``get_step_work`` returns the same step
until it is reported, P4S-18), so box steps of parallel branches alternate rather than overlap.

**On-error** (M09 section 9) after a node's items are known: ``stop`` fails the run naming the
step; ``continue`` appends an error item per failed item to the node's normal output; ``error_edge``
puts them on its ``error`` port. Error items follow the successful items, in input order: a per-item
node may emit any number of items for one input, so "in place" has no exact position.

**Retries and lists by reference** (oaf-orchestrator#11; ``errors.py``): a failed box step goes
back to the box as a new attempt after its node's back-off, parked as a ``timer`` without a box,
and ``on_error`` applies after the last attempt. A port the box stored through M18 travels as its
``ItemsRef``: on edges, into a box step that can take it unread, and in the run's output. A node
that would have to read it gets ``expression.limit_exceeded`` (``items_by_reference``); a list M9
itself would carry over the threshold is ``step.output_too_large``. Neither is ever kept inline.
"""

from collections import deque
from collections.abc import Iterable, Mapping
from dataclasses import replace
from typing import Any, Literal

from oaf_kernel.contracts.m08_workflows import NodeKindRef
from oaf_kernel.contracts.m09_orchestrator import (
    DEFAULT_CODE_TIMEOUT_S,
    MAX_STEP_TIMEOUT_S,
    CodeSource,
    ItemsRef,
    StepAssignment,
    StepError,
    StepResult,
)

from oaf_orchestrator.interpreter import agents, human, respond, waits
from oaf_orchestrator.interpreter.errors import (
    BY_REFERENCE,
    LIMIT_EXCEEDED,
    OUTPUT_TOO_LARGE,
    inline_bytes_of,
    list_bytes,
    over_threshold,
    retry_delay_s,
    should_retry,
)
from oaf_orchestrator.interpreter.expressions import Expressions, RunScope, Scope
from oaf_orchestrator.interpreter.frontier import (
    ISSUED_KEYS,
    Assigned,
    EdgeState,
    Effect,
    Frontier,
    Issued,
    LoopFrame,
    NodeActivation,
    Outcome,
    Parked,
    PendingError,
    SkipReason,
    step_id_for,
)
from oaf_orchestrator.interpreter.graph import Graph, Node, is_box_kind
from oaf_orchestrator.interpreter.items import branch_port, error_item
from oaf_orchestrator.interpreter.loop import clear_section, frame_of, loop_back_ports
from oaf_orchestrator.interpreter.mapping import (
    ItemFailure,
    apply_mapping,
    resolve_settings,
    resolve_settings_by_reference,
    scope_for,
)
from oaf_orchestrator.interpreter.merge import resolve_inputs
from oaf_orchestrator.interpreter.nodes import NodeResult, run_platform_node
from oaf_orchestrator.interpreter.step_errors import not_assigned, not_assigned_details, said
from oaf_orchestrator.interpreter.step_tools import NO_TOOL, StepTool, StepToolNeeded

__all__ = ["Event", "InlineOverThreshold", "Interpreter", "StaleStep", "advance"]

Event = tuple[str, dict[str, Any]]  # (run event type, payload), written by the caller


# ``continue`` puts an error item on the node's normal output (M09 section 9). A choice node has no
# ``main``: its normal output is the port an item leaves by when no condition holds -- ``false`` for
# ``logic.if``, ``default`` for ``logic.switch`` -- so the item reaches that port's edges.
_NORMAL_PORT = {"logic.if": "false", "logic.switch": "default"}


class StaleStep(Exception):
    """A report for a step that is not the one assigned to this claim (``run.step_not_found``)."""


class InlineOverThreshold(Exception):
    """A reported port list over the threshold sent inline instead of as an ``ItemsRef``
    (M09 *Step work* rules: ``request.validation``). Nothing is advanced."""

    def __init__(self, port: str) -> None:
        super().__init__(port)
        self.port = port


class Interpreter:
    def __init__(
        self,
        graph: Graph,
        run: RunScope,
        exprs: Expressions,
        frontier: Frontier,
        *,
        item_reference_threshold_bytes: int,
    ) -> None:
        self.graph = graph
        self.run = run
        self.exprs = exprs
        self.frontier = frontier
        self.threshold = item_reference_threshold_bytes
        self.events: list[Event] = []
        #: The pending actions a commit created, to notify once the transaction has committed
        #: (persist before notify): filled by ``store.commit``, drained by its caller.
        self.notices: list[Any] = []
        # Nodes to wake, in order: what ``_resolve_out`` found, drained by ``_drain`` in a loop so
        # that neither a long chain of skips nor a loop's iterations grows the call stack. Always
        # empty between calls, so it is not part of the frontier.
        self._wake: deque[tuple[str, bool]] = deque()
        self._draining = False

    # ------------------------------------------------------------ entry points

    @classmethod
    def start(
        cls,
        graph: Graph,
        run: RunScope,
        exprs: Expressions,
        input_items: list[dict[str, Any]],
        *,
        entry_node: str | None = None,
        item_reference_threshold_bytes: int,
        error_workflow_run: bool = False,
        test: bool = False,
    ) -> "Interpreter":
        """A new run's frontier: the entry trigger activated with the run's input items; every
        other node with no inputs (another trigger) resolved as not run, so nothing waits on it.

        ``entry_node`` is the trigger node the caller chose (M09 section 9 *Entry node*); one that
        is not a trigger node of this graph fails the run ``no_entry_trigger`` and never starts a
        different branch. ``None`` is the graph's first trigger node."""
        interp = cls(
            graph,
            run,
            exprs,
            Frontier(
                error_workflow_run=error_workflow_run,
                test=test or graph.test_snapshot_id is not None,
            ),
            item_reference_threshold_bytes=item_reference_threshold_bytes,
        )
        entries = graph.entry_nodes()
        entry = entry_node or (entries[0].id if entries else None)
        if entry is None or entry not in {n.id for n in entries}:
            interp._finish("failed", reason="no_entry_trigger")
            return interp
        for node in graph.nodes:
            if node.id != entry and not graph.incoming(node.id):
                interp._resolve_out(node.id, skipped=True)
        interp._activate(entry, [dict(i) for i in input_items], [])
        interp.pump()
        return interp

    def pump(self) -> None:
        """Run every ready platform activation, and those they make ready, in order."""
        while self.frontier.ready and self.frontier.outcome is None:
            activation = self.frontier.ready.pop(0)
            self._run_platform(activation)
        self._maybe_finish()

    def next_box_step(
        self,
        fencing: int,
        key: str | None = None,
        tools: Mapping[str, StepTool] | None = None,
    ) -> StepAssignment | None:
        """The box step for this claim: what this ``key`` was already answered at this generation
        (even once that step is reported), the one already assigned to the claim (a repeat answers
        the same), the unreported one of an earlier claim as a new attempt, or the next queued.

        ``tools`` is each tool node's answer by node id (``step_tools.py``); a tool node that is
        next and not in it is ``StepToolNeeded``, before anything changes. A refused one is never
        handed out: the step ends by its ``on_error`` and the next step is looked for."""
        issued = self.frontier.issued
        if key is not None:
            seen = issued.get(key)
            if seen is not None and seen.fencing == fencing:
                return self._stored(seen.assignment)
        step = self._next_box_step(fencing, tools or {})
        if key is not None and step is not None:
            for old in [k for k, v in issued.items() if v.fencing != fencing]:
                del issued[old]
            issued[key] = Issued(fencing=fencing, assignment=step.model_dump(mode="json"))
            while len(issued) > ISSUED_KEYS:
                del issued[next(iter(issued))]
        return step

    def _next_box_step(self, fencing: int, tools: Mapping[str, StepTool]) -> StepAssignment | None:
        while True:
            held = self.frontier.assigned
            if held is not None and held.fencing == fencing:
                given = self._already_given(held)
                if given is not None:
                    return given
                activation = held.activation
            elif held is not None:
                activation = held.activation.model_copy(
                    update={"attempt": held.activation.attempt + 1}
                )
            elif not self.frontier.box_queue or self.frontier.outcome is not None:
                return None
            else:
                activation = self.frontier.box_queue[0]
            tool = self._step_tool(activation.node_id, tools)
            if held is None:
                self.frontier.box_queue.pop(0)
                self.events.append(("run.step.started", self._started(activation)))
            if tool.refusal is None:
                self.frontier.assigned = Assigned(fencing=fencing, activation=activation)
                return self._assignment(activation, tool)
            self.frontier.assigned = None
            self._end_failed(activation, tool.refusal)

    def _already_given(self, held: Assigned) -> StepAssignment | None:
        """The assignment this claim was already given for the step it holds, exactly as it was: a
        repeat under another key asks nobody again and cannot differ."""
        for one in self.frontier.issued.values():
            given = one.assignment
            if (one.fencing, given.get("step_id"), given.get("attempt")) == (
                held.fencing,
                held.activation.step_id,
                held.activation.attempt,
            ):
                return self._stored(given)
        return None

    def _stored(self, given: Mapping[str, Any]) -> StepAssignment:
        """An assignment the frontier kept, to answer again. One kept by a version from before
        ``connection_id`` has no such key: the node of the run's own graph says it here, as it does
        for a new one, and the routes kept beside it are checked against that."""
        named = {"connection_id": self.graph.connection_of(given["node_id"])}
        return StepAssignment.model_validate({**named, **given})

    def _step_tool(self, node_id: str, tools: Mapping[str, StepTool]) -> StepTool:
        if self.graph.tool_pin(node_id) is None:
            return NO_TOOL
        tool = tools.get(node_id)
        if tool is None:
            raise StepToolNeeded(node_id)
        return tool

    def _end_failed(self, activation: NodeActivation, error: StepError) -> None:
        """The whole step failed with ``error``: every item of it, by the node's ``on_error``."""
        node = self.graph.node(activation.node_id)
        failures = [
            self._step_failure(activation, i, error) for i in range(max(len(activation.items), 1))
        ]
        self._complete(node, activation, NodeResult(failures=failures))
        self.pump()

    def _step_failure(
        self, activation: NodeActivation, position: int, error: StepError
    ) -> ItemFailure:
        node = self.graph.node(activation.node_id)
        details = not_assigned_details(error, self.graph.connection_of(node.id))
        return ItemFailure(position, error.code, said(error, node.kind), {}, details)

    @staticmethod
    def _started(activation: NodeActivation) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "step_id": activation.step_id,
            "node_id": activation.node_id,
            "attempt": activation.attempt,
            "input": activation.items,
        }
        if activation.items_ref is not None:
            payload["input_ref"] = activation.items_ref.model_dump(mode="json")
        return payload

    def report(self, step_id: str, fencing: int, result: StepResult) -> None:
        """Advance on a box step's result. Only the step assigned to this claim is accepted."""
        held = self.frontier.assigned
        if held is None or held.fencing != fencing or held.activation.step_id != step_id:
            raise StaleStep(step_id)
        if result.status != "limit_hit":
            # M09 *Step work* rules: a port over the threshold comes by reference, or not at all.
            for port, items in result.outputs.items():
                if not isinstance(items, ItemsRef) and over_threshold(list(items), self.threshold):
                    raise InlineOverThreshold(port)
        self.frontier.assigned = None
        activation = held.activation
        node = self.graph.node(activation.node_id)
        if result.status == "limit_hit":
            self._finish("timed_out", reason="limit_hit", failed_step=step_id)
            return
        # M09 amended 2026-11-29 (OpenAgenticFramework#671) item 3: a refused secret is not retried
        # by itself, whatever else failed in the same step; ``on_error`` applies at once.
        refused = any(not_assigned(e) for e in (result.error, *result.item_errors))
        if (
            result.status == "failed"
            and not refused
            and should_retry(node.retry, activation.retries)
        ):
            self._retry_later(node, activation, result)
            self.pump()
            return
        if result.error is not None:
            self._end_failed(activation, result.error)
            return
        outputs: dict[str, list[dict[str, Any]]] = {}
        refs: dict[str, ItemsRef] = {}
        for port, items in result.outputs.items():
            if isinstance(items, ItemsRef):
                refs[port] = items  # held as the reference, never read back (P4S-17)
            else:
                outputs[port] = list(items)
        # Box positions here; ``_complete`` names them by input index.
        failures = [
            self._step_failure(activation, e.item_index or 0, e) for e in result.item_errors
        ]
        self._complete(node, activation, NodeResult(outputs=outputs, failures=failures, refs=refs))
        self.pump()

    def _retry_later(self, node: Node, activation: NodeActivation, result: StepResult) -> None:
        """A failed attempt with retries left (P4S-4): the attempt is recorded failed with
        ``will_retry``, and the step parks as a ``timer`` for the back-off -- no box while it waits
        -- after which ``wait_due`` gives it to the box again as its next attempt."""
        first = result.error or result.item_errors[0]
        self.events.append(
            (
                "run.step.failed",
                {
                    "step_id": activation.step_id,
                    "node_id": node.id,
                    "attempt": activation.attempt,
                    "error": {"code": first.code, "message": said(first, node.kind)},
                    "will_retry": True,
                },
            )
        )
        delay = retry_delay_s(node.retry, activation.retries)
        again = activation.model_copy(update={"retries": activation.retries + 1})
        key = f"{activation.step_id}:{activation.attempt}:retry"
        self._park(
            Parked(activation=again, kind="timer", wait_key=key, retry=True),
            [Effect(kind="timer", key=key, step_id=activation.step_id, for_s=delay)],
        )

    # ------------------------------------------------------------ activation

    def _activate(
        self,
        node_id: str,
        items: list[dict[str, Any]],
        errors: list[PendingError],
        item_indexes: list[int] | None = None,
        *,
        items_ref: ItemsRef | None = None,
        refused: str | None = None,
        sources: list[dict[str, Any]] | None = None,
    ) -> None:
        """A node's activation. ``items_ref``: a box node given its input by reference.
        ``sources``: each item before its edge's mapping, for an agent node that keeps them.
        ``refused``: the node cannot take what it was given (``errors.py``), so it ends by its
        ``on_error`` without running."""
        self.frontier.seq += 1
        activation = NodeActivation(
            step_id=step_id_for(self.run.id, self.frontier.seq),
            node_id=node_id,
            items=items,
            errors=errors,
            item_indexes=item_indexes,
            items_ref=items_ref,
            sources=sources,
        )
        node = self.graph.node(node_id)
        if refused is None and items_ref is None and over_threshold(items, self.threshold):
            refused = OUTPUT_TOO_LARGE
        if refused is not None:
            self._refuse(node, activation, refused)
            return
        if items_ref is not None:
            self._queue_box_by_reference(node, activation)
            return
        if not is_box_kind(node.kind.slug):
            self.frontier.ready.append(activation)
            return
        self._queue_box(activation)
        if activation.errors and (not activation.items or node.on_error == "stop"):
            # Every item failed before the box, or one did under ``stop``: the node fails (or
            # completes with only error items) before the box is given anything.
            self._complete(node, activation, NodeResult())
            return
        self.frontier.box_queue.append(activation)

    def _scope(self) -> Scope:
        outputs = self.frontier.outputs
        if self.frontier.output_refs:
            # ``node.<id>`` of a node whose output is held by reference is not offered: its inline
            # part alone would read as the whole (P4S-17).
            outputs = {k: v for k, v in outputs.items() if k not in self.frontier.output_refs}
        return scope_for(self.run, self.graph.settings.vars, outputs)

    def _pending(self, node_id: str) -> bool:
        f = self.frontier
        held = [] if f.assigned is None else [f.assigned.activation]
        parked = [p.activation for p in f.parked]
        return node_id in f.states or any(
            a.node_id == node_id for a in (*f.ready, *f.box_queue, *held, *parked)
        )

    def _on_inputs_resolved(self, node_id: str) -> None:
        if self._pending(node_id):
            return  # already ran, skipped or waiting to run in this pass
        node = self.graph.node(node_id)
        ports = frozenset({"main"}) if node.kind.slug == "logic.loop" else None
        inputs = resolve_inputs(self.graph, self.frontier, node_id, ports)
        if inputs is None or self.frontier.outcome is not None:
            return
        if inputs.skip_reason is not None:
            self._skip(node_id, inputs.skip_reason)
            return
        refs = [r for r in inputs.refs if r is not None]
        if refs:
            (edge, inline), ref = inputs.delivered[0], inputs.refs[0]
            takes_it = (
                is_box_kind(node.kind.slug)
                and len(inputs.delivered) == 1
                and ref is not None
                and not inline
                and edge.mapping is None
            )
            if takes_it:
                self._activate(node_id, [], [], items_ref=ref)
            else:
                # Mapping it, evaluating over it, or appending to it all need the items, which M9
                # never reads back (P4S-17): the node ends by its on_error, unrun.
                self._activate(node_id, [], [], refused=LIMIT_EXCEEDED)
            return
        items: list[dict[str, Any]] = []
        indexes: list[int] = []
        errors: list[PendingError] = []
        sources: list[dict[str, Any]] | None = [] if agents.keeps_source(node) else None
        offset = 0  # input indexes run across the delivering edges, in port order
        for edge, delivered in inputs.delivered:
            mapped, failures = apply_mapping(self.exprs, edge, delivered, self._scope())
            failed = {f.item_index for f in failures}
            items.extend(mapped)
            indexes.extend(offset + i for i in range(len(delivered)) if i not in failed)
            if sources is not None:
                sources.extend(dict(d) for i, d in enumerate(delivered) if i not in failed)
            errors.extend(
                PendingError(item_index=offset + f.item_index, code=f.code, message=f.message)
                for f in failures
            )
            offset += len(delivered)
        if not items and not errors and not node.always_run:
            self._skip(node_id, "no_items")
            return
        self._activate(node_id, items, errors, None if not errors else indexes, sources=sources)

    # ------------------------------------------------------------ running a node

    def _started_platform(self, activation: NodeActivation) -> None:
        self.events.append(
            (
                "run.step.started",
                {
                    "step_id": activation.step_id,
                    "node_id": activation.node_id,
                    "attempt": activation.attempt,
                    "input": activation.items,
                },
            )
        )

    def _run_platform(self, activation: NodeActivation) -> None:
        node = self.graph.node(activation.node_id)
        slug = node.kind.slug
        if slug == respond.KIND:
            # Before ``started``: a responder after the first is a skip, which is its own row.
            respond.respond(self, node, activation)
            return
        self._started_platform(activation)
        if slug in agents.KINDS:
            agents.start(self, node, activation)
            return
        if slug in waits.KINDS:
            waits.start(self, node, activation)
            return
        if slug in human.KINDS:
            human.start(self, node, activation)
            return
        if slug == "logic.loop":
            self._start_loop(node, activation)
            return
        settings, failures = resolve_settings(self.exprs, node, activation.items, self._scope())
        failed = {f.item_index for f in failures}
        resolved_indexes = [i for i in range(len(activation.items)) if i not in failed]
        if node.mode == "all_items" and failures:
            result = NodeResult(failures=failures)
        else:
            result = run_platform_node(
                slug,
                activation.items,
                settings,
                resolved_indexes,
                case_count=len(node.settings.get("cases") or []),
            )
            result.failures = failures
        if result.stop_message is not None:
            self._fail_at(activation, "stop_error", message=result.stop_message)
            return
        self._complete(node, activation, result)

    # ------------------------------------------------------------ parked steps (Task 3b)

    def _resolved(
        self, node: Node, items: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]] | dict[str, Any], list[ItemFailure]]:
        return resolve_settings(self.exprs, node, items, self._scope())

    @staticmethod
    def _pending_errors(failures: list[ItemFailure]) -> list[PendingError]:
        return [
            PendingError(item_index=f.item_index, code=f.code, message=f.message) for f in failures
        ]

    def _complete_platform(
        self,
        node: Node,
        activation: NodeActivation,
        outputs: dict[str, list[dict[str, Any]]],
        failures: list[ItemFailure],
    ) -> None:
        self._complete(node, activation, NodeResult(outputs=outputs, failures=failures))

    def _park(self, parked: Parked, effects: list[Effect]) -> None:
        """A platform step that waits without a box: held in the frontier with what the caller
        must do (start its children, write its wait) in the transaction that stores it."""
        self.frontier.parked.append(parked)
        self.frontier.effects.extend(effects)
        self.events.append(
            (
                "run.step.waiting",
                {
                    "step_id": parked.activation.step_id,
                    "node_id": parked.activation.node_id,
                    "kind": parked.kind,
                },
            )
        )

    def _unpark(
        self, parked: Parked, outputs: dict[str, list[dict[str, Any]]], failures: list[ItemFailure]
    ) -> None:
        self.frontier.parked.remove(parked)
        node = self.graph.node(parked.activation.node_id)
        self._complete(node, parked.activation, NodeResult(outputs=outputs, failures=failures))
        self.pump()

    def children_started(self, started: dict[str, str]) -> None:
        """The caller started the runs of this frontier's ``start_run`` effects: idempotency key ->
        run id. A detached sub-workflow completes now with ``{run}``."""
        for parked in list(self.frontier.parked):
            for call in parked.children:
                if call.key in started:
                    call.run_id = started[call.key]
            if parked.kind == "children" and self.frontier.outcome is None:
                done = agents.finish_children(self.graph.node(parked.activation.node_id), parked)
                if done is not None:
                    self._unpark(parked, *done)

    def children_refused(
        self, refused: dict[str, str], messages: dict[str, str] | None = None
    ) -> None:
        """M9 refused the starts of these ``start_run`` effects' children (idempotency key ->
        code; no run was created): each item fails with its code, through the node's
        ``on_error``, once the step's other children are known. Every refusal is recorded before
        any step completes, so a step that ends the run cannot hide a later one. ``messages``:
        the step error's text for a refusal that names what to fix, by the same key."""
        for parked in self.frontier.parked:
            for call in parked.children:
                if call.key in refused and call.run_id is None:
                    call.refused, call.status = refused[call.key], "failed"
                    call.refused_message = (messages or {}).get(call.key)
        for parked in list(self.frontier.parked):
            if parked.kind == "children" and self.frontier.outcome is None:
                done = agents.finish_children(self.graph.node(parked.activation.node_id), parked)
                if done is not None:
                    self._unpark(parked, *done)

    def child_ended(self, run_id: str, status: str, output: dict[str, Any] | None) -> bool:
        """An awaited child run ended. False when no parked step waits for that run."""
        for parked in list(self.frontier.parked):
            for call in parked.children:
                if call.run_id == run_id and parked.awaited and call.status is None:
                    call.status = status
                    call.output = output
                    if output is not None:
                        named = [f for f in output.get("file_ids") or [] if isinstance(f, str)]
                        self.frontier.child_file_ids = _unique(
                            [*self.frontier.child_file_ids, *named, *_file_ids(output)]
                        )
                    done = agents.finish_children(
                        self.graph.node(parked.activation.node_id), parked
                    )
                    if done is not None and self.frontier.outcome is None:
                        self._unpark(parked, *done)
                    return True
        return False

    def wait_due(self, wait_key: str) -> bool:
        """``oaf.enqueue_due_waits()`` woke this timer. Once: a second wake finds nothing."""
        for parked in list(self.frontier.parked):
            if parked.kind == "timer" and parked.wait_key == wait_key:
                if parked.retry:
                    # The back-off is over: the same step, its next attempt, back to the box.
                    self.frontier.parked.remove(parked)
                    activation = parked.activation
                    again = activation.model_copy(update={"attempt": activation.attempt + 1})
                    self.frontier.box_queue.append(again)
                    self.pump()
                    return True
                self._unpark(parked, {"main": [dict(i) for i in parked.activation.items]}, [])
                return True
        return False

    def event_received(self, event_key: str, payload: Any, *, wait_key: str | None = None) -> bool:
        """``sendRunInput`` with ``event_key``: resumes the event wait with exactly that key, and
        nothing else (P4S-19). ``wait_key`` names the one parked step when the caller knows which
        wait the input resolved."""
        for parked in list(self.frontier.parked):
            if (
                parked.kind == "event"
                and parked.event_key == event_key
                and (wait_key is None or parked.wait_key == wait_key)
            ):
                items = waits.with_event(parked.activation.items, payload)
                self._unpark(parked, {"main": items}, [])
                return True
        return False

    def action_answered(
        self,
        key: str,
        decision: str,
        *,
        comment: str | None = None,
        by: dict[str, Any] | None = None,
        values: dict[str, Any] | None = None,
    ) -> bool:
        """A pending action a human node asked was answered (Task 5): ``decision`` is
        ``approved``, ``rejected`` or ``submitted``, or ``timed_out`` for a ``fail_run``
        deadline. The step completes once every one of its actions is answered. Once: an answered
        ask is not answered again, and a completed step has left ``parked``."""
        for parked in list(self.frontier.parked):
            if parked.kind != "pending_action":
                continue
            for ask in parked.asks:
                if ask.key != key:
                    continue
                if ask.decision is not None or self.frontier.outcome is not None:
                    return False
                ask.decision = decision
                ask.comment = comment
                ask.by = by
                ask.values = values
                if any(a.decision is None for a in parked.asks):
                    return True
                if any(a.decision == "timed_out" for a in parked.asks):
                    self.frontier.parked.remove(parked)
                    self._fail_at(parked.activation, "pending_action_timeout")
                    return True
                node = self.graph.node(parked.activation.node_id)
                self._unpark(parked, human.outputs_for(node, parked), [])
                return True
        return False

    def take_effects(self) -> list[Effect]:
        """The effects to perform with this frontier, cleared from it (the caller stores the
        frontier without them, in the same transaction that performs them)."""
        effects, self.frontier.effects = self.frontier.effects, []
        return effects

    def _assignment(self, activation: NodeActivation, tool: StepTool) -> StepAssignment:
        """The box step as the executor receives it: settings resolved, never an expression.
        ``tool`` is the node's own (``step_tools.py``). ``connection_id`` is read from the node of
        the published graph and never from ``tool.routes``, so the model's check that the two agree
        is a check: routes of another connection are refused here and no step is handed out."""
        node = self.graph.node(activation.node_id)
        settings: list[dict[str, Any]] | dict[str, Any] | None
        if activation.items_ref is not None:
            settings, _ = resolve_settings_by_reference(self.exprs, node, self._scope())
        else:
            settings, _ = resolve_settings(self.exprs, node, activation.items, self._scope())
        code = None
        timeout = MAX_STEP_TIMEOUT_S
        if node.kind.slug == "data.code":
            code = CodeSource(source=str(node.settings.get("source", "")))
            timeout = int(node.settings.get("timeout_s", DEFAULT_CODE_TIMEOUT_S))
        return StepAssignment(
            step_id=activation.step_id,
            node_id=node.id,
            node_kind=NodeKindRef(slug=node.kind.slug, version=node.kind.version),
            mode=node.mode,
            items=activation.items if activation.items_ref is None else activation.items_ref,
            resolved_settings=settings if settings is not None else {},
            tool=tool.pin,
            connection_id=self.graph.connection_of(node.id),
            routes=list(tool.routes),
            code=code,
            attempt=activation.attempt,
            timeout_s=timeout,
            item_reference_threshold_bytes=self.threshold,
        )

    def _queue_box_by_reference(self, node: Node, activation: NodeActivation) -> None:
        """A box node given its input by reference: its settings must resolve without the items
        (``resolve_settings_by_reference``), else it ends by its ``on_error`` unrun."""
        _, failure = resolve_settings_by_reference(self.exprs, node, self._scope())
        if failure is not None:
            self._refuse(node, activation, failure.code, failure.message)
            return
        self.frontier.box_queue.append(activation)

    def _refuse(
        self, node: Node, activation: NodeActivation, code: str, message: str | None = None
    ) -> None:
        """The node cannot take its input (``errors.py``): one error for the whole step, applied by
        its ``on_error`` -- ``stop`` fails the run naming the step, ``continue`` / ``error_edge``
        emit one error item (``item_index`` null) -- and the input is never recorded."""
        text = message or (BY_REFERENCE if code == LIMIT_EXCEEDED else code)
        activation.items, activation.errors, activation.item_indexes = [], [], None
        activation.sources = None
        self.events.append(("run.step.started", self._started(activation)))
        if node.on_error == "stop":
            self._fail_at(activation, code, message=text)
            return
        normal = _NORMAL_PORT.get(node.kind.slug, "main")
        port = "error" if node.on_error == "error_edge" else normal
        self._emit(node, activation, {port: [error_item(code, text, node.id, None)]}, {})

    def _queue_box(self, activation: NodeActivation) -> None:
        """Settings that fail for an item fail that item before the box sees it."""
        node = self.graph.node(activation.node_id)
        _, failures = resolve_settings(self.exprs, node, activation.items, self._scope())
        if not failures:
            return
        failed = {f.item_index for f in failures}
        kept = [i for i in range(len(activation.items)) if i not in failed]
        activation.errors.extend(
            PendingError(
                item_index=activation.input_index(f.item_index), code=f.code, message=f.message
            )
            for f in failures
        )
        activation.item_indexes = [activation.input_index(i) for i in kept]
        activation.items = [activation.items[i] for i in kept]

    def _complete(
        self,
        node: Node,
        activation: NodeActivation,
        result: NodeResult,
        *,
        skipped: SkipReason | None = None,
    ) -> None:
        # ``activation.errors`` are in input indexes; ``result.failures`` in positions of
        # ``activation.items``, which may be shorter.
        failures = [
            *[ItemFailure(e.item_index, e.code, e.message, {}) for e in activation.errors],
            *[replace(f, item_index=activation.input_index(f.item_index)) for f in result.failures],
        ]
        outputs = {port: list(items) for port, items in result.outputs.items()}
        if failures:
            if node.on_error == "stop":
                # The lowest-index failed item, but a refused secret before any other
                # (OpenAgenticFramework#671): a person has to assign it, so it is the one said.
                first = min(failures, key=lambda f: (f.details is None, f.item_index))
                self._fail_at(activation, first.code, message=first.message, details=first.details)
                return
            errors = [
                error_item(f.code, f.message, node.id, f.item_index)
                for f in sorted(failures, key=lambda f: f.item_index)
            ]
            port = (
                "error"
                if node.on_error == "error_edge"
                else _NORMAL_PORT.get(node.kind.slug, "main")
            )
            outputs[port] = [*outputs.get(port, []), *errors]
        self._emit(node, activation, outputs, result.refs, skipped=skipped)

    def _emit(
        self,
        node: Node,
        activation: NodeActivation,
        outputs: dict[str, list[dict[str, Any]]],
        refs: dict[str, ItemsRef],
        *,
        skipped: SkipReason | None = None,
    ) -> None:
        """The node is done: its ports' items (inline, and by reference where the box stored
        them) go out of its edges. A port M9 would carry inline over the threshold fails the step
        instead (``step.output_too_large``): M9 cannot store a list, and never keeps one inline.

        ``skipped``: the node did nothing and says so (``run.step.skipped`` with that reason, a
        ``skipped`` state), but its items still go on: a respond node after the first (Task 5b).
        """
        emitted = [item for items in outputs.values() for item in items]
        # Measured over every port together: that one list is what the frontier's ``outputs``,
        # ``last_output`` and the step's event and row hold, however the ports split it.
        if over_threshold(emitted, self.threshold):
            self._fail_at(activation, OUTPUT_TOO_LARGE)
            return
        self.frontier.states[node.id] = "done" if skipped is None else "skipped"
        if skipped is not None:
            self.frontier.skip_reasons[node.id] = skipped
        self.frontier.outputs[node.id] = emitted
        if node.kind.slug == "output.artifact":
            saved = [i["file"] for i in emitted if isinstance(i.get("file"), dict)]
            self.frontier.artifact_file_ids = _unique(
                [*self.frontier.artifact_file_ids, *_file_ids(saved)]
            )
        self.frontier.last_output = emitted
        self.frontier.last_output_refs = list(refs.values())
        if refs:
            self.frontier.output_refs[node.id] = dict(refs)
        else:
            self.frontier.output_refs.pop(node.id, None)
        succeeded: dict[str, Any] = {
            "step_id": activation.step_id,
            "node_id": node.id,
            "attempt": activation.attempt,
            "output": emitted,
        }
        if refs:
            succeeded["output_refs"] = {p: r.model_dump(mode="json") for p, r in refs.items()}
        taken = [port for port, items in outputs.items() if items or port in refs]
        if len(taken) == 1 and not is_box_kind(node.kind.slug):
            # P4S-16 ``steps.port``: the one port a platform node sent every item out of.
            succeeded["port"] = taken[0]
        if skipped is not None:
            self.events.append(
                (
                    "run.step.skipped",
                    {"step_id": activation.step_id, "node_id": node.id, "reason": skipped},
                )
            )
        else:
            self.events.append(("run.step.succeeded", succeeded))
        self._resolve_out(node.id, outputs=outputs, refs=refs)

    def _skip(self, node_id: str, reason: SkipReason) -> None:
        self.frontier.states[node_id] = "skipped"
        self.frontier.skip_reasons[node_id] = reason
        self.frontier.seq += 1
        self.events.append(
            (
                "run.step.skipped",
                {
                    "step_id": step_id_for(self.run.id, self.frontier.seq),
                    "node_id": node_id,
                    "reason": reason,
                },
            )
        )
        self._resolve_out(node_id, skipped=True)

    def _resolve_out(
        self,
        node_id: str,
        *,
        outputs: dict[str, list[dict[str, Any]]] | None = None,
        skipped: bool = False,
        ports: Iterable[str] | None = None,
        refs: dict[str, ItemsRef] | None = None,
    ) -> None:
        """Resolve the node's outgoing edges (on ``ports``, when given) and wake their targets."""
        slug = self.graph.node(node_id).kind.slug
        wanted = None if ports is None else set(ports)
        targets: list[str] = []
        for index, edge in enumerate(self.graph.edges):
            if edge.from_node != node_id or (wanted is not None and edge.from_port not in wanted):
                continue
            state: EdgeState
            if skipped:
                state = EdgeState(status="skipped")
            else:
                items = (outputs or {}).get(edge.from_port, [])
                ref = (refs or {}).get(edge.from_port)
                if not items and ref is None and branch_port(slug, edge.from_port):
                    state = EdgeState(status="not_taken")
                else:
                    state = EdgeState(status="delivered", items=[dict(i) for i in items], ref=ref)
            self.frontier.edges[str(index)] = state
            if edge.to_node not in targets:
                targets.append(edge.to_node)
        for target in targets:
            back = self.graph.node(target).kind.slug == "logic.loop" and any(
                e.to_port == "loop_back"
                for e in self.graph.outgoing(node_id)
                if e.to_node == target
            )
            self._wake.append((target, back))
        self._drain()

    def _drain(self) -> None:
        """Wake every queued node, iteratively. A call made while draining only queues."""
        if self._draining:
            return
        self._draining = True
        try:
            while self._wake:
                target, back = self._wake.popleft()
                if self.frontier.outcome is not None:
                    self._wake.clear()
                    return
                if back:
                    self._loop_back(target)
                else:
                    self._on_inputs_resolved(target)
        finally:
            self._draining = False

    # ------------------------------------------------------------ loops

    def _start_loop(self, node: Node, activation: NodeActivation) -> None:
        items = activation.items
        # Inputs that failed their mapping into the loop follow its on_error, as any node's do.
        pending = sorted(activation.errors, key=lambda e: e.item_index)
        if pending and node.on_error == "stop":
            self._fail_at(activation, pending[0].code, message=pending[0].message)
            return
        errors = [error_item(e.code, e.message, node.id, e.item_index) for e in pending]
        trailing = errors if node.on_error == "continue" else []
        routed = errors if node.on_error == "error_edge" else []
        if not items:
            self._finish_loop(node.id, activation.step_id, trailing, errors=routed)
            return
        self.frontier.loop_stack.append(
            LoopFrame(
                node_id=node.id,
                step_id=activation.step_id,
                index=0,
                total=len(items),
                items=items,
                errors=routed,
                input_errors=trailing,
                collected_bytes=sum(inline_bytes_of(e) for e in errors),
            )
        )
        self.frontier.outputs.setdefault(node.id, [])
        clear_section(self.graph, self.frontier, node.id)
        self._resolve_out(node.id, outputs={"body": [items[0]]}, ports=["body"])

    def _loop_back(self, loop_id: str) -> None:
        frame = frame_of(self.frontier, loop_id)
        if frame is None:
            return
        inputs = resolve_inputs(self.graph, self.frontier, loop_id, loop_back_ports)
        if inputs is None:
            return
        loop = self.graph.node(loop_id)
        kept_results, kept_errors = len(frame.results), len(frame.errors)
        if any(r is not None for r in inputs.refs):
            # A body that stored its list by reference: the loop cannot collect what M9 never
            # reads back (P4S-17). One error for this iteration, by the loop's on_error.
            if loop.on_error == "stop":
                self.frontier.loop_stack.remove(frame)
                self._fail_loop(loop_id, frame.step_id, LIMIT_EXCEEDED, BY_REFERENCE)
                return
            error = error_item(LIMIT_EXCEEDED, BY_REFERENCE, loop_id, frame.index)
            (frame.results if loop.on_error == "continue" else frame.errors).append(error)
            inputs.delivered = []
        for edge, items in inputs.delivered:
            # The loop_back edge's mapping, as on every other edge (M09 section 9).
            mapped, failures = apply_mapping(self.exprs, edge, items, self._scope())
            frame.results.extend(mapped)
            if not failures:
                continue
            if loop.on_error == "stop":
                first = failures[0]
                self.frontier.loop_stack.remove(frame)
                self._fail_loop(loop_id, frame.step_id, first.code, first.message)
                return
            errors = [error_item(f.code, f.message, loop_id, frame.index) for f in failures]
            if loop.on_error == "continue":
                frame.results.extend(errors)
            else:
                frame.errors.extend(errors)
        # What this iteration added, counted now, before the frame is stored with it: a loop
        # whose collected items pass the threshold fails at this iteration, never kept inline.
        added = [*frame.results[kept_results:], *frame.errors[kept_errors:]]
        frame.collected_bytes += sum(inline_bytes_of(i) for i in added)
        count = len(frame.results) + len(frame.errors) + len(frame.input_errors)
        if list_bytes(frame.collected_bytes, count) > self.threshold:
            self.frontier.loop_stack.remove(frame)
            self._fail_loop(loop_id, frame.step_id, OUTPUT_TOO_LARGE, OUTPUT_TOO_LARGE)
            return
        frame.index += 1
        if frame.index < frame.total:
            clear_section(self.graph, self.frontier, loop_id)
            self._resolve_out(loop_id, outputs={"body": [frame.items[frame.index]]}, ports=["body"])
            return
        self.frontier.loop_stack.remove(frame)
        results = [*frame.results, *frame.input_errors]
        self._finish_loop(loop_id, frame.step_id, results, iterated=True, errors=frame.errors)

    def _finish_loop(
        self,
        loop_id: str,
        step_id: str | None,
        results: list[dict[str, Any]],
        *,
        iterated: bool = False,
        errors: list[dict[str, Any]] | None = None,
    ) -> None:
        """The collected results out of ``done``; a loop that never iterated also resolves
        ``body`` as not taken, so the inner section is skipped rather than left waiting."""
        if over_threshold([*results, *(errors or [])], self.threshold):
            self._fail_loop(loop_id, step_id, OUTPUT_TOO_LARGE, OUTPUT_TOO_LARGE)
            return
        self.frontier.states[loop_id] = "done"
        self.frontier.outputs[loop_id] = list(results)
        self.frontier.last_output = list(results)
        self.frontier.last_output_refs = []
        self.events.append(
            ("run.step.succeeded", {"step_id": step_id, "node_id": loop_id, "output": results})
        )
        ports = ["done", "error"] if iterated else ["done", "body", "error"]
        outputs = {"done": results, "error": list(errors or [])}
        self._resolve_out(loop_id, outputs=outputs, ports=ports)

    def _fail_loop(self, loop_id: str, step_id: str | None, code: str, message: str) -> None:
        self.frontier.states[loop_id] = "failed"
        self.events.append(
            (
                "run.step.failed",
                {
                    "step_id": step_id,
                    "error": {"code": code, "message": message},
                    "will_retry": False,
                },
            )
        )
        self._finish("failed", reason=code, failed_step=step_id)

    # ------------------------------------------------------------ the run's end

    def _fail_at(
        self,
        activation: NodeActivation,
        reason: str,
        *,
        message: str | None = None,
        details: Mapping[str, str] | None = None,
    ) -> None:
        self.frontier.states[activation.node_id] = "failed"
        payload: dict[str, Any] = {
            "step_id": activation.step_id,
            "attempt": activation.attempt,
            "error": {"code": reason},
            "will_retry": False,
        }
        if message:
            payload["error"]["message"] = message
        # What an error workflow is told is the code and the message, as before.
        told = dict(payload["error"])
        if details:
            payload["error"]["details"] = dict(details)
        self.events.append(("run.step.failed", payload))
        self._finish(
            "failed",
            reason=reason,
            failed_step=activation.step_id,
            failed_node=activation.node_id,
            error=told,
        )

    def _finish(
        self,
        status: Literal["succeeded", "failed", "timed_out"],
        *,
        reason: str | None = None,
        failed_step: str | None = None,
        failed_node: str | None = None,
        error: dict[str, Any] | None = None,
    ) -> None:
        if self.frontier.outcome is not None:
            return
        output: dict[str, Any] | None = None
        if status == "succeeded":
            output = {"items": self.frontier.last_output}
            if self.frontier.last_output_refs:
                # The last node's lists the box stored: the run's output names them (P4S-17).
                output["items_refs"] = [
                    r.model_dump(mode="json") for r in self.frontier.last_output_refs
                ]
            # M09 section 4: the files the run made, each once, in the order they were saved.
            children = set(self.frontier.child_file_ids)
            file_ids = [
                f
                for f in _unique(
                    [*self.frontier.artifact_file_ids, *_file_ids(self.frontier.last_output)]
                )
                if f not in children
            ]
            if file_ids:
                output["file_ids"] = file_ids
        self.frontier.outcome = Outcome(
            status=status,
            reason=reason,
            failed_step=failed_step,
            output=output,
            failed_node=failed_node,
            error=error,
        )
        self.frontier.ready.clear()
        self.frontier.box_queue.clear()
        # A finished run starts nothing for the steps it clears: their child starts and waits,
        # not yet performed, are dropped with them.
        cleared = {p.activation.step_id for p in self.frontier.parked}
        self.frontier.effects = [e for e in self.frontier.effects if e.step_id not in cleared]
        self.frontier.parked.clear()
        started_error_workflow = agents.error_workflow_effect(self)
        if started_error_workflow is not None:
            self.frontier.effects.append(started_error_workflow)

    def _maybe_finish(self) -> None:
        f = self.frontier
        if f.outcome is None and not f.ready and not f.box_queue and f.assigned is None:
            if not f.loop_stack and not f.parked:
                self._finish("succeeded")


def _file_ids(value: Any) -> list[str]:
    """Every file ``value`` names by a ``FileRef`` (``{"$file": ...}``), at any depth, in order."""
    if isinstance(value, dict):
        own = value.get("$file")
        found = [own] if isinstance(own, str) else []
        return found + [f for v in value.values() for f in _file_ids(v)]
    if isinstance(value, list):
        return [f for v in value for f in _file_ids(v)]
    return []


def _unique(ids: list[str]) -> list[str]:
    return list(dict.fromkeys(ids))


def advance(
    graph: Graph,
    run: RunScope,
    exprs: Expressions,
    frontier: Frontier,
    step_id: str,
    fencing: int,
    result: StepResult,
    *,
    item_reference_threshold_bytes: int,
) -> tuple[Frontier, list[Event]]:
    """Pure over the frontier (the issue's ``advance``): the frontier after this step's result,
    and the events to write with it in the same transaction. The input frontier is not changed."""
    interp = Interpreter(
        graph,
        run,
        exprs,
        frontier.model_copy(deep=True),
        item_reference_threshold_bytes=item_reference_threshold_bytes,
    )
    interp.report(step_id, fencing, result)
    return interp.frontier, interp.events
