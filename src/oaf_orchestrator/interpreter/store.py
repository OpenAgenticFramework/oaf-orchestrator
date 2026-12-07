# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A workflow run's frontier in ``runs.program_counter``: loaded, advanced and written back.

The interpreter (``interpreter.py``) is pure; this module is where its frontier meets the run row.
Every writer goes through ``commit``, and every caller of ``commit`` already holds the run's row
lock and has checked, in a separate statement after the lock, that its claim's lease is live on the
database's clock and its generation is the run's (ADR 0013; ``RunService._box_step_claim`` and the
worker's ``_workflow_pass``). So a frontier is only ever advanced by the lease holder, and the new
frontier, the step events it produced and -- once the frontier has an outcome -- the events that
end the engine's part of the run are **one transaction** (ADR 0013 point 5; persist before
notify). A transaction that rolls back leaves the old frontier and no event.

**How the run ends.** When a pass gives the frontier an outcome, ``commit`` writes the engine's
terminal report in the same transaction: ``run.output.produced`` and ``run.engine.finished`` for a
success, ``run.engine.failed`` (with the failing step) for a failure, ``run.limit.reached`` for a
step that hit its limit. These are exactly the events the worker's ``advance`` already decides on
for an agent's or a diagnostic box, so a workflow run ends through the same run-end order (rule 3)
whether its last step ran on the platform or in a box.

**Version pinning.** The frozen graph is always the run's own pin: ``runs.definition_version`` (or
the test snapshot), read again at every claim and every step report. An in-flight run never reads
the workflow's current version.
"""

import json
from dataclasses import dataclass
from typing import Any, Protocol

from oaf_kernel.context import Actor, TenantContext
from oaf_kernel.contracts.m08_workflows import FrozenWorkflow, WorkflowVersionRef
from oaf_kernel.contracts.m09_orchestrator import RunEventIn
from oaf_kernel.ids import from_uuid, new_id, to_uuid
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from oaf_orchestrator.events import insert_events
from oaf_orchestrator.interpreter.expressions import (
    LANGUAGE_VERSION,
    CelExpressionLibrary,
    Expressions,
    RunScope,
)
from oaf_orchestrator.interpreter.frontier import Ask, Frontier, Outcome, Parked
from oaf_orchestrator.interpreter.graph import Graph
from oaf_orchestrator.interpreter.interpreter import Event, Interpreter
from oaf_orchestrator.ports import Workflows

__all__ = [
    "ITEM_LIST_ENTRIES",
    "Notice",
    "WorkflowState",
    "commit",
    "parked_on_waits",
    "end_events",
    "expressions",
    "input_items",
    "interpreter_for",
    "load_state",
    "read_frozen",
    "record_steps",
    "wake_children",
    "wake_events",
    "wake_timers",
    "wake_waits",
    "ChildStarter",
]

MB = 1_048_576

#: Read under the caller's row lock (the caller took it first), so the frontier read is the one
#: the lock protects. The tenant is the wall's.
_STATE = text(
    """
    SELECT program_counter, definition_kind, definition_id, definition_version, test_snapshot_id,
           started_at, input, trigger, summary_only, test, parent_run_id, error_workflow_of
      FROM m09_orchestrator.runs
     WHERE id = :id
    """
)
# P4S-17: the tenant's setting, or the contract's default when the tenant never set one.
_THRESHOLD = text("SELECT item_reference_threshold_mb FROM m09_orchestrator.run_settings")
_SAVE = text(
    """
    UPDATE m09_orchestrator.runs SET program_counter = CAST(:pc AS jsonb)
     WHERE id = :id AND fencing = :fencing
       AND status NOT IN ('succeeded', 'failed', 'cancelled', 'timed_out')
    """
)

# The step records (0003r, contract M9 section 1 ``steps``), written from the same events in the
# same transaction. A row is keyed by the step and its attempt; a summary-only run keeps no items.
# ``seq`` (0003y) is the row's place in its run, one more than the run's highest, given once here
# and never changed: every caller holds the run's row lock, and ``steps_seq_per_run`` refuses a
# second row in the same place rather than let two share it.
_NEXT_SEQ = (
    "(SELECT COALESCE(max(n.seq), 0) + 1 FROM m09_orchestrator.steps AS n WHERE n.run_id = :run)"
)
_STEP_STARTED = text(
    f"""
    INSERT INTO m09_orchestrator.steps
         (tenant_id, run_id, step_id, attempt, node_id, status, input, seq)
    VALUES ((SELECT oaf.current_tenant()), :run, :step, :attempt, :node, 'running',
            CAST(:input AS jsonb), {_NEXT_SEQ})
    ON CONFLICT (tenant_id, run_id, step_id, attempt) DO NOTHING
    """
)
_STEP_ENDED = text(
    """
    UPDATE m09_orchestrator.steps
       SET status = :status, ended_at = clock_timestamp(), output = CAST(:output AS jsonb),
           output_file_id = :output_file_id, output_refs = CAST(:output_refs AS jsonb),
           error = CAST(:error AS jsonb), port = :port
     WHERE run_id = :run AND step_id = :step AND attempt = :attempt AND status = 'running'
    """
)
_STEP_SKIPPED = text(
    f"""
    INSERT INTO m09_orchestrator.steps
         (tenant_id, run_id, step_id, attempt, node_id, status, skip_reason, ended_at, seq)
    VALUES ((SELECT oaf.current_tenant()), :run, :step, 1, :node, 'skipped', :reason,
            clock_timestamp(), {_NEXT_SEQ})
    ON CONFLICT (tenant_id, run_id, step_id, attempt) DO NOTHING
    """
)

_ACTOR = Actor(kind="system", id="oaf-orchestrator-worker")

# Timer waits (0003s, contract M9 ``waits``): written by the lease holder in the transaction that
# stores the frontier, woken once by A15 on the wall clock. ``for_s`` is counted from this
# transaction's ``clock_timestamp()``, never from a clock the interpreter read (it reads none).
_INSERT_TIMER = text(
    """
    INSERT INTO m09_orchestrator.waits (tenant_id, id, run_id, kind, wake_at)
    VALUES ((SELECT oaf.current_tenant()), :id, :run, 'timer',
            COALESCE(CAST(:due_at AS timestamptz),
                     clock_timestamp() + CAST(:for_s AS integer) * interval '1 second'))
    """
)
# The timers A15 has resolved, among those this frontier still has parked.
_WOKEN = text(
    """
    SELECT id FROM m09_orchestrator.waits
     WHERE run_id = :run AND kind = 'timer' AND state = 'resolved' AND id = ANY(:ids)
    """
)
_NEXT_WAKE = text(
    """
    SELECT min(wake_at) FROM m09_orchestrator.waits
     WHERE run_id = :run AND kind = 'timer' AND state = 'open' AND id = ANY(:ids)
    """
)
# A run with nothing left but timers waits holding no box (M09 *Waiting*). Only from ``running``:
# the claim path moves a run with no box step to ``running`` first, and a box's report finds it
# there. A run asked to cancel is left for its lease holder to end.
_WAIT_ON_TIMERS = text(
    """
    UPDATE m09_orchestrator.runs SET status = 'waiting'
     WHERE id = :id AND fencing = :fencing AND status = 'running'
       AND status_reason IS DISTINCT FROM 'cancel_requested'
    """
)


# Event waits (0003w): written by the lease holder in the transaction that stores the frontier,
# keyed by the frontier's wait key; ``sendRunInput`` with the same ``event_key`` resolves one and
# records its input's ``seq``.
_INSERT_EVENT = text(
    """
    INSERT INTO m09_orchestrator.waits (tenant_id, id, run_id, kind, event_key, step_key)
    VALUES ((SELECT oaf.current_tenant()), :id, :run, 'event', :event_key, :key)
    """
)
# The events ``sendRunInput`` resolved, among those this frontier still has parked, with the
# input each one received.
_EVENTS_IN = text(
    """
    SELECT w.id, i.payload
      FROM m09_orchestrator.waits AS w
      JOIN m09_orchestrator.run_inputs AS i ON i.run_id = w.run_id AND i.seq = w.input_seq
     WHERE w.run_id = :run AND w.kind = 'event' AND w.state = 'resolved' AND w.id = ANY(:ids)
    """
)
# The awaited children A15 resolved (0003e step 4), among those this frontier still waits for,
# with how each ended and what it produced.
_CHILDREN_ENDED = text(
    """
    SELECT w.target_id, w.outcome, c.output
      FROM m09_orchestrator.waits AS w
      JOIN m09_orchestrator.runs AS c ON c.id = w.target_id
     WHERE w.run_id = :run AND w.kind = 'child' AND w.state = 'resolved'
       AND w.target_id = ANY(:ids)
    """
)


class ChildStarter(Protocol):
    """Performs a frontier's ``start_run`` effects in the caller's transaction
    (``oaf_orchestrator.workflow_children.WorkflowChildren``)."""

    async def perform(
        self, conn: AsyncConnection, ctx: TenantContext, run_id: str, interp: Interpreter
    ) -> bool: ...


def _written(parked: Parked) -> bool:
    """A parked step whose wait is on the database: a timer's or an event's ``waits`` row, every
    pending action a human node asked, or every awaited child it started (each with its
    ``child`` wait)."""
    if parked.kind in ("timer", "event"):
        return parked.wait_id is not None
    if parked.kind == "pending_action":
        return bool(parked.asks) and all(a.action_id is not None for a in parked.asks)
    if parked.kind == "children":
        return (
            parked.awaited
            and bool(parked.children)
            and all(c.run_id is not None or c.refused is not None for c in parked.children)
        )
    return False


def parked_on_waits(frontier: Frontier) -> bool:
    """Nothing left to run but timers and people: no outcome, nothing ready, nothing for the box,
    and every parked step a timer whose ``waits`` row is written or a human node whose pending
    actions are created. Such a run waits holding no box and no claim (M09 *Waiting*)."""
    return (
        frontier.outcome is None
        and not frontier.effects
        and not frontier.ready
        and not frontier.box_queue
        and frontier.assigned is None
        and bool(frontier.parked)
        and all(_written(p) for p in frontier.parked)
    )


# Human nodes (Task 5; 0003v): the lease holder creates each pending action in the transaction
# that stores the frontier, keyed by the ask (``ask_key``), so a resumed pass never asks twice.
# Created by the run (``created_by_kind = 'run'``): a run never answers one, and its deadline
# outcome is never ``approve`` (the table's check as well as ``human.py``'s).
_RUN_FOR_ASKS = text(
    """
    SELECT started_by_kind, started_by_id, clock_timestamp() AS now,
           COALESCE(started_at, now()) + max_run_time_s * interval '1 second' AS limit_end
      FROM m09_orchestrator.runs WHERE id = :run
    """
)
_DEADLINE = text(
    """
    SELECT COALESCE(CAST(:due_at AS timestamptz),
                    clock_timestamp() + CAST(:for_s AS integer) * interval '1 second')
    """
)
_INSERT_ASK = text(
    """
    INSERT INTO m09_orchestrator.pending_actions
         (tenant_id, id, kind, run_id, step_id, created_by_kind, created_by_run, subject,
          description, form_schema, deadline, deadline_outcome, ask_key)
    VALUES ((SELECT oaf.current_tenant()), :id, :kind, :run, :step, 'run', :run, :subject,
            :description, CAST(:form_schema AS jsonb), :deadline, :outcome, :key)
    ON CONFLICT (tenant_id, run_id, ask_key) WHERE ask_key IS NOT NULL DO NOTHING
    RETURNING id
    """
)
_ASKED = text(
    "SELECT id FROM m09_orchestrator.pending_actions WHERE run_id = :run AND ask_key = :key"
)
# The answered actions among those this frontier still waits for, read under the run's row lock.
_ANSWERED = text(
    """
    SELECT id, kind, status, comment, form_values, answered_by_kind, answered_by_actor_id,
           deadline_outcome
      FROM m09_orchestrator.pending_actions
     WHERE run_id = :run AND id = ANY(:ids) AND status <> 'open'
    """
)
_NEXT_DEADLINE = text(
    """
    SELECT min(deadline) FROM m09_orchestrator.pending_actions
     WHERE run_id = :run AND status = 'open' AND id = ANY(:ids)
    """
)


@dataclass(frozen=True)
class Notice:
    """One created pending action to send its recipients through ``M13.notify_pending_action``,
    after the transaction that created it has committed."""

    action_id: str
    kind: str
    recipients: tuple[str, ...]
    subject: str


def _recipients(request: dict[str, Any], started_by_kind: str, started_by_id: str) -> list[str]:
    """The node's recipients; else the run's starter when that is a person. The workflow's creator
    is not in the frozen version M9 reads (Gaps G14), so a run no person started notifies nobody
    and its action waits in the pending list for any permitted person."""
    named = request.get("recipients")
    if named:
        return [str(r) for r in named]
    if started_by_kind == "user":
        return [started_by_id]
    return []


async def _perform_asks(conn: AsyncConnection, run_id: str, interp: Interpreter) -> bool:
    """Create the pending action of each ``pending_action`` effect and drop the effect; ``True``
    when the frontier changed. A deadline outside ``(now, the run's time limit]`` fails the run at
    the step (``pending_action.deadline_invalid``), and nothing is asked."""
    frontier = interp.frontier
    wanted = [e for e in frontier.effects if e.kind == "pending_action"]
    if not wanted:
        return False
    frontier.effects = [e for e in frontier.effects if e.kind != "pending_action"]
    run = str(to_uuid(run_id, "run"))
    asks: dict[str, tuple[Parked, Ask]] = {
        a.key: (p, a) for p in frontier.parked if p.kind == "pending_action" for a in p.asks
    }
    row = (await conn.execute(_RUN_FOR_ASKS, {"run": run})).one()
    deadlines: dict[str, Any] = {}
    for effect in wanted:
        if effect.key not in asks or (effect.due_at is None and effect.for_s is None):
            continue
        due = (
            await conn.execute(_DEADLINE, {"due_at": effect.due_at, "for_s": effect.for_s})
        ).scalar_one()
        if not row.now < due <= row.limit_end:
            parked, _ = asks[effect.key]
            if parked in frontier.parked:
                frontier.parked.remove(parked)
                interp._fail_at(parked.activation, "pending_action.deadline_invalid")
            return True
        deadlines[effect.key] = due
    for effect in wanted:
        found = asks.get(effect.key)
        if found is None or found[1].action_id is not None:
            continue  # cleared in the same pass (the run ended), or already created
        parked, ask = found
        request = effect.request or {}
        action_id = new_id("pact")
        created = (
            await conn.execute(
                _INSERT_ASK,
                {
                    "id": str(to_uuid(action_id, "pact")),
                    "kind": request["kind"],
                    "run": run,
                    "step": parked.activation.step_id,
                    "subject": request["subject"],
                    "description": request.get("description") or "",
                    "form_schema": None
                    if request.get("form_schema") is None
                    else json.dumps(request["form_schema"]),
                    "deadline": deadlines.get(effect.key),
                    "outcome": request.get("deadline_outcome") if effect.key in deadlines else None,
                    "key": effect.key,
                },
            )
        ).scalar_one_or_none()
        if created is None:
            # Asked by an earlier pass whose frontier was not stored with its id: the same one.
            existing = (await conn.execute(_ASKED, {"run": run, "key": effect.key})).scalar_one()
            ask.action_id = from_uuid(existing, "pact")
            continue
        ask.action_id = action_id
        interp.events.append(
            (
                "run.pending_action.created",
                {"pending_action_id": action_id, "kind": request["kind"], "run_id": run_id},
            )
        )
        interp.notices.append(
            Notice(
                action_id=action_id,
                kind=request["kind"],
                recipients=tuple(_recipients(request, row.started_by_kind, row.started_by_id)),
                subject=request["subject"],
            )
        )
    return True


def _decision(row: Any) -> str | None:
    if row.status == "approved":
        return "submitted" if row.kind == "form" else "approved"
    if row.status == "rejected":
        return "rejected"
    if row.status == "expired":
        # A deadline: ``fail_run`` fails the run at the step; any other outcome is a rejection
        # (a timeout is never a yes, R25).
        return "timed_out" if row.deadline_outcome == "fail_run" else "rejected"
    return None  # cancelled: the run is ending, and its end decides


async def wake_asks(conn: AsyncConnection, run_id: str, interp: Interpreter) -> None:
    """Resume every human step whose pending actions have all been answered, under the caller's
    row lock. Once: an answered ask is never answered again, and a completed step leaves
    ``parked``."""
    ids = {
        str(to_uuid(a.action_id, "pact")): a.key
        for p in interp.frontier.parked
        if p.kind == "pending_action"
        for a in p.asks
        if a.action_id is not None and a.decision is None
    }
    if not ids:
        return
    rows = await conn.execute(_ANSWERED, {"run": str(to_uuid(run_id, "run")), "ids": list(ids)})
    for row in rows.all():
        decision = _decision(row)
        if decision is None:
            continue
        interp.action_answered(
            ids[str(row.id)],
            decision,
            comment=row.comment,
            by={"kind": row.answered_by_kind, "id": row.answered_by_actor_id},
            values=row.form_values if isinstance(row.form_values, dict) else None,
        )


async def wake_waits(conn: AsyncConnection, run_id: str, interp: Interpreter) -> None:
    """Every wait that ended while the run waited or ran another branch: timers A15 woke,
    pending actions a person or a deadline answered, awaited children that ended, and events
    ``sendRunInput`` delivered."""
    await wake_timers(conn, run_id, interp)
    await wake_asks(conn, run_id, interp)
    await wake_children(conn, run_id, interp)
    await wake_events(conn, run_id, interp)


async def wake_children(conn: AsyncConnection, run_id: str, interp: Interpreter) -> None:
    """Resume each parked step whose awaited children have all ended, under the caller's row
    lock: A15 resolved each one's ``child`` wait with its terminal status, and its output is the
    child's own (``runs.output``; ``None`` for a summary-only child). Once: an ended call is not
    ended again."""
    ids = {
        str(to_uuid(c.run_id, "run")): c.run_id
        for p in interp.frontier.parked
        if p.kind == "children" and p.awaited
        for c in p.children
        if c.run_id is not None and c.status is None
    }
    if not ids:
        return
    rows = await conn.execute(
        _CHILDREN_ENDED, {"run": str(to_uuid(run_id, "run")), "ids": list(ids)}
    )
    for row in rows.all():
        output = row.output if isinstance(row.output, dict) else None
        interp.child_ended(ids[str(row.target_id)], row.outcome, output)


async def wake_events(conn: AsyncConnection, run_id: str, interp: Interpreter) -> None:
    """Resume each parked event wait ``sendRunInput`` resolved, with the payload it received,
    under the caller's row lock. Once: a resumed step leaves ``parked``."""
    parked = {
        str(to_uuid(p.wait_id, "wait")): p
        for p in interp.frontier.parked
        if p.kind == "event" and p.wait_id is not None and p.event_key is not None
    }
    if not parked:
        return
    rows = await conn.execute(_EVENTS_IN, {"run": str(to_uuid(run_id, "run")), "ids": list(parked)})
    for row in rows.all():
        step = parked[str(row.id)]
        assert step.event_key is not None
        interp.event_received(step.event_key, row.payload, wait_key=step.wait_key)


async def _perform_events(conn: AsyncConnection, run_id: str, interp: Interpreter) -> bool:
    """Write an ``event`` wait for each ``event`` effect and drop the effect; ``True`` when the
    frontier changed."""
    frontier = interp.frontier
    wanted = [e for e in frontier.effects if e.kind == "event"]
    if not wanted:
        return False
    frontier.effects = [e for e in frontier.effects if e.kind != "event"]
    run = str(to_uuid(run_id, "run"))
    by_key = {p.wait_key: p for p in frontier.parked if p.kind == "event"}
    for effect in wanted:
        parked = by_key.get(effect.key)
        if parked is None or parked.wait_id is not None or parked.event_key is None:
            continue  # cleared in the same pass (the run ended), or already written
        wait_id = new_id("wait")
        await conn.execute(
            _INSERT_EVENT,
            {
                "id": str(to_uuid(wait_id, "wait")),
                "run": run,
                "event_key": parked.event_key,
                "key": effect.key,
            },
        )
        parked.wait_id = wait_id
    return True


async def _perform_timers(conn: AsyncConnection, run_id: str, interp: Interpreter) -> bool:
    """Write a ``waits`` row for each ``timer`` effect and drop the effect; ``True`` when the
    frontier changed. Other effects stay on the frontier for the task that performs them."""
    frontier = interp.frontier
    timers = [e for e in frontier.effects if e.kind == "timer"]
    if not timers:
        return False
    frontier.effects = [e for e in frontier.effects if e.kind != "timer"]
    run = str(to_uuid(run_id, "run"))
    by_key = {p.wait_key: p for p in frontier.parked if p.kind == "timer"}
    for effect in timers:
        parked = by_key.get(effect.key)
        if parked is None or parked.wait_id is not None:
            continue  # cleared in the same pass (the run ended), or already written
        wait_id = new_id("wait")
        await conn.execute(
            _INSERT_TIMER,
            {
                "id": str(to_uuid(wait_id, "wait")),
                "run": run,
                "due_at": effect.due_at,
                "for_s": effect.for_s,
            },
        )
        parked.wait_id = wait_id
    return True


async def wake_timers(conn: AsyncConnection, run_id: str, interp: Interpreter) -> None:
    """Resume every parked timer A15 has resolved, under the caller's row lock. Once: the
    interpreter removes a woken step from ``parked``, so a second pass finds nothing to wake."""
    ids = {
        str(to_uuid(p.wait_id, "wait")): p.wait_key
        for p in interp.frontier.parked
        if p.kind == "timer" and p.wait_id is not None and p.wait_key is not None
    }
    if not ids:
        return
    rows = await conn.execute(_WOKEN, {"run": str(to_uuid(run_id, "run")), "ids": list(ids)})
    for (woken,) in rows.all():
        interp.wait_due(ids[str(woken)])


async def _waiting_event(
    conn: AsyncConnection, run: str, run_id: str, frontier: Frontier
) -> RunEventIn:
    """``run.run.waiting`` for a run left with nothing but waits: ``wait_kind = pending_action``
    (naming the first open action, and the earliest deadline) when a person is asked, else
    ``timer`` with the earliest ``wake_at``."""
    open_asks = [
        to_uuid(a.action_id, "pact")
        for p in frontier.parked
        if p.kind == "pending_action"
        for a in p.asks
        if a.action_id is not None and a.decision is None
    ]
    payload: dict[str, Any] = {"run_id": run_id}
    children = [
        c.run_id
        for p in frontier.parked
        if p.kind == "children"
        for c in p.children
        if c.run_id is not None and c.status is None
    ]
    timers = [p.wait_id for p in frontier.parked if p.kind == "timer" and p.wait_id]
    due = None
    if open_asks:
        payload["wait_kind"] = "pending_action"
        payload["pending_action_id"] = from_uuid(open_asks[0], "pact")
        due = (
            await conn.execute(_NEXT_DEADLINE, {"run": run, "ids": [str(i) for i in open_asks]})
        ).scalar_one()
    elif children:
        payload["wait_kind"] = "child"
        payload["child_run_id"] = children[0]
    elif not timers:
        payload["wait_kind"] = "event"
    else:
        payload["wait_kind"] = "timer"
        ids = [str(to_uuid(t, "wait")) for t in timers]
        due = (await conn.execute(_NEXT_WAKE, {"run": run, "ids": ids})).scalar_one()
    if due is not None:
        payload["wake_at"] = due.isoformat()
    return RunEventIn(type="run.run.waiting", payload=payload)


def _items(value: Any, summary_only: bool) -> str | None:
    return None if summary_only or value is None else json.dumps(value)


def _input(payload: dict[str, Any], summary_only: bool) -> str | None:
    """A step's input: its items, or -- given to the box by reference (P4S-17) -- the
    ``{"items_ref": ItemsRef}`` object in their place (an object, never a list), so no step row
    holds a list over the threshold."""
    ref = payload.get("input_ref")
    if ref is not None:
        return None if summary_only else json.dumps({"items_ref": ref})
    return _items(payload.get("input"), summary_only)


def _output_file(payload: dict[str, Any], summary_only: bool) -> str | None:
    """The file of a port the box stored (``steps.output_file_id``): the first by port name when
    a step stored several; every one of them is in the event's ``output_refs``."""
    refs = payload.get("output_refs")
    if summary_only or not isinstance(refs, dict) or not refs:
        return None
    return str(refs[min(refs)]["file_id"])


def _output_refs(payload: dict[str, Any], summary_only: bool) -> str | None:
    """Every port the box stored by reference, as the event carried it (``steps.output_refs``,
    0003y): what a ``Step`` row reports for that port, with its count."""
    refs = payload.get("output_refs")
    if summary_only or not isinstance(refs, dict) or not refs:
        return None
    return json.dumps(refs)


async def record_steps(
    conn: AsyncConnection, run_id: str, events: list[Event], *, summary_only: bool
) -> None:
    """The ``steps`` rows for a pass's step events: a started step is a ``running`` row, its end
    moves that row, a skip is a row of its own."""
    run = str(to_uuid(run_id, "run"))
    for kind, payload in events:
        step = payload.get("step_id")
        if not isinstance(step, str):
            continue
        attempt = int(payload.get("attempt") or 1)
        if kind == "run.step.started":
            await conn.execute(
                _STEP_STARTED,
                {
                    "run": run,
                    "step": step,
                    "attempt": attempt,
                    "node": payload["node_id"],
                    "input": _input(payload, summary_only),
                },
            )
        elif kind in ("run.step.succeeded", "run.step.failed"):
            error = payload.get("error")
            await conn.execute(
                _STEP_ENDED,
                {
                    "run": run,
                    "step": step,
                    "attempt": attempt,
                    "status": "succeeded" if kind == "run.step.succeeded" else "failed",
                    "output": _items(payload.get("output"), summary_only),
                    "output_file_id": _output_file(payload, summary_only),
                    "output_refs": _output_refs(payload, summary_only),
                    "error": None if error is None else json.dumps(error),
                    "port": payload.get("port"),
                },
            )
        elif kind == "run.step.skipped":
            await conn.execute(
                _STEP_SKIPPED,
                {"run": run, "step": step, "node": payload["node_id"], "reason": payload["reason"]},
            )


DEFAULT_THRESHOLD_MB = 10

#: How many times one commit performs the effects a pass produced, at most: each round can only
#: follow a step the round before moved on, so a frontier needs as many as its longest chain of
#: platform steps that complete as soon as their effect is performed. Effects still left are
#: stored with the frontier and performed by the next pass: the worker runs another at once
#: (``RunWorker._workflow_pass``), and a box's next step-work call commits again.
_EFFECT_ROUNDS = 100

_LIBRARY: CelExpressionLibrary | None = None


def expressions() -> Expressions:
    """The kernel's expression library, one per process (its worker processes start on first
    use). The only evaluator: ``mapping.py`` is the only module that calls it."""
    global _LIBRARY
    if _LIBRARY is None:
        _LIBRARY = CelExpressionLibrary()
    return _LIBRARY


@dataclass(frozen=True)
class WorkflowState:
    """What one pass needs from the run row, read under the row lock."""

    frontier: Frontier | None
    definition_id: str
    definition_version: int | None
    test_snapshot_id: str | None
    scope: RunScope
    input: dict[str, Any]
    summary_only: bool
    threshold_bytes: int
    #: A test run, or a run descended from one: it starts no error workflow, and its children
    #: are test runs too.
    test: bool = False
    #: Started by another workflow run (a sub-workflow, or an error workflow): its entry is its
    #: ``trigger.workflow`` node, which receives the parent's input.
    started_by_workflow: bool = False
    #: An error workflow, or a run below one (``runs.error_workflow_of``): its failure starts none
    #: (G13, depth 1).
    error_workflow: bool = False


async def load_state(conn: AsyncConnection, run_id: str) -> WorkflowState:
    run_uuid = str(to_uuid(run_id, "run"))
    row = (await conn.execute(_STATE, {"id": run_uuid})).one()
    if row.definition_kind != "workflow":
        raise ValueError(f"run {run_id} is not a workflow run")
    mb = (await conn.execute(_THRESHOLD)).scalar_one_or_none()
    trigger = row.trigger if isinstance(row.trigger, dict) else None
    return WorkflowState(
        frontier=None
        if row.program_counter is None
        else Frontier.model_validate(row.program_counter),
        definition_id=row.definition_id,
        definition_version=row.definition_version,
        test_snapshot_id=row.test_snapshot_id,
        # Expression time is ``run.started_at`` (M09 *The interpreter*): set by the first claim and
        # never changed, so a retry an hour later evaluates exactly as the first attempt did.
        scope=RunScope(
            id=run_id,
            workflow_version=row.definition_version,
            started_at=row.started_at,
            trigger=trigger,
        ),
        input=dict(row.input or {}),
        summary_only=bool(row.summary_only),
        threshold_bytes=int(mb or DEFAULT_THRESHOLD_MB) * MB,
        test=bool(row.test),
        started_by_workflow=row.parent_run_id is not None or row.error_workflow_of is not None,
        error_workflow=row.error_workflow_of is not None,
    )


async def read_frozen(workflows: Workflows, ctx: TenantContext, state: WorkflowState) -> Graph:
    """The run's own pinned graph, read with ``ctx`` (the run's credential): its version, or a test
    run's snapshot. Never the workflow's current version."""
    frozen: FrozenWorkflow
    if state.test_snapshot_id is not None:
        frozen = await workflows.get_test_snapshot(ctx, state.test_snapshot_id)
    else:
        assert state.definition_version is not None  # the table's check: a version or a snapshot
        ref = WorkflowVersionRef(workflow_id=state.definition_id, version=state.definition_version)
        frozen = await workflows.get_frozen(ctx, ref)
    if frozen.expression_language_version != LANGUAGE_VERSION:
        raise UnsupportedLanguage(frozen.expression_language_version)
    return Graph.from_frozen(frozen)


class UnsupportedLanguage(Exception):
    """The frozen version names an expression language this build does not evaluate."""


#: The entry kinds whose input is a list of items (ruling, oaf-orchestrator#9): a ``startRun``
#: caller's or a parent workflow's ``{"items": [...]}``. Every other trigger (a webhook's body, a
#: schedule slot, a watcher's item, an email) is one item, its input as it is
#: (OpenAgenticFramework#768).
ITEM_LIST_ENTRIES = frozenset({"trigger.api", "trigger.manual", "trigger.workflow"})


def input_items(
    run_input: dict[str, Any], entry_kind: str | None, *, started_by_workflow: bool = False
) -> list[dict[str, Any]]:
    """The entry trigger's items. For an entry of ``ITEM_LIST_ENTRIES``, and for any run another
    workflow started (whose input is always the parent's ``{"items": [...]}``, even when the
    called version has no ``trigger.workflow`` node and starts at another trigger) (ruling,
    oaf-orchestrator#9): the input's ``items`` when it is a list of objects, otherwise the input
    itself as the one item. For any other entry, the input itself is the one item, whatever its
    fields hold: a webhook caller posting ``{"order_id": ..., "items": [...]}`` is one order, and
    splitting its ``items`` drops ``order_id`` and leaves nothing that sees the whole order
    (OpenAgenticFramework#768). ``entry_kind`` ``None`` (no entry node) is treated as a list."""
    items = run_input.get("items")
    splits = started_by_workflow or entry_kind is None or entry_kind in ITEM_LIST_ENTRIES
    if splits and isinstance(items, list) and all(isinstance(i, dict) for i in items):
        return [dict(i) for i in items]
    return [dict(run_input)]


def _entry_kind(graph: Graph, entry: str | None) -> str | None:
    """The kind slug of the node a run starts at (``None``: the graph's first trigger node), or
    ``None`` when there is no such trigger node (the interpreter then fails the run)."""
    for node in graph.entry_nodes():
        if entry is None or node.id == entry:
            return node.kind.slug
    return None


#: The entry of a run ``startRun`` started, in order of preference (M09 section 9 *Entry node*;
#: M08 catalogue: ``trigger.api`` is the entry of a run started by ``startRun``).
_START_RUN_ENTRIES = ("trigger.api", "trigger.manual")


def entry_node(graph: Graph, state: WorkflowState) -> str | None:
    """Where a new run starts (M09 section 9 *Entry node*; oaf-orchestrator#104):

    * a run another workflow started: its first ``trigger.workflow`` node;
    * a triggered start: the trigger reference's ``node_id``, which M9 took from M11's binding at
      the start (``RunService.start_triggered_run``), never from the input. It is returned as it
      is, so a node the version lacks fails the run in ``Interpreter.start`` rather than starting
      another branch. A trigger that names no node keeps the first trigger node (``None``);
    * any other start: the first ``trigger.api`` node, else the first ``trigger.manual`` node.

    ``None`` is the graph's first trigger node."""
    entries = graph.entry_nodes()
    if state.started_by_workflow:
        called = [n.id for n in entries if n.kind.slug == "trigger.workflow"]
        return called[0] if called else None
    trigger = state.scope.trigger
    if trigger is not None:
        node = trigger.get("node_id")
        return str(node) if node is not None else None
    for slug in _START_RUN_ENTRIES:
        found = [n.id for n in entries if n.kind.slug == slug]
        if found:
            return found[0]
    return None


def interpreter_for(graph: Graph, state: WorkflowState) -> Interpreter:
    """The run's interpreter: resumed from its frontier, or started from its input."""
    exprs = expressions()
    if state.frontier is None:
        entry = entry_node(graph, state)
        return Interpreter.start(
            graph,
            state.scope,
            exprs,
            input_items(
                state.input,
                _entry_kind(graph, entry),
                started_by_workflow=state.started_by_workflow,
            ),
            entry_node=entry,
            item_reference_threshold_bytes=state.threshold_bytes,
            error_workflow_run=state.error_workflow,
            test=state.test,
        )
    interp = Interpreter(
        graph,
        state.scope,
        exprs,
        state.frontier,
        item_reference_threshold_bytes=state.threshold_bytes,
    )
    interp.pump()
    return interp


def end_events(outcome: Outcome) -> list[RunEventIn]:
    """The engine's terminal report for a frontier that has just reached its outcome."""
    if outcome.status == "succeeded":
        return [
            RunEventIn(type="run.output.produced", payload={"output": outcome.output or {}}),
            RunEventIn(type="run.engine.finished", payload={}),
        ]
    if outcome.status == "timed_out":
        return [RunEventIn(type="run.limit.reached", payload={"limit": outcome.reason or "step"})]
    payload: dict[str, Any] = {"code": outcome.reason or "failed"}
    if outcome.failed_step is not None:
        payload["step_id"] = outcome.failed_step
    return [RunEventIn(type="run.engine.failed", payload=payload)]


def _event(event: Event) -> RunEventIn:
    kind, payload = event
    return RunEventIn(type=kind, payload=payload)


async def commit(
    conn: AsyncConnection,
    ctx: TenantContext,
    run_id: str,
    fencing: int,
    interp: Interpreter,
    *,
    ended_before: bool,
    summary_only: bool,
    children: ChildStarter | None = None,
) -> bool:
    """Write the frontier and its events in ``conn``'s transaction. ``False`` (nothing written)
    when the row is no longer at ``fencing`` or has ended. ``ended_before``: the frontier already
    had its outcome when it was loaded, so its terminal report is already in the stream.

    The frontier's timer effects are performed here, before it is stored: a ``waits`` row each.
    A frontier left with nothing but timers moves a ``running`` run to ``waiting`` with
    ``run.run.waiting`` (``wait_kind = timer``, the earliest ``wake_at``); its lease holder then
    gives the claim and any box up (the worker's park)."""
    save = {"id": str(to_uuid(run_id, "run")), "fencing": fencing}
    saved = await conn.execute(
        _SAVE, {**save, "pc": json.dumps(interp.frontier.model_dump(mode="json"))}
    )
    if saved.rowcount == 0:
        return False
    # Only once the save matched this claim: a superseded claim writes no wait and starts no
    # child. The frontier is stored again with the waits' and children's ids and without the
    # effects performed. Performing one can move the frontier on (a detached sub-workflow
    # completes as soon as its child exists, a refused start fails its item), which can ask for
    # more, so they are performed until none is left.
    performed = False
    for _ in range(_EFFECT_ROUNDS):
        changed = children is not None and await children.perform(conn, ctx, run_id, interp)
        changed = await _perform_timers(conn, run_id, interp) or changed
        changed = await _perform_events(conn, run_id, interp) or changed
        changed = await _perform_asks(conn, run_id, interp) or changed
        if not changed:
            break
        performed = True
    if performed:
        await conn.execute(
            _SAVE, {**save, "pc": json.dumps(interp.frontier.model_dump(mode="json"))}
        )
    await record_steps(conn, run_id, interp.events, summary_only=summary_only)
    events = [_event(e) for e in interp.events]
    outcome = interp.frontier.outcome
    if outcome is not None and not ended_before:
        events.extend(end_events(outcome))
    if parked_on_waits(interp.frontier):
        run = str(to_uuid(run_id, "run"))
        moved = await conn.execute(_WAIT_ON_TIMERS, {"id": run, "fencing": fencing})
        if moved.rowcount:
            events.append(await _waiting_event(conn, run, run_id, interp.frontier))
    if summary_only:
        from oaf_orchestrator.runs.service import without_data

        events = [without_data(e) for e in events]
    await insert_events(conn, ctx.tenant_id, run_id, events, _ACTOR)
    interp.events.clear()
    return True
