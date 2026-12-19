# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The statements on ``pending_actions`` that more than one caller shares.

Kept apart from the service so the run service (``cancelRun``) and the worker (a run's end) can
cancel a run's open action without importing the service that imports them. Every function runs
inside the caller's transaction, scoped to the caller's credential, so the tenant is the wall's.
"""

from typing import Any

from oaf_kernel.context import Actor
from oaf_kernel.contracts.m09_orchestrator import ConfirmedCall, PendingAction, RunEventIn
from oaf_kernel.ids import from_uuid
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from oaf_orchestrator.events import insert_events

__all__ = [
    "CANCEL_REQUESTED",
    "COLUMNS",
    "RESUMED",
    "RESUME_REQUESTED",
    "TIMEOUT_REQUESTED",
    "action_event",
    "action_view",
    "cancel_open_actions",
]

#: ``status_reason`` of a run an answer (or a deadline) put back in the queue. The worker's next
#: claim reads it to write ``run.run.resumed`` beside ``run.run.started``, and clears it.
RESUMED = "resumed"
#: The marker ``cancelRun`` writes on a claimed run (``runs/service.py`` holds the same value); kept
#: here too so this module imports nothing of the run service's.
CANCEL_REQUESTED = "cancel_requested"
#: ``status_reason`` of a waiting run whose action was answered (or whose deadline resumed it)
#: while the claim that waited still held it: the box may still be running, so the run is not
#: queued yet. The lease holder applies it at the end of its park, after the box is stopped; if
#: that worker died, A15 applies it once the lease has run out.
RESUME_REQUESTED = "resume_requested"
#: The same for a ``fail_run`` deadline: the run is failed by the park, or by A15 after the lease.
TIMEOUT_REQUESTED = "timeout_requested"

# ``tool_id`` is not a column (oaf-orchestrator#76): it is the tool of the ledger entry the action's
# ``ledger_key`` names, read in the same statement, so a ``tool_approval`` or an ``unknown_outcome``
# names its tool and a client can build the subject in its reader's language. Every other kind has
# no ledger key, so it is NULL. Each statement below names the table unaliased, which the
# correlation relies on; the ledger's own tenant wall applies to the subquery as well.
COLUMNS = """
    id, kind, run_id, step_id, created_by_kind, created_by_subject, created_by_user,
    created_by_run, ledger_key,
    confirms, content_hash, used_at, change_diff, subject, description, form_schema, deadline,
    deadline_outcome, status, answered_by_kind, answered_by_actor_kind, answered_by_actor_id,
    comment, form_values, answered_at, created_at, host, host_scope,
    (SELECT l.tool ->> 'tool_id' FROM m09_orchestrator.operation_ledger AS l
      WHERE l.tenant_id = pending_actions.tenant_id AND l.key = pending_actions.ledger_key)
      AS tool_id
"""

# A run's end, or a cancel, takes every open action of the run with it. The run is terminal, so no
# answer could resume it, and an action left open would be answerable for nothing.
_CANCEL_OPEN = text(
    """
    UPDATE m09_orchestrator.pending_actions
       SET status = 'cancelled', answered_at = now()
     WHERE run_id = :run AND status = 'open'
 RETURNING id, kind
    """
)


def action_view(row: Any) -> PendingAction:
    """One row as the contract's ``PendingAction``: every column, under its own name."""
    answered_by = (
        None
        if row.answered_by_actor_kind is None
        else Actor(kind=row.answered_by_actor_kind, id=row.answered_by_actor_id)
    )
    return PendingAction(
        id=from_uuid(row.id, "pact"),
        kind=row.kind,
        run_id=None if row.run_id is None else from_uuid(row.run_id, "run"),
        step_id=row.step_id,
        created_by_kind=row.created_by_kind,
        created_by_subject=row.created_by_subject,
        created_by_run=None if row.created_by_run is None else from_uuid(row.created_by_run, "run"),
        ledger_key=row.ledger_key,
        confirms=None if row.confirms is None else ConfirmedCall.model_validate(row.confirms),
        content_hash=row.content_hash,
        used_at=row.used_at,
        change_diff=row.change_diff,
        subject=row.subject,
        description=row.description,
        form_schema=row.form_schema,
        deadline=row.deadline,
        deadline_outcome=row.deadline_outcome,
        status=row.status,
        answered_by=answered_by,
        answered_by_kind=row.answered_by_kind,
        comment=row.comment,
        form_values=row.form_values,
        answered_at=row.answered_at,
        tool_id=row.tool_id,
    )


def action_event(verb: str, action_id: str, kind: str, run_id: str, by: Actor | None) -> RunEventIn:
    """Section 4 ``run.pending_action.<verb>``: ``pending_action_id``, ``kind``, ``run_id``,
    ``by``."""
    payload: dict[str, Any] = {"pending_action_id": action_id, "kind": kind, "run_id": run_id}
    if by is not None:
        payload["by"] = by.model_dump(mode="json")
    return RunEventIn(type=f"run.pending_action.{verb}", payload=payload)


async def cancel_open_actions(
    conn: AsyncConnection, tenant_id: str, run_uuid: str, actor: Actor
) -> int:
    """Cancel the run's open action, if any, with its ``run.pending_action.cancelled`` event.

    Called in the transaction that makes the run terminal, after the run row is locked: the lock
    order run then action is the one the answer takes, so the two cannot deadlock.
    """
    rows = (await conn.execute(_CANCEL_OPEN, {"run": run_uuid})).all()
    if not rows:
        return 0
    run_id = f"run_{run_uuid.replace('-', '')}"
    events = [
        action_event("cancelled", from_uuid(row.id, "pact"), row.kind, run_id, actor)
        for row in rows
    ]
    await insert_events(conn, tenant_id, run_id, events, actor)
    return len(rows)
