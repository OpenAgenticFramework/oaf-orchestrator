# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The broker's site questions (contract M09 *Amendments (2026-12-19, OpenAgenticFramework#55)*).

``ask_host`` answers whether a run may open a site its listed hosts do not name. Under the run's
frozen ``ask`` mode the answer is the run's one ``host_access`` card for that host: opened on the
first ask, read on every later one, so a broker that restarts or polls again is never asked twice
and never answers from memory alone. Every other mode answers ``denied`` with no card. A site the
person typed into their own start (``runs.typed_hosts``) is ``allowed`` with no card.

``report_host_refused`` records a host the broker refused outright, so the run can say which sites
it could not open.

**What a card says** is this module's, from the host name and the run's own definition only:
nothing from the page or the path the box was reading, so a page cannot word a card that looks
like the person's own request.

**A card never moves its run.** It is not a wait: the box keeps polling while its run stays
``running``. Its deadline (the kernel's ``host_access_deadline``: ten minutes, or the run's
remaining time less one) only ever rejects it, here when an ask finds it due and in A15 otherwise,
and records the host in ``runs.denied_hosts``.

**Order, in one transaction:** the caller's own run only; the run row locked; missing, ended, then
a stale claim; the mode; an existing card; a typed host; a new card. The run row lock makes two
polls for one new host at the same moment one card, and the unique index on (run, host) makes it
one card whatever else writes.
"""

from datetime import datetime, timedelta
from typing import Any

from oaf_kernel.context import Actor, TenantContext
from oaf_kernel.contracts.m09_orchestrator import (
    ERROR_CODES,
    AskHostResponse,
    host_access_deadline,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid, new_id, to_uuid
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from oaf_orchestrator.db import joined_or_new
from oaf_orchestrator.events import insert_events
from oaf_orchestrator.pending.store import CANCEL_REQUESTED, action_event
from oaf_orchestrator.runs.service import TERMINAL_STATUSES
from oaf_orchestrator.web_access import record_host_sql

__all__ = ["HOST_ACCESS_DESCRIPTION", "HostAccessService", "host_access_subject"]

#: The card's description, word for word (the design's card text).
HOST_ACCESS_DESCRIPTION = (
    "The agent found this address itself while working. You did not ask for it by name."
)
#: Who resolves a card whose deadline an ask found passed: the same actor A15 writes.
_DEADLINE_ACTOR = Actor(kind="system", id="oaf.enqueue_due_waits")

_RUN = text(
    """
    SELECT status, status_reason, fencing, kind, definition_kind, definition_id, web_access,
           typed_hosts, started_at, max_run_time_s, parent_deadline
      FROM m09_orchestrator.runs WHERE id = :run FOR UPDATE
    """
)
_NOW = text("SELECT clock_timestamp()")
_CARD = text(
    """
    SELECT id, status, (status = 'open' AND deadline <= clock_timestamp()) AS due
      FROM m09_orchestrator.pending_actions
     WHERE run_id = :run AND host = :host
       FOR UPDATE
    """
)
_INSERT_CARD = text(
    """
    INSERT INTO m09_orchestrator.pending_actions
         (tenant_id, id, kind, run_id, created_by_kind, created_by_run, subject, description,
          deadline, deadline_outcome, host)
    VALUES ((SELECT oaf.current_tenant()), :id, 'host_access', :run, 'run', :run, :subject,
            :description, :deadline, 'reject', :host)
    ON CONFLICT (tenant_id, run_id, host) WHERE host IS NOT NULL DO NOTHING
    """
)
# A15's step 1 for one card: rejected by the deadline, the run left as it is.
_EXPIRE_CARD = text(
    """
    UPDATE m09_orchestrator.pending_actions
       SET status = 'rejected', answered_by_kind = 'deadline', answered_by_actor_kind = 'system',
           answered_by_actor_id = 'oaf.enqueue_due_waits', answered_at = now()
     WHERE id = :id AND status = 'open'
    """
)
_ANSWERS = {"open": "pending", "approved": "allowed"}


def _error(code: str) -> ApiError:
    return ApiError(code, status=ERROR_CODES[code])


def host_access_subject(run: Any, host: str) -> str:
    """``Agent <id> wants to open <host>``, ``Workflow`` for a workflow run."""
    noun = "Workflow" if run.definition_kind == "workflow" else "Agent"
    return f"{noun} {run.definition_id} wants to open {host}"


def _run_deadline(run: Any) -> datetime | None:
    """When the run's time runs out: its start plus its limit, or its parent's deadline if
    earlier. ``None`` when neither is known."""
    ends: list[datetime] = []
    if run.started_at is not None and run.max_run_time_s is not None:
        ends.append(run.started_at + timedelta(seconds=int(run.max_run_time_s)))
    if run.parent_deadline is not None:
        ends.append(run.parent_deadline)
    return min(ends) if ends else None


class HostAccessService:
    """``ask_host`` and ``report_host_refused`` over this module's own schema."""

    def __init__(self, *, engine: AsyncEngine) -> None:
        self._engine = engine

    async def ask_host(
        self, ctx: TenantContext, run_id: str, fencing: int, host: str
    ) -> AskHostResponse:
        run_uuid = _own_run(ctx, run_id)
        async with joined_or_new(self._engine, ctx) as conn:
            run = await _locked_current_run(conn, run_uuid, fencing)
            if run.web_access != "ask":
                return AskHostResponse(answer="denied", action_id=None)
            card = (await conn.execute(_CARD, {"run": run_uuid, "host": host})).one_or_none()
            if card is None:
                if host in (run.typed_hosts or ()):
                    return AskHostResponse(answer="allowed", action_id=None)
                card = await self._open_card(conn, ctx, run, run_id, run_uuid, host)
            action_id = from_uuid(card.id, "pact")
            if card.due:
                await _expire(conn, ctx, run_id, run_uuid, action_id, host)
                return AskHostResponse(answer="denied", action_id=action_id)
            return AskHostResponse(answer=_ANSWERS.get(card.status, "denied"), action_id=action_id)

    async def report_host_refused(
        self, ctx: TenantContext, run_id: str, fencing: int, host: str
    ) -> None:
        run_uuid = _own_run(ctx, run_id)
        async with joined_or_new(self._engine, ctx) as conn:
            await _locked_current_run(conn, run_uuid, fencing)
            await conn.execute(record_host_sql("refused_hosts"), {"run": run_uuid, "host": host})

    async def _open_card(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run: Any,
        run_id: str,
        run_uuid: str,
        host: str,
    ) -> Any:
        """Insert the run's card for ``host`` and write its ``created`` event; the card as read
        back under its lock."""
        now = (await conn.execute(_NOW)).scalar_one()
        action_id = new_id("pact")
        inserted = await conn.execute(
            _INSERT_CARD,
            {
                "id": str(to_uuid(action_id, "pact")),
                "run": run_uuid,
                "subject": host_access_subject(run, host),
                "description": HOST_ACCESS_DESCRIPTION,
                "deadline": host_access_deadline(now, _run_deadline(run)),
                "host": host,
            },
        )
        card = (await conn.execute(_CARD, {"run": run_uuid, "host": host})).one()
        if inserted.rowcount:
            await insert_events(
                conn,
                ctx.tenant_id,
                run_id,
                [action_event("created", action_id, "host_access", run_id, ctx.actor)],
                ctx.actor,
            )
        return card


def _own_run(ctx: TenantContext, run_id: str) -> str:
    """The run credential's own run, as a uuid; any other caller is refused."""
    if ctx.credential != "run" or ctx.actor.id != run_id:
        raise ApiError("auth.forbidden", status=403)
    return str(to_uuid(run_id, "run"))


async def _locked_current_run(conn: AsyncConnection, run_uuid: str, fencing: int) -> Any:
    """The run row, locked, if this claim still holds it running."""
    run = (await conn.execute(_RUN, {"run": run_uuid})).one_or_none()
    if run is None:
        raise _error("run.not_found")
    if run.status in TERMINAL_STATUSES:
        raise _error("run.ended")
    if run.fencing != fencing or run.status != "running" or run.status_reason == CANCEL_REQUESTED:
        raise _error("run_operation.stale_fencing")
    return run


async def _expire(
    conn: AsyncConnection,
    ctx: TenantContext,
    run_id: str,
    run_uuid: str,
    action_id: str,
    host: str,
) -> None:
    """Resolve a due card as A15 would: rejected by the deadline, its host denied, one event."""
    await conn.execute(_EXPIRE_CARD, {"id": str(to_uuid(action_id, "pact"))})
    await conn.execute(record_host_sql("denied_hosts"), {"run": run_uuid, "host": host})
    await insert_events(
        conn,
        ctx.tenant_id,
        run_id,
        [action_event("rejected", action_id, "host_access", run_id, _DEADLINE_ACTOR)],
        _DEADLINE_ACTOR,
    )
