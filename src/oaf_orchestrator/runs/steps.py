# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``listRunSteps``: a run's step rows for the run view (contract M9 section 2 ``Step``, glue#356).

The rows are ``steps`` (0003r), one per activation of a node and attempt, in ``seq`` order (0003y).
The cursor is the last returned row's ``seq``, so a row inserted while a client pages comes after
it: none is skipped or listed twice, live run or not.

What a row says, read here and never stored twice:

* **Node rows only.** ``steps`` records an activation, not each of its items, so every row is a
  node row (``item_index`` and ``parent_step_id`` null). The item-row shape is the contract's for
  when a writer records items one by one; nothing records them yet.
* **``id`` is the step's id** (``stp_…``), the one ``run.step.*`` events carry, so a client that
  follows events finds the row an event is about. A retry is a new attempt of the same step, so a
  row is ``(id, attempt)``.
* **``node_finished``** is true on an ended row once **every activation of its node has ended**:
  no row of the node is still running and the run's frontier holds no activation of it still to
  run (ready, queued for a box, assigned, parked on a wait, or a loop still iterating). Once the
  run has ended nothing more runs, so every ended row of the run is finished.
* **A row still ``running`` on an ended run** is reported ``cancelled``, ended when the run ended:
  the run stopped it (a cancel, a lost box, a time limit), and nothing will ever end it otherwise.
* **An agent run's rows are its engine steps** (``agent_runs/steps.py``, oaf-orchestrator#112):
  ``node_id`` is ``None`` (section 2), and each row is finished once it has ended, since every
  engine step is an activation of its own. Their ``outputs`` are empty: a model call's or a tool
  call's data is in the run's events.
* **``outputs``** is ``None`` for a summary-only run and on a row that has not ended. Otherwise
  each port is an ``ItemsSummary``: the ports the box stored by reference from ``output_refs``
  (0003y), and the items kept inline under the row's ``port`` -- or ``main`` when the node did not
  name one port (a box node, or items out of several ports, which ``steps.output`` holds as one
  list).
"""

from datetime import datetime
from typing import Any

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m09_orchestrator import ItemsRef, ItemsSummary, Step
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import to_uuid
from oaf_kernel.pagination import Page, PageParams, decode_cursor, encode_cursor
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from oaf_orchestrator.interpreter.frontier import Frontier

__all__ = ["PERSON_KINDS", "list_run_steps"]

#: Section 2: ``list_run_steps`` admits the people who may see the run, never a run or a job.
PERSON_KINDS = frozenset({"session", "api_key", "delegation"})

_TERMINAL = frozenset({"succeeded", "failed", "cancelled", "timed_out"})

_RUN = text(
    "SELECT status, summary_only, ended_at, program_counter, kind FROM m09_orchestrator.runs "
    "WHERE id = :id"
)
# One page, plus one row to know whether there is another; ``open_in_node`` says whether any row of
# the same node (on any page) is still running. Behind the tenant wall, like every read here.
_PAGE = text(
    """
    SELECT s.step_id, s.seq, s.node_id, s.attempt, s.status, s.port, s.skip_reason,
           s.started_at, s.ended_at, s.output, s.output_refs,
           EXISTS (SELECT 1 FROM m09_orchestrator.steps AS o
                    WHERE o.run_id = s.run_id AND o.node_id = s.node_id
                      AND o.status = 'running') AS open_in_node
      FROM m09_orchestrator.steps AS s
     WHERE s.run_id = :run AND s.seq > :after
     ORDER BY s.seq
     LIMIT :limit
    """
)


def _after(page: PageParams, ctx: TenantContext) -> int:
    if page.cursor is None:
        return 0
    position = decode_cursor(page.cursor, ctx).get("seq")
    if not isinstance(position, int) or isinstance(position, bool) or position < 0:
        raise ApiError("request.bad_cursor", status=400)
    return position


def _pending_nodes(program_counter: Any) -> frozenset[str] | None:
    """The nodes the frontier still has an activation of, or ``None`` when it cannot say (no
    frontier, or one this build cannot read): then no node of a live run is called finished."""
    if not isinstance(program_counter, dict):
        return None
    try:
        frontier = Frontier.model_validate(program_counter)
    except ValidationError:
        return None
    nodes = {a.node_id for a in (*frontier.ready, *frontier.box_queue)}
    nodes.update(p.activation.node_id for p in frontier.parked)
    nodes.update(f.node_id for f in frontier.loop_stack)
    if frontier.assigned is not None:
        nodes.add(frontier.assigned.activation.node_id)
    return frozenset(nodes)


def _outputs(row: Any) -> dict[str, ItemsSummary]:
    outputs: dict[str, ItemsSummary] = {}
    for port, ref in sorted((row.output_refs or {}).items()):
        stored = ItemsRef.model_validate(ref)
        outputs[port] = ItemsSummary(count=stored.count, items=stored)
    inline = row.output
    if isinstance(inline, list) and (inline or not outputs):
        port = row.port or "main"
        outputs[port] = ItemsSummary(count=len(inline), items=[dict(i) for i in inline])
    return outputs


async def list_run_steps(
    conn: AsyncConnection, ctx: TenantContext, run_id: str, page: PageParams
) -> Page[Step]:
    """One page of the run's step rows, in ``seq`` ascending. The caller has checked the kind;
    the run is read behind the tenant wall, so another tenant's run is ``run.not_found``."""
    after = _after(page, ctx)
    run_uuid = str(to_uuid(run_id, "run"))
    run = (await conn.execute(_RUN, {"id": run_uuid})).one_or_none()
    if run is None:
        raise ApiError("run.not_found", status=404)
    ended = run.status in _TERMINAL
    engine_steps = run.kind == "agent"
    pending = None if ended or engine_steps else _pending_nodes(run.program_counter)
    rows = (
        await conn.execute(_PAGE, {"run": run_uuid, "after": after, "limit": page.limit + 1})
    ).all()
    more = len(rows) > page.limit
    rows = rows[: page.limit]

    items: list[Step] = []
    for row in rows:
        status = row.status
        ended_at: datetime | None = row.ended_at
        if status == "running" and ended:
            status, ended_at = "cancelled", run.ended_at
        row_ended = status != "running"
        if ended or engine_steps:
            # An engine step is one activation of its own: finished once it has ended.
            finished = row_ended
        else:
            finished = (
                row_ended
                and not row.open_in_node
                and pending is not None
                and row.node_id not in pending
            )
        items.append(
            Step(
                id=row.step_id,
                run_id=run_id,
                seq=row.seq,
                node_id=None if engine_steps else row.node_id,
                parent_step_id=None,
                item_index=None,
                attempt=row.attempt,
                status=status,
                node_finished=finished,
                port=row.port,
                outputs=None if run.summary_only or not row_ended else _outputs(row),
                skip_reason=row.skip_reason,
                started_at=row.started_at,
                ended_at=ended_at if row_ended else None,
            )
        )
    next_cursor = encode_cursor({"seq": items[-1].seq}, ctx) if more and items else None
    return Page[Step](items=items, next_cursor=next_cursor)
