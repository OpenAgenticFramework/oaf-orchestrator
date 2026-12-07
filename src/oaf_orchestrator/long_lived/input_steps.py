# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A long-lived run's steps are per input (M09 section 2 *A long-lived run's current input*,
oaf-runner#94).

**The current input** is the highest ``seq`` of the run's ``run_inputs`` that an acceptance has
marked (``handled_at``). Only the first acceptance of a queued row marks it (``mark_handled``:
``handled_at IS NULL``), rows come only from ``send_input`` and an approved assistant change, and
an acceptance of a smaller ``seq`` than the current one never makes it current, so the highest
marked row is the current input. A box cannot queue a row, so it cannot make an input for itself.

**Where it started** is the first ``run.input.accepted`` naming that ``seq`` **after** M9's own
``run.input.received`` for it, which M9 writes in the transaction that queues the row: an
acceptance the box appended before the row existed marked nothing and does not count.

**The count** is the run's ``run.llm_call.started`` events after that event. A run with no
current input (a one-shot run, a long-lived run before its first input) keeps the run-wide count,
and so does a record that does not show where the current input started: the larger count, never
a fresh one, when the record cannot be read the way this module expects.
"""

from dataclasses import dataclass

from oaf_kernel.ids import to_uuid
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

__all__ = ["InputSteps", "input_steps"]

_INPUT_STEPS = text(
    """
    WITH cur AS (
        SELECT max(i.seq) AS seq FROM m09_orchestrator.run_inputs AS i
         WHERE i.run_id = :id AND i.handled_at IS NOT NULL
    ), received AS (
        SELECT min(e.seq) AS at FROM m09_orchestrator.run_events AS e, cur
         WHERE e.run_id = :id AND e.type = 'run.input.received'
           AND jsonb_typeof(e.payload -> 'seq') = 'number'
           AND e.payload ->> 'seq' = cur.seq::text
    ), started AS (
        SELECT min(e.seq) AS at FROM m09_orchestrator.run_events AS e, cur, received
         WHERE e.run_id = :id AND e.type = 'run.input.accepted'
           AND jsonb_typeof(e.payload -> 'seq') = 'number'
           AND e.payload ->> 'seq' = cur.seq::text AND e.seq > received.at
    )
    SELECT cur.seq AS input_seq,
           started.at AS started_at,
           (SELECT count(*) FROM m09_orchestrator.run_events AS e
             WHERE e.run_id = :id AND e.type = 'run.llm_call.started') AS run_calls,
           (SELECT count(*) FROM m09_orchestrator.run_events AS e
             WHERE e.run_id = :id AND e.type = 'run.llm_call.started'
               AND e.seq > started.at) AS input_calls
      FROM cur, started
    """
)


@dataclass(frozen=True)
class InputSteps:
    """``BoxSpec.input_seq`` and ``BoxSpec.model_calls_used`` for the run, as M9 reads them now."""

    input_seq: int | None
    model_calls_used: int


async def input_steps(conn: AsyncConnection, run_id: str) -> InputSteps:
    """The run's current input and its model calls, or no input and the run's calls."""
    row = (await conn.execute(_INPUT_STEPS, {"id": str(to_uuid(run_id, "run"))})).one()
    if row.input_seq is None or row.started_at is None:
        return InputSteps(input_seq=None, model_calls_used=int(row.run_calls))
    return InputSteps(input_seq=int(row.input_seq), model_calls_used=int(row.input_calls))
