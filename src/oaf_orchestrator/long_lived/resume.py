# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Input to a long-lived run, and the two ways a waiting run comes back (design 6.6).

**Ordered input.** ``queue_input`` takes the run's row lock first, so two inputs to one run commit
one after the other and the next ``seq`` is read under that lock: 1, 2, 3 in commit order, never two
inputs with one number. ``run.input.received`` is written in the same transaction (rule 1).

**A paused run resumes on input.** A paused run (``waiting``, ``status_reason = 'paused'``, no
claim) goes back in the queue as ``resumed``, exactly as an answered action's run does (0003d):
the next claim starts a fresh box from the snapshot its latest ``run.run.paused`` names, reads its
frozen definition again at that claim (P3-5b), and lists the inputs after the last one it
accepted. A paused run whose worker is still giving its claim up -- the lease is live, the box is
being stopped -- is marked ``resume_requested`` instead, and the worker's park applies it in the
statement that gives the lease up (``engine/worker.py``'s ``_PARK``): one box at a time.

**A held wait resumes in place.** A run whose engine cannot resume keeps its box and its claim while
it waits (contract M9 section 2). A15 marks such a run ``resume_requested`` when what it waited for
is settled, because a claim holds it; the worker that holds the box reads that and puts the run back
to ``running`` in the same box (``resume_held_wait``). Matched on the generation and on the marker,
under the row lock, so a stale worker writes nothing.
"""

import json
from collections.abc import Awaitable, Callable
from typing import Any

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m09_orchestrator import RunEventIn, RunInput, RunInputAck
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import to_uuid
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from oaf_orchestrator.events import insert_events
from oaf_orchestrator.pending.store import RESUME_REQUESTED, RESUMED

__all__ = [
    "APPROVED_ACTION_KEY",
    "PAUSED",
    "append_input",
    "list_inputs_after",
    "mark_finished",
    "mark_handled",
    "queue_event",
    "queue_input",
    "resume_held_wait",
]

#: ``status_reason`` of a paused long-lived run: ``waiting``, no claim, no box (0003n ruling 2).
PAUSED = "paused"
#: ``status_reason`` of a running assistant run M9 is ending because its conversation ended
#: (``long_lived.pause.CLOSING``, the same value; written there, refused here).
CLOSING = "conversation_closed"
#: ``status_reason`` of a claimed run asked to cancel (``runs.service.CANCEL_REQUESTED``, the same
#: value): its lease holder ends it, so an input accepted now would never be answered.
CANCELLING = "cancel_requested"

_TERMINAL = ("succeeded", "failed", "cancelled", "timed_out")

# The run, locked: every input to it queues behind this lock. Nothing time-dependent is read here:
# whether a claim still holds the run is decided by ``_WAKE_PAUSED``, in the statement that acts on
# it, after the lock and on the wall clock.
_RUN_LOCKED = text(
    """
    SELECT status, status_reason, long_lived, summary_only, test, definition_kind,
           definition_id
      FROM m09_orchestrator.runs WHERE id = :id FOR UPDATE
    """
)
_NEXT_SEQ = text(
    "SELECT COALESCE(max(seq), 0) + 1 FROM m09_orchestrator.run_inputs WHERE run_id = :run"
)
_INSERT_INPUT = text(
    """
    INSERT INTO m09_orchestrator.run_inputs (tenant_id, run_id, seq, payload)
    VALUES ((SELECT oaf.current_tenant()), :run, :seq, CAST(:payload AS jsonb))
    """
)
# Wake a paused run, under the row lock this transaction already holds, deciding and acting in one
# statement on one reading of the wall clock (``c.held``): a claim still giving the run up (its
# pause is stopping the box) is marked ``resume_requested`` for the park to apply; otherwise the run
# goes back in the queue as ``resumed`` and any lapsed claim is cleared. Either way exactly one row
# moves, so a lease that runs out between two reads cannot leave the input queued on a run that
# nothing will wake.
_WAKE_PAUSED = text(
    """
    UPDATE m09_orchestrator.runs AS r
       SET status = CASE WHEN c.held THEN r.status ELSE 'queued' END,
           status_reason = CASE WHEN c.held THEN :resume ELSE :resumed END,
           lease_owner = CASE WHEN c.held THEN r.lease_owner END,
           lease_expires_at = CASE WHEN c.held THEN r.lease_expires_at END,
           box_id = CASE WHEN c.held THEN r.box_id END
      FROM (SELECT q.lease_expires_at IS NOT NULL AND q.lease_expires_at > clock_timestamp()
                   AS held
              FROM m09_orchestrator.runs AS q WHERE q.id = :id) AS c
     WHERE r.id = :id AND r.status = 'waiting' AND r.status_reason = :paused
    """
)
_AFTER = text(
    """
    SELECT seq, payload FROM m09_orchestrator.run_inputs
     WHERE run_id = :run AND seq > :after
     ORDER BY seq
    """
)
# Of the approvals those inputs name, the ones this run already used (``list_inputs_after``).
_USED_APPROVALS = text(
    """
    SELECT id FROM m09_orchestrator.pending_actions
     WHERE id = ANY(CAST(:ids AS uuid[])) AND kind = 'assistant_change'
       AND created_by_run = :run AND used_at IS NOT NULL
    """
)
#: The one key of the input M9 queues when an ``assistant_change`` is approved
#: (``pending.assistant_change.queue_approval``).
APPROVED_ACTION_KEY = "approved_action_id"
# ``run.input.accepted``: the engine started work on that input. A summary-only run keeps no
# payload once it is handled (contract M9 section 1). The first acceptance stands.
_HANDLED = text(
    """
    UPDATE m09_orchestrator.run_inputs
       SET handled_at = clock_timestamp(),
           payload = CASE WHEN :summary_only THEN NULL ELSE payload END
     WHERE run_id = :run AND seq = :seq AND handled_at IS NULL
    """
)
# A held wait's resume: the row locked first, then the lease re-read in its own statement, then
# the update. A lease check inside the locking statement is evaluated before the lock wait.
_LOCK_HELD = text(
    """
    SELECT 1 FROM m09_orchestrator.runs
     WHERE id = :id AND fencing = :fencing AND status = 'waiting' AND status_reason = :resume
       FOR UPDATE
    """
)
_LEASE_LIVE = text(
    """
    SELECT fencing = :fencing AND lease_expires_at IS NOT NULL
           AND lease_expires_at > clock_timestamp()
      FROM m09_orchestrator.runs WHERE id = :id
    """
)
_RESUME_HELD = text(
    """
    UPDATE m09_orchestrator.runs
       SET status = 'running', status_reason = NULL
     WHERE id = :id AND fencing = :fencing AND status = 'waiting'
       AND status_reason = :resume
    """
)
# ``run.output.produced``: the engine's answer to the input it is working on, the oldest one
# accepted and not yet finished (an engine takes inputs one at a time, in ``seq`` order). Only a
# finished input counts toward idle.
_FINISHED = text(
    """
    UPDATE m09_orchestrator.run_inputs
       SET finished_at = clock_timestamp()
     WHERE run_id = :run AND seq = (
           SELECT min(i.seq) FROM m09_orchestrator.run_inputs AS i
            WHERE i.run_id = :run AND i.handled_at IS NOT NULL AND i.finished_at IS NULL)
    """
)


class InputRefused(Exception):
    """The run takes no input now: ``code`` is the contract's (``run.not_found``,
    ``run.not_long_lived``, ``run.not_accepting_input``)."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


async def queue_input(
    conn: AsyncConnection,
    ctx: TenantContext,
    run_id: str,
    payload: dict[str, Any],
    *,
    admit: Callable[[Any], Awaitable[None]] | None = None,
) -> RunInputAck:
    """Queue one input, in the caller's transaction, and resume the run if it is paused.

    Everything is decided after the run's row lock: the run's state, then ``admit`` (the stop rule,
    which the caller asks of M06 here, under the lock, so an input cannot slip past a drain the
    worker decides under the same lock), then the next ``seq``, then the wake.

    The payload is stored even for a summary-only run, because the box has to read it; it is
    dropped when the box accepts it (``mark_handled``).
    """
    run_uuid = str(to_uuid(run_id, "run"))
    row = (await conn.execute(_RUN_LOCKED, {"id": run_uuid})).one_or_none()
    if row is None:
        raise InputRefused("run.not_found")
    if not row.long_lived:
        raise InputRefused("run.not_long_lived")
    if row.status in _TERMINAL or row.status_reason in (CLOSING, CANCELLING):
        # ``CLOSING``: M9 decided to end this run under this lock (its conversation ended), and the
        # terminal write is on its way; an input accepted now would never be answered (#147).
        # ``CANCELLING``: the same of a run asked to cancel, which its lease holder ends
        # (OpenAgenticFramework#664).
        raise InputRefused("run.not_accepting_input")
    if admit is not None:
        await admit(row)
    seq = await append_input(conn, run_uuid, payload)
    if row.status == "waiting" and row.status_reason == PAUSED:
        woken = await conn.execute(
            _WAKE_PAUSED,
            {"id": run_uuid, "resume": RESUME_REQUESTED, "resumed": RESUMED, "paused": PAUSED},
        )
        if woken.rowcount != 1:
            # Not reachable while the row lock is held. If it ever is, the input is not
            # acknowledged: raising rolls the queued row back with everything else.
            raise RuntimeError("a paused run did not wake; the input is not acknowledged")
    await insert_events(
        conn,
        ctx.tenant_id,
        run_id,
        [RunEventIn(type="run.input.received", payload={"run_id": run_id, "seq": seq})],
        ctx.actor,
    )
    return RunInputAck(seq=seq)


# A workflow run's open event waits on one key (0003w), locked after the run: each is resolved by
# exactly one input, and a second input with the key finds none open.
_OPEN_EVENTS = text(
    """
    SELECT id FROM m09_orchestrator.waits
     WHERE run_id = :run AND kind = 'event' AND state = 'open' AND event_key = :key
     ORDER BY created_at, id
       FOR UPDATE
    """
)
_RESOLVE_EVENTS = text(
    """
    UPDATE m09_orchestrator.waits
       SET state = 'resolved', outcome = 'succeeded', resolved_at = now(), input_seq = :seq
     WHERE run_id = :run AND id = ANY(:ids) AND state = 'open'
    """
)
# A waiting workflow run resumes as a woken timer's does (0003s): queued when no claim holds it,
# ``resume_requested`` for its lease holder's park otherwise, decided and acted on in one statement
# on one reading of the wall clock. A run asked to cancel is left for its lease holder to end, and
# a run that is not waiting -- a box runs another branch -- reads the resolved wait at its next
# step-work call.
_WAKE_ON_EVENT = text(
    """
    UPDATE m09_orchestrator.runs AS r
       SET status = CASE WHEN c.held THEN r.status ELSE 'queued' END,
           status_reason = CASE WHEN c.held THEN :resume ELSE :resumed END,
           lease_owner = CASE WHEN c.held THEN r.lease_owner END,
           lease_expires_at = CASE WHEN c.held THEN r.lease_expires_at END,
           box_id = CASE WHEN c.held THEN r.box_id END
      FROM (SELECT q.lease_expires_at IS NOT NULL AND q.lease_expires_at > clock_timestamp()
                   AS held
              FROM m09_orchestrator.runs AS q WHERE q.id = :id) AS c
     WHERE r.id = :id AND r.status = 'waiting'
       AND r.status_reason IS DISTINCT FROM 'cancel_requested'
    """
)


async def queue_event(
    conn: AsyncConnection,
    ctx: TenantContext,
    run_id: str,
    payload: dict[str, Any],
    event_key: str,
) -> RunInputAck:
    """``sendRunInput`` with ``event_key`` (P4S-19), in the caller's transaction: input for a
    workflow run waiting at a ``logic.wait`` whose resolved event key is exactly ``event_key``.

    Under the run's row lock: an ended run is ``run.not_accepting_input``; a run that is not a
    workflow run, or has no open event wait on that exact key, is ``run.not_long_lived``. Then the
    input is stored as the run's next ``seq`` (its payload is what the frontier adds to each item
    as ``event``), every open wait on the key is resolved with that ``seq``, ``run.input.received``
    is written, and a waiting run resumes. One input resolves a wait once: a second input with the
    key finds none open.
    """
    run_uuid = str(to_uuid(run_id, "run"))
    row = (await conn.execute(_RUN_LOCKED, {"id": run_uuid})).one_or_none()
    if row is None:
        raise InputRefused("run.not_found")
    if row.status in _TERMINAL:
        raise InputRefused("run.not_accepting_input")
    if row.definition_kind != "workflow":
        raise InputRefused("run.not_long_lived")
    waits = (await conn.execute(_OPEN_EVENTS, {"run": run_uuid, "key": event_key})).scalars().all()
    if not waits:
        raise InputRefused("run.not_long_lived")
    seq = await append_input(conn, run_uuid, payload)
    await conn.execute(
        _RESOLVE_EVENTS, {"run": run_uuid, "ids": [str(w) for w in waits], "seq": seq}
    )
    await conn.execute(
        _WAKE_ON_EVENT, {"id": run_uuid, "resume": RESUME_REQUESTED, "resumed": RESUMED}
    )
    await insert_events(
        conn,
        ctx.tenant_id,
        run_id,
        [RunEventIn(type="run.input.received", payload={"run_id": run_id, "seq": seq})],
        ctx.actor,
    )
    return RunInputAck(seq=seq)


async def append_input(conn: AsyncConnection, run_uuid: str, payload: dict[str, Any]) -> int:
    """Store ``payload`` as the run's next input and return its ``seq``. The caller holds the
    run's row lock, which orders inputs, so two cannot take one ``seq``."""
    seq = int((await conn.execute(_NEXT_SEQ, {"run": run_uuid})).scalar_one())
    await conn.execute(_INSERT_INPUT, {"run": run_uuid, "seq": seq, "payload": json.dumps(payload)})
    return seq


async def list_inputs_after(conn: AsyncConnection, run_id: str, after_seq: int) -> list[RunInput]:
    """Every input after ``after_seq``, in ``seq`` order. A handled input of a summary-only run
    has no payload left, and is listed with an empty one.

    **An approval already used is listed empty too** (OpenAgenticFramework#750). M9 queues
    ``{"approved_action_id": …}`` when an ``assistant_change`` is approved, also when the rule that
    answers at creation approved it, and the box reads it only after the turn that was running
    ends. By then that turn has usually used the action: the request tool told it the action was
    approved and to call again at once, or the person approved while it was working and it called
    again. Handed over as queued, each such input started a turn whose only possible answer was
    "that approval was already used" (three in one build on the owner's tester). Listed empty,
    the engine finishes it without a model call, as any input that carries nothing. The stored row
    is unchanged; only an input that is exactly the approval signal, for an action this run
    created and used, is emptied, so an approval still unused starts its turn as before."""
    run_uuid = str(to_uuid(run_id, "run"))
    rows = (await conn.execute(_AFTER, {"run": run_uuid, "after": after_seq})).all()
    named: dict[int, str] = {}
    for r in rows:
        payload = r.payload or {}
        action_id = payload.get(APPROVED_ACTION_KEY) if len(payload) == 1 else None
        if isinstance(action_id, str):
            try:
                named[int(r.seq)] = str(to_uuid(action_id, "pact"))
            except (ApiError, ValueError):
                continue
    used: set[str] = set()
    if named:
        found = await conn.execute(
            _USED_APPROVALS, {"ids": sorted(set(named.values())), "run": run_uuid}
        )
        used = {str(i) for i in found.scalars()}
    return [
        RunInput(seq=int(r.seq), payload={} if named.get(int(r.seq)) in used else r.payload or {})
        for r in rows
    ]


async def mark_handled(
    conn: AsyncConnection, run_id: str, seqs: list[int], summary_only: bool
) -> None:
    """Record ``run.input.accepted`` on the input rows it names, in the append's transaction."""
    run_uuid = str(to_uuid(run_id, "run"))
    for seq in seqs:
        await conn.execute(_HANDLED, {"run": run_uuid, "seq": seq, "summary_only": summary_only})


async def resume_held_wait(conn: AsyncConnection, run_id: str, fencing: int) -> bool:
    """Put a held wait back to ``running`` in its box; ``False`` when the row does not match, or
    when this claim's lease ran out (then nothing is written: the lease is A15's to apply)."""
    params = {"id": str(to_uuid(run_id, "run")), "fencing": fencing, "resume": RESUME_REQUESTED}
    if (await conn.execute(_LOCK_HELD, params)).scalar_one_or_none() is None:
        return False
    if not (await conn.execute(_LEASE_LIVE, params)).scalar_one_or_none():
        return False
    moved = await conn.execute(_RESUME_HELD, params)
    return moved.rowcount == 1


async def mark_finished(conn: AsyncConnection, run_id: str) -> None:
    """Record ``run.output.produced`` as the answer to the input the engine is working on."""
    await conn.execute(_FINISHED, {"run": str(to_uuid(run_id, "run"))})
