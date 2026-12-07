# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A run's thread, as M9 handles it in slices 3 and 4 (contract M9 *Slices 3 and 4 additions*).

M9 reads and writes a thread **on the engine's behalf**: the start loads the thread's turns into
the run, and a succeeded run's two turns are appended after it ends. M06 owns the thread and its
turns; M9 owns one row per thread, in ``run_threads``, which every transition touching that
thread locks. This module holds the pieces the start (``runs.service``) and the run end
(``engine.worker``) share, so the two cannot lock or render differently:

* ``lock_thread`` -- the ``run_threads`` row, inserted if absent, then ``SELECT … FOR UPDATE``.
* ``run_turns`` -- the ``[user, assistant]`` pair one run appends (M06 *The turns of a run*).
* ``flush_pending`` -- every append a thread still owes, oldest ``ended_at`` first.
"""

import json
import logging
from typing import Any

from oaf_kernel.agent_input import EMPTY_INPUT_TURN, is_empty_agent_input
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m06_agents import ConversationTurn
from oaf_kernel.ids import from_uuid
from oaf_kernel.internal import idempotency_key
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from oaf_orchestrator.ports import Threads

__all__ = [
    "MESSAGE_KEY",
    "assistant_text",
    "clear_pending",
    "flush_pending",
    "lock_thread",
    "run_turns",
    "user_text",
]

logger = logging.getLogger("oaf_orchestrator.threads")

#: The run input key that carries the user's turn (S0-2), as the minimal engine reads it.
MESSAGE_KEY = "message"

_ENSURE_LOCK_ROW = text(
    """
    INSERT INTO m09_orchestrator.run_threads (tenant_id, thread_id)
    VALUES ((SELECT oaf.current_tenant()), :thread)
    ON CONFLICT (tenant_id, thread_id) DO NOTHING
    """
)
_LOCK = text(
    "SELECT thread_id FROM m09_orchestrator.run_threads WHERE thread_id = :thread FOR UPDATE"
)
_PENDING = text(
    """
    SELECT id, input, output
      FROM m09_orchestrator.runs
     WHERE thread_id = :thread AND thread_append_pending
     ORDER BY ended_at, id
    """
)
_CLEAR = text(
    """
    UPDATE m09_orchestrator.runs
       SET thread_append_pending = false
     WHERE id = :id AND thread_append_pending
    """
)


async def lock_thread(conn: AsyncConnection, thread_id: str) -> None:
    """Take the thread's ``run_threads`` row ``FOR UPDATE``, inserting it first if it is absent.

    Insert-then-lock rather than lock-then-insert: two first starts of one thread would both find
    no row to lock. ``ON CONFLICT DO NOTHING`` makes the second insert wait on the first's
    uncommitted row and then do nothing, and the ``SELECT … FOR UPDATE`` after it waits for the
    lock. Held until the caller's transaction ends.
    """
    await conn.execute(_ENSURE_LOCK_ROW, {"thread": thread_id})
    locked = (await conn.execute(_LOCK, {"thread": thread_id})).one_or_none()
    if locked is None:
        # Inserted a statement ago in this transaction and behind this tenant's wall: absent only
        # if the wall and the insert disagree, which is a defect to surface, not a thread to skip.
        raise RuntimeError("the thread's lock row is not visible after its insert")


def user_text(task_input: dict[str, Any] | None) -> str:
    """The user turn's text: the run's ``input.message`` (M06 *The turns of a run*).

    Only the message: the run's other input keys (an issue body, a pull request number) are the
    run's data, not something the user said, and they are not carried into the thread's history.
    A ``message`` that is not a string is stored as its compact JSON; no ``message`` is ``""``.
    An input with nothing in it (no key, or only a blank ``message``) is the engine's platform turn,
    ``EMPTY_INPUT_TURN``, which is what the model was sent (OpenAgenticFramework#593 point 4).
    """
    if is_empty_agent_input(task_input):
        return EMPTY_INPUT_TURN
    message = (task_input or {}).get(MESSAGE_KEY)
    if message is None:
        return ""
    if isinstance(message, str):
        return message
    return json.dumps(message, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def assistant_text(output: dict[str, Any] | None) -> str | None:
    """The assistant turn's text: ``output.answer`` when it is a non-empty string, else ``None``.

    The run's output is never serialised into the thread: a run that produced no answer text
    contributes **no turns at all** -- neither its user turn nor an assistant turn -- because a
    question without its answer would make the next run's history claim the agent said nothing.
    Its pending flag is still cleared, so the thread does not owe it anything.
    """
    answer = (output or {}).get("answer")
    if isinstance(answer, str) and answer.strip():
        return answer
    return None


def run_turns(
    task_input: dict[str, Any] | None, output: dict[str, Any] | None
) -> list[ConversationTurn] | None:
    """The two turns one succeeded run appends, user then assistant; ``None`` when the run has no
    answer text, in which case nothing is appended for it (``assistant_text``)."""
    answer = assistant_text(output)
    if answer is None:
        return None
    return [
        ConversationTurn(role="user", text=user_text(task_input)),
        ConversationTurn(role="assistant", text=answer),
    ]


async def clear_pending(conn: AsyncConnection, run_uuid: str) -> None:
    """Clear one run's ``thread_append_pending`` once its append has answered."""
    await conn.execute(_CLEAR, {"id": run_uuid})


async def flush_pending(
    conn: AsyncConnection,
    ctx: TenantContext,
    threads: Threads,
    thread_id: str,
    *,
    key_prefix: str,
) -> int:
    """Append every turn pair the thread still owes, oldest ``ended_at`` first, and clear each flag.

    Called by a start **under the thread's lock**, with the starter's credential (the thread's
    creator), before the history is loaded: so the history a run starts from holds every succeeded
    run of the thread before it. ``append_turns`` is idempotent per run, so a pair the worker
    already appended before it died adds nothing. A failure propagates and fails the start: a
    thread whose M06 is unreachable takes no turn until it is back (S30-2's stated cost).
    Returns how many runs were flushed.
    """
    rows = (await conn.execute(_PENDING, {"thread": thread_id})).all()
    for row in rows:
        run_id = from_uuid(row.id, "run")
        turns = run_turns(row.input, row.output)
        if turns is not None:  # a run with no answer text owes nothing: only its flag is cleared
            with idempotency_key(f"{key_prefix}:flush:{run_id}"):
                await threads.append_turns(ctx, thread_id, run_id, turns)
        await clear_pending(conn, str(row.id))
    if rows:
        logger.info("flushed %d pending thread append(s)", len(rows))
    return len(rows)
