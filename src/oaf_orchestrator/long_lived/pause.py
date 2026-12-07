# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""When an idle long-lived run is paused, and the write that pauses it (design 6.6, 6.10).

**Idle**, on the database's clock: every input the run was sent has been finished (accepted
with ``run.input.accepted``, then answered with a ``run.output.produced``), and nothing has been
written to the run's stream for ``idle_pause_s`` (the default is 600 s, contract M06 section 3).
The latest event is the measure because everything that happens to a run is one -- a box's
report, an input received, the start of this claim -- and the worker's own heartbeat writes none.
The worker's clock is never asked.

**The pause, in order.** (1) M10 saves the box's workspace to M18 as a file of the run
(``Runner.snapshot_workspace``, oaf-kernel#175), quiescing the box first, and answers the file id
and the digest. (2) Under the run's row lock, idle is read again on the wall clock -- an input
committed meanwhile is seen, because ``sendRunInput`` takes the same lock -- and the run moves to
``waiting`` with ``status_reason = 'paused'``, recording the ``WorkspaceSnapshot`` on the run
(0003o) and writing ``run.run.waiting`` (``wait_kind`` ``input``) and
``run.run.paused{snapshot_file_id}`` in that transaction (rule 1). The resume hands the recorded
value back as ``BoxSpec.workspace_snapshot``. (3) The worker then gives
the claim up exactly as for any wait it does not hold (``_park``): the box, the broker tokens, the
lease, the run credential, last. An input that arrives during (3) is applied by the park.

**A pause refused after its snapshot.** M10 quiesces the box before it captures it, and keeps it
quiesced for the rest of its life: the contract has no call that thaws a box after a snapshot that
succeeded (M10 ``snapshot_workspace``: "a box an earlier successful snapshot quiesced stays
quiesced"). So when the locked re-check refuses the pause -- an input committed during the
snapshot, most often -- the box cannot carry on, and keeping it would hold a frozen box until the
run's time limit. ``mark_snapshot_woken`` records the snapshot and the same two events as a pause
but marks the run ``resume_requested``, so the park stops the box and queues the run as
``resumed`` in the statement that gives the lease up, exactly as for an input that arrives during a
pause's park. The next claim restores the snapshot in a fresh box and lists the input. Nothing is
lost: a write the run attempts after the quiesce fails in the box (M10). Only when the claim is no
longer this worker's, or a cancel was asked, is nothing written; then the cancel or the lost-claim
path stops the box, and the stored file, which nothing names, expires with the run's
``retain_until`` as every file of the run does (M18; oaf-kernel#178 ruling 4).

Only a run whose engine can resume is ever paused. One that cannot keeps its box, its claim and its
credential while idle, until ``max_run_time`` (ruling T5). A snapshot that fails is the same case
for now: the run is not paused, keeps its box, and is asked again after another idle period.
"""

from oaf_kernel.context import Actor, TenantContext
from oaf_kernel.contracts.m06_agents import IDLE_PAUSE_DEFAULT_S
from oaf_kernel.contracts.m09_orchestrator import RunEventIn
from oaf_kernel.contracts.m10_runner import WorkspaceSnapshot
from oaf_kernel.ids import to_uuid
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from oaf_orchestrator.events import insert_events
from oaf_orchestrator.long_lived.resume import PAUSED
from oaf_orchestrator.pending.store import RESUME_REQUESTED

__all__ = [
    "CLOSING",
    "DEFAULT_IDLE_PAUSE_S",
    "idle_under_lock",
    "mark_closing",
    "is_idle",
    "mark_paused",
    "mark_snapshot_woken",
]

#: Contract M06 section 3 (P3S-10): a long-lived run idle 10 minutes is paused. An agent run reads
#: its own ``FrozenAgent.limits.idle_pause_s`` (oaf-kernel#175); this is a diagnostic run's.
DEFAULT_IDLE_PAUSE_S = IDLE_PAUSE_DEFAULT_S

# Whether the run is idle now: every input **finished** (``finished_at``: its answer recorded, not
# only its start accepted -- an engine working on an input for longer than the idle period, in
# silence, is busy), and its latest event older than the idle period. On the wall clock.
_IDLE = """
    NOT EXISTS (SELECT 1 FROM m09_orchestrator.run_inputs AS i
                 WHERE i.run_id = r.id AND i.finished_at IS NULL)
    AND COALESCE((SELECT e.time FROM m09_orchestrator.run_events AS e
                   WHERE e.run_id = r.id ORDER BY e.seq DESC LIMIT 1), r.started_at)
        + make_interval(secs => :idle_s) <= clock_timestamp()
"""
_IS_IDLE = text(f"SELECT {_IDLE} AS idle FROM m09_orchestrator.runs AS r WHERE r.id = :id")
# The run, locked, still this claim's and running with nothing asked of it. Only the lock: idle
# is read by the **next** statement. A ``FOR UPDATE`` that waited behind ``sendRunInput`` keeps the
# snapshot it started with for everything else in its own statement, so an idle test written into
# it would not see the input that lock was protecting.
_LOCK_RUNNING = text(
    """
    SELECT 1 FROM m09_orchestrator.runs AS r
     WHERE r.id = :id AND r.fencing = :fencing AND r.status = 'running'
       AND r.status_reason IS NULL AND r.long_lived
       FOR UPDATE
    """
)
# After the lock, in a statement of its own: the claim is still this one and its lease is live on
# the wall clock. A ``WHERE`` in the locking statement is evaluated before any lock wait, so a
# lease that ran out while this waited would pass it.
_STILL_HELD = text(
    """
    SELECT fencing = :fencing AND lease_expires_at IS NOT NULL
           AND lease_expires_at > clock_timestamp()
      FROM m09_orchestrator.runs WHERE id = :id
    """
)
_PAUSE = text(
    """
    UPDATE m09_orchestrator.runs
       SET status = 'waiting', status_reason = :paused,
           workspace_snapshot_file_id = :file_id, workspace_snapshot_digest = :digest
     WHERE id = :id AND fencing = :fencing AND status = 'running'
    """
)


#: ``status_reason`` of a running assistant run whose end M9 decided because its conversation ended
#: (contract M09, amended 2026-11-26, oaf-orchestrator#147): ``queue_input`` refuses input to it,
#: and the terminal write ends it with the same reason.
CLOSING = "conversation_closed"
_CLOSING = text(
    """
    UPDATE m09_orchestrator.runs SET status_reason = :closing
     WHERE id = :id AND fencing = :fencing AND status = 'running' AND status_reason IS NULL
    """
)


_WAKE = text(
    """
    UPDATE m09_orchestrator.runs
       SET status = 'waiting', status_reason = :resume,
           workspace_snapshot_file_id = :file_id, workspace_snapshot_digest = :digest
     WHERE id = :id AND fencing = :fencing AND status = 'running' AND status_reason IS NULL
    """
)


async def is_idle(conn: AsyncConnection, run_id: str, idle_s: float) -> bool:
    """Whether the run is idle now (the module docstring's two conditions)."""
    found = (
        await conn.execute(_IS_IDLE, {"id": str(to_uuid(run_id, "run")), "idle_s": idle_s})
    ).scalar_one_or_none()
    return bool(found)


async def idle_under_lock(conn: AsyncConnection, run_id: str, fencing: int, idle_s: float) -> bool:
    """Take the run's row lock, then read idle in a statement of its own (READ COMMITTED: a fresh
    snapshot, after the lock, on the wall clock). ``False`` when the run is no longer this claim's
    running run. The lock is held to the end of the caller's transaction, which decides on it."""
    run_uuid = str(to_uuid(run_id, "run"))
    locked = (
        await conn.execute(_LOCK_RUNNING, {"id": run_uuid, "fencing": fencing})
    ).scalar_one_or_none()
    if locked is None:
        return False
    held = (
        await conn.execute(_STILL_HELD, {"id": run_uuid, "fencing": fencing})
    ).scalar_one_or_none()
    if not held:
        return False  # the lease lapsed: this worker no longer decides for the run
    return await is_idle(conn, run_id, idle_s)


async def mark_paused(
    conn: AsyncConnection,
    ctx: TenantContext,
    run_id: str,
    fencing: int,
    snapshot: WorkspaceSnapshot,
    idle_s: float,
) -> bool:
    """Step (2): the run ``waiting`` as paused, its snapshot recorded, with its two events;
    ``False`` when it is no longer idle, no longer this claim's, or something was asked of it (a
    cancel) -- then nothing is written and the box carries on."""
    run_uuid = str(to_uuid(run_id, "run"))
    if not await idle_under_lock(conn, run_id, fencing, idle_s):
        return False
    await conn.execute(
        _PAUSE,
        {
            "id": run_uuid,
            "fencing": fencing,
            "paused": PAUSED,
            "file_id": snapshot.file_id,
            "digest": snapshot.digest,
        },
    )
    await insert_events(
        conn,
        ctx.tenant_id,
        run_id,
        [
            RunEventIn(type="run.run.waiting", payload={"run_id": run_id, "wait_kind": "input"}),
            RunEventIn(
                type="run.run.paused",
                payload={"run_id": run_id, "snapshot_file_id": snapshot.file_id},
            ),
        ],
        Actor(kind="system", id="oaf-orchestrator-worker"),
    )
    return True


async def mark_snapshot_woken(
    conn: AsyncConnection,
    ctx: TenantContext,
    run_id: str,
    fencing: int,
    snapshot: WorkspaceSnapshot,
) -> bool:
    """A pause the locked re-check refused after M10 quiesced the box (module docstring): the
    snapshot recorded, the pause's two events written, and the run ``resume_requested`` for the
    park to queue. Under the row lock, with the claim and its lease re-read on the wall clock in a
    statement of their own. ``False`` when the run is no longer this claim's running run with
    nothing asked of it; then nothing is written."""
    run_uuid = str(to_uuid(run_id, "run"))
    locked = (
        await conn.execute(_LOCK_RUNNING, {"id": run_uuid, "fencing": fencing})
    ).scalar_one_or_none()
    if locked is None:
        return False
    held = (
        await conn.execute(_STILL_HELD, {"id": run_uuid, "fencing": fencing})
    ).scalar_one_or_none()
    if not held:
        return False
    moved = await conn.execute(
        _WAKE,
        {
            "id": run_uuid,
            "fencing": fencing,
            "resume": RESUME_REQUESTED,
            "file_id": snapshot.file_id,
            "digest": snapshot.digest,
        },
    )
    if moved.rowcount != 1:
        return False
    await insert_events(
        conn,
        ctx.tenant_id,
        run_id,
        [
            RunEventIn(type="run.run.waiting", payload={"run_id": run_id, "wait_kind": "input"}),
            RunEventIn(
                type="run.run.paused",
                payload={"run_id": run_id, "snapshot_file_id": snapshot.file_id},
            ),
        ],
        Actor(kind="system", id="oaf-orchestrator-worker"),
    )
    return True


async def mark_closing(conn: AsyncConnection, run_id: str, fencing: int, idle_s: float) -> bool:
    """The end of an assistant run whose conversation ended, decided under the run's row lock: idle
    is read again after the lock (``idle_under_lock``) and, still idle, the running run is marked
    ``CLOSING`` in the same transaction, so an input that waited on the lock meets the mark in
    ``queue_input`` and is refused. ``False`` when it is no longer idle or no longer this claim's:
    nothing is written and the run carries on."""
    if not await idle_under_lock(conn, run_id, fencing, idle_s):
        return False
    moved = await conn.execute(
        _CLOSING, {"id": str(to_uuid(run_id, "run")), "fencing": fencing, "closing": CLOSING}
    )
    return moved.rowcount == 1
