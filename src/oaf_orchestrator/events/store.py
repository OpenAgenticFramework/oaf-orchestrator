# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``run_events``: the seq-locked append and the cursor read (ADR 0015, contract M9 section 2).

**Persist before notify (rule 1).** ``insert_events`` takes a connection, never an engine: every
caller already holds the transaction that moved the run's state, and the events go in **that**
transaction with no ``NOTIFY``. A transition that rolls back leaves nothing behind in the stream.
Once the transaction commits, the run's last seq is handed to this process's coalescer
(``events.coalescer``), which notifies the hubs; a transition that rolls back is never announced.

**Why the counter is a row and not a sequence.** ``seq`` must be handed out in **commit** order, so
that a reader paging by ``seq`` can never be shown event 5 before event 4 exists. A Postgres
sequence hands out numbers in *call* order and does not roll back, which allows both a gap and an
inversion. So an append locks the run's ``run_seq`` row, and that lock is what orders two
concurrent appends: the second waits, reads the number the first committed, and follows it.
"""

import json
import uuid
from collections.abc import Sequence

from oaf_kernel.context import Actor
from oaf_kernel.contracts.m09_orchestrator import EventBatch, RunEventIn
from oaf_kernel.ids import from_uuid, to_uuid
from oaf_kernel.run_events import EventCursor, RunEvent
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from oaf_orchestrator.events.coalescer import note_pointer

__all__ = ["current_epoch", "insert_events", "read_events", "run_visible"]

_LOCK_SEQ = text(
    """
    SELECT seq FROM m09_orchestrator.run_seq
     WHERE tenant_id = :tenant AND run_id = :run
       FOR UPDATE
    """
)
_SET_SEQ = text(
    "UPDATE m09_orchestrator.run_seq SET seq = :seq WHERE tenant_id = :tenant AND run_id = :run"
)
_EPOCH = text("SELECT epoch FROM m09_orchestrator.event_epoch")
_INSERT = text(
    """
    INSERT INTO m09_orchestrator.run_events
         (tenant_id, run_id, seq, epoch, id, type, time, actor_kind, actor_id, payload,
          schema_version)
    VALUES (:tenant, :run, :seq, :epoch, :id, :type, now(), :actor_kind, :actor_id,
            CAST(:payload AS jsonb), :schema_version)
 RETURNING id, seq, epoch, time
    """
)
# Within one epoch, in order, after a position. The epoch is read in the same snapshot as the rows
# (contract M9 section 2 ``read_events``), so a reader cannot be told "no reset" by one statement
# and handed another epoch's rows by the next.
_READ = text(
    """
    SELECT id, seq, epoch, type, time, actor_kind, actor_id, payload, schema_version
      FROM m09_orchestrator.run_events
     WHERE tenant_id = :tenant AND run_id = :run AND epoch = :epoch AND seq > :after
     ORDER BY seq
     LIMIT :limit
    """
)


async def insert_events(
    conn: AsyncConnection,
    tenant_id: str,
    run_id: str,
    events: Sequence[RunEventIn],
    actor: Actor,
) -> list[RunEvent]:
    """Append ``events`` to ``run_id``'s stream in ``conn``'s transaction, in the order given.

    The caller has already decided that these events are allowed; this stores them. It locks the
    run's counter row first, so two appends in flight commit in a single order and ``seq`` has no
    gap and no duplicate.
    """
    if not events:
        return []
    tenant = str(to_uuid(tenant_id, "ten"))
    run = str(to_uuid(run_id, "run"))
    params = {"tenant": tenant, "run": run}
    last = (await conn.execute(_LOCK_SEQ, params)).scalar_one()
    epoch = (await conn.execute(_EPOCH)).scalar_one()
    stored: list[RunEvent] = []
    for offset, event in enumerate(events, start=1):
        row = (
            await conn.execute(
                _INSERT,
                {
                    **params,
                    "seq": last + offset,
                    "epoch": epoch,
                    "id": str(uuid.uuid4()),
                    "type": event.type,
                    "actor_kind": actor.kind,
                    "actor_id": actor.id,
                    "payload": json.dumps(event.payload),
                    "schema_version": event.schema_version,
                },
            )
        ).one()
        stored.append(
            RunEvent(
                id=from_uuid(row.id, "evt"),
                tenant_id=tenant_id,
                run_id=run_id,
                seq=row.seq,
                epoch=row.epoch,
                type=event.type,
                time=row.time,
                actor=actor,
                payload=event.payload,
                schema_version=event.schema_version,
            )
        )
    await conn.execute(_SET_SEQ, {**params, "seq": last + len(events)})
    # Announced after this transaction commits, never inside it (writer contract rules 1-2).
    note_pointer(conn, run, last + len(events))
    return stored


_RUN_VISIBLE = text("SELECT 1 FROM m09_orchestrator.runs WHERE id = :id")


async def run_visible(conn: AsyncConnection, run_id: str) -> bool:
    """Whether the run is behind the wall of ``conn``'s credential: what a stream's subscriber
    must still pass before a hub hands it another row."""
    found = await conn.execute(_RUN_VISIBLE, {"id": str(to_uuid(run_id, "run"))})
    return found.first() is not None


async def current_epoch(conn: AsyncConnection) -> int:
    """The installation's failover epoch, as the event stream reads it (ADR 0015 rule 8)."""
    return int((await conn.execute(_EPOCH)).scalar_one())


async def read_events(
    conn: AsyncConnection,
    tenant_id: str,
    run_id: str,
    after: EventCursor | None,
    limit: int,
) -> EventBatch:
    """The run's events after ``after``, and whether the reader's position was from another epoch.

    ``reset`` is True when the caller named an epoch the store has moved past: its position means
    nothing in the current stream, so it is sent the stream from the beginning rather than a page
    that silently skips whatever the rebuild changed (ADR 0015 rule 8).
    """
    tenant = str(to_uuid(tenant_id, "ten"))
    run = str(to_uuid(run_id, "run"))
    epoch = (await conn.execute(_EPOCH)).scalar_one()
    reset = after is not None and after.epoch != epoch
    start = 0 if after is None or reset else after.seq
    rows = (
        await conn.execute(
            _READ,
            {"tenant": tenant, "run": run, "epoch": epoch, "after": start, "limit": limit},
        )
    ).all()
    return EventBatch(
        items=[
            RunEvent(
                id=from_uuid(row.id, "evt"),
                tenant_id=tenant_id,
                run_id=run_id,
                seq=row.seq,
                epoch=row.epoch,
                type=row.type,
                time=row.time,
                actor=Actor(kind=row.actor_kind, id=row.actor_id),
                payload=row.payload,
                schema_version=row.schema_version,
            )
            for row in rows
        ],
        reset=reset,
    )
