# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M9's tenancy lifecycle consumer (contract M9 section 4 *Consumed*; README *Event consumers*).

M2 writes ``tenancy.tenant.suspended``, ``reactivated``, ``deleted`` and ``restored`` to its outbox
in the transaction of the change. M9 consumes them as **installation maintenance**, because a
suspended or deleted tenant's credentials are refused, so no tenant credential could apply them:

1. **Read** M2's outbox through M2's own reader, ``m02_tenancy.read_outbox(bigint, int)`` (A76),
   as the run worker's login, which holds ``EXECUTE`` on it. A76 returns event ids, types and the
   transaction cursor of whole finished transactions, never a payload or a tenant.
2. **Apply** each lifecycle event through M9's own ``m09_orchestrator.on_tenant_lifecycle(uuid)``
   (A85), as this process's own maintenance login, ``oaf_orchestrator_consumers`` (oaf-api#406),
   the one login A85's body accepts. A85 takes the tenant from M2's row through
   A78, never from here. This process only passes an event id it was handed by M2's reader.

**Exactly once, across restarts.** The cursor is a row, ``m09_orchestrator.lifecycle_cursor``, not
a variable. Each whole outbox transaction is applied, and the cursor moved past it, in **one**
maintenance transaction. A crash before the commit applies nothing and moves nothing, and a crash
after it leaves nothing to replay. Replaying matters: a ``suspended`` applied again after a later
``reactivated`` would cancel runs started since.

**Two consumers at once are safe.** The apply transaction locks the cursor row and checks it still
holds the value this poll read from. If another consumer moved it, nothing is applied and the
poll ends; the next poll reads from where that consumer stopped.

**A failure stops the poll, not the process.** If A85 refuses an event, for example because a
grant is missing, that transaction rolls back and the cursor stays before it. The error is logged
by type alone, and the event is offered again at the next poll. A lifecycle event is never skipped
to keep the loop moving.

Wake-ups are ADR 0015's backstop poll. M2's outbox raises no ``NOTIFY`` yet (oaf-api's event worker
says the same), so there is no channel to listen on.
"""

import asyncio
import logging
import signal
import uuid
from collections.abc import Sequence
from dataclasses import dataclass

from oaf_kernel.db import create_engine, maintenance_transaction, no_tenant_transaction
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.settings import Settings

logger = logging.getLogger("oaf_orchestrator.consumers")

__all__ = [
    "LIFECYCLE_TYPES",
    "TenancyLifecycleConsumer",
    "build_consumer",
    "main",
    "serve",
]

#: The four types M2 section 4 names for the lifecycle read path; A78 refuses every other type.
LIFECYCLE_TYPES = frozenset(
    {
        "tenancy.tenant.suspended",
        "tenancy.tenant.reactivated",
        "tenancy.tenant.deleted",
        "tenancy.tenant.restored",
    }
)

# A76, M2's reader: whole finished transactions after the cursor, in (xact, seq) order.
_READ = text(
    "SELECT xact, event_id, event_type FROM m02_tenancy.read_outbox(:after, :n) ORDER BY xact, seq"
)
_CURSOR = text("SELECT xact FROM m09_orchestrator.lifecycle_cursor")
_CURSOR_LOCKED = text("SELECT xact FROM m09_orchestrator.lifecycle_cursor FOR UPDATE")
_MOVE = text("UPDATE m09_orchestrator.lifecycle_cursor SET xact = :xact")
_APPLY = text("SELECT m09_orchestrator.on_tenant_lifecycle(CAST(:event AS uuid))")


@dataclass(frozen=True)
class _Event:
    xact: int
    event_id: uuid.UUID
    event_type: str


class TenancyLifecycleConsumer:
    """One poll at a time: read M2's outbox after the stored cursor, apply, move the cursor.

    ``reader`` is the run worker's login (A76's grantee), ``maint`` the maintenance login (A85's
    grantee and the cursor's only reader). Both engines must come from ``create_engine``.
    """

    def __init__(self, reader: AsyncEngine, maint: AsyncEngine, *, limit: int = 500) -> None:
        self._reader = reader
        self._maint = maint
        self._limit = limit

    async def poll_once(self) -> int:
        """Apply what is new; the number of lifecycle events applied.

        Each outbox transaction is applied whole, with the cursor's move, in one maintenance
        transaction. A transaction holding no lifecycle event still moves the cursor, so a busy
        outbox of other M2 events is read once and not again.
        """
        async with maintenance_transaction(self._maint) as conn:
            cursor = int((await conn.execute(_CURSOR)).scalar_one())
        async with no_tenant_transaction(self._reader) as conn:
            rows = (await conn.execute(_READ, {"after": cursor, "n": self._limit})).all()
        events = [_Event(int(r.xact), r.event_id, str(r.event_type)) for r in rows]
        applied = 0
        for xact, group in _by_transaction(events):
            async with maintenance_transaction(self._maint) as conn:
                held = int((await conn.execute(_CURSOR_LOCKED)).scalar_one())
                if held != cursor:
                    # Another consumer moved it since this poll read it: what follows is its to
                    # apply, from where it is now. Nothing here is applied twice.
                    return applied
                for event in group:
                    if event.event_type in LIFECYCLE_TYPES:
                        await conn.execute(_APPLY, {"event": str(event.event_id)})
                        applied += 1
                await conn.execute(_MOVE, {"xact": xact})
            cursor = xact
        return applied


def _by_transaction(events: Sequence[_Event]) -> list[tuple[int, list[_Event]]]:
    """The events grouped by outbox transaction, in the reader's order.

    A76 returns rows in ``(xact, seq)`` order and keeps a transaction whole, so grouping adjacent
    rows is enough. The cursor moves only past a whole transaction: moving it to the ``xact`` of the
    first event of a transaction would skip that transaction's other events, because the next read
    is strictly after it.
    """
    groups: list[tuple[int, list[_Event]]] = []
    for event in events:
        if groups and groups[-1][0] == event.xact:
            groups[-1][1].append(event)
        else:
            groups.append((event.xact, [event]))
    return groups


def build_consumer(settings: Settings) -> tuple[TenancyLifecycleConsumer, list[AsyncEngine]]:
    """The consumer from settings: the worker's login reads, the maintenance login applies."""
    reader = create_engine(settings.database_conninfo_url(), pool_pre_ping=True)
    maint = create_engine(settings.maint_conninfo_url(), pool_pre_ping=True)
    return TenancyLifecycleConsumer(reader, maint), [reader, maint]


async def serve(settings: Settings, consumer: TenancyLifecycleConsumer | None = None) -> None:
    """Poll until the process is asked to stop. ``consumer`` is injected in tests."""
    engines: list[AsyncEngine] = []
    if consumer is None:
        consumer, engines = build_consumer(settings)
    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    for name in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(name, stopping.set)
    try:
        while not stopping.is_set():
            try:
                await consumer.poll_once()
            except Exception as exc:  # noqa: BLE001 -- one failed poll must not end the loop
                # By type alone: a database error's text can quote a statement's parameters.
                logger.error("tenancy lifecycle poll failed: %s", type(exc).__name__)
            try:
                await asyncio.wait_for(stopping.wait(), timeout=settings.consumer_poll_s)
            except TimeoutError:
                continue
    finally:
        for engine in engines:
            await engine.dispose()


def main() -> None:
    asyncio.run(serve(Settings()))


if __name__ == "__main__":
    main()
