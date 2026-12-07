# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The ledger statements more than one caller shares: the service, and the worker's claim.

Every function runs inside the caller's transaction, scoped to the caller's credential, so the
tenant is the wall's and never a parameter.
"""

from typing import Any

from oaf_kernel.context import Actor
from oaf_kernel.contracts.m09_orchestrator import ChangeRisk, LedgerEntry, RunEventIn, ToolPin
from oaf_kernel.ids import from_uuid
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from oaf_orchestrator.events import insert_events

__all__ = ["COLUMNS", "entry_view", "mark_lost_intents", "operation_event"]

COLUMNS = """
    key, run_id, step_id, item_index, tool, args_digest, state, fencing, result, error,
    reconcile_fencing, gate_action_id, proceeded, proposed_call, change_risk, created_at,
    updated_at
"""

# An ``intended`` entry written under an earlier claim, with no approval still in front of it: that
# claim may have made the call, and nothing says whether it did (contract M9 section 2: "an
# ``intended`` entry left by a crash, timeout or lost box becomes ``outcome_unknown``"). Only an
# intent some caller was told to ``proceed`` with: a gated entry, or one a reconcile found nothing
# for, made no call -- none was allowed -- so it is left as it is, and its next ``begin`` proceeds.
_MARK_LOST = text(
    f"""
    UPDATE m09_orchestrator.operation_ledger
       SET state = 'outcome_unknown', proposed_call = NULL, change_risk = NULL,
           updated_at = now()
     WHERE run_id = :run AND state = 'intended' AND fencing < :fencing
       AND proceeded
 RETURNING {COLUMNS}
    """
)


def entry_view(row: Any) -> LedgerEntry:
    """One row as the contract's ``LedgerEntry``."""
    return LedgerEntry(
        key=row.key,
        run_id=from_uuid(row.run_id, "run"),
        step_id=row.step_id,
        item_index=row.item_index,
        tool=ToolPin.model_validate(row.tool),
        # oaf-kernel#176: the recorded intent's digest. Metadata, not *data*, so a summary-only
        # run keeps it, and a resumed box tells which call an unsettled write was from.
        args_digest=row.args_digest,
        state=row.state,
        fencing=row.fencing,
        result=row.result,
        error=row.error,
        created_at=row.created_at,
        updated_at=row.updated_at,
        # OpenAgenticFramework#597: what the gate classified and how it was answered, which the
        # target module's write boundary reads through ``getOperation``.
        change_risk=_change_risk(row),
    )


def _change_risk(row: Any) -> ChangeRisk | None:
    """The row's ``change_risk``, or ``None`` for a read that does not select it (the run's
    operation list selects its own columns)."""
    stored = getattr(row, "change_risk", None)
    return None if stored is None else ChangeRisk.model_validate(stored)


def operation_event(row: Any) -> RunEventIn:
    """Section 4 ``run.operation.<state>``: ``run_id``, ``step_id``, ``key``, ``tool``. Never the
    arguments or the result, which are the run's data and live only on the entry."""
    return RunEventIn(
        type=f"run.operation.{row.state}",
        payload={
            "run_id": from_uuid(row.run_id, "run"),
            "step_id": row.step_id,
            "key": row.key,
            "tool": row.tool,
        },
    )


async def mark_lost_intents(
    conn: AsyncConnection, tenant_id: str, run_uuid: str, fencing: int, actor: Actor
) -> int:
    """Turn every intent of an earlier claim into ``outcome_unknown``, with its event.

    Called by the worker at each claim and by every ledger operation before it decides, so the
    rule holds whichever runs first: a claim that never reached its box still leaves the earlier
    intents marked, and a box call that raced the claim's write still sees them marked.
    """
    rows = (await conn.execute(_MARK_LOST, {"run": run_uuid, "fencing": fencing})).all()
    if rows:
        await insert_events(
            conn,
            tenant_id,
            from_uuid(rows[0].run_id, "run"),
            [operation_event(row) for row in rows],
            actor,
        )
    return len(rows)
