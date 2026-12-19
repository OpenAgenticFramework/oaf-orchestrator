# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""0004f against the real database: the card's table rules, the run's host lists and A15.

What is here is what only the schema can refuse or the deadline pass can do: one card per (run,
host) whatever writes it, a host on a card and on nothing else, at most 64 hosts per list, a
card's deadline that never moves its run, and the tenant wall on the setting. The services that
write these rows have their own files (``test_web_access.py``, ``test_host_access.py``).
"""

import uuid
from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m09_orchestrator import PendingActionCreate
from oaf_kernel.db import scoped_transaction
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.pending import PendingActionService
from oaf_orchestrator.pending.deadlines import apply_due_deadlines
from tests.db.support import start_request, wiring
from tests.db.test_pending import links  # noqa: F401  (a fixture)
from tests.dbfixtures import Rows
from tests.fakes import descriptor


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


def plant_card(
    su: psycopg.Connection,
    tenant_id: str,
    run_id: str,
    host: str | None,
    *,
    kind: str = "host_access",
    ago: str = "1 minute",
) -> uuid.UUID:
    """A card as ``ask_host`` writes it, its deadline ``ago`` from now (negative is future)."""
    action = uuid.uuid4()
    su.execute(
        "INSERT INTO m09_orchestrator.pending_actions "
        "(tenant_id, id, kind, run_id, created_by_kind, created_by_run, subject, description, "
        " deadline, deadline_outcome, host) "
        "VALUES (%s, %s, %s, %s, 'run', %s, 's', 'd', now() - CAST(%s AS interval), 'reject', %s)",
        (
            as_uuid(tenant_id),
            action,
            kind,
            as_uuid(run_id),
            as_uuid(run_id),
            ago,
            host,
        ),
    )
    return action


def run_hosts(su: psycopg.Connection, run_id: str) -> tuple[Any, ...]:
    row = su.execute(
        "SELECT status, status_reason, denied_hosts, refused_hosts "
        "FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert row is not None
    return tuple(row)


def card(su: psycopg.Connection, action: uuid.UUID) -> tuple[Any, ...]:
    row = su.execute(
        "SELECT status, answered_by_kind FROM m09_orchestrator.pending_actions WHERE id = %s",
        (action,),
    ).fetchone()
    assert row is not None
    return tuple(row)


async def started(app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows) -> Any:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    return caller, kit, run


async def test_a_second_host_access_card_for_one_run_and_host_is_refused(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    caller, _kit, run = await started(app_engine, worker_engine, rows)
    plant_card(su, caller.tenant_id, run.id, "x.example", ago="-5 minutes")
    with pytest.raises(psycopg.errors.UniqueViolation):
        plant_card(su, caller.tenant_id, run.id, "x.example", ago="-5 minutes")
    # Another host on the same run is its own card, and cards never hold the run: one ordinary
    # open action is still admitted beside them, and a second one is still refused.
    plant_card(su, caller.tenant_id, run.id, "y.example", ago="-5 minutes")
    plant_card(su, caller.tenant_id, run.id, None, kind="form", ago="-5 minutes")
    with pytest.raises(psycopg.errors.UniqueViolation):
        plant_card(su, caller.tenant_id, run.id, None, kind="form", ago="-5 minutes")


async def test_host_access_needs_a_host_and_only_it_has_one(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    caller, _kit, run = await started(app_engine, worker_engine, rows)
    with pytest.raises(psycopg.errors.CheckViolation):
        plant_card(su, caller.tenant_id, run.id, None)
    with pytest.raises(psycopg.errors.CheckViolation):
        plant_card(su, caller.tenant_id, run.id, "x.example", kind="form")


async def test_a_host_scope_is_only_on_an_approved_card(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    caller, _kit, run = await started(app_engine, worker_engine, rows)
    action = plant_card(su, caller.tenant_id, run.id, "x.example", ago="-5 minutes")
    with pytest.raises(psycopg.errors.CheckViolation):
        su.execute(
            "UPDATE m09_orchestrator.pending_actions SET host_scope = 'once' WHERE id = %s",
            (action,),
        )


async def test_the_run_host_lists_hold_at_most_64(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    _caller, _kit, run = await started(app_engine, worker_engine, rows)
    hosts = [f"h{i}.example" for i in range(65)]
    with pytest.raises(psycopg.errors.CheckViolation):
        su.execute(
            "UPDATE m09_orchestrator.runs SET refused_hosts = %s WHERE id = %s",
            (hosts, as_uuid(run.id)),
        )
    su.execute(
        "UPDATE m09_orchestrator.runs SET refused_hosts = %s WHERE id = %s",
        (hosts[:64], as_uuid(run.id)),
    )


async def test_a_card_deadline_never_moves_its_run(
    app_engine,
    worker_engine,
    rows: Rows,
    su,
    links,  # noqa: F811
) -> None:
    """Review Focus 1: the run waits on something else (an open form); the card's deadline
    passes. The card is rejected by the deadline and its host recorded, and the run is exactly as
    it was: before 0004f, A15 would have requeued it."""
    caller, _kit, run = await started(app_engine, worker_engine, rows)
    links(caller.tenant_id)
    box = rows.run_credential_for(run.id, caller.tenant_id)
    pending = PendingActionService(
        engine=app_engine, identity=_kit.identity, descriptors=(descriptor(can_resume=True),)
    )
    await pending.create_pending_action(
        box.context(),
        PendingActionCreate.model_validate(
            {"kind": "form", "run_id": run.id, "subject": "x", "description": "y"}
        ),
    )
    before = run_hosts(su, run.id)
    assert before[0] == "waiting"
    action = plant_card(su, caller.tenant_id, run.id, "x.example")

    assert await apply_due_deadlines(worker_engine) == 1
    assert await apply_due_deadlines(worker_engine) == 0
    assert card(su, action) == ("rejected", "deadline")
    status, reason, denied, refused = run_hosts(su, run.id)
    assert (status, reason) == before[:2]
    assert (denied, refused) == (["x.example"], [])
    events = su.execute(
        "SELECT payload FROM m09_orchestrator.run_events WHERE run_id = %s "
        "AND type = 'run.pending_action.rejected'",
        (as_uuid(run.id),),
    ).fetchall()
    assert [e[0]["kind"] for e in events] == ["host_access"]


async def test_a_card_deadline_on_a_running_run_records_the_host_once(
    app_engine,
    worker_engine,
    rows: Rows,
    su,
    mint: str,
    links,  # noqa: F811
) -> None:
    caller, kit, run = await started(app_engine, worker_engine, rows)
    links(caller.tenant_id)
    claimed = await kit.worker.claim_and_start()
    assert claimed is not None
    assert run_hosts(su, run.id)[0] == "running"
    first = plant_card(su, caller.tenant_id, run.id, "a.example", ago="2 hours")
    second = plant_card(su, caller.tenant_id, run.id, "b.example", ago="1 hour")

    assert await apply_due_deadlines(worker_engine) == 2
    assert await apply_due_deadlines(worker_engine) == 0
    assert card(su, first) == card(su, second) == ("rejected", "deadline")
    status, _reason, denied, _refused = run_hosts(su, run.id)
    assert status == "running"
    assert denied == ["a.example", "b.example"]


async def test_another_tenants_web_access_row_is_invisible(rows: Rows, su, app_engine) -> None:
    a, b = rows.credential("session"), rows.credential("session")
    for caller, mode in ((a, "ask"), (b, "none")):
        su.execute(
            "INSERT INTO m09_orchestrator.web_access_settings (tenant_id, mode) VALUES (%s, %s)",
            (as_uuid(caller.tenant_id), mode),
        )
    async with scoped_transaction(app_engine, a.context()) as conn:
        seen = (
            await conn.execute(text("SELECT mode FROM m09_orchestrator.web_access_settings"))
        ).all()
    assert [row[0] for row in seen] == ["ask"]
