# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""0004h: the owners that bypass the tenant wall read only the columns their bodies name
(OpenAgenticFramework#229).

Two halves. The reads are exactly the ones listed here, from the catalogue and by attempting one
that is not. And every body these owners hold still runs, on rows it finds: Postgres checks a
statement's columns when it starts, so a column left out of the grant fails the call. The other
suites in this directory run each body's other branches on the same grants.
"""

import uuid
from typing import Any

import psycopg
import pytest
from oaf_kernel.db import maintenance_transaction, no_tenant_transaction
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.db.support import wiring
from tests.db.test_lifecycle import (
    Tenancy,
    as_uuid,
    counts,
    plant_every_tenant_table,
    start,
    state,
    tenancy,
)
from tests.db.test_web_access_schema import plant_card
from tests.dbfixtures import Rows

__all__ = ["tenancy"]

SCHEMA = "m09_orchestrator"
DEFINER = SCHEMA + "_definer"
READER = SCHEMA + "_run_events_reader"
EVENT_JOBS = SCHEMA + "_event_jobs"
RUN_CHECK = SCHEMA + "_run_check"
PURGE = "oaf_purge"

# Written out by hand and not taken from the migration, which could be wrong too.
READS: dict[str, dict[str, set[str]]] = {
    DEFINER: {
        "runs": {
            "tenant_id",
            "id",
            "status",
            "status_reason",
            "attempt",
            "max_attempts",
            "fencing",
            "lease_owner",
            "lease_expires_at",
            "box_id",
            "max_run_time_s",
            "queued_at",
            "started_at",
            "parent_deadline",
            "denied_hosts",
        },
        "run_seq": {"tenant_id", "run_id", "seq"},
        "event_epoch": {"epoch"},
        "pending_actions": {
            "tenant_id",
            "id",
            "run_id",
            "kind",
            "status",
            "deadline",
            "deadline_outcome",
            "host",
            "created_by_subject",
            "created_by_user",
        },
        "waits": {
            "tenant_id",
            "id",
            "run_id",
            "kind",
            "target_id",
            "wake_at",
            "state",
            "created_at",
            "step_key",
        },
        "run_settings": {"tenant_id", "retention_days"},
        "run_cap_default": {"id", "cap"},
        "run_cap_overrides": {"tenant_id", "cap"},
    },
    READER: {
        "runs": {"tenant_id", "id", "definition_kind", "definition_id"},
        "run_events": {"tenant_id", "run_id", "seq", "id", "type", "xact"},
    },
    EVENT_JOBS: {"run_events": {"tenant_id", "id"}},
    RUN_CHECK: {"runs": {"id"}},
    PURGE: {
        table: {"tenant_id"}
        for table in (
            "oaf_internal_idempotency",
            "operation_ledger",
            "pending_actions",
            "run_cap_overrides",
            "run_events",
            "run_idempotency",
            "run_inputs",
            "run_seq",
            "run_settings",
            "run_threads",
            "runs",
            "steps",
            "waits",
            "web_access_settings",
        )
    },
}


@pytest.mark.parametrize("owner", sorted(READS))
def test_each_owner_reads_exactly_the_columns_its_bodies_name(
    su: psycopg.Connection, owner: str
) -> None:
    found: dict[str, set[str]] = {}
    for table, column in su.execute(
        "SELECT c.relname, a.attname FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid "
        "WHERE c.relnamespace = %s::regnamespace AND c.relkind IN ('r', 'p') AND a.attnum > 0 "
        "AND NOT a.attisdropped AND has_column_privilege(%s, c.oid, a.attnum, 'SELECT')",
        (SCHEMA, owner),
    ).fetchall():
        found.setdefault(table, set()).add(column)
    assert found == READS[owner]


@pytest.mark.parametrize(
    ("owner", "refused", "allowed"),
    [
        (DEFINER, "input FROM m09_orchestrator.runs", "status"),
        (DEFINER, "output FROM m09_orchestrator.runs", "id"),
        (DEFINER, "payload FROM m09_orchestrator.run_events", None),
        (DEFINER, "form_values FROM m09_orchestrator.pending_actions", "status"),
        (DEFINER, "* FROM m09_orchestrator.waits", "state"),
        (READER, "epoch FROM m09_orchestrator.event_epoch", None),
        (PURGE, "input FROM m09_orchestrator.runs", "tenant_id"),
        (PURGE, "result FROM m09_orchestrator.operation_ledger", "tenant_id"),
    ],
)
def test_an_owner_is_refused_a_column_no_body_of_its_names(
    su: psycopg.Connection, owner: str, refused: str, allowed: str | None
) -> None:
    su.execute(f"SET SESSION AUTHORIZATION {owner}")
    with pytest.raises(psycopg.errors.InsufficientPrivilege, match="permission denied for table"):
        su.execute(f"SELECT {refused}")
    if allowed is not None:
        su.execute(f"SELECT {allowed} FROM {refused.partition(' FROM ')[2]}")


class Bodies:
    """Calls a function by its signature, and remembers which ones were called."""

    def __init__(self) -> None:
        self.ran: set[str] = set()

    async def call(self, conn: Any, signature: str, *args: object) -> list[tuple[Any, ...]]:
        name, _, types = signature.rstrip(")").partition("(")
        kinds = [t for t in types.split(",") if t]
        assert len(args) == len(kinds)
        holes = ", ".join(f"CAST(:a{i} AS {kind})" for i, kind in enumerate(kinds))
        found = await conn.execute(
            text(f"SELECT * FROM {name}({holes})"),
            {f"a{i}": str(arg) for i, arg in enumerate(args)},
        )
        self.ran.add(signature)
        return [tuple(row) for row in found.all()]


async def test_every_body_of_these_owners_runs_on_its_narrow_reads(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    consumers_engine: AsyncEngine,
    files_maintenance_engine: AsyncEngine,
    rows: Rows,
    tenancy: Tenancy,
    su: psycopg.Connection,
    mint: str,
) -> None:
    caller, other = rows.credential("session"), rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    bodies = Bodies()
    tenant = as_uuid(caller.tenant_id)
    tenancy.emit(caller.tenant_id, "tenancy.tenant.reactivated")  # leaves the tenant active

    async def worker(signature: str, *args: object) -> list[tuple[Any, ...]]:
        async with no_tenant_transaction(worker_engine) as conn:
            return await bodies.call(conn, signature, *args)

    # A claim, its heartbeat and its fence; then the lease lapses and the reaper takes it back.
    claimed = await start(kit, caller, "claimed")
    (run_id, _, fencing, *_rest) = (await worker("oaf.claim_run()"))[0]
    assert run_id == as_uuid(claimed)
    assert await worker("oaf.claim_is_current(uuid,bigint)", run_id, fencing) == [(True,)]
    assert (await worker("oaf.renew_run_lease(uuid,bigint)", run_id, fencing))[0][0] is not None
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 minute' "
        "WHERE id = %s",
        (run_id,),
    )
    assert run_id in [r[0] for r in await worker("oaf.claim_expired_runs()")]

    # One due row for each of the six loops of the deadlines, and a card of each branch.
    due = {}
    for name in ("deadline", "asked", "too_long", "parent", "child", "parent_limit", "timer"):
        due[name] = await start(kit, caller, name)
        su.execute(
            "UPDATE m09_orchestrator.runs SET status = 'waiting', started_at = now() WHERE id = %s",
            (as_uuid(due[name]),),
        )
    action = uuid.uuid4()
    su.execute(
        "INSERT INTO m09_orchestrator.pending_actions (tenant_id, id, kind, run_id, "
        "created_by_kind, created_by_subject, subject, description, deadline, deadline_outcome) "
        "VALUES (%s, %s, 'form', %s, 'session', 'usr_planted', 's', 'd', "
        "now() - interval '1 minute', 'fail_run')",
        (tenant, action, as_uuid(due["deadline"])),
    )
    # A site card past its deadline: its host is recorded on the run, which stays as it is.
    plant_card(su, caller.tenant_id, due["child"], "site.example.com")
    su.execute(
        "UPDATE m09_orchestrator.runs SET status_reason = 'resume_requested', "
        "lease_owner = 'planted', lease_expires_at = now() - interval '1 minute' WHERE id = %s",
        (as_uuid(due["asked"]),),
    )
    su.execute(
        "UPDATE m09_orchestrator.runs SET started_at = now() - interval '10 days', "
        "max_run_time_s = 1 WHERE id = %s",
        (as_uuid(due["too_long"]),),
    )
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'succeeded', ended_at = now() WHERE id = %s",
        (as_uuid(due["child"]),),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.waits (tenant_id, id, run_id, kind, target_id) "
        "VALUES (%s, %s, %s, 'child', %s)",
        (tenant, uuid.uuid4(), as_uuid(due["parent"]), as_uuid(due["child"])),
    )
    su.execute(
        "UPDATE m09_orchestrator.runs SET parent_deadline = now() - interval '1 minute' "
        "WHERE id = %s",
        (as_uuid(due["parent_limit"]),),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.waits (tenant_id, id, run_id, kind, wake_at) "
        "VALUES (%s, %s, %s, 'timer', now() - interval '1 minute')",
        (tenant, uuid.uuid4(), as_uuid(due["timer"])),
    )
    assert await worker("oaf.enqueue_due_waits()") == [(7,)]
    assert su.execute(
        "SELECT denied_hosts FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(due["child"]),)
    ).fetchone() == (["site.example.com"],)
    assert {name: state(su, run)[:2] for name, run in due.items()} == {
        "deadline": ("failed", "pending_action_timeout"),
        "asked": ("queued", "resumed"),
        "too_long": ("timed_out", "max_run_time"),
        "parent": ("queued", "resumed"),
        "child": ("succeeded", None),
        "parent_limit": ("timed_out", "parent_limit"),
        "timer": ("queued", "resumed"),
    }

    # The event worker.
    (event, xact) = su.execute(
        "SELECT id, xact::text::bigint FROM m09_orchestrator.run_events WHERE run_id = %s LIMIT 1",
        (as_uuid(due["deadline"]),),
    ).fetchone() or (None, 0)
    read = await worker(f"{SCHEMA}.read_run_events(bigint,integer)", xact - 1, 1000)
    assert event in [r[1] for r in read]
    await worker(f"{SCHEMA}.enqueue_event_job(uuid,text)", event, "m13")
    # These two are called by other modules' definers and by no login: called here as their owner.
    for owner, signature, arg, expected in (
        (RUN_CHECK, f"{SCHEMA}.run_committed(uuid)", as_uuid(due["child"]), True),
        (DEFINER, "oaf.pending_action_binding(uuid)", action, tenant),
    ):
        with su.transaction():
            su.execute(f"SET LOCAL ROLE {owner}")
            name = signature.partition("(")[0]
            answered = su.execute(f"SELECT * FROM {name}(%s)", (arg,)).fetchone()
        assert answered is not None and answered[0] == expected, signature
        bodies.ran.add(signature)

    # A deletion ends what is left, and the purge then takes every row.
    deleted = tenancy.emit(caller.tenant_id, "tenancy.tenant.deleted")
    async with maintenance_transaction(consumers_engine) as conn:
        assert (await bodies.call(conn, f"{SCHEMA}.on_tenant_lifecycle(uuid)", deleted))[0][0] >= 3
    kept = await start(kit, other, "kept")
    plant_every_tenant_table(su, caller, claimed)
    plant_every_tenant_table(su, other, kept)
    tenancy.claim_purge(caller.tenant_id)
    before = counts(su, other.tenant_id)
    async with maintenance_transaction(files_maintenance_engine) as conn:
        await bodies.call(conn, f"{SCHEMA}.purge_tenant_rows(uuid)", tenant)
    assert set(counts(su, caller.tenant_id).values()) == {0}
    assert counts(su, other.tenant_id) == before
    su.execute("DELETE FROM oaf.jobs WHERE event_id = %s", (event,))

    owned = su.execute(
        "SELECT p.oid::regprocedure::text FROM pg_proc p JOIN pg_roles r ON r.oid = p.proowner "
        "WHERE r.rolname = ANY(%s) OR (r.rolname = %s AND p.pronamespace = %s::regnamespace)",
        ([DEFINER, READER, EVENT_JOBS, RUN_CHECK], PURGE, SCHEMA),
    ).fetchall()
    assert bodies.ran == {r[0] for r in owned}
