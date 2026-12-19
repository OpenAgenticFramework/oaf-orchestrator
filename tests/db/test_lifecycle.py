# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Tenant lifecycle, tenant purge and queue depth against the real definers (migration 0003c).

* **A85** ``on_tenant_lifecycle``: what a suspension and a deletion mark, that the tenant comes from
  M2's row and never from the caller, that another tenant's runs are never touched, and that a
  worker holding a marked run loses its lease at its next heartbeat.
* **The consumer**: one whole outbox transaction applied with the cursor's move, exactly once,
  never skipping an event A85 refused.
* **The purge**: every table of the schema that has a ``tenant_id`` column, read from the
  catalogue rather than from the migration, is emptied of the tenant and of nobody else, and only
  once M2 has claimed the tenant's purge.
* **A30** ``queue_depth``: counts across the installation, two numbers, and served over the
  internal listener with no credential.

M2's rows (outbox events, the tenant row and its purge schedule) are planted by the superuser, as
the other database tests plant M1's credentials: M9 never writes them.
"""

import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

import psycopg
import pytest
from oaf_kernel.db import maintenance_transaction, no_tenant_transaction
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator import consumers
from oaf_orchestrator.consumers import TenancyLifecycleConsumer
from oaf_orchestrator.engine.claim import claim_run, renew_run_lease
from tests.db.support import start_request, wiring
from tests.db.test_internal_app import app, call
from tests.dbfixtures import Credential, Rows

APPLY = text("SELECT m09_orchestrator.on_tenant_lifecycle(CAST(:event AS uuid))")
PURGE = text("SELECT m09_orchestrator.purge_tenant_rows(CAST(:tenant AS uuid))")
DEPTH = text("SELECT depth, oldest_wait_s FROM oaf.queue_depth()")
# Every table of M9's schema with a tenant column, from the catalogue: a table the purge forgot is
# in this list whether or not anyone wrote it down.
TENANT_TABLES = """
SELECT c.relname FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
  JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'tenant_id' AND NOT a.attisdropped
 WHERE n.nspname = 'm09_orchestrator' AND c.relkind IN ('r', 'p')
 ORDER BY 1
"""


#: The ``oaf.tenant_links.state`` each lifecycle event leaves behind (M2's definers write both).
LINK_STATE = {
    "tenancy.tenant.suspended": "suspended",
    "tenancy.tenant.reactivated": "active",
    "tenancy.tenant.deleted": "deleted",
    "tenancy.tenant.restored": "active",
}


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


@dataclass
class Tenancy:
    """M2's rows a test planted, removed when it ends, and the cursor put back."""

    su: psycopg.Connection
    events: list[uuid.UUID] = field(default_factory=list)
    tenants: list[uuid.UUID] = field(default_factory=list)
    links: list[uuid.UUID] = field(default_factory=list)

    def emit(self, tenant: str | uuid.UUID, event_type: str) -> uuid.UUID:
        """One M2 outbox row and the lifecycle state it leaves in ``oaf.tenant_links``, committed
        together, as M2's change writes them."""
        event = uuid.uuid4()
        tenant_id = tenant if isinstance(tenant, uuid.UUID) else as_uuid(tenant)
        new_state = LINK_STATE.get(event_type)
        with self.su.transaction():
            self.su.execute(
                "INSERT INTO m02_tenancy.outbox "
                "(id, tenant_id, type, actor_kind, actor_id, payload) "
                "VALUES (%s, %s, %s, 'system', 'planted', '{}'::jsonb)",
                (event, tenant_id, event_type),
            )
            if new_state is not None:
                self.su.execute(
                    "INSERT INTO oaf.tenant_links (tenant_id, state) VALUES (%s, %s) "
                    "ON CONFLICT (tenant_id) DO UPDATE SET state = EXCLUDED.state",
                    (tenant_id, new_state),
                )
                self.links.append(tenant_id)
        self.events.append(event)
        return event

    def claim_purge(self, tenant: str) -> None:
        """A deleted tenant whose grace has ended and whose purge M2 has claimed (A25)."""
        tenant_id = as_uuid(tenant)
        self.su.execute(
            "INSERT INTO m02_tenancy.tenants (id, name, kind, state, deleted_at, purge_after) "
            "VALUES (%s, 'planted', 'standard', 'deleted', now() - interval '31 days', "
            "        now() - interval '1 day')",
            (tenant_id,),
        )
        self.su.execute(
            "INSERT INTO m02_tenancy.purge_schedule (tenant_id, purge_after, claimed_at) "
            "VALUES (%s, now() - interval '1 day', now())",
            (tenant_id,),
        )
        self.tenants.append(tenant_id)

    def cursor(self) -> int:
        row = self.su.execute("SELECT xact FROM m09_orchestrator.lifecycle_cursor").fetchone()
        assert row is not None
        return int(row[0])

    def start_at_the_head(self) -> None:
        """Past every outbox row already there, so a consumer test reads only its own."""
        self.su.execute(
            "UPDATE m09_orchestrator.lifecycle_cursor "
            "SET xact = (SELECT COALESCE(max(xact::text::bigint), 0) FROM m02_tenancy.outbox)"
        )

    def cleanup(self) -> None:
        if self.links:
            self.su.execute("DELETE FROM oaf.tenant_links WHERE tenant_id = ANY(%s)", (self.links,))
        if self.events:
            self.su.execute("DELETE FROM m02_tenancy.outbox WHERE id = ANY(%s)", (self.events,))
        if self.tenants:
            self.su.execute(
                "DELETE FROM m02_tenancy.purge_schedule WHERE tenant_id = ANY(%s)", (self.tenants,)
            )
            self.su.execute("DELETE FROM m02_tenancy.tenants WHERE id = ANY(%s)", (self.tenants,))
        self.su.execute("UPDATE m09_orchestrator.lifecycle_cursor SET xact = 0")


@pytest.fixture
def tenancy(su: psycopg.Connection) -> Iterator[Tenancy]:
    planted = Tenancy(su)
    try:
        yield planted
    finally:
        planted.cleanup()


async def start(kit: Any, caller: Credential, key: str) -> str:
    return (await kit.service.start_run(caller.context(), start_request(key=key))).id


def set_status(su: psycopg.Connection, run_id: str, status: str) -> None:
    """Move a planted run to ``status`` with the columns that state carries."""
    if status in ("starting", "running"):
        su.execute(
            "UPDATE m09_orchestrator.runs SET status = %s, fencing = 1, attempt = 1, "
            "lease_owner = 'planted', lease_expires_at = now() + interval '30 seconds', "
            "box_id = 'box_planted' WHERE id = %s",
            (status, as_uuid(run_id)),
        )
    else:
        su.execute(
            "UPDATE m09_orchestrator.runs SET status = %s WHERE id = %s",
            (status, as_uuid(run_id)),
        )


def state(su: psycopg.Connection, run_id: str) -> tuple[Any, ...]:
    row = su.execute(
        "SELECT status, status_reason, lease_owner, lease_expires_at, box_id, "
        "       ended_at IS NOT NULL FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert row is not None
    return tuple(row)


async def apply(consumers_engine: AsyncEngine, event: uuid.UUID) -> int:
    async with maintenance_transaction(consumers_engine) as conn:
        return int((await conn.execute(APPLY, {"event": str(event)})).scalar_one())


async def four_runs(kit: Any, caller: Credential, su: psycopg.Connection) -> dict[str, str]:
    """One run of the caller's tenant in each state a lifecycle event can find a live run in."""
    runs = {}
    for status in ("queued", "starting", "running", "waiting"):
        runs[status] = await start(kit, caller, f"k-{status}")
        set_status(su, runs[status], status)
    return runs


# --- A85 ------------------------------------------------------------------------------------------


async def test_a_suspension_cancels_queued_and_claimed_runs_and_keeps_waiting_ones(
    app_engine, worker_engine, consumers_engine, rows: Rows, tenancy: Tenancy, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    runs = await four_runs(kit, caller, su)
    done = await start(kit, caller, "k-done")
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'succeeded', ended_at = now() WHERE id = %s",
        (as_uuid(done),),
    )

    suspended = tenancy.emit(caller.tenant_id, "tenancy.tenant.suspended")
    marked = await apply(consumers_engine, suspended)

    assert marked == 3
    for status in ("queued", "starting", "running"):
        assert state(su, runs[status]) == ("cancelled", "tenant_suspended", None, None, None, True)
    assert state(su, runs["waiting"])[:2] == ("waiting", None)
    assert state(su, done)[:2] == ("succeeded", None)
    events = await kit.service.read_events(caller.context(), runs["running"], None, 50)
    last = events.items[-1]
    assert last.type == "run.run.cancelled"
    assert last.payload["reason"] == "tenant_suspended"
    assert last.payload["by"]["kind"] == "system"


async def test_a_deletion_cancels_every_live_run_waiting_ones_included(
    app_engine, worker_engine, consumers_engine, rows: Rows, tenancy: Tenancy, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    runs = await four_runs(kit, caller, su)

    marked = await apply(consumers_engine, tenancy.emit(caller.tenant_id, "tenancy.tenant.deleted"))

    assert marked == 4
    for run_id in runs.values():
        assert state(su, run_id) == ("cancelled", "tenant_deleted", None, None, None, True)


async def test_a_suspension_applied_after_a_reactivation_cancels_nothing(
    app_engine, worker_engine, consumers_engine, rows: Rows, tenancy: Tenancy, su
) -> None:
    """Suspend, reactivate, start a run, and only then apply the suspension: the run survives.

    A consumer behind on its backlog, or one replaying, applies events after the tenant has
    moved on. The suspension acts only while the tenant is still suspended.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    suspended = tenancy.emit(caller.tenant_id, "tenancy.tenant.suspended")
    tenancy.emit(caller.tenant_id, "tenancy.tenant.reactivated")
    after = await start(kit, caller, "k-after")

    assert await apply(consumers_engine, suspended) == 0
    assert state(su, after)[:2] == ("queued", None)


async def test_a_deletion_applied_after_a_restore_still_cancels(
    app_engine, worker_engine, consumers_engine, rows: Rows, tenancy: Tenancy, su
) -> None:
    """A deletion stays final: its secrets are gone, whatever the tenant's state is now."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    deleted = tenancy.emit(caller.tenant_id, "tenancy.tenant.deleted")
    tenancy.emit(caller.tenant_id, "tenancy.tenant.restored")
    run_id = await start(kit, caller, "k1")

    assert await apply(consumers_engine, deleted) == 1
    assert state(su, run_id)[:2] == ("cancelled", "tenant_deleted")


@pytest.mark.parametrize("event_type", ["tenancy.tenant.reactivated", "tenancy.tenant.restored"])
async def test_reactivation_and_restore_change_nothing(
    app_engine, worker_engine, consumers_engine, rows: Rows, tenancy: Tenancy, su, event_type: str
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    runs = await four_runs(kit, caller, su)

    assert await apply(consumers_engine, tenancy.emit(caller.tenant_id, event_type)) == 0
    for status, run_id in runs.items():
        assert state(su, run_id)[:2] == (status, None)


async def test_another_tenants_runs_are_never_touched(
    app_engine, worker_engine, consumers_engine, rows: Rows, tenancy: Tenancy, su
) -> None:
    """The isolation test: B's event marks B's runs only, and A's run ids are not B's to cancel.

    The tenant is M2's row's; nothing the caller passes names one, so the only way to reach A's runs
    would be a definer that ignored the row's tenant.
    """
    a, b = rows.credential("session"), rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    a_runs = await four_runs(kit, a, su)
    b_run = await start(kit, b, "k-b")

    assert await apply(consumers_engine, tenancy.emit(b.tenant_id, "tenancy.tenant.deleted")) == 1

    assert state(su, b_run)[:2] == ("cancelled", "tenant_deleted")
    for status, run_id in a_runs.items():
        assert state(su, run_id)[:2] == (status, None), f"A's {status} run was touched"


async def test_the_tenant_comes_from_the_event_row_and_nothing_else_is_accepted(
    app_engine, worker_engine, consumers_engine, rows: Rows, tenancy: Tenancy, su
) -> None:
    """A78 refuses an unknown id and any type but the four, and A85 passes that refusal on."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await start(kit, caller, "k1")
    other_type = tenancy.emit(caller.tenant_id, "tenancy.support_grant.requested")

    for event in (uuid.uuid4(), other_type, as_uuid(caller.tenant_id)):
        with pytest.raises(DBAPIError) as refused:
            await apply(consumers_engine, event)
        assert getattr(refused.value.orig, "sqlstate", None) == "22023"
    assert state(su, run_id)[:2] == ("queued", None)


async def test_only_installation_maintenance_may_apply_an_event(
    app_engine, worker_engine, files_maintenance_engine, rows: Rows, tenancy: Tenancy, su
) -> None:
    """The grant refuses the application logins and the files login; the body's ``session_user``
    check refuses even a login that holds ``EXECUTE`` (the superuser stands in for one)."""
    caller = rows.credential("session")
    event = tenancy.emit(caller.tenant_id, "tenancy.tenant.deleted")
    for engine in (app_engine, worker_engine, files_maintenance_engine):
        with pytest.raises(DBAPIError) as refused:
            async with no_tenant_transaction(engine) as conn:
                await conn.execute(APPLY, {"event": str(event)})
        assert getattr(refused.value.orig, "sqlstate", None) == "42501"
    with pytest.raises(psycopg.errors.RaiseException, match="only installation maintenance"):
        su.execute("SELECT m09_orchestrator.on_tenant_lifecycle(%s)", (event,))


async def test_the_operators_login_may_no_longer_apply_an_event(
    app_engine, worker_engine, maint_engine, rows: Rows, tenancy: Tenancy, su
) -> None:
    """``oaf_maint`` still holds ``EXECUTE`` on A85 (0003c's grant and its owner membership), so
    0003f's ``session_user`` check is what refuses it, and nothing is marked."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await start(kit, caller, "k1")
    event = tenancy.emit(caller.tenant_id, "tenancy.tenant.deleted")
    held = su.execute(
        "SELECT has_function_privilege('oaf_maint', "
        "'m09_orchestrator.on_tenant_lifecycle(uuid)', 'EXECUTE')"
    ).fetchone()
    assert held is not None and held[0] is True, "the control needs a login that holds EXECUTE"
    with pytest.raises(DBAPIError, match="only installation maintenance"):
        await apply(maint_engine, event)
    assert state(su, run_id)[:2] == ("queued", None)


async def test_the_consumers_login_is_refused_everything_outside_its_grants(
    consumers_engine,
) -> None:
    """``oaf_orchestrator_consumers`` holds the cursor and A85 here and nothing else: not M2's
    reader (A76 stays the worker's), not the reaper, not a run row, not another module's
    definer."""
    async with consumers_engine.connect() as conn:
        assert (await conn.execute(text("SELECT session_user"))).scalar_one() == (
            "oaf_orchestrator_consumers"
        )
    for statement in (
        "SELECT * FROM m02_tenancy.read_outbox(0, 1)",
        "SELECT * FROM oaf.claim_expired_runs()",
        "SELECT * FROM oaf.claim_run()",
        "SELECT oaf.claim_grace_end_purge()",
        "SELECT count(*) FROM m09_orchestrator.runs",
        "DELETE FROM m09_orchestrator.lifecycle_cursor",
    ):
        with pytest.raises(DBAPIError) as refused:
            async with maintenance_transaction(consumers_engine) as conn:
                await conn.execute(text(statement))
        assert getattr(refused.value.orig, "sqlstate", None) == "42501", statement


async def test_a_worker_holding_a_marked_run_loses_its_lease_at_the_next_heartbeat(
    app_engine, worker_engine, consumers_engine, rows: Rows, tenancy: Tenancy, su, mint: str
) -> None:
    """The contract's hand-over: A85 only marks; the lease holder learns from A74 and A20."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await start(kit, caller, "k1")
    claim = await claim_run(worker_engine)
    assert claim is not None and claim.run_id == run_id
    assert await renew_run_lease(worker_engine, run_id, claim.fencing) is not None

    await apply(consumers_engine, tenancy.emit(caller.tenant_id, "tenancy.tenant.suspended"))

    assert await renew_run_lease(worker_engine, run_id, claim.fencing) is None
    assert await kit.service.claim_is_current(run_id, claim.fencing) is False
    assert state(su, run_id)[:2] == ("cancelled", "tenant_suspended")


# --- the consumer ---------------------------------------------------------------------------------


async def test_the_consumer_applies_each_lifecycle_event_once_and_moves_the_cursor(
    app_engine, worker_engine, consumers_engine, rows: Rows, tenancy: Tenancy, su
) -> None:
    """A replayed ``suspended`` after a later ``reactivated`` would cancel a run started since."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    tenancy.start_at_the_head()
    first = await start(kit, caller, "k1")
    tenancy.emit(caller.tenant_id, "tenancy.tenant.suspended")
    tenancy.emit(caller.tenant_id, "tenancy.support_grant.requested")  # not a lifecycle type
    consumer = TenancyLifecycleConsumer(worker_engine, consumers_engine)

    assert await consumer.poll_once() == 1
    assert state(su, first)[:2] == ("cancelled", "tenant_suspended")
    moved = tenancy.cursor()
    newest = su.execute("SELECT max(xact::text::bigint) FROM m02_tenancy.outbox").fetchone()
    assert newest is not None and moved == newest[0]

    tenancy.emit(caller.tenant_id, "tenancy.tenant.reactivated")
    second = await start(kit, caller, "k2")
    assert await consumer.poll_once() == 1
    assert state(su, second)[:2] == ("queued", None), "the earlier suspension was applied again"
    assert await TenancyLifecycleConsumer(worker_engine, consumers_engine).poll_once() == 0


async def test_a_refused_event_stops_the_consumer_and_is_offered_again(
    app_engine, worker_engine, consumers_engine, rows: Rows, tenancy: Tenancy, su
) -> None:
    """Never skipped to keep the loop moving: the cursor stays before an event A85 refused."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    tenancy.start_at_the_head()
    before = tenancy.cursor()
    run_id = await start(kit, caller, "k1")
    tenancy.emit(caller.tenant_id, "tenancy.tenant.deleted")
    consumer = TenancyLifecycleConsumer(worker_engine, consumers_engine)
    su.execute(
        "REVOKE EXECUTE ON FUNCTION m02_tenancy.tenant_lifecycle_event(uuid) "
        "FROM m09_orchestrator_definer"
    )
    try:
        with pytest.raises(DBAPIError):
            await consumer.poll_once()
        assert tenancy.cursor() == before
        assert state(su, run_id)[:2] == ("queued", None)
    finally:
        su.execute(
            "GRANT EXECUTE ON FUNCTION m02_tenancy.tenant_lifecycle_event(uuid) "
            "TO m09_orchestrator_definer"
        )
    assert await consumer.poll_once() == 1
    assert state(su, run_id)[:2] == ("cancelled", "tenant_deleted")


async def test_a_consumer_whose_cursor_moved_under_it_applies_nothing(
    app_engine, worker_engine, consumers_engine, rows: Rows, tenancy: Tenancy, su, monkeypatch
) -> None:
    """Two consumers: the one whose read is behind the row applies nothing, so nothing twice."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    tenancy.start_at_the_head()
    run_id = await start(kit, caller, "k1")
    tenancy.emit(caller.tenant_id, "tenancy.tenant.deleted")
    grouped = consumers._by_transaction  # noqa: SLF001

    def moved_after_the_read(events):  # type: ignore[no-untyped-def]
        # Another consumer moves the row between this poll's read and its apply.
        su.execute("UPDATE m09_orchestrator.lifecycle_cursor SET xact = xact + 1")
        return grouped(events)

    monkeypatch.setattr(consumers, "_by_transaction", moved_after_the_read)
    assert await TenancyLifecycleConsumer(worker_engine, consumers_engine).poll_once() == 0
    assert state(su, run_id)[:2] == ("queued", None)


# --- the purge ------------------------------------------------------------------------------------


def plant_every_tenant_table(su: psycopg.Connection, caller: Credential, run_id: str) -> None:
    """A row in each tenant table the service does not already write for a started run."""
    tenant = as_uuid(caller.tenant_id)
    su.execute(
        "INSERT INTO m09_orchestrator.run_threads (tenant_id, thread_id) VALUES (%s, %s)",
        (tenant, f"thr_{uuid.uuid4().hex}"),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.run_idempotency (tenant_id, caller, key, run_id) "
        "VALUES (%s, 'planted', %s, %s)",
        (tenant, f"key-{uuid.uuid4().hex}", as_uuid(run_id)),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.oaf_internal_idempotency "
        "(tenant_id, service, operation, key, actor_id, request_hash, response_json) "
        "VALUES (%s, 'api', 'start_run', %s, 'planted', 'h', '{}')",
        (tenant, uuid.uuid4().hex),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.pending_actions "
        "(tenant_id, id, kind, run_id, created_by_kind, created_by_subject, subject, description) "
        "VALUES (%s, %s, 'form', %s, 'session', 'usr_planted', 's', 'd')",
        (tenant, uuid.uuid4(), as_uuid(run_id)),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.operation_ledger "
        "(tenant_id, key, run_id, step_id, item_index, tool, args_digest, state, fencing) "
        "VALUES (%s, %s, %s, 's1', 0, '{}', 'a', 'intended', 1)",
        (tenant, uuid.uuid4().hex + uuid.uuid4().hex, as_uuid(run_id)),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.waits (tenant_id, id, run_id, kind, target_id) "
        "VALUES (%s, %s, %s, 'child', %s)",
        (tenant, uuid.uuid4(), as_uuid(run_id), uuid.uuid4()),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.run_settings (tenant_id, retention_days) VALUES (%s, 7)",
        (tenant,),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.web_access_settings (tenant_id, mode) VALUES (%s, 'ask')",
        (tenant,),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.run_inputs (tenant_id, run_id, seq, payload) "
        "VALUES (%s, %s, 1, '{}')",
        (tenant, as_uuid(run_id)),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.steps (tenant_id, run_id, step_id, node_id, status, seq) "
        "VALUES (%s, %s, %s, 'planted', 'running', 1)",
        (tenant, as_uuid(run_id), "stp_" + uuid.uuid4().hex),
    )
    # The operator's override of this tenant's cap (0003l): installation scope, but it names the
    # tenant, so it goes with the tenant. Planted round the cap trigger, which refuses any writer
    # but an operator session.
    with su.transaction():
        su.execute("SET LOCAL session_replication_role = replica")
        su.execute(
            "INSERT INTO m09_orchestrator.run_cap_overrides (tenant_id, cap) VALUES (%s, 3)",
            (tenant,),
        )


def counts(su: psycopg.Connection, tenant: str) -> dict[str, int]:
    tables = [row[0] for row in su.execute(TENANT_TABLES).fetchall()]
    assert tables, "the catalogue lists no tenant table in m09_orchestrator"
    found = {}
    for table in tables:
        row = su.execute(
            f"SELECT count(*) FROM m09_orchestrator.{table} WHERE tenant_id = %s",  # noqa: S608
            (as_uuid(tenant),),
        ).fetchone()
        assert row is not None
        found[table] = int(row[0])
    return found


async def test_the_purge_leaves_no_row_of_the_tenant_in_any_tenant_table(
    app_engine, worker_engine, files_maintenance_engine, rows: Rows, tenancy: Tenancy, su
) -> None:
    """Completeness, read from the catalogue; and another tenant's rows are all still there.

    Called as ``oaf_files_maintenance``, the login oaf-api's grace-end purge runs as (oaf-api#406,
    0003f's grant)."""
    a, b = rows.credential("session"), rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    for caller in (a, b):
        run_id = await start(kit, caller, "k1")
        plant_every_tenant_table(su, caller, run_id)
    before_a, before_b = counts(su, a.tenant_id), counts(su, b.tenant_id)
    # Every table holds a row of each tenant, or a forgotten DELETE could pass unnoticed.
    assert all(before_a.values()), before_a
    assert all(before_b.values()), before_b
    tenancy.claim_purge(a.tenant_id)

    async with maintenance_transaction(files_maintenance_engine) as conn:
        await conn.execute(PURGE, {"tenant": str(as_uuid(a.tenant_id))})

    assert counts(su, a.tenant_id) == dict.fromkeys(before_a, 0)
    assert counts(su, b.tenant_id) == before_b


async def test_the_purge_refuses_a_tenant_whose_purge_m2_has_not_claimed(
    app_engine, worker_engine, maint_engine, rows: Rows, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    await start(kit, caller, "k1")
    before = counts(su, caller.tenant_id)

    with pytest.raises(DBAPIError) as refused:
        async with maintenance_transaction(maint_engine) as conn:
            await conn.execute(PURGE, {"tenant": str(as_uuid(caller.tenant_id))})
    assert getattr(refused.value.orig, "sqlstate", None) == "42501"
    assert counts(su, caller.tenant_id) == before


async def test_only_installation_maintenance_may_purge(
    app_engine, worker_engine, consumers_engine, rows: Rows, tenancy: Tenancy
) -> None:
    """The application logins, and the consumer's apply login, which holds no purge grant."""
    caller = rows.credential("session")
    tenancy.claim_purge(caller.tenant_id)
    for engine in (app_engine, worker_engine, consumers_engine):
        with pytest.raises(DBAPIError) as refused:
            async with no_tenant_transaction(engine) as conn:
                await conn.execute(PURGE, {"tenant": str(as_uuid(caller.tenant_id))})
        assert getattr(refused.value.orig, "sqlstate", None) == "42501"


# --- A30 ------------------------------------------------------------------------------------------


async def test_queue_depth_counts_queued_runs_across_tenants_and_nothing_else(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    a, b = rows.credential("session"), rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    oldest = await start(kit, a, "k1")
    await start(kit, b, "k1")
    for status in ("running", "waiting"):
        set_status(su, await start(kit, a, f"k-{status}"), status)
    su.execute(
        "UPDATE m09_orchestrator.runs SET queued_at = now() - interval '90 seconds' WHERE id = %s",
        (as_uuid(oldest),),
    )

    health = await kit.service.queue_health()

    assert health.depth == 2
    assert health.oldest_wait_s is not None and 89 <= health.oldest_wait_s < 300


async def test_queue_depth_is_empty_not_absent_with_nothing_queued(
    app_engine, worker_engine, rows: Rows
) -> None:
    kit = wiring(app_engine, worker_engine)
    health = await kit.service.queue_health()
    assert (health.depth, health.oldest_wait_s) == (0, None)


async def test_queue_depth_answers_two_numbers_and_its_owner_reads_two_columns(su) -> None:
    """No tenant, run or definition can leave A30, and its owner could not read one if it tried."""
    columns = su.execute(
        "SELECT pg_get_function_result('oaf.queue_depth()'::regprocedure)"
    ).fetchone()
    assert columns == ("TABLE(depth bigint, oldest_wait_s double precision)",)
    readable = {
        row[0]
        for row in su.execute(
            "SELECT attname FROM pg_attribute WHERE attrelid = 'm09_orchestrator.runs'::regclass "
            "AND attnum > 0 AND NOT attisdropped "
            "AND has_column_privilege('oaf_fleet', attrelid, attnum, 'SELECT')"
        ).fetchall()
    }
    # ``release_generation`` is read by ``oaf.generations_in_use()`` (0004e), which this role also
    # owns. It is a platform release's digest, the same for every tenant, so it names no tenant,
    # run or definition either.
    assert readable == {"status", "queued_at", "release_generation"}


async def test_queue_depth_is_also_the_workers(worker_engine) -> None:
    """Granted to the listener login, which serves ``queue_health``, and since 0004b to the run
    worker's, which pauses an idle long-lived run early while a run waits (oaf-orchestrator#147).
    Two counts, no tenant and no run: nothing that login, which claims any tenant's run, lacks."""
    async with no_tenant_transaction(worker_engine) as conn:
        found = (await conn.execute(DEPTH)).one()
    assert found.depth >= 0


async def test_queue_health_is_served_with_no_credential(
    app_engine, worker_engine, rows: Rows
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    await start(kit, caller, "k1")
    built = app(app_engine, kit.service)

    status, body = await call(built, "queue_health", {}, token=rows.service("api"), key=None)
    assert status == 200
    assert body["depth"] == 1 and set(body) == {"depth", "oldest_wait_s"}

    status, body = await call(
        built, "queue_health", {}, token=rows.service("api"), caller=caller, key=None
    )
    assert status == 403
    assert body["error"]["code"] == "auth.credential_kind_not_accepted"
