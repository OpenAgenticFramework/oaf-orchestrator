# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M9's run-event reader and event-job definers (0003i, oaf-orchestrator#51), against the database.

What each part proves:

* the reader hands over ``(xact, event_id, event_type, subject_id, run_id, run_kind)`` and nothing
  else; the subject is the workflow id of a failed workflow run, and NULL for an agent's run, for
  any other type and for an event whose run row is gone;
* a run lifecycle event (``run.run.*``, 0003u, oaf-orchestrator#87) names its run and the run's
  kind (its definition kind), read from the same tenant's run row; every other event names
  neither, and a lifecycle event whose run row is gone keeps its run id and names no kind;
* it reads whole finished transactions: an event of a transaction still open is not passed, and
  the cursor it returns does not skip it once that transaction commits;
* ``xact`` is the inserting transaction's, whatever the writer supplied;
* both definers refuse every login but ``oaf_worker``, with or without a tenant credential, and
  only the worker holds ``EXECUTE``;
* the event job takes its tenant from M9's own event row, never from the caller's scope;
* the reader's owner bypasses the wall and reads four columns of ``runs``, never the row.
"""

import uuid
from collections.abc import Iterator

import psycopg
import pytest
from oaf_kernel.db import no_tenant_transaction, scoped_transaction
from psycopg.types.json import Jsonb
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.dbfixtures import DATABASE_URL, Rows

READ = text("SELECT * FROM m09_orchestrator.read_run_events(:after, :n)")
ENQUEUE = text("SELECT m09_orchestrator.enqueue_event_job(:event, :consumer)")
READER = "m09_orchestrator_run_events_reader"
EVENT_JOBS = "m09_orchestrator_event_jobs"
WORKFLOW = "wf_" + "c" * 32


class Planted:
    """Runs and events this test wrote as the superuser, removed when it ends."""

    def __init__(self, su: psycopg.Connection) -> None:
        self.su = su
        self.runs: list[tuple[uuid.UUID, uuid.UUID]] = []
        self.events: list[uuid.UUID] = []

    def run(
        self,
        tenant: uuid.UUID,
        kind: str,
        definition_id: str,
        *,
        definition_kind: str | None = None,
        run_id: uuid.UUID | None = None,
    ) -> uuid.UUID:
        run = run_id or uuid.uuid4()
        self.su.execute(
            "INSERT INTO m09_orchestrator.runs (tenant_id, id, kind, definition_kind, "
            "definition_id, definition_version, status, root_run_id, started_by_kind, "
            "started_by_id, max_run_time_s, idempotency_key, ended_at) "
            "VALUES (%s, %s, %s, %s, %s, 1, 'failed', %s, 'system', 's', 60, %s, now())",
            (tenant, run, kind, definition_kind or kind, definition_id, run, str(run)),
        )
        self.runs.append((tenant, run))
        return run

    def event(self, tenant: uuid.UUID, run: uuid.UUID, event_type: str, seq: int = 1) -> uuid.UUID:
        event = uuid.uuid4()
        self.su.execute(
            "INSERT INTO m09_orchestrator.run_events (tenant_id, run_id, seq, epoch, id, type, "
            "time, actor_kind, actor_id, payload) VALUES (%s, %s, %s, 1, %s, %s, now(), "
            "'system', 's', %s)",
            (tenant, run, seq, event, event_type, Jsonb({"run_id": str(run), "marker": "x"})),
        )
        self.events.append(event)
        return event

    def xact(self, event: uuid.UUID) -> int:
        row = self.su.execute(
            "SELECT xact::text::bigint FROM m09_orchestrator.run_events WHERE id = %s", (event,)
        ).fetchone()
        assert row is not None
        return int(row[0])

    def cleanup(self) -> None:
        if self.events:
            self.su.execute("DELETE FROM oaf.jobs WHERE event_id = ANY(%s)", (self.events,))
            self.su.execute(
                "DELETE FROM m09_orchestrator.run_events WHERE id = ANY(%s)", (self.events,)
            )
        for tenant, run in self.runs:
            self.su.execute(
                "DELETE FROM m09_orchestrator.runs WHERE tenant_id = %s AND id = %s", (tenant, run)
            )


@pytest.fixture
def planted(su: psycopg.Connection) -> Iterator[Planted]:
    found = Planted(su)
    try:
        yield found
    finally:
        found.cleanup()


async def read_from(engine: AsyncEngine, after: int) -> list[tuple[object, ...]]:
    async with no_tenant_transaction(engine) as conn:
        result = await conn.execute(READ, {"after": after, "n": 1000})
        assert list(result.keys()) == [
            "xact",
            "event_id",
            "event_type",
            "subject_id",
            "run_id",
            "run_kind",
        ]
        return [tuple(r) for r in result.all()]


# --- what the reader hands over ---------------------------------------------------------------


async def test_a_failed_workflow_run_carries_its_workflow_and_nothing_else_does(
    worker_engine: AsyncEngine, planted: Planted
) -> None:
    tenant = uuid.uuid4()
    workflow_run = planted.run(tenant, "workflow", WORKFLOW)
    agent_run = planted.run(tenant, "agent", "agt_" + "d" * 32)
    started = planted.event(tenant, workflow_run, "run.run.started", seq=1)
    failed = planted.event(tenant, workflow_run, "run.run.failed", seq=2)
    agent_failed = planted.event(tenant, agent_run, "run.run.failed")
    # A workflow run whose definition id is not a workflow id names no subject either.
    odd_run = planted.run(tenant, "workflow", "not-a-workflow-id")
    odd_failed = planted.event(tenant, odd_run, "run.run.failed")

    rows = await read_from(worker_engine, planted.xact(started) - 1)
    mine = {r[1]: r for r in rows if r[1] in set(planted.events)}
    assert set(mine) == set(planted.events)
    assert mine[failed][2:4] == ("run.run.failed", WORKFLOW)
    assert mine[started][2:4] == ("run.run.started", None)
    assert mine[agent_failed][3] is None
    assert mine[odd_failed][3] is None
    # The cursor is the transaction, in order.
    xacts = [int(r[0]) for r in rows]  # type: ignore[call-overload]
    assert xacts == sorted(xacts)
    assert mine[failed][0] == planted.xact(failed)


async def test_a_lifecycle_event_names_its_run_and_kind_and_nothing_else_does(
    worker_engine: AsyncEngine, planted: Planted
) -> None:
    """What M15's ``run.run.*`` job needs to close an assistant conversation (oaf-api#484): the
    run that ended and that it was an assistant's, from M9's own rows and never a payload."""
    tenant = uuid.uuid4()
    assistant_run = planted.run(tenant, "agent", "assistant", definition_kind="assistant")
    workflow_run = planted.run(tenant, "workflow", WORKFLOW)
    started = planted.event(tenant, assistant_run, "run.run.started", seq=1)
    ended = planted.event(tenant, assistant_run, "run.run.succeeded", seq=2)
    failed = planted.event(tenant, workflow_run, "run.run.failed")
    # Not a lifecycle event: names no run, though the row has one.
    message = planted.event(tenant, assistant_run, "run.message.appended", seq=3)

    rows = await read_from(worker_engine, planted.xact(started) - 1)
    mine = {r[1]: r for r in rows if r[1] in set(planted.events)}
    assert set(mine) == set(planted.events)
    assert mine[started][2:] == ("run.run.started", None, assistant_run, "assistant")
    assert mine[ended][2:] == ("run.run.succeeded", None, assistant_run, "assistant")
    assert mine[failed][2:] == ("run.run.failed", WORKFLOW, workflow_run, "workflow")
    assert mine[message][2:] == ("run.message.appended", None, None, None)


async def test_the_kind_is_read_from_the_events_own_tenant(
    worker_engine: AsyncEngine, planted: Planted
) -> None:
    """A run id held by two tenants' rows: each tenant's event is given its own run's kind, never
    the other's (the join is on the tenant and the id)."""
    mine_tenant, other_tenant = uuid.uuid4(), uuid.uuid4()
    shared = uuid.uuid4()
    planted.run(mine_tenant, "agent", "assistant", definition_kind="assistant", run_id=shared)
    planted.run(other_tenant, "workflow", WORKFLOW, run_id=shared)
    mine = planted.event(mine_tenant, shared, "run.run.cancelled")
    theirs = planted.event(other_tenant, shared, "run.run.cancelled")

    rows = await read_from(worker_engine, min(planted.xact(mine), planted.xact(theirs)) - 1)
    found = {r[1]: r[4:] for r in rows if r[1] in (mine, theirs)}
    assert found == {mine: (shared, "assistant"), theirs: (shared, "workflow")}


async def test_an_event_whose_run_row_is_gone_names_no_subject(
    worker_engine: AsyncEngine, planted: Planted, su: psycopg.Connection
) -> None:
    tenant = uuid.uuid4()
    run = planted.run(tenant, "workflow", WORKFLOW)
    failed = planted.event(tenant, run, "run.run.failed")
    su.execute("DELETE FROM m09_orchestrator.runs WHERE id = %s", (run,))
    rows = await read_from(worker_engine, planted.xact(failed) - 1)
    assert [r[3] for r in rows if r[1] == failed] == [None]
    # The run id is the event row's own and stays; the kind needed the run row, so it is NULL.
    assert [r[4:] for r in rows if r[1] == failed] == [(run, None)]


async def test_an_open_transaction_is_not_passed_and_not_skipped(
    worker_engine: AsyncEngine, planted: Planted, su: psycopg.Connection
) -> None:
    """The commit-safe shape: an event of a transaction still open is held back, and the cursor
    the reader returned in the meantime is below it, so it is read once it commits."""
    tenant = uuid.uuid4()
    run = planted.run(tenant, "workflow", WORKFLOW)
    assert DATABASE_URL
    with psycopg.connect(DATABASE_URL) as slow:
        slow.execute(
            "INSERT INTO m09_orchestrator.run_events (tenant_id, run_id, seq, epoch, id, type, "
            "time, actor_kind, actor_id, payload) VALUES (%s, %s, 1, 1, %s, 'run.run.failed', "
            "now(), 'system', 's', '{}')",
            (tenant, run, held := uuid.uuid4()),
        )
        planted.events.append(held)
        # Committed after the open one began, so it carries a later transaction id.
        later = planted.event(tenant, run, "run.run.succeeded", seq=2)
        rows = await read_from(worker_engine, planted.xact(later) - 1000)
        assert held not in {r[1] for r in rows}
        assert later not in {r[1] for r in rows}, "a later transaction passed an open one"
        floor = planted.xact(later) - 1000
        cursor = max([int(r[0]) for r in rows], default=floor)  # type: ignore[call-overload]
        slow.commit()
    rows = await read_from(worker_engine, cursor)
    seen = [r[1] for r in rows]
    assert held in seen and later in seen
    assert seen.index(held) < seen.index(later)


async def test_xact_is_the_inserting_transactions_whatever_the_writer_says(
    planted: Planted, su: psycopg.Connection
) -> None:
    tenant = uuid.uuid4()
    run = planted.run(tenant, "workflow", WORKFLOW)
    event = uuid.uuid4()
    su.execute(
        "INSERT INTO m09_orchestrator.run_events (tenant_id, run_id, seq, epoch, id, type, time, "
        "actor_kind, actor_id, payload, xact) VALUES (%s, %s, 1, 1, %s, 'run.run.failed', now(), "
        "'system', 's', '{}', '1'::xid8)",
        (tenant, run, event),
    )
    planted.events.append(event)
    assert planted.xact(event) > 1
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        su.execute(
            "UPDATE m09_orchestrator.run_events SET xact = '2'::xid8 WHERE id = %s", (event,)
        )


# --- who may call them ------------------------------------------------------------------------


@pytest.mark.parametrize("statement", ["read", "enqueue"])
@pytest.mark.parametrize("with_credential", [False, True])
async def test_a_tenant_login_is_refused_both_definers(
    app_engine: AsyncEngine, rows: Rows, statement: str, with_credential: bool
) -> None:
    """``oaf_app`` answers tenants' requests: it holds no ``EXECUTE``, and the body refuses it as
    well, so a stray grant still could not read the installation's run events."""
    query, params = (
        (READ, {"after": 0, "n": 10})
        if statement == "read"
        else (ENQUEUE, {"event": uuid.uuid4(), "consumer": "m13"})
    )
    with pytest.raises(DBAPIError) as refused:
        if with_credential:
            async with scoped_transaction(app_engine, rows.credential().context()) as conn:
                await conn.execute(query, params)
        else:
            async with no_tenant_transaction(app_engine) as conn:
                await conn.execute(query, params)
    assert isinstance(refused.value.orig, psycopg.errors.InsufficientPrivilege)


async def test_the_body_refuses_a_login_other_than_the_worker_even_with_a_grant(
    app_engine: AsyncEngine, su: psycopg.Connection
) -> None:
    """The gate inside the body, measured on its own: ``oaf_app`` is granted ``EXECUTE`` for this
    test and is still refused, by the definer and not by the missing grant."""
    su.execute(
        "GRANT EXECUTE ON FUNCTION m09_orchestrator.read_run_events(bigint, integer) TO oaf_app"
    )
    try:
        with pytest.raises(DBAPIError) as refused:
            async with no_tenant_transaction(app_engine) as conn:
                await conn.execute(READ, {"after": 0, "n": 10})
    finally:
        su.execute(
            "REVOKE EXECUTE ON FUNCTION m09_orchestrator.read_run_events(bigint, integer) "
            "FROM oaf_app"
        )
    assert isinstance(refused.value.orig, psycopg.errors.InsufficientPrivilege)
    assert "the module event worker only" in str(refused.value.orig)


def test_only_the_worker_may_execute_them(su: psycopg.Connection) -> None:
    """Read from the ACL, which is what a ``GRANT`` writes: membership inheritance (a login that is
    a member of ``oaf_worker``) is not a grant this migration made."""
    rows = su.execute(
        "SELECT p.oid::regprocedure::text, pg_get_userbyid(p.proowner), "
        "ARRAY(SELECT DISTINCT a.grantee::regrole::text FROM aclexplode(p.proacl) a "
        "WHERE a.privilege_type = 'EXECUTE' AND a.grantee <> p.proowner) "
        "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
        "WHERE n.nspname = 'm09_orchestrator' "
        "AND p.proname IN ('read_run_events', 'enqueue_event_job') ORDER BY 1"
    ).fetchall()
    assert [(name, owner, list(grantees)) for name, owner, grantees in rows] == [
        ("m09_orchestrator.enqueue_event_job(uuid,text)", EVENT_JOBS, ["oaf_worker"]),
        ("m09_orchestrator.read_run_events(bigint,integer)", READER, ["oaf_worker"]),
    ]


# --- the event job ----------------------------------------------------------------------------


async def test_the_event_job_takes_its_tenant_from_the_event_and_not_from_the_caller(
    worker_engine: AsyncEngine, planted: Planted, rows: Rows, su: psycopg.Connection
) -> None:
    owner, caller = uuid.uuid4(), uuid.uuid4()
    run = planted.run(owner, "workflow", WORKFLOW)
    event = planted.event(owner, run, "run.run.failed")
    # Called inside another tenant's scope, as the worker: the job is the event's tenant's.
    ctx = rows.credential("job", tenant=caller).context()
    async with scoped_transaction(worker_engine, ctx) as conn:
        job = (await conn.execute(ENQUEUE, {"event": event, "consumer": "m13"})).scalar_one()
    found = su.execute(
        "SELECT tenant_id, consumer, event_id FROM oaf.jobs WHERE id = %s", (job,)
    ).fetchone()
    assert found == (owner, "m13", event)
    # One job per consumer and event: a second enqueue answers the first.
    async with no_tenant_transaction(worker_engine) as conn:
        again = (await conn.execute(ENQUEUE, {"event": event, "consumer": "m13"})).scalar_one()
    assert again == job


async def test_the_event_job_refuses_an_unknown_event(worker_engine: AsyncEngine) -> None:
    with pytest.raises(DBAPIError) as refused:
        async with no_tenant_transaction(worker_engine) as conn:
            await conn.execute(ENQUEUE, {"event": uuid.uuid4(), "consumer": "m13"})
    assert isinstance(refused.value.orig, psycopg.errors.NoDataFound)


# --- the owners -------------------------------------------------------------------------------


def test_the_reader_owner_bypasses_the_wall_and_reads_four_columns_of_runs(
    su: psycopg.Connection,
) -> None:
    row = su.execute(
        "SELECT rolbypassrls, rolcanlogin FROM pg_roles WHERE rolname = %s", (READER,)
    ).fetchone()
    assert row == (True, False)
    readable = {
        name
        for (name,) in su.execute(
            "SELECT a.attname FROM pg_attribute a "
            "WHERE a.attrelid = 'm09_orchestrator.runs'::regclass AND a.attnum > 0 "
            "  AND NOT a.attisdropped "
            "  AND has_column_privilege(%s, a.attrelid, a.attnum, 'SELECT')",
            (READER,),
        ).fetchall()
    }
    assert readable == {"tenant_id", "id", "definition_kind", "definition_id"}
    assert su.execute(
        "SELECT has_table_privilege(%s, 'm09_orchestrator.runs', 'SELECT')", (READER,)
    ).fetchone() == (False,)
    # The event store too: the columns the body reads, never the payload (0001's table grant is
    # revoked).
    events = {
        name
        for (name,) in su.execute(
            "SELECT a.attname FROM pg_attribute a "
            "WHERE a.attrelid = 'm09_orchestrator.run_events'::regclass AND a.attnum > 0 "
            "  AND NOT a.attisdropped "
            "  AND has_column_privilege(%s, a.attrelid, a.attnum, 'SELECT')",
            (READER,),
        ).fetchall()
    }
    assert events == {"tenant_id", "run_id", "seq", "id", "type", "xact"}
    assert su.execute(
        "SELECT has_table_privilege(%s, 'm09_orchestrator.run_events', 'SELECT')", (READER,)
    ).fetchone() == (False,)
    # And the event-job owner reads two columns of the events, never the payload.
    assert su.execute(
        "SELECT has_column_privilege(%s, 'm09_orchestrator.run_events', 'payload', 'SELECT'), "
        "has_column_privilege(%s, 'm09_orchestrator.run_events', 'tenant_id', 'SELECT')",
        (EVENT_JOBS, EVENT_JOBS),
    ).fetchone() == (False, True)


def test_the_reader_owner_is_refused_a_payload_read(su: psycopg.Connection) -> None:
    """Measured by attempting it, as the owner role: a body that named ``payload`` would fail."""
    su.execute("BEGIN")
    try:
        su.execute(f"SET LOCAL ROLE {READER}")
        su.execute("SELECT id, type FROM m09_orchestrator.run_events LIMIT 1")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            su.execute("SELECT payload FROM m09_orchestrator.run_events LIMIT 1")
    finally:
        su.execute("ROLLBACK")
