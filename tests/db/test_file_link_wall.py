# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A ``file_link`` credential sees no row of M9's (oaf-orchestrator#43, ``0003g``).

Contract M18 section 1: "Under a ``file_link``, every other row of ``files``, every other outbox row
and every other tenant table is invisible at the database, whatever the application does." The
plain tenant wall decides on the tenant alone, so before ``0003g`` a link read its tenant's rows
in every table below. oaf-api#404 measured that on oaf-api's own tables and fixed them; this file
is the same measurement on this chain's.

**The tables come from the catalogue, not from a list.** Every relation in ``m09_orchestrator``
with row-level security on and a policy that calls ``oaf.current_tenant()`` is a tenant-wall
table. ``PLANTS`` must name exactly that set, so a table a later revision adds fails
``test_the_catalogue_finds_exactly_the_planted_tables`` by name until somebody plants a row in it,
and then the sweep below asks it the same question. A table cannot pass by being empty: the
session control shows a row in every one of them first.

**The credentials are real ones**, minted by M1's own ``oaf.mint_file_link_credential`` for an
upload (``PUT``) and a download (``GET``) link of tenant A's, on M18 rows planted for them.
``test_the_link_is_a_live_credential_of_the_tenant`` shows the database takes each as tenant A's
``file_link``, so the tenant term of every wall matches and each zero below is the new clause
refusing the kind, not a dead credential or a wrong tenant.

The reads run as ``oaf_app``, which holds ``SELECT`` on every one of these tables (asserted), so
the answer is the policy's and not a missing privilege's.
"""

import hashlib
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field

import psycopg
import pytest
from oaf_kernel.db import scope_transaction
from oaf_kernel.ids import from_uuid
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.dbfixtures import Rows

SCHEMA = "m09_orchestrator"

#: Every relation of this schema under row-level security with a policy that calls the tenant
#: wall's function, in its USING or, for an INSERT-only policy, its WITH CHECK.
CATALOGUE_TENANT_TABLES = """
SELECT DISTINCT n.nspname || '.' || c.relname
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
  JOIN pg_policy p ON p.polrelid = c.oid
 WHERE n.nspname = %s
   AND c.relkind IN ('r', 'p')
   AND c.relrowsecurity
   AND (COALESCE(pg_get_expr(p.polqual, p.polrelid), '') LIKE '%%oaf.current_tenant()%%'
        OR COALESCE(pg_get_expr(p.polwithcheck, p.polrelid), '') LIKE '%%oaf.current_tenant()%%')
 ORDER BY 1
"""

#: One row of tenant A in each tenant-wall table, written by the superuser (outside the wall).
PLANTS: dict[str, str] = {
    f"{SCHEMA}.runs": (
        f"INSERT INTO {SCHEMA}.runs (tenant_id, id, kind, definition_kind, definition_id, "
        "definition_version, status, root_run_id, started_by_kind, started_by_id, "
        "max_run_time_s, idempotency_key) VALUES (%(tenant)s, %(run)s, 'agent', 'agent', "
        "'agt_planted', 1, 'queued', %(run)s, 'user', 'usr_planted', 60, 'file-link-wall')"
    ),
    f"{SCHEMA}.run_seq": (
        f"INSERT INTO {SCHEMA}.run_seq (tenant_id, run_id) VALUES (%(tenant)s, %(run)s)"
    ),
    f"{SCHEMA}.run_events": (
        f"INSERT INTO {SCHEMA}.run_events (tenant_id, run_id, seq, epoch, id, type, time, "
        "actor_kind, actor_id, payload) VALUES (%(tenant)s, %(run)s, 1, 1, gen_random_uuid(), "
        "'run.run.queued', now(), 'user', 'usr_planted', '{}'::jsonb)"
    ),
    f"{SCHEMA}.oaf_internal_idempotency": (
        f"INSERT INTO {SCHEMA}.oaf_internal_idempotency (tenant_id, service, operation, key, "
        "actor_id, request_hash, response_json) VALUES (%(tenant)s, 'planted', 'planted', "
        "'planted', 'usr_planted', 'planted', '{}'::jsonb)"
    ),
    f"{SCHEMA}.run_threads": (
        f"INSERT INTO {SCHEMA}.run_threads (tenant_id, thread_id) "
        "VALUES (%(tenant)s, 'thr_planted')"
    ),
    f"{SCHEMA}.run_idempotency": (
        f"INSERT INTO {SCHEMA}.run_idempotency (tenant_id, caller, key, run_id) "
        "VALUES (%(tenant)s, 'user:usr_planted', 'planted', %(run)s)"
    ),
    f"{SCHEMA}.pending_actions": (
        f"INSERT INTO {SCHEMA}.pending_actions (tenant_id, id, kind, created_by_kind, "
        "created_by_subject, subject, description) VALUES (%(tenant)s, gen_random_uuid(), "
        "'form', 'session', 'usr_planted', 'planted', 'planted')"
    ),
    f"{SCHEMA}.operation_ledger": (
        f"INSERT INTO {SCHEMA}.operation_ledger (tenant_id, key, run_id, step_id, item_index, "
        "tool, args_digest, state, fencing) VALUES (%(tenant)s, repeat('a', 64), %(run)s, "
        "'step_planted', 0, '{}'::jsonb, 'planted', 'intended', 1)"
    ),
    f"{SCHEMA}.waits": (
        # A timer carries its wake time (0003s).
        f"INSERT INTO {SCHEMA}.waits (tenant_id, id, run_id, kind, wake_at) "
        "VALUES (%(tenant)s, gen_random_uuid(), %(run)s, 'timer', now() + interval '1 day')"
    ),
    # 0003l (oaf-orchestrator#60): created with the clause, not moved onto it.
    f"{SCHEMA}.run_settings": (
        f"INSERT INTO {SCHEMA}.run_settings (tenant_id, retention_days) VALUES (%(tenant)s, 7)"
    ),
    # 0003n (oaf-orchestrator#7): created with the clause, not moved onto it.
    f"{SCHEMA}.run_inputs": (
        f"INSERT INTO {SCHEMA}.run_inputs (tenant_id, run_id, seq, payload) "
        "VALUES (%(tenant)s, %(run)s, 1, '{}'::jsonb)"
    ),
    # 0003r (oaf-orchestrator#9): created with the clause, not moved onto it.
    f"{SCHEMA}.steps": (
        f"INSERT INTO {SCHEMA}.steps (tenant_id, run_id, step_id, node_id, status, seq) "
        "VALUES (%(tenant)s, %(run)s, 'stp_' || repeat('a', 32), 'planted', 'running', 1)"
    ),
    # 0004f (OpenAgenticFramework#55): created with the clause, not moved onto it.
    f"{SCHEMA}.web_access_settings": (
        f"INSERT INTO {SCHEMA}.web_access_settings (tenant_id, mode) VALUES (%(tenant)s, 'ask')"
    ),
}


@dataclass
class Linked:
    """Tenant A with a row in every wall table, its session, and a ``PUT`` and a ``GET`` link."""

    tenant_id: str
    tables: list[str]
    session: SecretStr = field(repr=False)
    links: dict[str, SecretStr] = field(repr=False)


def _hash(value: str) -> SecretStr:
    return SecretStr(hashlib.sha256(value.encode()).hexdigest())


@pytest.fixture
def linked(rows: Rows, su: psycopg.Connection) -> Iterator[Linked]:
    tenant = uuid.uuid4()
    session = rows.credential("session", tenant=tenant)
    issuer = su.execute(
        "SELECT credential_id FROM oaf.credentials WHERE hash = %s", (session.hash,)
    ).fetchone()
    assert issuer is not None
    run = uuid.uuid4()
    for statement in PLANTS.values():
        su.execute(statement, {"tenant": tenant, "run": run})
    files = {"PUT": uuid.uuid4(), "GET": uuid.uuid4()}
    link_ids = {"PUT": uuid.uuid4(), "GET": uuid.uuid4()}
    links: dict[str, SecretStr] = {}
    try:
        for method, file_id in files.items():
            su.execute(
                "INSERT INTO m18_files.files (id, tenant_id, owner_kind, owner_id, name, "
                "content_type, max_size) VALUES (%s, %s, 'run', 'run_planted', 'planted', "
                "'text/plain', 4)",
                (file_id, tenant),
            )
            su.execute(
                "INSERT INTO m18_files.file_links (id, tenant_id, file_id, method, max_size, "
                "issuing_credential_id, secret_hash) VALUES (%s, %s, %s, %s, %s, %s, "
                "repeat('a', 64))",
                (
                    link_ids[method],
                    tenant,
                    file_id,
                    method,
                    4 if method == "PUT" else None,
                    issuer[0],
                ),
            )
            minted = su.execute(
                "SELECT credential FROM oaf.mint_file_link_credential(%s, %s, %s, %s, %s, "
                "now() + interval '10 minutes')",
                (tenant, link_ids[method], issuer[0], file_id, method),
            ).fetchone()
            assert minted is not None
            links[method] = _hash(minted[0])
        found = [r[0] for r in su.execute(CATALOGUE_TENANT_TABLES, (SCHEMA,)).fetchall()]
        yield Linked(
            tenant_id=from_uuid(tenant, "ten"),
            tables=found,
            session=SecretStr(session.hash),
            links=links,
        )
    finally:
        su.execute(
            "DELETE FROM oaf.credentials WHERE tenant_id = %s AND kind = 'file_link'", (tenant,)
        )
        su.execute("DELETE FROM m18_files.file_links WHERE tenant_id = %s", (tenant,))
        su.execute("DELETE FROM m18_files.outbox WHERE tenant_id = %s", (tenant,))
        su.execute("DELETE FROM m18_files.files WHERE tenant_id = %s", (tenant,))


async def _count(engine: AsyncEngine, credential: SecretStr, tenant_id: str, table: str) -> int:
    async with scope_transaction(engine, credential, tenant_id) as (conn, _kind):
        return int(
            (await conn.execute(text(f"SELECT count(*) FROM {table}"))).scalar_one()  # noqa: S608
        )


def test_the_catalogue_finds_exactly_the_planted_tables(linked: Linked, su) -> None:
    """The instrument's control: the catalogue query finds this schema's walls, and every one has
    a planted row, so a new tenant table cannot slip past the sweep, nor a query that matched
    nothing pass for a clean one."""
    assert set(linked.tables) == set(PLANTS), (
        f"catalogue {sorted(linked.tables)} != planted {sorted(PLANTS)}: plant a row in each "
        "new tenant table"
    )
    unreadable = [
        table
        for table in linked.tables
        if not su.execute(
            "SELECT has_table_privilege('oaf_app', %s, 'SELECT')", (table,)
        ).fetchone()[0]
    ]
    assert unreadable == [], (
        f"oaf_app cannot SELECT, so the sweep would ask the grant: {unreadable}"
    )


@pytest.mark.parametrize("method", ["PUT", "GET"])
async def test_the_link_is_a_live_credential_of_the_tenant(
    linked: Linked, app_engine: AsyncEngine, method: str
) -> None:
    """The database takes the link as tenant A's ``file_link``: the tenant term of every wall
    matches it, so only the kind clause can refuse it."""
    async with scope_transaction(app_engine, linked.links[method], linked.tenant_id) as (
        conn,
        kind,
    ):
        tenant = (await conn.execute(text("SELECT oaf.current_tenant()"))).scalar_one()
    assert (kind, from_uuid(tenant, "ten")) == ("file_link", linked.tenant_id)


async def test_tenant_a_session_sees_its_row_in_every_wall_table(
    linked: Linked, app_engine: AsyncEngine
) -> None:
    """The positive control: a normal tenant credential still reaches its own rows, so the zeros
    below are the clause refusing a link and not a wall that now refuses everyone."""
    blind = [
        table
        for table in linked.tables
        if await _count(app_engine, linked.session, linked.tenant_id, table) != 1
    ]
    assert blind == [], f"tenant A's session does not see its one planted row: {blind}"


@pytest.mark.parametrize("method", ["PUT", "GET"])
async def test_a_file_link_sees_no_row_of_any_wall_table(
    linked: Linked, app_engine: AsyncEngine, method: str
) -> None:
    """oaf-orchestrator#43: before ``0003g`` every table here showed a link its tenant's rows."""
    admitted = [
        f"{table}: {seen} row(s)"
        for table in linked.tables
        if (seen := await _count(app_engine, linked.links[method], linked.tenant_id, table))
    ]
    assert admitted == [], f"a {method} file_link reads rows at the database: {admitted}"


async def test_a_file_link_cannot_write_a_wall_table(
    linked: Linked, app_engine: AsyncEngine
) -> None:
    """The WITH CHECK half: ``oaf_app`` may insert a thread row for its tenant, a link may not.
    The session beside it is the control that the same insert is otherwise admitted."""
    insert = text(
        f"INSERT INTO {SCHEMA}.run_threads (tenant_id, thread_id) "
        "VALUES (CAST(:tenant AS uuid), :thread)"
    )
    params = {"tenant": linked.tenant_id.partition("_")[2], "thread": "thr_by_session"}
    async with scope_transaction(app_engine, linked.session, linked.tenant_id) as (conn, _):
        await conn.execute(insert, params)
    with pytest.raises(DBAPIError, match="row-level security"):
        async with scope_transaction(app_engine, linked.links["PUT"], linked.tenant_id) as (
            conn,
            _,
        ):
            await conn.execute(insert, {**params, "thread": "thr_by_link"})
