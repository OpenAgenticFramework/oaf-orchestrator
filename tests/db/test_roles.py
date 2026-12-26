# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The wall and the grants: what each role may reach, read from the catalog.

Four claims, and each one is a property of the migration rather than of any code path:

* every tenant table has row-level security **enabled and forced**, with exactly **one** policy;
* the definer owner **bypasses** that wall, because A12 claims across tenants with no credential
  and an owner that could not would claim nothing and report success;
* its grants reach this schema's tables and nothing else -- which is what bounds it, now that it
  bypasses the wall;
* the two application logins hold what they need and no more: in particular nobody may update or
  delete an event.

Read from ``pg_class``, ``pg_policy``, ``pg_roles`` and the grant views rather than by attempting
statements. A test that tried an UPDATE and caught the error would say that one attempt failed; a
read of the catalog says which privileges exist, which is the claim being made.
"""

import ast
from pathlib import Path

import psycopg
import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from oaf_orchestrator.engine.claim import claim_run
from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows

SCHEMA = "m09_orchestrator"
TENANT_TABLES = (
    "runs",
    "run_seq",
    "run_events",
    "run_threads",
    "run_idempotency",
    "pending_actions",
    "run_settings",
    "web_access_settings",
)
DEFINER = "m09_orchestrator_definer"
MIGRATIONS = Path("src/oaf_orchestrator/migrations/versions")


@pytest.mark.parametrize("table", TENANT_TABLES)
def test_a_tenant_table_is_walled_with_exactly_one_policy(
    su: psycopg.Connection, table: str
) -> None:
    row = su.execute(
        "SELECT c.relrowsecurity, c.relforcerowsecurity, "
        "       (SELECT count(*) FROM pg_policy p WHERE p.polrelid = c.oid) "
        "  FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        " WHERE n.nspname = %s AND c.relname = %s",
        (SCHEMA, table),
    ).fetchone()
    assert row is not None, f"{SCHEMA}.{table} does not exist"
    enabled, forced, policies = row
    # FORCE as well as ENABLE: without it the table's owner reads every tenant's rows, and the
    # owner is the role a migration and a data fix run as.
    assert (enabled, forced) == (True, True)
    assert policies == 1, "one pinned policy per tenant table"


@pytest.mark.parametrize("table", TENANT_TABLES)
def test_the_one_policy_is_the_tenant_wall_in_both_directions(
    su: psycopg.Connection, table: str
) -> None:
    """``USING`` and ``WITH CHECK``: a row that cannot be read cannot be written either.

    A policy with ``USING`` alone would let one tenant **insert** a row carrying another tenant's
    id, which it then could not see -- a row nobody can read and nobody expected.
    """
    row = su.execute(
        "SELECT pg_get_expr(p.polqual, p.polrelid), pg_get_expr(p.polwithcheck, p.polrelid) "
        "  FROM pg_policy p JOIN pg_class c ON c.oid = p.polrelid "
        "  JOIN pg_namespace n ON n.oid = c.relnamespace "
        " WHERE n.nspname = %s AND c.relname = %s",
        (SCHEMA, table),
    ).fetchone()
    assert row is not None
    using, with_check = row
    assert "current_tenant" in using and "tenant_id" in using
    assert with_check == using


def test_the_definer_owner_bypasses_the_wall(su: psycopg.Connection) -> None:
    """A12 reads the queue across tenants with no credential; without this it reads nothing.

    Asserted on the attribute rather than on a successful claim, because a claim that returns
    nothing is what an empty queue looks like: the failure mode of this one is silence.
    """
    row = su.execute(
        "SELECT rolbypassrls, rolcanlogin FROM pg_roles WHERE rolname = %s", (DEFINER,)
    ).fetchone()
    assert row is not None, f"{DEFINER} does not exist (bootstrap at phase 2)"
    bypasses, can_login = row
    assert bypasses is True, (
        "the definer owner cannot bypass the tenant wall, so oaf.claim_run() would claim nothing "
        "and report success; oaf-api's manifest pins this role's attributes"
    )
    assert can_login is False, "a definer owner is not a login"


def test_the_definer_owner_reaches_this_schemas_tables_and_no_other(
    su: psycopg.Connection,
) -> None:
    """Its grants are what bound it, now that it bypasses the wall.

    Read by column, which lists a table grant too: since 0004h its reads are column grants
    (``test_narrow_bypass_reads.py`` holds which)."""
    granted = su.execute(
        "SELECT DISTINCT table_schema, table_name FROM information_schema.column_privileges "
        " WHERE grantee = %s",
        (DEFINER,),
    ).fetchall()
    reached = {(row[0], row[1]) for row in granted}
    # The stand-in for M01's A13 is granted INSERT on oaf.credentials for the session it is
    # installed in (see tests/dbfixtures.py); it is not this migration's grant, and the claim
    # that the migration grants nothing outside its own schema is checked from its text below.
    reached.discard(("oaf", "credentials"))
    # Two columns of the tenant's state, for the lifecycle: M2's own grant, bounded in its guard.
    reached.discard(("oaf", "tenant_links"))
    # Not the slices 3 and 4 tables: no definer reaches the thread lock or the keys. 0003d adds
    # pending actions, for A15's deadlines, and 0003e the waits, for A15's child step -- never the
    # operation ledger, which only the run's own credential writes. 0003m adds the two cap tables,
    # read by A12, and run_settings, read by the retain_until trigger when a definer ends a run.
    definer_tables = (
        "runs",
        "run_seq",
        "run_events",
        "event_epoch",
        "pending_actions",
        "waits",
        "run_cap_default",
        "run_cap_overrides",
        "run_settings",
    )
    assert reached == {(SCHEMA, table) for table in definer_tables}


def test_the_migration_grants_the_definer_owner_nothing_outside_its_own_schema() -> None:
    """Read from the migration's text, not the catalog a test fixture also writes to."""
    text = (MIGRATIONS / "0001_runs_and_events.py").read_text(encoding="utf-8")
    tree = ast.parse(text)
    statements: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
            if node.targets[0].id == "DEFINER_GRANTS":
                statements = [
                    part.values[0].value + part.values[1].value  # type: ignore[attr-defined]
                    if isinstance(part, ast.JoinedStr)
                    else ""
                    for part in node.value.elts  # type: ignore[attr-defined]
                ]
    # The f-strings are read as text rather than evaluated; what matters is that every one of them
    # names this schema and that the only other object is the schema's own USAGE.
    raw = text[text.index("DEFINER_GRANTS") : text.index("def _walls")]
    assert "TO {DEFINER}" in raw
    for line in raw.splitlines():
        if "GRANT" in line and "{DEFINER}" in line:
            assert "{SCHEMA}" in line, f"a grant outside this schema: {line.strip()}"
    assert statements == [] or all(statements)


@pytest.mark.parametrize(
    "table,expected",
    [
        ("runs", {"SELECT", "INSERT", "UPDATE"}),
        ("run_seq", {"SELECT", "INSERT", "UPDATE"}),
        # An event is a record of what happened: no UPDATE, no DELETE, for anybody.
        ("run_events", {"SELECT", "INSERT"}),
        ("event_epoch", {"SELECT"}),
        # Slices 3 and 4: the thread lock (FOR UPDATE needs UPDATE), taken by the start and the
        # run end alike.
        ("run_threads", {"SELECT", "INSERT", "UPDATE"}),
        # 0003d: created and answered by the listener, cancelled by the worker at a run's end;
        # deleted by nobody but the purge.
        ("pending_actions", {"SELECT", "INSERT", "UPDATE"}),
    ],
)
def test_the_application_logins_hold_exactly_what_they_need(
    su: psycopg.Connection, table: str, expected: set[str]
) -> None:
    for login in ("oaf_app", "oaf_worker"):
        granted = su.execute(
            "SELECT privilege_type FROM information_schema.role_table_grants "
            " WHERE table_schema = %s AND table_name = %s AND grantee = %s",
            (SCHEMA, table, login),
        ).fetchall()
        assert {row[0] for row in granted} == expected, f"{login} on {table}"


def test_only_the_listener_holds_the_idempotency_keys(su: psycopg.Connection) -> None:
    """The start claims a key and deletes one past its 24 hours; the worker never touches one."""
    for login, expected in (("oaf_app", {"SELECT", "INSERT", "DELETE"}), ("oaf_worker", set())):
        granted = su.execute(
            "SELECT privilege_type FROM information_schema.role_table_grants "
            " WHERE table_schema = %s AND table_name = 'run_idempotency' AND grantee = %s",
            (SCHEMA, login),
        ).fetchall()
        assert {row[0] for row in granted} == expected, login


def test_nothing_is_granted_to_public(su: psycopg.Connection) -> None:
    """A grant to PUBLIC is a grant to every role, including ones added later."""
    granted = su.execute(
        "SELECT table_name, privilege_type FROM information_schema.role_table_grants "
        " WHERE table_schema = %s AND grantee = 'PUBLIC'",
        (SCHEMA,),
    ).fetchall()
    assert granted == []
    functions = su.execute(
        "SELECT p.proname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
        " WHERE n.nspname = 'oaf' AND p.proname IN "
        "       ('claim_run', 'renew_run_lease', 'claim_is_current', 'claim_expired_runs') "
        "   AND has_function_privilege('public', p.oid, 'EXECUTE')"
    ).fetchall()
    assert functions == []


def test_only_the_worker_may_claim_a_run_or_hold_a_lease(su: psycopg.Connection) -> None:
    """The privilege boundary between the two processes this package ships.

    A listener that could claim a run could mint a run credential, which is the one thing the
    split between ``oaf_app`` and ``oaf_worker`` exists to prevent.
    """
    # ``oaf_maint`` is the interesting one. Since oaf-api#357 (first in v0.8.0) bootstrap makes it
    # an **inheriting** member of every object-owning role, this schema's definer owner included,
    # so that a restore can recreate every object as its owner. It therefore holds EXECUTE on A12
    # and A74 **through ownership**, and the bodies' ``session_user`` check is what refuses it
    # (``test_maintenance_cannot_claim_or_renew``). What is asserted here is that this is the only
    # way it holds them: no grant names it, and the privilege goes with that membership.
    for signature in ("oaf.claim_run()", "oaf.renew_run_lease(uuid,bigint)"):
        for login, allowed in (("oaf_worker", True), ("oaf_app", False)):
            row = su.execute(
                "SELECT has_function_privilege(%s, %s, 'EXECUTE')", (login, signature)
            ).fetchone()
            assert row is not None and row[0] is allowed, f"{login} on {signature}"
        grantees = su.execute(
            "SELECT array_agg(a.grantee::regrole::text ORDER BY a.grantee::regrole::text) "
            "  FROM pg_proc p, aclexplode(p.proacl) a WHERE p.oid = %s::regprocedure",
            (signature,),
        ).fetchone()
        assert grantees is not None and grantees[0] == [DEFINER, "oaf_worker"], grantees
        row = su.execute(
            "SELECT has_function_privilege('oaf_maint', %s, 'EXECUTE'), "
            "       pg_has_role('oaf_maint', %s, 'USAGE')",
            (signature, DEFINER),
        ).fetchone()
        assert row is not None and row[0] is row[1], f"oaf_maint on {signature}: {row}"


async def test_maintenance_cannot_claim_or_renew(
    app_engine, worker_engine, maint_engine, rows: Rows, mint: str
) -> None:
    """The bodies refuse every login but the worker's, whatever the grants say.

    ``oaf_maint`` reaches A12 and A74 through its owner-role membership (see the test above), so
    the ``session_user`` check is the boundary that keeps the maintenance login from claiming a run
    and being handed its credential, or from holding a lease it does not run.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    await kit.service.start_run(caller.context(), start_request())
    for statement in (
        "SELECT * FROM oaf.claim_run()",
        "SELECT oaf.renew_run_lease(gen_random_uuid(), 1)",
    ):
        with pytest.raises(DBAPIError, match="only the run worker"):
            async with maint_engine.begin() as conn:
                await conn.execute(text(statement))
    assert await claim_run(worker_engine) is not None, "the run was claimed by maintenance"


def test_the_reaper_is_granted_to_the_worker_and_never_to_the_listener(
    su: psycopg.Connection,
) -> None:
    # 0003j: A21 is the run worker's (its body refuses every other login). ``oaf_maint`` keeps
    # 0002's grant (0003j ruling 1); the listener login never holds it.
    for login, allowed in (("oaf_maint", True), ("oaf_app", False), ("oaf_worker", True)):
        row = su.execute(
            "SELECT has_function_privilege(%s, 'oaf.claim_expired_runs()', 'EXECUTE')", (login,)
        ).fetchone()
        assert row is not None and row[0] is allowed, f"{login} on oaf.claim_expired_runs()"
    grantees = su.execute(
        "SELECT array_agg(a.grantee::regrole::text ORDER BY a.grantee::regrole::text) "
        "  FROM pg_proc p, aclexplode(p.proacl) a "
        " WHERE p.oid = 'oaf.claim_expired_runs()'::regprocedure"
    ).fetchone()
    assert grantees is not None and grantees[0] == [DEFINER, "oaf_maint", "oaf_worker"], grantees
