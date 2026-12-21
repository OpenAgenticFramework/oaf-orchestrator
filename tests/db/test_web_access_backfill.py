# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""0004g's backfill (OpenAgenticFramework#176), against the real database.

A workspace with no ``web_access_settings`` row now reads ``ask``. So before that, every workspace
M9 already knows is given an explicit ``listed_only``, the mode it had, and a workspace that chose
one keeps it. The backfill is run as ``oaf_owner``, the role the migrations run as, which the
tables' forced row security applies to: run as the superuser it would pass whether or not the force
was lifted. And when row security still applies, it refuses rather than backfill from an empty
view.
"""

import importlib
import uuid
from collections.abc import Iterator
from types import ModuleType

import psycopg
import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.db.support import start_request, wiring
from tests.db.test_run_settings import internal
from tests.dbfixtures import DATABASE_URL, Rows

MIGRATION = "oaf_orchestrator.migrations.versions.0004g_web_access_backfill"


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


def stored_mode(su: psycopg.Connection, tenant: str) -> str | None:
    row = su.execute(
        "SELECT mode FROM m09_orchestrator.web_access_settings WHERE tenant_id = %s",
        (as_uuid(tenant),),
    ).fetchone()
    return None if row is None else str(row[0])


def forced(su: psycopg.Connection) -> dict[str, bool]:
    found = su.execute(
        "SELECT c.relname, c.relforcerowsecurity FROM pg_class c JOIN pg_namespace n "
        "ON n.oid = c.relnamespace WHERE n.nspname = 'm09_orchestrator' AND c.relkind = 'r'"
    ).fetchall()
    return {str(name): bool(flag) for name, flag in found}


@pytest.fixture
def migration() -> ModuleType:
    return importlib.import_module(MIGRATION)


@pytest.fixture
def owner() -> Iterator[sa.Engine]:
    assert DATABASE_URL is not None
    engine = sa.create_engine(DATABASE_URL.replace("postgresql://", "postgresql+psycopg://"))
    try:
        yield engine
    finally:
        engine.dispose()


def run_as(owner: sa.Engine, migration: ModuleType, role: str) -> int:
    with owner.begin() as conn:
        conn.execute(sa.text(f"SET LOCAL ROLE {role}"))
        return int(migration.backfill(conn))


async def test_existing_workspaces_get_listed_only_and_a_chosen_mode_is_kept(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    owner: sa.Engine,
    migration: ModuleType,
) -> None:
    ran, chose, configured = (rows.credential("session") for _ in range(3))
    kit = wiring(app_engine, worker_engine)
    # A workspace with runs and no row: as every workspace was before 0004g.
    await kit.service.start_run(ran.context(), start_request(key="ran"))
    # One whose admin chose a mode, and has runs too.
    su.execute(
        "INSERT INTO m09_orchestrator.web_access_settings (tenant_id, mode) VALUES (%s, 'none')",
        (as_uuid(chose.tenant_id),),
    )
    await kit.service.start_run(chose.context(), start_request(key="chose"))
    # One M9 knows only from a setting: no run, no web access row.
    su.execute(
        "INSERT INTO m09_orchestrator.run_settings (tenant_id, retention_days) VALUES (%s, 7)",
        (as_uuid(configured.tenant_id),),
    )
    unknown = rows.credential("session")  # nothing of it anywhere in M9
    before = forced(su)

    assert run_as(owner, migration, "oaf_owner") == 2
    assert run_as(owner, migration, "oaf_owner") == 0  # again: every row is already there

    assert stored_mode(su, ran.tenant_id) == "listed_only"
    assert stored_mode(su, configured.tenant_id) == "listed_only"
    assert stored_mode(su, chose.tenant_id) == "none"
    assert stored_mode(su, unknown.tenant_id) is None
    assert forced(su) == before  # the force is back on every table that had it, and only those
    assert before["runs"] and before["web_access_settings"]

    # What each workspace now reads, and what its next run freezes.
    for caller, mode in ((ran, "listed_only"), (chose, "none"), (unknown, "ask")):
        assert await internal(app_engine, kit, rows, caller, "get_web_access", {}) == (
            200,
            {"mode": mode},
        )
    later = await kit.service.start_run(ran.context(), start_request(key="ran-later"))
    frozen = su.execute(
        "SELECT web_access FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(later.id),)
    ).fetchone()
    assert frozen == ("listed_only",)


async def test_it_refuses_when_row_security_still_applies(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    owner: sa.Engine,
    migration: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A role the wall still applies to sees no tenant's rows: the backfill must fail, not insert
    nothing and succeed. ``oaf_app`` is such a role, and with the force-lifting step skipped it
    reaches the check rather than failing earlier on an ``ALTER TABLE`` it does not own."""
    caller = rows.credential("session")
    await wiring(app_engine, worker_engine).service.start_run(caller.context(), start_request())
    monkeypatch.setattr(migration, "_FORCED", sa.text("SELECT NULL::name WHERE false"))
    with pytest.raises(RuntimeError, match="row-level security"):
        run_as(owner, migration, "oaf_app")
    assert stored_mode(su, caller.tenant_id) is None
