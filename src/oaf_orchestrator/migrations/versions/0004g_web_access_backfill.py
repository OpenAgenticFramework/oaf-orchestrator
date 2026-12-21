# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Existing workspaces keep ``listed_only``; a new one starts on ``ask`` (OpenAgenticFramework#176).

Until this revision a workspace with no ``web_access_settings`` row read ``listed_only``. From now
on it reads ``ask``, the design's starting mode for a new workspace, because M9 never hears that a
workspace was created and so cannot write a row at creation. A workspace that existed before this
revision must not change mode under its admin, so this revision gives each one an explicit
``listed_only`` row first.

**A workspace M9 already knows** is every distinct ``tenant_id`` in this schema's own tenant tables
(``SOURCE_TABLES``): a workspace that has started a run, answered a card, or had a setting or a cap
set. M9 holds no tenant registry of its own, and another module's tables are not read here. A
workspace with no row anywhere in this schema has never run anything on M9, so it has no behaviour
to keep, and it reads ``ask`` like a new one. A workspace that already has a row keeps it as it is
(``ON CONFLICT DO NOTHING``).

**Row security.** These tables force row-level security on their owner, under which the migrating
owner sees no tenant's rows, and a backfill that sees nothing inserts nothing and reports success.
So, as 0003, 0003y and 0004c do, the force is lifted for this transaction only on each table that
has it, and restored before the transaction ends; a table without it (``run_cap_overrides``) is
left alone. Before reading, the migration asks Postgres whether row security still applies to it
on any of these tables (``row_security_active``) and refuses with an error if so, rather than
backfill from an empty view.

No table, policy, grant or definer changes. The paired oaf-api change adds this revision to the
m09 chain artefact. Parent: 0004f.

No down-migration, as for every revision here (ADR 0010 point 9): the rows this one inserted
cannot be told apart from an admin's own ``listed_only`` choice, so a reversal could not be exact.
"""

import sqlalchemy as sa
from alembic import op

revision = "0004g_web_access_backfill"
down_revision = "0004f_web_access"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
TARGET = "web_access_settings"
#: Every table of this schema with a ``tenant_id`` column at this revision, less the target and the
#: kernel's ``oaf_internal_idempotency`` (not M9's own; see 0003c).
SOURCE_TABLES: tuple[str, ...] = (
    "runs",
    "run_seq",
    "run_events",
    "run_threads",
    "run_idempotency",
    "pending_actions",
    "operation_ledger",
    "waits",
    "run_settings",
    "run_cap_overrides",
    "run_inputs",
    "steps",
)
#: The mode every workspace M9 already knows keeps: the behaviour it had before this revision.
EXISTING_MODE = "listed_only"

_FORCED = sa.text(
    "SELECT c.relname FROM pg_catalog.pg_class AS c "
    "JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace "
    "WHERE n.nspname = :schema AND c.relname = ANY (:tables) AND c.relforcerowsecurity "
    "ORDER BY c.relname"
)
_PRESENT = sa.text(
    "SELECT count(*) FROM pg_catalog.pg_class AS c "
    "JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace "
    "WHERE n.nspname = :schema AND c.relname = ANY (:tables) AND c.relkind = 'r'"
)
_ROW_SECURITY_ACTIVE = sa.text("SELECT row_security_active(CAST(:table AS regclass))")
_KNOWN = " UNION ".join(f"SELECT tenant_id FROM {SCHEMA}.{table}" for table in SOURCE_TABLES)
BACKFILL = f"""
    INSERT INTO {SCHEMA}.{TARGET} (tenant_id, mode)
    SELECT k.tenant_id, '{EXISTING_MODE}' FROM ({_KNOWN}) AS k
     WHERE k.tenant_id IS NOT NULL
    ON CONFLICT (tenant_id) DO NOTHING
"""
_MISSING = sa.text(
    f"SELECT count(*) FROM ({_KNOWN}) AS k "
    f"WHERE k.tenant_id IS NOT NULL AND NOT EXISTS "
    f"(SELECT 1 FROM {SCHEMA}.{TARGET} AS w WHERE w.tenant_id = k.tenant_id)"
)


def backfill(bind: sa.Connection) -> int:
    """Give every workspace M9 already knows and that has no row an explicit ``listed_only``; how
    many rows it inserted. Refuses, with nothing changed, if row security would hide rows."""
    tables = [*SOURCE_TABLES, TARGET]
    present = bind.execute(_PRESENT, {"schema": SCHEMA, "tables": tables}).scalar_one()
    if present != len(tables):
        raise RuntimeError(
            f"0004g: expected {len(tables)} tables in {SCHEMA}, found {present}; refusing to "
            "backfill from a partial view"
        )
    forced = list(bind.execute(_FORCED, {"schema": SCHEMA, "tables": tables}).scalars())
    for table in forced:
        bind.execute(sa.text(f"ALTER TABLE {SCHEMA}.{table} NO FORCE ROW LEVEL SECURITY"))
    hidden = [
        table
        for table in tables
        if bind.execute(_ROW_SECURITY_ACTIVE, {"table": f"{SCHEMA}.{table}"}).scalar_one()
    ]
    if hidden:
        raise RuntimeError(
            "0004g: row-level security still applies to the migrating role on "
            f"{', '.join(hidden)}; refusing to backfill web_access_settings from a filtered view"
        )
    inserted = bind.execute(sa.text(BACKFILL)).rowcount
    missing = bind.execute(_MISSING).scalar_one()
    if missing:
        raise RuntimeError(f"0004g: {missing} known workspaces still have no web access row")
    for table in forced:
        bind.execute(sa.text(f"ALTER TABLE {SCHEMA}.{table} FORCE ROW LEVEL SECURITY"))
    return int(inserted)


def upgrade() -> None:
    backfill(op.get_bind())


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
