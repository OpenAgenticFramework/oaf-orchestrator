# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M9's tenant walls refuse a ``file_link`` credential (oaf-orchestrator#43, after oaf-api#391).

A ``file_link`` credential reaches one file and one method (ruling R27). Contract M18 section 1 and
ADR 0014 amendment 1 admit it at the database on exactly two tables, M18's ``files`` (its one row)
and ``outbox`` (rows about that file), and say every other tenant table is invisible to it
"whatever the application does". The walls this chain wrote (0001, 0003, 0003d, 0003e, and the
kernel's idempotency wall in 0001) are the plain tenant wall, which decides on the tenant alone, so
each of them showed a link its tenant's rows.

The fix is oaf-api#404's, unchanged: **one clause on each wall**,
``(SELECT oaf.current_credential_kind()) IS DISTINCT FROM 'file_link'``, AND-ed on by
``ALTER POLICY``. Each policy keeps its name, its roles and its tenant term, so no other kind
gains or loses anything: ``job``, ``run``, ``session``, ``api_key`` and ``delegation`` reach
exactly what they reached before. ``oaf.current_tenant()`` is left as it is, because M18's walls
and M3's and M13's link definers read the tenant through it under a link (contract M18 section 3).

**Who must be able to call the new function.** A policy runs as the role reading the table. The
logins that read these tables (``oaf_app``, ``oaf_worker``) already hold ``EXECUTE`` on
``oaf.current_credential_kind()``, and every definer owner here that reads them
(``m09_orchestrator_definer``, which owns A12, A15, A20, A21, A74 and A85, the events reader and
``oaf_purge``) bypasses row-level security, so no grant is owed. oaf-api's guard derives that
and would report any pair it misses.

**The revision is ``0003g``, not ``0004``**, for the reason 0003c gives: ``0004_orchestrator`` is
this module's phase 2 landing in oaf-api's guard. The paired oaf-api change moves each table's pin
to the new wall with ``policy_before`` the plain wall and ``policy_by`` this revision. The phase 2
tables that have not landed yet (``steps``, ``run_inputs``, ``run_settings``, ``outbox``) owe the
same clause in the migration that creates them.
"""

from alembic import op

revision = "0003g_no_file_link_walls"
down_revision = "0003f_consumers_login"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"

#: The refusal every wall here gains, and the wall as it now reads.
NO_FILE_LINK = "(SELECT oaf.current_credential_kind()) IS DISTINCT FROM 'file_link'"
TENANT_WALL_NO_LINK = f"tenant_id = (SELECT oaf.current_tenant()) AND {NO_FILE_LINK}"

#: (table, its wall policy's name). The kernel names its idempotency wall after the table.
WALLS: tuple[tuple[str, str], ...] = (
    ("runs", "tenant_wall"),
    ("run_seq", "tenant_wall"),
    ("run_events", "tenant_wall"),
    ("oaf_internal_idempotency", "oaf_internal_idempotency_tenant"),
    ("run_threads", "tenant_wall"),
    ("run_idempotency", "tenant_wall"),
    ("pending_actions", "tenant_wall"),
    ("operation_ledger", "tenant_wall"),
    ("waits", "tenant_wall"),
)


def upgrade() -> None:
    for table, policy in WALLS:
        op.execute(
            f"ALTER POLICY {policy} ON {SCHEMA}.{table} "
            f"USING ({TENANT_WALL_NO_LINK}) WITH CHECK ({TENANT_WALL_NO_LINK})"
        )


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
