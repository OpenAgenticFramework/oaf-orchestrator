# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M9: the roles that bypass the tenant wall read the columns their bodies name
(OpenAgenticFramework#229).

``oaf_purge`` held ``SELECT`` on the whole of every table it empties, and
``m09_orchestrator_definer`` on the whole of every table its definers touch: a run's input, output
and event payloads included, which no body reads. Each keeps the columns its bodies name, taken
from the bodies in force at this revision: the purge's ``DELETE ... WHERE tenant_id = ...``, and
for the definers the conditions, joins, orderings, ``RETURNING`` lists and right-hand sides.

* ``run_settings`` is read by the ``runs_retain_until`` trigger, which runs as whoever ends a run.
* ``run_events`` is only inserted into, with no ``RETURNING``: the definer owner reads none of it.
* The run-event reader's body does not read ``event_epoch``, which 0001 granted it.

A later body that reads one more column grants that column in its own revision.

Only grants change: no body, no table and no row. ``REVOKE SELECT`` on a table takes any column
grant with it, so each narrow grant follows its revoke, in the migration's one transaction.

Forward only, as every revision is (ADR 0010 point 9).
"""

from alembic import op

revision = "0004h_narrow_bypass_reads"
down_revision = "0004g_web_access_backfill"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
# Built, not written: see 0001's module docstring.
DEFINER = SCHEMA + "_definer"
READER = SCHEMA + "_run_events_reader"

# Every tenant table: ``oaf_purge`` deletes from each by tenant alone.
BY_TENANT = (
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

# (role, table, the columns it may read; none where its bodies read nothing of the table)
READS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    *(("oaf_purge", table, ("tenant_id",)) for table in BY_TENANT),
    (
        DEFINER,
        "runs",
        (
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
        ),
    ),
    (DEFINER, "run_seq", ("tenant_id", "run_id", "seq")),
    (DEFINER, "run_events", ()),
    (DEFINER, "event_epoch", ("epoch",)),
    (
        DEFINER,
        "pending_actions",
        (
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
        ),
    ),
    (
        DEFINER,
        "waits",
        (
            "tenant_id",
            "id",
            "run_id",
            "kind",
            "target_id",
            "wake_at",
            "state",
            "created_at",
            "step_key",
        ),
    ),
    (DEFINER, "run_settings", ("tenant_id", "retention_days")),
    (DEFINER, "run_cap_default", ("id", "cap")),
    (DEFINER, "run_cap_overrides", ("tenant_id", "cap")),
    (READER, "event_epoch", ()),
)


def upgrade() -> None:
    for role, table, columns in READS:
        op.execute(f"REVOKE SELECT ON {SCHEMA}.{table} FROM {role}")
        if columns:
            op.execute(f"GRANT SELECT ({', '.join(columns)}) ON {SCHEMA}.{table} TO {role}")


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
