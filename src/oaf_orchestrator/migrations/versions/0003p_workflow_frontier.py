# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A workflow run's frontier and the tenant's item-reference threshold (oaf-orchestrator#9).

* ``runs.program_counter`` (``jsonb``, ``NULL``): P4S-16's frontier for a ``workflow`` run --
  ``ready``, ``waiting_merges``, ``loop_stack`` and what they are recomputed from
  (``interpreter/frontier.py``). It is written only by the claim holder, under the run's row lock,
  in the transaction that records a step's outcome and its events (ADR 0013 point 5). It stays
  ``NULL`` for every other kind of run. A frontier holds the items between nodes, which are the
  run's own data: the run row's tenant wall covers it, and the purge deletes it with the row.
* ``run_settings.item_reference_threshold_mb`` (P4S-17): the size above which a step's output
  items are passed by reference. ``NOT NULL`` with the contract's default, so every existing row
  reads 10, and bounded by the installation maximum (``MAX_ITEM_REFERENCE_THRESHOLD_MB``, 100).

No grant changes: ``oaf_app`` and ``oaf_worker`` hold ``SELECT``, ``INSERT`` and ``UPDATE`` on
``runs`` (0001) and ``oaf_app`` on ``run_settings`` (0003l), not on columns, and no column-level
grantee of either table is given the new columns. No definer reads or writes them. The revision is
``0003p``, not ``0004``, for the reason 0003c gives. The paired oaf-api change describes it in the
guard's chain artefact.
"""

from alembic import op

revision = "0003p_workflow_frontier"
down_revision = "0003o_paused_workspace_snapshot"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"

# Contract M9 (oaf_kernel.contracts.m09_orchestrator): DEFAULT_ and MAX_ITEM_REFERENCE_THRESHOLD_MB.
THRESHOLD_DEFAULT_MB = 10
THRESHOLD_MAX_MB = 100

STATEMENTS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.runs ADD COLUMN program_counter jsonb "
    "CHECK (jsonb_typeof(program_counter) = 'object')",
    f"ALTER TABLE {SCHEMA}.runs ADD CONSTRAINT runs_program_counter_workflow_only "
    "CHECK (program_counter IS NULL OR definition_kind = 'workflow')",
    f"ALTER TABLE {SCHEMA}.run_settings ADD COLUMN item_reference_threshold_mb integer "
    f"NOT NULL DEFAULT {THRESHOLD_DEFAULT_MB} "
    f"CHECK (item_reference_threshold_mb BETWEEN 1 AND {THRESHOLD_MAX_MB})",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
