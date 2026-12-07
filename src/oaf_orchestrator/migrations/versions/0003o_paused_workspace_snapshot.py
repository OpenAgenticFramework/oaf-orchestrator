# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The workspace snapshot a paused long-lived run resumes from (oaf-kernel#175, oaf-kernel#179).

Contract M9 *Amendments (2026-11-18, oaf-kernel#175 and oaf-kernel#176)* item 1: pausing calls
``M10.snapshot_workspace``, **records** the ``WorkspaceSnapshot`` it answers, writes
``run.run.paused{snapshot_file_id}``, stops the box and releases the claim; resuming starts the
fresh box with ``BoxSpec.workspace_snapshot`` set to **the recorded value**. The value is two
fields, the M18 file id and the digest of what was stored, and the event names only the first. So
the pair is kept on the run:

* ``runs.workspace_snapshot_file_id`` and ``runs.workspace_snapshot_digest``, both ``NULL`` until
  the run is first paused, written together by the pause's own transaction (under the run's row
  lock, in the statement that moves the run to ``waiting`` / ``paused``) and overwritten by each
  later pause. The digest has M10's shape (``sha256:`` and 64 hex digits). Neither is a secret: the
  file is the run's own, readable only under the run's credential.

No grant changes: ``oaf_app`` and ``oaf_worker`` hold ``SELECT``, ``INSERT`` and ``UPDATE`` on
``runs``, not on columns (0001), and no definer reads or writes these columns. The purge deletes
the run row, so it needs no change either. The revision is ``0003o``, not ``0004``, for the reason
0003c gives. The paired oaf-api change describes it in the guard's chain artefact.

``operation_ledger.args_digest`` (oaf-kernel#176) needs nothing here: 0003e created the column
``NOT NULL`` and ``begin_operation`` has stored every intent's digest since. Only the entry the
contract returns gained the field.
"""

from alembic import op

revision = "0003o_paused_workspace_snapshot"
down_revision = "0003n_long_lived_runs"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"

STATEMENTS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.runs ADD COLUMN workspace_snapshot_file_id text "
    "CHECK (length(workspace_snapshot_file_id) BETWEEN 1 AND 200)",
    f"ALTER TABLE {SCHEMA}.runs ADD COLUMN workspace_snapshot_digest text "
    "CHECK (workspace_snapshot_digest ~ '^sha256:[0-9a-f]{64}$')",
    f"ALTER TABLE {SCHEMA}.runs ADD CONSTRAINT runs_workspace_snapshot_whole "
    "CHECK ((workspace_snapshot_file_id IS NULL) = (workspace_snapshot_digest IS NULL))",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
