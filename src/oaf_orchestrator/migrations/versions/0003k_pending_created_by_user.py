# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``pending_actions.created_by_user``: the person behind a person creator (oaf-orchestrator#61).

The creator rule compared the answering credential's subject with ``created_by_subject``, and an
API key's subject is the key, so one person could create an action with their key and answer it
from their session. M01's A170 ``oaf.current_credential_person()`` answers who is behind the
credential in scope (a session's user, an API key's member creator, NULL otherwise); the service
stores that answer here when a person creates an action and compares it on answer. Contract M9
*Amendments (2026-11-17, oaf-orchestrator#61)*.

* The column is nullable. It is NULL for a run creator, for a delegation, for a key with no member
  behind it (a buyer's first key and its successors), and for every action created before this
  revision. Wherever it is NULL the service keeps the subject compare.
* A run creator never names a person: the table refuses one, as it refuses a run creator's subject.

No grant changes: ``oaf_app`` and ``oaf_worker`` hold ``INSERT`` and ``UPDATE`` on the table, not on
columns (0003d), and no definer here reads or writes the column. The revision is ``0003k``, not
``0004``, for the reason 0003c gives. The paired oaf-api change describes it in the guard's chain
artefact.
"""

from alembic import op

revision = "0003k_pending_created_by_user"
down_revision = "0003j_reaper_on_worker"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"

STATEMENTS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.pending_actions ADD COLUMN created_by_user uuid",
    f"ALTER TABLE {SCHEMA}.pending_actions ADD CONSTRAINT pending_actions_run_names_no_person "
    "CHECK (created_by_kind <> 'run' OR created_by_user IS NULL)",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
