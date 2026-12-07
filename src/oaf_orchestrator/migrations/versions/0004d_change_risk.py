# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The change-risk classification the gate stored for an entry (OpenAgenticFramework#597; contract
M09 *Changing a target that has been published*).

``operation_ledger.change_risk`` -- for an assistant run's call that changes a target which has
ever been published, the classification M06's or M08's ``classify_change`` answered: the draft
revision, every changed element with the value it is changed to, the target, and how it was
answered (``waived_by: setting``, or ``approved_by_kind`` once its ``tool_approval`` is approved).
The target module's write boundary reads it through ``getOperation`` and admits a risky draft
write only when it matches. ``NULL`` for every other entry.

Constrained as ``proposed_call`` is (0004a): ``change_risk IS NULL OR state = 'intended'``, so the
record cannot outlive the call it authorises; every statement that settles an entry drops it.

No definer is created or replaced, no grant widens (the table grants of 0001 cover the column) and
no policy changes. Parent: 0004c. The paired oaf-api change adds this revision to the m09 chain
artefact.
"""

from alembic import op

revision = "0004d_change_risk"
down_revision = "0004c_setting_answer"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"

STATEMENTS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.operation_ledger ADD COLUMN change_risk jsonb",
    f"ALTER TABLE {SCHEMA}.operation_ledger "
    "ADD CONSTRAINT operation_ledger_change_risk_intended "
    "CHECK (change_risk IS NULL OR state = 'intended')",
)

DOWN: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.operation_ledger DROP CONSTRAINT operation_ledger_change_risk_intended",
    f"ALTER TABLE {SCHEMA}.operation_ledger DROP COLUMN change_risk",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    for statement in DOWN:
        op.execute(statement)
