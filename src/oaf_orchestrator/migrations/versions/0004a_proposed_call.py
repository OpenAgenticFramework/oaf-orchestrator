# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The call an approval was granted for, stored with its ledger row (glue#76).

``operation_ledger.proposed_call`` -- the arguments the box proposed for this item, as the engine
sent them on ``beginOperation``. A gated call is approved by a person and the box that proposed it
is
gone by the time anyone answers; the resumed box then asked the model again, and a model that
reworded its own call produced a **new** item with a new digest, leaving the approved one unspent
for
ever. Measured twice: 15 rows / 15 distinct digests for ``agents.update_draft`` on one model, 18 /
18
for ``agents.request_test_run`` on another, and in both runs the storm ended the build. With the
call
stored, the resumed box runs *that* call under this row's own key and rewording cannot strand it.

**What protects it is retention, not encryption.** The arguments are the same class of tenant
content
as ``runs.input`` and ``runs.output``, which M9 holds as plain ``jsonb`` under two rules: nulled
when
the run is ``summary_only``, and deleted with the run at ``retain_until``. This column follows both.
Nothing in M9 encrypts a run payload today -- a grep for encryption over ``oaf-orchestrator/src``
returns nothing, while the same grep finds ten files in oaf-api's ``m03_vault`` -- so storing this
"encrypted like other run inputs" would mean inventing M9's first encrypted column, with the key
custody that belongs to M3. If that is wanted it is its own ticket; it is not inherited here.

**And the rule is in the schema, as this table's others are.**
``operation_ledger_proposed_call_intended``
holds ``proposed_call IS NULL OR state = 'intended'``, mirroring the existing
``CHECK (gate_action_id IS NULL OR state = 'intended')``. So the args cannot outlive the call: the
statement that settles an entry drops them, and no code path can forget to, which is the same reason
the gate's own rule lives here rather than in a service.

No definer is created or replaced, no grant widens (the column is covered by the table grants 0001
gave) and no policy changes. Parent: 0003z. The paired oaf-api change adds this revision to the m09
chain artefact.
"""

from alembic import op

revision = "0004a_proposed_call"
down_revision = "0003z_spend_cap_conversation"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"

STATEMENTS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.operation_ledger ADD COLUMN proposed_call jsonb",
    f"ALTER TABLE {SCHEMA}.operation_ledger "
    "ADD CONSTRAINT operation_ledger_proposed_call_intended "
    "CHECK (proposed_call IS NULL OR state = 'intended')",
)

DOWN: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.operation_ledger "
    "DROP CONSTRAINT operation_ledger_proposed_call_intended",
    f"ALTER TABLE {SCHEMA}.operation_ledger DROP COLUMN proposed_call",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    for statement in DOWN:
        op.execute(statement)
