# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A run's own spend cap, and an assistant run's conversation (oaf-orchestrator#6, P3-5b).

* ``runs.max_spend`` -- the spend limit the run's box is started with (``BoxSpec.max_spend``),
  fixed when the run is queued. A root agent run stores its frozen version's ``limits.max_spend``.
  An awaited child stores that limit **capped at its parent's remaining spend** at the child's start
  (ruling P3S-18: "at child start M9 caps the child's ``max_spend`` at the parent's remaining
  spend"), so every claim of the child builds the same box and a later claim cannot hand it a fresh
  allowance. ``NULL`` is no limit, as ``AgentLimits.max_spend = None`` is; rows written before this
  revision have ``NULL`` and their box keeps reading the frozen version's limit.
* ``runs.conversation_id`` -- M15's conversation an ``assistant`` run serves
  (``StartRunRequest.conversation_id``; contract M9 section 2: "set only for ``assistant`` runs and
  becomes the engine's ``assistant_conversation`` memory binding"). ``NULL`` for every other kind;
  ``runs_conversation_assistant_only`` holds that.

No usage total is stored: the run tree's spend is computed from M04's ``get_run_spend`` per run
(oaf-kernel#170's ruling: "``Run`` gets no usage field"), so nothing here can drift from M04's
records.

No definer is created or replaced, no grant widens (both columns are covered by the table grants
0001 gave) and no policy changes. Parent: 0003y. The paired oaf-api change adds this revision to the
m09 chain artefact.
"""

from alembic import op

revision = "0003z_spend_cap_conversation"
down_revision = "0003y_step_seq"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"

STATEMENTS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.runs ADD COLUMN max_spend numeric",
    f"ALTER TABLE {SCHEMA}.runs ADD CONSTRAINT runs_max_spend_not_negative "
    "CHECK (max_spend IS NULL OR max_spend >= 0)",
    f"ALTER TABLE {SCHEMA}.runs ADD COLUMN conversation_id text",
    f"ALTER TABLE {SCHEMA}.runs ADD CONSTRAINT runs_conversation_assistant_only "
    "CHECK (conversation_id IS NULL OR definition_kind = 'assistant')",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
