# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A pending action may be answered by the workspace's act-without-asking setting
(OpenAgenticFramework#572; contract M09 *Amendments (2026-11-27, OpenAgenticFramework#572)* item 6).

``pending_actions.answered_by_kind`` gains ``setting``: an assistant run's publish or test-run
``assistant_change`` that M9 stored approved at creation because the workspace's setting was on,
the answering actor being the admin who turned it on. **The rule is in the schema**, as this
table's others are: ``pending_actions_setting_answer`` holds that a ``setting`` row is an
``assistant_change`` created by a run and approved, so no other writer can store one.

No definer is created or replaced, no grant widens and no policy changes. Parent: 0004b. The paired
oaf-api change adds this revision to the m09 chain artefact.
"""

from alembic import op

revision = "0004c_setting_answer"
down_revision = "0004b_queue_depth_for_worker"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
TABLE = f"{SCHEMA}.pending_actions"

STATEMENTS: tuple[str, ...] = (
    f"ALTER TABLE {TABLE} DROP CONSTRAINT pending_actions_answered_by_kind_check",
    f"ALTER TABLE {TABLE} ADD CONSTRAINT pending_actions_answered_by_kind_check "
    "CHECK (answered_by_kind IN "
    "('session', 'api_key', 'delegation', 'approval_link', 'deadline', 'setting'))",
    f"ALTER TABLE {TABLE} ADD CONSTRAINT pending_actions_setting_answer "
    "CHECK (answered_by_kind IS DISTINCT FROM 'setting' OR "
    "(kind = 'assistant_change' AND created_by_kind = 'run' AND status = 'approved'))",
)

#: **A rollback must complete with ``setting`` rows present, and see every one of them.** The table
#: forces row security, under which the migrating owner sees no tenant's rows, so the mapping runs
#: with the force lifted for this transaction only (``NO FORCE``: the owner is then exempt from the
#: wall, as an owner normally is) and restored before it ends. Each ``setting`` row is recorded as
#: the person's answer it stood for -- ``session``, the admin who turned the setting on as actor
#: (already on the row) -- with the comment saying the setting answered it, and the earlier
#: check is restored **validated**, so a row that escaped the mapping fails the rollback rather
#: than surviving it.
DOWN: tuple[str, ...] = (
    f"ALTER TABLE {TABLE} DROP CONSTRAINT pending_actions_setting_answer",
    f"ALTER TABLE {TABLE} NO FORCE ROW LEVEL SECURITY",
    f"UPDATE {TABLE} SET answered_by_kind = 'session', "
    "comment = COALESCE(comment || ' ', '') || '(answered by act_without_asking)' "
    "WHERE answered_by_kind = 'setting'",
    f"ALTER TABLE {TABLE} FORCE ROW LEVEL SECURITY",
    f"ALTER TABLE {TABLE} DROP CONSTRAINT pending_actions_answered_by_kind_check",
    f"ALTER TABLE {TABLE} ADD CONSTRAINT pending_actions_answered_by_kind_check "
    "CHECK (answered_by_kind IN "
    "('session', 'api_key', 'delegation', 'approval_link', 'deadline'))",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    for statement in DOWN:
        op.execute(statement)
