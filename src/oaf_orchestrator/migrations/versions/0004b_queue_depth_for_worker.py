# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The run worker may read the queue's depth (oaf-orchestrator#147; contract M09 *Amendments
(2026-11-26, oaf-orchestrator#147)* item 1).

A worker drives one claimed run at a time, so idle long-lived runs could hold every worker while a
person's run waited in the queue. The worker now pauses an idle long-lived run after a short grace
while a run has waited a few seconds for a worker, and it learns that from A30,
``oaf.queue_depth()``: two numbers across the installation (how many runs are queued, how long the
oldest has waited), no tenant, no run id, no definition. 0003c granted it to ``oaf_app`` alone;
``oaf_worker`` gains ``EXECUTE`` on it here. That login already claims any tenant's run (A12), so
two counts tell it nothing it could not see.

No definer is created or replaced and no policy changes. The grant is made as the function's owner,
``oaf_fleet``, under ``SET ROLE`` for the length of the change, as 0003m replaces A12 as its owner.
Parent: 0004a. The paired oaf-api change adds this revision to the m09 chain artefact.
"""

from alembic import op

revision = "0004b_queue_depth_for_worker"
down_revision = "0004a_proposed_call"
branch_labels = None
depends_on = None

GRANTS: tuple[str, ...] = ("GRANT EXECUTE ON FUNCTION oaf.queue_depth() TO oaf_worker",)

OWNERS: tuple[str, ...] = (
    "GRANT oaf_fleet TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    "SET ROLE oaf_fleet",
    *GRANTS,
    "RESET ROLE",
    "REVOKE oaf_fleet FROM oaf_owner",
)


def upgrade() -> None:
    for statement in OWNERS:
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
