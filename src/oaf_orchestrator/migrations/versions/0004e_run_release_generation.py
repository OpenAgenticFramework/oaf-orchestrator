# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A run's release generation, and which generations live runs name (contract M09 *Amendments
(2026-12-09, OpenAgenticFramework#33)*, *(2026-12-09, OpenAgenticFramework#34)* and *(2026-12-10,
OpenAgenticFramework#35)*; rulings U6-8, U6-11, U6-12).

``runs.release_generation`` -- the generation (``sha256:<64 hex>``) the run's engine image and
``oaf`` package digests come from, written by ``start_run``. ``NULL`` for a run an orchestrator
from before this revision queued, and for every run while the installation records no generation
(an api from before OpenAgenticFramework#33): such a run keeps today's resolution from the
release's descriptor file.

``oaf.generations_in_use()`` -- every generation a run that has not ended names, for M05's
``collect_release_generations``: installation-wide, digests only, no tenant, no run id. Owned by
``oaf_fleet`` like A30 (``oaf.queue_depth``, 0003c), which gains ``SELECT (release_generation)`` on
``runs`` beside the ``status`` it reads already, and granted to ``oaf_app``, the internal
listener's login. Parent: 0004d. The paired oaf-api change adds this revision to the m09 chain
artefact.
"""

from alembic import op

revision = "0004e_run_release_generation"
down_revision = "0004d_change_risk"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"

COLUMN: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.runs ADD COLUMN release_generation text",
    f"ALTER TABLE {SCHEMA}.runs ADD CONSTRAINT runs_release_generation_digest "
    "CHECK (release_generation IS NULL OR release_generation ~ '^sha256:[0-9a-f]{64}$')",
)

# Kept whole in one string literal with a letters-only dollar tag, so oaf-api's chain generator
# can read it. Ended runs are the four terminal states; every other one may be claimed again and
# reads its generation then.
GENERATIONS_IN_USE = """
CREATE FUNCTION oaf.generations_in_use()
RETURNS SETOF text
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $generationsinuse$
BEGIN
  RETURN QUERY
  SELECT DISTINCT r.release_generation
    FROM m09_orchestrator.runs AS r
   WHERE r.release_generation IS NOT NULL
     AND r.status NOT IN ('succeeded', 'failed', 'cancelled', 'timed_out')
   ORDER BY r.release_generation;
END
$generationsinuse$
"""

GRANTS: tuple[str, ...] = (
    "REVOKE EXECUTE ON FUNCTION oaf.generations_in_use() FROM PUBLIC",
    "GRANT EXECUTE ON FUNCTION oaf.generations_in_use() TO oaf_app",
    # The owner reads ``status`` already (0003c, for A30); it gains this one column and no other.
    f"GRANT SELECT (release_generation) ON {SCHEMA}.runs TO oaf_fleet",
)

OWNERS: tuple[str, ...] = (
    "GRANT oaf_fleet TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    "GRANT CREATE ON SCHEMA oaf TO oaf_fleet",
    "ALTER FUNCTION oaf.generations_in_use() OWNER TO oaf_fleet",
    "REVOKE CREATE ON SCHEMA oaf FROM oaf_fleet",
    "REVOKE oaf_fleet FROM oaf_owner",
)


def upgrade() -> None:
    for statement in (*COLUMN, GENERATIONS_IN_USE, *GRANTS, *OWNERS):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
