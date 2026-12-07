# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A step row's place in its run, for ``listRunSteps`` (contract M9 section 2 ``Step``, glue#356).

``listRunSteps`` lists a run's step rows in ``seq`` ascending and pages on it: the cursor is the
last returned row's ``seq``, so a row inserted while a client is paging comes after the cursor and
none is skipped or listed twice (section 2 ``Runs.list_run_steps``). ``seq`` is "a per-run sequence,
strictly increasing, assigned once when the row is inserted and never changed".

* ``steps.seq`` -- assigned at insert as one more than the run's highest (``interpreter/store.py``).
  Every writer already holds the run's row lock (``store.commit``), so two inserts for one run
  never read the same highest; ``steps_seq_per_run`` makes a second one fail rather than share a
  place. Rows written before this revision are numbered here, per run, in the order they started
  (``started_at``, then ``attempt``, then ``step_id``), which is the order the old writers
  inserted them in.
* ``steps.output_refs`` -- the ports a box stored by reference (P4S-17), as the step's event
  carried them: ``{port: ItemsRef}``. ``output_file_id`` keeps only the first port's file, and a
  ``Step`` row's ``outputs`` reports each port with its count. ``NULL`` when summary-only, as
  ``output`` is.

The backfill updates rows of every tenant, and ``steps`` forces row-level security on its owner as
well (0003r). So it lifts ``FORCE`` for the one ``UPDATE`` and puts it back in the same
transaction; no login ever sees the table without it, and no policy or grant changes.

No definer is created or replaced, and no grant widens. The revision is ``0003y``, stacked on
oaf-orchestrator#101's 0003x (its parent), which lands first. The paired oaf-api change
(oaf-api#519) adds this revision to the m09 chain artefact.
"""

from alembic import op

revision = "0003y_step_seq"
down_revision = "0003x_pending_action_run_id"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"

STATEMENTS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.steps ADD COLUMN seq bigint",
    f"ALTER TABLE {SCHEMA}.steps ADD COLUMN output_refs jsonb",
    # The rows written before this revision, numbered per run in the order they started.
    f"ALTER TABLE {SCHEMA}.steps NO FORCE ROW LEVEL SECURITY",
    f"""
    UPDATE {SCHEMA}.steps AS s
       SET seq = n.seq
      FROM (SELECT tenant_id, run_id, step_id, attempt,
                   row_number() OVER (PARTITION BY tenant_id, run_id
                                      ORDER BY started_at, attempt, step_id) AS seq
              FROM {SCHEMA}.steps) AS n
     WHERE s.tenant_id = n.tenant_id AND s.run_id = n.run_id
       AND s.step_id = n.step_id AND s.attempt = n.attempt
    """,
    f"ALTER TABLE {SCHEMA}.steps FORCE ROW LEVEL SECURITY",
    f"ALTER TABLE {SCHEMA}.steps ALTER COLUMN seq SET NOT NULL",
    f"ALTER TABLE {SCHEMA}.steps ADD CONSTRAINT steps_seq_positive CHECK (seq >= 1)",
    f"ALTER TABLE {SCHEMA}.steps ADD CONSTRAINT steps_output_refs_object "
    "CHECK (output_refs IS NULL OR jsonb_typeof(output_refs) = 'object')",
    # One place per row in its run; also the index ``listRunSteps`` pages on.
    f"ALTER TABLE {SCHEMA}.steps ADD CONSTRAINT steps_seq_per_run UNIQUE (tenant_id, run_id, seq)",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
