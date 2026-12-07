# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A workflow run's step records (oaf-orchestrator#9; contract M9 section 1 ``steps``, P4S-16).

* ``steps`` -- one row per step execution of a workflow run: the node, the attempt, the status,
  the timing, the error, the input and output items (``NULL`` when the run is summary-only), and
  phase 4's ``port`` (the one output port a platform node sent every item out of, when there was
  exactly one) and ``skip_reason`` (the four reasons of ``run.step.skipped``). Written in the
  transaction that advances the run's frontier and writes its events (``interpreter/store.py``),
  by whichever login holds the step: the worker for platform steps at a claim, the listener for a
  box step's report. Read by ``getStepItems``.
  ENABLE + FORCE row-level security with the run tables' wall less a ``file_link``, from creation,
  as 0003g said the tables still to land owed. No DELETE for either login: only the purge removes.
* ``m09_orchestrator.purge_tenant_rows(uuid)``, replaced in place to empty ``steps`` first.

The revision is ``0003r``, not ``0004``, for the reason 0003c gives. Its parent is 0003p: if
oaf-orchestrator#88's 0003q lands first, this revision is re-parented onto it before merge. The
paired oaf-api change pins ``steps`` at this revision (no longer a ``phase2`` placeholder) and
re-pins the purge.
"""

from alembic import op

revision = "0003r_steps"
down_revision = "0003p_workflow_frontier"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
NO_FILE_LINK = "(SELECT oaf.current_credential_kind()) IS DISTINCT FROM 'file_link'"
STEPS_WALL = f"tenant_id = (SELECT oaf.current_tenant()) AND {NO_FILE_LINK}"

# 0003n's list plus this revision's table. The purge empties each; the purge owner holds
# SELECT, DELETE on these and nothing else here.
PURGED_TABLES = (
    "steps",
    "run_inputs",
    "run_settings",
    "run_cap_overrides",
    "operation_ledger",
    "waits",
    "pending_actions",
    "run_events",
    "run_seq",
    "run_idempotency",
    "run_threads",
    "oaf_internal_idempotency",
    "runs",
)

TABLES: tuple[str, ...] = (
    f"""
    CREATE TABLE {SCHEMA}.steps (
        tenant_id uuid NOT NULL,
        run_id uuid NOT NULL,
        -- ``stp_`` and 32 hex: derived from the run and the activation (interpreter/frontier.py).
        step_id text NOT NULL CHECK (step_id ~ '^stp_[0-9a-f]{{32}}$'),
        attempt integer NOT NULL DEFAULT 1 CHECK (attempt >= 1),
        node_id text NOT NULL CHECK (length(node_id) BETWEEN 1 AND 200),
        status text NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'skipped')),
        started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        ended_at timestamptz,
        tokens jsonb,
        error jsonb,
        input jsonb,
        output jsonb,
        output_file_id text,
        port text CHECK (length(port) BETWEEN 1 AND 100),
        skip_reason text CHECK (skip_reason IN (
            'no_items', 'branch_not_taken', 'upstream_skipped', 'already_responded')),
        CHECK ((status = 'skipped') = (skip_reason IS NOT NULL)),
        PRIMARY KEY (tenant_id, run_id, step_id, attempt)
    )
    """,
    f"CREATE INDEX steps_by_node ON {SCHEMA}.steps (tenant_id, run_id, node_id)",
)

WALLS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.steps ENABLE ROW LEVEL SECURITY",
    f"ALTER TABLE {SCHEMA}.steps FORCE ROW LEVEL SECURITY",
    f"CREATE POLICY tenant_wall ON {SCHEMA}.steps USING ({STEPS_WALL}) WITH CHECK ({STEPS_WALL})",
)

GRANTS: tuple[str, ...] = (
    f"REVOKE ALL ON {SCHEMA}.steps FROM PUBLIC",
    # The listener records a box step's result (reportStepResult) and reads steps for a person
    # (getStepItems); the worker records the platform steps it runs at a claim.
    f"GRANT SELECT, INSERT, UPDATE ON {SCHEMA}.steps TO oaf_app",
    f"GRANT SELECT, INSERT, UPDATE ON {SCHEMA}.steps TO oaf_worker",
    f"GRANT SELECT, DELETE ON {SCHEMA}.steps TO oaf_purge",
)

# The grace-end purge, replaced in place: 0003n's body with this revision's table first.
PURGE_TENANT_ROWS = """
CREATE OR REPLACE FUNCTION m09_orchestrator.purge_tenant_rows(p_tenant uuid)
RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $purge_tenant_rows$
BEGIN
  IF p_tenant IS NULL OR NOT COALESCE(oaf.tenant_purge_claimed(p_tenant), false) THEN
    RAISE EXCEPTION 'purge_tenant_rows: the purge is not claimed' USING ERRCODE = '42501';
  END IF;
  DELETE FROM m09_orchestrator.steps x WHERE x.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.run_inputs n WHERE n.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.run_settings s WHERE s.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.run_cap_overrides c WHERE c.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.operation_ledger o WHERE o.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.waits w WHERE w.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.pending_actions p WHERE p.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.run_events e WHERE e.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.run_seq s WHERE s.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.run_idempotency k WHERE k.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.run_threads t WHERE t.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.oaf_internal_idempotency i WHERE i.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.runs r WHERE r.tenant_id = p_tenant;
END
$purge_tenant_rows$
"""

# The purge, replaced as its own owner (0003b, 0003d, 0003e, 0003l, 0003n).
PURGE_OWNERS: tuple[str, ...] = (
    "GRANT oaf_purge TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA {SCHEMA} TO oaf_purge",
    "SET ROLE oaf_purge",
    PURGE_TENANT_ROWS,
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA {SCHEMA} FROM oaf_purge",
    "REVOKE oaf_purge FROM oaf_owner",
)


def upgrade() -> None:
    for statement in (*TABLES, *WALLS, *GRANTS, *PURGE_OWNERS):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
