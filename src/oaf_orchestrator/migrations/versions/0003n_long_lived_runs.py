# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Long-lived runs: the input queue, and a waiting run that keeps its claim (oaf-orchestrator#7).

Contract M9 section 1 ``run_inputs`` and section 2 *Run credentials, claims, waiting and run end*,
design 6.6 (long-lived runs):

* ``run_inputs`` -- a long-lived run's input queue: one row per input, numbered from 1 per run in
  the order ``sendRunInput`` committed it, the payload (``NULL`` once handled when the run is
  summary-only), when it was received, when the engine accepted it (``run.input.accepted``) and
  when it answered it (the ``run.output.produced`` after that).
  ENABLE + FORCE row-level security with the run tables' wall, **less a ``file_link``** from the
  start, as 0003g said the tables still to land owed. The listener's login inserts, reads and marks
  a row handled; the worker's login reads, to tell an idle run from one with input still owed.
* ``oaf.renew_run_lease`` (A74) and ``oaf.claim_is_current`` (A20), replaced in place, now hold a
  claim on a ``waiting`` run as well as a ``starting`` or ``running`` one. Section 2: "a run whose
  engine cannot resume keeps its box and its claim while it waits". Nothing else changes: the lease
  is still required to be live on the wall clock (A20 now reads ``clock_timestamp()``, as A74
  does, rather than ``now()``), so a waiting run that gave its claim up (its
  lease is ``NULL``) is still answered "not held" -- a paused run, a parked run, a run whose
  worker died while it held the wait. **The lease reaper (A21) is not changed**: it still reaps
  only ``starting`` and ``running``, so a waiting run is never failed ``box_lost`` by it. A held
  wait whose worker died is A15's, as any waiting run whose lease lapsed is: step 2 applies a
  resume recorded under the lease (a new claim, a fresh box), step 3 its run-time limit. Its box
  is removed by M10's sweeper, because A20 no longer calls the lapsed claim current.
* ``m09_orchestrator.purge_tenant_rows(uuid)``, replaced in place to empty ``run_inputs``.

**Rulings this revision states**, each repeated in the pull request:

1. **The revision is ``0003n``, not ``0004``**, for the reason 0003c gives: ``0004_orchestrator``
   is this module's phase 2 landing in oaf-api's guard. The paired oaf-api change pins
   ``run_inputs`` at this revision instead of leaving it a ``phase2`` placeholder, and re-pins A74,
   A20 and the purge here.
2. **A paused run is a ``waiting`` run with ``status_reason = 'paused'``**, no lease and no box: no
   column is added for it, and no ``waits`` row. The snapshot it resumes from is the
   ``snapshot_file_id`` of its latest ``run.run.paused`` event, which the run's own box may read.
"""

from alembic import op

revision = "0003n_long_lived_runs"
down_revision = "0003m_run_caps_at_claim"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
DEFINER = SCHEMA + "_definer"
NO_FILE_LINK = "(SELECT oaf.current_credential_kind()) IS DISTINCT FROM 'file_link'"
INPUTS_WALL = f"tenant_id = (SELECT oaf.current_tenant()) AND {NO_FILE_LINK}"

# 0003l's list plus this revision's table. The purge empties each; the purge owner holds
# SELECT, DELETE on these and nothing else here.
PURGED_TABLES = (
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
    CREATE TABLE {SCHEMA}.run_inputs (
        tenant_id uuid NOT NULL,
        run_id uuid NOT NULL,
        -- 1, 2, 3 ... per run, in commit order (the run's row lock orders sendRunInput).
        seq bigint NOT NULL CHECK (seq >= 1),
        payload jsonb,
        received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        -- When the engine reported run.input.accepted for this input (it started work on it).
        handled_at timestamptz,
        -- When the engine answered it: the run.output.produced after its acceptance. Only a
        -- finished input counts toward the run being idle.
        finished_at timestamptz,
        CHECK (finished_at IS NULL OR handled_at IS NOT NULL),
        PRIMARY KEY (tenant_id, run_id, seq)
    )
    """,
)

WALLS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.run_inputs ENABLE ROW LEVEL SECURITY",
    f"ALTER TABLE {SCHEMA}.run_inputs FORCE ROW LEVEL SECURITY",
    f"CREATE POLICY tenant_wall ON {SCHEMA}.run_inputs "
    f"USING ({INPUTS_WALL}) WITH CHECK ({INPUTS_WALL})",
)

GRANTS: tuple[str, ...] = (
    f"REVOKE ALL ON {SCHEMA}.run_inputs FROM PUBLIC",
    # The listener queues input (sendRunInput), lists it for the run's box (listRunInputs) and
    # marks it handled when the box reports run.input.accepted. No DELETE: only the purge removes.
    f"GRANT SELECT, INSERT, UPDATE ON {SCHEMA}.run_inputs TO oaf_app",
    # The worker reads whether input is still owed before it pauses an idle run.
    f"GRANT SELECT ON {SCHEMA}.run_inputs TO oaf_worker",
    f"GRANT SELECT, DELETE ON {SCHEMA}.run_inputs TO oaf_purge",
)

# A74, 0003b's body with ``waiting`` admitted beside ``starting`` and ``running``, in the scan and
# again under the row lock. Kept whole in one string literal, with a letters-only dollar tag, so
# oaf-api's chain generator can read it.
RENEW_RUN_LEASE = """
CREATE OR REPLACE FUNCTION oaf.renew_run_lease(p_run uuid, p_fencing bigint)
RETURNS timestamptz
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $renew_run_lease$
DECLARE
  v_tenant uuid;
  v_fencing bigint;
  v_status text;
  v_lease timestamptz;
  v_expires timestamptz;
  v_renewed timestamptz;
BEGIN
  IF session_user <> 'oaf_worker' THEN
    RAISE EXCEPTION 'oaf.renew_run_lease: only the run worker may hold a lease';
  END IF;
  -- The claim, locked, at this generation, with its lease still running on the wall clock. A
  -- lapsed lease is not revived: a late heartbeat learns it no longer holds the run. A waiting run
  -- is held only while its claim kept the lease (an engine that cannot resume keeps its box while
  -- it waits); one that gave the claim up has no lease, and is answered NULL here.
  SELECT r.tenant_id, r.fencing, r.status, r.lease_expires_at
    INTO v_tenant, v_fencing, v_status, v_lease
    FROM m09_orchestrator.runs AS r
   WHERE r.id = p_run
     AND r.fencing = p_fencing
     AND r.status IN ('starting', 'running', 'waiting')
     AND r.lease_expires_at > clock_timestamp()
     FOR UPDATE;
  -- NULL, not an exception: a worker whose claim was taken over asks this every 10 seconds, and
  -- the answer it needs is "you no longer hold it", not a failed transaction.
  IF v_tenant IS NULL THEN
    RETURN NULL;
  END IF;
  -- Checked again once the lock is held. Postgres re-evaluates the WHERE after a lock wait only
  -- when the row was updated, so a holder that locked it without changing it would otherwise let
  -- a lease that ran out during the wait be renewed.
  IF v_fencing IS DISTINCT FROM p_fencing
     OR v_status NOT IN ('starting', 'running', 'waiting')
     OR v_lease IS NULL
     OR v_lease <= clock_timestamp() THEN
    RETURN NULL;
  END IF;

  v_expires := clock_timestamp() + (30 * interval '1 second');
  -- The credential follows the lease, to exactly the lease's new expiry and never past it: M01
  -- cannot see the lease, so this is where that bound is kept. NULL means the claim's credential
  -- is no longer live (revoked by a later mint, or lapsed), and then the lease is not extended.
  v_renewed := oaf.renew_run_credential(p_run, v_expires);
  IF v_renewed IS NULL THEN
    RETURN NULL;
  END IF;

  UPDATE m09_orchestrator.runs AS r
     SET lease_expires_at = v_expires
   WHERE r.tenant_id = v_tenant AND r.id = p_run;
  RETURN v_expires;
END
$renew_run_lease$
"""

# A20, 0002's body with ``waiting`` admitted: a held wait's box is current while its lease is. The
# lease is read on the wall clock, as A74 and A21 read it: ``now()`` is the caller's transaction
# start, and a long transaction would call a claim current after its lease ran out.
CLAIM_IS_CURRENT = """
CREATE OR REPLACE FUNCTION oaf.claim_is_current(p_run uuid, p_fencing bigint)
RETURNS boolean
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $claim_is_current$
BEGIN
  RETURN EXISTS (
    SELECT 1
      FROM m09_orchestrator.runs AS r
     WHERE r.id = p_run
       AND r.fencing = p_fencing
       AND r.status IN ('starting', 'running', 'waiting')
       AND r.lease_expires_at > clock_timestamp()
  );
END
$claim_is_current$
"""

# The grace-end purge, replaced in place: 0003l's body with this revision's table first.
PURGE_TENANT_ROWS = """
CREATE OR REPLACE FUNCTION m09_orchestrator.purge_tenant_rows(p_tenant uuid)
RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $purge_tenant_rows$
BEGIN
  IF p_tenant IS NULL OR NOT COALESCE(oaf.tenant_purge_claimed(p_tenant), false) THEN
    RAISE EXCEPTION 'purge_tenant_rows: the purge is not claimed' USING ERRCODE = '42501';
  END IF;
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

DEFINERS = (RENEW_RUN_LEASE, CLAIM_IS_CURRENT)

# A74 and A20 replaced as their owner, which ``CREATE OR REPLACE`` requires; owner and grants are
# kept (0003b, 0003j).
DEFINER_OWNERS: tuple[str, ...] = (
    f"GRANT {DEFINER} TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA oaf TO {DEFINER}",
    f"SET ROLE {DEFINER}",
    RENEW_RUN_LEASE,
    CLAIM_IS_CURRENT,
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA oaf FROM {DEFINER}",
    f"REVOKE {DEFINER} FROM oaf_owner",
)

# The purge, replaced as its own owner (0003b, 0003d, 0003e, 0003l).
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
    for statement in (*TABLES, *WALLS, *GRANTS, *DEFINER_OWNERS, *PURGE_OWNERS):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
