# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The run credential follows the lease: A12 and A74 re-created (contract M9 *Run credentials*, I3).

Until this revision A12 minted the claim's run credential to the run's deadline plus 120 seconds,
because M01 declared no way to extend one (0002, point 2). M01's phase 2 landing (oaf-api#376,
``m01_identity/0025_run_credentials``) adds it, ``oaf.renew_run_credential(uuid, timestamptz)``,
executable by this schema's definer owner alone. So a run credential now lives exactly as long as
the claim that minted it is held:

* ``oaf.claim_run()`` (A12) mints the credential to the **lease's** expiry, the same value it
  writes to ``runs.lease_expires_at``. M01's A13 revokes the run's earlier credentials and broker
  tokens in the same call, so a superseded claim's box is refused for good.
* ``oaf.renew_run_lease(uuid, bigint)`` (A74) extends the credential **in the same transaction** as
  the lease, to exactly the new lease expiry. The bound is enforced here because M01 cannot see
  the lease: it only refuses an expiry that is in the past or more than 24 hours away, and it never
  shortens. A74 passes the value it writes to the lease and nothing else.

**What A74 now refuses**, each answered NULL, the "you no longer hold it" shape the heartbeat
already handles (the worker stops, writes nothing, and the reaper takes the run):

1. a generation that is not the run's, or a run that is not ``starting`` or ``running`` (as
   before);
2. **a lease that has already run out**, read on the wall clock. Before this revision a late
   heartbeat re-extended a lapsed lease the reaper had not reached yet. Now that the lease carries
   the credential with it, that would be a revival, which M01 refuses for the credential and this
   function refuses for the lease, so the two cannot disagree;
3. **a claim whose run credential is no longer live** (``oaf.renew_run_credential`` answered NULL):
   revoked by a later mint, or lapsed. The lease is then left as it is. A claim with no credential
   cannot do anything the run needs, and extending its lease would only keep the reaper away.

The run row is locked before the credential is renewed, and the generation, state and lease are
checked again once the lock is held, on the wall clock: a lease that ran out while the renewal
waited for the lock is not renewed. A12 reads the wall clock too, so a claim made late in a long
transaction gets a full lease.

**A claim made before this revision** keeps the credential 0002 minted (deadline plus 120 s).
``oaf.renew_run_credential`` never shortens, so its first renewal here leaves that expiry where it
is; the run ends as it would have, and the next claim of that run is lease-bound.

The bodies are ``CREATE OR REPLACE`` under ``SET ROLE`` to the definer owner, which keeps each
function's owner, grants, ``SET search_path`` and volatility as 0002 wrote them. The owner gets
``CREATE`` on ``oaf`` for the length of the change only (Postgres checks it even when
replacing), and the momentary membership is given back, as 0002 and M01's own replacements do.

The revision is ``0003b``, not ``0004``: oaf-api's guard names ``0004_orchestrator`` as this
module's phase 2 landing revision, at which every phase 2 M09 object becomes owed. This revision
lands none of them; A12 and A74 are phase 1 definers re-pinned at this revision with ``replaces``
0002 in oaf-api's manifest. (Alembic's version column holds 32 characters, which bounds the id.)
"""

from alembic import op

revision = "0003b_lease_bound_credentials"
down_revision = "0003_run_threads_and_idempotency"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
DEFINER = SCHEMA + "_definer"

# Contract M9 section 2 *Phase 2 values*, unchanged from 0002. Written into both bodies as a
# literal, because a definition must be whole in one string; ``test_migration_text`` ties them.
LEASE_SECONDS = 30

# A12. As 0002, except the credential's expiry: the lease's, ``v_expires``.
CLAIM_RUN = """
CREATE OR REPLACE FUNCTION oaf.claim_run()
RETURNS TABLE (
    run_id uuid,
    tenant_id uuid,
    fencing bigint,
    attempt integer,
    lease_expires_at timestamptz,
    run_token text,
    run_token_hash text
)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $claim_run$
DECLARE
  v_run uuid;
  v_tenant uuid;
  v_fencing bigint;
  v_attempt integer;
  v_started timestamptz;
  v_expires timestamptz;
  v_token text;
  v_seq bigint;
BEGIN
  -- The one grantee is the run worker's login. Checked as well as granted, because a definer that
  -- leases a run and mints a credential is not an operation to leave to a grant alone.
  IF session_user <> 'oaf_worker' THEN
    RAISE EXCEPTION 'oaf.claim_run: only the run worker may claim a run';
  END IF;

  -- Oldest queued first, and a row another worker is already claiming is skipped rather than
  -- waited for, so two workers never contend for one run (ADR 0013).
  SELECT r.id, r.tenant_id, r.fencing + 1, r.attempt + 1, COALESCE(r.started_at, now())
    INTO v_run, v_tenant, v_fencing, v_attempt, v_started
    FROM m09_orchestrator.runs AS r
   WHERE r.status = 'queued'
   ORDER BY r.queued_at, r.id
   LIMIT 1
     FOR UPDATE SKIP LOCKED;
  IF v_run IS NULL THEN
    RETURN;
  END IF;

  -- The wall clock, not the transaction's start: a claim made late in a long transaction still
  -- gets a full lease, and its credential is never handed an expiry already in the past.
  v_expires := clock_timestamp() + (30 * interval '1 second');

  UPDATE m09_orchestrator.runs AS r
     SET status = 'starting',
         attempt = v_attempt,
         fencing = v_fencing,
         lease_owner = COALESCE(
             NULLIF(current_setting('application_name', true), ''),
             'pid:' || pg_backend_pid()::text),
         lease_expires_at = v_expires,
         started_at = v_started
   WHERE r.tenant_id = v_tenant AND r.id = v_run;

  -- The claim's event, in the claim's transaction (ADR 0013 gate (a)); see 0002.
  SELECT s.seq + 1 INTO v_seq
    FROM m09_orchestrator.run_seq AS s
   WHERE s.tenant_id = v_tenant AND s.run_id = v_run
     FOR UPDATE;
  IF v_seq IS NULL THEN
    RAISE EXCEPTION 'oaf.claim_run: run % has no event counter', v_run;
  END IF;
  UPDATE m09_orchestrator.run_seq AS s
     SET seq = v_seq
   WHERE s.tenant_id = v_tenant AND s.run_id = v_run;
  INSERT INTO m09_orchestrator.run_events
       (tenant_id, run_id, seq, epoch, id, type, time, actor_kind, actor_id, payload)
  SELECT v_tenant, v_run, v_seq, e.epoch, gen_random_uuid(), 'run.run.starting', now(),
         'system', 'oaf.claim_run',
         jsonb_build_object('attempt', v_attempt, 'fencing', v_fencing)
    FROM m09_orchestrator.event_epoch AS e;

  -- The lease and the credential commit together or not at all (R7), and expire together: the
  -- credential is minted to the lease's expiry and A74 carries it forward with every renewal.
  -- A13 revokes whatever an earlier claim of this run left live before it mints.
  v_token := oaf.mint_run_credential(v_run, v_expires);

  RETURN QUERY
  SELECT v_run, v_tenant, v_fencing, v_attempt, v_expires, v_token,
         encode(sha256(convert_to(v_token, 'UTF8')), 'hex');
END
$claim_run$
"""

# A74. The heartbeat: the lease and the claim's credential, extended together to one expiry.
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
  -- lapsed lease is not revived: a late heartbeat learns it no longer holds the run.
  SELECT r.tenant_id, r.fencing, r.status, r.lease_expires_at
    INTO v_tenant, v_fencing, v_status, v_lease
    FROM m09_orchestrator.runs AS r
   WHERE r.id = p_run
     AND r.fencing = p_fencing
     AND r.status IN ('starting', 'running')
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
     OR v_status NOT IN ('starting', 'running')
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

DEFINERS = (CLAIM_RUN, RENEW_RUN_LEASE)

# Replaced as their owner, which ``CREATE OR REPLACE`` requires; owner and grants are kept.
STATEMENTS: tuple[str, ...] = (
    f"GRANT {DEFINER} TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA oaf TO {DEFINER}",
    f"SET ROLE {DEFINER}",
    *DEFINERS,
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA oaf FROM {DEFINER}",
    f"REVOKE {DEFINER} FROM oaf_owner",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
