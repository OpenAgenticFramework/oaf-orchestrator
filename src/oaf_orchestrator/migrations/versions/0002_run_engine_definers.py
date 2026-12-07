# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M9's claim, lease and reaper definers: A12, A74, A20 and A21 (ADR 0013, ruling R7).

Four functions, all ``SECURITY DEFINER`` owned by this schema's definer owner, whose grants reach
``runs``, ``run_seq``, ``run_events`` and ``event_epoch`` and nothing else (0001):

* ``oaf.claim_run()`` (A12) -- the oldest queued run first, ``FOR UPDATE SKIP LOCKED``, leased for
  30 seconds at a fresh fencing generation, with the claim's run credential minted **in the same
  transaction** (R7) and the ``run.run.starting`` event written in it too (rule 1: persist before
  notify, and seq order is commit order).
* ``oaf.renew_run_lease(uuid, bigint)`` (A74) -- the heartbeat, every 10 seconds. It answers the
  new expiry, and NULL for a generation that is no longer the run's: a worker whose claim was
  taken over learns it from its own heartbeat.
* ``oaf.claim_is_current(uuid, bigint)`` (A20) -- whether a claim is still the run's, for M10's box
  sweeper. Answers a boolean and no tenant data, so it takes no credential.
* ``oaf.claim_expired_runs()`` (A21) -- the lease reaper. A run with attempts left goes back in the
  queue; one without is **failed with ``box_lost``** (contract M9 section 2; with ``max_attempts``
  1, which is the slice's default, that is every lost box). It writes the run's terminal event in
  the same transaction and hands the caller what it needs to finish the run-end order outside the
  database -- ``stop_box`` and then the revocations, in that order (rule 3).

**Three things this file states that another repository must agree to**, each named here so a
reader does not have to infer it from the SQL:

1. ``oaf.mint_run_credential(uuid, timestamptz)`` is M01's (A13), pinned by ``oaf-api`` as
   executable by this schema's definer owner. It is read here as *returning the credential value*,
   which is the only shape that works: the worker has to hand that value to ``start_box`` as the
   box's ``run_token``, and nothing else in the transaction can produce it. If M01 declares a
   different return, this one call changes.

   **And the claim answers with the value *and* its hash**, because the two are needed in
   different places: the value goes to the box, which presents it as a bearer, and the hash is
   what a transaction is scoped by (``app.credential_hash``). The hash is ``sha256`` in hex, which
   is what ``oaf.credentials.hash`` holds. Derived here, in the transaction that made the
   credential, rather than in the worker: the value then crosses into application code once, on
   its way to ``BoxSpec.run_token``. If M01 hashes a credential some other way, the first scoped
   transaction of every run fails with ``auth.unauthenticated`` -- loudly, and at the claim.
2. The credential is minted with the **run's own time horizon**, not the lease's. A lease is 30
   seconds and renewed every 10; a credential that expired with it would need an extend operation
   that M01 does not declare. One claim, one credential, revoked at run end (rule 2).

   **The horizon is the run's deadline plus ``RUN_END_GRACE_SECONDS`` (120).** The worker ends a
   run that hit ``max_run_time`` *at or after* its deadline, and the run-end order -- the terminal
   update, ``stop_box``, ``revoke_broker_tokens``, ``revoke_run_credential`` -- is made with this
   credential (M01 ``revoke_run_credential``: "called with the run's own credential"). A credential
   that expired at the deadline would make every timeout fail to end its run. 120 seconds covers a
   lease (30) plus the end order with room to spare; the credential is revoked at run end either
   way, so the grace is never a window a finished run leaves open. The deadline is counted from
   the run's first ``started_at``, as the worker counts it, so a second attempt is not handed a
   longer-lived credential than its deadline needs.
3. ``oaf.claim_is_current`` is granted to the listener login as well as the worker's, because ADR
   0020 serves it from the internal listener (M10 calls it there), and the guard's manifest pins
   it to the worker alone. That pin needs the listener added.

**Every column reference in a body is qualified.** ``RETURNS TABLE (run_id uuid, tenant_id uuid,
…)`` declares OUT parameters with those names, and inside the body a plpgsql variable shadows a
column of the same name: an unqualified ``tenant_id`` is ambiguous and the statement is refused at
**call** time, not at ``CREATE FUNCTION``. Measured here on an ``ON CONFLICT (tenant_id, run_id)``,
whose column list cannot be qualified at all -- which is why the counter row is read with a
qualified ``SELECT … FOR UPDATE`` and created with the run instead.

This file names only ``m09_orchestrator`` and ``oaf``; the definer owner's name is built from the
schema name, because the database-access lint would read the literal as a schema reference.
"""

from alembic import op

revision = "0002_run_engine_definers"
down_revision = "0001_runs_and_events"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
DEFINER = SCHEMA + "_definer"

# Contract M9 section 2 *Phase 2 values*: the lease, and the heartbeat that holds it.
LEASE_SECONDS = 30

# How long the run credential outlives the run's deadline, so a timed-out run can still be ended
# with it: point 2 of the module docstring. Written into ``CLAIM_RUN``'s body as a literal, because
# a definition must be whole in one string; ``test_migration_text`` ties the two together.
RUN_END_GRACE_SECONDS = 120

SIGNATURES = (
    "oaf.claim_run()",
    "oaf.renew_run_lease(uuid, bigint)",
    "oaf.claim_is_current(uuid, bigint)",
    "oaf.claim_expired_runs()",
)

# A12. The claim. Each definition is kept whole in one string literal and the dollar-quote tag
# holds letters and underscores only, so oaf-api's chain generator can read it (see the package
# docstring).
CLAIM_RUN = """
CREATE FUNCTION oaf.claim_run()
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
  v_limit integer;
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
  SELECT r.id, r.tenant_id, r.fencing + 1, r.attempt + 1, r.max_run_time_s,
         COALESCE(r.started_at, now())
    INTO v_run, v_tenant, v_fencing, v_attempt, v_limit, v_started
    FROM m09_orchestrator.runs AS r
   WHERE r.status = 'queued'
   ORDER BY r.queued_at, r.id
   LIMIT 1
     FOR UPDATE SKIP LOCKED;
  IF v_run IS NULL THEN
    RETURN;
  END IF;

  v_expires := now() + (30 * interval '1 second');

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

  -- The claim's event, in the claim's transaction: a claim that rolls back leaves no trace of
  -- itself in the stream (ADR 0013 gate (a)). The counter row is created with the run, in the
  -- transaction that created it, so a missing one is a broken invariant and not a case to paper
  -- over with an upsert.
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

  -- The lease and the credential commit together or not at all (R7). The horizon is the run's
  -- deadline plus 120 seconds of grace for the run-end order, not the lease's: point 2 of this
  -- migration's docstring. Never in the past, so a requeued run past its deadline still gets a
  -- credential that lives long enough to be ended with.
  v_token := oaf.mint_run_credential(
      v_run,
      GREATEST(v_started + (v_limit * interval '1 second'), now()) + (120 * interval '1 second'));

  RETURN QUERY
  SELECT v_run, v_tenant, v_fencing, v_attempt, v_expires, v_token,
         encode(sha256(convert_to(v_token, 'UTF8')), 'hex');
END
$claim_run$
"""

# A74. The heartbeat.
RENEW_RUN_LEASE = """
CREATE FUNCTION oaf.renew_run_lease(p_run uuid, p_fencing bigint)
RETURNS timestamptz
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $renew_run_lease$
DECLARE
  v_expires timestamptz;
BEGIN
  IF session_user <> 'oaf_worker' THEN
    RAISE EXCEPTION 'oaf.renew_run_lease: only the run worker may hold a lease';
  END IF;
  UPDATE m09_orchestrator.runs AS r
     SET lease_expires_at = now() + (30 * interval '1 second')
   WHERE r.id = p_run
     AND r.fencing = p_fencing
     AND r.status IN ('starting', 'running')
  RETURNING r.lease_expires_at INTO v_expires;
  -- NULL, not an exception: a worker whose claim was taken over asks this every 10 seconds, and
  -- the answer it needs is "you no longer hold it", not a failed transaction.
  RETURN v_expires;
END
$renew_run_lease$
"""

# A20. The box sweeper's question. No credential, no tenant data: one boolean about one run.
# plpgsql, not sql: oaf-api's guard requires it of every definer.
CLAIM_IS_CURRENT = """
CREATE FUNCTION oaf.claim_is_current(p_run uuid, p_fencing bigint)
RETURNS boolean
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $claim_is_current$
BEGIN
  RETURN EXISTS (
    SELECT 1
      FROM m09_orchestrator.runs AS r
     WHERE r.id = p_run
       AND r.fencing = p_fencing
       AND r.status IN ('starting', 'running')
       AND r.lease_expires_at > now()
  );
END
$claim_is_current$
"""

# A21. The lease reaper.
CLAIM_EXPIRED_RUNS = """
CREATE FUNCTION oaf.claim_expired_runs()
RETURNS TABLE (
    run_id uuid,
    tenant_id uuid,
    fencing bigint,
    box_id text,
    outcome text
)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $claim_expired_runs$
DECLARE
  r record;
  v_seq bigint;
  v_outcome text;
BEGIN
  IF session_user <> 'oaf_maint' THEN
    RAISE EXCEPTION 'oaf.claim_expired_runs: only installation maintenance may reap a lease';
  END IF;

  FOR r IN
    SELECT q.tenant_id, q.id, q.fencing, q.attempt, q.max_attempts, q.box_id
      FROM m09_orchestrator.runs AS q
     WHERE q.status IN ('starting', 'running')
       AND q.lease_expires_at IS NOT NULL
       AND q.lease_expires_at <= now()
     ORDER BY q.lease_expires_at
       FOR UPDATE SKIP LOCKED
  LOOP
    IF r.attempt < r.max_attempts THEN
      -- Attempts left: back in the queue, to be claimed afresh. The generation is **left where
      -- it is**: a claim only ever raises it, so the next claim is strictly above the one whose
      -- box was lost and that box stays refused. Resetting it to 0 here would make the next claim
      -- generation 1 again, which the lost box would match.
      v_outcome := 'requeued';
      UPDATE m09_orchestrator.runs AS u
         SET status = 'queued', lease_owner = NULL, lease_expires_at = NULL, box_id = NULL
       WHERE u.tenant_id = r.tenant_id AND u.id = r.id;
    ELSE
      v_outcome := 'failed';
      UPDATE m09_orchestrator.runs AS u
         SET status = 'failed', status_reason = 'box_lost', lease_owner = NULL,
             lease_expires_at = NULL, box_id = NULL, ended_at = now()
       WHERE u.tenant_id = r.tenant_id AND u.id = r.id;
    END IF;

    SELECT s.seq INTO v_seq
      FROM m09_orchestrator.run_seq AS s
     WHERE s.tenant_id = r.tenant_id AND s.run_id = r.id
       FOR UPDATE;
    IF v_seq IS NULL THEN
      RAISE EXCEPTION 'oaf.claim_expired_runs: run % has no event counter', r.id;
    END IF;
    -- The box was lost whichever way the run went; a failed run also carries its terminal event,
    -- and both are written in the transaction that moved the row.
    INSERT INTO m09_orchestrator.run_events
         (tenant_id, run_id, seq, epoch, id, type, time, actor_kind, actor_id, payload)
    SELECT r.tenant_id, r.id, v_seq + n.i, e.epoch, gen_random_uuid(), n.type, now(),
           'system', 'oaf.claim_expired_runs',
           jsonb_build_object('reason', 'box_lost', 'attempt', r.attempt, 'fencing', r.fencing)
      FROM m09_orchestrator.event_epoch AS e
      CROSS JOIN (
          SELECT 1 AS i, 'run.box.lost' AS type
          UNION ALL
          SELECT 2 AS i, 'run.run.failed' AS type WHERE v_outcome = 'failed'
      ) AS n;
    UPDATE m09_orchestrator.run_seq AS s
       SET seq = v_seq + (CASE WHEN v_outcome = 'failed' THEN 2 ELSE 1 END)
     WHERE s.tenant_id = r.tenant_id AND s.run_id = r.id;

    RETURN QUERY SELECT r.id, r.tenant_id, r.fencing, r.box_id, v_outcome;
  END LOOP;
END
$claim_expired_runs$
"""

DEFINERS = (CLAIM_RUN, RENEW_RUN_LEASE, CLAIM_IS_CURRENT, CLAIM_EXPIRED_RUNS)

GRANTS: tuple[str, ...] = (
    *(f"REVOKE EXECUTE ON FUNCTION {sig} FROM PUBLIC" for sig in SIGNATURES),
    # The other half of oaf-api's pinned ``EXECUTE`` on A13: a role granted a function in a schema
    # it cannot use holds a privilege it can never exercise, and A12's body resolves
    # ``oaf.mint_run_credential`` as its owner. The architecture puts M9's definers in this schema,
    # so the owner is already a resident of it; this is not M9 reaching outside itself. The guard
    # reports it as unpinned until oaf-api pins it beside that EXECUTE.
    f"GRANT USAGE ON SCHEMA oaf TO {DEFINER}",
    "GRANT EXECUTE ON FUNCTION oaf.claim_run() TO oaf_worker",
    "GRANT EXECUTE ON FUNCTION oaf.renew_run_lease(uuid, bigint) TO oaf_worker",
    # Point 3 of the module docstring: the internal listener serves M10's question, so its login
    # needs this one as well as the worker's.
    "GRANT EXECUTE ON FUNCTION oaf.claim_is_current(uuid, bigint) TO oaf_app, oaf_worker",
    "GRANT EXECUTE ON FUNCTION oaf.claim_expired_runs() TO oaf_maint",
)

# A migration can hand an object only to a role it can SET ROLE to, and a role can own a function
# in a schema only while it may create there. Both are taken for the length of the change and
# given back, as M1's own definer migrations do.
OWNERS: tuple[str, ...] = (
    f"GRANT {DEFINER} TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA oaf TO {DEFINER}",
    *(f"ALTER FUNCTION {sig} OWNER TO {DEFINER}" for sig in SIGNATURES),
    f"REVOKE CREATE ON SCHEMA oaf FROM {DEFINER}",
    f"REVOKE {DEFINER} FROM oaf_owner",
)


def upgrade() -> None:
    for statement in (*DEFINERS, *GRANTS, *OWNERS):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
