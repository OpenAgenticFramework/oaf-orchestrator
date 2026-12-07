# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A21, the lease reaper, on the run worker's login, one sweep at a time (oaf-orchestrator#54).

Until this revision A21 refused every ``session_user`` but ``oaf_maint``, whose password bootstrap
prints once and stores nowhere (ADR 0010 point 7a). No deployed process could therefore call it,
and nothing did: a run whose worker was killed stayed ``running`` with a lapsed lease for ever. The
architecture's background-work table already names the login for "run claim, lease renewal and
expired-run sweep": ``oaf_worker``, in ``oaf-orchestrator``. This revision makes A21 match it.

* A21 is **replaced in place**, as its owner, with ``session_user <> 'oaf_worker'`` in place of
  ``'oaf_maint'``, and ``EXECUTE`` is granted to ``oaf_worker``. The worker already claims runs of
  every tenant through A12, so reaping across tenants gives it no reach it lacked.
* **One sweep at a time.** The body takes ``pg_try_advisory_xact_lock(REAP_LOCK_CLASS, 21)``
  before it reads a row, and a caller that finds it held returns no rows at once: another worker is
  sweeping now and will reap whatever this one would have. The lock is transaction-scoped, so it
  lasts exactly as long as the sweep and a crashed holder cannot keep it. ``FOR UPDATE SKIP LOCKED``
  already kept two sweeps off one row; the lock keeps every worker but one off the sweep, so each
  lapsed lease is reaped, and logged, by one process.
* **The lease is read on the wall clock and checked again under the row lock.** 0002 compared it
  with ``now()``, the transaction's start, and relied on the scan's predicate alone. Now the scan
  compares with ``clock_timestamp()``, as A12 and A74 do, and each locked row is re-read before it
  is moved: Postgres re-evaluates a locked row's predicate only when the row changed, and a lease
  that is still live must never be reaped.
* The body is otherwise 0002's, save the comments above the checks.

**Rulings this revision states**, each repeated in the pull request:

1. **``oaf_maint`` keeps 0002's grant**, as it kept 0003c's on A85 (0003f ruling 1): it is the
   operator's login and inherits the owner of every definer here, so revoking its ``EXECUTE``
   would change nothing. The body now refuses it.
2. **The lock key's first half is "oaf9"** as a signed 32-bit integer (M9's), and its second is
   21 (A21). The two-integer form keeps it apart from every single-``bigint`` key, and the first
   half apart from oaf-api's scheduler keys (``"oafs"``).

A21 is replaced as its owner, under ``SET ROLE`` for the length of the change, which keeps owner and
grants (0003b, 0003f).
"""

from alembic import op

revision = "0003j_reaper_on_worker"
down_revision = "0003i_run_events_reader"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
DEFINER = SCHEMA + "_definer"
SIGNATURE = "oaf.claim_expired_runs()"

#: ``"oaf9"`` as a signed 32-bit integer: the first half of the reaper's advisory-lock key. Written
#: into the body as a literal, because a definition must be whole in one string;
#: ``test_migration_text`` ties the two together.
REAP_LOCK_CLASS = 1868654137

# A21, 0002's body with the login changed, the lock taken first and the lease read on the wall
# clock, again under the row lock. Kept whole in one string
# literal, with a letters-only dollar tag, so oaf-api's chain generator can read it.
CLAIM_EXPIRED_RUNS = """
CREATE OR REPLACE FUNCTION oaf.claim_expired_runs()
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
  -- The run worker's login only: it holds the claim and the lease, and the sweep of lapsed
  -- leases is the same loop's (architecture, background work).
  IF session_user <> 'oaf_worker' THEN
    RAISE EXCEPTION 'oaf.claim_expired_runs: only the run worker may reap a lease';
  END IF;
  -- One sweep at a time across every worker. A worker that finds another sweeping returns no
  -- rows: the holder reaps whatever this one would have. Held to the end of this transaction.
  IF NOT pg_try_advisory_xact_lock(1868654137, 21) THEN
    RETURN;
  END IF;

  FOR r IN
    SELECT q.tenant_id, q.id, q.fencing, q.attempt, q.max_attempts, q.box_id
      FROM m09_orchestrator.runs AS q
     WHERE q.status IN ('starting', 'running')
       AND q.lease_expires_at IS NOT NULL
       AND q.lease_expires_at <= clock_timestamp()
     ORDER BY q.lease_expires_at
       FOR UPDATE SKIP LOCKED
  LOOP
    -- Checked again once the row is locked, on the wall clock: the scan's predicate is re-read
    -- only for a row that changed, and a lease renewed in between must never be reaped.
    IF NOT EXISTS (
        SELECT 1 FROM m09_orchestrator.runs AS c
         WHERE c.tenant_id = r.tenant_id AND c.id = r.id AND c.fencing = r.fencing
           AND c.status IN ('starting', 'running')
           AND c.lease_expires_at IS NOT NULL
           AND c.lease_expires_at <= clock_timestamp()
    ) THEN
      CONTINUE;
    END IF;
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

OWNERS: tuple[str, ...] = (
    f"GRANT {DEFINER} TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA oaf TO {DEFINER}",
    f"SET ROLE {DEFINER}",
    CLAIM_EXPIRED_RUNS,
    f"GRANT EXECUTE ON FUNCTION {SIGNATURE} TO oaf_worker",
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA oaf FROM {DEFINER}",
    f"REVOKE {DEFINER} FROM oaf_owner",
)


def upgrade() -> None:
    for statement in OWNERS:
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
