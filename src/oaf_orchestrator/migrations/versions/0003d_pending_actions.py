# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Pending actions: the table, the deadline wake-up A15, and the purge that empties it (P2-4).

Contract M9 section 1 ``pending_actions`` and section 2 *Pending actions*:

* ``pending_actions`` -- one row per question a person must answer: its kind, the run it holds
  (nullable), its **creator** (``created_by_kind``: ``run``, or the ``session`` / ``api_key`` /
  ``delegation`` that made it, with ``created_by_subject`` the person or key), its deadline and
  deadline outcome, its status and its answer. ENABLE + FORCE row-level security with the one plain
  tenant wall, as 0001's tables: every credential kind the operations admit reaches only its own
  tenant's rows, and the ``job`` credential the contract lists for this table is admitted by the
  same wall. The per-caller narrowing (a run credential reaches only its own run's actions) is the
  service's.
* ``oaf.enqueue_due_waits()`` (A15) -- the deadline wake-up. It applies every passed deadline
  exactly once, after any downtime, as the worker's login with no tenant credential (it reads
  across tenants, which is why its owner is this schema's definer owner). See *Rulings* below for
  why it applies the outcome itself rather than enqueuing a job.
* ``m09_orchestrator.purge_tenant_rows(uuid)`` -- replaced in place to empty ``pending_actions``
  too. The purge must leave no row of the tenant in any tenant table here, and this revision adds
  one.

Four statements of the rules live in the schema rather than in code, so no code path can break
them: a run-created action never has ``approve`` as its deadline outcome (**a timeout is never a
yes**, R25); an ``expired`` action was answered by its deadline and by nothing else; an answered
action has an answer time and an open one has none; and **a run waits for one open action at a
time** (``pending_actions_one_open_per_run``).

**Rulings this revision states**, each repeated in the pull request:

1. **The revision is ``0003d``, not ``0004``.** oaf-api's guard names ``0004_orchestrator`` as this
   module's phase 2 landing, where every ``m09_orchestrator/phase2`` pin becomes owed: ``steps``,
   ``run_inputs``, ``waits``, the ledger, run settings, the outbox and their definers. This
   revision writes ``pending_actions``, A15 and the replaced purge and none of the rest, so the
   paired oaf-api change pins exactly these three at phase 1, at this revision, as 0003c's were.
2. **A15 applies a deadline's outcome in its own transaction** instead of enqueuing an
   ``oaf.jobs`` row for a ``job`` credential to apply. The job path needs M1's ``enqueue_job``
   granted to this schema's definer owner and a job runner this repository does not have; the
   rules the job would keep are kept here instead -- exactly once (the row is taken ``FOR UPDATE``
   and must still be ``open``), after any downtime (it reads ``deadline <= now()``, not a timer),
   never for a tenant that is not ``active`` (a suspended tenant's waiting runs cannot resume,
   0003c ruling 3, read from M1's authority copy ``oaf.tenant_links``, which M2's 0022 already
   grants this owner).
3. **A15 is keyed on ``pending_actions``, not ``waits``.** ``waits`` (timers, children, events,
   inputs) lands with 0004; until then a pending action is the only thing a run waits for, and
   the open action row *is* the wait. 0004 replaces A15 to read ``waits`` as well.
4. **A deadline applies its outcome to the status**, as the kernel's fake does: ``reject`` leaves
   ``rejected`` and ``approve`` ``approved`` (reachable only for a person-created action), each
   resuming the waiting run; ``fail_run`` leaves ``expired`` and ends the run ``failed`` with
   reason ``pending_action_timeout``; no outcome leaves ``expired`` and resumes the run. In every
   case ``answered_by_kind`` is ``deadline``.
5. **No second claim while the waiting claim holds the run.** A deadline (like an answer) whose
   run is still held by the claim that waited -- its box possibly still running -- is recorded as
   ``status_reason`` ``resume_requested`` (or ``timeout_requested`` for ``fail_run``) and applied
   by that lease holder after it has stopped the box; if that worker died, A15 applies it once the
   lease has run out (step 2).
6. **A waiting run's time limit is enforced here** (step 3): a waiting run with no claim whose
   first claim is ``max_run_time_s`` behind it is ``timed_out`` (limit ``max_run_time``), and its
   open action is cancelled with it. A wait never stops the clock.
7. **A resumed run goes back to ``queued``** with ``status_reason`` ``resumed``, lease and box
   cleared, and its first claim keeps its ``started_at``: a run's time counts from its first claim,
   so a wait never hands it a fresh limit. A12 claims it like any queued run, at a new generation,
   in a fresh box (A13 revokes the earlier claim's credential and broker tokens).

The lock order is **run row, then action row**, here and in the service's answer, so an answer and
a deadline of the same action cannot deadlock; both take the rows ``SKIP LOCKED`` here, so a
deadline that meets an answer in flight is left to the next pass, which then finds it answered.

The definers are created by the migrating owner and handed over, as 0003c's are; the purge is
replaced under ``SET ROLE`` to its owner, as 0003b replaced A12 and A74, which keeps its owner and
grants. Every column reference in a body is qualified. This file names only ``m09_orchestrator``
and ``oaf``; the definer owner's name is built from the schema name.
"""

from alembic import op

revision = "0003d_pending_actions"
down_revision = "0003c_lifecycle_purge_queue"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
DEFINER = SCHEMA + "_definer"
TENANT_WALL = "tenant_id = (SELECT oaf.current_tenant())"

# 0003c's list plus this revision's table. The purge empties each, pending actions first; the purge
# owner holds SELECT, DELETE on these and nothing else here.
PURGED_TABLES = (
    "pending_actions",
    "run_events",
    "run_seq",
    "run_idempotency",
    "run_threads",
    "oaf_internal_idempotency",
    "runs",
)

#: How many deadlines one call of A15 applies. The worker calls it every loop; a backlog after
#: downtime drains a batch per call rather than in one transaction that holds every row.
DEADLINE_BATCH = 100

TABLE = f"""
CREATE TABLE {SCHEMA}.pending_actions (
    tenant_id uuid NOT NULL,
    id uuid NOT NULL,
    kind text NOT NULL CHECK (kind IN (
        'tool_approval', 'workflow_approval', 'form', 'assistant_change', 'unknown_outcome')),
    -- The run it holds, or NULL (contract M9 section 1: nullable for assistant_change; a person's
    -- form with no run is answered and holds nothing).
    run_id uuid,
    step_id text,
    -- The creator. A run creator names its run and no subject; a person creator names the
    -- credential's subject (the user or the key) and no run.
    created_by_kind text NOT NULL CHECK (created_by_kind IN (
        'run', 'session', 'api_key', 'delegation')),
    created_by_subject text,
    created_by_run uuid,
    CHECK ((created_by_kind = 'run')
           = (created_by_run IS NOT NULL AND created_by_subject IS NULL)),
    CHECK (created_by_kind = 'run' OR created_by_subject IS NOT NULL),
    ledger_key text,
    confirms jsonb,
    content_hash text,
    used_at timestamptz,
    change_diff text,
    subject text NOT NULL,
    description text NOT NULL,
    form_schema jsonb,
    deadline timestamptz,
    deadline_outcome text CHECK (deadline_outcome IN ('reject', 'approve', 'fail_run')),
    -- An outcome needs a deadline to apply at.
    CHECK (deadline_outcome IS NULL OR deadline IS NOT NULL),
    -- A timeout is never a yes (R25): a run-created action never has approve as its outcome.
    CHECK (NOT (created_by_kind = 'run' AND deadline_outcome = 'approve')),
    status text NOT NULL DEFAULT 'open' CHECK (status IN (
        'open', 'approved', 'rejected', 'expired', 'cancelled')),
    answered_by_kind text CHECK (answered_by_kind IN (
        'session', 'api_key', 'delegation', 'approval_link', 'deadline')),
    answered_by_actor_kind text,
    answered_by_actor_id text,
    comment text,
    form_values jsonb,
    answered_at timestamptz,
    -- Open means unanswered; every other status has its answer time.
    CHECK ((status = 'open') = (answered_at IS NULL)),
    -- Only a deadline expires an action, and a deadline never cancels one.
    CHECK (status <> 'expired' OR answered_by_kind = 'deadline'),
    CHECK (status <> 'cancelled' OR answered_by_kind IS NULL),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, id)
)
"""

INDEXES: tuple[str, ...] = (
    # A run waits for one open action at a time: a second wait would leave the first unanswerable.
    f"""CREATE UNIQUE INDEX pending_actions_one_open_per_run
        ON {SCHEMA}.pending_actions (tenant_id, run_id)
        WHERE status = 'open' AND run_id IS NOT NULL""",
    # listPendingActions: one tenant newest-first.
    f"""CREATE INDEX pending_actions_newest
        ON {SCHEMA}.pending_actions (tenant_id, created_at DESC, id DESC)""",
    # A15's read: open actions by deadline, across tenants.
    f"""CREATE INDEX pending_actions_due ON {SCHEMA}.pending_actions (deadline)
        WHERE status = 'open' AND deadline IS NOT NULL""",
)

WALL: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.pending_actions ENABLE ROW LEVEL SECURITY",
    f"ALTER TABLE {SCHEMA}.pending_actions FORCE ROW LEVEL SECURITY",
    f"CREATE POLICY tenant_wall ON {SCHEMA}.pending_actions "
    f"USING ({TENANT_WALL}) WITH CHECK ({TENANT_WALL})",
)

# A15. Kept whole in one string literal, with a letters-only dollar tag, so oaf-api's chain
# generator can read it.
ENQUEUE_DUE_WAITS = """
CREATE FUNCTION oaf.enqueue_due_waits()
RETURNS integer
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $enqueue_due_waits$
DECLARE
  v_applied integer := 0;
  v_run_status text;
  v_unclaimed boolean;
  v_outcome text;
  v_kind text;
  v_status text;
  v_seq bigint;
  v_types text[];
  v_payloads jsonb[];
  v_run_text text;
  v_by jsonb := jsonb_build_object('kind', 'system', 'id', 'oaf.enqueue_due_waits');
  i integer;
  a record;
  q record;
  c record;
BEGIN
  -- The run worker's login alone: this reads open actions across tenants and moves their runs.
  IF session_user <> 'oaf_worker' THEN
    RAISE EXCEPTION 'oaf.enqueue_due_waits: only the run worker may apply a deadline';
  END IF;

  -- 1. Passed deadlines, each applied once.
  FOR a IN
    SELECT p.tenant_id, p.id, p.run_id
      FROM m09_orchestrator.pending_actions AS p
      JOIN oaf.tenant_links AS l ON l.tenant_id = p.tenant_id
     WHERE p.status = 'open'
       AND p.deadline <= now()
       AND l.state = 'active'
     ORDER BY p.deadline, p.id
     LIMIT 100
  LOOP
    -- The run row first, the order the answer takes them in. A row another transaction holds is
    -- left for the next pass rather than waited for.
    v_run_status := NULL;
    v_unclaimed := NULL;
    IF a.run_id IS NOT NULL THEN
      SELECT r.status,
             (r.lease_owner IS NULL OR r.lease_expires_at IS NULL
              OR r.lease_expires_at <= now())
        INTO v_run_status, v_unclaimed
        FROM m09_orchestrator.runs AS r
       WHERE r.tenant_id = a.tenant_id AND r.id = a.run_id
         FOR UPDATE SKIP LOCKED;
      IF NOT FOUND THEN
        CONTINUE;
      END IF;
    END IF;
    -- Then the action, still open and still due once locked: an answer that committed first wins,
    -- and the deadline applies nothing.
    SELECT p.deadline_outcome, p.kind INTO v_outcome, v_kind
      FROM m09_orchestrator.pending_actions AS p
     WHERE p.tenant_id = a.tenant_id AND p.id = a.id
       AND p.status = 'open' AND p.deadline <= now()
       FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN
      CONTINUE;
    END IF;

    v_status := CASE v_outcome
                  WHEN 'reject' THEN 'rejected'
                  WHEN 'approve' THEN 'approved'
                  ELSE 'expired'
                END;
    UPDATE m09_orchestrator.pending_actions AS p
       SET status = v_status,
           answered_by_kind = 'deadline',
           answered_by_actor_kind = 'system',
           answered_by_actor_id = 'oaf.enqueue_due_waits',
           answered_at = now()
     WHERE p.tenant_id = a.tenant_id AND p.id = a.id;
    v_applied := v_applied + 1;

    -- A pending action with no run has no run stream to write to; its event belongs to the
    -- module outbox, which lands with 0004.
    IF a.run_id IS NULL THEN
      CONTINUE;
    END IF;

    v_run_text := 'run_' || replace(a.run_id::text, '-', '');
    v_types := ARRAY['run.pending_action.' || v_status];
    v_payloads := ARRAY[jsonb_build_object(
        'pending_action_id', 'pact_' || replace(a.id::text, '-', ''),
        'kind', v_kind, 'run_id', v_run_text, 'by', v_by)];
    IF v_run_status = 'waiting' AND NOT v_unclaimed THEN
      -- The claim that waited still holds the run and its box may still be running: recorded,
      -- and applied by that lease holder once its box is stopped (or by step 2 below).
      UPDATE m09_orchestrator.runs AS u
         SET status_reason = CASE WHEN v_outcome = 'fail_run'
                                  THEN 'timeout_requested' ELSE 'resume_requested' END
       WHERE u.tenant_id = a.tenant_id AND u.id = a.run_id;
    ELSIF v_run_status = 'waiting' AND v_outcome = 'fail_run' THEN
      UPDATE m09_orchestrator.runs AS u
         SET status = 'failed', status_reason = 'pending_action_timeout', lease_owner = NULL,
             lease_expires_at = NULL, box_id = NULL, ended_at = now()
       WHERE u.tenant_id = a.tenant_id AND u.id = a.run_id;
      v_types := v_types || 'run.run.failed'::text;
      v_payloads := v_payloads || jsonb_build_object(
          'run_id', v_run_text, 'reason', 'pending_action_timeout');
    ELSIF v_run_status = 'waiting' THEN
      UPDATE m09_orchestrator.runs AS u
         SET status = 'queued', status_reason = 'resumed', lease_owner = NULL,
             lease_expires_at = NULL, box_id = NULL
       WHERE u.tenant_id = a.tenant_id AND u.id = a.run_id;
    END IF;

    FOR i IN 1 .. array_length(v_types, 1) LOOP
      SELECT s.seq + 1 INTO v_seq
        FROM m09_orchestrator.run_seq AS s
       WHERE s.tenant_id = a.tenant_id AND s.run_id = a.run_id
         FOR UPDATE;
      IF v_seq IS NULL THEN
        RAISE EXCEPTION 'oaf.enqueue_due_waits: run % has no event counter', a.run_id;
      END IF;
      UPDATE m09_orchestrator.run_seq AS s
         SET seq = v_seq
       WHERE s.tenant_id = a.tenant_id AND s.run_id = a.run_id;
      INSERT INTO m09_orchestrator.run_events
           (tenant_id, run_id, seq, epoch, id, type, time, actor_kind, actor_id, payload)
      SELECT a.tenant_id, a.run_id, v_seq, e.epoch, gen_random_uuid(), v_types[i], now(),
             'system', 'oaf.enqueue_due_waits', v_payloads[i]
        FROM m09_orchestrator.event_epoch AS e;
    END LOOP;
  END LOOP;

  -- 2. A resume (or a fail_run) recorded while a claim held the run, whose lease then ran out
  -- without its worker applying it: that worker is gone, and so is its credential.
  FOR q IN
    SELECT r.tenant_id, r.id, r.status_reason
      FROM m09_orchestrator.runs AS r
      JOIN oaf.tenant_links AS l ON l.tenant_id = r.tenant_id
     WHERE r.status = 'waiting'
       AND r.status_reason IN ('resume_requested', 'timeout_requested')
       AND r.lease_expires_at <= now()
       AND l.state = 'active'
     ORDER BY r.lease_expires_at, r.id
     LIMIT 100
       FOR UPDATE OF r SKIP LOCKED
  LOOP
    v_run_text := 'run_' || replace(q.id::text, '-', '');
    IF q.status_reason = 'timeout_requested' THEN
      UPDATE m09_orchestrator.runs AS u
         SET status = 'failed', status_reason = 'pending_action_timeout', lease_owner = NULL,
             lease_expires_at = NULL, box_id = NULL, ended_at = now()
       WHERE u.tenant_id = q.tenant_id AND u.id = q.id;
      SELECT s.seq + 1 INTO v_seq
        FROM m09_orchestrator.run_seq AS s
       WHERE s.tenant_id = q.tenant_id AND s.run_id = q.id
         FOR UPDATE;
      IF v_seq IS NULL THEN
        RAISE EXCEPTION 'oaf.enqueue_due_waits: run % has no event counter', q.id;
      END IF;
      UPDATE m09_orchestrator.run_seq AS s
         SET seq = v_seq
       WHERE s.tenant_id = q.tenant_id AND s.run_id = q.id;
      INSERT INTO m09_orchestrator.run_events
           (tenant_id, run_id, seq, epoch, id, type, time, actor_kind, actor_id, payload)
      SELECT q.tenant_id, q.id, v_seq, e.epoch, gen_random_uuid(), 'run.run.failed', now(),
             'system', 'oaf.enqueue_due_waits',
             jsonb_build_object('run_id', v_run_text, 'reason', 'pending_action_timeout')
        FROM m09_orchestrator.event_epoch AS e;
    ELSE
      UPDATE m09_orchestrator.runs AS u
         SET status = 'queued', status_reason = 'resumed', lease_owner = NULL,
             lease_expires_at = NULL, box_id = NULL
       WHERE u.tenant_id = q.tenant_id AND u.id = q.id;
    END IF;
    v_applied := v_applied + 1;
  END LOOP;

  -- 3. A waiting run past its time limit, counted from its first claim, with no claim holding
  -- it: timed out, and its open action cancelled with it (a wait does not stop the clock).
  FOR q IN
    SELECT r.tenant_id, r.id
      FROM m09_orchestrator.runs AS r
      JOIN oaf.tenant_links AS l ON l.tenant_id = r.tenant_id
     WHERE r.status = 'waiting'
       AND r.started_at + (r.max_run_time_s * interval '1 second') <= now()
       AND (r.lease_owner IS NULL OR r.lease_expires_at IS NULL OR r.lease_expires_at <= now())
       AND l.state = 'active'
     ORDER BY r.started_at, r.id
     LIMIT 100
       FOR UPDATE OF r SKIP LOCKED
  LOOP
    v_run_text := 'run_' || replace(q.id::text, '-', '');
    v_types := ARRAY[]::text[];
    v_payloads := ARRAY[]::jsonb[];
    FOR c IN
      UPDATE m09_orchestrator.pending_actions AS p
         SET status = 'cancelled', answered_at = now()
       WHERE p.tenant_id = q.tenant_id AND p.run_id = q.id AND p.status = 'open'
   RETURNING p.id, p.kind
    LOOP
      v_types := v_types || 'run.pending_action.cancelled'::text;
      v_payloads := v_payloads || jsonb_build_object(
          'pending_action_id', 'pact_' || replace(c.id::text, '-', ''),
          'kind', c.kind, 'run_id', v_run_text, 'by', v_by);
    END LOOP;
    UPDATE m09_orchestrator.runs AS u
       SET status = 'timed_out', status_reason = 'max_run_time', limit_hit = 'max_run_time',
           lease_owner = NULL, lease_expires_at = NULL, box_id = NULL, ended_at = now()
     WHERE u.tenant_id = q.tenant_id AND u.id = q.id;
    v_types := v_types || 'run.run.timed_out'::text;
    v_payloads := v_payloads || jsonb_build_object('run_id', v_run_text, 'limit', 'max_run_time');
    FOR i IN 1 .. array_length(v_types, 1) LOOP
      SELECT s.seq + 1 INTO v_seq
        FROM m09_orchestrator.run_seq AS s
       WHERE s.tenant_id = q.tenant_id AND s.run_id = q.id
         FOR UPDATE;
      IF v_seq IS NULL THEN
        RAISE EXCEPTION 'oaf.enqueue_due_waits: run % has no event counter', q.id;
      END IF;
      UPDATE m09_orchestrator.run_seq AS s
         SET seq = v_seq
       WHERE s.tenant_id = q.tenant_id AND s.run_id = q.id;
      INSERT INTO m09_orchestrator.run_events
           (tenant_id, run_id, seq, epoch, id, type, time, actor_kind, actor_id, payload)
      SELECT q.tenant_id, q.id, v_seq, e.epoch, gen_random_uuid(), v_types[i], now(),
             'system', 'oaf.enqueue_due_waits', v_payloads[i]
        FROM m09_orchestrator.event_epoch AS e;
    END LOOP;
    v_applied := v_applied + 1;
  END LOOP;
  RETURN v_applied;
END
$enqueue_due_waits$
"""

# The grace-end purge, replaced in place: 0003c's body with pending actions emptied first.
PURGE_TENANT_ROWS = """
CREATE OR REPLACE FUNCTION m09_orchestrator.purge_tenant_rows(p_tenant uuid)
RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $purge_tenant_rows$
BEGIN
  IF p_tenant IS NULL OR NOT COALESCE(oaf.tenant_purge_claimed(p_tenant), false) THEN
    RAISE EXCEPTION 'purge_tenant_rows: the purge is not claimed' USING ERRCODE = '42501';
  END IF;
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

GRANTS: tuple[str, ...] = (
    f"REVOKE ALL ON {SCHEMA}.pending_actions FROM PUBLIC",
    # The listener creates, reads and answers them; the worker cancels a run's open action at the
    # run's end. Nobody deletes one but the purge.
    f"GRANT SELECT, INSERT, UPDATE ON {SCHEMA}.pending_actions TO oaf_app, oaf_worker",
    # A15's owner: it reads due actions and marks them answered. It already reaches runs, run_seq,
    # run_events and event_epoch (0001), and oaf.tenant_links' two columns (M2's 0022).
    f"GRANT SELECT, UPDATE ON {SCHEMA}.pending_actions TO {DEFINER}",
    # The purge owner: this table joins its list.
    f"GRANT SELECT, DELETE ON {SCHEMA}.pending_actions TO oaf_purge",
)

# The hand-over of A15, and the purge's replacement as its owner (see the module docstring).
OWNERS: tuple[str, ...] = (
    f"GRANT {DEFINER}, oaf_purge TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA oaf TO {DEFINER}",
    f"GRANT CREATE ON SCHEMA {SCHEMA} TO oaf_purge",
    ENQUEUE_DUE_WAITS,
    # Granted while the migrating owner still owns it; an owner change keeps the grants.
    "REVOKE EXECUTE ON FUNCTION oaf.enqueue_due_waits() FROM PUBLIC",
    "GRANT EXECUTE ON FUNCTION oaf.enqueue_due_waits() TO oaf_worker",
    f"ALTER FUNCTION oaf.enqueue_due_waits() OWNER TO {DEFINER}",
    "SET ROLE oaf_purge",
    PURGE_TENANT_ROWS,
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA {SCHEMA} FROM oaf_purge",
    f"REVOKE CREATE ON SCHEMA oaf FROM {DEFINER}",
    f"REVOKE {DEFINER}, oaf_purge FROM oaf_owner",
)


def upgrade() -> None:
    for statement in (TABLE, *INDEXES, *WALL, *GRANTS, *OWNERS):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
