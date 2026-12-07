# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The operation ledger and child waits; A15 resolves children, the purge empties both (P2-3b).

Contract M9 section 1 ``operation_ledger`` and ``waits``, section 2 *Operation ledger* and the child
runs of design 6.6:

* ``operation_ledger`` -- one row per write/act call of a run: the key M9 derives from
  ``(run, step, item)``, the tool pin, the digest of the arguments, the state (``intended``,
  ``succeeded``, ``failed``, ``outcome_unknown``, ``reconciled``), the result and the **fencing
  generation of every write** (ADR 0013 condition (c)). Two further columns hold what the decision
  table needs between two calls: ``reconcile_fencing`` (the claim that was told to reconcile, and
  the only one whose reconcile result settles an unknown outcome) and ``gate_action_id`` (the
  ``tool_approval`` the entry waits on, so an ``intended`` row that no call has been allowed to make
  is never read as an unknown outcome).
* ``waits`` -- what a waiting run waits for. Phase 2 writes the ``child`` kind: a parent that
  started an awaited child waits on a row naming the child, and the row moves ``open`` ->
  ``resolved`` (the child ended while the parent waited), ``open`` -> ``abandoned`` (the parent
  ended first) -> ``ignored`` (the child's late result, recorded and applied to nothing). The
  other kinds are the contract's and are written by the tasks that bring them.
* ``oaf.enqueue_due_waits()`` (A15), replaced in place: 0003d's three steps unchanged, and a fourth
  that settles child waits (see *Rulings*).
* ``m09_orchestrator.purge_tenant_rows(uuid)``, replaced in place to empty the two new tables.

Both tables are ENABLE + FORCE row-level security with the one plain tenant wall, as 0001's run
tables: every kind the operations admit reaches only its own tenant's rows, and the per-run
narrowing (a run credential reaches only its own ledger) is the service's.

**Rulings this revision states**, each repeated in the pull request:

1. **The revision is ``0003e``, not ``0004``.** oaf-api's guard names ``0004_orchestrator`` as this
   module's phase 2 landing, where every remaining ``m09_orchestrator/phase2`` pin becomes owed
   (``steps``, ``run_inputs``, ``run_settings``, the outbox, A76 and A101 among them). This revision
   writes the ledger and ``waits``, replaces A15 and the purge, and none of the rest, so the paired
   oaf-api change pins exactly these at phase 1, at this revision, as 0003d's were.
2. **A15 is the one place a child wait is settled**, in both directions, whatever ended the run:
   a child ended by its own worker, by a cancel, by the lease reaper (a lost box past its
   attempts), by a deadline, or by A15's own time limit. Writing the same resolution into each of
   those paths -- three of them definers -- would be five copies of one rule; one sweep keyed on
   the wait rows is one. The cost is latency: the worker calls A15 at least once a second.
3. **A parent that ended first ends its awaited children.** A child that holds no claim is ended
   here (``timed_out`` with limit ``parent_limit`` when the parent timed out, ``cancelled`` with
   reason ``parent_ended`` otherwise). A child a claim holds gets the cancel request ``cancelRun``
   writes (the marker and ``run.run.cancel_requested``), naming ``parent_limit`` when the parent
   timed out, and its lease holder ends it in the run-end order, as a person's cancel is.
4. **A parent resumes once nothing holds it:** no open wait and no open pending action. Resumed
   like an answered action (0003d rulings 5 and 7): queued at once when no claim holds it,
   ``resume_requested`` for the lease holder's park otherwise.

5. **A child never outlives its parent's deadline**, detached or awaited: the start stores the
   parent's absolute deadline (``runs.parent_deadline``, capped by the parent's own), the worker
   applies it at the claim and while running, and A15's step 5 ends any run past it on the wall
   clock -- ``timed_out`` naming ``parent_limit``, or the cancel request for a claimed run.

The lock order in step 4 is **parent run, child run, wait row**, each ``SKIP LOCKED``: a row another
transaction holds is left to the next pass. Every column reference in a body is qualified. This file
names only ``m09_orchestrator`` and ``oaf``; the definer owner's name is built from the schema name.
"""

from alembic import op

revision = "0003e_ledger_and_child_waits"
down_revision = "0003d_pending_actions"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
DEFINER = SCHEMA + "_definer"
TENANT_WALL = "tenant_id = (SELECT oaf.current_tenant())"

# 0003d's list plus this revision's two tables. The purge empties each; the purge owner holds
# SELECT, DELETE on these and nothing else here.
PURGED_TABLES = (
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

#: How many child waits one call of A15 settles, as 0003d's DEADLINE_BATCH for deadlines.
CHILD_BATCH = 100

TABLES: tuple[str, ...] = (
    # A child's ceiling: its parent's absolute deadline (itself capped by the parent's own parent),
    # stored at the start so the child's clock cannot outrun it however long it was queued. The
    # worker enforces it at the claim and while running; A15's step 5 ends any run past it.
    f"ALTER TABLE {SCHEMA}.runs ADD COLUMN parent_deadline timestamptz",
    f"""CREATE INDEX runs_parent_deadline ON {SCHEMA}.runs (parent_deadline)
        WHERE parent_deadline IS NOT NULL
          AND status IN ('queued', 'starting', 'running', 'waiting')""",
    f"""
    CREATE TABLE {SCHEMA}.operation_ledger (
        tenant_id uuid NOT NULL,
        -- sha256 over (run, step, item), derived by M9; the box never chooses it.
        key text NOT NULL CHECK (key ~ '^[0-9a-f]{{64}}$'),
        run_id uuid NOT NULL,
        step_id text NOT NULL CHECK (length(step_id) BETWEEN 1 AND 200),
        item_index integer NOT NULL CHECK (item_index >= 0),
        -- The tool pin (contract M9 section 2 ToolPin) and the digest of the call's arguments.
        tool jsonb NOT NULL,
        args_digest text NOT NULL CHECK (length(args_digest) BETWEEN 1 AND 200),
        state text NOT NULL CHECK (state IN (
            'intended', 'succeeded', 'failed', 'outcome_unknown', 'reconciled')),
        -- The generation of the claim that last wrote the entry (ADR 0013 condition (c)).
        fencing bigint NOT NULL CHECK (fencing >= 1),
        result jsonb,
        error jsonb,
        -- The claim told to reconcile an unknown outcome; only its result settles the entry.
        reconcile_fencing bigint CHECK (reconcile_fencing >= 1),
        CHECK (reconcile_fencing IS NULL OR state = 'outcome_unknown'),
        -- The tool_approval the entry waits on: no call has been allowed yet.
        gate_action_id uuid,
        CHECK (gate_action_id IS NULL OR state = 'intended'),
        -- Whether a ``proceed`` has been answered for the entry's current intent. Exactly one
        -- caller is ever told to make the call: a second ``begin`` for a proceeded intent gets an
        -- unknown outcome, never a second authorization.
        proceeded boolean NOT NULL DEFAULT false,
        CHECK (NOT (proceeded AND gate_action_id IS NOT NULL)),
        created_at timestamptz NOT NULL DEFAULT now(),
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (tenant_id, key),
        UNIQUE (tenant_id, run_id, step_id, item_index)
    )
    """,
    f"""CREATE INDEX operation_ledger_of_run
        ON {SCHEMA}.operation_ledger (tenant_id, run_id, state)""",
    f"""
    CREATE TABLE {SCHEMA}.waits (
        tenant_id uuid NOT NULL,
        id uuid NOT NULL,
        -- The waiting run.
        run_id uuid NOT NULL,
        kind text NOT NULL CHECK (kind IN ('pending_action', 'timer', 'child', 'event', 'input')),
        -- What it waits for: the child run, for a child wait.
        target_id uuid,
        CHECK (kind <> 'child' OR target_id IS NOT NULL),
        wake_at timestamptz,
        state text NOT NULL DEFAULT 'open' CHECK (state IN (
            'open', 'resolved', 'abandoned', 'ignored')),
        -- The child's terminal status, once the wait is resolved or its result ignored.
        outcome text CHECK (outcome IN ('succeeded', 'failed', 'cancelled', 'timed_out')),
        CHECK ((state IN ('resolved', 'ignored')) = (outcome IS NOT NULL)),
        resolved_at timestamptz,
        CHECK ((state IN ('resolved', 'ignored')) = (resolved_at IS NOT NULL)),
        created_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (tenant_id, id)
    )
    """,
    # A run waits for one awaited child at a time (design 6.6): a second would need a rule for
    # which of two results resumes it, which the contract does not give.
    f"""CREATE UNIQUE INDEX waits_one_open_child_per_run
        ON {SCHEMA}.waits (tenant_id, run_id) WHERE kind = 'child' AND state = 'open'""",
    # One wait per child: a child resolves exactly one parent's wait.
    f"""CREATE UNIQUE INDEX waits_one_per_child
        ON {SCHEMA}.waits (tenant_id, target_id) WHERE kind = 'child'""",
    # A15's read: child waits not yet settled.
    f"""CREATE INDEX waits_unsettled_children ON {SCHEMA}.waits (created_at, id)
        WHERE kind = 'child' AND state IN ('open', 'abandoned')""",
)

WALLS: tuple[str, ...] = tuple(
    statement
    for table in ("operation_ledger", "waits")
    for statement in (
        f"ALTER TABLE {SCHEMA}.{table} ENABLE ROW LEVEL SECURITY",
        f"ALTER TABLE {SCHEMA}.{table} FORCE ROW LEVEL SECURITY",
        f"CREATE POLICY tenant_wall ON {SCHEMA}.{table} "
        f"USING ({TENANT_WALL}) WITH CHECK ({TENANT_WALL})",
    )
)

# A15, replaced. Steps 1-3 are 0003d's, unchanged; step 4 is this revision's. Kept whole in one
# string literal, with a letters-only dollar tag, so oaf-api's chain generator can read it.
ENQUEUE_DUE_WAITS = """
CREATE OR REPLACE FUNCTION oaf.enqueue_due_waits()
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
  v_parent_status text;
  v_parent_reason text;
  v_parent_unclaimed boolean;
  v_child_status text;
  v_child_reason text;
  v_child_unclaimed boolean;
  v_wait_state text;
  v_child_text text;
  v_reason text;
  v_limit text;
  v_event_run uuid;
  v_ev_runs uuid[];
  i integer;
  a record;
  q record;
  c record;
  w record;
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

  -- 4. Child waits (0003e): a child that ended resolves its parent's wait, or is recorded and
  -- ignored when the parent moved on; a parent that ended ends the children it awaited.
  FOR w IN
    SELECT wt.tenant_id, wt.id, wt.run_id, wt.target_id
      FROM m09_orchestrator.waits AS wt
      JOIN m09_orchestrator.runs AS ch
        ON ch.tenant_id = wt.tenant_id AND ch.id = wt.target_id
      JOIN m09_orchestrator.runs AS pa
        ON pa.tenant_id = wt.tenant_id AND pa.id = wt.run_id
      JOIN oaf.tenant_links AS l ON l.tenant_id = wt.tenant_id
     WHERE wt.kind = 'child'
       AND wt.state IN ('open', 'abandoned')
       AND (ch.status IN ('succeeded', 'failed', 'cancelled', 'timed_out')
            OR (wt.state = 'open'
                AND pa.status IN ('succeeded', 'failed', 'cancelled', 'timed_out')))
       AND l.state = 'active'
     ORDER BY wt.created_at, wt.id
     LIMIT 100
  LOOP
    -- The parent, then the child, then the wait; a row another transaction holds is left for the
    -- next pass. Each is re-read under its lock: what the scan saw may have moved.
    SELECT pr.status, pr.status_reason,
           (pr.lease_owner IS NULL OR pr.lease_expires_at IS NULL
            OR pr.lease_expires_at <= now())
      INTO v_parent_status, v_parent_reason, v_parent_unclaimed
      FROM m09_orchestrator.runs AS pr
     WHERE pr.tenant_id = w.tenant_id AND pr.id = w.run_id
       FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN
      CONTINUE;
    END IF;
    SELECT cr.status, cr.status_reason,
           (cr.lease_owner IS NULL OR cr.lease_expires_at IS NULL
            OR cr.lease_expires_at <= now())
      INTO v_child_status, v_child_reason, v_child_unclaimed
      FROM m09_orchestrator.runs AS cr
     WHERE cr.tenant_id = w.tenant_id AND cr.id = w.target_id
       FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN
      CONTINUE;
    END IF;
    SELECT wl.state INTO v_wait_state
      FROM m09_orchestrator.waits AS wl
     WHERE wl.tenant_id = w.tenant_id AND wl.id = w.id AND wl.state IN ('open', 'abandoned')
       FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN
      CONTINUE;
    END IF;

    v_run_text := 'run_' || replace(w.run_id::text, '-', '');
    v_child_text := 'run_' || replace(w.target_id::text, '-', '');
    v_types := ARRAY[]::text[];
    v_payloads := ARRAY[]::jsonb[];
    v_ev_runs := ARRAY[]::uuid[];

    IF v_child_status IN ('succeeded', 'failed', 'cancelled', 'timed_out') THEN
      IF v_wait_state = 'open'
         AND v_parent_status NOT IN ('succeeded', 'failed', 'cancelled', 'timed_out') THEN
        -- The child ended while its parent waited: the wait is resolved with its outcome.
        UPDATE m09_orchestrator.waits AS wu
           SET state = 'resolved', outcome = v_child_status, resolved_at = now()
         WHERE wu.tenant_id = w.tenant_id AND wu.id = w.id;
        v_types := v_types || 'run.child.resolved'::text;
        v_payloads := v_payloads || jsonb_build_object(
            'run_id', v_run_text, 'child_run_id', v_child_text, 'outcome', v_child_status);
        v_ev_runs := v_ev_runs || w.run_id;
        -- The parent resumes once nothing holds it: no other open wait, no open action.
        IF v_parent_status = 'waiting'
           AND v_parent_reason IS DISTINCT FROM 'cancel_requested'
           AND NOT EXISTS (
             SELECT 1 FROM m09_orchestrator.waits AS wo
              WHERE wo.tenant_id = w.tenant_id AND wo.run_id = w.run_id
                AND wo.state = 'open' AND wo.id <> w.id)
           AND NOT EXISTS (
             SELECT 1 FROM m09_orchestrator.pending_actions AS po
              WHERE po.tenant_id = w.tenant_id AND po.run_id = w.run_id
                AND po.status = 'open') THEN
          IF v_parent_unclaimed THEN
            UPDATE m09_orchestrator.runs AS u
               SET status = 'queued', status_reason = 'resumed', lease_owner = NULL,
                   lease_expires_at = NULL, box_id = NULL
             WHERE u.tenant_id = w.tenant_id AND u.id = w.run_id;
          ELSE
            UPDATE m09_orchestrator.runs AS u
               SET status_reason = 'resume_requested'
             WHERE u.tenant_id = w.tenant_id AND u.id = w.run_id;
          END IF;
        END IF;
      ELSE
        -- The parent moved on first: the result is recorded and applied to nothing.
        UPDATE m09_orchestrator.waits AS wu
           SET state = 'ignored', outcome = v_child_status, resolved_at = now()
         WHERE wu.tenant_id = w.tenant_id AND wu.id = w.id;
        v_types := v_types || 'run.child_result.ignored'::text;
        v_payloads := v_payloads || jsonb_build_object(
            'run_id', v_run_text, 'child_run_id', v_child_text);
        v_ev_runs := v_ev_runs || w.run_id;
      END IF;
    ELSE
      -- The parent ended while its awaited child is live: the child goes with it.
      UPDATE m09_orchestrator.waits AS wu
         SET state = 'abandoned'
       WHERE wu.tenant_id = w.tenant_id AND wu.id = w.id;
      v_limit := CASE WHEN v_parent_status = 'timed_out' THEN 'parent_limit' END;
      v_reason := COALESCE(v_limit, 'parent_ended');
      IF v_child_status = 'queued' OR (v_child_status = 'waiting' AND v_child_unclaimed) THEN
        -- No claim holds it, so no box and no claim's credential: the terminal state and its
        -- event are the whole run end, and its open action goes with it.
        FOR c IN
          UPDATE m09_orchestrator.pending_actions AS p
             SET status = 'cancelled', answered_at = now()
           WHERE p.tenant_id = w.tenant_id AND p.run_id = w.target_id AND p.status = 'open'
       RETURNING p.id, p.kind
        LOOP
          v_types := v_types || 'run.pending_action.cancelled'::text;
          v_payloads := v_payloads || jsonb_build_object(
              'pending_action_id', 'pact_' || replace(c.id::text, '-', ''),
              'kind', c.kind, 'run_id', v_child_text, 'by', v_by);
          v_ev_runs := v_ev_runs || w.target_id;
        END LOOP;
        UPDATE m09_orchestrator.runs AS u
           SET status = CASE WHEN v_limit IS NULL THEN 'cancelled' ELSE 'timed_out' END,
               status_reason = v_reason, limit_hit = v_limit, lease_owner = NULL,
               lease_expires_at = NULL, box_id = NULL, ended_at = now()
         WHERE u.tenant_id = w.tenant_id AND u.id = w.target_id;
        IF v_limit IS NULL THEN
          v_types := v_types || 'run.run.cancelled'::text;
          v_payloads := v_payloads || jsonb_build_object(
              'run_id', v_child_text, 'by', v_by, 'reason', v_reason);
        ELSE
          v_types := v_types || 'run.run.timed_out'::text;
          v_payloads := v_payloads || jsonb_build_object(
              'run_id', v_child_text, 'limit', v_limit);
        END IF;
        v_ev_runs := v_ev_runs || w.target_id;
      ELSIF v_child_reason IS DISTINCT FROM 'cancel_requested' THEN
        -- A claim holds it: the cancel request cancelRun writes, applied by its lease holder in
        -- the run-end order. One attempt is kept in hand, as cancelRun keeps it.
        UPDATE m09_orchestrator.runs AS u
           SET status_reason = 'cancel_requested',
               max_attempts = GREATEST(u.max_attempts, u.attempt + 1)
         WHERE u.tenant_id = w.tenant_id AND u.id = w.target_id;
        v_types := v_types || 'run.run.cancel_requested'::text;
        v_payloads := v_payloads || jsonb_strip_nulls(jsonb_build_object(
            'by', v_by, 'reason', v_reason, 'limit', v_limit));
        v_ev_runs := v_ev_runs || w.target_id;
      END IF;
    END IF;

    IF array_length(v_types, 1) IS NOT NULL THEN
      FOR i IN 1 .. array_length(v_types, 1) LOOP
        v_event_run := v_ev_runs[i];
        SELECT s.seq + 1 INTO v_seq
          FROM m09_orchestrator.run_seq AS s
         WHERE s.tenant_id = w.tenant_id AND s.run_id = v_event_run
           FOR UPDATE;
        IF v_seq IS NULL THEN
          RAISE EXCEPTION 'oaf.enqueue_due_waits: run % has no event counter', v_event_run;
        END IF;
        UPDATE m09_orchestrator.run_seq AS s
           SET seq = v_seq
         WHERE s.tenant_id = w.tenant_id AND s.run_id = v_event_run;
        INSERT INTO m09_orchestrator.run_events
             (tenant_id, run_id, seq, epoch, id, type, time, actor_kind, actor_id, payload)
        SELECT w.tenant_id, v_event_run, v_seq, e.epoch, gen_random_uuid(), v_types[i], now(),
               'system', 'oaf.enqueue_due_waits', v_payloads[i]
          FROM m09_orchestrator.event_epoch AS e;
      END LOOP;
    END IF;
    v_applied := v_applied + 1;
  END LOOP;
  -- 5. A run past its parent's deadline (0003e), detached or awaited, read on the wall clock: one
  -- no claim holds is ended here; one a claim holds is asked to stop, naming ``parent_limit``.
  FOR q IN
    SELECT r.tenant_id, r.id, r.status, r.status_reason,
           (r.lease_owner IS NULL OR r.lease_expires_at IS NULL
            OR r.lease_expires_at <= clock_timestamp()) AS unclaimed
      FROM m09_orchestrator.runs AS r
      JOIN oaf.tenant_links AS l ON l.tenant_id = r.tenant_id
     WHERE r.parent_deadline <= clock_timestamp()
       AND r.status IN ('queued', 'starting', 'running', 'waiting')
       AND r.status_reason IS DISTINCT FROM 'cancel_requested'
       AND l.state = 'active'
     ORDER BY r.parent_deadline, r.id
     LIMIT 100
       FOR UPDATE OF r SKIP LOCKED
  LOOP
    v_child_text := 'run_' || replace(q.id::text, '-', '');
    v_types := ARRAY[]::text[];
    v_payloads := ARRAY[]::jsonb[];
    IF q.status = 'queued' OR (q.status = 'waiting' AND q.unclaimed) THEN
      FOR c IN
        UPDATE m09_orchestrator.pending_actions AS p
           SET status = 'cancelled', answered_at = now()
         WHERE p.tenant_id = q.tenant_id AND p.run_id = q.id AND p.status = 'open'
     RETURNING p.id, p.kind
      LOOP
        v_types := v_types || 'run.pending_action.cancelled'::text;
        v_payloads := v_payloads || jsonb_build_object(
            'pending_action_id', 'pact_' || replace(c.id::text, '-', ''),
            'kind', c.kind, 'run_id', v_child_text, 'by', v_by);
      END LOOP;
      UPDATE m09_orchestrator.runs AS u
         SET status = 'timed_out', status_reason = 'parent_limit', limit_hit = 'parent_limit',
             lease_owner = NULL, lease_expires_at = NULL, box_id = NULL, ended_at = now()
       WHERE u.tenant_id = q.tenant_id AND u.id = q.id;
      v_types := v_types || 'run.run.timed_out'::text;
      v_payloads := v_payloads || jsonb_build_object(
          'run_id', v_child_text, 'limit', 'parent_limit');
    ELSE
      UPDATE m09_orchestrator.runs AS u
         SET status_reason = 'cancel_requested',
             max_attempts = GREATEST(u.max_attempts, u.attempt + 1)
       WHERE u.tenant_id = q.tenant_id AND u.id = q.id;
      v_types := v_types || 'run.run.cancel_requested'::text;
      v_payloads := v_payloads || jsonb_build_object(
          'by', v_by, 'reason', 'parent_limit', 'limit', 'parent_limit');
    END IF;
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

# The grace-end purge, replaced in place: 0003d's body with the ledger and the waits emptied first.
PURGE_TENANT_ROWS = """
CREATE OR REPLACE FUNCTION m09_orchestrator.purge_tenant_rows(p_tenant uuid)
RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $purge_tenant_rows$
BEGIN
  IF p_tenant IS NULL OR NOT COALESCE(oaf.tenant_purge_claimed(p_tenant), false) THEN
    RAISE EXCEPTION 'purge_tenant_rows: the purge is not claimed' USING ERRCODE = '42501';
  END IF;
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

GRANTS: tuple[str, ...] = (
    f"REVOKE ALL ON {SCHEMA}.operation_ledger, {SCHEMA}.waits FROM PUBLIC",
    # The listener records and reads ledger entries and starts children; the worker marks a lost
    # claim's intents unknown at the next claim. Nobody deletes either but the purge.
    f"GRANT SELECT, INSERT, UPDATE ON {SCHEMA}.operation_ledger TO oaf_app, oaf_worker",
    f"GRANT SELECT, INSERT, UPDATE ON {SCHEMA}.waits TO oaf_app, oaf_worker",
    # A15's owner settles child waits. It already reaches runs, run_seq, run_events, event_epoch
    # and pending_actions (0001, 0003d), and never the ledger.
    f"GRANT SELECT, UPDATE ON {SCHEMA}.waits TO {DEFINER}",
    # The purge owner: these two join its list.
    f"GRANT SELECT, DELETE ON {SCHEMA}.operation_ledger, {SCHEMA}.waits TO oaf_purge",
)

# A15 and the purge, each replaced as its own owner, which keeps owner and grants (0003b, 0003d).
OWNERS: tuple[str, ...] = (
    f"GRANT {DEFINER}, oaf_purge TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA oaf TO {DEFINER}",
    f"GRANT CREATE ON SCHEMA {SCHEMA} TO oaf_purge",
    f"SET ROLE {DEFINER}",
    ENQUEUE_DUE_WAITS,
    "RESET ROLE",
    "SET ROLE oaf_purge",
    PURGE_TENANT_ROWS,
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA {SCHEMA} FROM oaf_purge",
    f"REVOKE CREATE ON SCHEMA oaf FROM {DEFINER}",
    f"REVOKE {DEFINER}, oaf_purge FROM oaf_owner",
)


def upgrade() -> None:
    for statement in (*TABLES, *WALLS, *GRANTS, *OWNERS):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
