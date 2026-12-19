# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Web access: the workspace's mode, the run's hosts and the ``host_access`` card (contract M09
*Amendments (2026-12-19, OpenAgenticFramework#55)*).

* ``web_access_settings`` -- one row per tenant: its web access mode. No row reads
  ``listed_only``, today's behaviour, so nothing changes until an admin picks a mode. ENABLE +
  FORCE row-level security; the wall is the tenant's, less a ``file_link``, because every
  credential that starts a run (a session, an API key, a run starting a child, a trigger's job)
  reads it at the start. Only ``oaf_app`` writes it (``updateWebAccess``); the worker reads it when
  it writes a workflow's child runs; only the purge removes it.
* ``runs.web_access`` -- the mode frozen at the start of an ``agent`` or ``workflow`` run, ``NULL``
  for every other run and for a workspace with no row; ``NULL`` reads ``listed_only``.
* ``runs.typed_hosts`` -- the hosts a signed-in person typed into their own start: allowed for the
  run with no card. ``runs.refused_hosts`` and ``runs.denied_hosts`` -- hosts the broker refused,
  and hosts whose card was denied or ran out. Each at most 64, first seen first, each once.
* ``pending_actions`` gains the kind ``host_access`` and its ``host``, the only kind with one, and
  ``host_scope`` (``once`` or ``always``), set only when such a card was approved. A card is made by
  its run alone and its deadline only ever rejects it. One card per (run, host)
  (``pending_actions_hosts``), and a card never holds its run: ``pending_actions_one_open_per_run``
  keeps 0003v's predicate and leaves host cards out.
* ``m09_orchestrator.purge_tenant_rows(uuid)``, replaced in place: 0003r's body with
  ``web_access_settings`` first.
* ``oaf.enqueue_due_waits()`` (A15), replaced in place: 0003w's body with two changes. In step 1 a
  ``host_access`` card past its deadline is rejected and its host recorded in
  ``runs.denied_hosts``, and no branch that moves the run is taken: a card's deadline never
  requeues, resumes or fails its run (a run waiting on a workflow's human node stays waiting). In
  step 4 an open host card does not keep a parent from resuming when its child ends, for the same
  reason: a card is never what a run waits for.

The paired oaf-api change adds this revision to the m09 chain artefact and re-pins A15 and the
purge. Parent: 0004e.
"""

from alembic import op

revision = "0004f_web_access"
down_revision = "0004e_run_release_generation"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
DEFINER = SCHEMA + "_definer"
NO_FILE_LINK = "(SELECT oaf.current_credential_kind()) IS DISTINCT FROM 'file_link'"
WEB_ACCESS_WALL = f"tenant_id = (SELECT oaf.current_tenant()) AND {NO_FILE_LINK}"
MODES = "('any_public', 'ask', 'listed_only', 'none')"
#: Kernel ``MAX_RECORDED_HOSTS``: the most hosts each run list keeps.
MAX_HOSTS = 64

# 0003r's list plus this revision's table. The purge empties each; the purge owner holds
# SELECT, DELETE on these and nothing else here.
PURGED_TABLES = (
    "web_access_settings",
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
    CREATE TABLE {SCHEMA}.web_access_settings (
        tenant_id uuid PRIMARY KEY,
        mode text NOT NULL CHECK (mode IN {MODES}),
        updated_at timestamptz NOT NULL DEFAULT now()
    )
    """,
)

WALLS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.web_access_settings ENABLE ROW LEVEL SECURITY",
    f"ALTER TABLE {SCHEMA}.web_access_settings FORCE ROW LEVEL SECURITY",
    f"CREATE POLICY tenant_wall ON {SCHEMA}.web_access_settings "
    f"USING ({WEB_ACCESS_WALL}) WITH CHECK ({WEB_ACCESS_WALL})",
)

GRANTS: tuple[str, ...] = (
    f"REVOKE ALL ON {SCHEMA}.web_access_settings FROM PUBLIC",
    f"GRANT SELECT, INSERT, UPDATE ON {SCHEMA}.web_access_settings TO oaf_app",
    f"GRANT SELECT ON {SCHEMA}.web_access_settings TO oaf_worker",
    f"GRANT SELECT, DELETE ON {SCHEMA}.web_access_settings TO oaf_purge",
)

RUN_COLUMNS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.runs ADD COLUMN web_access text "
    f"CONSTRAINT runs_web_access_mode CHECK (web_access IN {MODES})",
    *(
        statement
        for column in ("typed_hosts", "refused_hosts", "denied_hosts")
        for statement in (
            f"ALTER TABLE {SCHEMA}.runs ADD COLUMN {column} text[] NOT NULL DEFAULT '{{}}'",
            f"ALTER TABLE {SCHEMA}.runs ADD CONSTRAINT runs_{column}_cap "
            f"CHECK (cardinality({column}) <= {MAX_HOSTS})",
        )
    ),
)

CARDS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.pending_actions DROP CONSTRAINT pending_actions_kind_check",
    f"""ALTER TABLE {SCHEMA}.pending_actions ADD CONSTRAINT pending_actions_kind_check
        CHECK (kind IN ('tool_approval', 'workflow_approval', 'form', 'assistant_change',
                        'unknown_outcome', 'host_access'))""",
    f"ALTER TABLE {SCHEMA}.pending_actions ADD COLUMN host text",
    f"ALTER TABLE {SCHEMA}.pending_actions ADD COLUMN host_scope text "
    "CONSTRAINT pending_actions_host_scope_value CHECK (host_scope IN ('once', 'always'))",
    # The host is the card's and only the card's; a card is its run's own question, and its
    # deadline only ever rejects it.
    f"""ALTER TABLE {SCHEMA}.pending_actions ADD CONSTRAINT pending_actions_host_access CHECK (
        (kind = 'host_access') = (host IS NOT NULL)
        AND (host IS NULL OR (
            length(host) BETWEEN 1 AND 253
            AND created_by_kind = 'run' AND run_id IS NOT NULL
            AND deadline_outcome = 'reject')))""",
    f"""ALTER TABLE {SCHEMA}.pending_actions ADD CONSTRAINT pending_actions_host_scope_approved
        CHECK (host_scope IS NULL OR (kind = 'host_access' AND status = 'approved'))""",
    f"DROP INDEX {SCHEMA}.pending_actions_one_open_per_run",
    # 0003v's predicate, less the host cards: a card never holds its run.
    f"""CREATE UNIQUE INDEX pending_actions_one_open_per_run
        ON {SCHEMA}.pending_actions (tenant_id, run_id)
        WHERE status = 'open' AND run_id IS NOT NULL AND ask_key IS NULL AND host IS NULL""",
    f"""CREATE UNIQUE INDEX pending_actions_hosts
        ON {SCHEMA}.pending_actions (tenant_id, run_id, host)
        WHERE host IS NOT NULL""",
)

# The grace-end purge, replaced in place: 0003r's body with this revision's table first.
PURGE_TENANT_ROWS = """
CREATE OR REPLACE FUNCTION m09_orchestrator.purge_tenant_rows(p_tenant uuid)
RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $purge_tenant_rows$
BEGIN
  IF p_tenant IS NULL OR NOT COALESCE(oaf.tenant_purge_claimed(p_tenant), false) THEN
    RAISE EXCEPTION 'purge_tenant_rows: the purge is not claimed' USING ERRCODE = '42501';
  END IF;
  DELETE FROM m09_orchestrator.web_access_settings v WHERE v.tenant_id = p_tenant;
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

# The purge, replaced as its own owner (0003b, 0003d, 0003e, 0003l, 0003n, 0003r).
PURGE_OWNERS: tuple[str, ...] = (
    "GRANT oaf_purge TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA {SCHEMA} TO oaf_purge",
    "SET ROLE oaf_purge",
    PURGE_TENANT_ROWS,
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA {SCHEMA} FROM oaf_purge",
    "REVOKE oaf_purge FROM oaf_owner",
)

# A15, replaced. 0003w's body with this revision's two changes (the ``host_access`` branch of step
# 1 and ``po.host IS NULL`` in step 4). Kept whole in one string literal, with a letters-only
# dollar tag, so oaf-api's chain generator can read it.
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
  v_host text;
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
  v_step_key text;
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
  t record;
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
    SELECT p.deadline_outcome, p.kind, p.host INTO v_outcome, v_kind, v_host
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
    IF v_kind = 'host_access' THEN
      -- A site card (0004f) never moves its run, whatever the run waits for: its host is
      -- recorded as denied, once, at most 64, and the run is left exactly as it is.
      UPDATE m09_orchestrator.runs AS u
         SET denied_hosts = u.denied_hosts || ARRAY[v_host]
       WHERE u.tenant_id = a.tenant_id AND u.id = a.run_id
         AND NOT (v_host = ANY(u.denied_hosts))
         AND cardinality(u.denied_hosts) < 64;
    ELSIF v_run_status = 'waiting' AND NOT v_unclaimed THEN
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
    SELECT wl.state, wl.step_key INTO v_wait_state, v_step_key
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
        -- The parent resumes once nothing holds it: no other open wait, no open action. A wait
        -- a workflow run's frontier wrote (``step_key``, 0003w) resumes it at once, whatever else
        -- it still waits for: its frontier delivers this child's end to its step and waits again
        -- for the rest.
        IF v_parent_status = 'waiting'
           AND v_parent_reason IS DISTINCT FROM 'cancel_requested'
           AND (v_step_key IS NOT NULL
                OR (NOT EXISTS (
                      SELECT 1 FROM m09_orchestrator.waits AS wo
                       WHERE wo.tenant_id = w.tenant_id AND wo.run_id = w.run_id
                         AND wo.state = 'open' AND wo.id <> w.id)
                    AND NOT EXISTS (
                      SELECT 1 FROM m09_orchestrator.pending_actions AS po
                       WHERE po.tenant_id = w.tenant_id AND po.run_id = w.run_id
                         AND po.status = 'open' AND po.host IS NULL))) THEN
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
  -- 6. Timer waits (0003s): a workflow run's ``logic.wait`` whose wake time has passed on the
  -- wall clock, each woken once, also after a downtime. The run row first, then the wait, each
  -- ``SKIP LOCKED``, the wait re-read open and due under its lock, so two callers at once wake it
  -- once. A run that ended first abandons its timer. A waiting run is resumed as an answered
  -- action is (0003d rulings 5 and 7): queued when no claim holds it, ``resume_requested`` for
  -- the lease holder's park otherwise. A run that is not waiting (a box still runs another
  -- branch) is not moved: its frontier reads the resolved wait under its own row lock.
  FOR t IN
    SELECT wt.tenant_id, wt.id, wt.run_id
      FROM m09_orchestrator.waits AS wt
      JOIN oaf.tenant_links AS l ON l.tenant_id = wt.tenant_id
     WHERE wt.kind = 'timer'
       AND wt.state = 'open'
       AND wt.wake_at <= clock_timestamp()
       AND l.state = 'active'
     ORDER BY wt.wake_at, wt.id
     LIMIT 100
  LOOP
    SELECT tr.status, tr.status_reason,
           (tr.lease_owner IS NULL OR tr.lease_expires_at IS NULL
            OR tr.lease_expires_at <= clock_timestamp())
      INTO v_parent_status, v_parent_reason, v_parent_unclaimed
      FROM m09_orchestrator.runs AS tr
     WHERE tr.tenant_id = t.tenant_id AND tr.id = t.run_id
       FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN
      CONTINUE;
    END IF;
    SELECT tl.state INTO v_wait_state
      FROM m09_orchestrator.waits AS tl
     WHERE tl.tenant_id = t.tenant_id AND tl.id = t.id
       AND tl.state = 'open' AND tl.wake_at <= clock_timestamp()
       FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN
      CONTINUE;
    END IF;
    IF v_parent_status IN ('succeeded', 'failed', 'cancelled', 'timed_out') THEN
      UPDATE m09_orchestrator.waits AS tu
         SET state = 'abandoned'
       WHERE tu.tenant_id = t.tenant_id AND tu.id = t.id;
    ELSE
      UPDATE m09_orchestrator.waits AS tu
         SET state = 'resolved', outcome = 'succeeded', resolved_at = now()
       WHERE tu.tenant_id = t.tenant_id AND tu.id = t.id;
      IF v_parent_status = 'waiting'
         AND v_parent_reason IS DISTINCT FROM 'cancel_requested' THEN
        IF v_parent_unclaimed THEN
          UPDATE m09_orchestrator.runs AS u
             SET status = 'queued', status_reason = 'resumed', lease_owner = NULL,
                 lease_expires_at = NULL, box_id = NULL
           WHERE u.tenant_id = t.tenant_id AND u.id = t.run_id;
        ELSE
          UPDATE m09_orchestrator.runs AS u
             SET status_reason = 'resume_requested'
           WHERE u.tenant_id = t.tenant_id AND u.id = t.run_id;
        END IF;
      END IF;
    END IF;
    v_applied := v_applied + 1;
  END LOOP;
  RETURN v_applied;
END
$enqueue_due_waits$
"""

# A15, replaced as its own owner, which keeps owner and grants (0003b, 0003d, 0003e, 0003s, 0003w).
# Its owner already reads and updates ``runs`` and ``pending_actions``.
A15_OWNERS: tuple[str, ...] = (
    f"GRANT {DEFINER} TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA oaf TO {DEFINER}",
    f"SET ROLE {DEFINER}",
    ENQUEUE_DUE_WAITS,
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA oaf FROM {DEFINER}",
    f"REVOKE {DEFINER} FROM oaf_owner",
)


def upgrade() -> None:
    for statement in (
        *TABLES,
        *WALLS,
        *GRANTS,
        *RUN_COLUMNS,
        *CARDS,
        *PURGE_OWNERS,
        *A15_OWNERS,
    ):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
