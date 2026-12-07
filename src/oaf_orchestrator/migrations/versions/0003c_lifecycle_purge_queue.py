# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Tenant lifecycle, tenant purge and queue depth: A85, ``purge_tenant_rows`` and A30 (contract M9).

Three definers and one installation-scope row:

* ``m09_orchestrator.on_tenant_lifecycle(uuid)`` (A85; contract M9 section 4 *Consumed*). Called
  by M9's lifecycle consumer as installation maintenance, with the id of one row of M2's outbox.
  It takes the tenant and the event type from that row through M2's
  ``m02_tenancy.tenant_lifecycle_event(uuid)`` (A78; README *Event consumers*, step 3), never from
  its caller, and only **marks** runs:

  - ``suspended``: every ``queued``, ``starting`` and ``running`` run of the tenant is
    ``cancelled`` with reason ``tenant_suspended``. ``waiting`` runs stay waiting. **Only while
    the tenant is still suspended** when the event is applied, read from ``oaf.tenant_links``
    (M1's authority copy of the lifecycle state, kept in step by M2's definers). A suspension
    applied late, after a reactivation, would otherwise cancel runs started since; a suspension
    of a tenant that has since been deleted is left to the deletion's own event.
  - ``deleted``: every run that has not ended, ``waiting`` included, is ``cancelled`` with
    reason ``tenant_deleted``, whatever the tenant's state is now. Deletion destroyed the secrets
    a waiting run would resume with, so it stays final even after a restore.
  - ``reactivated`` and ``restored``: nothing to change. No run is held for a reactivation: a
    suspension cancels what was going and keeps only the waiting runs, which stay waiting, and
    this revision has no resume path that a suspension could block (see ruling 3 below). Restore
    switches no run back on.

  Each mark is the terminal state with ``run.run.cancelled`` in the same transaction (rule 1).
  The lease and box columns are cleared as the worker's own terminal write clears them. A
  worker still holding the claim finds out at its next heartbeat: A74 answers NULL for a run that
  is no longer ``starting`` or ``running``. The worker then writes nothing to the run and cleans
  up what is its claim's own, in the *Run end* order: ``stop_box``, then the revocations. A box
  with no live worker goes to M10's sweeper, because A20 now answers false for its claim. The
  answer is the number of runs marked, a count with no tenant data in it.

* ``m09_orchestrator.purge_tenant_rows(uuid)`` (contract M9 section 4, ``tenancy.tenant.deleted``;
  ADR 0006 A3; ruling R16). oaf-api's grace-end purge calls it as installation maintenance, once
  M2 has claimed the tenant's purge (A27, ``oaf.tenant_purge_claimed``). It deletes the tenant's
  rows from **every** table of this schema with a ``tenant_id`` column. It is owned by the purge
  owner, which bypasses the wall and holds ``SELECT, DELETE`` on those tables only. Every table
  here is ``FORCE`` row-level security, and a maintenance call carries no tenant credential, so
  a purge owned by anyone that cannot bypass the wall would delete nothing and report success.
  ``tests/db/test_lifecycle.py`` reads the table list from the catalogue rather than from this
  file, so a later tenant table this purge does not empty fails that test.

* ``oaf.queue_depth()`` (A30; contract M9 *Depends on*). Platform health, counts only: how many
  runs are queued across the installation, and how long the oldest has waited. It is owned by the
  fleet owner, as ``oaf.buyer_health()`` is. That owner reads two columns of ``runs``, ``status``
  and ``queued_at``, and nothing else. Executable by the listener login, which serves M13's
  ``queue_health`` internal call.

* ``lifecycle_cursor``: one installation-scope row, the transaction cursor of M2's outbox (A76's
  ``xact``) that the lifecycle consumer has applied up to. It carries no tenant column, no event
  and no tenant data: it is one number. The consumer applies one whole outbox transaction and
  moves this row **in the same maintenance transaction**, so an event is applied exactly once and
  a restart neither skips nor replays one. Replaying a ``suspended`` after a later
  ``reactivated`` would cancel runs started since, which is why an in-memory cursor that starts
  from 0 on every boot is not good enough. Only the maintenance login reads or moves it.

**Rulings this revision states**, each repeated in the pull request:

1. **The revision is ``0003c``, not ``0004``.** oaf-api's guard names ``0004_orchestrator`` as this
   module's phase 2 landing revision, where every ``m09_orchestrator/phase2`` pin becomes owed.
   That includes ``steps``, ``waits``, the ledger, pending actions, run settings, the outbox and
   their definers, none of which this revision writes. A85, A30 and the purge are re-pinned at
   phase 1, at this revision, by the paired oaf-api change, as A12, A20, A21 and A74 were at 0002.
   A tenant's purge stays claimed while a module holds its rows and has no purge (oaf-api#368), so
   this purge cannot wait for the landing (oaf-api#372).
2. **A85 reads A78 in M2's schema, and ``oaf.tenant_links.state``.** A78 is the one call the
   README's event-consumer rule makes of a lifecycle consumer's definer, and
   ``tests/test_migration_text.py`` allows that exact function and nothing else of M2's. The
   state is the authority copy every M2 lifecycle definer keeps in step. ``EXECUTE`` on A78 and
   ``SELECT (tenant_id, state)`` on ``oaf.tenant_links`` for this schema's definer owner are
   granted by oaf-api in M2's own migration: only M2 may grant on its definers, and M2 writes
   that copy.
3. **A suspended tenant's waiting runs cannot resume** because nothing resumes a waiting run yet.
   Waits, timers and their wake-ups (A15) belong to the phase 2 landing. That landing's resume path
   must refuse a suspended tenant: the M2 lifecycle state is the source, and this revision keeps
   no copy of it to go stale.
4. **A run with a thread is cancelled without the thread lock** (S30-2), because this definer's
   owner holds no grant on ``run_threads`` and needs none. The lock keeps a start from seeing a
   thread's previous run between its ``succeeded`` write and its append flag. A cancelled run owes
   no append, and ``runs_one_live_run_per_thread`` still holds whichever transaction commits
   first.

The definers are created by the migrating owner and handed over. A migration can hand an object
only to a role it can ``SET ROLE`` to, and a role may own a function in a schema only while it may
create there. So both are taken for the length of the change and given back, as 0002 does. The
fleet owner's ``USAGE`` on ``oaf`` is oaf-api's (M1's) and is not granted here.

Every column reference in a body is qualified, for the reason 0002 gives. This file names only
``m09_orchestrator``, ``oaf`` and the one A78 call of ruling 2. The definer owner's name is built
from the schema name.
"""

from alembic import op

revision = "0003c_lifecycle_purge_queue"
down_revision = "0003b_lease_bound_credentials"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
DEFINER = SCHEMA + "_definer"

# Every table of this schema with a ``tenant_id`` column at this revision. The purge empties each;
# the purge owner holds SELECT, DELETE on these and nothing else here. ``oaf_internal_idempotency``
# is the kernel's tenant idempotency table (0001).
PURGED_TABLES = (
    "run_events",
    "run_seq",
    "run_idempotency",
    "run_threads",
    "oaf_internal_idempotency",
    "runs",
)

SIGNATURES = (
    f"{SCHEMA}.on_tenant_lifecycle(uuid)",
    f"{SCHEMA}.purge_tenant_rows(uuid)",
    "oaf.queue_depth()",
)

CURSOR_TABLE = f"""
CREATE TABLE {SCHEMA}.lifecycle_cursor (
    only_row boolean NOT NULL PRIMARY KEY DEFAULT true CHECK (only_row),
    xact bigint NOT NULL DEFAULT 0 CHECK (xact >= 0)
)
"""

# A85. Each definition is kept whole in one string literal, with a letters-only dollar tag, so
# oaf-api's chain generator can read it (see the package docstring).
ON_TENANT_LIFECYCLE = """
CREATE FUNCTION m09_orchestrator.on_tenant_lifecycle(p_event uuid)
RETURNS integer
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $on_tenant_lifecycle$
DECLARE
  v_tenant uuid;
  v_type text;
  v_reason text;
  v_statuses text[];
  v_seq bigint;
  v_marked integer := 0;
  v_state text;
  r record;
BEGIN
  -- Installation maintenance only: a suspended or deleted tenant's credentials are refused, so
  -- no tenant credential could apply these, and no application login may.
  IF session_user <> 'oaf_maint' THEN
    RAISE EXCEPTION 'on_tenant_lifecycle: only installation maintenance may apply an event';
  END IF;
  IF p_event IS NULL THEN
    RAISE EXCEPTION 'on_tenant_lifecycle: invalid argument' USING ERRCODE = '22023';
  END IF;

  -- The tenant and the type come from M2's row, never from the caller. A78 refuses an id with no
  -- row and every type but the four lifecycle ones, with 22023.
  SELECT e.tenant_id, e.event_type INTO v_tenant, v_type
    FROM m02_tenancy.tenant_lifecycle_event(p_event) AS e;
  IF v_tenant IS NULL THEN
    RAISE EXCEPTION 'on_tenant_lifecycle: the event names no tenant' USING ERRCODE = '22023';
  END IF;

  -- A late event must not act on a tenant whose state has moved on: a suspension read after a
  -- later reactivation would cancel runs started since. So a suspension acts only while the
  -- tenant is still suspended, read from M1's authority copy of the lifecycle state, which M2's
  -- definers keep in step in the transaction of every change. A deletion stays final.
  SELECT l.state INTO v_state FROM oaf.tenant_links AS l WHERE l.tenant_id = v_tenant;

  IF v_type = 'suspended' THEN
    IF v_state IS DISTINCT FROM 'suspended' THEN
      RETURN 0;
    END IF;
    v_reason := 'tenant_suspended';
    v_statuses := ARRAY['queued', 'starting', 'running'];
  ELSIF v_type = 'deleted' THEN
    v_reason := 'tenant_deleted';
    v_statuses := ARRAY['queued', 'starting', 'running', 'waiting'];
  ELSIF v_type IN ('reactivated', 'restored') THEN
    RETURN 0;
  ELSE
    RAISE EXCEPTION 'on_tenant_lifecycle: not a lifecycle event' USING ERRCODE = '22023';
  END IF;

  FOR r IN
    SELECT q.tenant_id, q.id
      FROM m09_orchestrator.runs AS q
     WHERE q.tenant_id = v_tenant
       AND q.status = ANY (v_statuses)
     ORDER BY q.queued_at, q.id
       FOR UPDATE
  LOOP
    -- The terminal write a worker would make, with the lease and the box cleared, so A20 answers
    -- false for the claim and A74 refuses its next renewal.
    UPDATE m09_orchestrator.runs AS u
       SET status = 'cancelled', status_reason = v_reason, lease_owner = NULL,
           lease_expires_at = NULL, box_id = NULL, ended_at = now()
     WHERE u.tenant_id = r.tenant_id AND u.id = r.id;

    SELECT s.seq + 1 INTO v_seq
      FROM m09_orchestrator.run_seq AS s
     WHERE s.tenant_id = r.tenant_id AND s.run_id = r.id
       FOR UPDATE;
    IF v_seq IS NULL THEN
      RAISE EXCEPTION 'on_tenant_lifecycle: run % has no event counter', r.id;
    END IF;
    UPDATE m09_orchestrator.run_seq AS s
       SET seq = v_seq
     WHERE s.tenant_id = r.tenant_id AND s.run_id = r.id;
    INSERT INTO m09_orchestrator.run_events
         (tenant_id, run_id, seq, epoch, id, type, time, actor_kind, actor_id, payload)
    SELECT r.tenant_id, r.id, v_seq, e.epoch, gen_random_uuid(), 'run.run.cancelled', now(),
           'system', 'on_tenant_lifecycle',
           jsonb_build_object(
               'by', jsonb_build_object('kind', 'system', 'id', 'on_tenant_lifecycle'),
               'reason', v_reason)
      FROM m09_orchestrator.event_epoch AS e;
    v_marked := v_marked + 1;
  END LOOP;
  RETURN v_marked;
END
$on_tenant_lifecycle$
"""

# The grace-end purge of this module's rows (ruling R16): maintenance only, refused unless M2 has
# claimed the tenant's purge. Owned by the purge owner: see the module docstring.
PURGE_TENANT_ROWS = """
CREATE FUNCTION m09_orchestrator.purge_tenant_rows(p_tenant uuid)
RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $purge_tenant_rows$
BEGIN
  IF p_tenant IS NULL OR NOT COALESCE(oaf.tenant_purge_claimed(p_tenant), false) THEN
    RAISE EXCEPTION 'purge_tenant_rows: the purge is not claimed' USING ERRCODE = '42501';
  END IF;
  DELETE FROM m09_orchestrator.run_events e WHERE e.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.run_seq s WHERE s.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.run_idempotency k WHERE k.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.run_threads t WHERE t.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.oaf_internal_idempotency i WHERE i.tenant_id = p_tenant;
  DELETE FROM m09_orchestrator.runs r WHERE r.tenant_id = p_tenant;
END
$purge_tenant_rows$
"""

# A30. Counts only: no tenant, no run id, no definition.
QUEUE_DEPTH = """
CREATE FUNCTION oaf.queue_depth()
RETURNS TABLE (depth bigint, oldest_wait_s double precision)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $queue_depth$
BEGIN
  RETURN QUERY
  SELECT count(*)::bigint,
         EXTRACT(EPOCH FROM (now() - min(r.queued_at)))::double precision
    FROM m09_orchestrator.runs AS r
   WHERE r.status = 'queued';
END
$queue_depth$
"""

DEFINERS = (ON_TENANT_LIFECYCLE, PURGE_TENANT_ROWS, QUEUE_DEPTH)

GRANTS: tuple[str, ...] = (
    *(f"REVOKE EXECUTE ON FUNCTION {sig} FROM PUBLIC" for sig in SIGNATURES),
    f"REVOKE ALL ON {SCHEMA}.lifecycle_cursor FROM PUBLIC",
    # The consumer reads and moves its cursor as installation maintenance, the login that applies
    # the events; nobody else reaches it.
    f"GRANT USAGE ON SCHEMA {SCHEMA} TO oaf_maint",
    f"GRANT SELECT, UPDATE ON {SCHEMA}.lifecycle_cursor TO oaf_maint",
    f"GRANT EXECUTE ON FUNCTION {SCHEMA}.on_tenant_lifecycle(uuid) TO oaf_maint",
    f"GRANT EXECUTE ON FUNCTION {SCHEMA}.purge_tenant_rows(uuid) TO oaf_maint",
    "GRANT EXECUTE ON FUNCTION oaf.queue_depth() TO oaf_app",
    # The purge owner: this module's tenant rows, for its purge_tenant_rows alone.
    f"GRANT USAGE ON SCHEMA {SCHEMA} TO oaf_purge",
    f"GRANT SELECT, DELETE ON {', '.join(f'{SCHEMA}.{t}' for t in PURGED_TABLES)} TO oaf_purge",
    # The fleet owner: the two columns A30 counts, and no other column of any table here.
    f"GRANT USAGE ON SCHEMA {SCHEMA} TO oaf_fleet",
    f"GRANT SELECT (status, queued_at) ON {SCHEMA}.runs TO oaf_fleet",
)

# The hand-over: see the module docstring.
OWNERS: tuple[str, ...] = (
    f"GRANT {DEFINER}, oaf_purge, oaf_fleet TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA {SCHEMA} TO {DEFINER}, oaf_purge",
    "GRANT CREATE ON SCHEMA oaf TO oaf_fleet",
    f"ALTER FUNCTION {SCHEMA}.on_tenant_lifecycle(uuid) OWNER TO {DEFINER}",
    f"ALTER FUNCTION {SCHEMA}.purge_tenant_rows(uuid) OWNER TO oaf_purge",
    "ALTER FUNCTION oaf.queue_depth() OWNER TO oaf_fleet",
    "REVOKE CREATE ON SCHEMA oaf FROM oaf_fleet",
    f"REVOKE CREATE ON SCHEMA {SCHEMA} FROM {DEFINER}, oaf_purge",
    f"REVOKE {DEFINER}, oaf_purge, oaf_fleet FROM oaf_owner",
)


def upgrade() -> None:
    for statement in (
        CURSOR_TABLE,
        f"INSERT INTO {SCHEMA}.lifecycle_cursor (only_row, xact) VALUES (true, 0)",
        *DEFINERS,
        *GRANTS,
        *OWNERS,
    ):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
