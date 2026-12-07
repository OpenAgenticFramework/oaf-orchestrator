# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The lifecycle consumer applies as its own login, ``oaf_orchestrator_consumers`` (oaf-api#406).

Until this revision the apply half of ``oaf-orchestrator-consumers`` logged in as ``oaf_maint``,
whose password bootstrap prints once and stores nowhere (ADR 0010 point 7a), so no deployment could
hand it to a service without a file an operator edits in. The ruling on
OpenAgenticFramework/OpenAgenticFramework#71 gives each maintenance service a login of its own,
with a password file bootstrap writes, holding only the grants its code calls. oaf-api#406 creates
``oaf_orchestrator_consumers`` (phase 2, ``LOGIN``, member of nothing, owns nothing) and
``oaf_files_maintenance``; this revision grants them what they call in this schema:

* ``oaf_orchestrator_consumers``: ``USAGE`` on the schema, ``SELECT, UPDATE`` on
  ``lifecycle_cursor`` and ``EXECUTE`` on A85 ``on_tenant_lifecycle(uuid)``. That is the apply
  half and nothing else. The read half stays on ``oaf_worker``: A76, M2's outbox reader, is
  granted to ``oaf_app`` and ``oaf_worker`` only, and is not widened.
* A85 is replaced in place, as its owner, with ``session_user <> 'oaf_orchestrator_consumers'``
  in place of ``'oaf_maint'``. The body is otherwise 0003c's, save the comment above that check.
* ``oaf_files_maintenance`` (oaf-api's grace-end purge, ``oaf-files-maintenance``): ``USAGE`` on
  the schema and ``EXECUTE`` on ``purge_tenant_rows(uuid)``, granted by the purge owner.

**Rulings this revision states**, each repeated in the pull request:

1. **``oaf_maint`` keeps its 0003c grants** (oaf-api#406 ruling 2): it is the operator's login and
   inherits the owner of every definer here, so revoking its ``EXECUTE`` would change nothing, and
   the guard pins the grants exactly as listed in oaf-api#406. A85's body now refuses it.
2. **The revision is ``0003f``, not ``0004``**, for the reason 0003c gives: ``0004_orchestrator`` is
   this module's phase 2 landing in oaf-api's guard and still owes tables this revision does not
   write. The paired oaf-api change pins these grants at this revision.

Each grant on a definer is made by its owner, under ``SET ROLE`` for the length of the change, and
A85 is replaced as its owner, which keeps owner and grants (0003b, 0003d, 0003e).
"""

from alembic import op

revision = "0003f_consumers_login"
down_revision = "0003e_ledger_and_child_waits"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
DEFINER = SCHEMA + "_definer"
CONSUMERS = "oaf_orchestrator_consumers"
FILES_MAINTENANCE = "oaf_files_maintenance"

# A85, 0003c's body with the one login changed. Kept whole in one string literal, with a
# letters-only dollar tag, so oaf-api's chain generator can read it (see the package docstring).
ON_TENANT_LIFECYCLE = """
CREATE OR REPLACE FUNCTION m09_orchestrator.on_tenant_lifecycle(p_event uuid)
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
  -- The consumer's own maintenance login only: a suspended or deleted tenant's credentials are
  -- refused, so no tenant credential could apply these, and no other login may.
  IF session_user <> 'oaf_orchestrator_consumers' THEN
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

GRANTS: tuple[str, ...] = (
    f"GRANT USAGE ON SCHEMA {SCHEMA} TO {CONSUMERS}, {FILES_MAINTENANCE}",
    f"GRANT SELECT, UPDATE ON {SCHEMA}.lifecycle_cursor TO {CONSUMERS}",
)

OWNERS: tuple[str, ...] = (
    f"GRANT {DEFINER}, oaf_purge TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA {SCHEMA} TO {DEFINER}",
    f"SET ROLE {DEFINER}",
    ON_TENANT_LIFECYCLE,
    f"GRANT EXECUTE ON FUNCTION {SCHEMA}.on_tenant_lifecycle(uuid) TO {CONSUMERS}",
    "RESET ROLE",
    "SET ROLE oaf_purge",
    f"GRANT EXECUTE ON FUNCTION {SCHEMA}.purge_tenant_rows(uuid) TO {FILES_MAINTENANCE}",
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA {SCHEMA} FROM {DEFINER}",
    f"REVOKE {DEFINER}, oaf_purge FROM oaf_owner",
)


def upgrade() -> None:
    for statement in (*GRANTS, *OWNERS):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
