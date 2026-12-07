# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Run settings and the operator's run caps (oaf-orchestrator#60).

Contract M9 section 1 ``run_settings``, ``run_cap_default`` and ``run_cap_overrides``, and the four
operations of section 3 that read and write them (``getRunSettings``, ``updateRunSettings``,
``setDefaultRunCap``, ``setWorkspaceRunCap``):

* ``run_settings`` -- one row per tenant: the retention in days. ENABLE + FORCE row-level security
  with the one tenant wall, **less a delegation and a ``file_link``** from the start: section 3
  admits only a session or an API key here, and 0003g said the tables still to land owed the
  ``file_link`` clause. A tenant with no row is on the default, 30 days. The
  range, 1 to 365, is a ``CHECK`` as well as the service's refusal, so no path writes a value the
  contract forbids.
* ``run_cap_default`` -- installation scope, no tenant column: one row (a ``CHECK`` admits no
  second), seeded with the contract's default, 10.
* ``run_cap_overrides`` -- installation scope: one row per tenant the operator has given its own
  cap. Its key is the tenant the operator names (ruling R9, the one tenant-id exception), so it
  sits outside the tenant wall: a tenant's credential is not what decides who writes it. A ``NULL``
  cap puts the tenant back on the installation default.

**Only an operator writes a cap, decided in the database.** ``run_caps_operator_only()`` is a
trigger function (not a definer: it has no ``SECURITY`` clause) on both cap tables, before every
``INSERT`` and ``UPDATE``: it raises ``42501`` unless the credential in scope is a live operator
session, as M01's A46 ``oaf.current_credential_is_operator()`` answers. It runs as the writing
login (``oaf_app``, which holds ``EXECUTE`` on A46), so no definer and no new owner is involved,
and a write that skipped the service's own check is still refused. ``DELETE`` is not a cap change
-- ``NULL`` is how the operator clears one -- and is left to the tenant purge alone: ``oaf_app``
holds no ``DELETE`` on either table.

``m09_orchestrator.purge_tenant_rows(uuid)`` is replaced in place to empty ``run_settings`` and the
purged tenant's ``run_cap_overrides`` row, so no row names a tenant after its grace-end purge.

**Rulings this revision states**, each repeated in the pull request:

1. **The revision is ``0003l``, not ``0004``**, for the reason 0003c gives: ``0004_orchestrator`` is
   this module's phase 2 landing in oaf-api's guard, where the remaining ``m09_orchestrator/phase2``
   pins (``steps``, ``run_inputs``, the outbox) become owed. The paired oaf-api change pins
   ``run_settings`` at this revision instead.
2. **No definer reads the caps yet.** ``oaf.claim_run()`` (A12) does not apply a per-tenant cap
   today; the fairness cap is its own change. So the definer owner gains nothing here.
"""

from alembic import op

revision = "0003l_run_settings_and_caps"
down_revision = "0003k_pending_created_by_user"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
NO_DELEGATION = "(SELECT oaf.current_credential_kind()) IS DISTINCT FROM 'delegation'"
NO_FILE_LINK = "(SELECT oaf.current_credential_kind()) IS DISTINCT FROM 'file_link'"
#: Contract M09 section 3 admits only a session or an API key to the run settings, so the wall
#: refuses a delegation as well as a file_link; the run tables' wall admits a delegation only
#: because their delegations are P5-10's and undecided.
SETTINGS_WALL = f"tenant_id = (SELECT oaf.current_tenant()) AND {NO_DELEGATION} AND {NO_FILE_LINK}"

#: Contract M9 *Phase 2 values* (P2-G12): retention 1 to 365 days; cap 1 to 1,000, default 10.
RETENTION_MIN, RETENTION_MAX = 1, 365
CAP_MIN, CAP_MAX, CAP_DEFAULT = 1, 1000, 10

# 0003e's list plus this revision's two tables. The purge empties each; the purge owner holds
# SELECT, DELETE on these and nothing else here.
PURGED_TABLES = (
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
    CREATE TABLE {SCHEMA}.run_settings (
        tenant_id uuid PRIMARY KEY,
        retention_days integer NOT NULL
            CHECK (retention_days BETWEEN {RETENTION_MIN} AND {RETENTION_MAX}),
        updated_at timestamptz NOT NULL DEFAULT now()
    )
    """,
    f"""
    CREATE TABLE {SCHEMA}.run_cap_default (
        id boolean PRIMARY KEY DEFAULT true CHECK (id),
        cap integer NOT NULL CHECK (cap BETWEEN {CAP_MIN} AND {CAP_MAX}),
        updated_at timestamptz NOT NULL DEFAULT now()
    )
    """,
    f"INSERT INTO {SCHEMA}.run_cap_default (id, cap) VALUES (true, {CAP_DEFAULT})",
    f"""
    CREATE TABLE {SCHEMA}.run_cap_overrides (
        tenant_id uuid PRIMARY KEY,
        cap integer CHECK (cap IS NULL OR cap BETWEEN {CAP_MIN} AND {CAP_MAX}),
        updated_at timestamptz NOT NULL DEFAULT now()
    )
    """,
)

WALLS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.run_settings ENABLE ROW LEVEL SECURITY",
    f"ALTER TABLE {SCHEMA}.run_settings FORCE ROW LEVEL SECURITY",
    f"CREATE POLICY tenant_wall ON {SCHEMA}.run_settings "
    f"USING ({SETTINGS_WALL}) WITH CHECK ({SETTINGS_WALL})",
)

# Not a definer: it runs as the login that writes, and asks M01's A46 about the credential that
# login's transaction is scoped to. Written without a SECURITY clause, in the form oaf-api's chain
# generator reads, so the guard pins its body by digest and pins both triggers that call it.
OPERATOR_ONLY = """
CREATE FUNCTION m09_orchestrator.run_caps_operator_only()
RETURNS trigger
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog AS $run_caps_operator_only$
BEGIN
  IF NOT COALESCE(oaf.current_credential_is_operator(), false) THEN
    RAISE EXCEPTION 'run caps: an operator session is required' USING ERRCODE = '42501';
  END IF;
  RETURN NEW;
END
$run_caps_operator_only$
"""

TRIGGERS: tuple[str, ...] = (
    OPERATOR_ONLY,
    f"REVOKE ALL ON FUNCTION {SCHEMA}.run_caps_operator_only() FROM PUBLIC",
    f"CREATE TRIGGER run_cap_default_operator_only BEFORE INSERT OR UPDATE "
    f"ON {SCHEMA}.run_cap_default FOR EACH ROW EXECUTE FUNCTION {SCHEMA}.run_caps_operator_only()",
    f"CREATE TRIGGER run_cap_overrides_operator_only BEFORE INSERT OR UPDATE "
    f"ON {SCHEMA}.run_cap_overrides FOR EACH ROW "
    f"EXECUTE FUNCTION {SCHEMA}.run_caps_operator_only()",
)

# The grace-end purge, replaced in place: 0003e's body with this revision's two tables first.
PURGE_TENANT_ROWS = """
CREATE OR REPLACE FUNCTION m09_orchestrator.purge_tenant_rows(p_tenant uuid)
RETURNS void
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $purge_tenant_rows$
BEGIN
  IF p_tenant IS NULL OR NOT COALESCE(oaf.tenant_purge_claimed(p_tenant), false) THEN
    RAISE EXCEPTION 'purge_tenant_rows: the purge is not claimed' USING ERRCODE = '42501';
  END IF;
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

GRANTS: tuple[str, ...] = (
    f"REVOKE ALL ON {SCHEMA}.run_settings, {SCHEMA}.run_cap_default, "
    f"{SCHEMA}.run_cap_overrides FROM PUBLIC",
    # The listener reads and writes its tenant's settings behind the wall.
    f"GRANT SELECT, INSERT, UPDATE ON {SCHEMA}.run_settings TO oaf_app",
    # The operator's two routes, behind the trigger. No DELETE: NULL clears an override.
    f"GRANT SELECT, UPDATE ON {SCHEMA}.run_cap_default TO oaf_app",
    f"GRANT SELECT, INSERT, UPDATE ON {SCHEMA}.run_cap_overrides TO oaf_app",
    # The purge owner: these two join its list.
    f"GRANT SELECT, DELETE ON {SCHEMA}.run_settings, {SCHEMA}.run_cap_overrides TO oaf_purge",
)

# The purge, replaced as its own owner, which keeps owner and grants (0003b, 0003d, 0003e).
OWNERS: tuple[str, ...] = (
    "GRANT oaf_purge TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA {SCHEMA} TO oaf_purge",
    "SET ROLE oaf_purge",
    PURGE_TENANT_ROWS,
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA {SCHEMA} FROM oaf_purge",
    "REVOKE oaf_purge FROM oaf_owner",
)


def upgrade() -> None:
    for statement in (*TABLES, *WALLS, *TRIGGERS, *GRANTS, *OWNERS):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
