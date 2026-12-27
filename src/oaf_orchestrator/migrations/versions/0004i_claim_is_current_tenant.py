# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M9: ``oaf.claim_is_current`` (A20) answers a caller with a tenant credential about that tenant's
runs only (oaf-orchestrator#30).

A20 is granted to ``oaf_app``, the login a tenant's own request and the internal listener share
(ADR 0020), and its body named no tenant. **Nothing reached it that way**: its one caller is the
listener, which holds no tenant credential. So this closes no live hole. It keeps the rule in the
function, where it held only because of how the callers are declared.

* **With a tenant credential in scope** (``oaf.current_tenant()`` is not NULL) the run must be that
  tenant's. Another tenant's run answers false, as a run that does not exist does.
* **With none**, the answer is 0003n's, for any run: the runner's box sweeper asks through the
  listener and holds no credential.

There is no ``session_user`` check, as ``oaf.renew_run_lease`` has: both logins are meant to call
this one, so it would refuse nobody.

``CREATE OR REPLACE`` keeps the owner, the grants and the volatility. The owner calls
``oaf.current_tenant()``, so it needs ``EXECUTE`` on it, which oaf-api's chain grants
(``oaf/0035_orchestrator_definer_tenant``): the function is that chain's. oaf-api migrates first,
and its guard refuses this revision until its pins name it.

Forward only, as every revision is (ADR 0010 point 9).
"""

from alembic import op

revision = "0004i_claim_is_current_tenant"
down_revision = "0004h_narrow_bypass_reads"
branch_labels = None
depends_on = None

# Built, not written: see 0001's module docstring.
DEFINER = "m09_orchestrator" + "_definer"

# 0003n's body, with the tenant's branch first.
CLAIM_IS_CURRENT = """
CREATE OR REPLACE FUNCTION oaf.claim_is_current(p_run uuid, p_fencing bigint)
RETURNS boolean
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $claim_is_current$
DECLARE
  v_tenant uuid := oaf.current_tenant();
BEGIN
  -- No caller reaches this branch today: it closes no live hole. It is here so that a tenant's
  -- request that ever does is answered about its own runs, whatever its caller declares.
  IF v_tenant IS NOT NULL THEN
    RETURN EXISTS (
      SELECT 1
        FROM m09_orchestrator.runs AS r
       WHERE r.tenant_id = v_tenant
         AND r.id = p_run
         AND r.fencing = p_fencing
         AND r.status IN ('starting', 'running', 'waiting')
         AND r.lease_expires_at > clock_timestamp()
    );
  END IF;
  -- No tenant credential: the internal listener, asked by the runner's box sweeper (ADR 0020).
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

DEFINERS = (CLAIM_IS_CURRENT,)

# Replaced as its owner, which ``CREATE OR REPLACE`` requires (0003b, 0003n).
STATEMENTS: tuple[str, ...] = (
    f"GRANT {DEFINER} TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA oaf TO {DEFINER}",
    f"SET ROLE {DEFINER}",
    CLAIM_IS_CURRENT,
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA oaf FROM {DEFINER}",
    f"REVOKE {DEFINER} FROM oaf_owner",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
