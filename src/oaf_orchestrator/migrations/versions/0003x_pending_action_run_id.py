# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``oaf.pending_action_binding(uuid)`` answers the action's run as well (oaf-kernel#231).

M13's ``notify_pending_action`` is sent by the orchestrator under the run that owns the pending
action, and only that run may have it sent (contract M13 section 2, amended 2026-11-19; M09
amendment 2). M13 cannot read this schema, so the check is made where this binding is already
read: in M1's ``oaf.mint_approval_link``, which compares the notifying run credential's run with
the run this binding now answers. Without it, any run of the tenant could have links minted and
sent for any open action of that tenant.

**The binding, replaced.** 0003t's body with one change: a fifth column, ``run_id``, the row's own
``pending_actions.run_id`` -- the run the action holds, or NULL for an action with no run (an
``assistant_change`` a person created, or a person's form), which no run therefore owns. It is
the row's, never ``created_by_run``: a human node of a workflow run, and an agent's tool approval,
both hold the run that waits on the answer, which is the run the orchestrator notifies under.
The other four columns, the unique-id refusal and the one table read are unchanged.

It is dropped and created again by its owner, under the momentary grant (oaf-api#21), because its
result type changes and ``CREATE OR REPLACE`` cannot change one -- as 0003u did for A76. The drop
takes ``EXECUTE`` with it, so it is given back exactly as 0003t gave it: ``oaf_minting`` alone.
M1's two definers name the binding in ``plpgsql`` bodies, which hold no dependency on it, so the
drop needs no cascade and leaves them in place.

**No grant widens.** The owner already holds ``SELECT`` on ``pending_actions`` (0003d), which
covers ``run_id``.

**oaf-api's paired change.** oaf-api's guard pins this binding's body and result at 0003t; the pin
moves to this revision, and M1's mint compares ``run_id`` for a ``run`` caller. Until oaf-api reads
it, nothing reads the fifth column; the mint's own reads select their columns by name.

The revision is ``0003x``: main is at 0003w and no open pull request holds a later number. It is
not ``0004`` for the reason 0003c gives.
"""

from alembic import op

revision = "0003x_pending_action_run_id"
down_revision = "0003w_workflow_children_events"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
# Built, not written: see 0003t's docstring.
DEFINER = SCHEMA + "_definer"
#: The one role that may call it: M1's minting owner (oaf.mint_approval_link).
MINTING = "oaf_minting"

SIGNATURE = "oaf.pending_action_binding(uuid)"

# Kept whole in one string literal, with a letters-only dollar tag, so oaf-api's chain generator
# can read it. Every column reference is qualified.
BINDING = """
CREATE FUNCTION oaf.pending_action_binding(p_action uuid)
RETURNS TABLE (tenant_id uuid, status text, live boolean, created_by_subject uuid, run_id uuid)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $pending_action_binding$
DECLARE
  v_rows integer;
BEGIN
  IF p_action IS NULL THEN
    RETURN;
  END IF;
  -- The key is (tenant_id, id): an id two tenants hold names two actions, and this answers for
  -- neither (A77's rule). M1 reads the refusal as auth.forbidden.
  SELECT count(*) INTO v_rows
    FROM m09_orchestrator.pending_actions AS p
   WHERE p.id = p_action;
  IF v_rows > 1 THEN
    RAISE EXCEPTION 'pending_action_binding: that pending action id is not unique'
      USING ERRCODE = '42501';
  END IF;
  RETURN QUERY
    SELECT p.tenant_id,
           p.status,
           (p.deadline IS NULL OR p.deadline > now()),
           COALESCE(
             p.created_by_user,
             CASE WHEN p.created_by_subject ~ '^usr_[0-9a-f]{32}$'
                  THEN CAST(substring(p.created_by_subject FROM 5) AS uuid) END),
           p.run_id
      FROM m09_orchestrator.pending_actions AS p
     WHERE p.id = p_action;
END
$pending_action_binding$
"""

# The hand-over (oaf-api#21), as 0003t takes it: oaf_owner may hand an object only to a role it
# can SET ROLE to, and that role may create in schema oaf only while it holds CREATE there. Both
# are given back.
OWNED: tuple[str, ...] = (
    f"GRANT {DEFINER} TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA oaf TO {DEFINER}",
    f"SET ROLE {DEFINER}",
    f"DROP FUNCTION {SIGNATURE}",
    BINDING,
    f"REVOKE EXECUTE ON FUNCTION {SIGNATURE} FROM PUBLIC",
    f"GRANT EXECUTE ON FUNCTION {SIGNATURE} TO {MINTING}",
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA oaf FROM {DEFINER}",
    f"REVOKE {DEFINER} FROM oaf_owner",
)


def upgrade() -> None:
    for statement in OWNED:
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
