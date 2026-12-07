# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``oaf.pending_action_binding(uuid)``: what M1 reads before it mints an approval link (#93).

M1 mints an ``approval_link`` only for a pending action that is unanswered, still live and in the
caller's own tenant, and only for a recipient who may answer it -- and it refuses a link once the
action has been answered (oaf-api#495). M1 cannot read ``m09_orchestrator.pending_actions``,
because a module never reads another module's schema, so it asks an M9-owned binding definer in
``oaf``, the shape M11's ``oaf.firing_binding`` and M5's ``oaf.oauth_flow_binding`` already have.
Until this exists every mint is refused (fail closed) and a chat or email approval carries no link.

**The definer** returns one row for ``p_action``, or none, and reads ``pending_actions`` and
nothing else:

* ``tenant_id`` -- the action's tenant. The definer takes **no** tenant argument and applies no
  tenant wall of its own: its owner bypasses the wall (0001), and M1 compares this value with its
  caller's credential. Handing M1 a tenant to compare is the whole point; answering "yes" for a
  tenant M1 did not ask about is M1's refusal to make, with the tenant in front of it.
* ``status`` -- **the row's own status word**, unmapped: ``open`` while unanswered, then
  ``approved``, ``rejected``, ``expired`` or ``cancelled`` (0003d's check, and the kernel's
  ``PendingActionStatus``). M9 has no ``pending`` or ``submitted`` status; ``open`` is the one a
  link may be minted for, and a mapping here would hide that from the caller comparing it.
* ``live`` -- ``deadline IS NULL OR deadline > now()``. A passed deadline whose outcome A15 has
  not applied yet still reads ``open``, and M9's own answer path refuses it
  (``pending_action.expired``), so a link minted on the status alone would be a link that cannot
  be used.
* ``created_by_subject`` -- the creating **person**'s user uuid, or NULL. It is NULL for a run
  creator (which names no person) and for a credential with nobody behind it (a delegation, a
  buyer's first key). It is read from ``created_by_user``, A170's answer stored at creation
  (0003k), and where that is NULL from ``created_by_subject`` when that names a user, which is the
  same pair M9's own answer path compares (``pending/service.py``): a person never answers an
  action they created, so a link minted for the creator would be refused at answer time. Reading
  only one of the two would hand M1 a link M9 then declines.

**An id two tenants share is refused**, rather than resolved to either, as A77 refuses one: the
primary key is ``(tenant_id, id)``, so an id is unique per tenant only, and a binding that
returned two rows would have M1 compare whichever came first. The error reaches M1 as a refusal
(``auth.forbidden``), which is the direction a doubt must fail in.

**``pending_actions_id``**, the index this lookup needs. The primary key leads on ``tenant_id``
and the binding has no tenant to give it, so without this every mint reads the table end to end --
and a seq scan on a small table is invisible until the table is not small. 0003i added
``run_events_id`` for A77 for the same reason. It is created by the migrating owner, which owns
the table, rather than inside the ``SET ROLE`` below.

**Who may call it.** ``EXECUTE`` is revoked from ``PUBLIC`` and granted to ``oaf_minting`` alone --
the owner of ``oaf.mint_approval_link`` and ``oaf.current_approval_link()``. That grant is the
gate, so the body has no ``session_user`` check: a mint runs under the API's own login
(``oaf_app``) and ``EXECUTE`` is checked against ``current_user``, which inside M1's minting
definer is ``oaf_minting``. A ``session_user`` gate of the kind A15 and A76 carry would refuse
every real caller.

**Owner:** this schema's definer owner, which already holds ``SELECT`` on ``pending_actions``
(0003d, for A15) and needs no new grant. Created under ``SET ROLE`` to that owner with the
momentary ``CREATE`` on schema ``oaf`` (oaf-api#21), as 0003c, 0003d and 0003i take it.

The revision is ``0003t``, not ``0004``, for the reason 0003c gives: oaf-api's guard names
``0004_orchestrator`` as this module's phase 2 landing, where every ``m09_orchestrator/phase2``
pin becomes owed, and this revision delivers one definer and none of the rest. **The guard's
external pin for it lands with this ticket**: until oaf-api regenerates
``db/guard/external/m09_orchestrator.json`` from this revision and publishes an image,
``scripts/db_setup.sh`` stops at the post-upgrade guard, which is the point of that check.

This file names only ``m09_orchestrator`` and ``oaf``; the definer owner's name is built from the
schema name, because the database-access lint reads every name in the file and would take the
literal ``<schema>_definer`` for a schema of that name.
"""

from alembic import op

revision = "0003t_pending_action_binding"
down_revision = "0003s_workflow_timer_waits"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
# Built, not written: see the module docstring.
DEFINER = SCHEMA + "_definer"
#: The one role that may call it: M1's minting owner (oaf.mint_approval_link).
MINTING = "oaf_minting"

SIGNATURE = "oaf.pending_action_binding(uuid)"

#: The binding's lookup: by the action id alone, with no tenant to lead the primary key.
INDEX = f"CREATE INDEX pending_actions_id ON {SCHEMA}.pending_actions (id)"

# Kept whole in one string literal, with a letters-only dollar tag, so oaf-api's chain generator
# can read it. Every column reference is qualified.
BINDING = """
CREATE FUNCTION oaf.pending_action_binding(p_action uuid)
RETURNS TABLE (tenant_id uuid, status text, live boolean, created_by_subject uuid)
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
                  THEN CAST(substring(p.created_by_subject FROM 5) AS uuid) END)
      FROM m09_orchestrator.pending_actions AS p
     WHERE p.id = p_action;
END
$pending_action_binding$
"""

# The hand-over (oaf-api#21): oaf_owner may hand an object only to a role it can SET ROLE to, and
# that role may own a function in schema oaf only while it may create there. Both are given back.
OWNED: tuple[str, ...] = (
    f"GRANT {DEFINER} TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA oaf TO {DEFINER}",
    f"SET ROLE {DEFINER}",
    BINDING,
    f"REVOKE EXECUTE ON FUNCTION {SIGNATURE} FROM PUBLIC",
    f"GRANT EXECUTE ON FUNCTION {SIGNATURE} TO {MINTING}",
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA oaf FROM {DEFINER}",
    f"REVOKE {DEFINER} FROM oaf_owner",
)


def upgrade() -> None:
    for statement in (INDEX, *OWNED):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
