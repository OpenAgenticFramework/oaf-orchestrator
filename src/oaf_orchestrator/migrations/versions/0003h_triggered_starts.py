# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Triggered starts: A101 and the two indexes ``start_triggered_run`` reads (oaf-orchestrator#48).

**A101, ``m09_orchestrator.run_committed(uuid)``** (contract M9 section 1 and *Triggered starts*,
fix round 4, minor m4-1). M11's ``oaf.firing_outcome`` asks it, by name, whether the run with a
firing's pre-allocated id exists. It answers a boolean and no tenant data, and it takes no tenant
credential: ``oaf.firing_outcome`` runs keyed on the firing row, after it has revoked every
credential of that firing. Its signature is the one oaf-triggers' stand-in already pins
(``p_run uuid``, ``RETURNS boolean``, ``STABLE SECURITY DEFINER``); its body is plpgsql, as
oaf-api's guard requires of every definer, where the stand-in's is SQL.

* **Owner** ``m09_orchestrator_run_check``, a minimal M9 role with ``SELECT (id)`` on ``runs`` and
  nothing else. **It must bypass row-level security**, for the reason 0001 gives for the definer
  owner: with no tenant credential in scope ``oaf.current_tenant()`` is NULL, the wall matches no
  row, and the function would answer ``false`` for every run that committed -- M11 would then
  record ``abandoned`` and reopen a firing whose run exists, which is a second run for one
  delivery. A check whose failure mode is silence. ``tests/db/test_triggered.py`` asserts the
  attribute and the cross-tenant answer, so a bootstrap without it is a red test. Its one grant
  bounds it.
* **Executable** only by ``m11_triggers_definer`` (the owner of ``oaf.firing_outcome``), which also
  gets ``USAGE`` on this schema so it can name the function. Nobody else: ``PUBLIC`` loses the
  default ``EXECUTE``.

**The two indexes** are ``start_triggered_run``'s:

* ``runs_one_run_per_firing``: one run per (tenant, trigger, firing key). The service already
  answers a repeated firing with its first run under the trigger's lock; the index is the backstop
  that makes a second run for one firing impossible rather than merely unlikely.
* ``runs_live_by_trigger``: the trigger's non-terminal runs, which the ``max_running`` count reads.

**This revision is M9's phase 2 landing.** A101 is a phase 2 pin in oaf-api's guard (its owner
and its one grantee are phase 2 roles), and the guard refuses a phase 2 object of a module that has
not reached its landing revision. The landing was reserved as ``0004_orchestrator`` and never
written; the paired oaf-api change names this revision instead, pins A101 here and makes its owner
``BYPASSRLS``. M9's phase 2 tables (``steps``, ``run_inputs``, ``run_settings``, ``outbox``) still
owe their own migrations, with the file_link clause on their walls (0003g). No table or wall
changes here.

The role names are built from the schema names, because the database-access lint reads every name
in the file and would take a literal ``<schema>_definer`` for a schema of that name.
"""

from alembic import op

revision = "0003h_triggered_starts"
down_revision = "0003g_no_file_link_walls"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
# Built, not written: see the module docstring.
RUN_CHECK = SCHEMA + "_run_check"
FIRING_OUTCOME_OWNER = "m11_triggers" + "_definer"

SIGNATURE = f"{SCHEMA}.run_committed(uuid)"

# A101. ``EXISTS`` is never NULL, so a NULL id answers false rather than NULL. The id is unique
# per tenant only (the key is (tenant_id, id)); M11 pre-allocates it as a random uuid, so the
# question "does a run with this id exist" has one answer across the installation. plpgsql, as
# oaf-api's guard requires of every definer.
RUN_COMMITTED = """CREATE FUNCTION m09_orchestrator.run_committed(p_run uuid) RETURNS boolean
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $run_committed$
BEGIN
  RETURN EXISTS (SELECT 1 FROM m09_orchestrator.runs r WHERE r.id = p_run);
END
$run_committed$"""

INDEXES: tuple[str, ...] = (
    f"""CREATE UNIQUE INDEX runs_one_run_per_firing ON {SCHEMA}.runs
        (tenant_id, (trigger ->> 'id'), (trigger ->> 'firing_key'))
        WHERE trigger IS NOT NULL""",
    f"""CREATE INDEX runs_live_by_trigger ON {SCHEMA}.runs (tenant_id, (trigger ->> 'id'))
        WHERE trigger IS NOT NULL AND status IN ('queued', 'starting', 'running', 'waiting')""",
)

GRANTS: tuple[str, ...] = (
    f"REVOKE EXECUTE ON FUNCTION {SIGNATURE} FROM PUBLIC",
    f"GRANT USAGE ON SCHEMA {SCHEMA} TO {RUN_CHECK}",
    # The one column A101 reads. It bypasses the wall, so a table-level SELECT would read every
    # tenant's runs whole; the column grant is the whole of its least privilege.
    f"GRANT SELECT (id) ON {SCHEMA}.runs TO {RUN_CHECK}",
    f"GRANT USAGE ON SCHEMA {SCHEMA} TO {FIRING_OUTCOME_OWNER}",
    f"GRANT EXECUTE ON FUNCTION {SIGNATURE} TO {FIRING_OUTCOME_OWNER}",
)

# A migration can hand an object only to a role it can SET ROLE to, and a role can own a function
# in a schema only while it may create there: both are taken for the change and given back, as
# 0002 and 0003c do.
OWNERS: tuple[str, ...] = (
    f"GRANT {RUN_CHECK} TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA {SCHEMA} TO {RUN_CHECK}",
    f"ALTER FUNCTION {SIGNATURE} OWNER TO {RUN_CHECK}",
    f"REVOKE CREATE ON SCHEMA {SCHEMA} FROM {RUN_CHECK}",
    f"REVOKE {RUN_CHECK} FROM oaf_owner",
)


def upgrade() -> None:
    for statement in (*INDEXES, RUN_COMMITTED, *GRANTS, *OWNERS):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
