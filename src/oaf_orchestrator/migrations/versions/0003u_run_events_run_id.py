# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M9's run-event reader names a lifecycle event's run and the run's kind (oaf-orchestrator#87).

M15 closes an assistant conversation when its run ends: its ``run.run.*`` job (oaf-api#484)
consumes ``run.run.succeeded``, ``run.run.failed``, ``run.run.cancelled`` and ``run.run.timed_out``
of an assistant run (contract M15 section 4 *Consumed*). The module event worker reaches M9's events
only through A76 (rulings R33, R38), and 0003i's A76 returned no run, so the job could not say which
conversation to close, or whether the run was an assistant's at all.

Contract M9 section 1 already says what M9's event readers return: "ids, types, ``run_id`` and run
kind after a cursor, never a payload". This revision makes A76 say it too.

**A76, ``m09_orchestrator.read_run_events(bigint, integer)``** -- replaced. Still whole finished
transactions only (0003i), now returning ``(xact, event_id, event_type, subject_id, run_id,
run_kind)``:

* ``subject_id`` is unchanged: the failed run's workflow id, for ``run.run.failed`` of a workflow's
  run (oaf-api#423 ruling 1), NULL otherwise.
* ``run_id`` is the event row's own ``run_id`` column, for a **run lifecycle event** (type
  ``run.run.*``), NULL for every other type. It is the row's, so it is always the event's own
  tenant's run, and it is there even when the run row is gone.
* ``run_kind`` is that run's ``definition_kind`` (``agent``, ``workflow``, ``quick_agent``,
  ``diagnostic``, ``assistant``, ``system``: the contract's ``DefinitionKind``, which is what the
  run API calls a run's kind), for a lifecycle event, read from the run row joined on **both**
  ``tenant_id`` and ``id``, so an id two tenants hold is never resolved to the other tenant's run.
  NULL for every other type and when the run row is gone.
* Never a payload, an actor or a time: the payload column is still not read at all.

**No grant widens.** The owner, ``m09_orchestrator_run_events_reader``, already reads
``run_events.run_id`` and ``runs.definition_kind`` (0003i's column grants); nothing else is read.

It is dropped and created again by its owner, under the momentary grant (oaf-api#21), because its
result type changes and ``CREATE OR REPLACE`` cannot change one -- as M11's ``0004`` and M3's
``0018`` did. The drop takes ``EXECUTE`` with it, so it is given back exactly as 0003i gave it:
``oaf_worker`` alone, and the body still refuses every other ``session_user`` before reading.

**oaf-api's paired change.** oaf-api's guard pins A76's body and its result
(``pg_get_function_result``) at 0003i; the pin moves to this revision, with 0003i's body and
result still owed until it has run. oaf-api's ``OrchestratorEventSource`` selects its columns by
name, so it reads this reader unchanged until it asks for the two new ones.
The revision is ``0003u``, not ``0004``, for the reason 0003c gives.
"""

from alembic import op

revision = "0003u_run_events_run_id"
down_revision = "0003t_pending_action_binding"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
# Built, not written: see 0003i's docstring.
READER = SCHEMA + "_run_events_reader"
#: The one login that may call the reader.
WORKER = "oaf_worker"

READ_SIG = f"{SCHEMA}.read_run_events(bigint, integer)"

# A76 (rulings R10, R33, R38; oaf-api#423 ruling 1; oaf-orchestrator#87). See the docstring.
READ_RUN_EVENTS = """
CREATE FUNCTION m09_orchestrator.read_run_events(p_after bigint, p_limit integer)
RETURNS TABLE (xact bigint, event_id uuid, event_type text, subject_id text, run_id uuid,
               run_kind text)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $read_run_events$
DECLARE
  horizon xid8 := LEAST(pg_snapshot_xmin(pg_current_snapshot()), pg_current_xact_id_if_assigned());
  after_xact xid8 := GREATEST(COALESCE(p_after, 0), 0)::text::xid8;
  last_xact xid8;
BEGIN
  IF session_user <> 'oaf_worker' THEN
    RAISE EXCEPTION 'read_run_events: the module event worker only' USING ERRCODE = '42501';
  END IF;
  SELECT max(w.xact) INTO last_xact
    FROM (SELECT e.xact FROM m09_orchestrator.run_events e
           WHERE e.xact > after_xact AND e.xact < horizon
           ORDER BY e.xact, e.tenant_id, e.run_id, e.seq
           LIMIT LEAST(GREATEST(COALESCE(p_limit, 100), 1), 1000)) w;
  RETURN QUERY
    SELECT e.xact::text::bigint, e.id, e.type,
           CASE WHEN e.type = 'run.run.failed' AND r.definition_kind = 'workflow'
                     AND r.definition_id ~ '^wf_[0-9a-f]{32}$'
                THEN r.definition_id END,
           CASE WHEN e.type LIKE 'run.run.%' THEN e.run_id END,
           CASE WHEN e.type LIKE 'run.run.%' THEN r.definition_kind END
      FROM m09_orchestrator.run_events e
      LEFT JOIN m09_orchestrator.runs r ON r.tenant_id = e.tenant_id AND r.id = e.run_id
     WHERE e.xact > after_xact AND e.xact <= last_xact
     ORDER BY e.xact, e.tenant_id, e.run_id, e.seq;
END
$read_run_events$"""

# By its owner, under the momentary grant (oaf-api#21), taken for the change and given back.
STATEMENTS: tuple[str, ...] = (
    f"GRANT {READER} TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA {SCHEMA} TO {READER}",
    f"SET ROLE {READER}",
    f"DROP FUNCTION {READ_SIG}",
    READ_RUN_EVENTS,
    f"REVOKE EXECUTE ON FUNCTION {READ_SIG} FROM PUBLIC",
    # As 0003i granted it; the body refuses every other login.
    f"GRANT EXECUTE ON FUNCTION {READ_SIG} TO {WORKER}",
    "RESET ROLE",
    f"REVOKE CREATE ON SCHEMA {SCHEMA} FROM {READER}",
    f"REVOKE {READER} FROM oaf_owner",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
