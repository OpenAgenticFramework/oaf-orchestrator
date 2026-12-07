# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M9's run-event reader and event-job definers for the module event worker (oaf-orchestrator#51).

M13 raises ``workflow_failed`` when M9 writes ``run.run.failed`` for a workflow's run (contract M13
section 4 *Consumed*; oaf-api#423). The worker reaches an emitter's events only through that
emitter's own definers (rulings R33, R38), and M9 had none, so the alert could not fire. This
revision writes them.

**A76, ``m09_orchestrator.read_run_events(bigint, integer)``** -- the events after a transaction
cursor, **whole finished transactions only** (contracts README A76, amended 2026-11-14), as
``(xact, event_id, event_type, subject_id)``:

* ``subject_id`` is the one fact M13's consumer needs from the event (oaf-api#423 ruling 1): the
  failed run's workflow id, only for ``run.run.failed`` of a run whose ``definition_kind`` is
  ``workflow`` and whose ``definition_id`` is a workflow id (``wf_`` and 32 lowercase hex digits).
  NULL for every other type and every other run. ``run.run.failed``'s stored payload does not carry
  the definition (M9 writes the run id and a reason), so the id is read from the run's own row:
  ``definition_kind`` and ``definition_id``, joined on ``(tenant_id, id)``.
* Never a payload, an actor or a time. The payload column is not read at all.
* ``p_after`` is the ``xact`` the previous read returned (0 to start); out-of-range arguments are
  clamped, as M3's and M18's readers do.

**``xact`` on ``run_events``.** The table had no installation-wide order: ``seq`` is per run. The
commit-safe shape needs the inserting transaction's id, so the column, its stamping trigger and
its index are added here exactly as M3's ``0018_outbox_secret_ids`` added them to M3's outbox
(the trigger sets it on insert whatever the writer supplied and refuses a change). Existing rows
take this migration's transaction id, by ``ALTER COLUMN ... TYPE ... USING``, so the forced tenant
wall does not filter the rewrite; a consumer starting at 0 reads them once.

**A77, ``m09_orchestrator.enqueue_event_job(uuid, text)``** -- one ``job`` per consumer and event,
the tenant taken from M9's own event row and handed to M1's ``oaf.enqueue_event_job_row`` (A92),
never from the caller. An event id is unique per tenant only; an id held by two tenants' rows is
refused rather than resolved to either.

**Who may call them.** ``oaf_worker`` only -- the module event worker's login. ``EXECUTE`` is
granted to it alone, and each body refuses every other ``session_user`` before reading anything,
so a tenant-facing login (``oaf_app``, ``oaf_auth``) cannot read the installation's run events
even if a grant were added by mistake.

**Owners and their reach.** The reader is owned by ``m09_orchestrator_run_events_reader``, which
bypasses the wall (it reads every tenant's events with no tenant credential) and so is bounded by
its grants. From this revision those are column grants wherever it reads tenant rows:

* on ``run_events``, 0001's table-wide ``SELECT`` is revoked and replaced by the six columns the
  body reads -- ``tenant_id``, ``run_id``, ``seq``, ``id``, ``type``, ``xact`` -- so the owner
  cannot read a payload, an actor or a time even if a later body asked for one;
* on ``runs``, four columns -- ``tenant_id``, ``id``, ``definition_kind``, ``definition_id`` --
  never the whole row;
* ``event_epoch`` (0001) is unchanged: one installation number, no tenant data.

The event-job definer is owned by ``m09_orchestrator_event_jobs``, with ``SELECT (tenant_id,
id)`` on ``run_events`` and nothing else here; its ``EXECUTE`` on A92 and ``USAGE`` on schema
``oaf`` are M1's to grant (oaf-api's paired change, ``m01_identity/0034``).

The role names are built from the schema name, because the database-access lint reads every name
in the file and would take the literal ``<schema>_<role>`` for a schema of that name.
"""

from alembic import op

revision = "0003i_run_events_reader"
down_revision = "0003h_triggered_starts"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
# Built, not written: see the module docstring.
READER = SCHEMA + "_run_events_reader"
EVENT_JOBS = SCHEMA + "_event_jobs"
#: The one login that may call either definer.
WORKER = "oaf_worker"

READ_SIG = f"{SCHEMA}.read_run_events(bigint, integer)"
ENQUEUE_SIG = f"{SCHEMA}.enqueue_event_job(uuid, text)"

#: The columns of ``runs`` the reader may read: the join key and the definition reference.
READER_RUN_COLUMNS = ("tenant_id", "id", "definition_kind", "definition_id")
#: The columns of ``run_events`` the reader may read: ids, type, the transaction id and the order
#: and join columns. Never ``payload``, ``actor_*`` or ``time``.
READER_EVENT_COLUMNS = ("tenant_id", "run_id", "seq", "id", "type", "xact")

# The inserting transaction's id, whatever the writer supplied, and never changed afterwards (as
# M3's 0018): a DEFAULT alone would let a writer holding INSERT put a committed event behind every
# cursor. Not a definer: it runs as the inserting role and touches only the new row.
STAMP = (
    """CREATE FUNCTION m09_orchestrator.run_events_stamp_xact() RETURNS trigger
LANGUAGE plpgsql VOLATILE SET search_path = pg_catalog AS $run_events_stamp_xact$
BEGIN
  IF TG_OP = 'UPDATE' THEN
    IF NEW.xact IS DISTINCT FROM OLD.xact THEN
      RAISE EXCEPTION 'run_events: xact cannot change' USING ERRCODE = '42501';
    END IF;
    RETURN NEW;
  END IF;
  NEW.xact := pg_current_xact_id();
  RETURN NEW;
END
$run_events_stamp_xact$""",
    f"REVOKE EXECUTE ON FUNCTION {SCHEMA}.run_events_stamp_xact() FROM PUBLIC",
    f"CREATE TRIGGER run_events_stamp_xact BEFORE INSERT OR UPDATE OF xact ON {SCHEMA}.run_events "
    "FOR EACH ROW EXECUTE FUNCTION m09_orchestrator.run_events_stamp_xact()",
)

TABLE = (
    f"ALTER TABLE {SCHEMA}.run_events ADD COLUMN xact xid8",
    f"ALTER TABLE {SCHEMA}.run_events ALTER COLUMN xact TYPE xid8 USING pg_current_xact_id()",
    f"ALTER TABLE {SCHEMA}.run_events ALTER COLUMN xact SET DEFAULT pg_current_xact_id()",
    f"ALTER TABLE {SCHEMA}.run_events ALTER COLUMN xact SET NOT NULL",
    *STAMP,
    # The reader's order, and A77's lookup by event id alone.
    f"CREATE INDEX run_events_xact ON {SCHEMA}.run_events (xact, tenant_id, run_id, seq)",
    f"CREATE INDEX run_events_id ON {SCHEMA}.run_events (id)",
)

# A76 (rulings R10, R33, R38; oaf-api#423 ruling 1). See the module docstring.
READ_RUN_EVENTS = """
CREATE FUNCTION m09_orchestrator.read_run_events(p_after bigint, p_limit integer)
RETURNS TABLE (xact bigint, event_id uuid, event_type text, subject_id text)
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
                THEN r.definition_id END
      FROM m09_orchestrator.run_events e
      LEFT JOIN m09_orchestrator.runs r ON r.tenant_id = e.tenant_id AND r.id = e.run_id
     WHERE e.xact > after_xact AND e.xact <= last_xact
     ORDER BY e.xact, e.tenant_id, e.run_id, e.seq;
END
$read_run_events$"""

# A77 (R33, R38): the tenant from M9's own event row, never from the caller.
ENQUEUE_EVENT_JOB = """
CREATE FUNCTION m09_orchestrator.enqueue_event_job(p_event uuid, p_consumer text)
RETURNS uuid
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog AS $enqueue_event_job$
DECLARE
  event_tenant uuid;
BEGIN
  IF session_user <> 'oaf_worker' THEN
    RAISE EXCEPTION 'enqueue_event_job: the module event worker only' USING ERRCODE = '42501';
  END IF;
  BEGIN
    SELECT e.tenant_id INTO STRICT event_tenant
      FROM m09_orchestrator.run_events e WHERE e.id = p_event;
  EXCEPTION
    WHEN no_data_found THEN
      RAISE EXCEPTION 'enqueue_event_job: no such event' USING ERRCODE = 'P0002';
    WHEN too_many_rows THEN
      RAISE EXCEPTION 'enqueue_event_job: that event id is not unique' USING ERRCODE = '42501';
  END;
  RETURN oaf.enqueue_event_job_row(event_tenant, p_consumer, p_event);
END
$enqueue_event_job$"""

GRANTS: tuple[str, ...] = (
    f"REVOKE EXECUTE ON FUNCTION {READ_SIG} FROM PUBLIC",
    f"REVOKE EXECUTE ON FUNCTION {ENQUEUE_SIG} FROM PUBLIC",
    f"GRANT EXECUTE ON FUNCTION {READ_SIG} TO {WORKER}",
    f"GRANT EXECUTE ON FUNCTION {ENQUEUE_SIG} TO {WORKER}",
    # The reader bypasses the wall, so its reads are column grants: 0001's table-wide grant on the
    # event store is narrowed to the columns the body reads, and four columns of ``runs``.
    f"REVOKE SELECT ON {SCHEMA}.run_events FROM {READER}",
    f"GRANT SELECT ({', '.join(READER_EVENT_COLUMNS)}) ON {SCHEMA}.run_events TO {READER}",
    f"GRANT SELECT ({', '.join(READER_RUN_COLUMNS)}) ON {SCHEMA}.runs TO {READER}",
    f"GRANT USAGE ON SCHEMA {SCHEMA} TO {EVENT_JOBS}",
    f"GRANT SELECT (tenant_id, id) ON {SCHEMA}.run_events TO {EVENT_JOBS}",
)

# The momentary grant (oaf-api#21), as 0002 and 0003h take it: oaf_owner may hand an object only to
# a role it can SET ROLE to, and that role may own a function in this schema only while it may
# create here. Both are given back.
OWNERS: tuple[str, ...] = (
    f"GRANT {READER}, {EVENT_JOBS} TO oaf_owner WITH INHERIT FALSE, SET TRUE",
    f"GRANT CREATE ON SCHEMA {SCHEMA} TO {READER}, {EVENT_JOBS}",
    f"ALTER FUNCTION {READ_SIG} OWNER TO {READER}",
    f"ALTER FUNCTION {ENQUEUE_SIG} OWNER TO {EVENT_JOBS}",
    f"REVOKE CREATE ON SCHEMA {SCHEMA} FROM {READER}, {EVENT_JOBS}",
    f"REVOKE {READER}, {EVENT_JOBS} FROM oaf_owner",
)


def upgrade() -> None:
    for statement in (*TABLE, READ_RUN_EVENTS, ENQUEUE_EVENT_JOB, *GRANTS, *OWNERS):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
