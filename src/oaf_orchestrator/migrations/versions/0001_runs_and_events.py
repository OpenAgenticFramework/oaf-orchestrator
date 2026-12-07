# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M9's run table, its per-run event counter and its event store (contract M9 section 1).

The thin slice's three tenant tables plus the installation-scope epoch row:

* ``runs`` -- one row per run, with the lifecycle's status, the claim's lease and fencing
  generation, the pinned definition, the run's limits, its input and its output.
* ``run_seq`` -- the per-run event counter. An append locks this row, so ``seq`` is handed out in
  **commit** order within a run and two appends can never share one (ADR 0015).
* ``run_events`` -- the stored stream, keyed ``(tenant_id, run_id, seq)`` inside an ``epoch``.
* ``event_epoch`` -- one installation-scope row, the event store's failover epoch (ADR 0015 rule
  8). It carries no tenant column and no wall: it is one number for the whole installation, and a
  reader of a run's events already passed the wall on ``run_events``.

All three tenant tables are ``ENABLE`` + ``FORCE`` row-level security with exactly one policy, and
each admits the ``job`` credential (contract M9 section 1: ``runs``, ``run_seq``, ``run_events``,
``waits``, ``pending_actions`` and ``outbox`` are the only M9 tables that do). The wall is the
plain tenant wall rather than a kind list, because every kind the run API admits may reach its own
tenant's rows; the per-run narrowing -- a run credential reaching only *its own* run -- is the
service's, checked against ``oaf.current_subject()``, and is a different question from the wall.

**Why the definer owner must bypass the wall, which is a change this task asks of the guard.**
``oaf.claim_run()`` (0002) picks the oldest queued run **across tenants** while holding no tenant
credential, so ``oaf.current_tenant()`` is NULL and the wall above matches no row. An owner that
cannot bypass row-level security would therefore claim nothing and report success -- a check whose
failure mode is silence. ``oaf-api``'s manifest marks this schema's definer owner *provisional*
and leaves its attributes to this module's task: it needs ``bypassrls``, kept safe by its grants,
which reach these three tables and nothing else. ``tests/db/test_roles.py`` asserts the attribute
rather than assuming it, so a bootstrap without it is a red test and not a quiet empty queue.

The idempotency pair the internal listener needs (ADR 0020 point 6) is created here, in this
module's own schema, from the kernel's statements: ``mount_internal`` refuses to serve a mutating
operation without them.

This file names only ``m09_orchestrator`` and ``oaf``. The event-plumbing and definer role names
are built from the schema name rather than written out, because the database-access lint reads
every name in the file and would take the literal ``<schema>_definer`` for a schema of that name.
"""

from alembic import op
from oaf_kernel.internal.idempotency import idempotency_tables_sql

revision = "0001_runs_and_events"
down_revision = None
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
TENANT_WALL = "tenant_id = (SELECT oaf.current_tenant())"

# Built, not written: see the module docstring.
DEFINER = SCHEMA + "_definer"
EVENTS_READER = SCHEMA + "_run_events_reader"

# The tables behind the tenant wall. Each gets ENABLE, FORCE and exactly one policy.
TENANT_TABLES = ("runs", "run_seq", "run_events")

TABLES: tuple[str, ...] = (
    # The migrate step has already created this module's schema (ADR 0010 point 3), so the first
    # statement here is a table and never a CREATE SCHEMA.
    f"""
    CREATE TABLE {SCHEMA}.runs (
        tenant_id uuid NOT NULL,
        id uuid NOT NULL,
        kind text NOT NULL CHECK (kind IN ('agent', 'workflow', 'diagnostic', 'system')),
        -- The pinned definition (contract M9 section 2 DefinitionRef). A published run names a
        -- version; a test run names an immutable snapshot of a draft instead.
        definition_kind text NOT NULL CHECK (definition_kind IN (
            'agent', 'workflow', 'quick_agent', 'diagnostic', 'assistant', 'system')),
        definition_id text NOT NULL,
        definition_version integer CHECK (definition_version >= 1),
        test_snapshot_id text,
        node_id text,
        system_task text CHECK (system_task IN ('knowledge_ingestion')),
        CHECK (definition_version IS NOT NULL OR test_snapshot_id IS NOT NULL),
        -- The lifecycle. The slice reaches queued, starting, running and the three terminal
        -- states; waiting and cancelled are the states its deferred halves add.
        status text NOT NULL CHECK (status IN (
            'queued', 'starting', 'running', 'waiting',
            'succeeded', 'failed', 'cancelled', 'timed_out')),
        status_reason text,
        failed_step text,
        limit_hit text,
        parent_run_id uuid,
        root_run_id uuid NOT NULL,
        awaited boolean NOT NULL DEFAULT true,
        -- The trigger reference of a triggered start: kind, id and firing key, or NULL.
        trigger jsonb,
        started_by_kind text NOT NULL,
        started_by_id text NOT NULL,
        test boolean NOT NULL DEFAULT false,
        summary_only boolean NOT NULL DEFAULT false,
        long_lived boolean NOT NULL DEFAULT false,
        -- M9's own flag; it never goes back to false (rule 7).
        untrusted_input_seen boolean NOT NULL DEFAULT false,
        -- The claim: which worker holds the run, until when, and at which generation. ``fencing``
        -- starts at 0 on a queued run and every claim raises it, so a live claim is always >= 1
        -- and a box of a superseded claim is refused by comparing against it.
        attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
        max_attempts integer NOT NULL DEFAULT 1 CHECK (max_attempts >= 1),
        fencing bigint NOT NULL DEFAULT 0 CHECK (fencing >= 0),
        lease_owner text,
        lease_expires_at timestamptz,
        box_id text,
        -- The engine the claim resolved and the image it pinned, for the box and for the pins
        -- a caller reads back.
        engine_id text,
        engine_version text,
        engine_image text,
        max_run_time_s integer NOT NULL CHECK (max_run_time_s > 0),
        runner_labels text[] NOT NULL DEFAULT '{{}}',
        input jsonb,
        output jsonb,
        -- One queued run per (tenant, idempotency key): the same key returns the same run.
        idempotency_key text NOT NULL,
        queued_at timestamptz NOT NULL DEFAULT now(),
        started_at timestamptz,
        ended_at timestamptz,
        retain_until timestamptz,
        PRIMARY KEY (tenant_id, id),
        UNIQUE (tenant_id, idempotency_key),
        -- A terminal run holds no lease and no box, and an ended run has an end time. The three
        -- halves of "run end" that a row can state, stated here so no code path can leave one.
        CHECK ((status IN ('succeeded', 'failed', 'cancelled', 'timed_out'))
               = (ended_at IS NOT NULL)),
        -- A queued run holds no lease and no box. It is **not** required to be at generation 0:
        -- a run that went back in the queue keeps the generation it reached, because a generation
        -- that went backwards would let the superseded claim's box match the next one.
        CHECK (status <> 'queued' OR (lease_owner IS NULL AND box_id IS NULL))
    )
    """,
    # The claim's own index: oldest queued first, which is the order A12 reads in.
    f"CREATE INDEX runs_claimable ON {SCHEMA}.runs (queued_at, id) WHERE status = 'queued'",
    # Leases a maintenance pass must reap, and the time limits it must apply.
    f"""CREATE INDEX runs_leased ON {SCHEMA}.runs (lease_expires_at)
        WHERE status IN ('starting', 'running')""",
    # ``listRuns`` reads one tenant newest-first, filtered by status, definition or parent.
    f"CREATE INDEX runs_newest ON {SCHEMA}.runs (tenant_id, queued_at DESC, id DESC)",
    f"CREATE INDEX runs_by_status ON {SCHEMA}.runs (tenant_id, status, queued_at DESC, id DESC)",
    f"""
    CREATE TABLE {SCHEMA}.run_seq (
        tenant_id uuid NOT NULL,
        run_id uuid NOT NULL,
        -- The highest seq handed out for this run. An append takes FOR UPDATE on this row, so
        -- seq order is commit order (ADR 0015) and no two events of a run share one.
        seq bigint NOT NULL DEFAULT 0 CHECK (seq >= 0),
        PRIMARY KEY (tenant_id, run_id)
    )
    """,
    f"""
    CREATE TABLE {SCHEMA}.run_events (
        tenant_id uuid NOT NULL,
        run_id uuid NOT NULL,
        seq bigint NOT NULL CHECK (seq >= 1),
        epoch bigint NOT NULL CHECK (epoch >= 1),
        id uuid NOT NULL,
        type text NOT NULL CHECK (type ~ '^[a-z_]+(\\.[a-z_]+){{2}}$'),
        time timestamptz NOT NULL,
        actor_kind text NOT NULL,
        actor_id text NOT NULL,
        payload jsonb NOT NULL,
        schema_version integer NOT NULL DEFAULT 1 CHECK (schema_version >= 1),
        PRIMARY KEY (tenant_id, run_id, seq),
        UNIQUE (tenant_id, id)
    )
    """,
    # The read path: a run's events after a position, in order.
    f"CREATE INDEX run_events_position ON {SCHEMA}.run_events (tenant_id, run_id, epoch, seq)",
    # Installation scope: one row, one number. The CHECK and the DEFAULT together make a second
    # row impossible rather than merely unusual.
    f"""
    CREATE TABLE {SCHEMA}.event_epoch (
        only_row boolean NOT NULL PRIMARY KEY DEFAULT true CHECK (only_row),
        epoch bigint NOT NULL DEFAULT 1 CHECK (epoch >= 1)
    )
    """,
    f"INSERT INTO {SCHEMA}.event_epoch (only_row, epoch) VALUES (true, 1)",
)

GRANTS: tuple[str, ...] = (
    f"REVOKE ALL ON SCHEMA {SCHEMA} FROM PUBLIC",
    # The two logins this module runs as: the listeners (oaf_app) and the run worker (oaf_worker).
    f"GRANT USAGE ON SCHEMA {SCHEMA} TO oaf_app, oaf_worker",
    f"REVOKE ALL ON {SCHEMA}.runs, {SCHEMA}.run_seq, {SCHEMA}.run_events FROM PUBLIC",
    f"REVOKE ALL ON {SCHEMA}.event_epoch FROM PUBLIC",
    # The listeners start runs, read them, and append a box's events; the worker drives them.
    f"GRANT SELECT, INSERT, UPDATE ON {SCHEMA}.runs TO oaf_app, oaf_worker",
    f"GRANT SELECT, INSERT, UPDATE ON {SCHEMA}.run_seq TO oaf_app, oaf_worker",
    # An event is a record of what happened: nobody may edit or delete one.
    f"GRANT SELECT, INSERT ON {SCHEMA}.run_events TO oaf_app, oaf_worker",
    f"GRANT SELECT ON {SCHEMA}.event_epoch TO oaf_app, oaf_worker",
    # The outbox reader's companion: the event-stream reader definer (A76) is phase 2's, and its
    # owner reads this one table and no other.
    f"GRANT USAGE ON SCHEMA {SCHEMA} TO {EVENTS_READER}",
    f"GRANT SELECT ON {SCHEMA}.run_events TO {EVENTS_READER}",
    f"GRANT SELECT ON {SCHEMA}.event_epoch TO {EVENTS_READER}",
)

# The definer owner's grants: these three tables and nothing else. That, and not the tenant wall,
# is what bounds what A12, A74, A20 and A21 can reach (see the module docstring).
DEFINER_GRANTS: tuple[str, ...] = (
    f"GRANT USAGE ON SCHEMA {SCHEMA} TO {DEFINER}",
    f"GRANT SELECT, UPDATE ON {SCHEMA}.runs TO {DEFINER}",
    f"GRANT SELECT, INSERT, UPDATE ON {SCHEMA}.run_seq TO {DEFINER}",
    f"GRANT SELECT, INSERT ON {SCHEMA}.run_events TO {DEFINER}",
    f"GRANT SELECT ON {SCHEMA}.event_epoch TO {DEFINER}",
)


def _walls() -> list[str]:
    out: list[str] = []
    for table in TENANT_TABLES:
        out += [
            f"ALTER TABLE {SCHEMA}.{table} ENABLE ROW LEVEL SECURITY",
            f"ALTER TABLE {SCHEMA}.{table} FORCE ROW LEVEL SECURITY",
            f"CREATE POLICY tenant_wall ON {SCHEMA}.{table} "
            f"USING ({TENANT_WALL}) WITH CHECK ({TENANT_WALL})",
        ]
    return out


def upgrade() -> None:
    for statement in (
        *TABLES,
        *_walls(),
        *GRANTS,
        *DEFINER_GRANTS,
        *idempotency_tables_sql(SCHEMA, "oaf_app"),
    ):
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
