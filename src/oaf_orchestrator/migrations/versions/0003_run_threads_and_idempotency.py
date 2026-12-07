# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Runs that remember, and a replay-safe ``startRun`` (contract M9, slices 3 and 4, S30-2, S30-3).

Three columns on ``runs`` and two tenant tables:

* ``runs.thread_id`` -- the M06 thread the run continues (``thr_…``), or NULL for a run with no
  ``thread_key``. M9 holds the id only; the thread and its turns are M06's.
* ``runs.thread_append_pending`` -- set in the same transaction as a ``succeeded`` terminal state of
  a run with a thread, cleared once ``M06.append_turns`` has answered. A flag still set at the next
  start of that thread is flushed by that start, oldest ``ended_at`` first.
* ``runs.conversation`` -- the capped turns loaded at start (S30-4), which the claim writes into the
  engine spec; ``[]`` for a run with no thread.
* ``run_threads`` -- one row per thread a run has used, ``(tenant_id, thread_id)``. It holds no
  thread data: it is the row every transition touching that thread locks ``FOR UPDATE``, so a
  start sees the thread's previous run either in flight (``thread.busy``) or ended with its append
  done or pending (flushed), and never a gap between the two.
* ``run_idempotency`` -- ``startRun``'s ``Idempotency-Key``: unique per ``(tenant_id, caller,
  key)``, holding the SHA-256 of the canonical body and the run it created. The start inserts it
  **first**, so a concurrent request with the same key waits on the unique key and then replays,
  conflicts, or (if the first rolled back) goes on as a first request. Rows past 24 hours are
  expired by the start that meets them, so the key is free again.

``runs_one_live_run_per_thread`` states the lock's outcome as a constraint as well: at most one
non-terminal run per thread. The lock is what makes a second start answer ``thread.busy``; the
index is what makes a defect in that path an error rather than two runs talking over each other.

Both tables are ``ENABLE`` + ``FORCE`` row-level security with exactly one policy, the plain tenant
wall, like the three tables of 0001. Neither is reached by a definer, so the definer owner gets no
grant on them. The listener login starts runs, so it takes the key and the lock; the worker login
ends them, so it takes the lock. Nobody deletes a lock row; the listener deletes an expired key.

**Keys from before this revision carry over** (``backfill_keys``). Until 0003 the public route
required ``Idempotency-Key`` and the start deduplicated on ``runs.idempotency_key`` per tenant, so
a client that sent a start just before the deploy and retries it just after must get the same run.
Every run queued in the last 24 hours gets its ``run_idempotency`` row: its tenant, its starter
as the caller (``<started_by_kind>:<started_by_id>``, the same actor the start now keys on), its
key, and **no digest** (``body_digest`` NULL): a **legacy** row. The old start did not store the
whole request -- ``thread_key`` and ``conversation_id`` were accepted and dropped -- so no digest
rebuilt from the row could be faithful, and a wrong one would answer an honest retry
``run.idempotency_conflict``. A legacy row therefore matches on the key alone and returns its run,
with no body comparison, which is exactly what the old start did for the same key. It expires
after 24 hours like any other row.

The rows are read and written by the migrating owner, so the two tables' ``FORCE`` is lifted for
the statement and restored in the same transaction (one transaction per migration): the end state
is the same ``ENABLE`` + ``FORCE`` as every other tenant table, and nothing commits between.
"""

import sqlalchemy as sa
from alembic import op

revision = "0003_run_threads_and_idempotency"
down_revision = "0002_run_engine_definers"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"
TENANT_WALL = "tenant_id = (SELECT oaf.current_tenant())"

# The tables behind the tenant wall. Each gets ENABLE, FORCE and exactly one policy.
TENANT_TABLES = ("run_threads", "run_idempotency")

STATEMENTS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.runs ADD COLUMN thread_id text",
    f"""ALTER TABLE {SCHEMA}.runs
        ADD COLUMN thread_append_pending boolean NOT NULL DEFAULT false""",
    f"""ALTER TABLE {SCHEMA}.runs
        ADD COLUMN conversation jsonb NOT NULL DEFAULT '[]'::jsonb""",
    # Only a succeeded run of a thread ever owes an append.
    f"""ALTER TABLE {SCHEMA}.runs ADD CONSTRAINT runs_append_pending_is_a_succeeded_thread_run
        CHECK (NOT thread_append_pending OR (thread_id IS NOT NULL AND status = 'succeeded'))""",
    # The start's busy check and its flush both read one thread's runs.
    f"""CREATE INDEX runs_by_thread ON {SCHEMA}.runs (tenant_id, thread_id, ended_at)
        WHERE thread_id IS NOT NULL""",
    f"""CREATE UNIQUE INDEX runs_one_live_run_per_thread ON {SCHEMA}.runs (tenant_id, thread_id)
        WHERE thread_id IS NOT NULL
          AND status IN ('queued', 'starting', 'running', 'waiting')""",
    f"""
    CREATE TABLE {SCHEMA}.run_threads (
        tenant_id uuid NOT NULL,
        thread_id text NOT NULL CHECK (thread_id <> ''),
        PRIMARY KEY (tenant_id, thread_id)
    )
    """,
    f"""
    CREATE TABLE {SCHEMA}.run_idempotency (
        tenant_id uuid NOT NULL,
        -- The credential's actor, '<kind>:<id>': the user, the API key or the run.
        caller text NOT NULL,
        key text NOT NULL CHECK (length(key) BETWEEN 1 AND 255),
        -- NULL only on a legacy row carried over from runs.idempotency_key (see above), which
        -- matches on the key alone.
        body_digest text CHECK (body_digest ~ '^[0-9a-f]{{64}}$'),
        run_id uuid NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (tenant_id, caller, key)
    )
    """,
    f"CREATE INDEX run_idempotency_by_age ON {SCHEMA}.run_idempotency (created_at)",
)

GRANTS: tuple[str, ...] = (
    f"REVOKE ALL ON {SCHEMA}.run_threads, {SCHEMA}.run_idempotency FROM PUBLIC",
    # SELECT … FOR UPDATE needs UPDATE as well as SELECT; INSERT creates the row on first use.
    f"GRANT SELECT, INSERT, UPDATE ON {SCHEMA}.run_threads TO oaf_app, oaf_worker",
    # Only the start reads and writes a key; DELETE is for a key past its 24 hours.
    f"GRANT SELECT, INSERT, DELETE ON {SCHEMA}.run_idempotency TO oaf_app",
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


#: S30-3: a key is kept 24 hours; older runs' keys are already free and are not carried over.
BACKFILL_HOURS = 24

_RECENT_RUNS = f"""
    SELECT tenant_id, id, started_by_kind, started_by_id, idempotency_key, queued_at
      FROM {SCHEMA}.runs
     WHERE queued_at > now() - interval '{BACKFILL_HOURS} hours'
       AND length(idempotency_key) BETWEEN 1 AND 255
"""
_INSERT_KEY = f"""
    INSERT INTO {SCHEMA}.run_idempotency
         (tenant_id, caller, key, body_digest, run_id, created_at)
    VALUES (:tenant_id, :caller, :key, NULL, :run_id, :created_at)
    ON CONFLICT (tenant_id, caller, key) DO NOTHING
"""


def backfill_keys(bind: sa.Connection) -> int:
    """Carry the last 24 hours of ``runs.idempotency_key`` into ``run_idempotency`` as legacy rows
    (no digest); how many runs it read. A key already there is left alone, so running it twice
    adds nothing."""
    for table in ("runs", "run_idempotency"):
        bind.execute(sa.text(f"ALTER TABLE {SCHEMA}.{table} NO FORCE ROW LEVEL SECURITY"))
    rows = bind.execute(sa.text(_RECENT_RUNS)).all()
    for row in rows:
        bind.execute(
            sa.text(_INSERT_KEY),
            {
                "tenant_id": row.tenant_id,
                "caller": f"{row.started_by_kind}:{row.started_by_id}",
                "key": row.idempotency_key,
                "run_id": row.id,
                "created_at": row.queued_at,
            },
        )
    for table in ("runs", "run_idempotency"):
        bind.execute(sa.text(f"ALTER TABLE {SCHEMA}.{table} FORCE ROW LEVEL SECURITY"))
    return len(rows)


def upgrade() -> None:
    for statement in (*STATEMENTS, *_walls(), *GRANTS):
        op.execute(statement)
    backfill_keys(op.get_bind())


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
