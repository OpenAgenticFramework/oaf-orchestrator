# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Pending actions a workflow run's human nodes ask (oaf-orchestrator#12; contract M9 section 9
*Approvals and forms*, P4S-5, P4S-11).

0003d let a run wait for **one** open action at a time (``pending_actions_one_open_per_run``): an
agent's engine asks one question and its answer resumes the run, so a second open action would
be one nobody could see resumed. A workflow run is different. Its frontier holds every action its
human nodes asked, so it may wait for several at once -- an approval asked once per item, or two
branches each waiting for a person -- and resumes each step only when that step's own actions are
answered.

* ``pending_actions.ask_key``: the interpreter's key of the action (the step, its attempt and the
  item, or ``all``), set only on an action a human node asked. It is what tells such an action from
  one a box or a person created, and it keys the creation, so a resumed pass never asks twice.
  Only a run-created ``workflow_approval`` or ``form`` carries one.
* ``pending_actions_one_open_per_run`` is narrowed to actions with no ``ask_key``: every other
  open action still holds its run alone, exactly as before.
* ``pending_actions_asks``: one action per run and key.

No definer changes and no grant widens: ``oaf_app`` and ``oaf_worker`` already insert and update
the table (0003d), and A15's deadline step already applies each open action's deadline whatever
its count per run.

The revision is ``0003v``. Its parent is ``0003u``: oaf-orchestrator#88's run-event reader,
renumbered after 0003s (#95) and 0003t (#94). The paired oaf-api change adds this revision to the
m09 chain artefact; it pins no new table, policy or definer.
"""

from alembic import op

revision = "0003v_workflow_human_asks"
down_revision = "0003u_run_events_run_id"
branch_labels = None
depends_on = None

SCHEMA = "m09_orchestrator"

STATEMENTS: tuple[str, ...] = (
    f"ALTER TABLE {SCHEMA}.pending_actions ADD COLUMN ask_key text",
    f"""ALTER TABLE {SCHEMA}.pending_actions
        ADD CONSTRAINT pending_actions_ask_is_a_human_node CHECK (
            ask_key IS NULL
            OR (created_by_kind = 'run' AND run_id IS NOT NULL
                AND kind IN ('workflow_approval', 'form')
                AND length(ask_key) BETWEEN 1 AND 200))""",
    f"DROP INDEX {SCHEMA}.pending_actions_one_open_per_run",
    # A run still waits for one open action at a time, unless its interpreter asked them.
    f"""CREATE UNIQUE INDEX pending_actions_one_open_per_run
        ON {SCHEMA}.pending_actions (tenant_id, run_id)
        WHERE status = 'open' AND run_id IS NOT NULL AND ask_key IS NULL""",
    f"""CREATE UNIQUE INDEX pending_actions_asks
        ON {SCHEMA}.pending_actions (tenant_id, run_id, ask_key)
        WHERE ask_key IS NOT NULL""",
)


def upgrade() -> None:
    for statement in STATEMENTS:
        op.execute(statement)


def downgrade() -> None:
    raise NotImplementedError("no down-migrations: rollback is a restore (ADR 0010 point 9)")
