# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""One open connection form per assistant run and kind (OpenAgenticFramework#667; M09 *Amendments
(2026-11-28, OpenAgenticFramework#667)* item 3). Every test reads the rows, not only the answer."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import psycopg
import pytest
from oaf_kernel.contracts.m09_orchestrator import PendingAction, PendingActionCreate
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.pending import PendingActionService
from tests.db.support import wiring
from tests.db.test_assistant_run_pins import _insert_run
from tests.dbfixtures import Rows
from tests.fakes import descriptor

pytestmark = pytest.mark.anyio

RESUMABLE = (descriptor(can_resume=True),)


class World:
    def __init__(
        self,
        app_engine: AsyncEngine,
        worker_engine: AsyncEngine,
        su: psycopg.Connection,
        rows: Rows,
        *,
        kind: str = "assistant",
    ) -> None:
        self.su = su
        tenant = uuid.uuid4()
        self.run = _insert_run(su, tenant, kind)
        su.execute(
            "UPDATE m09_orchestrator.runs SET fencing = 1, engine_id = %s, engine_version = %s "
            "WHERE id = %s",
            (RESUMABLE[0].engine_id, RESUMABLE[0].version, self.run),
        )
        su.execute(
            "INSERT INTO m09_orchestrator.run_seq (tenant_id, run_id, seq) VALUES (%s, %s, 0)",
            (tenant, self.run),
        )
        su.commit()
        kit = wiring(app_engine, worker_engine)
        self.pending = PendingActionService(
            engine=app_engine, identity=kit.identity, descriptors=RESUMABLE
        )
        self.run_id = from_uuid(self.run, "run")
        self.ctx = rows.run_credential_for(self.run_id, from_uuid(tenant, "ten")).context()

    async def ask(
        self,
        connection_kind: str = "gmail",
        reason: str = "to read it",
        deadline: datetime | None = None,
    ) -> PendingAction:
        return await self.pending.create_pending_action(
            self.ctx,
            PendingActionCreate(
                kind="form",
                run_id=self.run_id,
                subject=f"Connect an account: {connection_kind}",
                description=reason,
                deadline=deadline,
                form_schema={
                    "type": "object",
                    "properties": {},
                    "additionalProperties": False,
                    "x-oaf-connection-kind": connection_kind,
                },
            ),
        )

    def forms(self) -> list[str]:
        self.su.commit()
        return [
            row[0]
            for row in self.su.execute(
                "SELECT status FROM m09_orchestrator.pending_actions WHERE run_id = %s "
                "ORDER BY created_at",
                (self.run,),
            ).fetchall()
        ]

    def events(self, kind: str) -> int:
        self.su.commit()
        row = self.su.execute(
            "SELECT count(*) FROM m09_orchestrator.run_events WHERE run_id = %s AND type = %s",
            (self.run, kind),
        ).fetchone()
        assert row is not None
        return int(row[0])

    def answered(self, action_id: str, status: str) -> None:
        """A person's answer, and the run claimed again after it."""
        self.su.execute(
            "UPDATE m09_orchestrator.pending_actions SET status = %s, "
            "answered_by_kind = 'session', answered_by_actor_kind = 'user', "
            "answered_by_actor_id = 'usr_x', answered_at = now() "
            "WHERE id = %s",
            (status, uuid.UUID(action_id.partition("_")[2])),
        )
        self.su.execute(
            "UPDATE m09_orchestrator.runs SET status = 'running' WHERE id = %s", (self.run,)
        )
        self.su.commit()


async def test_a_repeat_is_answered_with_the_open_form(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    w = World(app_engine, worker_engine, su, rows)
    first = await w.ask()
    again = await w.ask(reason="asked again, in other words")
    assert again.id == first.id and again.status == "open"
    assert again.description == "to read it"
    assert w.forms() == ["open"]
    assert w.events("run.pending_action.created") == 1
    assert w.events("run.run.waiting") == 1


async def test_two_requests_at_one_moment_make_one_form(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    w = World(app_engine, worker_engine, su, rows)
    made = await asyncio.gather(*(w.ask() for _ in range(4)))
    assert len({a.id for a in made}) == 1
    assert w.forms() == ["open"]


@pytest.mark.parametrize("away", [timedelta(days=-1), timedelta(days=30)])
async def test_a_repeat_with_a_deadline_no_form_could_have_is_refused(
    away: timedelta,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    w = World(app_engine, worker_engine, su, rows)
    await w.ask()
    with pytest.raises(ApiError) as refused:
        await w.ask(deadline=datetime.now(UTC) + away)
    assert refused.value.code == "pending_action.deadline_invalid"


async def test_another_kind_is_not_the_open_form(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """The run waits for one action at a time: a second question of another kind is refused as
    before, never answered with the first."""
    w = World(app_engine, worker_engine, su, rows)
    await w.ask()
    with pytest.raises(ApiError) as refused:
        await w.ask("github_oauth")
    assert refused.value.code == "pending_action.run_not_waitable"
    assert w.forms() == ["open"]


async def test_a_kind_stored_as_a_number_is_not_the_kind_of_that_spelling(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    w = World(app_engine, worker_engine, su, rows)
    made = await w.ask("123")
    su.execute(
        "UPDATE m09_orchestrator.pending_actions SET form_schema = "
        "'{\"x-oaf-connection-kind\": 123}' WHERE id = %s",
        (uuid.UUID(made.id.partition("_")[2]),),
    )
    su.commit()
    with pytest.raises(ApiError) as refused:
        await w.ask("123")
    assert refused.value.code == "pending_action.run_not_waitable"


@pytest.mark.parametrize("status", ["rejected", "approved"])
async def test_an_answered_form_is_not_the_open_one(
    status: str,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    w = World(app_engine, worker_engine, su, rows)
    first = await w.ask()
    w.answered(first.id, status)
    second = await w.ask()
    assert second.id != first.id
    assert w.forms() == [status, "open"]


async def test_only_an_assistant_runs_forms_are_matched(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    w = World(app_engine, worker_engine, su, rows, kind="agent")
    await w.ask()
    with pytest.raises(ApiError) as refused:
        await w.ask()
    assert refused.value.code == "pending_action.run_not_waitable"


async def test_one_runs_open_form_never_answers_another_run(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    one = World(app_engine, worker_engine, su, rows)
    two = World(app_engine, worker_engine, su, rows)
    assert (await one.ask()).id != (await two.ask()).id


async def test_a_run_asks_only_for_itself(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    one = World(app_engine, worker_engine, su, rows)
    await one.ask()
    other = World(app_engine, worker_engine, su, rows)
    other.run_id = one.run_id
    with pytest.raises(ApiError) as refused:
        await other.ask()
    assert refused.value.code == "auth.forbidden"
