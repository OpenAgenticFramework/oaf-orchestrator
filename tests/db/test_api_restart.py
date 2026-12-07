# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A run claimed while ``api-internal`` restarts waits it out (oaf-orchestrator#154).

Measured 2026-11-27 on the LAN tester: recreating ``api`` and ``api-internal`` failed a queued
workflow test run ``platform.unavailable`` within four seconds. The worker had claimed it in that
window, its first internal call (M08's frozen graph) met a refused connection, and the start
ended the run. Here the same call is refused twice and then answered, against the real claim, the
real lease and the real run row: the run must reach the outcome it would have reached with no
restart, under the one claim, and never be failed.
"""

import asyncio
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import httpx
import psycopg
import pytest
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, StartRunRequest

from tests.db.support import start_request, wiring
from tests.db.test_workflow_events import events, row
from tests.dbfixtures import Rows
from tests.fakes import WORKFLOW_ID, frozen_workflow
from tests.interpreter.support import edge, node

DRIVE_S = 60


@pytest.fixture
def links(su: psycopg.Connection) -> Iterator[Callable[[str], None]]:
    """An active tenant link, as a workflow run's claim requires (``test_workflow_events``)."""
    planted: list[uuid.UUID] = []

    def active(tenant_id: str) -> None:
        tenant = uuid.UUID(tenant_id.partition("_")[2])
        su.execute(
            "INSERT INTO oaf.tenant_links (tenant_id, state) VALUES (%s, 'active') "
            "ON CONFLICT (tenant_id) DO UPDATE SET state = EXCLUDED.state",
            (tenant,),
        )
        planted.append(tenant)

    yield active
    if planted:
        su.execute("DELETE FROM oaf.tenant_links WHERE tenant_id = ANY(%s)", (planted,))


def _refused_twice(read: Any) -> tuple[Any, list[Exception]]:
    """``read``, refused the way a listener being recreated refuses: no connection, then a
    connection closed under the request. Then answered."""
    refusals: list[Exception] = [
        httpx.ConnectError("api-internal restarting"),
        httpx.RemoteProtocolError("server disconnected"),
    ]

    async def call(*args: Any, **kwargs: Any) -> Any:
        if refusals:
            raise refusals.pop(0)
        return await read(*args, **kwargs)

    return call, refusals


def _fast(kit: Any) -> None:
    kit.worker._start_retry_first_s = 0.01
    kit.worker._start_retry_longest_s = 0.02


async def test_a_workflow_run_claimed_during_an_api_restart_runs_once_it_is_back(
    app_engine, worker_engine, rows: Rows, mint: str, su: psycopg.Connection, links
) -> None:
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    _fast(kit)
    kit.workflows.publish(
        frozen_workflow(
            [node("manual", "trigger.manual"), node("end", "logic.merge", inputs=1)],
            [edge("manual", "end", "main", "in_1")],
        )
    )
    run = await kit.service.start_run(
        caller.context(),
        StartRunRequest(
            definition=DefinitionRef(kind="workflow", id=WORKFLOW_ID, version=1),
            input={"items": [{"n": 1}]},
            idempotency_key="wf-api-restart",
        ),
    )
    # The restart begins once the run is queued: the start shares the stub and reads the graph too.
    kit.workflows.get_frozen, refusals = _refused_twice(kit.workflows.get_frozen)  # type: ignore[method-assign]

    active = await asyncio.wait_for(kit.worker.claim_and_start(), DRIVE_S)
    assert active is not None and active.run_id == run.id
    assert not refusals, "both refusals were met"
    assert active.verdict != ("failed", "platform.unavailable", None)
    await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)

    status, reason = row(su, run.id, "status, status_reason")
    assert (status, reason) == ("succeeded", None)
    # One claim did it: a restart that was waited out is not a second attempt of the run.
    assert len(events(su, run.id, "run.run.starting")) == 1
    assert events(su, run.id, "run.run.failed") == []


async def test_an_agent_run_claimed_during_an_api_restart_gets_its_box_once_it_is_back(
    app_engine, worker_engine, rows: Rows, mint: str, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    _fast(kit)
    run = await kit.service.start_run(caller.context(), start_request(key="agent-api-restart"))
    # The restart begins once the run is queued: the start shares the stub and reads the agent too.
    kit.agents.get_frozen, refusals = _refused_twice(kit.agents.get_frozen)  # type: ignore[method-assign]

    active = await asyncio.wait_for(kit.worker.claim_and_start(), DRIVE_S)
    assert active is not None and active.run_id == run.id
    try:
        assert not refusals, "both refusals were met"
        assert active.verdict is None and active.box_id is not None
        assert row(su, run.id, "status, box_id") == ("running", active.box_id)
        assert len(kit.runner.specs) == 1, "one box, not one per try"
        assert len(events(su, run.id, "run.run.started")) == 1
    finally:
        active.verdict = ("succeeded", None, None)
        await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)
