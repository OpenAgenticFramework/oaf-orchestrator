# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Event waits of workflow runs (oaf-orchestrator#10 slice 2b; contract M9 *Waiting*, P4S-19,
Gaps G8; 0003w).

A ``logic.wait`` with ``event_key`` parks its step; the lease holder writes an ``event`` wait on the
resolved key in the transaction that stores the frontier, and a run with nothing else left waits
holding no box. ``sendRunInput`` with exactly that key resolves the wait, stores the input and
queues the run; the next claim adds the payload to each item as ``event``. Any other key, no key,
or a run not waiting on the key is ``run.not_long_lived``.
"""

import asyncio
import uuid
from collections.abc import Callable, Iterator

import psycopg
import pytest
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, StartRunRequest
from oaf_kernel.errors import ApiError

from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows
from tests.fakes import WORKFLOW_ID, frozen_workflow
from tests.interpreter.support import edge, node

DRIVE_S = 60


@pytest.fixture
def links(su: psycopg.Connection) -> Iterator[Callable[[str], None]]:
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


def uid(run_id: str) -> uuid.UUID:
    return uuid.UUID(run_id.partition("_")[2])


def row(su, run_id: str, columns: str) -> tuple:
    found = su.execute(
        f"SELECT {columns} FROM m09_orchestrator.runs WHERE id = %s", (uid(run_id),)
    ).fetchone()
    assert found is not None
    return tuple(found)


def event_waits(su, run_id: str) -> list[tuple]:
    return su.execute(
        "SELECT state, event_key, input_seq FROM m09_orchestrator.waits "
        "WHERE run_id = %s AND kind = 'event' ORDER BY created_at",
        (uid(run_id),),
    ).fetchall()


def events(su, run_id: str, type_: str) -> list[dict]:
    return [
        r[0]
        for r in su.execute(
            "SELECT payload FROM m09_orchestrator.run_events WHERE run_id = %s AND type = %s "
            "ORDER BY seq",
            (uid(run_id), type_),
        ).fetchall()
    ]


def event_flow():
    return frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("paid", "logic.wait", mode="all_items", event_key="order-{{ vars.order }}"),
            node("end", "logic.merge", inputs=1),
        ],
        [edge("manual", "paid"), edge("paid", "end", "main", "in_1")],
        vars={"order": 7},
    )


def constant_flow():
    return frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("paid", "logic.wait", mode="all_items", event_key="order-42"),
            node("end", "logic.merge", inputs=1),
        ],
        [edge("manual", "paid"), edge("paid", "end", "main", "in_1")],
    )


def start(key: str = "wf-event") -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(kind="workflow", id=WORKFLOW_ID, version=1),
        input={"items": [{"n": 1}, {"n": 2}]},
        idempotency_key=key,
    )


def codes(raised: pytest.ExceptionInfo[ApiError]) -> tuple[str, int]:
    return raised.value.code, raised.value.status


async def test_event_wait_resumes_on_matching_input_only(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(constant_flow())
    person = caller.context()
    run = await kit.service.start_run(person, start())
    active = await kit.worker.claim_and_start()
    assert active is not None and active.box_id is None
    await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)

    # Waiting on the event: no claim, no box, one open wait on the resolved key.
    assert row(su, run.id, "status, lease_owner, box_id") == ("waiting", None, None)
    assert event_waits(su, run.id) == [("open", "order-42", None)]
    [waiting] = events(su, run.id, "run.run.waiting")
    assert waiting["wait_kind"] == "event"

    for key in ("order-43", None, "order-4", "ORDER-42"):
        with pytest.raises(ApiError) as refused:
            await kit.service.send_input(person, run.id, {"paid": True}, event_key=key)
        assert codes(refused) == ("run.not_long_lived", 409), key
    assert row(su, run.id, "status") == ("waiting",)
    assert events(su, run.id, "run.input.received") == []

    ack = await kit.service.send_input(person, run.id, {"paid": True}, event_key="order-42")
    assert ack.seq == 1
    assert row(su, run.id, "status, status_reason") == ("queued", "resumed")
    assert event_waits(su, run.id) == [("resolved", "order-42", 1)]
    assert [e["seq"] for e in events(su, run.id, "run.input.received")] == [1]
    # Resolved once: the same key again finds no open wait.
    with pytest.raises(ApiError) as again:
        await kit.service.send_input(person, run.id, {"paid": False}, event_key="order-42")
    assert codes(again) == ("run.not_long_lived", 409)

    resumed = await kit.worker.claim_and_start()
    assert resumed is not None and resumed.run_id == run.id and resumed.box_id is None
    await asyncio.wait_for(kit.worker.drive(resumed), DRIVE_S)
    status, output = row(su, run.id, "status, output")
    assert status == "succeeded"
    assert output["items"] == [
        {"n": 1, "event": {"paid": True}},
        {"n": 2, "event": {"paid": True}},
    ]
    [back] = events(su, run.id, "run.run.resumed")
    assert back["wait_kind"] == "event"
    # An ended run takes no event.
    with pytest.raises(ApiError) as ended:
        await kit.service.send_input(person, run.id, {"paid": True}, event_key="order-42")
    assert codes(ended) == ("run.not_accepting_input", 409)


async def test_event_input_refused_to_runs_not_waiting_on_it(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    """A run of another kind, another tenant's run and a run credential are refused; nothing is
    queued for any of them."""
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(constant_flow())
    person = caller.context()
    run = await kit.service.start_run(person, start())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)

    stranger = rows.credential("session").context()  # another tenant
    with pytest.raises(ApiError) as hidden:
        await kit.service.send_input(stranger, run.id, {"x": 1}, event_key="order-42")
    assert hidden.value.code == "run.not_found"
    with pytest.raises(ApiError) as boxed:
        await kit.service.send_input(active.ctx, run.id, {"x": 1}, event_key="order-42")
    assert boxed.value.code == "auth.forbidden"

    agent = await kit.service.start_run(person, start_request(key="agent-1"))
    with pytest.raises(ApiError) as not_workflow:
        await kit.service.send_input(person, agent.id, {"x": 1}, event_key="order-42")
    assert codes(not_workflow) == ("run.not_long_lived", 409)
    assert event_waits(su, run.id) == [("open", "order-42", None)]
    assert events(su, run.id, "run.input.received") == []


async def test_the_event_key_is_rendered_from_the_run(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    """``event_key`` is a holed text: the wait is on its rendered value, never the template."""
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(event_flow())
    person = caller.context()
    run = await kit.service.start_run(person, start())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)
    assert event_waits(su, run.id) == [("open", "order-7", None)]
    with pytest.raises(ApiError) as template:
        await kit.service.send_input(person, run.id, {"x": 1}, event_key="order-{{ vars.order }}")
    assert codes(template) == ("run.not_long_lived", 409)
    ack = await kit.service.send_input(person, run.id, {"x": 1}, event_key="order-7")
    assert ack.seq == 1
