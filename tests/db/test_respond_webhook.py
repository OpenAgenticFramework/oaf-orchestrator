# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Respond to webhook on the database (oaf-orchestrator#13; M09 *Triggered starts*, section 9).

A triggered workflow run, driven by the real worker: the first ``output.respond_webhook`` reached
writes its reply into the frontier, and ``await_trigger_response`` answers it as soon as that
commits -- while the run is still waiting for a person -- with the header allow-list applied, also
through the internal door M11 calls. With no respond node the run's end answers; a wait that times
out first is None (M11 then answers 202 with the run id), and the run carries on.
"""

import asyncio
import uuid
from typing import Any

import psycopg
import pytest
from httpx import ASGITransport, AsyncClient
from oaf_kernel.contracts.m09_orchestrator import PendingActionAnswer
from oaf_kernel.contracts.m11_triggers import TriggerTarget
from oaf_kernel.ids import from_uuid, new_id
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.app import create_internal_app
from oaf_orchestrator.pending.service import PendingActionService
from oaf_orchestrator.settings import Settings
from tests.db.support import Wiring, wiring
from tests.db.test_triggered import TRIGGER, firing_credential, job, limits
from tests.dbfixtures import Credential, Rows
from tests.fakes import descriptor, frozen_workflow
from tests.interpreter.support import edge, node

WF = "wf_" + "5" * 32
TARGET = TriggerTarget(kind="workflow", id=WF, version=1)
DRIVE_S = 60
APPROVE = PendingActionAnswer(decision="approve", comment="fine")
PLANTED_HEADERS = {
    "Content-Type": "application/json",
    "Cache-Control": "no-store",
    "Set-Cookie": "session=planted; Path=/",
}
KEPT_HEADERS = {"content-type": "application/json", "cache-control": "no-store"}


@pytest.fixture(autouse=True)
def _bound_target(bound_target: str, su: psycopg.Connection) -> str:
    su.execute("DELETE FROM oaf.standin_trigger_pins")
    return bound_target


def respond(**settings: Any) -> dict[str, Any]:
    return node("reply", "output.respond_webhook", mode="all_items", **settings)


def approval() -> dict[str, Any]:
    return node("ask", "human.approval", subject="Ship it?", mode="all_items")


def workflow(nodes: list[dict[str, Any]], edges: list[dict[str, Any]]) -> Any:
    return frozen_workflow(nodes, edges, workflow_id=WF, version=1)


async def fire(kit: Wiring, cred: Credential, payload: dict[str, Any]) -> str:
    run_id = new_id("run")
    await kit.service.start_triggered_run(
        job(cred),
        TRIGGER,
        "f1",
        payload,
        limits(),
        run_id,
        TARGET,
        None,
    )
    return run_id


async def claim_and_drive(kit: Wiring) -> None:
    active = await kit.worker.claim_and_start()
    assert active is not None
    await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)


def status_of(su: psycopg.Connection, run_id: str) -> str:
    found = su.execute(
        "SELECT status FROM m09_orchestrator.runs WHERE id = %s",
        (uuid.UUID(run_id.partition("_")[2]),),
    ).fetchone()
    assert found is not None
    return str(found[0])


async def approve_the_ask(
    app_engine: AsyncEngine,
    kit: Wiring,
    rows: Rows,
    cred: Credential,
    su: psycopg.Connection,
    run_id: str,
) -> None:
    run_actions = su.execute(
        "SELECT id FROM m09_orchestrator.pending_actions WHERE run_id = %s AND status = 'open'",
        (uuid.UUID(run_id.partition("_")[2]),),
    ).fetchall()
    [(action,)] = run_actions
    person = rows.credential("session", tenant=uuid.UUID(cred.tenant_id.partition("_")[2]))
    pending = PendingActionService(
        engine=app_engine, identity=kit.identity, descriptors=(descriptor(can_resume=True),)
    )
    await pending.answer_pending_action(person.context(), from_uuid(action, "pact"), APPROVE)


async def test_respond_node_answers_while_the_run_carries_on(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, mint: str, su
) -> None:
    """Respond, then an approval: the caller has its answer while the run waits for a person,
    with ``Set-Cookie`` dropped -- in the service and through the internal door -- and the same
    answer once the run has gone on to succeed."""
    cred = firing_credential(rows, target=TARGET)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(
        workflow(
            [
                node("hook", "trigger.webhook"),
                respond(
                    status=201,
                    headers=PLANTED_HEADERS,
                    body={"fields": {"order": "items[0].order", "accepted": "true"}},
                ),
                approval(),
                node("done", "logic.merge", inputs=1),
            ],
            [
                edge("hook", "reply"),
                edge("reply", "ask"),
                edge("ask", "done", "approved", "in_1"),
            ],
        )
    )
    run_id = await fire(kit, cred, {"order": 7})
    await claim_and_drive(kit)
    assert status_of(su, run_id) == "waiting"

    response = await asyncio.wait_for(
        kit.service.await_trigger_response(job(cred), TRIGGER, run_id, 5.0), 10
    )
    assert response is not None
    assert (response.status, response.headers, response.body) == (
        201,
        KEPT_HEADERS,
        {"order": 7, "accepted": True},
    )
    assert status_of(su, run_id) == "waiting"  # answering never ended the run

    built = create_internal_app(Settings(), engine=app_engine, service=kit.service)
    headers = {"Authorization": f"Service {rows.service('triggers')}", **cred.behalf()}
    async with AsyncClient(transport=ASGITransport(app=built), base_url="http://o") as client:
        answer = await client.post(
            "/internal/m09/v1/await_trigger_response",
            headers=headers,
            json={"trigger_id": TRIGGER, "run_id": run_id, "timeout_s": 1},
        )
    assert answer.status_code == 200, answer.text
    assert answer.json()["response"] == {
        "status": 201,
        "headers": KEPT_HEADERS,
        "body": {"order": 7, "accepted": True},
    }
    assert "set-cookie" not in answer.text.lower()

    await approve_the_ask(app_engine, kit, rows, cred, su, run_id)
    await claim_and_drive(kit)
    assert status_of(su, run_id) == "succeeded"
    again = await kit.service.await_trigger_response(job(cred), TRIGGER, run_id, 1.0)
    assert again == response


async def test_respond_with_result_timeout_202_while_waiting_for_approval(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, mint: str, su
) -> None:
    """The approval comes before the responder: the wait times out with None -- M11 answers 202
    with the run id -- and the run waits on; once approved it reaches the responder and succeeds,
    and the reply is then the responder's."""
    cred = firing_credential(rows, target=TARGET)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(
        workflow(
            [
                node("hook", "trigger.webhook"),
                approval(),
                respond(status=200, body="{'approved': items[0].approval.decision}"),
            ],
            [edge("hook", "ask"), edge("ask", "reply", "approved", "main")],
        )
    )
    run_id = await fire(kit, cred, {"order": 8})
    await claim_and_drive(kit)
    assert status_of(su, run_id) == "waiting"

    timed_out = await asyncio.wait_for(
        kit.service.await_trigger_response(job(cred), TRIGGER, run_id, 0.3), 5
    )
    assert timed_out is None
    assert status_of(su, run_id) == "waiting"

    await approve_the_ask(app_engine, kit, rows, cred, su, run_id)
    await claim_and_drive(kit)
    assert status_of(su, run_id) == "succeeded"
    later = await kit.service.await_trigger_response(job(cred), TRIGGER, run_id, 1.0)
    assert later is not None
    assert (later.status, later.headers, later.body) == (200, {}, {"approved": "approved"})


async def test_without_respond_node_last_output_answers(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, mint: str, su
) -> None:
    """No responder: the run's end answers, 200 with the last node's output and no header."""
    cred = firing_credential(rows, target=TARGET)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(
        workflow(
            [node("hook", "trigger.webhook"), node("done", "logic.merge", inputs=1)],
            [edge("hook", "done", "main", "in_1")],
        )
    )
    run_id = await fire(kit, cred, {"order": 9})
    waiting = asyncio.create_task(
        kit.service.await_trigger_response(job(cred), TRIGGER, run_id, 10.0)
    )
    await claim_and_drive(kit)
    response = await asyncio.wait_for(waiting, 10)
    assert status_of(su, run_id) == "succeeded"
    assert response is not None
    assert (response.status, response.headers, response.body) == (
        200,
        {},
        {"items": [{"order": 9}]},
    )
