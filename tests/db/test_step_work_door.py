# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Step work on the database (oaf-orchestrator#11): the public door the step executor calls, retries
that wait without a box, and lists over the threshold kept by reference.

The box is played by the test, at the gateway's door (``getStepWork``, ``reportStepResult``) with
a ``run`` credential of its own run, or through ``RunService`` with the claim's credential. The
worker, A15 and the fake M10 are the real wiring of ``tests/db/support.py``.
"""

import asyncio
import json
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import psycopg
import pytest
from httpx import ASGITransport, AsyncClient
from oaf_kernel.contracts.m09_orchestrator import (
    DefinitionRef,
    ItemsRef,
    StartRunRequest,
    StepError,
    StepResult,
)
from oaf_kernel.errors import ApiError

from oaf_orchestrator.app import create_app
from oaf_orchestrator.run_settings import RunSettingsService
from oaf_orchestrator.settings import Settings
from tests.db.support import Wiring, wiring
from tests.dbfixtures import Credential, Rows
from tests.fakes import WORKFLOW_ID, frozen_workflow
from tests.interpreter.support import edge, node

MB = 1_048_576
DRIVE_S = 60
REF = ItemsRef(file_id="file_" + "b" * 32, count=200_000, size_bytes=40 * MB)


@pytest.fixture
def links(su: psycopg.Connection) -> Iterator[Callable[[str], None]]:
    """A15 reads only tenants M1's copy marks active (``oaf.tenant_links``); removed after."""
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


def start(key: str) -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(kind="workflow", id=WORKFLOW_ID, version=1),
        input={"items": [{"n": 1}, {"n": 2}]},
        idempotency_key=key,
    )


def two_box_steps(**retry: Any) -> object:
    return frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node(
                "produce",
                "data.code",
                source="def run(items): ...",
                mode="all_items",
                retry=retry or None,
            ),
            node("consume", "data.code", source="def run(items): ...", mode="all_items"),
        ],
        [edge("manual", "produce"), edge("produce", "consume")],
    )


def uid(run_id: str) -> str:
    return run_id.partition("_")[2]


def run_row(su, run_id: str, columns: str) -> tuple:  # type: ignore[no-untyped-def]
    found = su.execute(
        f"SELECT {columns} FROM m09_orchestrator.runs WHERE id = %s", (uid(run_id),)
    ).fetchone()
    assert found is not None
    return found


def step_rows(su, run_id: str) -> list[tuple]:  # type: ignore[no-untyped-def]
    return su.execute(
        "SELECT node_id, attempt, status, input, output, output_file_id "
        "FROM m09_orchestrator.steps WHERE run_id = %s AND status <> 'skipped' "
        "ORDER BY started_at, attempt",
        (uid(run_id),),
    ).fetchall()


def payloads(su, run_id: str, type_: str) -> list[dict]:  # type: ignore[no-untyped-def]
    return [
        r[0]
        for r in su.execute(
            "SELECT payload FROM m09_orchestrator.run_events WHERE run_id = %s AND type = %s "
            "ORDER BY seq",
            (uid(run_id), type_),
        ).fetchall()
    ]


def ok(outputs: Any) -> dict[str, Any]:
    return StepResult(
        status="succeeded", outputs={"main": outputs}, error=None, duration_ms=1, tokens=None
    ).model_dump(mode="json")


class Door:
    """The gateway's door, as the step executor reaches it: its run credential forwarded."""

    def __init__(self, engine, kit: Wiring, rows: Rows, box: Credential) -> None:  # type: ignore[no-untyped-def]
        self.app = create_app(Settings(), engine=engine, service=kit.service)
        self.headers = {"Authorization": f"Service {rows.service('api')}", **box.behalf()}

    async def call(  # type: ignore[no-untyped-def]
        self, path: str, body: dict[str, Any], key: str | None = None, *, older: bool = False
    ):
        """``older``: as a box from before ``connection_id`` asks, without the header."""
        headers = dict(self.headers) if older else {**self.headers, "Step-Connection": "named"}
        if key is not None:
            headers["Idempotency-Key"] = key
        transport = ASGITransport(app=self.app)
        async with AsyncClient(transport=transport, base_url="http://o") as client:
            return await client.post(path, headers=headers, json=body)


async def test_step_work_refused_with_stale_fencing(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(two_box_steps())
    run = await kit.service.start_run(caller.context(), start("door-1"))
    claim = await kit.worker.claim_and_start()
    assert claim is not None
    fencing = claim.claim.fencing
    door = Door(app_engine, kit, rows, rows.run_credential_for(run.id, caller.tenant_id))
    work = f"/v1/runs/{run.id}/step-work"

    stale = await door.call(work, {"fencing": fencing + 1}, key="k1")
    assert (stale.status_code, stale.json()["error"]["code"]) == (
        409,
        "run_operation.stale_fencing",
    )
    keyless = await door.call(work, {"fencing": fencing})
    assert keyless.status_code == 400  # the key is what makes a retry safe: required
    got = await door.call(work, {"fencing": fencing}, key="k1")
    assert got.status_code == 200, got.text
    step = got.json()
    assert step["node_id"] == "produce" and step["attempt"] == 1
    assert (await door.call(work, {"fencing": fencing}, key="k1")).json() == step

    result = f"/v1/runs/{run.id}/steps/{step['step_id']}/result"
    late = await door.call(result, {"fencing": fencing + 1, "result": ok([{"n": 1}])})
    assert (late.status_code, late.json()["error"]["code"]) == (409, "run_operation.stale_fencing")
    person = Door(app_engine, kit, rows, caller)
    refused = await person.call(work, {"fencing": fencing}, key="k9")
    assert (refused.status_code, refused.json()["error"]["code"]) == (403, "auth.forbidden")

    assert (
        await door.call(result, {"fencing": fencing, "result": ok([{"n": 1}])})
    ).status_code == 204
    second = await door.call(work, {"fencing": fencing}, key="k2")
    assert second.status_code == 200 and second.json()["node_id"] == "consume"
    final = f"/v1/runs/{run.id}/steps/{second.json()['step_id']}/result"
    assert (
        await door.call(final, {"fencing": fencing, "result": ok([{"n": 1}])})
    ).status_code == 204
    nothing = await door.call(work, {"fencing": fencing}, key="k3")
    assert (nothing.status_code, nothing.content) == (204, b"")
    await asyncio.wait_for(kit.worker.drive(claim), DRIVE_S)
    assert run_row(su, run.id, "status") == ("succeeded",)


async def test_threshold_is_tenant_setting_capped_at_installation_maximum(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    admin = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    built = create_app(Settings(), engine=app_engine, service=kit.service)
    headers = {"Authorization": f"Service {rows.service('api')}", **admin.behalf()}
    async with AsyncClient(transport=ASGITransport(app=built), base_url="http://o") as client:

        async def put(body: dict[str, Any]):  # type: ignore[no-untyped-def]
            return await client.put("/v1/settings/runs", headers=headers, json=body)

        for outside in (0, 101):
            refused = await put({"retention_days": 30, "item_reference_threshold_mb": outside})
            assert (refused.status_code, refused.json()["error"]["code"]) == (
                400,
                "request.validation",
            )
        assert (await client.get("/v1/settings/runs", headers=headers)).json() == {
            "retention_days": 30,
            "item_reference_threshold_mb": 10,
        }
        top = await put({"retention_days": 30, "item_reference_threshold_mb": 100})
        assert top.json() == {"retention_days": 30, "item_reference_threshold_mb": 100}
        # Left out, it is kept as it is.
        kept = await put({"retention_days": 31})
        assert kept.json() == {"retention_days": 31, "item_reference_threshold_mb": 100}
    stored = su.execute(
        "SELECT item_reference_threshold_mb FROM m09_orchestrator.run_settings "
        "WHERE tenant_id = %s",
        (uuid.UUID(admin.tenant_id.partition("_")[2]),),
    ).fetchone()
    assert stored == (100,)


async def test_output_over_threshold_stored_as_file_and_passed_by_reference(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The done-when on the database: a list over the tenant's threshold is refused inline and
    kept by reference; no run row, step row or event payload holds a list over it."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    settings = RunSettingsService(engine=app_engine, identity=kit.identity)
    await settings.update_run_settings(caller.context(), 30, 1)  # 1 MB
    kit.workflows.publish(two_box_steps())
    run = await kit.service.start_run(caller.context(), start("ref-1"))
    claim = await kit.worker.claim_and_start()
    assert claim is not None
    fencing = claim.claim.fencing
    door = Door(app_engine, kit, rows, rows.run_credential_for(run.id, caller.tenant_id))

    produce = (await door.call(f"/v1/runs/{run.id}/step-work", {"fencing": fencing}, "k1")).json()
    assert produce["item_reference_threshold_bytes"] == MB
    result = f"/v1/runs/{run.id}/steps/{produce['step_id']}/result"
    big = [{"n": i, "pad": "x" * 100} for i in range(12_000)]  # ~1.3 MB inline
    (pc_before,) = run_row(su, run.id, "program_counter")
    inline = await door.call(result, {"fencing": fencing, "result": ok(big)})
    assert (inline.status_code, inline.json()["error"]["code"]) == (400, "request.validation")
    assert run_row(su, run.id, "program_counter") == (pc_before,)  # nothing advanced

    stored = await door.call(result, {"fencing": fencing, "result": ok(REF.model_dump())})
    assert stored.status_code == 204, stored.text
    consume = (await door.call(f"/v1/runs/{run.id}/step-work", {"fencing": fencing}, "k2")).json()
    assert consume["node_id"] == "consume" and consume["items"] == REF.model_dump()
    done = f"/v1/runs/{run.id}/steps/{consume['step_id']}/result"
    assert (
        await door.call(done, {"fencing": fencing, "result": ok(REF.model_dump())})
    ).status_code == 204
    await asyncio.wait_for(kit.worker.drive(claim), DRIVE_S)

    assert run_row(su, run.id, "status") == ("succeeded",)
    rows_ = {r[0]: r for r in step_rows(su, run.id)}
    assert rows_["produce"][4:] == ([], REF.file_id)
    assert rows_["consume"][3] == {"items_ref": REF.model_dump()}
    ended = await kit.service.get_run(caller.context(), run.id)
    assert ended.output == {"items": [], "items_refs": [REF.model_dump()]}
    with pytest.raises(ApiError) as by_ref:
        await kit.service.get_step_items(caller.context(), run.id, "produce", None)
    assert (by_ref.value.code, by_ref.value.details) == (
        "request.validation",
        {"field": "node_id", "reason": "items_by_reference"},
    )
    # Nothing the run kept is as large as the list: the frontier, every step row, every event.
    (pc,) = run_row(su, run.id, "program_counter")
    assert len(json.dumps(pc)) < MB
    for r in step_rows(su, run.id):
        assert len(json.dumps(r[3])) < MB and len(json.dumps(r[4])) < MB
    for (payload,) in su.execute(
        "SELECT payload FROM m09_orchestrator.run_events WHERE run_id = %s", (uid(run.id),)
    ).fetchall():
        assert len(json.dumps(payload)) < MB


async def test_box_stopped_while_run_waits_and_started_fresh_on_resume(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    """A retry's back-off is a wait (M09 *Waiting*): the run holds no box and no claim while it
    waits, and the next attempt of the same step runs in a fresh box."""
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(two_box_steps(count=1, backoff="fixed", delay_s=3600))
    run = await kit.service.start_run(caller.context(), start("retry-1"))

    first = await kit.worker.claim_and_start()
    assert first is not None and first.box_id is not None
    step = await kit.service.get_step_work(first.ctx, run.id, first.claim.fencing, "k1")
    assert step is not None and (step.node_id, step.attempt) == ("produce", 1)
    failed = StepResult(
        status="failed",
        outputs={},
        error=StepError(code="step.tool_error", message="planted", item_index=None),
        duration_ms=1,
        tokens=None,
    )
    await kit.service.report_step_result(
        first.ctx, run.id, step.step_id, first.claim.fencing, failed
    )
    await asyncio.wait_for(kit.worker.drive(first), DRIVE_S)

    # Waiting out the back-off: no lease, no box, the first box stopped, one timer open.
    assert run_row(su, run.id, "status, lease_owner, box_id") == ("waiting", None, None)
    assert (await kit.runner.runner.get_box(first.ctx, first.box_id)).status == "gone"
    [retry] = payloads(su, run.id, "run.step.failed")
    assert (retry["attempt"], retry["will_retry"]) == (1, True)
    assert await kit.worker.claim_and_start() is None  # not due

    su.execute(
        "UPDATE m09_orchestrator.waits SET wake_at = clock_timestamp() - interval '1 minute' "
        "WHERE run_id = %s AND kind = 'timer'",
        (uid(run.id),),
    )
    await kit.worker.apply_deadlines()
    assert run_row(su, run.id, "status, status_reason") == ("queued", "resumed")

    second = await kit.worker.claim_and_start()
    assert second is not None and second.box_id not in (None, first.box_id)
    again = await kit.service.get_step_work(second.ctx, run.id, second.claim.fencing, "k2")
    assert again is not None and (again.step_id, again.attempt) == (step.step_id, 2)
    await kit.service.report_step_result(
        second.ctx,
        run.id,
        again.step_id,
        second.claim.fencing,
        StepResult.model_validate(ok([{"n": 1}])),
    )
    last = await kit.service.get_step_work(second.ctx, run.id, second.claim.fencing, "k3")
    assert last is not None and last.node_id == "consume"
    await kit.service.report_step_result(
        second.ctx, run.id, last.step_id, second.claim.fencing, StepResult.model_validate(ok([]))
    )
    await asyncio.wait_for(kit.worker.drive(second), DRIVE_S)
    assert run_row(su, run.id, "status") == ("succeeded",)
    # One step, two attempts, each its own record.
    assert [(r[0], r[1], r[2]) for r in step_rows(su, run.id) if r[0] == "produce"] == [
        ("produce", 1, "failed"),
        ("produce", 2, "succeeded"),
    ]
