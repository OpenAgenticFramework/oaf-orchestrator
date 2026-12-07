# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``listRunSteps`` on the database (contract M9 section 2 ``Step``, glue#356): a run's step rows in
``seq`` order (0003y), paged on that ``seq``, each node row's port, skip reason and outputs, and
``node_finished`` once every activation of the node has ended.

Runs are driven by the real wiring of ``tests/db/support.py``; the box is played by the test with
the claim's own credential, as in ``test_step_work_door.py``.
"""

import asyncio
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import psycopg
import pytest
from httpx import ASGITransport, AsyncClient
from oaf_kernel.contracts.m09_orchestrator import (
    DefinitionRef,
    ItemsRef,
    ItemsSummary,
    StartRunRequest,
    Step,
    StepError,
    StepResult,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.pagination import Page, PageParams, encode_cursor

from oaf_orchestrator.app import create_app
from oaf_orchestrator.settings import Settings
from tests.db.support import Wiring, wiring
from tests.dbfixtures import Rows
from tests.fakes import WORKFLOW_ID, frozen_workflow
from tests.interpreter.support import edge, node

DRIVE_S = 60
MB = 1_048_576
REF = ItemsRef(file_id="file_" + "c" * 32, count=200_000, size_bytes=40 * MB)

# Every item has n > 0, so ``check`` sends all of them out of ``true``: ``small`` is not taken.
BRANCHES = frozen_workflow(
    [
        node("manual", "trigger.manual"),
        node("check", "logic.if", condition="item.n > 0"),
        node("big", "logic.merge", inputs=1),
        node("small", "logic.merge", inputs=1),
    ],
    [
        edge("manual", "check"),
        edge("check", "big", "true", "in_1"),
        edge("check", "small", "false", "in_1"),
    ],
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


def start(key: str) -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(kind="workflow", id=WORKFLOW_ID, version=1),
        input={"items": [{"n": 1}, {"n": 2}]},
        idempotency_key=key,
    )


def ok(outputs: Any) -> StepResult:
    return StepResult(
        status="succeeded", outputs={"main": outputs}, error=None, duration_ms=1, tokens=None
    )


def uid(run_id: str) -> str:
    return run_id.partition("_")[2]


def step_ids(su: psycopg.Connection, run_id: str) -> set[str]:
    """Every ``step_id`` the run's ``run.step.*`` events carry."""
    return {
        r[0]
        for r in su.execute(
            "SELECT payload ->> 'step_id' FROM m09_orchestrator.run_events "
            "WHERE run_id = %s AND type LIKE 'run.step.%%'",
            (uid(run_id),),
        ).fetchall()
    }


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


async def listed(kit: Wiring, ctx: Any, run_id: str, limit: int = 200) -> list[Step]:
    """Every row, page by page, checking the pages join with no gap and no repeat."""
    rows: list[Step] = []
    cursor: str | None = None
    for _ in range(100):  # bounded: no test run has more than a handful of rows
        page = await kit.service.list_run_steps(ctx, run_id, PageParams(limit=limit, cursor=cursor))
        rows.extend(page.items)
        cursor = page.next_cursor
        if cursor is None:
            break
    else:
        raise AssertionError("listRunSteps did not end")
    assert [r.seq for r in rows] == sorted({r.seq for r in rows}), "not strictly increasing"
    return rows


def by_node(rows: list[Step]) -> dict[str | None, Step]:
    return {r.node_id: r for r in rows}


async def drive_to_end(kit: Wiring) -> None:
    active = await kit.worker.claim_and_start()
    assert active is not None
    await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)


async def test_each_node_is_one_row_in_seq_order_with_port_skip_and_outputs(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(BRANCHES)
    run = await kit.service.start_run(caller.context(), start("steps-1"))
    await drive_to_end(kit)

    whole = await listed(kit, caller.context(), run.id)
    assert [r.seq for r in whole] == list(range(1, len(whole) + 1))
    nodes = by_node(whole)
    assert set(nodes) == {"manual", "check", "big", "small"}
    assert len(whole) == 4
    for row in whole:
        # Every row is a node row of this run, ended, and finished: the run has ended.
        assert (row.run_id, row.item_index, row.parent_step_id) == (run.id, None, None)
        assert row.node_finished is True and row.ended_at is not None, row
    # The row's id is the step id its events carry, so a client following events finds it.
    assert {r.id for r in whole} <= step_ids(su, run.id)
    assert (nodes["check"].status, nodes["check"].port) == ("succeeded", "true")
    assert (nodes["small"].status, nodes["small"].skip_reason) == ("skipped", "branch_not_taken")
    assert nodes["small"].outputs == {}
    big = nodes["big"]
    assert big.status == "succeeded" and big.skip_reason is None
    assert big.outputs == {big.port or "main": ItemsSummary(count=2, items=[{"n": 1}, {"n": 2}])}

    # One row a page: the same rows, in the same order, and no cursor after the last.
    one_by_one = await listed(kit, caller.context(), run.id, limit=1)
    assert [r.id for r in one_by_one] == [r.id for r in whole]
    exact = await kit.service.list_run_steps(caller.context(), run.id, PageParams(limit=4))
    assert len(exact.items) == 4 and exact.next_cursor is None


async def test_a_summary_only_run_lists_its_steps_with_no_outputs(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(
        frozen_workflow(
            [node(n.id, n.kind.slug, **n.settings) for n in BRANCHES.nodes],
            [e.model_dump(mode="json", exclude_none=True) for e in BRANCHES.edges],
            summary_only=True,
        )
    )
    run = await kit.service.start_run(caller.context(), start("steps-summary"))
    await drive_to_end(kit)
    nodes = by_node(await listed(kit, caller.context(), run.id))
    assert set(nodes) == {"manual", "check", "big", "small"}
    assert all(r.outputs is None for r in nodes.values()), nodes
    # The record itself is kept: status, port, skip reason, times.
    assert (nodes["check"].status, nodes["check"].port) == ("succeeded", "true")
    assert nodes["small"].skip_reason == "branch_not_taken"


async def test_only_who_may_read_the_run_lists_its_steps(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The kinds of section 2 (session, api_key, delegation) behind the tenant wall, as getRun
    reads a run for a person; never a run credential, not even the run's own."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(BRANCHES)
    run = await kit.service.start_run(caller.context(), start("steps-auth"))
    await drive_to_end(kit)

    colleague = rows.credential("api_key", tenant=uuid.UUID(uid(caller.tenant_id)))
    assert len((await kit.service.list_run_steps(colleague.context(), run.id, PageParams())).items)

    stranger = rows.credential("session")  # another tenant
    for ctx, run_id in (
        (stranger.context(), run.id),
        (caller.context(), "run_" + uuid.uuid4().hex),
    ):
        with pytest.raises(ApiError) as hidden:
            await kit.service.list_run_steps(ctx, run_id, PageParams())
        assert (hidden.value.code, hidden.value.status) == ("run.not_found", 404)
    own = rows.run_credential_for(run.id, caller.tenant_id)
    with pytest.raises(ApiError) as box:
        await kit.service.list_run_steps(own.context(), run.id, PageParams())
    assert (box.value.code, box.value.status) == ("auth.forbidden", 403)

    # A cursor is a seq of the caller's tenant; anything else is a bad cursor.
    for cursor in (
        encode_cursor({"seq": "1"}, caller.context()),
        encode_cursor({"after": 1}, caller.context()),
        encode_cursor({"seq": 1}, stranger.context()),
    ):
        with pytest.raises(ApiError) as bad:
            await kit.service.list_run_steps(caller.context(), run.id, PageParams(cursor=cursor))
        assert bad.value.code == "request.bad_cursor"

    # The public route, as the gateway forwards it.
    app = create_app(Settings(), engine=app_engine, service=kit.service)
    service = {"Authorization": f"Service {rows.service('api')}"}
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://o") as client:
        mine = await client.get(
            f"/v1/runs/{run.id}/steps", params={"limit": 2}, headers={**service, **caller.behalf()}
        )
        assert mine.status_code == 200, mine.text
        page = Page[Step].model_validate(mine.json())
        assert [r.seq for r in page.items] == [1, 2] and page.next_cursor is not None
        rest = await client.get(
            f"/v1/runs/{run.id}/steps",
            params={"limit": 2, "cursor": page.next_cursor},
            headers={**service, **caller.behalf()},
        )
        assert [r["seq"] for r in rest.json()["items"]] == [3, 4]
        theirs = await client.get(
            f"/v1/runs/{run.id}/steps", headers={**service, **stranger.behalf()}
        )
        assert (theirs.status_code, theirs.json()["error"]["code"]) == (404, "run.not_found")
        boxed = await client.get(f"/v1/runs/{run.id}/steps", headers={**service, **own.behalf()})
        assert (boxed.status_code, boxed.json()["error"]["code"]) == (403, "auth.forbidden")


async def test_node_finished_waits_for_every_activation_of_the_node(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    """A failed attempt with a retry still to run is not finished; the node is finished once its
    last attempt ends. A row still going is never finished."""
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(two_box_steps(count=1, backoff="fixed", delay_s=3600))
    run = await kit.service.start_run(caller.context(), start("steps-retry"))
    ctx = caller.context()

    first = await kit.worker.claim_and_start()
    assert first is not None
    step = await kit.service.get_step_work(first.ctx, run.id, first.claim.fencing, "k1")
    assert step is not None and step.node_id == "produce"
    going = by_node(await listed(kit, ctx, run.id))
    assert going["manual"].node_finished is True  # ended, and nothing of it left to run
    assert going["produce"].status == "running" and going["produce"].node_finished is False
    assert going["produce"].outputs is None and going["produce"].ended_at is None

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
    retrying = [r for r in await listed(kit, ctx, run.id) if r.node_id == "produce"]
    assert [(r.attempt, r.status, r.node_finished) for r in retrying] == [(1, "failed", False)]

    su.execute(
        "UPDATE m09_orchestrator.waits SET wake_at = clock_timestamp() - interval '1 minute' "
        "WHERE run_id = %s AND kind = 'timer'",
        (uid(run.id),),
    )
    await kit.worker.apply_deadlines()
    second = await kit.worker.claim_and_start()
    assert second is not None
    again = await kit.service.get_step_work(second.ctx, run.id, second.claim.fencing, "k2")
    assert again is not None and again.attempt == 2
    await kit.service.report_step_result(
        second.ctx, run.id, again.step_id, second.claim.fencing, ok(REF.model_dump())
    )
    # Both attempts ended and nothing of ``produce`` is left: finished, on both of its rows.
    mid = [r for r in await listed(kit, ctx, run.id) if r.node_id == "produce"]
    assert [(r.attempt, r.status, r.node_finished) for r in mid] == [
        (1, "failed", True),
        (2, "succeeded", True),
    ]
    assert mid[0].id == mid[1].id  # one step, two attempts
    # The list the box stored by reference is reported by its count, not read back inline.
    assert mid[1].outputs == {"main": ItemsSummary(count=REF.count, items=REF)}

    last = await kit.service.get_step_work(second.ctx, run.id, second.claim.fencing, "k3")
    assert last is not None and last.node_id == "consume"
    await kit.service.report_step_result(
        second.ctx, run.id, last.step_id, second.claim.fencing, ok([])
    )
    await asyncio.wait_for(kit.worker.drive(second), DRIVE_S)
    done = await listed(kit, ctx, run.id)
    assert all(r.node_finished for r in done), [(r.node_id, r.attempt) for r in done]
    assert [r.seq for r in done] == list(range(1, len(done) + 1))


async def test_a_step_a_cancel_stopped_is_listed_cancelled_and_finished(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(two_box_steps())
    run = await kit.service.start_run(caller.context(), start("steps-cancel"))
    active = await kit.worker.claim_and_start()
    assert active is not None
    step = await kit.service.get_step_work(active.ctx, run.id, active.claim.fencing, "k1")
    assert step is not None
    cancelled = await kit.service.cancel_run(caller.context(), run.id, "planted")
    await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)
    ended = await kit.service.get_run(caller.context(), run.id)
    assert ended.status == "cancelled", cancelled

    produce = by_node(await listed(kit, caller.context(), run.id))["produce"]
    # The row itself still says running: nothing ended it but the run.
    stored = su.execute(
        "SELECT status FROM m09_orchestrator.steps WHERE run_id = %s AND node_id = 'produce'",
        (uid(run.id),),
    ).fetchone()
    assert stored == ("running",)
    assert (produce.status, produce.node_finished) == ("cancelled", True)
    assert produce.ended_at == ended.ended_at and produce.outputs == {}
