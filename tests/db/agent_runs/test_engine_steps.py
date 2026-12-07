# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""oaf-orchestrator#112 against a real database: an agent run's engine steps are its
``listRunSteps`` rows (contract M9 section 2 ``Step``: "``node_id`` is ``None`` for an agent run's
engine steps").

The box is played by the test with the claim's own run credential, as in
``test_llm_calls_and_snapshots.py``.
"""

from typing import Any

from oaf_kernel.contracts.m09_orchestrator import RunEventIn, Step
from oaf_kernel.pagination import PageParams
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.engine.worker import ActiveRun
from tests.db.support import Wiring, start_request, wiring
from tests.dbfixtures import Rows
from tests.fakes import PROVIDER_ID

MODEL = {"provider": PROVIDER_ID, "requested_model": "a-model"}
#: A count under a key the kernel's ``Usage`` does not have: text in the key's name, never kept.
USAGE = {"input_tokens": 7, "PLANTED key text": 1}


async def says(kit: Wiring, active: ActiveRun, *said: tuple[str, dict[str, Any]]) -> None:
    await kit.service.append_events(
        active.ctx,
        active.run_id,
        active.claim.fencing,
        [RunEventIn(type=t, payload=p) for t, p in said],
    )


async def claimed(kit: Wiring, run_id: str) -> ActiveRun:
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run_id and active.verdict is None
    return active


async def steps(kit: Wiring, ctx: Any, run_id: str, limit: int = 2) -> list[Step]:
    """Every row, page by page (small pages, so the cursor is exercised)."""
    rows: list[Step] = []
    cursor: str | None = None
    for _ in range(50):
        page = await kit.service.list_run_steps(ctx, run_id, PageParams(limit=limit, cursor=cursor))
        rows.extend(page.items)
        cursor = page.next_cursor
        if cursor is None:
            return rows
    raise AssertionError("listRunSteps did not end")


async def test_agent_run_engine_steps_are_its_step_rows(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, mint: str, su
) -> None:
    """A model call started then completed is one row; a tool call that reports an error is a
    failed row; a completion with nothing open (an engine that reports only completions) is a row
    already ended; a call still open is ``running``. Every row has ``node_id`` and ``item_index``
    ``None`` and ``seq`` strictly increasing, and nothing a tool said is kept on the row."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await claimed(kit, run.id)
    assert await steps(kit, caller.context(), run.id) == []

    await says(
        kit,
        active,
        ("run.engine.started", {}),
        ("run.llm_call.started", MODEL),
        ("run.llm_call.completed", {**MODEL, "latency_ms": 5, "usage": USAGE}),
        ("run.tool_call.started", {"tool_id": "t", "schema_version": 1, "input": {"q": "x"}}),
    )
    await says(
        kit,
        active,
        (
            "run.tool_call.completed",
            {"tool_id": "t", "schema_version": 1, "output": None, "error": {"code": "boom"}},
        ),
        ("run.llm_call.completed", {**MODEL, "latency_ms": 3}),
        ("run.llm_call.started", MODEL),
        ("run.log.appended", {"line": "not a step"}),
    )
    listed = await steps(kit, caller.context(), run.id)
    assert [r.status for r in listed] == ["succeeded", "failed", "succeeded", "running"]
    assert [r.seq for r in listed] == sorted({r.seq for r in listed})
    assert all(r.node_id is None and r.item_index is None for r in listed)
    assert all(r.parent_step_id is None and r.attempt == 1 for r in listed)
    assert len({r.id for r in listed}) == 4
    ended = listed[:3]
    assert all(r.started_at is not None and r.ended_at is not None for r in ended)
    assert all(r.node_finished and r.outputs == {} for r in ended)
    live = listed[3]
    assert (live.ended_at, live.node_finished, live.outputs) == (None, False, None)
    kept = su.execute(
        "SELECT tokens, input, output, error FROM m09_orchestrator.steps WHERE run_id = %s "
        "ORDER BY seq",
        (run.id.partition("_")[2],),
    ).fetchall()
    assert kept[0][0] == {"input_tokens": 7}
    assert all(r[1:] == (None, None, None) for r in kept)
    await kit.worker._stop_heartbeat(active)


async def test_a_step_id_pairs_a_completion_with_its_own_start(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, mint: str, su
) -> None:
    """Two model calls open at once, each with its ``step_id``: each completion ends its own row,
    not the newest one. A completion with no id ends a row started with one. A ``step_id`` outside
    the admitted shape is never stored."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await claimed(kit, run.id)
    planted = "PLANTED step id with spaces"
    await says(
        kit,
        active,
        ("run.llm_call.started", {**MODEL, "step_id": "s1"}),
        ("run.llm_call.started", {**MODEL, "step_id": "s2"}),
        ("run.llm_call.completed", {**MODEL, "step_id": "s1", "latency_ms": 1}),
        ("run.tool_call.completed", {"tool_id": "t", "schema_version": 1, "step_id": planted}),
        ("run.tool_call.started", {"tool_id": "t", "schema_version": 1, "step_id": "s3"}),
        # The engine left the id off the completion only: it still ends the named row.
        ("run.tool_call.completed", {"tool_id": "t", "schema_version": 1}),
    )
    listed = await steps(kit, caller.context(), run.id)
    assert [r.status for r in listed] == ["succeeded", "running", "succeeded", "succeeded"]
    nodes = [
        r[0]
        for r in su.execute(
            "SELECT node_id FROM m09_orchestrator.steps WHERE run_id = %s ORDER BY seq",
            (run.id.partition("_")[2],),
        ).fetchall()
    ]
    assert nodes == [
        "engine:llm_call:s1",
        "engine:llm_call:s2",
        "engine:tool_call",
        "engine:tool_call:s3",
    ]
    await kit.worker._stop_heartbeat(active)
