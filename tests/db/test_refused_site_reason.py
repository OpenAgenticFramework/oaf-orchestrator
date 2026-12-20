# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A run whose agent gave up after a site was refused says the site was refused
(OpenAgenticFramework#180).

The web tool refuses a host the agent may not reach with ``tool.host_not_allowed``. The agent then
often stops, and its engine reports ``engine.gave_up``, which tells the person to try again and
report a fault. The refusal is the cause, so the run's reason is ``tool.host_not_allowed``.
"""

from oaf_kernel.contracts.m09_orchestrator import RunEventIn

from tests.db.support import start_request, wiring
from tests.db.test_worker import play_box, status_of
from tests.dbfixtures import Rows


def _tool_failed(run_id: str, code: str) -> RunEventIn:
    return RunEventIn(
        type="run.tool_call.completed",
        payload={
            "run_id": run_id,
            "step_id": "step-1",
            "tool_id": "web.fetch",
            "schema_version": 1,
            "error": {"code": code, "message": "refused"},
            "untrusted": False,
        },
    )


def _engine_failed(code: str) -> RunEventIn:
    return RunEventIn(type="run.engine.failed", payload={"code": code})


def _failed_reason(su, run_id: str) -> str | None:
    row = su.execute(
        "SELECT payload ->> 'reason' FROM m09_orchestrator.run_events "
        " WHERE run_id = %s AND type = 'run.run.failed'",
        (run_id.partition("_")[2],),
    ).fetchone()
    assert row is not None, "the run has no run.run.failed event"
    return row[0]


async def _ended(app_engine, worker_engine, rows: Rows, *events_of) -> tuple[str, object]:
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(rows.credential("session").context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await play_box(kit, active, *(make(run.id) for make in events_of))
    await kit.worker.drive(active)
    return run.id, kit


async def test_a_run_that_gave_up_after_a_refused_site_says_the_site_was_refused(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    run_id, _ = await _ended(
        app_engine,
        worker_engine,
        rows,
        lambda r: _tool_failed(r, "tool.host_not_allowed"),
        lambda r: _engine_failed("engine.gave_up"),
    )
    assert status_of(su, run_id) == ("failed", "tool.host_not_allowed", None)
    assert _failed_reason(su, run_id) == "tool.host_not_allowed"


async def test_a_run_that_gave_up_after_another_tool_failure_keeps_its_code(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    run_id, _ = await _ended(
        app_engine,
        worker_engine,
        rows,
        lambda r: _tool_failed(r, "tool.timeout"),
        lambda r: _engine_failed("engine.gave_up"),
    )
    assert status_of(su, run_id) == ("failed", "engine.gave_up", None)
    assert _failed_reason(su, run_id) == "engine.gave_up"


async def test_another_engine_failure_keeps_its_own_code_after_a_refused_site(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    run_id, _ = await _ended(
        app_engine,
        worker_engine,
        rows,
        lambda r: _tool_failed(r, "tool.host_not_allowed"),
        lambda r: _engine_failed("engine.llm_error"),
    )
    assert status_of(su, run_id) == ("failed", "engine.llm_error", None)


async def test_a_host_the_broker_refused_counts_as_a_refused_site(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(rows.credential("session").context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    su.execute(
        "UPDATE m09_orchestrator.runs SET denied_hosts = ARRAY['example.com'] WHERE id = %s",
        (run.id.partition("_")[2],),
    )
    await play_box(kit, active, _engine_failed("engine.gave_up"))
    await kit.worker.drive(active)
    assert status_of(su, run.id) == ("failed", "tool.host_not_allowed", None)
