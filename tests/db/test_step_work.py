# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Step work (P4S-18) on the database: the claim checks of the two box-facing operations.

Slice 1 of oaf-orchestrator#9 decides no box step yet (the interpreter is not wired to
``runs.program_counter`` until slice 2), so what is tested here is the part that must already hold:
the row lock first, then the status, the generation and the lease on the wall clock, for both
``get_step_work`` and ``report_step_result``; and ``get_step_items``' refusals.
"""

import pytest
from oaf_kernel.contracts.m09_orchestrator import StepResult
from oaf_kernel.errors import ApiError

from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows

OK = StepResult(status="succeeded", outputs={}, error=None, duration_ms=1, tokens=None)


async def _run(app_engine, worker_engine, rows: Rows):
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    box = rows.run_credential_for(run.id, caller.tenant_id)
    return kit, caller, run, box


def _set(su, run_id: str, sql: str) -> None:
    su.execute(f"UPDATE m09_orchestrator.runs SET {sql} WHERE id = %s", (run_id.partition("_")[2],))


def _codes(raised: pytest.ExceptionInfo[ApiError]) -> tuple[str, int]:
    return raised.value.code, raised.value.status


async def test_step_work_checks_the_generation_and_the_lease(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    kit, _caller, run, box = await _run(app_engine, worker_engine, rows)
    _set(su, run.id, "status = 'running', fencing = 4, lease_expires_at = now() + interval '30 s'")

    # The current claim: no step is ready (204), and a report names no assigned step.
    assert await kit.service.get_step_work(box.context(), run.id, 4, "k1") is None
    with pytest.raises(ApiError) as unassigned:
        await kit.service.report_step_result(box.context(), run.id, "stp_" + "a" * 32, 4, OK)
    assert _codes(unassigned) == ("run.step_not_found", 404)

    for stale in (3, 5):
        with pytest.raises(ApiError) as get_stale:
            await kit.service.get_step_work(box.context(), run.id, stale, "k2")
        assert _codes(get_stale) == ("run_operation.stale_fencing", 409)
        with pytest.raises(ApiError) as report_stale:
            await kit.service.report_step_result(box.context(), run.id, "stp_x", stale, OK)
        assert _codes(report_stale) == ("run_operation.stale_fencing", 409)

    # The right generation with a lease that has lapsed on the wall clock is not the run's claim.
    _set(su, run.id, "lease_expires_at = clock_timestamp() - interval '1 second'")
    with pytest.raises(ApiError) as lapsed_get:
        await kit.service.get_step_work(box.context(), run.id, 4, "k3")
    assert _codes(lapsed_get) == ("run_operation.stale_fencing", 409)
    with pytest.raises(ApiError) as lapsed_report:
        await kit.service.report_step_result(box.context(), run.id, "stp_x", 4, OK)
    assert _codes(lapsed_report) == ("run_operation.stale_fencing", 409)


async def test_step_work_refuses_an_ended_run_and_other_credentials(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    kit, caller, run, box = await _run(app_engine, worker_engine, rows)
    with pytest.raises(ApiError) as person:
        await kit.service.get_step_work(caller.context(), run.id, 1, "k1")
    assert _codes(person) == ("auth.forbidden", 403)

    _set(su, run.id, "status = 'succeeded', fencing = 2, ended_at = now()")
    with pytest.raises(ApiError) as ended:
        await kit.service.get_step_work(box.context(), run.id, 2, "k1")
    assert _codes(ended) == ("run.ended", 409)
    with pytest.raises(ApiError) as ended_report:
        await kit.service.report_step_result(box.context(), run.id, "stp_x", 2, OK)
    assert _codes(ended_report) == ("run.ended", 409)


async def test_get_step_items_refusals(app_engine, worker_engine, rows: Rows, su) -> None:
    kit, caller, run, box = await _run(app_engine, worker_engine, rows)
    with pytest.raises(ApiError) as no_steps:
        await kit.service.get_step_items(caller.context(), run.id, "fetch", None)
    assert _codes(no_steps) == ("run.step_not_found", 404)
    with pytest.raises(ApiError) as by_box:  # a person's read; the box never calls it
        await kit.service.get_step_items(box.context(), run.id, "fetch", None)
    assert _codes(by_box) == ("auth.forbidden", 403)

    _set(su, run.id, "summary_only = true")
    with pytest.raises(ApiError) as not_kept:
        await kit.service.get_step_items(caller.context(), run.id, "fetch", None)
    assert _codes(not_kept) == ("run.data_not_kept", 409)
