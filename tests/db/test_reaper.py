# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The lease reaper on a schedule (oaf-orchestrator#54), and the fenced run end (#57).

Until 0003j nothing called A21: it was granted to ``oaf_maint``, whose password no deployment
holds, so a run whose worker was killed stayed ``running`` for ever. Now every worker process
sweeps lapsed leases on a task of its own, on its own login, and A21's advisory lock lets one
sweep at a time.

A killed worker is played the way it looks from the database: a claim was taken and its lease is
never renewed again. The lease is moved into the past by the superuser rather than waited out, so
each test measures the sweep's bound (one interval) and not the lease's 30 seconds.
"""

import asyncio
import logging
import time

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from oaf_orchestrator import worker_main
from oaf_orchestrator.engine.claim import claim_expired_runs, claim_run
from oaf_orchestrator.settings import Settings
from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows, _engine_for

#: How often the tests' reaper sweeps; production's is 10 seconds (``Settings.reap_every_s``).
REAP_EVERY_S = 0.2


def as_uuid(run_id: str) -> str:
    return run_id.partition("_")[2]


def lapse(su, run_id: str) -> None:
    """The worker holding this run is gone: its lease ran out a second ago."""
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (as_uuid(run_id),),
    )


def row_of(su, run_id: str) -> tuple[str, str | None, int]:
    row = su.execute(
        "SELECT status, status_reason, fencing FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert row is not None
    return row


def event_types(su, run_id: str) -> list[str]:
    found = su.execute(
        "SELECT type FROM m09_orchestrator.run_events WHERE run_id = %s ORDER BY seq",
        (as_uuid(run_id),),
    ).fetchall()
    return [r[0] for r in found]


async def wait_for_status(su, run_id: str, status: str, within_s: float) -> float:
    """Seconds until the run reached ``status``; fails the test once ``within_s`` has passed."""
    started = time.monotonic()
    while time.monotonic() - started < within_s:
        if row_of(su, run_id)[0] == status:
            return time.monotonic() - started
        await asyncio.sleep(0.05)
    pytest.fail(f"run {run_id} was not {status} within {within_s} s: {row_of(su, run_id)}")


# --- #54: the reaper is scheduled ------------------------------------------------------------


async def test_a_killed_workers_run_is_failed_by_a_live_worker_with_no_manual_call(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The worker process as deployed (``serve``): a run whose worker died, with no attempt left,
    is failed ``box_lost`` within one sweep interval of its lease running out. Nothing in the test
    calls the reaper."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    dead = await claim_run(worker_engine)  # the worker that dies: it claims and never renews
    assert dead is not None and dead.run_id == run.id
    lapse(su, run.id)

    settings = Settings(idle_poll_s=0.05, reap_every_s=REAP_EVERY_S)
    serving = asyncio.create_task(worker_main.serve(settings, worker=kit.worker))
    try:
        took = await wait_for_status(su, run.id, "failed", within_s=2 * REAP_EVERY_S + 3)
    finally:
        serving.cancel()
        try:
            await serving
        except asyncio.CancelledError:
            pass
    assert took <= 2 * REAP_EVERY_S + 3
    assert row_of(su, run.id)[:2] == ("failed", "box_lost")
    assert event_types(su, run.id)[-2:] == ["run.box.lost", "run.run.failed"]


async def test_a_killed_workers_run_with_an_attempt_left_is_requeued_by_the_reap_loop(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The other branch, through the same loop: an attempt left puts the run back in the queue,
    at its generation, for the next claim to raise."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    su.execute(
        "UPDATE m09_orchestrator.runs SET max_attempts = 3 WHERE id = %s", (as_uuid(run.id),)
    )
    dead = await claim_run(worker_engine)
    assert dead is not None
    lapse(su, run.id)

    stopping = asyncio.Event()
    settings = Settings(reap_every_s=REAP_EVERY_S)
    reaping = asyncio.create_task(worker_main._reap_loop(settings, kit.worker, stopping))
    try:
        await wait_for_status(su, run.id, "queued", within_s=2 * REAP_EVERY_S + 3)
    finally:
        stopping.set()
        await asyncio.wait_for(reaping, timeout=5)
    assert row_of(su, run.id) == ("queued", None, dead.fencing)
    assert event_types(su, run.id)[-1] == "run.box.lost"
    again = await claim_run(worker_engine)
    assert again is not None and again.fencing > dead.fencing and again.attempt == 2


# --- #54: one sweep at a time ----------------------------------------------------------------


async def test_a_second_worker_does_not_sweep_while_one_is_sweeping(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A21's advisory lock: while one worker's sweep is open, another's returns nothing **even for a
    lease the first did not lock**, and the run is reaped once the first sweep has ended.

    The lapsed run is made after the first sweep began, so ``FOR UPDATE SKIP LOCKED`` alone would
    let the second sweep take it: only the lock keeps it off.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    assert await claim_run(worker_engine) is not None

    other = _engine_for("oaf_worker")  # a second worker process: its own login, its own pool
    try:
        async with other.connect() as holder:
            sweep = await holder.begin()
            assert (
                await holder.execute(text("SELECT * FROM oaf.claim_expired_runs()"))
            ).all() == []
            lapse(su, run.id)  # lapses while the first sweep is still open
            assert await claim_expired_runs(worker_engine) == [], "two sweeps ran at once"
            assert row_of(su, run.id)[0] == "starting"
            await sweep.commit()
    finally:
        await other.dispose()
    reaped = await claim_expired_runs(worker_engine)
    assert [(r.run_id, r.outcome) for r in reaped] == [(run.id, "failed")]


async def test_two_worker_processes_reap_each_lapsed_run_exactly_once(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Two workers' reap loops over 20 lapsed runs: every run is reaped by exactly one of them,
    with one ``run.box.lost`` and one ``run.run.failed`` each."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    other = _engine_for("oaf_worker")
    other_kit = wiring(app_engine, other)
    # Twenty runs of one tenant held at once: above the default run cap of 10 (0003m), so the
    # tenant is given its own cap for the test, round the operator trigger as a fixture.
    with su.transaction():
        su.execute("SET LOCAL session_replication_role = replica")
        su.execute(
            "INSERT INTO m09_orchestrator.run_cap_overrides (tenant_id, cap) "
            "VALUES (CAST(split_part(%s, '_', 2) AS uuid), 20)",
            (caller.tenant_id,),
        )
    ids = []
    for n in range(20):
        run = await kit.service.start_run(caller.context(), start_request(key=f"reap-{n}"))
        assert await claim_run(worker_engine) is not None
        ids.append(run.id)
    for run_id in ids:
        lapse(su, run_id)

    reaped: list[list[str]] = [[], []]

    class Counting:
        def __init__(self, worker, into: list[str]) -> None:
            self.worker, self.into = worker, into

        async def reap_expired(self):
            found = await self.worker.reap_expired()
            self.into.extend(r.run_id for r in found)
            return found

    stopping = asyncio.Event()
    settings = Settings(reap_every_s=0.01)
    loops = [
        asyncio.create_task(worker_main._reap_loop(settings, Counting(w, into), stopping))
        for w, into in ((kit.worker, reaped[0]), (other_kit.worker, reaped[1]))
    ]
    try:
        for run_id in ids:
            await wait_for_status(su, run_id, "failed", within_s=10)
    finally:
        stopping.set()
        await asyncio.wait_for(asyncio.gather(*loops), timeout=5)
        await other.dispose()
    assert sorted(reaped[0] + reaped[1]) == sorted(ids), "a run was reaped twice or not at all"
    for run_id in ids:
        types = event_types(su, run_id)
        assert types.count("run.box.lost") == 1 and types.count("run.run.failed") == 1, types


async def test_a_lease_that_lapses_after_the_transaction_began_is_reaped(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A21 reads the lease on the wall clock: a lease still live when the sweep's transaction
    began, and lapsed by the time A21 runs in it, is reaped. Compared with ``now()`` (the
    transaction's start) it would be left for the next pass."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    assert await claim_run(worker_engine) is not None
    async with worker_engine.connect() as conn:
        sweep = await conn.begin()
        await conn.execute(text("SELECT 1"))  # the transaction's clock starts here
        su.execute(
            "UPDATE m09_orchestrator.runs SET lease_expires_at = clock_timestamp() "
            "+ interval '500 milliseconds' WHERE id = %s",
            (as_uuid(run.id),),
        )
        await asyncio.sleep(1.0)  # the lease lapses inside the open transaction
        reaped = (await conn.execute(text("SELECT * FROM oaf.claim_expired_runs()"))).all()
        await sweep.commit()
    assert [(r.run_id.hex, r.outcome) for r in reaped] == [(as_uuid(run.id), "failed")]
    assert row_of(su, run.id)[:2] == ("failed", "box_lost")


async def test_only_the_run_worker_may_reap(maint_engine, app_engine) -> None:
    """The body refuses every login but the worker's, whatever the grants say: ``oaf_maint``
    keeps 0002's grant (0003j ruling 1) and reaches the definer through its owner membership."""
    with pytest.raises(DBAPIError, match="only the run worker may reap"):
        async with maint_engine.begin() as conn:
            await conn.execute(text("SELECT * FROM oaf.claim_expired_runs()"))
    with pytest.raises(DBAPIError, match="permission denied"):
        async with app_engine.begin() as conn:
            await conn.execute(text("SELECT * FROM oaf.claim_expired_runs()"))


# --- #57: a stale worker's end is fenced ------------------------------------------------------


async def test_a_worker_whose_lease_lapsed_cannot_end_the_requeued_run(
    app_engine, worker_engine, rows: Rows, mint: str, su, caplog
) -> None:
    """oaf-orchestrator#57. A worker stalls past its lease; the reaper requeues the run at the
    **same** generation; the worker then wakes, finds its lease lost and ends the run.

    Before the fence its terminal write matched (same generation, not terminal) and turned the
    requeue into ``failed lease_lost``, spending the retry. Now the end is refused as stale
    (logged with ``run_operation.stale_fencing``) and writes nothing; the worker cleans up only
    its own box and credential, and the next claim takes the run at attempt 2.

    In production the claim's run credential lapses with its lease (0003b), which refuses that
    write first. Only the lease is moved here, so the credential is still live and the fence is
    what is measured.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    su.execute(
        "UPDATE m09_orchestrator.runs SET max_attempts = 3 WHERE id = %s", (as_uuid(run.id),)
    )
    stale = await kit.worker.claim_and_start()
    assert stale is not None and stale.box_id is not None
    await kit.worker._stop_heartbeat(stale)  # the worker stalls: no renewal reaches the row
    lapse(su, run.id)
    assert [r.outcome for r in await claim_expired_runs(worker_engine)] == ["requeued"]

    stale.verdict = ("failed", "lease_lost", None)  # what its heartbeat decides on waking
    with caplog.at_level(logging.WARNING, logger="oaf_orchestrator"):
        await kit.worker.drive(stale)

    refused = [r for r in caplog.records if getattr(r, "run_id", None) == run.id]
    assert [getattr(r, "code", None) for r in refused] == ["run_operation.stale_fencing"]

    assert row_of(su, run.id) == ("queued", None, stale.claim.fencing), "the requeue was undone"
    assert "run.run.failed" not in event_types(su, run.id)
    assert event_types(su, run.id)[-1] == "run.box.lost"
    # Its own box and its own credential; the broker tokens are the next claim's to revoke (A13).
    assert kit.log.after("start_box") == ["stop_box", "revoke_run_credential"]
    nxt = await claim_run(worker_engine)
    assert nxt is not None and nxt.attempt == 2 and nxt.fencing > stale.claim.fencing
