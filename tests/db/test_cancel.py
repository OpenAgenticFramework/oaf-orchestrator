# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``cancelRun`` against a run a worker is driving: the *Run end* order, and surviving the worker.

A run that holds a claim is cancelled by its lease holder (contract M9 *Run credentials, claims,
waiting and run end*). ``cancelRun`` records the request -- a marker on the live row and
``run.run.cancel_requested`` in the stream -- and leaves the status, the lease and the fencing
alone. The worker then makes the whole run end itself: the terminal state and its event,
``stop_box``, the broker tokens, the run credential.

Leaving the lease alone is what makes the cancel durable. If the worker dies before applying it,
nobody has cleared anything: the lease runs out, the run is reclaimed like any lost claim, and the
next claim finds the marker and ends the run through the same order with its own credential.
"""

import asyncio

from oaf_kernel.contracts.m09_orchestrator import RunEventIn

from oaf_orchestrator.engine.claim import claim_expired_runs, renew_run_lease
from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows


def status_of(su, run_id: str) -> tuple[str, str | None]:
    row = su.execute(
        "SELECT status, status_reason FROM m09_orchestrator.runs WHERE id = %s",
        (run_id.partition("_")[2],),
    ).fetchone()
    assert row is not None
    return row


async def test_cancel_running_run_destroys_its_box_then_revokes(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A cancelled running run's box is gone and its credentials revoked, in the run-end order.

    The issue's *Done when*. The request answers the run still ``running``; the worker writes
    ``cancelled`` and ``run.run.cancelled {by, reason}`` first, then stops the box, then revokes.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None and active.box_id is not None
    await kit.service.append_events(
        active.ctx,
        active.run_id,
        active.claim.fencing,
        [RunEventIn(type="run.engine.started", payload={"engine_id": "minimal"})],
    )

    driving = asyncio.create_task(kit.worker.drive(active))
    await asyncio.sleep(0.05)
    assert not driving.done(), "the run ended before it was cancelled"

    asked = await kit.service.cancel_run(caller.context(), run.id, "by_hand")
    assert (asked.status, asked.status_reason) == ("running", "cancel_requested")
    # Under the 10 s heartbeat: the worker learns of the request from the stream.
    await asyncio.wait_for(driving, timeout=5)

    assert status_of(su, run.id) == ("cancelled", "by_hand")
    assert kit.log.after("start_box") == [
        "authorize",
        "stop_box",
        "revoke_broker_tokens",
        "revoke_run_credential",
    ]
    box = await kit.runner.runner.get_box(active.ctx, active.box_id)
    assert box.status == "gone"
    events = (await kit.service.read_events(caller.context(), run.id, None, 50)).items
    assert [event.type for event in events] == [
        "run.run.queued",
        "run.run.starting",
        "run.run.started",
        "run.engine.started",
        "run.run.cancel_requested",
        "run.run.cancelled",
    ]
    assert events[-1].payload == {
        "by": caller.context().actor.model_dump(mode="json"),
        "reason": "by_hand",
    }


async def test_cancel_while_starting_stops_the_box_the_start_made(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Asked while ``start_box`` is in flight: the box the start made is stopped, then revoked."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.runner.gate = asyncio.Event()
    run = await kit.service.start_run(caller.context(), start_request())
    starting = asyncio.create_task(kit.worker.claim_and_start())
    for _ in range(200):  # bounded: the task reaches start_box or the assertion below fails
        await asyncio.sleep(0.01)
        if "start_box" in kit.log.operations():
            break
    assert status_of(su, run.id)[0] == "starting"

    await kit.service.cancel_run(caller.context(), run.id, None)
    kit.runner.gate.set()
    active = await asyncio.wait_for(starting, timeout=10)
    assert active is not None
    await asyncio.wait_for(kit.worker.drive(active), timeout=5)

    assert status_of(su, run.id) == ("cancelled", None)
    assert kit.log.after("start_box")[-3:] == [
        "stop_box",
        "revoke_broker_tokens",
        "revoke_run_credential",
    ]
    assert kit.log.calls[kit.log.operations().index("stop_box")][2] == active.box_id


async def test_a_cancel_request_keeps_the_claims_lease(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The request clears nothing: the lease holder still renews, and the run is still live.

    This is the property the durability rests on. A cancel that cleared the lease or ended the
    run would leave its box and credentials with no claim from which anyone could clean them up.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await kit.service.cancel_run(caller.context(), run.id, "by_hand")
    assert status_of(su, run.id) == ("running", "cancel_requested")
    # Still this claim's, before any renewal: a lease cleared by the request would make the claim
    # not current, so M10's sweeper would take the box while the worker still holds it, and a dead
    # worker's run could never be reaped and reclaimed.
    assert await kit.service.claim_is_current(active.run_id, active.claim.fencing)
    assert await renew_run_lease(worker_engine, active.run_id, active.claim.fencing) is not None
    # A second request changes nothing and writes nothing.
    again = await kit.service.cancel_run(caller.context(), run.id, "again")
    assert again.status_reason == "cancel_requested"
    events = (await kit.service.read_events(caller.context(), run.id, None, 50)).items
    assert [e.type for e in events].count("run.run.cancel_requested") == 1
    await kit.worker._stop_heartbeat(active)


async def test_worker_dies_after_the_cancel_commit_and_a_second_worker_ends_it(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The first worker dies after the cancel is committed and before it applies it.

    Its lease runs out, the reaper requeues the run (an attempt is left), and the next claim
    finds the marker: it starts **no** box, writes ``cancelled`` with the first request's actor
    and reason, and makes both revocations with its own credential. ``revoke_broker_tokens`` is by
    run id, so it covers the dead claim's broker tokens too; the dead claim's box is no longer
    current, which is M10's sweeper's case.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    su.execute(
        "UPDATE m09_orchestrator.runs SET max_attempts = 2 WHERE id = %s",
        (run.id.partition("_")[2],),
    )
    first = await kit.worker.claim_and_start()
    assert first is not None and first.box_id is not None
    await kit.service.cancel_run(caller.context(), run.id, "by_hand")

    # The first worker dies: its heartbeat stops and it never drives the run again.
    await kit.worker._stop_heartbeat(first)
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (run.id.partition("_")[2],),
    )
    reaped = await claim_expired_runs(worker_engine)
    assert [(r.run_id, r.outcome) for r in reaped] == [(run.id, "requeued")]

    second = await kit.worker.claim_and_start()
    assert second is not None and second.claim.fencing > first.claim.fencing
    await asyncio.wait_for(kit.worker.drive(second), timeout=5)

    assert status_of(su, run.id) == ("cancelled", "by_hand")
    assert kit.log.operations().count("start_box") == 1, "the second claim started a box"
    # The dead claim's live box is stopped by the reclaim's run end, then the revocations.
    assert kit.log.after("start_box")[-3:] == [
        "stop_box",
        "revoke_broker_tokens",
        "revoke_run_credential",
    ]
    assert kit.log.calls[kit.log.operations().index("stop_box")][2] == first.box_id
    box = await kit.runner.runner.get_box(second.ctx, first.box_id)
    assert box.status == "gone"
    events = (await kit.service.read_events(caller.context(), run.id, None, 50)).items
    assert events[-1].type == "run.run.cancelled"
    assert events[-1].payload["by"] == caller.context().actor.model_dump(mode="json")


async def test_a_cancel_on_the_last_attempt_still_ends_cancelled_after_the_worker_dies(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """``max_attempts`` 1: without an attempt in hand the reaper would fail the run ``box_lost``.

    The request keeps one, so expiry requeues the run, and the reclaim -- which starts no box --
    ends it ``cancelled`` with the request's actor and reason, stopping the dead claim's box.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    first = await kit.worker.claim_and_start()
    assert first is not None and first.box_id is not None
    assert su.execute(
        "SELECT attempt, max_attempts FROM m09_orchestrator.runs WHERE id = %s",
        (run.id.partition("_")[2],),
    ).fetchone() == (1, 1)
    await kit.service.cancel_run(caller.context(), run.id, "by_hand")
    await kit.worker._stop_heartbeat(first)
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (run.id.partition("_")[2],),
    )
    reaped = await claim_expired_runs(worker_engine)
    assert [(r.run_id, r.outcome) for r in reaped] == [(run.id, "requeued")]

    second = await kit.worker.claim_and_start()
    assert second is not None
    await asyncio.wait_for(kit.worker.drive(second), timeout=5)

    assert status_of(su, run.id) == ("cancelled", "by_hand")
    assert kit.log.operations().count("start_box") == 1
    assert kit.log.calls[kit.log.operations().index("stop_box")][2] == first.box_id
    events = (await kit.service.read_events(caller.context(), run.id, None, 50)).items
    assert events[-1].type == "run.run.cancelled"
    assert events[-1].payload == {
        "by": caller.context().actor.model_dump(mode="json"),
        "reason": "by_hand",
    }


async def test_a_cancelled_thread_run_frees_its_thread(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """A cancel is a terminal transition of a thread run, so the thread is free afterwards."""
    from tests.contract.suite import MEMORY_VERSION
    from tests.db.support import AGENT_ID
    from tests.fakes import memory_agent

    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, MEMORY_VERSION, memory_agent())
    first = await kit.service.start_run(
        caller.context(),
        start_request(key="cancel-thread-1", version=MEMORY_VERSION, thread_key="chat"),
    )
    await kit.service.cancel_run(caller.context(), first.id, None)
    second = await kit.service.start_run(
        caller.context(),
        start_request(key="cancel-thread-2", version=MEMORY_VERSION, thread_key="chat"),
    )
    assert second.thread_id == first.thread_id
    assert second.status == "queued"
