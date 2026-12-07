# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The worker driving a run end to end: the lifecycle, the run-end order, and the time limit.

Three of the slice's named tests. Each one is about a **sequence** rather than a final value,
because that is what the rules in this repository are about: a run that ends succeeded tells you
nothing about whether its box was destroyed before its credential was revoked.

The box is played by the test, through the public append path with the claim's own run credential
-- which is exactly what a box does. There is no second channel: anything the worker learns, the
run's history records too.
"""

import asyncio
import importlib
from datetime import UTC, datetime, timedelta

import pytest
from oaf_kernel.contracts.m09_orchestrator import RunEventIn
from oaf_kernel.errors import ApiError

from oaf_orchestrator.engine.claim import claim_expired_runs
from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows
from tests.fakes import IMAGE_DIGEST, PROVIDER_ID

#: The lease, read from the migration that sets it rather than restated here.
LEASE_SECONDS: int = importlib.import_module(
    "oaf_orchestrator.migrations.versions.0003b_lease_bound_credentials"
).LEASE_SECONDS


class Clock:
    """A clock a test moves by hand, so a time limit is reached without waiting for it."""

    def __init__(self) -> None:
        self.now = datetime.now(UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


def age_run(su, run_id: str, seconds: float) -> None:
    """Move the run's start back by ``seconds``, on the row: the time limit is read on the
    database's clock (oaf-orchestrator#62), so a test reaches it by ageing the run rather than by
    moving the worker's clock."""
    su.execute(
        "UPDATE m09_orchestrator.runs SET started_at = started_at - make_interval(secs => %s) "
        " WHERE id = %s",
        (seconds, run_id.partition("_")[2]),
    )


def status_of(su, run_id: str) -> tuple[str, str | None, str | None]:
    row = su.execute(
        "SELECT status, status_reason, limit_hit FROM m09_orchestrator.runs WHERE id = %s",
        (run_id.partition("_")[2],),
    ).fetchone()
    assert row is not None
    return row


def credential_followed_the_lease(su, active) -> bool:
    """Whether the claim's run credential was lease-bound: minted at the lease, and never carried
    past the run's deadline (contract M9 *Run credentials*; 0003b)."""
    row = su.execute(
        "SELECT c.expires_at, r.started_at + make_interval(secs => r.max_run_time_s) "
        "  FROM oaf.credentials AS c, m09_orchestrator.runs AS r "
        " WHERE c.hash = %s AND r.id = %s",
        (active.claim.run_token_hash.get_secret_value(), active.run_id.partition("_")[2]),
    ).fetchone()
    assert row is not None, "the claim's credential is not in oaf.credentials"
    expires_at, deadline = row
    return bool(
        active.claim.lease_expires_at <= expires_at < deadline
        and expires_at - active.claim.lease_expires_at < timedelta(seconds=LEASE_SECONDS)
    )


async def play_box(kit, active, *events: RunEventIn) -> None:
    """Append events as the box, with the claim's credential and generation."""
    await kit.service.append_events(active.ctx, active.run_id, active.claim.fencing, list(events))


async def test_run_states_follow_the_lifecycle_exactly(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """``queued`` → ``starting`` → ``running`` → ``succeeded``, and the stream that records it.

    The event sequence is the assertion the slice names: ``run.run.queued``, ``run.run.starting``,
    ``run.run.started``, then the engine's three, then ``run.run.succeeded``. It is asserted as an
    equality, not as a subset: an extra transition in the middle is as wrong as a missing one.

    ``starting`` is observed by holding ``start_box`` open, because the worker claims, starts the
    box and moves to ``running`` inside one call, so there is no other moment to look at it.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.runner.gate = asyncio.Event()
    run = await kit.service.start_run(caller.context(), start_request())
    assert status_of(su, run.id) == ("queued", None, None)

    starting = asyncio.create_task(kit.worker.claim_and_start())
    for _ in range(200):  # bounded: the task either reaches start_box or the test fails
        await asyncio.sleep(0.01)
        if kit.log.operations() and kit.log.operations()[-1] == "start_box":
            break
    assert status_of(su, run.id) == ("starting", None, None)
    kit.runner.gate.set()
    active = await starting
    assert active is not None
    assert status_of(su, run.id) == ("running", None, None)

    await play_box(
        kit,
        active,
        RunEventIn(type="run.engine.started", payload={"engine_id": "minimal"}),
        RunEventIn(type="run.output.produced", payload={"output": {"answer": "42"}}),
        RunEventIn(type="run.engine.finished", payload={}),
    )
    await kit.worker.drive(active)

    assert status_of(su, run.id) == ("succeeded", None, None)
    events = await kit.service.read_events(caller.context(), run.id, None, 50)
    assert [event.type for event in events.items] == [
        "run.run.queued",
        "run.run.starting",
        "run.run.started",
        "run.engine.started",
        "run.output.produced",
        "run.engine.finished",
        "run.run.succeeded",
    ]
    assert [event.seq for event in events.items] == list(range(1, 8))
    ended = await kit.service.get_run(caller.context(), run.id)
    assert ended.output == {"answer": "42"}
    assert ended.ended_at is not None and ended.started_at is not None


async def test_run_end_order_stop_box_before_revocation(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """Rule 3: the terminal state, then ``stop_box``, then the broker tokens, then the credential.

    Read from one merged log, so this is a claim about a single sequence and not about three
    modules each having been called. The broker token goes **before** the run credential because a
    broker cache must be told to drop the grant while the credential that proves whose run it is
    still resolves; the credential goes last because the two calls before it were authenticated by
    it.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await play_box(kit, active, RunEventIn(type="run.engine.finished", payload={}))
    await kit.worker.drive(active)

    assert kit.log.after("start_box") == [
        "stop_box",
        "revoke_broker_tokens",
        "revoke_run_credential",
    ]
    # The box is gone, not merely asked to stop.
    assert kit.runner.runner.started
    box_id = kit.log.calls[[c[1] for c in kit.log.calls].index("stop_box")][2]
    box = await kit.runner.runner.get_box(active.ctx, str(box_id))
    assert box.status == "gone"
    assert (await kit.service.get_run(caller.context(), run.id)).status == "succeeded"


async def test_run_time_limit_times_out_and_destroys_box(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """``max_run_time`` is M9's, so M9 ends the run and the box goes through the same order.

    A run that is out of time but whose box is still running is not a run that finished. The limit
    is reached by ageing the run on its row rather than by waiting, and the box is checked to be
    **gone** rather than to have been asked to stop.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, max_run_time_s=60)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    # The engine started and is still going; nothing terminal has been reported.
    await play_box(kit, active, RunEventIn(type="run.engine.started", payload={}))
    # The claim's run credential is lease-bound: minted at the lease, never carried past the
    # run's deadline. Read before the run is aged below, which moves that deadline.
    assert credential_followed_the_lease(su, active)

    age_run(su, run.id, 61)
    await kit.worker.drive(active)

    assert status_of(su, run.id) == ("timed_out", "max_run_time", "max_run_time")
    assert kit.log.after("start_box") == [
        "stop_box",
        "revoke_broker_tokens",
        "revoke_run_credential",
    ]
    box_id = kit.log.calls[[c[1] for c in kit.log.calls].index("stop_box")][2]
    assert (await kit.runner.runner.get_box(active.ctx, str(box_id))).status == "gone"
    events = await kit.service.read_events(caller.context(), run.id, None, 50)
    assert [event.type for event in events.items][-1] == "run.run.timed_out"


async def test_a_run_inside_its_limit_is_not_timed_out(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The negative control: a worker that timed every run out would pass the test above."""
    caller = rows.credential("session")
    clock = Clock()
    kit = wiring(app_engine, worker_engine, max_run_time_s=60, now=clock)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    clock.advance(59)
    await play_box(kit, active, RunEventIn(type="run.engine.finished", payload={}))
    await kit.worker.drive(active)
    assert status_of(su, run.id) == ("succeeded", None, None)


async def _reclaimed(kit, su, worker_engine, run_id: str, *, spent_s: int):
    """Claim ``run_id``, let that worker die ``spent_s`` seconds into the run, have the reaper
    requeue it, and claim it again: the first claim and the second."""
    run_uuid = run_id.partition("_")[2]
    su.execute("UPDATE m09_orchestrator.runs SET max_attempts = 2 WHERE id = %s", (run_uuid,))
    first = await kit.worker.claim_and_start()
    assert first is not None and first.box_id is not None
    await kit.worker._stop_heartbeat(first)
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second', "
        "started_at = now() - make_interval(secs => %s) WHERE id = %s",
        (spent_s, run_uuid),
    )
    reaped = await claim_expired_runs(worker_engine)
    assert [(r.run_id, r.outcome) for r in reaped] == [(run_id, "requeued")]
    second = await kit.worker.claim_and_start()
    assert second is not None and second.claim.fencing > first.claim.fencing
    return first, second


async def test_a_run_reclaimed_past_its_time_limit_starts_no_box(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Issue 56: the time limit passed while no worker held the run. The reclaim starts **no**
    box; the run ends ``timed_out`` naming ``max_run_time`` through the run-end order, which stops
    the dead claim's box before the revocations."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, max_run_time_s=60)
    run = await kit.service.start_run(caller.context(), start_request())
    first, second = await _reclaimed(kit, su, worker_engine, run.id, spent_s=61)
    assert second.box_id == first.box_id, "the reclaim did not take over the dead claim's box"
    await asyncio.wait_for(kit.worker.drive(second), timeout=5)

    assert status_of(su, run.id) == ("timed_out", "max_run_time", "max_run_time")
    assert kit.log.operations().count("start_box") == 1, "the reclaim started a box"
    assert kit.log.after("start_box")[-3:] == [
        "stop_box",
        "revoke_broker_tokens",
        "revoke_run_credential",
    ]
    assert kit.log.calls[kit.log.operations().index("stop_box")][2] == first.box_id
    events = (await kit.service.read_events(caller.context(), run.id, None, 50)).items
    assert [e.type for e in events].count("run.run.started") == 1
    assert events[-1].type == "run.run.timed_out"
    assert events[-1].payload["reason"] == "max_run_time"


async def test_a_run_reclaimed_inside_its_time_limit_starts_a_box(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The negative control: a reclaim with time left starts a fresh box, as before."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, max_run_time_s=60)
    run = await kit.service.start_run(caller.context(), start_request())
    first, second = await _reclaimed(kit, su, worker_engine, run.id, spent_s=30)
    assert second.verdict is None and second.box_id not in (None, first.box_id)
    assert kit.log.operations().count("start_box") == 2
    await kit.worker._stop_heartbeat(second)


async def test_a_lagging_worker_clock_starts_no_box_after_the_limit(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Review P1 on issue 56: the limit passes while the spec is built, and the worker's clock lags
    an hour behind. The check before ``start_box`` reads the database's clock, so no box starts and
    the run ends ``timed_out`` naming ``max_run_time``."""
    caller = rows.credential("session")
    clock = Clock()
    clock.advance(-3600)
    kit = wiring(app_engine, worker_engine, max_run_time_s=60, now=clock)
    run = await kit.service.start_run(caller.context(), start_request())
    run_uuid = run.id.partition("_")[2]
    get_frozen = kit.agents.get_frozen

    async def slow_get_frozen(ctx, ref):
        # The run's 60 seconds run out while its definition is read: inside the spec build, after
        # the claim's own check.
        su.execute(
            "UPDATE m09_orchestrator.runs SET started_at = now() - interval '61 seconds' "
            "WHERE id = %s",
            (run_uuid,),
        )
        return await get_frozen(ctx, ref)

    kit.agents.get_frozen = slow_get_frozen  # type: ignore[method-assign]
    active = await kit.worker.claim_and_start()
    assert active is not None
    assert active.verdict == ("timed_out", "max_run_time", "max_run_time")
    await asyncio.wait_for(kit.worker.drive(active), timeout=5)
    assert "start_box" not in kit.log.operations()
    assert status_of(su, run.id) == ("timed_out", "max_run_time", "max_run_time")


async def test_a_fast_worker_clock_does_not_time_out_a_run_inside_its_limit(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The other direction: the worker's clock runs an hour ahead of the database's. The run is
    seconds into its 60, so the claim starts its box rather than timing it out."""
    caller = rows.credential("session")
    clock = Clock()
    clock.advance(3600)
    kit = wiring(app_engine, worker_engine, max_run_time_s=60, now=clock)
    await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    assert active.verdict is None and active.box_id is not None
    assert kit.log.operations().count("start_box") == 1
    await kit.worker._stop_heartbeat(active)


async def test_a_worker_clock_running_fast_does_not_end_a_live_run(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """oaf-orchestrator#62: the time limit is read on the database's clock while the run is
    underway. A worker whose own clock is an hour ahead must not end a run that is well inside
    its limit; it drives the run to the end its box reports."""
    caller = rows.credential("session")
    clock = Clock()
    kit = wiring(app_engine, worker_engine, max_run_time_s=600, now=clock)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await play_box(kit, active, RunEventIn(type="run.engine.started", payload={}))

    clock.advance(3600)
    # One pass with nothing terminal in the stream: the run goes on.
    assert await kit.worker.advance(active) is True
    assert active.verdict is None
    assert status_of(su, run.id)[0] == "running"

    await play_box(kit, active, RunEventIn(type="run.engine.finished", payload={}))
    await kit.worker.drive(active)
    assert status_of(su, run.id) == ("succeeded", None, None)


async def test_a_worker_clock_running_slow_still_ends_a_run_past_its_limit(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The other side of the test above: a worker whose clock lags an hour still ends a run
    whose limit has passed on the database's clock."""
    caller = rows.credential("session")
    clock = Clock()
    kit = wiring(app_engine, worker_engine, max_run_time_s=60, now=clock)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await play_box(kit, active, RunEventIn(type="run.engine.started", payload={}))

    clock.advance(-3600)
    age_run(su, run.id, 61)
    await kit.worker.drive(active)
    assert status_of(su, run.id) == ("timed_out", "max_run_time", "max_run_time")


async def test_an_engine_failure_fails_the_run_with_its_code(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await play_box(
        kit, active, RunEventIn(type="run.engine.failed", payload={"code": "engine.llm_error"})
    )
    await kit.worker.drive(active)
    assert status_of(su, run.id) == ("failed", "engine.llm_error", None)
    assert kit.log.after("start_box") == [
        "stop_box",
        "revoke_broker_tokens",
        "revoke_run_credential",
    ]


async def test_the_box_spec_carries_the_pinned_image_and_the_runs_provider_route(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """What the worker actually asked M10 for, read off the spec M10 was handed."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    spec = kit.runner.specs[-1]
    assert spec.run_id == run.id
    assert spec.kind == "agent"
    assert spec.image == IMAGE_DIGEST
    assert [binding.provider_id for binding in spec.routes] == [PROVIDER_ID]
    assert spec.fencing == active.claim.fencing
    assert spec.run_token.get_secret_value() == active.claim.run_token.get_secret_value()
    # Ended before the test leaves, because ``drive`` runs until the run reaches a verdict or its
    # time limit -- that is the engine's whole job -- so a test that drives a run it never ends
    # waits out the limit.
    await play_box(kit, active, RunEventIn(type="run.engine.finished", payload={}))
    await kit.worker.drive(active)


async def test_a_run_whose_provider_is_gone_fails_at_its_start(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A version pinned to a provider the tenant has removed must not start a box at all.

    Otherwise the box starts with a broker route to nothing, and the failure arrives as a tool
    error in the middle of a run instead of as a refusal at its start.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.providers.known.clear()
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    # Claimed, and already decided: the verdict is set at the start and recorded by ``drive``,
    # like every other one, so there is one place a run ends.
    assert active is not None and active.verdict == ("failed", "provider.not_found", None)
    assert active.box_id is None
    await kit.worker.drive(active)

    assert status_of(su, run.id) == ("failed", "provider.not_found", None)
    assert "start_box" not in kit.log.operations()
    # Nothing to stop, and the credential is still revoked: a run that never ran must not leave a
    # live run credential behind.
    assert kit.log.after("get_provider_route") == [
        "revoke_broker_tokens",
        "revoke_run_credential",
    ]


async def test_a_superseded_worker_writes_nothing_and_cleans_up_its_own_box(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Fencing, from the worker's side: a claim that is no longer the run's ends nothing.

    Without the generation in the terminal ``UPDATE``, the superseded worker would end a run that
    a second worker is driving. What it does clean up is its own: the box it started (its spec
    carries this generation, so the other claim's box has another id) and the run credential
    minted for this claim alone. The broker tokens are revoked by run id, so they are left to the
    claim that holds the run now.
    """
    caller = rows.credential("session")
    # The heartbeat is what tells a superseded worker to stop, so this test waits for one: a
    # tenth of a second here rather than the ten seconds a worker uses in production.
    kit = wiring(app_engine, worker_engine, renew_every_s=0.1)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None

    # Another worker takes the run over at a higher generation.
    su.execute(
        "UPDATE m09_orchestrator.runs SET fencing = fencing + 1, status = 'running' WHERE id = %s",
        (run.id.partition("_")[2],),
    )
    await play_box_refused(kit, active)
    await kit.worker.drive(active)

    assert status_of(su, run.id)[0] == "running", "the superseded worker ended a live run"
    assert kit.log.after("start_box") == ["stop_box", "revoke_run_credential"]
    assert kit.log.calls[kit.log.operations().index("stop_box")][2] == active.box_id


async def play_box_refused(kit, active) -> None:
    """The superseded claim's box is refused too, which is how it learns to stop."""
    with pytest.raises(ApiError) as raised:
        await play_box(kit, active, RunEventIn(type="run.engine.finished", payload={}))
    assert raised.value.code == "run_operation.stale_fencing"
