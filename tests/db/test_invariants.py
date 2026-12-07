# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The invariants an adversarial read of this slice turned up, each with its own test.

Every one of these is a defect that was in the code and is not any more. They are kept together
because they share a shape: each would have passed every other test in this repository, and each
would have been a security or correctness fault in a running installation.

* **A run credential could start any agent.** ``start_run`` admits a ``run`` credential, and a run
  may start only the children its own version pins -- a check that reads the run's recorded scope
  from M01 and is part of the child-run work this slice defers. Without it, one run could start
  anything in its tenant.
* **A retried start wrote M01 a scope per attempt.** The run scope was recorded before the
  idempotency key was looked up, so a client retrying a start left one unused scope per retry,
  each naming a run id that will never exist.
* **A box could report its neighbour's box lost.** ``report_box_state`` is reached with the box's
  own run credential and the wall admits every run of the tenant, so without the own-run check one
  box could end another run.
* **A requeued run went back to generation 0.** The next claim would then be generation 1 again --
  which the box of the *lost* claim, also at 1, would match. A generation must only ever rise.
* **A re-claimed run got a fresh full time limit.** The deadline was ``now() + limit`` at each
  claim rather than ``started_at + limit``, so a run that lost its box could outlive its limit by
  one whole limit per attempt.
"""

import uuid
from datetime import timedelta

import pytest
from oaf_kernel.errors import ApiError

from oaf_orchestrator.engine.claim import claim_expired_runs, claim_run
from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


async def test_a_run_credential_starts_only_a_pinned_child(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """``run.child_not_pinned`` (403), with the declared code rather than a generic refusal, for a
    child the parent's version does not pin -- and nothing is authorized or recorded for it."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    parent = await kit.service.start_run(caller.context(), start_request())
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'running', fencing = 1, started_at = now(), "
        "lease_owner = 'planted', lease_expires_at = now() + interval '30 seconds' WHERE id = %s",
        (as_uuid(parent.id),),
    )
    box = rows.run_credential_for(parent.id, caller.tenant_id)
    kit.log.calls.clear()

    with pytest.raises(ApiError) as raised:
        await kit.service.start_run(box.context(), start_request(key="child"))
    assert (raised.value.code, raised.value.status) == ("run.child_not_pinned", 403)
    assert kit.log.operations() == ["get_frozen"], (
        "only the parent's own frozen version was read; nothing was authorized or recorded"
    )


async def test_a_person_cannot_attach_a_run_to_a_parent(
    app_engine, worker_engine, rows: Rows
) -> None:
    """The other direction: a session may not hand-build a child, which would hand the parent's
    wait, limit and cancellation to a run it never started."""
    from oaf_kernel.contracts.m09_orchestrator import ParentLink

    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    parent = await kit.service.start_run(caller.context(), start_request())
    request = start_request(key="child").model_copy(
        update={"parent": ParentLink(run_id=parent.id, awaited=True)}
    )
    with pytest.raises(ApiError) as raised:
        await kit.service.start_run(caller.context(), request)
    assert raised.value.code == "auth.forbidden"


async def test_a_retried_start_records_no_second_run_scope(
    app_engine, worker_engine, rows: Rows
) -> None:
    """One scope per run, however many times the client retries its start."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    first = await kit.service.start_run(caller.context(), start_request(key="retried"))
    for _attempt in range(4):
        again = await kit.service.start_run(caller.context(), start_request(key="retried"))
        assert again.id == first.id

    assert list(kit.identity.scopes) == [first.id]
    assert kit.log.operations().count("record_run_scope") == 1
    # And the retries did not re-read the definition either: the key is looked up first.
    assert kit.log.operations().count("get_frozen") == 1


async def test_a_box_cannot_report_another_runs_box(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    mine = await kit.service.start_run(caller.context(), start_request(key="mine"))
    yours = await kit.service.start_run(caller.context(), start_request(key="yours"))
    for run_id in (mine.id, yours.id):
        su.execute(
            "UPDATE m09_orchestrator.runs SET status = 'running', fencing = 1 WHERE id = %s",
            (as_uuid(run_id),),
        )
    box = rows.run_credential_for(mine.id, caller.tenant_id)

    with pytest.raises(ApiError) as raised:
        await kit.service.report_box_state(box.context(), yours.id, 1, "lost", "crash")
    assert (raised.value.code, raised.value.status) == ("auth.forbidden", 403)
    events = await kit.service.read_events(caller.context(), yours.id, None, 50)
    assert [event.type for event in events.items] == ["run.run.queued"]


async def test_a_requeued_run_is_claimed_at_a_higher_generation(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A generation only ever rises, so the lost claim's box stays refused after a requeue."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    su.execute(
        "UPDATE m09_orchestrator.runs SET max_attempts = 3 WHERE id = %s", (as_uuid(run.id),)
    )
    first = await claim_run(worker_engine)
    assert first is not None and first.fencing == 1
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (as_uuid(run.id),),
    )
    assert [r.outcome for r in await claim_expired_runs(worker_engine)] == ["requeued"]

    second = await claim_run(worker_engine)
    assert second is not None
    assert second.fencing > first.fencing, "the lost claim's box would match this generation"
    assert second.attempt == 2
    # And the lost claim's box is told so, by the one check it makes on every call.
    assert await kit.service.claim_is_current(run.id, first.fencing) is False
    assert await kit.service.claim_is_current(run.id, second.fencing) is True


async def test_the_time_limit_runs_from_the_claim_not_from_each_attempt(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A re-claimed run keeps its original deadline, so attempts cannot extend it.

    Read off the worker's own deadline, because that is the value the limit is applied against: a
    test that only drove a run to a timeout would pass whichever start the deadline was measured
    from.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, max_run_time_s=600)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    started = su.execute(
        "SELECT started_at FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(run.id),)
    ).fetchone()
    assert started is not None and started[0] is not None
    assert active.deadline == started[0] + timedelta(seconds=600)
    from oaf_kernel.contracts.m09_orchestrator import RunEventIn

    await kit.service.append_events(
        active.ctx,
        run.id,
        active.claim.fencing,
        [RunEventIn(type="run.engine.finished", payload={})],
    )
    await kit.worker.drive(active)
