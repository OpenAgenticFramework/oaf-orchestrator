# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Pending actions against a real database: the race, the deadline, the resume, the schema.

The contract suite (``tests/contract/suite.py``) covers each operation through both doors. What is
here needs more than one transaction at a time, the worker, A15 or the catalogue:

* two answers at the same moment, exactly one wins (review focus 4);
* a passed deadline applies its outcome once, even after downtime, and never for a tenant that is
  not active;
* an approval resumes the waiting run in a fresh box, and the box of the claim that waited is
  stopped before that claim's credential is revoked;
* the table itself refuses what the rules forbid, so no code path can store it.
"""

import asyncio
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
from oaf_kernel.context import Actor
from oaf_kernel.contracts.m09_orchestrator import (
    PendingActionAnswer,
    PendingActionCreate,
    RunEventIn,
)
from oaf_kernel.db import scoped_transaction
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid
from oaf_kernel.internal import current_connection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.pending import PendingActionService
from oaf_orchestrator.pending.deadlines import apply_due_deadlines
from tests.db.support import start_request, wiring
from tests.db.test_internal_app import app, call
from tests.dbfixtures import Credential, Rows, _require_database
from tests.fakes import descriptor


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


def colleague(rows: Rows, of: Credential, kind: str = "session") -> Credential:
    return rows.credential(kind, tenant=as_uuid(of.tenant_id))  # type: ignore[arg-type]


def form(run_id: str | None = None, **extra: Any) -> PendingActionCreate:
    return PendingActionCreate.model_validate(
        {"kind": "form", "run_id": run_id, "subject": "x", "description": "y", **extra}
    )


APPROVE = PendingActionAnswer(decision="approve")
REJECT = PendingActionAnswer(decision="reject")


@pytest.fixture
def links(su: psycopg.Connection) -> Iterator[Any]:
    """M1's authority copy of each tenant's lifecycle state, which A15 reads; removed after."""
    planted: list[uuid.UUID] = []

    def set_state(tenant_id: str, state: str = "active") -> None:
        tenant = as_uuid(tenant_id)
        su.execute(
            "INSERT INTO oaf.tenant_links (tenant_id, state) VALUES (%s, %s) "
            "ON CONFLICT (tenant_id) DO UPDATE SET state = EXCLUDED.state",
            (tenant, state),
        )
        planted.append(tenant)

    yield set_state
    if planted:
        su.execute("DELETE FROM oaf.tenant_links WHERE tenant_id = ANY(%s)", (planted,))


def pending_service(app_engine: AsyncEngine, kit: Any) -> PendingActionService:
    return PendingActionService(
        engine=app_engine, identity=kit.identity, descriptors=(descriptor(can_resume=True),)
    )


def run_row(su: psycopg.Connection, run_id: str) -> tuple[Any, ...]:
    row = su.execute(
        "SELECT status, status_reason, fencing, lease_owner, box_id "
        "FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert row is not None
    return tuple(row)


def action_row(su: psycopg.Connection, action_id: str) -> tuple[Any, ...]:
    row = su.execute(
        "SELECT status, answered_by_kind FROM m09_orchestrator.pending_actions WHERE id = %s",
        (as_uuid(action_id),),
    ).fetchone()
    assert row is not None
    return tuple(row)


def event_types(su: psycopg.Connection, run_id: str) -> list[str]:
    found = su.execute(
        "SELECT type FROM m09_orchestrator.run_events WHERE run_id = %s ORDER BY seq",
        (as_uuid(run_id),),
    ).fetchall()
    return [row[0] for row in found]


def pass_the_deadline(su: psycopg.Connection, action_id: str) -> None:
    """The orchestrator was down past the deadline: the row says it passed an hour ago."""
    su.execute(
        "UPDATE m09_orchestrator.pending_actions SET deadline = now() - interval '1 hour' "
        "WHERE id = %s",
        (as_uuid(action_id),),
    )


# --- answered once -------------------------------------------------------------------------------


async def test_two_concurrent_answers_exactly_one_wins(
    app_engine, worker_engine, rows: Rows
) -> None:
    """Review focus 4, on a run-bound action and on a runless one."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    run = await kit.service.start_run(caller.context(), start_request())
    op1, op2 = colleague(rows, caller), colleague(rows, caller)
    for run_id in (run.id, None):
        made = await pending.create_pending_action(caller.context(), form(run_id))
        results = await asyncio.gather(
            pending.answer_pending_action(op1.context(), made.id, APPROVE),
            pending.answer_pending_action(op2.context(), made.id, REJECT),
            return_exceptions=True,
        )
        won = [r for r in results if not isinstance(r, BaseException)]
        lost = [r for r in results if isinstance(r, BaseException)]
        assert len(won) == 1 and len(lost) == 1, results
        assert isinstance(lost[0], ApiError)
        assert (lost[0].code, lost[0].status) == ("pending_action.already_answered", 409)


async def test_an_answer_waits_for_one_in_flight_and_then_finds_it_answered(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """The lock, observed: the second answer does not finish while the first holds the row, and
    once the first commits the second is refused -- never a second answer."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    run = await kit.service.start_run(caller.context(), start_request())
    made = await pending.create_pending_action(caller.context(), form(run.id))
    op1, op2 = colleague(rows, caller), colleague(rows, caller)

    first_ctx = op1.context()
    async with scoped_transaction(app_engine, first_ctx) as conn:
        token = current_connection.set(conn)
        try:
            await pending.answer_pending_action(first_ctx, made.id, APPROVE)
        finally:
            current_connection.reset(token)
        second = asyncio.create_task(pending.answer_pending_action(op2.context(), made.id, REJECT))
        await asyncio.sleep(0.5)
        assert not second.done(), "the second answer did not wait for the first"
    with pytest.raises(ApiError) as raised:
        await second
    assert (raised.value.code, raised.value.status) == ("pending_action.already_answered", 409)
    assert action_row(su, made.id) == ("approved", "session")
    assert event_types(su, run.id).count("run.pending_action.approved") == 1
    assert "run.pending_action.rejected" not in event_types(su, run.id)


async def test_who_may_create_or_answer_is_m1s_agent_run(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """M1 ``authorize`` on ``agent.run`` for a person; refused there, nothing is written."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    made = await pending.create_pending_action(caller.context(), form())
    assert ("m01", "authorize", "agent.run") in kit.log.calls
    kit.identity.allow = False
    for attempt in (
        lambda: pending.answer_pending_action(colleague(rows, caller).context(), made.id, APPROVE),
        lambda: pending.create_pending_action(caller.context(), form()),
    ):
        with pytest.raises(ApiError) as raised:
            await attempt()
        assert raised.value.code == "auth.forbidden"
    assert action_row(su, made.id) == ("open", None)
    count = su.execute("SELECT count(*) FROM m09_orchestrator.pending_actions").fetchone()
    assert count is not None and count[0] == 1


async def test_a_passed_deadline_is_expired_even_before_it_is_applied(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    deadline = datetime.now(UTC) + timedelta(minutes=5)
    made = await pending.create_pending_action(
        caller.context(), form(deadline=deadline, deadline_outcome="reject")
    )
    pass_the_deadline(su, made.id)
    with pytest.raises(ApiError) as raised:
        await pending.answer_pending_action(colleague(rows, caller).context(), made.id, APPROVE)
    assert (raised.value.code, raised.value.status) == ("pending_action.expired", 409)
    assert action_row(su, made.id) == ("open", None)


# --- deadlines (A15) -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("outcome", "status", "run_after"),
    [
        ("reject", "rejected", ("queued", "resumed")),
        ("fail_run", "expired", ("failed", "pending_action_timeout")),
        (None, "expired", ("queued", "resumed")),
    ],
)
async def test_deadline_wakes_once_after_downtime(
    app_engine, worker_engine, rows: Rows, su, links, outcome, status, run_after
) -> None:
    """The orchestrator was down past the deadline; the first pass after applies it, once, and a
    second pass -- or two at once -- applies nothing more."""
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    run = await kit.service.start_run(caller.context(), start_request())
    box = rows.run_credential_for(run.id, caller.tenant_id)
    deadline = datetime.now(UTC) + timedelta(minutes=5)
    extra: dict[str, Any] = {"deadline": deadline}
    if outcome is not None:
        extra["deadline_outcome"] = outcome
    made = await pending.create_pending_action(box.context(), form(run.id, **extra))
    assert await apply_due_deadlines(worker_engine) == 0  # not due yet: nothing applied
    pass_the_deadline(su, made.id)

    applied = await asyncio.gather(
        apply_due_deadlines(worker_engine), apply_due_deadlines(worker_engine)
    )
    assert sum(applied) == 1
    assert await apply_due_deadlines(worker_engine) == 0
    assert action_row(su, made.id) == (status, "deadline")
    assert run_row(su, run.id)[:2] == run_after
    types = event_types(su, run.id)
    assert types.count(f"run.pending_action.{status}") == 1
    assert types.count("run.run.failed") == (1 if outcome == "fail_run" else 0)


async def test_a_person_created_approve_deadline_approves(
    app_engine, worker_engine, rows: Rows, su, links
) -> None:
    """Reachable only for a person-created action (a run's is refused at creation)."""
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    deadline = datetime.now(UTC) + timedelta(minutes=5)
    made = await pending.create_pending_action(
        caller.context(), form(deadline=deadline, deadline_outcome="approve")
    )
    pass_the_deadline(su, made.id)
    assert await apply_due_deadlines(worker_engine) == 1
    assert action_row(su, made.id) == ("approved", "deadline")


@pytest.mark.parametrize("state", ["suspended", "deleted", None])
async def test_a_deadline_is_not_applied_for_a_tenant_that_is_not_active(
    app_engine, worker_engine, rows: Rows, su, links, state
) -> None:
    """0003c ruling 3: a suspended tenant's waiting run cannot resume. The deadline stays owed
    and is applied once the tenant is active again; ``None`` is a tenant with no lifecycle row."""
    caller = rows.credential("session")
    if state is not None:
        links(caller.tenant_id, state)
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    run = await kit.service.start_run(caller.context(), start_request())
    deadline = datetime.now(UTC) + timedelta(minutes=5)
    made = await pending.create_pending_action(
        caller.context(), form(run.id, deadline=deadline, deadline_outcome="reject")
    )
    pass_the_deadline(su, made.id)
    assert await apply_due_deadlines(worker_engine) == 0
    assert action_row(su, made.id) == ("open", None)
    assert run_row(su, run.id)[0] == "waiting"
    links(caller.tenant_id, "active")
    assert await apply_due_deadlines(worker_engine) == 1
    assert run_row(su, run.id)[:2] == ("queued", "resumed")


async def test_only_the_worker_may_apply_deadlines(app_engine) -> None:
    with pytest.raises(DBAPIError):
        await apply_due_deadlines(app_engine)


# --- waiting holds no box; an approval resumes in a fresh one -----------------------------------


async def test_approval_resumes_waiting_run_in_fresh_box(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    run = await kit.service.start_run(caller.context(), start_request())

    first = await kit.worker.claim_and_start()
    assert first is not None and first.box_id is not None
    assert run_row(su, run.id)[0] == "running"
    # The box asks a person, with its own claim's credential.
    made = await pending.create_pending_action(first.ctx, form(run.id))
    assert run_row(su, run.id)[0] == "waiting"
    kit.log.calls.clear()
    await kit.worker.drive(first)  # the worker parks the run
    status, reason, fencing, lease_owner, box_id = run_row(su, run.id)
    assert (status, reason, lease_owner, box_id) == ("waiting", None, None, None)
    # The box is stopped before the claim's credentials are revoked, and nothing ends the run.
    assert kit.log.operations() == ["stop_box", "revoke_broker_tokens", "revoke_run_credential"]
    assert "run.run.failed" not in event_types(su, run.id)

    await pending.answer_pending_action(colleague(rows, caller).context(), made.id, APPROVE)
    assert run_row(su, run.id)[:2] == ("queued", "resumed")

    second = await kit.worker.claim_and_start()
    assert second is not None and second.run_id == run.id
    assert second.box_id is not None and second.box_id != first.box_id
    assert second.claim.fencing == fencing + 1
    assert run_row(su, run.id)[:2] == ("running", None)
    await kit.service.append_events(
        second.ctx,
        run.id,
        second.claim.fencing,
        [
            RunEventIn(type="run.output.produced", payload={"output": {"answer": "approved"}}),
            RunEventIn(type="run.engine.finished", payload={}),
        ],
    )
    await kit.worker.drive(second)
    assert run_row(su, run.id)[0] == "succeeded"
    types = event_types(su, run.id)
    resumed = types.index("run.run.resumed")
    assert types[resumed - 1] == "run.run.started"
    assert types.index("run.run.waiting") < types.index("run.pending_action.approved") < resumed


async def test_an_answer_while_the_claim_holds_the_run_starts_no_second_box(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Review round 1: answered before the waiting claim has stopped its box, the run is not
    queued; no second claim exists until the first claim's park has stopped the box."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    run = await kit.service.start_run(caller.context(), start_request())
    first = await kit.worker.claim_and_start()
    assert first is not None and first.box_id is not None
    made = await pending.create_pending_action(first.ctx, form(run.id))
    await pending.answer_pending_action(colleague(rows, caller).context(), made.id, APPROVE)
    assert run_row(su, run.id)[:2] == ("waiting", "resume_requested")
    assert await kit.worker.claim_and_start() is None  # nothing claimable: the box still runs

    kit.log.calls.clear()
    await kit.worker.drive(first)  # the park stops the box, then queues the run
    assert run_row(su, run.id)[:2] == ("queued", "resumed")
    second = await kit.worker.claim_and_start()
    assert second is not None and second.box_id != first.box_id
    ops = kit.log.operations()
    assert ops.index("stop_box") < ops.index("start_box"), ops
    await kit.worker._stop_heartbeat(second)


async def test_a_recorded_resume_is_applied_once_the_lease_has_lapsed(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    """The waiting claim's worker died before parking: once its lease has run out, A15 queues
    the run the answer asked to resume (and not before)."""
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    run = await kit.service.start_run(caller.context(), start_request())
    first = await kit.worker.claim_and_start()
    assert first is not None
    await kit.worker._stop_heartbeat(first)  # the worker is gone
    made = await pending.create_pending_action(first.ctx, form(run.id))
    await pending.answer_pending_action(colleague(rows, caller).context(), made.id, APPROVE)
    assert await apply_due_deadlines(worker_engine) == 0
    assert run_row(su, run.id)[:2] == ("waiting", "resume_requested")
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (as_uuid(run.id),),
    )
    assert await apply_due_deadlines(worker_engine) == 1
    assert run_row(su, run.id)[:2] == ("queued", "resumed")


async def test_a_fail_run_deadline_while_the_claim_holds_the_run_is_applied_by_the_park(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    run = await kit.service.start_run(caller.context(), start_request())
    first = await kit.worker.claim_and_start()
    assert first is not None
    deadline = datetime.now(UTC) + timedelta(minutes=5)
    made = await pending.create_pending_action(
        first.ctx, form(run.id, deadline=deadline, deadline_outcome="fail_run")
    )
    pass_the_deadline(su, made.id)
    assert await apply_due_deadlines(worker_engine) == 1
    assert run_row(su, run.id)[:2] == ("waiting", "timeout_requested")
    await kit.worker.drive(first)
    assert run_row(su, run.id)[:2] == ("failed", "pending_action_timeout")
    assert event_types(su, run.id)[-1] == "run.run.failed"


async def test_a_waiting_run_past_its_time_limit_is_timed_out(
    app_engine, worker_engine, rows: Rows, su, links
) -> None:
    """Review round 1: a wait with no deadline does not stop the run's clock."""
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    run = await kit.service.start_run(caller.context(), start_request())
    made = await pending.create_pending_action(caller.context(), form(run.id))
    su.execute(
        "UPDATE m09_orchestrator.runs SET started_at = now() - interval '1 second' "
        "- make_interval(secs => max_run_time_s) WHERE id = %s",
        (as_uuid(run.id),),
    )
    assert await apply_due_deadlines(worker_engine) == 1
    row = su.execute(
        "SELECT status, limit_hit FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(run.id),)
    ).fetchone()
    assert tuple(row or ()) == ("timed_out", "max_run_time")
    assert action_row(su, made.id) == ("cancelled", None)
    assert event_types(su, run.id)[-2:] == ["run.pending_action.cancelled", "run.run.timed_out"]
    assert await apply_due_deadlines(worker_engine) == 0


async def test_a_cancel_asked_before_the_wait_ends_the_run_and_no_answer_resumes_it(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Review round 2: a cancel requested while the claim held the run, and the run then waiting
    with the marker still on it (the heartbeat path reads no event). The park ends it cancelled
    through the run-end order; an answer meanwhile is refused; a new wait is refused."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    run = await kit.service.start_run(caller.context(), start_request())
    first = await kit.worker.claim_and_start()
    assert first is not None
    await kit.service.cancel_run(caller.context(), run.id, "stop it")
    assert run_row(su, run.id)[:2] == ("running", "cancel_requested")
    with pytest.raises(ApiError) as raised:
        await pending.create_pending_action(first.ctx, form(run.id))
    assert raised.value.code == "pending_action.run_not_waitable"
    # The state the coordinator named, planted: waiting, marker kept, an open action.
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'waiting' WHERE id = %s", (as_uuid(run.id),)
    )
    action = uuid.uuid4()
    su.execute(
        "INSERT INTO m09_orchestrator.pending_actions (tenant_id, id, kind, run_id, "
        "created_by_kind, created_by_run, subject, description) "
        "VALUES (%s, %s, 'form', %s, 'run', %s, 's', 'd')",
        (as_uuid(caller.tenant_id), action, as_uuid(run.id), as_uuid(run.id)),
    )
    action_id = f"pact_{action.hex}"
    with pytest.raises(ApiError) as raised:
        await pending.answer_pending_action(colleague(rows, caller).context(), action_id, APPROVE)
    assert raised.value.code == "pending_action.already_answered"
    assert action_row(su, action_id) == ("open", None)

    kit.log.calls.clear()
    await kit.worker._park(first)
    assert run_row(su, run.id)[:2] == ("cancelled", "stop it")
    assert action_row(su, action_id) == ("cancelled", None)
    assert event_types(su, run.id)[-2:] == ["run.pending_action.cancelled", "run.run.cancelled"]
    assert kit.log.operations() == ["stop_box", "revoke_broker_tokens", "revoke_run_credential"]


async def test_an_answer_that_waited_on_the_lock_past_the_deadline_is_expired(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """Review round 2: the deadline is read on the wall clock once the lock is held, not at the
    answering transaction's start."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    made = await pending.create_pending_action(
        caller.context(),
        form(deadline=datetime.now(UTC) + timedelta(minutes=5), deadline_outcome="reject"),
    )
    su.execute(
        "UPDATE m09_orchestrator.pending_actions SET deadline = clock_timestamp() "
        "+ interval '1 second' WHERE id = %s",
        (as_uuid(made.id),),
    )
    url, _ = _require_database()
    with psycopg.connect(url) as holder:
        holder.execute(
            "SELECT 1 FROM m09_orchestrator.pending_actions WHERE id = %s FOR UPDATE",
            (as_uuid(made.id),),
        )
        answer = asyncio.create_task(
            pending.answer_pending_action(colleague(rows, caller).context(), made.id, APPROVE)
        )
        await asyncio.sleep(2.0)  # the deadline passes while the answer waits on the row
        assert not answer.done()
        holder.rollback()
    with pytest.raises(ApiError) as raised:
        await answer
    assert raised.value.code == "pending_action.expired"
    assert action_row(su, made.id) == ("open", None)


async def test_a_running_run_whose_engine_cannot_resume_is_not_put_waiting(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """It would have to keep its box and claim, and A74 renews no waiting run's lease."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    stuck = PendingActionService(
        engine=app_engine, identity=kit.identity, descriptors=(descriptor(can_resume=False),)
    )
    await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    with pytest.raises(ApiError) as raised:
        await stuck.create_pending_action(active.ctx, form(active.run_id))
    assert raised.value.code == "pending_action.run_not_waitable"
    assert run_row(su, active.run_id)[0] == "running"
    await kit.worker._stop_heartbeat(active)


async def test_a_run_that_ends_while_waiting_cancels_its_action(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The worker's verdict wins the race with the park: the action goes with the run."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    pending = pending_service(app_engine, kit)
    await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    made = await pending.create_pending_action(active.ctx, form(active.run_id))
    active.verdict = ("failed", "engine_failed", None)
    await kit.worker.drive(active)
    assert run_row(su, active.run_id)[0] == "failed"
    assert action_row(su, made.id) == ("cancelled", None)


# --- the creator rule compares people (oaf-orchestrator#61) --------------------------------------


@pytest.fixture
def people(su: psycopg.Connection) -> Iterator[Any]:
    """Users, their memberships and their API keys as M1 writes them, removed after.

    A key's ``api_keys.created_by`` is the boundary id of the session user who minted it; a buyer's
    first key has none. M1's A170 reads that row, so the key here is a real one, not a bare
    credential: its context names the key as its actor, as the resolver does.
    """
    users: list[uuid.UUID] = []
    keys: list[uuid.UUID] = []

    class People:
        def user(self, tenant: uuid.UUID) -> uuid.UUID:
            user = uuid.uuid4()
            su.execute(
                "INSERT INTO m01_identity.users (id, email, name) VALUES (%s, %s, 'p')",
                (user, f"{user.hex}@example.test"),
            )
            su.execute(
                "INSERT INTO oaf.memberships (user_id, tenant_id, role) VALUES (%s, %s, 'admin')",
                (user, tenant),
            )
            users.append(user)
            return user

        def key(
            self, rows: Rows, tenant: uuid.UUID, by: uuid.UUID | None
        ) -> tuple[Credential, Actor]:
            made = rows.credential("api_key", tenant=tenant, subject=by)
            found = su.execute(
                "SELECT credential_id FROM oaf.credentials WHERE hash = %s", (made.hash,)
            ).fetchone()
            assert found is not None
            key_id = uuid.UUID(str(found[0]))
            su.execute(
                "INSERT INTO m01_identity.api_keys "
                "(tenant_id, id, name, role, expires_at, created_by) "
                "VALUES (%s, %s, 'k', 'admin', now() + interval '1 day', %s)",
                (tenant, key_id, None if by is None else from_uuid(by, "usr")),
            )
            keys.append(key_id)
            return made, Actor(kind="api_key", id=from_uuid(key_id, "key"))

    yield People()
    if keys:
        su.execute("DELETE FROM m01_identity.api_keys WHERE id = ANY(%s)", (keys,))
    if users:
        su.execute("DELETE FROM oaf.memberships WHERE user_id = ANY(%s)", (users,))
        su.execute("DELETE FROM m01_identity.users WHERE id = ANY(%s)", (users,))


def created_by_user(su: psycopg.Connection, action_id: str) -> Any:
    row = su.execute(
        "SELECT created_by_user FROM m09_orchestrator.pending_actions WHERE id = %s",
        (as_uuid(action_id),),
    ).fetchone()
    assert row is not None
    return row[0]


async def test_an_action_made_with_my_key_is_refused_to_my_session(
    app_engine, worker_engine, rows: Rows, su, people
) -> None:
    tenant = uuid.uuid4()
    me = people.user(tenant)
    key, key_actor = people.key(rows, tenant, me)
    session = rows.credential("session", tenant=tenant, subject=me)
    pending = pending_service(app_engine, wiring(app_engine, worker_engine))
    made = await pending.create_pending_action(key.context(actor=key_actor), form())
    assert created_by_user(su, made.id) == me
    for answer in (APPROVE, REJECT):
        with pytest.raises(ApiError) as raised:
            await pending.answer_pending_action(session.context(), made.id, answer)
        assert raised.value.code == "pending_action.self_answer"
    assert action_row(su, made.id) == ("open", None)


async def test_an_action_made_in_my_session_is_refused_to_my_key(
    app_engine, worker_engine, rows: Rows, su, people
) -> None:
    tenant = uuid.uuid4()
    me = people.user(tenant)
    key, key_actor = people.key(rows, tenant, me)
    session = rows.credential("session", tenant=tenant, subject=me)
    pending = pending_service(app_engine, wiring(app_engine, worker_engine))
    made = await pending.create_pending_action(session.context(), form())
    assert created_by_user(su, made.id) == me
    with pytest.raises(ApiError) as raised:
        await pending.answer_pending_action(key.context(actor=key_actor), made.id, APPROVE)
    assert raised.value.code == "pending_action.self_answer"
    assert action_row(su, made.id) == ("open", None)


async def test_another_person_may_answer_through_a_session_or_a_key(
    app_engine, worker_engine, rows: Rows, su, people
) -> None:
    tenant = uuid.uuid4()
    me, them = people.user(tenant), people.user(tenant)
    my_key, my_key_actor = people.key(rows, tenant, me)
    their_key, their_key_actor = people.key(rows, tenant, them)
    their_session = rows.credential("session", tenant=tenant, subject=them)
    pending = pending_service(app_engine, wiring(app_engine, worker_engine))

    made = await pending.create_pending_action(my_key.context(actor=my_key_actor), form())
    assert created_by_user(su, made.id) == me
    answered = await pending.answer_pending_action(their_session.context(), made.id, APPROVE)
    assert answered.status == "approved"

    made = await pending.create_pending_action(my_key.context(actor=my_key_actor), form())
    answered = await pending.answer_pending_action(
        their_key.context(actor=their_key_actor), made.id, REJECT
    )
    assert answered.status == "rejected"


async def test_a_key_with_no_person_falls_back_to_the_subject_compare(
    app_engine, worker_engine, rows: Rows, su, people
) -> None:
    """A buyer's first key has no member behind it, so A170 names nobody: the action stores no
    person, the key itself is still refused by its subject, and a member may answer."""
    tenant = uuid.uuid4()
    member = people.user(tenant)
    buyer_key, buyer_actor = people.key(rows, tenant, None)
    member_session = rows.credential("session", tenant=tenant, subject=member)
    pending = pending_service(app_engine, wiring(app_engine, worker_engine))

    made = await pending.create_pending_action(buyer_key.context(actor=buyer_actor), form())
    assert created_by_user(su, made.id) is None
    with pytest.raises(ApiError) as raised:
        await pending.answer_pending_action(buyer_key.context(actor=buyer_actor), made.id, APPROVE)
    assert raised.value.code == "pending_action.self_answer"
    answered = await pending.answer_pending_action(member_session.context(), made.id, APPROVE)
    assert answered.status == "approved"


# --- the internal door ---------------------------------------------------------------------------


async def test_the_internal_door_answers_and_refuses_a_run_credential(
    app_engine, worker_engine, rows: Rows
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    built = app(app_engine, kit.service)
    token = rows.service("api")
    status, made = await call(
        built,
        "create_pending_action",
        {"req": form().model_dump(mode="json")},
        token=token,
        caller=caller,
        key="pa-create-1",
    )
    assert status == 200, made
    run = await kit.service.start_run(caller.context(), start_request())
    box = rows.run_credential_for(run.id, caller.tenant_id)
    status, body = await call(
        built,
        "answer_pending_action",
        {"action_id": made["id"], "answer": {"decision": "approve"}},
        token=token,
        caller=box,
        key="pa-answer-box",
    )
    assert status == 403, body
    status, body = await call(
        built,
        "answer_pending_action",
        {"action_id": made["id"], "answer": {"decision": "approve"}},
        token=token,
        caller=colleague(rows, caller),
        key="pa-answer-1",
    )
    assert (status, body["status"]) == (200, "approved")


# --- the schema refuses what the rules forbid ----------------------------------------------------


def insert(su: psycopg.Connection, **columns: Any) -> None:
    base: dict[str, Any] = {
        "tenant_id": uuid.uuid4(),
        "id": uuid.uuid4(),
        "kind": "form",
        "created_by_kind": "session",
        "created_by_subject": "usr_x",
        "subject": "s",
        "description": "d",
    }
    base.update(columns)
    names = ", ".join(base)
    marks = ", ".join(["%s"] * len(base))
    su.execute(
        f"INSERT INTO m09_orchestrator.pending_actions ({names}) VALUES ({marks})",  # noqa: S608
        tuple(base.values()),
    )


@pytest.mark.parametrize(
    "columns",
    [
        # A timeout is never a yes (R25).
        {
            "created_by_kind": "run",
            "created_by_subject": None,
            "created_by_run": uuid.uuid4(),
            "run_id": uuid.uuid4(),
            "deadline": datetime.now(UTC),
            "deadline_outcome": "approve",
        },
        # Only a deadline expires an action.
        {"status": "expired", "answered_by_kind": "session", "answered_at": datetime.now(UTC)},
        # An answered action has its answer time.
        {"status": "approved", "answered_by_kind": "session"},
        # A person creator names its subject; a run creator names its run.
        {"created_by_subject": None},
        {"created_by_kind": "run", "created_by_subject": None},
        # A run creator names no person (0003k).
        {
            "created_by_kind": "run",
            "created_by_subject": None,
            "created_by_run": uuid.uuid4(),
            "run_id": uuid.uuid4(),
            "created_by_user": uuid.uuid4(),
        },
        # An outcome needs a deadline.
        {"deadline_outcome": "reject"},
    ],
)
def test_the_table_refuses_what_the_rules_forbid(su: psycopg.Connection, columns) -> None:
    with pytest.raises(psycopg.errors.CheckViolation):
        insert(su, **columns)


def test_a_run_waits_for_one_open_action_at_a_time(su: psycopg.Connection) -> None:
    tenant, run = uuid.uuid4(), uuid.uuid4()
    try:
        insert(su, tenant_id=tenant, run_id=run)
        with pytest.raises(psycopg.errors.UniqueViolation):
            insert(su, tenant_id=tenant, run_id=run)
    finally:
        su.execute("DELETE FROM m09_orchestrator.pending_actions WHERE tenant_id = %s", (tenant,))
