# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Long-lived runs against a real database (P3-5c, design 6.6, contract M9 section 2).

Ordered input, pause to a workspace snapshot, resume in a fresh box, the wait a non-resumable
engine holds in its own box, and the stop rule (P3S-12). The box is played by the test with the
claim's own run credential, as ``oaf-box`` would call ``appendRunEvents`` and ``listRunInputs``.

Two of the names are the kernel's M09 phase 3 names (``tests/contract/test_m09_phase3.py`` maps
them here): ``test_long_lived_input_acknowledged_in_sequence_order`` and
``test_waiting_run_of_non_resumable_engine_keeps_its_box``, with the kernel's assertions in this
repository's terms.

**Agent runs that are long-lived.** An agent run is long-lived exactly when its frozen
definition says so (``FrozenAgent.long_lived``, oaf-kernel#175), and it pauses after the
definition's own ``limits.idle_pause_s``. The tests that need one -- the stop rule, and an engine
that cannot resume -- publish such a version before the start (``long_lived_agent``), with the
shortest pause M06 admits, one second. A diagnostic run is long-lived from its input
(``long_lived: true``), end to end.
"""

import asyncio
import time
import uuid
from typing import Any

import pytest
from oaf_kernel.contracts.m09_orchestrator import (
    DefinitionRef,
    RunEventIn,
    StartRunRequest,
)
from oaf_kernel.contracts.m10_runner import WorkspaceSnapshot
from oaf_kernel.db import scoped_transaction
from oaf_kernel.errors import ApiError
from sqlalchemy import text

from oaf_orchestrator.diagnostic.definition import DIAGNOSTIC_DEFINITION
from oaf_orchestrator.engine.claim import claim_expired_runs, renew_run_lease
from oaf_orchestrator.engine.worker import ActiveRun
from oaf_orchestrator.long_lived.pause import mark_paused
from oaf_orchestrator.long_lived.resume import queue_input, resume_held_wait
from tests.db.support import AGENT_ID, Wiring, start_request, wiring
from tests.db.test_children import Tree
from tests.dbfixtures import Rows
from tests.fakes import descriptor, frozen_agent

#: How long a run must be quiet to be paused in these tests, and how long they wait for it.
IDLE_S = 0.4
QUIET_S = 0.6
#: The same for a long-lived agent run: its frozen ``idle_pause_s``, whose least is one second.
AGENT_IDLE_S = 1
AGENT_QUIET_S = 1.3
#: A snapshot M10 might answer, for the tests that call the pause's write directly.
PLANTED_SNAPSHOT = WorkspaceSnapshot(file_id="file_planted", digest="sha256:" + "c" * 64)


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


def long_lived(*, key: str = "ll-1", summary_only: bool = False) -> StartRunRequest:
    body: dict[str, Any] = {"actions": [{"kind": "sleep", "seconds": 1}], "long_lived": True}
    if summary_only:
        body["summary_only"] = True
    return StartRunRequest(definition=DIAGNOSTIC_DEFINITION, input=body, idempotency_key=key)


def row(su, run_id: str, *cols: str) -> tuple[Any, ...]:
    found = su.execute(
        f"SELECT {', '.join(cols)} FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(run_id),)
    ).fetchone()
    assert found is not None
    return tuple(found)


def events(su, run_id: str) -> list[tuple[str, dict[str, Any]]]:
    found = su.execute(
        "SELECT type, payload FROM m09_orchestrator.run_events WHERE run_id = %s ORDER BY seq",
        (as_uuid(run_id),),
    ).fetchall()
    return [(r[0], r[1]) for r in found]


async def box_says(kit: Wiring, active: ActiveRun, *said: tuple[str, dict[str, Any]]) -> None:
    await kit.service.append_events(
        active.ctx,
        active.run_id,
        active.claim.fencing,
        [RunEventIn(type=t, payload=p) for t, p in said],
    )


async def subject_live(app_engine, active: ActiveRun) -> bool:
    """Whether M01 still resolves the claim's run credential (``oaf.current_subject()``)."""
    try:
        async with scoped_transaction(app_engine, active.ctx) as conn:
            found = (await conn.execute(text("SELECT oaf.current_subject()"))).scalar_one_or_none()
    except Exception:
        return False
    return found is not None


async def claimed(kit: Wiring, run_id: str) -> ActiveRun:
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run_id and active.verdict is None
    return active


def long_lived_agent(kit: Wiring) -> None:
    """Version 1 of the agent, republished long-lived with a one-second pause (module docstring)."""
    kit.agents.publish(AGENT_ID, 1, frozen_agent(long_lived=True, idle_pause_s=AGENT_IDLE_S))


# --- ordered input ------------------------------------------------------------------------------


async def test_long_lived_input_acknowledged_in_sequence_order(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(ctx, long_lived())
    assert run.long_lived is True
    claim = await claimed(kit, run.id)
    acks = [
        (await kit.service.send_input(ctx, run.id, {"message": f"planted {n}"})).seq
        for n in range(3)
    ]
    assert acks == [1, 2, 3]
    inputs = await kit.service.list_inputs(claim.ctx, run.id, claim.claim.fencing, 0)
    assert [(i.seq, i.payload) for i in inputs] == [
        (n + 1, {"message": f"planted {n}"}) for n in range(3)
    ]
    later = await kit.service.list_inputs(claim.ctx, run.id, claim.claim.fencing, 2)
    assert [i.seq for i in later] == [3]
    received = [p["seq"] for t, p in events(su, run.id) if t == "run.input.received"]
    assert received == [1, 2, 3]
    one_shot = await kit.service.start_run(
        ctx,
        StartRunRequest(
            definition=DIAGNOSTIC_DEFINITION,
            input={"actions": [{"kind": "sleep", "seconds": 1}]},
            idempotency_key="one-shot",
        ),
    )
    with pytest.raises(ApiError) as refused:
        await kit.service.send_input(ctx, one_shot.id, {"message": "planted"})
    assert (refused.value.code, refused.value.status) == ("run.not_long_lived", 409)
    await kit.worker._stop_heartbeat(claim)


async def test_inputs_sent_at_once_are_numbered_one_after_another(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Twelve inputs sent together, each in its own transaction: twelve acknowledgements, 1 to 12,
    each number once. The run's row lock orders them; without it two read the same next number."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), long_lived())
    sends = (
        kit.service.send_input(caller.context(), run.id, {"message": f"m{n}"}) for n in range(12)
    )
    # Bounded: a queue that does not serialise its inputs can wedge on its own unique key.
    acks = await asyncio.wait_for(asyncio.gather(*sends), timeout=30)
    assert sorted(a.seq for a in acks) == list(range(1, 13))
    stored = su.execute(
        "SELECT seq, payload ->> 'message' FROM m09_orchestrator.run_inputs WHERE run_id = %s "
        "ORDER BY seq",
        (as_uuid(run.id),),
    ).fetchall()
    # Each acknowledgement names the row its own input was stored under.
    by_seq = {a.seq: n for n, a in enumerate(acks)}
    assert [(s, m) for s, m in stored] == [(s, f"m{by_seq[s]}") for s in range(1, 13)]


async def test_input_is_refused_once_the_run_ended_and_listed_only_at_the_current_claim(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(ctx, long_lived())
    claim = await claimed(kit, run.id)
    with pytest.raises(ApiError) as box_sends:
        await kit.service.send_input(claim.ctx, run.id, {"message": "from the box"})
    assert box_sends.value.code == "auth.forbidden"
    with pytest.raises(ApiError) as stale:
        await kit.service.list_inputs(claim.ctx, run.id, claim.claim.fencing + 1, 0)
    assert stale.value.code == "run_operation.stale_fencing"
    other = rows.credential("session")
    with pytest.raises(ApiError) as hidden:
        await kit.service.send_input(other.context(), run.id, {"message": "across the wall"})
    assert hidden.value.code == "run.not_found"
    await kit.service.cancel_run(ctx, run.id, "done")
    await kit.worker.drive(claim)
    assert row(su, run.id, "status")[0] == "cancelled"
    with pytest.raises(ApiError) as ended:
        await kit.service.send_input(ctx, run.id, {"message": "too late"})
    assert (ended.value.code, ended.value.status) == ("run.not_accepting_input", 409)


async def test_summary_only_run_keeps_no_input_once_it_is_handled(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), long_lived(summary_only=True))
    claim = await claimed(kit, run.id)
    await kit.service.send_input(caller.context(), run.id, {"message": "secret plan"})
    # The box needs it before it is handled ...
    [queued] = await kit.service.list_inputs(claim.ctx, run.id, claim.claim.fencing, 0)
    assert queued.payload == {"message": "secret plan"}
    await box_says(kit, claim, ("run.input.accepted", {"seq": 1}))
    # ... and nothing of it is kept after.
    kept = su.execute(
        "SELECT payload, handled_at IS NOT NULL FROM m09_orchestrator.run_inputs WHERE run_id = %s",
        (as_uuid(run.id),),
    ).fetchone()
    assert kept == (None, True)
    await kit.worker._stop_heartbeat(claim)


# --- a wait that keeps its box ------------------------------------------------------------------


async def test_waiting_run_of_non_resumable_engine_keeps_its_box(tree: Tree, app_engine) -> None:
    """The parent's engine cannot resume. Its awaited child puts it ``waiting``; the box, the claim
    and the credential stay; when the child ends, A15 marks it and it resumes in the same box."""
    tree.kit.worker._descriptors = (descriptor(can_resume=False),)
    parent = await tree.parent()
    box = parent.box_id
    assert box is not None and parent.can_resume is False
    child = await tree.child(parent)
    assert tree.row(parent.run_id, "status")[0] == "waiting"
    assert await tree.kit.worker.advance(parent) is True
    assert parent.holding and not parent.parked
    # Its engine cannot resume, so the box, the claim and the credential stay.
    assert ("m10", "stop_box", box) not in tree.kit.log.calls
    assert ("m01", "revoke_run_credential", parent.run_id) not in tree.kit.log.calls
    assert tree.row(parent.run_id, "box_id", "lease_owner IS NOT NULL") == (box, True)
    assert await tree.kit.service.claim_is_current(parent.run_id, parent.claim.fencing) is True
    assert await subject_live(app_engine, parent) is True
    # The heartbeat still holds it: A74 renews a waiting run's lease while its claim holds it.
    assert await renew_run_lease(tree.worker_engine, parent.run_id, parent.claim.fencing)
    # The box may still report while it waits.
    await tree.kit.service.append_events(
        parent.ctx,
        parent.run_id,
        parent.claim.fencing,
        [RunEventIn(type="run.log.appended", payload={"line": "still here"})],
    )

    c = await tree.claim(child.id)
    await tree.finish(c)
    assert await tree.sweep() == 1
    assert tree.row(parent.run_id, "status", "status_reason") == ("waiting", "resume_requested")
    assert await tree.kit.worker.advance(parent) is True
    assert not parent.holding
    assert tree.row(parent.run_id, "status", "status_reason", "box_id") == ("running", None, box)
    assert ("run.run.resumed", {"run_id": parent.run_id, "wait_kind": "child", "box_id": box}) in (
        tree.events(parent.run_id)
    )
    assert ("m10", "stop_box", box) not in tree.kit.log.calls
    await tree.finish(parent)
    assert tree.row(parent.run_id, "status")[0] == "succeeded"
    assert ("m10", "stop_box", box) in tree.kit.log.calls


async def test_a_held_wait_cancelled_meanwhile_stops_its_own_box(tree: Tree) -> None:
    tree.kit.worker._descriptors = (descriptor(can_resume=False),)
    parent = await tree.parent()
    await tree.child(parent)
    await tree.kit.worker.advance(parent)
    assert parent.holding
    await tree.service.cancel_run(tree.caller.context(), parent.run_id, "no longer needed")
    await tree.kit.worker.drive(parent)
    assert tree.row(parent.run_id, "status", "box_id") == ("cancelled", None)
    ops = tree.kit.log.operations()
    assert ops.index("stop_box") < ops.index("revoke_run_credential")


# --- pause and resume ---------------------------------------------------------------------------


async def test_paused_run_holds_no_box_and_resumes_from_snapshot(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine, idle_pause_s=IDLE_S)
    run = await kit.service.start_run(ctx, long_lived())
    first = await claimed(kit, run.id)
    assert kit.runner.specs[-1].idle_pause_s == 1
    assert kit.runner.specs[-1].workspace_snapshot is None  # a first box starts empty
    assert (await kit.service.send_input(ctx, run.id, {"message": "one"})).seq == 1
    await box_says(kit, first, ("run.input.accepted", {"seq": 1}))
    await box_says(kit, first, ("run.output.produced", {"answer": "first answer"}))
    await asyncio.sleep(QUIET_S)
    await kit.worker.drive(first)

    # Paused: the workspace saved through the box, then the box, the claim and the credential gone.
    [(snapped_box, snapshot)] = kit.runner.snapshots
    assert snapped_box == first.box_id
    assert row(su, run.id, "status", "status_reason", "box_id", "lease_owner") == (
        "waiting",
        "paused",
        None,
        None,
    )
    ops = kit.log.operations()
    assert (
        ops.index("snapshot_workspace") < ops.index("stop_box") < ops.index("revoke_run_credential")
    )
    said = events(su, run.id)
    assert ("run.run.paused", {"run_id": run.id, "snapshot_file_id": snapshot}) in said
    # oaf-kernel#175: M10's whole answer, recorded on the run in the pause's transaction.
    [answer] = kit.runner.answers
    assert answer.file_id == snapshot
    assert row(su, run.id, "workspace_snapshot_file_id", "workspace_snapshot_digest") == (
        answer.file_id,
        answer.digest,
    )
    assert (await kit.service.get_run(ctx, run.id)).status == "waiting"
    assert await kit.service.claim_is_current(run.id, first.claim.fencing) is False
    assert await renew_run_lease(worker_engine, run.id, first.claim.fencing) is None
    # A paused run is not an orphan: the lease reaper leaves it where it is.
    assert [r for r in await claim_expired_runs(worker_engine) if r.run_id == run.id] == []
    assert row(su, run.id, "status", "status_reason")[1] == "paused"

    # Input while paused: acknowledged in order, and the run goes back in the queue.
    assert (await kit.service.send_input(ctx, run.id, {"message": "two"})).seq == 2
    assert row(su, run.id, "status", "status_reason") == ("queued", "resumed")
    second = await claimed(kit, run.id)
    assert second.box_id is not None and second.box_id != first.box_id
    # The fresh box restores the recorded snapshot (M10 reads it back from M18 and checks it).
    assert kit.runner.specs[-1].workspace_snapshot == answer
    assert second.claim.fencing > first.claim.fencing
    assert (
        "run.run.resumed",
        {"run_id": run.id, "wait_kind": "input", "box_id": second.box_id},
    ) in events(su, run.id)
    assert row(su, run.id, "status", "status_reason") == ("running", None)
    # The old box cannot read on; the fresh one reads after the input it last accepted.
    with pytest.raises(ApiError) as stale:
        await kit.service.list_inputs(first.ctx, run.id, first.claim.fencing, 0)
    assert stale.value.code in ("run_operation.stale_fencing", "auth.unauthenticated")
    owed = await kit.service.list_inputs(second.ctx, run.id, second.claim.fencing, 1)
    assert [(i.seq, i.payload) for i in owed] == [(2, {"message": "two"})]
    # Answered after the resume, in seq order.
    await box_says(
        kit,
        second,
        ("run.input.accepted", {"seq": 2}),
        ("run.output.produced", {"answer": "second answer"}),
        ("run.engine.finished", {}),
    )
    await kit.worker.drive(second)
    assert row(su, run.id, "status")[0] == "succeeded"
    accepted = [p["seq"] for t, p in events(su, run.id) if t == "run.input.accepted"]
    assert accepted == [1, 2]


async def test_input_during_the_pause_is_applied_by_the_park(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """An input that arrives while the worker is still stopping the paused box: the lease is still
    on the row, so it is marked for the park, and the park queues the run as it lets go -- never a
    second box beside the first."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, idle_pause_s=IDLE_S)
    run = await kit.service.start_run(caller.context(), long_lived())
    first = await claimed(kit, run.id)
    seen: list[tuple[Any, ...]] = []

    async def meanwhile() -> None:
        await kit.service.send_input(caller.context(), run.id, {"message": "late"})
        seen.append(row(su, run.id, "status", "status_reason"))
        assert await kit.worker.claim_and_start() is None, "claimed while the box was stopping"

    kit.runner.on_stop = meanwhile
    await asyncio.sleep(QUIET_S)
    await kit.worker.drive(first)
    assert seen == [("waiting", "resume_requested")]
    assert row(su, run.id, "status", "status_reason", "lease_owner") == ("queued", "resumed", None)
    again = await claimed(kit, run.id)
    owed = await kit.service.list_inputs(again.ctx, run.id, again.claim.fencing, 0)
    assert [i.seq for i in owed] == [1]
    await kit.worker._stop_heartbeat(again)


async def test_input_during_the_snapshot_hands_the_run_to_a_box_restored_from_it(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """An input commits while M10 is taking the snapshot, so the locked re-check refuses the pause.
    The snapshot has already quiesced the box, and M10 has no call that thaws it: the worker must
    not keep the frozen box. The snapshot is recorded, the box stopped and the run queued as
    resumed; the next claim restores the snapshot in a fresh box and handles the input."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, idle_pause_s=IDLE_S)
    run = await kit.service.start_run(caller.context(), long_lived())
    first = await claimed(kit, run.id)
    taken = kit.runner.snapshot_workspace

    async def input_meanwhile(ctx: Any, box_id: str, fencing: int) -> Any:
        answer = await taken(ctx, box_id, fencing)  # the box is quiesced from here on
        await kit.service.send_input(caller.context(), run.id, {"message": "mid-snapshot"})
        return answer

    kit.runner.snapshot_workspace = input_meanwhile  # type: ignore[method-assign]
    await asyncio.sleep(QUIET_S)
    # Bounded: a worker that kept the frozen box would drive it until the run's time limit.
    await asyncio.wait_for(kit.worker.drive(first), timeout=10)
    [answer] = kit.runner.answers
    # Not kept: the frozen box was stopped, the claim and its credential given up, the run queued.
    assert ("m10", "stop_box", first.box_id) in kit.log.calls
    ops = kit.log.operations()
    order = ("snapshot_workspace", "stop_box", "revoke_run_credential")
    assert [ops.index(op) for op in order] == sorted(ops.index(op) for op in order)
    assert row(su, run.id, "status", "status_reason", "lease_owner", "box_id") == (
        "queued",
        "resumed",
        None,
        None,
    )
    assert row(su, run.id, "workspace_snapshot_file_id", "workspace_snapshot_digest") == (
        answer.file_id,
        answer.digest,
    )
    again = await claimed(kit, run.id)
    assert again.box_id != first.box_id
    assert kit.runner.specs[-1].workspace_snapshot == answer  # the file is used, not left behind
    owed = await kit.service.list_inputs(again.ctx, run.id, again.claim.fencing, 0)
    assert [(i.seq, i.payload) for i in owed] == [(1, {"message": "mid-snapshot"})]
    await box_says(
        kit,
        again,
        ("run.input.accepted", {"seq": 1}),
        ("run.output.produced", {"answer": "handled"}),
        ("run.engine.finished", {}),
    )
    await kit.worker.drive(again)
    assert row(su, run.id, "status")[0] == "succeeded"


async def test_a_run_with_input_still_owed_is_not_paused(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, idle_pause_s=IDLE_S)
    run = await kit.service.start_run(caller.context(), long_lived())
    active = await claimed(kit, run.id)
    await kit.service.send_input(caller.context(), run.id, {"message": "not yet taken"})
    await asyncio.sleep(QUIET_S)
    assert await kit.worker.advance(active) is True
    assert kit.runner.snapshots == [] and not active.parked
    await box_says(kit, active, ("run.input.accepted", {"seq": 1}))
    # Accepted is started, not finished: a quiet period later the run is still not paused.
    await asyncio.sleep(QUIET_S)
    assert await kit.worker.advance(active) is True
    assert kit.runner.snapshots == []
    await box_says(kit, active, ("run.output.produced", {"answer": "done"}))
    # Answering is an event: the run is busy again, and is paused only after another quiet period.
    assert await kit.worker.advance(active) is True
    assert kit.runner.snapshots == []
    await asyncio.sleep(QUIET_S)
    assert await kit.worker.advance(active) is False
    assert active.parked and len(kit.runner.snapshots) == 1
    await kit.worker.drive(active)
    assert row(su, run.id, "status_reason")[0] == "paused"


async def test_a_refused_snapshot_keeps_the_box_and_is_asked_again(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, idle_pause_s=IDLE_S)
    kit.runner.fail_snapshot = 1
    run = await kit.service.start_run(caller.context(), long_lived())
    active = await claimed(kit, run.id)
    await asyncio.sleep(QUIET_S)
    assert await kit.worker.advance(active) is True
    assert row(su, run.id, "status", "box_id") == ("running", active.box_id)
    assert "run.run.paused" not in [t for t, _ in events(su, run.id)]
    assert ("m10", "stop_box", active.box_id) not in kit.log.calls
    # Not asked again at once ...
    assert await kit.worker.advance(active) is True
    assert kit.log.operations().count("snapshot_workspace") == 1
    # ... but after another idle period.
    await asyncio.sleep(QUIET_S)
    assert await kit.worker.advance(active) is False
    await kit.worker.drive(active)
    assert row(su, run.id, "status", "status_reason") == ("waiting", "paused")


async def test_long_lived_run_of_engine_that_cannot_resume_is_never_paused(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, idle_pause_s=IDLE_S, can_resume=False)
    long_lived_agent(kit)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await claimed(kit, run.id)
    assert active.long_lived and not active.can_resume
    await asyncio.sleep(AGENT_QUIET_S)
    assert await kit.worker.advance(active) is True
    assert kit.runner.snapshots == []
    assert row(su, run.id, "status", "box_id") == ("running", active.box_id)
    await kit.worker._stop_heartbeat(active)


# --- the stop rule (P3S-12) ---------------------------------------------------------------------


async def test_stopped_agent_long_lived_run_drains_queue_then_ends(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine, idle_pause_s=IDLE_S)
    long_lived_agent(kit)
    run = await kit.service.start_run(ctx, start_request())
    active = await claimed(kit, run.id)
    assert (await kit.service.send_input(ctx, run.id, {"message": "before the stop"})).seq == 1
    kit.agents.stop(AGENT_ID)
    with pytest.raises(ApiError) as refused:
        await kit.service.send_input(ctx, run.id, {"message": "after the stop"})
    assert (refused.value.code, refused.value.status) == ("run.not_accepting_input", 409)
    # The queue is not drained yet: input 1 is still owed, so the run carries on.
    await asyncio.sleep(AGENT_QUIET_S)
    assert await kit.worker.advance(active) is True
    assert row(su, run.id, "status")[0] == "running"
    await box_says(
        kit,
        active,
        ("run.input.accepted", {"seq": 1}),
        ("run.output.produced", {"answer": "the last answer"}),
    )
    await asyncio.sleep(AGENT_QUIET_S)
    await kit.worker.drive(active)
    # Drained and finished: it ends rather than pausing, since nothing more can reach it.
    assert row(su, run.id, "status", "status_reason") == ("succeeded", "agent_stopped")
    assert kit.runner.snapshots == []
    assert ("m10", "stop_box", active.box_id) in kit.log.calls


async def test_a_test_run_of_a_stopped_agent_still_takes_input(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A test run runs a draft's snapshot, and a draft is never "published": the stop rule is not
    asked of it, or every long-lived test run would refuse its first input."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.agents.freeze("snp_planted_ll", frozen_agent(long_lived=True))
    run = await kit.service.start_run(
        caller.context(),
        StartRunRequest(
            definition=DefinitionRef(kind="agent", id=AGENT_ID, test_snapshot_id="snp_planted_ll"),
            input={"message": "hi"},
            test=True,
            idempotency_key="ll-test",
        ),
    )
    assert run.long_lived is True
    kit.agents.stop(AGENT_ID)
    assert (await kit.service.send_input(caller.context(), run.id, {"message": "x"})).seq == 1


# --- every decision after the run's row lock (review round 1) ----------------------------------


async def test_a_pause_that_waited_on_an_input_does_not_pause(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """``sendRunInput`` holds the run's row lock while the pause asks for it. The pause reads idle
    only after the lock, in a statement of its own, so it sees the input that lock protected."""
    caller = rows.credential("session")
    ctx = caller.context()
    kit = wiring(app_engine, worker_engine, idle_pause_s=IDLE_S)
    run = await kit.service.start_run(ctx, long_lived())
    active = await claimed(kit, run.id)
    await kit.worker._stop_heartbeat(active)
    await asyncio.sleep(QUIET_S)

    async def pause() -> bool:
        async with scoped_transaction(worker_engine, active.ctx) as conn:
            return await mark_paused(
                conn, active.ctx, run.id, active.claim.fencing, PLANTED_SNAPSHOT, IDLE_S
            )

    async with scoped_transaction(app_engine, ctx) as conn:
        await queue_input(conn, ctx, run.id, {"message": "in flight"})
        pausing = asyncio.create_task(pause())
        await asyncio.sleep(0.3)
        assert not pausing.done(), "the pause did not wait for the input's lock"
    assert await asyncio.wait_for(pausing, timeout=10) is False
    assert row(su, run.id, "status", "status_reason") == ("running", None)


async def test_a_lease_that_runs_out_mid_input_still_wakes_the_paused_run(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The pause's claim is live when the input takes the lock and gone by the time the input is
    stored (a trigger slows the insert past the lease). Whether a claim holds the run is decided in
    the statement that wakes it, so the run is queued, never left paused with input owed."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), long_lived())
    active = await claimed(kit, run.id)
    await kit.worker._stop_heartbeat(active)
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'waiting', status_reason = 'paused', "
        "lease_expires_at = clock_timestamp() + interval '150 milliseconds' WHERE id = %s",
        (as_uuid(run.id),),
    )
    su.execute(
        "CREATE FUNCTION m09_orchestrator.planted_slow_input() RETURNS trigger "
        "LANGUAGE plpgsql AS $planted$ BEGIN PERFORM pg_sleep(0.4); RETURN NEW; END $planted$"
    )
    su.execute(
        "CREATE TRIGGER planted_slow_input BEFORE INSERT ON m09_orchestrator.run_inputs "
        "FOR EACH ROW EXECUTE FUNCTION m09_orchestrator.planted_slow_input()"
    )
    try:
        ack = await kit.service.send_input(caller.context(), run.id, {"message": "late"})
    finally:
        su.execute("DROP TRIGGER planted_slow_input ON m09_orchestrator.run_inputs")
        su.execute("DROP FUNCTION m09_orchestrator.planted_slow_input()")
    assert ack.seq == 1
    assert row(su, run.id, "status", "status_reason", "lease_owner", "box_id") == (
        "queued",
        "resumed",
        None,
        None,
    )


async def test_a_stopped_agents_run_with_input_arriving_at_the_drain_is_not_ended(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """An input committed while the worker asks M06 about the stop is seen under the run's row
    lock before the run is ended, and the run carries on to deliver it."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, idle_pause_s=IDLE_S)
    long_lived_agent(kit)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await claimed(kit, run.id)
    kit.agents.stop(AGENT_ID)
    asked = kit.agents.current_published

    async def meanwhile(ctx: Any, agent_id: str) -> Any:
        su.execute(
            "INSERT INTO m09_orchestrator.run_inputs (tenant_id, run_id, seq, payload) "
            "SELECT tenant_id, id, 1, '{}' FROM m09_orchestrator.runs WHERE id = %s",
            (as_uuid(run.id),),
        )
        return await asked(ctx, agent_id)

    kit.agents.current_published = meanwhile  # type: ignore[method-assign]
    await asyncio.sleep(AGENT_QUIET_S)
    assert await kit.worker.advance(active) is True
    assert active.verdict is None
    assert row(su, run.id, "status")[0] == "running"
    await kit.worker._stop_heartbeat(active)


async def test_a_claim_is_not_current_once_its_lease_ran_out_inside_a_long_transaction(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A20 reads the lease on the wall clock: a caller whose transaction began before the lease
    ran out is still told the claim is gone."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), long_lived())
    active = await claimed(kit, run.id)
    await kit.worker._stop_heartbeat(active)
    su.execute(
        "UPDATE m09_orchestrator.runs "
        "SET lease_expires_at = clock_timestamp() + interval '300 milliseconds' WHERE id = %s",
        (as_uuid(run.id),),
    )
    with su.transaction():
        su.execute("SELECT now()")
        time.sleep(0.6)
        found = su.execute(
            "SELECT oaf.claim_is_current(%s, %s)", (as_uuid(run.id), active.claim.fencing)
        ).fetchone()
    assert found is not None and found[0] is False


async def test_input_waiting_on_the_lock_meets_a_stop_made_meanwhile(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The stop rule is asked under the run's row lock: an input that queued for the lock before
    the agent was stopped, and got it after, is refused."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    long_lived_agent(kit)
    run = await kit.service.start_run(caller.context(), start_request())
    with su.transaction():
        su.execute(
            "SELECT 1 FROM m09_orchestrator.runs WHERE id = %s FOR UPDATE", (as_uuid(run.id),)
        )
        sending = asyncio.create_task(
            kit.service.send_input(caller.context(), run.id, {"message": "racing the stop"})
        )
        await asyncio.sleep(0.3)
        assert not sending.done()
        kit.agents.stop(AGENT_ID)
    with pytest.raises(ApiError) as refused:
        await asyncio.wait_for(sending, timeout=10)
    assert refused.value.code == "run.not_accepting_input"
    queued = su.execute(
        "SELECT count(*) FROM m09_orchestrator.run_inputs WHERE run_id = %s", (as_uuid(run.id),)
    ).fetchone()
    assert queued == (0,)


# --- review round 2: the lease after the lock, and finished inputs -------------------------------


async def test_a_worker_whose_lease_ran_out_cannot_pause_the_run(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, idle_pause_s=IDLE_S)
    run = await kit.service.start_run(caller.context(), long_lived())
    active = await claimed(kit, run.id)
    await kit.worker._stop_heartbeat(active)
    su.execute(
        "UPDATE m09_orchestrator.runs "
        "SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = %s",
        (as_uuid(run.id),),
    )
    await asyncio.sleep(QUIET_S)
    async with scoped_transaction(worker_engine, active.ctx) as conn:
        paused = await mark_paused(
            conn, active.ctx, run.id, active.claim.fencing, PLANTED_SNAPSHOT, IDLE_S
        )
    assert paused is False
    assert row(su, run.id, "status", "status_reason") == ("running", None)


async def test_a_stopped_agents_input_still_running_in_silence_is_not_ended_or_paused(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The engine accepted the input and has said nothing since, for longer than the idle period:
    it is working, not idle. Only its answer finishes the input."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, idle_pause_s=IDLE_S)
    long_lived_agent(kit)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await claimed(kit, run.id)
    await kit.service.send_input(caller.context(), run.id, {"message": "a long one"})
    await box_says(kit, active, ("run.input.accepted", {"seq": 1}))
    kit.agents.stop(AGENT_ID)
    await asyncio.sleep(AGENT_QUIET_S)
    assert await kit.worker.advance(active) is True
    assert active.verdict is None and not active.parked
    assert kit.runner.snapshots == []
    assert row(su, run.id, "status")[0] == "running"
    await kit.worker._stop_heartbeat(active)


async def test_a_held_resume_that_waited_past_its_lease_is_refused(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The row is locked by someone else past the lease's end; the resume, which asked before the
    lease ran out, reads the lease again after it gets the lock and writes nothing."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), long_lived())
    active = await claimed(kit, run.id)
    await kit.worker._stop_heartbeat(active)
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'waiting', status_reason = 'resume_requested', "
        "lease_expires_at = clock_timestamp() + interval '300 milliseconds' WHERE id = %s",
        (as_uuid(run.id),),
    )

    async def resume() -> bool:
        async with scoped_transaction(worker_engine, active.ctx) as conn:
            return await resume_held_wait(conn, run.id, active.claim.fencing)

    with su.transaction():
        su.execute(
            "SELECT 1 FROM m09_orchestrator.runs WHERE id = %s FOR UPDATE", (as_uuid(run.id),)
        )
        resuming = asyncio.create_task(resume())
        await asyncio.sleep(0.1)
        assert not resuming.done()
        await asyncio.sleep(0.5)
    assert await asyncio.wait_for(resuming, timeout=10) is False
    assert row(su, run.id, "status", "status_reason") == ("waiting", "resume_requested")
