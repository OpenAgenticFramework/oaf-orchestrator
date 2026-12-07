# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The diagnostic task (P2-5, contract M9 *The diagnostic task*), against the real database.

Exit check E1: a trivial run starts in a box, its events are read back as they are written, and it
ends in each terminal state on demand with no box left. The box is played by the test through the
public append path with the claim's own run credential, exactly as ``oaf-box``'s diagnostic runner
reports: ``run.engine.started``, the script's own events, ``run.progress.reported`` with
``diag:<n>:done`` after each action, and ``run.engine.finished`` / ``run.engine.failed`` at the end
(``hang`` reports nothing and is ended by M9's time limit).

Beside E1: who may start one (``run.start_diagnostic``, admin), the input refused whole before any
row, tenant isolation, the summary-only ruling (the script is shown to the run's own box only), a
crash resumed in a fresh claim while ``max_attempts`` allows, diagnostic children, and the approval
wait whose deadline outcome comes from the stored input.
"""

import uuid
from datetime import timedelta
from typing import Any

import pytest
from oaf_kernel.contracts.m09_orchestrator import (
    DefinitionRef,
    ParentLink,
    PendingActionAnswer,
    PendingActionCreate,
    RunEventIn,
    StartRunRequest,
)
from oaf_kernel.errors import ApiError

from oaf_orchestrator.diagnostic.definition import (
    DIAGNOSTIC_DEFINITION,
    START_ACTION,
    with_diagnostic,
)
from oaf_orchestrator.pending import PendingActionService
from tests.db.support import AGENT_ID, wiring
from tests.db.test_worker import age_run
from tests.dbfixtures import Credential, Rows
from tests.fakes import DIAGNOSTIC_IMAGE, PROVIDER_ID

SUCCEED = {"kind": "succeed"}
FAIL = {"kind": "fail"}
EMIT_LOG = {"kind": "emit_log", "line": "hello from the box"}
SLEEP_300 = {"kind": "sleep", "seconds": 300}
HANG = {"kind": "hang"}


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


def colleague(rows: Rows, of: Credential, kind: str = "session") -> Credential:
    return rows.credential(kind, tenant=as_uuid(of.tenant_id))  # type: ignore[arg-type]


def diagnostic(*, key: str = "idem-diag-1", **fields: Any) -> StartRunRequest:
    body: dict[str, Any] = {"actions": [EMIT_LOG, SUCCEED]}
    body.update(fields)
    return StartRunRequest(definition=DIAGNOSTIC_DEFINITION, input=body, idempotency_key=key)


def row_of(su, run_id: str) -> tuple[Any, ...]:
    found = su.execute(
        "SELECT status, status_reason, limit_hit, box_id, lease_owner, attempt, max_attempts, "
        "max_run_time_s, kind, engine_id, summary_only, input, output "
        "FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert found is not None
    return tuple(found)


def run_count(su) -> int:
    found = su.execute("SELECT count(*) FROM m09_orchestrator.runs").fetchone()
    assert found is not None
    return int(found[0])


async def box_says(kit, active, *events: tuple[str, dict[str, Any]]) -> None:
    """The box's ``appendRunEvents``, with the claim's credential and generation."""
    await kit.service.append_events(
        active.ctx,
        active.run_id,
        active.claim.fencing,
        [RunEventIn(type=t, payload=p) for t, p in events],
    )


def done(n: int) -> tuple[str, dict[str, Any]]:
    return ("run.progress.reported", {"message": f"diag:{n}:done"})


async def play(kit, active, script: list[dict[str, Any]]) -> None:
    """``oaf-box``'s runner for the actions this file uses, up to the first that ends or blocks."""
    await box_says(kit, active, ("run.engine.started", {"engine": "diagnostic"}))
    for n, action in enumerate(script):
        kind = action["kind"]
        if kind == "emit_log":
            await box_says(kit, active, ("run.log.appended", {"line": action["line"]}), done(n))
        elif kind == "succeed":
            await box_says(kit, active, ("run.engine.finished", {"usage": "unknown"}))
            return
        elif kind == "fail":
            await box_says(
                kit, active, ("run.engine.failed", {"code": "engine.gave_up", "message": "asked"})
            )
            return
        else:  # sleep, hang: the box holds and reports nothing more
            return


async def live_types(kit, caller: Credential, run_id: str) -> list[str]:
    batch = await kit.service.read_events(caller.context(), run_id, None, 200)
    return [event.type for event in batch.items]


async def boxes_left(kit, active, box_ids: list[str]) -> int:
    left = 0
    for box_id in box_ids:
        if (await kit.runner.runner.get_box(active.ctx, box_id)).status != "gone":
            left += 1
    return left


def started_boxes(kit) -> list[str]:
    return [str(target) for _m, op, target in kit.log.calls if op == "stop_box"]


# --- E1: each terminal state on demand -----------------------------------------------------------


@pytest.mark.parametrize(
    ("script", "status"),
    [
        ([EMIT_LOG, SUCCEED], "succeeded"),
        ([FAIL], "failed"),
        ([SLEEP_300], "cancelled"),
        ([HANG], "timed_out"),
    ],
)
async def test_trivial_run_ends_in_each_terminal_state_on_demand(
    app_engine, worker_engine, rows: Rows, mint: str, su, script, status
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(
        caller.context(), diagnostic(actions=script, limits={"run_time_s": 20})
    )
    assert run.kind == "diagnostic" and run.definition == DIAGNOSTIC_DEFINITION
    active = await kit.worker.claim_and_start()
    assert active is not None and active.box_id is not None
    spec = kit.runner.specs[-1]
    assert (spec.kind, spec.image, spec.engine_spec) == ("diagnostic", DIAGNOSTIC_IMAGE, None)
    assert spec.limits.run_time_s == 20

    await play(kit, active, script)
    # Read back through the run's stream while the run is still live.
    assert (await live_types(kit, caller, run.id))[-1] != f"run.run.{status}"
    if status == "cancelled":
        assert row_of(su, run.id)[0] == "running"
        await kit.service.cancel_run(caller.context(), run.id, "on demand")
    if status == "timed_out":
        age_run(su, run.id, 21)
    await kit.worker.drive(active)

    types = await live_types(kit, caller, run.id)
    assert types[-1] == f"run.run.{status}", types
    assert row_of(su, run.id)[0] == status
    if status == "timed_out":
        assert row_of(su, run.id)[2] == "max_run_time"
    assert await boxes_left(kit, active, [active.box_id]) == 0
    # The cancel's own permission check is the only other call after the box started.
    assert [op for op in kit.log.after("start_box") if op != "authorize"] == [
        "stop_box",
        "revoke_broker_tokens",
        "revoke_run_credential",
    ]


async def test_a_run_ends_succeeded_even_when_the_box_exit_is_read_with_its_finish(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The diagnostic box exits by itself right after ``run.engine.finished``; M10's ``exited``
    report then lands in the same page the worker reads. The engine's report decided the run."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), diagnostic())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await play(kit, active, [EMIT_LOG, SUCCEED])
    await kit.service.report_box_state(active.ctx, run.id, active.claim.fencing, "exited", "0")
    await kit.worker.drive(active)
    assert row_of(su, run.id)[:2] == ("succeeded", None)


# --- who may start one, and what --------------------------------------------------------------


async def test_start_needs_the_admin_action_and_writes_nothing_when_refused(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.identity.allow = False
    with pytest.raises(ApiError) as refused:
        await kit.service.start_run(caller.context(), diagnostic())
    assert refused.value.code == "auth.forbidden"
    assert ("m01", "authorize", START_ACTION) in kit.log.calls
    assert run_count(su) == 0 and "record_run_scope" not in kit.log.operations()


@pytest.mark.parametrize(
    ("body", "field"),
    [
        ({"actions": [{"kind": "summon_dragons"}]}, "input.actions.0"),
        ({"actions": [{"kind": "emit_log", "planted": "x"}]}, "input.actions.0.emit_log.?"),
        ({"actions": []}, "input.actions"),
        ({"actions": [SUCCEED], "trigger_payload": {"a": 1}}, "input.trigger_payload"),
        ({"actions": [SUCCEED], "limits": {"memory_mb": 8193}}, "input.limits.memory_mb"),
        ({"actions": [SUCCEED], "max_attempts": 4}, "input.max_attempts"),
        ({"actions": [{"kind": "sleep", "seconds": 301}]}, "input.actions.0.sleep.seconds"),
        (
            {"actions": [{"kind": "emit_progress", "message": "diag:0:done"}]},
            "input.actions.0.emit_progress.message",
        ),
    ],
)
async def test_an_invalid_input_is_refused_whole_before_any_row_or_event(
    app_engine, worker_engine, rows: Rows, mint: str, su, body, field
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    request = StartRunRequest(
        definition=DIAGNOSTIC_DEFINITION, input=body, idempotency_key="idem-bad"
    )
    with pytest.raises(ApiError) as refused:
        await kit.service.start_run(caller.context(), request)
    assert (refused.value.code, refused.value.details["field"]) == ("request.validation", field)
    # The refusal names the place, never what the caller wrote there.
    assert "planted" not in str(refused.value.details) and "dragons" not in str(
        refused.value.details
    )
    assert run_count(su) == 0 and "record_run_scope" not in kit.log.operations()


async def test_another_diagnostic_definition_is_not_found(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    request = diagnostic().model_copy(
        update={"definition": DefinitionRef(kind="diagnostic", id="diagnostic", version=2)}
    )
    with pytest.raises(ApiError) as refused:
        await kit.service.start_run(caller.context(), request)
    assert refused.value.code == "run.definition_not_found"
    assert run_count(su) == 0


async def test_the_run_keeps_its_limits_attempts_scope_and_provider_route(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(
        caller.context(),
        diagnostic(
            provider_id=PROVIDER_ID,
            max_attempts=2,
            limits={"run_time_s": 90, "cpu": 2, "memory_mb": 2048, "disk_mb": 4096},
        ),
    )
    found = row_of(su, run.id)
    assert found[5:10] == (0, 2, 90, "diagnostic", "diagnostic")
    scope = kit.identity.scopes[run.id]
    assert scope.version_ref == "diagnostic:1"
    assert scope.child_refs == frozenset({"diagnostic:1"})
    assert scope.providers == frozenset({PROVIDER_ID})
    assert scope.bound_connection_ids == frozenset()

    active = await kit.worker.claim_and_start()
    assert active is not None
    spec = kit.runner.specs[-1]
    assert [(r.route, r.provider_id) for r in spec.routes] == [
        (f"provider-{PROVIDER_ID}", PROVIDER_ID)
    ]
    assert (spec.limits.cpu, spec.limits.memory_mb, spec.limits.disk_mb) == (2, 2048, 4096)
    await kit.worker._stop_heartbeat(active)


async def test_a_run_with_no_provider_has_no_route_and_a_gone_provider_fails_at_start(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    plain = await kit.service.start_run(caller.context(), diagnostic(key="k-plain"))
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == plain.id
    assert kit.runner.specs[-1].routes == []
    assert kit.identity.scopes[plain.id].providers == frozenset()
    await kit.worker._stop_heartbeat(active)

    gone = await kit.service.start_run(
        caller.context(), diagnostic(key="k-gone", provider_id="prv_" + "9" * 32)
    )
    lost = await kit.worker.claim_and_start()
    assert lost is not None and lost.run_id == gone.id
    await kit.worker.drive(lost)
    assert row_of(su, gone.id)[:2] == ("failed", "provider.not_found")


async def test_without_the_diagnostic_image_a_run_fails_at_its_start(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, diagnostic_image=None)
    run = await kit.service.start_run(caller.context(), diagnostic())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await kit.worker.drive(active)
    assert row_of(su, run.id)[:2] == ("failed", "engine.not_found")
    assert "start_box" not in kit.log.operations()


# --- tenant isolation ---------------------------------------------------------------------------


async def test_another_tenant_cannot_see_drive_or_cancel_a_diagnostic_run(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    stranger = rows.credential("session")  # a tenant of its own
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), diagnostic())
    active = await kit.worker.claim_and_start()
    assert active is not None

    for refused in (
        kit.service.get_run(stranger.context(), run.id),
        kit.service.cancel_run(stranger.context(), run.id, None),
        kit.service.read_events(stranger.context(), run.id, None, 10),
    ):
        with pytest.raises(ApiError) as answer:
            await refused
        assert answer.value.code == "run.not_found"
    # Another tenant's run credential presenting this run's generation is refused, and so is a
    # run credential of the same tenant that is not this run's.
    foreign = rows.run_credential_for("run_" + uuid.uuid4().hex, stranger.tenant_id)
    neighbour = rows.run_credential_for("run_" + uuid.uuid4().hex, caller.tenant_id)
    for ctx in (foreign.context(), neighbour.context()):
        with pytest.raises(ApiError) as answer:
            await kit.service.append_events(
                ctx,
                run.id,
                active.claim.fencing,
                [RunEventIn(type="run.engine.finished", payload={"usage": "unknown"})],
            )
        assert answer.value.code == "auth.forbidden"
    await kit.worker._stop_heartbeat(active)
    assert row_of(su, run.id)[0] == "running"


# --- summary-only (ruling: the script is the program, shown to the run's own box only) ---------


async def test_summary_only_keeps_the_script_for_its_own_box_and_no_data(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    script = [EMIT_LOG, {"kind": "emit_output", "answer": "do not keep me"}, SUCCEED]
    run = await kit.service.start_run(
        caller.context(), diagnostic(actions=script, summary_only=True)
    )
    seen = await kit.service.get_run(caller.context(), run.id)
    assert (seen.summary_only, seen.data_kept, seen.input) == (True, False, None)

    active = await kit.worker.claim_and_start()
    assert active is not None
    own = await kit.service.get_run(active.ctx, run.id)
    assert own.input is not None and own.input["actions"] == script
    neighbour = rows.run_credential_for("run_" + uuid.uuid4().hex, caller.tenant_id)
    with pytest.raises(ApiError) as refused:
        await kit.service.get_run(neighbour.context(), run.id)
    assert refused.value.code == "auth.forbidden"

    await box_says(
        kit,
        active,
        ("run.engine.started", {"engine": "diagnostic"}),
        ("run.log.appended", {"line": "do not keep me"}),
        done(0),
        ("run.output.produced", {"answer": "do not keep me", "file_ids": []}),
        done(1),
        ("run.engine.finished", {"usage": "unknown"}),
    )
    await kit.worker.drive(active)
    ended = await kit.service.get_run(caller.context(), run.id)
    assert (ended.status, ended.input, ended.output, ended.data_kept) == (
        "succeeded",
        None,
        None,
        False,
    )
    assert row_of(su, run.id)[12] is None  # no output stored, not merely hidden
    for event in (await kit.service.read_events(caller.context(), run.id, None, 50)).items:
        assert "do not keep me" not in str(event.payload)


# --- a crash resumes in a fresh claim while max_attempts allows --------------------------------


async def test_a_crashed_box_resumes_in_a_fresh_claim_then_fails_box_lost_when_out_of_attempts(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(
        caller.context(),
        diagnostic(actions=[EMIT_LOG, {"kind": "crash"}, SUCCEED], max_attempts=2),
    )
    first = await kit.worker.claim_and_start()
    assert first is not None
    await box_says(
        kit,
        first,
        ("run.engine.started", {"engine": "diagnostic"}),
        ("run.log.appended", {"line": "x"}),
        done(0),
    )
    await kit.service.report_box_state(first.ctx, run.id, first.claim.fencing, "exited", "70")
    kit.log.calls.clear()
    await kit.worker.drive(first)
    status, _reason, _limit, box_id, lease_owner, attempt, *_ = row_of(su, run.id)
    assert (status, box_id, lease_owner, attempt) == ("queued", None, None, 1)
    assert kit.log.operations() == ["stop_box", "revoke_broker_tokens", "revoke_run_credential"]
    assert "run.run.failed" not in await live_types(kit, caller, run.id)

    second = await kit.worker.claim_and_start()
    assert second is not None and second.run_id == run.id
    assert second.claim.attempt == 2 and second.claim.fencing > first.claim.fencing
    assert second.box_id != first.box_id
    # The first claim's box is refused from here on.
    with pytest.raises(ApiError) as stale:
        await box_says(kit, first, ("run.engine.finished", {"usage": "unknown"}))
    assert stale.value.code in ("run_operation.stale_fencing", "auth.unauthenticated")
    # Out of attempts now: the next loss ends the run.
    await kit.service.report_box_state(second.ctx, run.id, second.claim.fencing, "lost", "gone")
    await kit.worker.drive(second)
    assert row_of(su, run.id)[:2] == ("failed", "box_lost")


async def test_a_lost_box_of_a_cancelled_run_is_not_requeued(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), diagnostic(actions=[SLEEP_300]))
    active = await kit.worker.claim_and_start()
    assert active is not None
    await kit.service.cancel_run(caller.context(), run.id, "stop")
    await kit.service.report_box_state(active.ctx, run.id, active.claim.fencing, "lost", "gone")
    await kit.worker.drive(active)
    assert row_of(su, run.id)[0] == "cancelled"


# --- children -------------------------------------------------------------------------------


async def test_a_diagnostic_run_starts_diagnostic_children_only(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    parent = await kit.service.start_run(
        caller.context(), diagnostic(actions=[SLEEP_300], summary_only=True)
    )
    active = await kit.worker.claim_and_start()
    assert active is not None

    # An agent is not pinned by a diagnostic run's scope.
    with pytest.raises(ApiError) as refused:
        await kit.service.start_run(
            active.ctx,
            StartRunRequest(
                definition=DefinitionRef(kind="agent", id=AGENT_ID, version=1),
                input={},
                idempotency_key="child-agent",
            ),
        )
    assert refused.value.code == "run.child_not_pinned"
    # Nor is a provider the parent was not given.
    with pytest.raises(ApiError) as wider:
        await kit.service.start_run(
            active.ctx,
            StartRunRequest(
                definition=DIAGNOSTIC_DEFINITION,
                input={"actions": [SUCCEED], "provider_id": PROVIDER_ID},
                idempotency_key="child-wider",
            ),
        )
    assert wider.value.details.get("reason") == "scope_exceeds_parent"

    child = await kit.service.start_run(
        active.ctx,
        StartRunRequest(
            definition=DIAGNOSTIC_DEFINITION,
            input={"actions": [SUCCEED]},
            parent=ParentLink(run_id=parent.id, awaited=True),
            idempotency_key="child-1",
        ),
    )
    again = await kit.service.start_run(
        active.ctx,
        StartRunRequest(
            definition=DIAGNOSTIC_DEFINITION,
            input={"actions": [SUCCEED]},
            parent=ParentLink(run_id=parent.id, awaited=True),
            idempotency_key="child-1",
        ),
    )
    assert again.id == child.id
    assert (child.kind, child.parent_run_id, child.root_run_id) == (
        "diagnostic",
        parent.id,
        parent.id,
    )
    assert child.summary_only  # inherited
    assert ("run.start_diagnostic", "diagnostic", "diagnostic:1") in kit.identity.targets
    assert row_of(su, parent.id)[0] == "waiting"
    await kit.worker._stop_heartbeat(active)


async def test_an_agent_run_cannot_start_a_diagnostic_child(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    from tests.db.support import start_request

    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    await kit.service.start_run(caller.context(), start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    with pytest.raises(ApiError) as refused:
        await kit.service.start_run(
            active.ctx,
            StartRunRequest(
                definition=DIAGNOSTIC_DEFINITION,
                input={"actions": [SUCCEED]},
                idempotency_key="diag-from-agent",
            ),
        )
    assert refused.value.code == "run.child_not_pinned"
    await kit.worker._stop_heartbeat(active)


# --- the approval wait holds no box ----------------------------------------------------------


async def test_diagnostic_waits_for_approval_without_a_box(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    pending = PendingActionService(
        engine=app_engine, identity=kit.identity, descriptors=with_diagnostic((), None)
    )
    script = [
        {"kind": "wait_for_approval", "deadline_s": 600, "deadline_outcome": "fail_run"},
        SUCCEED,
    ]
    run = await kit.service.start_run(caller.context(), diagnostic(actions=script))
    first = await kit.worker.claim_and_start()
    assert first is not None and first.box_id is not None
    await box_says(
        kit,
        first,
        ("run.engine.started", {"engine": "diagnostic"}),
        ("run.progress.reported", {"message": "diag:0:started"}),
    )
    now = su.execute("SELECT now()").fetchone()[0]
    # A step that names no wait_for_approval of the script is refused, and nothing is written.
    with pytest.raises(ApiError) as refused:
        await pending.create_pending_action(
            first.ctx,
            PendingActionCreate(
                kind="workflow_approval",
                run_id=run.id,
                step_id="diag:1",
                subject="x",
                description="y",
            ),
        )
    assert (refused.value.code, refused.value.details) == (
        "request.validation",
        {"field": "step_id"},
    )
    assert row_of(su, run.id)[0] == "running"
    # The box asks for ``reject`` on the deadline; the stored input says ``fail_run``, and wins.
    made = await pending.create_pending_action(
        first.ctx,
        PendingActionCreate(
            kind="workflow_approval",
            run_id=run.id,
            step_id="diag:0",
            subject="Diagnostic approval",
            description="continue?",
            deadline=now + timedelta(seconds=300),
            deadline_outcome="reject",
        ),
    )
    assert made.deadline_outcome == "fail_run"

    kit.log.calls.clear()
    await kit.worker.drive(first)  # parked: the box is stopped, the claim given up
    status, _r, _l, box_id, lease_owner, *_ = row_of(su, run.id)
    assert (status, box_id, lease_owner) == ("waiting", None, None)
    assert kit.log.operations() == ["stop_box", "revoke_broker_tokens", "revoke_run_credential"]
    assert await boxes_left(kit, first, [first.box_id]) == 0

    await pending.answer_pending_action(
        colleague(rows, caller).context(), made.id, PendingActionAnswer(decision="approve")
    )
    second = await kit.worker.claim_and_start()
    assert second is not None and second.run_id == run.id and second.box_id != first.box_id
    await box_says(kit, second, done(0), ("run.engine.finished", {"usage": "unknown"}))
    await kit.worker.drive(second)
    assert row_of(su, run.id)[0] == "succeeded"
    types = await live_types(kit, caller, run.id)
    assert types.index("run.run.waiting") < types.index("run.run.resumed")


async def test_save_artifact_output_names_the_file(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """``save_artifact``: the box stores the file through M18 and reports its id as output; M9
    keeps that output on the run. (Listing and download are M18's, in ``oaf-api``.)"""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(
        caller.context(), diagnostic(actions=[{"kind": "save_artifact"}, SUCCEED])
    )
    active = await kit.worker.claim_and_start()
    assert active is not None
    file_id = "fil_" + "3" * 32
    await box_says(
        kit,
        active,
        ("run.engine.started", {"engine": "diagnostic"}),
        ("run.output.produced", {"file_ids": [file_id]}),
        done(0),
        ("run.engine.finished", {"usage": "unknown"}),
    )
    await kit.worker.drive(active)
    ended = await kit.service.get_run(caller.context(), run.id)
    assert ended.status == "succeeded" and ended.output == {"file_ids": [file_id]}


async def test_a_summary_only_failure_keeps_its_code_and_not_its_text(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(
        caller.context(),
        diagnostic(actions=[{"kind": "fail", "message": "do not keep me"}], summary_only=True),
    )
    active = await kit.worker.claim_and_start()
    assert active is not None
    await box_says(
        kit,
        active,
        ("run.engine.started", {"engine": "diagnostic"}),
        ("run.engine.failed", {"code": "engine.gave_up", "message": "do not keep me"}),
    )
    await kit.worker.drive(active)
    assert row_of(su, run.id)[:2] == ("failed", "engine.gave_up")
    events = (await kit.service.read_events(caller.context(), run.id, None, 50)).items
    failed = [e for e in events if e.type == "run.engine.failed"]
    assert [e.payload.get("code") for e in failed] == ["engine.gave_up"]
    stored = su.execute(
        "SELECT payload::text FROM m09_orchestrator.run_events WHERE run_id = %s",
        (as_uuid(run.id),),
    ).fetchall()
    assert all("do not keep me" not in row[0] for row in stored)
