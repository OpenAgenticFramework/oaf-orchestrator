# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Workflow runs on the engine (oaf-orchestrator#9 slice 2b): the frontier in
``runs.program_counter``, advanced only by the lease holder, together with its events.

The worker claims a workflow run, runs its platform steps and writes the frontier; a run with no box
step ends there with no box. A box step is handed out by ``get_step_work`` and its result taken by
``report_step_result``, each under the run's row lock, then the lease and generation on the
database's clock. The box is played by the test with the claim's own run credential.
"""

import uuid

import pytest
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, StartRunRequest, StepResult
from oaf_kernel.errors import ApiError
from psycopg.types.json import Jsonb

import oaf_orchestrator.interpreter.store as store
from tests.db.support import wiring
from tests.db.test_alert_start import alert_job_credential, job
from tests.dbfixtures import Rows
from tests.fakes import WORKFLOW_ID, WORKFLOW_IMAGE, frozen_workflow
from tests.interpreter.support import edge, node


def start(version: int = 1, key: str = "wf-1", **input_: object) -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(kind="workflow", id=WORKFLOW_ID, version=version),
        input=dict(input_) or {"items": [{"n": 1}, {"n": 2}]},
        idempotency_key=key,
    )


PLATFORM_ONLY = frozen_workflow(
    [
        node("manual", "trigger.manual"),
        node("check", "logic.if", condition="item.n > 1"),
        node("big", "logic.merge", inputs=1),
        node("small", "logic.merge", inputs=1),
    ],
    [
        edge("manual", "check"),
        edge("check", "big", "true", "in_1"),
        edge("check", "small", "false", "in_1"),
    ],
)


def with_box(version: int, tag: str) -> object:
    return frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("set", "data.set", fields={"tag": f"'{tag}'"}),
            node("after", "logic.merge", inputs=1),
        ],
        [edge("manual", "set"), edge("set", "after", "main", "in_1")],
        version=version,
    )


def row(su, run_id: str, columns: str) -> tuple:
    found = su.execute(
        f"SELECT {columns} FROM m09_orchestrator.runs WHERE id = %s", (run_id.partition("_")[2],)
    ).fetchone()
    assert found is not None
    return found


def types(su, run_id: str) -> list[str]:
    return [
        r[0]
        for r in su.execute(
            "SELECT type FROM m09_orchestrator.run_events WHERE run_id = %s ORDER BY seq",
            (run_id.partition("_")[2],),
        ).fetchall()
    ]


def done(step, items) -> StepResult:  # type: ignore[no-untyped-def]
    return StepResult(
        status="succeeded", outputs={"main": items}, error=None, duration_ms=1, tokens=None
    )


async def test_a_platform_only_run_ends_with_no_box(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(PLATFORM_ONLY)
    run = await kit.service.start_run(caller.context(), start())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await kit.worker.drive(active)

    assert row(su, run.id, "status, status_reason") == ("succeeded", None)
    assert "start_box" not in kit.log.operations()
    seen = types(su, run.id)
    assert seen[:3] == ["run.run.queued", "run.run.starting", "run.run.started"]
    assert seen[-3:] == ["run.output.produced", "run.engine.finished", "run.run.succeeded"]
    assert seen.count("run.step.skipped") == 0
    (pc,) = row(su, run.id, "program_counter")
    assert pc["outcome"]["status"] == "succeeded"
    assert pc["outputs"]["big"] == [{"n": 2}] and pc["outputs"]["small"] == [{"n": 1}]
    ended = await kit.service.get_run(caller.context(), run.id)
    assert ended.output == {"items": [{"n": 1}]} or ended.output == {"items": [{"n": 2}]}


async def test_a_box_step_is_handed_out_and_its_result_advances_the_frontier(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(with_box(1, "v1"))
    run = await kit.service.start_run(caller.context(), start())
    active = await kit.worker.claim_and_start()
    assert active is not None
    (spec,) = [s for s in kit.runner.specs if s.run_id == run.id]
    assert (spec.kind, spec.image, spec.engine_spec) == ("workflow", WORKFLOW_IMAGE, None)

    fencing = active.claim.fencing
    step = await kit.service.get_step_work(active.ctx, run.id, fencing, "k1")
    assert step is not None and step.node_id == "set"
    assert step.resolved_settings == [{"fields": {"tag": "v1"}}, {"fields": {"tag": "v1"}}]
    # A repeat answers the same step (P4S-18): assignment is idempotent.
    again = await kit.service.get_step_work(active.ctx, run.id, fencing, "k2")
    assert again is not None and again.step_id == step.step_id
    with pytest.raises(ApiError) as wrong:
        await kit.service.report_step_result(
            active.ctx, run.id, "stp_" + "0" * 32, fencing, done(step, [])
        )
    assert wrong.value.code == "run.step_not_found"

    await kit.service.report_step_result(
        active.ctx, run.id, step.step_id, fencing, done(step, [{"n": 1, "tag": "v1"}])
    )
    await kit.worker.drive(active)
    assert row(su, run.id, "status, status_reason") == ("succeeded", None), types(su, run.id)
    ended = await kit.service.get_run(caller.context(), run.id)
    assert ended.output == {"items": [{"n": 1, "tag": "v1"}]}


async def test_in_flight_run_stays_on_version_it_started(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(with_box(1, "v1"))
    run = await kit.service.start_run(caller.context(), start(version=1))
    active = await kit.worker.claim_and_start()
    assert active is not None
    # Version 2 is published while the run is in flight.
    kit.workflows.publish(with_box(2, "v2"))
    step = await kit.service.get_step_work(active.ctx, run.id, active.claim.fencing, "k1")
    assert step is not None
    assert step.resolved_settings == [{"fields": {"tag": "v1"}}, {"fields": {"tag": "v1"}}]
    await kit.service.report_step_result(
        active.ctx, run.id, step.step_id, active.claim.fencing, done(step, [{"tag": "v1"}])
    )
    await kit.worker.drive(active)
    reads = [t for m, op, t in kit.log.calls if m == "m08"]
    assert reads and set(reads) == {f"{WORKFLOW_ID}:1"}
    assert row(su, run.id, "status, definition_version") == ("succeeded", 1)


async def test_advance_and_step_outcome_commit_together(
    app_engine, worker_engine, rows: Rows, mint: str, su, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Killed between the frontier write and the step's events: neither is kept. Then the same
    report again: both are."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(with_box(1, "v1"))
    run = await kit.service.start_run(caller.context(), start())
    active = await kit.worker.claim_and_start()
    assert active is not None
    fencing = active.claim.fencing
    step = await kit.service.get_step_work(active.ctx, run.id, fencing, "k1")
    assert step is not None
    (before,) = row(su, run.id, "program_counter")
    events_before = types(su, run.id)

    real = store.insert_events

    async def killed(*args, **kwargs):  # type: ignore[no-untyped-def]
        raise RuntimeError("killed between the frontier and its events")

    monkeypatch.setattr(store, "insert_events", killed)
    with pytest.raises(RuntimeError):
        await kit.service.report_step_result(
            active.ctx, run.id, step.step_id, fencing, done(step, [{"n": 1}])
        )
    assert row(su, run.id, "program_counter") == (before,)
    assert types(su, run.id) == events_before

    monkeypatch.setattr(store, "insert_events", real)
    await kit.service.report_step_result(
        active.ctx, run.id, step.step_id, fencing, done(step, [{"n": 1}])
    )
    (after,) = row(su, run.id, "program_counter")
    assert after["assigned"] is None and after["outcome"]["status"] == "succeeded"
    assert "run.step.succeeded" in types(su, run.id)[len(events_before) :]
    assert "run.engine.finished" in types(su, run.id)[len(events_before) :]


async def test_step_work_on_a_workflow_run_rechecks_the_lease_after_the_lock(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(with_box(1, "v1"))
    run = await kit.service.start_run(caller.context(), start())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await kit.worker._stop_heartbeat(active)
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = clock_timestamp() - interval '1 s' "
        "WHERE id = %s",
        (run.id.partition("_")[2],),
    )
    (before,) = row(su, run.id, "program_counter")
    with pytest.raises(ApiError) as lapsed:
        await kit.service.get_step_work(active.ctx, run.id, active.claim.fencing, "k1")
    assert lapsed.value.code == "run_operation.stale_fencing"
    assert row(su, run.id, "program_counter") == (before,)


async def test_stop_names_the_failed_step_on_the_run(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(
        frozen_workflow(
            [node("manual", "trigger.manual"), node("check", "logic.if", condition="item.vip")],
            [edge("manual", "check")],
        )
    )
    run = await kit.service.start_run(caller.context(), start(items=[{"id": 1}]))
    active = await kit.worker.claim_and_start()
    assert active is not None
    await kit.worker.drive(active)
    status, reason, failed_step = row(su, run.id, "status, status_reason, failed_step")
    assert (status, reason) == ("failed", "expression.field_missing")
    (pc,) = row(su, run.id, "program_counter")
    assert failed_step == pc["outcome"]["failed_step"] is not None
    assert "start_box" not in kit.log.operations()


async def test_a_start_needs_permission_on_that_workflow_and_its_own_snapshot(
    app_engine, worker_engine, rows: Rows
) -> None:
    """A caller with ``workflow.edit`` on X only cannot start Y, nor run Y's test snapshot (named
    as Y's, or passed off as X's); each refusal reads exactly like a workflow that does not exist,
    and nothing of Y is read before the permission is checked."""
    other = "wf_" + "0" * 31 + "2"
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(with_box(1, "x"))  # X
    kit.workflows.publish(
        frozen_workflow([node("manual", "trigger.manual")], [], workflow_id=other)
    )
    kit.workflows.snapshots["wfs_other"] = frozen_workflow(
        [node("manual", "trigger.manual")],
        [],
        workflow_id=other,
        version=None,
        test_snapshot_id="wfs_other",
    )
    kit.identity.refuse_targets.add(other)

    def by(definition: DefinitionRef, key: str) -> StartRunRequest:
        test = definition.test_snapshot_id is not None
        return StartRunRequest(definition=definition, input={}, idempotency_key=key, test=test)

    refused = []
    for key, definition in (
        ("y-version", DefinitionRef(kind="workflow", id=other, version=1)),
        ("y-snapshot", DefinitionRef(kind="workflow", id=other, test_snapshot_id="wfs_other")),
        ("y-as-x", DefinitionRef(kind="workflow", id=WORKFLOW_ID, test_snapshot_id="wfs_other")),
        ("x-missing", DefinitionRef(kind="workflow", id=WORKFLOW_ID, version=7)),
    ):
        with pytest.raises(ApiError) as raised:
            await kit.service.start_run(caller.context(), by(definition, key))
        refused.append((key, raised.value.code, raised.value.status, raised.value.details))
    assert {(c, st, str(d)) for _k, c, st, d in refused} == {
        ("run.definition_not_found", 404, str({"kind": "workflow"}))
    }, refused
    # Y was never read for the two starts that named it: the permission came first.
    reads = [t for m, _op, t in kit.log.calls if m == "m08"]
    assert f"{other}:1" not in reads
    assert reads.count("wfs_other") == 1  # only the start that named X read it, then refused it
    # And X itself still starts.
    run = await kit.service.start_run(caller.context(), start())
    assert run.status == "queued"


TWO_BOX_STEPS = frozen_workflow(
    [
        node("manual", "trigger.manual"),
        node("one", "data.set", fields={"step": "1"}),
        node("two", "data.set", fields={"step": "2"}),
    ],
    [edge("manual", "one"), edge("one", "two")],
)


async def test_a_retried_get_step_work_key_is_answered_with_its_assignment_not_the_next_step(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(TWO_BOX_STEPS)
    run = await kit.service.start_run(caller.context(), start(items=[{"n": 1}]))
    active = await kit.worker.claim_and_start()
    assert active is not None
    fencing = active.claim.fencing
    first = await kit.service.get_step_work(active.ctx, run.id, fencing, "key-1")
    assert first is not None and first.node_id == "one"
    await kit.service.report_step_result(
        active.ctx, run.id, first.step_id, fencing, done(first, [{"n": 1, "step": 1}])
    )
    # The answer to key-1 was lost; the box retries it after its report committed.
    again = await kit.service.get_step_work(active.ctx, run.id, fencing, "key-1")
    assert again == first
    following = await kit.service.get_step_work(active.ctx, run.id, fencing, "key-2")
    assert following is not None and following.node_id == "two"
    await kit.worker._stop_heartbeat(active)


async def test_the_worker_login_reads_the_tenants_item_reference_threshold(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The worker reads ``run_settings`` at the claim (``store.load_state``), on its own
    ``oaf_worker`` login, behind the tenant wall: 0003m granted it ``SELECT`` on the table."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(with_box(1, "v1"))
    run = await kit.service.start_run(caller.context(), start())
    su.execute(
        "INSERT INTO m09_orchestrator.run_settings "
        "(tenant_id, retention_days, item_reference_threshold_mb) VALUES (%s, 30, 50)",
        (caller.tenant_id.partition("_")[2],),
    )
    active = await kit.worker.claim_and_start()
    assert active is not None
    assert row(su, run.id, "status") == ("running",)
    from oaf_kernel.db import scoped_transaction

    async with scoped_transaction(worker_engine, active.ctx) as conn:
        state = await store.load_state(conn, run.id)
    assert state.threshold_bytes == 50 * store.MB
    step = await kit.service.get_step_work(active.ctx, run.id, active.claim.fencing, "k")
    assert step is not None and step.item_reference_threshold_bytes == 50 * store.MB
    await kit.worker._stop_heartbeat(active)


ALL_BIG = frozen_workflow(
    [
        node("manual", "trigger.manual"),
        node("check", "logic.if", condition="item.n > 0"),
        node("big", "logic.merge", inputs=1),
        node("small", "logic.merge", inputs=1),
    ],
    [
        edge("manual", "check"),
        edge("check", "big", "true", "in_1"),
        edge("check", "small", "false", "in_1"),
    ],
)


def steps_of(su, run_id: str) -> dict[str, tuple]:
    found = su.execute(
        "SELECT node_id, status, port, skip_reason, input, output FROM m09_orchestrator.steps "
        "WHERE run_id = %s",
        (run_id.partition("_")[2],),
    ).fetchall()
    return {r[0]: tuple(r[1:]) for r in found}


async def test_each_step_is_recorded_with_its_port_and_skip_and_read_back(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(ALL_BIG)
    run = await kit.service.start_run(caller.context(), start())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await kit.worker.drive(active)

    steps = steps_of(su, run.id)
    assert steps["check"][:3] == ("succeeded", "true", None)  # every item left by ``true``
    assert steps["big"][0] == "succeeded" and steps["big"][4] == [{"n": 1}, {"n": 2}]
    assert steps["small"][:3] == ("skipped", None, "branch_not_taken")
    assert steps["manual"][3] == [{"n": 1}, {"n": 2}]  # input kept
    assert await kit.service.get_step_items(caller.context(), run.id, "big", None) == [
        {"n": 1},
        {"n": 2},
    ]
    assert await kit.service.get_step_items(caller.context(), run.id, "big", 1) == [{"n": 2}]
    for node_id, index in (("small", None), ("big", 5), ("nowhere", None)):
        with pytest.raises(ApiError) as missing:
            await kit.service.get_step_items(caller.context(), run.id, node_id, index)
        assert missing.value.code == "run.step_not_found", node_id


async def test_a_summary_only_run_keeps_no_items_in_its_steps(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(
        frozen_workflow(
            [node(n.id, n.kind.slug, **n.settings) for n in ALL_BIG.nodes],
            [e.model_dump(mode="json", exclude_none=True) for e in ALL_BIG.edges],
            summary_only=True,
        )
    )
    run = await kit.service.start_run(caller.context(), start())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await kit.worker.drive(active)
    steps = steps_of(su, run.id)
    assert steps["big"][0] == "succeeded"
    assert all(row[3] is None and row[4] is None for row in steps.values()), steps
    with pytest.raises(ApiError) as not_kept:
        await kit.service.get_step_items(caller.context(), run.id, "big", None)
    assert not_kept.value.code == "run.data_not_kept"


async def test_m08s_test_grading_job_reads_an_ended_workflow_test_runs_items_and_nothing_else(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """glue#507: M08's ``run.run.*`` consumer grades a node-named test at its run's end with the
    event job's credential. A plain job of the run's tenant reads the items of an ended workflow
    test run of a frozen snapshot, from the node's step event. Refused ``auth.forbidden``: the run
    before it ends, a published run of that tenant, and a job bound to an alert rule. Another
    tenant's job answers ``run.not_found`` exactly as for an unknown run."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(ALL_BIG)
    kit.workflows.snapshots["wfs_graded"] = frozen_workflow(
        [node(n.id, n.kind.slug, **n.settings) for n in ALL_BIG.nodes],
        [e.model_dump(mode="json", exclude_none=True) for e in ALL_BIG.edges],
        version=None,
        test_snapshot_id="wfs_graded",
    )
    tested = await kit.service.start_run(
        caller.context(),
        StartRunRequest(
            definition=DefinitionRef(
                kind="workflow", id=WORKFLOW_ID, test_snapshot_id="wfs_graded"
            ),
            input={"items": [{"n": 1}, {"n": 2}]},
            idempotency_key="wf-test",
            test=True,
        ),
    )
    tenant = uuid.UUID(caller.tenant_id.partition("_")[2])
    plain = alert_job_credential(rows, None, tenant)
    ctx = job(plain)
    read = kit.service.get_step_items

    async def refused(ctx_: TenantContext, target: str) -> None:
        with pytest.raises(ApiError) as refusal:
            await read(ctx_, target, "big", None)
        assert (refusal.value.code, refusal.value.status) == ("auth.forbidden", 403)

    await refused(ctx, tested.id)  # queued: not ended, nothing to grade yet
    published = await kit.service.start_run(caller.context(), start(key="wf-live"))
    for _ in range(2):
        active = await kit.worker.claim_and_start()
        assert active is not None
        await kit.worker.drive(active)
    assert row(su, tested.id, "status") == ("succeeded",)

    assert await read(ctx, tested.id, "big", None) == [{"n": 1}, {"n": 2}]
    assert await read(ctx, tested.id, "big", 0) == [{"n": 1}]
    for node_id, index in (("small", None), ("big", 5), ("nowhere", None)):
        with pytest.raises(ApiError) as missing:
            await read(ctx, tested.id, node_id, index)
        assert missing.value.code == "run.step_not_found", node_id
    # The step row and the step event agree: a person reads the same items from the row.
    assert await read(caller.context(), tested.id, "big", None) == [{"n": 1}, {"n": 2}]

    # The events are read as ``record_steps`` writes rows from them. Planted after the run's own:
    # an end with no started row of its attempt ends nothing (a re-claimed box step's retry), and a
    # row ended ``failed`` stays failed though a success of the same attempt follows.
    run_uuid = uuid.UUID(tested.id.partition("_")[2])
    (last,) = su.execute(
        "SELECT max(seq) FROM m09_orchestrator.run_events WHERE run_id = %s", (run_uuid,)
    ).fetchone()
    planted = [
        ("run.step.started", {"step_id": "stp_p1", "node_id": "probe", "attempt": 1}),
        ("run.step.succeeded", {"step_id": "stp_p1", "node_id": "probe", "output": [{"a": 1}]}),
        (
            "run.step.succeeded",
            {"step_id": "stp_p1", "node_id": "probe", "attempt": 2, "output": [{"b": 2}]},
        ),
        ("run.step.started", {"step_id": "stp_p2", "node_id": "flaky", "attempt": 1}),
        ("run.step.failed", {"step_id": "stp_p2", "node_id": "flaky", "attempt": 1}),
        (
            "run.step.succeeded",
            {"step_id": "stp_p2", "node_id": "flaky", "attempt": 1, "output": [{"c": 3}]},
        ),
    ]
    for offset, (event_type, payload) in enumerate(planted, start=1):
        su.execute(
            "INSERT INTO m09_orchestrator.run_events (tenant_id, run_id, seq, epoch, id, type, "
            "time, actor_kind, actor_id, payload) VALUES (%s, %s, %s, 1, %s, %s, now(), "
            "'system', 's', %s)",
            (tenant, run_uuid, last + offset, uuid.uuid4(), event_type, Jsonb(payload)),
        )
    assert await read(ctx, tested.id, "probe", None) == [{"a": 1}]
    with pytest.raises(ApiError) as failed_row:
        await read(ctx, tested.id, "flaky", None)
    assert failed_row.value.code == "run.step_not_found"

    await refused(ctx, published.id)
    await refused(job(alert_job_credential(rows, WORKFLOW_ID, tenant)), tested.id)

    stranger = job(alert_job_credential(rows, None))
    refusals = []
    for ctx_, target in ((stranger, tested.id), (ctx, "run_" + "0" * 32)):
        with pytest.raises(ApiError) as missing:
            await read(ctx_, target, "big", None)
        refusals.append((missing.value.code, missing.value.status, missing.value.details))
    assert refusals[0] == refusals[1], refusals
    assert refusals[0][:2] == ("run.not_found", 404)
