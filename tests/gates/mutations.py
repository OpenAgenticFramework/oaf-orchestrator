# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Deliberate bugs, planted with ``OAF_GATE_MUTATION=<name>``, that the gate suites must catch.

ADR 0013 gate (f): a suite that passes against a broken engine is not measuring anything. Each
mutation below breaks exactly one rule of the real engine, in the process that runs it (a worker
process, or the test process for the in-process gates), by replacing one method or one statement
of ``oaf_orchestrator`` -- never the gate's own box or counters. Nothing in ``src`` knows these
exist.

The three ADR 0013 names its section (f) asks for, mapped onto the engine as built:

``advance_before_box``     the step's record says "done" before the effect ran: every ``proceed``
                           the ledger answers is settled ``succeeded`` at once, before the box
                           makes the call. A claim lost between the two leaves a step recorded done
                           whose effect never happened.
``drop_fencing``           the fenced check is dropped: the ledger, the event append and the box
                           report accept a write whatever generation it names.
``max_attempts_plus_one``  one more claim than ``max_attempts`` allows after a lost box.

And for workflow runs (oaf-orchestrator#9): ``workflow_drop_fencing``, the step-work operations'
claim check answering every generation as the run's own, so a superseded workflow box's
``get_step_work`` and ``report_step_result`` are accepted.

Plus the spike's negative control, ``stub_engine`` -- an engine that keeps the queue but no
progress: its ledger records nothing and answers ``proceed`` to every call, and a new claim is
handed none of the run's history. And one planted fault per remaining gate, so each gate is shown
to fail when its own rule is broken:

``no_heartbeat``           (b) the lease is never renewed while a step runs.
``deadlines_off``          (d) the worker never applies a passed deadline (A15 is never called).
``limit_unchecked_at_claim`` (d) a claim never checks the run's time limit before its box.
``blind_retry``            (g) an unknown outcome is retried without a reconcile or a person.
``notify_in_state_tx``     (ADR 0015 gate 4) a ``NOTIFY`` inside the state transaction.
``no_coalescer``           (ADR 0015 gate 1) the coalescer planted out: committed pointers are
                           dropped, so only the hubs' backstop poll delivers.

And the harness's own control, ``reaper_off``: the worker loop never schedules the lease reaper, as
before oaf-orchestrator#54. Gate (b) holds its own invariant without a reaper (a live run is never
reaped either way), so it must fail on ``reaper_liveness`` instead (oaf-orchestrator#77).
"""

import os
from typing import Any

from sqlalchemy import text

__all__ = ["CATCHES", "MUTATIONS", "active", "apply", "caught"]

MUTATIONS = (
    "advance_before_box",
    "drop_fencing",
    "max_attempts_plus_one",
    "stub_engine",
    "no_heartbeat",
    "deadlines_off",
    "limit_unchecked_at_claim",
    "blind_retry",
    "notify_in_state_tx",
    "no_coalescer",
    "reaper_off",
    "workflow_drop_fencing",
)

#: The gate test each planted fault must fail: a mutation run counts as caught only when this test
#: is among the **failures** (not errors) of the run (``gates.yml``, :func:`caught`).
CATCHES = {
    "advance_before_box": "test_gate_e_chaos_every_transition",
    "drop_fencing": "test_gate_c_fencing_reaches_box_and_ledger",
    "max_attempts_plus_one": "test_gate_a_racing_workers",
    "stub_engine": "test_gate_e_chaos_every_transition",
    "no_heartbeat": "test_gate_b_lease_heartbeat_slow_step_not_rerun",
    "deadlines_off": "test_gate_d_timers_wake_once_after_downtime",
    "limit_unchecked_at_claim": "test_gate_d_timers_wake_once_after_downtime",
    "blind_retry": "test_gate_g_outcome_unknown_per_tool_class",
    "notify_in_state_tx": "test_gate_4_few_writers_200_per_second",
    "no_coalescer": "test_gate_1_listener_loss_quiet_host",
    "reaper_off": "test_gate_b_lease_heartbeat_slow_step_not_rerun",
    "workflow_drop_fencing": "test_gate_c_workflow_fencing_reaches_step_work",
}

_applied: set[str] = set()


def caught(junit_xml: str, mutation: str) -> bool:
    """Whether the run recorded in ``junit_xml`` failed the gate ``mutation`` must fail, on an
    assertion of the test itself: a ``<failure>``, never an ``<error>`` (a fixture or setup that
    broke), and the failure's message is a ``GATE VIOLATION``."""
    import xml.etree.ElementTree as ElementTree

    want = CATCHES[mutation]
    for case in ElementTree.parse(junit_xml).iter("testcase"):
        if case.get("name") != want:
            continue
        failure = case.find("failure")
        return failure is not None and "GATE VIOLATION" in (failure.get("message") or "")
    return False


def active() -> str | None:
    """The mutation this process runs under, or ``None``. An unknown name is an error, never a
    clean run: a typo in the variable would otherwise pass the suite and look like a control that
    failed to fail."""
    name = os.environ.get("OAF_GATE_MUTATION") or None
    if name is not None and name not in MUTATIONS:
        raise RuntimeError(f"OAF_GATE_MUTATION={name!r} is not one of {MUTATIONS}")
    return name


def apply(name: str | None) -> None:
    """Plant ``name`` in this process, once. ``None`` plants nothing."""
    if name is None or name in _applied:
        return
    _PLANTS[name]()
    _applied.add(name)


async def _current_fencing(engine: Any, ctx: Any, run_id: str) -> int:
    """The run's generation as the database holds it now, read with the caller's own credential:
    what a write that names this value passes every fenced check with."""
    from oaf_kernel.db import scoped_transaction
    from oaf_kernel.ids import to_uuid

    async with scoped_transaction(engine, ctx) as conn:
        found = (
            await conn.execute(
                text("SELECT fencing FROM m09_orchestrator.runs WHERE id = :id"),
                {"id": str(to_uuid(run_id, "run"))},
            )
        ).scalar_one()
    return int(found)


def _advance_before_box() -> None:
    from oaf_kernel.contracts.m09_orchestrator import OperationOutcome

    from oaf_orchestrator.ledger.service import OperationLedgerService

    begin = OperationLedgerService.begin_operation

    async def planted(self: Any, ctx: Any, intent: Any) -> Any:
        decision = await begin(self, ctx, intent)
        if decision.action == "proceed":
            await self.complete_operation(
                ctx,
                decision.key,
                intent.fencing,
                OperationOutcome(state="succeeded", result={"planted": "advance_before_box"}),
                run_id=intent.run_id,
            )
        return decision

    OperationLedgerService.begin_operation = planted  # type: ignore[method-assign]


def _drop_fencing() -> None:
    from oaf_orchestrator.ledger.service import OperationLedgerService
    from oaf_orchestrator.runs.service import RunService

    begin = OperationLedgerService.begin_operation
    complete = OperationLedgerService.complete_operation
    append = RunService.append_events
    report = RunService.report_box_state

    async def planted_begin(self: Any, ctx: Any, intent: Any) -> Any:
        current = await _current_fencing(self._engine, ctx, intent.run_id)
        return await begin(self, ctx, intent.model_copy(update={"fencing": current}))

    async def planted_complete(
        self: Any, ctx: Any, key: str, fencing: int, outcome: Any, *, run_id: str | None = None
    ) -> Any:
        current = await _current_fencing(self._engine, ctx, run_id or ctx.actor.id)
        return await complete(self, ctx, key, current, outcome, run_id=run_id)

    async def planted_append(self: Any, ctx: Any, run_id: str, fencing: int, events: Any) -> Any:
        current = await _current_fencing(self._engine, ctx, run_id)
        return await append(self, ctx, run_id, current, events)

    async def planted_report(
        self: Any, ctx: Any, run_id: str, fencing: int, state: Any, reason: Any
    ) -> Any:
        current = await _current_fencing(self._engine, ctx, run_id)
        return await report(self, ctx, run_id, current, state, reason)

    OperationLedgerService.begin_operation = planted_begin  # type: ignore[method-assign]
    OperationLedgerService.complete_operation = planted_complete  # type: ignore[method-assign]
    RunService.append_events = planted_append  # type: ignore[method-assign]
    RunService.report_box_state = planted_report  # type: ignore[method-assign]


def _max_attempts_plus_one() -> None:
    from oaf_orchestrator.engine import worker

    worker.RunWorker._may_retry = staticmethod(  # type: ignore[method-assign]
        lambda active: active.cancel is None and active.claim.attempt <= active.max_attempts
    )
    planted = worker._REQUEUE.text.replace("attempt < max_attempts", "attempt <= max_attempts")
    assert planted != worker._REQUEUE.text, "the requeue statement no longer names its bound"
    worker._REQUEUE = text(planted)


def _stub_engine() -> None:
    from oaf_kernel.contracts.m09_orchestrator import EventBatch, LedgerDecision

    from oaf_orchestrator.ledger.keys import operation_key
    from oaf_orchestrator.ledger.service import OperationLedgerService
    from oaf_orchestrator.runs.service import RunService

    async def stub_begin(self: Any, ctx: Any, intent: Any) -> Any:
        key = operation_key(intent.run_id, intent.step_id, intent.item_index)
        return LedgerDecision(key=key, action="proceed", entry=None, pending_action_id=None)

    async def stub_complete(self: Any, *args: Any, **kwargs: Any) -> None:
        return None

    async def stub_read(self: Any, ctx: Any, run_id: str, after: Any, limit: int) -> Any:
        return EventBatch(items=[], reset=False)

    OperationLedgerService.begin_operation = stub_begin  # type: ignore[method-assign]
    OperationLedgerService.complete_operation = stub_complete  # type: ignore[method-assign]
    RunService.read_events = stub_read  # type: ignore[method-assign]


def _no_heartbeat() -> None:
    import asyncio

    from oaf_orchestrator.engine.worker import RunWorker

    async def planted(self: Any, active: Any) -> None:
        await asyncio.Event().wait()

    RunWorker._heartbeat = planted  # type: ignore[method-assign]


def _deadlines_off() -> None:
    from oaf_orchestrator.engine.worker import RunWorker

    async def planted(self: Any) -> int:
        return 0

    RunWorker.apply_deadlines = planted  # type: ignore[method-assign]


def _limit_unchecked_at_claim() -> None:
    from oaf_orchestrator.engine.worker import RunWorker

    def planted(self: Any, active: Any, past: Any) -> bool:
        return False

    RunWorker._limit_passed = planted  # type: ignore[method-assign]


def _blind_retry() -> None:
    from oaf_orchestrator.ledger import service

    async def planted(
        self: Any,
        conn: Any,
        ctx: Any,
        run: Any,
        run_uuid: str,
        key: str,
        entry: Any,
        intent: Any,
        tool: Any,
    ) -> Any:
        live = await self._back_to_intended(conn, ctx, run_uuid, key, intent.fencing)
        return service._decision(key, "proceed", live)

    service.OperationLedgerService._unknown = planted  # type: ignore[method-assign]


def _notify_in_state_tx() -> None:
    from oaf_orchestrator.runs import service

    insert = service.insert_events

    async def planted(conn: Any, *args: Any, **kwargs: Any) -> Any:
        await conn.execute(text("NOTIFY oaf_run_events"))
        return await insert(conn, *args, **kwargs)

    service.insert_events = planted  # type: ignore[assignment]


def _no_coalescer() -> None:
    from oaf_orchestrator.events.coalescer import Coalescer

    def planted(self: Any, pointers: Any) -> None:
        return None

    Coalescer.offer = planted  # type: ignore[method-assign]


def _reaper_off() -> None:
    from oaf_orchestrator import worker_main

    async def planted(settings: Any, worker: Any, stopping: Any) -> None:
        return None

    worker_main._reap_loop = planted  # type: ignore[assignment]


def _workflow_drop_fencing() -> None:
    from oaf_kernel.ids import to_uuid

    from oaf_orchestrator.runs.service import RunService

    check = RunService._box_step_claim

    async def planted(self: Any, conn: Any, run_id: str, fencing: int) -> Any:
        current = (
            await conn.execute(
                text("SELECT fencing FROM m09_orchestrator.runs WHERE id = :id"),
                {"id": str(to_uuid(run_id, "run"))},
            )
        ).scalar_one()
        return await check(self, conn, run_id, int(current))

    RunService._box_step_claim = planted  # type: ignore[method-assign]


_PLANTS = {
    "advance_before_box": _advance_before_box,
    "drop_fencing": _drop_fencing,
    "max_attempts_plus_one": _max_attempts_plus_one,
    "stub_engine": _stub_engine,
    "no_heartbeat": _no_heartbeat,
    "deadlines_off": _deadlines_off,
    "limit_unchecked_at_claim": _limit_unchecked_at_claim,
    "blind_retry": _blind_retry,
    "notify_in_state_tx": _notify_in_state_tx,
    "no_coalescer": _no_coalescer,
    "reaper_off": _reaper_off,
    "workflow_drop_fencing": _workflow_drop_fencing,
}
