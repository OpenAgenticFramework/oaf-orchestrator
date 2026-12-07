# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The gate box: a diagnostic box played in the worker's process, and the counters it keeps.

**What is real and what stands in.** Everything M9 decides is real: the claim, the lease and its
renewal, the reaper, the run-end order, the fenced event append, the operation ledger and pending
actions, on the platform's Postgres, through the same service methods the HTTP doors call, with the
claim's own run credential. What stands in is the **box** and the **outside world**:

* The box is :class:`GateBox`, which runs a diagnostic script the way ``oaf-box``'s
  ``diagnostic/runner.py`` does -- it resumes after its last ``diag:<n>:done``, a ``side_effect``
  follows the ledger's answers round by round, a ``wait_for_approval`` marks ``diag:<n>:started``
  before it asks -- but in the worker's own process instead of a container, so a killed worker
  takes its box with it. The real image, the real runner and M10's sweeper are the chaos suite's
  (OpenAgenticFramework#72), which runs the whole compose set.
* The outside world is the ``oaf_gate`` schema the gate's own fixture creates, written by the
  superuser: ``executions`` (one row every time a step body **starts**, never deduplicated -- the
  number ADR 0013 takes its verdict on), ``effect_calls`` (one row every time the side effect is
  **made**, never deduplicated) and ``effects`` (the effect's record by ledger key, which a
  reconcile looks up, as the diag-sink's ``GET /diag/effects/<key>`` does). ``sweeps`` is the
  harness's own: one row per lease sweep a worker process completed, with the runs it reaped.

**Kill points.** ``oaf_gate.plans`` names, per run and per generation, the transition at which
the process is to die. The process records the kill in ``oaf_gate.kills`` (so a schedule whose
kill never fired cannot pass for one that held) and then sends itself ``SIGKILL``: no ``finally``,
no cleanup, exactly what a crashed host leaves behind.
"""

import asyncio
import hashlib
import json
import logging
import os
import signal
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import Any

import psycopg
from oaf_kernel.context import Actor, TenantContext
from oaf_kernel.contracts.m09_orchestrator import (
    OperationIntent,
    OperationOutcome,
    PendingActionCreate,
    RunEventIn,
    ToolPin,
)
from oaf_kernel.contracts.m10_runner import Box, BoxSpec
from oaf_kernel.errors import ApiError
from oaf_kernel.fakes.m10_runner import FakeRunner
from oaf_kernel.ids import new_id
from oaf_kernel.run_events import EventCursor
from pydantic import SecretStr

from oaf_orchestrator.diagnostic.tools import PseudoTool
from oaf_orchestrator.ledger.service import OperationLedgerService
from oaf_orchestrator.pending.service import PendingActionService
from oaf_orchestrator.runs.service import RunService

__all__ = [
    "GATE_SCHEMA",
    "GATE_TABLES",
    "KILL_POINTS",
    "ApprovalOff",
    "BoxServices",
    "GateBox",
    "GateRunner",
    "Outside",
]

logger = logging.getLogger("oaf_gate.box")

#: The outside world's tables, created by the superuser in the test database (``conftest.py``).
GATE_SCHEMA = """
CREATE SCHEMA IF NOT EXISTS oaf_gate;
CREATE TABLE IF NOT EXISTS oaf_gate.executions (
    run_id text NOT NULL, step int NOT NULL, fencing bigint NOT NULL,
    at timestamptz NOT NULL DEFAULT clock_timestamp());
CREATE TABLE IF NOT EXISTS oaf_gate.effect_calls (
    run_id text NOT NULL, step int NOT NULL, key text NOT NULL, fencing bigint NOT NULL,
    at timestamptz NOT NULL DEFAULT clock_timestamp());
CREATE TABLE IF NOT EXISTS oaf_gate.effects (
    key text PRIMARY KEY, run_id text NOT NULL, step int NOT NULL);
CREATE TABLE IF NOT EXISTS oaf_gate.plans (
    run_id text NOT NULL, fencing bigint NOT NULL, point text NOT NULL,
    PRIMARY KEY (run_id, fencing));
CREATE TABLE IF NOT EXISTS oaf_gate.kills (
    run_id text NOT NULL, fencing bigint NOT NULL, point text NOT NULL, pid int NOT NULL,
    at timestamptz NOT NULL DEFAULT clock_timestamp());
CREATE TABLE IF NOT EXISTS oaf_gate.sweeps (
    pid int NOT NULL, reaped text[] NOT NULL,
    at timestamptz NOT NULL DEFAULT clock_timestamp());
"""

#: Every table above, emptied before each gate.
GATE_TABLES = (
    "oaf_gate.executions, oaf_gate.effect_calls, oaf_gate.effects, oaf_gate.plans, "
    "oaf_gate.kills, oaf_gate.sweeps"
)

#: ADR 0013 gate (e)'s five transitions, in the order a run passes them.
KILL_POINTS = ("before_box", "in_step", "after_effect", "before_commit", "after_commit")

_DONE = "diag:{}:done"
_STARTED = "diag:{}:started"
_THEN = "diag:{}:then"
# Every path the ledger has, with room: proceed, unknown, reconcile, approval, proceed again.
_LEDGER_ROUNDS = 8
_RETRY_FOR_S = 90.0


class ApprovalOff:
    """The approval gate with every pseudo-tool's approval off, as a tool whose M05 settings say
    so would be (phase 3, oaf-orchestrator#8). The gates measure the engine's durability; the one
    approval gate's own rules are measured in ``tests/db/test_ledger.py``."""

    def approval_required(self, tool: PseudoTool, untrusted_input_seen: bool) -> bool:
        return False


class Outside:
    """The outside world, one superuser connection per process: counters, effects, plans."""

    def __init__(self, url: str) -> None:
        self._url = url
        self._conn: psycopg.AsyncConnection[Any] | None = None
        self._lock = asyncio.Lock()

    async def _exec(self, sql: str, params: tuple[Any, ...]) -> list[tuple[Any, ...]]:
        async with self._lock:
            for attempt in range(60):
                try:
                    if self._conn is None or self._conn.closed:
                        self._conn = await psycopg.AsyncConnection.connect(
                            self._url, autocommit=True
                        )
                    cur = await self._conn.execute(sql, params)
                    return await cur.fetchall() if cur.description else []
                except psycopg.OperationalError:
                    # The database is restarting (gate (e)): the outside world waits for it,
                    # like a sink that queues its writes.
                    self._conn = None
                    if attempt == 59:
                        raise
                    await asyncio.sleep(1.0)
        raise AssertionError("unreachable")

    async def execution(self, run_id: str, step: int, fencing: int) -> None:
        await self._exec(
            "INSERT INTO oaf_gate.executions (run_id, step, fencing) VALUES (%s, %s, %s)",
            (run_id, step, fencing),
        )

    async def effect(self, run_id: str, step: int, key: str, fencing: int) -> dict[str, Any]:
        """Make the side effect: counted every time, recorded once per key."""
        await self._exec(
            "INSERT INTO oaf_gate.effect_calls (run_id, step, key, fencing) VALUES (%s,%s,%s,%s)",
            (run_id, step, key, fencing),
        )
        await self._exec(
            "INSERT INTO oaf_gate.effects (key, run_id, step) VALUES (%s, %s, %s) "
            "ON CONFLICT DO NOTHING",
            (key, run_id, step),
        )
        return {"effect": key}

    async def lookup(self, key: str) -> dict[str, Any] | None:
        """The reconcile: the effect's record, or ``None`` when it never happened."""
        found = await self._exec("SELECT key FROM oaf_gate.effects WHERE key = %s", (key,))
        return {"effect": found[0][0]} if found else None

    async def sweep(self, reaped: list[str]) -> None:
        """One lease sweep (A21) that returned, by this process, and the runs it reaped."""
        await self._exec(
            "INSERT INTO oaf_gate.sweeps (pid, reaped) VALUES (%s, %s)", (os.getpid(), reaped)
        )

    async def maybe_kill(self, run_id: str, fencing: int, point: str) -> None:
        """Die here if the plan says so: the kill is recorded first, then ``SIGKILL``."""
        found = await self._exec(
            "SELECT 1 FROM oaf_gate.plans WHERE run_id = %s AND fencing = %s AND point = %s",
            (run_id, fencing, point),
        )
        if not found:
            return
        await self._exec(
            "INSERT INTO oaf_gate.kills (run_id, fencing, point, pid) VALUES (%s, %s, %s, %s)",
            (run_id, fencing, point, os.getpid()),
        )
        os.kill(os.getpid(), signal.SIGKILL)


@dataclass
class BoxServices:
    """What a box reaches: M9's public operations, served by the real services."""

    runs: RunService
    ledger: OperationLedgerService
    pending: PendingActionService
    outside: Outside


class _Stop(Exception):
    """The box must stop: its claim is stale, or its run has ended."""


def box_context(tenant_id: str, run_id: str, token: SecretStr) -> TenantContext:
    """The context a box's request resolves to: its run credential, hashed as M01 stores it."""
    return TenantContext(
        tenant_id=tenant_id,
        actor=Actor(kind="run", id=run_id),
        credential="run",
        credential_hash=SecretStr(hashlib.sha256(token.get_secret_value().encode()).hexdigest()),
        source="system",
        request_id=new_id("req"),
    )


def args_digest(args: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(args, sort_keys=True).encode()).hexdigest()


def _pin(tool: str) -> ToolPin:
    return ToolPin(
        package=None, package_version=None, tool_id=tool, schema_version=1, identity_digest=None
    )


@dataclass
class GateBox:
    """One box: one claim's pass over the run's script."""

    services: BoxServices
    ctx: TenantContext
    run_id: str
    fencing: int
    history: list[Any] = field(default_factory=list)

    async def _call(self, make: Any) -> Any:
        """One request to M9, retried while the platform is unreachable, as the box client does.
        A stale claim or an ended run stops the box."""
        deadline = asyncio.get_running_loop().time() + _RETRY_FOR_S
        while True:
            try:
                return await make()
            except ApiError as exc:
                if exc.code in ("run_operation.stale_fencing", "run.ended"):
                    raise _Stop(exc.code) from None
                raise
            except Exception:
                if asyncio.get_running_loop().time() > deadline:
                    raise
                await asyncio.sleep(1.0)

    async def emit(self, type_: str, **payload: Any) -> None:
        events = [
            RunEventIn(type=type_, payload={k: v for k, v in payload.items() if v is not None})
        ]
        await self._call(
            lambda: self.services.runs.append_events(self.ctx, self.run_id, self.fencing, events)
        )

    async def _read_history(self) -> list[Any]:
        items: list[Any] = []
        after: EventCursor | None = None
        while True:
            batch = await self._call(
                partial(self.services.runs.read_events, self.ctx, self.run_id, after, 200)
            )
            items.extend(batch.items)
            if len(batch.items) < 200:
                return items
            last = batch.items[-1]
            after = EventCursor(last.epoch, last.seq)

    def _markers(self, template: str) -> set[int]:
        found: set[int] = set()
        for event in self.history:
            if event.type != "run.progress.reported":
                continue
            message = event.payload.get("message")
            for n in range(64):
                if message == template.format(n):
                    found.add(n)
        return found

    async def run(self, script: dict[str, Any]) -> None:
        try:
            await self._run(script)
        except _Stop:
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("gate box failed", extra={"run_id": self.run_id})

    async def _run(self, script: dict[str, Any]) -> None:
        self.history = await self._read_history()
        if not any(e.type == "run.engine.started" for e in self.history):
            await self.emit("run.engine.started", engine="diagnostic", engine_version="1")
        done = self._markers(_DONE)
        start = max(done) + 1 if done else 0
        actions = script["actions"]
        for n in range(start, len(actions)):
            await self.services.outside.execution(self.run_id, n, self.fencing)
            if await self.step(n, actions[n]):
                return
            await self.emit("run.progress.reported", message=_DONE.format(n))
        await self.emit("run.engine.finished", usage="unknown")

    async def step(self, n: int, action: dict[str, Any]) -> bool:
        kind = action["kind"]
        if kind == "emit_log":
            await self.emit("run.log.appended", line=action.get("line", "gate log line"))
        elif kind == "sleep":
            await asyncio.sleep(float(action["seconds"]))
        elif kind == "side_effect":
            await self.side_effect(n, action)
        elif kind == "wait_for_approval":
            await self.wait_for_approval(n, action)
        elif kind == "crash":
            # The box exits without a terminal report; M10 reports that, with the box's claim.
            await self._call(
                lambda: self.services.runs.report_box_state(
                    self.ctx, self.run_id, self.fencing, "exited", "crashed"
                )
            )
            raise _Stop("crash")
        elif kind == "fail":
            await self.emit("run.engine.failed", code="engine.gave_up", message="asked")
            return True
        elif kind == "succeed":
            await self.emit("run.engine.finished", usage="unknown")
            return True
        else:
            raise AssertionError(f"the gate box does not play {kind!r}")
        return False

    async def side_effect(self, n: int, action: dict[str, Any]) -> None:
        tool = action["tool"]
        args = {"n": n, **action.get("args", {})}
        intent = OperationIntent(
            run_id=self.run_id,
            step_id=f"diag:{n}",
            item_index=0,
            tool=_pin(tool),
            fencing=self.fencing,
            args_digest=args_digest(args),
        )
        then = None if n in self._markers(_THEN) else action.get("then")
        ledger, outside = self.services.ledger, self.services.outside
        for _ in range(_LEDGER_ROUNDS):
            decision = await self._call(lambda: ledger.begin_operation(self.ctx, intent))
            key = decision.key
            if decision.action in ("return_result", "rejected"):
                return
            if decision.action == "await_approval":
                await self.await_person(str(decision.pending_action_id))
                continue
            if decision.action == "reconcile":
                if tool == "diag.effect.keyed":
                    # Safe to send again under its key: the target applies a key once.
                    found: dict[str, Any] | None = await outside.effect(
                        self.run_id, n, key, self.fencing
                    )
                else:
                    found = await outside.lookup(key)
                await self._complete(key, OperationOutcome(state="reconciled", result=found))
                if found is not None:
                    return
                continue
            # proceed
            await outside.maybe_kill(self.run_id, self.fencing, "in_step")
            result = await outside.effect(self.run_id, n, key, self.fencing)
            await outside.maybe_kill(self.run_id, self.fencing, "after_effect")
            if then is not None:
                await self.emit("run.progress.reported", message=_THEN.format(n))
            if then == "crash_after_call":
                await self._call(
                    lambda: self.services.runs.report_box_state(
                        self.ctx, self.run_id, self.fencing, "exited", "crashed"
                    )
                )
                raise _Stop("crash")
            if then == "time_out_after_call":
                # E6: the call succeeded and its answer timed out -- an unknown outcome.
                then = None
                await self._complete(
                    key, OperationOutcome(state="outcome_unknown", error={"code": "timeout"})
                )
                continue
            await self._complete(key, OperationOutcome(state="succeeded", result=result))
            return
        raise AssertionError("the ledger did not settle the call")

    async def _complete(self, key: str, outcome: OperationOutcome) -> None:
        try:
            await self._call(
                lambda: self.services.ledger.complete_operation(
                    self.ctx, key, self.fencing, outcome, run_id=self.run_id
                )
            )
        except ApiError as exc:
            # A retry whose first answer was lost finds the entry settled; that is the answer.
            if exc.code != "run_operation.already_completed":
                raise

    async def wait_for_approval(self, n: int, action: dict[str, Any]) -> None:
        action_id = self._approval_made_for(n)
        if action_id is None:
            await self.emit("run.progress.reported", message=_STARTED.format(n))
            deadline_s = action.get("deadline_s")
            deadline = (
                None if deadline_s is None else datetime.now(UTC) + timedelta(seconds=deadline_s)
            )
            made = await self._call(
                lambda: self.services.pending.create_pending_action(
                    self.ctx,
                    PendingActionCreate(
                        kind="workflow_approval",
                        run_id=self.run_id,
                        step_id=f"diag:{n}",
                        subject="Gate approval",
                        description="The gate's run asks for an approval.",
                        deadline=deadline,
                        deadline_outcome=(
                            action.get("deadline_outcome", "reject") if deadline else None
                        ),
                    ),
                )
            )
            action_id = made.id
        status = await self.await_person(action_id)
        await self.emit("run.log.appended", line=f"approval {status}")

    def _approval_made_for(self, n: int) -> str | None:
        started = [
            e.seq
            for e in self.history
            if e.type == "run.progress.reported" and e.payload.get("message") == _STARTED.format(n)
        ]
        if not started:
            return None
        for event in self.history:
            if (
                event.seq > started[-1]
                and event.type == "run.pending_action.created"
                and event.payload.get("kind") == "workflow_approval"
            ):
                return str(event.payload["pending_action_id"])
        return None

    async def await_person(self, action_id: str) -> str:
        delay = 0.5
        while True:
            found = await self._call(
                lambda: self.services.pending.get_pending_action(self.ctx, action_id)
            )
            if found.status != "open":
                return str(found.status)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5.0)


@dataclass
class GateRunner:
    """M10's two box calls: the kernel's ``FakeRunner`` validates and records the box, and the box
    itself is a task in this process that ``stop_box`` cancels."""

    runner: FakeRunner
    services: BoxServices
    #: ``False`` for the in-process gates that play the box's calls by hand.
    autostart: bool = True
    specs: list[BoxSpec] = field(default_factory=list)
    boxes: dict[str, "asyncio.Task[None]"] = field(default_factory=dict)

    async def start_box(self, ctx: TenantContext, spec: BoxSpec) -> Box:
        await self.services.outside.maybe_kill(spec.run_id, spec.fencing, "before_box")
        box = await self.runner.start_box(ctx, spec)
        self.specs.append(spec)
        if self.autostart and spec.kind == "workflow":
            from tests.gates.workflows import WorkflowGateBox

            workflow_box = WorkflowGateBox(
                services=self.services,
                ctx=box_context(ctx.tenant_id, spec.run_id, spec.run_token),
                run_id=spec.run_id,
                fencing=spec.fencing,
            )
            self.boxes[box.id] = asyncio.create_task(workflow_box.run())
        elif self.autostart:
            gate_box = GateBox(
                services=self.services,
                ctx=box_context(ctx.tenant_id, spec.run_id, spec.run_token),
                run_id=spec.run_id,
                fencing=spec.fencing,
            )
            script = await self._script(gate_box)
            self.boxes[box.id] = asyncio.create_task(gate_box.run(script))
        return box

    async def _script(self, gate_box: GateBox) -> dict[str, Any]:
        run = await self.services.runs.get_run(gate_box.ctx, gate_box.run_id)
        return dict(run.input or {})

    async def stop_box(self, ctx: TenantContext, box_id: str, reason: str) -> None:
        if reason not in ("waiting", "box_lost"):
            # Called from the run end, after the terminal state committed (rule 3).
            run_id = ctx.actor.id
            fencing = next((s.fencing for s in reversed(self.specs) if s.run_id == run_id), 0)
            await self.services.outside.maybe_kill(run_id, fencing, "after_commit")
        task = self.boxes.pop(box_id, None)
        if task is not None and not task.done():
            task.cancel()
        await self.runner.stop_box(ctx, box_id, reason)
