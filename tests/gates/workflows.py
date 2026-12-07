# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Workflow runs in the ADR 0013 gates (oaf-orchestrator#9): the graphs, M08 for them, and the box.

**The graphs** are fixed by workflow id, so the worker processes and the test process read the
same frozen version without sharing memory: a chain from a manual trigger through box steps
``s0``, ``s1``, ... Each step is a ``data.set`` whose ``gate`` setting (passed through unevaluated,
as every non-expression setting is) tells the gate box what to do when it runs that step: ``log``
(nothing), ``sleep`` (seconds) or ``crash`` (the box exits without reporting).

**The box** is :class:`WorkflowGateBox`, the step executor's loop played in the worker's process:
``get_step_work`` under the claim's run credential, one row in ``oaf_gate.executions`` every time a
step body **starts** (step number = the node's), then ``report_step_result``. A killed worker takes
its box with it, so a step whose report never committed is handed out again to the next claim, and
one whose report committed never is: that is what each gate counts.
"""

import asyncio
from dataclasses import dataclass
from functools import partial
from typing import Any

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m08_workflows import FrozenWorkflow, WorkflowVersionRef
from oaf_kernel.contracts.m09_orchestrator import StepResult
from oaf_kernel.errors import ApiError

from tests.fakes import frozen_workflow
from tests.interpreter.support import edge, node

__all__ = [
    "CRASHING",
    "SLOW_45",
    "SLOW_90",
    "STANDARD",
    "TIMER",
    "TIMER_FOR_S",
    "GateWorkflows",
    "WorkflowGateBox",
    "workflow_exec",
]

STANDARD = "wf_" + "a" * 32
CRASHING = "wf_" + "b" * 32
SLOW_45 = "wf_" + "c" * 32
SLOW_90 = "wf_" + "d" * 32
#: ``s0``, a ``logic.wait`` of ``TIMER_FOR_S`` seconds (a ``timer`` wait, no box), then ``s1``:
#: gate (d) for workflow runs (oaf-orchestrator#10).
TIMER = "wf_" + "e" * 32
TIMER_FOR_S = 30

LOG = {"kind": "log"}


def _chain(workflow_id: str, actions: list[dict[str, Any]]) -> FrozenWorkflow:
    nodes = [node("manual", "trigger.manual")]
    edges = []
    previous = "manual"
    for n, action in enumerate(actions):
        nodes.append(node(f"s{n}", "data.set", fields={}, gate=action))
        edges.append(edge(previous, f"s{n}"))
        previous = f"s{n}"
    return frozen_workflow(nodes, edges, workflow_id=workflow_id)


def _timer() -> FrozenWorkflow:
    return frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("s0", "data.set", fields={}, gate=LOG),
            node("wait", "logic.wait", mode="all_items", for_s=TIMER_FOR_S),
            node("s1", "data.set", fields={}, gate=LOG),
        ],
        [edge("manual", "s0"), edge("s0", "wait"), edge("wait", "s1")],
        workflow_id=TIMER,
    )


#: Each gate workflow's steps, by id.
GRAPHS: dict[str, list[dict[str, Any]]] = {
    STANDARD: [LOG, LOG, LOG],
    CRASHING: [LOG, {"kind": "crash"}],
    SLOW_45: [LOG, {"kind": "sleep", "seconds": 45}, LOG],
    SLOW_90: [LOG, {"kind": "sleep", "seconds": 90}, LOG],
}


def workflow_exec(workflow_id: str) -> dict[int, int]:
    """Executions a run of the workflow allows when nothing goes wrong: each step once."""
    return {n: 1 for n in range(len(GRAPHS[workflow_id]))}


class GateWorkflows:
    """``ports.Workflows`` for the gates: the fixed graphs, version 1."""

    async def get_frozen(self, ctx: TenantContext, ref: WorkflowVersionRef) -> FrozenWorkflow:
        if ref.workflow_id == TIMER and ref.version == 1:
            return _timer()
        actions = GRAPHS.get(ref.workflow_id)
        if actions is None or ref.version != 1:
            raise ApiError("workflow.version_not_found", status=404)
        return _chain(ref.workflow_id, actions)

    async def get_test_snapshot(self, ctx: TenantContext, snapshot_id: str) -> FrozenWorkflow:
        raise ApiError("workflow.snapshot_not_found", status=404)


class _Stop(Exception):
    pass


@dataclass
class WorkflowGateBox:
    """One workflow box: one claim's pass over the run's box steps."""

    services: Any  # tests.gates.box.BoxServices
    ctx: TenantContext
    run_id: str
    fencing: int

    async def _call(self, make: Any) -> Any:
        deadline = asyncio.get_running_loop().time() + 120.0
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

    async def run(self) -> None:
        try:
            await self._run()
        except (_Stop, asyncio.CancelledError):
            return

    async def _run(self) -> None:
        runs, outside = self.services.runs, self.services.outside
        asked = 0
        while True:
            asked += 1
            step = await self._call(
                partial(runs.get_step_work, self.ctx, self.run_id, self.fencing, f"gate-{asked}")
            )
            if step is None:
                # Nothing for the box: the run has ended or is ending; the run end stops the box.
                await asyncio.sleep(0.2)
                continue
            n = int(step.node_id.removeprefix("s"))
            settings = step.resolved_settings
            action = (settings[0] if isinstance(settings, list) else settings).get("gate", LOG)
            await outside.execution(self.run_id, n, self.fencing)
            if action["kind"] == "sleep":
                await asyncio.sleep(float(action["seconds"]))
            elif action["kind"] == "crash":
                await self._call(
                    lambda: runs.report_box_state(
                        self.ctx, self.run_id, self.fencing, "exited", "crashed"
                    )
                )
                raise _Stop("crash")
            await outside.maybe_kill(self.run_id, self.fencing, "in_step")
            items = step.items if isinstance(step.items, list) else []
            result = StepResult(
                status="succeeded",
                outputs={"main": [dict(i) for i in items]},
                error=None,
                duration_ms=1,
                tokens=None,
            )
            await self._call(
                partial(
                    runs.report_step_result,
                    self.ctx,
                    self.run_id,
                    step.step_id,
                    self.fencing,
                    result,
                )
            )
            await outside.maybe_kill(self.run_id, self.fencing, "after_effect")
