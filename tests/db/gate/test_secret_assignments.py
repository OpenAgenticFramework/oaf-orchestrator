# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A run that may not use a secret says which one (M09 *Amendments (2026-11-29,
OpenAgenticFramework#671)* items 2 and 3; oaf-orchestrator#196).

M05 is ``m05_tables.py``'s literal tables with assignments on top, decided from the run's recorded
``version_ref`` as M05 decides them. The two kernel names of ``M09AssignmentsSuite`` are here in
this repository's terms. Every expected payload is written out whole.
"""

import json
from dataclasses import dataclass, field
from typing import Any

import pytest
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m08_workflows import FrozenWorkflow
from oaf_kernel.contracts.m09_orchestrator import (
    DefinitionRef,
    StartRunRequest,
    StepError,
    StepResult,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id

from oaf_orchestrator.engine.worker import ActiveRun
from tests.db.gate.conftest import AGENT_ID, Gate, agent, as_uuid
from tests.db.gate.m05_tables import CONN_A, CONN_B, HTTP_GET, SECRET, M05Tables, spec
from tests.db.gate.test_workflow_tool_steps import Flow, call, chain
from tests.fakes import WORKFLOW_ID
from tests.interpreter.support import node

NOT_ASSIGNED = "connection.not_assigned"
REFUSED = "broker.connection_not_assigned"
SAID = (
    "The tool returned an error (broker.connection_not_assigned). "
    "oaf-broker: this secret is not assigned to this agent or workflow."
)
TARGETS = {"agent": "agt_00000000000000000000000000000001", "workflow": "wf_" + "0" * 31 + "1"}


@dataclass
class Assigning(M05Tables):
    """Restricted connections, and who each is assigned to, as ``(kind, target id)``."""

    identity: Any = None
    restricted: dict[str, set[tuple[str, str]]] = field(default_factory=dict)
    #: What else the refusal's details carry, and what its named keys are replaced with.
    more: dict[str, Any] = field(default_factory=dict)

    def _admit(self, ctx: TenantContext, operation: str, connection_id: str) -> None:
        super()._admit(ctx, operation, connection_id)
        kind, target, _ = self.identity.scopes[ctx.actor.id].version_ref.split(":")
        holders = self.restricted.get(connection_id)
        if holders is not None and (kind, target) not in holders:
            raise ApiError(
                NOT_ASSIGNED,
                status=403,
                details={
                    "connection_id": connection_id,
                    "connection_name": "Planted key",
                    "target_kind": kind,
                    "target_id": target,
                    **self.more,
                },
            )


@dataclass
class World(Flow):
    m05: Assigning

    def connection(self, *holders: tuple[str, str], restricted: bool = True) -> str:
        made = new_id("conn")
        self.m05.connections[made] = (self.gate.caller.tenant_id, "http_bearer")
        self.m05.specs[made] = [spec(made, "http")]
        if restricted:
            self.m05.restricted[made] = set(holders)
        return made

    async def launch(self, kind: str, bound: list[str], *, test: bool) -> ActiveRun:
        """A run of that definition, bound to those connections, claimed and started up to its
        box."""
        kit = self.gate.kit
        self.keys += 1
        if kind == "workflow":
            frozen: FrozenWorkflow = chain(
                node("set", "data.set", fields={"x": "'y'"}),
                pins={},
                bound=bound,
                version=None if test else self.keys,
                test_snapshot_id=f"snp_{self.keys}" if test else None,
            )
            if test:
                kit.workflows.snapshots[f"snp_{self.keys}"] = frozen
            else:
                kit.workflows.publish(frozen)
            id_ = WORKFLOW_ID
        else:
            id_ = AGENT_ID
            if test:
                kit.agents.freeze(f"snp_{self.keys}", agent(bound=bound))
            else:
                kit.agents.publish(AGENT_ID, self.keys, agent(bound=bound))
        run = await kit.service.start_run(
            self.gate.caller.context(),
            StartRunRequest(
                definition=DefinitionRef(
                    kind=kind,  # type: ignore[arg-type]
                    id=id_,
                    version=None if test else self.keys,
                    test_snapshot_id=f"snp_{self.keys}" if test else None,
                ),
                input={"items": [{"n": 1}]},
                test=test,
                idempotency_key=f"launch-{self.keys}",
            ),
        )
        active = await kit.worker.claim_and_start()
        assert active is not None and active.run_id == run.id
        return active

    async def end(self, active: ActiveRun) -> dict[str, Any]:
        """The failed run's one terminal payload, whole."""
        await self.gate.kit.worker.drive(active)
        (payload,) = [p for t, p in self.gate.events(active.run_id) if t == "run.run.failed"]
        return payload

    def row(self, active: ActiveRun) -> tuple[Any, ...]:
        found = self.gate.su.execute(
            "SELECT status, status_reason, box_id FROM m09_orchestrator.runs WHERE id = %s",
            (as_uuid(active.run_id),),
        ).fetchone()
        assert found is not None
        return tuple(found)

    def boxes(self, active: ActiveRun) -> int:
        return sum(s.run_id == active.run_id for s in self.gate.kit.runner.specs)


@pytest.fixture
def world(gate: Gate) -> World:
    tenant = gate.caller.tenant_id
    m05 = Assigning(tenant=tenant, identity=gate.kit.identity)
    m05.tools = {"http.get": HTTP_GET}
    m05.connections = {CONN_A: (tenant, "http_bearer"), CONN_B: (tenant, "http_bearer")}
    m05.specs = {CONN_A: [spec(CONN_A, "http")], CONN_B: [spec(CONN_B, "http")]}
    gate.kit.tools.tools = m05  # type: ignore[assignment]
    return World(gate, m05)


# ------------------------------------------------------------------ a run's start


@pytest.mark.parametrize("test", [False, True], ids=["version", "snapshot"])
@pytest.mark.parametrize("kind", ["agent", "workflow"])
async def test_run_of_an_unassigned_target_fails_at_start_naming_the_connection(
    world: World, kind: str, test: bool
) -> None:
    me, other = (kind, TARGETS[kind]), (kind, TARGETS[kind][:-1] + "2")
    # Each of several in turn is the refused one: ids sort by nothing this test controls.
    several = [world.connection(me) for _ in range(3)]
    free = world.connection(restricted=False)
    for refused in several:
        world.m05.restricted[refused] = {other, ("run", me[1])}  # somebody else's
        active = await world.launch(kind, [*several, free], test=test)
        assert active.verdict is not None
        payload = await world.end(active)
        assert payload == {
            "reason": "connection.not_assigned",
            "details": {
                "connection_id": refused,
                "connection_name": "Planted key",
                "target_kind": kind,
                "target_id": TARGETS[kind],
            },
        }
        assert world.row(active) == ("failed", "connection.not_assigned", None)
        assert world.boxes(active) == 0
        assert "run.run.started" not in [t for t, _ in world.gate.events(active.run_id)]
        assert ("m01", "revoke_run_credential", active.run_id) in world.gate.kit.log.calls
        # Assigned, the next run starts; a running box is not told of a removal.
        world.m05.restricted[refused] = {me}
        started = await world.launch(kind, [*several, free], test=test)
        assert started.verdict is None and world.boxes(started) == 1
        world.m05.restricted[refused] = set()
        assert started.verdict is None
        await world.gate.settle(started)
        again = await world.launch(kind, [refused], test=test)
        assert (await world.end(again))["details"]["connection_id"] == refused
        world.m05.restricted[refused] = {me}
    for bound in ([free], []):
        active = await world.launch(kind, bound, test=test)
        assert active.verdict is None and world.boxes(active) == 1
        await world.gate.settle(active)


async def test_a_refusal_records_the_four_named_keys_as_text_and_nothing_else(
    world: World,
) -> None:
    secret = world.connection()
    world.m05.more = {
        "secret": SECRET,
        "secret_id": f"sec_{SECRET}",
        "target_kind": None,
        "target_id": {"nested": SECRET},
    }
    active = await world.launch("workflow", [secret], test=False)
    assert await world.end(active) == {
        "reason": "connection.not_assigned",
        "details": {"connection_id": secret, "connection_name": "Planted key"},
    }
    everything = [
        row[0]
        for table, column in (("runs", "id"), ("run_events", "run_id"), ("steps", "run_id"))
        for row in world.gate.su.execute(
            f"SELECT to_jsonb(t)::text FROM m09_orchestrator.{table} t WHERE {column} = %s",
            (as_uuid(active.run_id),),
        ).fetchall()
    ]
    assert "Planted key" in "\n".join(everything)  # the control
    assert SECRET not in "\n".join(everything)


@pytest.mark.parametrize(
    ("refusal", "code"),
    [
        (
            ApiError(
                "connection.needs_attention",
                status=409,
                details={"connection_id": CONN_A, "connection_name": "Planted key"},
            ),
            "connection.needs_attention",
        ),
        (ApiError("auth.forbidden", status=403, details={"why": "scope"}), "auth.forbidden"),
        (
            ApiError("platform.unavailable", status=503, details={"operation": "m05"}),
            "platform.unavailable",
        ),
        (ApiError("connection.not_assigned", status=403), "connection.not_assigned"),
    ],
)
async def test_every_other_failure_of_a_start_is_recorded_as_before(
    world: World, refusal: ApiError, code: str
) -> None:
    world.m05.failing["route_specs"] = refusal
    active = await world.launch("workflow", [CONN_A], test=False)
    assert active.refusal_details is None
    assert await world.end(active) == {"reason": code}


async def test_the_details_are_not_written_on_another_end_of_the_run(world: World) -> None:
    """The refusal is this failure's: a run that a cancel ends instead says nothing of it."""
    active = await world.launch("workflow", [world.connection()], test=False)
    assert active.refusal_details is not None
    active.verdict = ("cancelled", None, None)
    await world.gate.kit.worker.drive(active)
    (payload,) = [p for t, p in world.gate.events(active.run_id) if t == "run.run.cancelled"]
    assert "details" not in payload and "Planted" not in json.dumps(payload)


# ------------------------------------------------------------------ a step


def refused_step(
    tool_code: str = REFUSED,
    *,
    items: tuple[str, ...] = (),
    code: Any = "step.tool_error",
    **sent: Any,
) -> StepResult:
    def error(tool: str, index: int | None) -> StepError:
        details = {"reason": "tool_error", "tool_code": tool, **sent}
        return StepError(code=code, message=SECRET, item_index=index, details=details)

    return StepResult(
        status="failed",
        outputs={},
        error=None if items else error(tool_code, None),
        item_errors=[error(one, i) for i, one in enumerate(items)],
        duration_ms=1,
        tokens=None,
    )


RETRY = {"count": 3, "backoff": "fixed", "delay_s": 1}


async def begun(world: World, connection: str | None, *, items: int = 1, **more: Any) -> ActiveRun:
    """A run at its tool step, whose node would be retried three times."""
    more = {"retry": RETRY, "pins": {"fetch": HTTP_GET}, **more}
    pins = more.pop("pins")
    return await world.start(
        chain(
            call("fetch", HTTP_GET, connection, **more),
            node("after", "data.set", fields={"x": "'y'"}),
            pins=pins,
            bound=[CONN_A, CONN_B],
        ),
        items=items,
    )


@pytest.mark.parametrize(
    ("connection", "result", "details"),
    [
        (CONN_A, refused_step(), {"tool_code": REFUSED, "connection_id": CONN_A}),
        # A box naming another connection is not believed, nor is anything else it says.
        (
            CONN_A,
            refused_step(connection_id=CONN_B, connection_name=SECRET, target_id="x"),
            {"tool_code": REFUSED, "connection_id": CONN_A},
        ),
        # A node that names none: nothing is made up, and the box's is not kept.
        (None, refused_step(connection_id=CONN_B), {"tool_code": REFUSED}),
        (CONN_B, refused_step(items=(REFUSED,)), {"tool_code": REFUSED, "connection_id": CONN_B}),
        (
            CONN_B,
            refused_step(items=(REFUSED,), connection_id=CONN_A),
            {"tool_code": REFUSED, "connection_id": CONN_B},
        ),
    ],
)
async def test_the_brokers_refusal_is_the_steps_tool_error_and_names_the_nodes_connection(
    world: World, connection: str | None, result: StepResult, details: dict[str, str]
) -> None:
    active = await begun(world, connection)
    step = await world.given(active)
    await world.report(active, step, result)
    failed = [p for t, p in world.gate.events(active.run_id) if t == "run.step.failed"]
    assert failed == [
        {
            "step_id": step.step_id,
            "attempt": 1,
            "error": {"code": "step.tool_error", "message": SAID, "details": details},
            "will_retry": False,
        }
    ]
    stored = world.gate.su.execute(
        "SELECT error FROM m09_orchestrator.steps WHERE run_id = %s AND step_id = %s",
        (as_uuid(active.run_id), step.step_id),
    ).fetchall()
    assert stored == [({"code": "step.tool_error", "message": SAID, "details": details},)]
    frontier = world.frontier(active)
    # An error workflow is told the code and the message, as before.
    assert frontier["outcome"]["error"] == {"code": "step.tool_error", "message": SAID}
    assert frontier["outcome"]["failed_step"] == step.step_id
    assert (frontier["parked"], frontier["box_queue"], frontier["assigned"]) == ([], [], None)
    assert await world.end(active) == {"reason": "step.tool_error", "step_id": step.step_id}
    assert SECRET not in json.dumps([world.gate.events(active.run_id), world.frontier(active)])


@pytest.mark.parametrize("on_error", ["continue", "error_edge"])
async def test_on_error_applies_at_once_to_the_brokers_refusal(world: World, on_error: str) -> None:
    active = await begun(world, CONN_A, on_error=on_error)
    step = await world.given(active)
    await world.report(active, step, refused_step())
    frontier = world.frontier(active)
    assert frontier["outputs"]["fetch"] == [
        {
            "error": {
                "code": "step.tool_error",
                "message": SAID,
                "node_id": "fetch",
                "item_index": 0,
            }
        }
    ]
    assert frontier["parked"] == []
    if on_error == "continue":
        after = await world.given(active)
        assert (after.node_id, after.attempt) == ("after", 1)
    await world.gate.settle(active)


@pytest.mark.parametrize(
    ("result", "retried"),
    [
        (refused_step(), False),
        (refused_step(items=(REFUSED,)), False),
        # Some items refused so, others failed for another reason: the whole step is not retried.
        (refused_step(items=("tool.failed", REFUSED)), False),
        (refused_step(items=(REFUSED, "tool.failed")), False),
        # The controls: every other failure is retried, and so is another code that borrows this
        # tool code.
        (refused_step("broker.path_refused"), True),
        (refused_step(items=("broker.path_refused", "tool.failed")), True),
        (refused_step("connection.not_assigned"), True),
        (refused_step(code="step.timeout"), True),
    ],
)
async def test_only_the_brokers_refusal_of_a_secret_is_never_retried(
    world: World, result: StepResult, retried: bool
) -> None:
    active = await begun(world, CONN_A)
    step = await world.given(active)
    await world.report(active, step, result)
    parked = world.frontier(active)["parked"]
    assert [(p["kind"], p["retry"]) for p in parked] == ([("timer", True)] if retried else [])
    (failed,) = [p for t, p in world.gate.events(active.run_id) if t == "run.step.failed"]
    assert failed["will_retry"] is retried
    if retried:
        assert "details" not in failed["error"]
        await world.gate.settle(active)
    else:
        assert (await world.end(active))["step_id"] == step.step_id


def item_codes(*codes: tuple[str, str]) -> StepResult:
    """One failed item per ``(step code, tool code)``, reported last item first."""
    errors = [
        StepError(code=code, message=SECRET, item_index=i, details={"tool_code": tool})  # type: ignore[arg-type]
        for i, (code, tool) in enumerate(codes)
    ]
    return StepResult(
        status="failed",
        outputs={},
        error=None,
        item_errors=errors[::-1],
        duration_ms=1,
        tokens=None,
    )


TIMEOUT = ("step.timeout", "tool.failed")
PATH = ("step.tool_error", "broker.path_refused")
ASSIGN = ("step.tool_error", REFUSED)


@pytest.mark.parametrize(
    "codes",
    [(TIMEOUT, ASSIGN), (ASSIGN, TIMEOUT), (PATH, TIMEOUT, ASSIGN), (PATH, ASSIGN, ASSIGN)],
)
async def test_a_mixed_step_records_the_refused_secret_whatever_the_order(
    world: World, codes: tuple[tuple[str, str], ...]
) -> None:
    """An unrelated failure of an earlier item does not hide what a person has to act on: the
    step's event and row, the run's reason and what an error workflow is told all say it."""
    active = await begun(world, CONN_A, items=3)
    step = await world.given(active)
    await world.report(active, step, item_codes(*codes))
    expected = {
        "code": "step.tool_error",
        "message": SAID,
        "details": {"tool_code": REFUSED, "connection_id": CONN_A},
    }
    assert world.failures(active) == [expected]
    stored = world.gate.su.execute(
        "SELECT error FROM m09_orchestrator.steps WHERE run_id = %s AND step_id = %s",
        (as_uuid(active.run_id), step.step_id),
    ).fetchall()
    assert stored == [(expected,)]
    assert world.frontier(active)["outcome"]["error"] == {
        "code": "step.tool_error",
        "message": SAID,
    }
    assert await world.end(active) == {"reason": "step.tool_error", "step_id": step.step_id}


@pytest.mark.parametrize(
    ("codes", "code", "said"),
    [
        ((TIMEOUT, PATH), "step.timeout", None),
        ((PATH, TIMEOUT), "step.tool_error", "broker.path_refused"),
        ((PATH, ("step.tool_error", "connection.not_assigned")), "step.tool_error", "path_refused"),
    ],
)
async def test_a_mixed_step_without_it_still_records_its_lowest_index_item(
    world: World, codes: tuple[tuple[str, str], ...], code: str, said: str | None
) -> None:
    active = await begun(world, CONN_A, items=3, retry=None)
    step = await world.given(active)
    await world.report(active, step, item_codes(*codes))
    (error,) = world.failures(active)
    assert set(error) == {"code", "message"} and error["code"] == code
    assert said is None or said in error["message"]
    assert await world.end(active) == {"reason": code, "step_id": step.step_id}


@pytest.mark.parametrize("codes", [(TIMEOUT, ASSIGN), (ASSIGN, TIMEOUT)])
async def test_a_mixed_steps_error_items_stay_in_input_order(
    world: World, codes: tuple[tuple[str, str], ...]
) -> None:
    """``continue`` emits one error item per failed item, in input order, as before."""
    active = await begun(world, CONN_A, items=3, on_error="continue")
    step = await world.given(active)
    await world.report(active, step, item_codes(*codes))
    items = world.frontier(active)["outputs"]["fetch"]
    assert [(i["error"]["item_index"], i["error"]["code"]) for i in items] == [
        (0, codes[0][0]),
        (1, codes[1][0]),
    ]
    assert all(set(i["error"]) == {"code", "message", "node_id", "item_index"} for i in items)
    await world.gate.settle(active)


@pytest.mark.parametrize(
    "result",
    [
        refused_step("broker.path_refused", connection_id=CONN_B),
        refused_step(code="step.timeout", connection_id=CONN_B),
        refused_step("connection.not_assigned", connection_id=CONN_B),
        refused_step(["broker.connection_not_assigned"], connection_id=CONN_B),  # type: ignore[arg-type]
    ],
)
async def test_every_other_step_error_is_recorded_as_before(
    world: World, result: StepResult
) -> None:
    active = await begun(world, CONN_A, retry=None)
    step = await world.given(active)
    await world.report(active, step, result)
    (error,) = world.failures(active)
    assert set(error) == {"code", "message"}
    assert SECRET not in json.dumps(error)
    await world.end(active)
