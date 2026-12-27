# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A workflow step that names a connection (M09 *Amendments (2026-11-29,
OpenAgenticFramework#671)* item 1; oaf-orchestrator#186): its own pin, its own connection's routes,
and the gate that decides its call by its own node.

M05 is ``m05_tables.py``: literal tables, checked against the run's recorded scope, with a secret
planted in every field M9 must not copy. **Every expected route, address, pin and package here is
written out**, never read back from what M9 or M05 answered.
"""

import json
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
from oaf_kernel.contracts.m05_tools import ToolDescriptor
from oaf_kernel.contracts.m06_agents import PinnedAgentTool
from oaf_kernel.contracts.m08_workflows import FrozenWorkflow
from oaf_kernel.contracts.m09_orchestrator import (
    DefinitionRef,
    LedgerDecision,
    PackagePin,
    RunEventIn,
    StartRunRequest,
    StepAssignment,
    StepResult,
    ToolPin,
)
from oaf_kernel.errors import ApiError
from pydantic import create_model

from oaf_orchestrator.engine.claim import claim_expired_runs
from oaf_orchestrator.engine.worker import ActiveRun
from oaf_orchestrator.ledger import OperationLedgerService
from oaf_orchestrator.ledger.gate import workflow_file_pin
from tests.db.gate.conftest import APPROVE, RESUMABLE, Gate, agent, as_uuid
from tests.db.gate.m05_tables import (
    CONN_A,
    CONN_B,
    CONN_FOREIGN,
    CONN_MAIL,
    CRM,
    DIGEST,
    HTTP_GET,
    HTTP_REQUEST,
    IMPORTED,
    LOCAL,
    MAIL,
    SECRET,
    M05Tables,
    packaged,
    pin_of,
    spec,
)
from tests.db.test_step_work_door import Door
from tests.dbfixtures import Rows
from tests.fakes import WORKFLOW_ID, WORKFLOW_IMAGE, frozen_workflow
from tests.interpreter.support import edge, node

BROKER = "http://broker.planted:8080"
ROUTE_A_FILES = {
    "route": "conn_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.files",
    "base_url": "http://broker.planted:8080/c/conn_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.files",
    "connection_id": "conn_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
}
ROUTE_A_HTTP = {
    "route": "conn_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.http",
    "base_url": "http://broker.planted:8080/c/conn_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.http",
    "connection_id": "conn_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
}
ROUTE_B_HTTP = {
    "route": "conn_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.http",
    "base_url": "http://broker.planted:8080/c/conn_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.http",
    "connection_id": "conn_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
}
DOES_NOT_FIT = "The step's connection does not fit its tool."

#: ``StepAssignment`` as a box built before ``connection_id`` reads it: the other fields, unknown
#: keys refused.
_BEFORE_CONNECTION = create_model(
    "_BEFORE_CONNECTION",
    __config__=StepAssignment.model_config,
    **{  # type: ignore[arg-type]
        name: (f.annotation, f)
        for name, f in StepAssignment.model_fields.items()
        if name != "connection_id"
    },
)


def call(node_id: str, tool: ToolDescriptor, connection: Any = None, **more: Any) -> dict[str, Any]:
    settings = {"tool": {"tool_id": tool.tool_id, "schema_version": 1}, "args": {}, **more}
    if connection is not None:
        settings["connection_id"] = connection
    return node(node_id, "tool.call", **settings)


def hook(connection: str, **settings: Any) -> dict[str, Any]:
    return node(
        "hook", "output.webhook", **{"path": "/in", "connection_id": connection, **settings}
    )


def chain(
    *nodes: dict[str, Any],
    pins: dict[str, ToolDescriptor],
    bound: list[str],
    version: int | None = 1,
    test_snapshot_id: str | None = None,
) -> FrozenWorkflow:
    """The nodes one after another, pinned and bound as M08 freezes them."""
    ids = ["manual", *(n["id"] for n in nodes)]
    base = frozen_workflow(
        [node("manual", "trigger.manual"), *nodes],
        [edge(a, b) for a, b in zip(ids, ids[1:], strict=False)],
        version=version,
        test_snapshot_id=test_snapshot_id,
    )
    return FrozenWorkflow.model_validate(
        {
            **base.model_dump(),
            "tool_pins": {k: pin_of(v).model_dump() for k, v in pins.items()},
            "bound_connections": bound,
        }
    )


def done(items: Any = ()) -> StepResult:
    return StepResult(
        status="succeeded",
        outputs={"main": list(items) or [{"n": 1}]},
        error=None,
        duration_ms=1,
        tokens=None,
    )


@dataclass
class Flow:
    gate: Gate
    m05: M05Tables
    keys: int = 0

    async def start(
        self, frozen: FrozenWorkflow, *, untrusted: bool = False, items: int = 1
    ) -> ActiveRun:
        kit = self.gate.kit
        if frozen.version is not None:
            kit.workflows.publish(frozen)
        else:
            assert frozen.test_snapshot_id is not None
            kit.workflows.snapshots[frozen.test_snapshot_id] = frozen
        self.keys += 1
        await kit.service.start_run(
            self.gate.caller.context(),
            StartRunRequest(
                definition=DefinitionRef(
                    kind="workflow",
                    id=WORKFLOW_ID,
                    version=frozen.version,
                    test_snapshot_id=frozen.test_snapshot_id,
                ),
                input={"items": [{"n": n + 1} for n in range(items)]},
                test=frozen.version is None,
                idempotency_key=f"flow-{self.keys}",
            ),
        )
        active = await kit.worker.claim_and_start()
        assert active is not None
        if untrusted:
            self.gate.su.execute(
                "UPDATE m09_orchestrator.runs SET untrusted_input_seen = true WHERE id = %s",
                (as_uuid(active.run_id),),
            )
        return active

    async def work(self, active: ActiveRun, key: str | None = None) -> StepAssignment | None:
        if key is None:
            self.keys += 1
            key = f"k{self.keys}"
        return await self.gate.kit.service.get_step_work(
            active.ctx, active.run_id, active.claim.fencing, key
        )

    async def given(self, active: ActiveRun) -> StepAssignment:
        step = await self.work(active)
        assert step is not None
        return step

    async def report(self, active: ActiveRun, step: StepAssignment, result: Any = None) -> None:
        await self.gate.kit.service.report_step_result(
            active.ctx, active.run_id, step.step_id, active.claim.fencing, result or done()
        )

    async def begin(
        self, active: ActiveRun, step: str | StepAssignment, pin: ToolPin, args: str = "a1"
    ) -> LedgerDecision:
        step_id = step if isinstance(step, str) else step.step_id
        return await self.gate.begin(active, pin, step=step_id, args=args)

    async def refused(self, active: ActiveRun, step: str | StepAssignment, pin: ToolPin) -> None:
        with pytest.raises(ApiError) as raised:
            await self.begin(active, step, pin)
        assert (raised.value.code, raised.value.status, raised.value.details) == (
            "request.validation",
            400,
            {"field": "tool"},
        )

    def m05_calls(self) -> list[tuple[str, str | None]]:
        return [(op, target) for m, op, target in self.gate.kit.log.calls if m == "m05"]

    def frontier(self, active: ActiveRun) -> Any:
        row = self.gate.su.execute(
            "SELECT program_counter FROM m09_orchestrator.runs WHERE id = %s",
            (as_uuid(active.run_id),),
        ).fetchone()
        assert row is not None
        return row[0]

    def failures(self, active: ActiveRun) -> list[dict[str, Any]]:
        return [p["error"] for t, p in self.gate.events(active.run_id) if t == "run.step.failed"]

    async def lose_claim(self, active: ActiveRun) -> ActiveRun:
        """The claim's box is lost: its lease runs out and a fresh claim takes the run."""
        gate = self.gate
        await gate.settle(active)
        gate.su.execute(
            "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
            "WHERE id = %s",
            (as_uuid(active.run_id),),
        )
        reaped = await claim_expired_runs(gate.kit.worker._engine)
        assert [r.outcome for r in reaped] == ["requeued"]
        claimed = await gate.kit.worker.claim_and_start()
        assert claimed is not None and claimed.claim.fencing > active.claim.fencing
        return claimed


@pytest.fixture
def flow(gate: Gate) -> Flow:
    tenant = gate.caller.tenant_id
    m05 = M05Tables(tenant=tenant)
    for one in (HTTP_GET, HTTP_REQUEST, LOCAL, CRM, MAIL):
        m05.tools[one.tool_id] = one
    m05.connections = {
        CONN_A: (tenant, "http_bearer"),
        CONN_B: (tenant, "http_api_key"),
        CONN_MAIL: (tenant, "imap_smtp"),
        CONN_FOREIGN: ("ten_" + "9" * 32, "http_bearer"),
    }
    m05.specs = {
        CONN_A: [spec(CONN_A, "http"), spec(CONN_A, "files"), spec(CONN_A, "mint", "minted")],
        CONN_B: [spec(CONN_B, "http")],
        CONN_MAIL: [spec(CONN_MAIL, "mail", "injected")],
        CONN_FOREIGN: [spec(CONN_FOREIGN, "http")],
    }
    gate.kit.tools.tools = m05  # type: ignore[assignment]
    return Flow(gate, m05)


# ------------------------------------------------------------------ what a step is given


async def test_workflow_step_carries_its_nodes_pin_and_only_its_connections_routes(
    flow: Flow, app_engine, rows: Rows
) -> None:
    """Read at the box's own door, so what is compared is the JSON a box parses."""
    active = await flow.start(
        chain(
            call("left", HTTP_GET, CONN_A),
            call("right", CRM, None),
            call("post", HTTP_REQUEST, CONN_B),
            node("set", "data.set", fields={"x": "'y'"}),
            pins={"left": HTTP_GET, "right": CRM, "post": HTTP_REQUEST},
            bound=[CONN_A, CONN_B],
        )
    )
    kit = flow.gate.kit
    box = rows.run_credential_for(active.run_id, flow.gate.caller.tenant_id)
    door = Door(app_engine, kit, rows, box)
    seen: dict[str, dict[str, Any]] = {}
    older: dict[str, dict[str, Any]] = {}
    for number in range(4):
        got = await door.call(
            f"/v1/runs/{active.run_id}/step-work",
            {"fencing": active.claim.fencing},
            key=f"door-{number}",
        )
        assert got.status_code == 200, got.text
        step = got.json()
        seen[step["node_id"]] = step
        again = await door.call(
            f"/v1/runs/{active.run_id}/step-work",
            {"fencing": active.claim.fencing},
            key=f"door-{number}",
            older=True,
        )
        assert again.status_code == 200, again.text
        older[step["node_id"]] = again.json()
        await flow.report(active, StepAssignment.model_validate(step))

    built_in = {"package": None, "package_version": None, "identity_digest": None}
    assert seen["left"]["tool"] == {**built_in, "tool_id": "http.get", "schema_version": 1}
    assert seen["left"]["routes"] == [ROUTE_A_FILES, ROUTE_A_HTTP]
    assert CONN_B not in json.dumps(seen["left"])
    assert seen["post"]["tool"] == {**built_in, "tool_id": "http.request", "schema_version": 1}
    assert seen["post"]["routes"] == [ROUTE_B_HTTP]
    assert CONN_A not in json.dumps(seen["post"])
    assert seen["right"]["tool"] == {
        "package": "acme/crm",
        "package_version": "1.2.0",
        "tool_id": "crm.add",
        "schema_version": 1,
        "identity_digest": "sha256:" + "d" * 64,
    }
    assert seen["set"]["tool"] is None
    for bare in ("right", "set"):
        # Left out, never ``[]``.
        assert "routes" not in seen[bare]
        assert CONN_A not in json.dumps(seen[bare]) and CONN_B not in json.dumps(seen[bare])
    # Each step names its own node's connection, none included.
    assert {name: step["connection_id"] for name, step in seen.items()} == {
        "left": CONN_A,
        "right": None,
        "post": CONN_B,
        "set": None,
    }
    for name, step in seen.items():
        # A box from before the field is given the same step without it, and reads it; the control:
        # it refuses the step as a box of today is given it.
        assert older[name] == {k: v for k, v in step.items() if k != "connection_id"}
        assert _BEFORE_CONNECTION.model_validate(older[name])
        with pytest.raises(ValueError):
            _BEFORE_CONNECTION.model_validate(step)
    await flow.gate.settle(active)


async def test_a_webhook_step_is_given_its_pin_and_only_its_connections_routes(flow: Flow) -> None:
    """oaf-api#17: the box can send only where a route goes, so a step that holds its own
    connection's routes and nothing else reaches no other host. The version binds a second
    connection, which another step uses: the control that there was one to leak."""
    active = await flow.start(
        chain(
            hook(CONN_B, path="/in/{{item.n}}", body={"fields": {"n": "item.n"}}),
            call("fetch", HTTP_GET, CONN_A),
            pins={"hook": HTTP_REQUEST, "fetch": HTTP_GET},
            bound=[CONN_A, CONN_B],
        )
    )
    step = await flow.given(active)
    assert (step.node_id, step.tool) == ("hook", pin_of(HTTP_REQUEST))
    assert [r.model_dump() for r in step.routes] == [ROUTE_B_HTTP]
    assert CONN_A not in step.model_dump_json()
    (settings,) = step.resolved_settings
    assert (settings["path"], settings["body"]) == ("/in/1", {"n": 1})
    await flow.report(active, step)
    other = await flow.given(active)
    assert [r.model_dump() for r in other.routes] == [ROUTE_A_FILES, ROUTE_A_HTTP]
    await flow.gate.settle(active)


async def test_a_webhook_step_with_another_connection_than_the_versions_gets_no_route(
    flow: Flow,
) -> None:
    active = await flow.start(chain(hook(CONN_B), pins={"hook": HTTP_REQUEST}, bound=[CONN_A]))
    assert await flow.work(active) is None
    (failed,) = flow.failures(active)
    assert failed["code"] == "step.tool_error"
    await flow.gate.settle(active)


async def test_an_old_webhook_step_and_a_data_node_are_given_no_tool(flow: Flow) -> None:
    """A version frozen before oaf-api#17 holds a ``url`` and no pin: its step is handed out with
    no tool and no route, so the box fails it before any request. A data node is given none
    whatever is pinned."""
    active = await flow.start(
        chain(
            node("hook", "output.webhook", url="https://x.example", connection_id=CONN_A),
            node("set", "data.set", fields={"x": "'y'"}, connection_id=CONN_B),
            pins={"set": HTTP_REQUEST},
            bound=[CONN_A, CONN_B],
        )
    )
    before = len(flow.m05_calls())
    for node_id in ("hook", "set"):
        step = await flow.given(active)
        assert (step.node_id, step.tool, step.routes) == (node_id, None, [])
        await flow.report(active, step)
    assert flow.m05_calls()[before:] == []
    await flow.gate.settle(active)


async def test_a_message_step_is_given_its_pin_and_no_route_for_an_injected_kind(
    flow: Flow,
) -> None:
    """``imap_smtp`` is injected, never brokered, so there is no route to give it: the step reaches
    the box with its pin and fails there (no contract carries an injected connection to a step)."""
    message = node(
        "mail", "output.message", tool={}, connection_id=CONN_MAIL, to="a@x.example", subject="s",
        body="b",
    )  # fmt: skip
    active = await flow.start(chain(message, pins={"mail": MAIL}, bound=[CONN_MAIL]))
    step = await flow.given(active)
    assert (step.tool, step.routes) == (pin_of(MAIL), [])
    (box,) = flow.gate.kit.runner.specs
    assert (box.routes, box.minted, box.injected) == ([], [], [])
    await flow.gate.settle(active)


async def test_a_test_runs_steps_use_the_snapshots_pins_and_connections(flow: Flow) -> None:
    active = await flow.start(
        chain(
            call("fetch", HTTP_GET, CONN_A),
            pins={"fetch": HTTP_GET},
            bound=[CONN_A],
            version=None,
            test_snapshot_id="snp_671",
        )
    )
    # A version with another tool and connection on the same node is published meanwhile.
    flow.gate.kit.workflows.publish(
        chain(call("fetch", CRM, CONN_B), pins={"fetch": CRM}, bound=[CONN_B], version=2)
    )
    step = await flow.given(active)
    assert step.tool == pin_of(HTTP_GET)
    assert [r.model_dump() for r in step.routes] == [ROUTE_A_FILES, ROUTE_A_HTTP]
    await flow.refused(active, step, pin_of(CRM))
    await flow.gate.settle(active)


# ------------------------------------------------------------------ the box


async def test_workflow_box_spec_and_run_pins_name_the_same_packages(
    flow: Flow, rows: Rows
) -> None:
    active = await flow.start(
        chain(
            call("a", CRM),
            call("b", CRM),
            call("c", HTTP_GET, CONN_A),
            pins={"a": CRM, "b": CRM, "c": HTTP_GET},
            bound=[CONN_A, CONN_B],
        )
    )
    assert active.verdict is None
    expected = [PackagePin(package="acme/crm", version="1.2.0", identity_digest=DIGEST)]
    (box,) = flow.gate.kit.runner.specs
    assert box.packages == expected
    assert [(r.route, r.connection_id, r.provider_id) for r in box.routes] == [
        (f"{CONN_A}.files", CONN_A, None),
        (f"{CONN_A}.http", CONN_A, None),
        (f"{CONN_B}.http", CONN_B, None),
    ]
    # ``CONN_A`` has a minted route too: no secret enters a box no step may use it in.
    assert (box.minted, box.injected, box.engine_spec) == ([], [], None)
    assert SECRET not in box.model_dump_json()
    own = rows.run_credential_for(active.run_id, flow.gate.caller.tenant_id)
    pins = await flow.gate.kit.service.get_run_pins(own.context(), active.run_id)
    assert pins.packages == expected
    assert pins.definition == DefinitionRef(kind="workflow", id=WORKFLOW_ID, version=1)

    # Another run's credential, and a graph M08 cannot answer for: never "pins nothing".
    other = rows.run_credential_for("run_" + "7" * 32, flow.gate.caller.tenant_id)
    with pytest.raises(ApiError) as not_yours:
        await flow.gate.kit.service.get_run_pins(other.context(), active.run_id)
    assert not_yours.value.code == "run.not_found"
    flow.gate.kit.workflows.versions.clear()
    with pytest.raises(ApiError) as unread:
        await flow.gate.kit.service.get_run_pins(own.context(), active.run_id)
    assert unread.value.code == "workflow.version_not_found"
    await flow.gate.settle(active)


async def test_workflow_without_tools_or_connections_starts_as_before(flow: Flow) -> None:
    active = await flow.start(
        chain(
            node("build", "data.code", source="def run(items): ...", mode="all_items"),
            node("file", "output.artifact", name="a", content="{{item.n}}"),
            pins={},
            bound=[],
        )
    )
    (box,) = flow.gate.kit.runner.specs
    assert (box.kind, box.image, box.engine_spec) == ("workflow", WORKFLOW_IMAGE, None)
    assert (box.routes, box.packages, box.minted, box.injected) == ([], [], [], [])
    for node_id in ("build", "file"):
        step = await flow.given(active)
        assert (step.node_id, step.tool) == (node_id, None)
        assert _BEFORE_CONNECTION.model_validate_json(step.model_dump_json())
        if node_id == "file":
            # The file output's own gate, unchanged.
            begun = await flow.begin(active, step, workflow_file_pin("output.artifact"))
            assert begun.action == "proceed"
        await flow.report(active, step)
    assert flow.m05_calls() == []
    await flow.gate.settle(active)


@pytest.mark.parametrize("connection", [CONN_FOREIGN, CONN_A])
async def test_a_run_bound_to_a_connection_m05_refuses_gets_no_box(
    flow: Flow, connection: str
) -> None:
    """Another tenant's connection, and one deleted since publish: no box, and the code says so."""
    if connection == CONN_A:
        del flow.m05.connections[CONN_A]
    active = await flow.start(
        chain(call("fetch", HTTP_GET, connection), pins={"fetch": HTTP_GET}, bound=[connection])
    )
    assert active.verdict is not None
    assert active.verdict[:2] == ("failed", "connection.needs_attention")
    assert flow.gate.kit.runner.specs == []
    await flow.gate.kit.worker.drive(active)


# ------------------------------------------------------------------ a connection that does not fit


@pytest.mark.parametrize(
    ("tool", "connection"),
    [
        (HTTP_GET, CONN_MAIL),  # a path tool takes an HTTP kind
        (LOCAL, CONN_A),  # a tool that takes none
        (MAIL, None),  # a tool that needs one, on a node with none
        (MAIL, CONN_A),  # the wrong kind
        (IMPORTED, CONN_A),  # an import that borrows the path tool's id
    ],
)
@pytest.mark.parametrize("on_error", ["stop", "continue", "error_edge"])
async def test_a_step_whose_connection_does_not_fit_its_tool_is_given_no_route(
    flow: Flow, tool: ToolDescriptor, connection: str | None, on_error: str
) -> None:
    """A version frozen before the publish rule. The step never reaches the box."""
    flow.m05.tools[tool.tool_id] = tool
    frozen = chain(
        call("bad", tool, connection, on_error=on_error),
        node("after", "data.set", fields={"x": "'y'"}),
        pins={"bad": tool},
        bound=[c for c in (connection,) if c is not None],
    )
    if on_error == "error_edge":
        frozen = frozen.model_copy(
            update={
                "edges": [
                    e.model_copy(update={"from_port": "error"}) if e.from_node == "bad" else e
                    for e in frozen.edges
                ]
            }
        )
    active = await flow.start(frozen)
    routes_asked = sum(op == "route_specs" for op, _ in flow.m05_calls())
    step = await flow.work(active)
    assert sum(op == "route_specs" for op, _ in flow.m05_calls()) == routes_asked
    if on_error == "stop":
        assert step is None
        assert flow.failures(active) == [{"code": "step.tool_error", "message": DOES_NOT_FIT}]
        outcome = flow.frontier(active)["outcome"]
        assert (outcome["status"], outcome["reason"]) == ("failed", "step.tool_error")
        await flow.gate.kit.worker.drive(active)
        status = flow.gate.su.execute(
            "SELECT status, status_reason FROM m09_orchestrator.runs WHERE id = %s",
            (as_uuid(active.run_id),),
        ).fetchone()
        assert status == ("failed", "step.tool_error")
        return
    # ``continue`` and ``error_edge`` go on in the same answer, with one error item per input.
    assert step is not None and (step.node_id, step.tool, step.routes) == ("after", None, [])
    assert step.items == [
        {
            "error": {
                "code": "step.tool_error",
                "message": DOES_NOT_FIT,
                "node_id": "bad",
                "item_index": 0,
            }
        }
    ]
    await flow.gate.settle(active)


async def test_every_refused_step_is_passed_over_and_the_next_one_is_handed_out(
    flow: Flow,
) -> None:
    active = await flow.start(
        chain(
            call("one", HTTP_GET, CONN_MAIL, on_error="continue"),
            call("two", LOCAL, CONN_A, on_error="continue"),
            call("three", HTTP_GET, CONN_A),
            pins={"one": HTTP_GET, "two": LOCAL, "three": HTTP_GET},
            bound=[CONN_A, CONN_MAIL],
        )
    )
    step = await flow.given(active)
    assert step.node_id == "three"
    assert [r.model_dump() for r in step.routes] == [ROUTE_A_FILES, ROUTE_A_HTTP]
    started = [p["node_id"] for t, p in flow.gate.events(active.run_id) if t == "run.step.started"]
    assert started == ["manual", "one", "two", "three"]
    await flow.gate.settle(active)


async def test_a_refused_last_step_lets_the_run_go_on_to_its_end(flow: Flow) -> None:
    """The refused step's error item reaches the platform node after it, and the run ends."""
    active = await flow.start(
        chain(
            call("bad", LOCAL, CONN_A, on_error="continue"),
            node("check", "logic.if", condition="true"),
            pins={"bad": LOCAL},
            bound=[CONN_A],
        )
    )
    assert await flow.work(active) is None
    outcome = flow.frontier(active)["outcome"]
    assert outcome["status"] == "succeeded"
    (item,) = outcome["output"]["items"]
    assert item["error"]["message"] == DOES_NOT_FIT
    await flow.gate.kit.worker.drive(active)


# ------------------------------------------------------------- reads M05 refuses or cannot make


@pytest.mark.parametrize(
    ("operation", "code", "status"),
    [
        ("describe_tool", "tool.not_found", 404),
        ("get_connection", "auth.forbidden", 403),
        ("get_connection", "connection.needs_attention", 409),
        ("route_specs", "connection.needs_attention", 409),
    ],
)
async def test_a_read_m05_refuses_ends_the_step_naming_the_refusal(
    flow: Flow, operation: str, code: str, status: int
) -> None:
    active = await flow.start(
        chain(call("fetch", HTTP_GET, CONN_A), pins={"fetch": HTTP_GET}, bound=[CONN_A])
    )
    flow.m05.failing[operation] = ApiError(code, status=status, details={"secret": SECRET})
    assert await flow.work(active) is None
    ((said),) = flow.failures(active)
    assert said["code"] == "step.tool_error"
    assert said["message"].startswith(f"The tool returned an error ({code}). ")
    assert SECRET not in json.dumps(flow.gate.events(active.run_id))
    await flow.gate.kit.worker.drive(active)


@pytest.mark.parametrize("operation", ["describe_tool", "get_connection", "route_specs"])
@pytest.mark.parametrize(
    "failure",
    [
        ApiError("platform.unavailable", status=503),
        ApiError("platform.internal", status=500),
        ApiError("request.rate_limited", status=429),
        httpx.ConnectError("no answer"),
    ],
    ids=["503", "500", "429", "transport"],
)
async def test_a_read_m05_cannot_make_hands_out_nothing_and_is_tried_again(
    flow: Flow, operation: str, failure: Exception
) -> None:
    active = await flow.start(
        chain(call("fetch", HTTP_GET, CONN_A), pins={"fetch": HTTP_GET}, bound=[CONN_A])
    )
    before, events = flow.frontier(active), flow.gate.events(active.run_id)
    flow.m05.failing[operation] = failure
    with pytest.raises(ApiError) as unavailable:
        await flow.work(active, "same")
    assert (unavailable.value.code, unavailable.value.status) == ("platform.unavailable", 503)
    assert flow.frontier(active) == before and flow.gate.events(active.run_id) == events
    flow.m05.failing.clear()
    step = await flow.work(active, "same")
    assert step is not None and step.tool == pin_of(HTTP_GET)
    assert [r.model_dump() for r in step.routes] == [ROUTE_A_FILES, ROUTE_A_HTTP]
    await flow.gate.settle(active)


@pytest.mark.parametrize(
    ("operation", "answer"),
    [
        ("route_specs", [spec(CONN_B, "http")]),
        ("route_specs", [spec(CONN_A, "http"), spec(CONN_B, "http")]),
        ("get_connection", CONN_B),
    ],
)
async def test_an_answer_about_another_connection_hands_out_nothing(
    flow: Flow, operation: str, answer: Any
) -> None:
    """Both connections are this run's own: what is refused is another **node's**."""
    active = await flow.start(
        chain(
            call("left", HTTP_GET, CONN_A),
            call("right", HTTP_GET, CONN_B),
            pins={"left": HTTP_GET, "right": HTTP_GET},
            bound=[CONN_A, CONN_B],
        )
    )
    before = flow.frontier(active)
    flow.m05.answering[operation] = answer
    with pytest.raises(ApiError) as refused:
        await flow.work(active)
    assert refused.value.code == "platform.unavailable"
    assert flow.frontier(active) == before
    await flow.gate.settle(active)


async def test_an_answer_about_another_tool_version_is_not_the_pin(flow: Flow) -> None:
    active = await flow.start(chain(call("add", CRM), pins={"add": CRM}, bound=[]))
    flow.m05.answering["describe_tool"] = CRM.model_copy(
        update={"identity_digest": "sha256:" + "e" * 64}
    )
    assert await flow.work(active) is None
    (said,) = flow.failures(active)
    assert said["message"].startswith("The tool returned an error (tool.version_not_found). ")
    await flow.gate.kit.worker.drive(active)


#: ``email.send`` of a platform package on an upgraded install: M05's row belongs to the copy that
#: first registered it, and the migrated pin names the newer copy.
FIRST_COPY = packaged("email.send").model_copy(
    update={"package": "oaf/builtin", "package_version": "0.1.0", "identity_digest": DIGEST}
)
NEWER_COPY = FIRST_COPY.model_copy(
    update={"package_version": "0.2.0", "identity_digest": "sha256:" + "e" * 64}
)
ANOTHER_TOOL = [
    {"package": "acme/crm"},
    {"package": "oaf/assistant"},
    {"tool_id": "email.read"},
    {"schema_version": 2},
]


def migrated_chain() -> FrozenWorkflow:
    return chain(call("send", NEWER_COPY), pins={"send": NEWER_COPY}, bound=[])


async def test_a_migrated_workflows_step_and_its_approved_call_use_the_pinned_copy(
    flow: Flow,
) -> None:
    """oaf-orchestrator#45: the step was refused with ``tool.version_not_found``."""
    flow.m05.tools["email.send"] = FIRST_COPY
    active = await flow.start(migrated_chain())
    step = await flow.given(active)
    assert step.tool == pin_of(NEWER_COPY)
    asked = await flow.begin(active, step, pin_of(NEWER_COPY))
    assert asked.action == "await_approval" and asked.pending_action_id is not None
    resumed = await flow.gate.answered(active, asked.pending_action_id, APPROVE)
    again = await flow.given(resumed)
    assert (await flow.begin(resumed, again, pin_of(NEWER_COPY))).action == "proceed"
    await flow.gate.settle(resumed)


@pytest.mark.parametrize("other", ANOTHER_TOOL)
async def test_a_migrated_workflows_step_is_refused_for_another_tool(
    flow: Flow, other: dict[str, Any]
) -> None:
    flow.m05.answering["describe_tool"] = FIRST_COPY.model_copy(update=other)
    active = await flow.start(migrated_chain())
    assert await flow.work(active) is None
    (said,) = flow.failures(active)
    assert said["message"].startswith("The tool returned an error (tool.version_not_found). ")
    await flow.gate.kit.worker.drive(active)


@pytest.mark.parametrize("other", ANOTHER_TOOL)
async def test_an_approved_call_is_rejected_when_m05_now_describes_another_tool(
    flow: Flow, other: dict[str, Any]
) -> None:
    flow.m05.tools["email.send"] = FIRST_COPY
    active = await flow.start(migrated_chain())
    asked = await flow.begin(active, await flow.given(active), pin_of(NEWER_COPY))
    assert asked.pending_action_id is not None
    resumed = await flow.gate.answered(active, asked.pending_action_id, APPROVE)
    again = await flow.given(resumed)
    flow.m05.answering["describe_tool"] = FIRST_COPY.model_copy(update=other)
    assert (await flow.begin(resumed, again, pin_of(NEWER_COPY))).action == "rejected"
    await flow.gate.settle(resumed)


@pytest.mark.parametrize("named", [CONN_B, CONN_FOREIGN, 7, ""])
async def test_a_connection_the_version_does_not_bind_is_refused_without_asking(
    flow: Flow, named: Any
) -> None:
    active = await flow.start(
        chain(call("fetch", HTTP_GET, named), pins={"fetch": HTTP_GET}, bound=[CONN_A])
    )
    before = len(flow.m05_calls())
    assert await flow.work(active) is None
    assert flow.m05_calls()[before:] == []
    (said,) = flow.failures(active)
    assert said["message"].startswith("The tool returned an error (auth.forbidden). ")
    await flow.gate.kit.worker.drive(active)


async def test_a_repeat_is_the_same_assignment_and_asks_nobody(flow: Flow) -> None:
    """Same key, then another key of the same claim: the very assignment, even though M05 would
    refuse now. A new claim is a new hand-out and asks again."""
    active = await flow.start(
        chain(call("fetch", HTTP_GET, CONN_A), pins={"fetch": HTTP_GET}, bound=[CONN_A])
    )
    first = await flow.work(active, "k-first")
    assert first is not None and first.routes
    asked = len(flow.m05_calls())
    flow.m05.failing["get_connection"] = ApiError("auth.forbidden", status=403)
    assert await flow.work(active, "k-first") == first
    assert await flow.work(active, "k-second") == first
    assert len(flow.m05_calls()) == asked

    flow.gate.su.execute(
        "UPDATE m09_orchestrator.runs SET max_attempts = 3 WHERE id = %s", (as_uuid(active.run_id),)
    )
    claimed = await flow.lose_claim(active)
    assert await flow.work(claimed) is None
    (said,) = flow.failures(claimed)
    assert "auth.forbidden" in said["message"]
    await flow.gate.kit.worker.drive(claimed)


async def test_another_runs_credential_is_given_no_step(flow: Flow, rows: Rows) -> None:
    active = await flow.start(
        chain(call("fetch", HTTP_GET, CONN_A), pins={"fetch": HTTP_GET}, bound=[CONN_A])
    )
    other = rows.run_credential_for("run_" + "7" * 32, flow.gate.caller.tenant_id)
    foreign = rows.run_credential_for(active.run_id, rows.credential("session").tenant_id)
    for who in (other, foreign):
        with pytest.raises(ApiError) as refused:
            await flow.gate.kit.service.get_step_work(
                who.context(), active.run_id, active.claim.fencing, "k"
            )
        assert refused.value.code in ("auth.forbidden", "run.not_found")
    assert (await flow.given(active)).node_id == "fetch"
    await flow.gate.settle(active)


async def test_no_secret_reaches_an_assignment_an_event_a_log_or_the_stored_run(
    flow: Flow, caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    caplog.set_level("DEBUG")
    active = await flow.start(
        chain(
            call("fetch", HTTP_GET, CONN_A),
            call("add", CRM, approval_off=True),
            call("gone", HTTP_GET, CONN_B, on_error="continue"),
            call("last", HTTP_GET, CONN_A),
            pins={"fetch": HTTP_GET, "add": CRM, "gone": HTTP_GET, "last": HTTP_GET},
            bound=[CONN_A, CONN_B],
        )
    )
    assert SECRET in (await flow.m05.route_specs(active.ctx, [CONN_A]))[0].model_dump_json()
    wire = []
    step = await flow.given(active)
    wire.append(step.model_dump_json())
    await flow.report(active, step)
    step = await flow.given(active)
    wire.append(step.model_dump_json())
    begun = await flow.begin(active, step, pin_of(CRM))
    await flow.gate.complete(active, begun.key, result={"ok": True})
    wire.append(begun.model_dump_json())
    await flow.report(active, step)
    del flow.m05.connections[CONN_B]
    step = await flow.given(active)
    assert step.node_id == "last"
    wire.append(step.model_dump_json())
    wire.append(json.dumps(flow.gate.events(active.run_id)))
    for table in ("runs", "steps", "operation_ledger", "run_events"):
        column = "id" if table == "runs" else "run_id"
        found = flow.gate.su.execute(
            f"SELECT to_jsonb(t)::text FROM m09_orchestrator.{table} t WHERE {column} = %s",
            (as_uuid(active.run_id),),
        ).fetchall()
        wire.extend(r[0] for r in found)
    wire.extend([caplog.text, *capsys.readouterr()])
    everything = "\n".join(wire)
    assert f"{CONN_A}.http" in everything  # the control: the route's name is there to be found
    for planted in (SECRET, "upstream.example", "X-Api-Key", "sec_planted"):
        assert planted not in everything
    await flow.gate.settle(active)


# ------------------------------------------------------------------ the gate


async def test_gate_decides_a_workflow_call_by_its_own_node(flow: Flow) -> None:
    """One tool, two nodes: the one with approval off proceeds, the other waits for a person."""
    active = await flow.start(
        chain(
            call("off", LOCAL, approval_off=True),
            call("on", LOCAL),
            pins={"off": LOCAL, "on": LOCAL},
            bound=[],
        )
    )
    step = await flow.given(active)
    assert (await flow.begin(active, step, pin_of(LOCAL))).action == "proceed"
    await flow.report(active, step)
    step = await flow.given(active)
    waits = await flow.begin(active, step, pin_of(LOCAL))
    assert waits.action == "await_approval" and waits.pending_action_id is not None
    kind, status, used, by_kind, _ = flow.gate.action(waits.pending_action_id)
    assert (kind, status, used, by_kind) == ("tool_approval", "open", None, "run")
    await flow.gate.kit.worker.drive(active)


async def test_gate_order_of_the_nodes_does_not_matter(flow: Flow) -> None:
    """The asking node first: the second node's settings must not be the first one's either."""
    active = await flow.start(
        chain(
            call("safe", LOCAL, approval_off=True, safe_after_untrusted=True),
            call("unsafe", LOCAL, approval_off=True),
            pins={"safe": LOCAL, "unsafe": LOCAL},
            bound=[],
        ),
        untrusted=True,
    )
    step = await flow.given(active)
    assert (await flow.begin(active, step, pin_of(LOCAL))).action == "proceed"
    await flow.report(active, step)
    step = await flow.given(active)
    assert (await flow.begin(active, step, pin_of(LOCAL))).action == "await_approval"
    await flow.gate.kit.worker.drive(active)


@pytest.mark.parametrize(
    ("settings", "untrusted", "action"),
    [
        ({}, False, "await_approval"),
        ({"approval_off": False}, False, "await_approval"),
        ({"approval_off": True}, False, "proceed"),
        ({"approval_off": True}, True, "await_approval"),
        ({"approval_off": True, "safe_after_untrusted": False}, True, "await_approval"),
        ({"approval_off": True, "safe_after_untrusted": True}, True, "proceed"),
        ({"safe_after_untrusted": True}, True, "await_approval"),
        # Only ``true`` is true: a malformed setting grants nothing.
        ({"approval_off": "true"}, False, "await_approval"),
        ({"approval_off": 1}, False, "await_approval"),
        ({"approval_off": True, "safe_after_untrusted": "yes"}, True, "await_approval"),
    ],
)
async def test_the_gate_asks_a_person_whenever_the_node_requires_it(
    flow: Flow, settings: dict[str, Any], untrusted: bool, action: str
) -> None:
    active = await flow.start(
        chain(call("write", LOCAL, **settings), pins={"write": LOCAL}, bound=[]),
        untrusted=untrusted,
    )
    step = await flow.given(active)
    assert (await flow.begin(active, step, pin_of(LOCAL))).action == action
    if action == "proceed":
        await flow.gate.settle(active)
    else:
        await flow.gate.kit.worker.drive(active)


@pytest.mark.parametrize(
    ("settings", "untrusted", "action"),
    [
        ({}, False, "await_approval"),
        ({}, True, "await_approval"),
        ({"approval_off": True}, False, "proceed"),
        ({"approval_off": True}, True, "await_approval"),
        ({"safe_after_untrusted": True}, True, "await_approval"),
        ({"approval_off": "true", "safe_after_untrusted": True}, True, "await_approval"),
        ({"approval_off": True, "safe_after_untrusted": True}, True, "proceed"),
    ],
)
async def test_a_webhook_step_asks_as_a_tool_step_does(
    flow: Flow, settings: dict[str, Any], untrusted: bool, action: str
) -> None:
    """oaf-api#17: a run a trigger started is ``untrusted``, so its webhook step waits for a
    person unless both settings are on."""
    active = await flow.start(
        chain(hook(CONN_A, **settings), pins={"hook": HTTP_REQUEST}, bound=[CONN_A]),
        untrusted=untrusted,
    )
    step = await flow.given(active)
    decided = await flow.begin(active, step, pin_of(HTTP_REQUEST))
    assert decided.action == action
    if action == "proceed":
        await flow.gate.settle(active)
        return
    assert decided.pending_action_id is not None
    kind, status, used, by_kind, _ = flow.gate.action(decided.pending_action_id)
    assert (kind, status, used, by_kind) == ("tool_approval", "open", None, "run")
    await flow.gate.kit.worker.drive(active)


async def test_a_tool_m05_cannot_describe_always_asks(flow: Flow) -> None:
    active = await flow.start(
        chain(
            call("write", LOCAL, approval_off=True, safe_after_untrusted=True),
            pins={"write": LOCAL},
            bound=[],
        )
    )
    step = await flow.given(active)
    flow.m05.failing["describe_tool"] = ApiError("platform.unavailable", status=503)
    assert (await flow.begin(active, step, pin_of(LOCAL))).action == "await_approval"
    await flow.gate.kit.worker.drive(active)


async def test_a_message_node_always_asks(flow: Flow) -> None:
    message = node(
        "mail", "output.message", tool={}, connection_id=CONN_MAIL, to="a", subject="s", body="b"
    )
    active = await flow.start(chain(message, pins={"mail": MAIL}, bound=[CONN_MAIL]))
    step = await flow.given(active)
    assert (await flow.begin(active, step, pin_of(MAIL))).action == "await_approval"
    await flow.gate.kit.worker.drive(active)


async def test_outside_text_read_by_a_step_makes_the_next_write_ask(flow: Flow) -> None:
    """The read never passes the ledger: its ``run.tool_call.completed`` raises the flag, because
    one of the run's nodes reaches outside, whatever the box says of this call."""
    active = await flow.start(
        chain(
            call("fetch", HTTP_GET, CONN_A),
            call("write", LOCAL, approval_off=True),
            pins={"fetch": HTTP_GET, "write": LOCAL},
            bound=[CONN_A],
        )
    )
    step = await flow.given(active)
    assert not flow.gate.untrusted(active.run_id)
    await flow.gate.append(
        active,
        RunEventIn(
            type="run.tool_call.completed",
            payload={"step_id": step.step_id, "tool_id": "local.read", "untrusted": False},
        ),
    )
    assert flow.gate.untrusted(active.run_id)
    await flow.report(active, step)
    step = await flow.given(active)
    assert (await flow.begin(active, step, pin_of(LOCAL))).action == "await_approval"
    await flow.gate.kit.worker.drive(active)


@pytest.mark.parametrize(
    ("tool", "connection", "marked"), [(HTTP_REQUEST, CONN_A, True), (LOCAL, None, False)]
)
async def test_a_write_through_a_connection_marks_the_run(
    flow: Flow, tool: ToolDescriptor, connection: str | None, marked: bool
) -> None:
    """The control is the same shape with nothing outside reached."""
    active = await flow.start(
        chain(
            call("post", tool, connection, approval_off=True),
            pins={"post": tool},
            bound=[c for c in (connection,) if c],
        )
    )
    step = await flow.given(active)
    begun = await flow.begin(active, step, pin_of(tool))
    assert begun.action == "proceed"
    await flow.gate.complete(active, begun.key, result={"id": 1})
    assert flow.gate.untrusted(active.run_id) is marked
    await flow.gate.settle(active)


@pytest.mark.parametrize(("connection", "outside"), [(CONN_A, True), (None, False)])
async def test_a_node_that_names_a_connection_reaches_outside_whatever_its_tool_says(
    flow: Flow, connection: str | None, outside: bool
) -> None:
    """``LOCAL`` declares nothing outside. A completion names a pin and not a node, so one node
    with a connection makes the pin outside for both; with none, neither is."""
    active = await flow.start(
        chain(
            call("plain", LOCAL),
            call("routed", LOCAL, connection),
            pins={"plain": LOCAL, "routed": LOCAL},
            bound=[c for c in (connection,) if c],
        )
    )
    pinned = await flow.gate.ledger._resolver.run_tools(active.ctx, active.run_id)
    assert pinned is not None
    assert {k: v.tool.outside for k, v in pinned.by_node.items()} == {
        "plain": False,
        "routed": outside,
    }
    assert (pinned.outside(pin_of(LOCAL)), pinned.any_outside) == (outside, outside)
    assert pinned.outside(workflow_file_pin("output.artifact")) is False
    assert pinned.outside(pin_of(CRM)) is True and pinned.outside(None) is True
    await flow.gate.settle(active)


async def test_gate_refuses_a_workflow_call_with_another_nodes_pin(flow: Flow) -> None:
    active = await flow.start(
        chain(
            call("live", LOCAL, approval_off=True),
            call("later", CRM, approval_off=True),
            node("file", "output.artifact", name="a", content="{{item.n}}"),
            node("hook", "output.webhook", url="https://x.example"),
            call("unpinned", HTTP_GET),
            pins={"live": LOCAL, "later": CRM},
            bound=[],
        )
    )
    await flow.refused(active, "stp_" + "0" * 32, pin_of(LOCAL))  # nothing handed out yet
    live = await flow.given(active)
    await flow.refused(active, live, pin_of(CRM))  # another node's pin, on the live step
    await flow.refused(active, "stp_" + "0" * 32, pin_of(LOCAL))  # a step never assigned
    # The same tool at another version or from a package is not this node's pin.
    await flow.refused(active, live, pin_of(LOCAL).model_copy(update={"schema_version": 2}))
    await flow.refused(
        active, live, pin_of(LOCAL).model_copy(update={"package": "x/y", "package_version": "1"})
    )
    assert flow.gate.ledger_rows(active.run_id) == 0
    begun = await flow.begin(active, live, pin_of(LOCAL))
    assert begun.action == "proceed"  # the control: the node's own pin on its own step
    await flow.gate.complete(active, begun.key, result={"receipt": "planted"})
    await flow.report(active, live)

    # Reported: the recorded call is still answered, and a new one under the ended step is not.
    replay = await flow.begin(active, live, pin_of(LOCAL))
    assert replay.action == "return_result" and replay.entry is not None
    assert replay.entry.result == {"receipt": "planted"}
    later = await flow.given(active)
    with pytest.raises(ApiError) as ended:
        await flow.gate.ledger.begin_operation(
            active.ctx,
            flow.gate.intent(active, pin_of(LOCAL), step=live.step_id).model_copy(
                update={"item_index": 1}
            ),
        )
    assert ended.value.details == {"field": "tool"}
    await flow.refused(active, later, pin_of(LOCAL))  # the previous node's pin
    await flow.report(active, later)
    for node_id in ("file", "hook", "unpinned"):
        step = await flow.given(active)
        assert step.node_id == node_id
        await flow.refused(active, step, pin_of(LOCAL))
        await flow.refused(active, step, pin_of(CRM))
        if node_id != "unpinned":
            await flow.report(active, step)
    assert flow.gate.ledger_rows(active.run_id) == 1
    await flow.gate.settle(active)


async def test_gate_refuses_another_runs_step(flow: Flow) -> None:
    frozen = chain(call("write", LOCAL, approval_off=True), pins={"write": LOCAL}, bound=[])
    one = await flow.start(frozen)
    two = await flow.start(frozen)
    step_one, step_two = await flow.given(one), await flow.given(two)
    await flow.refused(one, step_two, pin_of(LOCAL))
    await flow.refused(two, step_one, pin_of(LOCAL))
    assert (await flow.begin(one, step_one, pin_of(LOCAL))).action == "proceed"
    await flow.gate.settle(one)
    await flow.gate.settle(two)


async def test_gate_refuses_a_step_this_claim_was_not_given(flow: Flow) -> None:
    """A fresh claim whose box has not asked for work yet: the frontier still holds the lost
    claim's step, which is not this claim's until it is handed out again."""
    active = await flow.start(
        chain(call("write", LOCAL, approval_off=True), pins={"write": LOCAL}, bound=[])
    )
    flow.gate.su.execute(
        "UPDATE m09_orchestrator.runs SET max_attempts = 3 WHERE id = %s", (as_uuid(active.run_id),)
    )
    step = await flow.given(active)
    claimed = await flow.lose_claim(active)
    await flow.refused(claimed, step, pin_of(LOCAL))
    again = await flow.given(claimed)
    assert (again.step_id, again.attempt) == (step.step_id, 2)
    assert (await flow.begin(claimed, again, pin_of(LOCAL))).action == "proceed"
    await flow.gate.settle(claimed)


async def test_gate_refuses_when_the_graph_cannot_be_read(flow: Flow, app_engine) -> None:
    active = await flow.start(
        chain(call("write", LOCAL, approval_off=True), pins={"write": LOCAL}, bound=[])
    )
    step = await flow.given(active)
    blind = OperationLedgerService(
        engine=app_engine, descriptors=RESUMABLE, tools=flow.gate.kit.tools
    )
    with pytest.raises(ApiError) as no_port:
        await blind.begin_operation(
            active.ctx, flow.gate.intent(active, pin_of(LOCAL), step=step.step_id)
        )
    assert no_port.value.code == "platform.unavailable"
    flow.gate.kit.workflows.versions.clear()
    with pytest.raises(ApiError) as unread:
        await flow.begin(active, step, pin_of(LOCAL))
    assert unread.value.code == "workflow.version_not_found"
    assert flow.gate.ledger_rows(active.run_id) == 0
    await flow.gate.settle(active)


async def test_a_workflow_run_can_wait_and_an_agent_run_still_needs_an_engine_that_resumes(
    flow: Flow, app_engine
) -> None:
    """A workflow run has no engine: its frontier resumes it, so an approval can be asked. The
    control is an agent run under the same ledger, whose engine cannot resume here, or
    which names none."""
    gate = flow.gate
    none_resume = OperationLedgerService(
        engine=app_engine,
        agents=gate.kit.agents,
        tools=gate.kit.tools,
        identity=gate.kit.identity,
        workflows=gate.kit.workflows,
    )
    active = await flow.start(chain(call("write", LOCAL), pins={"write": LOCAL}, bound=[]))
    step = await flow.given(active)
    asked = await none_resume.begin_operation(
        active.ctx, gate.intent(active, pin_of(LOCAL), step=step.step_id)
    )
    assert asked.action == "await_approval"
    await gate.kit.worker.drive(active)
    _, run = await gate.start(agent(PinnedAgentTool(pin=pin_of(LOCAL))), "agent-671")
    for engine in ("named", "none"):
        if engine == "none":
            gate.su.execute(
                "UPDATE m09_orchestrator.runs SET engine_id = NULL, engine_version = NULL "
                "WHERE id = %s",
                (as_uuid(run.run_id),),
            )
        with pytest.raises(ApiError) as refused:
            await none_resume.begin_operation(run.ctx, gate.intent(run, pin_of(LOCAL)))
        assert refused.value.details == {"reason": "engine_cannot_resume"}, engine
    await gate.settle(run)


# ------------------------------------------------------------------ an approval, and what it allows


def approved_chain(connection: str | None = CONN_A) -> FrozenWorkflow:
    return chain(
        call("post", HTTP_REQUEST, connection),
        call("other", HTTP_GET, CONN_B),
        pins={"post": HTTP_REQUEST, "other": HTTP_GET},
        bound=[CONN_A, CONN_B],
    )


async def ask_and_approve(flow: Flow, connection: str | None = CONN_A) -> tuple[ActiveRun, str]:
    active = await flow.start(approved_chain(connection))
    step = await flow.given(active)
    asked = await flow.begin(active, step, pin_of(HTTP_REQUEST))
    assert asked.action == "await_approval" and asked.pending_action_id is not None
    resumed = await flow.gate.answered(active, asked.pending_action_id, APPROVE)
    again = await flow.given(resumed)
    assert (again.step_id, again.attempt) == (step.step_id, 2)
    return resumed, again.step_id


async def test_an_approved_call_is_asked_about_its_own_nodes_connection_only(
    flow: Flow,
) -> None:
    resumed, step_id = await ask_and_approve(flow)
    flow.gate.kit.identity.targets.clear()
    assert (await flow.begin(resumed, step_id, pin_of(HTTP_REQUEST))).action == "proceed"
    uses = [t for t in flow.gate.kit.identity.targets if t[0] == "connection.use"]
    assert uses == [("connection.use", "connection", "conn_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")]
    await flow.gate.settle(resumed)


async def test_an_approved_call_is_refused_for_a_step_not_handed_out_again(
    flow: Flow,
) -> None:
    active = await flow.start(approved_chain())
    step = await flow.given(active)
    asked = await flow.begin(active, step, pin_of(HTTP_REQUEST))
    assert asked.pending_action_id is not None
    resumed = await flow.gate.answered(active, asked.pending_action_id, APPROVE)
    await flow.refused(resumed, step, pin_of(HTTP_REQUEST))
    kind, status, used, *_ = flow.gate.action(asked.pending_action_id)
    assert (kind, status, used) == ("tool_approval", "approved", None)  # not spent
    await flow.gate.settle(resumed)


@pytest.mark.parametrize("why", ["use_revoked", "gone", "no_longer_fits", "m05_down"])
async def test_an_approved_call_is_rejected_when_its_connection_is_no_longer_usable(
    flow: Flow,
    why: str,  # noqa: F811
) -> None:
    """Every one of these leaves ``CONN_B``, which another node uses, perfectly usable."""
    resumed, step_id = await ask_and_approve(flow)
    if why == "use_revoked":
        flow.gate.kit.identity.refuse_targets.add(CONN_A)
    elif why == "gone":
        del flow.m05.connections[CONN_A]
    elif why == "no_longer_fits":
        flow.m05.connections[CONN_A] = (flow.m05.tenant, "imap_smtp")
    else:
        flow.m05.failing["get_connection"] = ApiError("platform.unavailable", status=503)
    assert (await flow.begin(resumed, step_id, pin_of(HTTP_REQUEST))).action == "rejected"
    await flow.gate.settle(resumed)


async def test_an_approved_call_of_a_node_with_no_connection_asks_about_none(
    flow: Flow,
) -> None:
    resumed, step_id = await ask_and_approve(flow, connection=None)
    flow.gate.kit.identity.targets.clear()
    assert (await flow.begin(resumed, step_id, pin_of(HTTP_REQUEST))).action == "proceed"
    assert [t for t in flow.gate.kit.identity.targets if t[0] == "connection.use"] == []
    await flow.gate.settle(resumed)
