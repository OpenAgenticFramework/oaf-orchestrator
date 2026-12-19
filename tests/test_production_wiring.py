# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The production path: the clients built from settings, and the processes that start from them.

Two halves. The first drives each adapter in ``oaf_orchestrator.clients`` through the kernel's real
internal-call client over an in-memory transport, so what is asserted is what goes on the wire:
the operation's path, the forwarded credential (the hash and tenant of the ``ctx`` passed, never
a bearer value), the idempotency key the caller bound, and the body. The second starts the two
listeners and the worker from settings alone, with no injected client, which is how the compose
stack starts them.
"""

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from oaf_kernel.contracts.m01_identity import IdentityInternalV1, RunScope, TargetRef
from oaf_kernel.contracts.m04_providers import ProvidersInternalV1
from oaf_kernel.contracts.m05_tools import (
    GITHUB_TOKEN,
    MAX_DESCRIBE_TOOLS,
    ConnectionInfo,
    DescribedTool,
    DescribedTools,
    ToolDescriptor,
    ToolRef,
    ToolsInternalV1,
    route_specs_for,
)
from oaf_kernel.contracts.m06_agents import AgentsInternalV1, AgentVersionRef, PinnedAgentTool
from oaf_kernel.contracts.m08_workflows import WorkflowsInternalV1
from oaf_kernel.contracts.m09_orchestrator import ToolPin
from oaf_kernel.contracts.m10_runner import RunnerInternalV1
from oaf_kernel.contracts.m13_observability import ObservabilityInternalV1
from oaf_kernel.errors import ApiError, error_body
from oaf_kernel.ids import new_id
from oaf_kernel.internal import idempotency_key, internal_client
from pydantic import SecretStr

from oaf_orchestrator.app import create_app, create_internal_app
from oaf_orchestrator.clients import (
    AgentsClient,
    IdentityClient,
    NotificationsClient,
    ProvidersClient,
    RunnerClient,
    ToolsClient,
    WorkflowsClient,
    build_clients,
    notify_key,
)
from oaf_orchestrator.diagnostic.definition import with_diagnostic
from oaf_orchestrator.engine.boxspec import build_box_spec
from oaf_orchestrator.engine.worker import RunWorker, _refusal_details
from oaf_orchestrator.host_access import HostAccessService
from oaf_orchestrator.ledger.gate import OneApprovalGate, ToolResolver
from oaf_orchestrator.settings import SettingError, Settings
from oaf_orchestrator.worker_main import build_worker, load_descriptors
from tests.fakes import IMAGE_DIGEST, PROVIDER_ID, descriptor, frozen_agent, provider_route
from tests.support import run_context_for, sha256

SERVICE_TOKEN = "orchestrator-service-token-probe"


class _Wire:
    """An in-memory internal listener: records each request and answers with ``reply``."""

    def __init__(self, reply: dict[str, Any]) -> None:
        self.reply = reply
        self.requests: list[httpx.Request] = []

    def transport(self) -> httpx.MockTransport:
        def respond(request: httpx.Request) -> httpx.Response:
            self.requests.append(request)
            return httpx.Response(200, json=self.reply)

        return httpx.MockTransport(respond)

    def client(self, protocol: type) -> Any:
        return internal_client(
            protocol, "http://callee", SecretStr(SERVICE_TOKEN), transport=self.transport()
        )

    @property
    def last(self) -> httpx.Request:
        assert self.requests, "nothing was sent"
        return self.requests[-1]

    def body(self) -> dict[str, Any]:
        loaded: dict[str, Any] = json.loads(self.last.content)
        return loaded


def _forwarded(request: httpx.Request, hash_: str, tenant: str) -> None:
    assert request.headers["Authorization"] == f"Service {SERVICE_TOKEN}"
    assert request.headers["OAF-On-Behalf-Of"] == f"{hash_};{tenant}"
    assert request.headers["OAF-Source"] == "system"


# --- M01 ------------------------------------------------------------------------------------


async def test_authorize_forwards_the_callers_credential() -> None:
    wire = _Wire({})
    run_id = new_id("run")
    ctx = run_context_for(run_id, credential_hash=sha256("cred"))
    await IdentityClient(wire.client(IdentityInternalV1)).authorize(ctx, "agent.run")
    assert wire.last.url.path == "/internal/m01/v1/authorize"
    _forwarded(wire.last, sha256("cred"), ctx.tenant_id)
    assert wire.body() == {"action": "agent.run", "target": None, "operation_id": None}


async def test_record_run_scope_is_sent_under_the_bound_key() -> None:
    wire = _Wire({})
    run_id = new_id("run")
    ctx = run_context_for(run_id)
    scope = RunScope(
        version_ref="agent:agt_1:1",
        started_by="usr_1",
        bound_connection_ids=frozenset(),
        providers=frozenset({PROVIDER_ID}),
        child_refs=frozenset(),
    )
    with idempotency_key(f"{run_id}:record_run_scope"):
        await IdentityClient(wire.client(IdentityInternalV1)).record_run_scope(ctx, run_id, scope)
    assert wire.last.url.path == "/internal/m01/v1/record_run_scope"
    assert wire.last.headers["Idempotency-Key"] == f"{run_id}:record_run_scope"
    assert wire.body()["run_id"] == run_id
    assert wire.body()["scope"]["providers"] == [PROVIDER_ID]
    assert wire.body()["trigger_id"] is None


async def test_a_triggered_starts_scope_names_its_trigger_on_the_wire() -> None:
    """M01 requires ``trigger_id`` under a firing's credential and checks it against the binding
    (oaf-kernel#156), so the client must carry it into the request body."""
    wire = _Wire({})
    run_id = new_id("run")
    ctx = run_context_for(run_id)
    scope = RunScope(
        version_ref="diagnostic:1",
        started_by="cred_1",
        bound_connection_ids=frozenset(),
        providers=frozenset(),
        child_refs=frozenset({"diagnostic:1"}),
    )
    with idempotency_key(f"{run_id}:record_run_scope"):
        await IdentityClient(wire.client(IdentityInternalV1)).record_run_scope(
            ctx, run_id, scope, trigger_id="trg_00000000000000000000000000000001"
        )
    assert wire.body()["trigger_id"] == "trg_00000000000000000000000000000001"


async def test_a_mutating_call_with_no_key_is_refused_before_it_is_sent() -> None:
    """The kernel client's rule, reached through the adapter: the run end must bind its keys."""
    wire = _Wire({})
    ctx = run_context_for(new_id("run"))
    with pytest.raises(TypeError):
        await IdentityClient(wire.client(IdentityInternalV1)).revoke_run_credential(ctx)
    assert wire.requests == []


async def test_the_two_revocations() -> None:
    wire = _Wire({})
    run_id = new_id("run")
    ctx = run_context_for(run_id, credential_hash=sha256("run-cred"))
    identity = IdentityClient(wire.client(IdentityInternalV1))
    with idempotency_key("k1"):
        await identity.revoke_broker_tokens(ctx, run_id)
    assert wire.last.url.path == "/internal/m01/v1/revoke_broker_tokens"
    assert wire.body() == {"run_id": run_id}
    _forwarded(wire.last, sha256("run-cred"), ctx.tenant_id)
    with idempotency_key("k2"):
        await identity.revoke_run_credential(ctx)
    assert wire.last.url.path == "/internal/m01/v1/revoke_run_credential"
    assert wire.body() == {}
    _forwarded(wire.last, sha256("run-cred"), ctx.tenant_id)


# --- M06 and M04 ----------------------------------------------------------------------------


async def test_get_frozen_returns_the_frozen_definition() -> None:
    agent = frozen_agent()
    wire = _Wire({"frozen": agent.model_dump(mode="json")})
    ctx = run_context_for(new_id("run"))
    ref = AgentVersionRef(agent_id="agt_00000000000000000000000000000001", version=3)
    got = await AgentsClient(wire.client(AgentsInternalV1)).get_frozen(ctx, ref)
    assert got == agent
    assert wire.last.url.path == "/internal/m06/v1/get_frozen"
    assert wire.body() == {"ref": ref.model_dump(mode="json")}


async def test_get_test_snapshot_reads_the_snapshot_under_the_run_credential() -> None:
    """oaf-orchestrator#6 item 1: a test run's snapshot is read from M06's listener, under the
    claim's run credential, with no other definition substituted; M06's refusal reaches the
    worker as its own code."""
    agent = frozen_agent()
    wire = _Wire({"frozen": agent.model_dump(mode="json")})
    ctx = run_context_for(new_id("run"), credential_hash=sha256("run-cred"))
    got = await AgentsClient(wire.client(AgentsInternalV1)).get_test_snapshot(ctx, "snp_planted")
    assert got == agent
    assert wire.last.url.path == "/internal/m06/v1/get_test_snapshot"
    assert wire.body() == {"snapshot_id": "snp_planted"}
    _forwarded(wire.last, sha256("run-cred"), ctx.tenant_id)


async def test_get_run_spend_reads_m04s_record_for_that_run() -> None:
    wire = _Wire({"run_id": "run_x", "calls": 3, "total_cost": "1.50", "unpriced_calls": 1})
    run_id = new_id("run")
    ctx = run_context_for(run_id)
    got = await ProvidersClient(wire.client(ProvidersInternalV1)).get_run_spend(ctx, run_id)
    assert (got.calls, str(got.total_cost), got.unpriced_calls) == (3, "1.50", 1)
    assert wire.last.url.path == "/internal/m04/v1/get_run_spend"
    assert wire.body() == {"run_id": run_id}


async def test_approval_view_carries_the_served_operation_and_the_confirmed_target() -> None:
    """oaf-kernel#236: M1 admits the confirmation read for the assistant's run only as the served
    operation's named read on the confirmed target, and both are gone by the time the read
    reaches oaf-api unless the request carries them."""
    agent_id = "agt_" + "e" * 32
    wire = _Wire({"view": {"content_hash": "sha256:a", "diff": "- old\n+ new"}})
    ctx = run_context_for(new_id("run"), credential_hash=sha256("run-cred"))
    view = await AgentsClient(wire.client(AgentsInternalV1)).approval_view(
        ctx,
        agent_id,
        4,
        operation_id="createPendingAction",
        confirmed_target=TargetRef(kind="agent", id=agent_id),
    )
    assert (view.content_hash, view.diff) == ("sha256:a", "- old\n+ new")
    assert wire.last.url.path == "/internal/m06/v1/approval_view"
    _forwarded(wire.last, sha256("run-cred"), ctx.tenant_id)
    assert wire.body() == {
        "agent_id": agent_id,
        "revision": 4,
        "operation_id": "createPendingAction",
        "confirmed_target": {"kind": "agent", "id": agent_id},
    }

    workflow_id = "wf_" + "f" * 32
    entry = {"target": "node", "id": "n1", "change": "added", "before": None, "after": {"a": 1}}
    wire = _Wire({"view": {"content_hash": "sha256:w", "diff": [entry]}})
    graph = await WorkflowsClient(wire.client(WorkflowsInternalV1)).approval_view(
        ctx,
        workflow_id,
        7,
        operation_id="createPendingAction",
        confirmed_target=TargetRef(kind="workflow", id=workflow_id),
    )
    assert graph.content_hash == "sha256:w" and len(graph.diff) == 1
    assert wire.last.url.path == "/internal/m08/v1/approval_view"
    _forwarded(wire.last, sha256("run-cred"), ctx.tenant_id)
    assert wire.body() == {
        "workflow_id": workflow_id,
        "revision": 7,
        "operation_id": "createPendingAction",
        "confirmed_target": {"kind": "workflow", "id": workflow_id},
    }  # and no trigger-card field: an M08 on an earlier kernel forbids them
    await WorkflowsClient(wire.client(WorkflowsInternalV1)).approval_view(
        ctx,
        workflow_id,
        7,
        operation_id="createPendingAction",
        confirmed_target=TargetRef(kind="workflow", id=workflow_id),
        confirmed_operation_id="stopWorkflowTriggers",
        request_digest="d",
    )
    assert wire.body()["confirmed_operation_id"] == "stopWorkflowTriggers"
    assert wire.body()["request_digest"] == "d"


async def test_get_provider_route_returns_m04s_route() -> None:
    route = provider_route(protocol="anthropic_messages")
    wire = _Wire(route.model_dump(mode="json"))
    ctx = run_context_for(new_id("run"))
    got = await ProvidersClient(wire.client(ProvidersInternalV1)).get_provider_route(
        ctx, PROVIDER_ID
    )
    assert got == route
    assert wire.last.url.path == "/internal/m04/v1/get_provider_route"
    assert wire.body() == {"provider_id": PROVIDER_ID}


# --- M05 ------------------------------------------------------------------------------------


def _connection(repository: str = "acme/widgets") -> dict[str, Any]:
    return {
        "connection_id": "conn_00000000000000000000000000000001",
        "name": "widgets",
        "kind": "github_token",
        "status": "ok",
        "repository": repository,
        "secret_hosts": ["api.github.com", "github.com"],
        "enters_box": False,
        "secret_id": "sec_00000000000000000000000000000001",
    }


async def test_get_connection_forwards_the_run_credential() -> None:
    wire = _Wire(_connection())
    ctx = run_context_for(new_id("run"), credential_hash=sha256("run-cred"))
    got = await ToolsClient(wire.client(ToolsInternalV1)).get_connection(
        ctx, "conn_00000000000000000000000000000001"
    )
    assert got.repository == "acme/widgets"
    assert wire.last.url.path == "/internal/m05/v1/get_connection"
    _forwarded(wire.last, sha256("run-cred"), ctx.tenant_id)
    assert wire.body() == {"connection_id": "conn_00000000000000000000000000000001"}


async def test_route_specs_returns_one_spec_per_template() -> None:
    specs = route_specs_for(ConnectionInfo.model_validate(_connection()), GITHUB_TOKEN)
    wire = _Wire({"routes": [spec.model_dump(mode="json") for spec in specs]})
    ctx = run_context_for(new_id("run"))
    got = await ToolsClient(wire.client(ToolsInternalV1)).route_specs(
        ctx, ["conn_00000000000000000000000000000001"]
    )
    assert sorted(spec.template for spec in got) == ["github_api", "github_git"]
    assert wire.last.url.path == "/internal/m05/v1/route_specs"
    assert wire.body() == {"connection_ids": ["conn_00000000000000000000000000000001"]}


async def test_route_specs_accepts_auth_on_a_connection_route() -> None:
    """oaf-runner#5: M05 names each connection route's ``auth`` (``oauth`` or ``api_key``). Before
    the kernel pin moved to bc8b8d7 the client refused that field as an extra input, so every run
    with a connection route failed to start. The body is JSON, as M05 sends it."""
    specs = route_specs_for(ConnectionInfo.model_validate(_connection()), GITHUB_TOKEN)
    wire_routes = []
    for spec, auth in zip(specs, ("oauth", "api_key"), strict=True):
        body = spec.model_dump(mode="json")
        body["auth"] = auth
        wire_routes.append(body)
    wire = _Wire({"routes": wire_routes})
    got = await ToolsClient(wire.client(ToolsInternalV1)).route_specs(
        run_context_for(new_id("run")), ["conn_00000000000000000000000000000001"]
    )
    assert [(spec.route, spec.auth) for spec in got] == [
        (specs[0].route, "oauth"),
        (specs[1].route, "api_key"),
    ]


async def test_describe_tool_reads_m05_under_the_run_credential() -> None:
    """oaf-engines#30: the approval gate's descriptor comes from M05's listener, under the run's
    own credential; before, this client always refused and every tool was unknown to the gate."""
    described = ToolDescriptor.model_validate(
        {
            "tool_id": "git.open_pull_request",
            "name": "git.open_pull_request",
            "schema_version": 1,
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "effect": "write_act",
            "source": "builtin",
        }
    )
    wire = _Wire(described.model_dump(mode="json"))
    ctx = run_context_for(new_id("run"), credential_hash=sha256("run-cred"))
    ref = ToolRef(tool_id="git.open_pull_request", schema_version=described.schema_version)
    got = await ToolsClient(wire.client(ToolsInternalV1)).describe_tool(ctx, ref)
    assert got == described
    assert wire.last.url.path == "/internal/m05/v1/describe_tool"
    _forwarded(wire.last, sha256("run-cred"), ctx.tenant_id)
    assert wire.body() == {"tool_id": "git.open_pull_request", "schema_version": 1}


@pytest.mark.parametrize("approval_off", [True, False])
async def test_the_gate_reads_approval_off_through_the_production_client(
    approval_off: bool,
) -> None:
    """oaf-engines#30, both ways: with M05 answering over the wire, a write/act tool whose
    approval is off proceeds and one whose approval is on waits for a person. Before, the
    production client refused, the tool was unknown, and both waited."""
    described = ToolDescriptor.model_validate(
        {
            "tool_id": "git.open_pull_request",
            "name": "git.open_pull_request",
            "schema_version": 1,
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "effect": "write_act",
            "source": "builtin",
        }
    )
    wire = _Wire(
        DescribedTools(results=[DescribedTool(descriptor=described)]).model_dump(mode="json")
    )
    resolver = ToolResolver(engine=None, tools=ToolsClient(wire.client(ToolsInternalV1)))  # type: ignore[arg-type]
    use = PinnedAgentTool(
        pin=ToolPin(
            package=None,
            package_version=None,
            tool_id="git.open_pull_request",
            schema_version=1,
            identity_digest=None,
        ),
        approval_off=approval_off,
    )
    (resolved,) = await resolver._resolve_all(run_context_for(new_id("run")), [use])
    assert wire.last.url.path == "/internal/m05/v1/describe_tools"
    assert resolved.known
    assert OneApprovalGate().approval_required(resolved, False) is not approval_off


def _described(tool_id: str) -> ToolDescriptor:
    return ToolDescriptor.model_validate(
        {
            "tool_id": tool_id,
            "name": tool_id,
            "schema_version": 1,
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "effect": "read",
            "source": "builtin",
        }
    )


async def test_describe_tools_sends_every_ref_in_order_under_the_run_credential() -> None:
    """One call for the run's pins, refs in the order given, under the run's own credential; a
    refused ref comes back as its own entry."""
    answer = DescribedTools(
        results=[
            DescribedTool(descriptor=_described("files.read")),
            DescribedTool(error="tool.not_found"),
        ]
    )
    wire = _Wire(answer.model_dump(mode="json"))
    ctx = run_context_for(new_id("run"), credential_hash=sha256("run-cred"))
    refs = [
        ToolRef(tool_id="files.read", schema_version=1),
        ToolRef(tool_id="no.such", schema_version=1),
    ]
    got = await ToolsClient(wire.client(ToolsInternalV1)).describe_tools(ctx, refs)
    assert got == answer.results
    assert len(wire.requests) == 1
    assert wire.last.url.path == "/internal/m05/v1/describe_tools"
    _forwarded(wire.last, sha256("run-cred"), ctx.tenant_id)
    assert wire.body() == {"refs": [r.model_dump(mode="json") for r in refs]}


async def test_describe_tools_asks_in_parts_past_the_declared_limit() -> None:
    refs = [
        ToolRef(tool_id=f"tool.n{i:03d}", schema_version=1) for i in range(MAX_DESCRIBE_TOOLS + 3)
    ]
    sent: list[list[str]] = []

    def respond(request: httpx.Request) -> httpx.Response:
        asked = [r["tool_id"] for r in json.loads(request.content)["refs"]]
        sent.append(asked)
        results = [DescribedTool(descriptor=_described(t)) for t in asked]
        return httpx.Response(200, json=DescribedTools(results=results).model_dump(mode="json"))

    client = internal_client(
        ToolsInternalV1,
        "http://callee",
        SecretStr(SERVICE_TOKEN),
        transport=httpx.MockTransport(respond),
    )
    got = await ToolsClient(client).describe_tools(run_context_for(new_id("run")), refs)
    assert [len(part) for part in sent] == [MAX_DESCRIBE_TOOLS, 3]
    assert [g.descriptor.tool_id for g in got if g.descriptor] == [r.tool_id for r in refs]


async def test_describe_tools_refuses_an_answer_that_is_not_one_per_ref() -> None:
    """Which entry is which ref's cannot be told, so the whole answer is refused and the gate
    reads every pin as unknown."""
    answer = DescribedTools(results=[DescribedTool(descriptor=_described("files.read"))])
    wire = _Wire(answer.model_dump(mode="json"))
    refs = [ToolRef(tool_id="files.read", schema_version=1)] * 2
    with pytest.raises(ApiError) as refused:
        await ToolsClient(wire.client(ToolsInternalV1)).describe_tools(
            run_context_for(new_id("run")), refs
        )
    assert refused.value.code == "platform.internal"


# --- M10 ------------------------------------------------------------------------------------


async def test_start_box_sends_the_spec_with_its_engine_spec_and_run_token() -> None:
    """``start_box`` returns a secret, so the run token goes to the runner in clear (the box needs
    it) while the engine spec carries no token at all."""
    run_id = new_id("run")
    spec = build_box_spec(
        run_id=run_id,
        fencing=2,
        frozen=frozen_agent(),
        descriptor=descriptor(),
        run_token=SecretStr("planted-run-token"),
        run_time_s=600,
        cpu=1.0,
        memory_mb=1024,
        disk_mb=2048,
        routes=[provider_route()],
        task_input={"message": "hi"},
        model_calls_used=0,
    )
    wire = _Wire(
        {
            "id": "box_1",
            "run_id": run_id,
            "fencing": 2,
            "backend": "docker",
            "runner_id": None,
            "status": "running",
            "created_at": datetime.now(UTC).isoformat(),
        }
    )
    ctx = run_context_for(run_id)
    with idempotency_key(f"{run_id}:2:start_box"):
        box = await RunnerClient(wire.client(RunnerInternalV1)).start_box(ctx, spec)
    assert box.id == "box_1"
    assert wire.last.url.path == "/internal/m10/v1/start_box"
    body = wire.body()
    assert body["run_token"] == "planted-run-token"
    assert body["image"] == IMAGE_DIGEST
    assert body["engine_spec"]["task_input"] == {"message": "hi"}
    assert "planted-run-token" not in json.dumps(body["engine_spec"])


async def test_stop_box() -> None:
    wire = _Wire({})
    ctx = run_context_for(new_id("run"))
    with idempotency_key("k"):
        await RunnerClient(wire.client(RunnerInternalV1)).stop_box(ctx, "box_1", "succeeded")
    assert wire.last.url.path == "/internal/m10/v1/stop_box"
    assert wire.body() == {"box_id": "box_1", "reason": "succeeded"}


async def test_snapshot_workspace_sends_the_box_and_the_claims_generation() -> None:
    """oaf-kernel#175: the pause's snapshot is M10's ``snapshot_workspace`` with the claim's run
    credential, the box and the claim's fencing; the answer is the file and its digest."""
    digest = "sha256:" + "a" * 64
    wire = _Wire({"file_id": "file_1", "digest": digest})
    run_id = new_id("run")
    ctx = run_context_for(run_id)
    with idempotency_key(f"{run_id}:3:snapshot_workspace"):
        snapshot = await RunnerClient(wire.client(RunnerInternalV1)).snapshot_workspace(
            ctx, "box_1", 3
        )
    assert (snapshot.file_id, snapshot.digest) == ("file_1", digest)
    assert wire.last.url.path == "/internal/m10/v1/snapshot_workspace"
    assert wire.body() == {"box_id": "box_1", "fencing": 3}
    assert "OAF-On-Behalf-Of" in wire.last.headers


# --- M13 ------------------------------------------------------------------------------------


async def test_notify_pending_action_is_sent_under_the_owning_runs_credential() -> None:
    """oaf-kernel#231: the request carries the action, its recipients and the message key; the
    credential forwarded is the run's handed in (the run that owns the action), and the key is
    the action's own, so a retry is deduplicated by M13 rather than sent twice."""
    wire = _Wire({})
    run_id = new_id("run")
    ctx = run_context_for(run_id, credential_hash=sha256("owning-run"))
    action, user = new_id("pact"), "usr_" + "a" * 32
    notifier = NotificationsClient(wire.client(ObservabilityInternalV1))
    await notifier.notify_pending_action(
        ctx, action, [user], "pending_action.notify.workflow_approval", {"subject": "Ship it"}
    )
    assert wire.last.url.path == "/internal/m13/v1/notify_pending_action"
    _forwarded(wire.last, sha256("owning-run"), ctx.tenant_id)
    assert wire.last.headers["Idempotency-Key"] == notify_key(action)
    assert wire.body() == {
        "pending_action_id": action,
        "recipients": [user],
        "summary_key": "pending_action.notify.workflow_approval",
        "summary_params": {"subject": "Ship it"},
    }
    # The same action again repeats the same key.
    await notifier.notify_pending_action(ctx, action, [user], "k", {})
    assert wire.requests[0].headers["Idempotency-Key"] == wire.last.headers["Idempotency-Key"]


@pytest.mark.parametrize(
    ("status", "code"), [(403, "auth.forbidden"), (503, "platform.unavailable")]
)
async def test_a_refused_or_failed_notification_is_logged_and_never_raised(
    status: int, code: str, caplog: pytest.LogCaptureFixture
) -> None:
    """A run that M13 refuses (not the owner) or an M13 that cannot be reached loses only the
    message: ``send_now`` logs the action id and the failure's type, never a recipient, and the
    caller carries on, so the run is never failed by its notification."""
    from oaf_orchestrator.interpreter.store import Notice
    from oaf_orchestrator.notify import send_now

    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(status, json={"error": {"code": code, "message": "no"}})

    client = internal_client(
        ObservabilityInternalV1,  # type: ignore[type-abstract]
        "http://callee",
        SecretStr(SERVICE_TOKEN),
        transport=httpx.MockTransport(respond),
    )
    notifier = NotificationsClient(client)
    action, user = new_id("pact"), "usr_" + "b" * 32
    ctx = run_context_for(new_id("run"), credential_hash=sha256("not-the-owner"))
    with caplog.at_level("WARNING", logger="oaf_orchestrator.notify"):
        await send_now(notifier, ctx, [Notice(action, "workflow_approval", (user,), "s")])
    assert requests, "the call was made"
    [record] = [r for r in caplog.records if action in r.getMessage()]
    assert "notification failed" in record.getMessage()
    assert user not in caplog.text


# --- from settings alone --------------------------------------------------------------------


def _settings(tmp_path: Path, **overrides: Any) -> Settings:
    token = tmp_path / "token"
    token.write_text(SERVICE_TOKEN + "\n")
    engines = tmp_path / "engines.json"
    engines.write_text(json.dumps({"engines": [descriptor().model_dump(mode="json")]}))
    values: dict[str, Any] = {
        "env": "dev",
        "database_url": SecretStr("postgresql+psycopg://oaf_app:pw@db:5432/oaf"),
        "service_token_file": token,
        "engines_descriptor": engines,
    }
    values.update(overrides)
    return Settings(**values)


def test_the_listeners_start_from_settings_with_no_injected_client(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    for app in (create_app(settings), create_internal_app(settings)):
        service = app.state.service
        assert isinstance(service._identity, IdentityClient)
        assert isinstance(service._agents, AgentsClient)


def test_the_app_serves_ask_host(tmp_path: Path) -> None:
    """OpenAgenticFramework#55: the internal listener answers the broker's site questions with a
    host access service, never ``_later``'s ``NotImplementedError``."""
    app = create_internal_app(_settings(tmp_path))
    assert isinstance(app.state.host_access, HostAccessService)


def test_always_for_this_agent_reaches_m06_through_the_production_client(tmp_path: Path) -> None:
    """OpenAgenticFramework#55: both listeners answer a site card with M06's grant client."""
    for app in (create_app(_settings(tmp_path)), create_internal_app(_settings(tmp_path))):
        assert isinstance(app.state.pending._host_grants, AgentsClient)


def test_a_listener_with_no_service_token_refuses_to_start(tmp_path: Path) -> None:
    settings = _settings(tmp_path, service_token_file=None)
    with pytest.raises(SettingError, match="OAF_SERVICE_TOKEN_FILE"):
        create_app(settings)
    with pytest.raises(SettingError, match="OAF_SERVICE_TOKEN_FILE"):
        create_internal_app(settings)


def test_an_empty_service_token_is_refused(tmp_path: Path) -> None:
    empty = tmp_path / "empty"
    empty.write_text("\n")
    with pytest.raises(SettingError, match="empty"):
        build_clients(_settings(tmp_path, service_token_file=empty))


def test_the_clients_reach_the_documented_listeners(tmp_path: Path) -> None:
    clients = build_clients(_settings(tmp_path))
    try:
        assert str(clients.identity._client._http.base_url) == "http://api-internal:9000"  # type: ignore[attr-defined]
        assert str(clients.agents._client._http.base_url) == "http://api-internal:9000"  # type: ignore[attr-defined]
        assert str(clients.providers._client._http.base_url) == "http://api-internal:9000"  # type: ignore[attr-defined]
        assert str(clients.tools._client._http.base_url) == "http://api-internal:9000"  # type: ignore[attr-defined]
        assert str(clients.runner._client._http.base_url) == "http://runner:9000"  # type: ignore[attr-defined]
    finally:
        asyncio.run(clients.aclose())


def test_the_worker_is_built_from_settings(tmp_path: Path) -> None:
    worker, clients = build_worker(
        _settings(tmp_path, box_broker_url="http://b:8080", box_api_url="http://b:8081")
    )
    try:
        assert isinstance(worker, RunWorker)
        assert worker._identity is clients.identity
        assert worker._agents is clients.agents
        assert worker._providers is clients.providers
        assert worker._tools is clients.tools
        assert worker._runner is clients.runner
        # The engines file's, plus the built-in diagnostic engine (P2-5), which resumes.
        assert worker._descriptors == with_diagnostic((descriptor(),), None)
        assert worker._descriptors[-1].can_resume
        assert worker._diagnostic_image is None
        assert worker._addresses.broker_url == "http://b:8080"
        assert worker._addresses.api_url == "http://b:8081"
    finally:
        asyncio.run(clients.aclose())


def test_a_worker_with_no_engines_refuses_to_start(tmp_path: Path) -> None:
    with pytest.raises(SettingError, match="OAF_ENGINES_DESCRIPTOR"):
        build_worker(_settings(tmp_path, engines_descriptor=None))
    missing = tmp_path / "absent.json"
    with pytest.raises(SettingError, match="cannot be read"):
        load_descriptors(_settings(tmp_path, engines_descriptor=missing))
    broken = tmp_path / "broken.json"
    broken.write_text('{"engines": [{"engine_id": 1}]}')
    with pytest.raises(SettingError, match="not an engine descriptor file"):
        load_descriptors(_settings(tmp_path, engines_descriptor=broken))
    empty = tmp_path / "none.json"
    empty.write_text('{"engines": []}')
    with pytest.raises(SettingError, match="lists no engine"):
        load_descriptors(_settings(tmp_path, engines_descriptor=empty))


def test_a_worker_with_no_service_token_refuses_to_start(tmp_path: Path) -> None:
    with pytest.raises(SettingError, match="OAF_SERVICE_TOKEN_FILE"):
        build_worker(_settings(tmp_path, service_token_file=None))


def test_production_wiring_notifies_every_ask_through_m13(tmp_path: Path) -> None:
    """The worker and the listener's run service are built with the M13 client (oaf-kernel#231),
    never with the logging stand-in and never without a notifier: the ask a human node creates is
    sent to M13's ``notify_pending_action``."""
    from oaf_orchestrator.app import _service
    from oaf_orchestrator.clients import LoggedNotifications

    settings = _settings(tmp_path)
    worker, clients = build_worker(settings)
    service, service_clients = _service(settings, worker.engine, None, None)
    try:
        assert isinstance(worker._notifications, NotificationsClient)
        assert worker._notifications is clients.notifications
        assert service_clients is not None
        assert isinstance(service._notifications, NotificationsClient)
        for notifier in (worker._notifications, service._notifications):
            assert not isinstance(notifier, LoggedNotifications)
    finally:
        asyncio.run(clients.aclose())
        if service_clients is not None:
            asyncio.run(service_clients.aclose())


# --- M15 ------------------------------------------------------------------------------------


async def test_get_assistant_definition_is_read_under_the_runs_own_credential() -> None:
    """glue#377: the claim forwards the claimed run's credential to M15's listener and asks for
    that run's definition; the answer is the declared response's definition."""
    from oaf_kernel.contracts.m15_assistant import AssistantInternalV1

    from oaf_orchestrator.clients import AssistantClient
    from tests.fakes import StubAssistant

    run_id = new_id("run")
    ctx = run_context_for(run_id, credential_hash=sha256("assistant-run"))
    answer = await StubAssistant().get_assistant_definition(ctx, run_id)
    wire = _Wire({"definition": answer.model_dump(mode="json")})
    client = AssistantClient(wire.client(AssistantInternalV1))
    got = await client.get_assistant_definition(ctx, run_id)
    assert got == answer
    assert wire.last.url.path == "/internal/m15/v1/get_assistant_definition"
    _forwarded(wire.last, sha256("assistant-run"), ctx.tenant_id)
    assert wire.body() == {"run_id": run_id}


def test_production_wiring_reads_assistant_definitions_through_m15(tmp_path: Path) -> None:
    """The worker is built with M15's client, so an assistant run's claim builds its box rather
    than failing closed for want of one."""
    from oaf_orchestrator.clients import AssistantClient

    worker, clients = build_worker(_settings(tmp_path))
    try:
        assert isinstance(worker._assistant, AssistantClient)
        assert worker._assistant is clients.assistant
    finally:
        asyncio.run(clients.aclose())


def test_production_wiring_looks_run_files_up_through_m18(tmp_path: Path) -> None:
    """The worker is built with M18's client, so a run's end records its files as ``FileRef``s
    for a parent's agent node (OpenAgenticFramework#37)."""
    from oaf_orchestrator.clients import FilesClient

    worker, clients = build_worker(_settings(tmp_path))
    try:
        assert isinstance(worker._files, FilesClient)
        assert worker._files is clients.files
    finally:
        asyncio.run(clients.aclose())


async def test_a_secret_that_is_not_assigned_reaches_the_run_end_over_the_wire() -> None:
    """OpenAgenticFramework#671 slice 1b: M05's listener answers the refusal with the kernel's error
    body, whose redaction keeps the four keys the failed run records."""
    details = {
        "connection_id": "conn_00000000000000000000000000000001",
        "connection_name": "Planted key",
        "target_kind": "workflow",
        "target_id": "wf_1",
    }

    def respond(_request: httpx.Request) -> httpx.Response:
        body = error_body(
            "connection.not_assigned", language="en", request_id="req_1", details=details
        )
        return httpx.Response(403, json=body)

    client = internal_client(
        ToolsInternalV1,
        "http://callee",
        SecretStr(SERVICE_TOKEN),
        transport=httpx.MockTransport(respond),
    )
    with pytest.raises(ApiError) as refused:
        await ToolsClient(client).route_specs(run_context_for(new_id("run")), ["conn_1"])
    assert (refused.value.code, refused.value.status) == ("connection.not_assigned", 403)
    assert _refusal_details(refused.value) == {
        "connection_id": "conn_00000000000000000000000000000001",
        "connection_name": "Planted key",
        "target_kind": "workflow",
        "target_id": "wf_1",
    }


async def test_a_restricted_connection_is_read_from_m05() -> None:
    """``ConnectionInfo`` refuses an unknown key, so this repository must be on a kernel with
    ``assignment_id`` before the first restricted connection exists."""
    wire = _Wire({**_connection(), "assignment_id": "asg_00000000000000000000000000000001"})
    got = await ToolsClient(wire.client(ToolsInternalV1)).get_connection(
        run_context_for(new_id("run")), "conn_00000000000000000000000000000001"
    )
    assert got.assignment_id == "asg_00000000000000000000000000000001"
