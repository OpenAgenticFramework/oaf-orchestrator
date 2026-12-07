# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""What an agent start resolves and what a frozen definition adds to its box (P3-5b), with no
database: ``agent_runs.spec_builder`` against the M06 stand-in and a stand-in M05."""

from dataclasses import dataclass, field

import pytest
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m05_tools import RouteSpec
from oaf_kernel.contracts.m06_agents import FrozenAgent, PinnedAgentTool
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, ToolPin
from oaf_kernel.contracts.m10_runner import AllowedRequest
from oaf_kernel.errors import ApiError

from oaf_orchestrator.agent_runs.spec_builder import (
    connection_routes,
    package_pins,
    read_definition,
    resolve_start,
)
from tests.fakes import StubAgents, frozen_agent
from tests.support import context, run_context_for

AGENT = "agt_" + "a" * 32
CONN_A = "con_" + "a" * 32
CONN_B = "con_" + "b" * 32
CONN_GIT = "con_" + "c" * 32
BROKER = "http://broker:8080"


def _agent(**update: object) -> FrozenAgent:
    return frozen_agent().model_copy(update=update)


def _ref(version: int | None = None, snapshot: str | None = None) -> DefinitionRef:
    return DefinitionRef(kind="agent", id=AGENT, version=version, test_snapshot_id=snapshot)


async def test_an_omitted_version_is_the_current_published_one_resolved_now() -> None:
    agents = StubAgents()
    agents.publish(AGENT, 1, _agent())
    agents.publish(AGENT, 2, _agent(engine_version="2"))
    definition, frozen = await resolve_start(agents, context(), _ref(), test=False)
    assert definition.version == 2 and frozen.engine_version == "2"
    # Resolved once: a later publish does not change what was stored.
    agents.publish(AGENT, 3, _agent(engine_version="3"))
    assert definition == _ref(2)


async def test_a_version_that_is_not_published_is_refused_by_m9s_code() -> None:
    agents = StubAgents()
    with pytest.raises(ApiError) as nothing:
        await resolve_start(agents, context(), _ref(), test=False)
    assert (nothing.value.code, nothing.value.status) == ("run.definition_not_published", 409)
    agents.publish(AGENT, 1, _agent())
    with pytest.raises(ApiError) as later:
        await resolve_start(agents, context(), _ref(2), test=False)
    assert (later.value.code, later.value.status) == ("run.definition_not_published", 409)
    # A stopped agent has no current version: an omitted one cannot be resolved.
    agents.stop(AGENT)
    with pytest.raises(ApiError) as stopped:
        await resolve_start(agents, context(), _ref(), test=False)
    assert stopped.value.code == "run.definition_not_published"
    # The control: a named published version still runs, as a caller that pins one expects.
    named, _ = await resolve_start(agents, context(), _ref(1), test=False)
    assert named.version == 1


async def test_another_m06_refusal_is_not_relabelled() -> None:
    @dataclass
    class Refusing(StubAgents):
        async def get_frozen(self, ctx: TenantContext, ref: object) -> FrozenAgent:
            raise ApiError("auth.forbidden", status=403)

    with pytest.raises(ApiError) as refused:
        await resolve_start(Refusing(), context(), _ref(1), test=False)
    assert refused.value.code == "auth.forbidden"


async def test_a_test_run_reads_its_snapshot_never_the_published_version() -> None:
    agents = StubAgents()
    agents.publish(AGENT, 1, _agent(engine_version="published"))
    agents.freeze("snp_planted", _agent(engine_version="draft"))
    snapshot = _ref(None, "snp_planted")
    definition, frozen = await resolve_start(agents, context(), snapshot, test=True)
    assert definition.test_snapshot_id == "snp_planted" and definition.version is None
    assert frozen.engine_version == "draft"
    # At a claim: the same snapshot, with the run's own credential.
    again = await read_definition(agents, run_context_for("run_" + "1" * 32), definition)
    assert again.engine_version == "draft"
    assert [op for _, op, _ in agents.log.calls] == ["get_test_snapshot", "get_test_snapshot"]
    # A snapshot outside a test is never a published run.
    with pytest.raises(ApiError) as untested:
        await resolve_start(agents, context(), _ref(None, "snp_planted"), test=False)
    assert untested.value.code == "request.validation"


def _tool(
    package: str | None, version: str | None, digest: str | None, tool: str
) -> PinnedAgentTool:
    return PinnedAgentTool(
        pin=ToolPin(
            package=package,
            package_version=version,
            tool_id=tool,
            schema_version=1,
            identity_digest=digest,
        )
    )


def test_package_pins_name_each_package_version_once_and_no_built_in() -> None:
    frozen = _agent(
        tools=(
            _tool("pkg.b", "2.0", "sha256:b", "tool.b1"),
            _tool("pkg.a", "1.0", "sha256:a", "tool.a1"),
            _tool("pkg.b", "2.0", "sha256:b", "tool.b2"),
            _tool(None, None, None, "tool.builtin.fetch"),
        )
    )
    pins = package_pins(t.pin for t in frozen.tools)
    assert [(p.package, p.version, p.identity_digest) for p in pins] == [
        ("pkg.a", "1.0", "sha256:a"),
        ("pkg.b", "2.0", "sha256:b"),
    ]
    assert package_pins(t.pin for t in _agent().tools) == []


@dataclass
class StubTools:
    """M05's ``route_specs``: the planted specs of the asked connections, recorded."""

    specs: list[RouteSpec] = field(default_factory=list)
    asked: list[list[str]] = field(default_factory=list)
    stray: RouteSpec | None = None

    async def get_connection(self, ctx: TenantContext, connection_id: str) -> object:
        raise AssertionError("not read here")

    async def route_specs(self, ctx: TenantContext, connection_ids: list[str]) -> list[RouteSpec]:
        self.asked.append(list(connection_ids))
        found = [s for s in self.specs if s.connection_id in connection_ids]
        return found + ([self.stray] if self.stray is not None else [])


def _spec(connection: str, template: str, delivery: str) -> RouteSpec:
    # ``RouteSpec.auth`` is required with no default since oaf-kernel bc8b8d7 (oaf-runner#5).
    return RouteSpec(
        route=f"{connection}.{template}",
        connection_id=connection,
        template=template,
        delivery=delivery,  # type: ignore[arg-type]
        base_url="https://upstream.example",
        inject_header="Authorization",
        inject_scheme="Bearer",
        secret_id="sec_" + "9" * 32,
        secret_field="token",
        auth="api_key",
        allowed=(AllowedRequest(method="GET", path="/v1/items"),),
    )


async def test_connection_routes_bind_brokered_and_name_minted_and_injected() -> None:
    tools = StubTools(
        specs=[
            _spec(CONN_A, "api", "brokered"),
            _spec(CONN_B, "mint", "minted"),
            _spec(CONN_B, "env", "injected"),
        ]
    )
    got = await connection_routes(
        run_context_for("run_" + "2" * 32),
        tools=tools,
        connection_ids=frozenset({CONN_A, CONN_B}),
        broker_url=BROKER,
    )
    assert tools.asked == [sorted([CONN_A, CONN_B])]
    assert [(b.route, b.connection_id) for b in got.bindings] == [(f"{CONN_A}.api", CONN_A)]
    assert [(r.route, r.base_url) for r in got.box_routes] == [
        (f"{CONN_A}.api", f"{BROKER}/c/{CONN_A}.api")
    ]
    assert [(m.connection_id, m.route) for m in got.minted] == [(CONN_B, f"{CONN_B}.mint")]
    assert [(m.connection_id, m.route) for m in got.injected] == [(CONN_B, f"{CONN_B}.env")]
    # Nothing of the vault handle or the upstream reaches what the box is given.
    dumped = repr([*got.bindings, *got.box_routes, *got.minted, *got.injected])
    assert "sec_" not in dumped and "upstream.example" not in dumped


async def test_only_the_git_bindings_two_routes_are_skipped_not_its_connection() -> None:
    """The git binding binds ``github_api`` and ``github_git`` itself; any other route of that
    same connection is still the box's. Skipping by connection would drop it."""
    tools = StubTools(
        specs=[
            _spec(CONN_GIT, "github_api", "brokered"),
            _spec(CONN_GIT, "github_git", "brokered"),
            _spec(CONN_GIT, "issues", "brokered"),
            _spec(CONN_A, "api", "brokered"),
        ]
    )
    frozen = _agent(bound_connection_ids=frozenset({CONN_GIT, CONN_A}))
    got = await connection_routes(
        run_context_for("run_" + "5" * 32),
        tools=tools,
        connection_ids=frozen.bound_connection_ids,
        broker_url=BROKER,
        skip_routes={f"{CONN_GIT}.github_api", f"{CONN_GIT}.github_git"},
    )
    assert tools.asked == [sorted([CONN_GIT, CONN_A])]
    assert sorted(b.route for b in got.bindings) == sorted([f"{CONN_GIT}.issues", f"{CONN_A}.api"])
    assert sorted(r.route for r in got.box_routes) == sorted(
        [f"{CONN_GIT}.issues", f"{CONN_A}.api"]
    )


async def test_no_connection_call_for_a_version_binding_no_connection() -> None:
    tools = StubTools()
    got = await connection_routes(
        run_context_for("run_" + "3" * 32),
        tools=tools,
        connection_ids=_agent().bound_connection_ids,
        broker_url=BROKER,
    )
    assert tools.asked == [] and got.bindings == () and got.minted == ()


async def test_a_route_of_a_connection_not_asked_for_is_refused() -> None:
    tools = StubTools(
        specs=[_spec(CONN_A, "api", "brokered")], stray=_spec(CONN_B, "x", "brokered")
    )
    with pytest.raises(ApiError) as stray:
        await connection_routes(
            run_context_for("run_" + "4" * 32),
            tools=tools,
            connection_ids=[CONN_A],
            broker_url=BROKER,
        )
    assert stray.value.code == "platform.internal"
