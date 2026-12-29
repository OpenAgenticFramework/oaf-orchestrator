# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The box spec M9 builds for an agent run, and the two things it must never get wrong.

The image is a **digest**, not a tag: a run is pinned to the engine image its version was
published against, so the same run started a month later runs the same code. And the claim's
fencing generation travels in the spec, so every call the box makes back carries the generation it
was started at and a box of a superseded claim is refused rather than obeyed.
"""

import json
from decimal import Decimal

import pytest
from oaf_kernel.contracts.m06_agents import AgentLimits
from oaf_kernel.contracts.m07_engines import EngineRunSpec
from oaf_kernel.contracts.m10_runner import WorkspaceSnapshot
from oaf_kernel.ids import new_id
from pydantic import SecretStr, ValidationError

from oaf_orchestrator.engine.boxspec import BoxAddresses, build_box_spec, provider_routes
from tests.fakes import IMAGE_DIGEST, PROVIDER_ID, descriptor, frozen_agent, provider_route


def spec(**overrides: object):
    arguments = {
        "run_id": new_id("run"),
        "fencing": 3,
        "frozen": frozen_agent(),
        "descriptor": descriptor(),
        "run_token": SecretStr("planted-run-token"),
        "run_time_s": 900,
        "cpu": 1.0,
        "memory_mb": 1024,
        "disk_mb": 2048,
        "routes": [provider_route()],
        "task_input": {"message": "What is two plus two?"},
        "model_calls_used": 0,
    }
    arguments.update(overrides)
    return build_box_spec(**arguments)  # type: ignore[arg-type]


def test_the_image_is_the_engine_descriptors_digest() -> None:
    built = spec()
    assert built.image == IMAGE_DIGEST
    assert built.image.startswith("sha256:"), "a tag would let a run drift to another build"


def test_the_spec_carries_the_claims_fencing_generation() -> None:
    assert spec(fencing=7).fencing == 7


def test_the_kind_is_agent_and_the_time_limit_is_the_runs() -> None:
    built = spec(run_time_s=42)
    assert built.kind == "agent"
    assert built.limits.run_time_s == 42


def test_one_route_per_pinned_provider_bound_by_id_and_nothing_else() -> None:
    """A binding names the provider and no upstream URL (ruling R22, M10 owns the route table).

    If a caller of ``start_box`` could put a host in the spec, it could point a run's broker at a
    host of its choosing; the binding carries an id M10 looks up itself.
    """
    routes = provider_routes({"prv_b", "prv_a"})
    assert [route.route for route in routes] == ["provider-prv_a", "provider-prv_b"]
    assert [route.provider_id for route in routes] == ["prv_a", "prv_b"]
    assert all(route.connection_id is None for route in routes)
    assert not any(hasattr(route, "base_url") for route in routes)


def test_the_bindings_are_the_routes_m04_answered_for() -> None:
    assert [route.provider_id for route in spec().routes] == [PROVIDER_ID]


def test_the_agents_spend_cap_and_labels_travel_but_its_time_limit_does_not() -> None:
    """``max_run_time`` is M9's, not the box's own (M06 ``AgentLimits``).

    The box still gets a ``run_time_s`` -- it is the run's limit, resolved at start -- and M9
    applies the limit itself, which is why a run whose box outlives its time still ends on time.
    """
    agent = frozen_agent(max_run_time_s=11, runner_labels=frozenset({"gpu", "eu"}))
    built = spec(
        frozen=agent.model_copy(update={"limits": AgentLimits(max_spend=Decimal("2.50"))}),
        run_time_s=900,
    )
    assert built.max_spend == Decimal("2.50")
    assert built.runner_labels == ["eu", "gpu"]
    assert built.limits.run_time_s == 900


def test_the_run_token_is_never_in_a_repr_or_a_dump() -> None:
    """The one credential in the spec, and the one value a log must never hold."""
    built = spec(run_token=SecretStr("planted-run-token"))
    assert built.run_token.get_secret_value() == "planted-run-token"
    for rendering in (
        repr(built),
        str(built),
        built.model_dump_json(),
        str(built.model_dump(mode="json")),
    ):
        assert "planted-run-token" not in rendering


# --- the engine's run spec (S0-1, G8, G10) ----------------------------------------------------


def _as_the_box_reads_it(built) -> EngineRunSpec:  # type: ignore[no-untyped-def]
    """What the engine's ``load_spec()`` does: the document plus its three own channels."""
    document = json.loads(built.engine_spec_document())
    return EngineRunSpec.model_validate(
        {
            **document,
            "fencing": built.fencing,
            "run_token": SecretStr("from-the-tmpfs"),
            "broker_token": SecretStr("from-the-environment"),
        }
    )


def test_the_engine_spec_is_what_the_box_can_load() -> None:
    run_id = new_id("run")
    agent = frozen_agent()
    read = _as_the_box_reads_it(spec(run_id=run_id, frozen=agent))
    assert read.run_id == run_id
    assert read.definition == agent
    assert read.limits == agent.limits


def test_the_stored_input_is_the_engines_task_input() -> None:
    read = _as_the_box_reads_it(spec(task_input={"message": "hello", "n": [1, 2]}))
    assert read.task_input == {"message": "hello", "n": [1, 2]}


def test_routes_are_the_box_visible_broker_with_the_providers_protocol() -> None:
    """The base URL is the broker's ``/c/<route>`` on the run network, never the upstream, and
    the protocol is M04's -- the one thing the engine cannot work out in the box (G10)."""
    read = _as_the_box_reads_it(
        spec(
            routes=[provider_route(protocol="anthropic_messages")],
            addresses=BoxAddresses(broker_url="http://broker:8080/", api_url="http://b:8081"),
        )
    )
    (route,) = read.routes
    assert route.route == f"provider-{PROVIDER_ID}"
    assert route.base_url == f"http://broker:8080/c/provider-{PROVIDER_ID}"
    assert route.provider_id == PROVIDER_ID
    assert route.protocol == "anthropic_messages"
    assert "upstream.example" not in route.base_url


def test_routes_carry_the_providers_kind_and_none_when_m04_names_none() -> None:
    """oaf-engines#74: the kind is M04's, copied as the protocol is, so the engine can tell
    OpenAI from OpenRouter on one protocol. A route from an M04 that names no kind stays without."""
    read = _as_the_box_reads_it(
        spec(routes=[provider_route(kind="openai"), provider_route("prv_other", kind=None)])
    )
    kinds = {r.provider_id: r.provider_kind for r in read.routes}
    assert kinds == {PROVIDER_ID: "openai", "prv_other": None}


def test_an_engine_of_revision_zero_gets_routes_without_the_kind() -> None:
    """oaf-orchestrator#52: a version frozen before routes carried a kind runs on an engine whose
    kernel refuses the field, so M9 leaves it out for that engine and keeps the protocol."""
    built = spec(descriptor=descriptor(spec_version=0), routes=[provider_route(kind="openai")])
    (route,) = built.engine_spec["routes"]
    assert "provider_kind" not in route
    assert route["protocol"] == provider_route().protocol
    assert set(route) == {"route", "base_url", "provider_id", "protocol"}


def test_an_engine_of_the_current_revision_gets_the_kind() -> None:
    built = spec(descriptor=descriptor(), routes=[provider_route(kind="openai")])
    (route,) = built.engine_spec["routes"]
    assert route["provider_kind"] == "openai"


def test_the_box_route_and_the_m10_binding_name_the_same_route() -> None:
    built = spec()
    read = _as_the_box_reads_it(built)
    assert [r.route for r in read.routes] == [b.route for b in built.routes]


def test_the_api_base_url_is_the_relay_by_default() -> None:
    assert _as_the_box_reads_it(spec()).api_base_url == "http://broker:8081"


def test_the_untrusted_flag_travels() -> None:
    assert _as_the_box_reads_it(spec(untrusted_input_seen=True)).untrusted_input_seen is True
    assert _as_the_box_reads_it(spec()).untrusted_input_seen is False


def test_the_engine_spec_holds_no_token_and_no_fencing() -> None:
    built = spec(run_token=SecretStr("planted-run-token"), fencing=5)
    document = json.loads(built.engine_spec_document())
    assert not {"run_token", "broker_token", "fencing"} & set(document)
    assert "planted-run-token" not in built.engine_spec_document().decode()


def test_an_input_the_box_could_not_load_is_refused_here() -> None:
    """A spec the engine would refuse fails at the build, where the worker ends the run, rather
    than in a box that exits before it reports anything."""
    with pytest.raises(ValidationError):
        spec(task_input={"value": float("nan")})


def test_the_spec_carries_the_count_the_pause_and_the_snapshot_it_is_given() -> None:
    """oaf-kernel#175 and oaf-kernel#179: ``model_calls_used`` is required and lands as given;
    ``idle_pause_s`` and ``workspace_snapshot`` are set only when passed."""
    snapshot = WorkspaceSnapshot(file_id="file_planted", digest="sha256:" + "b" * 64)
    resumed = spec(model_calls_used=4, idle_pause_s=30, workspace_snapshot=snapshot)
    assert (resumed.model_calls_used, resumed.idle_pause_s) == (4, 30)
    assert resumed.workspace_snapshot == snapshot
    first = spec()
    assert (first.model_calls_used, first.idle_pause_s, first.workspace_snapshot) == (0, None, None)
    with pytest.raises(TypeError):
        build_box_spec(  # type: ignore[call-arg]
            run_id=new_id("run"),
            fencing=1,
            frozen=frozen_agent(),
            descriptor=descriptor(),
            run_token=SecretStr("planted-run-token"),
            run_time_s=900,
            cpu=1.0,
            memory_mb=1024,
            disk_mb=2048,
            routes=[provider_route()],
            task_input={},
        )


# --- an assistant run's box (glue#377) ------------------------------------------------------


def test_an_assistant_box_takes_the_newest_minimal_engine() -> None:
    from oaf_orchestrator.engine.boxspec import assistant_engine
    from tests.fakes import descriptor

    engines = [
        descriptor(version="1.9"),
        descriptor(version="1.10"),
        descriptor(engine_id="langgraph", version="9"),
    ]
    picked = assistant_engine(engines)
    assert picked is not None and (picked.engine_id, picked.version) == ("minimal", "1.10")
    assert assistant_engine([descriptor(engine_id="langgraph", version="9")]) is None


@pytest.mark.parametrize("lists_the_tool", [True, False])
def test_an_assistant_definition_with_or_without_the_model_list_is_accepted(
    lists_the_tool: bool,
) -> None:
    """OpenAgenticFramework#653: this process takes the kernel that names ``providers.list_models``
    before an ``oaf-api`` serves it, so it must read both: a definition that names the tool, and
    one from an earlier ``oaf-api`` (or of a run pinned before the tool existed) that does not. The
    box is offered the definition's pins either way, never this kernel's list."""
    from oaf_kernel.contracts.m07_engines import MemoryBinding
    from oaf_kernel.contracts.m15_assistant import (
        ASSISTANT_ALLOWED_OPERATIONS,
        ASSISTANT_TOOLS,
        MODEL_TOOLS,
        AssistantDefinition,
    )

    from oaf_orchestrator.engine.boxspec import assistant_frozen
    from tests.fakes import ASSISTANT_LIMITS, ASSISTANT_MODEL, StubAssistant

    served = {t: op for t, op in ASSISTANT_TOOLS.items() if lists_the_tool or t not in MODEL_TOOLS}
    pins = [p for p in StubAssistant()._definition_pins() if p.tool_id in served]
    definition = AssistantDefinition.model_validate_json(
        AssistantDefinition(
            prompt="Help.",
            platform_tools=served,
            tool_pins=pins,
            memory_binding=MemoryBinding(kind="assistant_conversation", conversation_id="asc_1"),
            limits=ASSISTANT_LIMITS,
            provider_ref=ASSISTANT_MODEL,
        ).model_dump_json()
    )
    offered = {t.pin.tool_id for t in assistant_frozen(definition, descriptor()).tools}
    assert offered == {p.tool_id for p in pins}
    assert ("providers.list_models" in offered) is lists_the_tool
    # What a run started from now on may call once it is offered the tool.
    assert set(MODEL_TOOLS.values()) <= ASSISTANT_ALLOWED_OPERATIONS


def test_an_assistant_box_carries_its_conversation_binding_and_started_model() -> None:
    from oaf_kernel.contracts.m07_engines import MemoryBinding
    from oaf_kernel.contracts.m15_assistant import ASSISTANT_TOOLS, AssistantDefinition

    from oaf_orchestrator.agent_runs.spec_builder import package_pins
    from oaf_orchestrator.engine.boxspec import assistant_frozen
    from tests.fakes import ASSISTANT_LIMITS, ASSISTANT_MODEL, StubAssistant

    binding = MemoryBinding(kind="assistant_conversation", conversation_id="asc_1")
    pins = (
        StubAssistant()._definition_pins()  # the stored copy's pins, one per package tool
    )
    definition = AssistantDefinition(
        prompt="Help.",
        platform_tools=dict(ASSISTANT_TOOLS),
        tool_pins=pins,
        memory_binding=binding,
        limits=ASSISTANT_LIMITS,
        provider_ref=ASSISTANT_MODEL,
    )
    frozen = assistant_frozen(definition, descriptor())
    assert frozen.model.provider_ids == frozenset({ASSISTANT_MODEL.provider_id})
    assert frozen.model.fallback == () and frozen.long_lived
    # The tools are the definition's pins, approval off (oaf-orchestrator#6), and they come from
    # exactly one package version: the oaf/assistant copy M15 fixed for the run.
    assert [t.pin for t in frozen.tools] == pins
    assert all(t.approval_off for t in frozen.tools)
    (pin,) = package_pins(t.pin for t in frozen.tools)
    assert (pin.package, pin.version, pin.identity_digest) == definition.package_pin
    spec = build_box_spec(
        run_id=new_id("run"),
        fencing=1,
        frozen=frozen,
        descriptor=descriptor(),
        run_token=SecretStr("planted-run-token"),
        run_time_s=600,
        cpu=1.0,
        memory_mb=512,
        disk_mb=1024,
        routes=[provider_route(PROVIDER_ID)],
        task_input={"mode": "build_agent"},
        model_calls_used=0,
        memory_binding=binding,
        packages=package_pins(t.pin for t in frozen.tools),
    )
    assert spec.packages == package_pins(t.pin for t in frozen.tools)
    document = json.loads(spec.engine_spec_document())
    assert {t["pin"]["package"] for t in document["definition"]["tools"]} == {"oaf/assistant"}
    assert document["memory_binding"] == {
        "kind": "assistant_conversation",
        "conversation_id": "asc_1",
    }
    # One memory binding per run: a thread and a given binding together are refused.
    with pytest.raises(ValueError, match="one memory binding"):
        build_box_spec(
            run_id=new_id("run"),
            fencing=1,
            frozen=frozen,
            descriptor=descriptor(),
            run_token=SecretStr("planted-run-token"),
            run_time_s=600,
            cpu=1.0,
            memory_mb=512,
            disk_mb=1024,
            routes=[provider_route(PROVIDER_ID)],
            task_input={},
            model_calls_used=0,
            memory_binding=binding,
            thread_id="thr_1",
        )


#: ``FrozenAgent``'s fields in the kernel the pinned engine and box images are built on (oaf-kernel
#: d5ae753, release 2026.12.8). That model forbids any other key, so a definition naming one more
#: is refused by the box before the engine starts ("spec.json is not an engine run spec", exit 70).
#: A field added to ``FrozenAgent`` since must be left out of the box's file, or this list moves
#: with a re-pin of those images.
BOX_KERNEL_FROZEN_AGENT_FIELDS = frozenset(
    {
        "allowed_hosts",
        "bound_connection_ids",
        "child_agents",
        "configuration",
        "engine_id",
        "engine_settings",
        "engine_version",
        "examples",
        "input_schema",
        "installation_id",
        "knowledge_mode",
        "knowledge_set_id",
        "limits",
        "long_lived",
        "memory",
        "model",
        "output_schema",
        "runner_labels",
        "summary_only",
        "tools",
    }
)


def test_the_definition_names_only_fields_the_pinned_boxs_kernel_knows() -> None:
    """A version recorded on a release generation still makes a file today's box can read."""
    agent = frozen_agent().model_copy(update={"release_generation": "sha256:" + "a" * 64})
    document = json.loads(spec(frozen=agent).engine_spec_document())
    assert set(document["definition"]) <= BOX_KERNEL_FROZEN_AGENT_FIELDS
    assert "release_generation" not in document["definition"]


def test_build_box_spec_carries_web_access() -> None:
    """OpenAgenticFramework#55: the run's frozen mode, for the broker; absent is today's."""
    built = spec(web_access="ask")
    assert built.web_access == "ask"
    plain = spec()
    assert plain.web_access is None
    assert "web_access" not in plain.model_dump(mode="json")
