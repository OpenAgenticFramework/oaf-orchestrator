# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The box spec for an agent run: what M9 asks M10 to create (contract M10 section 2).

M9 decides **what** the box is -- the image its pinned engine runs as, the routes its broker may
bind, the resources it gets, the credential it holds -- and M10 decides how to build it. Nothing
here touches a container, a network or the broker.

Two things worth knowing about what it carries:

* **The engine's run spec** (``BoxSpec.engine_spec``, S0-1). ``EngineRunSpec`` (M07 section 2)
  is what the engine inside the box reads from ``/run/oaf/spec.json``. M9 builds it from the
  frozen definition and the run's stored input, **without** its three secret fields -- the run
  token, the broker token and the fencing -- which reach the box through their own channels; M10
  writes the document and never reads it. Its routes and API address are the ones the **box**
  sees on its per-run network (``BoxAddresses``), not the platform's: the broker's ``/c/<route>``
  for each provider, and the relay for the public API. ``BoxSpec`` checks the whole against
  ``EngineRunSpec`` when it is built, so a spec the box could not load fails the run here.
* **Per-tenant box resources.** ``Limits`` wants cpu, memory and disk, and an agent's own limits
  (M06 ``AgentLimits``) are steps, spend and run time. So the three resource numbers come from this
  installation's settings and the run's own time limit; the per-tenant override design 6.10
  describes is a later task. M10 clamps whatever it is sent to the installation maximum
  (``ResolvedBoxSpec``), so a wrong value here cannot exceed that.
* **A git binding** (slice 2, ``oaf_orchestrator.git_binding``). A run whose agent sets ``git``
  adds its connection's two route bindings, the matching box routes, ``workspace_path``, the
  checkout and ``Limits.workspace_mb``; a run without one gets none of them, so its spec is
  exactly the thin slice's. The exception is an engine whose descriptor ``needs_workspace`` but not
  ``needs_git_checkout`` (the coding engine): it gets an empty ``/w`` and its
  ``Limits.workspace_mb`` with no binding.
* **The model calls the run already made** (oaf-kernel#179). ``model_calls_used`` is required:
  every agent box carries M9's count of the run's stored ``run.llm_call.started`` events, ``0``
  for a first box, so M10's broker counts ``max_steps`` per run rather than per box. A caller that
  cannot count has no value to pass, and so builds no spec and starts no box.
* **A long-lived run** (oaf-kernel#175). ``idle_pause_s`` is the frozen definition's
  ``limits.idle_pause_s`` on a long-lived run's box, and ``workspace_snapshot`` is the recorded
  ``WorkspaceSnapshot`` on the box that resumes a paused run; both are ``None`` otherwise.
* **A thread** (slices 3 and 4, S30-2, S30-4). A run started with a ``thread_key`` names its
  thread in ``memory_binding`` (``agent_thread``) and carries the capped turns it loaded at start
  in ``conversation``, written only when there is at least one; a run without a thread carries
  neither key, so its document is the one slice 2 wrote.
"""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from oaf_kernel.contracts.m04_providers import ProviderRoute
from oaf_kernel.contracts.m06_agents import (
    AgentConfiguration,
    FrozenAgent,
    MemorySettings,
    ModelChoice,
    ModelSettings,
    PinnedAgentTool,
)
from oaf_kernel.contracts.m07_engines import (
    BoxRoute,
    EngineDescriptor,
    MemoryBinding,
    spec_for_engine,
)
from oaf_kernel.contracts.m09_orchestrator import PackagePin, WebAccessMode
from oaf_kernel.contracts.m10_runner import (
    DEFAULT_WORKSPACE_MB,
    BoxSpec,
    Limits,
    RouteBinding,
    WorkspaceSnapshot,
)
from oaf_kernel.contracts.m15_assistant import AssistantDefinition
from pydantic import SecretStr

from oaf_orchestrator.agent_runs.spec_builder import ConnectionRoutes
from oaf_orchestrator.git_binding import WORKSPACE_PATH, GitBinding

__all__ = [
    "ASSISTANT_ENGINE_ID",
    "BoxAddresses",
    "assistant_engine",
    "assistant_frozen",
    "box_routes",
    "build_box_spec",
    "diagnostic_box_spec",
    "engine_spec",
    "provider_routes",
    "system_box_spec",
]


@dataclass(frozen=True)
class BoxAddresses:
    """Where the box reaches the broker and the API relay, as seen from its per-run network.

    The defaults are oaf-runner's own (``OAF_BOX_BROKER_URL``, ``OAF_BOX_API_URL``): the broker
    container joins each run's network under the alias ``broker``, serving ``/c/<route>`` on
    :8080 and the API relay on :8081 (contract M10 section 3). Settings override both, and they
    must agree with the runner's.
    """

    broker_url: str = "http://broker:8080"
    api_url: str = "http://broker:8081"


def provider_routes(provider_ids: Iterable[str]) -> list[RouteBinding]:
    """One broker route per provider the run's frozen model may reach (ruling R22).

    The route is **named after the provider**, which is the one name both sides already agree on:
    M9 holds no route vocabulary of its own, and M10 owns the route table and looks the upstream up
    from ``provider_id`` (so a binding here cannot point a route at a host of M9's choosing). The
    ids are sorted, so two runs of one definition build the identical spec and a spec is
    comparable between a claim and its retry.
    """
    return [RouteBinding(route=f"provider-{pid}", provider_id=pid) for pid in sorted(provider_ids)]


def box_routes(broker_url: str, routes: Iterable[ProviderRoute]) -> list[BoxRoute]:
    """The engine's view of each provider route: the broker's ``/c/<route>`` as its base URL,
    and the provider's wire protocol from M04, so the engine can pick its adapter (G10), plus the
    provider's kind, so an engine can tell two providers on one protocol apart (oaf-engines#74).

    The route name is ``provider_routes``' own, so the box calls exactly the route M10 binds.
    """
    base = broker_url.rstrip("/")
    return [
        BoxRoute(
            route=f"provider-{route.provider_id}",
            base_url=f"{base}/c/provider-{route.provider_id}",
            provider_id=route.provider_id,
            protocol=route.protocol,
            provider_kind=route.kind,
        )
        for route in sorted(routes, key=lambda r: r.provider_id)
    ]


def engine_spec(
    *,
    run_id: str,
    frozen: FrozenAgent,
    task_input: Mapping[str, Any],
    routes: Sequence[BoxRoute],
    api_url: str,
    untrusted_input_seen: bool,
    git: GitBinding | None = None,
    thread_id: str | None = None,
    conversation: Sequence[Mapping[str, Any]] = (),
    connection_routes: Sequence[BoxRoute] = (),
    memory_binding: MemoryBinding | None = None,
    needs_workspace: bool = False,
) -> dict[str, Any]:
    """``EngineRunSpec`` without the run token, the broker token and the fencing (S0-1), as plain
    JSON. ``BoxSpec`` validates it as the box will read it.

    ``routes`` are the provider routes; a git binding's connection routes follow them, and its
    workspace and checkout are set only when there is one (the keys are absent otherwise, so a
    run without ``git`` is the same document it was before slice 2). An engine that
    ``needs_workspace`` (a coding engine) gets ``workspace_path`` without a checkout when there is
    no binding: it works in an empty ``/w``.
    """
    all_routes = [
        *routes,
        *(git.box_routes if git is not None else ()),
        *connection_routes,
    ]
    document: dict[str, Any] = {
        # Without the release generation (OpenAgenticFramework#34): the box has no use for it,
        # since the runner admits its image by the run's generation, and a box built on an
        # earlier kernel refuses a run spec that names a field its model does not know.
        "definition": frozen.model_dump(mode="json", exclude={"release_generation"}),
        "run_id": run_id,
        "task_input": dict(task_input),
        "routes": [route.model_dump(mode="json", exclude_none=True) for route in all_routes],
        "api_base_url": api_url,
        "limits": frozen.limits.model_dump(mode="json"),
        "untrusted_input_seen": untrusted_input_seen,
    }
    if git is not None:
        document["workspace_path"] = git.workspace_path
        document["checkout"] = git.checkout.model_dump(mode="json", exclude_none=True)
    elif needs_workspace:
        document["workspace_path"] = WORKSPACE_PATH
    if memory_binding is not None:
        # An assistant run's ``assistant_conversation`` (M15's definition): its memory is the
        # conversation's turns, read and written by the engine through M15, never a thread.
        if thread_id is not None:
            raise ValueError("a run has one memory binding: a thread or a given binding")
        document["memory_binding"] = memory_binding.model_dump(mode="json", exclude_none=True)
    if thread_id is not None:
        document["memory_binding"] = {"kind": "agent_thread", "thread_id": thread_id}
        if conversation:
            document["conversation"] = [
                {"role": turn["role"], "text": turn["text"]} for turn in conversation
            ]
    return document


def build_box_spec(
    *,
    run_id: str,
    fencing: int,
    frozen: FrozenAgent,
    descriptor: EngineDescriptor,
    run_token: SecretStr,
    run_time_s: int,
    cpu: float,
    memory_mb: int,
    disk_mb: int,
    routes: Sequence[ProviderRoute],
    task_input: Mapping[str, Any],
    model_calls_used: int,
    input_seq: int | None = None,
    untrusted_input_seen: bool = False,
    idle_pause_s: int | None = None,
    workspace_snapshot: WorkspaceSnapshot | None = None,
    addresses: BoxAddresses | None = None,
    git: GitBinding | None = None,
    workspace_mb: int = DEFAULT_WORKSPACE_MB,
    thread_id: str | None = None,
    conversation: Sequence[Mapping[str, Any]] = (),
    packages: Sequence[PackagePin] = (),
    connections: ConnectionRoutes | None = None,
    spend_cap: Decimal | None = None,
    memory_binding: MemoryBinding | None = None,
    web_access: WebAccessMode | None = None,
) -> BoxSpec:
    """The spec for this run's agent box, at this claim's generation.

    ``image`` is the engine descriptor's digest and never a tag: a run is pinned to the exact
    engine image its version was published against, so re-running it a month later runs the same
    code. ``fencing`` travels with the spec so every call the box makes back carries the generation
    it was started at, and a box of a superseded claim is refused rather than obeyed.

    ``routes`` are M04's answers for the frozen model's providers: the same list names M10's
    bindings and the engine's routes, so the two cannot disagree. ``task_input`` is the run's
    stored input. ``ValueError`` (a pydantic ``ValidationError``) when the engine spec would not
    load in the box.

    ``git`` is the run's resolved git binding (``resolve_git_binding``), and ``workspace_mb`` the
    workspace it asks for; with no binding neither is used and ``Limits.workspace_mb`` stays
    ``None``, which is no ``/w`` at all, unless the engine's descriptor ``needs_workspace``: then
    the box gets an empty ``/w`` of ``workspace_mb``, when it does not also ``needs_git_checkout``.

    ``thread_id`` and ``conversation`` are the run's thread and the turns stored at its start
    (``runs.conversation``, already capped); ``BoxSpec`` refuses a conversation over either cap.

    ``packages`` and ``connections`` are phase 3's (``agent_runs.spec_builder``): the package
    versions of the pinned tools, and the routes of the version's other bound connections --
    brokered ones bound here and seen by the engine, minted and injected ones named for M10.

    ``model_calls_used``, ``idle_pause_s`` and ``workspace_snapshot`` are the module docstring's.
    ``input_seq`` is the long-lived run's current input (oaf-runner#94), which ``model_calls_used``
    then counts for; ``None`` for a run with no current input.

    ``spend_cap`` is the run's stored ``runs.max_spend`` (0003z): for an awaited child, its
    version's limit capped at its parent's remaining spend at its start (P3S-18). ``None`` leaves
    the frozen version's ``limits.max_spend``, which is what a root run stores anyway.
    """
    addresses = addresses or BoxAddresses()
    connections = connections or ConnectionRoutes()
    bindings = provider_routes(route.provider_id for route in routes)
    # A scratch workspace: an engine that needs ``/w`` but no checkout (the coding engine). The
    # minimal engine declares both, and uses ``/w`` only for a git checkout, so it gets none here.
    scratch = descriptor.needs_workspace and not descriptor.needs_git_checkout
    workspace = git is not None or scratch
    if git is not None:
        bindings.extend(git.bindings)
    bindings.extend(connections.bindings)
    return BoxSpec(
        run_id=run_id,
        fencing=fencing,
        kind="agent",
        image=descriptor.image_digest,
        limits=Limits(
            cpu=cpu,
            memory_mb=memory_mb,
            disk_mb=disk_mb,
            run_time_s=run_time_s,
            workspace_mb=workspace_mb if workspace else None,
        ),
        routes=bindings,
        minted=list(connections.minted),
        injected=list(connections.injected),
        packages=list(packages),
        runner_labels=sorted(frozen.runner_labels),
        run_token=run_token,
        max_spend=spend_cap if spend_cap is not None else frozen.limits.max_spend,
        idle_pause_s=idle_pause_s,
        workspace_snapshot=workspace_snapshot,
        model_calls_used=model_calls_used,
        input_seq=input_seq,
        # OpenAgenticFramework#55: the run's frozen mode, for the broker. None (a kind that never
        # browses, or a run started before 0004g in a workspace with no row) is listed_only.
        web_access=web_access,
        # oaf-orchestrator#52: written as the run's engine reads it. A version frozen against an
        # older generation runs that generation's image, whose kernel refuses a field added since.
        engine_spec=spec_for_engine(
            engine_spec(
                run_id=run_id,
                frozen=frozen,
                task_input=task_input,
                routes=box_routes(addresses.broker_url, routes),
                api_url=addresses.api_url,
                untrusted_input_seen=untrusted_input_seen,
                git=git,
                thread_id=thread_id,
                conversation=conversation,
                connection_routes=connections.box_routes,
                memory_binding=memory_binding,
                needs_workspace=scratch,
            ),
            descriptor.spec_version,
        ),
    )


def diagnostic_box_spec(
    *,
    run_id: str,
    fencing: int,
    image: str,
    run_token: SecretStr,
    cpu: float,
    memory_mb: int,
    disk_mb: int,
    run_time_s: int,
    provider_ids: Sequence[str],
) -> BoxSpec:
    """The spec for a diagnostic run's box (contract M9 *The diagnostic task*).

    ``kind = "diagnostic"`` and ``image`` the diagnostic image's digest. One route per provider
    the run's scope names (at most one, its input's ``provider_id``), named as an agent's are, so
    M10 gives the box ``OAF_PROVIDER_BASE_URL`` for it and the diag-sink, ``brokered_call`` and
    ``llm_call`` all go through the broker. No engine spec, no packages, no runner labels, no
    workspace: the box reads its script from its own run with ``getRun``. No model-call count
    either (oaf-kernel#179): the count is for a box with an engine spec.
    """
    return BoxSpec(
        run_id=run_id,
        fencing=fencing,
        kind="diagnostic",
        image=image,
        limits=Limits(cpu=cpu, memory_mb=memory_mb, disk_mb=disk_mb, run_time_s=run_time_s),
        routes=provider_routes(provider_ids),
        packages=[],
        runner_labels=[],
        run_token=run_token,
        engine_spec=None,
    )


def system_box_spec(
    *,
    run_id: str,
    fencing: int,
    image: str,
    run_token: SecretStr,
    cpu: float,
    memory_mb: int,
    disk_mb: int,
    run_time_s: int,
    provider_ids: Sequence[str],
    credential_free_hosts: Sequence[str] = (),
) -> BoxSpec:
    """The spec for a knowledge ingestion run's box (``agent_runs.ingestion``).

    ``kind = "system"`` and ``image`` the ingestion image's digest. One route per provider the
    run's scope names (at most one, its embedding model's), named as an agent's are. No engine
    spec, no packages, no runner labels, no workspace and no spend limit: the box reads its input
    from its own run with ``getRun``, and it starts no model call the broker would count as a step.
    ``credential_free_hosts`` are its URL sources' hosts (``agent_runs.ingestion.ingestion_hosts``,
    OpenAgenticFramework#379): the broker opens ``free.<host>`` for each, nothing injected.
    """
    return BoxSpec(
        run_id=run_id,
        fencing=fencing,
        kind="system",
        image=image,
        limits=Limits(cpu=cpu, memory_mb=memory_mb, disk_mb=disk_mb, run_time_s=run_time_s),
        routes=provider_routes(provider_ids),
        packages=[],
        runner_labels=[],
        run_token=run_token,
        engine_spec=None,
        credential_free_hosts=list(credential_free_hosts),
    )


#: ADR 0001 rule 8: the assistant is an agent on the minimal engine, in a box.
ASSISTANT_ENGINE_ID = "minimal"


def _version_key(version: str) -> tuple[tuple[int, int | str], ...]:
    """A version's order: its dotted parts, numbers numerically, anything else after them."""
    return tuple((0, int(p)) if p.isdigit() else (1, p) for p in version.split("."))


def assistant_engine(descriptors: Iterable[EngineDescriptor]) -> EngineDescriptor | None:
    """The newest ``minimal`` engine this installation runs, for an assistant run's box; ``None``
    when it runs none. An assistant run is started with no engine pin (M15's definition names
    none), so its box takes the installation's current minimal engine."""
    minimal = [d for d in descriptors if d.engine_id == ASSISTANT_ENGINE_ID]
    if not minimal:
        return None
    return max(minimal, key=lambda d: _version_key(d.version))


def assistant_frozen(definition: AssistantDefinition, descriptor: EngineDescriptor) -> FrozenAgent:
    """M15's definition as the ``FrozenAgent`` the engine spec carries (glue#377): the prompt,
    the model the run started on and nothing else of a model (R22), the definition's limits, and
    long-lived (design 6.6). Its tools are the definition's ``tool_pins`` (amended 2026-11-20,
    oaf-orchestrator#6): the signed ``oaf/assistant`` copy M15 fixed for this run, each with
    approval off, since building configuration is the assistant's purpose (M15 section 3) and the
    actions reserved for a person go through pending actions instead. ``package_pins`` of the
    result is the one ``PackagePin`` the box mounts and ``get_run_pins`` answers. The memory
    binding travels beside it (``build_box_spec(memory_binding=...)``)."""
    ref = definition.provider_ref
    return FrozenAgent(
        tools=tuple(PinnedAgentTool(pin=pin, approval_off=True) for pin in definition.tool_pins),
        configuration=AgentConfiguration(name="assistant", prompt=definition.prompt),
        model=ModelSettings(
            model=ModelChoice(provider_id=ref.provider_id, model_name=ref.model_name),
            provider_ids=frozenset({ref.provider_id}),
        ),
        engine_id=descriptor.engine_id,
        engine_version=descriptor.version,
        memory=MemorySettings(conversation=True),
        limits=definition.limits,
        long_lived=True,
    )
