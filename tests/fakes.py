# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Recording stand-ins for the five modules M9 calls, and a frozen agent to run.

Each one records **what was called and in which order**, because that order is the property three
of this repository's rules are about: run end (stop the box, then the broker tokens, then the run
credential), persist before notify, and the approval gate. A stand-in that only answered correctly
would let the order change without a test noticing.

They are the narrow protocols of ``oaf_orchestrator.ports`` and nothing wider: a fake that
implemented the whole of M01 would be a second implementation of M01 to keep correct. M10 is the
exception -- the kernel ships ``FakeRunner``, which is M10's own and knows about fencing
generations, networks and the box sweeper -- so the runner fake here only wraps it to record the
order its two methods were called in. M05 is the same: ``FakeTools`` is the kernel's, and
``RecordingTools`` wraps it, taking the run's scope from what M01 was told (as the real M05 reads
M01's ``run_scopes``), so a binding outside the recorded scope is refused here as it is there.

**One log, shared.** Every recorder appends to the same :class:`CallLog`, as
``(module, operation, target)``. Four separate lists would say what each module saw and nothing
about what happened *between* two of them, which is precisely the question the run-end order
asks: ``stop_box`` before ``revoke_broker_tokens`` before ``revoke_run_credential`` is a claim
about one sequence, not about three.
"""

import asyncio
import base64
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m01_identity import CURRENT_OPERATION, RunScope, Target, TargetRef
from oaf_kernel.contracts.m04_providers import HeaderInjection, ModelRef, ProviderRoute, RunSpend
from oaf_kernel.contracts.m05_tools import (
    ConnectionInfo,
    DescribedTool,
    ReleaseGeneration,
    RouteSpec,
    ToolDescriptor,
    ToolRef,
)
from oaf_kernel.contracts.m06_agents import (
    IDLE_PAUSE_DEFAULT_S,
    MAX_RUN_TIME_LONG_LIVED_DEFAULT_S,
    AgentConfiguration,
    AgentEngineSettings,
    AgentLimits,
    AgentVersionRef,
    ApprovalView,
    ChangeClass,
    ConversationTurn,
    FrozenAgent,
    HostGrant,
    HostGrantCreate,
    MemorySettings,
    ModelChoice,
    ModelSettings,
    PinnedAgentTool,
)
from oaf_kernel.contracts.m07_engines import ENGINE_SPEC_VERSION, EngineDescriptor, MemoryBinding
from oaf_kernel.contracts.m08_workflows import ApprovalView as WorkflowApprovalView
from oaf_kernel.contracts.m08_workflows import (
    FrozenWorkflow,
    WorkflowVersionRef,
    triggers_card_diff,
    triggers_request_digest,
)
from oaf_kernel.contracts.m09_orchestrator import ProposedCall, args_digest
from oaf_kernel.contracts.m10_runner import Box, BoxSpec, WorkspaceSnapshot
from oaf_kernel.contracts.m15_assistant import (
    ASSISTANT_PACKAGE,
    ASSISTANT_PACKAGE_TOOLS,
    ASSISTANT_TOOLS,
    AssistantDefinition,
)
from oaf_kernel.contracts.m18_files import FileMeta, Link, OwnerRef
from oaf_kernel.definitions import ToolPin
from oaf_kernel.errors import ApiError
from oaf_kernel.fakes.m05_tools import FakeTools
from oaf_kernel.fakes.m06_agents import FakeThreads
from oaf_kernel.fakes.m10_runner import MAXIMUM_LIMITS, FakeRunner
from oaf_kernel.ids import new_id
from oaf_kernel.internal.idempotency import bound_idempotency_key

from tests.describe import each

__all__ = [
    "DIAGNOSTIC_IMAGE",
    "IMAGE_DIGEST",
    "PROVIDER_ID",
    "CallLog",
    "RecordingIdentity",
    "RecordingProviders",
    "RecordingRunner",
    "RecordingThreads",
    "RecordingTools",
    "StubAgents",
    "descriptor",
    "fake_runner",
    "frozen_agent",
    "pinning",
    "planted_forms",
    "git_agent",
    "memory_agent",
    "provider_route",
]

#: The slice's first agent: one provider, one model, no tools, no children, no knowledge.
PROVIDER_ID = "prv_00000000000000000000000000000001"
IMAGE_DIGEST = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
# An older release generation's image of the same engine version (OpenAgenticFramework#34).
OLD_GENERATION_IMAGE = "sha256:" + "7" * 64
#: ``OAF_DIAGNOSTIC_IMAGE`` in tests: the diagnostic box image, by digest (P2-5).
WORKFLOW_ID = "wf_" + "0" * 31 + "1"
WORKFLOW_IMAGE = "ghcr.io/openagenticframework/oaf-box-workflow@sha256:" + "f" * 64


def frozen_workflow(
    nodes: list[dict[str, Any]],
    edges: list[dict[str, Any]],
    *,
    version: int | None = 1,
    test_snapshot_id: str | None = None,
    workflow_id: str = WORKFLOW_ID,
    **settings: Any,
) -> FrozenWorkflow:
    """A frozen workflow over planted nodes and edges (``tests/interpreter/support.py`` builds
    them), pinned to the expression language this build evaluates."""
    from oaf_orchestrator.interpreter.expressions import LANGUAGE_VERSION

    return FrozenWorkflow.model_validate(
        {
            "workflow_id": workflow_id,
            "version": version,
            "test_snapshot_id": test_snapshot_id,
            "name": "planted",
            "nodes": nodes,
            "edges": edges,
            "settings": settings,
            "agent_pins": {},
            "workflow_pins": {},
            "error_workflow": None,
            "tool_pins": {},
            "bound_connections": [],
            "expression_language_version": LANGUAGE_VERSION,
            "workflow_image_version": "1",
            "content_hash": "0" * 64,
        }
    )


DIAGNOSTIC_IMAGE = (
    "ghcr.io/openagenticframework/oaf-box-diagnostic@sha256:"
    "2222222222222222222222222222222222222222222222222222222222222222"
)

#: The knowledge ingestion box image (``OAF_INGESTION_IMAGE``), by digest.
INGESTION_IMAGE = (
    "ghcr.io/openagenticframework/oaf-box-minimal@sha256:"
    "4444444444444444444444444444444444444444444444444444444444444444"
)


def frozen_agent(
    *,
    engine_id: str = "minimal",
    engine_version: str = "1",
    max_run_time_s: int | None = None,
    runner_labels: frozenset[str] = frozenset(),
    long_lived: bool = False,
    idle_pause_s: int = IDLE_PAUSE_DEFAULT_S,
) -> FrozenAgent:
    """A published agent with nothing optional set, which is a valid published agent (M06).
    ``long_lived`` and ``idle_pause_s`` are M06's marker and pause (oaf-kernel#175)."""
    return FrozenAgent(
        configuration=AgentConfiguration(name="Answerer", prompt="Answer the question."),
        model=ModelSettings(
            model=ModelChoice(provider_id=PROVIDER_ID, model_name="a-model"),
            provider_ids=frozenset({PROVIDER_ID}),
        ),
        engine_id=engine_id,
        engine_version=engine_version,
        limits=AgentLimits(max_run_time_s=max_run_time_s, idle_pause_s=idle_pause_s),
        runner_labels=runner_labels,
        long_lived=long_lived,
    )


def pinning(*pseudo_tools: str, **settings: bool) -> FrozenAgent:
    """A published agent whose tools are M9's diagnostic pseudo-tools, pinned as a box sends them,
    with ``settings`` (``approval_off``, ``safe_after_untrusted``) on each."""
    from oaf_orchestrator.diagnostic.tools import pin_of

    return frozen_agent().model_copy(
        update={"tools": tuple(PinnedAgentTool(pin=pin_of(t), **settings) for t in pseudo_tools)}
    )


def git_agent(
    connection_id: str,
    *,
    base_ref: str = "main",
    bound: frozenset[str] | None = None,
    git: object = None,
) -> FrozenAgent:
    """A slice 2 agent: the ``git`` engine setting naming ``connection_id``, bound to it.

    ``bound`` overrides the version's ``bound_connection_ids`` and ``git`` the whole setting, so a
    test can plant a version M06 would have refused.
    """
    setting = git if git is not None else {"connection_id": connection_id, "base_ref": base_ref}
    return frozen_agent().model_copy(
        update={
            "engine_settings": AgentEngineSettings.model_validate({"git": setting}),
            "bound_connection_ids": bound if bound is not None else frozenset({connection_id}),
        }
    )


def memory_agent(*, conversation: bool = True) -> FrozenAgent:
    """A slices 3 and 4 agent: conversation memory on (or, with ``conversation=False``, an agent
    published without it, which a ``thread_key`` must not reach)."""
    return frozen_agent().model_copy(update={"memory": MemorySettings(conversation=conversation)})


def provider_route(
    provider_id: str = PROVIDER_ID, protocol: str = "openai_chat", kind: str | None = None
) -> ProviderRoute:
    """M04's answer for one provider: an upstream the box never sees, its wire protocol and,
    when given, the provider's kind."""
    return ProviderRoute(
        provider_id=provider_id,
        base_url="https://upstream.example/v1",
        protocol=protocol,  # type: ignore[arg-type]
        injection=HeaderInjection(header="Authorization", scheme="Bearer"),
        kind=kind,  # type: ignore[arg-type]
    )


@dataclass
class SnapshotStore:
    """M18 as the kernel's ``FakeRunner`` reaches it for a workspace snapshot (oaf-kernel#175):
    ``store_file`` under the run's credential, owned by that run, then ``get_file``,
    ``issue_download_link`` and the runner's own ``fetch`` to restore it. Files are kept per
    tenant, so another tenant's id is ``file.not_found``, as M18 answers."""

    stored: dict[tuple[str, str], tuple[FileMeta, bytes]] = field(default_factory=dict)

    async def store_file(
        self,
        ctx: TenantContext,
        owner: OwnerRef,
        name: str,
        content_type: str,
        data: AsyncIterator[bytes],
    ) -> FileMeta:
        # M18 *create_file*: a run credential stores only for its own run.
        assert ctx.credential == "run" and owner == OwnerRef(kind="run", id=ctx.actor.id)
        body = b"".join([chunk async for chunk in data])
        meta = FileMeta(
            id=new_id("file"),
            owner=owner,
            name=name,
            content_type=content_type,
            size=len(body),
            state="stored",
            pinned=False,
            expires_at=None,  # the run's while it lives (M18 derives it from the owner)
            created_at=datetime.now(UTC),
        )
        self.stored[(ctx.tenant_id, meta.id)] = (meta, body)
        return meta

    def _file(self, ctx: TenantContext, file_id: str) -> tuple[FileMeta, bytes]:
        found = self.stored.get((ctx.tenant_id, file_id))
        if found is None:
            raise ApiError("file.not_found", status=404)
        return found

    async def get_file(self, ctx: TenantContext, file_id: str) -> FileMeta:
        return self._file(ctx, file_id)[0]

    async def issue_download_link(self, ctx: TenantContext, file_id: str) -> Link:
        self._file(ctx, file_id)
        return Link(
            url=f"https://files.planted/{ctx.tenant_id}/{file_id}",
            method="GET",
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
        )

    async def fetch(self, link: Link) -> bytes:
        tenant, file_id = link.url.rsplit("/", 2)[-2:]
        return self.stored[(tenant, file_id)][1]


def fake_runner(files: SnapshotStore | None = None) -> FakeRunner:
    """The kernel's ``FakeRunner`` with this installation's image and a workspace maximum.

    M10's contract gives the fake a 2,048 MB workspace maximum (section 2, S10-3); the kernel's
    ``MAXIMUM_LIMITS`` names none, and a maximum without one refuses every workspace. So the
    maximum is passed here, with the contract's number. ``files`` is M18 for workspace snapshots;
    without it a snapshot is ``box.snapshot_failed`` and a restore ``box.start_failed``.
    """
    return FakeRunner(
        images=[
            IMAGE_DIGEST,
            OLD_GENERATION_IMAGE,
            DIAGNOSTIC_IMAGE,
            WORKFLOW_IMAGE,
            INGESTION_IMAGE,
        ],
        maximum_limits=MAXIMUM_LIMITS.model_copy(update={"workspace_mb": 2048}),
        files=files,
    )


def planted_forms(token: str) -> dict[str, str]:
    """A credential and every form it takes on its way upstream (M10 S10-3): raw, base64, the
    ``basic_x_access_token`` encoding and its header, and a bearer header."""
    basic = base64.b64encode(f"x-access-token:{token}".encode()).decode()
    return {
        "raw": token,
        "base64_raw": base64.b64encode(token.encode()).decode(),
        "base64_basic": basic,
        "basic_header": f"Basic {basic}",
        "bearer": f"Bearer {token}",
    }


def descriptor(
    *,
    engine_id: str = "minimal",
    version: str = "1",
    can_resume: bool = False,
    needs_workspace: bool = False,
    needs_git_checkout: bool = False,
    spec_version: int = ENGINE_SPEC_VERSION,
) -> EngineDescriptor:
    return EngineDescriptor(
        engine_id=engine_id,
        version=version,
        image_digest=IMAGE_DIGEST,
        can_resume=can_resume,
        needs_workspace=needs_workspace,
        needs_git_checkout=needs_git_checkout,
        spec_version=spec_version,
    )


@dataclass
class CallLog:
    """Every outward call M9 made, in order, as ``(module, operation, target)``.

    No credential value is ever recorded: the order is the subject, and a log that stored a token
    would be the first place one leaked.
    """

    calls: list[tuple[str, str, str | None]] = field(default_factory=list)
    #: The idempotency key each mutating call was made under, as ``(operation, key)``.
    keys: list[tuple[str, str]] = field(default_factory=list)

    def add(self, module: str, operation: str, target: str | None) -> None:
        self.calls.append((module, operation, target))

    def mutating(self, operation: str) -> None:
        """What the kernel's internal-call client does for a mutating operation: refuse it unless
        the caller bound an idempotency key. A fake that skipped this would let a production call
        site that binds none pass every test and fail on its first real call."""
        key = bound_idempotency_key()
        if key is None:
            raise TypeError(f"{operation} is mutating: bind a key with idempotency_key(...)")
        self.keys.append((operation, key))

    def operations(self) -> list[str]:
        """Just the operation names, in order: what most assertions are about."""
        return [operation for _module, operation, _target in self.calls]

    def after(self, operation: str) -> list[str]:
        """The operations that followed ``operation``, so an order claim names both halves."""
        names = self.operations()
        return names[names.index(operation) + 1 :] if operation in names else []


@dataclass
class RecordingIdentity:
    """M01's four calls."""

    log: CallLog = field(default_factory=CallLog)
    allow: bool = True
    scopes: dict[str, RunScope] = field(default_factory=dict)
    #: The ``trigger_id`` each ``record_run_scope`` named, by run id (None for a non-triggered run).
    trigger_ids: dict[str, str | None] = field(default_factory=dict)

    #: The targets ``authorize`` was asked about, in order, as ``(action, target kind, target id)``.
    targets: list[tuple[str, str, str]] = field(default_factory=list)
    #: Target ids M1 refuses whatever the action: a child outside the parent's recorded scope.
    refuse_targets: set[str] = field(default_factory=set)

    #: The public operation each ``authorize`` was served under (``serving_operation``), in order.
    operations: list[str | None] = field(default_factory=list)

    async def authorize(
        self, ctx: TenantContext, action: str, target: Target | None = None
    ) -> None:
        self.log.add("m01", "authorize", action)
        self.operations.append(CURRENT_OPERATION.get())
        if target is not None:
            self.targets.append((action, target.ref.kind, target.ref.id))
        if not self.allow or (target is not None and target.ref.id in self.refuse_targets):
            raise ApiError("auth.forbidden", status=403)

    async def record_run_scope(
        self, ctx: TenantContext, run_id: str, scope: RunScope, *, trigger_id: str | None = None
    ) -> None:
        self.log.mutating("record_run_scope")
        self.log.add("m01", "record_run_scope", run_id)
        self.scopes[run_id] = scope
        self.trigger_ids[run_id] = trigger_id

    async def revoke_broker_tokens(self, ctx: TenantContext, run_id: str) -> None:
        self.log.mutating("revoke_broker_tokens")
        self.log.add("m01", "revoke_broker_tokens", run_id)

    async def revoke_run_credential(self, ctx: TenantContext) -> None:
        self.log.mutating("revoke_run_credential")
        self.log.add("m01", "revoke_run_credential", ctx.actor.id)

    #: Credential hashes M1 answers "not live" for (an open stream's 5 s re-check).
    dead: set[str] = field(default_factory=set)

    async def is_credential_live(self, ctx: TenantContext) -> bool:
        return ctx.credential_hash.get_secret_value() not in self.dead

    #: ``list_members_with_role``: each user's role in each tenant, ``(tenant, user) -> role``.
    roles: dict[tuple[str, str], str] = field(default_factory=dict)

    async def list_members_with_role(self, ctx: TenantContext, roles: list[str]) -> set[str]:
        self.log.add("m01", "list_members_with_role", ",".join(roles))
        return {u for (t, u), role in self.roles.items() if t == ctx.tenant_id and role in roles}


@dataclass
class StubAgents:
    """M06's three reads of a definition: ``get_frozen`` (whatever the test planted for that
    version, or ``agent.not_found``), ``get_test_snapshot`` (a planted snapshot, or
    ``agent_test.not_found``) and ``current_published`` (the version last published and not
    stopped, or ``agent.not_published``)."""

    log: CallLog = field(default_factory=CallLog)
    versions: dict[tuple[str, int], FrozenAgent] = field(default_factory=dict)
    snapshots: dict[str, FrozenAgent] = field(default_factory=dict)
    current: dict[str, int] = field(default_factory=dict)
    #: ``approval_view`` (R26): each agent's current draft revision, and the hash and diff M06
    #: renders for it. A revision that is not the current one is ``agent.stale_draft``, as M06's.
    drafts: dict[str, tuple[int, ApprovalView]] = field(default_factory=dict)

    def draft(self, agent_id: str, revision: int, content_hash: str, diff: str) -> None:
        """The agent's draft is now at ``revision``, with this hash and rendered diff."""
        self.drafts[agent_id] = (revision, ApprovalView(content_hash=content_hash, diff=diff))

    #: What each ``approval_view`` call carried besides the draft: (operation, confirmed target).
    served: list[tuple[str, TargetRef]] = field(default_factory=list)
    #: ``add_host_grant`` (OpenAgenticFramework#55): each stored grant as (answering actor,
    #: agent, host, from run); and the agents whose grants M06 refuses, as for a person without
    #: edit rights on them.
    grants_added: list[tuple[str, str, str, str]] = field(default_factory=list)
    refuse_grants: set[str] = field(default_factory=set)

    async def add_host_grant(self, ctx: TenantContext, request: HostGrantCreate) -> HostGrant:
        self.log.add("m06", "add_host_grant", f"{request.agent_id}:{request.host}")
        if request.agent_id in self.refuse_grants:
            raise ApiError("auth.forbidden", status=403)
        self.grants_added.append(
            (ctx.actor.id, request.agent_id, request.host, request.from_run_id)
        )
        return HostGrant(
            agent_id=request.agent_id,
            host=request.host,
            granted_by=ctx.actor,
            granted_at=datetime.now(UTC),
            from_run_id=request.from_run_id,
        )

    async def approval_view(
        self,
        ctx: TenantContext,
        agent_id: str,
        revision: int,
        *,
        operation_id: str,
        confirmed_target: TargetRef,
    ) -> ApprovalView:
        self.log.add("m06", "approval_view", f"{agent_id}:{revision}")
        self.served.append((operation_id, confirmed_target))
        # oaf-api's door (oaf-kernel#236): a confirmed target of another kind or id is refused.
        if confirmed_target != TargetRef(kind="agent", id=agent_id):
            raise ApiError("auth.forbidden", status=403)
        found = self.drafts.get(agent_id)
        if found is None:
            raise ApiError("agent.not_found", status=404)
        if found[0] != revision:
            raise ApiError("agent.stale_draft", status=412)
        return found[1]

    def publish(self, agent_id: str, version: int, definition: FrozenAgent) -> AgentVersionRef:
        self.versions[(agent_id, version)] = definition.model_copy(deep=True)
        self.current[agent_id] = version
        return AgentVersionRef(id=agent_id, version=version)

    def stop(self, agent_id: str) -> None:
        """M06's "stop": the agent has no current published version any more."""
        self.current.pop(agent_id, None)

    def freeze(self, snapshot_id: str, definition: FrozenAgent) -> str:
        """``freeze_draft_for_test``: an immutable snapshot of a draft, by id."""
        self.snapshots[snapshot_id] = definition.model_copy(deep=True)
        return snapshot_id

    async def get_test_snapshot(self, ctx: TenantContext, snapshot_id: str) -> FrozenAgent:
        self.log.add("m06", "get_test_snapshot", snapshot_id)
        found = self.snapshots.get(snapshot_id)
        if found is None:
            raise ApiError("agent_test.not_found", status=404)
        return found.model_copy(deep=True)

    async def current_published(self, ctx: TenantContext, agent_id: str) -> AgentVersionRef:
        self.log.add("m06", "current_published", agent_id)
        version = self.current.get(agent_id)
        if version is None:
            raise ApiError("agent.not_published", status=409)
        return AgentVersionRef(id=agent_id, version=version)

    async def get_frozen(self, ctx: TenantContext, ref: AgentVersionRef) -> FrozenAgent:
        self.log.add("m06", "get_frozen", f"{ref.agent_id}:{ref.version}")
        found = self.versions.get((ref.agent_id, ref.version))
        if found is None:
            raise ApiError("agent.not_found", status=404)
        # A published version never changes, and a caller holding the stored row could edit its
        # mappings in place; M06's contract makes separating them the store's obligation.
        return found.model_copy(deep=True)


@dataclass
class StubWorkflows:
    """M08's reads of a workflow run's pin: ``get_frozen`` (the planted version, or
    ``workflow.version_not_found``), ``get_test_snapshot`` and ``current_published``. Every read
    is logged with the version it named, so a test can tell which version a run read."""

    log: CallLog = field(default_factory=CallLog)
    versions: dict[tuple[str, int], FrozenWorkflow] = field(default_factory=dict)
    snapshots: dict[str, FrozenWorkflow] = field(default_factory=dict)
    #: ``current_published``: each workflow's live version, set by ``publish`` and cleared by
    #: ``stop``. A workflow with versions and no live one is ``workflow.not_published``.
    current: dict[str, int] = field(default_factory=dict)

    def publish(self, frozen: FrozenWorkflow) -> None:
        assert frozen.version is not None
        self.versions[(frozen.workflow_id, frozen.version)] = frozen.model_copy(deep=True)
        self.current[frozen.workflow_id] = frozen.version

    def stop(self, workflow_id: str) -> None:
        """M08's "stop": the workflow has no live version any more; it still exists."""
        self.current.pop(workflow_id, None)

    #: ``approval_view`` (R26): each workflow's current draft revision and M08's view of it; a
    #: revision that is not the current one is ``pending_action.changed_since_approval``, as M08's.
    drafts: dict[str, tuple[int, WorkflowApprovalView]] = field(default_factory=dict)
    served: list[tuple[str, TargetRef]] = field(default_factory=list)
    #: ``confirmed_operation_id`` and ``request_digest`` of each (a trigger card's only).
    cards: list[tuple[str | None, str | None]] = field(default_factory=list)

    def draft(self, workflow_id: str, revision: int, view: WorkflowApprovalView) -> None:
        self.drafts[workflow_id] = (revision, view)

    async def approval_view(
        self,
        ctx: TenantContext,
        workflow_id: str,
        revision: int,
        *,
        operation_id: str,
        confirmed_target: TargetRef,
        confirmed_operation_id: str | None = None,
        request_digest: str | None = None,
    ) -> WorkflowApprovalView:
        self.log.add("m08", "approval_view", f"{workflow_id}:{revision}")
        self.served.append((operation_id, confirmed_target))
        self.cards.append((confirmed_operation_id, request_digest))
        if confirmed_target != TargetRef(kind="workflow", id=workflow_id):
            raise ApiError("auth.forbidden", status=403)
        found = self.drafts.get(workflow_id)
        if found is None:
            raise ApiError("workflow.not_found", status=404)
        if found[0] != revision:
            raise ApiError("pending_action.changed_since_approval", status=412)
        if confirmed_operation_id is not None:
            # M08's trigger card (OpenAgenticFramework#657).
            live = self.current.get(workflow_id)
            if live is None or request_digest != triggers_request_digest(live):
                raise ApiError("pending_action.changed_since_approval", status=409)
            return found[1].model_copy(
                update={"diff": triggers_card_diff(confirmed_operation_id, live)}
            )
        return found[1]

    async def current_published(self, ctx: TenantContext, workflow_id: str) -> WorkflowVersionRef:
        self.log.add("m08", "current_published", workflow_id)
        version = self.current.get(workflow_id)
        if version is None:
            if any(w == workflow_id for w, _ in self.versions):
                raise ApiError("workflow.not_published", status=409)
            raise ApiError("workflow.not_found", status=404)
        return WorkflowVersionRef(workflow_id=workflow_id, version=version)

    async def get_frozen(self, ctx: TenantContext, ref: WorkflowVersionRef) -> FrozenWorkflow:
        self.log.add("m08", "get_frozen", f"{ref.workflow_id}:{ref.version}")
        found = self.versions.get((ref.workflow_id, ref.version))
        if found is None:
            raise ApiError("workflow.version_not_found", status=404)
        return found.model_copy(deep=True)

    async def get_test_snapshot(self, ctx: TenantContext, snapshot_id: str) -> FrozenWorkflow:
        self.log.add("m08", "get_test_snapshot", snapshot_id)
        found = self.snapshots.get(snapshot_id)
        if found is None:
            raise ApiError("workflow.snapshot_not_found", status=404)
        return found.model_copy(deep=True)


#: The model an assistant run starts on in these tests: the start input's ``model`` and, unless a
#: test plants another, the definition's ``provider_ref``.
ASSISTANT_MODEL = ModelRef(provider_id=PROVIDER_ID, model_name="a-tools-model")
#: The long-lived limits of M15's definition (``m15_assistant.definition.LIMITS``).
ASSISTANT_LIMITS = AgentLimits(max_steps=200, max_run_time_s=MAX_RUN_TIME_LONG_LIVED_DEFAULT_S)


#: The stored ``oaf/assistant`` copy ``StubAssistant`` pins unless a test plants another.
ASSISTANT_PACKAGE_COPY = ("0.1.0", "sha256:" + "a" * 64)


@dataclass
class StubAssistant:
    """M15's ``get_assistant_definition`` (glue#377) as M9 sees it: the run's own credential only
    (``auth.forbidden`` otherwise), a definition per run with the model each test planted, and
    ``assistant.not_assistant_run`` for a run planted as another kind."""

    log: CallLog = field(default_factory=CallLog)
    #: Per run: the ``provider_ref`` to answer; ``ASSISTANT_MODEL`` when absent.
    models: dict[str, ModelRef] = field(default_factory=dict)
    #: Per run: the conversation its binding names; ``cnv_1`` when absent.
    conversations: dict[str, str] = field(default_factory=dict)
    limits: AgentLimits = ASSISTANT_LIMITS
    not_assistant: set[str] = field(default_factory=set)
    #: Runs whose conversation has ended (a completed onboarding, oaf-orchestrator#147):
    #: ``assistant.conversation_closed``.
    closed: set[str] = field(default_factory=set)
    #: The stored ``oaf/assistant`` copy the definition's ``tool_pins`` name (oaf-orchestrator#6):
    #: ``(version, identity_digest)``. ``None`` is no stored copy: ``platform.unavailable``.
    package: tuple[str, str] | None = ASSISTANT_PACKAGE_COPY

    def _definition_pins(self) -> list[ToolPin]:
        """One pin per package tool, at the stored copy ``package`` names."""
        assert self.package is not None
        version, digest = self.package
        return [
            ToolPin(
                package=ASSISTANT_PACKAGE,
                package_version=version,
                tool_id=tool,
                schema_version=1,
                identity_digest=digest,
            )
            for tool in sorted(ASSISTANT_PACKAGE_TOOLS)
        ]

    async def get_assistant_definition(
        self, ctx: TenantContext, run_id: str
    ) -> AssistantDefinition:
        self.log.add("m15", "get_assistant_definition", run_id)
        if ctx.credential != "run" or ctx.actor.id != run_id:
            raise ApiError("auth.forbidden", status=403)
        if run_id in self.not_assistant:
            raise ApiError("assistant.not_assistant_run", status=409)
        if run_id in self.closed:
            raise ApiError("assistant.conversation_closed", status=409)
        if self.package is None:
            raise ApiError("platform.unavailable", status=503)
        return AssistantDefinition(
            prompt="You are the workspace's assistant.",
            platform_tools=dict(ASSISTANT_TOOLS),
            tool_pins=self._definition_pins(),
            memory_binding=MemoryBinding(
                kind="assistant_conversation",
                conversation_id=self.conversations.get(run_id, "cnv_1"),
            ),
            limits=self.limits,
            provider_ref=self.models.get(run_id, ASSISTANT_MODEL),
        )


@dataclass
class RecordingProviders:
    """M04's ``get_provider_route``: the ids the test said exist, and nothing else."""

    log: CallLog = field(default_factory=CallLog)
    known: set[str] = field(default_factory=lambda: {PROVIDER_ID})
    #: A provider key a test plants **in M04's answer** (its upstream URL and injection scheme),
    #: standing for an M04 that answered a value; M9 copies only the route's protocol.
    planted_key: str | None = None

    #: ``get_run_spend``: each run's recorded ``(total_cost, calls)``, as the broker recorded them.
    #: A run with no entry has no record, which M04 answers ``usage.run_not_found``.
    spend: dict[str, tuple[Decimal, int]] = field(default_factory=dict)

    async def get_run_spend(self, ctx: TenantContext, run_id: str) -> RunSpend:
        self.log.add("m04", "get_run_spend", run_id)
        found = self.spend.get(run_id)
        if found is None:
            raise ApiError("usage.run_not_found", status=404)
        return RunSpend(run_id=run_id, calls=found[1], total_cost=found[0], unpriced_calls=0)

    async def get_provider_route(self, ctx: TenantContext, provider_id: str) -> ProviderRoute:
        self.log.add("m04", "get_provider_route", provider_id)
        if provider_id not in self.known:
            raise ApiError("provider.not_found", status=404)
        route = provider_route(provider_id)
        if self.planted_key is None:
            return route
        return route.model_copy(
            update={
                "base_url": f"https://upstream.example/v1?key={self.planted_key}",
                "injection": HeaderInjection(
                    header="Authorization", scheme=f"Bearer {self.planted_key}"
                ),
            }
        )


@dataclass
class RecordingTools:
    """M05's two run-side reads over the kernel's ``FakeTools``, recorded in the shared log.

    ``identity`` is the M01 fake the run's scope was recorded with: before each read the run's
    ``bound_connection_ids`` are copied from it into ``FakeTools``, which then refuses a connection
    outside them with ``auth.forbidden``. Without an ``identity`` (a test with no ``start_run``)
    ``bind_all`` binds every connection the test added to every run.
    """

    tools: FakeTools = field(default_factory=FakeTools)
    log: CallLog = field(default_factory=CallLog)
    identity: "RecordingIdentity | None" = None
    bind_all: bool = False
    #: A credential a test plants **in the answers M9 reads**: when set, every free-text field of
    #: ``get_connection`` and ``route_specs`` that M9 is not meant to copy carries a form of it
    #: (the name, the secret handle and hosts; each route's upstream URL, injection scheme, secret
    #: handle and field). A real M05 never answers a value; this stands for one that did, so a test
    #: can show M9 does not pass along what it is handed. ``repository`` is left alone: it is the
    #: one non-secret field M9 copies by design (into the checkout's remote), and it is validated.
    planted: str | None = None

    def _bind(self, ctx: TenantContext) -> None:
        if ctx.credential != "run":
            return
        if self.identity is not None and ctx.actor.id in self.identity.scopes:
            scope = self.identity.scopes[ctx.actor.id]
            self.tools.bind(ctx.actor.id, scope.bound_connection_ids)
        if self.bind_all:
            self.tools.bind(ctx.actor.id, (cid for _, cid in self.tools._connections))

    async def get_connection(self, ctx: TenantContext, connection_id: str) -> ConnectionInfo:
        self.log.add("m05", "get_connection", connection_id)
        self._bind(ctx)
        info = await self.tools.get_connection(ctx, connection_id)
        if self.planted is None:
            return info
        forms = planted_forms(self.planted)
        return info.model_copy(
            update={
                "name": forms["raw"],
                "secret_id": forms["basic_header"],
                "secret_hosts": (forms["base64_basic"], forms["bearer"]),
            }
        )

    async def describe_tool(self, ctx: TenantContext, ref: ToolRef) -> ToolDescriptor:
        """``M05.describe_tool`` from the kernel fake: whatever the test registered with
        ``tools.add_tool``, else ``tool.not_found``."""
        self.log.add("m05", "describe_tool", f"{ref.tool_id}:{ref.schema_version}")
        return await self.tools.describe_tool(ctx, ref)

    async def describe_tools(
        self, ctx: TenantContext, refs: Sequence[ToolRef]
    ) -> list[DescribedTool]:
        """``M05.describe_tools``: ``describe_tool`` of the kernel fake for each ref, in order, a
        refusal kept as that ref's code."""
        self.log.add(
            "m05", "describe_tools", ",".join(f"{r.tool_id}:{r.schema_version}" for r in refs)
        )
        return await each(self.tools.describe_tool, ctx, refs)

    async def route_specs(self, ctx: TenantContext, connection_ids: list[str]) -> list[RouteSpec]:
        self.log.add("m05", "route_specs", ",".join(connection_ids))
        self._bind(ctx)
        specs = await self.tools.route_specs(ctx, connection_ids)
        if self.planted is None:
            return specs
        forms = planted_forms(self.planted)
        return [
            spec.model_copy(
                update={
                    "base_url": f"https://x-access-token:{forms['raw']}@github.com",
                    "inject_scheme": forms["bearer"],
                    "secret_id": forms["base64_basic"],
                    "secret_field": forms["base64_raw"],
                }
            )
            for spec in specs
        ]


@dataclass
class RecordingRunner:
    """M10's two box calls, recorded in order, over the kernel's own ``FakeRunner``."""

    runner: FakeRunner
    log: CallLog = field(default_factory=CallLog)
    specs: list[BoxSpec] = field(default_factory=list)
    #: Set to hold ``start_box`` until a test releases it. That is the only moment a run is
    #: ``starting`` -- the worker claims, starts the box and moves to ``running`` in one call --
    #: so without a seam here the state between the two is unobservable.
    gate: asyncio.Event | None = None
    #: ``(box_id, file_id)`` of every workspace snapshot, in order, and each whole answer.
    snapshots: list[tuple[str, str]] = field(default_factory=list)
    answers: list[WorkspaceSnapshot] = field(default_factory=list)
    #: How many of the next ``snapshot_workspace`` calls are refused.
    fail_snapshot: int = 0
    #: Called inside ``stop_box`` before the box stops, once: the moment a worker is giving a
    #: claim up, for a test to act in.
    on_stop: "Callable[[], Awaitable[None]] | None" = None
    #: oaf-runner#94: every ``begin_input`` M9 made, as ``(box_id, fencing, input_seq, count)``.
    inputs_begun: list[tuple[str, int, int, int]] = field(default_factory=list)
    #: How many of the next ``begin_input`` calls are refused, as an unreachable M10 would be.
    fail_begin_input: int = 0

    async def start_box(self, ctx: TenantContext, spec: BoxSpec) -> Box:
        self.log.mutating("start_box")
        self.log.add("m10", "start_box", spec.run_id)
        self.specs.append(spec)
        if self.gate is not None:
            await self.gate.wait()
        return await self.runner.start_box(ctx, spec)

    async def stop_box(self, ctx: TenantContext, box_id: str, reason: str) -> None:
        self.log.mutating("stop_box")
        self.log.add("m10", "stop_box", box_id)
        hook, self.on_stop = self.on_stop, None
        if hook is not None:
            await hook()
        await self.runner.stop_box(ctx, box_id, reason)

    async def snapshot_workspace(
        self, ctx: TenantContext, box_id: str, fencing: int
    ) -> WorkspaceSnapshot:
        """The kernel fake's snapshot, recorded with the box it came from. ``fail_snapshot``
        refuses the next ones with ``box.snapshot_failed``, as a failed store does."""
        self.log.mutating("snapshot_workspace")
        self.log.add("m10", "snapshot_workspace", box_id)
        if self.fail_snapshot:
            self.fail_snapshot -= 1
            raise ApiError("box.snapshot_failed", status=503)
        answer = await self.runner.snapshot_workspace(ctx, box_id, fencing)
        self.snapshots.append((box_id, answer.file_id))
        self.answers.append(answer)
        return answer

    async def begin_input(
        self, ctx: TenantContext, box_id: str, fencing: int, input_seq: int, model_calls_used: int
    ) -> None:
        """The kernel fake's ``begin_input`` (its box and fencing checks), recorded."""
        self.log.mutating("begin_input")
        self.log.add("m10", "begin_input", box_id)
        if self.fail_begin_input:
            self.fail_begin_input -= 1
            raise ApiError("box.not_found", status=404)
        await self.runner.begin_input(ctx, box_id, fencing, input_seq, model_calls_used)
        self.inputs_begun.append((box_id, fencing, input_seq, model_calls_used))


@dataclass
class RecordingThreads:
    """M06's three thread operations over the kernel's ``FakeThreads``, recorded in the shared log.

    The fake decides ownership from the credential, as M06 does. A ``run`` credential reaches only
    the thread in its own run scope, which the real M06 reads from M01's ``run_scopes``; here it is
    copied from what the M01 fake was told (``identity``), so a run whose scope names no thread, or
    another thread, is refused as it would be in production. ``fail_append`` makes the next
    ``append_turns`` fail as a lost M06 would, after recording the call.
    """

    threads: FakeThreads = field(default_factory=FakeThreads)
    log: CallLog = field(default_factory=CallLog)
    identity: "RecordingIdentity | None" = None
    fail_append: int = 0

    async def open_thread(self, ctx: TenantContext, agent_id: str, thread_key: str) -> str:
        self.log.add("m06", "open_thread", thread_key)
        self.log.mutating("open_thread")
        return await self.threads.open_thread(ctx, agent_id, thread_key)

    async def load_conversation(self, ctx: TenantContext, thread_id: str) -> list[ConversationTurn]:
        self.log.add("m06", "load_conversation", thread_id)
        return await self.threads.load_conversation(ctx, thread_id)

    async def append_turns(
        self, ctx: TenantContext, thread_id: str, run_id: str, turns: list[ConversationTurn]
    ) -> None:
        self.log.add("m06", "append_turns", run_id)
        self.log.mutating("append_turns")
        if self.fail_append:
            self.fail_append -= 1
            raise ApiError("platform.unavailable", status=503)
        if ctx.credential == "run" and self.identity is not None:
            scope = self.identity.scopes.get(ctx.actor.id)
            if scope is not None and scope.thread_id is not None:
                self.threads.bind_run(ctx.tenant_id, ctx.actor.id, scope.thread_id)
        await self.threads.append_turns(ctx, thread_id, run_id, turns)


@dataclass
class RecordingNotifications:
    """M13's ``notify_pending_action`` (Task 5): every call, in order. ``fail`` makes each call
    raise, as an M13 that is down would."""

    sent: list[tuple[str, tuple[str, ...], str, dict[str, str]]] = field(default_factory=list)
    fail: bool = False

    async def notify_pending_action(
        self,
        ctx: TenantContext,
        pending_action_id: str,
        recipient_user_ids: Sequence[str],
        summary_key: str,
        summary_params: dict[str, str],
    ) -> None:
        if self.fail:
            raise ApiError("platform.unavailable", status=503)
        self.sent.append(
            (pending_action_id, tuple(recipient_user_ids), summary_key, dict(summary_params))
        )


class NeverPublished:
    """M06's and M08's ``classify_change`` for a target never published
    (OpenAgenticFramework#597): nothing to classify, no card, as before the change-risk gate."""

    async def classify_change(
        self, ctx: object, target_id: str, operation_id: str, body: dict[str, object]
    ) -> ChangeClass:
        return ChangeClass(elements=[], card=False, ever_published=False, revision=1)


#: Targets no conversation published: what the change-risk gate classifies as "never published".
NEVER_AGENT = "agt_" + "e" * 32
NEVER_WORKFLOW = "wf_" + "e" * 32


def draft_call(tool_id: str) -> dict[str, object]:
    """``args_digest`` and ``proposed_call`` for an assistant tool's call
    (OpenAgenticFramework#597): the change-risk gate classifies a draft edit only from the call the
    box proposes, and refuses one that proposes none. A draft tool names a never-published target;
    a create names none."""
    args: dict[str, object] = {}
    if tool_id.startswith("agents.") and not tool_id.endswith(".create"):
        args = {"agent_id": NEVER_AGENT}
    elif tool_id.startswith("workflows.") and not tool_id.endswith(".create"):
        args = {"workflow_id": NEVER_WORKFLOW}
    return {
        "args_digest": args_digest(args),
        "proposed_call": ProposedCall(schema_version=1, input=args),
    }


@dataclass
class StubGenerations:
    """M05's two release generation reads (OpenAgenticFramework#33, #34), planted by a test.

    ``current`` is ``None`` by default: the installation records no generation, as an api from
    before #33, and every run is written with none.
    """

    stored: dict[str, ReleaseGeneration] = field(default_factory=dict)
    current: str | None = None
    current_asked: int = 0
    #: Raised by ``current_release_generation`` instead of answering: M05 failing to answer.
    failure: ApiError | None = None

    def record(self, generation: str, image: str, *, current: bool = True) -> ReleaseGeneration:
        stored = ReleaseGeneration(
            generation=generation,
            engine_descriptors=(
                EngineDescriptor(engine_id="minimal", version="1", image_digest=image),
            ),
            platform_packages=(),
            recorded_at=datetime(2026, 12, 10, tzinfo=UTC),
        )
        self.stored[generation] = stored
        if current:
            self.current = generation
        return stored

    async def current_release_generation(self, ctx: TenantContext) -> ReleaseGeneration:
        self.current_asked += 1
        if self.failure is not None:
            raise self.failure
        if self.current is None:
            raise ApiError("release.no_current_generation", status=404)
        return self.stored[self.current]

    async def get_release_generation(
        self, ctx: TenantContext, generation: str
    ) -> ReleaseGeneration:
        if generation not in self.stored:
            raise ApiError("platform.internal", status=500)
        return self.stored[generation]
