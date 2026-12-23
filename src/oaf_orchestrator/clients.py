# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The production clients for M9's outward calls: ADR 0020 internal calls, built from settings.

Each class here adapts one kernel internal-call client (``oaf_kernel.internal.internal_client``)
to the narrow protocol of ``oaf_orchestrator.ports`` that the run service and the worker call. The
two shapes differ in the way the mechanism imposes: a port method takes the caller's
``TenantContext`` and plain arguments; a wire operation takes one request model and reads the
credential from the call context. So every method binds ``ctx`` around its call
(``bind_credential``), which is what makes the kernel client forward ``OAF-On-Behalf-Of`` and
``OAF-Source`` for that credential and for no other.

**Idempotency keys are the caller's.** A mutating operation is sent only with a key bound by
``idempotency_key(...)`` around the call, and the kernel client raises ``TypeError`` when none is.
Nothing here mints one: the key must come from durable state the caller holds (the run id and the
claim's generation), so a retry after a lost response sends the same key. ``RunService`` binds the
one for ``record_run_scope`` and ``RunWorker`` the ones for the box and the run end.

M01, M04, M05, M06, M08 and M13 run in ``oaf-api`` and are reached on its internal listener; M10
runs in ``oaf-runner``. All are called with this service's own token, identity ``orchestrator``.
"""

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m01_identity import (
    CURRENT_OPERATION,
    AuthorizeRequest,
    CredentialLiveQuery,
    IdentityInternalV1,
    MembersWithRole,
    RecordRunScope,
    RevokeBrokerTokens,
    RevokeRunCredential,
    RunScope,
    Target,
    TargetRef,
)
from oaf_kernel.contracts.m04_providers import (
    GetProviderRoute,
    GetRunSpend,
    ProviderRoute,
    ProvidersInternalV1,
    RunSpend,
)
from oaf_kernel.contracts.m05_tools import (
    MAX_DESCRIBE_TOOLS,
    CatalogueApprovalViewRequest,
    CatalogueImportView,
    ConnectionInfo,
    CurrentReleaseGenerationQuery,
    DescribedTool,
    DescribeToolsRequest,
    GetConnection,
    GetReleaseGeneration,
    ReleaseGeneration,
    RouteSpec,
    RouteSpecsRequest,
    ToolDescriptor,
    ToolRef,
    ToolsInternalV1,
)
from oaf_kernel.contracts.m06_agents import (
    AgentsInternalV1,
    AgentVersionRef,
    AppendTurnsRequest,
    ApprovalView,
    ChangeClass,
    ConversationTurn,
    CurrentPublishedRequest,
    FrozenAgent,
    GetFrozenRequest,
    GetTestSnapshotRequest,
    HostGrant,
    HostGrantCreate,
    LoadConversationRequest,
    OpenThreadRequest,
)
from oaf_kernel.contracts.m06_agents import ApprovalViewRequest as AgentApprovalViewRequest
from oaf_kernel.contracts.m06_agents import ClassifyChangeRequest as AgentClassifyChangeRequest
from oaf_kernel.contracts.m08_workflows import ApprovalView as WorkflowApprovalView
from oaf_kernel.contracts.m08_workflows import ApprovalViewRequest as WorkflowApprovalViewRequest
from oaf_kernel.contracts.m08_workflows import (
    ClassifyChangeRequest as WorkflowClassifyChangeRequest,
)
from oaf_kernel.contracts.m08_workflows import (
    CurrentPublishedRequest as CurrentPublishedWorkflowRequest,
)
from oaf_kernel.contracts.m08_workflows import (
    FrozenWorkflow,
    WorkflowsInternalV1,
    WorkflowVersionRef,
)
from oaf_kernel.contracts.m08_workflows import GetFrozenRequest as GetFrozenWorkflowRequest
from oaf_kernel.contracts.m08_workflows import GetTestSnapshotRequest as GetWorkflowSnapshotRequest
from oaf_kernel.contracts.m10_runner import (
    BeginInputRequest,
    Box,
    BoxSpec,
    RunnerInternalV1,
    SnapshotWorkspaceRequest,
    StopBoxRequest,
    WorkspaceSnapshot,
)
from oaf_kernel.contracts.m13_observability import (
    NotifyPendingActionRequest,
    ObservabilityInternalV1,
)
from oaf_kernel.contracts.m15_assistant import (
    AssistantDefinition,
    AssistantInternalV1,
    GetAssistantDefinitionRequest,
)
from oaf_kernel.contracts.m18_files import FileMeta, FilesInternalV1, GetFile, GrantRunFiles
from oaf_kernel.db import bind_credential
from oaf_kernel.errors import ApiError
from oaf_kernel.internal import idempotency_key, internal_client

from oaf_orchestrator.settings import Settings

__all__ = [
    "AgentsClient",
    "Clients",
    "IdentityClient",
    "LoggedNotifications",
    "NotificationsClient",
    "ProvidersClient",
    "RunnerClient",
    "ToolsClient",
    "WorkflowsClient",
    "build_clients",
]


class IdentityClient:
    """``ports.Identity`` over M01's internal listener."""

    def __init__(self, client: IdentityInternalV1) -> None:
        self._client = client

    async def authorize(
        self, ctx: TenantContext, action: str, target: Target | None = None
    ) -> None:
        # The public operation being served (``serving_operation``), which M1 needs to judge an
        # ``approval_link``: only approve, reject and the link's own read admit one (R16).
        operation = CURRENT_OPERATION.get()
        with bind_credential(ctx):
            await self._client.authorize(
                AuthorizeRequest(action=action, target=target, operation_id=operation)
            )

    async def record_run_scope(
        self, ctx: TenantContext, run_id: str, scope: RunScope, *, trigger_id: str | None = None
    ) -> None:
        with bind_credential(ctx):
            await self._client.record_run_scope(
                RecordRunScope(run_id=run_id, scope=scope, trigger_id=trigger_id)
            )

    async def revoke_broker_tokens(self, ctx: TenantContext, run_id: str) -> None:
        with bind_credential(ctx):
            await self._client.revoke_broker_tokens(RevokeBrokerTokens(run_id=run_id))

    async def revoke_run_credential(self, ctx: TenantContext) -> None:
        with bind_credential(ctx):
            await self._client.revoke_run_credential(RevokeRunCredential())

    async def is_credential_live(self, ctx: TenantContext) -> bool:
        with bind_credential(ctx):
            return (await self._client.is_credential_live(CredentialLiveQuery())).live

    async def list_members_with_role(self, ctx: TenantContext, roles: list[str]) -> set[str]:
        """M01's ``list_members_with_role`` under ``ctx`` (an assistant run's own credential):
        only that credential's tenant's members. Only the user ids are kept; the contact fields
        the answer also carries are not this module's to hold."""
        with bind_credential(ctx):
            answer = await self._client.list_members_with_role(
                MembersWithRole.model_validate({"roles": roles})
            )
        return {member.user_id for member in answer.members}


class AgentsClient:
    """``ports.Agents`` and ``ports.Threads`` over M06's internal listener.

    The three thread operations forward whichever credential ``ctx`` carries: the starter's at a
    start (``open_thread``, ``load_conversation``, the flush's ``append_turns``), the run's own at
    the run end. M06 decides ownership from it; nothing here names a user.
    """

    def __init__(self, client: AgentsInternalV1) -> None:
        self._client = client

    async def get_frozen(self, ctx: TenantContext, ref: AgentVersionRef) -> FrozenAgent:
        with bind_credential(ctx):
            return (await self._client.get_frozen(GetFrozenRequest(ref=ref))).frozen

    async def current_published(self, ctx: TenantContext, agent_id: str) -> AgentVersionRef:
        with bind_credential(ctx):
            request = CurrentPublishedRequest(agent_id=agent_id)
            return (await self._client.current_published(request)).ref

    async def get_test_snapshot(self, ctx: TenantContext, snapshot_id: str) -> FrozenAgent:
        """M06's ``get_test_snapshot`` (oaf-kernel#170; served by oaf-api's internal listener),
        read with the claim's run credential at every claim of a test run, so a resume runs the
        snapshot the run started on and never a later draft. M06 admits a ``run`` credential for
        that run's own snapshot only, and answers ``agent.version_not_found`` for any other."""
        with bind_credential(ctx):
            request = GetTestSnapshotRequest(snapshot_id=snapshot_id)
            return (await self._client.get_test_snapshot(request)).frozen

    async def approval_view(
        self,
        ctx: TenantContext,
        agent_id: str,
        revision: int,
        *,
        operation_id: str,
        confirmed_target: TargetRef,
    ) -> ApprovalView:
        """M06's ``approval_view`` (oaf-kernel#236), under the creator's credential, carrying the
        operation being served and the confirmed target: oaf-api serves the read inside
        ``serving_confirmed_read`` with them, which is what lets M1 admit it for the assistant's
        run, on that target alone."""
        request = AgentApprovalViewRequest(
            agent_id=agent_id,
            revision=revision,
            operation_id=operation_id,
            confirmed_target=confirmed_target,
        )
        with bind_credential(ctx):
            return (await self._client.approval_view(request)).view

    async def add_host_grant(self, ctx: TenantContext, request: HostGrantCreate) -> HostGrant:
        """M06's ``add_host_grant`` (OpenAgenticFramework#55) under the answering person's
        session. Keyed by the card it answers: M06 stores one grant per agent and host anyway."""
        with bind_credential(ctx), idempotency_key(f"{request.from_run_id}:{request.host}:grant"):
            return await self._client.add_host_grant(request)

    async def classify_change(
        self, ctx: TenantContext, target_id: str, operation_id: str, body: dict[str, Any]
    ) -> ChangeClass:
        """M06's ``classify_change`` (OpenAgenticFramework#597) under the assistant run's own
        credential, for the change-risk gate. A read: no idempotency key."""
        request = AgentClassifyChangeRequest(
            agent_id=target_id, operation_id=operation_id, body=body
        )
        with bind_credential(ctx):
            return (await self._client.classify_change(request)).change

    async def open_thread(self, ctx: TenantContext, agent_id: str, thread_key: str) -> str:
        with bind_credential(ctx):
            request = OpenThreadRequest(agent_id=agent_id, thread_key=thread_key)
            return (await self._client.open_thread(request)).thread_id

    async def load_conversation(self, ctx: TenantContext, thread_id: str) -> list[ConversationTurn]:
        with bind_credential(ctx):
            request = LoadConversationRequest(thread_id=thread_id)
            return (await self._client.load_conversation(request)).turns

    async def append_turns(
        self, ctx: TenantContext, thread_id: str, run_id: str, turns: list[ConversationTurn]
    ) -> None:
        with bind_credential(ctx):
            request = AppendTurnsRequest(thread_id=thread_id, run_id=run_id, turns=turns)
            await self._client.append_turns(request)


class AssistantClient:
    """``ports.AssistantDefinitions`` over M15's internal listener (served by oaf-api; glue#377).
    The claim's own run credential is the one forwarded: M15 answers that run's definition only."""

    def __init__(self, client: AssistantInternalV1) -> None:
        self._client = client

    async def get_assistant_definition(
        self, ctx: TenantContext, run_id: str
    ) -> AssistantDefinition:
        with bind_credential(ctx):
            request = GetAssistantDefinitionRequest(run_id=run_id)
            return (await self._client.get_assistant_definition(request)).definition


class WorkflowsClient:
    """``ports.Workflows`` over M08's internal listener, with the caller's credential (the run's
    own, from the worker and the step-work operations)."""

    def __init__(self, client: WorkflowsInternalV1) -> None:
        self._client = client

    async def get_frozen(self, ctx: TenantContext, ref: WorkflowVersionRef) -> FrozenWorkflow:
        with bind_credential(ctx):
            return (await self._client.get_frozen(GetFrozenWorkflowRequest(ref=ref))).frozen

    async def get_test_snapshot(self, ctx: TenantContext, snapshot_id: str) -> FrozenWorkflow:
        with bind_credential(ctx):
            request = GetWorkflowSnapshotRequest(snapshot_id=snapshot_id)
            return (await self._client.get_test_snapshot(request)).frozen

    async def current_published(self, ctx: TenantContext, workflow_id: str) -> WorkflowVersionRef:
        with bind_credential(ctx):
            request = CurrentPublishedWorkflowRequest(workflow_id=workflow_id)
            return (await self._client.current_published(request)).ref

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
        """M08's ``approval_view`` (oaf-kernel#236), as ``AgentsClient.approval_view``."""
        request = WorkflowApprovalViewRequest(
            workflow_id=workflow_id,
            revision=revision,
            operation_id=operation_id,
            confirmed_target=confirmed_target,
            confirmed_operation_id=confirmed_operation_id,
            request_digest=request_digest,
        )
        with bind_credential(ctx):
            return (await self._client.approval_view(request)).view

    async def classify_change(
        self, ctx: TenantContext, target_id: str, operation_id: str, body: dict[str, Any]
    ) -> ChangeClass:
        """M08's ``classify_change`` (OpenAgenticFramework#597), as ``AgentsClient``'s."""
        request = WorkflowClassifyChangeRequest(
            workflow_id=target_id, operation_id=operation_id, body=body
        )
        with bind_credential(ctx):
            return (await self._client.classify_change(request)).change


class ProvidersClient:
    """``ports.Providers`` over M04's internal listener."""

    def __init__(self, client: ProvidersInternalV1) -> None:
        self._client = client

    async def get_provider_route(self, ctx: TenantContext, provider_id: str) -> ProviderRoute:
        with bind_credential(ctx):
            return await self._client.get_provider_route(GetProviderRoute(provider_id=provider_id))

    async def get_run_spend(self, ctx: TenantContext, run_id: str) -> RunSpend:
        """M04's ``get_run_spend`` (oaf-kernel#170) under the caller's credential: the parent's
        run credential at an awaited child's start, a person's for a run tree's total."""
        with bind_credential(ctx):
            return await self._client.get_run_spend(GetRunSpend(run_id=run_id))


class ToolsClient:
    """``ports.Tools`` and ``ports.ApiCatalogue`` over M05's internal listener; each read runs
    with the caller's own credential."""

    def __init__(self, client: ToolsInternalV1) -> None:
        self._client = client

    async def get_connection(self, ctx: TenantContext, connection_id: str) -> ConnectionInfo:
        with bind_credential(ctx):
            return await self._client.get_connection(GetConnection(connection_id=connection_id))

    async def route_specs(self, ctx: TenantContext, connection_ids: list[str]) -> list[RouteSpec]:
        with bind_credential(ctx):
            request = RouteSpecsRequest(connection_ids=connection_ids)
            return (await self._client.route_specs(request)).routes

    async def describe_tool(self, ctx: TenantContext, ref: ToolRef) -> ToolDescriptor:
        """``ToolsInternalV1.describe_tool`` (oaf-engines#30) under the run's credential: the
        descriptor M9's approval gate and the untrusted marking read. A refusal or an
        unreachable M05 still reaches the gate as an ``ApiError``, and the gate fails closed on it
        (``ledger/gate.py``): every write/act call of that tool waits for a person."""
        with bind_credential(ctx):
            return await self._client.describe_tool(ref)

    async def describe_tools(
        self, ctx: TenantContext, refs: Sequence[ToolRef]
    ) -> list[DescribedTool]:
        """``ToolsInternalV1.describe_tools`` under the run's credential: one call per
        ``MAX_DESCRIBE_TOOLS`` refs, one answer per ref in order. An answer that does not carry
        exactly one entry per ref asked is ``platform.internal``: which entry belongs to which
        ref cannot be told, so none of them is used and the gate reads every pin as unknown."""
        answers: list[DescribedTool] = []
        with bind_credential(ctx):
            for start in range(0, len(refs), MAX_DESCRIBE_TOOLS):
                part = list(refs[start : start + MAX_DESCRIBE_TOOLS])
                answer = await self._client.describe_tools(DescribeToolsRequest(refs=part))
                if len(answer.results) != len(part):
                    raise ApiError("platform.internal", status=500)
                answers.extend(answer.results)
        return answers

    async def current_release_generation(self, ctx: TenantContext) -> ReleaseGeneration:
        """``ToolsInternalV1.current_release_generation`` (OpenAgenticFramework#33) under the
        caller's credential, for ``start_run``."""
        with bind_credential(ctx):
            answer = await self._client.current_release_generation(CurrentReleaseGenerationQuery())
        return ReleaseGeneration.model_validate(answer.model_dump())

    async def get_release_generation(
        self, ctx: TenantContext, generation: str
    ) -> ReleaseGeneration:
        """``ToolsInternalV1.get_release_generation`` under the run's credential, for a claim and
        for ``get_run_pins``."""
        with bind_credential(ctx):
            answer = await self._client.get_release_generation(
                GetReleaseGeneration(generation=generation)
            )
        return ReleaseGeneration.model_validate(answer.model_dump())

    async def catalogue_approval_view(
        self, ctx: TenantContext, request: CatalogueApprovalViewRequest
    ) -> CatalogueImportView:
        """``ToolsInternalV1.catalogue_approval_view`` (OpenAgenticFramework#598) under the
        creating credential: oaf-api serves it inside ``serving_confirmed_read`` with the
        request's ``operation_id`` and ``confirmed_target``."""
        with bind_credential(ctx):
            return await self._client.catalogue_approval_view(request)


class RunnerClient:
    """``ports.Runner`` over M10's internal listener in ``oaf-runner``."""

    def __init__(self, client: RunnerInternalV1) -> None:
        self._client = client

    async def start_box(self, ctx: TenantContext, spec: BoxSpec) -> Box:
        with bind_credential(ctx):
            return await self._client.start_box(spec)

    async def stop_box(self, ctx: TenantContext, box_id: str, reason: str) -> None:
        with bind_credential(ctx):
            await self._client.stop_box(StopBoxRequest(box_id=box_id, reason=reason))

    async def snapshot_workspace(
        self, ctx: TenantContext, box_id: str, fencing: int
    ) -> WorkspaceSnapshot:
        """``RunnerInternalV1.snapshot_workspace`` (oaf-kernel#175) with the claim's run credential.
        Until oaf-runner serves it (oaf-kernel#181) the runner refuses it, and the worker keeps the
        run in its box, as it does for any refused snapshot."""
        with bind_credential(ctx):
            request = SnapshotWorkspaceRequest(box_id=box_id, fencing=fencing)
            return await self._client.snapshot_workspace(request)

    async def begin_input(
        self, ctx: TenantContext, box_id: str, fencing: int, input_seq: int, model_calls_used: int
    ) -> None:
        """``RunnerInternalV1.begin_input`` (oaf-runner#94) with the claim's run credential, from
        this service: M10 admits it only from service ``orchestrator``, never from a box."""
        with bind_credential(ctx):
            request = BeginInputRequest(
                box_id=box_id,
                fencing=fencing,
                input_seq=input_seq,
                model_calls_used=model_calls_used,
            )
            await self._client.begin_input(request)


class FilesClient:
    """``ports.Files`` over M18's internal listener in ``oaf-api``."""

    def __init__(self, client: FilesInternalV1) -> None:
        self._client = client

    async def get_file(self, ctx: TenantContext, file_id: str) -> FileMeta:
        """``FilesInternalV1.get_file`` with the run's own credential: a file of that run only."""
        with bind_credential(ctx):
            return await self._client.get_file(GetFile(file_id=file_id))

    async def grant_run_files(
        self, ctx: TenantContext, run_id: str, file_ids: tuple[str, ...]
    ) -> None:
        """``FilesInternalV1.grant_run_files`` under the starter's own credential (oaf-box#16)."""
        with bind_credential(ctx):
            await self._client.grant_run_files(GrantRunFiles(run_id=run_id, file_ids=file_ids))


logger = logging.getLogger("oaf_orchestrator.notify")


class LoggedNotifications:
    """The unwired stand-in for M13's ``notify_pending_action``: a service or worker built without
    clients (the process's own tests) logs every pending action a human node asks by id, its
    recipient count and the message key, so an ask is never dropped without a trace. No recipient
    id and no text of the action is logged. ``sent`` counts the calls. A process built from
    settings uses ``NotificationsClient``."""

    def __init__(self) -> None:
        self.sent = 0

    async def notify_pending_action(
        self,
        ctx: TenantContext,
        pending_action_id: str,
        recipient_user_ids: Sequence[str],
        summary_key: str,
        summary_params: dict[str, str],
    ) -> None:
        self.sent += 1
        logger.warning(
            "pending action %s: %d recipient(s) to notify (%s); no M13 client is wired",
            pending_action_id,
            len(recipient_user_ids),
            summary_key,
        )


def notify_key(pending_action_id: str) -> str:
    """The idempotency key of one action's notification: the action id, which is durable and is
    sent at most once (``notify.py``), so a retry after a lost response repeats the same key and
    M13 sends nothing twice."""
    return f"{pending_action_id}:notify_pending_action"


class NotificationsClient:
    """``ports.Notifications`` over M13's ``notify_pending_action`` on ``oaf-api``'s internal
    listener (oaf-kernel#231; oaf-api#63).

    Called under the credential of **the run that owns the action**: the worker's claim, or the
    box's run on the step-work door. M13 admits ``run`` only and refuses any other run with
    ``auth.forbidden`` (M1's mint compares the run with M9's binding), so the context handed in is
    forwarded as it is and never swapped for another. The call is made after the creating
    transaction committed (``notify.py``); a refusal or an unreachable M13 raises here and the
    caller logs it by action id, so a failed notification never fails the run."""

    def __init__(self, client: ObservabilityInternalV1) -> None:
        self._client = client

    async def notify_pending_action(
        self,
        ctx: TenantContext,
        pending_action_id: str,
        recipient_user_ids: Sequence[str],
        summary_key: str,
        summary_params: dict[str, str],
    ) -> None:
        request = NotifyPendingActionRequest(
            pending_action_id=pending_action_id,
            recipients=list(recipient_user_ids),
            summary_key=summary_key,
            summary_params=dict(summary_params),
        )
        with bind_credential(ctx), idempotency_key(notify_key(pending_action_id)):
            await self._client.notify_pending_action(request)


@dataclass(frozen=True)
class Clients:
    """The five clients one process uses, and the kernel clients under them to close."""

    identity: IdentityClient
    agents: AgentsClient
    workflows: WorkflowsClient
    providers: ProvidersClient
    tools: ToolsClient
    runner: RunnerClient
    #: M13's ``notify_pending_action`` on oaf-api's internal listener (oaf-kernel#231).
    notifications: NotificationsClient
    #: M15's ``get_assistant_definition`` on oaf-api's internal listener (glue#377).
    assistant: AssistantClient
    #: M18's ``get_file`` on oaf-api's internal listener (OpenAgenticFramework#37).
    files: FilesClient
    _closers: tuple[object, ...]

    async def aclose(self) -> None:
        for closer in self._closers:
            await closer.aclose()  # type: ignore[attr-defined]


def build_clients(settings: Settings) -> Clients:
    """The five clients from settings: ``OAF_API_INTERNAL_URL``, ``OAF_RUNNER_INTERNAL_URL`` and
    this service's token (``OAF_SERVICE_TOKEN_FILE``); ``SettingError`` when the token is
    missing."""
    token = settings.required_service_token()
    # ``internal_client`` takes the contract Protocol itself, which mypy reads as an abstract
    # class; the ignore keeps the client typed as that Protocol rather than as ``Any``.
    api, runner = settings.api_internal_url, settings.runner_internal_url
    m01 = internal_client(IdentityInternalV1, api, token)  # type: ignore[type-abstract]
    m04 = internal_client(ProvidersInternalV1, api, token)  # type: ignore[type-abstract]
    m05 = internal_client(ToolsInternalV1, api, token)  # type: ignore[type-abstract]
    m06 = internal_client(AgentsInternalV1, api, token)  # type: ignore[type-abstract]
    m08 = internal_client(WorkflowsInternalV1, api, token)  # type: ignore[type-abstract]
    m10 = internal_client(RunnerInternalV1, runner, token)  # type: ignore[type-abstract]
    m13 = internal_client(ObservabilityInternalV1, api, token)  # type: ignore[type-abstract]
    m15 = internal_client(AssistantInternalV1, api, token)  # type: ignore[type-abstract]
    m18 = internal_client(FilesInternalV1, api, token)  # type: ignore[type-abstract]
    return Clients(
        identity=IdentityClient(m01),
        agents=AgentsClient(m06),
        workflows=WorkflowsClient(m08),
        providers=ProvidersClient(m04),
        tools=ToolsClient(m05),
        runner=RunnerClient(m10),
        notifications=NotificationsClient(m13),
        assistant=AssistantClient(m15),
        files=FilesClient(m18),
        _closers=(m01, m04, m05, m06, m08, m10, m13, m15, m18),
    )
