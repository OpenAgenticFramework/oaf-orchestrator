# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The outward calls M9 makes, as the narrowest protocols that cover them.

Each is a structural subset of the contract Protocol in ``oaf_kernel.contracts``, so the real
internal-call client and the kernel fake both satisfy it without this module importing either. The
point is the narrowing: M9 calls six operations on M01, two on M04, three on M05, seven on M06 and
two on M10, and a reader of this file can see the whole of what it reaches outside itself.

``run_end`` depends on the order of three of them and nothing else (rule 3), which is why
``stop_box`` and the two revocations sit together on one protocol.
"""

from collections.abc import Sequence
from typing import Any, Protocol

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m01_identity import RunScope, Target, TargetRef
from oaf_kernel.contracts.m04_providers import ProviderRoute, RunSpend
from oaf_kernel.contracts.m05_tools import (
    CatalogueApprovalViewRequest,
    CatalogueImportView,
    ConnectionInfo,
    DescribedTool,
    ReleaseGeneration,
    RouteSpec,
    ToolDescriptor,
    ToolRef,
)
from oaf_kernel.contracts.m06_agents import (
    AgentVersionRef,
    ApprovalView,
    ChangeClass,
    ConversationTurn,
    FrozenAgent,
    HostGrant,
    HostGrantCreate,
)
from oaf_kernel.contracts.m08_workflows import ApprovalView as WorkflowApprovalView
from oaf_kernel.contracts.m08_workflows import FrozenWorkflow, WorkflowVersionRef
from oaf_kernel.contracts.m10_runner import Box, BoxSpec, WorkspaceSnapshot
from oaf_kernel.contracts.m15_assistant import AssistantDefinition
from oaf_kernel.contracts.m18_files import FileMeta

__all__ = [
    "ApiCatalogue",
    "Agents",
    "AssistantDefinitions",
    "Files",
    "Identity",
    "Notifications",
    "Providers",
    "Runner",
    "Threads",
    "Tools",
    "Workflows",
]


class Identity(Protocol):
    """M01: the permission check, the run's scope, the two revocations at run end, and the
    liveness check an open event stream repeats every 5 s."""

    async def authorize(
        self, ctx: TenantContext, action: str, target: Target | None = None
    ) -> None:
        """Raises ``auth.forbidden`` (403) when the caller may not take ``action`` (on ``target``,
        which a run credential needs: M1 decides a run's permission from its recorded scope
        against the thing it acts on, and a run with no target is refused)."""
        ...

    async def record_run_scope(
        self, ctx: TenantContext, run_id: str, scope: RunScope, *, trigger_id: str | None = None
    ) -> None:
        """What the run's credential will allow; written before the run is made claimable.
        ``trigger_id``: a triggered start's trigger, which M01 requires under a firing's
        credential and checks against its binding (oaf-kernel#156)."""
        ...

    async def revoke_broker_tokens(self, ctx: TenantContext, run_id: str) -> None:
        """At run end, **before** the run credential: a broker cache must be told to drop the
        grant while the credential that proves whose run it is still resolves (rule 3)."""
        ...

    async def revoke_run_credential(self, ctx: TenantContext) -> None:
        """At run end, last: called with the run's own credential, which it revokes."""
        ...

    async def is_credential_live(self, ctx: TenantContext) -> bool:
        """Whether ``ctx``'s credential is neither revoked nor expired (ADR 0009 point 6): what
        ``streamRunEvents`` re-checks every 5 s through ``TokenStreamGuard``."""
        ...

    async def list_members_with_role(self, ctx: TenantContext, roles: list[str]) -> set[str]:
        """The user ids of ``ctx``'s tenant holding one of ``roles`` now: whether an assistant
        run's user is an admin or owner, who sees every run of the tenant (R20)."""
        ...


class Agents(Protocol):
    """M06: the frozen definition a run is pinned to (phase 3, P3-5b: and the two reads an agent
    run's start and claim add).

    ``get_test_snapshot`` is read at **every** claim of a test run, so a resume never runs a later
    draft; ``current_published`` resolves an agent start that omits its version, once, at queue
    time (Gaps 10, P3S-17).
    """

    async def get_frozen(self, ctx: TenantContext, ref: AgentVersionRef) -> FrozenAgent: ...

    async def get_test_snapshot(self, ctx: TenantContext, snapshot_id: str) -> FrozenAgent: ...

    async def current_published(self, ctx: TenantContext, agent_id: str) -> AgentVersionRef: ...

    async def approval_view(
        self,
        ctx: TenantContext,
        agent_id: str,
        revision: int,
        *,
        operation_id: str,
        confirmed_target: TargetRef,
    ) -> ApprovalView:
        """An ``assistant_change``'s binding (R26, P3-5d): the draft's content hash and the
        platform-rendered diff at ``revision``, refused unless it is the current draft revision.

        ``operation_id`` is the public operation being served (``createPendingAction``) and
        ``confirmed_target`` the one target the action confirms: M1 admits the read for the
        assistant's run only as that operation's named read, on that target (oaf-kernel#236)."""
        ...


class ClassifiesChanges(Protocol):
    """M06's or M08's ``classify_change`` (OpenAgenticFramework#597), asked by the change-risk
    gate under the assistant run's own credential: what a proposed draft edit of ``target_id``
    would change, classified by M09's ``CHANGE_RISK``. Writes nothing."""

    async def classify_change(
        self, ctx: TenantContext, target_id: str, operation_id: str, body: dict[str, Any]
    ) -> ChangeClass: ...


class HostGrants(Protocol):
    """M06's ``add_host_grant`` (OpenAgenticFramework#55): **Always for this agent** on a
    ``host_access`` card, stored under the answering person's session, so M06 decides it on that
    person's edit rights on the agent. Idempotent per (agent, host)."""

    async def add_host_grant(self, ctx: TenantContext, request: HostGrantCreate) -> HostGrant: ...


class AssistantDefinitions(Protocol):
    """M15: an assistant run's definition, read at every claim of that run (glue#377)."""

    async def get_assistant_definition(
        self, ctx: TenantContext, run_id: str
    ) -> AssistantDefinition:
        """``ctx`` is the claimed run's own credential; another run's, or a run that is not an
        assistant run, is refused (``auth.forbidden``, ``assistant.not_assistant_run``)."""
        ...


class Workflows(Protocol):
    """M08: the frozen graph a workflow run is pinned to (phase 4, oaf-orchestrator#9).

    Read with the **run's own** credential at every claim and every step report: its version, or a
    test run's snapshot -- never the workflow's current version, so an in-flight run stays on the
    version it started with.
    """

    async def get_frozen(self, ctx: TenantContext, ref: WorkflowVersionRef) -> FrozenWorkflow: ...

    async def get_test_snapshot(self, ctx: TenantContext, snapshot_id: str) -> FrozenWorkflow: ...

    async def current_published(self, ctx: TenantContext, workflow_id: str) -> WorkflowVersionRef:
        """The workflow's live version, read with a firing's credential at a triggered start
        (oaf-kernel#216): ``workflow.not_found`` when it is not in that tenant,
        ``workflow.not_published`` when it is a draft or stopped."""
        ...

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
        """An ``assistant_change``'s binding when it confirms a workflow call (R26): the draft's
        content hash and M08's node- and edge-level diff at ``revision``;
        ``pending_action.changed_since_approval`` unless it is the current draft revision. The
        same two values as M06's ``approval_view`` cross with it (oaf-kernel#236).

        ``confirmed_operation_id`` and ``request_digest`` are ``confirms``'s, sent only for a
        trigger card (OpenAgenticFramework#657): M08 then renders the live version and the
        direction, and refuses a digest that is not the live version's."""
        ...


class Threads(Protocol):
    """M06's three thread operations, slices 3 and 4 (M06 *Threads in slices 3 and 4*).

    Ownership comes from ``ctx``: the starter's credential for ``open_thread``,
    ``load_conversation`` and a start's flush, the run's own for the worker's ``append_turns``.
    ``open_thread`` and ``append_turns`` are mutating internal calls, sent under a key the caller
    binds; both are idempotent by their own effect, so a retry adds nothing.
    """

    async def open_thread(self, ctx: TenantContext, agent_id: str, thread_key: str) -> str: ...

    async def load_conversation(
        self, ctx: TenantContext, thread_id: str
    ) -> list[ConversationTurn]: ...

    async def append_turns(
        self, ctx: TenantContext, thread_id: str, run_id: str, turns: list[ConversationTurn]
    ) -> None: ...


class Files(Protocol):
    """M18's ``get_file`` on its internal listener (``FilesInternalV1``), under a run's own
    credential: one file of that run, ``file.not_found`` for any other. The worker reads a run's
    files at its end, while the credential is still live, to record them as ``FileRef``s for a
    parent's agent node (OpenAgenticFramework#37)."""

    async def get_file(self, ctx: TenantContext, file_id: str) -> FileMeta: ...

    async def grant_run_files(
        self, ctx: TenantContext, run_id: str, file_ids: tuple[str, ...]
    ) -> None:
        """M18's ``grant_run_files`` under the credential of the person (oaf-box#16) or the
        workflow run (oaf-orchestrator#40) that starts a run: the new run may read these files of
        its input. ``file.not_found`` / ``file.not_uploaded`` refuse them; all or none."""
        ...


class Providers(Protocol):
    """M04: the route the box's broker binds for the run's pinned provider (ruling R22), and a
    run's recorded spend (oaf-kernel#170): what an awaited child's spend cap is taken from at its
    start (P3S-18) and what a run tree's total is summed from."""

    async def get_provider_route(self, ctx: TenantContext, provider_id: str) -> ProviderRoute: ...

    async def get_run_spend(self, ctx: TenantContext, run_id: str) -> RunSpend:
        """The run's recorded calls and total estimated cost; ``usage.run_not_found`` when M04
        holds no record for it (a run that has made no priced or unpriced call yet)."""
        ...


class Tools(Protocol):
    """M05: the bound connection of a run with a ``git`` setting (M09 *Slice 2 additions*).

    Both are read with the **run's own** credential, so M05 answers only for a connection in the
    run's recorded scope (``auth.forbidden`` otherwise), and neither answer holds a secret value:
    a ``ConnectionInfo`` and a ``RouteSpec`` carry the M3 handle, never what it names.
    """

    async def get_connection(self, ctx: TenantContext, connection_id: str) -> ConnectionInfo:
        """The connection's metadata; M9 reads its ``repository`` for the checkout's remote."""
        ...

    async def route_specs(self, ctx: TenantContext, connection_ids: list[str]) -> list[RouteSpec]:
        """One route per template of each connection; M9 reads only the names it binds."""
        ...

    async def describe_tool(self, ctx: TenantContext, ref: ToolRef) -> ToolDescriptor:
        """A pinned tool's descriptor (P3-5d): its effect, idempotency key, reconcile operation,
        connection kind and hosts -- what the one approval gate and the untrusted marking read."""
        ...

    async def describe_tools(
        self, ctx: TenantContext, refs: Sequence[ToolRef]
    ) -> list[DescribedTool]:
        """``describe_tool`` for each ref in one call, one answer per ref in the order given: the
        descriptor, or the code M05 refused that ref with. What the gate reads at every tool call;
        a failure of the whole call is raised, and the gate reads every pin as unknown."""
        ...


class ReleaseGenerations(Protocol):
    """M05's release generation reads (M09 *Amendments (2026-12-09, OpenAgenticFramework#33 and
    #34)*): the generation a run records at ``start_run``, and the one its claims read back."""

    async def current_release_generation(self, ctx: TenantContext) -> ReleaseGeneration:
        """The current generation; ``platform.unavailable`` when none is recorded."""
        ...

    async def get_release_generation(
        self, ctx: TenantContext, generation: str
    ) -> ReleaseGeneration:
        """A stored generation; ``platform.internal`` when it is not stored."""
        ...


class ApiCatalogue(Protocol):
    """M05: the approval view of an assistant's catalogue import (OpenAgenticFramework#598, M09
    item 1), read with the **creating** credential, as M06's and M08's ``approval_view`` are."""

    async def catalogue_approval_view(
        self, ctx: TenantContext, request: CatalogueApprovalViewRequest
    ) -> CatalogueImportView:
        """The content hash the confirmed import must recompute, the card's text, and whether a
        first build's waiver may answer it. A stale revision is
        ``pending_action.changed_since_approval``."""
        ...


class Runner(Protocol):
    """M10: the box's life. M9 never touches a container, a network or the broker itself."""

    async def start_box(self, ctx: TenantContext, spec: BoxSpec) -> Box: ...

    async def stop_box(self, ctx: TenantContext, box_id: str, reason: str) -> None: ...

    async def snapshot_workspace(
        self, ctx: TenantContext, box_id: str, fencing: int
    ) -> WorkspaceSnapshot:
        """Save a long-lived run's workspace to M18 as a file of the run, and answer its file id
        and digest (oaf-kernel#175, M10 *Workspace*). Called with the claim's run credential and
        generation, before ``stop_box``. M10 quiesces the box first."""
        ...

    async def begin_input(
        self, ctx: TenantContext, box_id: str, fencing: int, input_seq: int, model_calls_used: int
    ) -> None:
        """A long-lived run's box started its next input (oaf-runner#94): the broker counts
        ``max_steps`` for ``input_seq`` from ``model_calls_used``, by M10's reopen rule (a greater
        input takes the count, the same input the larger, a smaller one nothing)."""
        ...


class Notifications(Protocol):
    """M13: a pending action a human node created, sent to its recipients' channels (6.13), each
    link carrying its own ``approval_link`` from M01 (R16). Called once per action, after the
    transaction that created it has committed (persist before notify)."""

    async def notify_pending_action(
        self,
        ctx: TenantContext,
        pending_action_id: str,
        recipient_user_ids: Sequence[str],
        summary_key: str,
        summary_params: dict[str, str],
    ) -> None: ...
