# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``OrchestratorInternalV1``: M9's internal listener (ADR 0020, ``/internal/m09/v1/…``).

The adapter serves **every** operation a declared contract names, and refuses to mount one it
cannot find on the implementation. So this class covers the whole declaration. Every operation
the pinned kernel declares is built; one a later kernel adds before it is written raises
``NotImplementedError`` from one place (``_later``) that names the task it is waiting for. A 500 on
an operation nobody has written yet is the right answer -- it is not a refusal a caller should
handle, and declaring it some business error would make an unbuilt operation look like a decision.

**A handler takes its request and nothing else.** The adapter has already opened the call's
transaction, resolved the caller from the **database** and bound that context to the call, so the
caller is read from the binding (``caller()``) rather than passed in. A handler that took a
``TenantContext`` argument would be a handler whose caller could be chosen by whoever called it.

Each method is one line of translation: the declaration's request model in, its response model
out, the service in between. Nothing is decided here.
"""

from typing import NoReturn

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m01_identity import CURRENT_OPERATION
from oaf_kernel.contracts.m09_orchestrator import (
    AnswerPendingActionRequest,
    AnswerPendingActionResponse,
    AppendEventsRequest,
    AppendEventsResponse,
    AskHostRequest,
    AskHostResponse,
    AwaitTriggerResponseRequest,
    AwaitTriggerResponseResponse,
    BeginOperationRequest,
    BeginOperationResponse,
    Cancelled,
    CancelRunRequest,
    CancelRunResponse,
    CancelRunsOfRequest,
    ClaimCurrent,
    ClaimIsCurrentRequest,
    CompleteOperationRequest,
    CompleteOperationResponse,
    ConsumeApprovedActionRequest,
    CreatePendingActionRequest,
    CreatePendingActionResponse,
    Done,
    ExportRunsForTenantRequest,
    GenerationsInUseRequest,
    GenerationsInUseResponse,
    GetOperationRequest,
    GetOperationResponse,
    GetPendingActionRequest,
    GetPendingActionResponse,
    GetRunPinsRequest,
    GetRunPinsResponse,
    GetRunRequest,
    GetRunResponse,
    GetRunSettingsRequest,
    GetRunSettingsResponse,
    GetStepItemsRequest,
    GetStepItemsResponse,
    GetStepWorkRequest,
    GetStepWorkResponse,
    GetTriggeredRunRequest,
    GetTriggeredRunResponse,
    GetWebAccessRequest,
    GetWebAccessResponse,
    ListInputsRequest,
    ListInputsResponse,
    ListPendingActionsRequest,
    ListPendingActionsResponse,
    ListRunOperationsRequest,
    ListRunOperationsResponse,
    ListRunsRequest,
    ListRunsResponse,
    ListRunStepsRequest,
    ListRunStepsResponse,
    QueueHealthRequest,
    QueueHealthResponse,
    ReadEventsRequest,
    ReadEventsResponse,
    ReportBoxStateRequest,
    ReportHostRefusedRequest,
    ReportStepResultRequest,
    RunExportBatch,
    SendInputRequest,
    SendInputResponse,
    SetDefaultRunCapRequest,
    SetTenantRunCapRequest,
    StartRunRequest,
    StartRunResponse,
    StartTriggeredRunRequest,
    StartTriggeredRunResponse,
    UpdateRunSettingsRequest,
    UpdateRunSettingsResponse,
    UpdateWebAccessRequest,
    UpdateWebAccessResponse,
)
from oaf_kernel.db import current_tenant_context
from oaf_kernel.errors import ApiError
from oaf_kernel.internal import current_idempotency_key
from oaf_kernel.pagination import PageParams

from oaf_orchestrator.host_access import HostAccessService
from oaf_orchestrator.ledger import OperationLedgerService
from oaf_orchestrator.pending import PendingActionService
from oaf_orchestrator.run_settings import RunSettingsService
from oaf_orchestrator.runs import RunService

__all__ = ["OrchestratorInternal"]


def _later(operation: str, task: str) -> NoReturn:
    """An operation of this contract that a later task of this repository delivers."""
    raise NotImplementedError(f"m09.{operation} is delivered by {task}")


def caller() -> TenantContext:
    """The context the adapter resolved for this call, from the database.

    Absent only on an operation the declaration marks as taking no credential, which must not
    reach a handler that needs one; refused rather than carried on with, because the alternative
    is a tenant read with no tenant, which answers "empty" and looks like an answer.
    """
    ctx = current_tenant_context.get()
    if ctx is None:
        raise ApiError("auth.unauthenticated", status=401)
    return ctx


class OrchestratorInternal:
    """The internal listener's implementation; ``mount_internal`` serves each method as a route."""

    def __init__(
        self,
        *,
        service: RunService,
        pending: PendingActionService,
        ledger: OperationLedgerService,
        run_settings: RunSettingsService,
        host_access: HostAccessService | None = None,
    ) -> None:
        self._service = service
        self._pending = pending
        self._ledger = ledger
        self._run_settings = run_settings
        self._host_access = host_access

    # --- runs: the slice ----------------------------------------------------------------------

    async def start_run(self, request: StartRunRequest) -> StartRunResponse:
        # The internal door: only oaf-api's modules reach it, so only here is a run credential's
        # test of a draft the assistant's on-behalf-of test run (``RunService.start_run``).
        run = await self._service.start_run(caller(), request, internal=True)
        return StartRunResponse(**run.model_dump())

    async def get_run(self, request: GetRunRequest) -> GetRunResponse:
        run = await self._service.get_run(caller(), request.run_id)
        return GetRunResponse(**run.model_dump())

    async def list_runs(self, request: ListRunsRequest) -> ListRunsResponse:
        page = await self._service.list_runs(
            caller(), request.filters, PageParams(limit=request.limit, cursor=request.cursor)
        )
        return ListRunsResponse(items=page.items, next_cursor=page.next_cursor)

    async def list_run_steps(self, request: ListRunStepsRequest) -> ListRunStepsResponse:
        page = await self._service.list_run_steps(
            caller(), request.run_id, PageParams(limit=request.limit, cursor=request.cursor)
        )
        return ListRunStepsResponse(items=page.items, next_cursor=page.next_cursor)

    async def cancel_runs_of(self, request: CancelRunsOfRequest) -> Cancelled:
        """M06's and M08's "stop" (P3-5b)."""
        count = await self._service.cancel_runs_of(caller(), request.kind, request.id)
        return Cancelled(count=count)

    async def cancel_run(self, request: CancelRunRequest) -> CancelRunResponse:
        run = await self._service.cancel_run(caller(), request.run_id, request.reason)
        return CancelRunResponse(**run.model_dump())

    async def send_input(self, request: SendInputRequest) -> SendInputResponse:
        """A long-lived run's input queue (P3-5c). With an ``event_key`` (phase 4, P4S-19) the input
        is for a workflow run waiting on that event, and resumes it."""
        ack = await self._service.send_input(
            caller(), request.run_id, request.payload, request.event_key
        )
        return SendInputResponse(seq=ack.seq)

    async def list_inputs(self, request: ListInputsRequest) -> ListInputsResponse:
        items = await self._service.list_inputs(
            caller(), request.run_id, request.fencing, request.after_seq
        )
        return ListInputsResponse(items=items)

    # --- events: the slice --------------------------------------------------------------------

    async def append_events(self, request: AppendEventsRequest) -> AppendEventsResponse:
        stored = await self._service.append_events(
            caller(), request.run_id, request.fencing, request.events
        )
        return AppendEventsResponse(items=stored)

    async def read_events(self, request: ReadEventsRequest) -> ReadEventsResponse:
        batch = await self._service.read_events(
            caller(), request.run_id, request.after, request.limit
        )
        return ReadEventsResponse(items=batch.items, reset=batch.reset)

    # --- box reports: the slice ---------------------------------------------------------------

    async def report_box_state(self, request: ReportBoxStateRequest) -> Done:
        await self._service.report_box_state(
            caller(), request.run_id, request.fencing, request.state, request.reason
        )
        return Done()

    async def claim_is_current(self, request: ClaimIsCurrentRequest) -> ClaimCurrent:
        """No credential and no tenant data: a definer keyed on the run row (ADR 0020 point 4)."""
        return ClaimCurrent(
            current=await self._service.claim_is_current(request.run_id, request.fencing)
        )

    async def generations_in_use(
        self, request: GenerationsInUseRequest
    ) -> GenerationsInUseResponse:
        """No credential and no tenant data: the generations live runs name, for M05's
        collection (OpenAgenticFramework#35), through ``oaf.generations_in_use()``."""
        return GenerationsInUseResponse(items=await self._service.generations_in_use())

    async def queue_health(self, request: QueueHealthRequest) -> QueueHealthResponse:
        """No credential and no tenant data: counts across the installation (A30)."""
        health = await self._service.queue_health()
        return QueueHealthResponse(depth=health.depth, oldest_wait_s=health.oldest_wait_s)

    async def export_runs_for_tenant(self, request: ExportRunsForTenantRequest) -> RunExportBatch:
        """M02's owner export, one cursor page per call; the caller follows ``next_cursor``."""
        page = await self._service.export_runs_for_tenant(caller(), request.cursor)
        return RunExportBatch(records=page.items, next_cursor=page.next_cursor)

    async def get_run_pins(self, request: GetRunPinsRequest) -> GetRunPinsResponse:
        """M10's box start and M5's and M18's package checks (oaf-orchestrator#83)."""
        pins = await self._service.get_run_pins(caller(), request.run_id)
        return GetRunPinsResponse(**pins.model_dump())

    # --- step work (phase 4, P4S-18) -----------------------------------------------------------

    async def get_step_work(self, request: GetStepWorkRequest) -> GetStepWorkResponse:
        """The key is the adapter's ``Idempotency-Key`` (the operation is mutating), read from the
        call's context, never from the body."""
        key = current_idempotency_key.get() or ""
        step = await self._service.get_step_work(caller(), request.run_id, request.fencing, key)
        return GetStepWorkResponse(assignment=step)

    async def report_step_result(self, request: ReportStepResultRequest) -> Done:
        await self._service.report_step_result(
            caller(), request.run_id, request.step_id, request.fencing, request.result
        )
        return Done()

    async def get_step_items(self, request: GetStepItemsRequest) -> GetStepItemsResponse:
        """Served inside the operation the caller names (``operation_id``, oaf-kernel#241):
        ``CURRENT_OPERATION`` is set in oaf-api and does not cross into this process, and the
        assistant's run is admitted only while ``previewExpression`` is served. With none, nothing
        is served -- set explicitly, so nothing ambient stands in for it -- which refuses that
        credential and leaves a person's read as it was."""
        token = CURRENT_OPERATION.set(request.operation_id)
        try:
            items = await self._service.get_step_items(
                caller(), request.run_id, request.node_id, request.item_index
            )
        finally:
            CURRENT_OPERATION.reset(token)
        return GetStepItemsResponse(items=items)

    # --- the operation ledger (P2-3b) ---------------------------------------------------------

    async def begin_operation(self, request: BeginOperationRequest) -> BeginOperationResponse:
        decision = await self._ledger.begin_operation(caller(), request.intent)
        return BeginOperationResponse(**decision.model_dump())

    async def complete_operation(
        self, request: CompleteOperationRequest
    ) -> CompleteOperationResponse:
        entry = await self._ledger.complete_operation(
            caller(), request.key, request.fencing, request.outcome
        )
        return CompleteOperationResponse(**entry.model_dump())

    async def get_operation(self, request: GetOperationRequest) -> GetOperationResponse:
        entry = await self._ledger.get_operation(caller(), request.key)
        return GetOperationResponse(**entry.model_dump())

    async def list_run_operations(
        self, request: ListRunOperationsRequest
    ) -> ListRunOperationsResponse:
        """A resuming box's view of the rows its run already holds (oaf-kernel#253).

        The response model refuses a page carrying a ``result`` or an ``error``; the query selects
        neither, so the outside content never leaves the database rather than being fetched and
        dropped here.
        """
        page = await self._ledger.list_run_operations(
            caller(),
            request.run_id,
            request.states,
            PageParams(limit=request.limit, cursor=request.cursor),
        )
        return ListRunOperationsResponse(items=page.items, next_cursor=page.next_cursor)

    # --- pending actions (P2-4) ---------------------------------------------------------------

    async def create_pending_action(
        self, request: CreatePendingActionRequest
    ) -> CreatePendingActionResponse:
        action = await self._pending.create_pending_action(caller(), request.req)
        return CreatePendingActionResponse(**action.model_dump())

    async def get_pending_action(
        self, request: GetPendingActionRequest
    ) -> GetPendingActionResponse:
        action = await self._pending.get_pending_action(caller(), request.action_id)
        return GetPendingActionResponse(**action.model_dump())

    async def list_pending_actions(
        self, request: ListPendingActionsRequest
    ) -> ListPendingActionsResponse:
        page = await self._pending.list_pending_actions(
            caller(), request.filters, PageParams(limit=request.limit, cursor=request.cursor)
        )
        return ListPendingActionsResponse(items=page.items, next_cursor=page.next_cursor)

    async def answer_pending_action(
        self, request: AnswerPendingActionRequest
    ) -> AnswerPendingActionResponse:
        action = await self._pending.answer_pending_action(
            caller(), request.action_id, request.answer
        )
        return AnswerPendingActionResponse(**action.model_dump())

    async def consume_approved_action(self, request: ConsumeApprovedActionRequest) -> Done:
        await self._pending.consume_approved_action(
            caller(), request.action_id, request.call, request.content_hash
        )
        return Done()

    # --- triggered starts, for M11 (oaf-orchestrator#48) ----------------------------------------

    async def start_triggered_run(
        self, request: StartTriggeredRunRequest
    ) -> StartTriggeredRunResponse:
        ref = await self._service.start_triggered_run(
            caller(),
            request.trigger_id,
            request.firing_key,
            request.input,
            request.limits,
            request.run_id,
            request.target,
            request.source_node_id,
        )
        return StartTriggeredRunResponse(run_id=ref.run_id, created=ref.created)

    async def get_triggered_run(self, request: GetTriggeredRunRequest) -> GetTriggeredRunResponse:
        ref = await self._service.get_triggered_run(
            caller(), request.trigger_id, request.firing_key
        )
        return GetTriggeredRunResponse(run=ref)

    async def await_trigger_response(
        self, request: AwaitTriggerResponseRequest
    ) -> AwaitTriggerResponseResponse:
        response = await self._service.await_trigger_response(
            caller(), request.trigger_id, request.run_id, request.timeout_s
        )
        return AwaitTriggerResponseResponse(response=response)

    # --- run settings and the operator's caps (oaf-orchestrator#60) -----------------------------

    async def get_run_settings(self, request: GetRunSettingsRequest) -> GetRunSettingsResponse:
        found = await self._run_settings.get_run_settings(caller())
        return GetRunSettingsResponse(
            retention_days=found.retention_days,
            item_reference_threshold_mb=found.item_reference_threshold_mb,
        )

    async def update_run_settings(
        self, request: UpdateRunSettingsRequest
    ) -> UpdateRunSettingsResponse:
        stored = await self._run_settings.update_run_settings(
            caller(),
            request.settings.retention_days,
            request.settings.item_reference_threshold_mb,
        )
        return UpdateRunSettingsResponse(
            retention_days=stored.retention_days,
            item_reference_threshold_mb=stored.item_reference_threshold_mb,
        )

    async def set_default_run_cap(self, request: SetDefaultRunCapRequest) -> Done:
        await self._run_settings.set_default_run_cap(caller(), request.cap)
        return Done()

    async def set_tenant_run_cap(self, request: SetTenantRunCapRequest) -> Done:
        await self._run_settings.set_tenant_run_cap(caller(), request.workspace_id, request.cap)
        return Done()

    # --- web access (OpenAgenticFramework#55) ---------------------------------------------------

    async def ask_host(self, request: AskHostRequest) -> AskHostResponse:
        return await self._host_access_service().ask_host(
            caller(), request.run_id, request.fencing, request.host
        )

    async def report_host_refused(self, request: ReportHostRefusedRequest) -> Done:
        await self._host_access_service().report_host_refused(
            caller(), request.run_id, request.fencing, request.host
        )
        return Done()

    def _host_access_service(self) -> HostAccessService:
        if self._host_access is None:
            # Built by ``create_internal_app``; only a hand-made instance can lack it.
            _later("ask_host", "a listener built with a host access service")
        return self._host_access

    async def get_web_access(self, request: GetWebAccessRequest) -> GetWebAccessResponse:
        found = await self._run_settings.get_web_access(caller())
        return GetWebAccessResponse(mode=found.mode)

    async def update_web_access(self, request: UpdateWebAccessRequest) -> UpdateWebAccessResponse:
        stored = await self._run_settings.update_web_access(caller(), request.settings)
        return UpdateWebAccessResponse(mode=stored.mode)
