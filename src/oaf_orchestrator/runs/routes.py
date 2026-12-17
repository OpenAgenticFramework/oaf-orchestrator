# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The public run API this process serves (contract M9 section 3; ruling R11).

The thin slice's five -- ``startRun``, ``listRuns``, ``getRun``, ``listRunEvents`` and
``appendRunEvents`` -- and phase 2's ``cancelRun``, ``sendRunInput`` and ``listRunInputs``, which
``oaf-api``'s gateway forwards here (oaf-api#367), and phase 4's ``listRunSteps`` (glue#356).

**Every run id is scoped by the caller, never by the path.** The gateway sends its own service
token and the caller's ``OAF-On-Behalf-Of`` (ADR 0020); ``gateway_call`` scopes the transaction to
that credential, and row-level security makes another tenant's run id name nothing: it is
``run.not_found``, exactly as an id that was never issued.

The gateway in ``oaf-api`` routes ``/v1/runs…`` here rather than serving it itself, because the
event stream has to be served by the process that holds it.

**The idempotency key is a header on the public form** and a field on the internal one. The
internal declaration carries it in ``StartRunRequest`` so a service-to-service retry sends the same
key from durable state; a client sends ``Idempotency-Key``, and this module is where the two
spellings meet. Slices 3 and 4 (S30-3) make the header **optional** and give it a replay rule: the
same key from the same caller in the same tenant within 24 hours returns the run it created, and a
different body under it is ``run.idempotency_conflict``. A request without the header is not
deduplicated: it is given a key of its own nobody else can send (``auto.`` and 32 random hex
characters, which the header's pattern admits only if a client copies one, and then only for that
client).

**The broker token is accepted by none of these** (contract M9 section 3). Nothing here looks at a
bearer value at all: the gateway forwards a credential hash, the database says what kind it is,
and ``run`` is the only kind that may append -- a broker token is not a credential this door can
even be reached with.
"""

from datetime import UTC, datetime
from typing import Annotated, Any

from fastapi import APIRouter, Body, Header, Path, Query, Request
from fastapi.responses import StreamingResponse
from oaf_kernel.contracts.m09_orchestrator import (
    IDEMPOTENCY_KEY_PATTERN,
    DefinitionRef,
    EventBatch,
    ParentLink,
    Run,
    RunDefinitionKindFilter,
    RunEventIn,
    RunFilter,
    RunInputAck,
    RunStatus,
    RunSummary,
    StartRunRequest,
    Step,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id, parse_id
from oaf_kernel.pagination import DEFAULT_LIMIT, MAX_LIMIT, Page, PageParams
from oaf_kernel.run_events import parse_cursor
from oaf_kernel.streams import SSE_HEADERS, CredentialLiveness, TokenStreamGuard
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.events.hub import EventHubs
from oaf_orchestrator.events.sse import run_event_stream
from oaf_orchestrator.forwarded import gateway_call
from oaf_orchestrator.runs.service import RunService

__all__ = ["AppendEventsBody", "CancelRunBody", "SendInputBody", "StartRunBody", "run_router"]

_MODEL = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)


class StartRunBody(BaseModel):
    """``startRun``'s body: ``StartRunRequest`` without the key, which is the header."""

    model_config = _MODEL

    definition: DefinitionRef
    input: dict[str, Any] = Field(default_factory=dict)
    test: bool = False
    parent: ParentLink | None = None
    #: Contract M9 section 3's spelling of the same link, which a box sends for its child
    #: (``startRun {…, parent_run_id?, awaited?}``). One spelling per request: both is refused.
    parent_run_id: str | None = None
    awaited: bool | None = None
    thread_key: str | None = None
    conversation_id: str | None = None
    #: S30-3: the input holds outside text. Raises ``untrusted_input_seen`` at insert; a caller can
    #: raise the flag, never lower it.
    untrusted_input: bool = False

    def parent_link(self) -> ParentLink | None:
        """The parent link, from whichever spelling the request used."""
        if self.parent_run_id is None:
            if self.awaited is not None:
                raise ApiError("request.validation", status=400, details={"field": "awaited"})
            return self.parent
        if self.parent is not None:
            raise ApiError("request.validation", status=400, details={"field": "parent_run_id"})
        return ParentLink(
            run_id=self.parent_run_id, awaited=True if self.awaited is None else self.awaited
        )


class CancelRunBody(BaseModel):
    """``cancelRun``'s body: an optional reason, recorded on the run and in its event."""

    model_config = _MODEL

    reason: str | None = Field(default=None, max_length=500)


class SendInputBody(BaseModel):
    """``sendRunInput``'s body."""

    model_config = _MODEL

    payload: dict[str, Any]
    #: P4S-19: resumes a workflow run waiting on exactly this key (phase 4).
    event_key: str | None = Field(default=None, min_length=1, max_length=1000)


class AppendEventsBody(BaseModel):
    """``appendRunEvents``'s body: the claim's generation and the box's events."""

    model_config = _MODEL

    fencing: int = Field(ge=1)
    events: list[RunEventIn]


#: The kinds ``streamRunEvents`` admits (contract M9 section 3). ``delegation`` is refused earlier,
#: by ``forwarded_context``; a ``run`` credential reads its own events with ``listRunEvents``.
_STREAM_KINDS = frozenset({"session", "api_key", "delegation"})


def run_router(
    *,
    engine: AsyncEngine,
    service: RunService,
    hubs: EventHubs | None = None,
    liveness: CredentialLiveness | None = None,
) -> APIRouter:
    """The ``/v1/runs`` routes, each one call of the service inside the gateway's transaction.

    ``hubs`` and ``liveness`` serve ``streamRunEvents``: without them the stream is
    ``platform.unavailable`` rather than a stream that never delivers.
    """
    router = APIRouter(prefix="/v1/runs", tags=["runs"])
    guard = (
        None if liveness is None else TokenStreamGuard(liveness, clock=lambda: datetime.now(UTC))
    )

    @router.post("", response_model=Run, status_code=201, operation_id="startRun")
    async def start_run(
        request: Request,
        body: Annotated[StartRunBody, Body()],
        idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    ) -> Run:
        if idempotency_key is None:
            idempotency_key = "auto." + new_id("run").partition("_")[2]
        elif IDEMPOTENCY_KEY_PATTERN.fullmatch(idempotency_key) is None:
            raise ApiError("request.validation", status=400, details={"header": "Idempotency-Key"})
        async with gateway_call(request, engine) as (_conn, ctx):
            return await service.start_run(
                ctx,
                StartRunRequest(
                    definition=body.definition,
                    input=body.input,
                    test=body.test,
                    parent=body.parent_link(),
                    thread_key=body.thread_key,
                    conversation_id=body.conversation_id,
                    idempotency_key=idempotency_key,
                    untrusted_input=body.untrusted_input,
                ),
            )

    @router.get("", response_model=Page[RunSummary], operation_id="listRuns")
    async def list_runs(
        request: Request,
        agent_id: Annotated[str | None, Query()] = None,
        workflow_id: Annotated[str | None, Query()] = None,
        trigger_id: Annotated[str | None, Query()] = None,
        status: Annotated[RunStatus | None, Query()] = None,
        parent_run_id: Annotated[str | None, Query()] = None,
        started_after: Annotated[AwareDatetime | None, Query()] = None,
        started_before: Annotated[AwareDatetime | None, Query()] = None,
        definition_kind: Annotated[RunDefinitionKindFilter | None, Query()] = None,
        started_by: Annotated[str | None, Query(min_length=1)] = None,
        limit: Annotated[int, Query(ge=1, le=MAX_LIMIT)] = DEFAULT_LIMIT,
        cursor: Annotated[str | None, Query()] = None,
    ) -> Page[RunSummary]:
        filters = RunFilter(
            agent_id=agent_id,
            workflow_id=workflow_id,
            trigger_id=trigger_id,
            status=status,
            parent_run_id=None if parent_run_id is None else parse_id(parent_run_id, "run"),
            started_after=started_after,
            started_before=started_before,
            definition_kind=definition_kind,
            started_by=started_by,
        )
        async with gateway_call(request, engine) as (_conn, ctx):
            return await service.list_runs(ctx, filters, PageParams(limit=limit, cursor=cursor))

    @router.get("/{run_id}", response_model=Run, operation_id="getRun")
    async def get_run(request: Request, run_id: Annotated[str, Path()]) -> Run:
        run = parse_id(run_id, "run")
        async with gateway_call(request, engine) as (_conn, ctx):
            return await service.get_run(ctx, run)

    @router.get("/{run_id}/steps", response_model=Page[Step], operation_id="listRunSteps")
    async def list_run_steps(
        request: Request,
        run_id: Annotated[str, Path()],
        limit: Annotated[int, Query(ge=1, le=MAX_LIMIT)] = DEFAULT_LIMIT,
        cursor: Annotated[str | None, Query()] = None,
    ) -> Page[Step]:
        run = parse_id(run_id, "run")
        async with gateway_call(request, engine) as (_conn, ctx):
            return await service.list_run_steps(ctx, run, PageParams(limit=limit, cursor=cursor))

    @router.post("/{run_id}/cancel", response_model=Run, operation_id="cancelRun")
    async def cancel_run(
        request: Request,
        run_id: Annotated[str, Path()],
        body: Annotated[CancelRunBody | None, Body()] = None,
    ) -> Run:
        run = parse_id(run_id, "run")
        reason = None if body is None else body.reason
        async with gateway_call(request, engine) as (_conn, ctx):
            return await service.cancel_run(ctx, run, reason)

    @router.post(
        "/{run_id}/inputs",
        response_model=RunInputAck,
        status_code=202,
        operation_id="sendRunInput",
    )
    async def send_run_input(
        request: Request,
        run_id: Annotated[str, Path()],
        body: Annotated[SendInputBody, Body()],
    ) -> RunInputAck:
        run = parse_id(run_id, "run")
        async with gateway_call(request, engine) as (_conn, ctx):
            return await service.send_input(ctx, run, body.payload, body.event_key)

    @router.get("/{run_id}/inputs", operation_id="listRunInputs")
    async def list_run_inputs(
        request: Request,
        run_id: Annotated[str, Path()],
        fencing: Annotated[int, Query(ge=1)],
        after_seq: Annotated[int, Query(ge=0)] = 0,
    ) -> dict[str, Any]:
        run = parse_id(run_id, "run")
        async with gateway_call(request, engine) as (_conn, ctx):
            items = await service.list_inputs(ctx, run, fencing, after_seq)
        return {"items": [item.model_dump(mode="json") for item in items]}

    @router.get("/{run_id}/events", response_model=EventBatch, operation_id="listRunEvents")
    async def list_run_events(
        request: Request,
        run_id: Annotated[str, Path()],
        after: Annotated[str | None, Query(description='A position, "<epoch>.<seq>".')] = None,
        limit: Annotated[int, Query(ge=1, le=MAX_LIMIT)] = DEFAULT_LIMIT,
    ) -> EventBatch:
        run = parse_id(run_id, "run")
        # A malformed position is 400 ``run.event_cursor_invalid`` and never a 500: the kernel's
        # parser decides, so this route and the SSE stream cannot disagree about what a position is.
        position = None if after is None else parse_cursor(after)
        async with gateway_call(request, engine) as (_conn, ctx):
            return await service.read_events(ctx, run, position, limit)

    @router.get("/{run_id}/events/stream", operation_id="streamRunEvents")
    async def stream_run_events(
        request: Request,
        run_id: Annotated[str, Path()],
        after: Annotated[str | None, Query(description='A position, "<epoch>.<seq>".')] = None,
        last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
    ) -> StreamingResponse:
        run = parse_id(run_id, "run")
        # ``Last-Event-ID`` wins: it is what a browser sends when it reconnects on its own.
        raw = last_event_id if last_event_id is not None else after
        position = None if raw is None else parse_cursor(raw)
        async with gateway_call(request, engine) as (_conn, ctx):
            if ctx.credential not in _STREAM_KINDS:
                raise ApiError("auth.credential_kind_not_accepted", status=403)
            # ``run.not_found`` for a run outside the caller's tenant, before any stream opens.
            await service.get_run(ctx, run)
        # The gateway's transaction has ended: the stream holds no connection while it waits.
        if hubs is None or guard is None:
            raise ApiError("platform.unavailable", status=503)
        body = await guard.guard(ctx, run_event_stream(hubs, ctx, run, position))
        return StreamingResponse(body, media_type="text/event-stream", headers=dict(SSE_HEADERS))

    @router.post("/{run_id}/events", status_code=201, operation_id="appendRunEvents")
    async def append_run_events(
        request: Request,
        run_id: Annotated[str, Path()],
        body: Annotated[AppendEventsBody, Body()],
    ) -> dict[str, Any]:
        run = parse_id(run_id, "run")
        async with gateway_call(request, engine) as (_conn, ctx):
            stored = await service.append_events(ctx, run, body.fencing, body.events)
        return {"items": [event.model_dump(mode="json") for event in stored]}

    return router
