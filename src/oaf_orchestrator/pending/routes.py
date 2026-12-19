# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The public pending-action API this process serves (contract M9 section 3; ruling R11).

``createPendingAction``, ``listPendingActions``, ``getPendingAction``, ``approvePendingAction``,
``rejectPendingAction`` and phase 4's ``submitPendingActionForm``, which ``oaf-api``'s gateway
forwards here (oaf-api#367). A chat or email ``approval_link`` reaches only the read and the two
answers (R16); the submit is a person's.

**Every action id is scoped by the caller, never by the path.** ``gateway_call`` scopes the
transaction to the forwarded credential (``OAF-On-Behalf-Of``), and row-level security makes
another tenant's action id name nothing: it is ``pending_action.not_found``, exactly as an id that
was never issued.
"""

from typing import Annotated, Any

from fastapi import APIRouter, Body, Path, Query, Request
from oaf_kernel.contracts.m09_orchestrator import (
    HostScope,
    PendingAction,
    PendingActionAnswer,
    PendingActionCreate,
    PendingActionFilter,
    PendingActionKind,
    PendingActionStatus,
)
from oaf_kernel.ids import parse_id
from oaf_kernel.pagination import DEFAULT_LIMIT, MAX_LIMIT, Page, PageParams
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.forwarded import gateway_call
from oaf_orchestrator.pending.service import PendingActionService

__all__ = [
    "PendingActionApproval",
    "PendingActionComment",
    "PendingActionSubmit",
    "pending_action_router",
]


class PendingActionComment(BaseModel):
    """``approvePendingAction`` and ``rejectPendingAction``'s body: ``{comment?}``."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    comment: str | None = Field(default=None, max_length=2000)


class PendingActionApproval(BaseModel):
    """``approvePendingAction``'s body: ``{comment?, host_scope?}``. ``host_scope`` only when
    allowing a site (OpenAgenticFramework#55): ``once`` for this run, ``always`` saves the site on
    the agent. Its own model, so reject never takes it."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    comment: str | None = Field(default=None, max_length=2000)
    host_scope: HostScope | None = None


class PendingActionSubmit(BaseModel):
    """``submitPendingActionForm``'s body: ``{values, comment?}``."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    values: dict[str, Any]
    comment: str | None = Field(default=None, max_length=2000)


def pending_action_router(*, engine: AsyncEngine, service: PendingActionService) -> APIRouter:
    """The ``/v1/pending-actions`` routes, each one call of the service in the gateway's
    transaction."""
    router = APIRouter(prefix="/v1/pending-actions", tags=["pending-actions"])

    @router.post(
        "", response_model=PendingAction, status_code=201, operation_id="createPendingAction"
    )
    async def create_pending_action(
        request: Request, body: Annotated[PendingActionCreate, Body()]
    ) -> PendingAction:
        if body.run_id is not None:
            parse_id(body.run_id, "run")
        async with gateway_call(request, engine) as (_conn, ctx):
            return await service.create_pending_action(ctx, body)

    @router.get("", response_model=Page[PendingAction], operation_id="listPendingActions")
    async def list_pending_actions(
        request: Request,
        status: Annotated[PendingActionStatus | None, Query()] = None,
        kind: Annotated[PendingActionKind | None, Query()] = None,
        run_id: Annotated[str | None, Query()] = None,
        limit: Annotated[int, Query(ge=1, le=MAX_LIMIT)] = DEFAULT_LIMIT,
        cursor: Annotated[str | None, Query()] = None,
    ) -> Page[PendingAction]:
        filters = PendingActionFilter(
            status=status,
            kind=kind,
            run_id=None if run_id is None else parse_id(run_id, "run"),
        )
        async with gateway_call(request, engine) as (_conn, ctx):
            return await service.list_pending_actions(
                ctx, filters, PageParams(limit=limit, cursor=cursor)
            )

    @router.get("/{action_id}", response_model=PendingAction, operation_id="getPendingAction")
    async def get_pending_action(
        request: Request, action_id: Annotated[str, Path()]
    ) -> PendingAction:
        action = parse_id(action_id, "pact")
        async with gateway_call(request, engine, admits_approval_link=True) as (_conn, ctx):
            return await service.get_pending_action(ctx, action)

    async def _answer(
        request: Request, action_id: str, answer: PendingActionAnswer, *, link: bool = True
    ) -> PendingAction:
        action = parse_id(action_id, "pact")
        async with gateway_call(request, engine, admits_approval_link=link) as (_conn, ctx):
            return await service.answer_pending_action(ctx, action, answer)

    def _decided(
        decision: str, body: PendingActionComment | PendingActionApproval | None
    ) -> PendingActionAnswer:
        answer: dict[str, object] = {
            "decision": decision,
            "comment": None if body is None else body.comment,
        }
        if isinstance(body, PendingActionApproval) and body.host_scope is not None:
            answer["host_scope"] = body.host_scope
        return PendingActionAnswer.model_validate(answer)

    @router.post(
        "/{action_id}/approve", response_model=PendingAction, operation_id="approvePendingAction"
    )
    async def approve_pending_action(
        request: Request,
        action_id: Annotated[str, Path()],
        body: Annotated[PendingActionApproval | None, Body()] = None,
    ) -> PendingAction:
        return await _answer(request, action_id, _decided("approve", body))

    @router.post(
        "/{action_id}/reject", response_model=PendingAction, operation_id="rejectPendingAction"
    )
    async def reject_pending_action(
        request: Request,
        action_id: Annotated[str, Path()],
        body: Annotated[PendingActionComment | None, Body()] = None,
    ) -> PendingAction:
        return await _answer(request, action_id, _decided("reject", body))

    @router.post(
        "/{action_id}/submit",
        response_model=PendingAction,
        operation_id="submitPendingActionForm",
    )
    async def submit_pending_action_form(
        request: Request,
        action_id: Annotated[str, Path()],
        body: Annotated[PendingActionSubmit, Body()],
    ) -> PendingAction:
        answer = PendingActionAnswer(
            decision="submit", comment=body.comment, form_values=dict(body.values)
        )
        # A person's answer only: R16 admits a link for approve and reject alone.
        return await _answer(request, action_id, answer, link=False)

    return router
