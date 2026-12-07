# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The public ledger API this process serves (contract M9 section 3; ruling R11).

``beginOperation``, ``completeOperation`` and ``getOperation``: a box's calls with its own run
credential, which ``oaf-api``'s gateway forwards here with the rest of ``/v1/runs…``. The run in
the path must be the credential's own; the service refuses any other with ``auth.forbidden``, so a
box cannot read or write another run's ledger by naming it.
"""

import re
from typing import Annotated

from fastapi import APIRouter, Body, Path, Query, Request
from oaf_kernel.contracts.m09_orchestrator import (
    LedgerDecision,
    LedgerEntry,
    LedgerState,
    ListRunOperationsResponse,
    OperationIntent,
    OperationOutcome,
    ProposedCall,
    ToolPin,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import parse_id
from oaf_kernel.pagination import DEFAULT_LIMIT, MAX_LIMIT, PageParams
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.forwarded import gateway_call
from oaf_orchestrator.ledger.service import OperationLedgerService

__all__ = ["BeginOperationBody", "CompleteOperationBody", "ledger_router"]

_MODEL = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)
#: A key is the 64 hex characters M9 derived; anything else names no entry.
_KEY = r"^[0-9a-f]{64}$"


class BeginOperationBody(BaseModel):
    """``beginOperation``'s body: the intent without its run, which is the path's."""

    model_config = _MODEL

    step_id: str = Field(min_length=1, max_length=200)
    item_index: int = Field(ge=0)
    tool: ToolPin
    fencing: int = Field(ge=1)
    args_digest: str = Field(min_length=1, max_length=200)
    #: The arguments this call is asking to be made with, stored so an approved call survives the
    #: box that proposed it. **Optional**: an engine that does not send it leaves the column
    #: ``NULL`` and behaves exactly as it did before this existed. Typed as the contract's own
    #: ``ProposedCall`` rather than a free mapping, so this body cannot accept a shape the intent
    #: would then refuse.
    proposed_call: ProposedCall | None = None


class CompleteOperationBody(BaseModel):
    """``completeOperation``'s body."""

    model_config = _MODEL

    fencing: int = Field(ge=1)
    outcome: OperationOutcome


def _key(key: str) -> str:
    if re.fullmatch(_KEY, key) is None:
        raise ApiError("request.validation", status=400, details={"field": "key"})
    return key


def ledger_router(*, engine: AsyncEngine, service: OperationLedgerService) -> APIRouter:
    """The ``/v1/runs/{run_id}/operations`` routes, each one call of the service inside the
    gateway's transaction."""
    router = APIRouter(prefix="/v1/runs", tags=["runs"])

    @router.post(
        "/{run_id}/operations", response_model=LedgerDecision, operation_id="beginOperation"
    )
    async def begin_operation(
        request: Request,
        run_id: Annotated[str, Path()],
        body: Annotated[BeginOperationBody, Body()],
    ) -> LedgerDecision:
        # The call travels inside the intent since oaf-kernel#266 declared it, and the intent's
        # own validator refuses one that does not hash to ``args_digest`` -- so a body whose
        # arguments and digest disagree is refused here, before any row is written.
        intent = OperationIntent(run_id=parse_id(run_id, "run"), **body.model_dump())
        async with gateway_call(request, engine) as (_conn, ctx):
            return await service.begin_operation(ctx, intent)

    @router.put(
        "/{run_id}/operations/{key}",
        response_model=LedgerEntry,
        operation_id="completeOperation",
    )
    async def complete_operation(
        request: Request,
        run_id: Annotated[str, Path()],
        key: Annotated[str, Path()],
        body: Annotated[CompleteOperationBody, Body()],
    ) -> LedgerEntry:
        run = parse_id(run_id, "run")
        async with gateway_call(request, engine) as (_conn, ctx):
            return await service.complete_operation(
                ctx, _key(key), body.fencing, body.outcome, run_id=run
            )

    @router.get(
        "/{run_id}/operations",
        response_model=ListRunOperationsResponse,
        operation_id="listRunOperations",
    )
    async def list_run_operations(
        request: Request,
        run_id: Annotated[str, Path()],
        states: Annotated[list[LedgerState] | None, Query()] = None,
        limit: Annotated[int, Query(ge=1, le=MAX_LIMIT)] = DEFAULT_LIMIT,
        cursor: Annotated[str | None, Query()] = None,
    ) -> ListRunOperationsResponse:
        """The rows of the caller's own run, for a box that is resuming it (oaf-kernel#253).

        **This route is the one a resuming box reaches.** The service method and the internal
        contract operation landed first (#132) while this collection path still served ``POST``
        alone, so the list was answered ``request.method_not_allowed`` by this service rather than
        by the gateway in front of it -- ``oaf-api``'s ``app.py`` records that a path under
        ``/v1/runs/`` which nothing declares is still forwarded here. The failing builds and the
        measurement behind that are on oaf-api#570; what this docstring can speak for is the route.

        ``ListRunOperationsResponse`` is the response model rather than ``Page[LedgerEntry]``
        because it carries the kernel's summary-only validator: a page holding a row's ``result`` or
        ``error`` is refused here as well as in the query that selects neither.

        ``states`` is repeated -- ``?states=intended&states=outcome_unknown`` -- since the operation
        takes a set. **Through this door the filter is either absent or non-empty:** an absent
        parameter is unfiltered, and a blank ``?states=`` is refused ``422`` as an invalid state
        rather than read as an empty set. The service does distinguish an empty frozenset, which
        names no states and matches nothing, and that distinction is reachable only in process.
        """
        run = parse_id(run_id, "run")
        async with gateway_call(request, engine) as (_conn, ctx):
            page = await service.list_run_operations(
                ctx,
                run,
                frozenset(states) if states is not None else None,
                PageParams(limit=limit, cursor=cursor),
            )
        return ListRunOperationsResponse(items=page.items, next_cursor=page.next_cursor)

    @router.get(
        "/{run_id}/operations/{key}", response_model=LedgerEntry, operation_id="getOperation"
    )
    async def get_operation(
        request: Request, run_id: Annotated[str, Path()], key: Annotated[str, Path()]
    ) -> LedgerEntry:
        run = parse_id(run_id, "run")
        async with gateway_call(request, engine) as (_conn, ctx):
            return await service.get_operation(ctx, _key(key), run_id=run)

    return router
