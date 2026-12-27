# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``getStepWork`` and ``reportStepResult`` on the public door (contract M9 section 3; P4S-18).

The workflow box's step executor calls these with its run credential, through ``oaf-api``'s gateway,
which forwards ``/v1/runs…`` here (ruling R11), as it does the ledger's routes. Each is one call of
``RunService`` -- the same methods the internal declaration serves -- inside the gateway's
transaction, so the checks are the service's: the run in the path must be the credential's own
(``auth.forbidden`` otherwise), a stale ``fencing`` is ``run_operation.stale_fencing``, an ended
run ``run.ended``, a report for any step but the one assigned ``run.step_not_found``, and a port
list over the threshold reported inline ``request.validation``.

``getStepWork`` is a ``POST`` with a **required** ``Idempotency-Key`` (P4S-18): a repeat at the same
generation is answered with the same assignment, so the key is what makes the executor's retry safe,
and there is no default to fall back on. Nothing ready for the box is ``204`` with no body.
A box that reads ``StepAssignment.connection_id`` says so with ``Step-Connection: named``; one
started by a version from before that field is answered without it, so its run goes on.
"""

import logging
from typing import Annotated

from fastapi import APIRouter, Body, Header, Path, Request, Response
from fastapi.responses import JSONResponse
from oaf_kernel.contracts.m09_orchestrator import (
    IDEMPOTENCY_KEY_PATTERN,
    STEP_CONNECTION_HEADER,
    STEP_CONNECTION_NAMED,
    StepAssignment,
    StepResult,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import parse_id
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.forwarded import gateway_call
from oaf_orchestrator.notify import deferred
from oaf_orchestrator.runs.service import RunService

__all__ = ["ReportStepResultBody", "StepWorkBody", "step_work_router"]

logger = logging.getLogger(__name__)

_MODEL = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)
#: A step id as the interpreter derives it (``stp_`` and 32 hex, ``frontier.step_id_for``).
_STEP_ID = r"^stp_[0-9a-f]{32}$"


class StepWorkBody(BaseModel):
    """``getStepWork``'s body: the claim's generation."""

    model_config = _MODEL

    fencing: int = Field(ge=1)


class ReportStepResultBody(BaseModel):
    """``reportStepResult``'s body: the claim's generation and the step's result."""

    model_config = _MODEL

    fencing: int = Field(ge=1)
    result: StepResult


def _for_an_older_box(run_id: str, step: StepAssignment) -> Response:
    """``step`` for a box that did not say it reads ``connection_id`` (M09 *Amendments (2026-12-26,
    OpenAgenticFramework#31)*): one started before an upgrade, still at work on its run, whose model
    refuses a key it does not know. Its routes were checked when ``step`` was built. A box that has
    the field refuses this form, so leaving the header out never gets one an unchecked step."""
    logger.info("run %s: a step for a box from before connection_id", run_id)
    return JSONResponse(step.model_dump(mode="json", exclude={"connection_id"}))


def step_work_router(*, engine: AsyncEngine, service: RunService) -> APIRouter:
    router = APIRouter(prefix="/v1/runs", tags=["runs"])

    @router.post(
        "/{run_id}/step-work",
        response_model=StepAssignment,
        operation_id="getStepWork",
        responses={204: {"description": "Nothing is ready for the box."}},
    )
    async def get_step_work(
        request: Request,
        run_id: Annotated[str, Path()],
        body: Annotated[StepWorkBody, Body()],
        idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
        connection: Annotated[str | None, Header(alias=STEP_CONNECTION_HEADER)] = None,
    ) -> StepAssignment | Response:
        run = parse_id(run_id, "run")
        if idempotency_key is None or IDEMPOTENCY_KEY_PATTERN.fullmatch(idempotency_key) is None:
            raise ApiError("request.validation", status=400, details={"header": "Idempotency-Key"})
        with deferred() as notices:
            async with gateway_call(request, engine) as (_conn, ctx):
                step = await service.get_step_work(ctx, run, body.fencing, idempotency_key)
        # The gateway's transaction has committed: the actions it created can be sent now.
        await service.notify_committed(notices)
        if step is None:
            return Response(status_code=204)
        if connection != STEP_CONNECTION_NAMED:
            return _for_an_older_box(run, step)
        return step

    @router.post(
        "/{run_id}/steps/{step_id}/result",
        status_code=204,
        response_class=Response,
        operation_id="reportStepResult",
    )
    async def report_step_result(
        request: Request,
        run_id: Annotated[str, Path()],
        step_id: Annotated[str, Path(pattern=_STEP_ID)],
        body: Annotated[ReportStepResultBody, Body()],
    ) -> Response:
        run = parse_id(run_id, "run")
        with deferred() as notices:
            async with gateway_call(request, engine) as (_conn, ctx):
                await service.report_step_result(ctx, run, step_id, body.fencing, body.result)
        await service.notify_committed(notices)
        return Response(status_code=204)

    return router
