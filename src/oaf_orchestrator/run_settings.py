# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Run settings and the operator's run caps (contract M9 ``RunSettingsApi``, section 3).

Four operations, served on both doors (the public routes the gateway forwards, and the internal
declaration's ``get_run_settings``, ``update_run_settings``, ``set_default_run_cap`` and
``set_tenant_run_cap``), each one call of :class:`RunSettingsService`:

* ``getRunSettings`` -- any ``session`` or ``api_key`` of the tenant reads its retention. A tenant
  that never set one is on the default, 30 days.
* ``updateRunSettings`` -- changing it is a workspace setting, so M01 decides it on
  ``tenancy.manage`` (minimum role **admin**). The change recomputes ``retain_until`` of the
  tenant's ended runs from the new period, in the same transaction.
* ``getWebAccess`` and ``updateWebAccess`` (OpenAgenticFramework#55) -- the workspace's web access
  mode, its own table so a client that knows only retention never changes it. Any ``session`` or
  ``api_key`` reads it; a workspace with no row reads ``ask`` (OpenAgenticFramework#176: only a
  workspace created after 0004g, which gave every earlier one an explicit ``listed_only``). Only a
  ``session`` changes it, and M01 decides that on ``tenancy.manage`` as for retention: which sites
  agents reach is a person's decision, signed in, never an API key's. Runs read it at their start.
* ``setDefaultRunCap`` and ``setWorkspaceRunCap`` -- the installation operator only, and only a
  ``session``. Checked twice: here, by asking M01's A46 ``oaf.current_credential_is_operator()``
  about the credential the transaction is scoped to, and again by the tables' own trigger (0003l),
  so a write that bypassed this module is still refused.

**The tenant is the credential's**, as everywhere in M9: the settings statements name no tenant
but ``oaf.current_tenant()``, and the wall on ``run_settings`` keeps each tenant to its own row. The
one exception is ``setWorkspaceRunCap``'s path, the tenant an operator names as the object (ruling
R9); that row is installation scope and its key is the operator's choice, never a filter on the
caller's own data.

**The ranges are the server's refusal, not a schema bound.** Retention 1 to 365 is
``run_settings.retention_out_of_range`` and a cap 1 to 1,000 is ``run_settings.cap_out_of_range``,
both 400 (contract M9 *Phase 2 values*). The public bodies are therefore plain integers: a bound in
the body model would answer 422 ``request.validation`` for a value the contract says is a 400 with
its own code. Booleans and fractions are not integers here (``StrictInt``), and stay 422.
"""

from typing import Annotated

from fastapi import APIRouter, Body, Path, Request
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m09_orchestrator import (
    DEFAULT_ITEM_REFERENCE_THRESHOLD_MB,
    DEFAULT_RETENTION_DAYS,
    ERROR_CODES,
    MAX_ITEM_REFERENCE_THRESHOLD_MB,
    MAX_RUN_CAP,
    RunSettings,
    WebAccessMode,
    WebAccessSettings,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import to_uuid
from pydantic import BaseModel, ConfigDict, StrictInt
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from oaf_orchestrator.db import joined_or_new
from oaf_orchestrator.forwarded import gateway_call
from oaf_orchestrator.ports import Identity
from oaf_orchestrator.web_access import NO_ROW_MODE

__all__ = [
    "MANAGE_ACTION",
    "DefaultRunCapBody",
    "RetentionBody",
    "RunSettingsService",
    "WebAccessBody",
    "WorkspaceRunCapBody",
    "run_settings_router",
]

#: The action M01 decides ``updateRunSettings`` on: a workspace setting, minimum role admin.
MANAGE_ACTION = "tenancy.manage"
RETENTION_MIN, RETENTION_MAX = 1, 365
CAP_MIN = 1

_READERS = frozenset({"session", "api_key"})

_GET = text(
    "SELECT retention_days, item_reference_threshold_mb FROM m09_orchestrator.run_settings "
    "WHERE tenant_id = (SELECT oaf.current_tenant())"
)
# P4S-17's threshold (0003p): kept as it is when the caller does not send one.
_PUT = text(
    "INSERT INTO m09_orchestrator.run_settings "
    "(tenant_id, retention_days, item_reference_threshold_mb) "
    "VALUES ((SELECT oaf.current_tenant()), :days, "
    "COALESCE(CAST(:threshold AS integer), :default)) "
    "ON CONFLICT (tenant_id) DO UPDATE "
    "SET retention_days = EXCLUDED.retention_days, "
    "item_reference_threshold_mb = COALESCE(CAST(:threshold AS integer), "
    "run_settings.item_reference_threshold_mb), updated_at = now() "
    "RETURNING retention_days, item_reference_threshold_mb"
)
# Behind the wall: only the caller's tenant's runs, and only those that have ended.
_RETAIN = text(
    "UPDATE m09_orchestrator.runs SET retain_until = ended_at + make_interval(days => :days) "
    "WHERE ended_at IS NOT NULL"
)
_GET_WEB_ACCESS = text(
    "SELECT mode FROM m09_orchestrator.web_access_settings "
    "WHERE tenant_id = (SELECT oaf.current_tenant())"
)
_PUT_WEB_ACCESS = text(
    "INSERT INTO m09_orchestrator.web_access_settings (tenant_id, mode) "
    "VALUES ((SELECT oaf.current_tenant()), :mode) "
    "ON CONFLICT (tenant_id) DO UPDATE SET mode = EXCLUDED.mode, updated_at = now() "
    "RETURNING mode"
)
_IS_OPERATOR = text("SELECT COALESCE(oaf.current_credential_is_operator(), false)")
_SET_DEFAULT = text(
    "UPDATE m09_orchestrator.run_cap_default SET cap = :cap, updated_at = now() "
    "WHERE id RETURNING cap"
)
_SET_OVERRIDE = text(
    "INSERT INTO m09_orchestrator.run_cap_overrides (tenant_id, cap) "
    "VALUES (CAST(:tenant AS uuid), :cap) "
    "ON CONFLICT (tenant_id) DO UPDATE SET cap = EXCLUDED.cap, updated_at = now() "
    "RETURNING cap"
)


def _error(code: str, **details: object) -> ApiError:
    return ApiError(code, status=ERROR_CODES[code], details=dict(details))


def _forbidden() -> ApiError:
    return ApiError("auth.forbidden", status=403)


def _checked_retention(days: int) -> int:
    if not RETENTION_MIN <= days <= RETENTION_MAX:
        raise _error("run_settings.retention_out_of_range", min=RETENTION_MIN, max=RETENTION_MAX)
    return days


def _checked_cap(cap: int) -> int:
    if not CAP_MIN <= cap <= MAX_RUN_CAP:
        raise _error("run_settings.cap_out_of_range", min=CAP_MIN, max=MAX_RUN_CAP)
    return cap


class RunSettingsService:
    """``RunSettingsApi`` over this module's own schema."""

    def __init__(self, *, engine: AsyncEngine, identity: Identity) -> None:
        self._engine = engine
        self._identity = identity

    async def get_run_settings(self, ctx: TenantContext) -> RunSettings:
        """The tenant's retention days; the default when it never set one."""
        if ctx.credential not in _READERS:
            raise _forbidden()
        async with joined_or_new(self._engine, ctx) as conn:
            row = (await conn.execute(_GET)).one_or_none()
        if row is None:
            return RunSettings(retention_days=DEFAULT_RETENTION_DAYS)
        return RunSettings(
            retention_days=row.retention_days,
            item_reference_threshold_mb=row.item_reference_threshold_mb,
        )

    async def update_run_settings(
        self, ctx: TenantContext, retention_days: int, threshold_mb: int | None = None
    ) -> RunSettings:
        """Change retention, and recompute ``retain_until`` of the tenant's ended runs.

        Kind first, then the role, then the range: a caller who may not change the setting learns
        nothing about which values it accepts.
        """
        if ctx.credential not in _READERS:
            raise _forbidden()
        await self._identity.authorize(ctx, MANAGE_ACTION)
        days = _checked_retention(retention_days)
        if threshold_mb is not None and not 1 <= threshold_mb <= MAX_ITEM_REFERENCE_THRESHOLD_MB:
            # P4S-17: the installation maximum; never ``retention_out_of_range``.
            raise ApiError(
                "request.validation", status=400, details={"field": "item_reference_threshold_mb"}
            )
        async with joined_or_new(self._engine, ctx) as conn:
            stored = (
                await conn.execute(
                    _PUT,
                    {
                        "days": days,
                        "threshold": threshold_mb,
                        "default": DEFAULT_ITEM_REFERENCE_THRESHOLD_MB,
                    },
                )
            ).one()
            await conn.execute(_RETAIN, {"days": stored.retention_days})
        return RunSettings(
            retention_days=stored.retention_days,
            item_reference_threshold_mb=stored.item_reference_threshold_mb,
        )

    async def get_web_access(self, ctx: TenantContext) -> WebAccessSettings:
        """The workspace's web access mode; ``ask`` (``NO_ROW_MODE``) when it has no row."""
        if ctx.credential not in _READERS:
            raise _forbidden()
        async with joined_or_new(self._engine, ctx) as conn:
            mode = (await conn.execute(_GET_WEB_ACCESS)).scalar_one_or_none()
        return WebAccessSettings(mode=NO_ROW_MODE if mode is None else mode)

    async def update_web_access(
        self, ctx: TenantContext, settings: WebAccessSettings
    ) -> WebAccessSettings:
        """Change the mode, for runs started after it. A session, then M01's role, then the write
        (the retention method's order)."""
        if ctx.credential != "session":
            raise _forbidden()
        await self._identity.authorize(ctx, MANAGE_ACTION)
        async with joined_or_new(self._engine, ctx) as conn:
            mode = (await conn.execute(_PUT_WEB_ACCESS, {"mode": settings.mode})).scalar_one()
        return WebAccessSettings(mode=mode)

    async def set_default_run_cap(self, ctx: TenantContext, cap: int) -> int:
        """The installation default per-tenant cap on runs going at once."""
        async with joined_or_new(self._engine, ctx) as conn:
            await _require_operator(conn, ctx)
            value = _checked_cap(cap)
            return int((await conn.execute(_SET_DEFAULT, {"cap": value})).scalar_one())

    async def set_tenant_run_cap(
        self, ctx: TenantContext, workspace_id: str, cap: int | None
    ) -> int | None:
        """The operator's cap for one tenant; ``None`` puts it back on the installation default."""
        async with joined_or_new(self._engine, ctx) as conn:
            await _require_operator(conn, ctx)
            try:
                tenant = to_uuid(workspace_id, "ten")
            except ApiError:
                # A malformed id names no tenant: the contract's answer for that is not_found.
                raise ApiError("tenant.not_found", status=404) from None
            value = None if cap is None else _checked_cap(cap)
            stored = (
                await conn.execute(_SET_OVERRIDE, {"tenant": str(tenant), "cap": value})
            ).scalar_one()
        return None if stored is None else int(stored)


async def _require_operator(conn: AsyncConnection, ctx: TenantContext) -> None:
    """A live operator session, as M01's A46 answers for the credential in scope.

    Asked in the caller's own transaction, so the answer is about the credential the gateway
    forwarded and not about anything the request says. The trigger on the cap tables asks the
    same question again at the write.
    """
    if ctx.credential != "session":
        raise _forbidden()
    try:
        operator = bool((await conn.execute(_IS_OPERATOR)).scalar_one())
    except DBAPIError:
        # Unable to ask is not a yes.
        raise _forbidden() from None
    if not operator:
        raise _forbidden()


# --- the public routes ----------------------------------------------------------------------


class RetentionBody(BaseModel):
    """``getRunSettings`` and ``updateRunSettings``: ``{retention_days,
    item_reference_threshold_mb}`` (the second field phase 4, P4S-17; optional on the way in,
    kept when absent). The retention range is ``run_settings.retention_out_of_range``; the
    threshold's (1 to the installation maximum, 100) is ``request.validation``, both 400."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    retention_days: StrictInt
    item_reference_threshold_mb: StrictInt | None = None


class WebAccessBody(BaseModel):
    """``getWebAccess`` and ``updateWebAccess``: ``{mode}``, one of the four modes, required."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    mode: WebAccessMode


class DefaultRunCapBody(BaseModel):
    """``setDefaultRunCap``: ``{cap}``; the range is a 400."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    cap: StrictInt


class WorkspaceRunCapBody(BaseModel):
    """``setWorkspaceRunCap``: ``{cap | null}``; null is the installation default."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    cap: StrictInt | None


def run_settings_router(*, engine: AsyncEngine, service: RunSettingsService) -> APIRouter:
    """``/v1/settings/runs``, ``/v1/settings/web-access`` and the two operator run-cap routes."""
    router = APIRouter(prefix="/v1", tags=["run-settings"])

    @router.get("/settings/runs", response_model=RetentionBody, operation_id="getRunSettings")
    async def get_run_settings(request: Request) -> RetentionBody:
        async with gateway_call(request, engine) as (_conn, ctx):
            found = await service.get_run_settings(ctx)
        return RetentionBody(
            retention_days=found.retention_days,
            item_reference_threshold_mb=found.item_reference_threshold_mb,
        )

    @router.put("/settings/runs", response_model=RetentionBody, operation_id="updateRunSettings")
    async def update_run_settings(
        request: Request, body: Annotated[RetentionBody, Body()]
    ) -> RetentionBody:
        async with gateway_call(request, engine) as (_conn, ctx):
            stored = await service.update_run_settings(
                ctx, body.retention_days, body.item_reference_threshold_mb
            )
        return RetentionBody(
            retention_days=stored.retention_days,
            item_reference_threshold_mb=stored.item_reference_threshold_mb,
        )

    @router.get("/settings/web-access", response_model=WebAccessBody, operation_id="getWebAccess")
    async def get_web_access(request: Request) -> WebAccessBody:
        async with gateway_call(request, engine) as (_conn, ctx):
            found = await service.get_web_access(ctx)
        return WebAccessBody(mode=found.mode)

    @router.put(
        "/settings/web-access", response_model=WebAccessBody, operation_id="updateWebAccess"
    )
    async def update_web_access(
        request: Request, body: Annotated[WebAccessBody, Body()]
    ) -> WebAccessBody:
        async with gateway_call(request, engine) as (_conn, ctx):
            stored = await service.update_web_access(ctx, WebAccessSettings(mode=body.mode))
        return WebAccessBody(mode=stored.mode)

    @router.put(
        "/operator/run-cap", response_model=DefaultRunCapBody, operation_id="setDefaultRunCap"
    )
    async def set_default_run_cap(
        request: Request, body: Annotated[DefaultRunCapBody, Body()]
    ) -> DefaultRunCapBody:
        async with gateway_call(request, engine) as (_conn, ctx):
            stored = await service.set_default_run_cap(ctx, body.cap)
        return DefaultRunCapBody(cap=stored)

    @router.put(
        "/operator/workspaces/{workspace_id}/run-cap",
        response_model=WorkspaceRunCapBody,
        operation_id="setWorkspaceRunCap",
    )
    async def set_workspace_run_cap(
        request: Request,
        workspace_id: Annotated[str, Path(max_length=80)],
        body: Annotated[WorkspaceRunCapBody, Body()],
    ) -> WorkspaceRunCapBody:
        async with gateway_call(request, engine) as (_conn, ctx):
            stored = await service.set_tenant_run_cap(ctx, workspace_id, body.cap)
        return WorkspaceRunCapBody(cap=stored)

    return router
