# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The two harnesses the slice's suite runs against: in process, and over the public API.

The HTTP one is the interesting half. It builds the app this repository ships, signs every request
as the gateway (ruling R11: the gateway is the only caller either door admits) and forwards the
caller's credential in the two headers the gateway uses. It then turns a non-2xx answer back into
an ``ApiError`` with the body's own code and the response's status, so one suite covers both ways
of reaching the same operation -- including that the status the route answers with is the status
the contract gives that code.
"""

from typing import Any

import psycopg
from httpx import ASGITransport, AsyncClient
from oaf_kernel.contracts.m09_orchestrator import (
    EventBatch,
    PendingAction,
    PendingActionAnswer,
    PendingActionCreate,
    PendingActionFilter,
    Run,
    RunEventIn,
    RunFilter,
    RunInput,
    RunInputAck,
    RunSummary,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.pagination import Page, PageParams
from oaf_kernel.run_events import RunEvent, parse_cursor
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.pending import PendingActionService
from oaf_orchestrator.runs.service import RunService
from tests.db.support import AGENT_ID, start_request
from tests.dbfixtures import Credential, Rows

__all__ = ["HttpHarness", "InProcessHarness"]


class _Common:
    """What both harnesses share: planting a run credential and setting a generation.

    Both reach the database directly, as the superuser, because both are **test** steps and not
    operations of the contract: a claim would mint the credential and raise the generation, and
    the slice's claim path is exercised in ``tests/db/test_claim.py`` rather than here.
    """

    def __init__(self, rows: Rows, su: psycopg.Connection) -> None:
        self._rows = rows
        self._su = su

    async def run_credential_for(self, run_id: str, tenant_id: str) -> Credential:
        return self._rows.run_credential_for(run_id, tenant_id)

    async def set_fencing(self, run_id: str, fencing: int) -> None:
        self._su.execute(
            "UPDATE m09_orchestrator.runs SET status = 'running', fencing = %s, "
            "lease_expires_at = now() + interval '30 seconds' WHERE id = %s",
            (fencing, run_id.partition("_")[2]),
        )


class InProcessHarness(_Common):
    """The service, called directly, as another process in this repository calls it."""

    kind = "in_process"

    def __init__(
        self,
        service: RunService,
        pending: PendingActionService,
        rows: Rows,
        su: psycopg.Connection,
    ) -> None:
        super().__init__(rows, su)
        self._service = service
        self._pending = pending

    async def start_run(
        self,
        caller: Credential,
        *,
        key: str,
        version: int = 1,
        thread_key: str | None = None,
        message: str | None = None,
        untrusted_input: bool = False,
    ) -> Run:
        return await self._service.start_run(
            caller.context(),
            start_request(
                key=key,
                version=version,
                thread_key=thread_key,
                message=message,
                untrusted_input=untrusted_input,
            ),
        )

    async def get_run(self, caller: Credential, run_id: str) -> Run:
        return await self._service.get_run(caller.context(), run_id)

    async def list_runs(self, caller: Credential, **filters: Any) -> Page[RunSummary]:
        return await self._service.list_runs(
            caller.context(), RunFilter(**filters), PageParams(limit=50)
        )

    async def list_events(
        self, caller: Credential, run_id: str, *, after: str | None = None, limit: int = 50
    ) -> EventBatch:
        # The route parses the position; in process the caller holds one already, so the same
        # parser is used here rather than a second reading of what a position is.
        position = None if after is None else parse_cursor(after)
        return await self._service.read_events(caller.context(), run_id, position, limit)

    async def append_events(
        self, caller: Credential, run_id: str, fencing: int, events: list[RunEventIn]
    ) -> list[RunEvent]:
        return await self._service.append_events(caller.context(), run_id, fencing, events)

    async def cancel_run(self, caller: Credential, run_id: str, reason: str | None = None) -> Run:
        return await self._service.cancel_run(caller.context(), run_id, reason)

    async def send_input(
        self, caller: Credential, run_id: str, payload: dict[str, Any]
    ) -> RunInputAck:
        return await self._service.send_input(caller.context(), run_id, payload)

    async def list_inputs(
        self, caller: Credential, run_id: str, fencing: int, after_seq: int = 0
    ) -> list[RunInput]:
        return await self._service.list_inputs(caller.context(), run_id, fencing, after_seq)

    async def create_pending_action(
        self, caller: Credential, req: PendingActionCreate
    ) -> PendingAction:
        return await self._pending.create_pending_action(caller.context(), req)

    async def get_pending_action(self, caller: Credential, action_id: str) -> PendingAction:
        return await self._pending.get_pending_action(caller.context(), action_id)

    async def list_pending_actions(self, caller: Credential, **filters: Any) -> Page[PendingAction]:
        return await self._pending.list_pending_actions(
            caller.context(), PendingActionFilter(**filters), PageParams(limit=50)
        )

    async def answer(
        self, caller: Credential, action_id: str, decision: str, comment: str | None = None
    ) -> PendingAction:
        answer = PendingActionAnswer.model_validate({"decision": decision, "comment": comment})
        return await self._pending.answer_pending_action(caller.context(), action_id, answer)


class HttpHarness(_Common):
    """The public API, over the app this repository ships, signed as the gateway."""

    kind = "http"

    def __init__(
        self,
        engine: AsyncEngine,
        service: RunService,
        rows: Rows,
        su: psycopg.Connection,
        pending: PendingActionService | None = None,
    ) -> None:
        super().__init__(rows, su)
        from oaf_orchestrator.app import create_app
        from oaf_orchestrator.settings import Settings

        self._app = create_app(Settings(), engine=engine, service=service, pending=pending)
        self._token = rows.service("api")

    def _client(self) -> AsyncClient:
        return AsyncClient(transport=ASGITransport(app=self._app), base_url="http://orchestrator")

    def _headers(self, caller: Credential, **extra: str) -> dict[str, str]:
        return {"Authorization": f"Service {self._token}", **caller.behalf(), **extra}

    async def _call(
        self, method: str, path: str, caller: Credential, **kwargs: Any
    ) -> dict[str, Any]:
        headers = self._headers(caller, **kwargs.pop("extra_headers", {}))
        async with self._client() as client:
            response = await client.request(method, path, headers=headers, **kwargs)
        if response.status_code >= 400:
            body = response.json().get("error", {})
            # The body's own code and the response's status, so the suite's assertion is about
            # what a client actually sees and not about what the service raised.
            raise ApiError(
                body.get("code", "platform.internal"),
                status=response.status_code,
                details=body.get("details", {}),
            )
        return dict(response.json())

    async def start_run(
        self,
        caller: Credential,
        *,
        key: str | None,
        version: int = 1,
        thread_key: str | None = None,
        message: str | None = None,
        untrusted_input: bool = False,
    ) -> Run:
        """``key=None`` sends no ``Idempotency-Key`` header at all (S30-3: optional)."""
        request = start_request(key=key or "unused", version=version, message=message)
        body_json: dict[str, Any] = {
            "definition": {"kind": "agent", "id": AGENT_ID, "version": version},
            "input": request.input,
        }
        if thread_key is not None:
            body_json["thread_key"] = thread_key
        if untrusted_input:
            body_json["untrusted_input"] = True
        body = await self._call(
            "POST",
            "/v1/runs",
            caller,
            json=body_json,
            extra_headers={} if key is None else {"Idempotency-Key": key},
        )
        return Run.model_validate(body)

    async def get_run(self, caller: Credential, run_id: str) -> Run:
        return Run.model_validate(await self._call("GET", f"/v1/runs/{run_id}", caller))

    async def list_runs(self, caller: Credential, **filters: Any) -> Page[RunSummary]:
        params = {name: value for name, value in filters.items() if value is not None}
        body = await self._call("GET", "/v1/runs", caller, params=params)
        return Page[RunSummary].model_validate(body)

    async def list_events(
        self, caller: Credential, run_id: str, *, after: str | None = None, limit: int = 50
    ) -> EventBatch:
        params: dict[str, Any] = {"limit": limit}
        if after is not None:
            params["after"] = after
        body = await self._call("GET", f"/v1/runs/{run_id}/events", caller, params=params)
        return EventBatch.model_validate(body)

    async def append_events(
        self, caller: Credential, run_id: str, fencing: int, events: list[RunEventIn]
    ) -> list[RunEvent]:
        body = await self._call(
            "POST",
            f"/v1/runs/{run_id}/events",
            caller,
            json={
                "fencing": fencing,
                "events": [event.model_dump(mode="json") for event in events],
            },
        )
        return [RunEvent.model_validate(item) for item in body["items"]]

    async def cancel_run(self, caller: Credential, run_id: str, reason: str | None = None) -> Run:
        kwargs: dict[str, Any] = {} if reason is None else {"json": {"reason": reason}}
        return Run.model_validate(
            await self._call("POST", f"/v1/runs/{run_id}/cancel", caller, **kwargs)
        )

    async def send_input(
        self, caller: Credential, run_id: str, payload: dict[str, Any]
    ) -> RunInputAck:
        body = await self._call(
            "POST", f"/v1/runs/{run_id}/inputs", caller, json={"payload": payload}
        )
        return RunInputAck.model_validate(body)

    async def list_inputs(
        self, caller: Credential, run_id: str, fencing: int, after_seq: int = 0
    ) -> list[RunInput]:
        body = await self._call(
            "GET",
            f"/v1/runs/{run_id}/inputs",
            caller,
            params={"fencing": fencing, "after_seq": after_seq},
        )
        return [RunInput.model_validate(item) for item in body["items"]]

    async def create_pending_action(
        self, caller: Credential, req: PendingActionCreate
    ) -> PendingAction:
        body = await self._call(
            "POST",
            "/v1/pending-actions",
            caller,
            json=req.model_dump(mode="json", exclude_none=True),
        )
        return PendingAction.model_validate(body)

    async def get_pending_action(self, caller: Credential, action_id: str) -> PendingAction:
        body = await self._call("GET", f"/v1/pending-actions/{action_id}", caller)
        return PendingAction.model_validate(body)

    async def list_pending_actions(self, caller: Credential, **filters: Any) -> Page[PendingAction]:
        params = {name: value for name, value in filters.items() if value is not None}
        body = await self._call("GET", "/v1/pending-actions", caller, params=params)
        return Page[PendingAction].model_validate(body)

    async def answer(
        self, caller: Credential, action_id: str, decision: str, comment: str | None = None
    ) -> PendingAction:
        kwargs: dict[str, Any] = {} if comment is None else {"json": {"comment": comment}}
        body = await self._call(
            "POST", f"/v1/pending-actions/{action_id}/{decision}", caller, **kwargs
        )
        return PendingAction.model_validate(body)
