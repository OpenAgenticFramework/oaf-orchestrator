# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""An ``assistant_change`` on a catalogue entry binds through M05's view (OpenAgenticFramework#598,
M09 item 1). No database: ``bind_view`` is a call out, made before the transaction."""

from __future__ import annotations

from typing import Any

import pytest
from oaf_kernel.contracts.m05_tools import CatalogueApprovalViewRequest, CatalogueImportView
from oaf_kernel.contracts.m09_orchestrator import ConfirmedCall, ConfirmedCatalogueImport
from oaf_kernel.errors import ApiError

from oaf_orchestrator.pending.assistant_change import BoundView, bind_view

pytestmark = pytest.mark.anyio

CTX: Any = object()
REQUEST = ConfirmedCatalogueImport(operations=("repos/list",), for_target_id="agt_" + "1" * 32)


def _call(operation: str = "importApiFromCatalogue", slug: str = "github") -> ConfirmedCall:
    return ConfirmedCall(
        operation_id=operation, target_kind="api_catalogue_entry", target_id=slug, revision=4
    )


class _M05:
    def __init__(self, error: str | None = None) -> None:
        self.error = error
        self.seen: list[CatalogueApprovalViewRequest] = []

    async def catalogue_approval_view(
        self, ctx: Any, request: CatalogueApprovalViewRequest
    ) -> CatalogueImportView:
        self.seen.append(request)
        if self.error is not None:
            raise ApiError(self.error, status=409)
        return CatalogueImportView(content_hash="d" * 64, diff="card", first_build_eligible=True)


async def test_the_view_is_m05s_and_carries_the_request_and_the_confirmed_target() -> None:
    m05 = _M05()
    bound = await bind_view(None, None, CTX, _call(), catalogue=m05, catalogue_import=REQUEST)
    assert bound == BoundView("d" * 64, "card", True)
    (seen,) = m05.seen
    assert (seen.slug, seen.revision, seen.operations) == ("github", 4, ("repos/list",))
    assert seen.for_target_id == REQUEST.for_target_id and seen.connection_id is None
    assert seen.operation_id == "createPendingAction"
    assert (seen.confirmed_target.kind, seen.confirmed_target.id) == (
        "api_catalogue_entry",
        "github",
    )


@pytest.mark.parametrize(
    ("call", "catalogue", "request_", "code"),
    [
        (_call("publishAgent"), _M05(), REQUEST, "pending_action.kind_not_allowed"),
        (_call(), _M05(), None, "request.validation"),
        (_call(), None, REQUEST, "platform.unavailable"),
        (_call(slug="Not A Slug"), _M05(), REQUEST, "request.validation"),
        (
            _call(),
            _M05("pending_action.changed_since_approval"),
            REQUEST,
            "pending_action.changed_since_approval",
        ),
    ],
    ids=["other-operation", "no-request", "no-m05", "bad-slug", "stale"],
)
async def test_a_catalogue_bind_refuses(
    call: ConfirmedCall, catalogue: _M05 | None, request_: Any, code: str
) -> None:
    with pytest.raises(ApiError) as refused:
        await bind_view(None, None, CTX, call, catalogue=catalogue, catalogue_import=request_)
    assert refused.value.code == code


async def test_an_agent_bind_is_never_first_build_eligible() -> None:
    class _M06:
        async def approval_view(self, *a: Any, **k: Any) -> Any:
            return type("V", (), {"content_hash": "h", "diff": "x"})()

    call = ConfirmedCall(
        operation_id="publishAgent", target_kind="agent", target_id="agt_" + "1" * 32, revision=1
    )
    assert await bind_view(_M06(), None, CTX, call) == BoundView("h", "x", False)
