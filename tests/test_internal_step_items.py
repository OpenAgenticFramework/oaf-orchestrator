# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The internal ``get_step_items`` handler serves the operation its caller names (oaf-kernel#241).

``CURRENT_OPERATION`` is set in oaf-api and does not cross into this process, so the request
carries it. What the service decides under it is tested on the database
(``tests/db/agent_runs/test_assistant.py``); this is the one line of translation between them.
"""

from typing import Any, cast

from oaf_kernel.contracts.m01_identity import CURRENT_OPERATION, serving_operation
from oaf_kernel.contracts.m09_orchestrator import GetStepItemsRequest
from oaf_kernel.db import current_tenant_context

from oaf_orchestrator.internal_api import OrchestratorInternal
from tests.support import run_context_for


class _Service:
    """Records the operation being served when the service is reached."""

    def __init__(self) -> None:
        self.served: list[str | None] = []

    async def get_step_items(
        self, ctx: Any, run_id: str, node_id: str, item_index: int | None
    ) -> list[dict[str, Any]]:
        self.served.append(CURRENT_OPERATION.get())
        return [{"n": 1}]


def _internal(service: _Service) -> OrchestratorInternal:
    none = cast(Any, None)
    return OrchestratorInternal(
        service=cast(Any, service), pending=none, ledger=none, run_settings=none
    )


async def test_get_step_items_is_served_inside_the_named_operation() -> None:
    service = _Service()
    internal = _internal(service)
    token = current_tenant_context.set(run_context_for("run_" + "a" * 32))
    try:
        named = GetStepItemsRequest(
            run_id="run_x", node_id="n", item_index=None, operation_id="previewExpression"
        )
        assert (await internal.get_step_items(named)).items == [{"n": 1}]
        # None named (a caller on an earlier kernel): nothing is served, even where an operation
        # was ambient when the handler ran.
        with serving_operation("previewExpression"):
            bare = GetStepItemsRequest(run_id="run_x", node_id="n", item_index=None)
            await internal.get_step_items(bare)
    finally:
        current_tenant_context.reset(token)
    assert service.served == ["previewExpression", None]
