# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The internal ``start_run`` handler tells the service which door it came through
(OpenAgenticFramework#76).

Only oaf-api's modules reach the internal listener, so only there is a ``run`` credential's test of
a draft the assistant's on-behalf-of test run that M06 forwards with its approval. What the service
decides with it is tested on the database (``tests/db/agent_runs/test_assistant.py``); this is the
one line of translation between them.
"""

from typing import Any, cast

import pytest
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, StartRunRequest
from oaf_kernel.db import current_tenant_context

from oaf_orchestrator.internal_api import OrchestratorInternal
from tests.support import run_context_for


class _Reached(Exception):
    """The service was reached; the test needs nothing it would have returned."""


class _Service:
    def __init__(self) -> None:
        self.doors: list[bool] = []

    async def start_run(self, ctx: Any, req: StartRunRequest, *, internal: bool = False) -> Any:
        self.doors.append(internal)
        raise _Reached


async def test_the_internal_start_run_says_it_is_the_internal_door() -> None:
    service = _Service()
    none = cast(Any, None)
    internal = OrchestratorInternal(
        service=cast(Any, service), pending=none, ledger=none, run_settings=none
    )
    request = StartRunRequest(
        definition=DefinitionRef(kind="agent", id="agt_" + "1" * 32, test_snapshot_id="snp_x"),
        input={"message": "try it"},
        test=True,
        idempotency_key="agent-test-run:snp_x",
    )
    token = current_tenant_context.set(run_context_for("run_" + "a" * 32))
    try:
        with pytest.raises(_Reached):
            await internal.start_run(request)
    finally:
        current_tenant_context.reset(token)
    assert service.doors == [True]
