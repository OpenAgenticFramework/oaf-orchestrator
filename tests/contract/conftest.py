# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The suite's fixtures: one caller, and the harness the suite is parameterised over."""

import psycopg
import pytest
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.pending import PendingActionService
from tests.contract.harnesses import HttpHarness, InProcessHarness
from tests.contract.suite import MEMORY_VERSION
from tests.db.support import AGENT_ID, wiring
from tests.db.test_children import links, tree  # noqa: F401  (fixtures for test_m09_phase3)
from tests.dbfixtures import Credential, Rows
from tests.fakes import descriptor, memory_agent


@pytest.fixture
def caller(rows: Rows) -> Credential:
    """The person starting runs: a live ``session`` of a tenant of their own."""
    return rows.credential("session")


@pytest.fixture(params=["in_process", "http"])
def harness(
    request: pytest.FixtureRequest,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
) -> InProcessHarness | HttpHarness:
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, MEMORY_VERSION, memory_agent())
    pending = PendingActionService(
        engine=app_engine, identity=kit.identity, descriptors=(descriptor(can_resume=True),)
    )
    if request.param == "in_process":
        return InProcessHarness(kit.service, pending, rows, su)
    return HttpHarness(app_engine, kit.service, rows, su, pending=pending)
