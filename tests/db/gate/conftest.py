# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""One agent run at a time against a real database, with the tools its version pins (P3-5d).

The box is played by the test with the claim's own run credential, as in ``test_ledger.py``;
M06 is ``StubAgents`` (what the version pins) and M05 the kernel's ``FakeTools`` behind
``RecordingTools`` (each pinned tool's descriptor, and the run's connections). Every tool here is a
built-in pin, so the box sends exactly the pin the version names.
"""

import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m05_tools import ToolDescriptor
from oaf_kernel.contracts.m06_agents import FrozenAgent, PinnedAgentTool
from oaf_kernel.contracts.m09_orchestrator import (
    LedgerDecision,
    OperationIntent,
    OperationOutcome,
    PendingActionAnswer,
    RunEventIn,
    ToolPin,
)
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.engine.worker import ActiveRun
from oaf_orchestrator.ledger import OperationLedgerService
from oaf_orchestrator.pending import PendingActionService
from tests.db.support import AGENT_ID, Wiring, start_request, wiring
from tests.db.test_pending import links  # noqa: F401  (re-exported as a fixture)
from tests.dbfixtures import Credential, Rows
from tests.fakes import descriptor, frozen_agent

APPROVE = PendingActionAnswer(decision="approve")
REJECT = PendingActionAnswer(decision="reject")
RESUMABLE = (descriptor(can_resume=True),)


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


def tool(
    tool_id: str,
    *,
    effect: str = "write_act",
    connection_kind: str | None = None,
    hosts: tuple[str, ...] = (),
) -> ToolDescriptor:
    """A built-in tool's descriptor, as M05 would answer ``describe_tool``."""
    return ToolDescriptor.model_validate(
        {
            "tool_id": tool_id,
            "name": tool_id,
            "schema_version": 1,
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "effect": effect,
            "connection_kind": connection_kind,
            "hosts": hosts,
            "source": "builtin",
        }
    )


def pin(found: ToolDescriptor) -> ToolPin:
    return ToolPin(
        package=None,
        package_version=None,
        tool_id=found.tool_id,
        schema_version=found.schema_version,
        identity_digest=None,
    )


def use(found: ToolDescriptor, **settings: bool) -> PinnedAgentTool:
    return PinnedAgentTool(pin=pin(found), **settings)


def agent(*uses: PinnedAgentTool, bound: Iterable[str] = ()) -> FrozenAgent:
    return frozen_agent().model_copy(
        update={"tools": tuple(uses), "bound_connection_ids": frozenset(bound)}
    )


@dataclass
class Gate:
    kit: Wiring
    ledger: OperationLedgerService
    pending: PendingActionService
    caller: Credential
    approver: Credential
    su: psycopg.Connection

    def describe(self, *found: ToolDescriptor) -> None:
        """M05 knows these tools."""
        for one in found:
            self.kit.tools.tools.add_tool(one)

    async def start(
        self, version: FrozenAgent, key: str = "gate-1", *, untrusted: bool = False
    ) -> tuple[str, ActiveRun]:
        """Publish ``version`` as the agent's version 1, start a run of it and claim it."""
        self.kit.agents.publish(AGENT_ID, 1, version)
        run = await self.kit.service.start_run(
            self.caller.context(), start_request(key=key, untrusted_input=untrusted)
        )
        active = await self.kit.worker.claim_and_start()
        assert active is not None and active.run_id == run.id
        return run.id, active

    def intent(
        self, active: ActiveRun, tool_pin: ToolPin, step: str = "s1", args: str = "a1"
    ) -> OperationIntent:
        return OperationIntent(
            run_id=active.run_id,
            step_id=step,
            item_index=0,
            tool=tool_pin,
            fencing=active.claim.fencing,
            args_digest=args,
        )

    async def begin(self, active: ActiveRun, tool_pin: ToolPin, **kw: Any) -> LedgerDecision:
        return await self.ledger.begin_operation(active.ctx, self.intent(active, tool_pin, **kw))

    async def complete(
        self, active: ActiveRun, key: str, state: str = "succeeded", result: Any = None
    ) -> Any:
        return await self.ledger.complete_operation(
            active.ctx,
            key,
            active.claim.fencing,
            OperationOutcome.model_validate({"state": state, "result": result}),
        )

    async def append(self, active: ActiveRun, *events: RunEventIn) -> None:
        await self.kit.service.append_events(
            active.ctx, active.run_id, active.claim.fencing, list(events)
        )

    async def answered(self, active: ActiveRun, action_id: str, answer: Any) -> ActiveRun:
        """The person answers; the waiting claim parks; a fresh claim resumes the run."""
        await self.kit.worker.drive(active)
        await self.pending.answer_pending_action(self.approver.context(), action_id, answer)
        nxt = await self.kit.worker.claim_and_start()
        assert nxt is not None and nxt.run_id == active.run_id
        return nxt

    async def settle(self, active: ActiveRun) -> None:
        """Stop the claim's heartbeat, as ``tests/db/test_ledger.py`` does at a test's end."""
        await self.kit.worker._stop_heartbeat(active)

    def untrusted(self, run_id: str) -> bool:
        row = self.su.execute(
            "SELECT untrusted_input_seen FROM m09_orchestrator.runs WHERE id = %s",
            (as_uuid(run_id),),
        ).fetchone()
        assert row is not None
        return bool(row[0])

    def action(self, action_id: str) -> tuple[Any, ...]:
        row = self.su.execute(
            "SELECT kind, status, used_at, created_by_kind, ledger_key "
            "FROM m09_orchestrator.pending_actions WHERE id = %s",
            (as_uuid(action_id),),
        ).fetchone()
        assert row is not None
        return tuple(row)

    def events(self, run_id: str) -> list[tuple[str, dict[str, Any]]]:
        found = self.su.execute(
            "SELECT type, payload FROM m09_orchestrator.run_events WHERE run_id = %s ORDER BY seq",
            (as_uuid(run_id),),
        ).fetchall()
        return [(row[0], row[1]) for row in found]

    def ledger_rows(self, run_id: str) -> int:
        row = self.su.execute(
            "SELECT count(*) FROM m09_orchestrator.operation_ledger WHERE run_id = %s",
            (as_uuid(run_id),),
        ).fetchone()
        assert row is not None
        return int(row[0])


@pytest.fixture
def gate(app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, mint: str, su) -> Gate:
    caller = rows.credential("session")
    approver = rows.credential("session", tenant=as_uuid(caller.tenant_id))
    kit = wiring(app_engine, worker_engine)
    return Gate(
        kit=kit,
        ledger=OperationLedgerService(
            engine=app_engine,
            descriptors=RESUMABLE,
            agents=kit.agents,
            tools=kit.tools,
            identity=kit.identity,
            workflows=kit.workflows,
        ),
        pending=PendingActionService(
            engine=app_engine,
            identity=kit.identity,
            descriptors=RESUMABLE,
            agents=kit.agents,
            workflows=kit.workflows,
        ),
        caller=caller,
        approver=approver,
        su=su,
    )
