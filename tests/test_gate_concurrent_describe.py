# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The run's pins are described concurrently, with the same answers (oaf-orchestrator#21).

``run_tools`` runs at every tool call. On the hosted install it asked M05 about ~40 assistant pins
one after another, ~60 ms each, so every tool call waited ~2.5 s. No database: the resolver's read
of the run row is replaced, as in ``test_question_tools``."""

from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace
from typing import Any

import pytest
from oaf_kernel.contracts.m05_tools import ToolDescriptor, ToolRef
from oaf_kernel.contracts.m09_orchestrator import ToolPin
from oaf_kernel.contracts.m15_assistant import ASSISTANT_PACKAGE
from oaf_kernel.errors import ApiError

from oaf_orchestrator.ledger.gate import DESCRIBE_CONCURRENCY, ToolResolver

pytestmark = pytest.mark.anyio

DIGEST = "sha256:" + "a" * 64
PINS = 40
DELAY_S = 0.05


def _pin(tool_id: str) -> ToolPin:
    return ToolPin(
        tool_id=tool_id,
        schema_version=1,
        package=ASSISTANT_PACKAGE,
        package_version="0.1.0",
        identity_digest=DIGEST,
    )


class _SlowTools:
    """M05 answering after ``DELAY_S``; refuses the ids in ``refused``. Counts what is in flight."""

    def __init__(self, refused: frozenset[str] = frozenset()) -> None:
        self.refused = refused
        self.in_flight = 0
        self.most = 0
        self.asked: list[str] = []

    async def describe_tool(self, ctx: Any, ref: ToolRef) -> ToolDescriptor:
        self.asked.append(ref.tool_id)
        self.in_flight += 1
        self.most = max(self.most, self.in_flight)
        try:
            await asyncio.sleep(DELAY_S)
        finally:
            self.in_flight -= 1
        if ref.tool_id in self.refused:
            raise ApiError("tool.not_found", status=404)
        return ToolDescriptor(
            tool_id=ref.tool_id,
            name=ref.tool_id,
            effect="read",
            schema_version=1,
            source="extension",
            package=ASSISTANT_PACKAGE,
            package_version="0.1.0",
            identity_digest=DIGEST,
            input_schema={"type": "object"},
            output_schema={"type": "object"},
        )


class _M15:
    def __init__(self, pins: list[ToolPin]) -> None:
        self._definition = SimpleNamespace(tool_pins=pins, tool_settings=None)

    async def get_assistant_definition(self, ctx: Any, run_id: str) -> Any:
        return self._definition


class _Resolver(ToolResolver):
    def __init__(self, kind: str, frozen: Any = None, **ports: Any) -> None:
        super().__init__(engine=None, **ports)  # type: ignore[arg-type]
        self._row = (True, frozen, kind)

    async def _frozen(self, ctx: Any, run_id: str) -> Any:
        return self._row


IDS = [f"tool.n{i:02d}" for i in range(PINS)]


async def test_an_assistant_runs_pins_are_described_concurrently_and_bounded() -> None:
    tools = _SlowTools()
    resolver = _Resolver("assistant", tools=tools, assistant=_M15([_pin(i) for i in IDS]))
    started = time.monotonic()
    found = await resolver.run_tools(None, "run_x")  # type: ignore[arg-type]
    took = time.monotonic() - started
    assert found is not None
    assert sorted(tools.asked) == sorted(IDS)
    assert 1 < tools.most <= DESCRIBE_CONCURRENCY
    # One at a time would be PINS * DELAY_S = 2.0 s.
    assert took < PINS * DELAY_S / 2, took
    assert all(found.find(_pin(i)) is not None and found.find(_pin(i)).known for i in IDS)


async def test_an_agent_runs_pins_are_described_concurrently() -> None:
    tools = _SlowTools()
    uses = [
        SimpleNamespace(pin=_pin(i), approval_off=False, safe_after_untrusted=False) for i in IDS
    ]
    frozen = SimpleNamespace(tools=uses, bound_connection_ids=())
    resolver = _Resolver("agent", frozen=frozen, tools=tools)
    started = time.monotonic()
    found = await resolver.run_tools(None, "run_x")  # type: ignore[arg-type]
    assert time.monotonic() - started < PINS * DELAY_S / 2
    assert found is not None
    assert tools.most > 1


async def test_a_pin_m05_refuses_is_still_unknown_and_the_rest_are_known() -> None:
    tools = _SlowTools(refused=frozenset({"tool.n07"}))
    resolver = _Resolver("assistant", tools=tools, assistant=_M15([_pin(i) for i in IDS]))
    found = await resolver.run_tools(None, "run_x")  # type: ignore[arg-type]
    assert found is not None
    assert found.find(_pin("tool.n07")).known is False
    assert all(found.find(_pin(i)).known for i in IDS if i != "tool.n07")
