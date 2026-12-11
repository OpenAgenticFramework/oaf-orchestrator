# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The one assistant tool the gate asks no call approval for of its own accord
(OpenAgenticFramework#667; M09 *Amendments (2026-11-28, OpenAgenticFramework#667)*), and that
nothing else became exempt with it. No database: the resolver's read of the run row is replaced."""

from __future__ import annotations

from collections.abc import Sequence
from types import SimpleNamespace
from typing import Any

import pytest
from oaf_kernel.contracts.m05_tools import DescribedTool, ToolDescriptor, ToolRef
from oaf_kernel.contracts.m09_orchestrator import ToolPin
from oaf_kernel.contracts.m15_assistant import ASSISTANT_PACKAGE, ASSISTANT_TOOLS
from oaf_kernel.errors import ApiError

from oaf_orchestrator.ledger.gate import (
    ACT_WITHOUT_ASKING_TOOLS,
    EXEMPTABLE_TOOLS,
    FIRST_BUILD_TOOLS,
    QUESTION_TOOLS,
    OneApprovalGate,
    ToolResolver,
)
from tests.describe import each

pytestmark = pytest.mark.anyio

DIGEST = "sha256:" + "a" * 64
#: Tools that act on a connection, by names a later release could give them: all must ask.
CONNECTION_ACTS = (
    "connections.create",
    "connections.update",
    "connections.share",
    "connections.delete",
    "connections.request_setup.status",
    "connections.request_setup_all",
    "gmail.send",
)


def _pin(tool_id: str) -> ToolPin:
    return ToolPin(
        tool_id=tool_id,
        schema_version=1,
        package=ASSISTANT_PACKAGE,
        package_version="0.1.0",
        identity_digest=DIGEST,
    )


class _Tools:
    """M05's ``describe_tool``: everything is ``write_act``, the effect that asks by default."""

    async def describe_tool(self, ctx: Any, ref: ToolRef) -> ToolDescriptor:
        return ToolDescriptor(
            tool_id=ref.tool_id,
            name=ref.tool_id,
            effect="write_act",
            schema_version=1,
            source="extension",
            package=ASSISTANT_PACKAGE,
            package_version="0.1.0",
            identity_digest=DIGEST,
            input_schema={"type": "object"},
            output_schema={"type": "object"},
        )

    async def describe_tools(self, ctx: Any, refs: Sequence[ToolRef]) -> list[DescribedTool]:
        return await each(self.describe_tool, ctx, refs)


class _Refuses:
    async def describe_tool(self, ctx: Any, ref: ToolRef) -> ToolDescriptor:
        raise ApiError("tool.not_found", status=404)

    async def describe_tools(self, ctx: Any, refs: Sequence[ToolRef]) -> list[DescribedTool]:
        return await each(self.describe_tool, ctx, refs)


class _M15:
    def __init__(self, pins: list[ToolPin], settings: Any = None) -> None:
        self._definition = SimpleNamespace(tool_pins=pins, tool_settings=settings)

    async def get_assistant_definition(self, ctx: Any, run_id: str) -> Any:
        return self._definition


class _Resolver(ToolResolver):
    """The run's row answered by the test, everything after it the real resolver."""

    def __init__(self, kind: str, frozen: Any = None, **ports: Any) -> None:
        super().__init__(engine=None, **ports)  # type: ignore[arg-type]
        self._row = (True, frozen, kind)

    async def _frozen(self, ctx: Any, run_id: str) -> Any:
        return self._row


async def _quiet(resolver: ToolResolver, tool_ids: list[str], untrusted: bool) -> set[str]:
    """The tools that ask no call approval."""
    tools = await resolver.run_tools(None, "run_x")  # type: ignore[arg-type]
    assert tools is not None
    quiet: set[str] = set()
    for tool_id in tool_ids:
        found = tools.find(_pin(tool_id))
        assert found is not None, tool_id
        if not OneApprovalGate().approval_required(found, untrusted):
            quiet.add(tool_id)
    return quiet


async def test_the_set_is_one_tool_and_no_other_list_names_it() -> None:
    assert {"connections.request_setup"} == QUESTION_TOOLS
    assert not QUESTION_TOOLS & (ACT_WITHOUT_ASKING_TOOLS | EXEMPTABLE_TOOLS | FIRST_BUILD_TOOLS)


@pytest.mark.parametrize("untrusted", [False, True])
async def test_only_the_connection_request_asks_nothing(untrusted: bool) -> None:
    """Every assistant tool, and tools acting on connections, pinned with no switch on and no
    setting from M15: exactly one asks nothing, outside content or not."""
    ids = sorted({*ASSISTANT_TOOLS, *CONNECTION_ACTS})
    assert "agents.create" in ids and "agents.request_publish" in ids
    resolver = _Resolver("assistant", tools=_Tools(), assistant=_M15([_pin(i) for i in ids]))
    assert await _quiet(resolver, ids, untrusted) == {"connections.request_setup"}


async def test_m15_cannot_widen_it_to_another_connection_tool() -> None:
    claimed = SimpleNamespace(approval_off=True, safe_after_untrusted=True)
    ids = list(CONNECTION_ACTS)
    m15 = _M15([_pin(i) for i in ids], {i: claimed for i in ids})
    resolver = _Resolver("assistant", tools=_Tools(), assistant=m15)
    assert await _quiet(resolver, ids, False) == set()


async def test_a_connection_request_m05_cannot_describe_still_asks() -> None:
    ids = ["connections.request_setup"]
    resolver = _Resolver("assistant", tools=_Refuses(), assistant=_M15([_pin(i) for i in ids]))
    assert await _quiet(resolver, ids, False) == set()


async def test_an_agent_run_pinning_that_name_still_asks() -> None:
    use = SimpleNamespace(
        pin=_pin("connections.request_setup"), approval_off=False, safe_after_untrusted=False
    )
    frozen = SimpleNamespace(tools=[use], bound_connection_ids=frozenset())
    resolver = _Resolver("agent", frozen, tools=_Tools())
    assert await _quiet(resolver, ["connections.request_setup"], False) == set()
