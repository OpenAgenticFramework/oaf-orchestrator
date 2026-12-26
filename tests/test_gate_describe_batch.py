# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The run's pins are described in one M05 call, with the answers asking pin by pin gave.

``run_tools`` runs at every ``begin_operation`` and every untrusted marking. On the hosted install
it asked M05 about ~40 assistant pins one after another (~2.5 s, oaf-orchestrator#21), then eight
at a time (~1.35 s, the listener being the bottleneck). It now asks ``describe_tools`` once. The
oracle here is the per-pin rule itself (``from_descriptor`` of ``describe_tool``'s answer when it
is the pinned version, ``unknown`` otherwise), not the batch path. No database: the resolver's read
of the run row is replaced, as in ``test_question_tools``."""

from __future__ import annotations

from collections.abc import Sequence
from types import SimpleNamespace
from typing import Any

import pytest
from oaf_kernel.contracts.m05_tools import DescribedTool, ToolDescriptor, ToolRef
from oaf_kernel.contracts.m06_agents import PinnedAgentTool
from oaf_kernel.contracts.m09_orchestrator import ToolPin
from oaf_kernel.contracts.m15_assistant import ASSISTANT_PACKAGE
from oaf_kernel.errors import ApiError

from oaf_orchestrator.diagnostic.tools import PSEUDO_TOOLS, pin_of
from oaf_orchestrator.ledger.gate import (
    ResolvedTool,
    ToolResolver,
    from_descriptor,
    same_tool,
    still_allowed,
    unknown,
)

pytestmark = pytest.mark.anyio

DIGEST = "sha256:" + "a" * 64
OTHER_DIGEST = "sha256:" + "b" * 64
PINS = 40
BUILTIN = "oaf/builtin"
ACME = "acme/tools"
IDS = [f"tool.n{i:02d}" for i in range(PINS)]


def _pin(tool_id: str, package: str = ASSISTANT_PACKAGE) -> ToolPin:
    return ToolPin(
        tool_id=tool_id,
        schema_version=1,
        package=package,
        package_version="0.1.0",
        identity_digest=DIGEST,
    )


def _use(tool_id: str, package: str = ASSISTANT_PACKAGE) -> PinnedAgentTool:
    return PinnedAgentTool(
        pin=_pin(tool_id, package), approval_off=False, safe_after_untrusted=False
    )


class _Tools:
    """M05: ``describe_tool`` per ref, and ``describe_tools`` answering each ref with it, as the
    listener does. ``refused`` ids are ``tool.not_found``; ``elsewhere`` ids answer another
    digest; ``effects`` overrides an id's effect. Counts what it is asked."""

    def __init__(
        self,
        refused: frozenset[str] = frozenset(),
        elsewhere: frozenset[str] = frozenset(),
    ) -> None:
        self.refused = refused
        self.elsewhere = elsewhere
        self.copy = ("0.1.0", DIGEST)
        self.package = ASSISTANT_PACKAGE
        self.answered_version = 1
        self.effects: dict[str, str] = {}
        self.batches: list[list[str]] = []
        self.fail: Exception | None = None
        self.drop_last = False
        self.swap: tuple[int, int] | None = None
        self.substitute: dict[int, str] = {}

    async def describe_tool(self, ctx: Any, ref: ToolRef) -> ToolDescriptor:
        if ref.tool_id in self.refused:
            raise ApiError("tool.not_found", status=404)
        return ToolDescriptor(
            tool_id=ref.tool_id,
            name=ref.tool_id,
            effect=self.effects.get(ref.tool_id, "read"),  # type: ignore[arg-type]
            schema_version=self.answered_version,
            source="extension",
            package=self.package,
            package_version=self.copy[0],
            identity_digest=OTHER_DIGEST if ref.tool_id in self.elsewhere else self.copy[1],
            input_schema={"type": "object"},
            output_schema={"type": "object"},
        )

    async def describe_tools(self, ctx: Any, refs: Sequence[ToolRef]) -> list[DescribedTool]:
        self.batches.append([r.tool_id for r in refs])
        if self.fail is not None:
            raise self.fail
        answers: list[DescribedTool] = []
        for ref in refs:
            try:
                answers.append(DescribedTool(descriptor=await self.describe_tool(None, ref)))
            except ApiError as refused:
                answers.append(DescribedTool(error=refused.code))
        if self.swap is not None:
            a, b = self.swap
            answers[a], answers[b] = answers[b], answers[a]
        for position, tool_id in self.substitute.items():
            ref = ToolRef(tool_id=tool_id, schema_version=1)
            answers[position] = DescribedTool(descriptor=await self.describe_tool(None, ref))
        return answers[:-1] if self.drop_last else answers


class _M15:
    def __init__(self, pins: list[ToolPin]) -> None:
        self._definition = SimpleNamespace(tool_pins=pins, tool_settings=None)
        self.reads = 0

    async def get_assistant_definition(self, ctx: Any, run_id: str) -> Any:
        self.reads += 1
        return self._definition


class _Resolver(ToolResolver):
    def __init__(self, kind: str, frozen: Any = None, **ports: Any) -> None:
        super().__init__(engine=None, **ports)  # type: ignore[arg-type]
        self._row = (True, frozen, kind)

    async def _frozen(self, ctx: Any, run_id: str) -> Any:
        return self._row


async def _one_by_one(tools: _Tools, use: PinnedAgentTool) -> ResolvedTool:
    """The per-pin rule: ``describe_tool``'s answer when it is the pinned tool, else unknown."""
    try:
        descriptor = await tools.describe_tool(
            None, ToolRef(tool_id=use.pin.tool_id, schema_version=1)
        )
    except ApiError:
        return unknown(use)
    return from_descriptor(descriptor, use) if same_tool(descriptor, use.pin) else unknown(use)


def _assistant(tools: _Tools) -> tuple[_Resolver, _M15]:
    m15 = _M15([_pin(i) for i in IDS])
    return _Resolver("assistant", tools=tools, assistant=m15), m15


def _agent(tools: _Tools, ids: list[str], package: str = ASSISTANT_PACKAGE) -> _Resolver:
    frozen = SimpleNamespace(tools=[_use(i, package) for i in ids], bound_connection_ids=())
    return _Resolver("agent", frozen=frozen, tools=tools)


async def test_an_assistant_runs_forty_pins_are_one_call_in_pin_order() -> None:
    tools = _Tools()
    resolver, m15 = _assistant(tools)
    found = await resolver.run_tools(None, "run_x")  # type: ignore[arg-type]
    assert found is not None
    assert tools.batches == [IDS]
    assert m15.reads == 1
    for i in IDS:
        assert found.find(_pin(i)) == await _one_by_one(tools, _use(i))
        assert found.find(_pin(i)).known  # type: ignore[union-attr]


async def test_batch_answers_equal_the_per_pin_answers_refusals_and_versions_included() -> None:
    refused = frozenset({"tool.n03", "tool.n17"})
    elsewhere = frozenset({"tool.n09"})
    tools = _Tools(refused=refused, elsewhere=elsewhere)
    tools.package = ACME
    tools.effects = {"tool.n05": "write_act"}
    found = await _agent(tools, IDS, ACME).run_tools(None, "run_x")  # type: ignore[arg-type]
    assert found is not None
    assert len(tools.batches) == 1
    for i in IDS:
        assert found.find(_pin(i, ACME)) == await _one_by_one(tools, _use(i, ACME)), i
    assert {i for i in IDS if not found.find(_pin(i, ACME)).known} == refused | elsewhere  # type: ignore[union-attr]
    assert found.find(_pin("tool.n05", ACME)).effect == "write_act"  # type: ignore[union-attr]


@pytest.mark.parametrize(
    "failure",
    [ApiError("platform.unavailable", status=503), ApiError("platform.internal", status=500)],
)
async def test_a_failed_call_leaves_every_pin_unknown(failure: ApiError) -> None:
    tools = _Tools()
    tools.fail = failure
    found = await _agent(tools, IDS).run_tools(None, "run_x")  # type: ignore[arg-type]
    assert found is not None
    assert all(found.find(_pin(i)) == unknown(_use(i)) for i in IDS)


async def test_an_answer_short_of_one_per_ref_leaves_every_pin_unknown() -> None:
    """Which entry belongs to which ref cannot be told, so none of them is read."""
    tools = _Tools()
    tools.drop_last = True
    found = await _agent(tools, IDS).run_tools(None, "run_x")  # type: ignore[arg-type]
    assert found is not None
    assert not any(found.find(_pin(i)).known for i in IDS)  # type: ignore[union-attr]


async def test_a_failure_that_is_not_a_refusal_is_raised_as_itself() -> None:
    tools = _Tools()
    tools.fail = RuntimeError("not an answer")
    with pytest.raises(RuntimeError):
        await _agent(tools, IDS).run_tools(None, "run_x")  # type: ignore[arg-type]


async def test_pseudo_tools_are_not_asked_and_keep_their_declaration() -> None:
    pseudo = [pin_of(t) for t in PSEUDO_TOOLS]
    uses = [PinnedAgentTool(pin=p) for p in pseudo] + [_use("tool.n01")]
    frozen = SimpleNamespace(tools=uses, bound_connection_ids=())
    tools = _Tools()
    found = await _Resolver("agent", frozen=frozen, tools=tools).run_tools(None, "run_x")  # type: ignore[arg-type]
    assert found is not None
    assert tools.batches == [["tool.n01"]]
    assert all(found.find(p).known for p in pseudo)  # type: ignore[union-attr]


async def test_nothing_is_kept_between_passes() -> None:
    """Each pass reads M15 and M05 again: a change between two tool calls reaches the second."""
    tools = _Tools()
    resolver, m15 = _assistant(tools)
    first = await resolver.run_tools(None, "run_x")  # type: ignore[arg-type]
    tools.effects["tool.n00"] = "write_act"
    tools.refused = frozenset({"tool.n01"})
    second = await resolver.run_tools(None, "run_x")  # type: ignore[arg-type]
    assert first is not None and second is not None
    assert (m15.reads, len(tools.batches)) == (2, 2)
    assert first.find(_pin("tool.n00")).effect == "read"  # type: ignore[union-attr]
    assert second.find(_pin("tool.n00")).effect == "write_act"  # type: ignore[union-attr]
    assert second.find(_pin("tool.n01")).known is False  # type: ignore[union-attr]


async def test_a_reordered_answer_leaves_the_swapped_pins_unknown_and_says_where(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Each entry is bound to the ref asked at its position: two answers swapped are two
    descriptors of the wrong tool, so both pins are unknown and the rest are still known."""
    tools = _Tools()
    tools.swap = (2, 5)
    with caplog.at_level("WARNING", logger="oaf_orchestrator.ledger.gate"):
        found = await _agent(tools, IDS).run_tools(None, "run_x")  # type: ignore[arg-type]
    assert found is not None
    unknown_ids = {i for i in IDS if not found.find(_pin(i)).known}  # type: ignore[union-attr]
    assert unknown_ids == {IDS[2], IDS[5]}
    said = [r.getMessage() for r in caplog.records]
    assert said == [
        "describe_tools answer 2 is not the pin asked at that position",
        "describe_tools answer 5 is not the pin asked at that position",
    ]


async def test_a_substituted_answer_does_not_describe_the_pin_asked() -> None:
    """An entry that describes another tool, even a real and known one, is not this pin's."""
    tools = _Tools()
    tools.substitute = {7: IDS[0]}
    found = await _agent(tools, IDS).run_tools(None, "run_x")  # type: ignore[arg-type]
    assert found is not None
    assert found.find(_pin(IDS[7])) == unknown(_use(IDS[7]))
    assert all(found.find(_pin(i)).known for i in IDS if i != IDS[7])  # type: ignore[union-attr]


class _Identity:
    async def is_credential_live(self, ctx: Any) -> bool:
        return True


def _older_copy() -> _Tools:
    """An upgraded install: M05's row belongs to the copy that first registered the tool."""
    tools = _Tools()
    tools.copy = ("0.0.9", OTHER_DIGEST)
    tools.effects = {i: "write_act" for i in IDS}
    return tools


async def test_an_assistants_pins_are_known_when_an_older_copy_registered_the_tools(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """oaf-orchestrator#43: every pin was unknown after an upgrade, so an approved call was
    refused by the recheck."""
    tools = _older_copy()
    resolver, _ = _assistant(tools)
    found = await resolver.run_tools(None, "run_x")  # type: ignore[arg-type]
    assert found is not None
    for i in IDS:
        tool = found.find(_pin(i))
        assert tool is not None and tool.known, i
        assert tool.effect == "write_act"
        assert await still_allowed(
            None,  # type: ignore[arg-type]
            tool,
            (),
            identity=_Identity(),  # type: ignore[arg-type]
            tools=None,
        )
    assert caplog.records == []


async def _kept(tool: ResolvedTool | None) -> bool:
    """Whether an approved call of ``tool`` still goes through the recheck."""
    assert tool is not None
    return await still_allowed(
        None,  # type: ignore[arg-type]
        tool,
        (),
        identity=_Identity(),  # type: ignore[arg-type]
        tools=None,
    )


async def test_a_migrated_agents_pins_are_known_when_an_older_copy_registered_the_tools() -> None:
    """oaf-orchestrator#45: a migration pins the newer copy of a platform package."""
    tools = _older_copy()
    tools.package = BUILTIN
    found = await _agent(tools, IDS, BUILTIN).run_tools(None, "run_x")  # type: ignore[arg-type]
    assert found is not None
    for i in IDS:
        tool = found.find(_pin(i, BUILTIN))
        assert tool is not None and tool.known, i
        assert tool.effect == "write_act"
        assert await _kept(tool)


@pytest.mark.parametrize("package", [ACME, "oafish/builtin", "acme/oaf"])
async def test_a_pin_of_another_publishers_package_names_the_exact_copy(package: str) -> None:
    """No migration moves such a pin, so another copy is not the pinned tool."""
    tools = _older_copy()
    tools.package = package
    resolver = _agent(tools, IDS, package)
    found = await resolver.run_tools(None, "run_x")  # type: ignore[arg-type]
    assert found is not None
    assert not any(found.find(_pin(i, package)).known for i in IDS)  # type: ignore[union-attr]
    tools.copy = ("0.1.0", DIGEST)
    found = await resolver.run_tools(None, "run_x")  # type: ignore[arg-type]
    assert found is not None
    assert all(found.find(_pin(i, package)).known for i in IDS)  # type: ignore[union-attr]


@pytest.mark.parametrize("kind", ["assistant", "agent"])
@pytest.mark.parametrize("other", ["package", "same_publisher", "schema_version", "tool"])
async def test_a_platform_pin_is_unknown_for_an_answer_about_something_else(
    other: str, kind: str
) -> None:
    package = ASSISTANT_PACKAGE if kind == "assistant" else BUILTIN
    tools = _older_copy()
    tools.package = package
    if other == "package":
        tools.package = ACME
    elif other == "same_publisher":
        tools.package = BUILTIN if kind == "assistant" else ASSISTANT_PACKAGE
    elif other == "schema_version":
        tools.answered_version = 2
    else:
        tools.substitute = {7: IDS[0]}
    resolver = _assistant(tools)[0] if kind == "assistant" else _agent(tools, IDS, package)
    found = await resolver.run_tools(None, "run_x")  # type: ignore[arg-type]
    assert found is not None
    wrong = {i for i in IDS if not found.find(_pin(i, package)).known}  # type: ignore[union-attr]
    assert wrong == ({IDS[7]} if other == "tool" else set(IDS))
    assert not await _kept(found.find(_pin(IDS[7], package)))
