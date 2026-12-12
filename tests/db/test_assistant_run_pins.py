# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""An assistant run's ledger gate pins **M15's tool_pins**, not the diagnostic pseudo-tools.

oaf-orchestrator#127. `ToolResolver._frozen` answered `(True, None)` for every run whose definition
kind is not `agent`, and `run_tools` read that single "no frozen definition" signal as "this is a
diagnostic run" and handed back `PSEUDO_TOOLS` — `diag.effect.keyed`, `diag.effect.reconcile`,
`diag.effect.plain`. The meta assistant has no frozen definition either, so an assistant run pinned
those three and nothing else.

So the first write/act call the assistant made with a real tool reached `begin_operation`,
`pinned.find(intent.tool)` answered `None`, and the ledger refused
`request.validation {"field": "tool"}` before any write. The box exited 70, the run failed
`box_exited`, and no agent was ever published — measured on three live assistant builds. The
gate was
refusing calls the platform had itself authorised: `engine/boxspec.assistant_frozen` hands the
box exactly M15's `tool_pins`.

These run against a real database, because the branch turns on a column read by `_DEFINITION`: a
fake would have to agree with the schema about `definition_kind`, which is the thing under test.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m04_providers import ModelRef
from oaf_kernel.contracts.m05_tools import DescribedTool, ToolDescriptor, ToolPin, ToolRef
from oaf_kernel.contracts.m06_agents import AgentLimits
from oaf_kernel.contracts.m07_engines import MemoryBinding
from oaf_kernel.contracts.m15_assistant import (
    ASSISTANT_PACKAGE,
    ASSISTANT_PACKAGE_TOOLS,
    ASSISTANT_TOOLS,
    AssistantDefinition,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.diagnostic.tools import PSEUDO_TOOLS, pin_of
from oaf_orchestrator.ledger.gate import ToolResolver, _pin_key
from tests.describe import each

ASSISTANT_LIMITS = AgentLimits()
ASSISTANT_PROVIDER = ModelRef(provider_id="prv_" + "a" * 32, model_name="a-model")


#: The one stored copy every pin of a run must name: the model refuses a pin outside
#: ``ASSISTANT_PACKAGE``, a pin that does not name the stored copy's version or digest, and a set
#: of pins spread across more than one copy. Read off the contract rather than invented.
COPY_VERSION = "1.0.0"
COPY_DIGEST = "sha256:" + "d" * 64  # the contract's pattern is sha256:<64 hex>

#: The contract wants **one pin per tool of ``platform_tools`` that is in
#: ``ASSISTANT_PACKAGE_TOOLS``**, so both are built from the same two names. My first version named
#: different tools in each and the refusal came back as a digest complaint, which sent me looking
#: at the digest rather than at the mismatch.
PINNED_TOOLS = sorted(ASSISTANT_PACKAGE_TOOLS)[:2]


def _pin(tool_id: str) -> ToolPin:
    return ToolPin(
        tool_id=tool_id,
        package=ASSISTANT_PACKAGE,
        package_version=COPY_VERSION,
        schema_version=1,
        identity_digest=COPY_DIGEST,
    )


class FakeTools:
    """M05's ``describe_tool``. Needed for the approval control: without an M05 port ``_resolve``
    falls back to ``unknown(use)``, which hardcodes ``approval_off=False`` as "the most guarded
    reading of every field" -- so an assertion about approval passes whatever the gate asked for.
    My first version of that control had no M05 port and did not bite.
    """

    async def describe_tool(self, ctx: Any, ref: ToolRef) -> ToolDescriptor:
        return ToolDescriptor(
            tool_id=ref.tool_id,
            name=ref.tool_id,
            effect="write_act",
            schema_version=1,
            # An extension descriptor must name its package, version and digest; these are the
            # same stored copy the pins name, so the two agree.
            source="extension",
            package=ASSISTANT_PACKAGE,
            package_version=COPY_VERSION,
            identity_digest=COPY_DIGEST,
            input_schema={"type": "object"},
            output_schema={"type": "object"},
        )

    async def describe_tools(self, ctx: Any, refs: Sequence[ToolRef]) -> list[DescribedTool]:
        return await each(self.describe_tool, ctx, refs)


class FakeAssistant:
    """M15's port, answering one definition. Counts its reads, so a test can tell it was used."""

    def __init__(self, *pins: ToolPin) -> None:
        self.pins = pins
        self.reads = 0

    async def get_assistant_definition(self, ctx: Any, run_id: str) -> AssistantDefinition:
        self.reads += 1
        return AssistantDefinition(
            prompt="you are the assistant",
            # Real entries: the model refuses an empty map ("an assistant definition names
            # its platform-provided tools") and refuses a name outside ASSISTANT_TOOLS, so these
            # come from the contract rather than being invented.
            platform_tools={name: ASSISTANT_TOOLS[name] for name in PINNED_TOOLS},
            tool_pins=tuple(self.pins),
            memory_binding=MemoryBinding(
                kind="assistant_conversation", conversation_id="asc_" + "c" * 32
            ),
            limits=ASSISTANT_LIMITS,
            provider_ref=ASSISTANT_PROVIDER,
        )


def _insert_run(conn: psycopg.Connection, tenant: uuid.UUID, kind: str) -> uuid.UUID:
    run = uuid.uuid4()
    conn.execute(
        "INSERT INTO m09_orchestrator.runs (tenant_id, id, kind, definition_kind, "
        " definition_id, definition_version, status, root_run_id, started_by_kind, "
        " started_by_id, max_run_time_s, idempotency_key, queued_at) "
        "VALUES (%s, %s, 'agent', %s, %s, 1, 'running', %s, 'system', 's', 600, %s, now())",
        (tenant, run, kind, kind, run, str(run)),
    )
    return run


async def test_an_assistant_run_pins_m15s_tool_pins(
    worker_engine: AsyncEngine, su: psycopg.Connection, rows: Any
) -> None:
    """The defect: these pins were replaced by the three diagnostic pseudo-tools."""
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, "assistant")
    su.commit()
    m15 = FakeAssistant(*(_pin(name) for name in PINNED_TOOLS))
    resolver = ToolResolver(engine=worker_engine, assistant=m15)

    # A real run credential, minted as A13 mints one: a fabricated hash is refused
    # ``auth.unauthenticated`` inside the scoped transaction, and that refusal lands on the
    # assertion instead of on the behaviour under test.
    ctx = rows.run_credential_for(from_uuid(run, "run"), from_uuid(tenant, "ten")).context()
    tools = await resolver.run_tools(ctx, from_uuid(run, "run"))

    assert tools is not None
    assert m15.reads == 1, "M15's definition was not read for an assistant run"
    # The pins themselves, not a count: a review round noted that returning any two non-diagnostic
    # tools would have satisfied the earlier version of this assertion.
    assert set(tools.by_pin) == {_pin_key(_pin(name)) for name in PINNED_TOOLS}, tools.by_pin
    # Weak on the happy path and kept only as a second net: without an M05 port every assistant
    # resolution has ``descriptor=None``, so this compares ``{None}`` and the key assertion above
    # is what actually carries the test.
    ids = {t.descriptor.tool_id if t.descriptor else None for t in tools.by_pin.values()}
    assert not ({"diag.effect.keyed", "diag.effect.reconcile", "diag.effect.plain"} & ids), (
        f"an assistant run was handed the diagnostic pseudo-tools: {ids}"
    )


async def test_a_diagnostic_run_still_pins_the_pseudo_tools(
    worker_engine: AsyncEngine, su: psycopg.Connection, rows: Any
) -> None:
    """The branch this narrows must keep working for the run kind it was written for."""
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, "diagnostic")
    su.commit()
    m15 = FakeAssistant(*(_pin(name) for name in PINNED_TOOLS))
    resolver = ToolResolver(engine=worker_engine, assistant=m15)

    ctx = rows.run_credential_for(from_uuid(run, "run"), from_uuid(tenant, "ten")).context()
    tools = await resolver.run_tools(ctx, from_uuid(run, "run"))
    assert tools is not None
    # The pseudo-tools BY NAME. The earlier version compared only the count, which the fix cannot
    # change either way -- so it would have passed with the fix reverted and was not a control.
    assert set(tools.by_pin) == {_pin_key(pin_of(name)) for name in PSEUDO_TOOLS}, tools.by_pin
    assert m15.reads == 0, "M15 was read for a diagnostic run"


async def test_an_assistant_run_without_m15_is_refused_not_given_pseudo_tools(
    worker_engine: AsyncEngine, su: psycopg.Connection, rows: Any
) -> None:
    """Fails closed, as the agent path does without M06: refused, never guessed.

    Handing the diagnostic write tools to an assistant run is exactly the defect; falling back to
    them when M15 is unwired would reintroduce it quietly.
    """
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, "assistant")
    su.commit()
    resolver = ToolResolver(engine=worker_engine, assistant=None)

    ctx = rows.run_credential_for(from_uuid(run, "run"), from_uuid(tenant, "ten")).context()
    with pytest.raises(ApiError) as caught:
        await resolver.run_tools(ctx, from_uuid(run, "run"))
    assert caught.value.code == "platform.unavailable"
    assert caught.value.details == {"operation": "m15"}


async def test_an_assistant_runs_calls_still_face_the_approval_gate(
    worker_engine: AsyncEngine, su: psycopg.Connection, rows: Any
) -> None:
    """``approval_off`` is **not** set here, and a review round is why.

    ``engine/boxspec.assistant_frozen`` sets it for the box's own spec. Copying that into the gate
    would disable the authoritative human-approval decision for every assistant write/act call,
    with nothing checking that the tool is self-gating or that a pending action is raised instead.
    Opening that is a deliberate decision for M09 and M15, not one to inherit from a sibling.
    """
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, "assistant")
    su.commit()
    m15 = FakeAssistant(*(_pin(name) for name in PINNED_TOOLS))
    resolver = ToolResolver(engine=worker_engine, assistant=m15, tools=FakeTools())

    ctx = rows.run_credential_for(from_uuid(run, "run"), from_uuid(tenant, "ten")).context()
    tools = await resolver.run_tools(ctx, from_uuid(run, "run"))

    assert tools is not None
    # Bound to the M15 path, not merely to "some guarded tools came back": a review round noted
    # that any wrong branch returning known, guarded tools would otherwise have satisfied this.
    assert m15.reads == 1, "M15's definition was not read"
    assert set(tools.by_pin) == {_pin_key(_pin(name)) for name in PINNED_TOOLS}, tools.by_pin
    for key, resolved in tools.by_pin.items():
        assert resolved.known, f"{key} fell back to unknown(), which pins approval_off=False"
        assert not resolved.approval_off, f"{key} came back with approval disabled"


async def test_a_run_kind_this_release_does_not_know_is_refused(
    worker_engine: AsyncEngine, su: psycopg.Connection, rows: Any
) -> None:
    """The pseudo-tool branch was a catch-all for every non-agent kind.

    That is how the assistant came to pin the diagnostic write tools, and any kind added later
    would have inherited the same fault in silence.

    An unknown kind is **refused**, not answered with an empty pin set -- an empty answer reads as
    "nothing is pinned" from a gate that never looked. The earlier name said "pins nothing", which
    described neither the code nor these assertions.

    The kind was ``workflow`` until a workflow run pinned its file output nodes
    (OpenAgenticFramework#635, ``tests/db/gate/test_workflow_file_outputs.py``); ``system`` has no
    pin set and no ledger call.
    """
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, "system")
    su.commit()
    resolver = ToolResolver(engine=worker_engine, assistant=FakeAssistant())

    ctx = rows.run_credential_for(from_uuid(run, "run"), from_uuid(tenant, "ten")).context()
    with pytest.raises(ApiError) as caught:
        await resolver.run_tools(ctx, from_uuid(run, "run"))
    assert caught.value.code == "platform.unavailable"
    assert caught.value.details == {"definition_kind": "system"}
