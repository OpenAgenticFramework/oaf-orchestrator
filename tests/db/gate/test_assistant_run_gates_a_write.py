# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""An **assistant** run's write/act call is gated by the ledger, not merely by the resolver.

oaf-orchestrator#135. The approve-and-proceed path has two tests already --
``test_write_tool_with_approval_required_waits_until_pending_action_approved`` and
``test_tool_approval_used_once`` -- and both drive it through ``gate.start(agent(...))``, an agent
run. The branch at ``ledger/gate.py:242`` (``frozen is None and definition_kind == "assistant"``,
added by #127) has resolver tests that assert gating **applies**, and nothing that answers an
approval and watches the call proceed. So the behaviour measured on a live stack -- 122 operations
at ``intended`` holding a gate action, 120 approvals ``approved`` with ``used_at`` NULL -- is green
against every test we have.

**The run row is built by hand, and that is a limit of this test.** `RunService._start_assistant`
is what makes one in production -- it wants a user session, the real assistant definition id and a
model in its input -- so what is asserted here is that the gate's assistant branch gates a write/act
call, not that a run in this exact shape is reachable. `m15.reads` is what ties it to the branch.

**What is here, and what is deliberately not.** This test drives the assistant branch's gating
through the ledger and passes: it is the first test that reaches ``gate.py``'s assistant branch
through ``begin_operation`` rather than through the resolver alone.

**The companion test -- approve, ask again, assert the approval was spent -- is NOT here, and the
reason is worth recording.** Written as ``xfail(strict=True)`` it reached
``answer_pending_action`` and raised ``run_operation.stale_fencing``: approving resumes the run to
``queued``, and the ledger's consume refuses a run that is not ``running`` or ``waiting``. The real
flow gets past that because the worker re-claims the run first --
``test_write_tool_with_approval_required_waits_until_pending_action_approved`` calls
``worker.drive(...)`` and then ``claim_and_start()`` -- and a claimable assistant run has to come
from ``RunService._start_assistant``, which wants a user session, the real assistant definition id
and a model in its input.

A strict xfail that never reaches its assertion is worse than no test: it reports "still failing as
expected" for a fixture fault and would flip green on an unrelated change. So the half that measures
nothing is left out rather than left in looking finished. oaf-orchestrator#135 tracks the defect.

**Why ``used_at`` is the assertion that matters.** ``gate_action_id`` cannot survive a proceed --
``CHECK (NOT (proceeded AND gate_action_id IS NOT NULL))`` and ``ledger/service.py`` nulls it on
completion -- so counting gated rows finds only the stuck ones, by construction. ``used_at`` is the
one field that records the spend and no state change clears.
"""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m05_tools import ToolUseSetting
from oaf_kernel.contracts.m07_engines import MemoryBinding
from oaf_kernel.contracts.m09_orchestrator import (
    OperationIntent,
    PendingActionAnswer,
    PendingActionCreate,
)
from oaf_kernel.contracts.m15_assistant import (
    ASSISTANT_DRAFT_TOOLS,
    ASSISTANT_PACKAGE_TOOLS,
    ASSISTANT_TOOLS,
    AssistantDefinition,
)
from oaf_kernel.ids import from_uuid
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.ledger import OperationLedgerService
from oaf_orchestrator.ledger.gate import (
    EXEMPTABLE_TOOLS,
    NEVER_EXEMPT,
    SAFE_AFTER_UNTRUSTED_TOOLS,
)
from oaf_orchestrator.pending import PendingActionService
from tests.db.support import wiring
from tests.db.test_assistant_run_pins import (
    ASSISTANT_LIMITS,
    ASSISTANT_PROVIDER,
    FakeAssistant,
    FakeTools,
    _insert_run,
    _pin,
)
from tests.dbfixtures import Rows
from tests.fakes import NeverPublished, descriptor, draft_call

pytestmark = pytest.mark.anyio

#: The three tools the 23 Nov ruling names, read off the contract rather than typed: draft edits
#: stop asking for per-call approval, publish does not. They are pinned by name so that a rename in
#: ``ASSISTANT_PACKAGE_TOOLS`` fails here rather than silently testing a different tool.
RULED_DRAFT_EDIT = "agents.update_draft"
RULED_LOCK = "agents.lock"
RULED_PUBLISH = "agents.request_publish"
assert {RULED_DRAFT_EDIT, RULED_LOCK, RULED_PUBLISH} <= set(ASSISTANT_PACKAGE_TOOLS), (
    "the ruling names a tool this contract does not have"
)

APPROVE = PendingActionAnswer(decision="approve", comment="a person approved it")
RESUMABLE = (descriptor(can_resume=True),)


class _RuledAssistant(FakeAssistant):
    """``FakeAssistant`` answers for the two tools its own module pins; this one answers for the
    three the ruling names.

    ``AssistantDefinition`` refuses a definition whose ``tool_pins`` are not **exactly** the package
    tools of ``platform_tools`` -- which is the contract doing its job, and which is why reusing the
    sibling's fake with a different pin set fails validation rather than quietly testing two tools.
    """

    async def get_assistant_definition(self, ctx: Any, run_id: str) -> AssistantDefinition:
        self.reads += 1
        names = [pin.tool_id for pin in self.pins]
        return AssistantDefinition(
            prompt="you are the assistant",
            platform_tools={name: ASSISTANT_TOOLS[name] for name in names},
            tool_pins=list(self.pins),
            memory_binding=MemoryBinding(
                kind="assistant_conversation", conversation_id="asc_" + "c" * 32
            ),
            limits=ASSISTANT_LIMITS,
            provider_ref=ASSISTANT_PROVIDER,
        )


def _world(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
    tool_id: str | None = None,
):
    """An assistant run, the ledger that gates its calls, and a person who can answer."""
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, "assistant")
    # A claimed run holds a fencing token, and `OperationIntent.fencing` is `ge=1`. The insert
    # leaves the column at its default of 0, which is not a fencing a claim could ever hold -- so
    # the row is moved to 1 and the intent carries the same. My first version passed 0 and the
    # model refused it before the ledger was reached at all.
    # The run also needs the engine it was started on: a gated call stops the box, so
    # `_require_resumable` refuses one whose engine cannot resume -- and an inserted row names no
    # engine at all, which reads as "cannot resume". `RESUMABLE` below is that engine.
    su.execute(
        "UPDATE m09_orchestrator.runs SET fencing = 1, engine_id = %s, engine_version = %s "
        "WHERE id = %s",
        (RESUMABLE[0].engine_id, RESUMABLE[0].version, run),
    )
    # The event writer locks this run's sequence row, which `start_run` creates and an inserted
    # row does not have: without it the first event raises NoResultFound from `scalar_one()`.
    su.execute(
        "INSERT INTO m09_orchestrator.run_seq (tenant_id, run_id, seq) VALUES (%s, %s, 0)",
        (tenant, run),
    )
    su.commit()
    kit = wiring(app_engine, worker_engine)
    # The ruling of 23 Nov names three tools by hand, so they are pinned by name rather than by
    # position: the two draft edits that are to stop asking, and the publish that must not.
    names = [RULED_DRAFT_EDIT, RULED_LOCK, RULED_PUBLISH]
    pins = tuple(_pin(name) for name in names)
    m15 = _RuledAssistant(*pins)
    ledger = OperationLedgerService(
        engine=app_engine,
        descriptors=RESUMABLE,
        agents=kit.agents,
        tools=FakeTools(),
        identity=kit.identity,
        assistant=m15,
        agent_changes=NeverPublished(),
        workflow_changes=NeverPublished(),
    )
    pending = PendingActionService(
        engine=app_engine,
        identity=kit.identity,
        descriptors=RESUMABLE,
        agents=kit.agents,
        workflows=kit.workflows,
    )
    run_id = from_uuid(run, "run")
    ctx = rows.run_credential_for(run_id, from_uuid(tenant, "ten")).context()
    # A run never answers a pending action (R12), so the approver is a person's session.
    approver = rows.credential("session", tenant=tenant)
    intent = OperationIntent(
        run_id=run_id,
        step_id="s1",
        item_index=0,
        tool=next(p for p in pins if p.tool_id == (tool_id or RULED_DRAFT_EDIT)),
        fencing=1,  # the run row above was moved to the same fencing
        **draft_call((next(p for p in pins if p.tool_id == (tool_id or RULED_DRAFT_EDIT))).tool_id),
    )
    return ledger, pending, ctx, approver, run_id, intent, m15


def _action(su: psycopg.Connection, action_id: str) -> tuple[Any, ...]:
    row = su.execute(
        "SELECT status, used_at FROM m09_orchestrator.pending_actions WHERE id = %s",
        (uuid.UUID(action_id.partition("_")[2]),),
    ).fetchone()
    assert row is not None, f"no pending action {action_id}"
    return tuple(row)


def _operation(su: psycopg.Connection, run_id: str) -> tuple[Any, ...]:
    row = su.execute(
        "SELECT state, proceeded FROM m09_orchestrator.operation_ledger WHERE run_id = %s",
        (uuid.UUID(run_id.partition("_")[2]),),
    ).fetchone()
    assert row is not None, f"no ledger row for {run_id}"
    return tuple(row)


async def test_an_assistant_runs_write_call_is_gated(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """The companion control: this path is reachable and the gate gates it.

    It must **pass**. If it ever fails, the xfail below is absorbing a broken harness rather than
    recording a defect, which is the whole hazard of a strict xfail.
    """
    ledger, _pending, ctx, _approver, run_id, intent, m15 = _world(
        app_engine, worker_engine, su, rows
    )
    decided = await ledger.begin_operation(ctx, intent)
    assert decided.pending_action_id is not None, "a write/act call was not gated"
    su.commit()
    assert _operation(su, run_id) == ("intended", False)
    assert _action(su, decided.pending_action_id)[0] == "open"
    # **Bound to the assistant branch, not merely to "a guarded call was gated".** Its sibling
    # `test_an_assistant_runs_calls_still_face_the_approval_gate` carries the same assertion for
    # the same reason: any wrong branch that returned known, guarded tools would satisfy every
    # line above. A review round found this missing here, which is where the sibling's comment
    # said it would be.
    # ``reads`` says M15 was asked, which no other branch does -- but it does not prove *which*
    # branch asked: a shared loading stage followed by the wrong branch would satisfy it too. It is
    # evidence, not proof, and the mutation that moves this run to ``definition_kind='agent'`` is
    # what shows the test is kind-sensitive.
    assert m15.reads == 1, "M15's definition was never read: this cannot be the assistant branch"


async def test_request_publish_still_asks_for_approval(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """**The control the draft-edit ruling must not break**: with no setting, publishing asks.

    Since OpenAgenticFramework#529 M15 claims ``approval_off`` for the publish tools and the gate
    honours it (``test_both_request_calls_proceed_when_m15_claims_approval_off``); this stays the
    floor for a definition that claims nothing.

    The ruling of 23 Nov is that an assistant's draft edits -- ``agents.update_draft`` and
    ``agents.lock`` -- no longer need per-call approval, while publishing still does. The gate half
    of that is to honour each pin's ``approval_off`` instead of building every ``PinnedAgentTool``
    bare, and the obvious way for it to go wrong is the way a review round already rejected once:
    turning approval off for everything.

    So this is written **before** that change rather than after it. On its own it proves only that
    a publish intent on an assistant run raises a pending action -- a realistic bad implementation
    ("if any pin has ``approval_off``, bypass approval for every call") would still pass it, because
    nothing here supplies a mixed set. The test that discriminates is
    ``test_a_draft_edit_with_approval_off_proceeds_and_publish_still_asks``, which names one tool's
    setting and watches the other still ask. This one is the floor: it says publish asks at all, and
    a control added after the switch would only ever have seen the world it was meant to guard
    against.
    """
    ledger, _pending, ctx, _approver, run_id, intent, m15 = _world(
        app_engine, worker_engine, su, rows, tool_id=RULED_PUBLISH
    )
    # The builder selects by exact name today, but a later version that ignored ``tool_id`` would
    # silently test the default tool instead. Assert the intent is about the tool this test names.
    assert intent.tool.tool_id == RULED_PUBLISH, intent.tool.tool_id
    decided = await ledger.begin_operation(ctx, intent)
    su.commit()
    assert decided.pending_action_id is not None, (
        f"{RULED_PUBLISH} was not gated: publishing must still ask a person"
    )
    assert _operation(su, run_id) == ("intended", False)
    assert m15.reads == 1, "M15's definition was not read: this is not the assistant branch"


class _UncheckedAssistant(_RuledAssistant):
    """A definition carrying a setting the **contract refuses**, built without the contract.

    Measured against the pinned kernel, ``AssistantDefinition`` rejects these (until #548 it also
    refused ``safe_after_untrusted`` on a request tool; the gate honours it on those four only):

    * a setting naming a tool outside ``ASSISTANT_DRAFT_TOOLS``;
    * a setting naming a tool the definition does not pin.

    So the hostile payload cannot be expressed in the real type at all, and the gate's own refusal
    is unreachable **through the contract**. That is the right outcome and it is also why this
    stand-in exists: the gate must still refuse it if anything ever reaches the gate without passing
    the contract -- a relaxed validator, a different emitter, a hand-built payload. Defence in depth
    is only depth if each layer is tested without the other.
    """

    def __init__(self, *pins: Any, settings: dict[str, Any]) -> None:
        super().__init__(*pins)
        self.settings = settings

    async def get_assistant_definition(self, ctx: Any, run_id: str) -> Any:
        self.reads += 1
        return SimpleNamespace(tool_pins=list(self.pins), tool_settings=self.settings)


class _SettingsAssistant(_RuledAssistant):
    """A definition that carries ``tool_settings``, which the pinned contract cannot express yet.

    Now that oaf-kernel#265 is pinned this is a **real** definition, which is the step that ties
    the reader to the contract rather than to my reading of it: the duck-typed version it replaced
    could not have caught a field named or typed differently. (The note this docstring used to
    carry -- that the contract could not express settings yet -- went with the bump.)
    """

    def __init__(self, *pins: Any, settings: dict[str, ToolUseSetting]) -> None:
        super().__init__(*pins)
        self.settings = settings

    async def get_assistant_definition(self, ctx: Any, run_id: str) -> AssistantDefinition:
        self.reads += 1
        names = [pin.tool_id for pin in self.pins]
        return AssistantDefinition(
            prompt="you are the assistant",
            platform_tools={name: ASSISTANT_TOOLS[name] for name in names},
            tool_pins=list(self.pins),
            tool_settings=self.settings,
            memory_binding=MemoryBinding(
                kind="assistant_conversation", conversation_id="asc_" + "c" * 32
            ),
            limits=ASSISTANT_LIMITS,
            provider_ref=ASSISTANT_PROVIDER,
        )


async def test_a_draft_edit_with_approval_off_proceeds_and_publish_still_asks(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """The reader, proven per tool: one tool's setting does not become every tool's.

    This is the assertion the publish control could not make on its own. With
    ``tool_settings`` naming **only** the draft edit, that call proceeds without a pending action
    while ``agents.request_publish`` still raises one -- which is the 23 Nov ruling, and is what
    separates it from the blanket bypass a review round rejected (`gate.py`'s own comment).
    """
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, "assistant")
    su.execute(
        "UPDATE m09_orchestrator.runs SET fencing = 1, engine_id = %s, engine_version = %s "
        "WHERE id = %s",
        (RESUMABLE[0].engine_id, RESUMABLE[0].version, run),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.run_seq (tenant_id, run_id, seq) VALUES (%s, %s, 0)",
        (tenant, run),
    )
    su.commit()
    kit = wiring(app_engine, worker_engine)
    pins = tuple(_pin(n) for n in (RULED_DRAFT_EDIT, RULED_LOCK, RULED_PUBLISH))
    m15 = _SettingsAssistant(*pins, settings={RULED_DRAFT_EDIT: ToolUseSetting(approval_off=True)})
    ledger = OperationLedgerService(
        engine=app_engine,
        descriptors=RESUMABLE,
        agents=kit.agents,
        tools=FakeTools(),
        identity=kit.identity,
        assistant=m15,
        agent_changes=NeverPublished(),
        workflow_changes=NeverPublished(),
    )
    run_id = from_uuid(run, "run")
    ctx = rows.run_credential_for(run_id, from_uuid(tenant, "ten")).context()

    def intent_for(tool_id: str, item: int) -> OperationIntent:
        return OperationIntent(
            run_id=run_id,
            step_id="s1",
            item_index=item,
            tool=next(p for p in pins if p.tool_id == tool_id),
            fencing=1,
            **draft_call((next(p for p in pins if p.tool_id == tool_id)).tool_id),
        )

    edit = await ledger.begin_operation(ctx, intent_for(RULED_DRAFT_EDIT, 0))
    assert edit.pending_action_id is None, "the draft edit still asked for approval"
    assert edit.action == "proceed", edit.action

    publish = await ledger.begin_operation(ctx, intent_for(RULED_PUBLISH, 1))
    assert publish.pending_action_id is not None, (
        "publishing stopped asking: one tool's setting became every tool's"
    )


async def test_the_gate_exempts_exactly_the_contracts_draft_tools() -> None:
    """The gate's list **is** the contract's, so the two cannot drift apart.

    It was two names written out by hand while the contract had four, and the gate quietly re-gated
    ``agents.add_tool`` and ``agents.remove_tool`` -- the same ``_change_draft`` call as
    ``agents.update_draft`` -- which left most of an agent build asking per call. The ruling of
    23 Nov widened it to four; this asserts the binding rather than the four names, so the next
    change to the contract moves the gate with it.
    """
    # **The invariant first, and on its own.** An earlier version asserted the exact four before
    # this, so an intentional widening of the contract would have failed on the count and nobody
    # would have reached the line that matters. This one holds whatever else changes.
    for tool_id in ("agents.create", "workflows.create"):
        assert tool_id not in EXEMPTABLE_TOOLS, f"{tool_id} became exemptable"
    assert not (EXEMPTABLE_TOOLS & NEVER_EXEMPT), sorted(EXEMPTABLE_TOOLS & NEVER_EXEMPT)
    # Publishing is exemptable (OpenAgenticFramework#529), and the request tools are the only ones
    # safe after outside content (#548), by this module's own list.
    assert RULED_PUBLISH in EXEMPTABLE_TOOLS
    assert SAFE_AFTER_UNTRUSTED_TOOLS == EXEMPTABLE_TOOLS  # owner decision A (#571)
    assert set(REQUEST_TOOLS) <= SAFE_AFTER_UNTRUSTED_TOOLS
    assert not ({"agents.create", "workflows.create"} & SAFE_AFTER_UNTRUSTED_TOOLS)
    assert set(REQUEST_TOOLS) <= EXEMPTABLE_TOOLS

    # Then the binding, by membership rather than by object identity: `is` would fail on an
    # equal set built elsewhere, which is an implementation detail and not the guarantee.
    assert set(EXEMPTABLE_TOOLS) == set(ASSISTANT_DRAFT_TOOLS) - NEVER_EXEMPT
    assert {"agents.update_draft", "agents.add_tool", "agents.remove_tool", "agents.lock"} <= set(
        EXEMPTABLE_TOOLS
    ), sorted(EXEMPTABLE_TOOLS)


async def test_adding_a_tool_to_a_draft_no_longer_asks(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """The widening itself: ``agents.add_tool`` is a draft edit and proceeds without approval.

    This is the half the first version of the gate got wrong. ``add_tool`` and ``update_draft`` are
    one call in the box (``_change_draft``), so a gate exempting one and gating the other is not a
    policy -- and ``add_tool`` is among the tools an agent build uses hardest, which is why most of
    the approval traffic survived the first attempt.
    """
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, "assistant")
    su.execute(
        "UPDATE m09_orchestrator.runs SET fencing = 1, engine_id = %s, engine_version = %s "
        "WHERE id = %s",
        (RESUMABLE[0].engine_id, RESUMABLE[0].version, run),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.run_seq (tenant_id, run_id, seq) VALUES (%s, %s, 0)",
        (tenant, run),
    )
    su.commit()
    kit = wiring(app_engine, worker_engine)
    pins = tuple(_pin(n) for n in ("agents.add_tool", RULED_PUBLISH))
    m15 = _SettingsAssistant(*pins, settings={"agents.add_tool": ToolUseSetting(approval_off=True)})
    ledger = OperationLedgerService(
        engine=app_engine,
        descriptors=RESUMABLE,
        agents=kit.agents,
        tools=FakeTools(),
        identity=kit.identity,
        assistant=m15,
        agent_changes=NeverPublished(),
        workflow_changes=NeverPublished(),
    )
    run_id = from_uuid(run, "run")
    ctx = rows.run_credential_for(run_id, from_uuid(tenant, "ten")).context()
    decided = await ledger.begin_operation(
        ctx,
        OperationIntent(
            run_id=run_id,
            step_id="s1",
            item_index=0,
            tool=pins[0],
            fencing=1,
            **draft_call((pins[0]).tool_id),
        ),
    )
    assert decided.pending_action_id is None, "adding a tool to a draft still asked for approval"
    assert decided.action == "proceed", decided.action


#: OpenAgenticFramework#508: the workflow draft tools, which only change a draft, and the workflow
#: tool that creates, which keeps asking (as ``agents.create`` does). ``workflows.request_test_run``
#: and ``workflows.request_publish`` left the second list with OpenAgenticFramework#529; their tests
#: are below with the agent request tools.
WORKFLOW_DRAFT_TOOLS = (
    "workflows.add_node",
    "workflows.remove_node",
    "workflows.connect_nodes",
    "workflows.disconnect",
    "workflows.set_mapping",
    "workflows.lock",
)
WORKFLOW_GATED_TOOLS = ("workflows.create",)


async def test_the_gate_exempts_the_workflow_draft_tools_and_nothing_that_runs() -> None:
    """The workflow half of the contract's list reaches the gate, and only the draft half; and
    creating is refused by the gate's own list, not only by the contract's leaving it out."""
    assert set(WORKFLOW_DRAFT_TOOLS) <= set(EXEMPTABLE_TOOLS), sorted(EXEMPTABLE_TOOLS)
    assert not (set(WORKFLOW_GATED_TOOLS) & set(EXEMPTABLE_TOOLS)), sorted(EXEMPTABLE_TOOLS)
    assert {
        *WORKFLOW_GATED_TOOLS,
        "agents.create",
    } <= NEVER_EXEMPT


async def _workflow_ledger(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
    *,
    untrusted: bool,
    claim_everything: bool = False,
) -> Any:
    """A fresh assistant run pinning every workflow tool of the two lists above, M15 claiming
    ``approval_off`` (and not ``safe_after_untrusted``) for the draft tools, and a ``begin(tool)``
    that asks the gate about one call. Fresh per decision that may raise a pending action, since a
    gated call is not followed by another on the same run in these tests."""
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, "assistant")
    su.execute(
        "UPDATE m09_orchestrator.runs SET fencing = 1, engine_id = %s, engine_version = %s, "
        "untrusted_input_seen = %s WHERE id = %s",
        (RESUMABLE[0].engine_id, RESUMABLE[0].version, untrusted, run),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.run_seq (tenant_id, run_id, seq) VALUES (%s, %s, 0)",
        (tenant, run),
    )
    su.commit()
    kit = wiring(app_engine, worker_engine)
    pins = tuple(_pin(n) for n in WORKFLOW_DRAFT_TOOLS + WORKFLOW_GATED_TOOLS)
    m15: Any
    if claim_everything:
        # What a buggy or compromised M15 would send: approval off for every workflow tool,
        # including the one that must keep asking. The contract refuses this payload, so it is
        # built without it -- the gate has to refuse it on its own.
        m15 = _UncheckedAssistant(
            *pins,
            settings={
                n: ToolUseSetting(approval_off=True)
                for n in WORKFLOW_DRAFT_TOOLS + WORKFLOW_GATED_TOOLS
            },
        )
    else:
        m15 = _SettingsAssistant(
            *pins, settings={n: ToolUseSetting(approval_off=True) for n in WORKFLOW_DRAFT_TOOLS}
        )
    ledger = OperationLedgerService(
        engine=app_engine,
        descriptors=RESUMABLE,
        agents=kit.agents,
        tools=FakeTools(),
        identity=kit.identity,
        assistant=m15,
        agent_changes=NeverPublished(),
        workflow_changes=NeverPublished(),
    )
    run_id = from_uuid(run, "run")
    ctx = rows.run_credential_for(run_id, from_uuid(tenant, "ten")).context()
    items = iter(range(100))

    async def begin(tool_id: str) -> Any:
        item = next(items)
        return await ledger.begin_operation(
            ctx,
            OperationIntent(
                run_id=run_id,
                step_id="s1",
                item_index=item,
                tool=next(p for p in pins if p.tool_id == tool_id),
                fencing=1,
                **draft_call((next(p for p in pins if p.tool_id == tool_id)).tool_id),
            ),
        )

    return begin


async def test_every_workflow_draft_edit_proceeds_without_approval(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """OpenAgenticFramework#508: a workflow draft is not live. 46 approvals for three workflow
    drafts were measured before this."""
    begin = await _workflow_ledger(app_engine, worker_engine, su, rows, untrusted=False)
    for tool_id in WORKFLOW_DRAFT_TOOLS:
        decided = await begin(tool_id)
        assert decided.pending_action_id is None, f"{tool_id} still asked for approval"
        assert decided.action == "proceed", (tool_id, decided.action)


@pytest.mark.parametrize("tool_id", WORKFLOW_GATED_TOOLS)
async def test_creating_a_workflow_still_asks(
    tool_id: str,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    """This still raises a pending action **even when M15 claims approval off for it**:
    the gate grants the exemption, M15 only claims it, and a claim for a tool that creates is not
    honoured. Without the claim this would pass on the absence of a setting
    alone, whatever the gate's list said."""
    begin = await _workflow_ledger(
        app_engine, worker_engine, su, rows, untrusted=False, claim_everything=True
    )
    decided = await begin(tool_id)
    assert decided.pending_action_id is not None, f"{tool_id} stopped asking"


@pytest.mark.parametrize("tool_id", WORKFLOW_DRAFT_TOOLS)
async def test_a_workflow_draft_edit_asks_again_after_outside_content(
    tool_id: str,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    """A definition claiming ``approval_off`` without ``safe_after_untrusted`` (what M15 served
    before owner decision A, #571) still has a workflow draft edit ask once the run has seen
    untrusted input: the gate honours exactly what is claimed."""
    begin = await _workflow_ledger(app_engine, worker_engine, su, rows, untrusted=True)
    decided = await begin(tool_id)
    assert decided.pending_action_id is not None, (
        f"{tool_id} stayed exempt after the run read outside content"
    )


#: oaf-api#600: the onboarding tools write the person's own profile and nothing else anyone sees.
ONBOARDING_TOOLS = ("onboarding.ask", "onboarding.save_profile")


@pytest.mark.parametrize("untrusted", [False, True])
async def test_the_onboarding_tools_proceed_and_ask_again_after_outside_content(
    untrusted: bool,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    """oaf-api#600: the wizard has no approve button, so a gated ``onboarding.ask`` left a new
    person's first conversation waiting on an approval nobody could give. M15 claims
    ``approval_off`` (and, in this test, not ``safe_after_untrusted``, as before #571) for both
    onboarding tools: each proceeds in an ordinary run, and each asks again once the run has read
    outside content. Since #571 M15 claims both, and then they do not ask."""
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, "assistant")
    su.execute(
        "UPDATE m09_orchestrator.runs SET fencing = 1, engine_id = %s, engine_version = %s, "
        "untrusted_input_seen = %s WHERE id = %s",
        (RESUMABLE[0].engine_id, RESUMABLE[0].version, untrusted, run),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.run_seq (tenant_id, run_id, seq) VALUES (%s, %s, 0)",
        (tenant, run),
    )
    su.commit()
    kit = wiring(app_engine, worker_engine)
    pins = tuple(_pin(n) for n in ONBOARDING_TOOLS)
    m15 = _SettingsAssistant(
        *pins, settings={n: ToolUseSetting(approval_off=True) for n in ONBOARDING_TOOLS}
    )
    ledger = OperationLedgerService(
        engine=app_engine,
        descriptors=RESUMABLE,
        agents=kit.agents,
        tools=FakeTools(),
        identity=kit.identity,
        assistant=m15,
        agent_changes=NeverPublished(),
        workflow_changes=NeverPublished(),
    )
    run_id = from_uuid(run, "run")
    ctx = rows.run_credential_for(run_id, from_uuid(tenant, "ten")).context()
    assert set(ONBOARDING_TOOLS) <= set(EXEMPTABLE_TOOLS), sorted(EXEMPTABLE_TOOLS)
    for item, pin in enumerate(pins):
        decided = await ledger.begin_operation(
            ctx,
            OperationIntent(
                run_id=run_id,
                step_id="s1",
                item_index=item,
                tool=pin,
                fencing=1,
                **draft_call((pin).tool_id),
            ),
        )
        if untrusted:
            assert decided.pending_action_id is not None, f"{pin.tool_id} skipped the guard"
            break  # a gated call is not followed by another on the same run
        assert decided.pending_action_id is None, f"{pin.tool_id} still asked for approval"
        assert decided.action == "proceed", (pin.tool_id, decided.action)


#: OpenAgenticFramework#529: the two publish tools. The person approves a publication on the
#: ``assistant_change`` card call 1 creates, and call 2's ``publishAgent`` / ``publishWorkflow``
#: is refused by M06 / M08 without that approval, so a per-call prompt in front of either call was
#: a second and third approval for one decision.
#: The test-run request tools follow the same protocol and rule (the coordinator's live E2E: a
#: per-call approval for the request, then the "Run a test" card).
REQUEST_TOOLS = (
    "agents.request_publish",
    "workflows.request_publish",
    "agents.request_test_run",
    "workflows.request_test_run",
)


async def _publish_begin(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
    *,
    untrusted: bool,
    settings: dict[str, ToolUseSetting],
    unchecked: bool = False,
) -> Any:
    """A fresh assistant run pinning the four request tools and ``agents.create``, with
    ``settings`` claimed by M15, and a
    ``begin(tool_id)`` asking the gate about one call. ``unchecked`` builds the definition without
    the contract, for a payload the contract refuses."""
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, "assistant")
    su.execute(
        "UPDATE m09_orchestrator.runs SET fencing = 1, engine_id = %s, engine_version = %s, "
        "untrusted_input_seen = %s WHERE id = %s",
        (RESUMABLE[0].engine_id, RESUMABLE[0].version, untrusted, run),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.run_seq (tenant_id, run_id, seq) VALUES (%s, %s, 0)",
        (tenant, run),
    )
    su.commit()
    kit = wiring(app_engine, worker_engine)
    pins = tuple(_pin(n) for n in (*REQUEST_TOOLS, "agents.create"))
    m15: Any = (
        _UncheckedAssistant(*pins, settings=settings)
        if unchecked
        else _SettingsAssistant(*pins, settings=settings)
    )
    ledger = OperationLedgerService(
        engine=app_engine,
        descriptors=RESUMABLE,
        agents=kit.agents,
        tools=FakeTools(),
        identity=kit.identity,
        assistant=m15,
        agent_changes=NeverPublished(),
        workflow_changes=NeverPublished(),
    )
    run_id = from_uuid(run, "run")
    ctx = rows.run_credential_for(run_id, from_uuid(tenant, "ten")).context()
    items = iter(range(100))

    async def begin(tool_id: str) -> Any:
        item = next(items)
        return await ledger.begin_operation(
            ctx,
            OperationIntent(
                run_id=run_id,
                step_id="s1",
                item_index=item,
                tool=next(p for p in pins if p.tool_id == tool_id),
                fencing=1,
                **draft_call((next(p for p in pins if p.tool_id == tool_id)).tool_id),
            ),
        )

    return begin


async def test_both_request_calls_proceed_when_m15_claims_approval_off(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """Call 1 (request) and call 2 (confirm) are the same pin with different arguments, so two
    ledger entries; with ``approval_off`` claimed neither raises a ``tool_approval``. The approval
    the person gives is the ``assistant_change`` card, which this gate does not decide."""
    begin = await _publish_begin(
        app_engine,
        worker_engine,
        su,
        rows,
        untrusted=False,
        settings={n: ToolUseSetting(approval_off=True) for n in REQUEST_TOOLS},
    )
    for tool_id in REQUEST_TOOLS:
        for call in ("request", "confirm"):
            decided = await begin(tool_id)
            assert decided.pending_action_id is None, f"{tool_id} {call} still asked per call"
            assert decided.action == "proceed", (tool_id, call, decided.action)


@pytest.mark.parametrize("tool_id", REQUEST_TOOLS)
async def test_both_request_calls_proceed_after_outside_content(
    tool_id: str,
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
) -> None:
    """OpenAgenticFramework#548: a workflow build whose model read its test run (``runs.get``,
    outside content) asked per call for the confirming ``workflows.request_publish``. With M15
    claiming both settings (what the contract serves since 2026-11-27) the request and the
    confirming call both proceed on a run that has seen outside content: the card is the
    decision."""
    begin = await _publish_begin(
        app_engine,
        worker_engine,
        su,
        rows,
        untrusted=True,
        settings={
            n: ToolUseSetting(approval_off=True, safe_after_untrusted=True) for n in REQUEST_TOOLS
        },
    )
    # Call 1 and call 2 are the same pin with different arguments: two ledger entries.
    for call in ("request", "confirm"):
        decided = await begin(tool_id)
        assert decided.pending_action_id is None, f"{tool_id} {call} asked per call"
        assert decided.action == "proceed", (tool_id, call, decided.action)


async def _untrusted_assistant_run(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    su: psycopg.Connection,
    rows: Rows,
    names: tuple[str, ...],
    m15_for: Any,
) -> Any:
    """An assistant run that has already read outside content (what ``tools.find`` does:
    ``run.input.marked_untrusted``), pinning ``names``, with M15 built by ``m15_for(pins)``.
    Answers ``(begin, kit, pending, ctx, run_id)``."""
    tenant = uuid.uuid4()
    run = _insert_run(su, tenant, "assistant")
    su.execute(
        "UPDATE m09_orchestrator.runs SET fencing = 1, engine_id = %s, engine_version = %s, "
        "untrusted_input_seen = true WHERE id = %s",
        (RESUMABLE[0].engine_id, RESUMABLE[0].version, run),
    )
    su.execute(
        "INSERT INTO m09_orchestrator.run_seq (tenant_id, run_id, seq) VALUES (%s, %s, 0)",
        (tenant, run),
    )
    su.commit()
    kit = wiring(app_engine, worker_engine)
    pins = tuple(_pin(n) for n in names)
    ledger = OperationLedgerService(
        engine=app_engine,
        descriptors=RESUMABLE,
        agents=kit.agents,
        tools=FakeTools(),
        identity=kit.identity,
        assistant=m15_for(pins),
        agent_changes=NeverPublished(),
        workflow_changes=NeverPublished(),
    )
    pending = PendingActionService(
        engine=app_engine,
        identity=kit.identity,
        descriptors=RESUMABLE,
        agents=kit.agents,
        workflows=kit.workflows,
    )
    run_id = from_uuid(run, "run")
    ctx = rows.run_credential_for(run_id, from_uuid(tenant, "ten")).context()
    items = iter(range(100))

    async def begin(tool_id: str) -> Any:
        item = next(items)
        return await ledger.begin_operation(
            ctx,
            OperationIntent(
                run_id=run_id,
                step_id="s1",
                item_index=item,
                tool=next(p for p in pins if p.tool_id == tool_id),
                fencing=1,
                **draft_call((next(p for p in pins if p.tool_id == tool_id)).tool_id),
            ),
        )

    return begin, kit, pending, ctx, run_id


def _kinds(su: psycopg.Connection, run_id: str) -> list[str]:
    rows_ = su.execute(
        "SELECT kind FROM m09_orchestrator.pending_actions "
        "WHERE run_id = %(r)s OR created_by_run = %(r)s ORDER BY kind",
        {"r": uuid.UUID(run_id.partition("_")[2])},
    ).fetchall()
    return [r[0] for r in rows_]


async def test_after_tools_find_draft_edits_ask_nothing_and_one_publish_card_remains(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """OpenAgenticFramework#571, owner decision A. Measured live: ``tools.find`` marked the run
    untrusted and every later ``agents.update_draft`` raised a ``tool_approval`` (4+ in two
    minutes). With the contract's settings (``approval_off`` and ``safe_after_untrusted`` on the
    draft and request tools) the loop of draft edits and publish call 1 raise no ``tool_approval``,
    and the person sees exactly one card: the publish ``assistant_change``. (Creating the card puts
    the run in ``waiting``; call 2 after the approval is covered by
    ``test_both_request_calls_proceed_after_outside_content``.)"""
    names = (RULED_DRAFT_EDIT, "agents.add_tool", RULED_LOCK, RULED_PUBLISH)
    both = ToolUseSetting(approval_off=True, safe_after_untrusted=True)
    begin, kit, pending, ctx, run_id = await _untrusted_assistant_run(
        app_engine,
        worker_engine,
        su,
        rows,
        names,
        lambda pins: _SettingsAssistant(*pins, settings={n: both for n in names}),
    )
    for tool_id in (RULED_LOCK, RULED_DRAFT_EDIT, "agents.add_tool", RULED_DRAFT_EDIT):
        decided = await begin(tool_id)
        assert decided.pending_action_id is None, f"{tool_id} asked per call after outside content"
    assert (await begin(RULED_PUBLISH)).pending_action_id is None, "publish call 1 asked"
    # Call 1 creates the card, as the box tool does.
    target = "agt_" + "f" * 32
    kit.agents.draft(target, 7, "sha256:draft-7", "- old\n+ new")
    await pending.create_pending_action(
        ctx,
        PendingActionCreate.model_validate(
            {
                "kind": "assistant_change",
                "run_id": run_id,
                "subject": "Publish this agent: Support",
                "description": "Publish at revision 7.",
                "confirms": {
                    "operation_id": "publishAgent",
                    "target_kind": "agent",
                    "target_id": target,
                    "revision": 7,
                },
            }
        ),
    )
    su.commit()
    assert _kinds(su, run_id) == ["assistant_change"], _kinds(su, run_id)


async def test_creating_still_asks_after_outside_content_whatever_m15_claims(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """The ceiling the gate keeps (#571 item 5): a tool acting outside the draft asks after outside
    content. ``agents.create`` claiming both settings (built without the contract, which refuses
    it) still raises a ``tool_approval``, beside a draft edit with the same claim that proceeds."""
    names = (RULED_DRAFT_EDIT, "agents.create")
    both = ToolUseSetting(approval_off=True, safe_after_untrusted=True)
    begin, _kit, _pending, _ctx, run_id = await _untrusted_assistant_run(
        app_engine,
        worker_engine,
        su,
        rows,
        names,
        lambda pins: _UncheckedAssistant(*pins, settings={n: both for n in names}),
    )
    edit = await begin(RULED_DRAFT_EDIT)
    assert edit.pending_action_id is None, "the control draft edit asked"
    created = await begin("agents.create")
    assert created.pending_action_id is not None, "agents.create went ungated after outside content"


async def test_m15_cannot_turn_create_approval_off(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, su: psycopg.Connection, rows: Rows
) -> None:
    """The exemption is the gate's to grant, not the definition's to claim: an unchecked
    definition claiming ``approval_off`` for ``agents.create`` and every request tool still has
    ``agents.create`` ask, while a request tool on the same run proceeds (the control)."""
    begin = await _publish_begin(
        app_engine,
        worker_engine,
        su,
        rows,
        untrusted=False,
        settings={n: ToolUseSetting(approval_off=True) for n in (*REQUEST_TOOLS, "agents.create")},
        unchecked=True,
    )
    control = await begin("agents.request_test_run")
    assert control.pending_action_id is None, "the control request tool asked per call"
    created = await begin("agents.create")
    assert created.pending_action_id is not None, (
        "M15 turned approval off for agents.create: the gate honoured a setting for a tool "
        f"outside EXEMPTABLE_TOOLS ({sorted(EXEMPTABLE_TOOLS)})"
    )
