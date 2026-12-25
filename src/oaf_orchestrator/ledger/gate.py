# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The one approval gate's inputs: what a run's pinned tools are, and the rule (P3-5d).

Contract M9 section 2 *Operation ledger*: ``begin_operation`` evaluates
``M05.ApprovalPolicy.approval_required(tool, use, run.untrusted_input_seen)`` with the pinned
``ToolUseSetting`` and creates the ``tool_approval`` itself; engines and tools never decide
approval. Everything the gate reads about a tool comes from the **run's own pins**, never from
the box:

* a **diagnostic** run's tools are M9's three pseudo-tools (``diagnostic/tools.py``);
* a **workflow** run's tools are its file output nodes' pins (``WORKFLOW_FILE_OUTPUTS``: a run
  file write, asking no approval) and, **by node**, each tool node's own frozen pin with that
  node's own settings (``RunTools.by_node``; M09 amended 2026-11-29, OpenAgenticFramework#671). Two
  nodes may pin one tool with different settings, so a pin alone never decides: the ledger finds
  the node from the step the frontier holds, under the run's lock;
* an **agent** run's tools are the ``tools`` of the frozen definition it executes (its published
  version, or a test run's snapshot), read again with the run's own credential
  (``agent_runs.spec_builder.read_definition``). A pin the definition does not name is not a tool
  of the run, whatever the box sends. Each pinned tool's descriptor is ``M05.describe_tool``'s,
  and its approval settings are the pinned tool's ``approval_off`` / ``safe_after_untrusted``.

**A tool M05 cannot describe fails closed** (``ResolvedTool.known`` false): every write/act call
of it waits for a person whatever its settings say, nothing of it is reconciled or keyed, and its
results count as outside text. The production client reads the run's pins from M05's internal
listener in one ``describe_tools`` call (``clients.py``), each pin answered as ``describe_tool``
would answer it (oaf-engines#30); a pin M05 refuses, a call that fails, or an M05 that cannot be
reached is that same fail-closed answer, for the one pin or for all of them. Nothing is cached:
every pass asks again, so a tool setting turned off reaches the very next call.

**Outside** (``ResolvedTool.outside``): the descriptor names a connection kind or hosts (M05
``ToolResult.untrusted``), or the tool is one of the static catalogue's
``UNTRUSTED_RESULT_TOOLS`` (S10-2).

**The recheck at proceed** (``still_allowed``): an approved ``tool_approval`` is spent on the call
it allows, but only after M9 has asked again whether the run may still make it. For a tool with a
connection kind, each bound connection of the run is read again through M05 (with the run's
credential, so a connection taken out of the run's scope or deleted is refused there) and, for
those of the tool's kind, M01 is asked ``connection.use`` on it -- the run-scoped action M05
declares for calling through a connection. A tool with no connection has no M01 action of its
own, so the check is that the run's credential is still live. Any refusal, a missing port, or a
tool M05 never described (its connection unknown) is a no. **A workflow node's call** is asked
about the node's own connection and no other, which must still fit the tool. Access revoked while
the run waited is ``rejected``, never a stale yes. Nothing runs on a guess.
"""

import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Protocol

from oaf_kernel.approval import approval_required
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m01_identity import Target, TargetRef
from oaf_kernel.contracts.m05_tools import (
    UNTRUSTED_RESULT_TOOLS,
    DescribedTool,
    ToolDescriptor,
    ToolRef,
    ToolUseSetting,
    connection_fits,
)
from oaf_kernel.contracts.m06_agents import FrozenAgent, PinnedAgentTool, pinned_models
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, ToolPin
from oaf_kernel.contracts.m15_assistant import ASSISTANT_DRAFT_TOOLS, ASSISTANT_PACKAGE
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import to_uuid
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.act_without_asking import build_facts_of, change_facts_of, waiver_of
from oaf_orchestrator.agent_runs.assistant import assistant_model
from oaf_orchestrator.agent_runs.quick_agent import read_quick_agent
from oaf_orchestrator.agent_runs.spec_builder import read_definition
from oaf_orchestrator.db import joined_or_new
from oaf_orchestrator.diagnostic.tools import PSEUDO_TOOLS, PseudoTool, declared, pin_of
from oaf_orchestrator.interpreter.graph import Graph
from oaf_orchestrator.interpreter.store import UnsupportedLanguage, load_state, read_frozen
from oaf_orchestrator.ports import Agents, AssistantDefinitions, Identity, Tools, Workflows

__all__ = [
    "CONNECTION_USE",
    "WORKFLOW_FILE_OUTPUT_KINDS",
    "AssistantFacts",
    "NodeTool",
    "OneApprovalGate",
    "ResolvedTool",
    "RunTools",
    "ToolResolver",
    "from_descriptor",
    "from_pseudo",
    "same_assistant_tool",
    "same_tool",
    "still_allowed",
    "unknown",
    "workflow_file_pin",
]

#: M05's run-scoped action for calling through a connection (``bound_connection`` run scope).
CONNECTION_USE = "connection.use"

_DEFINITION = text(
    """
    SELECT definition_kind, definition_id, definition_version, test_snapshot_id, node_id
      FROM m09_orchestrator.runs WHERE id = :id
    """
)
# The assistant's run: the model its start recorded (``assistant_model``), read from its own row.
_ASSISTANT_INPUT = text(
    """
    SELECT input FROM m09_orchestrator.runs WHERE id = :id AND definition_kind = 'assistant'
    """
)


@dataclass(frozen=True)
class ResolvedTool:
    """One pinned tool of one run, as the gate, the ledger and the untrusted marking read it.

    The attribute names are the pseudo-tool declaration's, so the ledger reads either the same
    way; ``descriptor`` is M05's, when the tool came from it.
    """

    tool_id: str
    effect: str
    accepts_idempotency_key: bool
    has_reconcile: bool
    approval_off: bool
    safe_after_untrusted: bool
    outside: bool
    known: bool
    connection_kind: str | None = None
    descriptor: ToolDescriptor | None = None
    #: The admin whose *act without asking* setting waived this pin's approval for this call
    #: (OpenAgenticFramework#572), or the build conversation's user for a first build
    #: (OpenAgenticFramework#591), recorded on the call's event; ``None`` when it was not waived.
    waived_by: str | None = None
    #: Which rule waived it, the event's ``approval``: ``act_without_asking`` or ``first_build``.
    waived_as: str | None = None
    #: A repeat under the ledger key is the same effect, so an unknown outcome is answered
    #: ``proceed`` (OpenAgenticFramework#655): the two file outputs, and nothing else.
    repeat_is_safe: bool = False
    #: A workflow node's own connection (OpenAgenticFramework#671): the only one the recheck of an
    #: approved call asks about. ``None`` when the node names none, and for every other run kind.
    node_connection: str | None = None


def from_pseudo(tool: PseudoTool) -> ResolvedTool:
    """A pseudo-tool: M9's own declaration, never outside (it calls the diag-sink only)."""
    return ResolvedTool(
        tool_id=tool.tool_id,
        effect=tool.effect,
        accepts_idempotency_key=tool.accepts_idempotency_key,
        has_reconcile=tool.has_reconcile,
        approval_off=tool.approval_off,
        safe_after_untrusted=tool.safe_after_untrusted,
        outside=False,
        known=True,
    )


#: The node kinds a workflow box writes a run file for, through the ledger (M09 section 9).
WORKFLOW_FILE_OUTPUT_KINDS = ("output.write_file", "output.artifact")


def workflow_file_pin(kind: str) -> ToolPin:
    """The pin a workflow box sends for a file output node: the node kind itself, built in, so no
    package and no digest (oaf-box ``executor/outputs.file_pin``)."""
    return ToolPin(
        package=None, package_version=None, tool_id=kind, schema_version=1, identity_digest=None
    )


def _workflow_file_output(kind: str) -> ResolvedTool:
    """A file output node as the gate reads it.

    It stores a file owned by the run itself and nothing else, so it asks no approval, before or
    after outside text (there is no person-facing effect to approve; the file is the run's output),
    and its result is never outside text: it is the platform's own ``FileRef``. It is still a
    ``write_act`` through the ledger, which is what keeps a re-claimed step from storing a second
    file. It has no reconcile and needs none: the box sends the ledger key to M18, which stores one
    file per key, so a write whose outcome is unknown is made again (M09 section 9,
    OpenAgenticFramework#655)."""
    return ResolvedTool(
        tool_id=kind,
        effect="write_act",
        accepts_idempotency_key=False,
        has_reconcile=False,
        approval_off=True,
        safe_after_untrusted=True,
        outside=False,
        known=True,
        repeat_is_safe=True,
    )


#: Every workflow run's pins that no node decides, by exact pin. Only these two: a ``tool.call`` or
#: ``output.message`` node's pin is decided by its node (``RunTools.by_node``), and
#: ``output.webhook`` has none.
WORKFLOW_FILE_OUTPUTS: dict[str, ResolvedTool] = {
    workflow_file_pin(kind).model_dump_json(): _workflow_file_output(kind)
    for kind in WORKFLOW_FILE_OUTPUT_KINDS
}


def from_descriptor(descriptor: ToolDescriptor, use: PinnedAgentTool) -> ResolvedTool:
    """A pinned tool M05 described, with its agent's approval settings."""
    return ResolvedTool(
        tool_id=descriptor.tool_id,
        effect=descriptor.effect,
        accepts_idempotency_key=descriptor.accepts_idempotency_key,
        has_reconcile=descriptor.reconcile_operation is not None,
        approval_off=use.approval_off,
        safe_after_untrusted=use.safe_after_untrusted,
        outside=(
            descriptor.connection_kind is not None
            or bool(descriptor.hosts)
            or descriptor.tool_id in UNTRUSTED_RESULT_TOOLS
        ),
        known=True,
        connection_kind=descriptor.connection_kind,
        descriptor=descriptor,
    )


def unknown(use: PinnedAgentTool) -> ResolvedTool:
    """A pinned tool M05 could not describe: the most guarded reading of every field."""
    return ResolvedTool(
        tool_id=use.pin.tool_id,
        effect="write_act",
        accepts_idempotency_key=False,
        has_reconcile=False,
        approval_off=False,
        safe_after_untrusted=False,
        outside=True,
        known=False,
    )


def _pin_key(pin: ToolPin) -> str:
    return pin.model_dump_json()


@dataclass(frozen=True)
class AssistantFacts:
    """What an assistant run's definition says about its targets, for the change-risk gate
    (OpenAgenticFramework#597): the workspace setting's targets while it is on (``None`` when it
    is off or unreadable), its enabler, and the conversation's never-published creates
    (``build_waiver.unpublished``), which are decided as before and never classified."""

    waiver_targets: frozenset[str] | None = None
    waiver_by: str | None = None
    unpublished: frozenset[str] = frozenset()
    #: A change conversation's *Change and publish without asking* while on
    #: (OpenAgenticFramework#634): its one target, that target's kind, and the conversation's user
    #: it answers in the name of. ``None`` when off, absent or unreadable.
    change_target: str | None = None
    change_kind: str | None = None
    change_by: str | None = None


@dataclass(frozen=True)
class NodeTool:
    """One workflow node's own pin, and that tool with that node's own approval settings."""

    pin: ToolPin
    tool: ResolvedTool


@dataclass(frozen=True)
class RunTools:
    """Every tool one run pins, by its exact pin, and the connections its definition binds.
    ``assistant`` is set for an assistant run only (OpenAgenticFramework#597). ``by_node`` is a
    workflow run's tool nodes: ``find`` never answers one of them, because which node is calling is
    decided under the run's lock (``ledger/service.py``)."""

    by_pin: dict[str, ResolvedTool] = field(default_factory=dict)
    bound_connection_ids: frozenset[str] = frozenset()
    assistant: AssistantFacts | None = None
    by_node: dict[str, NodeTool] = field(default_factory=dict)

    def find(self, pin: ToolPin) -> ResolvedTool | None:
        """The tool this exact pin names (package, version, schema version and digest), or
        ``None`` when the run pins no such tool."""
        return self.by_pin.get(_pin_key(pin))

    @property
    def any_outside(self) -> bool:
        return any(tool.outside for tool in self.by_pin.values()) or any(
            node.tool.outside for node in self.by_node.values()
        )

    def names(self, pin: ToolPin) -> bool:
        """Whether some workflow node's own pin is exactly this one."""
        return any(node.pin == pin for node in self.by_node.values())

    def outside(self, pin: ToolPin | None) -> bool:
        """Whether a call recorded under ``pin`` may have returned outside text: a pin the run
        does not name, or ``None``, is judged as outside, and one that several workflow nodes pin
        is outside when any of those nodes reaches outside."""
        if pin is None:
            return True
        tool = self.find(pin)
        found = [] if tool is None else [tool]
        found.extend(node.tool for node in self.by_node.values() if node.pin == pin)
        return not found or any(one.outside for one in found)


class ApprovalGate(Protocol):
    """The one approval gate, as ``begin_operation`` asks it (Gaps G9)."""

    def approval_required(self, tool: ResolvedTool, untrusted_input_seen: bool) -> bool: ...


class OneApprovalGate:
    """M05's rule (``oaf_kernel.approval.approval_required``), evaluated here and only here.

    A tool M05 described is decided by the kernel function with its pinned ``ToolUseSetting``; a
    pseudo-tool by the same rule over its own declaration; a tool M05 could not describe always
    waits for a person.
    """

    def approval_required(self, tool: ResolvedTool, untrusted_input_seen: bool) -> bool:
        if not tool.known:
            return True
        if tool.descriptor is not None:
            use = ToolUseSetting(
                approval_off=tool.approval_off, safe_after_untrusted=tool.safe_after_untrusted
            )
            return approval_required(tool.descriptor, use, untrusted_input_seen)
        if tool.effect != "write_act":
            return False
        return (not tool.approval_off) or (untrusted_input_seen and not tool.safe_after_untrusted)


#: The assistant tools this gate will honour an ``approval_off`` for. **The contract's list, not a
#: copy of it.**
#:
#: It was two names written out by hand, from a ruling that named two tools -- and M15's
#: ``ASSISTANT_DRAFT_TOOLS`` had four, because ``agents.add_tool`` and ``agents.remove_tool`` are
#: the *same call* as ``agents.update_draft`` (``oaf_box`` builds all three through one
#: ``_change_draft``). A gate exempting two of them and re-gating the other two under different
#: names is not a policy anyone could explain, and it left most of an agent build still asking for
#: approval per call. The ruling of 23 Nov widened it to four deliberately.
#:
#: So this binds to the contract rather than restating it: a tool the contract stops calling a
#: draft tool stops being exemptable here, in the same commit, with nothing to keep in step by
#: hand. What does **not** come from the contract is the decision to honour it at all -- the gate
#: grants the exemption and M15 only claims it, so a tool outside this set stays gated however the
#: definition describes it.
#:
#: **And the ceiling is still this module's**, which the binding alone gave away. A round put it
#: plainly: tying the set to an upstream constant protects against a *definition* inventing an
#: exemption and hands the ceiling to whoever edits that constant -- a kernel that added a publish
#: tool to ``ASSISTANT_DRAFT_TOOLS`` would silently make publishing exemptable here. Tests would
#: have caught it at CI, which is not the same as the code refusing it. So the set is the
#: contract's **minus what this gate will never exempt**, and the subtraction is what makes the
#: sentence "creating keeps asking" true at runtime rather than by agreement.
#:
#: Creating is on it too (OpenAgenticFramework#508): the workflow draft tools joined the
#: contract's set, and ``workflows.create`` sits beside them in the same family. It makes a
#: workflow rather than editing a draft, so the gate refuses to exempt it, and ``agents.create``,
#: whatever the contract later says. (The test-run request tools were here too until #529, below.)
#:
#: **Publishing left this list on 2026-11-26 (OpenAgenticFramework#529), and only for
#: ``approval_off``.** The person approves a publication on the ``assistant_change`` card the
#: two-call protocol creates; call 2 sends ``publishAgent`` / ``publishWorkflow`` with
#: ``approved_action_id``, which M06 and M08 refuse from a run unless a person approved that action
#: for that draft revision and ``content_hash`` and it is unused (M09 R14). That approval is not
#: this gate's and nothing here can waive it. What this gate added in front of it was a per-call
#: prompt on each of the two calls -- three approvals for one publish, measured. So the publish
#: tools are exemptable here; after outside content see ``SAFE_AFTER_UNTRUSTED_TOOLS``.
#: **The test-run request tools left with them, on the same terms** (OpenAgenticFramework#529,
#: same E2E): call 1 creates the "Run a test" card, call 2's ``startAgentTestRun`` /
#: ``startWorkflowTestRun`` is refused by M06 / M08 from a run without that approval at the
#: revision and content hash (M08 also binds the request). The ``.confirmed`` step names went with
#: their tools: a step has no pin of its own, so the gate never saw them.
NEVER_EXEMPT = frozenset({"agents.create", "workflows.create"})

EXEMPTABLE_TOOLS = ASSISTANT_DRAFT_TOOLS - NEVER_EXEMPT

#: The assistant tools the workspace's *act without asking* setting may waive
#: (OpenAgenticFramework#572, M09 *Amendments (2026-11-27)*): every section 3 tool that writes or
#: acts, **except** ``connections.request_setup`` (``QUESTION_TOOLS``: no setting decides it).
#: Written out here, not read from the kernel, so the ceiling stays this module's: a tool M15 later
#: adds is gated until this list names it. Only an assistant run's own pins ever reach this.
ACT_WITHOUT_ASKING_TOOLS = frozenset(
    {
        "agents.create",
        "agents.update_draft",
        "agents.add_tool",
        "agents.remove_tool",
        "agents.lock",
        "agents.request_test_run",
        "agents.request_publish",
        "workflows.create",
        "workflows.add_node",
        "workflows.remove_node",
        "workflows.connect_nodes",
        "workflows.disconnect",
        "workflows.set_mapping",
        "workflows.lock",
        "workflows.request_test_run",
        "workflows.request_publish",
        # Its card is a change-risk card, waived where those are (OpenAgenticFramework#657).
        "workflows.request_triggers",
        "onboarding.ask",
        "onboarding.save_profile",
        # A catalogue import's request tool (OpenAgenticFramework#598 item 2).
        "apis.request_add",
    }
)

#: The tools a build conversation's own build waives (OpenAgenticFramework#591, M09 *Amendments
#: (2026-11-27, OpenAgenticFramework#591)* item 1): creating, which makes only a new draft. Written
#: out here, like ``ACT_WITHOUT_ASKING_TOOLS``. Every other section 3 tool a first build uses is
#: already ungated (the draft and request tools, OpenAgenticFramework#571 and #529).
FIRST_BUILD_TOOLS = frozenset({"agents.create", "workflows.create"})

#: The assistant tools whose only effect is a question a person answers (OpenAgenticFramework#667,
#: M09 *Amendments (2026-11-28, OpenAgenticFramework#667)*): decided without a call approval in
#: every assistant run, outside content or not, whatever M15 sends and whether any switch is on.
#: ``connections.request_setup`` creates a ``form`` naming a connection kind, or with ``action_id``
#: reads that form back (one tool, one pin). An approval in front of it asked the person whether
#: they may be asked. The person still connects the account in M05's screen (M15 rule 5), and
#: nothing that uses, creates, shares or changes a connection belongs here. Written out, like the
#: sets above, and never in ``ACT_WITHOUT_ASKING_TOOLS``: no setting decides it.
QUESTION_TOOLS = frozenset({"connections.request_setup"})

#: The tools whose ``safe_after_untrusted`` this gate honours: the exemptable set and nothing else.
#: For every other pin it is forced off, so a tool acting outside the draft (``agents.create``,
#: ``workflows.create``, and any tool an agent or workflow calls) asks per call after outside
#: content whatever M15 claims.
#:
#: **Owner decision A, 2026-11-27 (OpenAgenticFramework#571):** the draft edit tools carry it too.
#: A draft is never live; the test-run or publish card a person approves -- bound to the revision
#: and content hash it shows, used once -- is the checkpoint before anything runs or goes public.
#: Measured before: with one model, ``tools.find`` marked the run untrusted and every later
#: ``agents.update_draft`` raised a ``tool_approval``, four or more in two minutes. Until then only
#: the request tools were here (OpenAgenticFramework#548), and before that none.
SAFE_AFTER_UNTRUSTED_TOOLS = EXEMPTABLE_TOOLS


logger = logging.getLogger(__name__)


class ToolResolver:
    """Reads a run's pinned tools from the platform's own record (module docstring)."""

    def __init__(
        self,
        *,
        engine: AsyncEngine,
        agents: Agents | None = None,
        tools: Tools | None = None,
        assistant: AssistantDefinitions | None = None,
        workflows: Workflows | None = None,
    ) -> None:
        self._engine = engine
        self._agents = agents
        self._tools = tools
        #: M08's frozen graph, for a workflow run's own nodes. Without it a workflow run's begin is
        #: refused, never decided on a graph nobody read.
        self._workflows = workflows
        #: M15's definition, for an assistant run's own pins. Without it an assistant run's begin
        #: is refused rather than given the diagnostic pseudo-tools, which is what this fixes.
        self._assistant = assistant

    async def run_tools(self, ctx: TenantContext, run_id: str) -> RunTools | None:
        """The run's tools, or ``None`` when the run is not found behind the wall.

        Raises what M06 raises when an agent run's definition cannot be read, and
        ``platform.unavailable`` in four cases: no M06 port for an agent run, no M15 port for an
        assistant run, no M08 port (or a graph it cannot evaluate) for a workflow run, and a
        definition kind this release has no pin set for.
        """
        found, frozen, definition_kind = await self._frozen(ctx, run_id)
        if not found:
            return None
        if frozen is None and definition_kind == "assistant":
            # **The assistant run's own pins (oaf-orchestrator#127).** This branch used to be
            # reached by every non-agent run and answered with the three *diagnostic*
            # pseudo-tools, so an assistant run pinned those and nothing else: its first
            # write/act call with a real tool was refused ``request.validation`` on field
            # ``tool``, the box exited 70, and no agent was ever published. M15 fixes the
            # assistant's ``tool_pins`` for the run and ``engine/boxspec.assistant_frozen``
            # already hands the box exactly those, so the gate was refusing calls the platform
            # had itself authorised.
            if self._assistant is None:
                # Fails closed, as the agent path does without M06: refused, never guessed.
                raise ApiError("platform.unavailable", status=503, details={"operation": "m15"})
            # **Bound to this run by M15, not by this code.** ``get_assistant_definition`` takes
            # the claimed run's own credential and refuses another run's or a run that is not an
            # assistant run (``auth.forbidden``, ``assistant.not_assistant_run``; see
            # ``ports.AssistantDefinitions``). That guarantee is the boundary this relies on, named
            # here because a review round rightly asked what binds the answer to the asker.
            definition = await self._assistant.get_assistant_definition(ctx, run_id)
            pins: dict[str, ResolvedTool] = {}
            # **Per tool, from M15, and never a sweep.** This used to build every use bare,
            # because the alternative on offer was ``engine/boxspec.assistant_frozen``'s
            # ``approval_off=True`` for *every* pin -- and a review round called that a blanket
            # bypass and was right. The product decision that comment asked for has since been
            # made (23 Nov): an assistant's draft edits do not need per-call approval, and
            # publishing still does. That is a decision **per tool**, so it arrives as a map M15
            # fills and this reads, not as a flag this sets for everything it sees.
            #
            # **Absent is the old behaviour, deliberately.** ``AssistantDefinition`` is
            # ``extra="forbid"``, so a reader has to ship before an emitter or every assistant run
            # fails validation (the ``idle_pause_s`` precedent, oaf-kernel#175). Until M15 sends
            # the field there is nothing here to read and every call stays gated, which is what
            # makes this safe to land first.
            # **The exemption is this module's to grant, not M15's to claim.** A round found the
            # first version delegating it: a settings entry naming the publish tool would have
            # turned approval off for publishing. The gate is the authoritative decision (the
            # paragraph above says so), so it honours a setting only for a tool it already agrees
            # may be exempt, and a name it does not know stays gated whatever M15 sends. The publish
            # tools are exemptable since OpenAgenticFramework#529 (their approval is the change
            # card M06 and M08 require); ``safe_after_untrusted`` is honoured on the exemptable set
            # only (see ``SAFE_AFTER_UNTRUSTED_TOOLS``).
            settings = getattr(definition, "tool_settings", None)
            if not isinstance(settings, Mapping):
                # Absent, None, or a shape this release cannot read. "I could not read it" is not
                # "there is nothing to honour": both end with every call gated.
                settings = {}
            # **Act without asking** (OpenAgenticFramework#572): M15 states the workspace setting
            # (read at every call, so turning it off reaches this run's next call); this gate
            # decides what it waives, from its own list. The setting is read by the one validator
            # the pending actions use too (``act_without_asking.waiver_of``), which fails closed.
            waiver = waiver_of(definition)
            enabled_by = None if waiver is None else waiver.enabled_by
            # **A first build** (OpenAgenticFramework#591): in a build conversation the create
            # tools ask nothing, outside content or not (owner decision A: a create makes only a
            # new draft). Read by one strict validator, which fails closed; the workspace setting
            # is read first, so a call it waives is attributed to it.
            build = build_facts_of(definition)
            # Decided per pin first, then described in one call: this runs at every tool call,
            # and asking M05 about ~40 pins one after another cost ~2.5 s (oaf-orchestrator#21),
            # eight at a time still ~1.35 s, the listener being the bottleneck.
            jobs: list[tuple[str, PinnedAgentTool, str | None, str | None]] = []
            for pin in definition.tool_pins:
                by: str | None
                why: str | None
                if enabled_by is not None and pin.tool_id in ACT_WITHOUT_ASKING_TOOLS:
                    by, why = enabled_by, "act_without_asking"
                elif build is not None and pin.tool_id in FIRST_BUILD_TOOLS:
                    by, why = build.owner, "first_build"
                else:
                    by = why = None
                if by is not None:
                    waived = PinnedAgentTool(pin=pin, approval_off=True, safe_after_untrusted=True)
                    jobs.append((_pin_key(pin), waived, by, why))
                    continue
                if pin.tool_id in QUESTION_TOOLS:
                    # Nobody's setting: not marked as waived. An unknown tool still asks.
                    asks = PinnedAgentTool(pin=pin, approval_off=True, safe_after_untrusted=True)
                    jobs.append((_pin_key(pin), asks, None, None))
                    continue
                setting = settings.get(pin.tool_id) if pin.tool_id in EXEMPTABLE_TOOLS else None
                # **`is True`, not truthiness.** `approval_off="false"` or `"0"` is a non-empty
                # string, and `bool()` of either is True -- so a malformed setting would have
                # granted the exemption it was trying to describe.
                safe_after_untrusted = getattr(setting, "safe_after_untrusted", None) is True
                if pin.tool_id not in SAFE_AFTER_UNTRUSTED_TOOLS:
                    safe_after_untrusted = False
                use = PinnedAgentTool(
                    pin=pin,
                    approval_off=getattr(setting, "approval_off", None) is True,
                    safe_after_untrusted=safe_after_untrusted,
                )
                jobs.append((_pin_key(pin), use, None, None))
            described = await self._resolve_all(
                ctx, [use for _, use, _, _ in jobs], same=same_assistant_tool
            )
            for (key, _, by, why), resolved in zip(jobs, described, strict=True):
                if by is not None and resolved.known:
                    resolved = replace(resolved, waived_by=by, waived_as=why)
                pins[key] = resolved
            change = change_facts_of(definition)
            facts = AssistantFacts(
                waiver_targets=None if waiver is None else frozenset(waiver.targets),
                waiver_by=enabled_by,
                unpublished=frozenset() if build is None else frozenset(build.unpublished),
                change_target=None if change is None else change.target_id,
                change_kind=None if change is None else change.target_kind,
                change_by=None if change is None else change.owner,
            )
            return RunTools(by_pin=pins, assistant=facts)
        if frozen is None and definition_kind == "diagnostic":
            # Only a diagnostic run, which is what the pseudo-tools are for. This was a catch-all
            # for every non-agent kind, which is how the assistant came to pin them; a kind this
            # release does not know would have inherited the same fault silently.
            return RunTools(
                by_pin={_pin_key(pin_of(t)): from_pseudo(PSEUDO_TOOLS[t]) for t in PSEUDO_TOOLS}
            )
        if frozen is None and definition_kind == "workflow":
            # A workflow run's file output nodes (OpenAgenticFramework#635), and its tool nodes'
            # own pins (OpenAgenticFramework#671).
            return RunTools(
                by_pin=dict(WORKFLOW_FILE_OUTPUTS), by_node=await self._by_node(ctx, run_id)
            )
        if frozen is None:
            # Fails closed on a kind this release has no pin set for, rather than handing out the
            # diagnostic write tools. It **refuses**, rather than answering an empty pin set: an
            # empty answer reads as "nothing is pinned" from a gate that never looked.
            raise ApiError(
                "platform.unavailable", status=503, details={"definition_kind": definition_kind}
            )
        uses = list(frozen.tools)
        described = await self._resolve_all(ctx, uses)
        by_pin = {_pin_key(use.pin): r for use, r in zip(uses, described, strict=True)}
        return RunTools(by_pin=by_pin, bound_connection_ids=frozen.bound_connection_ids)

    async def _by_node(self, ctx: TenantContext, run_id: str) -> dict[str, NodeTool]:
        """Each tool node of the run's frozen graph (its version, or a test run's snapshot), with
        its own pin, its own approval settings and its own connection."""
        if self._workflows is None:
            raise ApiError("platform.unavailable", status=503, details={"operation": "m08"})
        async with joined_or_new(self._engine, ctx) as conn:
            state = await load_state(conn, run_id)
        try:
            graph: Graph = await read_frozen(self._workflows, ctx, state)
        except UnsupportedLanguage:
            raise ApiError(
                "platform.unavailable", status=503, details={"operation": "m08"}
            ) from None
        found: dict[str, NodeTool] = {}
        nodes: list[tuple[str, ToolPin, PinnedAgentTool]] = []
        first: dict[str, PinnedAgentTool] = {}
        for node in graph.nodes:
            pin = graph.tool_pin(node.id)
            if pin is None:
                continue
            # ``is True``, not truthiness, as the assistant's settings are read: a malformed
            # setting never grants what it was trying to describe.
            use = PinnedAgentTool(
                pin=pin,
                approval_off=node.settings.get("approval_off") is True,
                safe_after_untrusted=node.settings.get("safe_after_untrusted") is True,
            )
            nodes.append((node.id, pin, use))
            first.setdefault(_pin_key(pin), use)
        # Each pin described once, all in one call, with the settings of the first node naming it.
        keys = list(first)
        described = dict(
            zip(keys, await self._resolve_all(ctx, [first[k] for k in keys]), strict=True)
        )
        for node_id, pin, use in nodes:
            tool = described[_pin_key(pin)]
            connection = graph.connection_of(node_id)
            if tool.known:
                # This node's settings, not those of the node the tool was first described for.
                # A tool nobody could describe keeps the most guarded reading of both.
                tool = replace(
                    tool,
                    approval_off=use.approval_off,
                    safe_after_untrusted=use.safe_after_untrusted,
                )
            found[node_id] = NodeTool(
                pin=pin,
                tool=replace(
                    tool,
                    # A call through a connection may answer outside text whatever the tool is.
                    outside=tool.outside or connection is not None,
                    node_connection=connection,
                ),
            )
        return found

    async def pinned_models(
        self, ctx: TenantContext, run_id: str
    ) -> frozenset[tuple[str, str]] | None:
        """The ``(provider_id, model_name)`` pairs the run's frozen definition pins (M06
        ``pinned_models``: its model and its fallback list), which is all ``run.llm_call.started``
        may name (oaf-kernel#178). For the meta assistant's run, the one model its start recorded
        (``agent_runs.assistant.assistant_model``: the pair M15 read for the conversation, which is
        also the scope's one provider and the definition's ``provider_ref``, ruling R22). Empty for
        a run of another kind, which pins no model; ``None`` when the run is not found behind the
        wall. Raises what ``run_tools`` raises when the definition cannot be read: never an empty
        answer that would read as "nothing pinned" without having looked, nor one that would
        admit anything."""
        found, frozen, _kind = await self._frozen(ctx, run_id)
        if not found:
            return None
        if frozen is None:
            return await self._assistant_model(ctx, run_id)
        return pinned_models(frozen)

    async def _assistant_model(self, ctx: TenantContext, run_id: str) -> frozenset[tuple[str, str]]:
        """The assistant run's recorded model as its one pinned pair; empty for any other run, and
        for an assistant run whose input names no model (its start refuses that, so nothing)."""
        async with joined_or_new(self._engine, ctx) as conn:
            row = (
                await conn.execute(_ASSISTANT_INPUT, {"id": str(to_uuid(run_id, "run"))})
            ).one_or_none()
        if row is None or not isinstance(row.input, dict):
            return frozenset()
        model = assistant_model(row.input)
        return frozenset() if model is None else frozenset({(model.provider_id, model.model_name)})

    async def _frozen(
        self, ctx: TenantContext, run_id: str
    ) -> tuple[bool, FrozenAgent | None, str | None]:
        """Whether the run is behind the wall, its frozen definition if it is an agent or a quick
        agent run, and its definition **kind**.

        The kind is answered because "no frozen definition" is not one case: a diagnostic run has
        none and takes the pseudo-tools, while an assistant run has none and takes M15's pins. The
        caller could not tell them apart, which is oaf-orchestrator#127.
        """
        async with joined_or_new(self._engine, ctx) as conn:
            row = (
                await conn.execute(_DEFINITION, {"id": str(to_uuid(run_id, "run"))})
            ).one_or_none()
        if row is None:
            return False, None, None
        if row.definition_kind == "quick_agent":
            # Its own node of the parent's pinned graph (OpenAgenticFramework#741): its one model,
            # and no tools, so it pins exactly that model and no tool.
            if self._workflows is None:
                raise ApiError("platform.unavailable", status=503, details={"operation": "m08"})
            quick = DefinitionRef(
                kind="quick_agent",
                id=row.definition_id,
                version=row.definition_version,
                test_snapshot_id=row.test_snapshot_id,
                node_id=row.node_id,
            )
            return True, await read_quick_agent(self._workflows, ctx, quick), "quick_agent"
        if row.definition_kind != "agent":
            return True, None, row.definition_kind
        if self._agents is None:
            raise ApiError("platform.unavailable", status=503, details={"operation": "m06"})
        definition = DefinitionRef(
            kind="agent",
            id=row.definition_id,
            version=row.definition_version,
            test_snapshot_id=row.test_snapshot_id,
        )
        return True, await read_definition(self._agents, ctx, definition), "agent"

    async def _resolve_all(
        self,
        ctx: TenantContext,
        uses: Sequence[PinnedAgentTool],
        *,
        same: Callable[[ToolDescriptor, ToolPin], bool] | None = None,
    ) -> list[ResolvedTool]:
        """Every use resolved, in the given order, with **one** M05 call for all the pins it
        describes (``describe_tools``). Each pin is answered as ``describe_tool`` would answer it,
        so the answers are the ones asking pin by pin gave: a pin M05 refuses is ``unknown``, and
        so is one whose descriptor is another version of the tool. A refused call, or an answer
        that does not match the refs one for one, makes **every** pin it was asked for
        ``unknown``: nothing it said may loosen the gate (module docstring). A failure that is not
        an ``ApiError`` is raised as itself, as it was when each pin was asked alone. ``same``
        says whether an answer is the pin's tool: ``same_tool`` unless given."""
        same = same or same_tool
        resolved: list[ResolvedTool | None] = []
        asked: list[int] = []
        for i, use in enumerate(uses):
            pseudo = declared(use.pin)
            if pseudo is not None:
                # M9's own declaration, with the agent's settings for it (they default to "ask").
                resolved.append(
                    replace(
                        from_pseudo(pseudo),
                        approval_off=use.approval_off,
                        safe_after_untrusted=use.safe_after_untrusted,
                    )
                )
            elif self._tools is None:
                resolved.append(unknown(use))
            else:
                resolved.append(None)
                asked.append(i)
        if asked and self._tools is not None:
            refs = [
                ToolRef(tool_id=uses[i].pin.tool_id, schema_version=uses[i].pin.schema_version)
                for i in asked
            ]
            try:
                answers: list[DescribedTool] | None = await self._tools.describe_tools(ctx, refs)
            except ApiError:
                # M05 refused or is unreachable: no descriptor for any pin (module docstring).
                answers = None
            if answers is None or len(answers) != len(asked):
                for i in asked:
                    resolved[i] = unknown(uses[i])
            else:
                for position, (i, answer) in enumerate(zip(asked, answers, strict=True)):
                    descriptor = answer.descriptor
                    if descriptor is not None and not same(descriptor, uses[i].pin):
                        # Bound to its request by position: an entry naming any other tool,
                        # schema version, package, version or digest than the ref asked there
                        # (reordered, substituted) decides nothing for that pin. An assistant's
                        # pin is not held to the version and digest (``same_assistant_tool``).
                        logger.warning(
                            "describe_tools answer %d is not the pin asked at that position",
                            position,
                        )
                        descriptor = None
                    resolved[i] = _described(descriptor, uses[i])
        return [r if r is not None else unknown(u) for r, u in zip(resolved, uses, strict=True)]


def _described(descriptor: ToolDescriptor | None, use: PinnedAgentTool) -> ResolvedTool:
    """One pin from M05's answer for it: ``unknown`` for no descriptor (M05 refused the pin), or
    for an answer about another tool than the one pinned, which the caller passes as none."""
    if descriptor is None:
        return unknown(use)
    return from_descriptor(descriptor, use)


def same_tool(descriptor: ToolDescriptor, pin: ToolPin) -> bool:
    """Whether M05's answer is the pinned tool itself: id, version, package and digest."""
    return (
        descriptor.tool_id,
        descriptor.schema_version,
        descriptor.package,
        descriptor.package_version,
        descriptor.identity_digest,
    ) == (pin.tool_id, pin.schema_version, pin.package, pin.package_version, pin.identity_digest)


def same_assistant_tool(descriptor: ToolDescriptor, pin: ToolPin) -> bool:
    """``same_tool`` for a pin of the assistant's own package: id, schema version and package.

    M15 pins every tool at the newest stored copy of ``oaf/assistant``, while M05 names the copy
    that first registered the schema version. After an upgrade the two differ for every tool the
    newer copy did not change (oaf-orchestrator#43). M05 refuses a schema version registered again
    with other contents, so the descriptor is the pinned tool's whichever copy it names."""
    if pin.package != ASSISTANT_PACKAGE:
        return same_tool(descriptor, pin)
    return (descriptor.tool_id, descriptor.schema_version, descriptor.package) == (
        pin.tool_id,
        pin.schema_version,
        pin.package,
    )


async def still_allowed(
    ctx: TenantContext,
    tool: ResolvedTool,
    bound_connection_ids: Iterable[str],
    *,
    identity: Identity | None,
    tools: Tools | None,
) -> bool:
    """Whether the run may still make an approved call now (module docstring)."""
    if identity is None or not tool.known:
        # A tool M05 never described: whether it calls through a connection is unknown, so
        # nothing about the run's access to one can be confirmed. Never assumed to have none.
        return False
    try:
        if not await identity.is_credential_live(ctx):
            return False
        if tool.node_connection is not None:
            if tools is None or tool.descriptor is None:
                return False
            info = await tools.get_connection(ctx, tool.node_connection)
            if not connection_fits(tool.descriptor, info.kind):
                return False
            ref = TargetRef(kind="connection", id=tool.node_connection)
            await identity.authorize(ctx, CONNECTION_USE, Target(ref=ref))
            return True
        if tool.connection_kind is None:
            return True
        if tools is None:
            return False
        matched = 0
        for connection_id in sorted(bound_connection_ids):
            info = await tools.get_connection(ctx, connection_id)
            if info.kind != tool.connection_kind:
                continue
            await identity.authorize(
                ctx, CONNECTION_USE, Target(ref=TargetRef(kind="connection", id=connection_id))
            )
            matched += 1
    except ApiError:
        return False
    return matched > 0
