# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M9's ``OperationLedger``: begin, complete and read one write/act call (P2-3b).

Contract M9 section 2 *Operation ledger* and its *begin_operation rules*. Every write/act call a
box makes goes through ``begin_operation`` first (rule 4: effects at most once), and the answer is
one of six:

``proceed``         make the call now; the intent is recorded under this claim's generation.
``return_result``   the call already succeeded (or was reconciled): here is its result, do not call.
``reconcile``       an earlier attempt may have made the call: ask the tool whether it did, and
                    report what it says with ``complete_operation``.
``await_approval``  a person must answer first (the one approval gate, or an unknown outcome the
                    tool cannot reconcile); the run is ``waiting`` and its box will be stopped.
``rejected``        a person said no; the engine returns it to the agent as a tool error.
``refused_stale``   never answered here: a stale generation is the error
                    ``run_operation.stale_fencing``, which is what the HTTP door can carry.

**The order of every operation is the same**: the caller's kind and its own run (a run credential
reaches its own ledger and nothing else), then the run row ``FOR UPDATE`` -- generation, status --
then the intents an earlier claim left are marked unknown, then the entry ``FOR UPDATE``. The run
row is the lock that orders a box call against a claim, a cancel and a run end, so a decision is
always made against the generation that is still the run's when it commits.

**The approval gate** (``ledger/gate.py``, P3-5d) is M05's ``approval_required`` over the run's
**own** pinned tool -- a diagnostic run's pseudo-tool, an agent run's frozen tool with its pinned
``ToolUseSetting`` -- and the run's ``untrusted_input_seen``, which only M9 sets. A pin the run
does not name is refused before anything is written. An approved ``tool_approval`` allows one call:
it is spent (``used_at``) by the ``begin_operation`` that answers ``proceed``, and only after
``gate.still_allowed`` has asked M01 and M05 again whether the run may still make it.

**Untrusted input from the ledger** ((b) of section 2): a ``complete_operation`` that settles a
call of a tool whose pinned descriptor reaches outside sets ``untrusted_input_seen`` in the same
transaction, with ``run.input.marked_untrusted`` the first time.
"""

import json
import logging
from dataclasses import dataclass
from typing import Any

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m07_engines import EngineDescriptor, get_engine
from oaf_kernel.contracts.m09_orchestrator import (
    CHANGE_RISK_TOOL_WRITES,
    CHANGE_RISK_UNCLASSIFIED_TOOLS,
    ERROR_CODES,
    ChangeRisk,
    LedgerAction,
    LedgerDecision,
    LedgerEntry,
    LedgerState,
    OperationIntent,
    OperationOutcome,
    ProposedCall,
    RunEventIn,
    ToolPin,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid, new_id, to_uuid
from oaf_kernel.pagination import Page, PageParams, decode_cursor, encode_cursor
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from oaf_orchestrator.db import joined_or_new
from oaf_orchestrator.diagnostic.tools import PseudoTool
from oaf_orchestrator.events import insert_events
from oaf_orchestrator.interpreter.frontier import Frontier
from oaf_orchestrator.ledger.gate import (
    ApprovalGate,
    OneApprovalGate,
    ResolvedTool,
    RunTools,
    ToolResolver,
    still_allowed,
)
from oaf_orchestrator.ledger.keys import operation_key
from oaf_orchestrator.ledger.store import COLUMNS, entry_view, mark_lost_intents, operation_event
from oaf_orchestrator.pending.store import CANCEL_REQUESTED, action_event
from oaf_orchestrator.ports import (
    Agents,
    AssistantDefinitions,
    ClassifiesChanges,
    Identity,
    Tools,
    Workflows,
)

logger = logging.getLogger(__name__)

__all__ = ["ApprovalGate", "DeclaredApprovalGate", "OperationLedgerService"]

_TERMINAL = frozenset({"succeeded", "failed", "cancelled", "timed_out"})
_SETTLED = frozenset({"succeeded", "reconciled"})
#: The step id's bounds, as the table's CHECK states them: refused before any write.
_STEP_ID_MAX = 200

_RUN_LOCKED = text(
    """
    SELECT status, status_reason, fencing, untrusted_input_seen, summary_only, engine_id,
           engine_version, definition_kind, program_counter
      FROM m09_orchestrator.runs WHERE id = :id FOR UPDATE
    """
)
_ENTRY_LOCKED = text(
    f"SELECT {COLUMNS} FROM m09_orchestrator.operation_ledger "
    "WHERE key = :key AND run_id = :run FOR UPDATE"
)
# ``get_operation`` reads without a lock, and shows an intent of an earlier claim as what it is --
# an unknown outcome -- even before the next ledger call or claim has written that down.
_ENTRY_SEEN = text(
    """
    SELECT o.key, o.run_id, o.step_id, o.item_index, o.tool, o.args_digest,
           CASE WHEN o.state = 'intended' AND o.proceeded AND o.fencing < r.fencing
                THEN 'outcome_unknown' ELSE o.state END AS state,
           o.fencing, o.result, o.error, o.reconcile_fencing, o.gate_action_id, o.proceeded,
           o.change_risk, o.created_at, o.updated_at
      FROM m09_orchestrator.operation_ledger AS o
      JOIN m09_orchestrator.runs AS r ON r.tenant_id = o.tenant_id AND r.id = o.run_id
     WHERE o.key = :key AND o.run_id = :run
    """
)
#: Every operation of one run, ordered by ``(step_id, item_index)`` -- the row's identity within a
#: run, since two steps may each hold item 0 (oaf-kernel#253).
#:
#: **``result`` and ``error`` are selected as NULL and never read from the table.** The operation is
#: summary-only, and `ListRunOperationsResponse` refuses a page carrying either -- so the cheapest
#: correct implementation is one where the outside content never leaves the database. A result is
#: tool output and an error can carry the tool's own response; a caller wanting one asks
#: ``getOperation`` for that key and handles it as the untrusted value it is.
#:
#: **The ``states`` filter reads the COMPUTED state, not ``o.state``.** An ``intended`` row that
#: proceeded under an older fencing presents as ``outcome_unknown`` (the same CASE as
#: ``_ENTRY_SEEN``), so filtering the raw column would answer about a state the caller never sees.
#: That is why the computation is in a subquery and the filter is outside it.
#: Whether the run exists for the caller's tenant. No ``FOR UPDATE``: this is a read, and the lock
#: the write paths take would make a resuming box's list contend with its own claim.
_RUN_EXISTS = text(
    """
    SELECT 1 FROM m09_orchestrator.runs WHERE id = :id
    """
)
_ENTRIES_OF_RUN = text(
    """
    SELECT e.key, e.run_id, e.step_id, e.item_index, e.tool, e.args_digest, e.state, e.fencing,
           NULL::jsonb AS result, NULL::jsonb AS error,
           e.reconcile_fencing, e.gate_action_id, e.proceeded, e.created_at, e.updated_at
      FROM (
            SELECT o.key, o.run_id, o.step_id, o.item_index, o.tool, o.args_digest,
                   CASE WHEN o.state = 'intended' AND o.proceeded AND o.fencing < r.fencing
                        THEN 'outcome_unknown' ELSE o.state END AS state,
                   o.fencing, o.reconcile_fencing, o.gate_action_id, o.proceeded,
                   o.created_at, o.updated_at
              FROM m09_orchestrator.operation_ledger AS o
              JOIN m09_orchestrator.runs AS r
                ON r.tenant_id = o.tenant_id AND r.id = o.run_id
             WHERE o.run_id = :run
           ) AS e
     WHERE (CAST(:states AS text[]) IS NULL OR e.state = ANY(CAST(:states AS text[])))
       AND (
             CAST(:after_step AS text) IS NULL
             OR (e.step_id, e.item_index)
                > (CAST(:after_step AS text), CAST(:after_item AS integer))
           )
     ORDER BY e.step_id, e.item_index
     LIMIT :limit
    """
)
_INSERT_ENTRY = text(
    f"""
    INSERT INTO m09_orchestrator.operation_ledger
         (tenant_id, key, run_id, step_id, item_index, tool, args_digest, state, fencing,
          gate_action_id, proceeded, proposed_call, change_risk)
    VALUES ((SELECT oaf.current_tenant()), :key, :run, :step_id, :item_index,
            CAST(:tool AS jsonb), :args_digest, 'intended', :fencing, :gate,
            CAST(:gate AS uuid) IS NULL, CAST(:proposed_call AS jsonb),
            CAST(:change_risk AS jsonb))
 RETURNING {COLUMNS}
    """
)
# The entry is live again under this claim: nothing is known to have happened (a failed call, an
# approved retry of an unknown outcome, a reconcile that found nothing, an approved gate).
# ``proceeded`` says whether this statement's caller is the one told to make the call.
_BACK_TO_INTENDED = text(
    f"""
    UPDATE m09_orchestrator.operation_ledger
       SET state = 'intended', fencing = :fencing, result = NULL,
           error = CAST(:error AS jsonb), reconcile_fencing = NULL, gate_action_id = NULL,
           proceeded = :proceeded, updated_at = now()
     WHERE key = :key AND run_id = :run
 RETURNING {COLUMNS}
    """
)
# A second ``begin`` for an intent already authorized: that call may be in flight or done, and
# nothing says which. It is an unknown outcome, decided like any other -- never a second proceed.
_IN_FLIGHT_UNKNOWN = text(
    f"""
    UPDATE m09_orchestrator.operation_ledger
       SET state = 'outcome_unknown', proposed_call = NULL, change_risk = NULL,
           updated_at = now()
     WHERE key = :key AND run_id = :run AND state = 'intended' AND proceeded
 RETURNING {COLUMNS}
    """
)
_ASK_RECONCILE = text(
    f"""
    UPDATE m09_orchestrator.operation_ledger
       SET reconcile_fencing = :fencing, updated_at = now()
     WHERE key = :key AND run_id = :run
 RETURNING {COLUMNS}
    """
)
_SETTLE = text(
    f"""
    UPDATE m09_orchestrator.operation_ledger
       SET state = :state, fencing = :fencing, result = CAST(:result AS jsonb),
           error = CAST(:error AS jsonb), reconcile_fencing = NULL, proposed_call = NULL,
           change_risk = NULL, updated_at = now()
     WHERE key = :key AND run_id = :run
 RETURNING {COLUMNS}
    """
)
#: The call a resumed box should make for one item, or nothing.
#:
#: **A row still holding an approved, unspent gate.** That is what a stranded call looks like, and
#: it was measured rather than reasoned: across two live runs, all 103 stranded rows were
#: ``intended`` with ``gate_action_id`` SET and ``proceeded`` false, and none had its action spent.
#:
#: An earlier version of this read ``intended AND proceeded`` instead, on the argument that
#: ``_BACK_TO_INTENDED`` clears the gate id and sets ``proceeded`` when an approval is granted. That
#: statement does do so -- **but only when a box asks again under the same key**, which is precisely
#: what never happens here: the box that proposed the call is gone, nobody asks again, and the row
#: sits gated with the approval unspent. So that condition selected none of the rows this exists
#: for.
#:
#: **And it was worse than empty.** ``intended`` with ``proceeded`` is a row whose caller *was*
#: authorised and may already have dispatched the effect -- a box can die after the tool committed
#: and before ``succeeded`` is recorded. Serving that call back for execution is the double write
#: the
#: ledger exists to prevent. Hence the control below that such a row is never served.
_PROPOSED_CALL = text(
    """
    SELECT l.proposed_call
      FROM m09_orchestrator.operation_ledger AS l
      JOIN m09_orchestrator.pending_actions AS a ON a.id = l.gate_action_id
     WHERE l.key = :key AND l.run_id = :run
       AND l.state = 'intended'
       AND a.status = 'approved'
       AND a.used_at IS NULL
    """
)
_ACTION = text(
    "SELECT id, status, used_at, answered_by_kind FROM m09_orchestrator.pending_actions "
    "WHERE id = :id FOR UPDATE"
)
# OpenAgenticFramework#597: how the gate's ``tool_approval`` was answered, kept on the entry's
# ``change_risk`` when the approval is spent, because ``_BACK_TO_INTENDED`` then drops the gate's
# action id and the write boundary reads the entry afterwards.
_CHANGE_RISK_APPROVED = text(
    """
    UPDATE m09_orchestrator.operation_ledger
       SET change_risk = jsonb_set(change_risk, '{approved_by_kind}', to_jsonb(CAST(:kind AS text)))
     WHERE key = :key AND run_id = :run AND change_risk IS NOT NULL
    """
)
# The latest unknown-outcome question for this key that has not been spent on a retry: a spent
# approval allowed the one retry it was for, and a later unknown outcome is a new question.
_UNSPENT_UNKNOWN = text(
    """
    SELECT id, status FROM m09_orchestrator.pending_actions
     WHERE run_id = :run AND ledger_key = :key AND kind = 'unknown_outcome' AND used_at IS NULL
     ORDER BY created_at DESC, id DESC
     LIMIT 1
       FOR UPDATE
    """
)
_SPEND = text("UPDATE m09_orchestrator.pending_actions SET used_at = now() WHERE id = :id")
# An approved ``tool_approval`` spent on the call it allows, re-checked under the row lock: of two
# concurrent ``begin`` calls only the one that matches a row proceeds.
_SPEND_APPROVAL = text(
    """
    UPDATE m09_orchestrator.pending_actions SET used_at = clock_timestamp()
     WHERE id = :id AND status = 'approved' AND used_at IS NULL
 RETURNING id
    """
)
# (b): the flag only rises; ``RETURNING`` says whether this statement raised it.
_MARK_UNTRUSTED = text(
    """
    UPDATE m09_orchestrator.runs SET untrusted_input_seen = true
     WHERE id = :id AND NOT untrusted_input_seen
 RETURNING id
    """
)
_INSERT_ACTION = text(
    """
    INSERT INTO m09_orchestrator.pending_actions
         (tenant_id, id, kind, run_id, step_id, created_by_kind, created_by_run, ledger_key,
          subject, description)
    VALUES ((SELECT oaf.current_tenant()), :id, :kind, :run, :step_id, 'run', :run, :key,
            :subject, :description)
    """
)
_WAIT = text("UPDATE m09_orchestrator.runs SET status = 'waiting' WHERE id = :id")


def error(code: str, **details: object) -> ApiError:
    """An M09 error with the status its contract row gives it (contract M9 section 5)."""
    return ApiError(code, status=ERROR_CODES[code], details=dict(details))


class DeclaredApprovalGate:
    """Phase 2's gate: the tool's own declaration and the run's flag, as the kernel's fake rules
    it (contract M9 section 6): a write/act call waits when its approval is not off, or when the
    run has seen outside input and the tool is not marked safe after it. Phase 3's default is
    ``gate.OneApprovalGate``, which decides a pseudo-tool by this same rule."""

    def approval_required(self, tool: PseudoTool, untrusted_input_seen: bool) -> bool:
        if tool.effect != "write_act":
            return False
        return (not tool.approval_off) or (untrusted_input_seen and not tool.safe_after_untrusted)


class OperationLedgerService:
    """``OperationLedger`` over this module's own schema."""

    def __init__(
        self,
        *,
        engine: AsyncEngine,
        descriptors: tuple[EngineDescriptor, ...] = (),
        gate: ApprovalGate | None = None,
        agents: Agents | None = None,
        tools: Tools | None = None,
        identity: Identity | None = None,
        assistant: AssistantDefinitions | None = None,
        agent_changes: ClassifiesChanges | None = None,
        workflow_changes: ClassifiesChanges | None = None,
        workflows: Workflows | None = None,
    ) -> None:
        self._engine = engine
        #: M06's and M08's ``classify_change``, for the change-risk gate (OpenAgenticFramework#597).
        #: Missing fails closed: a classified call is refused rather than decided unclassified.
        self._agent_changes = agent_changes
        self._workflow_changes = workflow_changes
        #: To tell whether a run's engine can resume, which an ``await_approval`` needs: the box is
        #: stopped while the run waits. Empty means none can, and an approval is then refused
        #: rather than parking a box that cannot come back.
        self._descriptors = descriptors
        self._gate = gate or OneApprovalGate()
        #: An agent run's pinned tools (M06, M05), and the recheck before an approved call (M01,
        #: M05). Missing ports fail closed: an agent run's begin is refused, an approved call is
        #: rejected and a completion counts as outside text (``ledger/gate.py``).
        self._resolver = ToolResolver(
            engine=engine, agents=agents, tools=tools, assistant=assistant, workflows=workflows
        )
        self._tools = tools
        self._identity = identity

    # --- begin --------------------------------------------------------------------------------

    async def begin_operation(self, ctx: TenantContext, intent: OperationIntent) -> LedgerDecision:
        """Record the intent before a write/act call, or say why the call must not happen now.

        ``intent.proposed_call`` (oaf-kernel#266) is the arguments the box asks to call the tool
        with. It is stored with the row so an approved call can be made without asking the model
        again, and **absent is always allowed**: an engine that does not send it leaves the column
        ``NULL`` and every path behaves as it did before this existed. The intent's own validator
        has already refused a call that does not hash to ``args_digest``, so nothing here re-checks
        what the type would not admit.
        """
        _own_run(ctx, intent.run_id)
        if not 1 <= len(intent.step_id) <= _STEP_ID_MAX:
            raise ApiError("request.validation", status=400, details={"field": "step_id"})
        # The run's own pins, read before the transaction (M06 and M05 are calls out, and a
        # run's definition never changes): never anything the box says about the tool.
        pinned = await self._resolver.run_tools(ctx, intent.run_id)
        if pinned is None:
            raise error("run.not_found")
        tool = pinned.find(intent.tool)
        if tool is None and not pinned.names(intent.tool):
            # Not a tool this run pins: a call the ledger cannot decide for, refused before any
            # write (a diagnostic run pins the three pseudo-tools, an agent run its frozen tools).
            # A workflow node's pin is not decided yet: which node calls is read under the lock.
            raise _not_this_tool()
        # The change-risk classification (OpenAgenticFramework#597), a call out to M06 or M08, so
        # made before the transaction. Used only by a first call; a refusal is raised there.
        risk = None if tool is None else await self._change_risk(ctx, intent, tool, pinned)
        run_uuid = str(to_uuid(intent.run_id, "run"))
        key = operation_key(intent.run_id, intent.step_id, intent.item_index)
        actor = ctx.actor
        async with joined_or_new(self._engine, ctx) as conn:
            run = await self._live_run(conn, run_uuid, intent.fencing)
            await mark_lost_intents(conn, ctx.tenant_id, run_uuid, intent.fencing, actor)
            entry = (await conn.execute(_ENTRY_LOCKED, {"key": key, "run": run_uuid})).one_or_none()
            if entry is None:
                if run.status == "waiting":
                    raise error("run_operation.stale_fencing")
                tool = tool or _node_tool(run, intent, pinned)
                return await self._first_call(conn, ctx, run, run_uuid, key, intent, tool, risk)
            if (entry.args_digest, entry.tool) != (
                intent.args_digest,
                intent.tool.model_dump(mode="json"),
            ):
                raise error("run_operation.intent_mismatch", key=key)
            if entry.state in _SETTLED:
                # The call is made and recorded: its result, before any question about whether it
                # may be made -- a replay of a completed approved call is never a refusal, and
                # never a second call.
                return _decision(key, "return_result", entry)
            if run.status == "waiting":
                return await self._while_waiting(conn, run_uuid, key, entry)
            # A settled entry was answered above whatever step is live, so a lost answer can be
            # asked for again; from here on the call may be made, so it is the live node's own.
            tool = tool or _node_tool(run, intent, pinned)
            if entry.gate_action_id is not None:
                return await self._through_gate(
                    conn, ctx, run_uuid, key, entry, intent.fencing, tool, pinned
                )
            if entry.state == "intended" and not entry.proceeded:
                # Live and never authorized (a reconcile found nothing): this caller makes the
                # call, once.
                live = await self._back_to_intended(conn, ctx, run_uuid, key, intent.fencing)
                return _decision(key, "proceed", live)
            if entry.state == "intended":
                # Already authorized under this claim (every older intent was marked above): a
                # retry whose answer was lost, or a concurrent duplicate. The first call may have
                # happened, so this is an unknown outcome -- reconcile or a person -- and never a
                # second proceed. The entry is locked, so of two concurrent calls one is first.
                entry = (
                    await conn.execute(_IN_FLIGHT_UNKNOWN, {"key": key, "run": run_uuid})
                ).one()
                await insert_events(
                    conn, ctx.tenant_id, intent.run_id, [operation_event(entry)], ctx.actor
                )
            if entry.state == "failed":
                # The call failed and said so: nothing happened, so it may be made again, once.
                live = await self._back_to_intended(conn, ctx, run_uuid, key, intent.fencing)
                return _decision(key, "proceed", live)
            return await self._unknown(conn, ctx, run, run_uuid, key, entry, intent, tool)

    async def _change_risk(
        self,
        ctx: TenantContext,
        intent: OperationIntent,
        tool: ResolvedTool,
        pinned: RunTools,
    ) -> "_Risk | None":
        """M09's change-risk gate (OpenAgenticFramework#597), for an assistant run's call that
        names a target: ``None`` when the call is not classified, else what ``_first_call``
        does with it.

        Classified: every pin of an assistant run whose proposed input names ``agent_id`` or
        ``workflow_id``, except ``CHANGE_RISK_UNCLASSIFIED_TOOLS``. A draft-edit tool
        (``CHANGE_RISK_TOOL_WRITES``) proposed with no input cannot be classified and is refused
        (``platform.unavailable``); a mis-kinded or malformed target id is
        ``request.validation``. A target in the build's ``unpublished`` is decided as before. M06
        or M08 classifies under the run's own credential; a target it cannot find is refused with
        its ``agent.not_found`` or ``workflow.not_found`` (404), any other failure with
        ``platform.unavailable``, never a card nobody's approval could satisfy."""
        facts = pinned.assistant
        if facts is None or tool.tool_id in CHANGE_RISK_UNCLASSIFIED_TOOLS:
            return None
        if intent.proposed_call is None:
            if tool.tool_id in CHANGE_RISK_TOOL_WRITES:
                return _Risk(refusal=_unclassified("no proposed call"))
            return None
        args = intent.proposed_call.input
        named = [k for k in ("agent_id", "workflow_id") if k in args]
        if not named:
            return None
        if len(named) > 1:
            return _Risk(refusal=_bad_target())
        field_name = named[0]
        target = args[field_name]
        kind, prefix = ("agent", "agt") if field_name == "agent_id" else ("workflow", "wf")
        namespace = tool.tool_id.split(".", 1)[0]
        if (
            not isinstance(target, str)
            or not _parses(target, prefix)
            or (namespace in ("agents", "workflows") and namespace != f"{kind}s")
        ):
            return _Risk(refusal=_bad_target())
        if target in facts.unpublished:
            return None
        classifier = self._agent_changes if kind == "agent" else self._workflow_changes
        if classifier is None:
            return _Risk(refusal=_unclassified(f"no {kind} classifier"))
        try:
            answer = await classifier.classify_change(ctx, target, tool.tool_id, dict(args))
        except Exception as exc:  # noqa: BLE001 -- any failure refuses, nothing is decided on it
            if isinstance(exc, ApiError) and exc.code == f"{kind}.not_found":
                # The target is missing, or not one the run's user may read: the box's answer is
                # that code as a 404 it can tell the model, never 503 (OpenAgenticFramework#642).
                return _Risk(refusal=_target_not_found(kind))
            code = exc.code if isinstance(exc, ApiError) else type(exc).__name__
            return _Risk(refusal=_unclassified(code))
        if not answer.card:
            return None
        # The workspace setting is read first; then a change conversation's *Change and publish
        # without asking* for its one target, bound by kind (OpenAgenticFramework#634). Either is
        # recorded as ``waived_by: setting``, so the target module's write boundary admits it on
        # the same record and nothing there changes.
        waived_by: str | None = None
        waived_as: str | None = None
        if facts.waiver_targets is not None and target in facts.waiver_targets:
            waived_by = facts.waiver_by
        elif facts.change_target == target and facts.change_kind == kind:
            waived_by, waived_as = facts.change_by, "change_without_asking"
        waived = waived_by is not None
        change = ChangeRisk(
            revision=answer.revision,
            changes=answer.elements,
            target=target,
            waived_by="setting" if waived else None,
        )
        return _Risk(change=change, waived_by=waived_by, waived_as=waived_as)

    async def _while_waiting(
        self, conn: AsyncConnection, run_uuid: str, key: str, entry: Any
    ) -> LedgerDecision:
        """The run waits on this claim's question and its box is about to be stopped. The same
        call asked again -- a retry whose answer was lost -- gets the same ``await_approval``;
        nothing moves, and anything else is a box that must stop now."""
        if entry.gate_action_id is not None:
            action = (await conn.execute(_ACTION, {"id": str(entry.gate_action_id)})).one()
            if action.status == "open":
                return LedgerDecision(
                    key=key,
                    action="await_approval",
                    entry=None,
                    pending_action_id=from_uuid(action.id, "pact"),
                )
        elif entry.state == "outcome_unknown":
            unknown = (
                await conn.execute(_UNSPENT_UNKNOWN, {"run": run_uuid, "key": key})
            ).one_or_none()
            if unknown is not None and unknown.status == "open":
                return _decision(key, "await_approval", entry, from_uuid(unknown.id, "pact"))
        raise error("run_operation.stale_fencing")

    async def _first_call(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run: Any,
        run_uuid: str,
        key: str,
        intent: OperationIntent,
        tool: ResolvedTool,
        risk: "_Risk | None" = None,
    ) -> LedgerDecision:
        """No entry yet: the one approval gate's moment (section 2, design 6.5).

        ``risk`` is the change-risk gate's answer for an assistant run's call that names a target
        (OpenAgenticFramework#597): a refusal is raised before anything is written; a risky change
        of a target that has ever been published asks a person whatever the pin's own settings
        say, unless the workspace setting covers this target, and either way the classification is
        stored on the entry for the target module's write boundary."""
        if risk is not None and risk.refusal is not None:
            raise risk.refusal
        change = None if risk is None else risk.change
        params = {
            "key": key,
            "run": run_uuid,
            "step_id": intent.step_id,
            "item_index": intent.item_index,
            "tool": json.dumps(intent.tool.model_dump(mode="json")),
            "args_digest": intent.args_digest,
            "fencing": intent.fencing,
            # Nulled for a summary-only run, as its result and its run input are: the proposed call
            # is the tenant's *data*, where ``args_digest`` is metadata, and the contract draws that
            # line already ("metadata, not *data*, so a summary-only run keeps it"). So a
            # summary-only run cannot resume an approved call, and the contract text says so rather
            # than leaving it for whoever's run strands.
            "proposed_call": (
                None
                if run.summary_only or intent.proposed_call is None
                else intent.proposed_call.model_dump_json()
            ),
            "change_risk": None if change is None else change.model_dump_json(),
        }
        untrusted = bool(run.untrusted_input_seen)
        if change is not None and change.waived_by == "setting":
            # The workspace setting answers for this target (M09 item 4): no card, the
            # classification kept marked as waived, and the call's event says why.
            entry = (await conn.execute(_INSERT_ENTRY, {**params, "gate": None})).one()
            recorded = operation_event(entry)
            payload = {
                **recorded.payload,
                "approval": "change_risk",
                "enabled_by": risk.waived_by if risk is not None else None,
                "changes": [c.element for c in change.changes],
            }
            if risk is not None and risk.waived_as is not None:
                payload["waived"] = risk.waived_as
            recorded = recorded.model_copy(update={"payload": payload})
            await insert_events(conn, ctx.tenant_id, intent.run_id, [recorded], ctx.actor)
            return _decision(key, "proceed", entry)
        if change is None and not self._gate.approval_required(tool, untrusted):
            entry = (await conn.execute(_INSERT_ENTRY, {**params, "gate": None})).one()
            recorded = operation_event(entry)
            if tool.waived_by is not None and tool.effect == "write_act":
                # The workspace's act-without-asking setting (OpenAgenticFramework#572) or a first
                # build (OpenAgenticFramework#591) let this call through: attributed to the rule
                # and to the person it answers in the name of.
                recorded = recorded.model_copy(
                    update={
                        "payload": {
                            **recorded.payload,
                            "approval": tool.waived_as or "act_without_asking",
                            "enabled_by": tool.waived_by,
                        }
                    }
                )
            elif untrusted and tool.effect == "write_act":
                # The one way a write skips a person after outside input: the builder marked this
                # exact pinned tool "safe after untrusted input" (design 6.5; M05
                # ``ApprovalPolicy``; M06 stores and audits the setting). Each use is recorded in
                # the run's history.
                recorded = recorded.model_copy(
                    update={"payload": {**recorded.payload, "approval": "safe_after_untrusted"}}
                )
            await insert_events(conn, ctx.tenant_id, intent.run_id, [recorded], ctx.actor)
            return _decision(key, "proceed", entry)
        self._require_resumable(run)
        action_id = new_id("pact")
        action_uuid = str(to_uuid(action_id, "pact"))
        # The entry first, holding the call it is for, then the question that gates it: the
        # approval is bound to these arguments, and a second call under the key with others is
        # an intent mismatch rather than a call riding someone else's yes.
        await conn.execute(_INSERT_ENTRY, {**params, "gate": action_uuid})
        await self._ask(
            conn,
            ctx,
            run_uuid,
            intent.run_id,
            key,
            intent.step_id,
            action_id,
            "tool_approval",
            subject=f"Approve {tool.tool_id}",
            description=(
                _change_description(tool.tool_id, change)
                if change is not None
                else (
                    f"The run wants to call {tool.tool_id}, which writes or acts. Approve to let "
                    "the call happen; reject to refuse it."
                )
            ),
        )
        return LedgerDecision(
            key=key, action="await_approval", entry=None, pending_action_id=action_id
        )

    async def _through_gate(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run_uuid: str,
        key: str,
        entry: Any,
        fencing: int,
        tool: ResolvedTool,
        pinned: RunTools,
    ) -> LedgerDecision:
        """An entry waiting on its ``tool_approval``: open waits, approved proceeds once, anything
        else is a no that stays a no.

        **One approval allows one call.** The approved branch asks again whether the run may still
        make the call (``gate.still_allowed``: access revoked while it waited is a no), then spends
        the approval (``used_at``) in the statement that re-checks it under the row lock, and only
        then answers ``proceed``. A spent approval -- the call it allowed already made, or refused
        by the recheck -- is ``rejected``: a new call needs a new approval.
        """
        action = (await conn.execute(_ACTION, {"id": str(entry.gate_action_id)})).one()
        action_id = from_uuid(action.id, "pact")
        if action.status == "open":
            return LedgerDecision(
                key=key, action="await_approval", entry=None, pending_action_id=action_id
            )
        if action.status == "approved" and action.used_at is None:
            allowed = await still_allowed(
                ctx,
                tool,
                pinned.bound_connection_ids,
                identity=self._identity,
                tools=self._tools,
            )
            spent = (await conn.execute(_SPEND_APPROVAL, {"id": str(action.id)})).one_or_none()
            if allowed and spent is not None:
                if action.answered_by_kind is not None:
                    # OpenAgenticFramework#597: who approved a change-risk card, for the write.
                    await conn.execute(
                        _CHANGE_RISK_APPROVED,
                        {"kind": action.answered_by_kind, "key": key, "run": run_uuid},
                    )
                live = await self._back_to_intended(conn, ctx, run_uuid, key, fencing)
                return _decision(key, "proceed", live, action_id)
        return LedgerDecision(key=key, action="rejected", entry=None, pending_action_id=action_id)

    async def _unknown(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run: Any,
        run_uuid: str,
        key: str,
        entry: Any,
        intent: OperationIntent,
        tool: ResolvedTool,
    ) -> LedgerDecision:
        """``outcome_unknown``: reconcile if the tool can, else a person decides. Never a retry, but
        for a tool whose repeat is the same effect (a file output, keyed in M18): that is
        ``proceed``, whichever claim made the call, and nobody is asked.

        **Reconcile only when "not found" can be believed.** An unknown outcome written under the
        claim that authorized the call (a duplicate ``begin``, or the box reporting its own
        timeout) is one whose call may still be in flight in this claim's box: a reconcile that
        looks before the effect lands answers "not found", which would authorize a second call.
        So for a tool without an idempotency key such an outcome goes to a person; a keyed tool
        may still reconcile, because a second call under the same key is applied once. An
        unknown outcome of an **earlier** claim is reconciled as the contract says: that claim's
        box is gone and its broker tokens were revoked by this claim's mint, so nothing of it is
        in flight.
        """
        action = (await conn.execute(_UNSPENT_UNKNOWN, {"run": run_uuid, "key": key})).one_or_none()
        in_flight = entry.fencing >= intent.fencing
        if action is None:
            if tool.repeat_is_safe:
                live = await self._back_to_intended(conn, ctx, run_uuid, key, intent.fencing)
                return _decision(key, "proceed", live)
            if tool.has_reconcile and (tool.accepts_idempotency_key or not in_flight):
                # This claim, and only this claim, may settle the entry with what it finds.
                asked = (
                    await conn.execute(
                        _ASK_RECONCILE, {"key": key, "run": run_uuid, "fencing": intent.fencing}
                    )
                ).one()
                return _decision(key, "reconcile", asked)
            self._require_resumable(run)
            action_id = new_id("pact")
            await self._ask(
                conn,
                ctx,
                run_uuid,
                intent.run_id,
                key,
                entry.step_id,
                action_id,
                "unknown_outcome",
                subject=f"Unknown outcome of {tool.tool_id}",
                description=(
                    "The outcome of this call is unknown. Approve to send it again; reject to "
                    "not retry it."
                ),
            )
            return _decision(key, "await_approval", entry, action_id)
        action_id = from_uuid(action.id, "pact")
        if action.status == "open":
            return _decision(key, "await_approval", entry, action_id)
        if action.status == "approved":
            # Approve means "send it again" (plan gap G29), once: the approval is spent here.
            await conn.execute(_SPEND, {"id": str(action.id)})
            live = await self._back_to_intended(conn, ctx, run_uuid, key, intent.fencing)
            return _decision(key, "proceed", live, action_id)
        return _decision(key, "rejected", entry, action_id)

    async def _ask(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run_uuid: str,
        run_id: str,
        key: str,
        step_id: str,
        action_id: str,
        kind: str,
        *,
        subject: str,
        description: str,
    ) -> None:
        """Create the run's own question about this key and put the run in ``waiting``: the
        worker stops the box when it reads ``run.run.waiting``, and the answer resumes the run in
        a fresh box (``pending/service.py``)."""
        await conn.execute(
            _INSERT_ACTION,
            {
                "id": str(to_uuid(action_id, "pact")),
                "kind": kind,
                "run": run_uuid,
                "step_id": step_id,
                "key": key,
                "subject": subject,
                "description": description,
            },
        )
        await conn.execute(_WAIT, {"id": run_uuid})
        await insert_events(
            conn,
            ctx.tenant_id,
            run_id,
            [
                action_event("created", action_id, kind, run_id, ctx.actor),
                RunEventIn(
                    type="run.run.waiting",
                    payload={
                        "run_id": run_id,
                        "wait_kind": "pending_action",
                        "pending_action_id": action_id,
                    },
                ),
            ],
            ctx.actor,
        )

    # --- complete -----------------------------------------------------------------------------

    async def complete_operation(
        self,
        ctx: TenantContext,
        key: str,
        fencing: int,
        outcome: OperationOutcome,
        *,
        run_id: str | None = None,
    ) -> LedgerEntry:
        """Record the result, a failure, an unknown outcome, or what a reconcile found.

        ``run_id`` is the public path's; the internal declaration carries none, and the run is
        then the credential's own.
        """
        own = _own_run(ctx, run_id or ctx.actor.id)
        run_uuid = str(to_uuid(own, "run"))
        pinned = await self._pinned_or_none(ctx, own)
        async with joined_or_new(self._engine, ctx) as conn:
            run = (await conn.execute(_RUN_LOCKED, {"id": run_uuid})).one_or_none()
            if run is None:
                raise error("run_operation.not_found", key=key)
            if run.fencing != fencing:
                raise error("run_operation.stale_fencing")
            await mark_lost_intents(conn, ctx.tenant_id, run_uuid, fencing, ctx.actor)
            entry = (await conn.execute(_ENTRY_LOCKED, {"key": key, "run": run_uuid})).one_or_none()
            if (
                entry is None
                or entry.gate_action_id is not None
                or (entry.state == "intended" and not entry.proceeded)
            ):
                # No entry, or one whose call was never allowed: there is no call to complete.
                raise error("run_operation.not_found", key=key)
            if entry.state in _SETTLED or entry.state == "failed":
                raise error("run_operation.already_completed", key=key)
            reconciling = (
                outcome.state == "reconciled"
                and entry.state == "outcome_unknown"
                and entry.reconcile_fencing == fencing
            )
            if (outcome.state == "reconciled" or entry.state == "outcome_unknown") and not (
                reconciling
            ):
                # Only a reconcile this claim was told to make settles an unknown outcome; without
                # one, a person decides (section 2). An unknown outcome is never overwritten by a
                # box's say-so that the call succeeded.
                raise error("run_operation.already_completed", key=key)
            if reconciling and outcome.result is None:
                # Not found: the effect never happened, so the call happens once, now (P2-G18).
                live = await self._back_to_intended(
                    conn, ctx, run_uuid, key, fencing, error_value=outcome.error, proceeded=False
                )
                return entry_view(live)
            settled = (
                await conn.execute(
                    _SETTLE,
                    {
                        "key": key,
                        "run": run_uuid,
                        "state": outcome.state,
                        "fencing": fencing,
                        # A summary-only run stores no result (contract M9 section 1).
                        "result": None
                        if run.summary_only or outcome.result is None
                        else json.dumps(outcome.result),
                        "error": None if outcome.error is None else json.dumps(outcome.error),
                    },
                )
            ).one()
            await insert_events(conn, ctx.tenant_id, own, [operation_event(settled)], ctx.actor)
            if pinned is None or pinned.outside(ToolPin.model_validate(entry.tool)):
                # (b): the call reached outside (or its tool cannot be told), so what it returned
                # may be outside text -- whatever the box says about it.
                raised = (await conn.execute(_MARK_UNTRUSTED, {"id": run_uuid})).one_or_none()
                if raised is not None:
                    marked = RunEventIn(
                        type="run.input.marked_untrusted",
                        payload={"source": "tool_result", "step_id": entry.step_id, "ref": key},
                    )
                    await insert_events(conn, ctx.tenant_id, own, [marked], ctx.actor)
            return entry_view(settled)

    # --- get ----------------------------------------------------------------------------------

    async def proposed_call(self, ctx: TenantContext, run_id: str, key: str) -> Any:
        """The call a resumed box should make for that item, or ``None``.

        ``None`` covers every honest case together -- no such row, a settled
        one, one still waiting on a person, one whose run is summary-only, and one written by an
        engine that never sent its arguments -- because the caller does the same thing in all of
        them: ask the model. What it must not do is turn a failure into a ``None``, so nothing
        here catches: a run that is not the caller's raises, and a failed query propagates.
        """
        _own_run(ctx, run_id)
        async with joined_or_new(self._engine, ctx) as conn:
            row = (
                await conn.execute(_PROPOSED_CALL, {"key": key, "run": str(to_uuid(run_id, "run"))})
            ).one_or_none()
        return None if row is None else row.proposed_call

    async def get_operation(
        self, ctx: TenantContext, key: str, *, run_id: str | None = None
    ) -> LedgerEntry:
        """One entry of the caller's own run."""
        own = _own_run(ctx, run_id or ctx.actor.id)
        async with joined_or_new(self._engine, ctx) as conn:
            row = (
                await conn.execute(_ENTRY_SEEN, {"key": key, "run": str(to_uuid(own, "run"))})
            ).one_or_none()
        if row is None:
            raise error("run_operation.not_found", key=key)
        entry = entry_view(row)
        # **Only this read carries the call.** ``ListRunOperationsResponse`` refuses an entry with a
        # ``proposed_call`` (oaf-kernel#266), for the same reason it refuses a result: a list is the
        # wrong place to hand back content the caller must treat as untrusted. So the field is
        # attached here, by key, and ``entry_view`` leaves it off for every other caller.
        served = await self.proposed_call(ctx, own, key)
        if served is None:
            return entry
        return entry.model_copy(update={"proposed_call": ProposedCall.model_validate(served)})

    async def list_run_operations(
        self,
        ctx: TenantContext,
        run_id: str,
        states: frozenset[LedgerState] | None,
        page: PageParams,
    ) -> Page[LedgerEntry]:
        """Every operation of one run of the caller's own tenant, summary-only.

        **It refuses rather than answers emptily.** A resumed box reads "no rows" as "no indexes are
        taken" and proceeds onto one that is -- the collision this read exists to prevent, with the
        evidence removed. So nothing here turns a failure into an empty page: `_own_run` raises on a
        run that is not the caller's, a bad cursor raises, and a failed query propagates. An empty
        page is only ever the honest answer to a run with no operations, a filter nothing matches,
        or a cursor already past the last match.

        **Pagination is positional, not a snapshot, and the order is not insertion order.** Each
        page is its own query ordered by ``(step_id, item_index)``, so a row written at a position a
        traversal has already passed is not returned by the rest of that traversal, and a row whose
        state changes into a filtered set behaves the same way. ``listRunSteps`` avoids this by
        ordering on an insertion sequence; this operation cannot, because its order is the identity
        a resuming box needs.

        For the caller this read exists for, that cannot bite: writes to a run's ledger carry the
        claim's fencing, so only the current claim holder writes, and a resuming box IS that holder
        while it reads. For any other caller the remedy is the one ``listRunSteps`` names -- follow
        the run's events, or list again from no cursor.
        """
        own = _own_run(ctx, run_id)
        after = _after_operation(page, ctx, states)
        run_uuid = str(to_uuid(own, "run"))
        async with joined_or_new(self._engine, ctx) as conn:
            # **An absent run is refused, not answered empty.** `_own_run` compares the credential's
            # actor against the request and says nothing about the run existing, so without this a
            # run whose row is gone -- or belongs to another tenant, which this connection cannot
            # see -- produced zero rows and a successful empty page. That is the one answer this
            # operation must never give: a resuming box reads it as "no indexes are taken".
            # ``run.not_found`` is declared for this operation and was reachable from nothing.
            if (await conn.execute(_RUN_EXISTS, {"id": run_uuid})).one_or_none() is None:
                raise error("run.not_found")
            rows = (
                await conn.execute(
                    _ENTRIES_OF_RUN,
                    {
                        "run": run_uuid,
                        # `is None` and not truthiness: an EMPTY filter names no states and must
                        # match nothing, while `None` means unfiltered. Collapsing the two made an
                        # explicit `frozenset()` return every row.
                        "states": sorted(states) if states is not None else None,
                        "after_step": after[0] if after else None,
                        "after_item": after[1] if after else None,
                        # One more than asked, so "is there another page" is answered by the
                        # database rather than by a second round trip that could disagree with it.
                        "limit": page.limit + 1,
                    },
                )
            ).all()
        more = len(rows) > page.limit
        items = [entry_view(row) for row in rows[: page.limit]]
        next_cursor = (
            encode_cursor(
                {
                    "step_id": items[-1].step_id,
                    "item_index": items[-1].item_index,
                    # The cursor carries the filter it was issued under: paging on with a different
                    # one would silently skip that filter's earlier matches.
                    "states": _states_key(states),
                },
                ctx,
            )
            if more and items
            else None
        )
        return Page[LedgerEntry](items=items, next_cursor=next_cursor)

    # --- internals ----------------------------------------------------------------------------

    async def _pinned_or_none(self, ctx: TenantContext, run_id: str) -> RunTools | None:
        """The run's tools for the untrusted marking, or ``None`` when they cannot be read -- which
        the marking reads as outside, so a lost M06 never leaves a run's flag down."""
        try:
            return await self._resolver.run_tools(ctx, run_id)
        except ApiError:
            return None

    async def _live_run(self, conn: AsyncConnection, run_uuid: str, fencing: int) -> Any:
        """The run row, locked, at this claim's generation and with its box running."""
        run = (await conn.execute(_RUN_LOCKED, {"id": run_uuid})).one_or_none()
        if run is None:
            raise error("run.not_found")
        if run.status in _TERMINAL:
            raise error("run.ended", status=run.status)
        if run.fencing != fencing:
            raise error("run_operation.stale_fencing")
        if run.status not in ("running", "waiting") or run.status_reason == CANCEL_REQUESTED:
            # Not yet running, or a cancel is waiting for the lease holder: the box must stop
            # now, and no effect may start. A waiting run is let through to answer a retry of
            # the question it waits on (``_while_waiting``) and nothing else.
            raise error("run_operation.stale_fencing")
        return run

    async def _back_to_intended(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run_uuid: str,
        key: str,
        fencing: int,
        *,
        error_value: dict[str, Any] | None = None,
        proceeded: bool = True,
    ) -> Any:
        live = (
            await conn.execute(
                _BACK_TO_INTENDED,
                {
                    "key": key,
                    "run": run_uuid,
                    "fencing": fencing,
                    "proceeded": proceeded,
                    "error": None if error_value is None else json.dumps(error_value),
                },
            )
        ).one()
        await insert_events(
            conn, ctx.tenant_id, from_uuid(live.run_id, "run"), [operation_event(live)], ctx.actor
        )
        return live

    def _require_resumable(self, run: Any) -> None:
        """A wait stops the box, which only an engine that can resume survives. Until the
        keep-the-box path lands, a run whose engine cannot resume is refused a wait. A workflow
        run has no engine and its state is its frontier, so it can always wait without a box (M09
        *Waiting*; the worker's ``_start`` says the same)."""
        resumable = run.definition_kind == "workflow"
        if run.engine_id is not None and run.engine_version is not None:
            try:
                engine = get_engine(self._descriptors, run.engine_id, run.engine_version)
                resumable = engine.can_resume
            except ApiError:  # engine.not_found: an engine this installation does not run
                resumable = False
        if not resumable:
            raise ApiError("auth.forbidden", status=403, details={"reason": "engine_cannot_resume"})


def _not_this_tool() -> ApiError:
    return ApiError("request.validation", status=400, details={"field": "tool"})


def _node_tool(run: Any, intent: OperationIntent, pinned: RunTools) -> ResolvedTool:
    """The tool of the workflow node that is calling (M09 amended 2026-11-29,
    OpenAgenticFramework#671 item 1), or the refusal an unpinned call gets.

    The step of the request names the node, and only through the frontier read with the **locked**
    row: it must be the step assigned to this very claim, its node must have a pin of its own, and
    that pin must be exactly the one the box sent. A step not handed out, ended, of another run or
    another claim, another node's pin, and a node with no pin are all refused alike."""
    held = None
    if run.program_counter is not None:
        held = Frontier.model_validate(run.program_counter).assigned
    if held is None or held.fencing != intent.fencing or held.activation.step_id != intent.step_id:
        raise _not_this_tool()
    node = pinned.by_node.get(held.activation.node_id)
    if node is None or node.pin != intent.tool:
        raise _not_this_tool()
    return node.tool


def _states_key(states: "frozenset[LedgerState] | None") -> list[str] | None:
    """The filter in a form a cursor can carry and compare: sorted, or ``None`` for unfiltered.

    `is None`, not truthiness: an empty filter is not the same request as no filter, and treating
    them alike let a cursor issued unfiltered be replayed under ``frozenset()``.
    """
    return None if states is None else sorted(states)


def _after_operation(
    page: PageParams, ctx: TenantContext, states: "frozenset[LedgerState] | None"
) -> tuple[str, int] | None:
    """The ``(step_id, item_index)`` a cursor resumes after, or ``None`` from the start.

    **Both halves, because ``item_index`` alone is not unique within a run.** Two steps may each
    hold item 0, so a cursor on the index alone skips the second of them whenever a page boundary
    falls between the two -- permanently, and with no symptom but a missing row.

    **And the cursor is bound to its filter.** Reusing one issued under different ``states`` would
    silently skip that filter's earlier matches, so it is refused rather than answered.
    """
    if page.cursor is None:
        return None
    data = decode_cursor(page.cursor, ctx)
    step, item, issued = data.get("step_id"), data.get("item_index"), data.get("states")
    if not isinstance(step, str) or not step:
        raise ApiError("request.bad_cursor", status=400)
    if not isinstance(item, int) or isinstance(item, bool) or item < 0:
        raise ApiError("request.bad_cursor", status=400)
    if issued != _states_key(states):
        raise ApiError("request.bad_cursor", status=400)
    return step, item


def _own_run(ctx: TenantContext, run_id: str) -> str:
    """Kinds: run (own run only). Compared against the actor the adapter resolved from the
    database for the presented credential, never against anything in the request."""
    if ctx.credential != "run" or ctx.actor.id != run_id:
        raise ApiError("auth.forbidden", status=403)
    return run_id


def _decision(
    key: str, action: LedgerAction, entry: Any, pending_action_id: str | None = None
) -> LedgerDecision:
    return LedgerDecision(
        key=key, action=action, entry=entry_view(entry), pending_action_id=pending_action_id
    )


@dataclass(frozen=True)
class _Risk:
    """The change-risk gate's answer for one call (OpenAgenticFramework#597): a refusal, or the
    classification to store (``waived_by`` the setting's enabler when it answered)."""

    refusal: ApiError | None = None
    change: ChangeRisk | None = None
    waived_by: str | None = None
    #: ``change_without_asking`` when a change conversation's switch answered, ``None`` for the
    #: workspace setting (OpenAgenticFramework#634), carried on the event as ``waived``.
    waived_as: str | None = None


def _unclassified(why: str) -> ApiError:
    logger.error("a change-risk classification was refused: %s", why)
    return ApiError("platform.unavailable", status=503, details={"operation": "classify_change"})


def _target_not_found(kind: str) -> ApiError:
    logger.warning("a change-risk classification found no %s the run may read", kind)
    return ApiError(f"{kind}.not_found", status=404)


def _bad_target() -> ApiError:
    return ApiError("request.validation", status=400, details={"field": "proposed_call.input"})


def _parses(value: str, prefix: str) -> bool:
    try:
        to_uuid(value, prefix)
    except ApiError:
        return False
    return True


def _change_description(tool_id: str, change: ChangeRisk) -> str:
    """The card's text for a risky change of a target that has been published: what it changes,
    each element by name, the ones that widen what it can do or reach marked."""
    shown = ", ".join(
        f"{c.element}{' (widens what it can do or reach)' if c.risky else ''}"
        for c in change.changes
    )
    return (
        f"The assistant wants to call {tool_id} on {change.target}, which has been published. "
        f"It changes: {shown}. Approve to let this change be written to its next version; reject "
        "to refuse it."
    )
