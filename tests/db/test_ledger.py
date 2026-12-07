# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The operation ledger against a real database: exit check E6 and the begin_operation rules.

Contract M9 section 2 *Operation ledger*, section 7's ledger names, and the Task 3b exit check E6
("a step whose call succeeded and then timed out is not repeated on retry"). The box is played by
the test, with the claim's own run credential, exactly as a box calls the public API; the effect it
makes is counted by ``Sink``, which stands for the diag-sink provider each pseudo-tool calls:

* ``diag.effect.keyed`` applies a key once (the sink is told the ledger's key);
* ``diag.effect.reconcile`` applies every call, and answers whether an effect exists;
* ``diag.effect.plain`` applies every call and can answer nothing.

So "the effect counted exactly once" is ``Sink.count``, and a repeated call of the reconcile or the
plain tool would show as a second effect -- the double execution ADR 0013 gate (g) forbids.

Every pseudo-tool passes the one approval gate (``approval_off = False``), so each first call waits
for a person: ``approved`` below plays that person and the worker's park and resume.
"""

import json
import uuid
from dataclasses import dataclass, field
from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m09_orchestrator import (
    LedgerDecision,
    ListRunOperationsResponse,
    OperationIntent,
    OperationOutcome,
    PendingActionAnswer,
    PendingActionFilter,
    ProposedCall,
    args_digest,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.pagination import PageParams
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.diagnostic.tools import pin_of
from oaf_orchestrator.engine.claim import claim_expired_runs
from oaf_orchestrator.engine.worker import ActiveRun
from oaf_orchestrator.ledger import OperationLedgerService
from oaf_orchestrator.ledger.keys import operation_key
from oaf_orchestrator.pending import PendingActionService
from tests.db.support import AGENT_ID, Wiring, start_request, wiring
from tests.dbfixtures import Credential, Rows
from tests.fakes import descriptor, pinning

KEYED, RECONCILE, PLAIN = "diag.effect.keyed", "diag.effect.reconcile", "diag.effect.plain"
APPROVE = PendingActionAnswer(decision="approve")
REJECT = PendingActionAnswer(decision="reject")
RESUMABLE = (descriptor(can_resume=True),)


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


@dataclass
class Sink:
    """The diag-sink: what each pseudo-tool's effect did to the outside world."""

    applied: dict[str, int] = field(default_factory=dict)

    def call(self, tool: str, key: str) -> dict[str, Any]:
        if tool == KEYED and self.applied.get(key):
            return {"applied": key}  # the sink applies a key once
        self.applied[key] = self.applied.get(key, 0) + 1
        return {"applied": key}

    def exists(self, key: str) -> bool:
        return self.applied.get(key, 0) > 0

    def count(self, key: str) -> int:
        return self.applied.get(key, 0)


@dataclass
class World:
    kit: Wiring
    ledger: OperationLedgerService
    pending: PendingActionService
    caller: Credential
    approver: Credential
    su: psycopg.Connection
    sink: Sink = field(default_factory=Sink)

    async def start(self, key: str = "idem-ledger-1") -> tuple[str, ActiveRun]:
        run = await self.kit.service.start_run(self.caller.context(), start_request(key=key))
        active = await self.kit.worker.claim_and_start()
        assert active is not None and active.run_id == run.id
        return run.id, active

    def intent(self, active: ActiveRun, tool: str, step: str = "s1", args: str = "a1") -> Any:
        return OperationIntent(
            run_id=active.run_id,
            step_id=step,
            item_index=0,
            tool=pin_of(tool),
            fencing=active.claim.fencing,
            args_digest=args,
        )

    async def begin(self, active: ActiveRun, tool: str, **kw: Any) -> LedgerDecision:
        return await self.ledger.begin_operation(active.ctx, self.intent(active, tool, **kw))

    async def complete(self, active: ActiveRun, key: str, state: str, result: Any = None) -> Any:
        return await self.ledger.complete_operation(
            active.ctx,
            key,
            active.claim.fencing,
            OperationOutcome.model_validate({"state": state, "result": result}),
        )

    async def answered(self, active: ActiveRun, action_id: str, answer: Any) -> ActiveRun:
        """The person answers; the waiting claim parks; a fresh claim resumes the run."""
        await self.kit.worker.drive(active)  # parks: stops the box, gives the claim up
        await self.pending.answer_pending_action(self.approver.context(), action_id, answer)
        nxt = await self.kit.worker.claim_and_start()
        assert nxt is not None and nxt.run_id == active.run_id
        return nxt

    async def approved_call(self, active: ActiveRun, tool: str) -> tuple[ActiveRun, str]:
        """The first call of ``tool`` through the one approval gate, approved: a claim at which
        ``begin`` now answers ``proceed``."""
        gated = await self.begin(active, tool)
        assert gated.action == "await_approval" and gated.entry is None
        assert gated.pending_action_id is not None
        resumed = await self.answered(active, gated.pending_action_id, APPROVE)
        go = await self.begin(resumed, tool)
        assert go.action == "proceed" and go.entry is not None and go.entry.state == "intended"
        assert go.entry.fencing == resumed.claim.fencing
        return resumed, go.key

    def ledger_row(self, key: str) -> tuple[Any, ...]:
        row = self.su.execute(
            "SELECT state, fencing, result FROM m09_orchestrator.operation_ledger WHERE key = %s",
            (key,),
        ).fetchone()
        assert row is not None
        return tuple(row)

    def event_types(self, run_id: str) -> list[str]:
        found = self.su.execute(
            "SELECT type FROM m09_orchestrator.run_events WHERE run_id = %s ORDER BY seq",
            (as_uuid(run_id),),
        ).fetchall()
        return [r[0] for r in found]


@pytest.fixture
def world(app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, mint: str, su) -> World:
    caller = rows.credential("session")
    approver = rows.credential("session", tenant=as_uuid(caller.tenant_id))
    kit = wiring(app_engine, worker_engine)
    # The agent these runs execute pins the three pseudo-tools (P3-5d: the ledger decides only for
    # a tool the run's own definition pins), each with its approval left on.
    kit.agents.publish(AGENT_ID, 1, pinning(KEYED, RECONCILE, PLAIN))
    return World(
        kit=kit,
        ledger=OperationLedgerService(
            engine=app_engine,
            descriptors=RESUMABLE,
            agents=kit.agents,
            tools=kit.tools,
            identity=kit.identity,
        ),
        pending=PendingActionService(
            engine=app_engine, identity=kit.identity, descriptors=RESUMABLE
        ),
        caller=caller,
        approver=approver,
        su=su,
    )


async def _settle(world: World, active: ActiveRun) -> None:
    await world.kit.worker._stop_heartbeat(active)


# --- E6, and the three tool classes --------------------------------------------------------------


async def test_succeeded_then_timed_out_side_effect_not_repeated(world: World) -> None:
    """E6: the call happened, its answer was lost (the box timed out), and the retry does not
    make it again: the keyed tool is reconciled, found, and the stored result returned."""
    run_id, first = await world.start()
    active, key = await world.approved_call(first, KEYED)
    world.sink.call(KEYED, key)  # the effect happens ...
    await world.complete(active, key, "outcome_unknown")  # ... and the box timed out
    asked = await world.begin(active, KEYED)
    assert asked.action == "reconcile"
    assert world.sink.exists(key)
    await world.complete(active, key, "reconciled", {"applied": key})
    again = await world.begin(active, KEYED)
    assert again.action == "return_result"
    assert again.entry is not None and again.entry.result == {"applied": key}
    assert world.sink.count(key) == 1
    types = world.event_types(run_id)
    assert types.count("run.operation.outcome_unknown") == 1
    assert types.count("run.operation.reconciled") == 1
    await _settle(world, active)


@pytest.mark.parametrize("tool", [KEYED, RECONCILE, PLAIN])
@pytest.mark.parametrize("effect_happened", [True, False])
@pytest.mark.parametrize("lost_by", ["timeout", "crash"])
async def test_outcome_unknown_per_tool_class(
    world: World, worker_engine: AsyncEngine, tool: str, effect_happened: bool, lost_by: str
) -> None:
    """ADR 0013 gate (g): for each class, "effect happened, answer lost" and "effect not happened"
    both end with the effect counted exactly once, or a person asked. The answer is lost either
    by the box timing out (it reports ``outcome_unknown``) or by the box dying (the next claim
    finds the intent of the one before it)."""
    run_id, first = await world.start()
    world.su.execute(
        "UPDATE m09_orchestrator.runs SET max_attempts = 3 WHERE id = %s", (as_uuid(run_id),)
    )
    active, key = await world.approved_call(first, tool)
    if effect_happened:
        world.sink.call(tool, key)
    if lost_by == "timeout":
        await world.complete(active, key, "outcome_unknown")
    else:
        # The box and its worker die: the lease runs out, the reaper requeues the run, and the
        # next claim marks the earlier claim's intent unknown before its box can ask.
        await world.kit.worker._stop_heartbeat(active)
        world.su.execute(
            "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
            "WHERE id = %s",
            (as_uuid(run_id),),
        )
        assert [r.outcome for r in await claim_expired_runs(worker_engine)] == ["requeued"]
        reclaimed = await world.kit.worker.claim_and_start()
        assert reclaimed is not None and reclaimed.run_id == run_id
        assert world.ledger_row(key)[0] == "outcome_unknown"
        active = reclaimed

    decision = await world.begin(active, tool)
    # Reconciled when "not found" can be believed: always for the keyed tool; for the
    # reconcile tool only after a lost claim, never while this claim's call may be in flight.
    if tool == KEYED or (tool == RECONCILE and lost_by == "crash"):
        assert decision.action == "reconcile"
        if world.sink.exists(key):
            await world.complete(active, key, "reconciled", {"applied": key})
            assert (await world.begin(active, tool)).action == "return_result"
        else:
            # Not found: back to intended under this claim, and the call happens once, now.
            entry = await world.complete(active, key, "reconciled", None)
            assert entry.state == "intended" and entry.fencing == active.claim.fencing
            assert (await world.begin(active, tool)).action == "proceed"
            world.sink.call(tool, key)
            await world.complete(active, key, "succeeded", {"applied": key})
            assert (await world.begin(active, tool)).action == "return_result"
        assert world.sink.count(key) == 1
        await _settle(world, active)
        return
    # Otherwise a person is asked, and nothing is retried before.
    assert decision.action == "await_approval" and decision.pending_action_id is not None
    kind = world.su.execute(
        "SELECT kind, ledger_key FROM m09_orchestrator.pending_actions WHERE id = %s",
        (as_uuid(decision.pending_action_id),),
    ).fetchone()
    assert kind == ("unknown_outcome", key)
    assert world.sink.count(key) == (1 if effect_happened else 0)
    resumed = await world.answered(active, decision.pending_action_id, REJECT)
    assert (await world.begin(resumed, tool)).action == "rejected"
    assert world.sink.count(key) == (1 if effect_happened else 0)
    await _settle(world, resumed)


async def test_an_approved_unknown_outcome_is_sent_again_once(world: World) -> None:
    """Approve means "send it again" (plan gap G29), and the approval is spent by that one retry."""
    _run_id, first = await world.start()
    active, key = await world.approved_call(first, PLAIN)
    await world.complete(active, key, "outcome_unknown")
    asked = await world.begin(active, PLAIN)
    assert asked.action == "await_approval" and asked.pending_action_id is not None
    unknown = await world.pending.get_pending_action(
        world.approver.context(), asked.pending_action_id
    )
    assert (unknown.kind, unknown.tool_id) == ("unknown_outcome", PLAIN)  # oaf-orchestrator#76
    resumed = await world.answered(active, asked.pending_action_id, APPROVE)
    assert (await world.begin(resumed, PLAIN)).action == "proceed"
    world.sink.call(PLAIN, key)
    await world.complete(resumed, key, "outcome_unknown")  # lost again
    second = await world.begin(resumed, PLAIN)
    assert second.action == "await_approval"
    assert second.pending_action_id != asked.pending_action_id, "a spent approval was reused"
    await _settle(world, resumed)


@pytest.mark.parametrize("tool", [KEYED, RECONCILE, PLAIN])
async def test_ledger_a_completed_unknown_outcome_proceeds_only_after_a_reconcile_or_an_approval(
    world: World, tool: str
) -> None:
    """M9 section 7's name (OpenAgenticFramework#629): an entry the **box** completed
    ``outcome_unknown`` is decided as one the sweeper turned from ``intended``. The keyed tool is
    reconciled; the others, whose call may still be in flight in this claim, go to a person, once:
    the same question carries the same action while it is open. An approval allows one ``proceed``;
    after a reject every ask is ``rejected`` and the entry stays ``outcome_unknown``."""
    _run_id, first = await world.start()
    active, key = await world.approved_call(first, tool)
    await world.complete(active, key, "outcome_unknown")
    asked = await world.begin(active, tool)
    assert asked.entry is not None and asked.entry.state == "outcome_unknown"
    if tool == KEYED:
        assert asked.action == "reconcile"
        assert (await world.begin(active, tool)).action == "reconcile"
        entry = await world.complete(active, key, "reconciled", None)
        assert entry.state == "intended"
        assert (await world.begin(active, tool)).action == "proceed"
        await _settle(world, active)
        return
    assert asked.action == "await_approval" and asked.pending_action_id is not None
    repeat = await world.begin(active, tool)
    assert (repeat.action, repeat.pending_action_id) == ("await_approval", asked.pending_action_id)
    kinds = world.su.execute(
        "SELECT count(*) FROM m09_orchestrator.pending_actions "
        "WHERE ledger_key = %s AND kind = 'unknown_outcome'",
        (key,),
    ).fetchone()
    assert kinds == (1,)

    resumed = await world.answered(active, asked.pending_action_id, APPROVE)
    assert (await world.begin(resumed, tool)).action == "proceed"
    await world.complete(resumed, key, "outcome_unknown")
    again = await world.begin(resumed, tool)
    assert again.action == "await_approval" and again.pending_action_id is not None
    assert again.pending_action_id != asked.pending_action_id, "a spent approval was reused"

    last = await world.answered(resumed, again.pending_action_id, REJECT)
    for _ in range(2):
        refused = await world.begin(last, tool)
        assert refused.action == "rejected"
        assert refused.entry is not None and refused.entry.state == "outcome_unknown"
    with pytest.raises(ApiError) as overwritten:
        await world.complete(last, key, "failed")
    assert overwritten.value.code == "run_operation.already_completed"
    assert world.ledger_row(key)[0] == "outcome_unknown"
    await _settle(world, last)


# --- one authorization per intent ---------------------------------------------------------------


@pytest.mark.parametrize("tool", [KEYED, PLAIN])
async def test_concurrent_begins_authorize_exactly_one_call(world: World, tool: str) -> None:
    """Review round 1: two ``begin_operation`` calls for the same step at once -- a retry racing
    its original -- get exactly one ``proceed``; the other is an unknown outcome (reconcile, or a
    person), never a second authorization."""
    import asyncio

    _run_id, first = await world.start()
    gated = await world.begin(first, tool)
    assert gated.pending_action_id is not None
    resumed = await world.answered(first, gated.pending_action_id, APPROVE)
    results = await asyncio.gather(
        world.begin(resumed, tool), world.begin(resumed, tool), return_exceptions=True
    )
    actions = sorted(r.action for r in results if isinstance(r, LedgerDecision))
    assert actions.count("proceed") == 1, results
    expected = "reconcile" if tool == KEYED else "await_approval"
    assert actions == sorted(["proceed", expected]), results
    assert world.ledger_row(gated.key)[0] == "outcome_unknown"
    await _settle(world, resumed)


@pytest.mark.parametrize("tool", [PLAIN, RECONCILE])
async def test_a_duplicate_begin_of_an_unkeyed_tool_goes_to_a_person(
    world: World, tool: str
) -> None:
    """Review round 2: after a duplicate begin the first call may still be in flight, so a
    reconcile that looks too early would answer "not found" and authorize a second call. For a
    tool without an idempotency key the unknown outcome goes to a person; a reconcile result
    sent anyway is refused, and no second proceed is ever given."""
    _run_id, first = await world.start()
    active, key = await world.approved_call(first, tool)
    duplicate = await world.begin(active, tool)
    assert duplicate.action == "await_approval"
    assert world.ledger_row(key)[0] == "outcome_unknown"
    with pytest.raises(ApiError) as unasked:
        await world.complete(active, key, "reconciled", None)  # "not found", unasked
    assert unasked.value.code == "run_operation.already_completed"
    assert world.ledger_row(key)[0] == "outcome_unknown"
    assert duplicate.pending_action_id is not None
    resumed = await world.answered(active, duplicate.pending_action_id, REJECT)
    assert (await world.begin(resumed, tool)).action == "rejected"
    await _settle(world, resumed)


async def test_a_retried_begin_after_proceed_is_not_a_second_proceed(world: World) -> None:
    _run_id, first = await world.start()
    active, key = await world.approved_call(first, KEYED)
    again = await world.begin(active, KEYED)
    assert again.action == "reconcile"
    # The first caller's answer now settles nothing on its own say-so: only the reconcile does.
    with pytest.raises(ApiError) as late:
        await world.complete(active, key, "succeeded", {"applied": key})
    assert late.value.code == "run_operation.already_completed"
    await _settle(world, active)


# --- the decision table ------------------------------------------------------------------------


async def test_ledger_key_stable_across_retries(world: World) -> None:
    """M9 derives the key from (run, step, item): the same on every claim, never the box's."""
    run_id, first = await world.start()
    gated = await world.begin(first, KEYED)
    assert gated.key == operation_key(run_id, "s1", 0)
    assert (await world.begin(first, KEYED)).key == gated.key  # the same claim, asked again
    assert gated.pending_action_id is not None
    resumed = await world.answered(first, gated.pending_action_id, APPROVE)
    assert (await world.begin(resumed, KEYED)).key == gated.key
    assert (await world.begin(resumed, KEYED, step="s2")).key != gated.key
    await _settle(world, resumed)


async def test_ledger_succeeded_returns_stored_result(world: World) -> None:
    _run_id, first = await world.start()
    active, key = await world.approved_call(first, PLAIN)
    world.sink.call(PLAIN, key)
    await world.complete(active, key, "succeeded", {"applied": key})
    for _ in range(2):
        again = await world.begin(active, PLAIN)
        assert again.action == "return_result" and again.entry is not None
        assert again.entry.result == {"applied": key}
    entry = await world.ledger.get_operation(active.ctx, key)
    assert (entry.state, entry.result) == ("succeeded", {"applied": key})
    with pytest.raises(ApiError) as twice:
        await world.complete(active, key, "succeeded", {"applied": "other"})
    assert (twice.value.code, twice.value.status) == ("run_operation.already_completed", 409)
    assert world.sink.count(key) == 1
    await _settle(world, active)


async def test_a_failed_call_may_be_made_again(world: World) -> None:
    _run_id, first = await world.start()
    active, key = await world.approved_call(first, PLAIN)
    await world.complete(active, key, "failed")
    assert (await world.begin(active, PLAIN)).action == "proceed"
    assert world.ledger_row(key)[0] == "intended"
    await _settle(world, active)


async def test_ledger_rejects_stale_fencing(world: World, worker_engine: AsyncEngine) -> None:
    """A box of a superseded claim cannot begin, complete or reconcile (ADR 0013 (c))."""
    run_id, first = await world.start()
    world.su.execute(
        "UPDATE m09_orchestrator.runs SET max_attempts = 3 WHERE id = %s", (as_uuid(run_id),)
    )
    active, key = await world.approved_call(first, KEYED)
    await world.complete(active, key, "outcome_unknown")
    assert (await world.begin(active, KEYED)).action == "reconcile"
    await world.kit.worker._stop_heartbeat(active)
    world.su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (as_uuid(run_id),),
    )
    await claim_expired_runs(worker_engine)
    newer = await world.kit.worker.claim_and_start()
    assert newer is not None
    stale = OperationIntent(
        run_id=run_id,
        step_id="s1",
        item_index=0,
        tool=pin_of(KEYED),
        fencing=active.claim.fencing,
        args_digest="a1",
    )
    # The old claim's credential is revoked by the new claim, so its own context is refused at
    # the door; the generation check is shown with the newer credential and the old generation.
    for attempt in (
        world.ledger.begin_operation(newer.ctx, stale),
        world.ledger.complete_operation(
            newer.ctx,
            key,
            active.claim.fencing,
            OperationOutcome(state="reconciled", result={"applied": key}),
        ),
    ):
        with pytest.raises(ApiError) as refused:
            await attempt
        assert (refused.value.code, refused.value.status) == ("run_operation.stale_fencing", 409)
    # The older claim was told to reconcile; the newer one was not, so a reconcile result it
    # sends without asking is refused, and its own ask is a new reconcile.
    with pytest.raises(ApiError) as unasked:
        await world.complete(newer, key, "reconciled", {"applied": key})
    assert unasked.value.code == "run_operation.already_completed"
    assert (await world.begin(newer, KEYED)).action == "reconcile"
    await _settle(world, newer)


async def test_an_unknown_outcome_is_never_overwritten_by_the_boxs_say_so(world: World) -> None:
    """Planted violation: after an unknown outcome the box reports ``succeeded`` instead of
    asking. Refused -- only a reconcile M9 asked for, or a person, settles it."""
    _run_id, first = await world.start()
    active, key = await world.approved_call(first, PLAIN)
    await world.complete(active, key, "outcome_unknown")
    with pytest.raises(ApiError) as refused:
        await world.complete(active, key, "succeeded", {"applied": key})
    assert refused.value.code == "run_operation.already_completed"
    with pytest.raises(ApiError) as unasked:
        await world.complete(active, key, "reconciled", {"applied": key})
    assert unasked.value.code == "run_operation.already_completed"
    assert world.ledger_row(key)[0] == "outcome_unknown"
    await _settle(world, active)


async def test_intent_mismatch_under_one_key_is_refused(world: World) -> None:
    """A second call under the key with other arguments is not the call the ledger recorded --
    nor the one a person approved."""
    _run_id, first = await world.start()
    gated = await world.begin(first, KEYED)
    with pytest.raises(ApiError) as other_args:
        await world.begin(first, KEYED, args="a2")
    assert (other_args.value.code, other_args.value.status) == (
        "run_operation.intent_mismatch",
        409,
    )
    with pytest.raises(ApiError) as other_tool:
        await world.begin(first, PLAIN)
    assert other_tool.value.code == "run_operation.intent_mismatch"
    assert gated.pending_action_id is not None
    resumed = await world.answered(first, gated.pending_action_id, APPROVE)
    with pytest.raises(ApiError) as after:
        await world.begin(resumed, KEYED, args="a2")
    assert after.value.code == "run_operation.intent_mismatch"
    await _settle(world, resumed)


async def test_one_approval_gate_creates_tool_approval_in_begin_operation(world: World) -> None:
    run_id, first = await world.start()
    gated = await world.begin(first, KEYED)
    assert gated.action == "await_approval" and gated.pending_action_id is not None
    row = world.su.execute(
        "SELECT kind, created_by_kind, created_by_run, ledger_key, status "
        "FROM m09_orchestrator.pending_actions WHERE id = %s",
        (as_uuid(gated.pending_action_id),),
    ).fetchone()
    assert row == ("tool_approval", "run", as_uuid(run_id), gated.key, "open")
    status = world.su.execute(
        "SELECT status FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(run_id),)
    ).fetchone()
    assert status == ("waiting",)
    assert world.event_types(run_id)[-2:] == ["run.pending_action.created", "run.run.waiting"]
    # A waiting run's box must stop: no further call is decided for it, and the same call asked
    # again (its answer lost) is told the same thing and creates nothing.
    with pytest.raises(ApiError) as waiting:
        await world.begin(first, PLAIN, step="s2")
    assert waiting.value.code == "run_operation.stale_fencing"
    again = await world.begin(first, KEYED)
    assert (again.action, again.pending_action_id) == ("await_approval", gated.pending_action_id)
    count = world.su.execute("SELECT count(*) FROM m09_orchestrator.pending_actions").fetchone()
    assert count == (1,)
    await world.kit.worker.drive(first)


async def test_rejected_tool_approval_returns_rejected_decision(world: World) -> None:
    _run_id, first = await world.start()
    gated = await world.begin(first, KEYED)
    assert gated.pending_action_id is not None
    resumed = await world.answered(first, gated.pending_action_id, REJECT)
    for _ in range(2):  # a no stays a no
        assert (await world.begin(resumed, KEYED)).action == "rejected"
    with pytest.raises(ApiError) as nothing:
        await world.complete(resumed, gated.key, "succeeded", {"x": 1})
    assert nothing.value.code == "run_operation.not_found"
    await _settle(world, resumed)


async def test_a_tool_approval_names_its_tool_on_every_read(world: World) -> None:
    """oaf-orchestrator#76: ``tool_id`` is the tool of the entry the action's own key names, on a
    read, a list and the answer's returned row. Two runs gate two different tools, so an action
    that read some other entry of the tenant would name the wrong one."""
    run_1, first = await world.start("k-tool-1")
    gated_1 = await world.begin(first, KEYED)
    assert gated_1.pending_action_id is not None
    await world.kit.worker.drive(first)  # parks run 1
    run_2, second = await world.start("k-tool-2")
    gated_2 = await world.begin(second, PLAIN)
    assert gated_2.pending_action_id is not None
    ctx = world.approver.context()
    for action_id, run_id, tool in (
        (gated_1.pending_action_id, run_1, KEYED),
        (gated_2.pending_action_id, run_2, PLAIN),
    ):
        read = await world.pending.get_pending_action(ctx, action_id)
        assert (read.kind, read.tool_id) == ("tool_approval", tool)
        listed = await world.pending.list_pending_actions(
            ctx, PendingActionFilter(run_id=run_id), PageParams()
        )
        assert [(a.id, a.tool_id) for a in listed.items] == [(action_id, tool)]
    answered = await world.pending.answer_pending_action(ctx, gated_1.pending_action_id, APPROVE)
    assert (answered.status, answered.tool_id) == ("approved", KEYED)
    await world.kit.worker.drive(second)


async def test_write_act_after_untrusted_input_needs_approval(world: World) -> None:
    """The gate reads the run's flag: a tool safe for clean input waits once the run has seen
    outside text, and the flag is M9's (set here at the start, S30-3)."""
    from oaf_orchestrator.diagnostic.tools import PseudoTool
    from oaf_orchestrator.ledger.service import DeclaredApprovalGate

    gate = DeclaredApprovalGate()
    trusting = PseudoTool("t", 1, "write_act", False, False, True, False)
    assert not gate.approval_required(trusting, False)
    assert gate.approval_required(trusting, True)
    assert not gate.approval_required(PseudoTool("r", 1, "read", False, False, False, False), True)
    run = await world.kit.service.start_run(
        world.caller.context(), start_request(key="u-1", untrusted_input=True)
    )
    active = await world.kit.worker.claim_and_start()
    assert active is not None and active.run_id == run.id
    assert (await world.begin(active, KEYED)).action == "await_approval"
    await world.kit.worker.drive(active)


# --- who may reach a ledger ---------------------------------------------------------------------


async def test_a_ledger_is_its_own_runs_only(world: World, rows: Rows) -> None:
    """A run credential reaches its own run's ledger and nothing else; no person reaches one; a
    pin the ledger has no declaration for is refused."""
    run_a, a = await world.start("k-a")
    gated = await world.begin(a, KEYED)
    run_b = await world.kit.service.start_run(world.caller.context(), start_request(key="k-b"))
    b_ctx = rows.run_credential_for(run_b.id, world.caller.tenant_id).context()
    for ctx in (b_ctx, world.caller.context()):
        with pytest.raises(ApiError) as refused:
            await world.ledger.begin_operation(ctx, world.intent(a, KEYED))
        assert (refused.value.code, refused.value.status) == ("auth.forbidden", 403)
        with pytest.raises(ApiError) as unread:
            await world.ledger.get_operation(ctx, gated.key, run_id=run_a)
        assert unread.value.code == "auth.forbidden"
    with pytest.raises(ApiError) as unknown_tool:
        await world.ledger.begin_operation(
            a.ctx,
            world.intent(a, KEYED).model_copy(
                update={"tool": pin_of(KEYED).model_copy(update={"package": "pkg"})}
            ),
        )
    assert (unknown_tool.value.code, unknown_tool.value.status) == ("request.validation", 400)
    await world.kit.worker.drive(a)


async def test_another_tenants_run_credential_reads_nothing(world: World, rows: Rows) -> None:
    """The wall, not the narrowing: a run credential of tenant B whose actor is forged to run A's
    id reaches no row of tenant A (row-level security), so it learns not even that it exists."""
    run_a, a = await world.start("k-a")
    gated = await world.begin(a, KEYED)
    forged = rows.credential("run", subject=as_uuid(run_a))  # same run id, another tenant
    with pytest.raises(ApiError) as refused:
        await world.ledger.get_operation(forged.context(), gated.key)
    assert refused.value.code == "run_operation.not_found"
    with pytest.raises(ApiError) as begun:
        await world.ledger.begin_operation(forged.context(), world.intent(a, KEYED))
    assert begun.value.code == "run.not_found"
    # And the list, with the same answer (oaf-api#570 records this test as the owner of that
    # operation's cross-tenant case, since the public door only forwards it).
    #
    # **What this asserts is a refusal rather than an empty page**, and that is the whole of it:
    # before the run was checked for existence this call answered 200 with no items, telling a
    # forged credential that run A holds no operations -- an answer it may not have, and the one
    # reading a resuming box takes as "no indexes are taken". Any page, empty or not, fails
    # `pytest.raises`, so the old behaviour cannot satisfy this.
    #
    # **What it does not establish is which layer refuses.** `_own_run` admits this credential --
    # it is of kind `run` and its actor id is the requested run -- so the refusal comes from the
    # tenant-scoped connection finding no run row. But a credential check and row-level security
    # are indistinguishable from out here: both would raise this code. The sibling assertions above
    # are in the same position, and the wall itself is asserted where it is enforced.
    with pytest.raises(ApiError) as listed:
        await world.ledger.list_run_operations(forged.context(), run_a, None, PageParams())
    assert listed.value.code == "run.not_found"
    await world.kit.worker.drive(a)


async def test_a_summary_only_run_stores_no_result(world: World) -> None:
    run_id, first = await world.start()
    world.su.execute(
        "UPDATE m09_orchestrator.runs SET summary_only = true WHERE id = %s", (as_uuid(run_id),)
    )
    active, key = await world.approved_call(first, PLAIN)
    entry = await world.complete(active, key, "succeeded", {"secret": "data"})
    assert entry.state == "succeeded" and entry.result is None
    assert world.ledger_row(key)[2] is None
    await _settle(world, active)


# --- the public door ---------------------------------------------------------------------------


async def test_the_public_routes_answer_as_the_service(
    world: World, app_engine: AsyncEngine, rows: Rows
) -> None:
    """``beginOperation``, ``completeOperation`` and ``getOperation`` over the gateway's door, with
    the run credential forwarded: the same decisions, the contract's statuses for refusals."""
    from httpx import ASGITransport, AsyncClient

    from oaf_orchestrator.app import create_app

    app = create_app(
        engine=app_engine,
        service=world.kit.service,
        pending=world.pending,
        ledger=world.ledger,
    )
    token = rows.service("api")
    run_id, first = await world.start()
    run_cred = rows.run_credential_for(run_id, world.caller.tenant_id)
    # The claim's own credential is the one with this generation; the planted one stands for it
    # at the door, which resolves the actor (the run) from the database.
    headers = {"Authorization": f"Service {token}", **run_cred.behalf()}
    body = {
        "step_id": "s1",
        "item_index": 0,
        "tool": pin_of(KEYED).model_dump(mode="json"),
        "fencing": first.claim.fencing,
        "args_digest": "a1",
    }
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://o") as client:
        begun = await client.post(f"/v1/runs/{run_id}/operations", json=body, headers=headers)
        assert begun.status_code == 200, begun.text
        decision = LedgerDecision.model_validate(begun.json())
        assert decision.action == "await_approval"
        assert decision.key == operation_key(run_id, "s1", 0)
        got = await client.get(f"/v1/runs/{run_id}/operations/{decision.key}", headers=headers)
        assert got.status_code == 200 and got.json()["state"] == "intended"
        stale = await client.post(
            f"/v1/runs/{run_id}/operations", json={**body, "fencing": 99}, headers=headers
        )
        assert (stale.status_code, stale.json()["error"]["code"]) == (
            409,
            "run_operation.stale_fencing",
        )
        missing = await client.put(
            f"/v1/runs/{run_id}/operations/{'0' * 64}",
            json={"fencing": first.claim.fencing, "outcome": {"state": "succeeded"}},
            headers=headers,
        )
        assert (missing.status_code, missing.json()["error"]["code"]) == (
            404,
            "run_operation.not_found",
        )
        bad_key = await client.get(f"/v1/runs/{run_id}/operations/not-a-key", headers=headers)
        assert bad_key.status_code == 400
        person = await client.get(
            f"/v1/runs/{run_id}/operations/{decision.key}",
            headers={"Authorization": f"Service {token}", **world.caller.behalf()},
        )
        assert (person.status_code, person.json()["error"]["code"]) == (403, "auth.forbidden")
    await world.kit.worker.drive(first)


# --- listRunOperations: what a resuming box can see of its own run (oaf-kernel#253/#254) ---------
#
# **These plant their rows, and say why.** The operation under test is a READ, and the one approval
# gate authorises one specific call -- so driving a park/approve/reclaim cycle per row exhausts the
# run's attempts and tests the gate rather than the read. The rows are planted with the writer's own
# key derivation (`operation_key`) and a real serialised `ToolPin`, so they are the shape the system
# writes rather than one invented for the test. The dead-box test below takes the real path
# end to end, which is what pins that shape.


def _plant(
    world: World,
    run_id: str,
    tenant_id: Any,
    fencing: int,
    rows: list[tuple[str, int, str]],
    *,
    tool: str = KEYED,
    result: Any = None,
    error: Any = None,
    proceeded: bool = False,
) -> dict[tuple[str, int], str]:
    """One ledger row per ``(step_id, item_index, state)``, keyed as the writer keys them."""
    pin = json.dumps(pin_of(tool).model_dump(mode="json"))
    keys: dict[tuple[str, int], str] = {}
    for step, item, state in rows:
        key = operation_key(run_id, step, item)
        world.su.execute(
            """
            INSERT INTO m09_orchestrator.operation_ledger
                (tenant_id, key, run_id, step_id, item_index, tool, args_digest, state, fencing,
                 result, error, proceeded)
            VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s::jsonb, %s::jsonb, %s)
            """,
            (
                tenant_id,
                key,
                as_uuid(run_id),
                step,
                item,
                pin,
                "a",
                state,
                fencing,
                json.dumps(result) if result is not None else None,
                json.dumps(error) if error is not None else None,
                proceeded,
            ),
        )
        keys[(step, item)] = key
    world.su.commit()
    return keys


async def _listed(
    world: World,
    active: ActiveRun,
    states: Any = None,
    limit: int = 50,
    cursor: str | None = None,
    run_id: str | None = None,
) -> Any:
    return await world.ledger.list_run_operations(
        active.ctx,
        run_id or active.run_id,
        frozenset(states) if states else None,
        PageParams(limit=limit, cursor=cursor),
    )


def _tenant_of(world: World, run_id: str) -> Any:
    row = world.su.execute(
        "SELECT tenant_id FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(run_id),)
    ).fetchone()
    assert row is not None
    return row[0]


async def test_run_operations_are_ordered_by_step_then_item(world: World) -> None:
    """Ordered by ``(step_id, item_index)``, whatever order the rows were written in."""
    run_id, active = await world.start()
    _plant(
        world,
        run_id,
        _tenant_of(world, run_id),
        active.claim.fencing,
        [
            ("s2", 1, "intended"),
            ("s1", 0, "intended"),
            ("s2", 0, "intended"),
            ("s1", 1, "intended"),
        ],
    )
    page = await _listed(world, active)
    assert [(e.step_id, e.item_index) for e in page.items] == [
        ("s1", 0),
        ("s1", 1),
        ("s2", 0),
        ("s2", 1),
    ]
    await _settle(world, active)


async def test_run_operations_page_without_skipping_a_shared_item_index(world: World) -> None:
    """Two steps each holding item 0, paged one at a time: both appear, exactly once.

    This is the test an ``item_index``-only cursor fails. The second step's item 0 is not *after*
    item 0 by index, so a cursor carrying the index alone skips it the moment a page boundary falls
    between the two -- permanently, and with no symptom but a row that is never returned.
    """
    run_id, active = await world.start()
    _plant(
        world,
        run_id,
        _tenant_of(world, run_id),
        active.claim.fencing,
        [("s1", 0, "intended"), ("s2", 0, "intended")],
    )
    seen: list[tuple[str, int]] = []
    cursor: str | None = None
    for _ in range(4):
        page = await _listed(world, active, limit=1, cursor=cursor)
        seen.extend((e.step_id, e.item_index) for e in page.items)
        cursor = page.next_cursor
        if cursor is None:
            break
    assert seen == [("s1", 0), ("s2", 0)], seen
    assert len(seen) == len(set(seen)), f"a row was returned twice: {seen}"
    await _settle(world, active)


async def test_the_states_filter_leaves_out_only_what_does_not_match(world: World) -> None:
    """A filter narrows to its states and drops nothing else: the single-state answers partition
    the unfiltered one, so a row cannot go missing from every filter."""
    run_id, active = await world.start()
    keys = _plant(
        world,
        run_id,
        _tenant_of(world, run_id),
        active.claim.fencing,
        [("s1", 0, "succeeded"), ("s1", 1, "failed"), ("s2", 0, "intended")],
    )
    everything = await _listed(world, active)
    by_state: dict[str, set[str]] = {}
    for state in ("succeeded", "failed", "intended"):
        page = await _listed(world, active, states=[state])
        assert {e.state for e in page.items} <= {state}, state
        by_state[state] = {e.key for e in page.items}
    assert by_state["succeeded"] == {keys[("s1", 0)]}
    assert by_state["failed"] == {keys[("s1", 1)]}
    assert by_state["intended"] == {keys[("s2", 0)]}
    union: set[str] = set().union(*by_state.values())
    assert union == {e.key for e in everything.items}
    # A filter naming two states answers for both, and nothing else.
    pair = await _listed(world, active, states=["succeeded", "failed"])
    assert {e.key for e in pair.items} == by_state["succeeded"] | by_state["failed"]
    await _settle(world, active)


async def test_a_cursor_may_not_be_reused_under_another_filter(world: World) -> None:
    """A cursor is bound to the ``states`` it was issued under; reuse is refused, not answered.

    Paging on under a different filter would silently skip that filter's earlier matches, which is
    a wrong answer rather than a slow one.
    """
    run_id, active = await world.start()
    _plant(
        world,
        run_id,
        _tenant_of(world, run_id),
        active.claim.fencing,
        [("s1", 0, "intended"), ("s1", 1, "intended")],
    )
    unfiltered = await _listed(world, active, limit=1)
    assert unfiltered.next_cursor is not None
    with pytest.raises(ApiError) as refused:
        await _listed(world, active, states=["intended"], limit=1, cursor=unfiltered.next_cursor)
    assert (refused.value.code, refused.value.status) == ("request.bad_cursor", 400)
    # The control: the same cursor under the filter it was issued with is still honoured, so the
    # refusal above is about the filter changing and not about the cursor being unreadable.
    carried = await _listed(world, active, limit=1, cursor=unfiltered.next_cursor)
    assert [e.item_index for e in carried.items] == [1]
    await _settle(world, active)


async def test_the_row_a_dead_box_left_is_visible_to_the_next_one(
    world: World, worker_engine: AsyncEngine
) -> None:
    """The row this read exists for, through the real path: an unsettled row from a box that is
    gone, written by ``begin_operation`` and read by the claim that follows it.

    A box rebuilds its item indexes from its own write markers, and a marker is written only after
    ``beginOperation`` returned the key -- so a box that died in that window left a row no marker
    names. The next box must be able to SEE it, or it computes the same index, lands on this row
    and is refused ``run_operation.intent_mismatch``. That is what three live assistant builds died
    on, publishing no agent.
    """
    run_id, first = await world.start()
    world.su.execute(
        "UPDATE m09_orchestrator.runs SET max_attempts = 3 WHERE id = %s", (as_uuid(run_id),)
    )
    world.su.commit()
    active, orphan = await world.approved_call(first, KEYED)

    # The box and its worker die: the lease runs out, the reaper requeues the run, and the next
    # claim is a different box with no write marker for the row above.
    await world.kit.worker._stop_heartbeat(active)
    world.su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (as_uuid(run_id),),
    )
    world.su.commit()
    assert [r.outcome for r in await claim_expired_runs(worker_engine)] == ["requeued"]
    resumed = await world.kit.worker.claim_and_start()
    assert resumed is not None and resumed.run_id == run_id

    page = await _listed(world, resumed)
    found = {e.key: e for e in page.items}
    assert orphan in found, f"the orphan row is invisible to the next box: {sorted(found)}"
    entry = found[orphan]
    # Its tool and digest are carried, because they are how a box tells WHICH call it was.
    assert entry.tool is not None and entry.args_digest
    # And the state does not claim the call never ran: a superseded claim's row reads
    # ``outcome_unknown``, which is the honest answer and the one a step-over must respect.
    assert entry.state == "outcome_unknown", entry.state
    await _settle(world, resumed)


async def test_results_and_errors_are_not_handed_back_by_the_list(world: World) -> None:
    """Summary-only: a result is tool output and an error can carry the tool's own response, so
    neither is in a page. ``getOperation`` is where a caller asks for one."""
    run_id, active = await world.start()
    keys = _plant(
        world,
        run_id,
        _tenant_of(world, run_id),
        active.claim.fencing,
        [("s1", 0, "succeeded")],
        result={"applied": "yes", "secret": "s3cr3t"},
    )
    _plant(
        world,
        run_id,
        _tenant_of(world, run_id),
        active.claim.fencing,
        [("s2", 0, "failed")],
        error={"code": "tool.refused", "message": "upstream said s3cr3t"},
    )
    page = await _listed(world, active)
    assert len(page.items) == 2
    for entry in page.items:
        assert entry.result is None, (entry.key, entry.result)
        assert entry.error is None, (entry.key, entry.error)
    # The control: the result IS stored and ``getOperation`` hands it back -- so the assertions
    # above are about what the list withholds, not about a run that stored nothing.
    one = await world.ledger.get_operation(active.ctx, keys[("s1", 0)])
    assert one.result == {"applied": "yes", "secret": "s3cr3t"}
    await _settle(world, active)


async def test_another_runs_rows_are_not_listed(world: World, rows: Rows) -> None:
    """Scoped exactly as ``getOperation``: another run's credential is refused, and a caller never
    sees a row of a run that is not its own."""
    run_a, active = await world.start("k-list-a")
    _plant(
        world,
        run_a,
        _tenant_of(world, run_a),
        active.claim.fencing,
        [("s1", 0, "intended")],
    )
    other = await world.kit.service.start_run(world.caller.context(), start_request(key="k-list-b"))
    other_ctx = rows.run_credential_for(other.id, world.caller.tenant_id).context()
    for ctx in (other_ctx, world.caller.context()):
        with pytest.raises(ApiError) as refused:
            await world.ledger.list_run_operations(ctx, run_a, None, PageParams())
        assert refused.value.code == "auth.forbidden", refused.value.code
    page = await _listed(world, active)
    assert {e.run_id for e in page.items} == {run_a}
    await _settle(world, active)


async def test_a_run_with_no_operations_is_empty_not_refused(world: World) -> None:
    """An empty page is an honest answer; a failure is never dressed as one.

    A resumed box reads "no rows" as "no indexes are taken", so the two must not be confusable: a
    run that truly has no operations answers empty, and anything that cannot be answered raises.
    """
    _run_id, active = await world.start()
    page = await _listed(world, active)
    assert page.items == []
    assert page.next_cursor is None
    await _settle(world, active)


# --- what a review round found the eight conformance names did not pin --------------------------


async def test_the_filter_reads_the_state_the_caller_sees(world: World) -> None:
    """The ``states`` filter matches the COMPUTED state, not the stored column.

    An ``intended`` row that proceeded under a superseded claim presents as ``outcome_unknown``
    (the same ``CASE`` as ``get_operation``). The other filter test cannot see the difference,
    because its rows sit at the current fencing with ``proceeded`` false, so stored and computed
    agree -- it would pass with the filter moved onto ``o.state``. This one cannot.
    """
    run_id, active = await world.start()
    tenant = _tenant_of(world, run_id)
    # Both rows are planted at this claim's fencing -- `fencing >= 1` is a CHECK, so there is no
    # "one less" on a first claim -- and then the RUN's fencing is moved past them, which is what
    # the CASE compares. `proceeded` is then the only difference between the two rows.
    superseded = _plant(
        world, run_id, tenant, active.claim.fencing, [("s1", 0, "intended")], proceeded=True
    )[("s1", 0)]
    plain = _plant(world, run_id, tenant, active.claim.fencing, [("s2", 0, "intended")])[("s2", 0)]
    world.su.execute(
        "UPDATE m09_orchestrator.runs SET fencing = fencing + 1 WHERE id = %s", (as_uuid(run_id),)
    )
    world.su.commit()

    assert world.ledger_row(superseded)[0] == "intended", (
        "the stored column should still read intended"
    )
    unknown = await _listed(world, active, states=["outcome_unknown"])
    assert {e.key for e in unknown.items} == {superseded}, "the filter is reading the stored column"
    intended = await _listed(world, active, states=["intended"])
    assert {e.key for e in intended.items} == {plain}
    await _settle(world, active)


async def test_a_run_that_does_not_exist_is_refused_not_answered_empty(
    world: World, rows: Rows
) -> None:
    """``run.not_found``, which is declared for this operation and was reachable from nothing.

    A run credential proves who the caller is, never that the run exists -- so without the check
    this read answered a successful EMPTY page for a run with no row, and an empty page is exactly
    what a resuming box reads as "no indexes are taken".
    """
    missing = f"run_{uuid.uuid4().hex}"
    ctx = rows.run_credential_for(missing, world.caller.tenant_id).context()
    with pytest.raises(ApiError) as refused:
        await world.ledger.list_run_operations(ctx, missing, None, PageParams())
    assert (refused.value.code, refused.value.status) == ("run.not_found", 404)


async def test_an_empty_filter_names_no_states_and_matches_nothing(world: World) -> None:
    """``frozenset()`` is a filter naming no states, which is not the same request as no filter.

    Truthiness collapsed the two, so an explicit empty filter returned every row, and a cursor
    issued unfiltered could be replayed under it.
    """
    run_id, active = await world.start()
    _plant(
        world,
        run_id,
        _tenant_of(world, run_id),
        active.claim.fencing,
        [("s1", 0, "intended"), ("s1", 1, "intended")],
    )
    everything = await world.ledger.list_run_operations(active.ctx, run_id, None, PageParams())
    assert len(everything.items) == 2
    nothing = await world.ledger.list_run_operations(active.ctx, run_id, frozenset(), PageParams())
    assert nothing.items == [], "an empty filter must match nothing, not everything"
    assert nothing.next_cursor is None
    # And a cursor issued with no filter is not valid under the empty one.
    first = await world.ledger.list_run_operations(active.ctx, run_id, None, PageParams(limit=1))
    assert first.next_cursor is not None
    with pytest.raises(ApiError) as refused:
        await world.ledger.list_run_operations(
            active.ctx, run_id, frozenset(), PageParams(limit=1, cursor=first.next_cursor)
        )
    assert refused.value.code == "request.bad_cursor"
    await _settle(world, active)


async def test_the_public_collection_lists_the_rows_and_is_not_a_405(
    world: World, app_engine: AsyncEngine, rows: Rows
) -> None:
    """The route a resuming box actually reaches, over the gateway's door.

    **This is the assertion the earlier work lacked.** #132 added the service method and the
    internal contract operation, and the public collection path still existed for ``POST`` alone --
    so a box asking for the list was answered ``request.method_not_allowed`` by **this** service
    after oaf-api forwarded the request, since that gateway forwards every method under
    ``/v1/runs/`` whether or not it declares the operation. Three live assistant builds died there
    publishing no agent, and no test in either repository called the route.

    So this one calls it: the status must be 200 and never 405, the rows must come back, and the
    answers for a person and for another tenant must be the ones the ledger gives everywhere else.
    """
    from httpx import ASGITransport, AsyncClient

    from oaf_orchestrator.app import create_app

    app = create_app(
        engine=app_engine,
        service=world.kit.service,
        pending=world.pending,
        ledger=world.ledger,
    )
    token = rows.service("api")
    run_id, active = await world.start()
    run_cred = rows.run_credential_for(run_id, world.caller.tenant_id)
    headers = {"Authorization": f"Service {token}", **run_cred.behalf()}
    planted = _plant(
        world,
        run_id,
        _tenant_of(world, run_id),
        active.claim.fencing,
        [("s1", 0, "intended"), ("s1", 1, "succeeded")],
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://o") as client:
        listed = await client.get(f"/v1/runs/{run_id}/operations", headers=headers)
        assert listed.status_code != 405, (
            "the collection path serves POST only again: a resuming box is refused "
            "request.method_not_allowed by this service, which is oaf-api#570's defect"
        )
        assert listed.status_code == 200, listed.text
        body = listed.json()
        assert {row["key"] for row in body["items"]} == set(planted.values())
        # Summary-only reaches the door too, because the response model carries the validator.
        assert all(row["result"] is None and row["error"] is None for row in body["items"])
        # Paging and the filter are the service's, exercised here only far enough to show the
        # query parameters are wired: one row, a cursor, and a filter that selects one state.
        first = await client.get(
            f"/v1/runs/{run_id}/operations", params={"limit": 1}, headers=headers
        )
        assert first.status_code == 200 and len(first.json()["items"]) == 1
        assert first.json()["next_cursor"]
        filtered = await client.get(
            f"/v1/runs/{run_id}/operations", params={"states": ["succeeded"]}, headers=headers
        )
        assert [row["state"] for row in filtered.json()["items"]] == ["succeeded"]
        # A person is not a run, and another tenant is not this one.
        person = await client.get(
            f"/v1/runs/{run_id}/operations",
            headers={"Authorization": f"Service {token}", **world.caller.behalf()},
        )
        assert (person.status_code, person.json()["error"]["code"]) == (403, "auth.forbidden")
        forged = rows.credential("run", subject=as_uuid(run_id))
        other = await client.get(
            f"/v1/runs/{run_id}/operations",
            headers={"Authorization": f"Service {token}", **forged.behalf()},
        )
        assert (other.status_code, other.json()["error"]["code"]) == (404, "run.not_found")
    await _settle(world, active)


# --- the call an approval was granted for (glue#76) ----------------------------------------------
#
# A gated call is approved by a person, and the box that proposed it is gone by the time anyone
# answers. The resumed box used to ask the model again, and a model that reworded its own call made
# a NEW item with a new digest, leaving the approved one unspent for ever -- measured as 15 rows /
# 15 distinct digests on one model and 18 / 18 on another, ending the build both times. These tests
# are about the row keeping the call so the resumed box can make *that* one.


CALL = ProposedCall(schema_version=1, input={"name": "Holidays", "text": "closed on Tuesday"})


async def _begin_with_call(
    world: World, active: ActiveRun, tool: str, call: ProposedCall = CALL, **kw: Any
) -> Any:
    """``begin`` carrying the arguments, as the engine sends them (oaf-kernel#266).

    **The digest is computed, not invented.** The intent's own validator refuses a call that does
    not hash to its ``args_digest``, so this cannot use the fixture's placeholder digest -- which
    is the type doing a job the comment here used to ask the reader to take on trust.
    """
    # **Constructed, not copied.** ``model_copy(update=...)`` does not validate, so building the
    # intent and then copying the call onto it skipped the very check this docstring credits. A
    # round caught that. Constructing the model runs the validator, which is what makes the digest
    # above load-bearing rather than decorative.
    base = world.intent(active, tool, args=args_digest(call.input), **kw)
    intent = OperationIntent(
        **base.model_dump(mode="json") | {"proposed_call": call.model_dump(mode="json")}
    )
    return await world.ledger.begin_operation(active.ctx, intent)


def _stored_call(world: World, key: str) -> ProposedCall | None:
    row = world.su.execute(
        "SELECT proposed_call FROM m09_orchestrator.operation_ledger WHERE key = %s", (key,)
    ).fetchone()
    assert row is not None
    return None if row[0] is None else ProposedCall.model_validate(row[0])


async def test_the_approved_call_is_served_under_its_own_key(world: World) -> None:
    """The point of the change: what a person approved is what the resumed box is handed.

    **Read without a second ``begin``**, because that is the state a stranded call is actually in.
    The box that proposed it is gone; nobody asks again under that key; the row sits ``intended``
    with its gate approved and unspent. An earlier version of this test called ``begin`` again
    first, which made the row ``proceeded`` -- and then passed against a condition that selected
    none of the 103 stranded rows measured on two live runs.
    """
    run_id, first = await world.start()
    gated = await _begin_with_call(world, first, KEYED, CALL)
    assert gated.action == "await_approval" and gated.pending_action_id is not None
    resumed = await world.answered(first, gated.pending_action_id, APPROVE)
    key = operation_key(run_id, "s1", 0)
    state, _, _ = world.ledger_row(key)
    assert state == "intended"
    served = await world.ledger.proposed_call(resumed.ctx, run_id, key)
    assert served is not None and ProposedCall.model_validate(served) == CALL
    await _settle(world, resumed)


async def test_a_call_already_authorised_is_never_served_again(world: World) -> None:
    """The guard against a double write, which is why the condition is not ``proceeded``.

    An ``intended`` row with ``proceeded`` is one whose caller **was** told to make the call, and a
    box can die after the tool committed and before ``succeeded`` is recorded. Handing that call
    back for execution is the repeat the ledger exists to prevent, so it is not served -- and a
    reviewer called the earlier condition a P1 for exactly this.
    """
    run_id, first = await world.start()
    gated = await _begin_with_call(world, first, KEYED, CALL)
    resumed = await world.answered(first, gated.pending_action_id, APPROVE)
    # Re-asked with the same call, as a resumed box would: a different digest under the same key is
    # a different intent and the ledger refuses it (``run_operation.intent_mismatch``).
    go = await _begin_with_call(world, resumed, KEYED)
    assert go.action == "proceed", "the authorised state this test is about"
    row = world.su.execute(
        "SELECT state, proceeded, gate_action_id FROM m09_orchestrator.operation_ledger "
        "WHERE key = %s",
        (go.key,),
    ).fetchone()
    assert row == ("intended", True, None), row
    assert await world.ledger.proposed_call(resumed.ctx, run_id, go.key) is None
    await _settle(world, resumed)


async def test_nothing_is_served_while_a_person_is_still_deciding(world: World) -> None:
    """An unanswered gate has authorised no call, so nothing is served for it.

    This is the control that stops the read being "every row that has arguments". A row waiting on
    a person **holds the call already** -- it was stored when the gate was created -- so what keeps
    it from being handed out is the action's ``status``: ``open``, not ``approved``. (An earlier
    version of this docstring said ``proceeded`` was the whole condition. That was the predicate
    this read used before the measured rows showed it selected none of them.)
    """
    run_id, first = await world.start()
    gated = await _begin_with_call(world, first, KEYED, CALL)
    assert gated.action == "await_approval"
    key = operation_key(run_id, "s1", 0)
    assert _stored_call(world, key) == CALL, "stored when the gate was created"
    assert await world.ledger.proposed_call(first.ctx, run_id, key) is None
    await _settle(world, first)


async def test_a_summary_only_run_stores_no_call(world: World) -> None:
    """The arguments are the run's data, and a summary-only run keeps none of it.

    So such a run cannot resume an approved call; the contract text says so rather than leaving it
    to be discovered by somebody whose run strands anyway.
    """
    run_id, first = await world.start()
    world.su.execute(
        "UPDATE m09_orchestrator.runs SET summary_only = true WHERE id = %s", (as_uuid(run_id),)
    )
    # **Sending the arguments is the whole test.** The first version of this called the helper that
    # sends none, so the column was NULL whatever the summary-only rule did -- it passed while
    # testing the same thing as the no-arguments test below. Caught by removing the rule and
    # watching it still pass.
    gated = await _begin_with_call(world, first, KEYED, CALL)
    assert gated.action == "await_approval"
    key = operation_key(run_id, "s1", 0)
    assert _stored_call(world, key) is None, "a summary-only run keeps none of its data"
    resumed = await world.answered(first, gated.pending_action_id, APPROVE)
    assert await world.ledger.proposed_call(resumed.ctx, run_id, key) is None
    await _settle(world, resumed)


async def test_settling_the_call_drops_its_arguments(world: World) -> None:
    """The arguments do not outlive the call, and the table is what holds that."""
    run_id, first = await world.start()
    gated = await _begin_with_call(world, first, KEYED, CALL)
    resumed = await world.answered(first, gated.pending_action_id, APPROVE)
    go = await _begin_with_call(world, resumed, KEYED)
    await world.complete(resumed, go.key, "succeeded", {"ok": True})
    assert _stored_call(world, go.key) is None
    assert await world.ledger.proposed_call(resumed.ctx, run_id, go.key) is None
    await _settle(world, resumed)


async def test_get_operation_serves_the_call_and_the_list_withholds_it(world: World) -> None:
    """The public reads, which is what a resumed box actually calls.

    The service method is the inner rule; these two are the contract. ``getOperation`` carries the
    call, and ``listRunOperations`` must not -- its response model refuses an entry holding one, for
    the same reason it refuses a result: a list is the wrong place to hand back content the caller
    has to treat as untrusted. A round found every test here going through the service method and
    none through either read, so the thing the change exists to serve was untested.
    """
    run_id, first = await world.start()
    gated = await _begin_with_call(world, first, KEYED, CALL)
    resumed = await world.answered(first, gated.pending_action_id, APPROVE)
    key = operation_key(run_id, "s1", 0)

    entry = await world.ledger.get_operation(resumed.ctx, key, run_id=run_id)
    assert entry.proposed_call == CALL, "getOperation serves the approved call"

    page = await world.ledger.list_run_operations(
        resumed.ctx, run_id, None, PageParams(limit=50, cursor=None)
    )
    assert page.items, "the row exists, so this is not an empty-page pass"
    assert all(item.proposed_call is None for item in page.items), "a list must withhold it"
    # And the response model is what enforces that, not this loop: building one from the entry that
    # DOES carry the call is refused.
    with pytest.raises(ValidationError):
        ListRunOperationsResponse(items=[entry], next_cursor=None)
    await _settle(world, resumed)


async def test_a_spent_approval_serves_nothing(world: World) -> None:
    """``used_at`` is the existing "once" marker, and it bounds this read too.

    Without it an approval could be served after something had already consumed it, which is the
    same double call by a longer route.
    """
    run_id, first = await world.start()
    gated = await _begin_with_call(world, first, KEYED, CALL)
    resumed = await world.answered(first, gated.pending_action_id, APPROVE)
    key = operation_key(run_id, "s1", 0)
    served = await world.ledger.proposed_call(resumed.ctx, run_id, key)
    assert served is not None and ProposedCall.model_validate(served) == CALL
    world.su.execute(
        "UPDATE m09_orchestrator.pending_actions SET used_at = clock_timestamp() WHERE id = %s",
        (as_uuid(gated.pending_action_id),),
    )
    world.su.commit()
    assert await world.ledger.proposed_call(resumed.ctx, run_id, key) is None
    await _settle(world, resumed)


async def test_the_table_refuses_arguments_on_a_row_that_is_no_longer_intended(
    world: World,
) -> None:
    """The negative control on the constraint, not on the code that respects it.

    Every statement that takes a row off ``intended`` clears the arguments. This asserts the thing
    that makes forgetting one impossible: the write is refused, as the superuser, bypassing every
    code path that would have done it correctly.
    """
    run_id, first = await world.start()
    gated = await _begin_with_call(world, first, KEYED, CALL)
    # Asserted rather than discarded, for a narrower reason than it first said: an ungated ``begin``
    # also inserts a row, so the gate is not what makes the UPDATE below have a target. What the
    # assertion buys is that this row is the **gated** one, which is the state the column is
    # populated in, and that the call below is actually stored -- so a CheckViolation cannot come
    # from moving an empty column.
    assert gated.action == "await_approval"
    key = operation_key(run_id, "s1", 0)
    assert _stored_call(world, key) == CALL
    with pytest.raises(psycopg.errors.CheckViolation):
        world.su.execute(
            "UPDATE m09_orchestrator.operation_ledger SET state = %s WHERE key = %s",
            ("succeeded", key),
        )
    world.su.rollback()
    await _settle(world, first)


async def test_an_engine_that_sends_no_arguments_behaves_as_before(world: World) -> None:
    """Absent is allowed, which is what lets this land before the engine half.

    An engine on an older image sends no arguments: the column is ``NULL``, the decision is the one
    it always was, and the read says ``None`` -- which the caller handles by asking the model, as it
    does today.
    """
    run_id, first = await world.start()
    active, key = await world.approved_call(first, PLAIN)
    assert _stored_call(world, key) is None
    assert await world.ledger.proposed_call(active.ctx, run_id, key) is None
    await _settle(world, active)


async def test_another_runs_credential_is_refused_rather_than_answered_emptily(
    world: World,
) -> None:
    """A ``None`` must never be how a caller learns it asked about somebody else's run."""
    run_id, first = await world.start()
    gated = await _begin_with_call(world, first, KEYED, CALL)
    resumed = await world.answered(first, gated.pending_action_id, APPROVE)
    key = operation_key(run_id, "s1", 0)
    other = "run_" + "0" * 32
    with pytest.raises(ApiError):
        await world.ledger.proposed_call(resumed.ctx, other, key)
    await _settle(world, resumed)
