# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The one approval gate in ``begin_operation``, over an agent run's own pinned tools (P3-5d).

Contract M9 section 2 *Operation ledger*, the issue's names and its amendment (the call an
approval allows, the recheck at proceed, one approval for one call). Each refusal below was planted
out once -- its check removed -- and its test seen to fail; the pull request lists them.
"""

from typing import Any

import pytest
from oaf_kernel.contracts.m06_agents import PinnedAgentTool
from oaf_kernel.contracts.m09_orchestrator import PendingActionCreate, RunEventIn
from oaf_kernel.errors import ApiError

from oaf_orchestrator.engine.worker import ActiveRun
from tests.db.gate.conftest import APPROVE, REJECT, Gate, agent, pin, tool, use

#: A mail account: reading it brings outside text in, sending acts.
GMAIL_READ = tool("gmail.read", effect="read", connection_kind="google")
GMAIL_SEND = tool("gmail.send", connection_kind="google")
#: A local write with no connection and no hosts.
NOTE = tool("notes.write")
#: A write through the run's GitHub connection.
COMMENT = tool("github.comment", connection_kind="github_token")


def _completed(tool_id: str, **extra: Any) -> RunEventIn:
    return RunEventIn(
        type="run.tool_call.completed",
        payload={"tool_id": tool_id, "schema_version": 1, "output": {"x": 1}, **extra},
    )


async def test_one_approval_gate_creates_tool_approval_in_begin_operation(gate: Gate) -> None:
    gate.describe(NOTE)
    run_id, active = await gate.start(agent(use(NOTE)))
    decided = await gate.begin(active, pin(NOTE))
    assert decided.action == "await_approval" and decided.entry is None
    assert decided.pending_action_id is not None
    kind, status, used_at, created_by, ledger_key = gate.action(decided.pending_action_id)
    assert (kind, status, used_at, created_by, ledger_key) == (
        "tool_approval",
        "open",
        None,
        "run",
        decided.key,
    )
    assert "run.run.waiting" in [t for t, _ in gate.events(run_id)]
    # Never through ``createPendingAction``: the ledger is the one place a tool approval is made.
    with pytest.raises(ApiError) as direct:
        await gate.pending.create_pending_action(
            active.ctx,
            PendingActionCreate(kind="tool_approval", run_id=run_id, subject="s", description="d"),
        )
    assert direct.value.code == "pending_action.kind_not_allowed"
    await gate.settle(active)


async def test_approval_off_tool_proceeds_on_clean_input(gate: Gate) -> None:
    """The control for the next test: the same send, its approval off, on a clean run."""
    gate.describe(GMAIL_READ, GMAIL_SEND)
    _, active = await gate.start(agent(use(GMAIL_READ), use(GMAIL_SEND, approval_off=True)))
    assert (await gate.begin(active, pin(GMAIL_SEND))).action == "proceed"
    await gate.settle(active)


async def test_box_saying_a_mail_read_was_trusted_still_gates_the_next_send(gate: Gate) -> None:
    """The issue's *Done when*: a box that reports ``untrusted: false`` on a Gmail read still
    makes the next ``gmail.send`` need approval -- (c) is judged from the pinned descriptor."""
    gate.describe(GMAIL_READ, GMAIL_SEND)
    run_id, active = await gate.start(agent(use(GMAIL_READ), use(GMAIL_SEND, approval_off=True)))
    await gate.append(active, _completed("gmail.read", untrusted=False))
    assert gate.untrusted(run_id) is True
    assert (await gate.begin(active, pin(GMAIL_SEND))).action == "await_approval"
    await gate.settle(active)


async def test_safe_after_untrusted_tool_proceeds_after_outside_input(gate: Gate) -> None:
    """The builder's explicit per-tool opt-out (design 6.5; M05 ``ApprovalPolicy``): only the
    exact pinned tool marked "safe after untrusted input" skips a person, its sibling with approval
    off waits, and each use is recorded in the run's history."""
    gate.describe(GMAIL_READ, GMAIL_SEND, NOTE)
    run_id, active = await gate.start(
        agent(
            use(GMAIL_READ),
            use(GMAIL_SEND, approval_off=True, safe_after_untrusted=True),
            use(NOTE, approval_off=True),
        ),
        untrusted=True,
    )
    go = await gate.begin(active, pin(GMAIL_SEND))
    assert go.action == "proceed"
    recorded = [p for t, p in gate.events(run_id) if t == "run.operation.intended"]
    assert [p.get("approval") for p in recorded] == ["safe_after_untrusted"]
    assert (await gate.begin(active, pin(NOTE), step="s2")).action == "await_approval"
    await gate.settle(active)


async def test_safe_after_untrusted_is_never_a_default(gate: Gate) -> None:
    """A tool whose approval is off but which nobody marked safe waits after outside input."""
    gate.describe(GMAIL_SEND)
    _, active = await gate.start(agent(use(GMAIL_SEND, approval_off=True)), untrusted=True)
    assert (await gate.begin(active, pin(GMAIL_SEND))).action == "await_approval"
    await gate.settle(active)


async def test_an_undescribed_tool_is_refused_at_proceed(gate: Gate) -> None:
    """Fail closed at the recheck: M05 never described the tool, so whether it calls through a
    connection is unknown, and an approved call of it is ``rejected``, never assumed local."""
    run_id, first = await gate.start(agent(use(NOTE)))
    gated = await gate.begin(first, pin(NOTE))
    assert gated.pending_action_id is not None
    resumed = await gate.answered(first, gated.pending_action_id, APPROVE)
    assert (await gate.begin(resumed, pin(NOTE))).action == "rejected"
    await gate.settle(resumed)


async def test_a_completed_call_replays_its_result_while_the_run_waits(gate: Gate) -> None:
    """A settled entry answers with its result before any approval or waiting check: the box
    replays a completed approved call after the run went waiting on another, and gets the result."""
    gate.describe(NOTE, GMAIL_SEND)
    run_id, first = await gate.start(agent(use(NOTE), use(GMAIL_SEND)))
    gated = await gate.begin(first, pin(NOTE))
    assert gated.pending_action_id is not None
    resumed = await gate.answered(first, gated.pending_action_id, APPROVE)
    go = await gate.begin(resumed, pin(NOTE))
    assert go.action == "proceed"
    await gate.complete(resumed, go.key, "succeeded", {"written": True})
    assert (await gate.begin(resumed, pin(GMAIL_SEND), step="s2")).action == "await_approval"
    replay = await gate.begin(resumed, pin(NOTE))
    assert replay.action == "return_result" and replay.entry is not None
    assert replay.entry.result == {"written": True}
    assert gate.ledger_rows(run_id) == 2
    await gate.kit.worker.drive(resumed)


async def test_rejected_tool_approval_returns_rejected_decision(gate: Gate) -> None:
    gate.describe(NOTE)
    run_id, first = await gate.start(agent(use(NOTE)))
    gated = await gate.begin(first, pin(NOTE))
    assert gated.pending_action_id is not None
    resumed = await gate.answered(first, gated.pending_action_id, REJECT)
    for _ in range(2):  # a no stays a no
        decided = await gate.begin(resumed, pin(NOTE))
        assert (decided.action, decided.pending_action_id) == ("rejected", gated.pending_action_id)
    assert gate.ledger_rows(run_id) == 1
    await gate.settle(resumed)


async def test_a_pin_the_version_does_not_name_is_refused(gate: Gate) -> None:
    """The run's own pins decide: another tool, or the pinned tool at another schema version or
    from a package, is not a tool of this run, whatever the box sends: refused before a write."""
    gate.describe(NOTE, GMAIL_SEND)
    run_id, active = await gate.start(agent(use(NOTE)))
    for planted in (
        pin(GMAIL_SEND),
        pin(NOTE).model_copy(update={"schema_version": 2}),
        pin(NOTE).model_copy(update={"package": "pkg_planted", "package_version": "1.0.0"}),
    ):
        with pytest.raises(ApiError) as refused:
            await gate.begin(active, planted)
        assert (refused.value.code, refused.value.status) == ("request.validation", 400)
    assert gate.ledger_rows(run_id) == 0
    assert (await gate.begin(active, pin(NOTE))).action == "await_approval"
    await gate.settle(active)


async def test_a_tool_m05_cannot_describe_always_waits(gate: Gate) -> None:
    """Fail closed: a pinned tool M05 does not describe waits for a person even with its approval
    off, and a completion on such a run counts as outside text."""
    run_id, active = await gate.start(agent(use(NOTE, approval_off=True)))
    assert (await gate.begin(active, pin(NOTE))).action == "await_approval"
    assert gate.untrusted(run_id) is False
    await gate.settle(active)
    gate.describe(NOTE)
    other, box = await gate.start(agent(use(NOTE, approval_off=True)), key="gate-2")
    assert (await gate.begin(box, pin(NOTE))).action == "proceed"
    await gate.settle(box)


async def test_a_migrated_agents_approved_call_proceeds(gate: Gate) -> None:
    """oaf-orchestrator#45: M05 names the copy of the platform package that first registered the
    tool, the migrated pin the newer one, and the approved call was refused."""
    first_copy = NOTE.model_copy(
        update={
            "source": "extension",
            "package": "oaf/builtin",
            "package_version": "0.1.0",
            "identity_digest": "sha256:" + "a" * 64,
        }
    )
    gate.describe(first_copy)
    newer = pin(NOTE).model_copy(
        update={
            "package": "oaf/builtin",
            "package_version": "0.2.0",
            "identity_digest": "sha256:" + "b" * 64,
        }
    )
    _, active = await gate.start(agent(PinnedAgentTool(pin=newer)))
    asked = await gate.begin(active, newer)
    assert asked.action == "await_approval" and asked.pending_action_id is not None
    resumed = await gate.answered(active, asked.pending_action_id, APPROVE)
    assert (await gate.begin(resumed, newer)).action == "proceed"
    await gate.settle(resumed)


async def test_tool_approval_rejects_changed_arguments(gate: Gate) -> None:
    """An approval is for the arguments it was shown with: the same call with others is refused
    (``run_operation.intent_mismatch``, the contract's answer), the approval is not spent on it,
    and the call it was for still proceeds once."""
    gate.describe(NOTE)
    _, first = await gate.start(agent(use(NOTE)))
    gated = await gate.begin(first, pin(NOTE), args="shown")
    assert gated.pending_action_id is not None
    resumed = await gate.answered(first, gated.pending_action_id, APPROVE)
    with pytest.raises(ApiError) as changed:
        await gate.begin(resumed, pin(NOTE), args="changed-after-outside-input")
    assert (changed.value.code, changed.value.status) == ("run_operation.intent_mismatch", 409)
    assert gate.action(gated.pending_action_id)[1:3] == ("approved", None)
    assert (await gate.begin(resumed, pin(NOTE), args="shown")).action == "proceed"
    await gate.settle(resumed)


async def _approved_comment(gate: Gate) -> tuple[ActiveRun, str, str]:
    """A run bound to one GitHub connection whose comment was approved and not yet made."""
    gate.describe(COMMENT)
    connection = gate.kit.tools.tools.add_connection(
        gate.caller.context(), name="repo", repository="acme/widgets"
    )
    _, first = await gate.start(agent(use(COMMENT), bound=[connection.connection_id]))
    gated = await gate.begin(first, pin(COMMENT))
    assert gated.pending_action_id is not None
    resumed = await gate.answered(first, gated.pending_action_id, APPROVE)
    return resumed, gated.pending_action_id, connection.connection_id


async def test_tool_approval_rechecks_authorize_at_proceed(gate: Gate) -> None:
    """Access revoked while the run waited: the approved call is ``rejected``, the approval is
    spent, and it stays a no."""
    resumed, action_id, connection_id = await _approved_comment(gate)
    gate.kit.identity.refuse_targets.add(connection_id)
    decided = await gate.begin(resumed, pin(COMMENT))
    assert decided.action == "rejected"
    assert ("connection.use", "connection", connection_id) in gate.kit.identity.targets
    assert gate.action(action_id)[2] is not None  # spent on the refusal
    gate.kit.identity.refuse_targets.clear()
    assert (await gate.begin(resumed, pin(COMMENT))).action == "rejected"
    await gate.settle(resumed)


async def test_tool_approval_rechecks_the_connection_at_proceed(gate: Gate) -> None:
    """M05 refusing the connection to the run (taken out of its scope, or deleted) is a no too."""
    resumed, action_id, _ = await _approved_comment(gate)
    gate.kit.tools.tools.fail_next("get_connection", "auth.forbidden")
    assert (await gate.begin(resumed, pin(COMMENT))).action == "rejected"
    await gate.settle(resumed)


async def test_an_approval_is_orphaned_when_the_next_call_takes_a_new_key(gate: Gate) -> None:
    """An approval belongs to one key, and a call at a different key leaves it unspent.

    The ledger's side of oaf-orchestrator#135, written because the consequence was not asserted
    anywhere. `test_tool_approval_rejects_changed_arguments` covers a *different intent at the same
    key* -- `run_operation.intent_mismatch`, refused, approval unspent. This covers the other
    direction: a *different key entirely*, which is not a mismatch at all. It is simply a new
    operation, gated afresh, while the approval just granted keeps its `approved` status and a NULL
    `used_at` **until something re-issues the call it was granted for** -- which the last two
    assertions here do, deliberately.

    **Measured 22 Nov 2026 on a live assistant build**: `agents.update_draft` produced 120 markers
    over 120 distinct keys -- one key per call, never re-issued -- and 120 approvals sat `approved`
    with `used_at` NULL. Nothing here is wrong: the ledger gates each new key correctly and strands
    nothing it was asked to spend. The defect is that an engine resuming after an approval composes
    a *new* call instead of re-issuing the approved one, so every approval is granted for a key
    nobody asks about again. This test pins the ledger's half so that the engine's half is the only
    place left to look.
    """
    gate.describe(NOTE)
    _, first = await gate.start(agent(use(NOTE)))
    gated = await gate.begin(first, pin(NOTE), step="s1")
    assert gated.pending_action_id is not None
    resumed = await gate.answered(first, gated.pending_action_id, APPROVE)

    # The engine asks for something else rather than re-issuing what was approved.
    other = await gate.begin(resumed, pin(NOTE), step="s2")
    assert other.action == "await_approval", other.action
    assert other.pending_action_id != gated.pending_action_id

    # The first approval is not refused, not consumed, and not an error. It is simply orphaned.
    assert gate.action(gated.pending_action_id)[1:3] == ("approved", None)
    # And it is still good for the call it was granted for, which is what makes this a stranding
    # rather than a loss: the engine could still re-issue that call and spend it. Answering the
    # second action is how the run gets its next claim -- the s2 call put it back to waiting, and a
    # begin on the old claim is `run_operation.stale_fencing`, which is the harness telling the
    # truth about a stopped box rather than a fault.
    again = await gate.answered(resumed, other.pending_action_id, APPROVE)
    assert (await gate.begin(again, pin(NOTE), step="s1")).action == "proceed"
    assert gate.action(gated.pending_action_id)[2] is not None, (
        "the re-issued call did not spend it"
    )
    await gate.settle(again)


async def test_tool_approval_used_once(gate: Gate) -> None:
    resumed, action_id, _ = await _approved_comment(gate)
    go = await gate.begin(resumed, pin(COMMENT))
    assert go.action == "proceed"
    assert gate.action(action_id)[2] is not None  # spent by the proceed
    # The same call again is never a second proceed on the one approval.
    again = await gate.begin(resumed, pin(COMMENT))
    assert again.action != "proceed"
    await gate.settle(resumed)


async def test_write_tool_with_approval_required_waits_until_pending_action_approved(
    gate: Gate,
) -> None:
    """The outline's name: the run is ``waiting``, holds no box (the minimal engine), resumes in a
    fresh box on approval, and the tool runs exactly once -- one ledger row, one proceed."""
    gate.describe(NOTE)
    run_id, first = await gate.start(agent(use(NOTE)))
    gated = await gate.begin(first, pin(NOTE))
    assert gated.pending_action_id is not None
    await gate.kit.worker.drive(first)
    row = gate.su.execute(
        "SELECT status, box_id, lease_owner FROM m09_orchestrator.runs WHERE id = %s",
        (first.run_id.partition("_")[2],),
    ).fetchone()
    assert tuple(row) == ("waiting", None, None)
    assert ("m10", "stop_box", first.box_id) in gate.kit.log.calls
    await gate.pending.answer_pending_action(
        gate.approver.context(), gated.pending_action_id, APPROVE
    )
    resumed = await gate.kit.worker.claim_and_start()
    assert resumed is not None and resumed.run_id == run_id
    assert resumed.claim.fencing > first.claim.fencing and resumed.box_id != first.box_id
    go = await gate.begin(resumed, pin(NOTE))
    assert go.action == "proceed"
    await gate.complete(resumed, go.key, "succeeded", {"written": True})
    assert (await gate.begin(resumed, pin(NOTE))).action == "return_result"
    assert gate.ledger_rows(run_id) == 1
    assert [t for t, _ in gate.events(run_id)].count("run.operation.succeeded") == 1
    await gate.settle(resumed)


async def test_engine_claim_of_safe_input_is_ignored(gate: Gate) -> None:
    """Nothing the box says lowers the flag or keeps it down: a ledger completion of an outside
    tool whose result says ``untrusted: false`` marks the run (b), and so does a completion the box
    reports as a local tool's while an outside tool is pinned (c)."""
    gate.describe(GMAIL_SEND, GMAIL_READ, NOTE)
    run_id, active = await gate.start(
        agent(use(GMAIL_SEND, approval_off=True, safe_after_untrusted=True))
    )
    go = await gate.begin(active, pin(GMAIL_SEND))
    assert go.action == "proceed"
    await gate.complete(active, go.key, "succeeded", {"untrusted": False, "safe": True})
    assert gate.untrusted(run_id) is True
    marked = [p for t, p in gate.events(run_id) if t == "run.input.marked_untrusted"]
    assert marked == [{"source": "tool_result", "step_id": "s1", "ref": go.key}]
    await gate.settle(active)
    other, box = await gate.start(
        agent(use(GMAIL_READ), use(NOTE, approval_off=True)), key="gate-2"
    )
    await gate.append(box, _completed("notes.write", untrusted=False, safe=True))
    assert gate.untrusted(other) is True
    assert (await gate.begin(box, pin(NOTE))).action == "await_approval"
    await gate.settle(box)
