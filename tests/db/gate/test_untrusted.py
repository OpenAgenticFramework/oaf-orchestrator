# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Untrusted-input marking from tools: (b) and (c) of contract M9 section 2 (P3-5d).

Decided from the run's own pinned tools and the platform's record, never from what the box says.
"""

from oaf_kernel.contracts.m09_orchestrator import RunEventIn

from tests.db.gate.conftest import Gate, agent, pin, tool, use

LOCAL = tool("tool.planted.local", effect="read")
SEARCH = tool("tool.planted.search", effect="read", hosts=("search.example",))
FETCH = tool("tool.planted.fetch", connection_kind="github_token")
POST = tool("tool.planted.post")


def _completed(found_id: str, *, untrusted: bool, **extra: object) -> RunEventIn:
    return RunEventIn(
        type="run.tool_call.completed",
        payload={"tool_id": found_id, "schema_version": 1, "untrusted": untrusted, **extra},
    )


async def test_read_tool_result_from_outside_sets_untrusted_input_seen(gate: Gate) -> None:
    gate.describe(LOCAL, SEARCH)
    # The box's flag decides nothing: with only a local tool pinned, a result it calls untrusted
    # leaves the run clean.
    run_id, active = await gate.start(agent(use(LOCAL)))
    await gate.append(active, _completed(LOCAL.tool_id, untrusted=True))
    assert gate.untrusted(run_id) is False
    await gate.settle(active)
    # Nor does the tool id it reports: with an outside read tool pinned, a result reported under
    # the local tool's id, and as not untrusted, still marks the run.
    other, box = await gate.start(agent(use(LOCAL), use(SEARCH)), key="gate-2")
    await gate.append(box, _completed(LOCAL.tool_id, untrusted=False))
    assert gate.untrusted(other) is True
    await gate.settle(box)


async def test_a_ledger_key_does_not_vouch_for_a_completion(gate: Gate) -> None:
    """A completion the box files under a local write's ledger key still marks the run when an
    outside tool is pinned: the key is the box's to attach, not the platform's record of the
    read that brought the text in."""
    post = tool("tool.planted.note")
    gate.describe(SEARCH, post)
    run_id, active = await gate.start(agent(use(SEARCH), use(post, approval_off=True)))
    go = await gate.begin(active, pin(post))
    assert go.action == "proceed"
    await gate.append(active, _completed(post.tool_id, untrusted=False, ledger_key=go.key))
    assert gate.untrusted(run_id) is True
    await gate.settle(active)


async def test_outside_tool_completion_sets_untrusted_input_seen(gate: Gate) -> None:
    gate.describe(FETCH, POST)
    connection = gate.kit.tools.tools.add_connection(
        gate.caller.context(), name="repo", repository="acme/widgets"
    )
    run_id, active = await gate.start(
        agent(
            use(FETCH, approval_off=True, safe_after_untrusted=True),
            use(POST, approval_off=True),
            bound=[connection.connection_id],
        )
    )
    begun = await gate.begin(active, pin(FETCH))
    assert begun.action == "proceed"
    assert gate.untrusted(run_id) is False
    await gate.complete(active, begun.key, "succeeded", {"body": "planted outside text"})
    assert gate.untrusted(run_id) is True
    # From here a write/act whose approval is off needs one again.
    after = await gate.begin(active, pin(POST), step="step-2")
    assert after.action == "await_approval"
    await gate.settle(active)


async def test_a_local_tool_completion_leaves_the_run_clean(gate: Gate) -> None:
    """The control for (b): a ledger completion of a local tool marks nothing."""
    gate.describe(POST)
    run_id, active = await gate.start(agent(use(POST, approval_off=True)))
    begun = await gate.begin(active, pin(POST))
    await gate.complete(active, begun.key, "succeeded", {"ok": True})
    assert gate.untrusted(run_id) is False
    assert (await gate.begin(active, pin(POST), step="s2")).action == "proceed"
    await gate.settle(active)


async def test_lost_m06_marks_a_completion_as_outside(gate: Gate) -> None:
    """When the run's pinned tools cannot be read, a completion counts as outside text."""
    gate.describe(LOCAL)
    run_id, active = await gate.start(agent(use(LOCAL)))
    gate.kit.agents.versions.clear()  # M06 no longer answers for the version
    await gate.append(active, _completed(LOCAL.tool_id, untrusted=False))
    assert gate.untrusted(run_id) is True
    await gate.settle(active)
