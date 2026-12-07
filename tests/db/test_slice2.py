# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Slice 2 against the real schema: a run bound to a repository, start to end.

The box is played by the test through the public append path with the claim's own run credential,
as in ``test_worker.py``. What these add over ``tests/test_git_binding.py`` is the row: the flag
set in the same transaction as the events, and ``getRun`` returning the pull request the engine
reported.
"""

from oaf_kernel.contracts.m07_engines import run_branch
from oaf_kernel.contracts.m09_orchestrator import RunEventIn
from oaf_kernel.errors import ApiError

from tests.db.support import AGENT_ID, start_request, wiring
from tests.dbfixtures import Rows
from tests.fakes import git_agent


def tool_events(tool_id: str) -> list[RunEventIn]:
    started = {"tool_id": tool_id, "schema_version": 1, "input": {"pattern": "*"}}
    return [
        RunEventIn(type="run.tool_call.started", payload=started),
        RunEventIn(
            type="run.tool_call.completed",
            payload={**started, "output": {"paths": ["README.md"]}, "untrusted": True},
        ),
    ]


async def test_a_git_run_records_its_tool_events_the_flag_and_its_pull_request(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    conn = kit.tools.tools.add_connection(
        caller.context(), name="widgets", repository="acme/widgets"
    )
    kit.agents.publish(AGENT_ID, 2, git_agent(conn.connection_id))
    run = await kit.service.start_run(caller.context(), start_request(key="slice2-git", version=2))
    assert kit.identity.scopes[run.id].bound_connection_ids == frozenset({conn.connection_id})

    active = await kit.worker.claim_and_start()
    assert active is not None and active.verdict is None
    spec = kit.runner.specs[-1]
    assert [b.route for b in spec.routes if b.connection_id] == [
        f"{conn.connection_id}.github_api",
        f"{conn.connection_id}.github_git",
    ]
    assert (await kit.service.get_run(caller.context(), run.id)).untrusted_input_seen is False

    # A stale generation stores nothing and sets nothing.
    try:
        await kit.service.append_events(
            active.ctx,
            run.id,
            active.claim.fencing + 1,
            [RunEventIn(type="run.input.marked_untrusted", payload={"source": "tool_result"})],
        )
    except ApiError as exc:
        assert exc.code == "run_operation.stale_fencing"
    else:
        raise AssertionError("a stale generation was accepted")
    assert (await kit.service.get_run(caller.context(), run.id)).untrusted_input_seen is False

    pull_request = {
        "number": 7,
        "url": "https://github.com/acme/widgets/pull/7",
        "branch": run_branch(run.id),
        "head_sha": "a" * 40,
    }
    await kit.service.append_events(
        active.ctx,
        run.id,
        active.claim.fencing,
        [
            *tool_events("files.list"),
            RunEventIn(
                type="run.input.marked_untrusted",
                payload={"source": "tool_result", "ref": "files.list"},
            ),
            RunEventIn(
                type="run.output.produced",
                payload={
                    "answer": "Opened a pull request.",
                    "data": {"pull_request": pull_request},
                },
            ),
            RunEventIn(type="run.engine.finished", payload={}),
        ],
    )
    await kit.worker.drive(active)

    read = await kit.service.get_run(caller.context(), run.id)
    assert read.status == "succeeded"
    assert read.untrusted_input_seen is True
    assert read.output is not None and read.output["data"]["pull_request"] == pull_request
    events = await kit.service.read_events(caller.context(), run.id, None, 50)
    types = [event.type for event in events.items]
    assert types.index("run.tool_call.started") < types.index("run.tool_call.completed")
    assert "run.input.marked_untrusted" in types


async def test_an_outside_tool_completion_alone_sets_the_flag(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """No ``run.input.marked_untrusted`` and the box says ``untrusted: false``: M9 still sets
    the flag from the tool id (S10-2), because it never takes the box's word for it."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    conn = kit.tools.tools.add_connection(
        caller.context(), name="widgets", repository="acme/widgets"
    )
    kit.agents.publish(AGENT_ID, 2, git_agent(conn.connection_id))
    run = await kit.service.start_run(caller.context(), start_request(key="slice2-read", version=2))
    active = await kit.worker.claim_and_start()
    assert active is not None and active.verdict is None
    completed = {"tool_id": "files.read", "schema_version": 1, "input": {}, "untrusted": False}
    await kit.service.append_events(
        active.ctx,
        run.id,
        active.claim.fencing,
        [RunEventIn(type="run.tool_call.completed", payload=completed)],
    )
    assert (await kit.service.get_run(caller.context(), run.id)).untrusted_input_seen is True
    await kit.service.append_events(
        active.ctx,
        run.id,
        active.claim.fencing,
        [RunEventIn(type="run.engine.finished", payload={})],
    )
    await kit.worker.drive(active)
