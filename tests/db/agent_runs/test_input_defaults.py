# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""An agent run's input takes its declared defaults, at every start (M09 *Amendments (2026-11-28,
OpenAgenticFramework#601)*; ``agent_runs/input_check.py``).

One agent declares an ``input_schema`` that **requires** ``topic`` and gives it the default
``"the feed"``. On every path that starts an agent run, an input with no ``topic`` (an empty Run
click, a schedule, a workflow item that maps only ``message``) now starts, and the run row stores
the filled input, so the run shows which value it used. Without the fill each of these starts is
refused, which is what ``test_input_schema.py`` measures with no default, so these pass only
because the default was applied before the check.
"""

import asyncio
from typing import Any

import pytest
from oaf_kernel.contracts.m06_agents import FrozenAgent
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, ParentLink, StartRunRequest
from oaf_kernel.contracts.m11_triggers import TriggerTarget
from oaf_kernel.ids import new_id

from tests.db.support import AGENT_ID, start_request, wiring
from tests.db.test_children import CHILD_ID, Tree
from tests.db.test_triggered import (  # noqa: F401  (``_bound_target`` is a fixture)
    TRIGGER,
    _bound_target,
    firing_credential,
    job,
    limits,
)
from tests.db.test_workflow_children import agent_flow, claim, runs_of
from tests.db.test_workflow_children import start as workflow_start
from tests.dbfixtures import Rows
from tests.fakes import frozen_agent

SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "topic": {"type": "string", "default": "the feed"},
        "message": {"type": "string"},
    },
    "required": ["topic"],
}


def declaring() -> FrozenAgent:
    return frozen_agent().model_copy(update={"input_schema": SCHEMA})


def newest_input(su: Any) -> Any:
    found = su.execute(
        "SELECT input FROM m09_orchestrator.runs ORDER BY queued_at DESC, id DESC LIMIT 1"
    ).fetchone()
    assert found is not None
    return found[0]


async def _startrun(app_engine: Any, worker_engine: Any, rows: Rows, su: Any) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, 1, declaring())
    req = start_request(key="empty").model_copy(update={"input": {}})
    await kit.service.start_run(caller.context(), req)
    assert newest_input(su) == {"topic": "the feed"}
    # A value that is sent is never replaced, even an empty one.
    req = start_request(key="given").model_copy(update={"input": {"topic": ""}})
    await kit.service.start_run(caller.context(), req)
    assert newest_input(su) == {"topic": ""}


async def _test_run(app_engine: Any, worker_engine: Any, rows: Rows, su: Any) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, 1, frozen_agent())
    snapshot = kit.agents.freeze("snp_" + "7" * 32, declaring())
    definition = DefinitionRef(kind="agent", id=AGENT_ID, version=None, test_snapshot_id=snapshot)
    req = StartRunRequest(definition=definition, input={}, test=True, idempotency_key="t")
    await kit.service.start_run(caller.context(), req)
    assert newest_input(su) == {"topic": "the feed"}


async def _child(tree: Tree) -> None:
    tree.kit.agents.publish(CHILD_ID, 1, declaring())
    parent = await tree.parent()
    req = StartRunRequest(
        definition=DefinitionRef(kind="agent", id=CHILD_ID, version=1),
        input={"message": "go"},
        idempotency_key="c-defaults",
        parent=ParentLink(run_id=parent.run_id, awaited=False),
    )
    await tree.service.start_run(parent.ctx, req)
    assert newest_input(tree.su) == {"message": "go", "topic": "the feed"}
    await tree.kit.worker._stop_heartbeat(parent)


async def _workflow_node(
    app_engine: Any, worker_engine: Any, rows: Rows, su: Any, links: Any
) -> None:
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, 1, declaring())
    kit.workflows.publish(agent_flow())
    run = await kit.service.start_run(caller.context(), workflow_start(items=[{"text": "one"}]))
    parent = await claim(kit, run.id)
    await asyncio.wait_for(kit.worker.drive(parent), 60)
    [child] = runs_of(su, run.id)
    stored = child[-1]
    assert stored["topic"] == "the feed" and "message" in stored


async def _triggered(app_engine: Any, worker_engine: Any, rows: Rows, su: Any) -> None:
    agent = "agt_" + "8" * 32
    pin = TriggerTarget(kind="agent", id=agent, version=1)
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(agent, 1, declaring())
    cred = firing_credential(rows, target=pin)
    await kit.service.start_triggered_run(
        job(cred), TRIGGER, "f1", {}, limits(), new_id("run"), pin, None
    )
    assert newest_input(su) == {"topic": "the feed"}


@pytest.mark.parametrize("path", ["startRun", "test_run", "child", "workflow_node", "triggered"])
async def test_an_agent_run_input_is_filled_with_defaults_before_the_check_and_stored(
    path: str, request: pytest.FixtureRequest, app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Section 7, parametrised over every start path (module docstring)."""
    if path == "startRun":
        await _startrun(app_engine, worker_engine, rows, su)
    elif path == "test_run":
        await _test_run(app_engine, worker_engine, rows, su)
    elif path == "child":
        await _child(request.getfixturevalue("tree"))
    elif path == "workflow_node":
        await _workflow_node(app_engine, worker_engine, rows, su, request.getfixturevalue("links"))
    else:
        request.getfixturevalue("_bound_target")
        await _triggered(app_engine, worker_engine, rows, su)
