# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A quick agent's definition is its own workflow node, read from M08 (OpenAgenticFramework#741).

On the beta tester every inline (``agent.quick``) step failed at its child's start with
``agent.version_not_found``: the worker read the child's definition from M06, with the workflow's
id and its test snapshot, and M06 has no such agent. A quick agent has no M06 row (P4S-10); its
definition is the node of the run's own pinned graph, read from M08 with the child's credential.
"""

from typing import Any

import pytest
from oaf_kernel.contracts.m06_agents import FrozenAgent
from oaf_kernel.contracts.m08_workflows import FrozenWorkflow
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef
from oaf_kernel.errors import ApiError

from oaf_orchestrator.agent_runs.quick_agent import read_quick_agent
from tests.fakes import PROVIDER_ID, WORKFLOW_ID, CallLog, StubWorkflows
from tests.fakes import frozen_workflow as planted_workflow
from tests.interpreter.support import edge, node
from tests.support import run_context_for

SNAPSHOT = "wfs_" + "5" * 32
CHILD = "run_" + "7" * 32
PROMPT = "Reply with one topic: AI, Security, Hardware, Business or Other."


def quick_graph(
    *, pin: str | None = "0.4.0", version: int | None = 3, snapshot: str | None = None, **quick: Any
) -> FrozenWorkflow:
    frozen = planted_workflow(
        [
            node("watch", "trigger.manual"),
            node(
                "classify",
                "agent.quick",
                quick_agent={
                    "prompt": PROMPT,
                    "model": {"provider_id": PROVIDER_ID, "model_name": "planted-model"},
                    **quick,
                },
            ),
            node("other", "data.set", fields={"fields": {"x": "1"}}),
        ],
        [edge("watch", "classify", task="item.text"), edge("classify", "other")],
        version=version,
        test_snapshot_id=snapshot,
    )
    return frozen.model_copy(
        update={"quick_agent_engines": {} if pin is None else {"classify": pin}}
    )


def quick_ref(
    *, version: int | None = None, snapshot: str | None = None, node_id: str = "classify"
):
    return DefinitionRef(
        kind="quick_agent",
        id=WORKFLOW_ID,
        version=version,
        test_snapshot_id=snapshot,
        node_id=node_id,
    )


async def test_a_test_runs_quick_agent_is_its_snapshots_node_never_an_m06_agent() -> None:
    """The tester's case: a quick child of a workflow **test** run. Its definition is the node of
    the run's test snapshot, read from M08, with its prompt, its model and the engine version the
    snapshot pinned for that node; M06 is never asked."""
    log = CallLog()
    workflows = StubWorkflows(log=log)
    workflows.snapshots[SNAPSHOT] = quick_graph(version=None, snapshot=SNAPSHOT)

    frozen = await read_quick_agent(workflows, run_context_for(CHILD), quick_ref(snapshot=SNAPSHOT))

    assert isinstance(frozen, FrozenAgent)
    assert frozen.configuration.prompt == PROMPT
    assert (frozen.model.model.provider_id, frozen.model.model.model_name) == (
        PROVIDER_ID,
        "planted-model",
    )
    assert frozen.model.provider_ids == frozenset({PROVIDER_ID})
    assert (frozen.engine_id, frozen.engine_version) == ("minimal", "0.4.0")
    # P4S-10: an inline agent has no tools, no memory and no thread.
    assert frozen.tools == ()
    assert (frozen.memory.conversation, frozen.memory.notes) == (False, False)
    assert frozen.long_lived is False
    assert log.calls == [("m08", "get_test_snapshot", SNAPSHOT)]


async def test_a_published_runs_quick_agent_is_its_versions_node() -> None:
    log = CallLog()
    workflows = StubWorkflows(log=log)
    workflows.publish(quick_graph(version=3, settings={"max_steps": 4}))

    frozen = await read_quick_agent(workflows, run_context_for(CHILD), quick_ref(version=3))

    assert frozen.configuration.prompt == PROMPT
    assert frozen.engine_settings.model_dump() == {"max_steps": 4}
    assert log.calls == [("m08", "get_frozen", f"{WORKFLOW_ID}:3")]


@pytest.mark.parametrize(
    ("graph", "ref", "reason"),
    [
        # The node it names is not a quick agent of that graph.
        (quick_graph(), quick_ref(version=3, node_id="other"), "quick_agent_node_missing"),
        (quick_graph(), quick_ref(version=3, node_id="absent"), "quick_agent_node_missing"),
        # A quick node its version pinned no engine for: no box can be built for it.
        (quick_graph(pin=None), quick_ref(version=3), "quick_agent_engine_unpinned"),
        # A node whose settings are not a QuickAgent (publish admits none; a stored one fails).
        (quick_graph(output_schema={}), quick_ref(version=3), "quick_agent_invalid"),
    ],
)
async def test_a_quick_agent_its_graph_does_not_pin_is_refused(
    graph: FrozenWorkflow, ref: DefinitionRef, reason: str
) -> None:
    workflows = StubWorkflows()
    workflows.publish(graph)
    with pytest.raises(ApiError) as refused:
        await read_quick_agent(workflows, run_context_for(CHILD), ref)
    assert (refused.value.code, refused.value.details) == (
        "run.child_not_pinned",
        {"reason": reason},
    )
