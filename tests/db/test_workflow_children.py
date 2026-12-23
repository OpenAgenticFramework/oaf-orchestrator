# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Child runs of workflow runs (oaf-orchestrator#10 slice 2b; contract M9 section 9 *Agent nodes*,
*Sub-workflows*, *Error workflows*; 0003w).

The interpreter parks an agent node, a sub-workflow or a failed run with ``start_run`` effects; the
lease holder starts each child in the transaction that stores the frontier
(``workflow_children.WorkflowChildren``). An awaited child is a ``child`` wait keyed by the
frontier's call; the run waits holding no box until A15 resolves every one, and the next claim
reads each child's end and output into the frontier.
"""

import asyncio
import uuid
from collections.abc import Callable, Iterator
from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m06_agents import AgentVersionRef
from oaf_kernel.contracts.m08_workflows import FrozenWorkflow, WorkflowVersionRef
from oaf_kernel.contracts.m09_orchestrator import (
    DefinitionRef,
    ParentLink,
    RunEventIn,
    StartRunRequest,
)
from oaf_kernel.db import scoped_transaction
from oaf_kernel.errors import ApiError

from oaf_orchestrator.engine.worker import ActiveRun
from oaf_orchestrator.interpreter.frontier import ChildCall, Effect, NodeActivation, Parked
from oaf_orchestrator.interpreter.store import interpreter_for, load_state, read_frozen
from oaf_orchestrator.workflow_children import WorkflowChildren, workflow_child_refs
from tests.db.support import AGENT_ID, Wiring, wiring
from tests.dbfixtures import Rows
from tests.fakes import (
    IMAGE_DIGEST,
    OLD_GENERATION_IMAGE,
    PROVIDER_ID,
    WORKFLOW_ID,
    frozen_agent,
    frozen_workflow,
)
from tests.interpreter.support import edge, node

CHILD_WF = "wf_" + "0" * 31 + "2"
ERROR_WF = "wf_" + "0" * 31 + "3"
UNPINNED = "agt_" + "0" * 31 + "9"
DRIVE_S = 60


@pytest.fixture
def links(su: psycopg.Connection) -> Iterator[Callable[[str], None]]:
    """A15 reads only tenants M1's copy marks active (``oaf.tenant_links``); removed after."""
    planted: list[uuid.UUID] = []

    def active(tenant_id: str) -> None:
        tenant = uuid.UUID(tenant_id.partition("_")[2])
        su.execute(
            "INSERT INTO oaf.tenant_links (tenant_id, state) VALUES (%s, 'active') "
            "ON CONFLICT (tenant_id) DO UPDATE SET state = EXCLUDED.state",
            (tenant,),
        )
        planted.append(tenant)

    yield active
    if planted:
        su.execute("DELETE FROM oaf.tenant_links WHERE tenant_id = ANY(%s)", (planted,))


def uid(run_id: str) -> uuid.UUID:
    return uuid.UUID(run_id.partition("_")[2])


def with_pins(frozen: FrozenWorkflow, **pins: Any) -> FrozenWorkflow:
    return frozen.model_copy(update=pins)


def start(key: str = "wf-children", items: list[dict[str, Any]] | None = None) -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(kind="workflow", id=WORKFLOW_ID, version=1),
        input={"items": items or [{"text": "one"}]},
        idempotency_key=key,
    )


def runs_of(su, parent: str) -> list[tuple]:
    return su.execute(
        "SELECT id, definition_kind, definition_id, awaited, status, parent_deadline IS NOT NULL, "
        "untrusted_input_seen, test, error_workflow_of, input "
        "FROM m09_orchestrator.runs WHERE parent_run_id = %s ORDER BY queued_at, id",
        (uid(parent),),
    ).fetchall()


def child_waits(su, parent: str) -> list[tuple]:
    return su.execute(
        "SELECT state, outcome, step_key FROM m09_orchestrator.waits "
        "WHERE run_id = %s AND kind = 'child' ORDER BY created_at, id",
        (uid(parent),),
    ).fetchall()


def row(su, run_id: str, columns: str) -> tuple:
    found = su.execute(
        f"SELECT {columns} FROM m09_orchestrator.runs WHERE id = %s", (uid(run_id),)
    ).fetchone()
    assert found is not None
    return tuple(found)


def events(su, run_id: str, type_: str) -> list[dict]:
    return [
        r[0]
        for r in su.execute(
            "SELECT payload FROM m09_orchestrator.run_events WHERE run_id = %s AND type = %s "
            "ORDER BY seq",
            (uid(run_id), type_),
        ).fetchall()
    ]


def as_run(raw: uuid.UUID) -> str:
    return "run_" + raw.hex


async def claim(kit: Wiring, run_id: str) -> ActiveRun:
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run_id, "not the run expected"
    return active


async def finish_agent(kit: Wiring, child: str, output: dict[str, Any] | None = None) -> None:
    """An agent child's box answers and finishes."""
    active = await claim(kit, child)
    produced = [] if output is None else [RunEventIn(type="run.output.produced", payload=output)]
    await kit.service.append_events(
        active.ctx,
        child,
        active.claim.fencing,
        [*produced, RunEventIn(type="run.engine.finished", payload={})],
    )
    await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)


async def fail_agent(kit: Wiring, child: str) -> None:
    active = await claim(kit, child)
    await kit.service.append_events(
        active.ctx,
        child,
        active.claim.fencing,
        [RunEventIn(type="run.engine.failed", payload={"code": "planted"})],
    )
    await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)


def agent_flow(
    on_error: str = "stop", slug: str = "agent.published", **settings: Any
) -> FrozenWorkflow:
    frozen = frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("ask", slug, on_error=on_error, **settings),
            node("end", "logic.merge", inputs=1),
        ],
        [edge("manual", "ask", task="item.text"), edge("ask", "end", "main", "in_1")],
    )
    return with_pins(frozen, agent_pins={"ask": AgentVersionRef(agent_id=AGENT_ID, version=1)})


@pytest.fixture
def kit(app_engine, worker_engine, rows: Rows, mint: str, links) -> tuple[Wiring, Any]:
    caller = rows.credential("session")
    links(caller.tenant_id)
    return wiring(app_engine, worker_engine), caller


async def test_agent_node_once_per_item_starts_one_child_per_item(kit, su) -> None:
    """One awaited child per item; the parent waits with no box and no claim until every child
    ended; its output items are exactly ``{answer, data, files, run}`` in item order."""
    wired, caller = kit
    wired.workflows.publish(agent_flow())
    run = await wired.service.start_run(
        caller.context(), start(items=[{"text": "one"}, {"text": "two"}])
    )
    parent = await claim(wired, run.id)
    assert parent.box_id is None  # an agent node is a platform step: no box
    await asyncio.wait_for(wired.worker.drive(parent), DRIVE_S)

    children = runs_of(su, run.id)
    assert [(c[1], c[2], c[3], c[4], c[5]) for c in children] == [
        ("agent", AGENT_ID, True, "queued", True),
        ("agent", AGENT_ID, True, "queued", True),
    ]
    assert [c[9] for c in children] == [{"message": "one"}, {"message": "two"}]
    waits = child_waits(su, run.id)
    assert [w[:2] for w in waits] == [("open", None), ("open", None)]
    assert len({w[2] for w in waits}) == 2  # keyed by the frontier's call, one per item
    assert row(su, run.id, "status, lease_owner, box_id") == ("waiting", None, None)
    [waiting] = events(su, run.id, "run.run.waiting")
    assert waiting["wait_kind"] == "child"
    assert [e["awaited"] for e in events(su, run.id, "run.child.started")] == [True, True]

    first, second = (as_run(c[0]) for c in children)
    await finish_agent(wired, first, {"output": {"answer": "1", "data": {"n": 1}}})
    await wired.worker.apply_deadlines()
    # One child ended: the parent resumes at once, delivers it to the step, and the step still
    # waits for the other, so the run waits again with no box.
    assert row(su, run.id, "status, status_reason") == ("queued", "resumed")
    between = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(between), DRIVE_S)
    assert row(su, run.id, "status, lease_owner, box_id") == ("waiting", None, None)
    assert row(su, run.id, "output") == (None,)
    await finish_agent(wired, second, {"output": {"answer": "2", "file_ids": ["fil_1"]}})
    await wired.worker.apply_deadlines()
    assert [w[:2] for w in child_waits(su, run.id)] == [
        ("resolved", "succeeded"),
        ("resolved", "succeeded"),
    ]
    assert row(su, run.id, "status, status_reason") == ("queued", "resumed")

    resumed = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(resumed), DRIVE_S)
    status, output = row(su, run.id, "status, output")
    assert status == "succeeded"
    assert output["items"] == [
        {"answer": "1", "data": {"n": 1}, "files": [], "run": first},
        {"answer": "2", "data": None, "files": [{"$file": "fil_1"}], "run": second},
    ]
    # Started once each: the resumed pass asked for no second child.
    assert len(runs_of(su, run.id)) == 2


async def test_agent_items_carry_their_source_through_a_stored_wait(kit, su) -> None:
    """``keep_source`` on (oaf-orchestrator#9): the run waits with its frontier in the database and
    is claimed again, and each answer still names the whole item it was asked about, link
    included, though the child was sent the text alone."""
    wired, caller = kit
    wired.workflows.publish(agent_flow(keep_source=True))
    given = [{"text": "one", "link": "https://x/1"}, {"text": "two", "link": "https://x/2"}]
    run = await wired.service.start_run(caller.context(), start(items=given))
    await asyncio.wait_for(wired.worker.drive(await claim(wired, run.id)), DRIVE_S)
    children = runs_of(su, run.id)
    assert [c[9] for c in children] == [{"message": "one"}, {"message": "two"}]
    for n, child in enumerate(children, start=1):
        await finish_agent(wired, as_run(child[0]), {"output": {"answer": str(n)}})
    await wired.worker.apply_deadlines()
    await asyncio.wait_for(wired.worker.drive(await claim(wired, run.id)), DRIVE_S)
    status, output = row(su, run.id, "status, output")
    assert status == "succeeded"
    assert [(i["answer"], i["source"]) for i in output["items"]] == [
        ("1", given[0]),
        ("2", given[1]),
    ]


async def test_child_failure_resolves_agent_node_as_failed_item(kit, su) -> None:
    wired, caller = kit
    wired.workflows.publish(agent_flow(on_error="continue"))
    run = await wired.service.start_run(caller.context(), start())
    parent = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(parent), DRIVE_S)
    [child] = runs_of(su, run.id)
    await fail_agent(wired, as_run(child[0]))
    await wired.worker.apply_deadlines()
    resumed = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(resumed), DRIVE_S)
    status, output = row(su, run.id, "status, output")
    assert status == "succeeded"
    [item] = output["items"]
    assert item["error"]["code"] == "run.child_failed" and item["error"]["item_index"] == 0


async def test_a_child_inherits_the_parents_flags(kit, su) -> None:
    """``untrusted_input_seen`` and ``test`` are inherited; the parent's deadline is the child's
    ceiling."""
    wired, caller = kit
    wired.workflows.publish(agent_flow())
    req = start().model_copy(update={"untrusted_input": True, "test": True})
    run = await wired.service.start_run(caller.context(), req)
    parent = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(parent), DRIVE_S)
    [child] = runs_of(su, run.id)
    assert (child[5], child[6], child[7]) == (True, True, True)
    (deadline,) = row(su, as_run(child[0]), "parent_deadline")
    (started, limit) = row(su, run.id, "started_at, max_run_time_s")
    assert (deadline - started).total_seconds() == pytest.approx(limit, abs=1)
    [marked] = events(su, as_run(child[0]), "run.input.marked_untrusted")
    assert marked == {"source": "parent"}


def quick_flow(
    pin: str | None = "0.3.0", on_error: str = "stop", *, error_workflow: bool = True
) -> FrozenWorkflow:
    """A workflow whose one agent node is an inline quick agent, with the engine version this
    frozen version pinned for it (P4S-39). ``pin=None`` is a version no box can start for."""
    frozen = frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node(
                "ask",
                "agent.quick",
                on_error=on_error,
                quick_agent={
                    "prompt": "Answer the task",
                    "model": {"provider_id": PROVIDER_ID, "model_name": "planted-model"},
                },
            ),
            node("end", "logic.merge", inputs=1),
        ],
        [edge("manual", "ask", task="item.text"), edge("ask", "end", "main", "in_1")],
    )
    # An error workflow is pinned so the **parent's** scope names a child ref: without one, the
    # assertion that the child's refs are empty would hold however they were built. It is left out
    # where the run is meant to fail, so that a failed run starts no child of any kind and
    # ``runs_of`` stays the assertion it reads as.
    return with_pins(
        frozen,
        quick_agent_engines={} if pin is None else {"ask": pin},
        **(
            {"error_workflow": WorkflowVersionRef(workflow_id=ERROR_WF, version=4)}
            if error_workflow
            else {}
        ),
    )


async def test_quick_agent_child_starts_on_the_engine_its_version_pinned(kit, su) -> None:
    """P4S-39: a quick agent's child is started from the parent's **own** frozen version -- there
    is no other module to pin it -- on the minimal-engine version that version recorded for that
    node, and its scope names the parent workflow version with **no** child refs, which is exactly
    what M08 admits it to read (and nothing else the parent pins)."""
    wired, caller = kit
    wired.workflows.publish(quick_flow())
    run = await wired.service.start_run(caller.context(), start())
    parent = await claim(wired, run.id)
    assert parent.box_id is None  # an agent node is a platform step: the parent holds no box
    await asyncio.wait_for(wired.worker.drive(parent), DRIVE_S)

    children = runs_of(su, run.id)
    assert [(c[1], c[2], c[3], c[4]) for c in children] == [
        ("quick_agent", WORKFLOW_ID, True, "queued")
    ]
    child = as_run(children[0][0])
    # The engine is the pin, never the newest the release ships.
    assert row(su, child, "engine_id, engine_version") == ("minimal", "0.3.0")
    assert row(su, child, "kind, definition_version, node_id") == ("agent", 1, "ask")
    assert row(su, child, "long_lived, thread_id") == (False, None)  # P4S-10: no memory, no thread
    # The scope M01 was asked to record, not the stand-in row the fixture plants for A13 (which
    # carries a literal ``version_ref`` and no refs, so reading the table would measure the prop).
    scope = wired.identity.scopes[child]
    # ``workflow:``, not ``quick_agent:``: M08 compares a read against the parent version's
    # reference, and this repository already records that spelling for a workflow run
    # (``test_alert_start``).
    assert scope.version_ref == f"workflow:{WORKFLOW_ID}:1"
    assert scope.providers == frozenset({PROVIDER_ID})  # R22, or it reaches no provider at all
    assert scope.bound_connection_ids == frozenset()
    # The child inherits none of the parent's refs. The parent has one, which is what makes this
    # assertion able to fail: an implementation that passed the parent's refs down would show it.
    assert scope.child_refs == frozenset()
    assert wired.identity.scopes[run.id].child_refs == {f"workflow:{ERROR_WF}:4", ERROR_WF}


async def test_quick_agent_child_refused_when_its_node_has_no_engine_pin(kit, su) -> None:
    """A quick node with no entry in ``quick_agent_engines`` is a version no box can start for, so
    the child is refused and its item fails through ``on_error`` -- never started on whatever
    version the release happens to ship now, which is the whole point of pinning it."""
    wired, caller = kit
    wired.workflows.publish(quick_flow(pin=None, error_workflow=False))
    run = await wired.service.start_run(caller.context(), start())
    parent = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(parent), DRIVE_S)
    assert runs_of(su, run.id) == []
    assert row(su, run.id, "status, status_reason") == ("failed", "run.child_not_pinned")


#: The quick node's engine pin in the runs below: the version the worker's own descriptor names
#: (``tests.fakes.descriptor``), so a box can be started for it.
RUNNABLE_PIN = "1"
QUICK_SNAPSHOT = "wfs_" + "4" * 32


async def run_quick_child(kit: Wiring, su: Any, child: str, answer: str) -> ActiveRun:
    """Claim the quick child (which builds and starts its box), let its engine name the node's
    model in ``run.llm_call.started`` and answer, and drive it to its end."""
    active = await claim(kit, child)
    # Before the fix the claim ended the run here: its definition was read from M06, which has no
    # such agent, so no box was started.
    started = [s.run_id for s in kit.runner.specs]
    assert child in started, row(su, child, "status, status_reason")
    assert_quick_box(kit, child)
    # The node's model is the only one it may name: another is refused, and nothing is stored.
    with pytest.raises(ApiError) as refused:
        await kit.service.append_events(
            active.ctx,
            child,
            active.claim.fencing,
            [
                RunEventIn(
                    type="run.llm_call.started",
                    payload={"provider": PROVIDER_ID, "requested_model": "other-model", "step": 1},
                )
            ],
        )
    assert refused.value.code == "request.validation"
    await kit.service.append_events(
        active.ctx,
        child,
        active.claim.fencing,
        [
            RunEventIn(
                type="run.llm_call.started",
                payload={"provider": PROVIDER_ID, "requested_model": "planted-model", "step": 1},
            ),
            RunEventIn(type="run.output.produced", payload={"output": {"answer": answer}}),
            RunEventIn(type="run.engine.finished", payload={}),
        ],
    )
    await asyncio.wait_for(kit.worker.drive(active), DRIVE_S)
    return active


def assert_quick_box(kit: Wiring, child: str) -> None:
    """The child's box is the node's inline agent: its prompt, its model, the engine version the
    node was pinned to, the item's message, and no tools."""
    [spec] = [s for s in kit.runner.specs if s.run_id == child]
    assert spec.kind == "agent"
    assert spec.packages == []
    assert spec.engine_spec is not None
    definition = spec.engine_spec["definition"]
    assert definition["configuration"]["prompt"] == "Answer the task"
    assert definition["model"]["model"] == {
        "provider_id": PROVIDER_ID,
        "model_name": "planted-model",
    }
    assert (definition["engine_id"], definition["engine_version"]) == ("minimal", RUNNABLE_PIN)
    assert list(definition["tools"]) == []
    assert spec.engine_spec["task_input"] == {"message": "one"}
    assert [r.provider_id for r in spec.routes] == [PROVIDER_ID]


async def test_a_quick_agent_step_runs_on_its_nodes_prompt_and_model(kit, su) -> None:
    """OpenAgenticFramework#741: an inline step's child is claimed, given a box built from its own
    node (never an M06 agent: M06 has none, and answered ``agent.version_not_found``), may name its
    node's model, and its answer is the step's output item."""
    wired, caller = kit
    wired.workflows.publish(quick_flow(pin=RUNNABLE_PIN))
    run = await wired.service.start_run(caller.context(), start())
    parent = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(parent), DRIVE_S)
    [child_row] = runs_of(su, run.id)
    child = as_run(child_row[0])

    active = await run_quick_child(wired, su, child, "AI")

    # ``getRunPins`` for the child's own credential: its definition, and no package (it has no
    # tools). Not reached through the box start above, since the runner asks only for a box that
    # mounts packages.
    pins = await wired.service.get_run_pins(active.ctx, child)
    assert (pins.definition.kind, pins.definition.node_id, pins.packages) == (
        "quick_agent",
        "ask",
        [],
    )
    assert row(su, child, "status, status_reason") == ("succeeded", None)
    [started] = events(su, child, "run.llm_call.started")
    assert started["requested_model"] == "planted-model"
    assert not [c for c in wired.log.calls if c[0] == "m06" and WORKFLOW_ID in (c[2] or "")]
    await wired.worker.apply_deadlines()
    resumed = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(resumed), DRIVE_S)
    status, output = row(su, run.id, "status, output")
    assert status == "succeeded"
    assert [item["answer"] for item in output["items"]] == ["AI"]


async def test_a_workflow_tests_quick_agent_step_runs_from_its_snapshot(kit, su) -> None:
    """The tester's case: a quick step of a workflow **test** run. Its child reads its node from
    the run's test snapshot in M08, never M06's ``get_test_snapshot`` with the workflow's
    snapshot id."""
    wired, caller = kit
    wired.workflows.snapshots[QUICK_SNAPSHOT] = quick_flow(pin=RUNNABLE_PIN).model_copy(
        update={"version": None, "test_snapshot_id": QUICK_SNAPSHOT}
    )
    req = StartRunRequest(
        definition=DefinitionRef(kind="workflow", id=WORKFLOW_ID, test_snapshot_id=QUICK_SNAPSHOT),
        input={"items": [{"text": "one"}]},
        idempotency_key="wf-quick-test",
        test=True,
    )
    run = await wired.service.start_run(caller.context(), req)
    parent = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(parent), DRIVE_S)
    [child_row] = runs_of(su, run.id)
    child = as_run(child_row[0])
    assert row(su, child, "definition_kind, test_snapshot_id IS NOT NULL") == ("quick_agent", True)

    await run_quick_child(wired, su, child, "Security")

    assert row(su, child, "status, status_reason") == ("succeeded", None)
    assert ("m06", "get_test_snapshot", QUICK_SNAPSHOT) not in wired.log.calls
    assert ("m08", "get_test_snapshot", QUICK_SNAPSHOT) in wired.log.calls


def called_flow() -> FrozenWorkflow:
    """A child workflow: its ``trigger.workflow`` passes the parent's items to the end; its
    manual trigger leads to a ``logic.stop_error``, so a run entered there would fail."""
    return frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("called", "trigger.workflow"),
            node("boom", "logic.stop_error", message="'entered at the wrong trigger'"),
            node("end", "logic.merge", inputs=1),
        ],
        [edge("manual", "boom"), edge("called", "end", "main", "in_1")],
        workflow_id=CHILD_WF,
    )


def sub_flow(awaited: bool) -> FrozenWorkflow:
    frozen = frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("sub", "logic.subworkflow", mode="all_items", awaited=awaited),
            node("end", "logic.merge", inputs=1),
        ],
        [edge("manual", "sub"), edge("sub", "end", "main", "in_1")],
    )
    return with_pins(
        frozen, workflow_pins={"sub": WorkflowVersionRef(workflow_id=CHILD_WF, version=1)}
    )


async def test_awaited_subworkflow_output_becomes_items(kit, su) -> None:
    wired, caller = kit
    wired.workflows.publish(sub_flow(awaited=True))
    wired.workflows.publish(called_flow())
    run = await wired.service.start_run(caller.context(), start(items=[{"n": 1}, {"n": 2}]))
    parent = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(parent), DRIVE_S)
    [child] = runs_of(su, run.id)
    assert (child[1], child[2], child[3], child[9]) == (
        "workflow",
        CHILD_WF,
        True,
        {"items": [{"n": 1}, {"n": 2}]},
    )
    assert row(su, run.id, "status") == ("waiting",)
    # The child runs its own pinned version, entered at its trigger.workflow node.
    sub = await claim(wired, as_run(child[0]))
    await asyncio.wait_for(wired.worker.drive(sub), DRIVE_S)
    assert row(su, as_run(child[0]), "status, output") == (
        "succeeded",
        {"items": [{"n": 1}, {"n": 2}]},
    )
    await wired.worker.apply_deadlines()
    resumed = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(resumed), DRIVE_S)
    assert row(su, run.id, "status, output") == ("succeeded", {"items": [{"n": 1}, {"n": 2}]})


async def test_detached_subworkflow_returns_run_id_at_once(kit, su) -> None:
    wired, caller = kit
    wired.workflows.publish(sub_flow(awaited=False))
    wired.workflows.publish(called_flow())
    run = await wired.service.start_run(caller.context(), start(items=[{"n": 1}]))
    parent = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(parent), DRIVE_S)
    [child] = runs_of(su, run.id)
    assert (child[3], child[4]) == (False, "queued")
    assert child_waits(su, run.id) == []
    # Done in the same pass, before the child ever ran.
    assert row(su, run.id, "status, output") == (
        "succeeded",
        {"items": [{"run": as_run(child[0])}]},
    )
    [started] = events(su, run.id, "run.child.started")
    assert started == {"run_id": run.id, "child_run_id": as_run(child[0]), "awaited": False}


def failing_flow(workflow_id: str = WORKFLOW_ID, error_workflow: bool = True) -> FrozenWorkflow:
    frozen = frozen_workflow(
        [node("manual", "trigger.manual"), node("boom", "logic.stop_error", message="'planted'")],
        [edge("manual", "boom")],
        workflow_id=workflow_id,
    )
    if not error_workflow:
        return frozen
    return with_pins(frozen, error_workflow=WorkflowVersionRef(workflow_id=ERROR_WF, version=1))


async def test_error_workflow_started_detached_on_failure(kit, su) -> None:
    """A failed run starts its pinned error workflow, detached, with the failure as its input. Its
    ceiling is the failed run's deadline, and its own failure starts nothing (G13)."""
    wired, caller = kit
    wired.workflows.publish(failing_flow())
    # The error workflow fails too, and pins itself as its error workflow: G13 says it stops.
    wired.workflows.publish(
        with_pins(
            failing_flow(ERROR_WF, error_workflow=False),
            error_workflow=WorkflowVersionRef(workflow_id=ERROR_WF, version=1),
        )
    )
    run = await wired.service.start_run(caller.context(), start())
    failed = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(failed), DRIVE_S)
    assert row(su, run.id, "status") == ("failed",)
    [error_run] = runs_of(su, run.id)
    (child_id, kind, wf, awaited, status, ceiling, _, test, of, inp) = error_run
    assert (kind, wf, awaited, status, ceiling, test) == (
        "workflow",
        ERROR_WF,
        False,
        "queued",
        True,
        False,
    )
    assert of == uid(run.id)
    (ceiling_at,) = row(su, as_run(child_id), "parent_deadline")
    (started, limit) = row(su, run.id, "started_at, max_run_time_s")
    assert (ceiling_at - started).total_seconds() == pytest.approx(limit, abs=1)
    assert inp["failed_run_id"] == run.id and inp["workflow_id"] == WORKFLOW_ID
    assert inp["version"] == 1 and inp["node_id"] == "boom"

    own = await claim(wired, as_run(child_id))
    await asyncio.wait_for(wired.worker.drive(own), DRIVE_S)
    assert row(su, as_run(child_id), "status") == ("failed",)
    assert runs_of(su, as_run(child_id)) == []  # no further error workflow


async def test_no_run_below_an_error_workflow_starts_another(kit, su) -> None:
    """G13 at depth 1: a sub-workflow the error workflow starts inherits its lineage
    (``error_workflow_of``) and a ceiling no later than its parent's, so its failure starts no
    second error workflow, though its own version pins one."""
    wired, caller = kit
    wired.workflows.publish(failing_flow())
    reporter = frozen_workflow(
        [
            node("called", "trigger.workflow"),
            node("sub", "logic.subworkflow", mode="all_items", awaited=True),
            node("end", "logic.merge", inputs=1),
        ],
        [edge("called", "sub"), edge("sub", "end", "main", "in_1")],
        workflow_id=ERROR_WF,
    )
    wired.workflows.publish(
        with_pins(
            reporter, workflow_pins={"sub": WorkflowVersionRef(workflow_id=CHILD_WF, version=1)}
        )
    )
    below = frozen_workflow(
        [node("called", "trigger.workflow"), node("boom", "logic.stop_error", message="'below'")],
        [edge("called", "boom")],
        workflow_id=CHILD_WF,
    )
    wired.workflows.publish(
        with_pins(below, error_workflow=WorkflowVersionRef(workflow_id=ERROR_WF, version=1))
    )
    run = await wired.service.start_run(caller.context(), start())
    failed = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(failed), DRIVE_S)
    [error_run] = runs_of(su, run.id)
    reporting = as_run(error_run[0])
    active = await claim(wired, reporting)
    await asyncio.wait_for(wired.worker.drive(active), DRIVE_S)
    [sub] = runs_of(su, reporting)
    assert sub[8] == uid(run.id)  # the lineage: the run the error workflow reports on
    (sub_ceiling,) = row(su, as_run(sub[0]), "parent_deadline")
    (reporter_ceiling,) = row(su, reporting, "parent_deadline")
    assert sub_ceiling <= reporter_ceiling
    child = await claim(wired, as_run(sub[0]))
    await asyncio.wait_for(wired.worker.drive(child), DRIVE_S)
    assert row(su, as_run(sub[0]), "status") == ("failed",)
    assert runs_of(su, as_run(sub[0])) == []  # no second error workflow


async def test_a_child_result_resumes_its_parent_while_another_wait_is_open(kit, su) -> None:
    """One branch waits on an agent child, the other on an event. The child's end resumes the
    parent at once: its branch completes, and the run waits again for the event."""
    wired, caller = kit
    frozen = frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("ask", "agent.published"),
            node("got", "logic.merge", inputs=1),
            node("paid", "logic.wait", mode="all_items", event_key="order-42"),
            node("end", "logic.merge", inputs=1),
        ],
        [
            edge("manual", "ask", task="item.text"),
            edge("ask", "got", "main", "in_1"),
            edge("manual", "paid"),
            edge("paid", "end", "main", "in_1"),
        ],
    )
    wired.workflows.publish(
        with_pins(frozen, agent_pins={"ask": AgentVersionRef(agent_id=AGENT_ID, version=1)})
    )
    person = caller.context()
    run = await wired.service.start_run(person, start())
    parent = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(parent), DRIVE_S)
    assert row(su, run.id, "status") == ("waiting",)
    [child] = runs_of(su, run.id)
    await finish_agent(wired, as_run(child[0]), {"output": {"answer": "done"}})
    await wired.worker.apply_deadlines()
    # Resumed although the event wait is still open.
    assert row(su, run.id, "status, status_reason") == ("queued", "resumed")
    resumed = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(resumed), DRIVE_S)
    assert "ask" in [e["node_id"] for e in events(su, run.id, "run.step.succeeded")]
    assert row(su, run.id, "status, lease_owner") == ("waiting", None)
    await wired.service.send_input(person, run.id, {"paid": True}, event_key="order-42")
    last = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(last), DRIVE_S)
    assert row(su, run.id, "status") == ("succeeded",)


async def test_effects_left_at_the_round_cap_are_performed_by_another_pass(
    kit, su, monkeypatch
) -> None:
    """Three detached sub-workflows in a row, each started only once the one before completes.
    With one round per commit, the claim runs further passes until none is left, rather than
    saving the frontier with a start still pending and stalling."""
    monkeypatch.setattr("oaf_orchestrator.interpreter.store._EFFECT_ROUNDS", 1)
    wired, caller = kit
    frozen = frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("s1", "logic.subworkflow", mode="all_items", awaited=False),
            node("s2", "logic.subworkflow", mode="all_items", awaited=False),
            node("s3", "logic.subworkflow", mode="all_items", awaited=False),
            node("end", "logic.merge", inputs=1),
        ],
        [
            edge("manual", "s1"),
            edge("s1", "s2"),
            edge("s2", "s3"),
            edge("s3", "end", "main", "in_1"),
        ],
    )
    pin = WorkflowVersionRef(workflow_id=CHILD_WF, version=1)
    wired.workflows.publish(with_pins(frozen, workflow_pins={"s1": pin, "s2": pin, "s3": pin}))
    wired.workflows.publish(called_flow())
    run = await wired.service.start_run(caller.context(), start(items=[{"n": 1}]))
    parent = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(parent), DRIVE_S)
    assert row(su, run.id, "status") == ("succeeded",)
    assert len(runs_of(su, run.id)) == 3
    (pc,) = row(su, run.id, "program_counter")
    assert pc["effects"] == []


async def test_a_test_run_starts_no_error_workflow(kit, su) -> None:
    wired, caller = kit
    wired.workflows.publish(failing_flow())
    run = await wired.service.start_run(caller.context(), start().model_copy(update={"test": True}))
    failed = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(failed), DRIVE_S)
    assert row(su, run.id, "status") == ("failed",)
    assert runs_of(su, run.id) == []


async def test_only_what_the_frozen_version_pins_is_started(kit, su, worker_engine) -> None:
    """The lease holder starts only the version the run's frozen graph pins for that node: a
    frontier asking for any other agent, or for a pinned agent under another node, starts
    nothing and fails the item with ``run.child_not_pinned``."""
    wired, caller = kit
    wired.agents.publish(UNPINNED, 1, frozen_agent())
    # A box step keeps the run running, its claim live, while the planted frontier is performed.
    frozen = frozen_workflow(
        [node("manual", "trigger.manual"), node("hold", "data.set", fields={"at": "'x'"})],
        [edge("manual", "hold")],
    )
    wired.workflows.publish(
        with_pins(frozen, agent_pins={"ask": AgentVersionRef(agent_id=AGENT_ID, version=1)})
    )
    run = await wired.service.start_run(caller.context(), start())
    active = await claim(wired, run.id)
    assert active.box_id is not None and row(su, run.id, "status") == ("running",)
    children = WorkflowChildren(
        identity=wired.identity,
        agents=wired.agents,
        workflows=wired.workflows,
        threads=wired.threads,
        default_run_time_s=600,
    )

    def asking(agent: str, node_id: str, key: str) -> tuple[Parked, Effect]:
        request = StartRunRequest(
            definition=DefinitionRef(kind="agent", id=agent, version=1),
            input={"message": "x"},
            parent=ParentLink(run_id=run.id, awaited=True, node_id=node_id),
            idempotency_key=key,
        ).model_dump(mode="json")
        activation = NodeActivation(step_id=f"s-{key}", node_id="hold", attempt=1, items=[{}])
        call = ChildCall(key=key, item_index=0, request=request)
        parked = Parked(activation=activation, kind="children", children=[call])
        return parked, Effect(
            kind="start_run", key=key, step_id=activation.step_id, request=request
        )

    async with scoped_transaction(worker_engine, active.ctx) as conn:
        state = await load_state(conn, run.id)
        graph = await read_frozen(wired.workflows, active.ctx, state)
        interp = interpreter_for(graph, state)
        planted = [asking(UNPINNED, "ask", "k1"), asking(AGENT_ID, "other", "k2")]
        interp.frontier.parked.extend(p for p, _ in planted)
        interp.frontier.effects.extend(e for _, e in planted)
        assert await children.perform(conn, active.ctx, run.id, interp)
        assert [c.refused for p, _ in planted for c in p.children] == [
            "run.child_not_pinned",
            "run.child_not_pinned",
        ]
        assert not [e for e in interp.frontier.effects if e.kind == "start_run"]
    assert runs_of(su, run.id) == []
    assert child_waits(su, run.id) == []
    await wired.worker._stop_heartbeat(active)


def test_a_workflow_scope_names_every_pinned_child() -> None:
    """M01 admits a workflow run's ``authorize`` and ``get_frozen`` for a child only through its
    scope's ``child_refs``: every pin, by reference and by id, and nothing else."""
    frozen = with_pins(
        frozen_workflow([node("manual", "trigger.manual")], []),
        agent_pins={"a": AgentVersionRef(agent_id=AGENT_ID, version=2)},
        workflow_pins={"s": WorkflowVersionRef(workflow_id=CHILD_WF, version=3)},
        error_workflow=WorkflowVersionRef(workflow_id=ERROR_WF, version=4),
    )
    assert workflow_child_refs(frozen) == {
        f"agent:{AGENT_ID}:2",
        AGENT_ID,
        f"workflow:{CHILD_WF}:3",
        CHILD_WF,
        f"workflow:{ERROR_WF}:4",
        ERROR_WF,
    }
    assert workflow_child_refs(frozen_workflow([node("manual", "trigger.manual")], [])) == set()


GEN_OLD = "sha256:" + "a" * 64
GEN_NEW = "sha256:" + "b" * 64


async def test_an_agent_step_child_inherits_the_workflow_runs_generation(kit, su) -> None:
    """OpenAgenticFramework#34 point 1: the child of an agent step takes its own frozen version's
    generation, else the parent run's -- here the agent version records none, so the child runs on
    the workflow version's generation and starts that generation's image, not the file's."""
    wired, caller = kit
    wired.generations.record(GEN_OLD, OLD_GENERATION_IMAGE, current=False)
    wired.generations.record(GEN_NEW, IMAGE_DIGEST)
    wired.workflows.publish(agent_flow().model_copy(update={"release_generation": GEN_OLD}))
    run = await wired.service.start_run(caller.context(), start(items=[{"text": "one"}]))
    parent = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(parent), DRIVE_S)

    [child] = runs_of(su, run.id)
    child_id = as_run(child[0])
    assert row(su, child_id, "release_generation") == (GEN_OLD,)
    assert [
        e["release_generation"] for e in events(su, child_id, "run.run.generation_assigned")
    ] == [GEN_OLD]
    await claim(wired, child_id)
    assert wired.runner.specs[-1].image == OLD_GENERATION_IMAGE


async def test_an_agent_step_child_takes_its_own_versions_generation_first(kit, su) -> None:
    wired, caller = kit
    wired.generations.record(GEN_OLD, OLD_GENERATION_IMAGE, current=False)
    wired.generations.record(GEN_NEW, IMAGE_DIGEST)
    wired.agents.publish(
        AGENT_ID, 1, frozen_agent().model_copy(update={"release_generation": GEN_NEW})
    )
    wired.workflows.publish(agent_flow().model_copy(update={"release_generation": GEN_OLD}))
    run = await wired.service.start_run(caller.context(), start(items=[{"text": "one"}]))
    parent = await claim(wired, run.id)
    await asyncio.wait_for(wired.worker.drive(parent), DRIVE_S)

    [child] = runs_of(su, run.id)
    assert row(su, as_run(child[0]), "release_generation") == (GEN_NEW,)
