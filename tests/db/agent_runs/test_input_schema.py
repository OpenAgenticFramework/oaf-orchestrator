# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The input of an agent run, checked at every start (M09 *Amendments (2026-11-27,
OpenAgenticFramework#593)*; ``agent_runs/input_check.py``).

One agent declares an ``input_schema`` that needs ``topic``. Every path that starts an agent run --
a person's ``startRun``, a test run of a snapshot, a child start, a workflow agent node and a
triggered start -- refuses an input that misses it with ``request.validation`` naming the errors,
and inserts **no** run. The control on each path is the same start with an input that meets it.
An agent with no schema starts with no input at all.
"""

import asyncio
import uuid
from collections.abc import Awaitable
from typing import Any

import pytest
from oaf_kernel.contracts.m06_agents import AgentVersionRef, FrozenAgent
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, ParentLink, StartRunRequest
from oaf_kernel.contracts.m11_triggers import TriggerTarget
from oaf_kernel.errors import ApiError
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
from tests.db.test_workflow_children import agent_flow, claim, events, row, runs_of, with_pins
from tests.db.test_workflow_children import start as workflow_start
from tests.dbfixtures import Rows
from tests.fakes import frozen_agent, frozen_workflow
from tests.interpreter.support import edge, node

SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {"topic": {"type": "string"}},
    "required": ["topic"],
}
GOOD = {"topic": "the feed"}
BAD = {"message": "hello"}


def declaring() -> FrozenAgent:
    return frozen_agent().model_copy(update={"input_schema": SCHEMA})


def run_count(su: Any) -> int:
    found = su.execute("SELECT count(*) FROM m09_orchestrator.runs").fetchone()
    assert found is not None
    return int(found[0])


async def refused(start: Awaitable[Any]) -> ApiError:
    with pytest.raises(ApiError) as caught:
        await start
    return caught.value


def assert_names_topic(error: ApiError) -> None:
    assert (error.code, error.status, error.details["field"]) == (
        "request.validation",
        400,
        "input",
    )
    [only] = error.details["errors"]
    assert only["path"] == "" and "topic" in only["reason"]


async def _startrun(app_engine: Any, worker_engine: Any, rows: Rows, su: Any) -> None:
    """``startRun``, a person's run of the published version."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, 1, declaring())

    def req(key: str, value: dict[str, Any]) -> StartRunRequest:
        return start_request(key=key).model_copy(update={"input": value})

    before = run_count(su)
    assert_names_topic(await refused(kit.service.start_run(caller.context(), req("bad", BAD))))
    assert run_count(su) == before
    run = await kit.service.start_run(caller.context(), req("good", GOOD))
    assert run.status == "queued" and run_count(su) == before + 1


async def _test_run(app_engine: Any, worker_engine: Any, rows: Rows, su: Any) -> None:
    """A test run is checked against its **snapshot's** schema, not the published version's."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, 1, frozen_agent())  # the published version declares nothing
    snapshot = kit.agents.freeze("snp_" + "5" * 32, declaring())
    definition = DefinitionRef(kind="agent", id=AGENT_ID, version=None, test_snapshot_id=snapshot)

    def req(key: str, value: dict[str, Any]) -> StartRunRequest:
        return StartRunRequest(definition=definition, input=value, test=True, idempotency_key=key)

    before = run_count(su)
    assert_names_topic(await refused(kit.service.start_run(caller.context(), req("bad", BAD))))
    assert run_count(su) == before
    await kit.service.start_run(caller.context(), req("good", GOOD))
    assert run_count(su) == before + 1


async def _child(
    tree: Tree,
) -> None:
    """A child start from the parent's box, under the parent claim's credential."""
    tree.kit.agents.publish(CHILD_ID, 1, declaring())
    parent = await tree.parent()

    def req(key: str, value: dict[str, Any]) -> StartRunRequest:
        return StartRunRequest(
            definition=DefinitionRef(kind="agent", id=CHILD_ID, version=1),
            input=value,
            idempotency_key=key,
            parent=ParentLink(run_id=parent.run_id, awaited=False),
        )

    before = run_count(tree.su)
    assert_names_topic(await refused(tree.service.start_run(parent.ctx, req("c-bad", BAD))))
    assert run_count(tree.su) == before
    await tree.service.start_run(parent.ctx, req("c-good", GOOD))
    assert run_count(tree.su) == before + 1
    await tree.kit.worker._stop_heartbeat(parent)


async def _workflow_node(
    app_engine: Any, worker_engine: Any, rows: Rows, su: Any, links: Any
) -> None:
    """A workflow agent node: an item whose mapped input misses the schema starts no child."""
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, 1, declaring())
    kit.workflows.publish(agent_flow())
    run = await kit.service.start_run(caller.context(), workflow_start(items=[{"text": "one"}]))
    parent = await claim(kit, run.id)
    await asyncio.wait_for(kit.worker.drive(parent), 60)
    assert runs_of(su, run.id) == []  # the node maps ``{"message": ...}``, which misses ``topic``

    kit.agents.publish(AGENT_ID, 1, frozen_agent())  # the control: no schema, one child
    again = await kit.service.start_run(
        caller.context(), workflow_start(key="wf-control", items=[{"text": "one"}])
    )
    held = await claim(kit, again.id)
    await asyncio.wait_for(kit.worker.drive(held), 60)
    assert len(runs_of(su, again.id)) == 1


async def _triggered(app_engine: Any, worker_engine: Any, rows: Rows, su: Any) -> None:
    """A triggered start: the firing payload is the input, and a payload that misses the schema
    queues nothing, so the firing key stays free."""
    agent = "agt_" + "6" * 32
    pin = TriggerTarget(kind="agent", id=agent, version=1)
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(agent, 1, declaring())

    def fire(cred: Any, payload: dict[str, Any]) -> Awaitable[Any]:
        return kit.service.start_triggered_run(
            job(cred), TRIGGER, "f1", payload, limits(), new_id("run"), pin, None
        )

    cred = firing_credential(rows, target=pin)
    before = run_count(su)
    assert_names_topic(await refused(fire(cred, BAD)))
    assert run_count(su) == before
    await fire(cred, GOOD)
    assert run_count(su) == before + 1


@pytest.mark.parametrize("path", ["startRun", "test_run", "child", "workflow_node", "triggered"])
async def test_an_agent_run_is_refused_before_insert_when_its_input_misses_the_schema(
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
        request.getfixturevalue("_bound_target")  # M11's stand-in, no pin left over
        await _triggered(app_engine, worker_engine, rows, su)


@pytest.mark.parametrize("value", [None, {}])
async def test_an_agent_run_with_no_input_schema_starts_with_no_input(
    app_engine, worker_engine, rows: Rows, mint: str, su, value: dict[str, Any] | None
) -> None:
    """Point 2: an omitted ``input`` is ``{}``, and an agent with no schema runs with it; the
    run's stored input is ``{}``, never the platform's user turn."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, 1, frozen_agent())
    fields: dict[str, Any] = {
        "definition": {"kind": "agent", "id": AGENT_ID, "version": 1},
        "idempotency_key": f"empty-{value is None}",
    }
    if value is not None:
        fields["input"] = value
    run = await kit.service.start_run(caller.context(), StartRunRequest.model_validate(fields))
    stored = su.execute(
        "SELECT input FROM m09_orchestrator.runs WHERE id = %s",
        (uuid.UUID(run.id.partition("_")[2]),),
    ).fetchone()
    assert stored == ({},)


async def test_a_validator_fault_refuses_the_start_as_unavailable_not_as_the_inputs(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A stored schema M06 should never have frozen (here an unknown type, which M06's check
    refuses at save) cannot be applied: the start is ``platform.unavailable`` and no run is
    inserted, rather than blaming the caller's input."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    broken = {"type": "object", "properties": {"question": {"type": "not-a-type"}}}
    kit.agents.publish(AGENT_ID, 1, frozen_agent().model_copy(update={"input_schema": broken}))
    before = run_count(su)
    error = await refused(kit.service.start_run(caller.context(), start_request(key="cyc")))
    assert (error.code, error.status) == ("platform.unavailable", 503)
    assert run_count(su) == before


# OpenAgenticFramework#645: a workflow agent node sends its item's mapped ``input`` object.

ARTICLE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "topic": {"type": "string"},
        "source": {"type": "string", "default": "the web"},
    },
    "required": ["topic"],
}


def input_flow(mapping: str) -> Any:
    frozen = frozen_workflow(
        [
            node("manual", "trigger.manual"),
            node("ask", "agent.published", on_error="stop"),
            node("end", "logic.merge", inputs=1),
        ],
        [edge("manual", "ask", input=mapping), edge("ask", "end", "main", "in_1")],
    )
    return with_pins(frozen, agent_pins={"ask": AgentVersionRef(agent_id=AGENT_ID, version=1)})


async def _drive(kit: Any, caller: Any, key: str, items: list[dict[str, Any]]) -> str:
    run = await kit.service.start_run(caller.context(), workflow_start(key=key, items=items))
    parent = await claim(kit, run.id)
    await asyncio.wait_for(kit.worker.drive(parent), 60)
    return run.id


async def test_a_workflow_item_starts_an_agent_with_input_fields_with_its_structured_input(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    """The mapped ``input`` is the child's input, with the schema's defaults filled in."""
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(
        AGENT_ID, 1, frozen_agent().model_copy(update={"input_schema": ARTICLE_SCHEMA})
    )
    kit.workflows.publish(input_flow('{"topic": item.text}'))
    run_id = await _drive(kit, caller, "wf-structured", [{"text": "rust"}])
    [child] = runs_of(su, run_id)
    assert child[9] == {"topic": "rust", "source": "the web"}
    assert row(su, run_id, "status")[0] == "waiting"


async def test_a_missing_required_field_fails_the_step_naming_the_field(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(
        AGENT_ID, 1, frozen_agent().model_copy(update={"input_schema": ARTICLE_SCHEMA})
    )
    kit.workflows.publish(input_flow('{"source": item.text}'))
    run_id = await _drive(kit, caller, "wf-missing", [{"text": "secret-value"}])
    assert runs_of(su, run_id) == []
    assert row(su, run_id, "status")[0] == "failed"
    [failed] = events(su, run_id, "run.step.failed")
    assert failed["error"]["code"] == "request.validation"
    message = failed["error"]["message"]
    assert "topic" in message and '"ask"' in message and "secret-value" not in message


async def test_structured_input_to_an_agent_with_no_input_fields_is_refused_readably(
    app_engine, worker_engine, rows: Rows, mint: str, su, links
) -> None:
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, 1, frozen_agent())
    kit.workflows.publish(input_flow('{"topic": item.text}'))
    run_id = await _drive(kit, caller, "wf-no-schema", [{"text": "rust"}])
    assert runs_of(su, run_id) == []
    [failed] = events(su, run_id, "run.step.failed")
    assert (
        "no input fields" in failed["error"]["message"] and '"task"' in failed["error"]["message"]
    )
