# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Handing out a tool step (OpenAgenticFramework#671), without a database: what the interpreter does
before its caller has an answer, what an unconfigured service refuses, and that the production
wiring gives the listeners the broker address and the graph the gate reads."""

from pathlib import Path
from typing import Any

import pytest
from oaf_kernel.contracts.m09_orchestrator import StepError, StepResult, StepRoute
from oaf_kernel.errors import ApiError
from pydantic import SecretStr

from oaf_orchestrator.app import _engine, _ledger, _service
from oaf_orchestrator.interpreter.graph import Graph
from oaf_orchestrator.interpreter.interpreter import Interpreter
from oaf_orchestrator.interpreter.step_tools import StepTool, StepToolNeeded
from oaf_orchestrator.runs.step_tools import resolve_step_tool
from oaf_orchestrator.settings import Settings
from tests.db.gate.m05_tables import CONN_A, HTTP_GET, SECRET, M05Tables, pin_of, spec
from tests.interpreter.support import LIBRARY, THRESHOLD, edge, node, run_scope
from tests.support import run_context_for

RUN = "run_" + "1" * 32


def graph(connection: str | None = CONN_A) -> Graph:
    settings: dict[str, Any] = {"tool": {}, "args": {}}
    if connection is not None:
        settings["connection_id"] = connection
    return Graph.from_frozen(
        {
            "workflow_id": "wf_" + "0" * 32,
            "version": 1,
            "nodes": [node("manual", "trigger.manual"), node("fetch", "tool.call", **settings)],
            "edges": [edge("manual", "fetch")],
            "tool_pins": {"fetch": pin_of(HTTP_GET).model_dump()},
            "bound_connections": [CONN_A],
        }
    )


def test_a_tool_step_nobody_resolved_is_asked_for_before_anything_changes() -> None:
    interp = Interpreter.start(
        graph(), run_scope(), LIBRARY, [{"n": 1}], item_reference_threshold_bytes=THRESHOLD
    )
    before, events = interp.frontier.model_dump_json(), list(interp.events)
    for tools in (None, {}, {"other": StepTool()}):
        with pytest.raises(StepToolNeeded) as needed:
            interp.next_box_step(1, "k1", tools)
        assert needed.value.node_id == "fetch"
    assert interp.frontier.model_dump_json() == before and interp.events == events
    route = StepRoute(
        route=f"{CONN_A}.http", base_url=f"http://b/c/{CONN_A}.http", connection_id=CONN_A
    )
    step = interp.next_box_step(1, "k1", {"fetch": StepTool(pin_of(HTTP_GET), (route,))})
    assert step is not None and (step.tool, step.routes) == (pin_of(HTTP_GET), [route])


def test_a_repeat_is_the_step_held_now_not_an_earlier_one_of_the_same_claim() -> None:
    """The repeat is found by step and attempt: not the claim's earlier step, and not the earlier
    attempt of this one."""
    two = Graph.from_frozen(
        {
            "workflow_id": "wf_" + "0" * 32,
            "version": 1,
            "nodes": [
                node("manual", "trigger.manual"),
                node("first", "data.set", fields={"x": "'y'"}),
                node(
                    "second",
                    "data.set",
                    fields={"x": "'y'"},
                    retry={"count": 1, "backoff": "fixed", "delay_s": 1},
                ),
            ],
            "edges": [edge("manual", "first"), edge("first", "second")],
        }
    )
    interp = Interpreter.start(
        two, run_scope(), LIBRARY, [{"n": 1}], item_reference_threshold_bytes=THRESHOLD
    )
    first = interp.next_box_step(1, "k1")
    assert first is not None
    ok = StepResult(
        status="succeeded", outputs={"main": [{}]}, error=None, duration_ms=1, tokens=None
    )
    interp.report(first.step_id, 1, ok)
    second = interp.next_box_step(1, "k2")
    assert second is not None and second.node_id == "second"
    assert interp.next_box_step(1, "k3") == second
    failed = StepResult(
        status="failed",
        outputs={},
        error=StepError(code="step.timeout", message="t", item_index=None),
        duration_ms=1,
        tokens=None,
    )
    interp.report(second.step_id, 1, failed)
    (parked,) = interp.frontier.parked
    assert parked.wait_key is not None and interp.wait_due(parked.wait_key)
    retried = interp.next_box_step(1, "k4")
    assert retried is not None and (retried.step_id, retried.attempt) == (second.step_id, 2)
    assert interp.next_box_step(1, "k5") == retried


def tables() -> M05Tables:
    ctx = run_context_for(RUN)
    m05 = M05Tables(tenant=ctx.tenant_id)
    m05.tools["http.get"] = HTTP_GET
    m05.connections[CONN_A] = (ctx.tenant_id, "http_bearer")
    m05.specs[CONN_A] = [spec(CONN_A, "http")]
    m05.bind(RUN, [CONN_A])
    return m05


async def test_a_service_with_no_broker_address_or_no_m05_gives_no_connection_step() -> None:
    ctx = run_context_for(RUN)
    for tools, broker in ((tables(), None), (None, "http://broker:8080")):
        with pytest.raises(ApiError) as refused:
            await resolve_step_tool(ctx, tools, graph(), "fetch", broker_url=broker)  # type: ignore[arg-type]
        assert (refused.value.code, refused.value.status) == ("platform.unavailable", 503)
    given = await resolve_step_tool(
        ctx,
        tables(),  # type: ignore[arg-type]
        graph(),
        "fetch",
        broker_url="http://broker:8080/",
    )
    # A trailing slash in the setting is not one in the address: the box compares them exactly.
    assert [r.base_url for r in given.routes] == [
        "http://broker:8080/c/conn_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.http"
    ]
    bare = await resolve_step_tool(
        ctx,
        tables(),  # type: ignore[arg-type]
        graph(None),
        "fetch",
        broker_url=None,
    )
    assert (bare.pin, bare.routes, bare.refusal) == (pin_of(HTTP_GET), (), None)


async def test_a_refusal_carries_m05s_code_and_nothing_else_m05_said() -> None:
    m05 = tables()
    m05.failing["get_connection"] = ApiError(
        "connection.needs_attention", status=409, details={"secret": SECRET}
    )
    refused = await resolve_step_tool(
        run_context_for(RUN),
        m05,  # type: ignore[arg-type]
        graph(),
        "fetch",
        broker_url="http://broker:8080",
    )
    assert refused.refusal is not None and (refused.pin, refused.routes) == (None, ())
    assert refused.refusal.code == "step.tool_error"
    assert refused.refusal.details == {
        "reason": "tool_error",
        "tool_code": "connection.needs_attention",
    }
    assert SECRET not in refused.refusal.model_dump_json()


def test_the_listeners_are_given_the_broker_address_and_the_graph(tmp_path: Path) -> None:
    token = tmp_path / "token"
    token.write_text("t")
    settings = Settings(
        database_url=SecretStr("postgresql://oaf_app@localhost/oaf"),
        env="dev",
        service_token_file=token,
        box_broker_url="http://broker.elsewhere:9999",
    )
    engine = _engine(settings)
    service, _ = _service(settings, engine, None, None)
    assert service._box_broker_url == "http://broker.elsewhere:9999"
    assert service._tools is not None
    ledger = _ledger(settings, engine, service)
    assert service.workflows is not None
    assert ledger._resolver._workflows is service.workflows
    assert service._pinned._workflows is service.workflows
