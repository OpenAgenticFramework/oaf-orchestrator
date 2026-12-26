# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Resolving a tool node's step before it is handed out (M09 *Amendments (2026-11-29,
OpenAgenticFramework#671)* item 1): the node's own pin, and the routes of the node's own connection.

Every read is M05's, made with the **run's own credential** and outside any transaction, at each
hand-out (never cached across claims):

* the pin is the frozen graph's entry for this node, never one the box or another node names;
* ``describe_tool`` must answer that pin's tool (``same_tool``), and ``connection_fits`` decides
  whether the connection's kind (``get_connection``) fits it -- the rule M08 applies at publish,
  for a version frozen before it did;
* ``route_specs`` is asked for **this one connection**, and only its brokered routes become
  ``StepRoute``s: a name, this installation's broker address and the connection id. Its upstream,
  secret handle, injection and allowlist are never copied.

A refusal (a pairing that does not fit, or a read M05 refuses) ends the step as a
``step.tool_error``. A read that is unavailable is ``platform.unavailable``: nothing is handed out,
nothing changes, and the box asks again.
"""

import httpx
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m05_tools import ToolRef, connection_fits
from oaf_kernel.contracts.m09_orchestrator import StepError, StepRoute
from oaf_kernel.errors import ApiError

from oaf_orchestrator.agent_runs.spec_builder import connection_routes
from oaf_orchestrator.interpreter.graph import Graph
from oaf_orchestrator.interpreter.step_tools import NO_TOOL, StepTool
from oaf_orchestrator.ledger.gate import same_tool
from oaf_orchestrator.ports import Tools

__all__ = ["resolve_step_tool"]

#: Answers below 500 that say "not now" rather than "no".
_NOT_NOW = frozenset({408, 425, 429})


def _unavailable() -> ApiError:
    return ApiError("platform.unavailable", status=503, details={"operation": "m05"})


def _refused(**details: str) -> StepTool:
    """``details`` are M9's reason and M05's error code; M05's own message is not carried."""
    return StepTool(
        refusal=StepError(
            code="step.tool_error",
            message="The tool returned an error.",
            item_index=None,
            details=dict(details),
        )
    )


async def resolve_step_tool(
    ctx: TenantContext, tools: Tools | None, graph: Graph, node_id: str, *, broker_url: str | None
) -> StepTool:
    """What the step of ``node_id`` is given, or why it is not (module docstring)."""
    pin = graph.tool_pin(node_id)
    if pin is None:
        return NO_TOOL
    connection_id = graph.connection_of(node_id)
    if connection_id is not None and connection_id not in graph.bound_connections:
        # Not a connection this version binds: the box holds no route of it, and M05 is not asked.
        return _refused(reason="tool_error", tool_code="auth.forbidden")
    if tools is None:
        raise _unavailable()
    try:
        ref = ToolRef(tool_id=pin.tool_id, schema_version=pin.schema_version)
        descriptor = await tools.describe_tool(ctx, ref)
        if not same_tool(descriptor, pin):
            return _refused(reason="tool_error", tool_code="tool.version_not_found")
        kind: str | None = None
        if connection_id is not None:
            info = await tools.get_connection(ctx, connection_id)
            if info.connection_id != connection_id:
                raise _unavailable()
            kind = info.kind
        if not connection_fits(descriptor, kind):
            return _refused(reason="connection_does_not_fit")
        if connection_id is None:
            return StepTool(pin=pin)
        if broker_url is None:
            raise _unavailable()
        bound = await connection_routes(
            ctx, tools=tools, connection_ids=[connection_id], broker_url=broker_url
        )
    except ApiError as refused:
        if refused.status >= 500 or refused.status in _NOT_NOW:
            raise _unavailable() from None
        return _refused(reason="tool_error", tool_code=refused.code)
    except httpx.HTTPError:
        raise _unavailable() from None
    return StepTool(
        pin=pin,
        routes=tuple(
            StepRoute(route=r.route, base_url=r.base_url, connection_id=connection_id)
            for r in bound.box_routes
        ),
    )
