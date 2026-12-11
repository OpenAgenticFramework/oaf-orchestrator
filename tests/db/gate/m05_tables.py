# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M05 as three literal tables, for the workflow tool-step tests (OpenAgenticFramework#671).

Not the kernel's fake: its gate reads the tool's own settings where a node's are the subject, and
its connections carry the routes a test would then read back as its expectation. Here every answer
is written out, every read is checked against the **run's own recorded scope and tenant** as M01
decides it, and every free-text field M9 must not copy carries a planted secret.
"""

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m05_tools import (
    ConnectionInfo,
    DescribedTool,
    RouteSpec,
    ToolDescriptor,
    ToolRef,
)
from oaf_kernel.contracts.m09_orchestrator import ToolPin
from oaf_kernel.errors import ApiError

from tests.describe import each

SECRET = "planted-K7-credential-value"
CONN_A = "conn_" + "a" * 32
CONN_B = "conn_" + "b" * 32
CONN_MAIL = "conn_" + "c" * 32
CONN_FOREIGN = "conn_" + "f" * 32
DIGEST = "sha256:" + "d" * 64


def tool(tool_id: str, *, effect: str = "write_act", **more: Any) -> ToolDescriptor:
    return ToolDescriptor.model_validate(
        {
            "tool_id": tool_id,
            "name": tool_id,
            "schema_version": 1,
            "input_schema": {"type": "object"},
            "output_schema": {"type": "object"},
            "effect": effect,
            "source": "builtin",
            **more,
        }
    )


def packaged(tool_id: str, *, effect: str = "write_act", **more: Any) -> ToolDescriptor:
    return tool(
        tool_id,
        effect=effect,
        source="extension",
        package="acme/crm",
        package_version="1.2.0",
        identity_digest=DIGEST,
        **more,
    )


HTTP_GET = tool("http.get", effect="read")
HTTP_REQUEST = tool("http.request")
LOCAL = tool("local.write")
CRM = packaged("crm.add")
MAIL = tool("email.send", connection_kind="imap_smtp")
#: An imported operation that borrows the path tool's name: not the platform's.
IMPORTED = tool("http.request", source="openapi")


def pin_of(one: ToolDescriptor) -> ToolPin:
    return ToolPin(
        package=one.package,
        package_version=one.package_version,
        tool_id=one.tool_id,
        schema_version=one.schema_version,
        identity_digest=one.identity_digest,
    )


def spec(connection_id: str, template: str, delivery: str = "brokered") -> RouteSpec:
    return RouteSpec.model_validate(
        {
            "route": f"{connection_id}.{template}",
            "connection_id": connection_id,
            "template": template,
            "delivery": delivery,
            "base_url": f"https://{SECRET}@upstream.example",
            "inject_header": "X-Api-Key",
            "inject_scheme": SECRET,
            "secret_id": f"sec_{SECRET}",
            "secret_field": SECRET,
            "auth": "api_key",
            "allowed": [{"method": "GET", "path": "/v1/things"}],
        }
    )


@dataclass
class M05Tables:
    """Stands where ``RecordingTools`` keeps the kernel's fake; the shared log stays its own."""

    tenant: str
    tools: dict[str, ToolDescriptor] = field(default_factory=dict)
    #: connection -> (tenant, kind)
    connections: dict[str, tuple[str, str]] = field(default_factory=dict)
    specs: dict[str, list[RouteSpec]] = field(default_factory=dict)
    #: operation -> what it raises instead of answering.
    failing: dict[str, Exception] = field(default_factory=dict)
    #: operation -> what it answers whatever was asked.
    answering: dict[str, Any] = field(default_factory=dict)
    scopes: dict[str, frozenset[str]] = field(default_factory=dict)
    _connections: dict[tuple[str, str], Any] = field(default_factory=dict)

    def bind(self, run_id: str, connection_ids: Any) -> None:
        self.scopes[run_id] = frozenset(connection_ids)

    def _admit(self, ctx: TenantContext, operation: str, connection_id: str) -> None:
        if operation in self.failing:
            raise self.failing[operation]
        if ctx.credential != "run" or connection_id not in self.scopes.get(
            ctx.actor.id, frozenset()
        ):
            raise ApiError("auth.forbidden", status=403)
        if self.connections.get(connection_id, ("", ""))[0] != ctx.tenant_id:
            raise ApiError("connection.needs_attention", status=409)

    async def describe_tool(self, ctx: TenantContext, ref: ToolRef) -> ToolDescriptor:
        if "describe_tool" in self.failing:
            raise self.failing["describe_tool"]
        if "describe_tool" in self.answering:
            return self.answering["describe_tool"]
        found = self.tools.get(ref.tool_id)
        if found is None:
            raise ApiError("tool.not_found", status=404)
        return found

    async def describe_tools(
        self, ctx: TenantContext, refs: Sequence[ToolRef]
    ) -> list[DescribedTool]:
        """``describe_tool`` for each ref, as M05's listener answers the batch; ``failing`` on
        ``describe_tools`` fails the whole call."""
        if "describe_tools" in self.failing:
            raise self.failing["describe_tools"]
        return await each(self.describe_tool, ctx, refs)

    async def get_connection(self, ctx: TenantContext, connection_id: str) -> ConnectionInfo:
        self._admit(ctx, "get_connection", connection_id)
        return ConnectionInfo(
            connection_id=self.answering.get("get_connection", connection_id),
            name=SECRET,
            kind=self.connections[connection_id][1],
            status="ok",
            secret_hosts=(f"{SECRET}.example",),
            secret_id=f"sec_{SECRET}",
        )

    async def route_specs(self, ctx: TenantContext, connection_ids: list[str]) -> list[RouteSpec]:
        for connection_id in connection_ids:
            self._admit(ctx, "route_specs", connection_id)
        if "route_specs" in self.answering:
            return list(self.answering["route_specs"])
        return [s for c in connection_ids for s in self.specs.get(c, [])]
