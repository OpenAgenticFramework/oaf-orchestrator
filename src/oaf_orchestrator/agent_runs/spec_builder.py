# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""What an agent run executes, and what its frozen definition adds to its box (P3-5b).

**At the start** (``resolve_start``), a person's agent start becomes exactly one pinned definition:

* a **named version** is read with ``M06.get_frozen``; a version M06 does not have as published is
  ``run.definition_not_published`` (409), the code M9's contract gives it, rather than M06's own
  not-found code leaking through as if the run had been looked up and missing;
* an **omitted version** (``kind="agent"`` only, Gaps 10, P3S-17) is ``M06.current_published``,
  resolved **now** and stored on the run, so a republish while the run is queued or running changes
  nothing about it; an agent with no published version is ``run.definition_not_published``;
* a **test run** (``test=True``) names an immutable test snapshot of a draft and no version; it is
  read with ``M06.get_test_snapshot``.

**At every claim** (``read_definition``), the worker reads the same pin again with the claim's own
run credential: the version through ``get_frozen``, and a test run's snapshot through
``get_test_snapshot`` -- never the agent's current draft or published version -- so a test run that
waits and is resumed after its draft changed still runs the snapshot it started on.

**The box parts a frozen definition decides** beyond the slice's:

* ``package_pins``: one ``PackagePin`` per package version its pinned tools come from (a built-in
  tool has no package and adds none), sorted, so two claims of one run build the same spec;
* ``connection_routes``: for each connection asked for, the routes M05's ``route_specs`` names
  (read with the run's own credential, so M05 answers only inside the run's recorded scope). A
  ``brokered`` route becomes a broker ``RouteBinding`` and the box-side ``BoxRoute`` for it; a
  ``minted`` or ``injected`` one is listed in ``BoxSpec.minted`` / ``injected`` for M10, which
  mints or injects it. Nothing here holds a secret: a ``RouteSpec`` carries the vault handle, and
  only the route's name and connection id are copied out of it.
"""

from collections.abc import Iterable
from dataclasses import dataclass, field

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m06_agents import AgentVersionRef, FrozenAgent
from oaf_kernel.contracts.m07_engines import BoxRoute
from oaf_kernel.contracts.m09_orchestrator import ERROR_CODES, DefinitionRef, PackagePin, ToolPin
from oaf_kernel.contracts.m10_runner import ConnectionRef, RouteBinding
from oaf_kernel.errors import ApiError

from oaf_orchestrator.ports import Agents, Tools

__all__ = [
    "NOT_PUBLISHED_CODES",
    "ConnectionRoutes",
    "connection_routes",
    "package_pins",
    "read_definition",
    "resolve_start",
]

#: M06's answers that mean "no published version of that agent at that version" for a start.
NOT_PUBLISHED_CODES = frozenset(
    {"agent.not_found", "agent.version_not_found", "agent.not_published"}
)


def _not_published(agent_id: str) -> ApiError:
    code = "run.definition_not_published"
    return ApiError(code, status=ERROR_CODES[code], details={"id": agent_id})


async def read_definition(
    agents: Agents, ctx: TenantContext, definition: DefinitionRef
) -> FrozenAgent:
    """The frozen definition ``definition`` pins: its test snapshot, or its version."""
    if definition.test_snapshot_id is not None:
        return await agents.get_test_snapshot(ctx, definition.test_snapshot_id)
    if definition.version is None:
        raise ValueError("a stored agent run names a version or a test snapshot")
    ref = AgentVersionRef(id=definition.id, version=definition.version)
    return await agents.get_frozen(ctx, ref)


async def resolve_start(
    agents: Agents, ctx: TenantContext, definition: DefinitionRef, *, test: bool
) -> tuple[DefinitionRef, FrozenAgent]:
    """The definition a person's agent start stores, and its frozen content (module docstring)."""
    if definition.test_snapshot_id is not None:
        # ``StartRunRequest`` refuses a snapshot without ``test=True``; a test of a draft is never a
        # published run, so it carries no version either.
        if not test or definition.version is not None:
            raise ApiError("request.validation", status=400, details={"field": "definition"})
        return definition, await agents.get_test_snapshot(ctx, definition.test_snapshot_id)
    version = definition.version
    if version is None:
        try:
            version = (await agents.current_published(ctx, definition.id)).version
        except ApiError as exc:
            if exc.code in NOT_PUBLISHED_CODES:
                raise _not_published(definition.id) from None
            raise
        definition = definition.model_copy(update={"version": version})
    try:
        frozen = await agents.get_frozen(ctx, AgentVersionRef(id=definition.id, version=version))
    except ApiError as exc:
        if exc.code in NOT_PUBLISHED_CODES:
            raise _not_published(definition.id) from None
        raise
    return definition, frozen


def package_pins(tools: Iterable[ToolPin]) -> list[PackagePin]:
    """The package versions the box mounts for a definition's pinned ``tools``, once each:
    an agent's and a workflow's alike (OpenAgenticFramework#671)."""
    pins = {
        (pin.package, pin.package_version, pin.identity_digest)
        for pin in tools
        if pin.package is not None and pin.package_version is not None
    }
    return [
        PackagePin(package=package, version=version, identity_digest=digest)
        for package, version, digest in sorted(pins, key=lambda p: (p[0], p[1], p[2] or ""))
    ]


@dataclass(frozen=True)
class ConnectionRoutes:
    """What a run's bound connections add to its box spec."""

    bindings: tuple[RouteBinding, ...] = ()
    box_routes: tuple[BoxRoute, ...] = ()
    minted: tuple[ConnectionRef, ...] = field(default=())
    injected: tuple[ConnectionRef, ...] = field(default=())


async def connection_routes(
    ctx: TenantContext,
    *,
    tools: Tools,
    connection_ids: Iterable[str],
    broker_url: str,
    skip_routes: Iterable[str] = (),
) -> ConnectionRoutes:
    """The routes of every connection asked for, less the route names in ``skip_routes`` (the two a
    git binding already gives the box, ``<connection>.github_api`` and ``.github_git``). Skipped by
    **route**, never by connection: any other route of the git binding's connection still reaches
    the box. No call at all for no connection, so the slice's specs are
    unchanged."""
    wanted = sorted(set(connection_ids))
    if not wanted:
        return ConnectionRoutes()
    skipped = frozenset(skip_routes)
    specs = sorted(await tools.route_specs(ctx, wanted), key=lambda s: s.route)
    base = broker_url.rstrip("/")
    bindings: list[RouteBinding] = []
    box_routes: list[BoxRoute] = []
    minted: list[ConnectionRef] = []
    injected: list[ConnectionRef] = []
    for spec in specs:
        if spec.connection_id not in wanted:
            # An answer for a connection the run did not ask about is not bound to anything.
            raise ApiError("platform.internal", status=500, details={"reason": "route_spec"})
        if spec.route in skipped:
            continue
        if spec.delivery == "brokered":
            bindings.append(RouteBinding(route=spec.route, connection_id=spec.connection_id))
            box_routes.append(
                BoxRoute(
                    route=spec.route,
                    base_url=f"{base}/c/{spec.route}",
                    connection_id=spec.connection_id,
                )
            )
        elif spec.delivery == "minted":
            minted.append(ConnectionRef(connection_id=spec.connection_id, route=spec.route))
        else:
            injected.append(ConnectionRef(connection_id=spec.connection_id, route=spec.route))
    return ConnectionRoutes(
        bindings=tuple(bindings),
        box_routes=tuple(box_routes),
        minted=tuple(minted),
        injected=tuple(injected),
    )
