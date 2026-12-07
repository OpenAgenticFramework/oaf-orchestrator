# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The repository a run is bound to at its start (M09 *Slice 2 additions*; S10-3, S10-4).

A slice 2 agent may set the minimal engine's ``git: {connection_id, base_ref}`` setting. For such a
run M9 gives the box four things, and a run with no ``git`` setting gets **none** of them:

* one broker ``RouteBinding`` per route template of the connection, ``<connection_id>.github_api``
  and ``<connection_id>.github_git`` (M10 *Connection route names*), which M10 resolves through
  ``M05.route_specs`` itself;
* the matching box-side ``BoxRoute`` for each, whose ``base_url`` is the broker's
  ``/c/<connection_id>.<template>`` as the box reaches it;
* ``EngineRunSpec.workspace_path = "/w"`` and a ``Checkout`` at ``/w/repo`` whose ``remote`` is the
  ``github_git`` box route plus ``/<owner>/<name>.git``, whose ``ref`` is the setting's
  ``base_ref``, and whose ``branch`` is ``run_branch(run_id)``, the one ref the broker lets this
  run push;
* ``Limits.workspace_mb``.

**No secret is anywhere in this.** The token stays in the vault; the broker injects it on the
way out. What M9 reads from M05 is a route **name** and a repository name: the ``RouteSpec``'s
upstream, injection rule and secret handle are M10's to use and are never copied into the box's
spec. ``test_engine_spec_carries_no_token`` holds that.

**Refused at the start, never repaired.** A ``git`` setting whose connection is not among the
version's ``bound_connection_ids``, a malformed setting, a connection with no valid repository, or
a route set that is not exactly the two templates fails the run before any box exists
(``GitBindingError``). M06 refuses all of these at publish (S10-6), so reaching one here is a
defect upstream, and a run that started anyway would have a box with routes to the wrong place or
to nothing.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m05_tools import check_repository
from oaf_kernel.contracts.m06_agents import FrozenAgent
from oaf_kernel.contracts.m07_engines import BoxRoute, Checkout, run_branch
from oaf_kernel.contracts.m10_runner import RouteBinding

from oaf_orchestrator.ports import Tools

__all__ = [
    "CHECKOUT_PATH",
    "GIT_TEMPLATES",
    "WORKSPACE_PATH",
    "GitBinding",
    "GitBindingError",
    "GitSetting",
    "git_setting",
    "resolve_git_binding",
]

#: Where the box's workspace tmpfs is mounted and where the harness clones (S10-3, S10-4).
WORKSPACE_PATH = "/w"
CHECKOUT_PATH = "/w/repo"
#: The ``github_token`` kind's route templates (S10-1), in the order they are bound.
GIT_TEMPLATES: tuple[str, ...] = ("github_api", "github_git")


class GitBindingError(ValueError):
    """The run's ``git`` binding cannot be built; the message names the rule, never a value."""


@dataclass(frozen=True)
class GitSetting:
    """The minimal engine's ``git`` setting (S10-4): the bound connection and the base ref."""

    connection_id: str
    base_ref: str


@dataclass(frozen=True)
class GitBinding:
    """What a run with a ``git`` setting adds to its box spec and its engine spec."""

    bindings: tuple[RouteBinding, ...]
    box_routes: tuple[BoxRoute, ...]
    checkout: Checkout
    workspace_path: str = WORKSPACE_PATH


def git_setting(frozen: FrozenAgent) -> GitSetting | None:
    """The version's ``git`` setting, or ``None`` when it sets none.

    ``AgentEngineSettings`` is an open map, so the setting arrives as whatever JSON was frozen;
    anything but an object with two non-empty strings is ``GitBindingError``, and so is an extra
    key, which this slice's setting does not have (a key M9 does not read is one M9 cannot vouch
    for).
    """
    extras: Mapping[str, Any] = frozen.engine_settings.__pydantic_extra__ or {}
    if "git" not in extras:
        return None
    value = extras["git"]
    if not isinstance(value, Mapping) or set(value) != {"connection_id", "base_ref"}:
        raise GitBindingError("the git setting is exactly {connection_id, base_ref}")
    connection_id, base_ref = value["connection_id"], value["base_ref"]
    if not isinstance(connection_id, str) or not connection_id:
        raise GitBindingError("the git setting's connection_id is a non-empty string")
    if not isinstance(base_ref, str) or not base_ref:
        raise GitBindingError("the git setting's base_ref is a non-empty string")
    if connection_id not in frozen.bound_connection_ids:
        raise GitBindingError("the git setting's connection is not bound to the version")
    return GitSetting(connection_id=connection_id, base_ref=base_ref)


async def resolve_git_binding(
    ctx: TenantContext,
    *,
    run_id: str,
    frozen: FrozenAgent,
    tools: Tools,
    broker_url: str,
) -> GitBinding | None:
    """The run's git binding, read from M05 with the run's credential; ``None`` with no setting.

    ``route_specs`` answers the route names M10 will resolve, so the binding names exactly the
    routes M05 says exist for this connection; ``get_connection`` answers its repository, for the
    checkout's remote. Both may raise ``ApiError`` (``connection.not_found``, ``auth.forbidden``,
    ``connection.repository_invalid``), which fails the run with M05's own code.
    """
    setting = git_setting(frozen)
    if setting is None:
        return None
    conn = setting.connection_id
    connection = await tools.get_connection(ctx, conn)
    if connection.connection_id != conn or connection.repository is None:
        raise GitBindingError("the git connection names no repository")
    # ``connection.repository_invalid`` (M05's own code) for anything but one ``owner/name``: a
    # stored value is checked again before it becomes part of a URL the box calls.
    repository = check_repository(connection.repository)
    specs = await tools.route_specs(ctx, [conn])
    templates = sorted(spec.template for spec in specs)
    # Exactly the two, each once, each of this connection: a third route is one the contract
    # does not give a box, and a missing one is a run that cannot clone or cannot open its PR.
    if templates != sorted(GIT_TEMPLATES) or any(spec.connection_id != conn for spec in specs):
        raise GitBindingError("the git connection's routes are not exactly github_api, github_git")
    base = broker_url.rstrip("/")
    routes = [f"{conn}.{template}" for template in GIT_TEMPLATES]
    box_routes = tuple(
        BoxRoute(route=route, base_url=f"{base}/c/{route}", connection_id=conn) for route in routes
    )
    git_route = box_routes[GIT_TEMPLATES.index("github_git")]
    return GitBinding(
        bindings=tuple(RouteBinding(route=route, connection_id=conn) for route in routes),
        box_routes=box_routes,
        checkout=Checkout(
            path=CHECKOUT_PATH,
            remote=f"{git_route.base_url}/{repository}.git",
            ref=setting.base_ref,
            branch=run_branch(run_id),
        ),
    )
