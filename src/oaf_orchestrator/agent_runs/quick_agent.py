# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A quick-agent run's frozen definition: its own workflow node (P4S-10, P4S-39;
OpenAgenticFramework#741).

A quick agent has no M06 row. Its child run's definition is
``DefinitionRef(kind="quick_agent", id=<workflow>, version=<version> | test_snapshot_id=<snapshot>,
node_id=<node>)`` (``workflow_children``), so what it runs is that node of the parent's **pinned**
graph: the version, or a test run's snapshot, read from **M08** with the child's own credential,
whose recorded scope names exactly that version (``quick_agent_version_ref``). Reading it from M06
-- as every agent run's definition is read -- asks M06 for an agent it never had, and every inline
step failed at its start with ``agent.version_not_found``.

The node becomes the ``FrozenAgent`` every agent path takes (the worker's box spec, the ledger
gate's pins, ``getRunPins``): its prompt, its model and nothing else of a model (R22), the minimal
engine at the version the graph pinned for the node (never the newest the release ships), its
engine settings, and nothing else -- no tools, no memory, no thread, not long-lived.
"""

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m06_agents import (
    AgentConfiguration,
    AgentEngineSettings,
    FrozenAgent,
    ModelChoice,
    ModelSettings,
)
from oaf_kernel.contracts.m08_workflows import FrozenWorkflow, QuickAgent, WorkflowVersionRef
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef
from oaf_kernel.errors import ApiError
from pydantic import ValidationError

from oaf_orchestrator.ports import Workflows

__all__ = ["QUICK_AGENT_ENGINE", "quick_agent_frozen", "read_quick_agent"]

#: The engine every quick agent runs on (P4S-10); the *version* is pinned per node (P4S-39).
QUICK_AGENT_ENGINE = "minimal"
#: ``AgentConfiguration.name`` of an inline agent, which has none of its own.
_NAME = "quick agent"


def _not_pinned(reason: str) -> ApiError:
    return ApiError("run.child_not_pinned", status=403, details={"reason": reason})


async def read_quick_agent(
    workflows: Workflows, ctx: TenantContext, definition: DefinitionRef
) -> FrozenAgent:
    """The quick agent ``definition`` names, from its run's pinned graph (module docstring).

    Raises what M08 raises when the graph cannot be read, and ``run.child_not_pinned`` when the
    graph has no ``agent.quick`` node of that id or pinned no engine for it."""
    if definition.test_snapshot_id is not None:
        frozen = await workflows.get_test_snapshot(ctx, definition.test_snapshot_id)
    else:
        # ``DefinitionRef`` admits no reference that names neither.
        assert definition.version is not None
        ref = WorkflowVersionRef(workflow_id=definition.id, version=definition.version)
        frozen = await workflows.get_frozen(ctx, ref)
    return quick_agent_frozen(frozen, definition.node_id or "")


def quick_agent_frozen(frozen: FrozenWorkflow, node_id: str) -> FrozenAgent:
    """The ``agent.quick`` node ``node_id`` of ``frozen`` as a ``FrozenAgent``."""
    node = next((n for n in frozen.nodes if n.id == node_id), None)
    if node is None or node.kind.slug != "agent.quick":
        raise _not_pinned("quick_agent_node_missing")
    engine_version = frozen.quick_agent_engines.get(node_id)
    if engine_version is None:
        raise _not_pinned("quick_agent_engine_unpinned")
    try:
        quick = QuickAgent.model_validate(node.settings.get("quick_agent"))
        engine_settings = AgentEngineSettings.model_validate(quick.settings)
    except ValidationError:
        # Publish and the test snapshot admit no such node, so this is a graph nobody can run.
        raise _not_pinned("quick_agent_invalid") from None
    model = ModelChoice(provider_id=quick.model.provider_id, model_name=quick.model.model_name)
    return FrozenAgent(
        configuration=AgentConfiguration(name=_NAME, prompt=quick.prompt),
        model=ModelSettings(model=model, provider_ids=frozenset({model.provider_id})),
        engine_id=QUICK_AGENT_ENGINE,
        engine_version=engine_version,
        engine_settings=engine_settings,
    )
