# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The ``RunScope`` an agent run records with M01 before it is claimable (contract M9 *Depends on*,
``M01.record_run_scope``; rulings R13 and R22).

One builder for the two agent starts -- a person's and a parent run's pinned child -- so the two
cannot record different fields for the same version. Everything in it comes from the **frozen**
definition the run executes and from the start itself, never from the request body:

* ``version_ref`` names what runs: ``agent:<id>:<version>`` for a published version, and
  ``agent:<id>:<snapshot id>`` for a test run, which has no version (the kernel fake writes the
  same shape);
* ``bound_connection_ids``, ``providers`` (the pinned model and its fallback list, R22) and
  ``child_refs`` (the pinned child versions) bound what the run's credential may reach;
* ``agent_id``, ``thread_id`` and ``knowledge_set_id`` are R13's: the run's own agent's notes and
  knowledge search, its own thread's memory, and the knowledge set its version pins.
"""

from oaf_kernel.contracts.m01_identity import RunScope
from oaf_kernel.contracts.m06_agents import FrozenAgent
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef

from oaf_orchestrator.children import child_refs

__all__ = ["agent_scope", "version_ref"]


def version_ref(definition: DefinitionRef) -> str:
    """``<kind>:<id>:<version or snapshot id>``: the run's pin as M01 records it. A stored agent
    run always names one of the two (``DefinitionRef`` and the table's check refuse neither)."""
    pinned = definition.test_snapshot_id or definition.version
    if pinned is None:
        raise ValueError("a run's definition names a version or a test snapshot")
    return f"{definition.kind}:{definition.id}:{pinned}"


def agent_scope(
    frozen: FrozenAgent,
    *,
    definition: DefinitionRef,
    started_by: str,
    thread_id: str | None = None,
) -> RunScope:
    """The scope of one agent run of ``frozen``, pinned as ``definition`` names it."""
    return RunScope(
        version_ref=version_ref(definition),
        started_by=started_by,
        bound_connection_ids=frozen.bound_connection_ids,
        providers=frozen.model.provider_ids,
        child_refs=child_refs(frozen),
        agent_id=definition.id,
        thread_id=thread_id,
        knowledge_set_id=frozen.knowledge_set_id,
    )
