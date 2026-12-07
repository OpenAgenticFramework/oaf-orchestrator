# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The ``RunScope`` an agent run records (P3-5b): ``agent_runs.scope`` alone, then what
``start_run`` actually tells M01 against a real database
(``test_run_scope_carries_thread_knowledge_and_providers``)."""

import pytest
from oaf_kernel.contracts.m06_agents import AgentVersionRef, ModelChoice
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef

from oaf_orchestrator.agent_runs.scope import agent_scope, version_ref
from tests.db.support import AGENT_ID, start_request, wiring
from tests.dbfixtures import Rows
from tests.fakes import PROVIDER_ID, frozen_agent, memory_agent

AGENT = "agt_" + "a" * 32
CHILD = "agt_" + "b" * 32
FALLBACK = "prv_" + "f" * 32
KSET = "kset_" + "1" * 32


def test_agent_scope_carries_every_field_from_the_frozen_version() -> None:
    base = frozen_agent()
    frozen = base.model_copy(
        update={
            "model": base.model.model_copy(
                update={
                    "fallback": (ModelChoice(provider_id=FALLBACK, model_name="other"),),
                    "provider_ids": frozenset({PROVIDER_ID, FALLBACK}),
                }
            ),
            "knowledge_set_id": KSET,
            "knowledge_mode": "indexed",
            "bound_connection_ids": frozenset({"con_" + "c" * 32}),
            "child_agents": (AgentVersionRef(id=CHILD, version=3),),
        }
    )
    scope = agent_scope(
        frozen,
        definition=DefinitionRef(kind="agent", id=AGENT, version=2),
        started_by="usr_planted",
        thread_id="thr_planted",
    )
    assert scope.version_ref == f"agent:{AGENT}:2"
    assert scope.providers == {PROVIDER_ID, FALLBACK}  # the model and its fallback (R22)
    assert scope.child_refs == {f"agent:{CHILD}:3", CHILD}
    assert (scope.agent_id, scope.thread_id, scope.knowledge_set_id) == (
        AGENT,
        "thr_planted",
        KSET,
    )
    assert scope.bound_connection_ids == {"con_" + "c" * 32}
    # An agent run never acts on anyone's behalf: that is the assistant's alone (R12).
    assert scope.on_behalf_of_user_id is None and scope.allowed_operations is None


def test_a_test_run_is_pinned_to_its_snapshot() -> None:
    snapshot = DefinitionRef(kind="agent", id=AGENT, test_snapshot_id="snp_planted")
    assert version_ref(snapshot) == f"agent:{AGENT}:snp_planted"
    scope = agent_scope(frozen_agent(), definition=snapshot, started_by="usr_planted")
    assert scope.version_ref == f"agent:{AGENT}:snp_planted" and scope.thread_id is None


def test_a_definition_with_no_pin_is_refused() -> None:
    with pytest.raises(ValueError):
        version_ref(DefinitionRef(kind="agent", id=AGENT))


async def test_run_scope_carries_thread_knowledge_and_providers(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    base = memory_agent()
    kit.agents.publish(
        AGENT_ID,
        3,
        base.model_copy(
            update={
                "model": base.model.model_copy(
                    update={
                        "fallback": (ModelChoice(provider_id=FALLBACK, model_name="other"),),
                        "provider_ids": frozenset({PROVIDER_ID, FALLBACK}),
                    }
                ),
                "knowledge_set_id": KSET,
                "knowledge_mode": "prompt",
            }
        ),
    )
    run = await kit.service.start_run(
        caller.context(), start_request(version=3, thread_key="planted-thread")
    )
    scope = kit.identity.scopes[run.id]
    assert run.thread_id is not None
    assert (scope.agent_id, scope.thread_id, scope.knowledge_set_id) == (
        AGENT_ID,
        run.thread_id,
        KSET,
    )
    assert scope.providers == {PROVIDER_ID, FALLBACK}
    assert scope.version_ref == f"agent:{AGENT_ID}:3"
