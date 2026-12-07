# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Knowledge ingestion as a system run (P3-5b, ADR 0005 rule 7) against a real database: the start
M06 makes, the scope it records, and the box its claim builds.
"""

from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, StartRunRequest
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import to_uuid

from tests.db.support import AGENT_ID, wiring
from tests.dbfixtures import Rows
from tests.fakes import INGESTION_IMAGE, PROVIDER_ID

SET_ID = "ks_00000000000000000000000000000001"


def _input(agent: str = AGENT_ID, *, embedding: bool = True) -> dict[str, Any]:
    return {
        "knowledge_set_id": SET_ID,
        "agent_id": agent,
        "embedding_model": (
            {"provider_id": PROVIDER_ID, "model_name": "embed-1"} if embedding else None
        ),
        "sources": [{"source_id": "ksrc_1", "kind": "text", "name": "a", "language": "en"}],
    }


def _start(payload: dict[str, Any] | None = None, *, agent: str = AGENT_ID) -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(
            kind="system", id=agent, version=1, system_task="knowledge_ingestion"
        ),
        input=_input() if payload is None else payload,
        idempotency_key=f"knowledge_ingestion:{SET_ID}",
    )


async def test_an_ingestion_start_records_the_set_and_the_embedding_provider_only(
    app_engine, worker_engine, rows: Rows, mint: str, su: psycopg.Connection
) -> None:
    kit = wiring(app_engine, worker_engine)
    editor = rows.credential("session")
    run = await kit.service.start_run(editor.context(), _start())
    assert (run.kind, run.definition.kind, run.definition.system_task) == (
        "system",
        "system",
        "knowledge_ingestion",
    )
    # The editor's permission on this agent, asked before anything was written.
    assert ("agent.edit", "agent", AGENT_ID) in kit.identity.targets
    scope = kit.identity.scopes[run.id]
    assert (scope.agent_id, scope.knowledge_set_id) == (AGENT_ID, SET_ID)
    assert scope.providers == frozenset({PROVIDER_ID})
    assert (scope.bound_connection_ids, scope.child_refs) == (frozenset(), frozenset())
    assert scope.on_behalf_of_user_id is None and scope.allowed_operations is None
    # One-shot: it shares the assistant's insert, and not its long-lived marker (#115).
    long_lived = su.execute(
        "SELECT long_lived FROM m09_orchestrator.runs WHERE id = %s", (to_uuid(run.id, "run"),)
    ).fetchone()
    assert long_lived == (False,)
    # A retry with M06's key is the same run.
    again = await kit.service.start_run(editor.context(), _start())
    assert again.id == run.id and kit.log.operations().count("record_run_scope") == 1


async def test_an_ingestion_start_is_refused_for_another_agents_set_or_without_edit(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    kit = wiring(app_engine, worker_engine)
    editor = rows.credential("session")
    other = "agt_00000000000000000000000000000009"
    with pytest.raises(ApiError) as mismatch:
        await kit.service.start_run(editor.context(), _start(_input(agent=other)))
    assert (mismatch.value.code, mismatch.value.details) == (
        "request.validation",
        {"field": "input.agent_id"},
    )
    with pytest.raises(ApiError) as malformed:
        await kit.service.start_run(editor.context(), _start({"knowledge_set_id": SET_ID}))
    assert malformed.value.code == "request.validation"
    no_task = _start().model_copy(
        update={"definition": DefinitionRef(kind="system", id=AGENT_ID, version=1)}
    )
    with pytest.raises(ApiError) as unknown:
        await kit.service.start_run(editor.context(), no_task)
    assert unknown.value.code == "run.definition_not_found"
    kit.identity.refuse_targets.add(AGENT_ID)
    with pytest.raises(ApiError) as refused:
        await kit.service.start_run(editor.context(), _start())
    assert refused.value.code == "auth.forbidden"
    assert kit.identity.scopes == {}, "a refused start records no scope"


async def test_an_ingestion_claim_starts_a_system_box_with_the_embedding_route_only(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    kit = wiring(app_engine, worker_engine, ingestion_image=INGESTION_IMAGE)
    editor = rows.credential("session")
    run = await kit.service.start_run(editor.context(), _start())
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run.id and active.verdict is None
    spec = kit.runner.specs[-1]
    assert (spec.kind, spec.image, spec.engine_spec) == ("system", INGESTION_IMAGE, None)
    assert [(r.route, r.provider_id, r.connection_id) for r in spec.routes] == [
        (f"provider-{PROVIDER_ID}", PROVIDER_ID, None)
    ]
    assert spec.packages == [] and spec.minted == [] and spec.injected == []
    assert spec.credential_free_hosts == [], "a text source names no host"
    # The box reads its own input with its run credential.
    own = await kit.service.get_run(active.ctx, run.id)
    assert own.input is not None and own.input["knowledge_set_id"] == SET_ID
    await kit.worker._stop_heartbeat(active)


async def test_an_ingestion_with_no_embedding_model_gets_no_route(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    kit = wiring(app_engine, worker_engine, ingestion_image=INGESTION_IMAGE)
    run = await kit.service.start_run(
        rows.credential("session").context(), _start(_input(embedding=False))
    )
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run.id
    assert kit.runner.specs[-1].routes == []
    assert kit.identity.scopes[run.id].providers == frozenset()
    await kit.worker._stop_heartbeat(active)


async def test_an_ingestion_run_with_no_image_fails_at_its_start(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    kit = wiring(app_engine, worker_engine)
    editor = rows.credential("session")
    run = await kit.service.start_run(editor.context(), _start())
    active = await kit.worker.claim_and_start()
    assert active is not None
    await kit.worker.drive(active)
    ended = await kit.service.get_run(editor.context(), run.id)
    assert (ended.status, ended.status_reason) == ("failed", "engine.not_found")
    assert "start_box" not in kit.log.operations()


async def test_an_ingestion_claim_gives_the_box_its_url_sources_hosts(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """oaf-orchestrator#6 item 5: each URL source's host, and nothing else, in the box spec."""
    kit = wiring(app_engine, worker_engine, ingestion_image=INGESTION_IMAGE)
    payload = _input(embedding=False)
    payload["sources"] = [
        *payload["sources"],
        {
            "source_id": "ksrc_2",
            "kind": "url",
            "name": "b",
            "language": "en",
            "url": "https://docs.example.com/guide",
        },
        {
            "source_id": "ksrc_3",
            "kind": "url",
            "name": "c",
            "language": "en",
            "url": "https://10.0.0.5/admin",
        },
    ]
    run = await kit.service.start_run(rows.credential("session").context(), _start(payload))
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run.id and active.verdict is None
    assert kit.runner.specs[-1].credential_free_hosts == ["docs.example.com"]
    await kit.worker._stop_heartbeat(active)
