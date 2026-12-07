# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``start_run`` under an alert rule's bound ``job`` (contract M9 *Amendments (2026-11-20,
glue#372)*, P4S-40; oaf-api#64), against the real database.

M13 delivers an alert whose channel is a workflow by starting that workflow under a ``job``
credential M01 minted bound to the rule: ``bound_source_kind = "alert_rule"``, ``bound_scope =
{"alert_rule_id", "workflow_id"}``, read by M9 through the real ``oaf.current_job_binding()``.

What each part proves:

* the two kernel names (``M09OrchestratorSuite``), under their own names: the bound job starts its
  rule's workflow at the published version, in its own tenant, and a replay of the key is the same
  run; every other workflow, version, definition kind, a test run, a thread, a firing's job, a
  plain job and another tenant's binding are refused, and nothing is written in any tenant;
* the refusal is decided before M08 is read and before the key is claimed (no ``get_frozen``, no
  ``record_run_scope``, no ``run_idempotency`` row);
* the bound workflow with no live version answers ``run.definition_not_published``;
* M01 is asked for ``workflow.run`` on exactly that workflow, never ``workflow.edit``, and a
  refusal there starts nothing;
* the job writes ``runs``, ``run_seq``, ``run_events`` and ``run_idempotency`` under its own
  credential (section 1), and the internal door admits it from ``api`` only.
"""

import hashlib
import secrets
import uuid
from typing import Any

import psycopg
import pytest
from httpx import ASGITransport, AsyncClient
from oaf_kernel.context import Actor, TenantContext
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, StartRunRequest
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid, new_id
from psycopg.types.json import Jsonb
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.app import create_internal_app
from oaf_orchestrator.settings import Settings
from tests.db.support import Wiring, wiring
from tests.dbfixtures import Credential, Rows
from tests.fakes import frozen_agent, frozen_workflow
from tests.interpreter.support import edge, node

PATH = "/internal/m09/v1"
WF = "wf_" + "a" * 32
OTHER = "wf_" + "b" * 32
AGT = "agt_" + "c" * 32


def graph(version: int, workflow_id: str = WF) -> Any:
    return frozen_workflow(
        [node("manual", "trigger.manual"), node("done", "logic.merge", inputs=1)],
        [edge("manual", "done", "main", "in_1")],
        version=version,
        workflow_id=workflow_id,
    )


def alert_job_credential(
    rows: Rows,
    workflow_id: str | None,
    tenant: uuid.UUID | None = None,
    *,
    source_kind: str = "alert_rule",
    expired: bool = False,
) -> Credential:
    """The harness step for ``M09Harness.alert_job_context``: a live ``job`` credential of
    ``tenant`` bound to a new alert rule whose channel targets ``workflow_id``, as
    ``oaf.dequeue_job()`` mints it (oaf-api#64). ``workflow_id=None`` is a plain job, bound to
    nothing. ``subject`` holds the credential's own id, as a firing's does."""
    tenant = tenant or uuid.uuid4()
    value = secrets.token_hex(32)
    hashed = hashlib.sha256(value.encode()).hexdigest()
    expires = "now() - interval '1 minute'" if expired else "now() + interval '10 minutes'"
    if workflow_id is None:
        row = rows.su.execute(
            "INSERT INTO oaf.credentials (hash, tenant_id, kind, expires_at) "
            f"VALUES (%s, %s, 'job', {expires}) RETURNING credential_id",
            (hashed, tenant),
        ).fetchone()
    else:
        rule = new_id("alr")
        row = rows.su.execute(
            "INSERT INTO oaf.credentials (hash, tenant_id, kind, expires_at, bound_source_kind, "
            f"bound_source_id, bound_scope) VALUES (%s, %s, 'job', {expires}, %s, %s, %s) "
            "RETURNING credential_id",
            (
                hashed,
                tenant,
                source_kind,
                uuid.UUID(rule.partition("_")[2]),
                # M01 records scope ids as uuid text (``oaf.dequeue_job()``, oaf-api#64).
                Jsonb(
                    {
                        "alert_rule_id": rule.partition("_")[2],
                        "workflow_id": str(uuid.UUID(workflow_id.partition("_")[2])),
                    }
                ),
            ),
        ).fetchone()
    assert row is not None
    rows.hashes.append(hashed)
    return Credential(value, hashed, from_uuid(tenant, "ten"), "job", row[0])


def job(cred: Credential) -> TenantContext:
    """The context the internal door resolves for a bound job: named by its own credential id."""
    return cred.context(actor=Actor(kind="job", id=from_uuid(cred.subject, "cred")))


def alert_start(workflow_id: str, version: int, key: str | None = None) -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(kind="workflow", id=workflow_id, version=version),
        input={
            "condition": "workflow_failed",
            "subject_kind": "workflow",
            "subject_id": workflow_id,
            "details": {},
        },
        idempotency_key=key or new_id("idm"),
    )


def counts(su: psycopg.Connection) -> tuple[int, ...]:
    found = su.execute(
        "SELECT (SELECT count(*) FROM m09_orchestrator.runs), "
        "(SELECT count(*) FROM m09_orchestrator.run_seq), "
        "(SELECT count(*) FROM m09_orchestrator.run_events), "
        "(SELECT count(*) FROM m09_orchestrator.run_idempotency)"
    ).fetchone()
    assert found is not None
    return tuple(found)


def published(app_engine: AsyncEngine, worker_engine: AsyncEngine) -> Wiring:
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(graph(1))
    kit.workflows.publish(graph(2))  # WF is live at 2
    kit.workflows.publish(graph(1, OTHER))
    kit.agents.publish(AGT, 1, frozen_agent())
    return kit


async def test_alert_job_starts_its_rules_published_workflow(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    kit = published(app_engine, worker_engine)
    cred = alert_job_credential(rows, WF)
    request = alert_start(WF, 2)

    run = await kit.service.start_run(job(cred), request)
    assert run.status == "queued"
    assert (run.definition.kind, run.definition.id, run.definition.version) == ("workflow", WF, 2)
    # Section 1: the four tables, written under the job's own credential.
    assert counts(su) == (1, 1, 1, 1)
    started = su.execute(
        "SELECT tenant_id, started_by_kind, started_by_id, kind FROM m09_orchestrator.runs"
    ).fetchone()
    assert started is not None
    assert (from_uuid(started[0], "ten"), started[1], started[2], started[3]) == (
        cred.tenant_id,
        "job",
        from_uuid(cred.subject, "cred"),
        "workflow",
    )
    # M01 was asked for the start's own action on this workflow, and nothing broader.
    assert ("workflow.run", "workflow", WF) in kit.identity.targets
    assert not [t for t in kit.identity.targets if t[0] == "workflow.edit"]
    assert kit.identity.scopes[run.id].version_ref == f"workflow:{WF}:2"
    # A person of the tenant sees it; the same key is the same run.
    session = rows.credential("session", tenant=uuid.UUID(cred.tenant_id.partition("_")[2]))
    assert (await kit.service.get_run(session.context(), run.id)).id == run.id
    assert (await kit.service.start_run(job(cred), request)).id == run.id
    assert counts(su) == (1, 1, 1, 1)


async def test_alert_job_start_refused_for_another_workflow_version_or_tenant(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    kit = published(app_engine, worker_engine)
    cred = alert_job_credential(rows, WF)
    tenant = uuid.UUID(cred.tenant_id.partition("_")[2])
    refused = [
        alert_start(OTHER, 1),  # another workflow that exists
        alert_start("wf_" + "9" * 32, 1),  # and one that does not
        alert_start(WF, 1),  # another version of W
        alert_start(WF, 3),  # and one that does not exist yet
        StartRunRequest(
            definition=DefinitionRef(kind="agent", id=AGT, version=1),
            input={},
            idempotency_key=new_id("idm"),
        ),
        alert_start(WF, 2).model_copy(update={"test": True}),
        alert_start(WF, 2).model_copy(update={"thread_key": "planted-thread"}),
        alert_start(WF, 2).model_copy(update={"conversation_id": "cnv_" + "1" * 32}),
        StartRunRequest(
            definition=DefinitionRef(kind="workflow", id=WF, test_snapshot_id="snp_planted"),
            input={},
            test=True,
            idempotency_key=new_id("idm"),
        ),
    ]
    for request in refused:
        with pytest.raises(ApiError) as forbidden:
            await kit.service.start_run(job(cred), request)
        assert (forbidden.value.code, forbidden.value.status) == ("auth.forbidden", 403), (
            request.definition
        )

    # A firing's job, a plain job, a dead binding and a binding of another kind naming W.
    wrong = [
        alert_job_credential(rows, WF, tenant, source_kind="webhook_firing"),
        alert_job_credential(rows, None, tenant),
        alert_job_credential(rows, WF, tenant, expired=True),
        alert_job_credential(rows, WF, tenant, source_kind="oauth_flow"),
    ]
    for other in wrong:
        with pytest.raises(ApiError) as forbidden:
            await kit.service.start_run(job(other), alert_start(WF, 2))
        assert forbidden.value.code in ("auth.forbidden", "auth.unauthenticated")

    # Tenant B's rule names W's id, which is no workflow of B. This stub of M08 is not walled
    # by tenant, so B's M08 is planted as having no live W; the real M08 answers the same from
    # its wall. Refused, and nothing starts in either tenant.
    elsewhere = alert_job_credential(rows, WF)
    kit.workflows.stop(WF)
    with pytest.raises(ApiError):
        await kit.service.start_run(job(elsewhere), alert_start(WF, 2))
    kit.workflows.publish(graph(2))

    # Decided before M08's frozen read, the scope and the key: nothing of the run was touched.
    assert counts(su) == (0, 0, 0, 0)
    assert not [c for c in kit.log.calls if c[1] in ("get_frozen", "record_run_scope")]
    assert not [t for t in kit.identity.targets if t[0] == "workflow.run" and t[2] != WF]

    # The control: the same credential does start W at its published version.
    assert (await kit.service.start_run(job(cred), alert_start(WF, 2))).definition.id == WF


async def test_alert_job_start_of_its_workflow_with_no_live_version(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """The bound workflow stopped (or never there) between the rule and the alert: the answer is
    the definition's, which M13 settles as not configured, and nothing is written."""
    kit = published(app_engine, worker_engine)
    kit.workflows.stop(WF)
    for workflow_id in (WF, "wf_" + "8" * 32):
        cred = alert_job_credential(rows, workflow_id)
        with pytest.raises(ApiError) as refused:
            await kit.service.start_run(job(cred), alert_start(workflow_id, 2))
        assert (refused.value.code, refused.value.status) == ("run.definition_not_published", 409)
    assert counts(su) == (0, 0, 0, 0)


async def test_alert_job_start_refused_by_m01_starts_nothing(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    kit = published(app_engine, worker_engine)
    kit.identity.refuse_targets.add(WF)
    with pytest.raises(ApiError) as refused:
        await kit.service.start_run(job(alert_job_credential(rows, WF)), alert_start(WF, 2))
    assert (refused.value.code, refused.value.status) == ("auth.forbidden", 403)
    assert counts(su) == (0, 0, 0, 0)


async def _internal(
    built: Any, body: dict[str, Any], *, token: str, caller: Credential, key: str
) -> tuple[int, dict[str, Any]]:
    headers = {"Authorization": f"Service {token}", "Idempotency-Key": key, **caller.behalf()}
    async with AsyncClient(transport=ASGITransport(app=built), base_url="http://o") as client:
        response = await client.post(f"{PATH}/start_run", headers=headers, json=body)
    return response.status_code, response.json()


async def test_the_internal_door_admits_the_alert_job_from_api_only(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    kit = published(app_engine, worker_engine)
    built = create_internal_app(Settings(), engine=app_engine, service=kit.service)
    cred = alert_job_credential(rows, WF)
    body = alert_start(WF, 2).model_dump(mode="json")

    status, answer = await _internal(
        built, body, token=rows.service("triggers"), caller=cred, key="from-triggers"
    )
    assert (status, answer["error"]["code"]) == (403, "auth.forbidden"), answer
    assert counts(su) == (0, 0, 0, 0)

    status, answer = await _internal(
        built, body, token=rows.service("api"), caller=cred, key="from-api"
    )
    assert status == 200, answer
    definition = answer["definition"]
    assert (definition["kind"], definition["id"], definition["version"]) == ("workflow", WF, 2)
    assert counts(su) == (1, 1, 1, 1)
