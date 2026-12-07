# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The internal listener (ADR 0020): the two operations M10 calls, over the real adapter.

Mounting is itself part of the test. ``mount_internal`` refuses a contract whose implementation is
missing an operation, and refuses to serve a mutating one without the idempotency tables in the
callee's own schema -- so an app that builds at all has proved both, and these tests then prove
the two operations the slice serves answer correctly through it.

What the adapter decides, and is checked here because nothing else would notice it changing:

* only the services a declaration names may call an operation (``callers``);
* only the credential kinds it names (``kinds``);
* a mutating call needs an ``Idempotency-Key``, and the same key does not run the handler twice;
* ``claim_is_current`` takes **no** credential at all, which is why it is reachable with no
  ``OAF-On-Behalf-Of`` header and answers a boolean and nothing else.
"""

from typing import Any

import psycopg
import pytest
from httpx import ASGITransport, AsyncClient
from oaf_kernel.contracts.m06_agents import PinnedAgentTool
from oaf_kernel.contracts.m09_orchestrator import OrchestratorInternalV1, ToolPin
from oaf_kernel.internal.contract import declared_operations
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.app import create_internal_app
from oaf_orchestrator.settings import Settings
from tests.db.support import AGENT_ID, start_request, wiring
from tests.dbfixtures import Credential, Rows
from tests.fakes import frozen_agent

PATH = "/internal/m09/v1"


def app(engine: AsyncEngine, service: Any):
    return create_internal_app(Settings(), engine=engine, service=service)


async def call(
    built: Any,
    operation: str,
    body: dict[str, Any],
    *,
    token: str,
    caller: Credential | None = None,
    key: str | None = "idem-internal-1",
) -> tuple[int, dict[str, Any]]:
    headers = {"Authorization": f"Service {token}"}
    if caller is not None:
        headers.update(caller.behalf())
    if key is not None:
        headers["Idempotency-Key"] = key
    async with AsyncClient(
        transport=ASGITransport(app=built), base_url="http://orchestrator"
    ) as client:
        response = await client.post(f"{PATH}/{operation}", headers=headers, json=body)
    return response.status_code, response.json()


def test_the_internal_app_mounts_every_declared_operation(
    app_engine: AsyncEngine, worker_engine: AsyncEngine
) -> None:
    """Built at all means the adapter found all of them and the idempotency tables exist."""
    kit = wiring(app_engine, worker_engine)
    built = app(app_engine, kit.service)
    paths = {route.path for route in built.routes}  # type: ignore[attr-defined]
    for operation in declared_operations(OrchestratorInternalV1):
        assert f"{PATH}/{operation.name}" in paths


async def test_report_box_state_takes_a_runs_report_and_refuses_a_stale_claim(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'running', fencing = 3 WHERE id = %s",
        (run.id.partition("_")[2],),
    )
    box = rows.run_credential_for(run.id, caller.tenant_id)
    built = app(app_engine, kit.service)
    token = rows.service("runner")

    status, body = await call(
        built,
        "report_box_state",
        {"run_id": run.id, "fencing": 3, "state": "lost", "reason": "runner_offline"},
        token=token,
        caller=box,
        key="report-1",
    )
    assert status == 200, body
    events = await kit.service.read_events(caller.context(), run.id, None, 50)
    assert [event.type for event in events.items][-1] == "run.box.lost"
    assert events.items[-1].payload == {"reason": "runner_offline"}

    status, body = await call(
        built,
        "report_box_state",
        {"run_id": run.id, "fencing": 2, "state": "lost", "reason": "runner_offline"},
        token=token,
        caller=box,
        key="report-stale",
    )
    assert (status, body["error"]["code"]) == (409, "run_operation.stale_fencing")


async def test_a_duplicate_report_does_not_run_twice(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """ADR 0020 point 6: the same key replays the stored answer, so the event is written once.

    Without it a retry after a lost response would add a second ``run.box.exited`` to the run's
    history, and the run's own record of what happened would say the box exited twice.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'running', fencing = 1 WHERE id = %s",
        (run.id.partition("_")[2],),
    )
    box = rows.run_credential_for(run.id, caller.tenant_id)
    built = app(app_engine, kit.service)
    token = rows.service("runner")
    body = {"run_id": run.id, "fencing": 1, "state": "exited", "reason": "finished"}

    for _attempt in range(3):
        status, answer = await call(
            built, "report_box_state", body, token=token, caller=box, key="one-key"
        )
        assert status == 200, answer

    events = await kit.service.read_events(caller.context(), run.id, None, 50)
    assert [event.type for event in events.items].count("run.box.exited") == 1


async def test_a_mutating_call_without_an_idempotency_key_is_refused(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    box = rows.run_credential_for(run.id, caller.tenant_id)
    built = app(app_engine, kit.service)
    status, body = await call(
        built,
        "report_box_state",
        {"run_id": run.id, "fencing": 1, "state": "exited", "reason": None},
        token=rows.service("runner"),
        caller=box,
        key=None,
    )
    assert status == 400
    assert body["error"]["code"] == "request.validation"


async def test_only_the_declared_caller_may_report(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    """``report_box_state``'s ``callers`` is ``{"runner"}``: the gateway may not report a box."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    box = rows.run_credential_for(run.id, caller.tenant_id)
    built = app(app_engine, kit.service)
    status, body = await call(
        built,
        "report_box_state",
        {"run_id": run.id, "fencing": 1, "state": "exited", "reason": None},
        token=rows.service("api"),
        caller=box,
        key="wrong-caller",
    )
    assert (status, body["error"]["code"]) == (403, "auth.forbidden")


async def test_a_session_may_not_report_a_box(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    """``kinds`` is ``{"run"}``: a person's session is not a box, however it was forwarded."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    built = app(app_engine, kit.service)
    status, body = await call(
        built,
        "report_box_state",
        {"run_id": run.id, "fencing": 1, "state": "exited", "reason": None},
        token=rows.service("runner"),
        caller=caller,
        key="session-report",
    )
    assert status == 403
    assert body["error"]["code"] == "auth.credential_kind_not_accepted"


async def test_claim_is_current_answers_with_no_credential(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """A boolean about one run, through a definer keyed on the run row (ADR 0020 point 4).

    No ``OAF-On-Behalf-Of`` header at all: the box sweeper holds no tenant credential, which is the
    whole reason this operation is served by a definer rather than by a scoped read.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'running', fencing = 2, "
        "lease_expires_at = now() + interval '30 seconds' WHERE id = %s",
        (run.id.partition("_")[2],),
    )
    built = app(app_engine, kit.service)
    token = rows.service("runner")

    status, body = await call(
        built, "claim_is_current", {"run_id": run.id, "fencing": 2}, token=token, key=None
    )
    assert (status, body) == (200, {"current": True})
    status, body = await call(
        built, "claim_is_current", {"run_id": run.id, "fencing": 1}, token=token, key=None
    )
    assert (status, body) == (200, {"current": False})


async def test_claim_is_current_refuses_a_forwarded_credential(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    """``kinds=None`` means no credential is accepted, not that any is.

    Forwarding one would open a tenant-scoped transaction for an operation whose whole point is
    that it needs none, and the adapter refuses it.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    built = app(app_engine, kit.service)
    status, body = await call(
        built,
        "claim_is_current",
        {"run_id": run.id, "fencing": 1},
        token=rows.service("runner"),
        caller=caller,
        key=None,
    )
    assert status == 403
    assert body["error"]["code"] == "auth.credential_kind_not_accepted"


async def test_get_run_pins_answers_a_box_its_own_runs_pins_and_nothing_else(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    """``get_run_pins`` over the adapter, as oaf-api's box-start checks and oaf-runner call it:
    the run's own credential reads its run's package pins, digest included; another run of the
    same tenant and a run that does not exist get the same 404 (oaf-orchestrator#83)."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    digest = "sha256:" + "d" * 64
    kit.agents.publish(
        AGENT_ID,
        1,
        frozen_agent().model_copy(
            update={
                "tools": (
                    PinnedAgentTool(
                        pin=ToolPin(
                            package="pkg.delta",
                            package_version="2.0.0",
                            tool_id="pkg.delta.read",
                            schema_version=1,
                            identity_digest=digest,
                        )
                    ),
                )
            }
        ),
    )
    run = await kit.service.start_run(caller.context(), start_request(key="pins-own"))
    neighbour = await kit.service.start_run(caller.context(), start_request(key="pins-other"))
    box = rows.run_credential_for(run.id, caller.tenant_id)
    built = app(app_engine, kit.service)

    for service in ("api", "runner"):
        status, body = await call(
            built,
            "get_run_pins",
            {"run_id": run.id},
            token=rows.service(service),
            caller=box,
            key=None,
        )
        assert status == 200, body
        assert body["packages"] == [
            {"package": "pkg.delta", "version": "2.0.0", "identity_digest": digest}
        ]
        assert body["definition"]["id"] == AGENT_ID and body["definition"]["version"] == 1

    answers = []
    for run_id in (neighbour.id, "run_" + "0" * 32):
        status, body = await call(
            built,
            "get_run_pins",
            {"run_id": run_id},
            token=rows.service("api"),
            caller=box,
            key=None,
        )
        answers.append((status, body["error"]["code"]))
    assert answers == [(404, "run.not_found"), (404, "run.not_found")]


async def test_a_kind_this_slice_has_no_actor_for_is_refused(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    """``delegation`` reaches no run read.

    The declaration admits ``delegation`` on ``start_run`` (phase 5's installations), and M9 can
    name no honest actor for it today: an actor is written into every event a credential causes,
    so the resolver refuses rather than guesses. On ``get_run`` the adapter refuses its kind before
    any lookup.
    """
    caller = rows.credential("delegation")
    kit = wiring(app_engine, worker_engine)
    built = app(app_engine, kit.service)
    status, body = await call(
        built,
        "get_run",
        {"run_id": "run_00000000000000000000000000000001"},
        token=rows.service("api"),
        caller=caller,
        key=None,
    )
    assert status == 403
    assert body["error"]["code"] == "auth.credential_kind_not_accepted"


async def test_a_job_reads_a_run_of_its_own_tenant_only_through_the_wall(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    """oaf-kernel#211 (on the pinned kernel): ``get_run`` admits ``job`` from ``api`` for a run of
    the job's own tenant, behind the tenant wall alone. A run id its tenant does not have is
    ``run.not_found``, never the kind refusal it was before the pin."""
    kit = wiring(app_engine, worker_engine)
    built = app(app_engine, kit.service)
    status, body = await call(
        built,
        "get_run",
        {"run_id": "run_00000000000000000000000000000001"},
        token=rows.service("api"),
        caller=rows.credential("job"),
        key=None,
    )
    assert (status, body["error"]["code"]) == (404, "run.not_found")


async def test_internal_cancel_is_scoped_to_the_forwarded_tenant(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    """``cancel_run`` over the internal door: another tenant's run id names nothing.

    The same wall as the public route, reached through the adapter's own resolver: tenant B's
    session gets ``run.not_found`` for tenant A's run and A's run is untouched; A's own session
    cancels it.
    """
    owner = rows.credential("session")
    other = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    built = app(app_engine, kit.service)
    run = await kit.service.start_run(owner.context(), start_request())
    token = rows.service("api")

    status, body = await call(
        built, "cancel_run", {"run_id": run.id}, token=token, caller=other, key="idem-cancel-b"
    )
    assert (status, body["error"]["code"]) == (404, "run.not_found")
    assert (await kit.service.get_run(owner.context(), run.id)).status == "queued"

    status, body = await call(
        built,
        "cancel_run",
        {"run_id": run.id, "reason": "by_hand"},
        token=token,
        caller=owner,
        key="idem-cancel-a",
    )
    assert status == 200
    assert (body["status"], body["status_reason"]) == ("cancelled", "by_hand")


_CONSUME = {
    "action_id": "pact_00000000000000000000000000000001",
    "call": {
        "operation_id": "publish_agent",
        "target_kind": "agent",
        "target_id": "agt_00000000000000000000000000000001",
        "revision": 1,
    },
    "content_hash": "sha256:chosen-by-the-caller",
}


@pytest.mark.parametrize("service", ["runner", "worker", "orchestrator", "triggers", "auth"])
async def test_only_oaf_api_may_consume_an_approved_action(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, service: str
) -> None:
    """``consume_approved_action`` takes the target's current ``content_hash`` from its caller, so
    only M06/M08 (oaf-api, service ``api``), which compute it from their own draft, may call it.
    A box holds a run credential and the ``runner`` token: with either, or any other service, the
    adapter refuses before the handler, so no run can name the hash it is checked against."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    box = rows.run_credential_for(run.id, caller.tenant_id)
    built = app(app_engine, kit.service)
    status, body = await call(
        built,
        "consume_approved_action",
        _CONSUME,
        token=rows.service(service),
        caller=box,
        key=f"consume-{service}",
    )
    assert (status, body["error"]["code"]) == (403, "auth.forbidden")
    # The same run credential forwarded by oaf-api reaches the handler, which answers for the
    # action itself: the refusal above is the caller check, not something about the request.
    status, body = await call(
        built,
        "consume_approved_action",
        _CONSUME,
        token=rows.service("api"),
        caller=box,
        key=f"consume-api-{service}",
    )
    assert (status, body["error"]["code"]) == (403, "pending_action.not_approved")
