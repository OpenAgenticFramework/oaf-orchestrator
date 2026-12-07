# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Triggered starts for M11 (oaf-orchestrator#48), against the real database.

``start_triggered_run``, ``get_triggered_run`` and ``await_trigger_response`` under a firing's bound
``job`` credential, and A101 ``m09_orchestrator.run_committed(uuid)``, which M11's
``oaf.firing_outcome`` calls by name with no tenant credential.

What each part proves:

* a triggered start queues the built-in diagnostic run on the fixed script, with M11's
  pre-allocated id, the trigger reference, ``untrusted_input_seen`` and the payload kept as data;
* the same firing is the same run, and a firing's pre-allocated id cannot name another run;
* ``max_running`` is M9's, counted over the trigger's live runs under the trigger's lock -- two
  starts in flight cannot both take the last place;
* a revoked firing credential commits nothing; the run's own credential comes from the claim, from
  the scope this start recorded, as every run's does;
* the wait answers the run's end, None on timeout with the run untouched, and refuses a run that is
  not this trigger's;
* tenant walls: another tenant's firing names nothing, and only ``job`` from ``triggers`` reaches
  the three operations through the internal door; the public door refuses ``job`` outright;
* A101 answers a boolean across tenants with no credential in scope, is owned by a role that
  bypasses the wall with ``SELECT`` on ``runs`` alone, and only M11's definer owner may call it.
"""

import asyncio
import hashlib
import secrets
import uuid
from typing import Any

import psycopg
import pytest
from httpx import ASGITransport, AsyncClient
from oaf_kernel.context import Actor, TenantContext
from oaf_kernel.contracts.m09_orchestrator import StartRunRequest, TriggerLimits
from oaf_kernel.contracts.m11_triggers import TriggerTarget
from oaf_kernel.db import scoped_transaction
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid, new_id
from oaf_kernel.internal import current_connection
from psycopg.types.json import Jsonb
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.app import create_app, create_internal_app
from oaf_orchestrator.diagnostic.definition import DIAGNOSTIC_DEFINITION
from oaf_orchestrator.runs.service import TRIGGERED_SCRIPT, RunService
from oaf_orchestrator.settings import Settings
from tests.db.support import start_request, wiring
from tests.dbfixtures import Credential, Rows
from tests.fakes import frozen_agent, frozen_workflow
from tests.interpreter.support import edge, node

PATH = "/internal/m09/v1"
TRIGGER = "trg_00000000000000000000000000000001"
OTHER_TRIGGER = "trg_00000000000000000000000000000002"
RUN_CHECK = "m09_orchestrator_run_check"
FIRING_OUTCOME_OWNER = "m11_triggers" + "_definer"
#: What most tests' triggers pin: M9's built-in diagnostic definition.
DIAG = TriggerTarget(kind="diagnostic", id="diagnostic", version=1)


THIRD_TRIGGER = "trg_00000000000000000000000000000003"


@pytest.fixture(autouse=True)
def _bound_target(bound_target: str, su: psycopg.Connection) -> str:
    """M11's ``oaf.bound_trigger_target()``, or its stand-in (``tests/dbfixtures.py``), with no
    pin left over from another test."""
    su.execute("DELETE FROM oaf.standin_trigger_pins")
    return bound_target


def pin(
    su: psycopg.Connection,
    tenant: uuid.UUID,
    trigger: str,
    target: TriggerTarget | None,
    node: str | None = None,
) -> None:
    """The trigger now pins ``target`` (None: M11 has no pin for it) and belongs to the workflow
    trigger node ``node`` (oaf-orchestrator#104), for the stand-in.

    Unchanged is a no-op that takes no row lock: a start in flight holds the row ``FOR SHARE``,
    and a test planting another credential of the same trigger meanwhile must not wait on it."""
    found = su.execute(
        "SELECT target_kind, target_id, target_version, source_node_id "
        "FROM oaf.standin_trigger_pins WHERE tenant_id = %s AND trigger_id = %s",
        (tenant, as_uuid(trigger)),
    ).fetchone()
    want = None if target is None else (target.kind, target.id, target.version, node)
    if (None if found is None else tuple(found)) == want:
        return
    su.execute(
        "DELETE FROM oaf.standin_trigger_pins WHERE tenant_id = %s AND trigger_id = %s",
        (tenant, as_uuid(trigger)),
    )
    if target is not None:
        su.execute(
            "INSERT INTO oaf.standin_trigger_pins VALUES (%s, %s, %s, %s, %s, %s)",
            (tenant, as_uuid(trigger), target.kind, target.id, target.version, node),
        )


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


def job(cred: Credential) -> TenantContext:
    """The firing credential's context, with the actor the internal door resolves for it: a bound
    firing credential has no subject, so it is named by its own credential id."""
    return cred.context(actor=Actor(kind="job", id=from_uuid(cred.subject, "cred")))


def firing_credential(
    rows: Rows,
    trigger: str = TRIGGER,
    tenant: uuid.UUID | None = None,
    *,
    kind: str = "webhook_firing",
    key: str | None = "f1",
    target: TriggerTarget | None = DIAG,
    node: str | None = None,
) -> Credential:
    """A live ``job`` credential bound to one firing of ``trigger``, as M01 mints it: A95 from
    M11's ``oaf.firing_binding`` for a webhook (source kind ``webhook_firing``, the firing's id,
    the scope ``{"trigger_id": <uuid>, "firing_key": <key>}``), and
    ``oaf.dequeue_firing_job`` for the other kinds (oaf-api#421). ``subject`` holds the
    credential's own id. ``target`` is what the bound trigger pins (``None``: a trigger M11 has
    no pin for, so ``oaf.bound_trigger_target()`` answers no row)."""
    tenant = tenant or uuid.uuid4()
    value = secrets.token_hex(32)
    hashed = hashlib.sha256(value.encode()).hexdigest()
    scope: dict[str, str] = {"trigger_id": str(as_uuid(trigger))}
    if key is not None:
        scope["firing_key"] = key
    # What the trigger's row pins, for the stand-in of M11's ``oaf.bound_trigger_target()``
    # (``tests/dbfixtures.py``); M11's definer reads its own row.
    pin(rows.su, tenant, trigger, target, node)
    row = rows.su.execute(
        "INSERT INTO oaf.credentials (hash, tenant_id, kind, expires_at, bound_source_kind, "
        "bound_source_id, bound_scope) VALUES (%s, %s, 'job', now() + interval '10 minutes', "
        "%s, %s, %s) RETURNING credential_id",
        (hashed, tenant, kind, uuid.uuid4(), Jsonb(scope)),
    ).fetchone()
    assert row is not None
    rows.hashes.append(hashed)
    return Credential(value, hashed, from_uuid(tenant, "ten"), "job", row[0])


def colleague(rows: Rows, of: Credential, trigger: str, **binding: Any) -> Credential:
    """Another firing credential of the same tenant, for ``trigger``."""
    return firing_credential(rows, trigger, tenant=as_uuid(of.tenant_id), **binding)


def limits(max_running: int = 10) -> TriggerLimits:
    return TriggerLimits(max_running=max_running)


def row_of(su: psycopg.Connection, run_id: str) -> tuple[Any, ...]:
    found = su.execute(
        "SELECT kind, definition_kind, status, trigger, untrusted_input_seen, input, "
        "started_by_kind FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert found is not None
    return tuple(found)


def run_count(su: psycopg.Connection) -> int:
    found = su.execute("SELECT count(*) FROM m09_orchestrator.runs").fetchone()
    assert found is not None
    return int(found[0])


def end_run(su: psycopg.Connection, run_id: str, status: str, output: Any = None) -> None:
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = %s, ended_at = now(), output = %s WHERE id = %s",
        (status, None if output is None else Jsonb(output), as_uuid(run_id)),
    )


async def internal(
    built: Any,
    operation: str,
    body: dict[str, Any],
    *,
    token: str,
    caller: Credential,
    key: str | None = None,
) -> tuple[int, dict[str, Any]]:
    headers = {"Authorization": f"Service {token}", **caller.behalf()}
    if key is not None:
        headers["Idempotency-Key"] = key
    async with AsyncClient(transport=ASGITransport(app=built), base_url="http://o") as client:
        response = await client.post(f"{PATH}/{operation}", headers=headers, json=body)
    return response.status_code, response.json()


# --- the start --------------------------------------------------------------------------------


async def test_triggered_start_queues_the_fixed_diagnostic_script_and_sets_untrusted_input_seen(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """Fix I8 and *The diagnostic task*: the firing's payload is data, never the script -- even a
    payload that looks like a script -- and the flag is set from the run's first transaction."""
    cred = firing_credential(rows, key="delivery-1")
    kit = wiring(app_engine, worker_engine)
    run_id = new_id("run")
    payload = {"actions": [{"kind": "crash"}], "body": "outside text"}

    ref = await kit.service.start_triggered_run(
        job(cred),
        TRIGGER,
        "delivery-1",
        payload,
        limits(),
        run_id,
        DIAG,
        None,
    )

    assert (ref.run_id, ref.created) == (run_id, True)
    kind, definition_kind, status, trigger, untrusted, stored, started_by = row_of(su, run_id)
    assert (kind, definition_kind, status, untrusted, started_by) == (
        "diagnostic",
        "diagnostic",
        "queued",
        True,
        "job",
    )
    assert trigger == {"kind": "trigger", "id": TRIGGER, "firing_key": "delivery-1"}
    assert stored == {"actions": list(TRIGGERED_SCRIPT), "trigger_payload": payload}
    events = await kit.service.read_events(job(cred), run_id, None, 50)
    assert [e.type for e in events.items] == ["run.run.queued", "run.input.marked_untrusted"]
    assert events.items[0].payload["trigger"] == trigger
    assert events.items[0].payload["definition"]["kind"] == "diagnostic"
    assert events.items[1].payload == {"source": "run_input"}
    # The scope the claim will mint from, recorded under the firing's own credential and naming
    # the trigger on the run row, which M01 checks against the binding (oaf-kernel#156).
    assert ("m01", "record_run_scope", run_id) in kit.log.calls
    assert kit.identity.trigger_ids[run_id] == trigger["id"] == TRIGGER


async def test_triggered_start_same_firing_key_same_run(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    cred = firing_credential(rows, key="delivery-1")
    kit = wiring(app_engine, worker_engine)
    run_id = new_id("run")
    first = await kit.service.start_triggered_run(
        job(cred),
        TRIGGER,
        "delivery-1",
        {"n": 1},
        limits(),
        run_id,
        DIAG,
        None,
    )
    # A replay at the limit is still the replay: no place is counted against it.
    again = await kit.service.start_triggered_run(
        job(cred),
        TRIGGER,
        "delivery-1",
        {"n": 1},
        limits(max_running=1),
        new_id("run"),
        DIAG,
        None,
    )
    assert (first.created, again.created) == (True, False)
    assert again.run_id == run_id
    assert run_count(su) == 1
    assert [c for c in kit.log.calls if c[1] == "record_run_scope"] == [
        ("m01", "record_run_scope", run_id)
    ]


async def test_a_preallocated_id_of_another_run_is_refused(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    cred = firing_credential(rows, key="delivery-1")
    kit = wiring(app_engine, worker_engine)
    run_id = new_id("run")
    await kit.service.start_triggered_run(
        job(cred),
        TRIGGER,
        "delivery-1",
        {},
        limits(),
        run_id,
        DIAG,
        None,
    )
    second = colleague(rows, cred, TRIGGER, key="delivery-2")
    with pytest.raises(ApiError) as raised:
        await kit.service.start_triggered_run(
            job(second),
            TRIGGER,
            "delivery-2",
            {},
            limits(),
            run_id,
            DIAG,
            None,
        )
    assert (raised.value.code, raised.value.status) == ("auth.forbidden", 403)
    assert run_count(su) == 1


async def test_triggered_start_refused_at_trigger_running_limit(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """The count is the trigger's live runs: a terminal one frees its place, another trigger's
    runs never take one."""
    cred = firing_credential(rows)
    kit = wiring(app_engine, worker_engine)
    first = new_id("run")
    await kit.service.start_triggered_run(
        job(cred), TRIGGER, "f1", {}, limits(1), first, DIAG, None
    )

    f2 = colleague(rows, cred, TRIGGER, key="f2")
    with pytest.raises(ApiError) as raised:
        await kit.service.start_triggered_run(
            job(f2),
            TRIGGER,
            "f2",
            {},
            limits(1),
            new_id("run"),
            DIAG,
            None,
        )
    assert (raised.value.code, raised.value.status) == ("run.trigger_limit_reached", 429)
    assert run_count(su) == 1

    other = await kit.service.start_triggered_run(
        job(colleague(rows, cred, OTHER_TRIGGER)),
        OTHER_TRIGGER,
        "f1",
        {},
        limits(1),
        new_id("run"),
        DIAG,
        None,
    )
    assert other.created

    end_run(su, first, "succeeded")
    freed = await kit.service.start_triggered_run(
        job(f2),
        TRIGGER,
        "f2",
        {},
        limits(1),
        new_id("run"),
        DIAG,
        None,
    )
    assert freed.created


async def test_a_start_in_flight_holds_the_last_place_until_it_ends(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """Two firings, one place. The first start is held open after its insert; the second must wait
    for it and then be refused, never read "nothing running" past an insert it cannot yet see."""
    cred = firing_credential(rows)
    kit = wiring(app_engine, worker_engine)
    ctx = job(cred)

    async with scoped_transaction(app_engine, ctx) as conn:
        published = current_connection.set(conn)
        try:
            first = await kit.service.start_triggered_run(
                ctx,
                TRIGGER,
                "f1",
                {},
                limits(1),
                new_id("run"),
                DIAG,
                None,
            )
        finally:
            current_connection.reset(published)
        assert first.created
        # Created after the reset, so the task does not inherit this transaction.
        ctx2 = job(colleague(rows, cred, TRIGGER, key="f2"))
        second = asyncio.create_task(
            kit.service.start_triggered_run(
                ctx2, TRIGGER, "f2", {}, limits(1), new_id("run"), DIAG, None
            )
        )
        await asyncio.sleep(0.5)
        assert not second.done(), "the second start read the count while the first was in flight"
    with pytest.raises(ApiError) as raised:
        await second
    assert raised.value.code == "run.trigger_limit_reached"
    assert run_count(su) == 1


async def test_only_a_triggered_start_names_a_trigger_to_m01(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    """M01 refuses a ``trigger_id`` under any credential but a firing's, so a person's diagnostic
    start and an agent start send none; the triggered start sends its own trigger."""
    person = rows.credential("session")
    cred = firing_credential(rows, OTHER_TRIGGER)
    kit = wiring(app_engine, worker_engine)
    agent_run = await kit.service.start_run(person.context(), start_request(key="plain"))
    diagnostic = await kit.service.start_run(
        person.context(),
        StartRunRequest(
            definition=DIAGNOSTIC_DEFINITION,
            input={"actions": [{"kind": "succeed"}]},
            idempotency_key="diag",
        ),
    )
    triggered = new_id("run")
    await kit.service.start_triggered_run(
        job(cred),
        OTHER_TRIGGER,
        "f1",
        {},
        limits(),
        triggered,
        DIAG,
        None,
    )
    assert kit.identity.trigger_ids == {
        agent_run.id: None,
        diagnostic.id: None,
        triggered: OTHER_TRIGGER,
    }


async def test_triggered_start_cannot_commit_after_its_firing_credential_is_revoked(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    cred = firing_credential(rows)
    kit = wiring(app_engine, worker_engine)
    su.execute("UPDATE oaf.credentials SET revoked = true WHERE hash = %s", (cred.hash,))
    with pytest.raises(ApiError) as raised:
        await kit.service.start_triggered_run(
            job(cred),
            TRIGGER,
            "f1",
            {},
            limits(),
            new_id("run"),
            DIAG,
            None,
        )
    assert (raised.value.code, raised.value.status) == ("auth.unauthenticated", 401)
    assert run_count(su) == 0
    assert not [c for c in kit.log.calls if c[1] == "record_run_scope"]


async def test_a_triggered_run_is_claimed_and_given_its_credential_like_any_run(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, mint: str
) -> None:
    """The claim mints the run credential from the scope the start recorded; the box runs the
    fixed script, never the payload."""
    cred = firing_credential(rows)
    kit = wiring(app_engine, worker_engine)
    run_id = new_id("run")
    await kit.service.start_triggered_run(
        job(cred),
        TRIGGER,
        "f1",
        {"actions": [{"kind": "crash"}]},
        limits(),
        run_id,
        DIAG,
        None,
    )
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run_id
    assert active.ctx.credential == "run"
    assert active.ctx.actor == Actor(kind="run", id=run_id)
    spec = kit.runner.specs[-1]
    assert spec.kind == "diagnostic"


async def test_only_a_job_credential_starts_a_triggered_run_in_process(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """The internal declaration admits ``job`` alone; the service refuses anything else whatever
    the caller, so an in-process call cannot start one under a person's credential either."""
    kit = wiring(app_engine, worker_engine)
    for kind in ("session", "api_key", "file_link"):
        cred = rows.credential(kind)  # type: ignore[arg-type]
        for call in (
            kit.service.start_triggered_run(
                cred.context(),
                TRIGGER,
                "f",
                {},
                limits(),
                new_id("run"),
                DIAG,
                None,
            ),
            kit.service.get_triggered_run(cred.context(), TRIGGER, "f"),
            kit.service.await_trigger_response(cred.context(), TRIGGER, new_id("run"), 0.1),
        ):
            with pytest.raises(ApiError) as raised:
                await call
            assert (raised.value.code, raised.value.status) == ("auth.forbidden", 403), kind
    assert run_count(su) == 0


# --- the pinned target (oaf-kernel#216) -------------------------------------------------------

WF = "wf_" + "1" * 32
AGT = "agt_" + "2" * 32


def graph(version: int, workflow_id: str = WF) -> Any:
    """A published workflow whose graph starts at a webhook trigger node."""
    return frozen_workflow(
        [node("hook", "trigger.webhook"), node("done", "logic.merge", inputs=1)],
        [edge("hook", "done", "main", "in_1")],
        version=version,
        workflow_id=workflow_id,
    )


async def test_triggered_start_runs_the_targets_frozen_version(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """The trigger pins workflow ``WF`` version 3: the run is that frozen version, with the firing
    payload as its input unchanged, the trigger reference, ``untrusted_input_seen``, and the
    scope recorded under the firing's credential naming the trigger. Same firing key, same run,
    whatever is published meanwhile."""
    pin = TriggerTarget(kind="workflow", id=WF, version=3)
    cred = firing_credential(rows, key="delivery-1", target=pin)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(graph(3))
    run_id = new_id("run")
    payload = {"actions": [{"kind": "crash"}], "body": "outside text"}

    ref = await kit.service.start_triggered_run(
        job(cred),
        TRIGGER,
        "delivery-1",
        payload,
        limits(),
        run_id,
        pin,
        None,
    )

    assert (ref.run_id, ref.created) == (run_id, True)
    kind, definition_kind, status, trigger, untrusted, stored, started_by = row_of(su, run_id)
    assert (kind, definition_kind, status, untrusted, started_by) == (
        "workflow",
        "workflow",
        "queued",
        True,
        "job",
    )
    assert trigger == {"kind": "trigger", "id": TRIGGER, "firing_key": "delivery-1"}
    assert stored == payload  # the input as sent, never wrapped in a diagnostic script
    version = su.execute(
        "SELECT definition_id, definition_version FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert version is not None and tuple(version) == (WF, 3)
    events = await kit.service.read_events(job(cred), run_id, None, 50)
    assert [e.type for e in events.items] == ["run.run.queued", "run.input.marked_untrusted"]
    assert events.items[0].payload["definition"] == {"kind": "workflow", "id": WF, "version": 3}
    assert kit.identity.scopes[run_id].version_ref == f"workflow:{WF}:3"
    assert kit.identity.trigger_ids[run_id] == TRIGGER
    assert ("m08", "get_frozen", f"{WF}:3") in kit.log.calls

    kit.workflows.publish(graph(4))
    again = await kit.service.start_triggered_run(
        job(cred),
        TRIGGER,
        "delivery-1",
        payload,
        limits(),
        new_id("run"),
        pin,
        None,
    )
    assert (again.run_id, again.created) == (run_id, False)
    assert run_count(su) == 1


async def test_triggered_start_runs_the_pinned_agent_version(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    pin = TriggerTarget(kind="agent", id=AGT, version=2)
    cred = firing_credential(rows, target=pin)
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGT, 1, frozen_agent())
    kit.agents.publish(AGT, 2, frozen_agent())
    run_id = new_id("run")

    await kit.service.start_triggered_run(
        job(cred),
        TRIGGER,
        "f1",
        {"q": "hi"},
        limits(),
        run_id,
        pin,
        None,
    )

    kind, definition_kind, _, trigger, untrusted, stored, _ = row_of(su, run_id)
    assert (kind, definition_kind, untrusted, stored) == ("agent", "agent", True, {"q": "hi"})
    assert trigger["id"] == TRIGGER
    assert kit.identity.scopes[run_id].version_ref == f"agent:{AGT}:2"
    assert kit.identity.trigger_ids[run_id] == TRIGGER


async def test_triggered_start_refuses_a_target_that_is_not_live(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """The trigger really pins each target, so the binding check passes and the refusal is the
    definition's; nothing commits, so the firing key stays free."""
    kit = wiring(app_engine, worker_engine)
    stopped = "wf_" + "3" * 32
    kit.workflows.publish(graph(2))
    kit.workflows.publish(graph(1, stopped))
    kit.workflows.stop(stopped)
    kit.agents.publish(AGT, 2, frozen_agent())
    refusals = [
        (TriggerTarget(kind="workflow", id=WF, version=1), "run.definition_not_published", 409),
        (TriggerTarget(kind="agent", id=AGT, version=1), "run.definition_not_published", 409),
        (
            TriggerTarget(kind="workflow", id=stopped, version=1),
            "run.definition_not_published",
            409,
        ),
        (
            TriggerTarget(kind="workflow", id="wf_" + "9" * 32, version=1),
            "run.definition_not_found",
            404,
        ),
    ]
    for n, (pin, code, status) in enumerate(refusals):
        cred = firing_credential(rows, key=f"f{n}", target=pin)
        with pytest.raises(ApiError) as refused:
            await kit.service.start_triggered_run(
                job(cred),
                TRIGGER,
                f"f{n}",
                {},
                limits(),
                new_id("run"),
                pin,
                None,
            )
        assert (refused.value.code, refused.value.status) == (code, status), pin
    assert run_count(su) == 0
    assert not [c for c in kit.log.calls if c[1] == "record_run_scope"]

    # Control: the live version starts.
    live = TriggerTarget(kind="workflow", id=WF, version=2)
    cred = firing_credential(rows, key="f9", target=live)
    ref = await kit.service.start_triggered_run(
        job(cred),
        TRIGGER,
        "f9",
        {},
        limits(),
        new_id("run"),
        live,
        None,
    )
    assert ref.created is True


async def test_triggered_start_refuses_a_target_its_trigger_does_not_pin(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """M9 reads the pin from M11 through the credential's binding, never from the request: a job
    for trigger A naming B's target, the diagnostic target, or B's id and target, starts nothing;
    nor does a job whose trigger M11 has no pin for."""
    wf_b = "wf_" + "6" * 32
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(graph(1))
    kit.workflows.publish(graph(1, wf_b))
    pin_a = TriggerTarget(kind="workflow", id=WF, version=1)
    pin_b = TriggerTarget(kind="workflow", id=wf_b, version=1)
    job_a = firing_credential(rows, key="f1", target=pin_a)
    colleague(rows, job_a, OTHER_TRIGGER, target=pin_b)
    attempts = [
        (TRIGGER, pin_b),  # A's own id, B's target
        (TRIGGER, DIAG),  # always live, still not what A pins
        (TRIGGER, TriggerTarget(kind="workflow", id=WF, version=2)),  # A's workflow, not its pin
        (OTHER_TRIGGER, pin_b),  # B's id and target under A's credential
    ]
    for trigger, named in attempts:
        with pytest.raises(ApiError) as refused:
            await kit.service.start_triggered_run(
                job(job_a),
                trigger,
                "f1",
                {},
                limits(),
                new_id("run"),
                named,
                None,
            )
        assert (refused.value.code, refused.value.status) == ("auth.forbidden", 403), named
    unpinned = colleague(rows, job_a, THIRD_TRIGGER, key="f2", target=None)
    with pytest.raises(ApiError) as nothing:
        await kit.service.start_triggered_run(
            job(unpinned),
            THIRD_TRIGGER,
            "f2",
            {},
            limits(),
            new_id("run"),
            pin_a,
            None,
        )
    assert (nothing.value.code, nothing.value.status) == ("auth.forbidden", 403)
    assert run_count(su) == 0

    # Control: A's own pin, under A's credential, starts.
    ok = await kit.service.start_triggered_run(
        job(job_a),
        TRIGGER,
        "f1",
        {},
        limits(),
        new_id("run"),
        pin_a,
        None,
    )
    assert ok.created is True


# --- the source node (oaf-orchestrator#104) ---------------------------------------------------


def two_triggers(version: int = 1) -> Any:
    """A published workflow whose first trigger node is a schedule and whose second is a webhook,
    each on its own branch of platform nodes only, so a run ends with no box."""
    return frozen_workflow(
        [
            node("schedule", "trigger.schedule"),
            node("on_schedule", "logic.merge", inputs=1),
            node("webhook", "trigger.webhook"),
            node("on_webhook", "logic.merge", inputs=1),
        ],
        [
            edge("schedule", "on_schedule", "main", "in_1"),
            edge("webhook", "on_webhook", "main", "in_1"),
        ],
        version=version,
        workflow_id=WF,
    )


async def test_triggered_start_refuses_a_source_node_other_than_the_bound_one(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """The node is checked against M11's binding exactly as the target is: the same workflow's
    other trigger node, None where the row names a node, and a node where the row names none all
    start nothing, and the firing key stays free for the right start."""
    pin_wf = TriggerTarget(kind="workflow", id=WF, version=1)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(graph(1))
    hooked = firing_credential(rows, key="f1", target=pin_wf, node="webhook")
    plain = colleague(rows, hooked, OTHER_TRIGGER, key="f2", target=pin_wf)
    attempts = [
        (hooked, TRIGGER, "f1", "schedule"),
        (hooked, TRIGGER, "f1", None),
        (plain, OTHER_TRIGGER, "f2", "webhook"),
    ]
    for cred, trigger, key, named in attempts:
        allocated = new_id("run")
        with pytest.raises(ApiError) as refused:
            await kit.service.start_triggered_run(
                job(cred), trigger, key, {}, limits(), allocated, pin_wf, named
            )
        assert (refused.value.code, refused.value.status) == ("auth.forbidden", 403), named
        assert refused.value.details == {"reason": "not_this_node"}, named
    assert run_count(su) == 0

    # Controls: each row's own node, and its own None, start.
    ok = await kit.service.start_triggered_run(
        job(hooked), TRIGGER, "f1", {}, limits(), new_id("run"), pin_wf, "webhook"
    )
    none = await kit.service.start_triggered_run(
        job(plain), OTHER_TRIGGER, "f2", {}, limits(), new_id("run"), pin_wf, None
    )
    assert ok.created and none.created


async def test_triggered_run_records_the_bound_source_node_in_its_trigger_reference(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """The run's trigger reference carries the row's node as ``node_id``; a trigger with no node
    leaves the key out, so ``Run.trigger`` stays a string map."""
    pin_wf = TriggerTarget(kind="workflow", id=WF, version=1)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(graph(1))
    hooked = firing_credential(rows, key="f1", target=pin_wf, node="webhook")
    run_id = new_id("run")
    await kit.service.start_triggered_run(
        job(hooked), TRIGGER, "f1", {}, limits(), run_id, pin_wf, "webhook"
    )
    _, _, _, trigger, *_ = row_of(su, run_id)
    assert trigger == {"kind": "trigger", "id": TRIGGER, "firing_key": "f1", "node_id": "webhook"}
    seen = await kit.service.get_run(job(hooked), run_id)
    assert seen.trigger == trigger

    diag = colleague(rows, hooked, OTHER_TRIGGER, key="f2")
    diag_run = new_id("run")
    await kit.service.start_triggered_run(
        job(diag), OTHER_TRIGGER, "f2", {}, limits(), diag_run, DIAG, None
    )
    _, _, _, diag_trigger, *_ = row_of(su, diag_run)
    assert "node_id" not in diag_trigger


async def test_a_webhook_firing_runs_the_webhook_branch_end_to_end(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    mint: str,
) -> None:
    """oaf-orchestrator#104's done line: a workflow with a schedule trigger node then a webhook
    trigger node, fired by its webhook trigger, runs the webhook's branch through the real start,
    claim and interpreter, and the schedule's branch runs nothing."""
    pin_wf = TriggerTarget(kind="workflow", id=WF, version=1)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(two_triggers())
    hooked = firing_credential(rows, key="delivery-1", target=pin_wf, node="webhook")
    run_id = new_id("run")
    await kit.service.start_triggered_run(
        job(hooked), TRIGGER, "delivery-1", {"body": "outside"}, limits(), run_id, pin_wf, "webhook"
    )
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run_id
    await kit.worker.drive(active)

    found = su.execute(
        "SELECT status, program_counter FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert found is not None
    status, pc = found
    assert status == "succeeded"
    assert pc["outputs"]["on_webhook"] == [{"body": "outside"}]
    assert "on_schedule" not in pc["outputs"]
    skipped = [
        r[0]
        for r in su.execute(
            "SELECT payload ->> 'node_id' FROM m09_orchestrator.run_events "
            "WHERE run_id = %s AND type = 'run.step.skipped'",
            (as_uuid(run_id),),
        ).fetchall()
    ]
    assert skipped == ["on_schedule"]


async def test_a_target_change_racing_a_start_waits_for_it_or_refuses_it(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """M9 reads the pin after its trigger lock and in its own transaction, and M11's definer holds
    the trigger row ``FOR SHARE``: a retarget issued while a start is in flight waits for that start
    to commit (which ran the old pin, before the change), and a start after the change is refused.
    """
    v1 = TriggerTarget(kind="workflow", id=WF, version=1)
    v2 = TriggerTarget(kind="workflow", id=WF, version=2)
    cred = firing_credential(rows, key="f1", target=v1)
    tenant = as_uuid(cred.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(graph(1))
    ctx = job(cred)
    retarget = (
        "UPDATE oaf.standin_trigger_pins SET target_version = 2 "
        "WHERE tenant_id = %s AND trigger_id = %s"
    )
    run_id = new_id("run")
    async with scoped_transaction(app_engine, ctx) as conn:
        published = current_connection.set(conn)
        try:
            first = await kit.service.start_triggered_run(
                ctx,
                TRIGGER,
                "f1",
                {},
                limits(),
                run_id,
                v1,
                None,
            )
        finally:
            current_connection.reset(published)
        assert first.created
        # The start is in flight: the retarget cannot pass it.
        with pytest.raises(psycopg.errors.LockNotAvailable):
            with su.transaction():
                su.execute("SET LOCAL lock_timeout = '500ms'")
                su.execute(retarget, (tenant, as_uuid(TRIGGER)))
    # Committed with the old pin, before the change.
    assert row_of(su, run_id)[0] == "workflow"
    version = su.execute(
        "SELECT definition_version FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(run_id),)
    ).fetchone()
    assert version == (1,)
    # Now the change goes through, and a later start naming the old pin is refused.
    su.execute(retarget, (tenant, as_uuid(TRIGGER)))
    kit.workflows.publish(graph(2))
    late = colleague(rows, cred, TRIGGER, key="f2", target=v2)
    with pytest.raises(ApiError) as refused:
        await kit.service.start_triggered_run(
            job(late),
            TRIGGER,
            "f2",
            {},
            limits(),
            new_id("run"),
            v1,
            None,
        )
    assert (refused.value.code, refused.value.status) == ("auth.forbidden", 403)
    assert run_count(su) == 1


async def test_a_workflow_target_without_m08_wired_fails_closed(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """Wiring that serves no workflow run refuses a workflow target; it never starts it
    unchecked."""
    pin = TriggerTarget(kind="workflow", id=WF, version=1)
    cred = firing_credential(rows, target=pin)
    kit = wiring(app_engine, worker_engine)
    kit.workflows.publish(graph(1))
    unwired = RunService(engine=app_engine, identity=kit.identity, agents=kit.agents)
    with pytest.raises(ApiError) as refused:
        await unwired.start_triggered_run(
            job(cred),
            TRIGGER,
            "f1",
            {},
            limits(),
            new_id("run"),
            pin,
            None,
        )
    assert refused.value.code == "run.definition_not_found"
    assert run_count(su) == 0


async def test_the_internal_door_refuses_a_start_with_no_target(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """The target is required: absent or null is ``request.validation``, never a diagnostic
    run."""
    kit = wiring(app_engine, worker_engine)
    built = create_internal_app(Settings(), engine=app_engine, service=kit.service)
    token = rows.service("triggers")
    cred = firing_credential(rows)
    base = {
        "trigger_id": TRIGGER,
        "firing_key": "f1",
        "input": {},
        "limits": {"max_running": 2},
        "run_id": new_id("run"),
        "source_node_id": None,
    }
    for n, body in enumerate((base, {**base, "target": None})):
        status, answer = await internal(
            built, "start_triggered_run", body, token=token, caller=cred, key=f"no-target-{n}"
        )
        assert (status, answer["error"]["code"]) == (422, "request.validation"), answer
    assert run_count(su) == 0


# --- the lookup -------------------------------------------------------------------------------


async def test_get_triggered_run_returns_committed_run_or_none(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    cred = firing_credential(rows)
    kit = wiring(app_engine, worker_engine)
    assert await kit.service.get_triggered_run(job(cred), TRIGGER, "f1") is None
    run_id = new_id("run")
    await kit.service.start_triggered_run(
        job(cred), TRIGGER, "f1", {}, limits(), run_id, DIAG, None
    )
    found = await kit.service.get_triggered_run(job(cred), TRIGGER, "f1")
    assert found is not None and (found.run_id, found.created) == (run_id, False)
    f2 = colleague(rows, cred, TRIGGER, key="f2")
    assert await kit.service.get_triggered_run(job(f2), TRIGGER, "f2") is None


async def test_a_firing_credential_reaches_its_own_trigger_only(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """Trigger A's firing credential, on trigger B of the same tenant: no start, no lookup and no
    wait, though B's run exists and has ended with an output."""
    b_cred = firing_credential(rows, OTHER_TRIGGER)
    a_cred = colleague(rows, b_cred, TRIGGER)
    kit = wiring(app_engine, worker_engine)
    b_run = new_id("run")
    await kit.service.start_triggered_run(
        job(b_cred),
        OTHER_TRIGGER,
        "f1",
        {},
        limits(),
        b_run,
        DIAG,
        None,
    )
    end_run(su, b_run, "succeeded", {"secret": "b's output"})

    for call in (
        kit.service.start_triggered_run(
            job(a_cred),
            OTHER_TRIGGER,
            "f2",
            {},
            limits(),
            new_id("run"),
            DIAG,
            None,
        ),
        kit.service.get_triggered_run(job(a_cred), OTHER_TRIGGER, "f1"),
        kit.service.await_trigger_response(job(a_cred), OTHER_TRIGGER, b_run, 0.1),
    ):
        with pytest.raises(ApiError) as raised:
            await call
        assert (raised.value.code, raised.value.status) == ("auth.forbidden", 403)
    assert run_count(su) == 1


async def test_a_job_credential_bound_to_no_firing_is_refused(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """A plain job of the tenant (no bound source) is not a firing of any trigger."""
    plain = rows.credential("job")
    kit = wiring(app_engine, worker_engine)
    for call in (
        kit.service.start_triggered_run(
            job(plain),
            TRIGGER,
            "f1",
            {},
            limits(),
            new_id("run"),
            DIAG,
            None,
        ),
        kit.service.get_triggered_run(job(plain), TRIGGER, "f1"),
        kit.service.await_trigger_response(job(plain), TRIGGER, new_id("run"), 0.1),
    ):
        with pytest.raises(ApiError) as raised:
            await call
        assert (raised.value.code, raised.value.status) == ("auth.forbidden", 403)
    assert run_count(su) == 0


SLOT_KEY = "schedule:2026-11-17T12:00:00Z"


async def test_a_schedule_firings_credential_starts_its_slots_run(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """oaf-api#421: a schedule firing's job is bound to its slot, and that credential starts the
    slot's run exactly as a webhook firing's does; an email and a test-button firing likewise."""
    kit = wiring(app_engine, worker_engine)
    for kind, key in (
        ("schedule_firing", SLOT_KEY),
        ("email_firing", "email:message-1"),
        ("test_firing", "test:t1"),
    ):
        cred = firing_credential(rows, kind=kind, key=key)
        run_id = new_id("run")
        ref = await kit.service.start_triggered_run(
            job(cred),
            TRIGGER,
            key,
            {},
            limits(),
            run_id,
            DIAG,
            None,
        )
        assert (ref.run_id, ref.created) == (run_id, True), kind
        assert row_of(su, run_id)[3] == {"kind": "trigger", "id": TRIGGER, "firing_key": key}
        found = await kit.service.get_triggered_run(job(cred), TRIGGER, key)
        assert found is not None and found.run_id == run_id
    assert run_count(su) == 3


async def test_a_firing_credential_naming_another_firing_key_is_refused(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """M01 *Amendments (2026-11-17)* item 2: once a binding names its key, a start or lookup under
    it naming another key of the same trigger is ``auth.forbidden``, and nothing is written. The
    other firing's run exists, so a lookup that answered would hand this firing someone else's."""
    kit = wiring(app_engine, worker_engine)
    other = firing_credential(rows, kind="schedule_firing", key="schedule:2026-11-17T13:00:00Z")
    other_run = new_id("run")
    await kit.service.start_triggered_run(
        job(other),
        TRIGGER,
        "schedule:2026-11-17T13:00:00Z",
        {},
        limits(),
        other_run,
        DIAG,
        None,
    )
    for kind, key in (("schedule_firing", SLOT_KEY), ("webhook_firing", "delivery:d1")):
        cred = colleague(rows, other, TRIGGER, kind=kind, key=key)
        for call in (
            kit.service.start_triggered_run(
                job(cred),
                TRIGGER,
                "schedule:2026-11-17T13:00:00Z",
                {},
                limits(),
                new_id("run"),
                DIAG,
                None,
            ),
            kit.service.start_triggered_run(
                job(cred),
                TRIGGER,
                "delivery:another",
                {},
                limits(),
                new_id("run"),
                DIAG,
                None,
            ),
            kit.service.get_triggered_run(job(cred), TRIGGER, "schedule:2026-11-17T13:00:00Z"),
        ):
            with pytest.raises(ApiError) as raised:
                await call
            assert (raised.value.code, raised.value.status) == ("auth.forbidden", 403), kind
            assert raised.value.details == {"reason": "not_this_firing"}
    assert run_count(su) == 1


async def test_a_firing_credential_with_no_key_is_refused_for_every_operation(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """Every firing's binding but a watcher poll's names its key; one that names none is trusted
    with no key, for start, lookup and wait alike -- though the run it asks about exists. (A
    watcher poll's names none by design: its own test follows.)"""
    kit = wiring(app_engine, worker_engine)
    owner = firing_credential(rows, key="f1")
    run_id = new_id("run")
    await kit.service.start_triggered_run(
        job(owner), TRIGGER, "f1", {}, limits(), run_id, DIAG, None
    )
    end_run(su, run_id, "succeeded", {"secret": "f1's output"})
    for kind in (
        "webhook_firing",
        "schedule_firing",
        "email_firing",
        "test_firing",
    ):
        keyless = job(colleague(rows, owner, TRIGGER, kind=kind, key=None))
        for call in (
            kit.service.start_triggered_run(
                keyless,
                TRIGGER,
                "f9",
                {},
                limits(),
                new_id("run"),
                DIAG,
                None,
            ),
            kit.service.get_triggered_run(keyless, TRIGGER, "f1"),
            kit.service.await_trigger_response(keyless, TRIGGER, run_id, 0.1),
        ):
            with pytest.raises(ApiError) as raised:
                await call
            assert raised.value.details == {"reason": "not_this_firing"}, kind
    assert run_count(su) == 1


async def test_a_watcher_polls_credential_starts_one_run_per_item_of_its_own_trigger(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """OpenAgenticFramework#656: a watcher poll's binding names its trigger and no key (one poll
    starts a run per new item), so its start of each ``watcher:<item>`` key is admitted, and
    finds its own run again. Anything else under it is refused: a key that is not a watcher
    item's, a bare prefix, another trigger, and the wait (a watcher's run has no sender)."""
    kit = wiring(app_engine, worker_engine)
    poll = firing_credential(rows, kind="watcher_poll", key=None)
    started = []
    for item in ("watcher:item-1", "watcher:item-2"):
        run_id = new_id("run")
        ref = await kit.service.start_triggered_run(
            job(poll), TRIGGER, item, {}, limits(), run_id, DIAG, None
        )
        assert (ref.run_id, ref.created) == (run_id, True)
        assert row_of(su, run_id)[3] == {"kind": "trigger", "id": TRIGGER, "firing_key": item}
        found = await kit.service.get_triggered_run(job(poll), TRIGGER, item)
        assert found is not None and found.run_id == run_id
        started.append(run_id)
    # The same item again is the same run, as for any firing.
    again = await kit.service.start_triggered_run(
        job(poll), TRIGGER, "watcher:item-1", {}, limits(), new_id("run"), DIAG, None
    )
    assert (again.run_id, again.created) == (started[0], False)
    end_run(su, started[0], "succeeded", {"secret": "item-1's output"})
    other_trigger = new_id("trg")
    for call in (
        kit.service.start_triggered_run(
            job(poll),
            TRIGGER,
            "schedule:2026-11-17T12:00:00Z",
            {},
            limits(),
            new_id("run"),
            DIAG,
            None,
        ),
        kit.service.start_triggered_run(
            job(poll), TRIGGER, "watcher:", {}, limits(), new_id("run"), DIAG, None
        ),
        kit.service.get_triggered_run(job(poll), TRIGGER, "delivery:d1"),
        kit.service.await_trigger_response(job(poll), TRIGGER, started[0], 0.1),
    ):
        with pytest.raises(ApiError) as raised:
            await call
        assert (raised.value.code, raised.value.status) == ("auth.forbidden", 403)
        assert raised.value.details == {"reason": "not_this_firing"}
    with pytest.raises(ApiError) as raised:
        await kit.service.start_triggered_run(
            job(poll), other_trigger, "watcher:item-3", {}, limits(), new_id("run"), DIAG, None
        )
    assert raised.value.details == {"reason": "not_this_trigger"}
    assert run_count(su) == 2


async def test_a_watcher_poll_binding_that_names_a_key_is_held_to_it(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """A watcher poll whose binding does name a key gets no wider reach than any keyed firing."""
    kit = wiring(app_engine, worker_engine)
    keyed = firing_credential(rows, kind="watcher_poll", key="watcher:item-1")
    with pytest.raises(ApiError) as raised:
        await kit.service.start_triggered_run(
            job(keyed), TRIGGER, "watcher:item-2", {}, limits(), new_id("run"), DIAG, None
        )
    assert raised.value.details == {"reason": "not_this_firing"}
    assert run_count(su) == 0


async def test_slot_a_cannot_read_slot_bs_run(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """Two slots of one schedule trigger: slot A's credential can neither find nor wait on slot
    B's run (which has ended with an output), and B's own credential can."""
    kit = wiring(app_engine, worker_engine)
    slot_a, slot_b = "schedule:2026-11-17T12:00:00Z", "schedule:2026-11-17T13:00:00Z"
    b = firing_credential(rows, kind="schedule_firing", key=slot_b)
    a = colleague(rows, b, TRIGGER, kind="schedule_firing", key=slot_a)
    b_run = new_id("run")
    await kit.service.start_triggered_run(job(b), TRIGGER, slot_b, {}, limits(), b_run, DIAG, None)
    end_run(su, b_run, "succeeded", {"secret": "slot b's output"})
    for call in (
        kit.service.get_triggered_run(job(a), TRIGGER, slot_b),
        kit.service.await_trigger_response(job(a), TRIGGER, b_run, 0.1),
    ):
        with pytest.raises(ApiError) as raised:
            await call
        assert raised.value.details == {"reason": "not_this_firing"}
    found = await kit.service.get_triggered_run(job(b), TRIGGER, slot_b)
    assert found is not None and found.run_id == b_run
    answer = await kit.service.await_trigger_response(job(b), TRIGGER, b_run, 0.1)
    assert answer is not None


async def test_a_job_bound_to_something_other_than_a_firing_is_refused(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """An OAuth flow's bound job names no trigger to start; one forged to name one is still not a
    firing."""
    cred = firing_credential(rows, kind="oauth_flow", key=SLOT_KEY)
    kit = wiring(app_engine, worker_engine)
    with pytest.raises(ApiError) as raised:
        await kit.service.start_triggered_run(
            job(cred),
            TRIGGER,
            SLOT_KEY,
            {},
            limits(),
            new_id("run"),
            DIAG,
            None,
        )
    assert raised.value.details == {"reason": "not_this_trigger"}
    assert run_count(su) == 0


async def test_another_tenants_firing_names_nothing(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """The wall: tenant B's firing credential, with A's trigger, firing key and run id."""
    mine = firing_credential(rows)
    theirs = firing_credential(rows)
    kit = wiring(app_engine, worker_engine)
    run_id = new_id("run")
    await kit.service.start_triggered_run(
        job(mine), TRIGGER, "f1", {}, limits(), run_id, DIAG, None
    )
    end_run(su, run_id, "succeeded", {"secret": "a's output"})

    assert await kit.service.get_triggered_run(job(theirs), TRIGGER, "f1") is None
    with pytest.raises(ApiError) as raised:
        await kit.service.await_trigger_response(job(theirs), TRIGGER, run_id, 0.1)
    assert raised.value.code == "auth.forbidden"
    # B's own firing with the same key and limit is its own run, uncounted against A's.
    theirs_ref = await kit.service.start_triggered_run(
        job(theirs),
        TRIGGER,
        "f1",
        {},
        limits(1),
        new_id("run"),
        DIAG,
        None,
    )
    assert theirs_ref.created and theirs_ref.run_id != run_id


# --- the wait ---------------------------------------------------------------------------------


async def test_respond_with_result_returns_the_output_when_the_run_succeeds(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    cred = firing_credential(rows)
    kit = wiring(app_engine, worker_engine)
    run_id = new_id("run")
    await kit.service.start_triggered_run(
        job(cred), TRIGGER, "f1", {}, limits(), run_id, DIAG, None
    )

    waiting = asyncio.create_task(
        kit.service.await_trigger_response(job(cred), TRIGGER, run_id, 10.0)
    )
    await asyncio.sleep(0.3)
    assert not waiting.done()
    end_run(su, run_id, "succeeded", {"answer": 42})
    response = await asyncio.wait_for(waiting, 5)
    assert response is not None
    assert (response.status, response.body) == (200, {"answer": 42})


@pytest.mark.parametrize("status", ["failed", "cancelled", "timed_out"])
async def test_a_run_that_did_not_succeed_answers_500_with_its_id_and_status_only(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    status: str,
) -> None:
    cred = firing_credential(rows)
    kit = wiring(app_engine, worker_engine)
    run_id = new_id("run")
    await kit.service.start_triggered_run(
        job(cred), TRIGGER, "f1", {}, limits(), run_id, DIAG, None
    )
    end_run(su, run_id, status, {"partial": "kept from the sender"})
    response = await kit.service.await_trigger_response(job(cred), TRIGGER, run_id, 1.0)
    assert response is not None
    assert (response.status, response.body) == (500, {"run_id": run_id, "status": status})


async def test_trigger_response_timeout_returns_none_and_run_continues(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    cred = firing_credential(rows)
    kit = wiring(app_engine, worker_engine)
    run_id = new_id("run")
    await kit.service.start_triggered_run(
        job(cred), TRIGGER, "f1", {}, limits(), run_id, DIAG, None
    )
    response = await asyncio.wait_for(
        kit.service.await_trigger_response(job(cred), TRIGGER, run_id, 0.3), 5
    )
    assert response is None
    assert row_of(su, run_id)[2] == "queued"


async def test_the_wait_refuses_a_run_another_trigger_started(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """Same tenant, a person's run and another trigger's run: neither is this trigger's to read."""
    cred = firing_credential(rows)
    person = rows.credential("session", tenant=as_uuid(cred.tenant_id))
    kit = wiring(app_engine, worker_engine)
    theirs = new_id("run")
    other = colleague(rows, cred, OTHER_TRIGGER)
    await kit.service.start_triggered_run(
        job(other),
        OTHER_TRIGGER,
        "f1",
        {},
        limits(),
        theirs,
        DIAG,
        None,
    )
    persons = await kit.service.start_run(person.context(), start_request())
    end_run(su, theirs, "succeeded", {"secret": 1})
    end_run(su, persons.id, "succeeded", {"secret": 2})
    for run_id in (theirs, persons.id, new_id("run")):
        with pytest.raises(ApiError) as raised:
            await kit.service.await_trigger_response(job(cred), TRIGGER, run_id, 0.1)
        assert (raised.value.code, raised.value.status) == ("auth.forbidden", 403)


# --- the doors --------------------------------------------------------------------------------


async def test_the_three_operations_over_the_internal_door(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """``job`` from ``triggers``: the adapter resolves the firing's actor from the database, the
    start is idempotent on its key, and the lookup and the wait answer through it."""
    cred = firing_credential(rows)
    kit = wiring(app_engine, worker_engine)
    built = create_internal_app(Settings(), engine=app_engine, service=kit.service)
    token = rows.service("triggers")
    run_id = new_id("run")
    body = {
        "trigger_id": TRIGGER,
        "firing_key": "f1",
        "input": {"body": "x"},
        "limits": {"max_running": 2},
        "run_id": run_id,
        "target": DIAG.model_dump(mode="json"),
        "source_node_id": None,
    }
    status, answer = await internal(
        built, "start_triggered_run", body, token=token, caller=cred, key="start-f1"
    )
    assert (status, answer) == (200, {"run_id": run_id, "created": True}), answer
    assert row_of(su, run_id)[6] == "job"
    started_by = su.execute(
        "SELECT started_by_id FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(run_id),)
    ).fetchone()
    assert started_by is not None and started_by[0] == from_uuid(cred.subject, "cred")

    status, answer = await internal(
        built,
        "get_triggered_run",
        {"trigger_id": TRIGGER, "firing_key": "f1"},
        token=token,
        caller=cred,
    )
    assert (status, answer) == (200, {"run": {"run_id": run_id, "created": False}})

    end_run(su, run_id, "succeeded", {"ok": True})
    status, answer = await internal(
        built,
        "await_trigger_response",
        {"trigger_id": TRIGGER, "run_id": run_id, "timeout_s": 1},
        token=token,
        caller=cred,
    )
    assert (status, answer) == (
        200,
        {"response": {"status": 200, "headers": {}, "body": {"ok": True}}},
    )


async def test_the_internal_door_admits_only_job_from_triggers(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    kit = wiring(app_engine, worker_engine)
    built = create_internal_app(Settings(), engine=app_engine, service=kit.service)
    body = {
        "trigger_id": TRIGGER,
        "firing_key": "f1",
        "input": {},
        "limits": {"max_running": 2},
        "run_id": new_id("run"),
        "target": DIAG.model_dump(mode="json"),
        "source_node_id": None,
    }
    status, answer = await internal(
        built,
        "start_triggered_run",
        body,
        token=rows.service("api"),
        caller=firing_credential(rows),
        key="wrong-service",
    )
    assert (status, answer["error"]["code"]) == (403, "auth.forbidden")
    for kind in ("session", "api_key", "run", "file_link"):
        status, answer = await internal(
            built,
            "start_triggered_run",
            body,
            token=rows.service("triggers"),
            caller=rows.credential(kind),  # type: ignore[arg-type]
            key=f"wrong-kind-{kind}",
        )
        assert (status, answer["error"]["code"]) == (403, "auth.credential_kind_not_accepted"), kind
    assert run_count(su) == 0


async def test_the_public_door_refuses_a_job_credential(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    """No public run route admits ``job``: a firing's credential reads nothing there, not even its
    own run."""
    cred = firing_credential(rows)
    kit = wiring(app_engine, worker_engine)
    run_id = new_id("run")
    await kit.service.start_triggered_run(
        job(cred), TRIGGER, "f1", {}, limits(), run_id, DIAG, None
    )
    built = create_app(Settings(), engine=app_engine, service=kit.service)
    headers = {"Authorization": f"Service {rows.service('api')}", **cred.behalf()}
    async with AsyncClient(transport=ASGITransport(app=built), base_url="http://o") as client:
        response = await client.get(f"/v1/runs/{run_id}", headers=headers)
    assert (response.status_code, response.json()["error"]["code"]) == (
        403,
        "auth.credential_kind_not_accepted",
    )


# --- A101 -------------------------------------------------------------------------------------


async def test_run_committed_returns_boolean_only(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """As ``oaf.firing_outcome``'s owner, with no tenant in scope: true for a committed run of any
    tenant, false for an id nothing committed and for NULL, and a boolean is all it returns."""
    cred = firing_credential(rows)
    kit = wiring(app_engine, worker_engine)
    run_id = new_id("run")
    await kit.service.start_triggered_run(
        job(cred), TRIGGER, "f1", {}, limits(), run_id, DIAG, None
    )
    with su.transaction(force_rollback=True):
        su.execute(f"SET LOCAL ROLE {FIRING_OUTCOME_OWNER}")
        answers = [
            su.execute("SELECT m09_orchestrator.run_committed(%s)", (value,)).fetchone()
            for value in (as_uuid(run_id), uuid.uuid4(), None)
        ]
    assert answers == [(True,), (False,), (False,)]
    shape = su.execute(
        "SELECT p.prorettype::regtype::text, p.provolatile, p.prosecdef, r.rolname, "
        "       pg_get_function_identity_arguments(p.oid) "
        "  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
        "  JOIN pg_roles r ON r.oid = p.proowner "
        " WHERE n.nspname = 'm09_orchestrator' AND p.proname = 'run_committed'"
    ).fetchall()
    assert shape == [("boolean", "s", True, RUN_CHECK, "p_run uuid")]


def test_run_committeds_owner_bypasses_the_wall_and_reads_runs_alone(
    su: psycopg.Connection,
) -> None:
    """Without BYPASSRLS the answer is false for every committed run (no tenant is in scope), and
    M11 would reopen a firing whose run exists. Bounded by its one column grant instead."""
    attributes = su.execute(
        "SELECT rolbypassrls, rolcanlogin FROM pg_roles WHERE rolname = %s", (RUN_CHECK,)
    ).fetchone()
    assert attributes == (True, False)
    table_level = su.execute(
        "SELECT table_schema || '.' || table_name, privilege_type "
        "  FROM information_schema.role_table_grants WHERE grantee = %s ORDER BY 1, 2",
        (RUN_CHECK,),
    ).fetchall()
    assert table_level == []
    columns = su.execute(
        "SELECT table_schema || '.' || table_name, column_name, privilege_type "
        "  FROM information_schema.column_privileges WHERE grantee = %s ORDER BY 1, 2, 3",
        (RUN_CHECK,),
    ).fetchall()
    assert columns == [("m09_orchestrator.runs", "id", "SELECT")]


def test_run_committed_is_executable_by_the_firing_outcome_owner_only(
    su: psycopg.Connection,
) -> None:
    """Read from the function's ACL: its owner and M11's definer owner, and no ``PUBLIC`` entry."""
    grantees = su.execute(
        "SELECT coalesce(r.rolname, 'PUBLIC'), a.privilege_type "
        "  FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace, "
        "       aclexplode(p.proacl) a LEFT JOIN pg_roles r ON r.oid = a.grantee "
        " WHERE n.nspname = 'm09_orchestrator' AND p.proname = 'run_committed' ORDER BY 1"
    ).fetchall()
    assert sorted(grantees) == sorted([(FIRING_OUTCOME_OWNER, "EXECUTE"), (RUN_CHECK, "EXECUTE")])
    for login in ("oaf_app", "oaf_worker"):
        allowed = su.execute(
            "SELECT has_function_privilege(%s, 'm09_orchestrator.run_committed(uuid)', 'EXECUTE')",
            (login,),
        ).fetchone()
        assert allowed == (False,), login


def test_one_firing_can_never_hold_two_runs(su: psycopg.Connection, rows: Rows) -> None:
    """The index behind the service's replay check: a second row for one (tenant, trigger, firing
    key) is refused by the database whatever the code above it does."""
    tenant = uuid.uuid4()
    insert = (
        "INSERT INTO m09_orchestrator.runs (tenant_id, id, kind, definition_kind, definition_id, "
        "definition_version, status, root_run_id, started_by_kind, started_by_id, "
        "max_run_time_s, idempotency_key, trigger) VALUES "
        "(%s, %s, 'diagnostic', 'diagnostic', 'diagnostic', 1, 'queued', %s, 'job', 'j', 60, %s, "
        "%s)"
    )
    trigger = Jsonb({"kind": "trigger", "id": TRIGGER, "firing_key": "f1"})
    first, second = uuid.uuid4(), uuid.uuid4()
    su.execute(insert, (tenant, first, first, str(first), trigger))
    try:
        with pytest.raises(psycopg.errors.UniqueViolation):
            su.execute(insert, (tenant, second, second, str(second), trigger))
    finally:
        su.execute("DELETE FROM m09_orchestrator.runs WHERE tenant_id = %s", (tenant,))
