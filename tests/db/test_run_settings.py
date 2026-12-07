# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Run settings and the operator's run caps (oaf-orchestrator#60), against the real database.

Measured through the public routes the gateway forwards (``gateway_call`` resolves the caller from
the database) and the internal declaration, because each property is decided somewhere a unit
test cannot see:

* **The tenant is the credential's.** ``run_settings`` statements name no tenant but
  ``oaf.current_tenant()``, and the wall's ``WITH CHECK`` refuses a row for any other. Tenant A's
  change is invisible to tenant B, B's own change is the negative control, and A's change of
  retention moves ``retain_until`` on A's ended runs and on nobody else's -- that statement has no
  tenant filter at all, so only the wall on ``runs`` keeps B's runs out of it.
* **The role is M01's.** ``updateRunSettings`` is decided on ``tenancy.manage``; the fake M01 here
  answers from that action's real ``ActionSpec`` in M02's catalogue, so a change to the action or
  its minimum role moves these tests.
* **An operator is the database's answer.** The cap routes ask A46 about the forwarded credential,
  and the cap tables' trigger asks again at the write. A tenant admin, an API key and a run are
  refused, and a write that skips the service is refused by the table itself.
* **The ranges are 400s with the contract's codes**, and the edges are accepted.
"""

import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest
from httpx import ASGITransport, AsyncClient
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m01_identity import ROLE_ORDER, Role, Target
from oaf_kernel.contracts.m02_tenancy import ACTIONS as M02_ACTIONS
from oaf_kernel.db import scoped_transaction
from oaf_kernel.errors import ApiError
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.app import create_app, create_internal_app
from oaf_orchestrator.settings import Settings
from tests.db.support import Wiring, start_request, wiring
from tests.dbfixtures import Credential, Rows

INTERNAL = "/internal/m09/v1"


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


def by_role(kit: Wiring, roles: dict[str, Role], monkeypatch: pytest.MonkeyPatch) -> None:
    """M01's ``authorize`` as the real registry answers it, for the actions M02 declares."""
    specs = {spec.name: spec for spec in M02_ACTIONS}
    others = kit.identity.authorize

    async def authorize(ctx: TenantContext, action: str, target: Target | None = None) -> None:
        spec = specs.get(action)
        if spec is None:
            await others(ctx, action, target)
            return
        kit.log.add("m01", "authorize", action)
        role = roles.get(ctx.actor.id)
        if role is None or ROLE_ORDER.index(role) < ROLE_ORDER.index(spec.min_role):
            raise ApiError("auth.forbidden", status=403)

    monkeypatch.setattr(kit.identity, "authorize", authorize)


async def public(
    engine: AsyncEngine,
    kit: Wiring,
    rows: Rows,
    caller: Credential,
    method: str,
    path: str,
    body: Any = None,
) -> tuple[int, dict[str, Any]]:
    built = create_app(Settings(), engine=engine, service=kit.service)
    headers = {"Authorization": f"Service {rows.service('api')}", **caller.behalf()}
    async with AsyncClient(transport=ASGITransport(app=built), base_url="http://o") as client:
        response = await client.request(method, path, headers=headers, json=body)
    return response.status_code, response.json()


async def internal(
    engine: AsyncEngine,
    kit: Wiring,
    rows: Rows,
    caller: Credential,
    operation: str,
    body: dict[str, Any],
    *,
    service: str = "api",
    key: str | None = None,
) -> tuple[int, dict[str, Any]]:
    built = create_internal_app(Settings(), engine=engine, service=kit.service)
    headers = {"Authorization": f"Service {rows.service(service)}", **caller.behalf()}
    if key is not None:
        headers["Idempotency-Key"] = key
    async with AsyncClient(transport=ASGITransport(app=built), base_url="http://o") as client:
        response = await client.post(f"{INTERNAL}/{operation}", headers=headers, json=body)
    return response.status_code, response.json()


def code(body: dict[str, Any]) -> str:
    return str(body["error"]["code"])


def stored_retention(su: psycopg.Connection, tenant: str) -> int | None:
    row = su.execute(
        "SELECT retention_days FROM m09_orchestrator.run_settings WHERE tenant_id = %s",
        (as_uuid(tenant),),
    ).fetchone()
    return None if row is None else int(row[0])


def default_cap(su: psycopg.Connection) -> int:
    row = su.execute("SELECT cap FROM m09_orchestrator.run_cap_default").fetchone()
    assert row is not None
    return int(row[0])


def override(su: psycopg.Connection, tenant: uuid.UUID) -> tuple[bool, int | None]:
    """(a row exists, its cap)."""
    row = su.execute(
        "SELECT cap FROM m09_orchestrator.run_cap_overrides WHERE tenant_id = %s", (tenant,)
    ).fetchone()
    return (False, None) if row is None else (True, row[0])


# --- run settings: the wall --------------------------------------------------------------------


async def test_a_tenant_reads_the_default_and_its_own_change_and_never_anothers(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admin_a, admin_b = rows.credential("session"), rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    by_role(
        kit, {admin_a.context().actor.id: "admin", admin_b.context().actor.id: "admin"}, monkeypatch
    )

    assert await public(app_engine, kit, rows, admin_a, "GET", "/v1/settings/runs") == (
        200,
        {"retention_days": 30, "item_reference_threshold_mb": 10},
    )
    assert await public(
        app_engine, kit, rows, admin_a, "PUT", "/v1/settings/runs", {"retention_days": 7}
    ) == (200, {"retention_days": 7, "item_reference_threshold_mb": 10})
    assert await public(app_engine, kit, rows, admin_a, "GET", "/v1/settings/runs") == (
        200,
        {"retention_days": 7, "item_reference_threshold_mb": 10},
    )
    # B is untouched by A's change, and B's own change is there to be leaked to A.
    assert await public(app_engine, kit, rows, admin_b, "GET", "/v1/settings/runs") == (
        200,
        {"retention_days": 30, "item_reference_threshold_mb": 10},
    )
    assert await public(
        app_engine, kit, rows, admin_b, "PUT", "/v1/settings/runs", {"retention_days": 90}
    ) == (200, {"retention_days": 90, "item_reference_threshold_mb": 10})
    assert await public(app_engine, kit, rows, admin_a, "GET", "/v1/settings/runs") == (
        200,
        {"retention_days": 7, "item_reference_threshold_mb": 10},
    )
    assert (stored_retention(su, admin_a.tenant_id), stored_retention(su, admin_b.tenant_id)) == (
        7,
        90,
    )
    assert ("m01", "authorize", "tenancy.manage") in kit.log.calls


async def test_the_change_moves_retain_until_of_this_tenants_ended_runs_only(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admin_a, admin_b = rows.credential("session"), rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    by_role(
        kit, {admin_a.context().actor.id: "admin", admin_b.context().actor.id: "admin"}, monkeypatch
    )
    ended = datetime(2026, 1, 1, tzinfo=UTC)
    ended_a = await kit.service.start_run(admin_a.context(), start_request(key="a-ended"))
    live_a = await kit.service.start_run(admin_a.context(), start_request(key="a-live"))
    ended_b = await kit.service.start_run(admin_b.context(), start_request(key="b-ended"))
    for run in (ended_a, ended_b):
        su.execute(
            "UPDATE m09_orchestrator.runs SET status = 'succeeded', ended_at = %s, "
            "retain_until = NULL WHERE id = %s",
            (ended, as_uuid(run.id)),
        )

    status, _ = await public(
        app_engine, kit, rows, admin_a, "PUT", "/v1/settings/runs", {"retention_days": 10}
    )
    assert status == 200

    def retain(run_id: str) -> datetime | None:
        row = su.execute(
            "SELECT retain_until FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(run_id),)
        ).fetchone()
        assert row is not None
        return row[0]  # type: ignore[no-any-return]

    assert retain(ended_a.id) == ended + timedelta(days=10)
    assert retain(live_a.id) is None  # not ended: nothing to keep until
    # Another tenant's run, behind the wall: it keeps what its own end gave it (0003m's trigger,
    # oaf-orchestrator#67), B's default retention of 30 days.
    assert retain(ended_b.id) == ended + timedelta(days=30)


# --- run settings: who and what ----------------------------------------------------------------


@pytest.mark.parametrize("role", ["viewer", "operator", "builder"])
async def test_a_member_below_admin_is_refused_and_nothing_is_stored(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
    role: Role,
) -> None:
    member = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    by_role(kit, {member.context().actor.id: role}, monkeypatch)

    status, body = await public(
        app_engine, kit, rows, member, "PUT", "/v1/settings/runs", {"retention_days": 7}
    )

    assert (status, code(body)) == (403, "auth.forbidden")
    assert stored_retention(su, member.tenant_id) is None
    # Reading is not managing: the same member still reads the setting.
    assert await public(app_engine, kit, rows, member, "GET", "/v1/settings/runs") == (
        200,
        {"retention_days": 30, "item_reference_threshold_mb": 10},
    )


async def test_an_api_key_reads_and_with_an_admin_role_changes_the_setting(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    key = rows.credential("api_key")
    kit = wiring(app_engine, worker_engine)
    status, body = await public(app_engine, kit, rows, key, "GET", "/v1/settings/runs")
    assert (status, body) == (200, {"retention_days": 30, "item_reference_threshold_mb": 10})
    status, body = await public(
        app_engine, kit, rows, key, "PUT", "/v1/settings/runs", {"retention_days": 365}
    )
    assert (status, body) == (200, {"retention_days": 365, "item_reference_threshold_mb": 10})


async def test_a_run_credential_neither_reads_nor_changes_the_setting(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    starter = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(starter.context(), start_request(key="box"))
    box = rows.run_credential_for(run.id, starter.tenant_id)

    got = await public(app_engine, kit, rows, box, "GET", "/v1/settings/runs")
    put = await public(
        app_engine, kit, rows, box, "PUT", "/v1/settings/runs", {"retention_days": 7}
    )

    assert (got[0], code(got[1])) == (403, "auth.forbidden")
    assert (put[0], code(put[1])) == (403, "auth.forbidden")
    assert stored_retention(su, starter.tenant_id) is None


@pytest.mark.parametrize("days", [0, -1, 366, 100_000])
async def test_retention_outside_one_to_365_is_the_contracts_400(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    days: int,
) -> None:
    admin = rows.credential("session")
    kit = wiring(app_engine, worker_engine)

    status, body = await public(
        app_engine, kit, rows, admin, "PUT", "/v1/settings/runs", {"retention_days": days}
    )

    assert (status, code(body)) == (400, "run_settings.retention_out_of_range")
    assert stored_retention(su, admin.tenant_id) is None


@pytest.mark.parametrize("days", [1, 365])
async def test_the_edges_of_the_retention_range_are_accepted(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, days: int
) -> None:
    admin = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    assert await public(
        app_engine, kit, rows, admin, "PUT", "/v1/settings/runs", {"retention_days": days}
    ) == (200, {"retention_days": days, "item_reference_threshold_mb": 10})


@pytest.mark.parametrize("value", [True, 7.5, "7", None])
async def test_a_retention_that_is_not_an_integer_is_a_validation_error(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, value: object
) -> None:
    admin = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    status, body = await public(
        app_engine, kit, rows, admin, "PUT", "/v1/settings/runs", {"retention_days": value}
    )
    assert (status, code(body)) == (422, "request.validation")


async def test_the_table_refuses_a_retention_the_contract_forbids(
    app_engine: AsyncEngine, rows: Rows
) -> None:
    """The range is a CHECK as well, so a writer that skipped the service still cannot store it."""
    admin = rows.credential("session")
    with pytest.raises(DBAPIError):
        async with scoped_transaction(app_engine, admin.context()) as conn:
            await conn.execute(
                text(
                    "INSERT INTO m09_orchestrator.run_settings (tenant_id, retention_days) "
                    "VALUES ((SELECT oaf.current_tenant()), 366)"
                )
            )


async def test_the_wall_refuses_a_row_for_another_tenant(
    app_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """WITH CHECK: tenant A cannot write a row carrying tenant B's id."""
    a, b = rows.credential("session"), rows.credential("session")
    with pytest.raises(DBAPIError):
        async with scoped_transaction(app_engine, a.context()) as conn:
            await conn.execute(
                text(
                    "INSERT INTO m09_orchestrator.run_settings (tenant_id, retention_days) "
                    "VALUES (CAST(:b AS uuid), 1)"
                ),
                {"b": str(as_uuid(b.tenant_id))},
            )
    assert stored_retention(su, b.tenant_id) is None


async def test_the_internal_declaration_serves_the_same_two_settings_operations(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admin, viewer = rows.credential("session"), rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    by_role(
        kit, {admin.context().actor.id: "admin", viewer.context().actor.id: "viewer"}, monkeypatch
    )

    assert await internal(app_engine, kit, rows, admin, "get_run_settings", {}) == (
        200,
        {"retention_days": 30, "item_reference_threshold_mb": 10},  # P4S-17's default
    )
    assert await internal(
        app_engine,
        kit,
        rows,
        admin,
        "update_run_settings",
        {"settings": {"retention_days": 45}},
        key="settings-1",
    ) == (200, {"retention_days": 45, "item_reference_threshold_mb": 10})
    # P4S-17's threshold is kept (0003p): a value in range is stored and answered...
    assert await internal(
        app_engine,
        kit,
        rows,
        admin,
        "update_run_settings",
        {"settings": {"retention_days": 45, "item_reference_threshold_mb": 50}},
        key="settings-3",
    ) == (200, {"retention_days": 45, "item_reference_threshold_mb": 50})
    assert await internal(app_engine, kit, rows, admin, "get_run_settings", {}) == (
        200,
        {"retention_days": 45, "item_reference_threshold_mb": 50},
    )
    # ...one over the installation maximum is refused by the declaration's own model
    # (``RunSettings`` bounds it), never answered as kept.
    status, body = await internal(
        app_engine,
        kit,
        rows,
        admin,
        "update_run_settings",
        {"settings": {"retention_days": 45, "item_reference_threshold_mb": 101}},
        key="settings-4",
    )
    assert (status, code(body)) == (422, "request.validation")
    # An update that omits it sends the contract's default, 10 (``RunSettings``).
    assert await internal(
        app_engine,
        kit,
        rows,
        admin,
        "update_run_settings",
        {"settings": {"retention_days": 45}},
        key="settings-5",
    ) == (200, {"retention_days": 45, "item_reference_threshold_mb": 10})
    status, body = await internal(
        app_engine,
        kit,
        rows,
        viewer,
        "update_run_settings",
        {"settings": {"retention_days": 45}},
        key="settings-2",
    )
    assert (status, code(body)) == (403, "auth.forbidden")
    assert await internal(app_engine, kit, rows, admin, "get_run_settings", {}) == (
        200,
        {"retention_days": 45, "item_reference_threshold_mb": 10},
    )


# --- run caps: the operator only ---------------------------------------------------------------


async def test_the_operator_sets_the_default_cap(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    operator = rows.operator()
    kit = wiring(app_engine, worker_engine)

    assert await public(
        app_engine, kit, rows, operator, "PUT", "/v1/operator/run-cap", {"cap": 25}
    ) == (200, {"cap": 25})
    assert default_cap(su) == 25


@pytest.mark.parametrize("kind", ["session", "api_key"])
async def test_a_non_operator_is_refused_the_default_cap(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    kind: str,
) -> None:
    """A tenant's admin session and an API key: M01 allows them everything in their tenant (the
    recording fake says yes to every action), and they are still not the operator."""
    caller = rows.credential(kind)  # type: ignore[arg-type]
    kit = wiring(app_engine, worker_engine)

    status, body = await public(
        app_engine, kit, rows, caller, "PUT", "/v1/operator/run-cap", {"cap": 25}
    )

    assert (status, code(body)) == (403, "auth.forbidden")
    assert default_cap(su) == 10


async def test_an_operators_key_is_not_an_operator_session(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """The operator acts through a session; an API key whose subject is the operator's user is
    still a key, and A46 answers only for a session."""
    operator = rows.operator()
    key = rows.credential("api_key", subject=operator.subject)
    kit = wiring(app_engine, worker_engine)

    status, body = await public(
        app_engine, kit, rows, key, "PUT", "/v1/operator/run-cap", {"cap": 3}
    )

    assert (status, code(body)) == (403, "auth.forbidden")
    assert default_cap(su) == 10


@pytest.mark.parametrize("cap", [0, -5, 1001])
async def test_a_cap_outside_one_to_1000_is_the_contracts_400(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    cap: int,
) -> None:
    operator = rows.operator()
    kit = wiring(app_engine, worker_engine)
    tenant = uuid.uuid4()

    default = await public(
        app_engine, kit, rows, operator, "PUT", "/v1/operator/run-cap", {"cap": cap}
    )
    one = await public(
        app_engine,
        kit,
        rows,
        operator,
        "PUT",
        f"/v1/operator/workspaces/ten_{tenant.hex}/run-cap",
        {"cap": cap},
    )

    assert (default[0], code(default[1])) == (400, "run_settings.cap_out_of_range")
    assert (one[0], code(one[1])) == (400, "run_settings.cap_out_of_range")
    assert default_cap(su) == 10
    assert override(su, tenant) == (False, None)


@pytest.mark.parametrize("cap", [1, 1000])
async def test_the_edges_of_the_cap_range_are_accepted(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, cap: int
) -> None:
    operator = rows.operator()
    kit = wiring(app_engine, worker_engine)
    assert await public(
        app_engine, kit, rows, operator, "PUT", "/v1/operator/run-cap", {"cap": cap}
    ) == (200, {"cap": cap})


async def test_the_operator_sets_and_clears_one_workspaces_cap(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """The workspace is the operator's object (R9), not the operator's own tenant; null puts it
    back on the default, and another tenant's row is never touched."""
    operator = rows.operator()
    kit = wiring(app_engine, worker_engine)
    named, other = uuid.uuid4(), uuid.uuid4()
    path = f"/v1/operator/workspaces/ten_{named.hex}/run-cap"

    assert await public(app_engine, kit, rows, operator, "PUT", path, {"cap": 4}) == (
        200,
        {"cap": 4},
    )
    assert override(su, named) == (True, 4)
    assert override(su, as_uuid(operator.tenant_id)) == (False, None)
    assert override(su, other) == (False, None)
    assert await public(app_engine, kit, rows, operator, "PUT", path, {"cap": None}) == (
        200,
        {"cap": None},
    )
    assert override(su, named) == (True, None)


async def test_a_tenant_admin_is_refused_a_workspace_cap_even_for_their_own_workspace(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    admin = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    mine = as_uuid(admin.tenant_id)

    status, body = await public(
        app_engine,
        kit,
        rows,
        admin,
        "PUT",
        f"/v1/operator/workspaces/{admin.tenant_id}/run-cap",
        {"cap": 1000},
    )

    assert (status, code(body)) == (403, "auth.forbidden")
    assert override(su, mine) == (False, None)


@pytest.mark.parametrize("workspace", ["not-an-id", "run_" + "0" * 32, "ten_xyz"])
async def test_a_workspace_id_that_names_no_tenant_is_not_found(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, workspace: str
) -> None:
    operator = rows.operator()
    kit = wiring(app_engine, worker_engine)
    status, body = await public(
        app_engine,
        kit,
        rows,
        operator,
        "PUT",
        f"/v1/operator/workspaces/{workspace}/run-cap",
        {"cap": 5},
    )
    assert (status, code(body)) == (404, "tenant.not_found")


async def test_a_non_operator_is_refused_before_the_workspace_is_looked_at(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    """Refused as forbidden, not not_found: a non-operator learns nothing about which ids exist."""
    admin = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    status, body = await public(
        app_engine, kit, rows, admin, "PUT", "/v1/operator/workspaces/not-an-id/run-cap", {"cap": 5}
    )
    assert (status, code(body)) == (403, "auth.forbidden")


async def test_the_internal_declaration_sets_both_caps_for_the_operator_only(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    operator, admin = rows.operator(), rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    named = uuid.uuid4()

    assert await internal(
        app_engine,
        kit,
        rows,
        operator,
        "set_default_run_cap",
        {"cap": 50},
        service="orchestrator",
        key="cap-1",
    ) == (200, {})
    assert await internal(
        app_engine,
        kit,
        rows,
        operator,
        "set_tenant_run_cap",
        {"workspace_id": f"ten_{named.hex}", "cap": 7},
        service="orchestrator",
        key="cap-2",
    ) == (200, {})
    refused = await internal(
        app_engine,
        kit,
        rows,
        admin,
        "set_default_run_cap",
        {"cap": 2},
        service="orchestrator",
        key="cap-3",
    )

    assert (refused[0], code(refused[1])) == (403, "auth.forbidden")
    assert default_cap(su) == 50
    assert override(su, named) == (True, 7)


# --- run caps: the table's own refusal ---------------------------------------------------------


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE m09_orchestrator.run_cap_default SET cap = 999",
        "INSERT INTO m09_orchestrator.run_cap_overrides (tenant_id, cap) "
        "VALUES (gen_random_uuid(), 999)",
    ],
)
async def test_a_write_that_skips_the_service_is_refused_unless_an_operator_is_in_scope(
    app_engine: AsyncEngine, rows: Rows, su: psycopg.Connection, statement: str
) -> None:
    """``oaf_app`` holds the grants the routes need; the trigger is what keeps a tenant session on
    that login from using them. The operator's session is the control: same login, same
    statement, accepted."""
    admin = rows.credential("session")
    with pytest.raises(DBAPIError) as refused:
        async with scoped_transaction(app_engine, admin.context()) as conn:
            await conn.execute(text(statement))
    assert getattr(refused.value.orig, "sqlstate", None) == "42501"
    assert default_cap(su) == 10

    operator = rows.operator()
    async with scoped_transaction(app_engine, operator.context()) as conn:
        await conn.execute(text(statement))


async def test_the_wall_refuses_a_delegation_and_admits_a_session_of_the_same_tenant(
    app_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """Contract M09 section 3 admits only a session or an API key to the run settings, so the wall
    itself refuses a delegation: even a door that let one through reads and writes no row."""
    tenant = uuid.uuid4()
    session = rows.credential("session", tenant=tenant)
    delegation = rows.credential("delegation", tenant=tenant)
    su.execute(
        "INSERT INTO m09_orchestrator.run_settings (tenant_id, retention_days) VALUES (%s, 9)",
        (tenant,),
    )
    read = text("SELECT count(*) FROM m09_orchestrator.run_settings")
    async with scoped_transaction(app_engine, session.context()) as conn:
        assert (await conn.execute(read)).scalar_one() == 1  # the control: the row is there
    async with scoped_transaction(app_engine, delegation.context()) as conn:
        assert (await conn.execute(read)).scalar_one() == 0
        changed = await conn.execute(
            text("UPDATE m09_orchestrator.run_settings SET retention_days = 1")
        )
        assert changed.rowcount == 0
    assert stored_retention(su, session.tenant_id) == 9
