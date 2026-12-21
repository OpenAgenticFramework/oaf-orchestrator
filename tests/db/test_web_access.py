# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The workspace's web access mode (OpenAgenticFramework#55), against the real database.

Through both doors: the internal declaration's ``get_web_access`` / ``update_web_access`` and the
public ``/v1/settings/web-access`` the gateway forwards. What is measured:

* a workspace with no row reads ``ask`` (OpenAgenticFramework#176: only a workspace created after
  0004g has none);
* an admin's **session** changes it, for its own workspace only (the wall);
* a member below admin, any API key and a run are refused, and nothing is stored;
* an unknown mode is a validation error before anything is decided.
"""

import uuid
from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m01_identity import Role
from oaf_kernel.contracts.m09_orchestrator import WebAccessSettings
from oaf_kernel.errors import ApiError
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.run_settings import RunSettingsService
from tests.db.support import start_request, wiring
from tests.db.test_run_settings import by_role, code, internal, public
from tests.dbfixtures import Rows


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


def stored_mode(su: psycopg.Connection, tenant: str) -> str | None:
    row = su.execute(
        "SELECT mode FROM m09_orchestrator.web_access_settings WHERE tenant_id = %s",
        (as_uuid(tenant),),
    ).fetchone()
    return None if row is None else str(row[0])


async def test_a_workspace_with_no_row_reads_ask(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    kit = wiring(app_engine, worker_engine)
    for kind in ("session", "api_key"):
        caller = rows.credential(kind)  # type: ignore[arg-type]
        assert await internal(app_engine, kit, rows, caller, "get_web_access", {}) == (
            200,
            {"mode": "ask"},
        )
        assert await public(app_engine, kit, rows, caller, "GET", "/v1/settings/web-access") == (
            200,
            {"mode": "ask"},
        )


async def test_an_admin_session_changes_it_and_only_its_own_workspace(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admin, other = rows.credential("session"), rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    by_role(kit, {admin.context().actor.id: "admin"}, monkeypatch)

    assert await internal(
        app_engine,
        kit,
        rows,
        admin,
        "update_web_access",
        {"settings": {"mode": "ask"}},
        key="web-access-1",
    ) == (200, {"mode": "ask"})
    assert await internal(app_engine, kit, rows, admin, "get_web_access", {}) == (
        200,
        {"mode": "ask"},
    )
    assert await public(
        app_engine, kit, rows, admin, "PUT", "/v1/settings/web-access", {"mode": "none"}
    ) == (200, {"mode": "none"})
    assert await internal(app_engine, kit, rows, other, "get_web_access", {}) == (
        200,
        {"mode": "ask"},
    )
    assert (stored_mode(su, admin.tenant_id), stored_mode(su, other.tenant_id)) == ("none", None)
    assert ("m01", "authorize", "tenancy.manage") in kit.log.calls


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

    status, body = await internal(
        app_engine,
        kit,
        rows,
        member,
        "update_web_access",
        {"settings": {"mode": "ask"}},
        key="web-access-2",
    )
    assert (status, code(body)) == (403, "auth.forbidden")
    status, body = await public(
        app_engine, kit, rows, member, "PUT", "/v1/settings/web-access", {"mode": "ask"}
    )
    assert (status, code(body)) == (403, "auth.forbidden")
    assert stored_mode(su, member.tenant_id) is None


async def test_an_admin_api_key_cannot_change_it(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unlike retention: which sites agents reach is decided by a person, signed in."""
    key = rows.credential("api_key")
    kit = wiring(app_engine, worker_engine)
    by_role(kit, {key.context().actor.id: "owner"}, monkeypatch)

    with pytest.raises(ApiError) as raised:
        await kit_service(app_engine, kit).update_web_access(key.context(), settings("ask"))
    assert raised.value.code == "auth.forbidden"
    status, body = await public(
        app_engine, kit, rows, key, "PUT", "/v1/settings/web-access", {"mode": "ask"}
    )
    assert (status, code(body)) == (403, "auth.forbidden")
    assert stored_mode(su, key.tenant_id) is None


async def test_a_run_credential_neither_reads_nor_changes_it(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    starter = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(starter.context(), start_request(key="box"))
    box = rows.run_credential_for(run.id, starter.tenant_id)
    service = kit_service(app_engine, kit)

    for attempt in (
        lambda: service.get_web_access(box.context()),
        lambda: service.update_web_access(box.context(), settings("any_public")),
    ):
        with pytest.raises(ApiError) as raised:
            await attempt()
        assert raised.value.code == "auth.forbidden"
    got = await public(app_engine, kit, rows, box, "GET", "/v1/settings/web-access")
    assert (got[0], code(got[1])) == (403, "auth.forbidden")
    assert stored_mode(su, starter.tenant_id) is None


async def test_an_unknown_mode_is_a_validation_error(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admin = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    by_role(kit, {admin.context().actor.id: "admin"}, monkeypatch)

    status, body = await internal(
        app_engine,
        kit,
        rows,
        admin,
        "update_web_access",
        {"settings": {"mode": "all"}},
        key="web-access-3",
    )
    assert (status, code(body)) == (422, "request.validation")
    status, body = await public(
        app_engine, kit, rows, admin, "PUT", "/v1/settings/web-access", {"mode": "all"}
    )
    assert status == 422
    assert stored_mode(su, admin.tenant_id) is None


def kit_service(app_engine: AsyncEngine, kit: Any) -> RunSettingsService:
    return RunSettingsService(engine=app_engine, identity=kit.identity)


def settings(mode: str) -> WebAccessSettings:
    return WebAccessSettings.model_validate({"mode": mode})
