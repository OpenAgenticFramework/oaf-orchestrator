# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``export_runs_for_tenant``: M02's owner export of run history, over the real internal adapter.

Four properties, each measured against the real database and the real adapter, because each one
is decided somewhere a unit test cannot see:

* **The wall, not a filter.** The export's statement names no tenant. Tenant B's runs are left out
  by row-level security on ``runs`` under tenant A's owner credential, so the cross-tenant test
  plants runs in both tenants and reads through the adapter, which resolves the caller from the
  database. B's own export is the negative control: B's runs exist, and A does not see them.
* **The owner, and only a session.** The adapter admits only ``session``; the owner role is M01's
  answer on ``tenancy.export``. The fake M01 here decides from the action's real ``ActionSpec``
  (M02's catalogue in the kernel), so a change to which action the export asks about, or to that
  action's minimum role, moves these tests.
* **Summary-only runs export only their summary**, even when the row still holds data (a
  summary-only diagnostic run keeps its script for its own box).
* **Every run exactly once across pages**, including runs queued in the same instant, which only
  the ``id`` half of the keyset can order.
"""

import uuid
from typing import Any

import psycopg
import pytest
from httpx import ASGITransport, AsyncClient
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m01_identity import ROLE_ORDER, Role, Target
from oaf_kernel.contracts.m02_tenancy import ACTIONS as M02_ACTIONS
from oaf_kernel.errors import ApiError
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.app import create_internal_app
from oaf_orchestrator.runs import service as service_module
from oaf_orchestrator.settings import Settings
from tests.db.support import Wiring, start_request, wiring
from tests.dbfixtures import Credential, Rows

PATH = "/internal/m09/v1/export_runs_for_tenant"


def _uuid(prefixed: str) -> str:
    return prefixed.partition("_")[2]


def owner_only(kit: Wiring, roles: dict[str, Role], monkeypatch: pytest.MonkeyPatch) -> None:
    """M01's ``authorize`` as the real registry answers it, for the actions M02 declares.

    The role comes from ``roles`` by actor id (M01 reads it from the membership); the minimum
    role from the action's own ``ActionSpec``. Any other action (the start's ``agent.run``) goes to
    the recording fake as before.
    """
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


async def export_page(
    engine: AsyncEngine, kit: Wiring, rows: Rows, caller: Credential, cursor: str | None = None
) -> tuple[int, dict[str, Any]]:
    built = create_internal_app(Settings(), engine=engine, service=kit.service)
    headers = {"Authorization": f"Service {rows.service('api')}", **caller.behalf()}
    async with AsyncClient(
        transport=ASGITransport(app=built), base_url="http://orchestrator"
    ) as client:
        response = await client.post(PATH, headers=headers, json={"cursor": cursor})
    return response.status_code, response.json()


async def export_all(
    engine: AsyncEngine, kit: Wiring, rows: Rows, caller: Credential
) -> list[list[dict[str, Any]]]:
    """Every page, following ``next_cursor`` as oaf-api's client does; bounded so a cursor that
    never ends fails the test instead of hanging it."""
    pages: list[list[dict[str, Any]]] = []
    cursor: str | None = None
    for _ in range(50):
        status, body = await export_page(engine, kit, rows, caller, cursor)
        assert status == 200, body
        pages.append([record["run"] for record in body["records"]])
        cursor = body["next_cursor"]
        if cursor is None:
            return pages
    raise AssertionError("the export did not end within 50 pages")


async def test_an_owner_exports_every_run_of_their_tenant_and_none_of_another(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owner_a = rows.credential("session")
    owner_b = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    owner_only(
        kit,
        {owner_a.context().actor.id: "owner", owner_b.context().actor.id: "owner"},
        monkeypatch,
    )
    mine = {
        (await kit.service.start_run(owner_a.context(), start_request(key=f"a-{n}"))).id
        for n in range(3)
    }
    theirs = {
        (await kit.service.start_run(owner_b.context(), start_request(key=f"b-{n}"))).id
        for n in range(2)
    }

    seen_by_a = {
        run["id"] for page in await export_all(app_engine, kit, rows, owner_a) for run in page
    }
    seen_by_b = {
        run["id"] for page in await export_all(app_engine, kit, rows, owner_b) for run in page
    }

    assert seen_by_a == mine
    assert seen_by_b == theirs  # the negative control: B's runs are there to be leaked
    assert ("m01", "authorize", "tenancy.export") in kit.log.calls


async def test_an_admin_session_is_forbidden(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Admin is one role short of owner: M01 refuses ``tenancy.export`` and nothing is read."""
    owner = rows.credential("session")
    admin = rows.credential("session", tenant=uuid.UUID(_uuid(owner.tenant_id)))
    kit = wiring(app_engine, worker_engine)
    owner_only(
        kit,
        {owner.context().actor.id: "owner", admin.context().actor.id: "admin"},
        monkeypatch,
    )
    await kit.service.start_run(owner.context(), start_request(key="admin-sees-none"))

    status, body = await export_page(app_engine, kit, rows, admin)
    assert (status, body["error"]["code"]) == (403, "auth.forbidden")
    status, body = await export_page(app_engine, kit, rows, owner)
    assert status == 200 and len(body["records"]) == 1, body  # the control: the owner reads it


@pytest.mark.parametrize("kind", ["api_key", "run"])
async def test_a_credential_that_is_not_a_session_is_refused_by_kind(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, kind: str
) -> None:
    """The adapter refuses the kind before the handler runs: M01 is never asked."""
    owner = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(owner.context(), start_request(key=f"kind-{kind}"))
    tenant = uuid.UUID(_uuid(owner.tenant_id))
    other = (
        rows.run_credential_for(run.id, owner.tenant_id)
        if kind == "run"
        else rows.credential("api_key", tenant=tenant)
    )
    calls_before = list(kit.log.calls)

    status, body = await export_page(app_engine, kit, rows, other)

    assert (status, body["error"]["code"]) == (403, "auth.credential_kind_not_accepted")
    assert ("m01", "authorize", "tenancy.export") not in kit.log.calls[len(calls_before) :]


async def test_the_service_refuses_a_non_session_whatever_the_adapter_does(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows
) -> None:
    """Called in-process with an ``api_key`` context, the service answers ``auth.forbidden``."""
    key = rows.credential("api_key")
    kit = wiring(app_engine, worker_engine)
    with pytest.raises(ApiError) as raised:
        await kit.service.export_runs_for_tenant(key.context(), None)
    assert (raised.value.code, raised.value.status) == ("auth.forbidden", 403)


async def test_a_summary_only_run_exports_no_input_and_no_output(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The row still holds data (as a summary-only diagnostic run's does); the export does not."""
    owner = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    owner_only(kit, {owner.context().actor.id: "owner"}, monkeypatch)
    quiet = await kit.service.start_run(owner.context(), start_request(key="summary-only"))
    kept = await kit.service.start_run(owner.context(), start_request(key="kept"))
    su.execute(
        "UPDATE m09_orchestrator.runs SET summary_only = true, status = 'succeeded', "
        "input = '{\"secret_plan\": 1}', output = '{\"answer\": 42}', ended_at = now() "
        "WHERE id = %s",
        (_uuid(quiet.id),),
    )
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'succeeded', output = '{\"answer\": 7}', "
        "ended_at = now() WHERE id = %s",
        (_uuid(kept.id),),
    )

    (page,) = await export_all(app_engine, kit, rows, owner)
    by_id = {run["id"]: run for run in page}

    assert by_id[quiet.id]["summary_only"] is True
    assert by_id[quiet.id]["input"] is None
    assert by_id[quiet.id]["output"] is None
    assert by_id[quiet.id]["data_kept"] is False
    # The control: a run that keeps its data exports it, so the None above is the stripping.
    assert by_id[kept.id]["input"] == {"question": "what is the slice?"}
    assert by_id[kept.id]["output"] == {"answer": 7}


async def test_paging_returns_every_run_exactly_once(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Eight runs, pages of three, five of them queued in the same instant.

    Runs that share a ``queued_at`` are ordered only by ``id``; a keyset on the timestamp alone
    would repeat or skip exactly those across a page boundary. A run of another tenant queued in
    the same instant sits between them in ``id`` order and must not be counted.
    """
    monkeypatch.setattr(service_module, "EXPORT_PAGE_SIZE", 3)
    owner = rows.credential("session")
    neighbour = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    owner_only(
        kit,
        {owner.context().actor.id: "owner", neighbour.context().actor.id: "owner"},
        monkeypatch,
    )
    mine = [
        (await kit.service.start_run(owner.context(), start_request(key=f"page-{n}"))).id
        for n in range(8)
    ]
    theirs = (await kit.service.start_run(neighbour.context(), start_request(key="page-n"))).id
    su.execute(
        "UPDATE m09_orchestrator.runs SET queued_at = '2026-11-17T00:00:00Z' WHERE id = ANY(%s)",
        ([_uuid(run) for run in mine[2:7]] + [_uuid(theirs)],),
    )

    pages = await export_all(app_engine, kit, rows, owner)
    seen = [run["id"] for page in pages for run in page]

    assert [len(page) for page in pages] == [3, 3, 2]
    assert len(seen) == len(set(seen))
    assert set(seen) == set(mine)
