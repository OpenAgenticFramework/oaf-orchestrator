# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Starting, reading and listing a run, against the real schema."""

import pytest
from httpx import ASGITransport, AsyncClient
from oaf_kernel.contracts.m09_orchestrator import RunFilter, RunSummary
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import to_uuid
from oaf_kernel.pagination import Page, PageParams

from oaf_orchestrator.app import create_app
from oaf_orchestrator.settings import Settings
from tests.db.support import AGENT_ID, start_request, wiring
from tests.dbfixtures import Rows


async def test_start_run_queues_the_run_and_records_its_scope(
    app_engine, worker_engine, rows: Rows
) -> None:
    """The order is the point: the scope is recorded before the run can be claimed.

    A run that became claimable before its scope existed could be claimed, and minted a run
    credential, with nothing recorded about what that credential may reach.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())

    assert run.status == "queued"
    assert run.kind == "agent"
    assert run.definition.id == AGENT_ID
    assert run.input == {"question": "what is the slice?"}
    assert run.output is None and run.ended_at is None
    operations = kit.log.operations()
    assert operations == ["authorize", "get_frozen", "record_run_scope"]
    scope = kit.identity.scopes[run.id]
    assert scope.version_ref == f"agent:{AGENT_ID}:1"
    assert scope.providers == kit.agents.versions[(AGENT_ID, 1)].model.provider_ids


async def test_start_run_is_idempotent_on_key(app_engine, worker_engine, rows: Rows) -> None:
    """The same key answers with the same run, and starts nothing the second time."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    first = await kit.service.start_run(caller.context(), start_request(key="idem-planted-1"))
    again = await kit.service.start_run(caller.context(), start_request(key="idem-planted-1"))
    other = await kit.service.start_run(caller.context(), start_request(key="idem-planted-2"))

    assert again.id == first.id
    assert other.id != first.id
    # One queued event for the run, not two: the second call stored nothing.
    events = await kit.service.read_events(caller.context(), first.id, None, 50)
    assert [event.type for event in events.items] == ["run.run.queued"]


async def test_one_key_is_one_run_per_tenant(app_engine, worker_engine, rows: Rows) -> None:
    """Two tenants may use the same key; the uniqueness is ``(tenant, key)`` and not the key.

    Without the tenant in it, the second tenant's start would answer with the first tenant's run
    -- and the wall would then hide that run from it, so it would be handed an id it cannot read.
    """
    one = rows.credential("session")
    two = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    mine = await kit.service.start_run(one.context(), start_request(key="shared"))
    yours = await kit.service.start_run(two.context(), start_request(key="shared"))
    assert mine.id != yours.id


async def test_a_run_of_another_tenant_is_not_found(app_engine, worker_engine, rows: Rows) -> None:
    """Not filtered out: not there. The wall is the database's, keyed on the credential."""
    mine = rows.credential("session")
    theirs = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(mine.context(), start_request())
    with pytest.raises(ApiError) as raised:
        await kit.service.get_run(theirs.context(), run.id)
    assert (raised.value.code, raised.value.status) == ("run.not_found", 404)


async def test_start_run_refuses_an_unpublished_definition(
    app_engine, worker_engine, rows: Rows
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    with pytest.raises(ApiError) as raised:
        await kit.service.start_run(caller.context(), start_request(version=9))
    assert (raised.value.code, raised.value.status) == ("run.definition_not_published", 409)


async def test_start_run_refuses_a_caller_without_the_action(
    app_engine, worker_engine, rows: Rows
) -> None:
    """``agent.run`` is checked before anything is read, let alone written."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.identity.allow = False
    with pytest.raises(ApiError) as raised:
        await kit.service.start_run(caller.context(), start_request())
    assert (raised.value.code, raised.value.status) == ("auth.forbidden", 403)
    assert kit.log.operations() == ["authorize"]


async def test_list_runs_pages_newest_first_with_no_gap_and_no_duplicate(
    app_engine, worker_engine, rows: Rows
) -> None:
    """The keyset is ``(queued_at, id)``, so runs queued in one instant are still ordered."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    started = [
        (await kit.service.start_run(caller.context(), start_request(key=f"k{i}"))).id
        for i in range(7)
    ]

    seen: list[str] = []
    cursor: str | None = None
    for _page in range(10):
        page = await kit.service.list_runs(
            caller.context(), RunFilter(), PageParams(limit=3, cursor=cursor)
        )
        seen += [row.id for row in page.items]
        cursor = page.next_cursor
        if cursor is None:
            break
    assert cursor is None
    assert seen == list(reversed(started)), "newest first, every run once"


async def test_list_runs_filters_by_status_and_agent(app_engine, worker_engine, rows: Rows) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    await kit.service.start_run(caller.context(), start_request(key="k1"))

    queued = await kit.service.list_runs(caller.context(), RunFilter(status="queued"), PageParams())
    assert len(queued.items) == 1
    ended = await kit.service.list_runs(
        caller.context(), RunFilter(status="succeeded"), PageParams()
    )
    assert ended.items == []
    other_agent = await kit.service.list_runs(
        caller.context(), RunFilter(agent_id="agt_nobody"), PageParams()
    )
    assert other_agent.items == []


async def test_list_runs_row_started_by_is_get_runs_started_by(
    app_engine, worker_engine, rows: Rows
) -> None:
    """Section 7 (M9 amendment 2026-12-17): every listed row's ``started_by`` equals ``getRun``'s
    for that run, for runs started by two different actors. ``RunSummary.started_by`` is
    ``Run.started_by``, read from the same row in the one query."""
    first = rows.credential("session")
    second = rows.credential("session", tenant=to_uuid(first.tenant_id, "ten"))
    kit = wiring(app_engine, worker_engine)
    for i, who in enumerate((first, second, first)):
        await kit.service.start_run(who.context(), start_request(key=f"s{i}"))

    listed = await kit.service.list_runs(first.context(), RunFilter(), PageParams())
    assert len(listed.items) == 3
    for item in listed.items:
        assert item.started_by == (await kit.service.get_run(first.context(), item.id)).started_by
    assert [item.started_by.id for item in listed.items] == [
        first.context().actor.id,
        second.context().actor.id,
        first.context().actor.id,
    ]


async def test_list_runs_filters_by_starter_before_the_page(
    app_engine, worker_engine, rows: Rows
) -> None:
    """The starter filter is in the query, not applied to a page: every page is full."""
    first = rows.credential("session")
    second = rows.credential("session", tenant=to_uuid(first.tenant_id, "ten"))
    kit = wiring(app_engine, worker_engine)
    firsts: list[str] = []
    for i in range(5):
        firsts.append((await kit.service.start_run(first.context(), start_request(key=f"a{i}"))).id)
        await kit.service.start_run(second.context(), start_request(key=f"b{i}"))

    pages = await _every_page(
        kit, first.context(), RunFilter(started_by=first.context().actor.id), limit=2
    )
    assert [len(page) for page in pages] == [2, 2, 1]
    assert [run for page in pages for run in page] == list(reversed(firsts))
    nobody = await kit.service.list_runs(
        first.context(), RunFilter(started_by="usr_nobody"), PageParams()
    )
    assert nobody.items == []
    agents = await kit.service.list_runs(
        first.context(), RunFilter(definition_kind="agent"), PageParams(limit=100)
    )
    assert len(agents.items) == 10
    workflows = await kit.service.list_runs(
        first.context(), RunFilter(definition_kind="workflow"), PageParams()
    )
    assert workflows.items == []


async def test_the_public_route_takes_the_starter_and_definition_kind_filters(
    app_engine, worker_engine, rows: Rows
) -> None:
    """``GET /v1/runs`` as the gateway forwards it: both query parameters reach the query, each
    row carries ``started_by``, and a value outside the contract is a validation error."""
    first = rows.credential("session")
    second = rows.credential("session", tenant=to_uuid(first.tenant_id, "ten"))
    kit = wiring(app_engine, worker_engine)
    firsts: list[str] = []
    for i in range(3):
        firsts.append((await kit.service.start_run(first.context(), start_request(key=f"h{i}"))).id)
        await kit.service.start_run(second.context(), start_request(key=f"k{i}"))

    app = create_app(Settings(), engine=app_engine, service=kit.service)
    headers = {"Authorization": f"Service {rows.service('api')}", **first.behalf()}
    starter = first.context().actor.id
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://o") as client:
        mine = await client.get(
            "/v1/runs",
            params={"started_by": starter, "definition_kind": "agent", "limit": 2},
            headers=headers,
        )
        assert mine.status_code == 200, mine.text
        page = Page[RunSummary].model_validate(mine.json())
        assert [r.id for r in page.items] == list(reversed(firsts))[:2]
        assert all(r.started_by.id == starter for r in page.items)
        assert page.next_cursor is not None
        rest = await client.get(
            "/v1/runs",
            params={"started_by": starter, "definition_kind": "agent", "cursor": page.next_cursor},
            headers=headers,
        )
        assert [r["id"] for r in rest.json()["items"]] == [firsts[0]]
        workflows = await client.get(
            "/v1/runs", params={"definition_kind": "workflow"}, headers=headers
        )
        assert (workflows.status_code, workflows.json()["items"]) == (200, [])
        for bad in ({"definition_kind": "quick_agent"}, {"started_by": ""}):
            refused = await client.get("/v1/runs", params=bad, headers=headers)
            assert refused.status_code == 422, (bad, refused.text)
            assert refused.json()["error"]["code"] == "request.validation", bad


async def _every_page(kit, ctx, filters: RunFilter, *, limit: int) -> list[list[str]]:
    """Each page's run ids, following the cursor to the end."""
    pages: list[list[str]] = []
    cursor: str | None = None
    for _page in range(20):
        page = await kit.service.list_runs(ctx, filters, PageParams(limit=limit, cursor=cursor))
        pages.append([row.id for row in page.items])
        cursor = page.next_cursor
        if cursor is None:
            return pages
    raise AssertionError("the cursor never ended")
