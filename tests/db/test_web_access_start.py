# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A run's web access at its start (OpenAgenticFramework#55), against the real database.

The mode is copied into the run row by the insert itself, so it is the workspace's value at that
moment and no later change moves a run already written. The sites a person typed are kept only
for that person's own start. The run shows the hosts it could not open, and its box carries the
frozen mode for the broker.
"""

import uuid
from typing import Any

import psycopg
from sqlalchemy.ext.asyncio import AsyncEngine

from tests.db.support import start_request, wiring
from tests.db.test_diagnostic import diagnostic
from tests.dbfixtures import Rows


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


def set_mode(su: psycopg.Connection, tenant: str, mode: str) -> None:
    su.execute(
        "INSERT INTO m09_orchestrator.web_access_settings (tenant_id, mode) VALUES (%s, %s) "
        "ON CONFLICT (tenant_id) DO UPDATE SET mode = EXCLUDED.mode",
        (as_uuid(tenant), mode),
    )


def row(su: psycopg.Connection, run_id: str) -> tuple[Any, ...]:
    found = su.execute(
        "SELECT web_access, typed_hosts FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert found is not None
    return tuple(found)


async def test_a_run_freezes_the_mode_at_start(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    set_mode(su, caller.tenant_id, "ask")
    first = await kit.service.start_run(caller.context(), start_request(key="first"))
    set_mode(su, caller.tenant_id, "none")
    second = await kit.service.start_run(caller.context(), start_request(key="second"))
    assert row(su, first.id)[0] == "ask"
    assert row(su, second.id)[0] == "none"


async def test_a_workspace_with_no_row_starts_runs_on_ask(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    """OpenAgenticFramework#176: a workspace that never chose (only one created after 0004g) is
    on ``ask``, and its run freezes it; no row is written for it."""
    caller, other = rows.credential("session"), rows.credential("session")
    set_mode(su, other.tenant_id, "any_public")  # another workspace's choice is not this one's
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    assert row(su, run.id) == ("ask", [])
    assert su.execute(
        "SELECT count(*) FROM m09_orchestrator.web_access_settings WHERE tenant_id = %s",
        (as_uuid(caller.tenant_id),),
    ).fetchone() == (0,)


async def test_a_diagnostic_run_never_reads_it(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    set_mode(su, caller.tenant_id, "ask")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), diagnostic())
    assert row(su, run.id)[0] is None


async def test_a_persons_start_stores_its_typed_hosts_and_a_marked_start_stores_none(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    key = rows.credential("api_key", tenant=as_uuid(caller.tenant_id))
    kit = wiring(app_engine, worker_engine)
    typed = "summarise https://Mistral.AI/news and openmedia.org"
    own = await kit.service.start_run(caller.context(), start_request(key="own", message=typed))
    marked = await kit.service.start_run(
        caller.context(), start_request(key="marked", message=typed, untrusted_input=True)
    )
    by_key = await kit.service.start_run(key.context(), start_request(key="key", message=typed))
    assert row(su, own.id)[1] == ["mistral.ai", "openmedia.org"]
    assert row(su, marked.id)[1] == []
    assert row(su, by_key.id)[1] == []


async def test_get_run_shows_refused_and_denied_hosts(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    planted = await kit.service.start_run(caller.context(), start_request(key="planted"))
    plain = await kit.service.start_run(caller.context(), start_request(key="plain"))
    su.execute(
        "UPDATE m09_orchestrator.runs SET refused_hosts = %s, denied_hosts = %s WHERE id = %s",
        (["a.example", "b.example"], ["c.example"], as_uuid(planted.id)),
    )
    shown = await kit.service.get_run(caller.context(), planted.id)
    assert shown.refused_hosts == ("a.example", "b.example")
    assert shown.denied_hosts == ("c.example",)
    dumped = (await kit.service.get_run(caller.context(), plain.id)).model_dump(mode="json")
    assert "refused_hosts" not in dumped and "denied_hosts" not in dumped


async def test_the_box_carries_the_runs_mode(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    rows: Rows,
    su: psycopg.Connection,
    mint: str,
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    set_mode(su, caller.tenant_id, "ask")
    await kit.service.start_run(caller.context(), start_request(key="asked"))
    assert await kit.worker.claim_and_start() is not None
    assert kit.runner.specs[-1].web_access == "ask"

    listed_caller = rows.credential("session")
    set_mode(su, listed_caller.tenant_id, "listed_only")
    await kit.service.start_run(listed_caller.context(), start_request(key="listed"))
    assert await kit.worker.claim_and_start() is not None
    assert kit.runner.specs[-1].web_access == "listed_only"

    # A workspace with no row (OpenAgenticFramework#176): its run froze ``ask``.
    plain_caller = rows.credential("session")
    await kit.service.start_run(plain_caller.context(), start_request(key="plain"))
    assert await kit.worker.claim_and_start() is not None
    assert kit.runner.specs[-1].web_access == "ask"
