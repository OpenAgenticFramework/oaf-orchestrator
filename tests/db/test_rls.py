# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The tenant wall, measured as a wall rather than as a filter.

``test_run_credential_cannot_read_another_run`` has two halves and they are two different
mechanisms. Across tenants it is the **database**: the row is not there, whatever the service
does. Within one tenant it is the **service**, because the wall admits every run of the tenant, so
without the extra check one run credential would read its neighbour's run.

Both are here because either one alone looks like the whole thing. ``tests/test_append_rules.py``
has the service half with no database at all, which is what proves it happens before any query;
this file has it against the real wall, and the cross-tenant half, which no amount of application
code can give you.
"""

import pytest
from oaf_kernel.contracts.m09_orchestrator import RunEventIn, RunFilter
from oaf_kernel.errors import ApiError
from oaf_kernel.pagination import PageParams
from sqlalchemy import text

from oaf_orchestrator.db import joined_or_new
from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows


async def test_run_credential_cannot_read_another_run(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """Its own tenant's neighbour: refused by the service, with ``auth.forbidden``."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    mine = await kit.service.start_run(caller.context(), start_request(key="mine"))
    yours = await kit.service.start_run(caller.context(), start_request(key="yours"))
    box = rows.run_credential_for(mine.id, caller.tenant_id)

    assert (await kit.service.get_run(box.context(), mine.id)).id == mine.id
    with pytest.raises(ApiError) as raised:
        await kit.service.get_run(box.context(), yours.id)
    assert (raised.value.code, raised.value.status) == ("auth.forbidden", 403)


async def test_a_run_credential_lists_only_its_own_run(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """A box cannot enumerate its tenant: ``list_runs`` answers its own run and no other.

    The negative control is the session beside it, which sees both runs, so an empty answer for
    the box is the narrowing and not an empty tenant.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    mine = await kit.service.start_run(caller.context(), start_request(key="list-mine"))
    yours = await kit.service.start_run(caller.context(), start_request(key="list-yours"))
    box = rows.run_credential_for(mine.id, caller.tenant_id)

    seen = await kit.service.list_runs(box.context(), RunFilter(), PageParams(limit=50))
    assert [run.id for run in seen.items] == [mine.id]
    everyone = await kit.service.list_runs(caller.context(), RunFilter(), PageParams(limit=50))
    assert {run.id for run in everyone.items} >= {mine.id, yours.id}


async def test_a_run_of_another_tenant_is_behind_the_wall_not_a_filter(
    app_engine, worker_engine, rows: Rows
) -> None:
    """Across tenants the row is **not there**, which is a different claim from being hidden.

    Asserted on a raw count inside a transaction scoped to the other tenant's credential, so it is
    the database's answer and not the service's: a service bug could not make this pass.
    """
    one = rows.credential("session")
    two = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    theirs = await kit.service.start_run(one.context(), start_request())

    async with joined_or_new(app_engine, two.context()) as conn:
        rows_seen = (
            await conn.execute(text("SELECT count(*) FROM m09_orchestrator.runs"))
        ).scalar_one()
        named = (
            await conn.execute(
                text("SELECT count(*) FROM m09_orchestrator.runs WHERE id = CAST(:id AS uuid)"),
                {"id": theirs.id.partition("_")[2]},
            )
        ).scalar_one()
    assert (rows_seen, named) == (0, 0)


async def test_the_events_of_another_tenants_run_are_unreachable(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    one = rows.credential("session")
    two = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    theirs = await kit.service.start_run(one.context(), start_request())

    with pytest.raises(ApiError) as raised:
        await kit.service.read_events(two.context(), theirs.id, None, 50)
    assert raised.value.code == "run.not_found"
    async with joined_or_new(app_engine, two.context()) as conn:
        count = (
            await conn.execute(text("SELECT count(*) FROM m09_orchestrator.run_events"))
        ).scalar_one()
    assert count == 0


async def test_a_run_credential_of_another_tenant_cannot_append(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """The box of one tenant's run cannot write to another tenant's run, by either mechanism.

    The actor check refuses it first; the wall would refuse it anyway. Asserted together, because
    a change that removed the first should still not open the second.
    """
    one = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    theirs = await kit.service.start_run(one.context(), start_request())
    # A run credential of a different tenant, whose subject happens to be that run's id: the most
    # favourable case for an attacker, and still refused.
    other_tenant = rows.credential("session")
    impostor = rows.run_credential_for(theirs.id, other_tenant.tenant_id)

    with pytest.raises(ApiError) as raised:
        await kit.service.append_events(
            impostor.context(),
            theirs.id,
            1,
            [RunEventIn(type="run.engine.started", payload={})],
        )
    assert raised.value.code == "run.not_found"
    count = su.execute(
        "SELECT count(*) FROM m09_orchestrator.run_events WHERE run_id = %s",
        (theirs.id.partition("_")[2],),
    ).fetchone()
    assert count is not None and count[0] == 1, "only run.run.queued"
