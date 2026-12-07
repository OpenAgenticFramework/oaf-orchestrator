# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The run cap at the claim and ``retain_until`` at the run end (oaf-orchestrator#67).

Against the real A12 and the real trigger, because both properties are the database's:

* **A tenant at its cap is passed over.** With a cap of N, the N+1th claim of that tenant gets
  nothing, another tenant's run is still claimed past it, and once one of the N ends the next claim
  takes the waiting run. The override wins over the installation default, and a ``NULL`` override
  is the default again.
* **Two workers cannot admit past the cap together.** The first claim's transaction is held open
  while the second asks -- the one moment the two can collide. Without the tenant's lock the second
  counts on a snapshot that cannot see the first and takes a second run.
* **Every run end carries ``retain_until`` = ``ended_at`` + the tenant's retention**: the worker's
  terminal write as the run's own credential, the cancel as the caller's, and the reaper as the
  definer owner. Each tenant here holds a retention other than the default, so a writer that could
  not read its tenant's row (and fell back to 30 days) is a red test, and a tenant with no row is
  the default's own case.
"""

import asyncio
import uuid
from datetime import datetime, timedelta

import psycopg
import pytest
from oaf_kernel.db import create_engine, no_tenant_transaction, scoped_transaction
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError

from oaf_orchestrator.engine.claim import claim_expired_runs, claim_run, run_context
from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows, _engine_for, _require_database


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


async def queue(kit, caller, key: str) -> str:
    return (await kit.service.start_run(caller.context(), start_request(key=key))).id


def set_override(su: psycopg.Connection, tenant: str, cap: int | None) -> None:
    """The operator's override, written round 0003l's operator trigger as a fixture."""
    with su.transaction():
        su.execute("SET LOCAL session_replication_role = replica")
        su.execute(
            "INSERT INTO m09_orchestrator.run_cap_overrides (tenant_id, cap) VALUES (%s, %s) "
            "ON CONFLICT (tenant_id) DO UPDATE SET cap = EXCLUDED.cap",
            (as_uuid(tenant), cap),
        )


def set_default(su: psycopg.Connection, cap: int) -> None:
    """The installation default; ``Rows.cleanup`` puts it back to 10."""
    with su.transaction():
        su.execute("SET LOCAL session_replication_role = replica")
        su.execute("UPDATE m09_orchestrator.run_cap_default SET cap = %s", (cap,))


def set_retention(su: psycopg.Connection, tenant: str, days: int) -> None:
    su.execute(
        "INSERT INTO m09_orchestrator.run_settings (tenant_id, retention_days) VALUES (%s, %s)",
        (as_uuid(tenant), days),
    )


def end_by_hand(su: psycopg.Connection, run_id: str) -> None:
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'succeeded', ended_at = clock_timestamp(), "
        "lease_owner = NULL, lease_expires_at = NULL, box_id = NULL WHERE id = %s",
        (as_uuid(run_id),),
    )


def going(su: psycopg.Connection, tenant: str) -> int:
    row = su.execute(
        "SELECT count(*) FROM m09_orchestrator.runs "
        " WHERE tenant_id = %s AND status IN ('starting', 'running')",
        (as_uuid(tenant),),
    ).fetchone()
    assert row is not None
    return int(row[0])


def ended_and_retained(su: psycopg.Connection, run_id: str) -> tuple[datetime, datetime | None]:
    row = su.execute(
        "SELECT ended_at, retain_until FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert row is not None and row[0] is not None, "the run has not ended"
    return row[0], row[1]


# --- the cap at the claim ----------------------------------------------------------------------


async def test_with_a_cap_of_n_the_next_claim_waits_until_one_ends(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    capped, other = rows.credential("session"), rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    set_override(su, capped.tenant_id, 2)
    first = await queue(kit, capped, "c1")
    second = await queue(kit, capped, "c2")
    third = await queue(kit, capped, "c3")
    elsewhere = await queue(kit, other, "o1")

    taken = [await claim_run(worker_engine) for _ in range(2)]
    assert [claim.run_id for claim in taken if claim] == [first, second]
    # The third is older than the other tenant's run, and it waits: the claim passes over a tenant
    # at its cap, so that tenant does not delay another.
    passed = await claim_run(worker_engine)
    assert passed is not None and passed.run_id == elsewhere
    assert await claim_run(worker_engine) is None, "the N+1th run of a tenant at its cap waits"
    assert going(su, capped.tenant_id) == 2

    end_by_hand(su, first)
    after = await claim_run(worker_engine)
    assert after is not None and after.run_id == third
    assert going(su, capped.tenant_id) == 2


async def test_the_installation_default_applies_without_an_override_and_after_a_null_one(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    set_default(su, 1)
    first = await queue(kit, caller, "d1")
    second = await queue(kit, caller, "d2")
    third = await queue(kit, caller, "d3")

    claim = await claim_run(worker_engine)
    assert claim is not None and claim.run_id == first
    assert await claim_run(worker_engine) is None, "the default of 1 holds the second back"

    # An override above the default lets one more go; a NULL override is the default again.
    set_override(su, caller.tenant_id, 2)
    claim = await claim_run(worker_engine)
    assert claim is not None and claim.run_id == second
    set_override(su, caller.tenant_id, None)
    end_by_hand(su, first)
    assert await claim_run(worker_engine) is None, "a NULL override is the default of 1"
    end_by_hand(su, second)
    claim = await claim_run(worker_engine)
    assert claim is not None and claim.run_id == third


async def test_two_workers_cannot_admit_past_the_cap_together(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    set_override(su, caller.tenant_id, 1)
    first = await queue(kit, caller, "w1")
    await queue(kit, caller, "w2")

    async with no_tenant_transaction(worker_engine) as held:
        mine = (await held.execute(text("SELECT * FROM oaf.claim_run()"))).one()
        assert str(mine.run_id) == str(as_uuid(first))
        # A second worker while the first claim is uncommitted: its snapshot cannot see the first
        # claim, so only the tenant's lock stops it taking the second run.
        async with no_tenant_transaction(worker_engine) as other:
            theirs = (await other.execute(text("SELECT * FROM oaf.claim_run()"))).all()
        assert theirs == []

    # And once the first claim has committed, the count sees it.
    assert await claim_run(worker_engine) is None
    assert going(su, caller.tenant_id) == 1


async def test_a_claim_counts_a_claim_committed_after_its_transaction_began(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The second worker's transaction starts, and reads, before the first worker's claim
    commits; its claim comes after. At READ COMMITTED each statement of A12 takes a fresh
    snapshot, so the count sees the committed claim and cap 1 admits one run, not two. Under a
    snapshot-per-transaction level the count would not see it, which is why A12 refuses one
    (the next test)."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    set_override(su, caller.tenant_id, 1)
    first = await queue(kit, caller, "r1")
    await queue(kit, caller, "r2")
    second_worker = _engine_for("oaf_worker")
    try:
        async with no_tenant_transaction(second_worker) as later:
            # The transaction has begun and used a snapshot before the first claim exists.
            assert (await later.execute(text("SELECT 1"))).scalar() == 1
            claim = await claim_run(worker_engine)
            assert claim is not None and claim.run_id == first
            theirs = (await later.execute(text("SELECT * FROM oaf.claim_run()"))).all()
            assert theirs == [], "a claim committed after this transaction began was not counted"
    finally:
        await second_worker.dispose()
    assert going(su, caller.tenant_id) == 1


async def test_a_claim_at_repeatable_read_is_refused(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A12's recount needs a fresh snapshot per statement; at REPEATABLE READ it refuses rather
    than count on a snapshot older than another worker's committed claim."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller, "rr1")
    url, secrets_dir = _require_database()
    password = (secrets_dir / "oaf_worker.password").read_text().strip()
    built = make_url(url).set(
        drivername="postgresql+psycopg", username="oaf_worker", password=password
    )
    repeatable = create_engine(
        built.render_as_string(hide_password=False), isolation_level="REPEATABLE READ"
    )
    try:
        with pytest.raises(DBAPIError, match="a claim runs at READ COMMITTED only"):
            async with no_tenant_transaction(repeatable) as conn:
                await conn.execute(text("SELECT * FROM oaf.claim_run()"))
    finally:
        await repeatable.dispose()
    row = su.execute(
        "SELECT status, fencing FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(run_id),)
    ).fetchone()
    assert row == ("queued", 0)


async def test_many_workers_racing_at_cap_one_admit_one(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Eight workers claim at once, each on its own connection, for a tenant at cap 1 with eight
    queued runs, five rounds over: every round admits exactly one. Interleaves the scan, the
    lock and the recount of concurrent claims, where some claim scans before another commits
    and takes the lock after it."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    set_override(su, caller.tenant_id, 1)
    for n in range(8):
        await queue(kit, caller, f"race-{n}")
    engines = [_engine_for("oaf_worker") for _ in range(8)]
    try:
        for _ in range(5):
            claims = await asyncio.gather(*(claim_run(engine) for engine in engines))
            admitted = [claim for claim in claims if claim is not None]
            # The worker that holds the tenant's lock with a free slot always admits; every other
            # one passes over the tenant or counts that claim. So exactly one, every round.
            assert len(admitted) == 1, admitted
            assert going(su, caller.tenant_id) == 1
            end_by_hand(su, admitted[0].run_id)
    finally:
        for engine in engines:
            await engine.dispose()


# --- retain_until at the run end ---------------------------------------------------------------


async def test_the_workers_terminal_write_carries_the_tenants_retention(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """As the run's own credential, behind ``run_settings``' wall: the path most runs end by."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    set_retention(su, caller.tenant_id, 7)
    run_id = await queue(kit, caller, "t1")
    claim = await claim_run(worker_engine)
    assert claim is not None and claim.run_id == run_id
    # The worker's own statement, as the worker sends it.
    from oaf_orchestrator.engine.worker import _TERMINAL

    async with scoped_transaction(worker_engine, run_context(claim)) as conn:
        moved = await conn.execute(
            _TERMINAL,
            {
                "status": "succeeded",
                "reason": None,
                "limit_hit": None,
                "failed_step": None,
                "output": None,
                "id": str(as_uuid(run_id)),
                "fencing": claim.fencing,
            },
        )
        assert moved.rowcount == 1

    ended, retained = ended_and_retained(su, run_id)
    assert retained == ended + timedelta(days=7)


async def test_a_cancel_and_the_reaper_carry_the_tenants_retention(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The listener as the caller's credential, and a definer as its owner, across tenants."""
    a, b, plain = (rows.credential("session") for _ in range(3))
    kit = wiring(app_engine, worker_engine)
    set_retention(su, a.tenant_id, 3)
    set_retention(su, b.tenant_id, 90)

    cancelled = await queue(kit, a, "x1")
    await kit.service.cancel_run(a.context(), cancelled, None)

    lost = await queue(kit, b, "x2")
    claim = await claim_run(worker_engine)
    assert claim is not None and claim.run_id == lost
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'running', box_id = 'box_planted', "
        "lease_expires_at = now() - interval '1 second' WHERE id = %s",
        (as_uuid(lost),),
    )
    reaped = await claim_expired_runs(worker_engine)
    assert [(r.run_id, r.outcome) for r in reaped] == [(lost, "failed")]

    defaulted = await queue(kit, plain, "x3")
    await kit.service.cancel_run(plain.context(), defaulted, None)

    for run_id, days in ((cancelled, 3), (lost, 90), (defaulted, 30)):
        ended, retained = ended_and_retained(su, run_id)
        assert retained == ended + timedelta(days=days), run_id


async def test_a_run_that_already_ended_keeps_its_retain_until(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Only the write that ends the run sets it; a later write to the row leaves it."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller, "k1")
    await kit.service.cancel_run(caller.context(), run_id, None)
    ended, retained = ended_and_retained(su, run_id)
    assert retained == ended + timedelta(days=30)

    set_retention(su, caller.tenant_id, 5)
    su.execute(
        "UPDATE m09_orchestrator.runs SET status_reason = 'touched' WHERE id = %s",
        (as_uuid(run_id),),
    )
    assert ended_and_retained(su, run_id) == (ended, retained)
