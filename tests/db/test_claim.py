# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The claim, the lease and the reaper: A12, A74, A20 and A21 against the real definers.

The slice's ``test_claim_mints_run_credential_in_same_transaction_as_lease`` and
``test_box_lost_fails_run_with_box_lost``, and the properties the engine rests on: oldest first,
two workers never get the same run, a stale generation is refused, and a lease that runs out is
reaped rather than held forever.

**What the minting test does and does not claim.** M01's A13 is not written yet, so
``tests/dbfixtures.py`` installs a stand-in where the database has none. These tests therefore
assert what **A12** is responsible for -- that the lease, the generation, the event and the
credential are one transaction, so rolling the claim back leaves none of them -- and assert
nothing about how A13 mints. That A12 goes through A13 at all is read from the migration's text in
``tests/test_migration_text.py``, which needs no database and no stand-in.
"""

import asyncio
import importlib
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pytest
from oaf_kernel.db import no_tenant_transaction, scoped_transaction
from sqlalchemy import text

from oaf_orchestrator.engine.claim import claim_expired_runs, claim_run, renew_run_lease
from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows, _require_database

LEASE_SECONDS: int = importlib.import_module(
    "oaf_orchestrator.migrations.versions.0003b_lease_bound_credentials"
).LEASE_SECONDS


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


async def queue(kit, caller, key: str = "idem-planted-1") -> str:
    return (await kit.service.start_run(caller.context(), start_request(key=key))).id


async def test_claim_takes_the_oldest_queued_run_first(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    first = await queue(kit, caller, "k1")
    second = await queue(kit, caller, "k2")
    third = await queue(kit, caller, "k3")

    taken = [(await claim_run(worker_engine)) for _ in range(3)]
    assert [claim.run_id for claim in taken if claim] == [first, second, third]
    assert await claim_run(worker_engine) is None, "an empty queue claims nothing"


async def test_claim_raises_the_generation_and_takes_a_thirty_second_lease(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The numbers are the contract's phase 2 values; the generation starts at 1, never 0."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller)
    claim = await claim_run(worker_engine)
    assert claim is not None
    assert (claim.fencing, claim.attempt) == (1, 1)

    row = su.execute(
        "SELECT status, fencing, attempt, lease_owner, "
        "       extract(epoch FROM lease_expires_at - now())::int "
        "  FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert row is not None
    status, fencing, attempt, owner, seconds_left = row
    assert (status, fencing, attempt) == ("starting", 1, 1)
    assert owner, "a lease nobody owns cannot be reaped by name"
    assert 25 <= seconds_left <= 30


async def test_claim_writes_the_starting_event_in_the_claims_transaction(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """Persist before notify (rule 1): the claim's event is the claim's, not a later write."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller)
    claim = await claim_run(worker_engine)
    assert claim is not None

    events = await kit.service.read_events(caller.context(), run_id, None, 50)
    assert [event.type for event in events.items] == ["run.run.queued", "run.run.starting"]
    assert events.items[1].payload == {"attempt": 1, "fencing": 1}


async def test_claim_mints_run_credential_in_same_transaction_as_lease(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Both halves land together, or neither does (ruling R7). A12's property, in two directions.

    A **committed** claim has a lease *and* a credential whose subject is the run. A claim rolled
    back has neither -- which is the half that can tell one transaction from two: if the mint ran
    in a transaction of its own, the rollback would leave the credential behind with no lease to
    go with it, and a run that was never claimed would have a live credential.

    Both are asserted as the superuser, outside the claim, because the worker's own login holds no
    privilege on ``oaf.credentials`` -- which is itself the design: a worker reads a credential it
    was handed and never the table.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)

    committed = await queue(kit, caller, "k-committed")
    claim = await claim_run(worker_engine)
    assert claim is not None and claim.run_id == committed
    lease = su.execute(
        "SELECT status, fencing FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(committed),)
    ).fetchone()
    credentials = su.execute(
        "SELECT count(*) FROM oaf.credentials "
        " WHERE kind = 'run' AND subject_id = %s AND NOT revoked",
        (as_uuid(committed),),
    ).fetchone()
    assert lease == ("starting", 1)
    assert credentials is not None and credentials[0] == 1
    # The hash the claim answered with is the credential's: the worker can open a transaction as
    # the run, which is the whole purpose of minting it here.
    matching = su.execute(
        "SELECT count(*) FROM oaf.credentials WHERE hash = %s AND subject_id = %s",
        (claim.run_token_hash.get_secret_value(), as_uuid(committed)),
    ).fetchone()
    assert matching is not None and matching[0] == 1

    rolled_back = await queue(kit, caller, "k-rolled-back")
    with pytest.raises(_Rollback):
        async with no_tenant_transaction(worker_engine) as conn:
            taken = (await conn.execute(text("SELECT * FROM oaf.claim_run()"))).one()
            assert str(taken.run_id) == str(as_uuid(rolled_back))
            raise _Rollback
    assert su.execute(
        "SELECT status, fencing, lease_owner FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(rolled_back),),
    ).fetchone() == ("queued", 0, None)
    left = su.execute(
        "SELECT count(*) FROM oaf.credentials WHERE kind = 'run' AND subject_id = %s",
        (as_uuid(rolled_back),),
    ).fetchone()
    assert left is not None and left[0] == 0, "a credential outlived the transaction that made it"
    events = su.execute(
        "SELECT count(*) FROM m09_orchestrator.run_events WHERE run_id = %s",
        (as_uuid(rolled_back),),
    ).fetchone()
    assert events is not None and events[0] == 1, "only run.run.queued survived"


class _Rollback(Exception):
    """Raised to end a claim's transaction without committing it."""


async def test_two_claims_never_take_the_same_run(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """``FOR UPDATE SKIP LOCKED``: the second worker skips what the first is taking.

    Driven by holding the first claim's transaction open while the second asks, because that is
    the only moment the two can collide.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    only_run = await queue(kit, caller)

    async with no_tenant_transaction(worker_engine) as held:
        mine = (await held.execute(text("SELECT * FROM oaf.claim_run()"))).one()
        assert str(mine.run_id) == str(as_uuid(only_run))
        # A second worker, while the first holds the row: it must see nothing rather than wait.
        async with no_tenant_transaction(worker_engine) as other:
            theirs = (await other.execute(text("SELECT * FROM oaf.claim_run()"))).all()
        assert theirs == []


async def test_renew_extends_the_lease_and_refuses_a_stale_generation(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """``None`` is the answer a superseded worker needs: not an error, a plain "not yours"."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller)
    claim = await claim_run(worker_engine)
    assert claim is not None

    renewed = await renew_run_lease(worker_engine, run_id, claim.fencing)
    assert renewed is not None and renewed >= claim.lease_expires_at
    for stale in (claim.fencing - 1, claim.fencing + 1):
        assert await renew_run_lease(worker_engine, run_id, stale) is None


async def test_claim_is_current_answers_for_the_live_generation_only(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """M10's box sweeper asks this; a ``False`` is what destroys a superseded box."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller)
    claim = await claim_run(worker_engine)
    assert claim is not None

    assert await kit.service.claim_is_current(run_id, claim.fencing) is True
    assert await kit.service.claim_is_current(run_id, claim.fencing + 1) is False
    assert await kit.service.claim_is_current(run_id, 0) is False

    # An expired lease is not a current claim, even at the right generation: a box whose worker
    # has gone away must be swept, and the generation alone cannot say that.
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (as_uuid(run_id),),
    )
    assert await kit.service.claim_is_current(run_id, claim.fencing) is False


async def test_claim_is_current_answers_a_tenant_about_its_own_runs_only(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """Asked with a tenant credential in scope, another tenant's live claim is not current (0004i,
    oaf-orchestrator#30). Asked with none, as the listener asks for the box sweeper, it is."""
    owner, stranger = rows.credential("session"), rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, owner)
    claim = await claim_run(worker_engine)
    assert claim is not None

    asked = text("SELECT oaf.claim_is_current(CAST(:run AS uuid), :fencing)")
    named = {"run": str(as_uuid(run_id)), "fencing": claim.fencing}
    for login in (app_engine, worker_engine):
        async with scoped_transaction(login, owner.context()) as conn:
            assert (await conn.execute(asked, named)).scalar_one() is True
            stale = {**named, "fencing": claim.fencing + 1}
            assert (await conn.execute(asked, stale)).scalar_one() is False
        async with scoped_transaction(login, stranger.context()) as conn:
            assert (await conn.execute(asked, named)).scalar_one() is False
        async with no_tenant_transaction(login) as conn:
            assert (await conn.execute(asked, named)).scalar_one() is True


async def test_box_lost_fails_run_with_box_lost(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A lease that runs out with no attempt left fails the run with ``box_lost``.

    ``max_attempts`` is 1 in the slice, so this is every lost box. The reaper writes the box event
    and the run's terminal event in the transaction that moved the row, and hands back what the
    caller needs to finish the run-end order outside the database.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller)
    claim = await claim_run(worker_engine)
    assert claim is not None
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'running', box_id = 'box_planted', "
        "lease_expires_at = now() - interval '1 second' WHERE id = %s",
        (as_uuid(run_id),),
    )

    reaped = await claim_expired_runs(worker_engine)
    assert [(r.run_id, r.outcome, r.box_id) for r in reaped] == [(run_id, "failed", "box_planted")]

    row = su.execute(
        "SELECT status, status_reason, box_id, lease_owner, ended_at IS NOT NULL "
        "  FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert row == ("failed", "box_lost", None, None, True)
    events = await kit.service.read_events(caller.context(), run_id, None, 50)
    assert [event.type for event in events.items] == [
        "run.run.queued",
        "run.run.starting",
        "run.box.lost",
        "run.run.failed",
    ]
    assert events.items[-1].payload["reason"] == "box_lost"


async def test_a_run_with_an_attempt_left_goes_back_in_the_queue(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The other branch of the reaper, which the slice's ``max_attempts`` of 1 never reaches.

    Written because the branch exists: untested, it would be the code that runs the first time
    somebody raises ``max_attempts`` and nobody would know whether it worked.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller)
    su.execute(
        "UPDATE m09_orchestrator.runs SET max_attempts = 3 WHERE id = %s", (as_uuid(run_id),)
    )
    claim = await claim_run(worker_engine)
    assert claim is not None
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (as_uuid(run_id),),
    )

    reaped = await claim_expired_runs(worker_engine)
    assert [(r.run_id, r.outcome) for r in reaped] == [(run_id, "requeued")]
    row = su.execute(
        "SELECT status, lease_owner, box_id FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run_id),),
    ).fetchone()
    assert row == ("queued", None, None)
    events = await kit.service.read_events(caller.context(), run_id, None, 50)
    assert [event.type for event in events.items][-1] == "run.box.lost"
    assert "run.run.failed" not in [event.type for event in events.items]


async def test_a_live_lease_is_not_reaped(app_engine, worker_engine, rows: Rows, mint: str) -> None:
    """The negative control: a reaper that took every leased run would pass the tests above."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    await queue(kit, caller)
    assert await claim_run(worker_engine) is not None
    assert await claim_expired_runs(worker_engine) == []


async def test_the_lease_owner_is_the_workers_own_name(
    app_engine, rows: Rows, mint: str, su
) -> None:
    """A12 names the holder from ``application_name``, which the worker process sets.

    Without it the lease is owned by ``pid:<n>``, which says nothing once the process is gone --
    and an operator looking at a stuck run wants to know **which** worker is holding it.
    """
    from oaf_kernel.db import create_engine
    from sqlalchemy.engine import make_url

    from tests.dbfixtures import DATABASE_URL, SECRETS_DIR

    assert DATABASE_URL and SECRETS_DIR
    password = (Path(SECRETS_DIR) / "oaf_worker.password").read_text().strip()
    url = make_url(DATABASE_URL).set(
        drivername="postgresql+psycopg", username="oaf_worker", password=password
    )
    named = create_engine(
        url.render_as_string(hide_password=False),
        connect_args={"application_name": "oaf-orchestrator-worker-7"},
    )
    try:
        caller = rows.credential("session")
        kit = wiring(app_engine, named)
        run_id = await queue(kit, caller)
        assert await claim_run(named) is not None
        owner = su.execute(
            "SELECT lease_owner FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(run_id),)
        ).fetchone()
        assert owner is not None and owner[0] == "oaf-orchestrator-worker-7"
    finally:
        await named.dispose()


async def test_an_unnamed_worker_still_leaves_a_traceable_owner(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The fallback: a lease nobody owns cannot be chased, so there is always a name."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller)
    assert await claim_run(worker_engine) is not None
    owner = su.execute(
        "SELECT lease_owner FROM m09_orchestrator.runs WHERE id = %s", (as_uuid(run_id),)
    ).fetchone()
    assert owner is not None
    # Measured: an engine built with no ``application_name`` reports it as the empty string, which
    # is why A12's fallback is ``NULLIF(..., '')`` and not ``COALESCE`` alone -- the latter would
    # record an empty owner, which looks like a lease with no holder.
    assert owner[0].startswith("pid:"), owner[0]
    assert owner[0].removeprefix("pid:").isdigit()


def credential_and_lease(su, claim) -> tuple[object, bool, object]:
    """The claim's credential (expiry, revoked) and the run's lease, read as the superuser."""
    row = su.execute(
        "SELECT c.expires_at, c.revoked, r.lease_expires_at "
        "  FROM oaf.credentials AS c, m09_orchestrator.runs AS r "
        " WHERE c.hash = %s AND r.id = %s",
        (claim.run_token_hash.get_secret_value(), as_uuid(claim.run_id)),
    ).fetchone()
    assert row is not None, "the claim's credential is not in oaf.credentials"
    return row[0], row[1], row[2]


async def test_the_claims_credential_expires_with_its_lease(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A12 mints the run credential to the lease's expiry, not to the run's deadline.

    Contract M9 *Run credentials*: the credential lives exactly as long as the claim is held, and
    A74 carries it forward. A run with an hour to its deadline gets a 30-second credential.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, max_run_time_s=3600)
    run_id = await queue(kit, caller)
    claim = await claim_run(worker_engine)
    assert claim is not None and claim.run_id == run_id
    expires, revoked, lease = credential_and_lease(su, claim)
    assert not revoked
    assert expires == lease == claim.lease_expires_at


async def test_renewal_moves_the_credential_to_exactly_the_new_lease(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A74 extends the credential in the lease's transaction, to the lease's expiry and no further.

    M01's renewal cannot see the lease (it only refuses the past and more than 24 hours), so the
    bound is A74's: equality, read back from both rows after the renewal.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller)
    claim = await claim_run(worker_engine)
    assert claim is not None
    await asyncio.sleep(0.05)

    renewed = await renew_run_lease(worker_engine, run_id, claim.fencing)
    assert renewed is not None and renewed > claim.lease_expires_at
    expires, revoked, lease = credential_and_lease(su, claim)
    assert not revoked
    assert expires == lease == renewed
    assert renewed - claim.lease_expires_at < timedelta(seconds=LEASE_SECONDS)


async def test_a_stale_generation_extends_neither_lease_nor_credential(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A superseded worker's heartbeat moves nothing: not the lease, and not the credential."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller)
    claim = await claim_run(worker_engine)
    assert claim is not None
    before = credential_and_lease(su, claim)
    await asyncio.sleep(0.05)

    for stale in (claim.fencing - 1, claim.fencing + 1):
        assert await renew_run_lease(worker_engine, run_id, stale) is None
    assert credential_and_lease(su, claim) == before


async def test_a_lapsed_lease_is_not_revived_and_its_credential_not_extended(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A late heartbeat at the right generation, after the lease ran out, holds nothing.

    The credential is left live here (only the lease is moved into the past), so a renewal that
    skipped the lease check would succeed: M01 would extend the credential and the lease would be
    written again. Both must stay as they were.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller)
    claim = await claim_run(worker_engine)
    assert claim is not None
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (as_uuid(run_id),),
    )
    before = credential_and_lease(su, claim)
    assert before[0] > datetime.now(UTC), "the credential must still be live for this to test"

    assert await renew_run_lease(worker_engine, run_id, claim.fencing) is None
    assert credential_and_lease(su, claim) == before


async def test_a_claim_whose_credential_is_revoked_loses_its_lease(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """No live credential, no lease: the renewal answers ``None`` and leaves the lease alone.

    A claim with a dead credential can do nothing the run needs; extending its lease would only
    keep the reaper away from a run nobody can drive.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller)
    claim = await claim_run(worker_engine)
    assert claim is not None
    su.execute(
        "UPDATE oaf.credentials SET revoked = true WHERE hash = %s",
        (claim.run_token_hash.get_secret_value(),),
    )
    before = credential_and_lease(su, claim)

    assert await renew_run_lease(worker_engine, run_id, claim.fencing) is None
    assert credential_and_lease(su, claim) == before


async def test_a_reclaim_revokes_the_earlier_claims_credential(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A lost lease, reaped and claimed again: the first claim's credential is revoked for good.

    The revocation is A13's, made inside A12's transaction; what this asserts is that the claim
    goes through it, so a zombie box of the first claim is refused whatever the clock says, and
    that the first worker's heartbeat holds nothing afterwards.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller)
    su.execute(
        "UPDATE m09_orchestrator.runs SET max_attempts = 2 WHERE id = %s", (as_uuid(run_id),)
    )
    first = await claim_run(worker_engine)
    assert first is not None
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (as_uuid(run_id),),
    )
    # The first credential is pushed into the future, so only a revocation can end it.
    su.execute(
        "UPDATE oaf.credentials SET expires_at = now() + interval '1 hour' WHERE hash = %s",
        (first.run_token_hash.get_secret_value(),),
    )
    assert [r.outcome for r in await claim_expired_runs(worker_engine)] == ["requeued"]

    second = await claim_run(worker_engine)
    assert second is not None and second.run_id == run_id
    assert second.fencing > first.fencing
    assert credential_and_lease(su, first)[1] is True, "the first claim's credential is live"
    expires, revoked, lease = credential_and_lease(su, second)
    assert not revoked and expires == lease
    assert await renew_run_lease(worker_engine, run_id, first.fencing) is None
    assert await renew_run_lease(worker_engine, run_id, second.fencing) is not None


async def test_a_lease_that_runs_out_while_the_renewal_waits_for_the_lock_is_not_renewed(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """A74 checks the lease again once it holds the row lock, on the wall clock.

    Another session locks the run row ``FOR UPDATE`` and changes nothing, past the lease's end.
    Postgres re-evaluates a locking read's WHERE after the wait only when the row was updated, so
    without the re-check the renewal would go through on a lease that ran out while it waited. The
    credential is pushed an hour out first (a claim from before 0003b has one like it), so M01's
    renewal would succeed too and only A74's own check can refuse.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run_id = await queue(kit, caller)
    claim = await claim_run(worker_engine)
    assert claim is not None
    su.execute(
        "UPDATE oaf.credentials SET expires_at = now() + interval '1 hour' WHERE hash = %s",
        (claim.run_token_hash.get_secret_value(),),
    )
    su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = clock_timestamp() "
        "+ interval '1500 milliseconds' WHERE id = %s",
        (as_uuid(run_id),),
    )
    before = credential_and_lease(su, claim)
    url, _ = _require_database()
    holder = psycopg.connect(url)
    try:
        holder.execute(
            "SELECT 1 FROM m09_orchestrator.runs WHERE id = %s FOR UPDATE", (as_uuid(run_id),)
        )
        renewal = asyncio.create_task(renew_run_lease(worker_engine, run_id, claim.fencing))
        await asyncio.sleep(0.5)
        assert not renewal.done(), "the renewal did not wait for the lock"
        await asyncio.sleep(2.5)  # past the lease's end, still holding the lock
        holder.commit()
    finally:
        holder.close()
    assert await renewal is None
    assert credential_and_lease(su, claim) == before


async def test_a_claim_late_in_a_long_transaction_gets_a_full_lease(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """A12 counts the lease from the wall clock, not from the transaction's start.

    The claim is made three seconds into its transaction; a lease counted from ``now()`` would have
    about 27 seconds left when the claim returns.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    await queue(kit, caller)
    async with no_tenant_transaction(worker_engine) as conn:
        await conn.execute(text("SELECT pg_sleep(3)"))
        taken = (await conn.execute(text("SELECT * FROM oaf.claim_run()"))).one()
        wall = (await conn.execute(text("SELECT clock_timestamp()"))).scalar_one()
    assert taken.lease_expires_at - wall > timedelta(seconds=LEASE_SECONDS - 1)
