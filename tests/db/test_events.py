# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The event store: fencing, the cursor, and seq order being commit order.

The slice's ``test_append_events_refuses_stale_fencing`` and
``test_list_run_events_after_cursor_no_gap_no_duplicate`` live here, plus the property both rest
on: ``seq`` is handed out under a lock on the run's counter row, so two appends in flight commit
in one order and a reader paging by ``seq`` can be shown neither a gap nor a repeat.
"""

import asyncio

import pytest
from oaf_kernel.contracts.m09_orchestrator import RunEventIn
from oaf_kernel.errors import ApiError
from oaf_kernel.run_events import EventCursor

from tests.db.support import start_request, wiring
from tests.dbfixtures import Rows


async def queued_run(app_engine, worker_engine, rows: Rows):
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    box = rows.run_credential_for(run.id, caller.tenant_id)
    return kit, caller, run, box


async def claim_by_hand(su, run_id: str, fencing: int) -> None:
    """Put the run at a generation without going through A12, which mints a credential.

    These tests are about the fencing *check*, so they set the generation directly and plant the
    run credential themselves: a test that had to mint one would be testing M01's A13 as well,
    and would not run at all until it exists.
    """
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'running', fencing = %s, "
        "lease_expires_at = now() + interval '30 seconds' WHERE id = %s",
        (fencing, run_id.partition("_")[2]),
    )


async def test_append_events_refuses_stale_fencing(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """A box of a superseded claim cannot append to a run that has moved on.

    Both directions are asserted. The current generation is accepted, so the refusal is about the
    generation and not about appending being broken; a lower one and a higher one are both
    refused, because a box that invented a generation must not be believed either.
    """
    kit, caller, run, box = await queued_run(app_engine, worker_engine, rows)
    await claim_by_hand(su, run.id, 4)
    good = RunEventIn(type="run.engine.started", payload={})

    stored = await kit.service.append_events(box.context(), run.id, 4, [good])
    assert [event.seq for event in stored] == [2]  # after run.run.queued

    for stale in (1, 3, 5, 99):
        with pytest.raises(ApiError) as raised:
            await kit.service.append_events(box.context(), run.id, stale, [good])
        assert (raised.value.code, raised.value.status) == ("run_operation.stale_fencing", 409)
        # Stale, and nothing more: the box is not told which generation replaced it.
        assert "current" not in raised.value.details

    # And nothing was stored by the refused calls.
    events = await kit.service.read_events(caller.context(), run.id, None, 50)
    assert [event.type for event in events.items] == ["run.run.queued", "run.engine.started"]


async def test_append_refuses_an_ended_run(app_engine, worker_engine, rows: Rows, su) -> None:
    """``run.ended`` (409), and it is checked before the fencing.

    A box still appending to a finished run is a different fault from a box at the wrong
    generation, and telling them apart is what makes the first one findable.
    """
    kit, _caller, run, box = await queued_run(app_engine, worker_engine, rows)
    su.execute(
        "UPDATE m09_orchestrator.runs SET status = 'succeeded', fencing = 2, ended_at = now() "
        "WHERE id = %s",
        (run.id.partition("_")[2],),
    )
    with pytest.raises(ApiError) as raised:
        await kit.service.append_events(
            box.context(), run.id, 2, [RunEventIn(type="run.engine.started", payload={})]
        )
    assert (raised.value.code, raised.value.status) == ("run.ended", 409)


async def test_list_run_events_after_cursor_no_gap_no_duplicate(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """Page a run's whole stream three at a time and get every event exactly once, in order."""
    kit, caller, run, box = await queued_run(app_engine, worker_engine, rows)
    await claim_by_hand(su, run.id, 1)
    for index in range(11):
        await kit.service.append_events(
            box.context(),
            run.id,
            1,
            [RunEventIn(type="run.log.appended", payload={"line": index})],
        )

    seen = []
    position = None
    for _page in range(20):
        batch = await kit.service.read_events(caller.context(), run.id, position, 3)
        assert not batch.reset
        if not batch.items:
            break
        seen += batch.items
        position = EventCursor(batch.items[-1].epoch, batch.items[-1].seq)

    assert [event.seq for event in seen] == list(range(1, 13))
    assert len({event.id for event in seen}) == 12
    assert [event.payload.get("line") for event in seen[1:]] == list(range(11))


async def test_the_start_of_the_stream_and_a_position_at_its_end(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """``None`` is the beginning; the last position returns nothing and says nothing is wrong."""
    kit, caller, run, _box = await queued_run(app_engine, worker_engine, rows)
    await claim_by_hand(su, run.id, 1)
    first = await kit.service.read_events(caller.context(), run.id, None, 50)
    assert len(first.items) == 1
    empty = await kit.service.read_events(caller.context(), run.id, EventCursor(1, 1), 50)
    assert empty.items == [] and empty.reset is False


async def test_a_position_from_another_epoch_is_a_reset(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """A reader holding a position the store has moved past is sent the stream, not a page.

    Paging on from a stale epoch would silently skip whatever a rebuild changed, which is the one
    thing a run's history must not do (ADR 0015 rule 8).
    """
    kit, caller, run, _box = await queued_run(app_engine, worker_engine, rows)
    su.execute("UPDATE m09_orchestrator.event_epoch SET epoch = 2")
    try:
        batch = await kit.service.read_events(caller.context(), run.id, EventCursor(1, 1), 50)
        assert batch.reset is True
        # The run's one event was written in epoch 1, so epoch 2's stream is empty; the point is
        # that the reader is told to start again rather than handed an empty page as progress.
        assert batch.items == []
    finally:
        su.execute("UPDATE m09_orchestrator.event_epoch SET epoch = 1")


async def test_seq_is_handed_out_in_commit_order_under_concurrency(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """Two appends at once get consecutive numbers, and neither waits on nothing.

    This is the property the lock buys. Without it two transactions both read the same ``seq`` and
    either collide on the primary key or, with a sequence, commit out of order -- and a reader
    paging by ``seq`` is the thing that breaks.
    """
    kit, caller, run, box = await queued_run(app_engine, worker_engine, rows)
    await claim_by_hand(su, run.id, 1)

    async def append(line: int) -> None:
        await kit.service.append_events(
            box.context(), run.id, 1, [RunEventIn(type="run.log.appended", payload={"line": line})]
        )

    await asyncio.gather(*(append(line) for line in range(8)))
    batch = await kit.service.read_events(caller.context(), run.id, None, 50)
    assert [event.seq for event in batch.items] == list(range(1, 10))
    lines = sorted(event.payload["line"] for event in batch.items[1:])
    assert lines == list(range(8))
    counter = su.execute(
        "SELECT seq FROM m09_orchestrator.run_seq WHERE run_id = %s",
        (run.id.partition("_")[2],),
    ).fetchone()
    assert counter is not None and counter[0] == 9


async def test_an_event_of_another_run_is_unreachable_through_the_store(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """The store is keyed on ``(tenant, run, seq)``, so one run's reader cannot step into another.

    Asserted on the row count rather than on an error: a read that returned another run's events
    would look like a successful page, which is why the test counts what came back.
    """
    kit, caller, mine, box = await queued_run(app_engine, worker_engine, rows)
    yours = await kit.service.start_run(caller.context(), start_request(key="second"))
    await claim_by_hand(su, mine.id, 1)
    await kit.service.append_events(
        box.context(), mine.id, 1, [RunEventIn(type="run.log.appended", payload={"line": 1})]
    )
    theirs = await kit.service.read_events(caller.context(), yours.id, None, 50)
    assert [event.type for event in theirs.items] == ["run.run.queued"]


async def test_events_are_insert_only_for_the_application_logins(su) -> None:
    """An event is a record of what happened: nobody may edit or delete one.

    Read from the catalog rather than by attempting a statement, so the test says which privileges
    exist rather than that one attempt happened to fail.
    """
    granted = su.execute(
        "SELECT grantee, privilege_type FROM information_schema.role_table_grants "
        "WHERE table_schema = 'm09_orchestrator' AND table_name = 'run_events' "
        "AND grantee IN ('oaf_app', 'oaf_worker')"
    ).fetchall()
    held = {(row[0], row[1]) for row in granted}
    assert held == {
        ("oaf_app", "SELECT"),
        ("oaf_app", "INSERT"),
        ("oaf_worker", "SELECT"),
        ("oaf_worker", "INSERT"),
    }


async def test_a_session_cannot_append_to_a_live_run(
    app_engine, worker_engine, rows: Rows, su
) -> None:
    """A member of the tenant cannot write a run's outcome, even at the right generation.

    The run is live at generation 1 and the batch is entirely box-reportable, so the only thing
    wrong with the call is who made it; and nothing is stored.
    """
    kit, caller, run, _box = await queued_run(app_engine, worker_engine, rows)
    await claim_by_hand(su, run.id, 1)
    with pytest.raises(ApiError) as raised:
        await kit.service.append_events(
            caller.context(),
            run.id,
            1,
            [
                RunEventIn(type="run.output.produced", payload={"output": {"forged": True}}),
                RunEventIn(type="run.engine.finished", payload={}),
            ],
        )
    assert (raised.value.code, raised.value.status) == ("auth.credential_kind_not_accepted", 403)
    events = await kit.service.read_events(caller.context(), run.id, None, 50)
    assert [event.type for event in events.items] == ["run.run.queued"]
