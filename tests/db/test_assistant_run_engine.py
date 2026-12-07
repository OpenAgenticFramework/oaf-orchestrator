# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""An assistant run records the engine its box launched with, so a wait is possible at all.

oaf-orchestrator#127, second half. The gate fix let an assistant run use its own pinned tools, and
the next live run then failed differently: `403 auth.forbidden` with `{"reason":
"engine_cannot_resume"}` on every write/act call.

The cause is on the run row. An assistant run is queued with **no engine pin** — M15's definition
names none, so its box takes the installation's current minimal engine at launch — and nothing wrote
that choice back. So `engine_id` stayed `NULL`, `_require_resumable` could not find an engine, and a
wait was refused. **A write/act call needs a wait to take a human approval, so an assistant run
could
not take one at all.**

Measured before the fix, on three live assistant builds: `engine_id` and `engine_version` both NULL
on every assistant run row, while `run.engine.started` in the same run's events named
`minimal 0.4.0`.

The tempting shortcut was to set `approval_off=True` on the assistant's pins, which is how
`engine/boxspec.assistant_frozen` builds the box's own spec. That turns off human approval to get
past a bug and was ruled out.
"""

from __future__ import annotations

import psycopg

from tests.db.support import assistant_start_request, start_request, wiring
from tests.db.test_pending import form, pending_service
from tests.dbfixtures import Rows
from tests.fakes import descriptor


def engine_of(su: psycopg.Connection, run_id: str) -> tuple[str | None, str | None]:
    row = su.execute(
        "SELECT engine_id, engine_version FROM m09_orchestrator.runs WHERE id = %s::uuid",
        (run_id.partition("_")[2],),
    ).fetchone()
    assert row is not None, f"no run row for {run_id}"
    return (row[0], row[1])


async def test_an_assistant_run_records_the_engine_its_box_launched_with(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """Queued with no pin, running with the engine the box actually took."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, engines=(descriptor(can_resume=True),))
    run = await kit.service.start_run(caller.context(), assistant_start_request())

    # The state the defect left behind, and the reason the row is the right place to fix it.
    assert engine_of(su, run.id) == (None, None), "an assistant run is queued with no engine pin"

    active = await kit.worker.claim_and_start()
    assert active is not None
    try:
        assert active.launched_engine == ("minimal", "1"), active.launched_engine
        assert engine_of(su, active.run_id) == ("minimal", "1"), engine_of(su, active.run_id)
        # The whole point: everything that asks "can this run's engine resume?" now has an answer.
        assert active.can_resume is True
    finally:
        await kit.worker._stop_heartbeat(active)


async def test_an_assistant_run_can_now_be_put_waiting_for_a_person(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The behaviour the recorded engine buys: a wait, which is how an approval is taken.

    Before this, `_require_resumable` refused with `auth.forbidden`
    `{"reason": "engine_cannot_resume"}` because the row named no engine -- so a human approval was
    impossible for an assistant run, not merely slow.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, engines=(descriptor(can_resume=True),))
    pending = pending_service(app_engine, kit)
    await kit.service.start_run(caller.context(), assistant_start_request())
    active = await kit.worker.claim_and_start()
    assert active is not None
    try:
        made = await pending.create_pending_action(active.ctx, form(active.run_id))
        assert made.id, "no pending action was created"
        # The name says "put waiting", so assert the run actually is: the earlier version checked
        # only that an id came back, which a refusal-free create would give either way.
        row = su.execute(
            "SELECT status FROM m09_orchestrator.runs WHERE id = %s::uuid",
            (active.run_id.partition("_")[2],),
        ).fetchone()
        assert row is not None and row[0] == "waiting", row
    finally:
        await kit.worker._stop_heartbeat(active)


async def test_an_engine_pin_the_row_already_has_is_not_overwritten(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """An agent run is queued WITH a pin and keeps it, and records nothing new.

    This is the weak half, and the round said so: with no engine update at all the comparison
    still holds, because an agent run never supplies a ``launched_engine``. What it does establish
    is that the new statement does not touch a run of another kind. The conflicting case -- a row
    that already has a pin while a claim has chosen another engine -- is the test below.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, engines=(descriptor(can_resume=True),))
    run = await kit.service.start_run(caller.context(), start_request())
    queued = engine_of(su, run.id)
    assert queued != (None, None), "an agent run is queued with a pin; this asserts nothing without"
    active = await kit.worker.claim_and_start()
    assert active is not None
    try:
        assert engine_of(su, active.run_id) == queued, "an agent run's own pin was replaced"
        assert active.launched_engine is None, "an agent run recorded a launch engine"
    finally:
        await kit.worker._stop_heartbeat(active)


async def test_a_later_claim_reuses_the_rows_pin_rather_than_the_current_engine(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """The divergence a review round found, and the reason the row wins once it has a pin.

    Choosing the installation's current engine on every claim, while ``COALESCE`` kept the row's
    original, let ``active.can_resume`` describe one version while ``_require_resumable`` read
    another off the row -- and the row is what the ledger trusts to decide whether a wait may stop
    the box. Here the row is planted with an engine the installation no longer offers: a later
    claim must reuse it and record nothing, not silently adopt the current one.
    """
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine, engines=(descriptor(can_resume=True),))
    await kit.service.start_run(caller.context(), assistant_start_request())
    first = await kit.worker.claim_and_start()
    assert first is not None
    await kit.worker._stop_heartbeat(first)
    recorded = engine_of(su, first.run_id)
    assert recorded == ("minimal", "1"), recorded

    # The row now has a pin. Plant a different version on it and claim again: the claim must take
    # the row's, and must not overwrite it with the current descriptor.
    su.execute(
        "UPDATE m09_orchestrator.runs SET engine_version = '0', status = 'queued', "
        "lease_owner = NULL, lease_expires_at = NULL, box_id = NULL WHERE id = %s::uuid",
        (first.run_id.partition("_")[2],),
    )
    su.commit()
    again = await kit.worker.claim_and_start()
    assert again is not None
    try:
        assert engine_of(su, again.run_id) == ("minimal", "0"), engine_of(su, again.run_id)
        assert again.launched_engine is None, "a later claim recorded a new engine"
    finally:
        await kit.worker._stop_heartbeat(again)
