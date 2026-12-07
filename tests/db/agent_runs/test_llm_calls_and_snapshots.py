# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""oaf-kernel#178 and oaf-kernel#179 against a real database: what an agent run's box may say about
its model calls, how many it has made, and the long-lived marker and snapshot from M06 and M10.

Three of the names are the kernel's M09 names (``tests/contract/test_m09_phase3.py`` maps them
here), with the kernel's assertions in this repository's terms:

* ``test_summary_only_run_keeps_step_and_write_record_across_a_new_box`` -- the kernel drives a
  diagnostic run and kills its box; here an agent run gets its new boxes from the one approval
  gate's park and resume, each a new claim. Agent runs have no summary-only start of their own (a
  child inherits the flag), so the flag is set on the row as the superuser, as
  ``tests/db/test_ledger.py`` does.
* ``test_llm_call_started_refuses_any_field_outside_its_schema`` -- the kernel pins models on a
  diagnostic run through its harness; here they are the agent version's own model and fallback.
* ``test_llm_call_started_refused_for_a_run_that_pins_no_model`` -- a diagnostic run, which pins
  none.

The box is played by the test with the claim's own run credential.
"""

import asyncio
import uuid
from typing import Any

import pytest
from oaf_kernel.contracts.m06_agents import ModelChoice, ModelSettings
from oaf_kernel.contracts.m09_orchestrator import RunEventIn, StartRunRequest
from oaf_kernel.errors import ApiError
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.diagnostic.definition import DIAGNOSTIC_DEFINITION
from oaf_orchestrator.diagnostic.tools import pin_of
from oaf_orchestrator.engine.worker import ActiveRun
from tests.db.support import AGENT_ID, Wiring, start_request, wiring
from tests.db.test_ledger import APPROVE, KEYED, RECONCILE, World
from tests.dbfixtures import Rows
from tests.fakes import PROVIDER_ID, frozen_agent

BACKUP_ID = "prv_00000000000000000000000000000002"
STARTED = "run.llm_call.started"


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


def stored(su, run_id: str, event_type: str) -> list[dict[str, Any]]:
    found = su.execute(
        "SELECT payload FROM m09_orchestrator.run_events WHERE run_id = %s AND type = %s "
        "ORDER BY seq",
        (as_uuid(run_id), event_type),
    ).fetchall()
    return [r[0] for r in found]


async def says(kit: Wiring, active: ActiveRun, *said: tuple[str, dict[str, Any]]) -> None:
    await kit.service.append_events(
        active.ctx,
        active.run_id,
        active.claim.fencing,
        [RunEventIn(type=t, payload=p) for t, p in said],
    )


def with_fallback() -> Any:
    """Version 1 pinning ``a-model`` on the default provider and ``a-fallback`` on a second one."""
    return frozen_agent().model_copy(
        update={
            "model": ModelSettings(
                model=ModelChoice(provider_id=PROVIDER_ID, model_name="a-model"),
                fallback=(ModelChoice(provider_id=BACKUP_ID, model_name="a-fallback"),),
                provider_ids=frozenset({PROVIDER_ID, BACKUP_ID}),
            )
        }
    )


async def claimed(kit: Wiring, run_id: str) -> ActiveRun:
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run_id and active.verdict is None
    return active


# --- the kernel's three names --------------------------------------------------------------------


async def test_summary_only_run_keeps_step_and_write_record_across_a_new_box(world: World) -> None:
    """A summary-only run keeps no log line, so a box that resumes it counts its spent steps from
    ``run.llm_call.started`` (kept whole) and tells which call an unsettled write was from by the
    ledger entry's tool pin and ``args_digest``. Both are readable under a later claim's own
    credential, and that claim's box is started with the count (oaf-kernel#179)."""
    kit, su = world.kit, world.su
    run_id, first = await world.start()
    su.execute(
        "UPDATE m09_orchestrator.runs SET summary_only = true WHERE id = %s", (as_uuid(run_id),)
    )
    assert kit.runner.specs[-1].model_calls_used == 0  # a first box
    started = {"provider": PROVIDER_ID, "requested_model": "a-model"}
    await says(
        kit,
        first,
        (STARTED, started),
        ("run.log.appended", {"line": "do not keep me"}),
        (STARTED, started),
    )
    # A write through the one gate: approved, so the next claim's box proceeds with it ...
    resumed, key = await world.approved_call(first, KEYED)
    assert kit.runner.specs[-1].model_calls_used == 2
    entry = await world.ledger.get_operation(resumed.ctx, key)
    assert entry.args_digest == "a1"
    # ... and its outcome is never reported: another wait moves the run to a third box.
    gated = await world.begin(resumed, RECONCILE, step="s2")
    assert gated.action == "await_approval" and gated.pending_action_id is not None
    again = await world.answered(resumed, gated.pending_action_id, APPROVE)
    assert again.claim.fencing > resumed.claim.fencing
    assert kit.runner.specs[-1].model_calls_used == 2

    batch = await kit.service.read_events(again.ctx, run_id, None, 1000)
    steps = [e for e in batch.items if e.type == STARTED]
    assert len(steps) == 2
    assert all(e.payload == {"run_id": run_id, **started} for e in steps)
    logs = [e for e in batch.items if e.type == "run.log.appended"]
    assert len(logs) == 1 and "line" not in logs[0].payload  # data is still not kept
    intended = [e for e in batch.items if e.type == "run.operation.intended"]
    assert key in [e.payload["key"] for e in intended]
    entry = await world.ledger.get_operation(again.ctx, key)
    assert entry.state in ("intended", "outcome_unknown")  # unsettled
    assert (entry.item_index, entry.tool) == (0, pin_of(KEYED))
    assert entry.args_digest == "a1"
    decision = await world.begin(again, KEYED)
    assert decision.key == key
    assert decision.entry is None or decision.entry.args_digest == "a1"
    await kit.worker._stop_heartbeat(again)


async def test_llm_call_started_refuses_any_field_outside_its_schema(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, mint: str, su
) -> None:
    """A closed schema of identifiers, each pattern-bound, and only a model the version pins: an
    extra field, free text in an id, a secret shaped like a model id, or a pinned provider with
    another provider's model is refused before anything is stored, without echoing it."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.providers.known.add(BACKUP_ID)
    kit.agents.publish(AGENT_ID, 1, with_fallback())
    run = await kit.service.start_run(caller.context(), start_request())
    su.execute(
        "UPDATE m09_orchestrator.runs SET summary_only = true WHERE id = %s", (as_uuid(run.id),)
    )
    active = await claimed(kit, run.id)
    good = {"provider": PROVIDER_ID, "requested_model": "a-model", "step": 1}
    leak = "PLANTED-PROMPT-do-not-store"
    secret = "sk-proj-PLANTEDsecret0123456789"  # passes the model pattern; only the pins refuse it
    refused_payloads = [
        {**good, "prompt": leak},
        {**good, leak: "x"},  # the field's name is the leak
        {**good, "requested_model": f"planted model {leak}"},
        {**good, "step": "1"},
        {"requested_model": "a-model"},
        {**good, "requested_model": secret},
        {**good, "provider": BACKUP_ID},  # a pinned provider with the other's model
        {**good, "fallback_of": secret},
        {**good, "run_id": run.id},  # M9 adds the run id; a box cannot name one
    ]
    for payload in refused_payloads:
        with pytest.raises(ApiError) as refused:
            await says(kit, active, (STARTED, payload))
        assert (refused.value.code, refused.value.status) == ("request.validation", 400), payload
        said = str(refused.value) + repr(refused.value.details)
        assert leak not in said and secret not in said
    # A refused event in a batch refuses the batch: the good one beside it is not stored either.
    with pytest.raises(ApiError):
        await says(kit, active, (STARTED, good), (STARTED, {**good, "requested_model": secret}))
    assert stored(su, run.id, STARTED) == []

    # Control: the pinned model, and the pinned fallback of it, are kept whole.
    fallback = {"provider": BACKUP_ID, "requested_model": "a-fallback", "fallback_of": "a-model"}
    await says(kit, active, (STARTED, good), (STARTED, fallback))
    assert stored(su, run.id, STARTED) == [
        {"run_id": run.id, **good},
        {"run_id": run.id, **fallback},
    ]
    await kit.worker._stop_heartbeat(active)


async def test_llm_call_started_refused_for_a_run_that_pins_no_model(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, mint: str, su
) -> None:
    """A diagnostic run has no frozen definition and pins no model, so nothing it could name is
    platform-known and nothing is stored."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(
        caller.context(),
        StartRunRequest(
            definition=DIAGNOSTIC_DEFINITION,
            input={"actions": [{"kind": "sleep", "seconds": 1}]},
            idempotency_key="no-model",
        ),
    )
    active = await claimed(kit, run.id)
    assert kit.runner.specs[-1].model_calls_used is None  # no engine spec, no count
    with pytest.raises(ApiError) as refused:
        await says(kit, active, (STARTED, {"provider": PROVIDER_ID, "requested_model": "a-model"}))
    assert (refused.value.code, refused.value.status) == ("request.validation", 400)
    assert stored(su, run.id, STARTED) == []
    await kit.worker._stop_heartbeat(active)


# --- this repository's half of oaf-kernel#175 and oaf-kernel#179 ---------------------------------


async def test_a_definition_that_cannot_be_read_refuses_the_event(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, mint: str, su
) -> None:
    """The pins are M06's: when M06 does not answer, nothing is admitted on a guess."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), start_request())
    active = await claimed(kit, run.id)
    del kit.agents.versions[(AGENT_ID, 1)]
    with pytest.raises(ApiError):
        await says(kit, active, (STARTED, {"provider": PROVIDER_ID, "requested_model": "a-model"}))
    assert stored(su, run.id, STARTED) == []
    await kit.worker._stop_heartbeat(active)


async def test_a_long_lived_version_makes_a_long_lived_run_paused_on_its_own_pause(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, mint: str, su
) -> None:
    """``FrozenAgent.long_lived`` makes the run long-lived at its start, and the version's
    ``limits.idle_pause_s`` -- not the worker's setting -- goes on the box and decides the pause.
    A one-shot version's run is neither."""
    caller = rows.credential("session")
    # The worker's own setting is the contract default, far longer than this test waits.
    kit = wiring(app_engine, worker_engine, idle_pause_s=600.0)
    one_shot = await kit.service.start_run(caller.context(), start_request(key="one-shot"))
    assert one_shot.long_lived is False
    active = await claimed(kit, one_shot.id)
    assert (active.long_lived, kit.runner.specs[-1].idle_pause_s) == (False, None)
    await kit.worker._stop_heartbeat(active)

    kit.agents.publish(AGENT_ID, 2, frozen_agent(long_lived=True, idle_pause_s=1))
    run = await kit.service.start_run(caller.context(), start_request(key="long-lived", version=2))
    assert run.long_lived is True
    held = await claimed(kit, run.id)
    assert held.long_lived and held.idle_pause_s == 1
    assert kit.runner.specs[-1].idle_pause_s == 1
    await asyncio.sleep(1.3)
    await kit.worker.drive(held)
    assert held.paused
    [answer] = kit.runner.answers
    found = su.execute(
        "SELECT status, status_reason, workspace_snapshot_file_id, workspace_snapshot_digest "
        "FROM m09_orchestrator.runs WHERE id = %s",
        (as_uuid(run.id),),
    ).fetchone()
    assert tuple(found) == ("waiting", "paused", answer.file_id, answer.digest)
    # Input wakes it; the next claim's fresh agent box restores the recorded snapshot, which M10
    # (the kernel fake) reads back from M18 and checks against the digest.
    await kit.service.send_input(caller.context(), run.id, {"message": "again"})
    resumed = await claimed(kit, run.id)
    assert resumed.claim.fencing > held.claim.fencing
    assert kit.runner.specs[-1].workspace_snapshot == answer
    assert kit.runner.specs[-1].idle_pause_s == 1
    await kit.worker._stop_heartbeat(resumed)
