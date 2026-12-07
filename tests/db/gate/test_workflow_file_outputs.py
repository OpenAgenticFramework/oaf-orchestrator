# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A workflow run's file output nodes write through the ledger (OpenAgenticFramework#635).

``output.write_file`` and ``output.artifact`` are ledgered by the workflow box under the node kind's
own built-in pin (oaf-box ``executor/outputs.file_pin``). The gate had no pin set for a workflow
run and refused every such call ``platform.unavailable`` (503), so the box exited 70 at the first
file output of every workflow, on the beta tester's install among others.
"""

from typing import Any

import pytest
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, StartRunRequest, ToolPin
from oaf_kernel.errors import ApiError
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.diagnostic.tools import PSEUDO_TOOLS, pin_of
from oaf_orchestrator.engine.claim import claim_expired_runs
from oaf_orchestrator.engine.worker import ActiveRun
from oaf_orchestrator.ledger.gate import (
    WORKFLOW_FILE_OUTPUT_KINDS,
    WORKFLOW_FILE_OUTPUTS,
    from_pseudo,
    workflow_file_pin,
)
from tests.db.gate.conftest import Gate, as_uuid
from tests.fakes import WORKFLOW_ID, frozen_workflow
from tests.interpreter.support import edge, node

ARTIFACT = {"name": "digest.json", "content": "{{item.json}}", "content_type": "application/json"}


async def start_workflow(gate: Gate, key: str, *, untrusted: bool) -> tuple[str, ActiveRun]:
    """The tester's shape, cut to what the ledger reads: a code step feeding an artifact."""
    gate.kit.workflows.publish(
        frozen_workflow(
            [
                node("manual", "trigger.manual"),
                node("build", "data.code", source="def run(items): ...", mode="all_items"),
                node("write_json", "output.artifact", **ARTIFACT),
            ],
            [edge("manual", "build"), edge("build", "write_json")],
        )
    )
    run = await gate.kit.service.start_run(
        gate.caller.context(),
        StartRunRequest(
            definition=DefinitionRef(kind="workflow", id=WORKFLOW_ID, version=1),
            input={"items": [{"n": 1}]},
            idempotency_key=key,
        ),
    )
    active = await gate.kit.worker.claim_and_start()
    assert active is not None and active.run_id == run.id
    if untrusted:
        # A triggered start (the tester's RSS feed) marks the run; the flag is M9's own column.
        gate.su.execute(
            "UPDATE m09_orchestrator.runs SET untrusted_input_seen = true WHERE id = %s",
            (as_uuid(run.id),),
        )
    return run.id, active


@pytest.mark.parametrize("kind", WORKFLOW_FILE_OUTPUT_KINDS)
async def test_workflow_file_output_proceeds_once_without_approval(gate: Gate, kind: str) -> None:
    """After outside text, as on a triggered run: ``proceed`` (no ``await_approval``, no 503), and
    the replay after a lost box answers the stored file instead of a second write."""
    run_id, active = await start_workflow(gate, f"wf-file-{kind}", untrusted=True)
    assert gate.untrusted(run_id)
    pin = workflow_file_pin(kind)
    first = await gate.begin(active, pin, step="stp_write", args="d1")
    assert first.action == "proceed", first
    stored: dict[str, Any] = {"file_id": "fil_" + "a" * 32, "name": "digest.json"}
    await gate.complete(active, first.key, result=stored)
    again = await gate.begin(active, pin, step="stp_write", args="d1")
    assert again.action == "return_result" and again.entry is not None
    assert again.entry.result == stored
    assert gate.ledger_rows(run_id) == 1
    assert not [t for t, _ in gate.events(run_id) if t.startswith("run.pending_action")]
    await gate.settle(active)


async def lose_box(gate: Gate, worker_engine: AsyncEngine, active: ActiveRun) -> ActiveRun:
    """The claim's box is lost: its lease runs out and a fresh claim takes the run."""
    await gate.settle(active)
    gate.su.execute(
        "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
        "WHERE id = %s",
        (as_uuid(active.run_id),),
    )
    assert [r.outcome for r in await claim_expired_runs(worker_engine)] == ["requeued"]
    claimed = await gate.kit.worker.claim_and_start()
    assert claimed is not None and claimed.run_id == active.run_id
    assert claimed.claim.fencing > active.claim.fencing
    return claimed


@pytest.mark.parametrize("kind", WORKFLOW_FILE_OUTPUT_KINDS)
async def test_an_unknown_file_output_proceeds_and_asks_nobody(
    gate: Gate, worker_engine: AsyncEngine, kind: str
) -> None:
    """OpenAgenticFramework#655: the box exits during the upload, and the next claim's attempt is
    told to make the write again. So is one this claim's own box completed unknown, and a repeated
    ``begin`` whose first answer was lost: M18 stores one file per ledger key."""
    run_id, first = await start_workflow(gate, f"wf-655-{kind}", untrusted=True)
    pin = workflow_file_pin(kind)
    begun = await gate.begin(first, pin, step="stp_write", args="d1")
    assert begun.action == "proceed"

    second = await lose_box(gate, worker_engine, first)
    again = await gate.begin(second, pin, step="stp_write", args="d1")
    assert (again.action, again.key, again.pending_action_id) == ("proceed", begun.key, None)
    assert again.entry is not None
    assert (again.entry.state, again.entry.fencing) == ("intended", second.claim.fencing)

    repeated = await gate.begin(second, pin, step="stp_write", args="d1")
    assert (repeated.action, repeated.pending_action_id) == ("proceed", None)
    await gate.complete(second, begun.key, state="outcome_unknown")
    third = await gate.begin(second, pin, step="stp_write", args="d1")
    assert (third.action, third.pending_action_id) == ("proceed", None)

    # Another file under the same key is still refused, so every attempt writes the same bytes.
    with pytest.raises(ApiError) as other:
        await gate.begin(second, pin, step="stp_write", args="d2")
    assert other.value.code == "run_operation.intent_mismatch"
    # The superseded claim is told nothing.
    with pytest.raises(ApiError):
        await gate.begin(first, pin, step="stp_write", args="d1")

    stored: dict[str, Any] = {"$file": "fil_" + "a" * 32, "name": "digest.json"}
    await gate.complete(second, begun.key, result=stored)
    replay = await gate.begin(second, pin, step="stp_write", args="d1")
    assert replay.action == "return_result" and replay.entry is not None
    assert replay.entry.result == stored
    assert gate.ledger_rows(run_id) == 1
    assert not [t for t, _ in gate.events(run_id) if t.startswith("run.pending_action")]
    await gate.settle(second)


def test_only_the_two_file_outputs_are_made_again() -> None:
    """The control: no pseudo-tool is, so a plain tool's unknown outcome still asks a person
    (``tests/db/test_ledger.py``)."""
    assert all(one.repeat_is_safe for one in WORKFLOW_FILE_OUTPUTS.values())
    assert len(WORKFLOW_FILE_OUTPUTS) == 2
    assert not any(from_pseudo(one).repeat_is_safe for one in PSEUDO_TOOLS.values())


async def test_workflow_run_refuses_a_pin_it_does_not_name(gate: Gate) -> None:
    """Only the two file output pins, exactly: another node kind, the same kind under a package
    or at another schema version, and the diagnostic pseudo-tools stay refused before any row."""
    run_id, active = await start_workflow(gate, "wf-file-refused", untrusted=False)
    artifact = workflow_file_pin("output.artifact")
    others: list[ToolPin] = [
        workflow_file_pin("output.webhook"),
        artifact.model_copy(update={"package": "acme", "package_version": "1.0.0"}),
        artifact.model_copy(update={"schema_version": 2}),
        pin_of("diag.effect.plain"),
    ]
    for index, other in enumerate(others):
        with pytest.raises(ApiError) as refused:
            await gate.begin(active, other, step=f"stp_{index}")
        assert (refused.value.code, refused.value.details) == (
            "request.validation",
            {"field": "tool"},
        ), other
    assert gate.ledger_rows(run_id) == 0
    # The control: the artifact's own pin on the same run is admitted.
    assert (await gate.begin(active, artifact, step="stp_ok")).action == "proceed"
    await gate.settle(active)
