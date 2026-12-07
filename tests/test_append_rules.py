# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""What ``appendRunEvents`` refuses before it touches the database.

Three of the slice's named tests live here, and they are deliberately **not** database tests. The
type check, the size check and "its own run only" are decided from the request and the caller's
credential alone, so running them with no database is not a convenience: it is what proves they
happen first. A box that sends a type M9 will never accept, or a payload over the cap, is told so
without a row being read -- and a stale claim's refusal can never be masked by a bad request,
because the bad request is refused earlier.

``RunService`` is built with an engine of ``None``: any statement would raise ``AttributeError``,
so a check that quietly moved below the first query would fail these tests instead of passing
them.
"""

import json
from types import SimpleNamespace
from typing import Any, cast

import pytest
from oaf_kernel.context import CredentialKind, TenantContext
from oaf_kernel.contracts.m09_orchestrator import (
    BOX_REPORTABLE_TYPES,
    MAX_EVENT_PAYLOAD_BYTES,
    STRICT_BOX_EVENT_PAYLOADS,
    RunEventIn,
    RunFilter,
)
from oaf_kernel.db import bind_credential
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id, to_uuid
from oaf_kernel.internal import current_connection
from oaf_kernel.pagination import PageParams
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.runs.service import RunService
from tests.fakes import RecordingIdentity, StubAgents
from tests.support import context, run_context_for


def service() -> RunService:
    return RunService(
        engine=cast(AsyncEngine, None), identity=RecordingIdentity(), agents=StubAgents()
    )


async def test_append_refuses_non_box_reportable_type() -> None:
    """A run may report what the box knows; M9 decides every transition itself.

    ``run.run.succeeded`` is the one that matters: if a box could append it, a box could end its
    own run, and every rule about the run-end order would be advisory.
    """
    run_id = new_id("run")
    with pytest.raises(ApiError) as raised:
        await service().append_events(
            run_context_for(run_id),
            run_id,
            1,
            [RunEventIn(type="run.run.succeeded", payload={})],
        )
    assert (raised.value.code, raised.value.status) == ("run.event_type_invalid", 400)


async def test_append_refuses_a_box_reportable_type_in_a_batch_of_good_ones() -> None:
    """The whole batch is refused, not the parts of it M9 happens to like.

    Appending is one transaction, so a batch that was partly stored would leave a run's history
    with a gap nobody asked for and a caller with no way to know which half landed.
    """
    run_id = new_id("run")
    with pytest.raises(ApiError) as raised:
        await service().append_events(
            run_context_for(run_id),
            run_id,
            1,
            [
                RunEventIn(type="run.engine.started", payload={}),
                RunEventIn(type="run.box.lost", payload={}),  # M9's own, not the box's
            ],
        )
    assert raised.value.code == "run.event_type_invalid"
    assert raised.value.details["type"] == "run.box.lost"


@pytest.mark.parametrize("event_type", sorted(BOX_REPORTABLE_TYPES))
async def test_every_box_reportable_type_passes_the_type_check(event_type: str) -> None:
    """Read from the contract's own set, so a type added there is covered without an edit here.

    The check passes and the next step -- the database -- is what fails, which is how this test
    tells "the type was accepted" from "the type was refused" without a database to accept it.
    """
    run_id = new_id("run")
    # A type with a closed schema (oaf-kernel#178) gets the smallest payload that schema admits.
    payload = _SMALLEST_PAYLOAD.get(event_type, {})
    with pytest.raises(Exception) as raised:
        await service().append_events(
            run_context_for(run_id), run_id, 1, [RunEventIn(type=event_type, payload=payload)]
        )
    assert not isinstance(raised.value, ApiError), f"{event_type} was refused by the type check"


_SMALLEST_PAYLOAD: dict[str, dict[str, Any]] = {
    "run.llm_call.started": {"provider": "prv_planted", "requested_model": "planted-model"},
}


def test_every_closed_schema_has_its_smallest_payload_here() -> None:
    """A type the kernel gives a closed schema later fails here rather than in the test above."""
    assert set(_SMALLEST_PAYLOAD) == set(STRICT_BOX_EVENT_PAYLOADS)


async def test_llm_call_started_outside_its_schema_is_refused_before_any_read() -> None:
    """oaf-kernel#178: an extra field, or free text where an id goes, is ``request.validation``
    from the request alone, with a count and nothing the box sent."""
    run_id = new_id("run")
    leak = "PLANTED-PROMPT-do-not-store"
    good = {"provider": "prv_planted", "requested_model": "planted-model"}
    for payload in ({**good, "prompt": leak}, {**good, leak: "x"}, {**good, "step": "1"}):
        with pytest.raises(ApiError) as raised:
            await service().append_events(
                run_context_for(run_id),
                run_id,
                1,
                [RunEventIn(type="run.llm_call.started", payload=payload)],
            )
        assert (raised.value.code, raised.value.status) == ("request.validation", 400)
        assert raised.value.details == {"type": "run.llm_call.started", "problems": 1}
        assert leak not in str(raised.value) + repr(raised.value.details)


async def test_event_too_large() -> None:
    """Over 64 KiB is ``run.event_too_large`` (413), and the cap is the contract's number."""
    run_id = new_id("run")
    oversized = {"text": "x" * (MAX_EVENT_PAYLOAD_BYTES + 1)}
    assert len(json.dumps(oversized).encode()) > MAX_EVENT_PAYLOAD_BYTES
    with pytest.raises(ApiError) as raised:
        await service().append_events(
            run_context_for(run_id),
            run_id,
            1,
            [RunEventIn(type="run.log.appended", payload=oversized)],
        )
    assert (raised.value.code, raised.value.status) == ("run.event_too_large", 413)
    assert raised.value.details["limit"] == MAX_EVENT_PAYLOAD_BYTES


async def test_an_event_at_the_cap_is_accepted() -> None:
    """The boundary, from the other side: 64 KiB exactly is not too large.

    A cap tested only from above passes just as well when it is off by one in the generous
    direction, which is the direction that admits a payload the store will not hold.
    """
    run_id = new_id("run")
    filler = "x" * (MAX_EVENT_PAYLOAD_BYTES - len(json.dumps({"text": ""}).encode()))
    payload: dict[str, Any] = {"text": filler}
    assert len(json.dumps(payload).encode()) == MAX_EVENT_PAYLOAD_BYTES
    with pytest.raises(Exception) as raised:
        await service().append_events(
            run_context_for(run_id),
            run_id,
            1,
            [RunEventIn(type="run.log.appended", payload=payload)],
        )
    assert not isinstance(raised.value, ApiError)


async def test_run_credential_cannot_read_another_run() -> None:
    """A run credential reaches its own run and nothing else (contract M9 section 6).

    The tenant wall admits every run of the tenant, so without this check one run credential could
    read its neighbour's run. The comparison is against the actor the database resolved for the
    presented credential, never against anything in the request, which is why planting a context
    for run A and asking for run B is the whole test.
    """
    mine, yours = new_id("run"), new_id("run")
    # ``get_run`` is not here: since P3-5b a run also reads its own awaited children, which takes
    # the target's row, so its refusal is measured against a database in
    # ``tests/db/agent_runs/test_children.py``: another run, a detached child, a missing id, and
    # upward. ``read_events`` is not here either: an assistant's run also reads the events of the
    # runs its user may see (R20), which takes its own row, so its refusal of any other run's
    # credential is measured in ``tests/db/agent_runs/test_assistant.py``.
    for call in (
        lambda s: s.append_events(
            run_context_for(mine), yours, 1, [RunEventIn(type="run.engine.started", payload={})]
        ),
    ):
        with pytest.raises(ApiError) as raised:
            await call(service())
        assert (raised.value.code, raised.value.status) == ("auth.forbidden", 403)


async def test_a_session_is_not_narrowed_to_one_run() -> None:
    """The negative control: the narrowing is for ``run`` credentials only.

    Without this, a check that refused *every* caller whose actor id is not the run would pass the
    test above while making the run API unusable by the people it is for.
    """
    with pytest.raises(Exception) as raised:
        await service().get_run(context(kind="session"), new_id("run"))
    assert not isinstance(raised.value, ApiError)


@pytest.mark.parametrize("kind", ["session", "api_key"])
async def test_a_session_cannot_append_box_events(kind: CredentialKind) -> None:
    """Only the run's own run credential appends (contract M9 section 2, kinds: run).

    The public route admits every kind and has no declaration to narrow it, so the service is where
    it is decided. Otherwise any member of the tenant could append ``run.output.produced`` and
    ``run.engine.finished`` to any run, and the worker would take them as that run's output and
    outcome. The batch here is entirely box-reportable, so the refusal is about the credential and
    not about the types; the engine is ``None``, so a refusal that came after a query would surface
    as ``AttributeError`` instead.
    """
    with pytest.raises(ApiError) as raised:
        await service().append_events(
            context(kind=kind),
            new_id("run"),
            1,
            [
                RunEventIn(type="run.output.produced", payload={"output": {"forged": True}}),
                RunEventIn(type="run.engine.finished", payload={}),
            ],
        )
    assert (raised.value.code, raised.value.status) == ("auth.credential_kind_not_accepted", 403)


class _RecordingConnection:
    """A published connection that records the one statement ``list_runs`` sends."""

    def __init__(self) -> None:
        self.sent: list[tuple[str, dict[str, Any]]] = []

    async def execute(self, statement: Any, params: dict[str, Any]) -> Any:
        self.sent.append((str(statement), params))
        # ``one_or_none``: the run credential's own row, read to see whether it is an assistant's
        # run (R20); none here, so the credential is narrowed to its own run as any other is.
        return SimpleNamespace(all=lambda: [], one_or_none=lambda: None)


async def _listed_by(ctx: TenantContext) -> tuple[str, dict[str, Any]]:
    conn = _RecordingConnection()
    published = current_connection.set(cast(Any, conn))
    try:
        with bind_credential(ctx):
            await service().list_runs(ctx, RunFilter(), PageParams(limit=10))
    finally:
        current_connection.reset(published)
    # The list itself is the last statement; a run credential's own row is read before it.
    listed = [sent for sent in conn.sent if "ORDER BY queued_at" in sent[0]]
    assert len(listed) == 1
    return listed[0]


async def test_a_run_credential_lists_only_its_own_run() -> None:
    """A box's ``GET /v1/runs`` names its own run in the ``WHERE``, not the whole tenant.

    The declaration admits ``run`` on ``listRuns``, and the tenant wall alone would hand a box the
    ids, definitions and statuses of every run of its tenant. Asserted on the statement sent, with
    the run id taken from the context's actor -- which the adapter resolved from the database --
    because there is no database here to count rows in.
    """
    mine = new_id("run")
    statement, params = await _listed_by(run_context_for(mine))
    assert "id = CAST(:own_run AS uuid)" in statement
    assert params["own_run"] == str(to_uuid(mine, "run"))


async def test_a_session_lists_the_whole_tenant() -> None:
    """The negative control: the narrowing is for ``run`` credentials only."""
    statement, params = await _listed_by(context(kind="session"))
    assert ":own_run" not in statement
    assert "own_run" not in params
