# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The slice's run operations, written once and run twice: in process and over HTTP.

**Why this is not ``M09OrchestratorSuite``.** The kernel ships that suite and this repository will
supply it, but not yet: its ``M09Harness`` drives a run through ``start_diagnostic`` and needs the
ledger, pending actions, triggered starts, the per-tenant cap, the tenancy consumer and SSE -- all
of which the thin slice defers. The kernel's audit plugin, deliberately, will not let a suite
subclass skip the parts an implementation has not built: any skip inside a ``ContractSuite`` fails
the test. So a half-supplied ``M09OrchestratorSuite`` is not a thing that can exist, and the slice
runs its own subset instead. The full suite lands with P2-3 and P2-5, which bring the diagnostic
run kind that drives it.

**What running it twice buys.** Every operation here is served two ways -- called directly, and
over the public API the gateway forwards (ruling R11) -- and the two must answer the same thing,
including the error codes and their statuses. Most of what differs between them is the part nobody
tests: the route's own parsing, the idempotency header, the status code, the error body. Those are
exactly where a public API drifts from the service behind it.

The harness normalises **errors as well as results**: the HTTP harness turns a non-2xx body back
into an ``ApiError`` with its code and status, so one assertion covers both.
"""

import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

import pytest
from oaf_kernel.contracts.m09_orchestrator import (
    MAX_EVENT_PAYLOAD_BYTES,
    EventBatch,
    PendingAction,
    PendingActionCreate,
    Run,
    RunEventIn,
    RunInput,
    RunInputAck,
    RunSummary,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id
from oaf_kernel.pagination import Page
from oaf_kernel.run_events import EventCursor, format_cursor

from tests.dbfixtures import Credential, Rows

#: The agent version ``conftest`` publishes with conversation memory on; version 1 has it off.
MEMORY_VERSION = 2


class SliceHarness(Protocol):
    """The five operations the slice serves, however they are reached."""

    kind: str

    async def start_run(
        self,
        caller: Credential,
        *,
        key: str,
        version: int = 1,
        thread_key: str | None = None,
        message: str | None = None,
        untrusted_input: bool = False,
    ) -> Run: ...

    async def get_run(self, caller: Credential, run_id: str) -> Run: ...

    async def list_runs(self, caller: Credential, **filters: Any) -> Page[RunSummary]: ...

    async def list_events(
        self, caller: Credential, run_id: str, *, after: str | None = None, limit: int = 50
    ) -> EventBatch: ...

    async def append_events(
        self, caller: Credential, run_id: str, fencing: int, events: list[RunEventIn]
    ) -> list[Any]: ...

    async def cancel_run(
        self, caller: Credential, run_id: str, reason: str | None = None
    ) -> Run: ...

    async def send_input(
        self, caller: Credential, run_id: str, payload: dict[str, Any]
    ) -> RunInputAck: ...

    async def list_inputs(
        self, caller: Credential, run_id: str, fencing: int, after_seq: int = 0
    ) -> list[RunInput]: ...

    async def create_pending_action(
        self, caller: Credential, req: PendingActionCreate
    ) -> PendingAction: ...

    async def get_pending_action(self, caller: Credential, action_id: str) -> PendingAction: ...

    async def list_pending_actions(
        self, caller: Credential, **filters: Any
    ) -> Page[PendingAction]: ...

    async def answer(
        self, caller: Credential, action_id: str, decision: str, comment: str | None = None
    ) -> PendingAction: ...

    async def run_credential_for(self, run_id: str, tenant_id: str) -> Credential: ...

    async def set_fencing(self, run_id: str, fencing: int) -> None: ...


def codes(raised: pytest.ExceptionInfo[ApiError]) -> tuple[str, int]:
    return raised.value.code, raised.value.status


def colleague(rows: Rows, of: Credential, kind: str = "session") -> Credential:
    """Another person (or key) of the same tenant as ``of``."""
    return rows.credential(kind, tenant=uuid.UUID(of.tenant_id.partition("_")[2]))  # type: ignore[arg-type]


def form(run_id: str | None = None, **extra: Any) -> PendingActionCreate:
    return PendingActionCreate.model_validate(
        {
            "kind": "form",
            "run_id": run_id,
            "subject": "Ship it?",
            "description": "The release notes are ready.",
            **extra,
        }
    )


def soon(seconds: int = 300) -> str:
    return (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat()


class RunSliceSuite:
    """Contract M9 section 3, the five operations the thin slice serves."""

    async def test_start_run_queues_a_run_and_answers_with_it(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-1")
        assert run.status == "queued"
        assert run.kind == "agent"
        assert run.started_at is None and run.ended_at is None
        assert run.data_kept is True

    async def test_start_run_is_idempotent_on_key(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        first = await harness.start_run(caller, key="suite-same")
        again = await harness.start_run(caller, key="suite-same")
        other = await harness.start_run(caller, key="suite-other")
        assert again.id == first.id
        assert other.id != first.id
        events = await harness.list_events(caller, first.id)
        assert [event.type for event in events.items] == ["run.run.queued"]

    # --- slices 3 and 4 (S30-2, S30-3) --------------------------------------------------------

    async def test_the_same_key_with_another_body_is_a_conflict(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        first = await harness.start_run(caller, key="suite-body", message="one")
        again = await harness.start_run(caller, key="suite-body", message="one")
        assert again.id == first.id
        with pytest.raises(ApiError) as raised:
            await harness.start_run(caller, key="suite-body", message="two")
        assert codes(raised) == ("run.idempotency_conflict", 409)

    async def test_a_thread_run_answers_with_its_thread(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(
            caller, key="suite-thread", version=MEMORY_VERSION, thread_key="suite-chat"
        )
        assert run.thread_id is not None
        assert (await harness.get_run(caller, run.id)).thread_id == run.thread_id
        plain = await harness.start_run(caller, key="suite-plain", version=MEMORY_VERSION)
        assert plain.thread_id is None

    async def test_a_second_start_on_a_thread_in_flight_is_busy(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        await harness.start_run(
            caller, key="suite-busy-1", version=MEMORY_VERSION, thread_key="suite-busy"
        )
        with pytest.raises(ApiError) as raised:
            await harness.start_run(
                caller, key="suite-busy-2", version=MEMORY_VERSION, thread_key="suite-busy"
            )
        assert codes(raised) == ("thread.busy", 409)

    async def test_a_thread_key_without_memory_is_memory_off(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        with pytest.raises(ApiError) as raised:
            await harness.start_run(caller, key="suite-off", thread_key="suite-chat")
        assert codes(raised) == ("agent.memory_off", 409)

    async def test_a_malformed_thread_key_is_refused(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        with pytest.raises(ApiError) as raised:
            await harness.start_run(
                caller, key="suite-badkey", version=MEMORY_VERSION, thread_key="has space"
            )
        assert codes(raised) == ("thread.key_invalid", 400)

    async def test_untrusted_input_raises_the_flag(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-untrusted", untrusted_input=True)
        assert run.untrusted_input_seen is True
        events = await harness.list_events(caller, run.id)
        assert [event.type for event in events.items] == [
            "run.run.queued",
            "run.input.marked_untrusted",
        ]

    async def test_get_run_answers_the_run_it_was_asked_for(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-get")
        read = await harness.get_run(caller, run.id)
        assert read.id == run.id
        assert read.definition == run.definition

    async def test_get_run_not_found(self, harness: SliceHarness, caller: Credential) -> None:
        with pytest.raises(ApiError) as raised:
            await harness.get_run(caller, new_id("run"))
        assert codes(raised) == ("run.not_found", 404)

    async def test_list_runs_by_status(self, harness: SliceHarness, caller: Credential) -> None:
        run = await harness.start_run(caller, key="suite-list")
        queued = await harness.list_runs(caller, status="queued")
        assert [row.id for row in queued.items] == [run.id]
        ended = await harness.list_runs(caller, status="succeeded")
        assert ended.items == []

    async def test_list_run_events_after_cursor_no_gap_no_duplicate(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-events")
        await harness.set_fencing(run.id, 1)
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        for index in range(5):
            await harness.append_events(
                box, run.id, 1, [RunEventIn(type="run.log.appended", payload={"line": index})]
            )

        seen: list[Any] = []
        after: str | None = None
        for _page in range(10):
            batch = await harness.list_events(caller, run.id, after=after, limit=2)
            if not batch.items:
                break
            seen += batch.items
            last = batch.items[-1]
            after = format_cursor(EventCursor(last.epoch, last.seq))
        assert [event.seq for event in seen] == list(range(1, 7))
        assert len({event.id for event in seen}) == 6

    async def test_append_events_refuses_stale_fencing(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-fencing")
        await harness.set_fencing(run.id, 5)
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        good = [RunEventIn(type="run.engine.started", payload={})]
        assert await harness.append_events(box, run.id, 5, good)
        with pytest.raises(ApiError) as raised:
            await harness.append_events(box, run.id, 4, good)
        assert codes(raised) == ("run_operation.stale_fencing", 409)

    async def test_append_refuses_non_box_reportable_type(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-type")
        await harness.set_fencing(run.id, 1)
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        with pytest.raises(ApiError) as raised:
            await harness.append_events(
                box, run.id, 1, [RunEventIn(type="run.run.succeeded", payload={})]
            )
        assert codes(raised) == ("run.event_type_invalid", 400)

    async def test_event_too_large(self, harness: SliceHarness, caller: Credential) -> None:
        run = await harness.start_run(caller, key="suite-size")
        await harness.set_fencing(run.id, 1)
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        with pytest.raises(ApiError) as raised:
            await harness.append_events(
                box,
                run.id,
                1,
                [
                    RunEventIn(
                        type="run.log.appended",
                        payload={"text": "x" * (MAX_EVENT_PAYLOAD_BYTES + 1)},
                    )
                ],
            )
        assert codes(raised) == ("run.event_too_large", 413)

    async def test_run_credential_cannot_read_another_run(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        mine = await harness.start_run(caller, key="suite-mine")
        yours = await harness.start_run(caller, key="suite-yours")
        box = await harness.run_credential_for(mine.id, caller.tenant_id)
        assert (await harness.get_run(box, mine.id)).id == mine.id
        with pytest.raises(ApiError) as raised:
            await harness.get_run(box, yours.id)
        assert codes(raised) == ("auth.forbidden", 403)

    async def test_malformed_cursor_is_400(self, harness: SliceHarness, caller: Credential) -> None:
        run = await harness.start_run(caller, key="suite-cursor")
        with pytest.raises(ApiError) as raised:
            await harness.list_events(caller, run.id, after="not-a-position")
        assert codes(raised) == ("run.event_cursor_invalid", 400)

    # --- cancelRun, sendRunInput, listRunInputs (phase 2; forwarded by oaf-api#367) ------------

    async def test_cancel_ends_a_queued_run_with_its_reason_and_event(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-cancel")
        cancelled = await harness.cancel_run(caller, run.id, "by_hand")
        assert (cancelled.status, cancelled.status_reason) == ("cancelled", "by_hand")
        assert cancelled.ended_at is not None
        assert (await harness.get_run(caller, run.id)).status == "cancelled"
        events = (await harness.list_events(caller, run.id)).items
        assert [event.type for event in events] == ["run.run.queued", "run.run.cancelled"]
        assert events[-1].payload == {
            "by": caller.context().actor.model_dump(mode="json"),
            "reason": "by_hand",
        }

    async def test_cancel_of_a_claimed_run_is_a_request_its_lease_holder_applies(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-cancel-claimed")
        await harness.set_fencing(run.id, 1)
        asked = await harness.cancel_run(caller, run.id, "by_hand")
        assert (asked.status, asked.status_reason) == ("running", "cancel_requested")
        assert asked.ended_at is None
        events = (await harness.list_events(caller, run.id)).items
        assert events[-1].type == "run.run.cancel_requested"
        assert events[-1].payload == {
            "by": caller.context().actor.model_dump(mode="json"),
            "reason": "by_hand",
        }

    async def test_cancel_without_a_reason(self, harness: SliceHarness, caller: Credential) -> None:
        run = await harness.start_run(caller, key="suite-cancel-bare")
        cancelled = await harness.cancel_run(caller, run.id)
        assert (cancelled.status, cancelled.status_reason) == ("cancelled", None)

    async def test_cancel_of_an_ended_run_is_not_cancellable(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-cancel-twice")
        await harness.cancel_run(caller, run.id)
        with pytest.raises(ApiError) as raised:
            await harness.cancel_run(caller, run.id, "again")
        assert codes(raised) == ("run.not_cancellable", 409)
        # The refusal changed nothing: one terminal event, the first cancel's reason.
        events = (await harness.list_events(caller, run.id)).items
        assert [event.type for event in events].count("run.run.cancelled") == 1
        assert (await harness.get_run(caller, run.id)).status_reason is None

    async def test_cancel_of_an_unknown_run_is_not_found(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        with pytest.raises(ApiError) as raised:
            await harness.cancel_run(caller, new_id("run"))
        assert codes(raised) == ("run.not_found", 404)

    async def test_a_run_credential_may_not_cancel_even_its_own_run(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-cancel-box")
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        with pytest.raises(ApiError) as raised:
            await harness.cancel_run(box, run.id)
        assert codes(raised) == ("auth.forbidden", 403)
        assert (await harness.get_run(caller, run.id)).status == "queued"

    async def test_input_to_a_run_that_is_not_long_lived_is_refused(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-input")
        with pytest.raises(ApiError) as raised:
            await harness.send_input(caller, run.id, {"message": "hello"})
        assert codes(raised) == ("run.not_long_lived", 409)
        events = (await harness.list_events(caller, run.id)).items
        assert [event.type for event in events] == ["run.run.queued"]

    async def test_input_to_an_unknown_run_is_not_found(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        with pytest.raises(ApiError) as raised:
            await harness.send_input(caller, new_id("run"), {"message": "hello"})
        assert codes(raised) == ("run.not_found", 404)

    async def test_a_run_credential_may_not_send_input(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-input-box")
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        with pytest.raises(ApiError) as raised:
            await harness.send_input(box, run.id, {"message": "hello"})
        assert codes(raised) == ("auth.forbidden", 403)

    async def test_list_inputs_is_the_boxs_at_its_claim_and_refuses_a_stale_one(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-inputs")
        await harness.set_fencing(run.id, 2)
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        assert await harness.list_inputs(box, run.id, 2) == []
        with pytest.raises(ApiError) as raised:
            await harness.list_inputs(box, run.id, 1)
        assert codes(raised) == ("run_operation.stale_fencing", 409)
        # A person does not read a box's input queue.
        with pytest.raises(ApiError) as raised:
            await harness.list_inputs(caller, run.id, 2)
        assert codes(raised) == ("auth.forbidden", 403)

    async def test_a_run_credential_lists_only_its_own_runs_inputs(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        mine = await harness.start_run(caller, key="suite-inputs-mine")
        yours = await harness.start_run(caller, key="suite-inputs-yours")
        await harness.set_fencing(yours.id, 1)
        box = await harness.run_credential_for(mine.id, caller.tenant_id)
        with pytest.raises(ApiError) as raised:
            await harness.list_inputs(box, yours.id, 1)
        assert codes(raised) == ("auth.forbidden", 403)

    async def test_another_tenants_run_id_is_refused_by_every_operation(
        self, harness: SliceHarness, caller: Credential, rows: Rows
    ) -> None:
        """ADR 0014 at the door the gateway forwards to (oaf-api#367 leaves this half to M9).

        Tenant B names tenant A's run on every run-id operation this service serves. A person of
        tenant B gets ``run.not_found`` -- the same answer as an id never issued, so the refusal
        says nothing about whether the id exists. The box operations are tried with the
        **strongest** run credential tenant B could hold: one whose subject *is* A's run id, so
        the own-run check passes and only the tenant wall stands between them. A's run is
        unchanged at the end, event for event.
        """
        theirs = await harness.start_run(caller, key="suite-isolation")
        await harness.set_fencing(theirs.id, 1)
        before = (await harness.list_events(caller, theirs.id)).items

        other = rows.credential("session")
        forged_box = rows.credential(
            "run",
            tenant=uuid.UUID(other.tenant_id.partition("_")[2]),
            subject=uuid.UUID(theirs.id.partition("_")[2]),
        )
        attempts: dict[str, Callable[[], Awaitable[Any]]] = {
            "getRun": lambda: harness.get_run(other, theirs.id),
            "listRunEvents": lambda: harness.list_events(other, theirs.id),
            "cancelRun": lambda: harness.cancel_run(other, theirs.id, "not yours"),
            "sendRunInput": lambda: harness.send_input(other, theirs.id, {"m": "x"}),
            "getRun (run credential)": lambda: harness.get_run(forged_box, theirs.id),
            "listRunEvents (run credential)": lambda: harness.list_events(forged_box, theirs.id),
            "appendRunEvents": lambda: harness.append_events(
                forged_box,
                theirs.id,
                1,
                [RunEventIn(type="run.engine.finished", payload={})],
            ),
            "listRunInputs": lambda: harness.list_inputs(forged_box, theirs.id, 1),
        }
        answers: dict[str, tuple[str, int] | str] = {}
        for name, attempt in attempts.items():
            try:
                await attempt()
            except ApiError as exc:
                answers[name] = (exc.code, exc.status)
            else:
                answers[name] = "answered"
        assert answers == {name: ("run.not_found", 404) for name in attempts}

        listed = await harness.list_runs(other)
        assert theirs.id not in [run.id for run in listed.items]
        assert (await harness.get_run(caller, theirs.id)).status == "running"
        after = (await harness.list_events(caller, theirs.id)).items
        assert [(e.seq, e.type) for e in after] == [(e.seq, e.type) for e in before]

    # --- pending actions (P2-4; forwarded by oaf-api#367) -------------------------------------

    async def test_a_person_creates_a_form_and_reads_it_back(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        made = await harness.create_pending_action(caller, form())
        assert (made.kind, made.status, made.run_id) == ("form", "open", None)
        assert (made.created_by_kind, made.created_by_run) == ("session", None)
        assert made.created_by_subject == caller.context().actor.id
        assert made.id.startswith("pact_")
        assert await harness.get_pending_action(caller, made.id) == made
        listed = await harness.list_pending_actions(caller, status="open")
        assert [action.id for action in listed.items] == [made.id]

    async def test_pending_action_creator_cannot_answer(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        """Review focus 4: a person cannot answer an action they created themselves."""
        made = await harness.create_pending_action(caller, form())
        for decision in ("approve", "reject"):
            with pytest.raises(ApiError) as raised:
                await harness.answer(caller, made.id, decision)
            assert codes(raised) == ("pending_action.self_answer", 403)
        assert (await harness.get_pending_action(caller, made.id)).status == "open"

    async def test_pending_action_answered_once(
        self, harness: SliceHarness, caller: Credential, rows: Rows
    ) -> None:
        made = await harness.create_pending_action(caller, form())
        first, second = colleague(rows, caller), colleague(rows, caller, "api_key")
        approved = await harness.answer(first, made.id, "approve", "looks right")
        assert (approved.status, approved.answered_by_kind, approved.comment) == (
            "approved",
            "session",
            "looks right",
        )
        assert approved.answered_by == first.context().actor
        assert approved.answered_at is not None
        for who, decision in ((second, "reject"), (first, "approve")):
            with pytest.raises(ApiError) as raised:
                await harness.answer(who, made.id, decision)
            assert codes(raised) == ("pending_action.already_answered", 409)
        assert (await harness.get_pending_action(caller, made.id)).status == "approved"

    async def test_run_credential_cannot_answer_any_pending_action(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        """R12: not an action its own run created, not a person's."""
        run = await harness.start_run(caller, key="suite-pa-r12")
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        own = await harness.create_pending_action(box, form(run.id))
        theirs = await harness.create_pending_action(caller, form())
        for action in (own, theirs):
            with pytest.raises(ApiError) as raised:
                await harness.answer(box, action.id, "approve")
            assert codes(raised) == ("auth.forbidden", 403)
            assert (await harness.get_pending_action(caller, action.id)).status == "open"

    async def test_a_run_creates_for_itself_and_waits(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-pa-wait")
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        deadline = soon()
        made = await harness.create_pending_action(
            box, form(run.id, deadline=deadline, deadline_outcome="fail_run")
        )
        assert (made.created_by_kind, made.created_by_subject) == ("run", None)
        assert (made.created_by_run, made.run_id) == (run.id, run.id)
        assert (await harness.get_run(caller, run.id)).status == "waiting"
        events = (await harness.list_events(caller, run.id)).items
        assert [e.type for e in events] == [
            "run.run.queued",
            "run.pending_action.created",
            "run.run.waiting",
        ]
        assert events[1].payload == {
            "pending_action_id": made.id,
            "kind": "form",
            "run_id": run.id,
            "by": {"kind": "run", "id": run.id},
        }
        assert events[2].payload["pending_action_id"] == made.id
        assert events[2].payload["wait_kind"] == "pending_action"
        assert "wake_at" in events[2].payload
        # The run reads its own run's action back.
        assert (await harness.get_pending_action(box, made.id)).id == made.id

    async def test_starter_may_answer_action_created_by_their_run_and_it_resumes(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        """Fix I5: a run-created action has the run as its creator, so the person who started
        the run may answer it; the answer puts the waiting run back in the queue."""
        run = await harness.start_run(caller, key="suite-pa-starter")
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        made = await harness.create_pending_action(box, form(run.id))
        rejected = await harness.answer(caller, made.id, "reject", "not now")
        assert rejected.status == "rejected"
        resumed = await harness.get_run(caller, run.id)
        assert (resumed.status, resumed.status_reason) == ("queued", "resumed")
        events = (await harness.list_events(caller, run.id)).items
        assert events[-1].type == "run.pending_action.rejected"
        assert events[-1].payload["by"] == caller.context().actor.model_dump(mode="json")

    async def test_run_cannot_create_tool_approval_or_unknown_outcome_directly(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-pa-kinds")
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        for who in (box, caller):
            for kind in ("tool_approval", "unknown_outcome"):
                with pytest.raises(ApiError) as raised:
                    await harness.create_pending_action(
                        who, form(run.id).model_copy(update={"kind": kind})
                    )
                assert codes(raised) == ("pending_action.kind_not_allowed", 403)
        assert (await harness.get_run(caller, run.id)).status == "queued"

    async def test_a_run_created_action_cannot_be_approved_by_its_deadline(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        """R25: a timeout is never a yes."""
        run = await harness.start_run(caller, key="suite-pa-r25")
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        with pytest.raises(ApiError) as raised:
            await harness.create_pending_action(
                box, form(run.id, deadline=soon(), deadline_outcome="approve")
            )
        assert codes(raised) == ("pending_action.deadline_outcome_not_allowed", 403)
        assert (await harness.get_run(caller, run.id)).status == "queued"

    async def test_a_deadline_is_in_the_future_and_within_the_runs_time_limit(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-pa-deadline")
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        too_late = soon(10 * 24 * 3600)  # beyond any run time limit the slice sets
        for req in (
            form(run.id, deadline=soon(-60), deadline_outcome="reject"),
            form(run.id, deadline=too_late, deadline_outcome="reject"),
            form(run.id, deadline_outcome="reject"),  # an outcome with no deadline
        ):
            with pytest.raises(ApiError) as raised:
                await harness.create_pending_action(box, req)
            assert codes(raised) == ("pending_action.deadline_invalid", 400)
        assert (await harness.get_run(caller, run.id)).status == "queued"

    async def test_a_run_credential_reaches_only_its_own_run(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        mine = await harness.start_run(caller, key="suite-pa-mine")
        yours = await harness.start_run(caller, key="suite-pa-yours")
        box = await harness.run_credential_for(mine.id, caller.tenant_id)
        with pytest.raises(ApiError) as raised:
            await harness.create_pending_action(box, form(yours.id))
        assert codes(raised) == ("auth.forbidden", 403)
        with pytest.raises(ApiError) as raised:
            await harness.create_pending_action(box, form())
        assert codes(raised) == ("auth.forbidden", 403)
        other = await harness.create_pending_action(caller, form(yours.id))
        with pytest.raises(ApiError) as raised:
            await harness.get_pending_action(box, other.id)
        assert codes(raised) == ("auth.forbidden", 403)
        with pytest.raises(ApiError) as raised:
            await harness.list_pending_actions(box)
        assert codes(raised) == ("auth.forbidden", 403)

    async def test_a_waiting_run_cannot_wait_twice_and_an_ended_run_not_at_all(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        run = await harness.start_run(caller, key="suite-pa-twice")
        await harness.create_pending_action(caller, form(run.id))
        with pytest.raises(ApiError) as raised:
            await harness.create_pending_action(caller, form(run.id))
        assert codes(raised) == ("pending_action.run_not_waitable", 409)
        ended = await harness.start_run(caller, key="suite-pa-ended")
        await harness.cancel_run(caller, ended.id)
        with pytest.raises(ApiError) as raised:
            await harness.create_pending_action(caller, form(ended.id))
        assert codes(raised) == ("pending_action.run_not_waitable", 409)

    async def test_cancelling_a_waiting_run_cancels_its_open_action(
        self, harness: SliceHarness, caller: Credential, rows: Rows
    ) -> None:
        run = await harness.start_run(caller, key="suite-pa-cancel")
        made = await harness.create_pending_action(caller, form(run.id))
        await harness.cancel_run(caller, run.id, "changed my mind")
        assert (await harness.get_pending_action(caller, made.id)).status == "cancelled"
        with pytest.raises(ApiError) as raised:
            await harness.answer(colleague(rows, caller), made.id, "approve")
        assert codes(raised) == ("pending_action.already_answered", 409)
        types = [e.type for e in (await harness.list_events(caller, run.id)).items]
        assert types[-2:] == ["run.pending_action.cancelled", "run.run.cancelled"]

    async def test_an_unknown_action_is_not_found(
        self, harness: SliceHarness, caller: Credential
    ) -> None:
        unknown = new_id("pact")
        for attempt in (
            lambda: harness.get_pending_action(caller, unknown),
            lambda: harness.answer(caller, unknown, "approve"),
        ):
            with pytest.raises(ApiError) as raised:
                await attempt()
            assert codes(raised) == ("pending_action.not_found", 404)

    async def test_another_tenants_pending_action_is_refused_by_every_operation(
        self, harness: SliceHarness, caller: Credential, rows: Rows
    ) -> None:
        """ADR 0014 at the door the gateway forwards to, for every pending-action operation.

        Tenant B names tenant A's action (and A's run) on each operation. A person of tenant B,
        and an API key of tenant B, get the answer an id never issued gets; the strongest run
        credential tenant B could hold -- one whose subject *is* A's run -- passes the own-run
        check and is stopped by the wall alone. A's action and run are unchanged, event for event.
        """
        run = await harness.start_run(caller, key="suite-pa-isolation")
        box = await harness.run_credential_for(run.id, caller.tenant_id)
        theirs = await harness.create_pending_action(box, form(run.id))
        loose = await harness.create_pending_action(caller, form())
        before = (await harness.list_events(caller, run.id)).items

        other = rows.credential("session")
        other_key = colleague(rows, other, "api_key")
        forged_box = rows.credential(
            "run",
            tenant=uuid.UUID(other.tenant_id.partition("_")[2]),
            subject=uuid.UUID(run.id.partition("_")[2]),
        )
        attempts: dict[str, tuple[Callable[[], Awaitable[Any]], tuple[str, int]]] = {}
        for label, action in (("run-bound", theirs), ("runless", loose)):
            for who_label, who in (("session", other), ("api_key", other_key)):
                attempts[f"getPendingAction {label} ({who_label})"] = (
                    lambda who=who, action=action: harness.get_pending_action(who, action.id),
                    ("pending_action.not_found", 404),
                )
                for decision in ("approve", "reject"):
                    attempts[f"{decision}PendingAction {label} ({who_label})"] = (
                        lambda who=who, action=action, decision=decision: harness.answer(
                            who, action.id, decision
                        ),
                        ("pending_action.not_found", 404),
                    )
            attempts[f"getPendingAction {label} (run credential)"] = (
                lambda action=action: harness.get_pending_action(forged_box, action.id),
                ("pending_action.not_found", 404),
            )
        attempts["createPendingAction on their run (session)"] = (
            lambda: harness.create_pending_action(other, form(run.id)),
            ("pending_action.run_not_waitable", 409),
        )
        attempts["createPendingAction on their run (run credential)"] = (
            lambda: harness.create_pending_action(forged_box, form(run.id)),
            ("pending_action.run_not_waitable", 409),
        )
        answers: dict[str, tuple[str, int] | str] = {}
        for name, (attempt, _expected) in attempts.items():
            try:
                await attempt()
            except ApiError as exc:
                answers[name] = (exc.code, exc.status)
            else:
                answers[name] = "answered"
        assert answers == {name: expected for name, (_a, expected) in attempts.items()}

        for who in (other, other_key):
            listed = await harness.list_pending_actions(who)
            assert listed.items == []
            assert (await harness.list_pending_actions(who, run_id=run.id)).items == []
        assert (await harness.get_pending_action(caller, theirs.id)).status == "open"
        assert (await harness.get_pending_action(caller, loose.id)).status == "open"
        assert (await harness.get_run(caller, run.id)).status == "waiting"
        after = (await harness.list_events(caller, run.id)).items
        assert [(e.seq, e.type) for e in after] == [(e.seq, e.type) for e in before]
