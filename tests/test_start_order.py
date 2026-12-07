# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``startRun``'s order in slices 3 and 4, with the database replaced by the statements it sends.

Contract M9 *Slices 3 and 4 additions* fixes the order of a start: claim the idempotency key, then
the memory check, ``open_thread``, the thread lock and the busy check, the flush, the load and its
cap, and only then the scope and the insert. Most of what that order buys is a database property
(the key's unique wait, the lock, the rollback) and is measured in ``tests/db/test_threads.py``;
what is measured here, on every machine, is that the service asks in that order and stops where
the contract says it stops.

``_Script`` answers each of the service's own statements by identity, so a statement the service
did not use to send fails the test rather than being answered by accident, and it records each one
in the same log as the module fakes so the order is one sequence.
"""

import json
import uuid
from types import SimpleNamespace
from typing import Any, cast

import pytest
from oaf_kernel.contracts.m06_agents import ConversationTurn
from oaf_kernel.contracts.m07_engines import CONVERSATION_MAX_TURNS
from oaf_kernel.contracts.m09_orchestrator import (
    DefinitionRef,
    StartRunRequest,
    start_body_digest,
)
from oaf_kernel.db import bind_credential
from oaf_kernel.errors import ApiError
from oaf_kernel.internal import current_connection, idempotency_key
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator import threads as threads_module
from oaf_orchestrator.runs import service as service_module
from oaf_orchestrator.runs.service import RunService
from tests.fakes import (
    CallLog,
    RecordingIdentity,
    RecordingThreads,
    StubAgents,
    frozen_agent,
    memory_agent,
)
from tests.support import context

AGENT_ID = "agt_00000000000000000000000000000001"
OLDER = uuid.UUID("00000000-0000-0000-0000-00000000000a")
NEWER = uuid.UUID("00000000-0000-0000-0000-00000000000b")


class _Stop(Exception):
    """Raised at the run's insert: these tests are about what came before it."""


class _Script:
    """The start's statements, answered by identity and recorded in the shared log."""

    def __init__(
        self,
        log: CallLog,
        *,
        claimed: bool = True,
        held_digest: str = "",
        busy: bool = False,
        pending: tuple[tuple[str, dict[str, Any], dict[str, Any]], ...] = (),
    ) -> None:
        self.log = log
        self.claimed = claimed
        self.held_digest = held_digest
        self.busy = busy
        self.pending = pending
        self.claim_params: dict[str, Any] = {}
        self.insert: dict[str, Any] = {}

    async def execute(self, statement: Any, params: dict[str, Any]) -> Any:
        if statement is service_module._EXPIRE_KEY:
            self.log.add("db", "expire_key", None)
            return SimpleNamespace(rowcount=0)
        if statement is service_module._CLAIM_KEY:
            self.log.add("db", "claim_key", None)
            self.claim_params = params
            row = SimpleNamespace(run_id=params["run"]) if self.claimed else None
            return SimpleNamespace(first=lambda: row)
        if statement is service_module._HELD_KEY:
            self.log.add("db", "held_key", None)
            held = SimpleNamespace(body_digest=self.held_digest, run_id=NEWER)
            return SimpleNamespace(one=lambda: held)
        if statement is service_module._SELECT_RUN:
            self.log.add("db", "select_run", None)
            raise _Stop
        if statement is threads_module._ENSURE_LOCK_ROW:
            self.log.add("db", "ensure_lock_row", params["thread"])
            return SimpleNamespace(rowcount=1)
        if statement is threads_module._LOCK:
            self.log.add("db", "lock", params["thread"])
            row = SimpleNamespace(thread_id=params["thread"])
            return SimpleNamespace(one_or_none=lambda: row)
        if statement is service_module._LIVE_ON_THREAD:
            self.log.add("db", "busy_check", params["thread"])
            row = SimpleNamespace() if self.busy else None
            return SimpleNamespace(first=lambda: row)
        if statement is threads_module._PENDING:
            self.log.add("db", "pending", params["thread"])
            rows = [SimpleNamespace(id=i, input=inp, output=out) for i, inp, out in self.pending]
            return SimpleNamespace(all=lambda: rows)
        if statement is threads_module._CLEAR:
            self.log.add("db", "clear", params["id"])
            return SimpleNamespace(rowcount=1)
        if statement is service_module._INSERT_RUN:
            self.log.add("db", "insert_run", None)
            self.insert = params
            raise _Stop
        raise AssertionError(f"unexpected statement: {statement}")


def kit(*, memory: bool = True) -> tuple[RunService, CallLog, RecordingThreads]:
    log = CallLog()
    identity = RecordingIdentity(log=log)
    agents = StubAgents(log=log)
    agents.publish(AGENT_ID, 1, memory_agent() if memory else frozen_agent())
    threads = RecordingThreads(log=log, identity=identity)
    service = RunService(
        engine=cast(AsyncEngine, None), identity=identity, agents=agents, threads=threads
    )
    return service, log, threads


def request(
    *, key: str = "k-1", thread_key: str | None = "chat-1", message: str = "hi", **extra: Any
) -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(kind="agent", id=AGENT_ID, version=1),
        input={"message": message},
        idempotency_key=key,
        thread_key=thread_key,
        **extra,
    )


async def start(service: RunService, script: _Script, req: StartRunRequest, ctx: Any) -> None:
    published = current_connection.set(cast(Any, script))
    try:
        with bind_credential(ctx):
            await service.start_run(ctx, req)
    finally:
        current_connection.reset(published)


async def test_the_start_runs_in_the_contracts_order() -> None:
    service, log, _threads = kit()
    script = _Script(log)
    with pytest.raises(_Stop):
        await start(service, script, request(), context())
    assert log.operations() == [
        "authorize",
        "expire_key",
        "claim_key",  # first: before the definition, the thread and the lock
        "get_frozen",
        "open_thread",
        "ensure_lock_row",
        "lock",
        "busy_check",
        "pending",
        "load_conversation",
        "record_run_scope",
        "insert_run",
    ]
    assert script.insert["thread_id"] is not None


async def test_a_replay_stops_at_the_key() -> None:
    service, log, _threads = kit()
    req = request()
    digest = start_body_digest(req.model_dump(mode="json", exclude={"idempotency_key"}))
    script = _Script(log, claimed=False, held_digest=digest)
    with pytest.raises(_Stop):  # raised by the read of the run the key already made
        await start(service, script, req, context())
    assert log.operations() == ["authorize", "expire_key", "claim_key", "held_key", "select_run"]


async def test_another_body_under_a_held_key_is_a_conflict() -> None:
    service, log, _threads = kit()
    script = _Script(log, claimed=False, held_digest="0" * 64)
    with pytest.raises(ApiError) as raised:
        await start(service, script, request(), context())
    assert (raised.value.code, raised.value.status) == ("run.idempotency_conflict", 409)
    assert "get_frozen" not in log.operations()


async def test_the_digest_is_the_body_without_the_key() -> None:
    """Same body under two keys, one digest; a different body, another digest."""
    service, log, _threads = kit()
    digests = []
    for req in (request(key="a"), request(key="b"), request(key="c", message="other")):
        script = _Script(log)
        with pytest.raises(_Stop):
            await start(service, script, req, context())
        digests.append(script.claim_params["digest"])
        assert script.claim_params["key"] == req.idempotency_key
    assert digests[0] == digests[1] != digests[2]
    expected = start_body_digest(request().model_dump(mode="json", exclude={"idempotency_key"}))
    assert digests[0] == expected


async def test_the_key_belongs_to_the_callers_actor() -> None:
    service, log, _threads = kit()
    ctx = context()
    script = _Script(log)
    with pytest.raises(_Stop):
        await start(service, script, request(), ctx)
    assert script.claim_params["caller"] == f"user:{ctx.actor.id}"


async def test_memory_off_is_refused_before_any_thread_is_opened() -> None:
    service, log, _threads = kit(memory=False)
    with pytest.raises(ApiError) as raised:
        await start(service, _Script(log), request(), context())
    assert (raised.value.code, raised.value.status) == ("agent.memory_off", 409)
    assert "open_thread" not in log.operations()
    assert log.operations()[-1] == "get_frozen"


async def test_an_invalid_thread_key_is_refused_before_the_key_is_claimed() -> None:
    service, log, _threads = kit()
    with pytest.raises(ApiError) as raised:
        await start(service, _Script(log), request(thread_key="no spaces"), context())
    assert (raised.value.code, raised.value.status) == ("thread.key_invalid", 400)
    assert log.operations() == []


async def test_a_busy_thread_stops_before_the_flush_and_the_load() -> None:
    service, log, _threads = kit()
    with pytest.raises(ApiError) as raised:
        await start(service, _Script(log, busy=True), request(), context())
    assert (raised.value.code, raised.value.status) == ("thread.busy", 409)
    assert log.operations()[-1] == "busy_check"


async def test_pending_appends_are_flushed_oldest_first_before_the_history_is_loaded() -> None:
    service, log, threads = kit()
    ctx = context()
    pending = (
        (OLDER, {"message": "My name is Ana"}, {"answer": "Hello Ana"}),
        (NEWER, {"message": "And yours?"}, {"answer": "None."}),
    )
    script = _Script(log, pending=pending)
    with pytest.raises(_Stop):
        await start(service, script, request(), ctx)
    ops = log.operations()
    flushed = ops[ops.index("pending") + 1 : ops.index("load_conversation")]
    assert flushed == ["append_turns", "clear", "append_turns", "clear"]
    older, newer = (
        target for module, op, target in log.calls if module == "m06" and op == "append_turns"
    )
    assert older.endswith("a") and newer.endswith("b")  # the order the rows came in: ended_at
    thread_id = script.insert["thread_id"]
    stored = threads.threads.messages(ctx.tenant_id, thread_id)
    assert [(m.role, m.text) for m in stored] == [
        ("user", "My name is Ana"),
        ("assistant", "Hello Ana"),
        ("user", "And yours?"),
        ("assistant", "None."),
    ]


async def test_a_pending_run_without_answer_text_is_cleared_without_an_append() -> None:
    service, log, threads = kit()
    ctx = context()
    pending = ((OLDER, {"message": "Open a PR"}, {"data": {"pull_request": 7}}),)
    script = _Script(log, pending=pending)
    with pytest.raises(_Stop):
        await start(service, script, request(), ctx)
    ops = log.operations()
    assert ops[ops.index("pending") + 1 : ops.index("load_conversation")] == ["clear"]
    assert threads.threads.messages(ctx.tenant_id, script.insert["thread_id"]) == []


async def test_the_loaded_history_is_capped_oldest_first() -> None:
    service, log, threads = kit()
    ctx = context()
    with idempotency_key("planted"):
        thread_id = await threads.threads.open_thread(ctx, AGENT_ID, "chat-1")
    for index in range(40):  # 80 turns; M06 returns the latest 50 and M9 keeps them all
        await threads.threads.append_turns(
            ctx,
            thread_id,
            f"run_{index:032x}",
            [
                ConversationTurn(role="user", text=f"q{index}"),
                ConversationTurn(role="assistant", text=f"a{index}"),
            ],
        )
    real_load = threads.threads.load_conversation

    async def everything(ctx: Any, thread: str) -> list[ConversationTurn]:
        # An M06 that answered more than its 50: M9's own cap still holds.
        return [*await real_load(ctx, thread), *await real_load(ctx, thread)]

    threads.threads.load_conversation = everything  # type: ignore[method-assign]
    script = _Script(log)
    with pytest.raises(_Stop):
        await start(service, script, request(), ctx)

    stored = json.loads(script.insert["conversation"])
    assert len(stored) == CONVERSATION_MAX_TURNS
    assert stored[-1] == {"role": "assistant", "text": "a39"}


async def test_untrusted_input_reaches_the_insert() -> None:
    service, log, _threads = kit()
    script = _Script(log)
    with pytest.raises(_Stop):
        await start(service, script, request(thread_key=None, untrusted_input=True), context())
    assert script.insert["untrusted_input_seen"] is True
    assert script.insert["thread_id"] is None
    assert "open_thread" not in log.operations()


async def test_the_scope_names_the_thread() -> None:
    service, log, _threads = kit()
    identity = cast(RecordingIdentity, service._identity)
    script = _Script(log)
    with pytest.raises(_Stop):
        await start(service, script, request(), context())
    [scope] = identity.scopes.values()
    assert scope.thread_id == script.insert["thread_id"] is not None
