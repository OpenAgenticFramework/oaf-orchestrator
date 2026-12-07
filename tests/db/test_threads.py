# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Runs that remember, against the real schema (contract M9 *Slices 3 and 4 additions*).

M06 is the kernel's ``FakeThreads`` (``tests.fakes.RecordingThreads``); everything M9 owns -- the
``run_threads`` lock, the busy check, the pending flag, ``run_idempotency`` and the transaction
the start runs in -- is the real thing. The box is played by the test through the public append
path with the claim's own run credential, as in ``test_worker.py``.

Each test names the invariant it measures; each was seen to fail with that invariant broken (the
pull request lists the plants).
"""

import asyncio
import json
from typing import Any

import psycopg
import pytest
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m06_agents import AgentVersionRef, ConversationTurn, FrozenAgent
from oaf_kernel.contracts.m07_engines import CONVERSATION_MAX_BYTES, conversation_bytes
from oaf_kernel.contracts.m09_orchestrator import Run, RunEventIn
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import to_uuid
from oaf_kernel.internal import idempotency_key

from oaf_orchestrator.engine import worker as worker_module
from oaf_orchestrator.engine.worker import ActiveRun
from tests.db.support import AGENT_ID, Wiring, start_request, wiring
from tests.dbfixtures import Rows
from tests.fakes import memory_agent

pytestmark = pytest.mark.usefixtures("mint")

MEMORY = 2  # the version published with conversation memory on
NO_MEMORY = 3  # the version published without it


def kit_with_memory(app_engine: Any, worker_engine: Any) -> Wiring:
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, MEMORY, memory_agent())
    kit.agents.publish(AGENT_ID, NO_MEMORY, memory_agent(conversation=False))
    return kit


async def ask(
    kit: Wiring, ctx: TenantContext, message: str, *, key: str, thread: str = "chat-1"
) -> Run:
    return await kit.service.start_run(
        ctx, start_request(key=key, version=MEMORY, thread_key=thread, message=message)
    )


async def claim(kit: Wiring, run: Run) -> ActiveRun:
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run.id and active.verdict is None
    return active


async def finish(kit: Wiring, active: ActiveRun, answer: str) -> None:
    await kit.service.append_events(
        active.ctx,
        active.run_id,
        active.claim.fencing,
        [
            RunEventIn(type="run.output.produced", payload={"answer": answer}),
            RunEventIn(type="run.engine.finished", payload={}),
        ],
    )
    await kit.worker.drive(active)


async def fail(kit: Wiring, active: ActiveRun) -> None:
    await kit.service.append_events(
        active.ctx,
        active.run_id,
        active.claim.fencing,
        [RunEventIn(type="run.engine.failed", payload={"code": "engine.gave_up"})],
    )
    await kit.worker.drive(active)


def spec_conversation(kit: Wiring) -> list[dict[str, str]] | None:
    """The ``conversation`` of the last box spec started, or ``None`` when the key is absent."""
    document = json.loads(kit.runner.specs[-1].engine_spec_document())
    return document.get("conversation")


def pending(su: psycopg.Connection, run_id: str) -> bool:
    row = su.execute(
        "SELECT thread_append_pending FROM m09_orchestrator.runs WHERE id = %s",
        (to_uuid(run_id, "run"),),
    ).fetchone()
    assert row is not None
    return bool(row[0])


def run_count(su: psycopg.Connection) -> int:
    row = su.execute("SELECT count(*) FROM m09_orchestrator.runs").fetchone()
    assert row is not None
    return int(row[0])


def turns(kit: Wiring, ctx: TenantContext, thread_id: str) -> list[tuple[str, str, str]]:
    return [
        (m.role, m.text, m.run_id) for m in kit.threads.threads.messages(ctx.tenant_id, thread_id)
    ]


# --- the append ---------------------------------------------------------------------------------


async def test_a_failed_run_appends_nothing(
    app_engine, worker_engine, rows: Rows, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = kit_with_memory(app_engine, worker_engine)
    run = await ask(kit, ctx, "My name is Ana", key="failed-1")
    assert run.thread_id is not None
    await fail(kit, await claim(kit, run))

    assert (await kit.service.get_run(ctx, run.id)).status == "failed"
    assert "append_turns" not in kit.log.operations()
    assert turns(kit, ctx, run.thread_id) == []
    assert pending(su, run.id) is False


async def test_a_second_run_sees_the_first_runs_turns(
    app_engine, worker_engine, rows: Rows, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = kit_with_memory(app_engine, worker_engine)
    first = await ask(kit, ctx, "My name is Ana", key="memory-1")
    active = await claim(kit, first)
    # The first run of a thread carries its binding and no conversation key at all.
    document = json.loads(kit.runner.specs[-1].engine_spec_document())
    assert document["memory_binding"] == {"kind": "agent_thread", "thread_id": first.thread_id}
    assert "conversation" not in document
    await finish(kit, active, "Hello Ana")
    assert pending(su, first.id) is False

    second = await ask(kit, ctx, "What is my name?", key="memory-2")
    assert second.thread_id == first.thread_id
    await claim(kit, second)
    assert spec_conversation(kit) == [
        {"role": "user", "text": "My name is Ana"},
        {"role": "assistant", "text": "Hello Ana"},
    ]
    # The append was made by the run itself, after its box was stopped and before its broker
    # tokens were revoked (M9 *Run end order*).
    ops = kit.log.operations()
    append = ops.index("append_turns")
    assert ops.index("stop_box") < append < ops.index("revoke_broker_tokens")


async def test_the_cap_drops_the_oldest_turns(app_engine, worker_engine, rows: Rows) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = kit_with_memory(app_engine, worker_engine)
    with idempotency_key("planted-open"):
        thread_id = await kit.threads.threads.open_thread(ctx, AGENT_ID, "chat-1")
    # 40 earlier runs, 80 turns of 1 KiB each: M06 hands back the latest 50 (50 KiB) and M9's
    # byte cap is under that only once the turns grow; the last ten pairs are 4 KiB each.
    for index in range(40):
        size = 4096 if index >= 30 else 1024
        text = f"{index:03d}" + "x" * (size - 3)
        await kit.threads.threads.append_turns(
            ctx,
            thread_id,
            f"run_{index:032x}",
            [
                ConversationTurn(role="user", text=text),
                ConversationTurn(role="assistant", text=text),
            ],
        )
    loaded = await kit.threads.threads.load_conversation(ctx, thread_id)
    assert len(loaded) == 50 and conversation_bytes(loaded) > CONVERSATION_MAX_BYTES

    run = await ask(kit, ctx, "and now?", key="capped-1")
    assert run.thread_id == thread_id
    await claim(kit, run)
    kept = spec_conversation(kit)
    assert kept is not None
    kept_turns = [ConversationTurn(**turn) for turn in kept]
    assert conversation_bytes(kept_turns) <= CONVERSATION_MAX_BYTES
    # Oldest dropped first: what is kept is the newest end of what M06 returned, unbroken.
    assert kept_turns == loaded[len(loaded) - len(kept_turns) :]
    assert len(kept_turns) < len(loaded)
    assert kept_turns[-1].text.startswith("039")


async def test_a_thread_key_on_an_agent_without_memory_is_memory_off(
    app_engine, worker_engine, rows: Rows, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = kit_with_memory(app_engine, worker_engine)
    with pytest.raises(ApiError) as raised:
        await kit.service.start_run(
            ctx, start_request(key="off-1", version=NO_MEMORY, thread_key="chat-1")
        )
    assert (raised.value.code, raised.value.status) == ("agent.memory_off", 409)
    assert "open_thread" not in kit.log.operations()
    assert run_count(su) == 0
    # The refusal rolled the key back with everything else: the same key is a first request.
    run = await kit.service.start_run(ctx, start_request(key="off-1", version=MEMORY))
    assert run.thread_id is None


# --- one run at a time per thread ----------------------------------------------------------------


async def test_a_second_start_while_one_is_in_flight_is_busy(
    app_engine, worker_engine, rows: Rows, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = kit_with_memory(app_engine, worker_engine)
    results = await asyncio.gather(
        ask(kit, ctx, "one", key="busy-1"),
        ask(kit, ctx, "two", key="busy-2"),
        return_exceptions=True,
    )
    started = [r for r in results if isinstance(r, Run)]
    refused = [r for r in results if isinstance(r, ApiError)]
    assert len(started) == 1 and len(refused) == 1, results
    assert (refused[0].code, refused[0].status) == ("thread.busy", 409)
    assert run_count(su) == 1

    # Still busy while the run is claimed and running; free once it has ended.
    active = await claim(kit, started[0])
    with pytest.raises(ApiError) as raised:
        await ask(kit, ctx, "three", key="busy-3")
    assert raised.value.code == "thread.busy"
    await finish(kit, active, "done")
    after = await ask(kit, ctx, "four", key="busy-4")
    assert after.thread_id == started[0].thread_id


async def test_a_worker_killed_before_the_append_is_flushed_by_the_next_start(
    app_engine, worker_engine, rows: Rows, su: psycopg.Connection, monkeypatch
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = kit_with_memory(app_engine, worker_engine)

    async def died(*_args: Any, **_kwargs: Any) -> None:
        return None  # the process ended between the terminal commit and the append

    first = await ask(kit, ctx, "My name is Ana", key="killed-1")
    active = await claim(kit, first)
    monkeypatch.setattr(kit.worker, "_append_turns", died)
    await finish(kit, active, "Hello Ana")
    monkeypatch.undo()
    assert (await kit.service.get_run(ctx, first.id)).status == "succeeded"
    assert pending(su, first.id) is True
    assert first.thread_id is not None and turns(kit, ctx, first.thread_id) == []

    second = await ask(kit, ctx, "What is my name?", key="killed-2")
    assert pending(su, first.id) is False
    assert turns(kit, ctx, first.thread_id) == [
        ("user", "My name is Ana", first.id),
        ("assistant", "Hello Ana", first.id),
    ]
    await claim(kit, second)
    assert spec_conversation(kit) == [
        {"role": "user", "text": "My name is Ana"},
        {"role": "assistant", "text": "Hello Ana"},
    ]


async def test_an_append_that_landed_before_the_flag_was_cleared_adds_no_duplicate_turn(
    app_engine, worker_engine, rows: Rows, su: psycopg.Connection, monkeypatch
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = kit_with_memory(app_engine, worker_engine)

    async def died_before_clear(*_args: Any, **_kwargs: Any) -> None:
        return None

    first = await ask(kit, ctx, "My name is Ana", key="dup-1")
    active = await claim(kit, first)
    monkeypatch.setattr(worker_module, "clear_pending", died_before_clear)
    await finish(kit, active, "Hello Ana")
    monkeypatch.undo()
    assert pending(su, first.id) is True
    assert first.thread_id is not None and len(turns(kit, ctx, first.thread_id)) == 2

    second = await ask(kit, ctx, "What is my name?", key="dup-2")
    # The flush called append_turns again for the first run, and it added nothing.
    assert kit.log.operations().count("append_turns") == 2
    assert pending(su, first.id) is False
    assert turns(kit, ctx, first.thread_id) == [
        ("user", "My name is Ana", first.id),
        ("assistant", "Hello Ana", first.id),
    ]
    await claim(kit, second)
    assert spec_conversation(kit) == [
        {"role": "user", "text": "My name is Ana"},
        {"role": "assistant", "text": "Hello Ana"},
    ]


async def test_another_users_thread_key_gives_that_user_a_thread_of_their_own(
    app_engine, worker_engine, rows: Rows
) -> None:
    ana = rows.credential("session")
    tenant = to_uuid(ana.tenant_id, "ten")
    bob = rows.credential("session", tenant=tenant)
    kit = kit_with_memory(app_engine, worker_engine)
    first = await ask(kit, ana.context(), "My name is Ana", key="ana-1", thread="shared")
    await finish(kit, await claim(kit, first), "Hello Ana")

    other = await ask(kit, bob.context(), "What is my name?", key="bob-1", thread="shared")
    assert other.thread_id is not None and other.thread_id != first.thread_id
    await claim(kit, other)
    assert spec_conversation(kit) is None  # nothing of Ana's thread reached Bob's run


# --- Idempotency-Key ------------------------------------------------------------------------------


class _SlowAgents:
    """``get_frozen`` that takes a while, so a first start holds its key row while a second start
    with the same key arrives: the second must wait on the unique key, not race past it."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    async def get_frozen(self, ctx: TenantContext, ref: AgentVersionRef) -> FrozenAgent:
        await asyncio.sleep(0.3)
        frozen: FrozenAgent = await self._inner.get_frozen(ctx, ref)
        return frozen


async def test_the_same_key_twice_concurrently_makes_one_run(
    app_engine, worker_engine, rows: Rows, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = kit_with_memory(app_engine, worker_engine)
    kit.service._agents = _SlowAgents(kit.agents)
    request = start_request(key="same-1", version=MEMORY, thread_key="chat-1", message="hi")
    first, second = await asyncio.gather(
        kit.service.start_run(ctx, request), kit.service.start_run(ctx, request)
    )
    assert first.id == second.id
    assert run_count(su) == 1
    assert list(kit.identity.scopes) == [first.id]
    # The second never reached the definition, the thread or the lock: it replayed, so it could
    # not have met ``thread.busy`` either.
    assert kit.log.operations().count("get_frozen") == 1
    assert kit.log.operations().count("open_thread") == 1


async def test_the_same_key_with_another_body_is_a_conflict(
    app_engine, worker_engine, rows: Rows, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = kit_with_memory(app_engine, worker_engine)
    run = await kit.service.start_run(ctx, start_request(key="body-1", message="one"))
    again = await kit.service.start_run(ctx, start_request(key="body-1", message="one"))
    assert again.id == run.id
    with pytest.raises(ApiError) as raised:
        await kit.service.start_run(ctx, start_request(key="body-1", message="two"))
    assert (raised.value.code, raised.value.status) == ("run.idempotency_conflict", 409)
    assert run_count(su) == 1


async def test_a_key_is_the_callers_own(app_engine, worker_engine, rows: Rows) -> None:
    """Two callers of one tenant who choose the same key get a run each, never the other's."""
    ana = rows.credential("session")
    bob = rows.credential("session", tenant=to_uuid(ana.tenant_id, "ten"))
    kit = kit_with_memory(app_engine, worker_engine)
    mine = await kit.service.start_run(ana.context(), start_request(key="ours"))
    theirs = await kit.service.start_run(bob.context(), start_request(key="ours"))
    assert mine.id != theirs.id


async def test_a_key_past_24_hours_is_free_again(
    app_engine, worker_engine, rows: Rows, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = kit_with_memory(app_engine, worker_engine)
    old = await kit.service.start_run(ctx, start_request(key="aged", message="one"))
    su.execute(
        "UPDATE m09_orchestrator.run_idempotency SET created_at = now() - interval '25 hours'"
    )
    new = await kit.service.start_run(ctx, start_request(key="aged", message="two"))
    assert new.id != old.id


# --- untrusted input ------------------------------------------------------------------------------


async def test_untrusted_input_is_recorded_on_the_run(
    app_engine, worker_engine, rows: Rows
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = kit_with_memory(app_engine, worker_engine)
    marked = await kit.service.start_run(ctx, start_request(key="u-1", untrusted_input=True))
    plain = await kit.service.start_run(ctx, start_request(key="u-2"))
    assert marked.untrusted_input_seen is True and plain.untrusted_input_seen is False
    events = await kit.service.read_events(ctx, marked.id, None, 50)
    assert [(e.type, e.payload) for e in events.items] == [
        (
            "run.run.queued",
            {
                "kind": "agent",
                "definition": {"kind": "agent", "id": AGENT_ID, "version": 1},
                "test": False,
            },
        ),
        ("run.input.marked_untrusted", {"source": "run_input"}),
    ]
    plain_events = await kit.service.read_events(ctx, plain.id, None, 50)
    assert [e.type for e in plain_events.items] == ["run.run.queued"]


async def test_a_replay_while_its_run_is_in_flight_returns_the_run_not_busy(
    app_engine, worker_engine, rows: Rows
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = kit_with_memory(app_engine, worker_engine)
    run = await ask(kit, ctx, "hi", key="inflight-1")
    await claim(kit, run)
    again = await ask(kit, ctx, "hi", key="inflight-1")
    assert again.id == run.id and again.status == "running"


# --- the public header ----------------------------------------------------------------------------


async def test_the_header_is_optional_and_a_start_without_it_is_not_deduplicated(
    app_engine, worker_engine, rows: Rows, su: psycopg.Connection
) -> None:
    from tests.contract.harnesses import HttpHarness

    caller = rows.credential("session")
    kit = kit_with_memory(app_engine, worker_engine)
    http = HttpHarness(app_engine, kit.service, rows, su)
    first = await http.start_run(caller, key=None)
    second = await http.start_run(caller, key=None)
    assert first.id != second.id


@pytest.mark.parametrize("key", ["", "has space", "x" * 201, "a/b"])
async def test_a_malformed_header_is_a_validation_error(
    app_engine, worker_engine, rows: Rows, su: psycopg.Connection, key: str
) -> None:
    from tests.contract.harnesses import HttpHarness

    caller = rows.credential("session")
    kit = kit_with_memory(app_engine, worker_engine)
    http = HttpHarness(app_engine, kit.service, rows, su)
    with pytest.raises(ApiError) as raised:
        await http.start_run(caller, key=key)
    assert (raised.value.code, raised.value.status) == ("request.validation", 400)
    assert run_count(su) == 0


# --- keys from before 0003 --------------------------------------------------------------------


async def test_a_retry_across_the_deploy_replays_the_run_its_key_made_before_0003(
    app_engine, worker_engine, rows: Rows, su: psycopg.Connection
) -> None:
    """0003 carries the last 24 hours of ``runs.idempotency_key`` into ``run_idempotency`` as
    legacy rows (no digest). A start sent before the deploy -- here with a ``thread_key``, which
    the old start accepted and did not store -- retried after it with the identical body gets its
    original run back: a legacy row matches on the key alone."""
    import importlib
    import uuid

    import sqlalchemy as sa
    from oaf_kernel.ids import from_uuid

    from tests.dbfixtures import DATABASE_URL

    migration = importlib.import_module(
        "oaf_orchestrator.migrations.versions.0003_run_threads_and_idempotency"
    )
    caller = rows.credential("session")
    ctx = caller.context()
    request = start_request(
        key="legacy-1", version=MEMORY, thread_key="chat-1", message="from before the deploy"
    )

    def legacy_run(run: uuid.UUID, key: str, age: str) -> None:
        # A run exactly as a pre-0003 start wrote it: its key on the row, its input, and nothing
        # of the thread_key it was sent with.
        su.execute(
            "INSERT INTO m09_orchestrator.runs (tenant_id, id, kind, definition_kind, "
            " definition_id, definition_version, status, root_run_id, started_by_kind, "
            " started_by_id, max_run_time_s, input, idempotency_key, queued_at) "
            "VALUES (%s, %s, 'agent', 'agent', %s, %s, 'queued', %s, %s, %s, 600, %s, %s, "
            " now() - CAST(%s AS interval))",
            (
                to_uuid(ctx.tenant_id, "ten"),
                run,
                AGENT_ID,
                MEMORY,
                run,
                ctx.actor.kind,
                ctx.actor.id,
                json.dumps(request.input),
                key,
                age,
            ),
        )

    recent, old = uuid.uuid4(), uuid.uuid4()
    legacy_run(recent, "legacy-1", "2 hours")
    legacy_run(old, "legacy-old", "30 hours")
    assert DATABASE_URL is not None
    owner = sa.create_engine(DATABASE_URL.replace("postgresql://", "postgresql+psycopg://"))
    try:
        with owner.begin() as conn:
            assert migration.backfill_keys(conn) == 1
            assert migration.backfill_keys(conn) == 1  # again: the held key is left alone
    finally:
        owner.dispose()
    held = su.execute("SELECT key, body_digest FROM m09_orchestrator.run_idempotency").fetchall()
    assert held == [("legacy-1", None)]
    forced = su.execute(
        "SELECT relname, relforcerowsecurity FROM pg_class c JOIN pg_namespace n "
        "ON n.oid = c.relnamespace WHERE n.nspname = 'm09_orchestrator' "
        "AND relname IN ('runs', 'run_idempotency') ORDER BY relname"
    ).fetchall()
    assert forced == [("run_idempotency", True), ("runs", True)]

    kit = kit_with_memory(app_engine, worker_engine)
    again = await kit.service.start_run(ctx, request)
    assert again.id == from_uuid(recent, "run")
    assert "open_thread" not in kit.log.operations()  # replayed at the key, before the thread
    assert run_count(su) == 2
    # The key of a run older than 24 hours was not carried over: it is free.
    fresh = await kit.service.start_run(ctx, start_request(key="legacy-old"))
    assert fresh.id != from_uuid(old, "run")


async def test_a_succeeded_run_without_answer_text_appends_nothing(
    app_engine, worker_engine, rows: Rows, su: psycopg.Connection
) -> None:
    caller = rows.credential("session")
    ctx = caller.context()
    kit = kit_with_memory(app_engine, worker_engine)
    first = await ask(kit, ctx, "Open a pull request", key="noanswer-1")
    active = await claim(kit, first)
    await kit.service.append_events(
        active.ctx,
        active.run_id,
        active.claim.fencing,
        [
            RunEventIn(type="run.output.produced", payload={"data": {"pull_request": 7}}),
            RunEventIn(type="run.engine.finished", payload={}),
        ],
    )
    await kit.worker.drive(active)
    assert (await kit.service.get_run(ctx, first.id)).status == "succeeded"
    assert "append_turns" not in kit.log.operations()
    assert pending(su, first.id) is False
    assert first.thread_id is not None and turns(kit, ctx, first.thread_id) == []
    second = await ask(kit, ctx, "And now?", key="noanswer-2")
    await claim(kit, second)
    assert spec_conversation(kit) is None
