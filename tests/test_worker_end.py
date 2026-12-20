# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The worker's lease and run end, with the database replaced by the statements it sends.

Three properties that are about **what the worker does around** the database rather than what the
database does, so they are tested here with no database at all, and run on every machine:

* the lease is renewed from the claim on, so a slow ``start_box`` does not lose the run;
* a claim that is no longer the run's still stops its own box and revokes its own credential;
* every step of the run end is attempted, whatever the step before it did.

The worker module's four database doors (``claim_run``, ``renew_run_lease_within``,
``scoped_transaction``, ``insert_events``) are replaced with recorders. ``_FakeConnection`` answers
each of the worker's own statements by identity, so a statement the worker did not used to send
fails the test rather than being answered by accident.
"""

import asyncio
import json
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from oaf_kernel.contracts.m06_agents import FrozenAgent
from oaf_kernel.contracts.m18_files import FileMeta, OwnerRef
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id
from oaf_kernel.internal import call_deadline
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator import threads as threads_module
from oaf_orchestrator.engine import worker as worker_module
from oaf_orchestrator.engine.claim import Claim
from oaf_orchestrator.engine.worker import ActiveRun, RunWorker
from oaf_orchestrator.ledger import store as ledger_store
from oaf_orchestrator.long_lived import input_steps as input_steps_module
from oaf_orchestrator.pending import store as pending_store
from tests.fakes import (
    CallLog,
    RecordingIdentity,
    RecordingProviders,
    RecordingRunner,
    RecordingTools,
    StubAgents,
    descriptor,
    fake_runner,
    frozen_agent,
    git_agent,
)
from tests.support import TENANT_A, context, sha256

AGENT_ID = "agt_00000000000000000000000000000001"


@dataclass
class _Database:
    """What the faked database answers, and what the worker sent it."""

    fencing: int = 1
    #: Rows the ``running`` and terminal updates match: 0 is a claim that is no longer the run's.
    running_rows: int = 1
    #: Raise from the ``running`` update, as a database that failed after ``start_box`` would.
    running_fails: bool = False
    terminal_rows: int = 1
    #: The run's generation as ``_end`` reads it back after a terminal update that matched nothing.
    current_fencing: int = 1
    #: The run's status as ``_end`` reads it back with that generation: ``queued`` is a run the
    #: reaper or a requeue put back, which no claim holds (oaf-orchestrator#57).
    current_status: str = "running"
    renewals: int = 0
    events: list[str] = field(default_factory=list)
    #: The run's thread (slices 3 and 4), ``None`` for a run without one, and the turns it stored.
    thread_id: str | None = None
    conversation: list[dict[str, str]] = field(default_factory=list)
    #: The thread statements the worker sent, in order: ``lock``, ``terminal``, ``clear``.
    thread_statements: list[str] = field(default_factory=list)
    #: How long ago the run started, and whether the database's clock reads it past its limit.
    spent_s: float = 0.0
    past_run_time: bool = False
    #: The same verdict read again just before ``start_box`` (``_PAST_LIMIT``); ``None`` reads it
    #: as ``past_run_time`` -- a limit that passes while the spec is built sets it apart.
    past_run_time_at_start: bool | None = None
    #: The box the run's last ``run.run.started`` named (an earlier claim's, on a reclaim).
    last_box: str | None = None
    #: The run's stored ``run.llm_call.started`` events (oaf-kernel#179), and whether reading that
    #: count fails, as a database lost at that moment would.
    model_calls: int = 0
    model_calls_fail: bool = False
    #: How many times the count was read.
    model_call_reads: int = 0
    #: The output the terminal update wrote, decoded (``None`` when it wrote none).
    terminal_output: dict[str, Any] | None = None
    #: Whether a site was refused in the run (``_SITE_REFUSED``, OpenAgenticFramework#180).
    site_refused: bool = False


class _FakeConnection:
    def __init__(self, db: _Database) -> None:
        self.db = db

    async def execute(self, statement: Any, params: dict[str, Any]) -> Any:
        if statement is worker_module._PINS:
            return SimpleNamespace(
                one=lambda: SimpleNamespace(
                    definition_kind="agent",
                    definition_id=AGENT_ID,
                    definition_version=1,
                    test_snapshot_id=None,
                    engine_id="minimal",
                    engine_version="1",
                    max_run_time_s=600,
                    status="starting",
                    status_reason=None,
                    box_id=None,
                    started_at=datetime.now(UTC) - timedelta(seconds=self.db.spent_s),
                    input={"message": "What is two plus two?"},
                    untrusted_input_seen=False,
                    thread_id=self.db.thread_id,
                    conversation=self.db.conversation,
                    parent_deadline=None,
                    past_parent_deadline=False,
                    past_run_time=self.db.past_run_time,
                    max_attempts=1,
                    long_lived=False,
                    test=False,
                    workspace_snapshot_file_id=None,
                    workspace_snapshot_digest=None,
                    max_spend=None,
                    release_generation=None,
                    web_access=None,
                )
            )
        if statement is worker_module._PAST_LIMIT:
            at_start = self.db.past_run_time_at_start
            return SimpleNamespace(
                one=lambda: SimpleNamespace(
                    past_parent_deadline=False,
                    past_run_time=self.db.past_run_time if at_start is None else at_start,
                )
            )
        if statement is input_steps_module._INPUT_STEPS:
            # oaf-runner#94: a one-shot run has no current input, so its count is run-wide.
            self.db.model_call_reads += 1
            if self.db.model_calls_fail:
                raise RuntimeError("database connection lost")
            row = SimpleNamespace(
                input_seq=None, started_at=None, run_calls=self.db.model_calls, input_calls=0
            )
            return SimpleNamespace(one=lambda: row)
        if statement is worker_module._SITE_REFUSED:
            return SimpleNamespace(scalar_one_or_none=lambda: self.db.site_refused)
        if statement is worker_module._LAST_BOX:
            return SimpleNamespace(scalar_one_or_none=lambda: self.db.last_box)
        if statement is worker_module._THREAD_OF:
            row = SimpleNamespace(
                thread_id=self.db.thread_id, input={"message": "What is two plus two?"}
            )
            return SimpleNamespace(one_or_none=lambda: row)
        if statement is threads_module._ENSURE_LOCK_ROW:
            return SimpleNamespace(rowcount=1)
        if statement is threads_module._LOCK:
            self.db.thread_statements.append("lock")
            row = SimpleNamespace(thread_id=params["thread"])
            return SimpleNamespace(one_or_none=lambda: row)
        if statement is threads_module._CLEAR:
            self.db.thread_statements.append("clear")
            return SimpleNamespace(rowcount=1)
        if statement is worker_module._RUNNING:
            if self.db.running_fails:
                raise RuntimeError("database connection lost")
            return SimpleNamespace(rowcount=self.db.running_rows)
        if statement is worker_module._TERMINAL:
            self.db.thread_statements.append("terminal")
            written = params.get("output")
            self.db.terminal_output = None if written is None else json.loads(written)
            return SimpleNamespace(rowcount=self.db.terminal_rows)
        if statement is worker_module._FENCING:
            # Read after a terminal update that matched nothing (the claim is no longer the run's),
            # and again just before the broker revocation: while the terminal update matched, the
            # run is still at the claim's own generation.
            current = self.db.current_fencing if self.db.terminal_rows == 0 else self.db.fencing
            row = SimpleNamespace(fencing=current)
            return SimpleNamespace(one_or_none=lambda: row)
        if statement is worker_module._STATUS_AT:
            current = self.db.current_fencing if self.db.terminal_rows == 0 else self.db.fencing
            row = SimpleNamespace(fencing=current, status=self.db.current_status)
            return SimpleNamespace(one_or_none=lambda: row)
        if statement is pending_store._CANCEL_OPEN:
            # The terminal transaction cancels the run's open action; these runs hold none.
            return SimpleNamespace(all=lambda: [])
        if statement is ledger_store._MARK_LOST:
            # The claim marks an earlier claim's intents unknown; these runs made no call.
            return SimpleNamespace(all=lambda: [])
        raise AssertionError(f"unexpected statement: {statement}")


@pytest.fixture
def db(monkeypatch: pytest.MonkeyPatch) -> _Database:
    database = _Database()

    async def claim_run(_engine: Any) -> Claim:
        return Claim(
            run_id=new_id("run"),
            tenant_id=TENANT_A,
            fencing=database.fencing,
            attempt=1,
            lease_expires_at=datetime.now(UTC) + timedelta(seconds=30),
            run_token=SecretStr("a-run-token"),
            run_token_hash=SecretStr(sha256("a-run-token")),
        )

    async def renew_run_lease_within(
        _engine: Any, _run_id: str, _fencing: int, _timeout_s: float
    ) -> float:
        database.renewals += 1
        return 30.0

    @asynccontextmanager
    async def scoped_transaction(_engine: Any, _ctx: Any) -> AsyncIterator[_FakeConnection]:
        yield _FakeConnection(database)

    async def insert_events(_conn: Any, _tenant: str, _run: str, events: Any, _actor: Any) -> None:
        database.events.extend(event.type for event in events)

    monkeypatch.setattr(worker_module, "claim_run", claim_run)
    monkeypatch.setattr(worker_module, "renew_run_lease_within", renew_run_lease_within)
    monkeypatch.setattr(worker_module, "scoped_transaction", scoped_transaction)
    monkeypatch.setattr(worker_module, "insert_events", insert_events)
    return database


class _FailingRunner(RecordingRunner):
    async def stop_box(self, ctx: Any, box_id: str, reason: str) -> None:
        self.log.add("m10", "stop_box", box_id)
        raise ApiError("platform.unavailable", status=503)


class _FailingIdentity(RecordingIdentity):
    async def revoke_broker_tokens(self, ctx: Any, run_id: str) -> None:
        self.log.add("m01", "revoke_broker_tokens", run_id)
        raise RuntimeError("broker cache unreachable")


def build(
    *,
    runner_class: type[RecordingRunner] = RecordingRunner,
    identity_class: type[RecordingIdentity] = RecordingIdentity,
    renew_every_s: float = 10.0,
    frozen: FrozenAgent | None = None,
    tools: RecordingTools | None = None,
    threads: "_Threads | None" = None,
    now: Any = None,
    start_outage_s: float = 300.0,
    files: "_Files | None" = None,
    file_refs_bound_s: float = 10.0,
) -> tuple[RunWorker, CallLog, RecordingRunner]:
    log = CallLog()
    agents = StubAgents(log=log)
    agents.publish(AGENT_ID, 1, frozen or frozen_agent())
    if tools is None:
        tools = RecordingTools(bind_all=True)
    tools.log = log
    runner = runner_class(runner=fake_runner(), log=log)
    worker = RunWorker(
        engine=cast(AsyncEngine, None),
        identity=identity_class(log=log),
        agents=agents,
        providers=RecordingProviders(log=log),
        tools=tools,
        runner=runner,
        descriptors=(descriptor(),),
        poll_s=0.001,
        renew_every_s=renew_every_s,
        threads=threads,
        now=now,
        start_outage_s=start_outage_s,
        start_retry_first_s=0.001,
        start_retry_longest_s=0.002,
        files=files,
        file_refs_bound_s=file_refs_bound_s,
    )
    if threads is not None:
        threads.log = log
    if files is not None:
        files.log = log
    return worker, log, runner


async def test_the_lease_is_renewed_while_the_box_is_starting(db: _Database) -> None:
    """The heartbeat starts at the claim, not after ``start_box`` returns.

    The claim leases the run for 30 seconds; an image pull on an engine's first use can take
    longer. ``start_box`` is held open here and the renewals are counted while it is: without a
    heartbeat from the claim on, there are none, the lease runs out mid-start, the reaper fails
    the run and the sweeper destroys the box the worker is still starting.
    """
    worker, log, runner = build(renew_every_s=0.01)
    runner.gate = asyncio.Event()
    starting = asyncio.create_task(worker.claim_and_start())
    for _ in range(200):  # bounded: start_box is reached or the test fails below
        await asyncio.sleep(0.01)
        if "start_box" in log.operations():
            break
    assert "start_box" in log.operations()
    for _ in range(200):  # bounded: two renewals while start_box is held, or the assert fails
        if db.renewals >= 2:
            break
        await asyncio.sleep(0.01)
    assert db.renewals >= 2, "the lease was not renewed while start_box was running"
    assert not starting.done()
    runner.gate.set()
    active = await starting
    assert active is not None and active.verdict is None
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)
    assert active.heartbeat is None, "the heartbeat outlived the run's end"


async def test_a_claim_lost_during_start_stops_its_own_box_and_revokes_its_own_credential(
    db: _Database,
) -> None:
    """Superseded between the claim and ``running``: nothing is written, and nothing is stranded.

    The box was started with this claim's generation and the credential was minted for this claim
    alone, so both are this worker's to clean up -- and nobody else will. The broker tokens are
    left alone: they are revoked by run id, and the run now belongs to a newer claim.
    """
    db.running_rows = 0
    db.terminal_rows = 0
    db.current_fencing = db.fencing + 1
    worker, log, _runner = build()
    active = await worker.claim_and_start()
    assert active is not None and active.verdict == ("failed", "superseded", None)
    assert active.box_id is not None
    await worker.drive(active)

    assert db.events == [], "a superseded worker wrote to the run"
    assert log.after("start_box") == ["stop_box", "revoke_run_credential"]
    assert log.calls[log.operations().index("stop_box")][2] == active.box_id


async def test_a_run_ended_by_someone_else_at_this_generation_still_revokes_broker_tokens(
    db: _Database,
) -> None:
    """The other side of the test above: the run is terminal, but still at this claim's generation.

    That is the reaper failing the run ``box_lost`` while this worker was slow. No newer claim
    holds the run, so its broker tokens are this claim's and are revoked with the rest.
    """
    db.terminal_rows = 0
    worker, log, _runner = build()
    active = await worker.claim_and_start()
    assert active is not None
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)

    assert db.events == ["run.run.started"]
    assert log.after("start_box") == ["stop_box", "revoke_broker_tokens", "revoke_run_credential"]


async def test_revocation_happens_when_stop_box_fails(db: _Database) -> None:
    """A ``stop_box`` that fails does not skip the revocations, and the order is kept.

    The run's terminal state is already committed when ``stop_box`` is called, so nothing would
    come back for the credential: an exception that skipped the next two steps would leave it live
    to its horizon, and would end the worker process too. The failure is logged, not raised.
    """
    worker, log, _runner = build(runner_class=_FailingRunner)
    active = await worker.claim_and_start()
    assert active is not None
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)

    assert db.events == ["run.run.started", "run.run.succeeded"]
    assert log.after("start_box") == ["stop_box", "revoke_broker_tokens", "revoke_run_credential"]


async def test_the_run_credential_is_revoked_when_the_broker_revocation_fails(
    db: _Database,
) -> None:
    """The same shape one step down: the run credential goes last, but it always goes."""
    worker, log, _runner = build(identity_class=_FailingIdentity)
    active = await worker.claim_and_start()
    assert active is not None
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)

    assert log.after("start_box") == ["stop_box", "revoke_broker_tokens", "revoke_run_credential"]


async def test_a_claim_past_the_runs_time_limit_starts_no_box(db: _Database) -> None:
    """Issue 56: reclaimed after its limit passed in downtime (read on the database's clock). No
    box is started; the run ends ``timed_out`` naming ``max_run_time`` through the run-end order,
    stopping the earlier claim's box before the revocations."""
    db.spent_s, db.past_run_time, db.last_box = 601, True, "box_earlier"
    worker, log, _runner = build()
    active = await worker.claim_and_start()
    assert active is not None
    assert active.verdict == ("timed_out", "max_run_time", "max_run_time")
    await worker.drive(active)

    assert "start_box" not in log.operations()
    assert db.events == ["run.run.timed_out"]
    assert log.operations()[-3:] == ["stop_box", "revoke_broker_tokens", "revoke_run_credential"]
    assert log.calls[log.operations().index("stop_box")][2] == "box_earlier"


def _skewed(seconds: float) -> Any:
    """A worker clock ``seconds`` ahead of the real one (behind, when negative)."""
    return lambda: datetime.now(UTC) + timedelta(seconds=seconds)


async def test_a_lagging_worker_clock_starts_no_box_after_the_limit(db: _Database) -> None:
    """Review P1 on issue 56: the limit passes while the spec is built. The database's clock reads
    it past just before ``start_box``; a worker whose clock lags an hour behind still starts no
    box, and the run end stops the earlier claim's box (the one a timeout at the claim stops)."""
    db.spent_s, db.past_run_time, db.past_run_time_at_start = 599, False, True
    db.last_box = "box_earlier"
    worker, log, _runner = build(now=_skewed(-3600))
    active = await worker.claim_and_start()
    assert active is not None
    assert active.verdict == ("timed_out", "max_run_time", "max_run_time")
    await worker.drive(active)

    assert "start_box" not in log.operations()
    assert db.events == ["run.run.timed_out"]
    assert log.operations()[-3:] == ["stop_box", "revoke_broker_tokens", "revoke_run_credential"]
    assert log.calls[log.operations().index("stop_box")][2] == "box_earlier"


async def test_a_fast_worker_clock_does_not_time_out_a_run_inside_its_limit(
    db: _Database,
) -> None:
    """The other direction: the database's clock reads the run inside its limit at the claim and
    before ``start_box``. A worker whose clock runs an hour ahead starts the box anyway."""
    db.spent_s = 1
    worker, log, _runner = build(now=_skewed(3600))
    active = await worker.claim_and_start()
    assert active is not None and active.verdict is None
    assert "start_box" in log.operations()
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)


async def test_a_claim_inside_the_runs_time_limit_starts_its_box(db: _Database) -> None:
    """The negative control: a run with time left is started as before."""
    db.spent_s = 599
    worker, log, _runner = build()
    active = await worker.claim_and_start()
    assert active is not None and active.verdict is None
    assert "start_box" in log.operations()
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)


async def test_the_box_carries_the_model_calls_the_run_already_made(db: _Database) -> None:
    """oaf-kernel#179: an agent box carries M9's count of the run's ``run.llm_call.started``
    events, read under the starting claim, so M10's broker counts ``max_steps`` per run."""
    db.model_calls = 7
    worker, log, runner = build()
    active = await worker.claim_and_start()
    assert active is not None and active.verdict is None
    [spec] = runner.specs
    assert spec.engine_spec is not None and spec.model_calls_used == 7
    assert db.model_call_reads == 1
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)


async def test_a_count_that_cannot_be_read_starts_no_box(db: _Database) -> None:
    """oaf-kernel#179: if M9 cannot count, it does not start the box. The start fails, through
    the run-end order (the credential is still revoked); it is never a box counted from zero."""
    db.model_calls_fail = True
    worker, log, runner = build()
    active = await worker.claim_and_start()
    assert active is not None and active.verdict is not None
    assert active.verdict[0] == "failed"
    assert "start_box" not in log.operations() and runner.specs == []
    await worker.drive(active)
    assert "revoke_run_credential" in log.operations()


async def test_every_mutating_call_is_keyed_by_the_run_its_generation_and_the_step(
    db: _Database,
) -> None:
    """Each of the box and run-end calls goes out under its own key, derived from durable state.

    The kernel's client refuses a mutating call with no key bound, and the recording fakes do the
    same, so a call site that bound none would be missing from the log. The generation is in every
    key: the same step of a later claim of the run is a different call, never a replay.
    """
    db.fencing = 4
    worker, log, _runner = build()
    active = await worker.claim_and_start()
    assert active is not None
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)

    run_id = active.run_id
    assert log.keys == [
        ("start_box", f"{run_id}:4:start_box"),
        ("stop_box", f"{run_id}:4:stop_box"),
        ("revoke_broker_tokens", f"{run_id}:4:revoke_broker_tokens"),
        ("revoke_run_credential", f"{run_id}:4:revoke_run_credential"),
    ]


async def test_the_box_is_started_with_the_runs_stored_input_and_m04s_protocol(
    db: _Database,
) -> None:
    worker, _log, runner = build()
    active = await worker.claim_and_start()
    assert active is not None
    (spec,) = runner.specs
    document = spec.engine_spec_document().decode()
    assert '"task_input":{"message":"What is two plus two?"}' in document
    assert '"protocol":"openai_chat"' in document
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)


async def test_a_transport_failure_at_the_start_that_outlasts_the_bound_fails_the_run(
    db: _Database,
) -> None:
    """oaf-api unreachable for longer than ``start_outage_s``: the run fails with the platform's
    code instead of the exception ending the worker process, and its credential is still revoked.
    It was tried more than once first (#154), so a run is not failed by the first refused
    connection of an outage."""
    tries: list[int] = []

    class _Unreachable(StubAgents):
        async def get_frozen(self, ctx: Any, ref: Any) -> Any:
            tries.append(1)
            raise httpx.ConnectError("api-internal unreachable")

    worker, log, _runner = build(start_outage_s=0.05)
    worker._agents = _Unreachable(log=log)
    active = await worker.claim_and_start()
    assert active is not None and active.verdict == ("failed", "platform.unavailable", None)
    assert len(tries) > 1
    await worker.drive(active)
    assert "start_box" not in log.operations()
    assert log.operations()[-2:] == ["revoke_broker_tokens", "revoke_run_credential"]


async def test_a_run_claimed_while_api_internal_restarts_starts_once_it_is_back(
    db: _Database,
) -> None:
    """oaf-orchestrator#154, measured on the LAN tester: a run queued while ``api-internal`` was
    recreated was claimed in those seconds and failed ``platform.unavailable``. The listener
    refuses the connection twice, then answers: the run gets its box and is not ended, and the
    box is started once, under this claim's key."""
    refusals = [httpx.ConnectError("api-internal restarting"), httpx.ReadError("closed")]

    class _Restarting(StubAgents):
        async def get_frozen(self, ctx: Any, ref: Any) -> Any:
            if refusals:
                raise refusals.pop(0)
            return await super().get_frozen(ctx, ref)

    worker, log, runner = build()
    agents = _Restarting(log=log)
    agents.publish(AGENT_ID, 1, frozen_agent())
    worker._agents = agents
    active = await asyncio.wait_for(worker.claim_and_start(), timeout=10)
    assert active is not None
    assert not refusals, "both refusals were met"
    assert active.verdict is None and not active.start_unreachable
    assert active.box_id is not None and len(runner.specs) == 1
    assert [k for op, k in log.keys if op == "start_box"] == [f"{active.run_id}:1:start_box"]
    assert "revoke_run_credential" not in log.operations()
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)


async def test_a_refusal_at_the_start_is_not_tried_again(db: _Database) -> None:
    """Only a transport failure is waited out. A refusal is an answer -- here M06 saying the agent
    is not published -- and trying it again for five minutes would only delay the same end."""
    tries: list[int] = []

    class _Refusing(StubAgents):
        async def get_frozen(self, ctx: Any, ref: Any) -> Any:
            tries.append(1)
            raise ApiError("agent.not_published", status=409)

    worker, log, _runner = build()
    worker._agents = _Refusing(log=log)
    active = await worker.claim_and_start()
    assert active is not None and active.verdict == ("failed", "agent.not_published", None)
    assert tries == [1]
    await worker.drive(active)


async def test_a_claim_lost_while_waiting_out_an_outage_is_not_started(db: _Database) -> None:
    """The heartbeat finds the claim gone while the start waits for the listener: the start stops
    trying, no box is started for a run that is no longer this worker's, and the verdict the last
    try left is what the run end -- fenced on the claim -- is given. Without the check the start
    would go on trying until the bound, here five minutes."""
    claimed: list[ActiveRun] = []
    tries: list[int] = []

    class _Unreachable(StubAgents):
        async def get_frozen(self, ctx: Any, ref: Any) -> Any:
            tries.append(1)
            if len(tries) == 2:
                # What the heartbeat does when a renewal is not confirmed (``_abandon_claim``).
                claimed[0].abandoned = True
            raise httpx.ConnectError("api-internal unreachable")

    worker, log, runner = build()
    worker._agents = _Unreachable(log=log)
    original = worker._start

    async def capture(active: ActiveRun) -> ActiveRun:
        if not claimed:
            claimed.append(active)
        return await original(active)

    worker._start = capture  # type: ignore[method-assign]
    active = await asyncio.wait_for(worker.claim_and_start(), timeout=10)
    assert active is not None and active.abandoned, "the heartbeat's report survived the retry"
    # Abandoned is "not certainly ours": no verdict, so ``drive`` writes nothing and the reaper
    # decides once the lease lapses -- as for any other uncertain claim.
    assert active.verdict is None
    assert tries == [1, 1]
    assert runner.specs == [] and "start_box" not in log.operations()


async def test_the_lease_is_renewed_while_the_start_waits_out_an_outage(db: _Database) -> None:
    """The heartbeat must keep the claim through the waits between tries. A failed try that set
    its verdict before sleeping made ``_stopped`` true, the heartbeat woke inside the sleep and
    returned, and the start that then succeeded ran its box on a lease nobody renewed -- the reaper
    would requeue a running run. Here every wait is longer than the renewal interval."""
    refusals = [httpx.ConnectError("api-internal restarting") for _ in range(4)]

    class _Restarting(StubAgents):
        async def get_frozen(self, ctx: Any, ref: Any) -> Any:
            if refusals:
                raise refusals.pop(0)
            return await super().get_frozen(ctx, ref)

    worker, log, _runner = build(renew_every_s=0.005)
    worker._start_retry_first_s = worker._start_retry_longest_s = 0.03
    agents = _Restarting(log=log)
    agents.publish(AGENT_ID, 1, frozen_agent())
    worker._agents = agents
    active = await asyncio.wait_for(worker.claim_and_start(), timeout=10)
    assert active is not None and not refusals and active.box_id is not None
    assert active.heartbeat is not None and not active.heartbeat.done(), "the heartbeat ended"
    renewed = db.renewals
    for _ in range(200):  # bounded: renewals go on after the start, or the assert below fails
        if db.renewals > renewed:
            break
        await asyncio.sleep(0.005)
    assert db.renewals > renewed and renewed >= 4
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)


async def test_start_box_is_given_a_deadline_longer_than_the_clients_default(
    db: _Database,
) -> None:
    """The internal-call client waits 30 seconds unless a deadline is bound, and an image pull can
    take longer: a box made after the worker stopped waiting is one whose id it never learns."""
    seen: list[float | None] = []

    class _Watching(RecordingRunner):
        async def start_box(self, ctx: Any, spec: Any) -> Any:
            seen.append(call_deadline.get())
            return await super().start_box(ctx, spec)

    worker, _log, _runner = build(runner_class=_Watching)
    before = time.time()
    active = await worker.claim_and_start()
    assert active is not None
    (deadline,) = seen
    assert deadline is not None and deadline - before >= 300
    assert call_deadline.get() is None, "the deadline outlived start_box"
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)


async def test_any_other_failure_at_the_start_fails_the_run_and_still_revokes(
    db: _Database,
) -> None:
    class _Broken(StubAgents):
        async def get_frozen(self, ctx: Any, ref: Any) -> Any:
            raise RuntimeError("a defect")

    worker, log, _runner = build()
    worker._agents = _Broken(log=log)
    active = await worker.claim_and_start()
    assert active is not None and active.verdict == ("failed", "platform.internal", None)
    await worker.drive(active)
    assert log.operations()[-2:] == ["revoke_broker_tokens", "revoke_run_credential"]


async def test_a_failure_recording_the_start_still_stops_the_box(db: _Database) -> None:
    """The box exists once ``start_box`` returns; a failed ``running`` write must not strand it."""
    db.running_fails = True
    worker, log, _runner = build()
    active = await worker.claim_and_start()
    assert active is not None and active.verdict == ("failed", "platform.internal", None)
    assert active.box_id is not None
    await worker.drive(active)
    assert log.after("start_box") == ["stop_box", "revoke_broker_tokens", "revoke_run_credential"]


# --- slice 2: a run bound to a repository ----------------------------------------------------


def _git_tools() -> tuple[RecordingTools, str]:
    tools = RecordingTools(bind_all=True)
    info = tools.tools.add_connection(context(), name="widgets", repository="acme/widgets")
    return tools, info.connection_id


async def test_a_git_run_reads_its_binding_as_the_run_and_starts_the_box_with_it(
    db: _Database,
) -> None:
    """The two M05 reads come after the frozen definition and before ``start_box``, made with
    the run's own credential, and the box M10 is asked for carries the binding."""
    tools, cid = _git_tools()
    seen: list[str] = []
    real_get = tools.get_connection

    async def watching(ctx: Any, connection_id: str) -> Any:
        seen.append(ctx.credential)
        return await real_get(ctx, connection_id)

    tools.get_connection = watching  # type: ignore[method-assign]
    worker, log, runner = build(frozen=git_agent(cid), tools=tools)
    active = await worker.claim_and_start()
    assert active is not None and active.verdict is None
    names = log.operations()
    assert names.index("get_frozen") < names.index("get_connection")
    assert names.index("route_specs") < names.index("start_box")
    assert seen == ["run"]
    (spec,) = runner.specs
    assert [b.route for b in spec.routes if b.connection_id] == [
        f"{cid}.github_api",
        f"{cid}.github_git",
    ]
    assert spec.limits.workspace_mb == 512
    branch = '"branch":"oaf/run-' + active.run_id.partition("_")[2] + '"'
    assert branch in spec.engine_spec_document().decode()
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)


async def test_a_git_setting_on_an_unbound_connection_fails_the_run_before_any_box(
    db: _Database,
) -> None:
    tools, cid = _git_tools()
    worker, log, _runner = build(frozen=git_agent(cid, bound=frozenset()), tools=tools)
    active = await worker.claim_and_start()
    assert active is not None and active.verdict == ("failed", "engine_spec_invalid", None)
    await worker.drive(active)
    assert "start_box" not in log.operations()
    assert "route_specs" not in log.operations()
    assert log.operations()[-2:] == ["revoke_broker_tokens", "revoke_run_credential"]


async def test_m05s_refusal_fails_the_run_with_its_code(db: _Database) -> None:
    tools, cid = _git_tools()
    tools.bind_all = False  # the run's recorded scope does not hold the connection
    worker, log, _runner = build(frozen=git_agent(cid), tools=tools)
    active = await worker.claim_and_start()
    assert active is not None and active.verdict == ("failed", "auth.forbidden", None)
    await worker.drive(active)
    assert "start_box" not in log.operations()


# --- slices 3 and 4: a run with a thread ----------------------------------------------------------

THREAD_ID = "thr_00000000000000000000000000000001"


@dataclass
class _Threads:
    """M06's ``append_turns`` as the run end calls it: recorded, keyed, and optionally failing."""

    log: CallLog = field(default_factory=CallLog)
    fail: bool = False
    appended: list[tuple[str, str, list[tuple[str, str]], str]] = field(default_factory=list)

    async def open_thread(self, ctx: Any, agent_id: str, thread_key: str) -> str:
        raise AssertionError("the worker never opens a thread")

    async def load_conversation(self, ctx: Any, thread_id: str) -> list[Any]:
        raise AssertionError("the worker never loads a thread")

    async def append_turns(self, ctx: Any, thread_id: str, run_id: str, turns: list[Any]) -> None:
        self.log.add("m06", "append_turns", run_id)
        self.log.mutating("append_turns")
        if self.fail:
            raise ApiError("platform.unavailable", status=503)
        pair = [(turn.role, turn.text) for turn in turns]
        self.appended.append((thread_id, run_id, pair, ctx.credential))


async def _drive_to(worker: RunWorker, verdict: Any, output: Any = None) -> ActiveRun:
    active = await worker.claim_and_start()
    assert active is not None and active.verdict is None
    active.output = output
    active.verdict = verdict
    await worker.drive(active)
    return active


async def test_a_succeeded_run_with_a_thread_appends_after_the_box_and_before_the_revocations(
    db: _Database,
) -> None:
    db.thread_id, db.fencing = THREAD_ID, 4
    threads = _Threads()
    worker, log, _runner = build(threads=threads)
    active = await _drive_to(worker, ("succeeded", None, None), {"answer": "Four."})

    # The lock is taken before the terminal write, and the flag is cleared only after the append.
    assert db.thread_statements == ["lock", "terminal", "clear"]
    ops = log.operations()
    assert ops.index("stop_box") < ops.index("append_turns") < ops.index("revoke_broker_tokens")
    assert threads.appended == [
        (
            THREAD_ID,
            active.run_id,
            [("user", "What is two plus two?"), ("assistant", "Four.")],
            "run",  # the run's own credential, never the starter's
        )
    ]
    assert ("append_turns", f"{active.run_id}:4:append_turns") in log.keys


@pytest.mark.parametrize(
    "verdict",
    [
        ("failed", "engine.gave_up", None),
        ("timed_out", "max_run_time", "max_run_time"),
        ("cancelled", None, None),
    ],
)
async def test_a_run_that_did_not_succeed_takes_the_lock_and_appends_nothing(
    db: _Database, verdict: Any
) -> None:
    db.thread_id = THREAD_ID
    threads = _Threads()
    worker, log, _runner = build(threads=threads)
    await _drive_to(worker, verdict, {"answer": "partial"})
    assert db.thread_statements == ["lock", "terminal"]
    assert "append_turns" not in log.operations()
    assert threads.appended == []


@pytest.mark.parametrize("output", [None, {"answer": ""}, {"data": {"pull_request": 7}}])
async def test_a_succeeded_run_without_answer_text_appends_nothing_and_clears_its_flag(
    db: _Database, output: Any
) -> None:
    db.thread_id = THREAD_ID
    threads = _Threads()
    worker, log, _runner = build(threads=threads)
    await _drive_to(worker, ("succeeded", None, None), output)
    assert "append_turns" not in log.operations()
    assert threads.appended == []
    assert db.thread_statements == ["lock", "terminal", "clear"]


async def test_a_failed_append_leaves_the_flag_and_still_revokes(db: _Database) -> None:
    db.thread_id = THREAD_ID
    worker, log, _runner = build(threads=_Threads(fail=True))
    await _drive_to(worker, ("succeeded", None, None), {"answer": "Four."})
    assert db.thread_statements == ["lock", "terminal"]  # no clear: the next start flushes
    assert log.after("append_turns") == ["revoke_broker_tokens", "revoke_run_credential"]


async def test_a_run_without_a_thread_touches_no_thread(db: _Database) -> None:
    threads = _Threads()
    worker, log, runner = build(threads=threads)
    await _drive_to(worker, ("succeeded", None, None), {"answer": "Four."})
    assert db.thread_statements == ["terminal"]
    assert "append_turns" not in log.operations()
    document = json.loads(runner.specs[-1].engine_spec_document())
    assert "memory_binding" not in document and "conversation" not in document


async def test_the_box_spec_carries_the_thread_and_the_stored_turns(db: _Database) -> None:
    db.thread_id = THREAD_ID
    db.conversation = [
        {"role": "user", "text": "My name is Ana"},
        {"role": "assistant", "text": "Hello Ana"},
    ]
    worker, _log, runner = build(threads=_Threads())
    active = await worker.claim_and_start()
    assert active is not None
    document = json.loads(runner.specs[-1].engine_spec_document())
    assert document["memory_binding"] == {"kind": "agent_thread", "thread_id": THREAD_ID}
    assert document["conversation"] == db.conversation
    active.verdict = ("failed", "test", None)
    await worker.drive(active)


async def test_a_thread_with_no_turns_yet_writes_no_conversation_key(db: _Database) -> None:
    db.thread_id = THREAD_ID
    worker, _log, runner = build(threads=_Threads())
    active = await worker.claim_and_start()
    assert active is not None
    document = json.loads(runner.specs[-1].engine_spec_document())
    assert document["memory_binding"] == {"kind": "agent_thread", "thread_id": THREAD_ID}
    assert "conversation" not in document
    active.verdict = ("failed", "test", None)
    await worker.drive(active)


@pytest.mark.parametrize(
    ("decided", "verdict"),
    [
        # A74 refused the renewal and the run does not wait at this claim: the heartbeat's own
        # verdict, which the start must keep rather than wipe with its reset.
        (
            {"suspect": True, "verdict": ("failed", "lease_lost", None)},
            ("failed", "lease_lost", None),
        ),
        # Refused and still being asked about: ended as the failed try would have ended it.
        ({"suspect": True}, ("failed", "platform.unavailable", None)),
    ],
)
async def test_what_the_heartbeat_decided_during_an_outage_ends_the_retrying(
    db: _Database, decided: dict[str, Any], verdict: tuple[str, str | None, str | None]
) -> None:
    claimed: list[ActiveRun] = []
    tries: list[int] = []

    class _Unreachable(StubAgents):
        async def get_frozen(self, ctx: Any, ref: Any) -> Any:
            tries.append(1)
            if len(tries) == 2:
                for name, value in decided.items():
                    setattr(claimed[0], name, value)
            raise httpx.ConnectError("api-internal unreachable")

    worker, log, runner = build()
    worker._agents = _Unreachable(log=log)
    original = worker._start

    async def capture(active: ActiveRun) -> ActiveRun:
        if not claimed:
            claimed.append(active)
        return await original(active)

    worker._start = capture  # type: ignore[method-assign]
    active = await asyncio.wait_for(worker.claim_and_start(), timeout=10)
    assert active is not None and active.verdict == verdict
    assert tries == [1, 1]
    assert runner.specs == [] and "start_box" not in log.operations()


class _Files:
    """M18's ``get_file`` on the internal listener: the files of the calling run, by id.

    ``kinds`` plants one answer per file id: ``missing`` is M18's ``file.not_found`` (a file
    that is not the run's own), ``pending`` a file never uploaded, ``hang`` an answer that never
    comes. Any other id is a stored file of the run."""

    def __init__(self, *, refuse: bool = False, kinds: dict[str, str] | None = None) -> None:
        self.log = CallLog()
        self.refuse = refuse
        self.kinds = kinds or {}
        self.callers: list[str] = []
        self.active: ActiveRun | None = None
        #: Whether the lease was still being renewed at each call.
        self.heartbeat_live: list[bool] = []

    async def get_file(self, ctx: Any, file_id: str) -> FileMeta:
        self.log.add("m18", "get_file", file_id)
        self.callers.append(ctx.actor.id)
        if self.active is not None:
            self.heartbeat_live.append(self.active.heartbeat is not None)
        kind = self.kinds.get(file_id, "stored")
        if self.refuse or kind == "missing":
            raise ApiError("file.not_found", status=404)
        if kind == "hang":
            await asyncio.Event().wait()
        return FileMeta(
            id=file_id,
            owner=OwnerRef(kind="run", id=ctx.actor.id),
            name=f"{file_id}.md",
            content_type="text/markdown",
            size=0 if kind == "pending" else 70_000,
            state="pending" if kind == "pending" else "stored",
            pinned=False,
            expires_at=None,
            created_at=datetime.now(UTC),
        )


def _ref(file_id: str) -> dict[str, Any]:
    return {
        "$file": file_id,
        "name": f"{file_id}.md",
        "content_type": "text/markdown",
        "size": 70000,
    }


async def _succeed_with(
    db: _Database, files: _Files, output: dict[str, Any], **options: Any
) -> tuple[Any, Any]:
    worker, log, _runner = build(files=files, **options)
    active = await worker.claim_and_start()
    assert active is not None
    files.active = active
    active.output = output
    active.verdict = ("succeeded", None, None)
    await worker.drive(active)
    return active, log


async def test_a_succeeded_run_names_its_files_as_file_refs(db: _Database) -> None:
    """OpenAgenticFramework#37: a run's output names its files by id (``file_ids``); a parent's
    agent node needs each as a ``FileRef``. The run's own credential is the only one M18 answers
    for these files, so they are looked up at its end, before that credential is revoked."""
    files = _Files()
    active, log = await _succeed_with(db, files, {"answer": "cut", "file_ids": ["fil_1", "fil_2"]})
    assert db.terminal_output == {
        "answer": "cut",
        "file_ids": ["fil_1", "fil_2"],
        "files": [
            {"$file": "fil_1", "name": "fil_1.md", "content_type": "text/markdown", "size": 70000},
            {"$file": "fil_2", "name": "fil_2.md", "content_type": "text/markdown", "size": 70000},
        ],
    }
    assert files.callers == [active.run_id, active.run_id]
    ops = log.operations()
    assert ops.index("get_file") < ops.index("revoke_run_credential")
    # Looked up while the lease is still renewed: the lookup cannot cost the run its terminal write.
    assert files.heartbeat_live == [True, True]


async def test_a_file_m18_does_not_answer_leaves_the_output_as_the_engine_wrote_it(
    db: _Database,
) -> None:
    """A lookup that fails is logged and the run still ends as it would have: the output keeps
    its ``file_ids`` and gains no ``files``, and the run end goes on to the revocations."""
    files = _Files(refuse=True)
    _active, log = await _succeed_with(db, files, {"answer": "cut", "file_ids": ["fil_1"]})
    assert db.terminal_output == {"answer": "cut", "file_ids": ["fil_1"]}
    assert "revoke_run_credential" in log.operations()


async def test_a_run_with_no_files_or_that_failed_asks_m18_nothing(db: _Database) -> None:
    files = _Files()
    await _succeed_with(db, files, {"answer": "short", "file_ids": []})
    assert files.callers == []
    worker, _log, _runner = build(files=files)
    active = await worker.claim_and_start()
    assert active is not None
    active.output = {"file_ids": ["fil_1"]}
    active.verdict = ("failed", "engine_failed", None)
    await worker.drive(active)
    assert files.callers == []


async def test_a_lookup_that_does_not_answer_still_ends_the_run(db: _Database) -> None:
    """One bound for the whole lookup: a file M18 never answers for ends the wait, the run still
    succeeds and writes its output, with the files looked up so far and no more."""
    files = _Files(kinds={"fil_2": "hang"})
    output = {"answer": "cut", "file_ids": ["fil_1", "fil_2", "fil_3"]}
    started = time.monotonic()
    _active, log = await asyncio.wait_for(
        _succeed_with(db, files, output, file_refs_bound_s=0.2), timeout=5
    )
    assert time.monotonic() - started < 5
    assert db.terminal_output == {**output, "files": [_ref("fil_1")]}
    assert "run.run.succeeded" in db.events
    assert "revoke_run_credential" in log.operations()


async def test_a_file_that_is_not_the_runs_or_not_stored_is_skipped_alone(db: _Database) -> None:
    """Each file is looked up on its own: one M18 does not answer for (``file.not_found``), or
    one never uploaded, is left out and the others keep their references."""
    files = _Files(kinds={"fil_2": "missing", "fil_3": "pending"})
    output = {"answer": "cut", "file_ids": ["fil_1", "fil_2", "fil_3", "fil_4"]}
    await _succeed_with(db, files, output)
    assert db.terminal_output == {**output, "files": [_ref("fil_1"), _ref("fil_4")]}
