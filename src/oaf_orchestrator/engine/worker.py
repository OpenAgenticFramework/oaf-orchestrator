# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The run worker: claim a run, start its box, watch it, end it in the right order.

One claim at a time, start to finish. The worker is the only thing that moves a run's state: the
box reports what happened (``appendRunEvents``), M10 reports what became of the box
(``report_box_state``), and M9 decides -- which is why ``append_events`` accepts only the
box-reportable types and a box cannot write ``run.run.succeeded`` for itself.

**The three orders this file exists to keep.**

1. **Run end** (rule 3): the terminal state **and its event**, in one transaction; then
   ``stop_box`` with the claim's run credential, so M10's broker can drain the run's in-flight
   calls while the credential that proves whose box it is still resolves; then
   ``revoke_broker_tokens``, which tells a broker cache to drop the grant; then
   ``revoke_run_credential``, last, because it is what the two calls before it were authenticated
   by. Reversing any pair either strands a box or revokes the credential the stop needed.
2. **Persist before notify** (rule 1): a state transition and its events are one transaction, with
   no ``NOTIFY``. A transition that rolls back leaves no event.
3. **Fencing** (rule 2): every write the worker makes names the generation it claimed at, and
   matches it in the ``WHERE``. A worker that has been superseded writes nothing to the run -- it
   does not discover this by being careful, it discovers it because its own update affects no row
   and because its heartbeat answers ``None``. It still cleans up what is **its own**: the box it
   started (whose spec carries this generation, so it is never the other claim's box) and the run
   credential minted for this claim alone.

**The lease is held from the claim on**, not from the box's start: ``start_box`` may pull an image,
and a lease nobody renews through that is a run the reaper fails and a box the sweeper destroys
while the worker still thinks it is starting it.

**Every step of the run end is attempted.** A ``stop_box`` that fails does not skip the
revocations, and a failed broker-token revocation does not skip the run credential's: each failure
is logged with the run and its generation, and the next step is made anyway, in the same order.

**The run end runs inside the last lease.** The claim's run credential and its broker tokens expire
with the lease (migration 0003b: A12 mints to the lease, A74 carries them forward), and ``_end``
stops the heartbeat first. So the run-end order has at least the lease less one renewal interval
(30 - 10 = 20 seconds) before the credential lapses. A run end slower than that, such as a
``stop_box`` that hangs to its call timeout, finds the revocations refused: logged, and harmless,
because the credential and tokens they would have revoked have already expired.

**A timeout destroys the box.** ``max_run_time`` is M9's limit, not the engine's (M06
``AgentLimits``: "M09 owns ``max_run_time``"), so the worker applies it itself and the box goes
through the same run-end order as a success. A run that is out of time but whose box is still
running is not a run that finished.
"""

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, fields
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from oaf_kernel.context import Actor, TenantContext
from oaf_kernel.contracts.m04_providers import ProviderRoute
from oaf_kernel.contracts.m07_engines import EngineDescriptor, get_engine, get_engine_in
from oaf_kernel.contracts.m09_orchestrator import (
    DEFAULT_RUN_TIME_S,
    DefinitionRef,
    RunEventIn,
    RunStatus,
)
from oaf_kernel.contracts.m10_runner import (
    DEFAULT_WORKSPACE_MB,
    BoxSpec,
    Limits,
    WorkspaceSnapshot,
)
from oaf_kernel.contracts.m18_files import FileRef
from oaf_kernel.db import ScopeSetupError, no_tenant_transaction, scoped_transaction
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import to_uuid
from oaf_kernel.internal import call_deadline, idempotency_key
from oaf_kernel.run_events import EventCursor
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.agent_runs.assistant import assistant_model, assistant_run_time_s
from oaf_orchestrator.agent_runs.ingestion import INGESTION_TASK, IngestionStart, ingestion_hosts
from oaf_orchestrator.agent_runs.quick_agent import read_quick_agent
from oaf_orchestrator.agent_runs.spec_builder import (
    connection_routes,
    package_pins,
    read_definition,
)
from oaf_orchestrator.clients import LoggedNotifications
from oaf_orchestrator.diagnostic.definition import (
    DIAGNOSTIC_ENGINE_ID,
    DIAGNOSTIC_ENGINE_VERSION,
    DiagnosticInput,
    with_diagnostic,
)
from oaf_orchestrator.engine.boxspec import (
    ASSISTANT_ENGINE_ID,
    BoxAddresses,
    assistant_engine,
    assistant_frozen,
    build_box_spec,
    diagnostic_box_spec,
    system_box_spec,
)
from oaf_orchestrator.engine.claim import (
    Claim,
    ExpiredRun,
    claim_expired_runs,
    claim_run,
    renew_run_lease_within,
    run_context,
)
from oaf_orchestrator.events import insert_events, read_events
from oaf_orchestrator.git_binding import GitBindingError, resolve_git_binding
from oaf_orchestrator.interpreter.graph import Graph
from oaf_orchestrator.interpreter.store import (
    UnsupportedLanguage,
    commit,
    interpreter_for,
    load_state,
    parked_on_waits,
    read_frozen,
    wake_waits,
)
from oaf_orchestrator.ledger.store import mark_lost_intents
from oaf_orchestrator.long_lived.input_steps import input_steps
from oaf_orchestrator.long_lived.pause import (
    DEFAULT_IDLE_PAUSE_S,
    idle_under_lock,
    is_idle,
    mark_closing,
    mark_paused,
    mark_snapshot_woken,
)
from oaf_orchestrator.long_lived.resume import resume_held_wait
from oaf_orchestrator.notify import send_now
from oaf_orchestrator.pending.deadlines import apply_due_deadlines
from oaf_orchestrator.pending.store import (
    RESUME_REQUESTED,
    RESUMED,
    TIMEOUT_REQUESTED,
    cancel_open_actions,
)
from oaf_orchestrator.ports import (
    Agents,
    AssistantDefinitions,
    Files,
    Identity,
    Notifications,
    Providers,
    ReleaseGenerations,
    Runner,
    Threads,
    Tools,
    Workflows,
)
from oaf_orchestrator.runs.service import (
    BEGIN_INPUT_BOUND_S,
    CANCEL_REQUESTED,
    CANCEL_REQUESTED_EVENT,
)
from oaf_orchestrator.threads import clear_pending, lock_thread, run_turns
from oaf_orchestrator.workflow_children import WorkflowChildren

__all__ = ["LEASE_S", "RENEW_EVERY_S", "ActiveRun", "RunWorker", "Verdict"]

#: How a run ended: the terminal status, the ``status_reason`` to record, and the limit it hit.
Verdict = tuple[RunStatus, str | None, str | None]

#: The limit an awaited child names when its parent timed out (``run.run.timed_out``'s ``limit``).
PARENT_LIMIT = "parent_limit"

logger = logging.getLogger("oaf_orchestrator.engine")

#: Contract M09, amended 2026-11-26 (oaf-orchestrator#147): while a run has waited this long in
#: the queue, an idle long-lived run is paused after ``PRESSURE_IDLE_S`` rather than its own period.
PRESSURE_WAIT_S = 3.0
PRESSURE_IDLE_S = 10.0
#: A30, counts only: how many runs are queued and how long the oldest has waited.
_QUEUE_DEPTH = text("SELECT depth, oldest_wait_s FROM oaf.queue_depth()")
#: M15's answer for an assistant run whose conversation ended, and the reason the run ends with.
CONVERSATION_CLOSED = "assistant.conversation_closed"
CONVERSATION_CLOSED_REASON = "conversation_closed"

#: The heartbeat, on a 30-second lease: two renewals may be lost before another worker may take
#: the run (contract M9 section 2 *Phase 2 values*).
RENEW_EVERY_S = 10

#: The lease a claim or a renewal takes (A12, A74). Once this long has passed since the last
#: renewal that succeeded, the claim is no longer this worker's to hold: the reaper may already
#: have requeued or failed the run (oaf-orchestrator#69).
LEASE_S = 30.0
#: How long a succeeded run's end may spend looking up its files, all of them together
#: (OpenAgenticFramework#37). Well inside the lease, which is still renewed while it runs.
FILE_REFS_BOUND_S = 10.0

#: How long one renewal may take, on the server (its own ``statement_timeout``) and in the
#: worker, before it counts as not confirmed -- and so as a lost claim. Well inside the lease.
RENEW_TIMEOUT_S = 5.0

#: How much of a granted lease the worker never counts on: the claim is held until the renewal's
#: send time plus the lease, less this. Clock rate, scheduling and the time to stop advancing come
#: out of it.
LEASE_MARGIN_S = 5.0

#: How long the heartbeat waits to learn whether a refused renewal means the run is waiting at
#: this claim. Unanswered in this time, the claim is abandoned rather than guessed at.
WAITING_CHECK_TIMEOUT_S = 1.0

#: What a lost database connection raises: the peer went away, a bounded wait on the connection
#: ran out (``worker_main.worker_connect_args``), or a new connection could not be made. A loss
#: while the kernel sets the transaction's scope arrives as ``ScopeSetupError``, which names only
#: the original error's type. The worker reconnects and tries again on these, within the lease;
#: anything else is a defect.
_CONNECTION_LOST = (OperationalError, InterfaceError, ScopeSetupError)

#: How long ``start_box`` may take, as the call's deadline. The internal-call client's own timeout
#: is 30 seconds, and an engine's first image pull can take longer; a box M10 created after this
#: worker stopped waiting would be one it never learns the id of and so cannot stop. The lease is
#: renewed throughout, so a long start costs nothing but time.
START_BOX_TIMEOUT_S = 600.0
#: How long a run's start may keep meeting an internal listener it cannot reach -- ``api-internal``
#: or the runner being restarted -- before the run fails ``platform.unavailable``
#: (oaf-orchestrator#154). Counted from the first such failure of this claim. Meanwhile the claim
#: is held, its lease renewed, and the start is tried again from the top after a backoff of
#: ``START_RETRY_FIRST_S`` doubling to ``START_RETRY_LONGEST_S``. The run's own time limit still
#: applies: each try reads it first.
START_OUTAGE_S = 300.0
START_RETRY_FIRST_S = 0.5
START_RETRY_LONGEST_S = 10.0

# What the engine inside the box says happened. These are the box's own report; the matching
# ``run.run.*`` transition is M9's and is written by ``_end``.
_ENGINE_FINISHED = "run.engine.finished"
_ENGINE_FAILED = "run.engine.failed"
_OUTPUT = "run.output.produced"
_LIMIT = "run.limit.reached"
_BOX_LOST = "run.box.lost"
_BOX_EXITED = "run.box.exited"
# A pending action put the run in ``waiting`` (``pending/service.py``): the worker parks it.
_WAITING = "run.run.waiting"
# The box the run's latest ``run.run.started`` named: on a reclaim that never starts a box, that is
# the earlier claim's.
_LAST_BOX = text(
    """
    SELECT payload ->> 'box_id' FROM m09_orchestrator.run_events
     WHERE run_id = :id AND type = 'run.run.started'
     ORDER BY seq DESC
     LIMIT 1
    """
)
# The request ``cancelRun`` (``runs/service.py``) wrote for this claimed run, with who asked and
# why: the latest one, read when a claim finds the marker on the row.
_CANCEL_REQUEST = text(
    """
    SELECT payload FROM m09_orchestrator.run_events
     WHERE run_id = :id AND type = :type
     ORDER BY seq DESC
     LIMIT 1
    """
)

_PINS = text(
    """
    SELECT definition_kind, definition_id, definition_version, test_snapshot_id, node_id,
           engine_id, engine_version, max_run_time_s, status, status_reason, box_id, started_at,
           release_generation, web_access,
           input, untrusted_input_seen, thread_id, conversation, parent_deadline, max_attempts,
           long_lived, test, workspace_snapshot_file_id, workspace_snapshot_digest, max_spend,
           (parent_deadline IS NOT NULL AND parent_deadline <= clock_timestamp())
             AS past_parent_deadline,
           (started_at IS NOT NULL
            AND started_at + make_interval(secs => max_run_time_s) <= clock_timestamp())
             AS past_run_time
      FROM m09_orchestrator.runs
     WHERE id = :id
    """
)
# The run's limits on the database's clock, read again just before ``start_box`` (issue 56) and by
# ``advance`` on every pass while the run is underway (issue 62): the same verdict ``_PINS`` reads
# at the claim, never the worker's own clock, so a worker whose clock
# lags cannot start a box after the limit and one whose clock runs fast cannot time out a run that
# is still inside it.
_PAST_LIMIT = text(
    """
    SELECT (parent_deadline IS NOT NULL AND parent_deadline <= clock_timestamp())
             AS past_parent_deadline,
           (started_at IS NOT NULL
            AND started_at + make_interval(secs => max_run_time_s) <= clock_timestamp())
             AS past_run_time
      FROM m09_orchestrator.runs
     WHERE id = :id
    """
)
# A workflow run that needs no box: moved to ``running`` in the transaction that writes its
# frontier, so it never jumps from ``starting`` to its end.
_RUNNING_NO_BOX = text(
    """
    UPDATE m09_orchestrator.runs
       SET status = 'running', status_reason = NULLIF(status_reason, :resumed)
     WHERE id = :id AND fencing = :fencing AND status = 'starting'
    """
)
# The row lock a workflow pass takes first; the lease is then read in a separate statement, on
# ``clock_timestamp()`` (ADR 0013): a lease that lapsed while this worker waited for the lock is
# seen as lapsed.
_LOCK_RUN = text("SELECT fencing, status FROM m09_orchestrator.runs WHERE id = :id FOR UPDATE")
_LEASE_LIVE = text(
    "SELECT lease_expires_at IS NOT NULL AND lease_expires_at > clock_timestamp() "
    "FROM m09_orchestrator.runs WHERE id = :id"
)
_RUNNING = text(
    """
    UPDATE m09_orchestrator.runs
       SET status = 'running', box_id = :box, engine_image = :image,
           -- The engine chosen at a first launch, for a run queued without a pin (an assistant
           -- run: M15's definition names none). Only a first launch supplies these, and only when
           -- the row had NEITHER column, so the pair cannot be torn. COALESCE is the second belt:
           -- this records what was not known at queue time and never overwrites what was.
           engine_id = COALESCE(engine_id, :engine_id),
           engine_version = COALESCE(engine_version, :engine_version),
           status_reason = NULLIF(status_reason, :resumed)
     WHERE id = :id AND fencing = :fencing AND status = 'starting'
    """
)
# A parked run: the claim given up while the run waits, written after the box is stopped. Matched
# on the generation and on ``waiting``, so a run that has moved on is left as it is. An answer (or
# a deadline) recorded while this claim held the run is applied in the same statement: queued for
# a fresh claim, or failed on a ``fail_run`` deadline.
_PARK = text(
    """
    UPDATE m09_orchestrator.runs
       SET lease_owner = NULL, lease_expires_at = NULL, box_id = NULL,
           status = CASE status_reason WHEN :resume THEN 'queued'
                                       WHEN :timeout THEN 'failed' ELSE status END,
           status_reason = CASE status_reason WHEN :resume THEN :resumed
                                              WHEN :timeout THEN 'pending_action_timeout'
                                              ELSE status_reason END,
           ended_at = CASE WHEN status_reason = :timeout THEN now() ELSE ended_at END
     WHERE id = :id AND fencing = :fencing AND status = 'waiting'
       AND status_reason IS DISTINCT FROM :cancel
 RETURNING status
    """
)
# Whether a cancel was asked of the run while this claim held it, read under the row lock at the
# park's start: such a run is ended, not parked.
_CANCEL_MARKED = text(
    """
    SELECT status_reason = :cancel AS marked FROM m09_orchestrator.runs
     WHERE id = :id AND fencing = :fencing AND status = 'waiting' FOR UPDATE
    """
)
_STATUS_AT = text("SELECT status, fencing FROM m09_orchestrator.runs WHERE id = :id")
# What a held wait has come to (P3-5c): A15's marker on the row, read by the worker holding its box.
_HELD_STATE = text(
    "SELECT status, status_reason, fencing FROM m09_orchestrator.runs WHERE id = :id"
)
# Where a resumed claim starts reading the run's stream: after everything the claims before it
# wrote. The earlier claim's ``run.run.waiting``, and the stop of its box, are that claim's story;
# read again, they would park this claim or fail it ``box_exited``.
_STREAM_END = text(
    """
    SELECT epoch, seq FROM m09_orchestrator.run_events
     WHERE run_id = :id ORDER BY seq DESC LIMIT 1
    """
)
_FENCING = text("SELECT fencing FROM m09_orchestrator.runs WHERE id = :id")
# What the resumed run waited for: its latest ``run.run.waiting`` names it (a pending action, or a
# child since P2-3b), and ``run.run.resumed`` says so.
# How many model calls the run has made, every earlier claim and box included (oaf-kernel#179):
# its stored ``run.llm_call.started`` events. Read under the starting claim, after the claim moved
# the generation, so no earlier box can still add one (``appendRunEvents`` checks the fencing under
# the run's row lock).
_LAST_WAIT_KIND = text(
    """
    SELECT payload ->> 'wait_kind' FROM m09_orchestrator.run_events
     WHERE run_id = :id AND type = 'run.run.waiting'
     ORDER BY seq DESC
     LIMIT 1
    """
)
# The run's thread and input, read at its end: the thread to lock before the terminal write, and
# the input the user turn is rendered from.
_THREAD_OF = text("SELECT thread_id, input FROM m09_orchestrator.runs WHERE id = :id")

#: The engine's code for an agent that stopped without finishing (M07 section 5).
_GAVE_UP = "engine.gave_up"
#: M05's refusal of a host the agent may not reach. When it is why the agent stopped, it is the
#: run's reason, so the person is told the site is not on the agent's list rather than to try again
#: and report a fault (OpenAgenticFramework#180).
_HOST_NOT_ALLOWED = "tool.host_not_allowed"
# Whether a site was refused in this run: a web tool call refused with ``tool.host_not_allowed``
# (any mode), or a host the broker refused or a person denied (``refused_hosts``, ``denied_hosts``).
_SITE_REFUSED = text(
    """
    SELECT cardinality(r.refused_hosts) > 0 OR cardinality(r.denied_hosts) > 0
           OR EXISTS (SELECT 1 FROM m09_orchestrator.run_events AS e
                       WHERE e.run_id = r.id AND e.type = 'run.tool_call.completed'
                         AND e.payload -> 'error' ->> 'code' = :code)
      FROM m09_orchestrator.runs AS r
     WHERE r.id = :id
    """
)
# The terminal write. On ``succeeded`` a run with a thread also owes its append, flagged in this
# same transaction (S30-2), so a start that takes the thread's lock after it finds the flag.
# Fenced on the claim being current, not only on its generation: the lease reaper (A21) and a
# requeue put a run back as ``queued`` **at the same generation** (the next claim raises it), so a
# worker whose lease lapsed would otherwise end a requeued run ``failed lease_lost``
# (oaf-orchestrator#57). A queued run is no claim's.
_TERMINAL = text(
    """
    UPDATE m09_orchestrator.runs
       SET status = :status, status_reason = :reason, limit_hit = :limit_hit,
           failed_step = COALESCE(CAST(:failed_step AS text), failed_step),
           output = CASE WHEN summary_only THEN NULL ELSE CAST(:output AS jsonb) END,
           lease_owner = NULL, lease_expires_at = NULL,
           box_id = NULL, ended_at = now(),
           thread_append_pending = (thread_id IS NOT NULL AND CAST(:status AS text) = 'succeeded')
     WHERE id = :id AND fencing = :fencing
       AND status NOT IN ('queued', 'succeeded', 'failed', 'cancelled', 'timed_out')
    """
)


# A lost box with attempts left (contract M9 *The diagnostic task*: ``crash`` counts against
# ``max_attempts``): back in the queue for a fresh claim, as the lease reaper (A21) requeues a lost
# lease. Matched on this claim's generation and on ``running``, and never over a cancel request,
# which the run end applies instead. The generation is left where it is: the next claim raises it,
# so the lost box stays refused.
_REQUEUE = text(
    """
    UPDATE m09_orchestrator.runs
       SET status = 'queued', lease_owner = NULL, lease_expires_at = NULL, box_id = NULL
     WHERE id = :id AND fencing = :fencing AND status = 'running'
       AND attempt < max_attempts AND status_reason IS DISTINCT FROM :cancel
    """
)


@dataclass
class ActiveRun:
    """One claim the worker is driving, and what it has learnt from the run's own stream."""

    claim: Claim
    ctx: TenantContext
    deadline: datetime
    box_id: str | None = None
    #: The engine chosen at a **first** launch, to be written onto the run. ``None`` on any later
    #: claim, because the row's own pin is reused then and there is nothing new to record.
    #: An **assistant** run is queued with no engine pin -- M15's definition names none, so the box
    #: takes the installation's current minimal engine at launch -- and until this was recorded the
    #: row kept ``engine_id = NULL``. Everything that asks "can this run's engine resume?" then
    #: answered no, so the ledger refused every wait with ``auth.forbidden``
    #: ``{"reason": "engine_cannot_resume"}`` and an assistant run could not take a human approval
    #: at all (oaf-orchestrator#127).
    launched_engine: tuple[str, str] | None = None
    #: A workflow run's frozen graph, as this start's pass read it: its box spec's packages and
    #: routes come from the same read.
    graph: Graph | None = None
    #: Where the worker has read the run's stream to, epoch and all. The worker reads the same
    #: stream a UI reads: there is no second channel from the box, so nothing can reach the worker
    #: that the run's history does not also record. ``None`` is the start of the stream, and it is
    #: also where an epoch change puts the worker back (ADR 0015 rule 8).
    position: EventCursor | None = None
    output: dict[str, Any] | None = None
    #: What M05 said of a secret it refused at the start (``_refusal_details``), for the run's end.
    refusal_details: dict[str, str] | None = None
    #: The run's outcome once it is decided: the terminal status, the reason recorded on the row,
    #: and the limit it hit (``None`` unless a limit ended it). ``None`` means still running.
    verdict: Verdict | None = field(default=None)
    #: Who asked to cancel the run and why (``run.run.cancel_requested``'s payload), once asked.
    cancel: dict[str, Any] | None = None
    #: The run went ``waiting`` on a pending action while this claim held it: the box is stopped
    #: and the claim given up (``_park``), and the answer's resume is a new claim in a fresh box.
    parked: bool = False
    #: The claim's run was put back in the queue by an answer: ``run.run.resumed`` is written
    #: beside ``run.run.started``.
    resumed: bool = False
    #: The limit ``deadline`` is: the run's own, or its parent's deadline (a child's ceiling).
    deadline_limit: str = "max_run_time"
    #: What the resumed run waited for, read from its latest ``run.run.waiting``.
    wait_kind: str = "pending_action"
    #: How many claims the run may have before a lost box fails it (``runs.max_attempts``).
    max_attempts: int = 1
    #: The box went away without a terminal report and the run has attempts left: the claim is
    #: given up and the run requeued (``_requeue``), not ended.
    requeue: bool = False
    #: When the request that took or last renewed the lease was sent, on the monotonic clock: the
    #: claim is counted as held from here, never from when the answer arrived (``_heartbeat``).
    #: ``None`` for a run handed to ``drive`` directly, which counts from the heartbeat's start.
    lease_sent_at: float | None = None
    #: A renewal was refused and the heartbeat is still finding out why (parked, or lost): nothing
    #: is advanced meanwhile.
    suspect: bool = False
    #: The heartbeat could not tell whether the claim is still held -- a renewal that failed or was
    #: not confirmed in time, a lease run past its margin, a question about it left unanswered. The
    #: worker stops and writes nothing to the run: no terminal state, because a blip is not an
    #: outcome. The lease lapses and the reaper decides, requeueing the run if it has an attempt
    #: left (``_abandon``).
    abandoned: bool = False
    #: When reading the run's stream started failing on a lost database connection, on the
    #: monotonic clock; ``None`` while reads succeed (``RunWorker._advance_or_retry``).
    reads_failing_since: float | None = None
    #: The node step a workflow run failed at (``run.engine.failed``'s ``step_id``): recorded in
    #: ``runs.failed_step`` and named by ``run.run.failed`` (M09 *On-error*: ``stop``).
    failed_step: str | None = None
    #: The task renewing the claim's lease, from the claim until ``_end``.
    heartbeat: "asyncio.Task[None] | None" = field(default=None, repr=False)
    #: Whether the run's engine can resume (``M07.get_engine(...).can_resume``). One that cannot
    #: keeps its box and its claim while it waits (``holding``) and is never paused (P3-5c).
    can_resume: bool = True
    #: The run went ``waiting`` while its engine cannot resume: the box, the claim and the
    #: credential are kept, and A15's ``resume_requested`` puts it back to ``running`` in this box.
    holding: bool = False
    #: A long-lived run (design 6.6): paused to a snapshot when idle, if its engine can resume.
    long_lived: bool = False
    #: The agent a long-lived agent run belongs to, asked about at idle for the stop rule (P3S-12);
    #: ``None`` for a test run or a run of another kind.
    agent_id: str | None = None
    #: The claim gave its box up because the run was paused, not because it waits on something.
    paused: bool = False
    #: How long the run may be idle before it is paused: an agent run's frozen
    #: ``limits.idle_pause_s`` (oaf-kernel#175), read at the claim; the worker's setting otherwise.
    idle_pause_s: float = DEFAULT_IDLE_PAUSE_S
    #: When idle was last asked (monotonic), and when a refused snapshot may be asked for again.
    idle_checked_at: float | None = None
    pause_retry_at: float | None = None
    #: An assistant run: at idle, M15 is asked whether its conversation has ended (#147).
    assistant: bool = False
    #: When M15 was last asked that (monotonic): at most once per idle period.
    ended_asked_at: float | None = None
    #: The start failed because an internal listener could not be reached (a transport error, not
    #: a refusal): ``claim_and_start`` may try it again rather than end the run (#154).
    start_unreachable: bool = False

    @property
    def run_id(self) -> str:
        return self.claim.run_id


def _apply_cancel(active: ActiveRun, request: dict[str, Any]) -> None:
    """Take a cancel request as the run's verdict; its reason is recorded on the run.

    A request that names the limit ``parent_limit`` is A15's for the awaited child of a parent that
    timed out (migration 0003e): the child ends ``timed_out`` naming that limit, through the same
    run-end order a person's cancel takes.
    """
    reason = request.get("reason")
    active.cancel = request
    if request.get("limit") == PARENT_LIMIT:
        active.verdict = ("timed_out", PARENT_LIMIT, PARENT_LIMIT)
        return
    active.verdict = ("cancelled", reason if isinstance(reason, str) else None, None)


def _terminal_payload(active: ActiveRun, status: RunStatus, reason: str | None) -> dict[str, Any]:
    """The terminal event's payload; ``run.run.cancelled`` names who asked (contract M9 section
    4: ``by``, ``reason?``), read from the request rather than from this worker."""
    if status == "cancelled" and active.cancel is not None:
        return {"by": active.cancel.get("by"), "reason": reason}
    if status == "timed_out" and reason is not None:
        # Contract M9 section 4: ``run.run.timed_out`` names its ``limit`` -- ``max_run_time``,
        # ``parent_limit`` or an engine's ``max_steps`` / ``max_spend``. ``reason`` stays for the
        # readers that took it from the slice's payload.
        return {"reason": reason, "limit": reason}
    payload: dict[str, Any] = {"reason": reason} if reason is not None else {}
    if status == "failed" and active.failed_step is not None:
        # M09 *On-error*: ``stop`` fails the run naming the step.
        payload["step_id"] = active.failed_step
    if status == "failed" and reason in _SHOWN_DETAILS and active.refusal_details:
        payload["details"] = dict(active.refusal_details)
    return payload


#: M05's refusal of a secret that is not assigned to the run's agent or workflow
#: (OpenAgenticFramework#671, M09 amended 2026-11-29 item 2).
_NOT_ASSIGNED = "connection.not_assigned"

#: **The one list of what a failed run says about that refusal** (contract M05 item 4's four keys).
#: A run's events are read by everyone who may read the run, so to stop showing the secret's name
#: there, take ``connection_name`` out of this list; nothing else writes it.
_NOT_ASSIGNED_SHOWN = ("connection_id", "connection_name", "target_kind", "target_id")


#: M10's refusal of a box whose admitted image the host does not hold and could not pull (a pruned
#: cache, or a restore onto a new host): ``box.start_failed`` with ``reason: image_unavailable``
#: and the image, so the failed run names what the host could not fetch.
_START_FAILED = "box.start_failed"
_IMAGE_UNAVAILABLE_SHOWN = ("reason", "image")

#: The refusals whose details a failed run records, and the keys it records of each.
_SHOWN_DETAILS = {_NOT_ASSIGNED: _NOT_ASSIGNED_SHOWN, _START_FAILED: _IMAGE_UNAVAILABLE_SHOWN}


def _refusal_details(refused: ApiError) -> dict[str, str] | None:
    """The details the run's end records for a refused start, or ``None``: the listed keys of this
    one refusal, when they are plain text. Every other refusal is recorded by its code alone, and
    nothing a callee may add is copied. A ``box.start_failed`` is recorded with details only when
    it says ``image_unavailable``; any other start failure stays its code alone."""
    keys = _SHOWN_DETAILS.get(refused.code)
    if keys is None:
        return None
    details = refused.details or {}
    if refused.code == _START_FAILED and details.get("reason") != "image_unavailable":
        return None
    shown = {k: details[k] for k in keys if isinstance(details.get(k), str)}
    return shown or None


async def _file_ref(files: Files, active: ActiveRun, file_id: str) -> dict[str, Any] | None:
    """One file of the run as a ``FileRef``, or ``None`` when it cannot be one."""
    extra = {"run_id": active.run_id, "fencing": active.claim.fencing, "file_id": file_id}
    try:
        meta = await files.get_file(active.ctx, file_id)
    except ApiError as exc:
        logger.warning("run end: M18 refused a file of the output (%s)", exc.code, extra=extra)
        return None
    except Exception:
        logger.exception("run end: looking up a file of the output failed", extra=extra)
        return None
    if meta.state != "stored":
        logger.warning("run end: a file of the output is %s, not stored", meta.state, extra=extra)
        return None
    ref = FileRef.model_validate(
        {"$file": meta.id, "name": meta.name, "content_type": meta.content_type, "size": meta.size}
    )
    return ref.model_dump(mode="json", by_alias=True)


@contextmanager
def _deadline(seconds: float) -> Iterator[None]:
    """Bind an ADR 0020 call deadline ``seconds`` from now; the client sends it as
    ``OAF-Deadline`` and waits for the answer until then, rather than for its default timeout."""
    token = call_deadline.set(time.time() + seconds)
    try:
        yield
    finally:
        call_deadline.reset(token)


def _paused_snapshot(active: ActiveRun, pins: Any) -> WorkspaceSnapshot | None:
    """The ``WorkspaceSnapshot`` a claim resumes a paused run from (oaf-kernel#175), or ``None``.

    Only a resume whose wait was the pause (``run.run.waiting{wait_kind: input}``, which only the
    pause writes) restores it. A resume from another wait, a new attempt after a lost box and a
    first claim get a fresh workspace, as before: the recorded value is the last pause's, and a
    workspace that moved on since must not be rolled back to it.
    """
    if not active.resumed or active.wait_kind != "input":
        return None
    if pins.workspace_snapshot_file_id is None or pins.workspace_snapshot_digest is None:
        return None
    return WorkspaceSnapshot(
        file_id=pins.workspace_snapshot_file_id, digest=pins.workspace_snapshot_digest
    )


def _step_key(active: ActiveRun, step: str) -> str:
    """The idempotency key of one outward call of one claim.

    From durable state only -- the run, the claim's generation and the step -- so a retry of the
    same call sends the same key, and the same step of the next claim of the run (a new
    generation, a new run credential) is a different call and never a replay of this one.
    """
    return f"{active.run_id}:{active.claim.fencing}:{step}"


#: Workflow passes one claim runs back to back at most, while a pass leaves effects unperformed.
_WORKFLOW_PASSES = 20


class _Superseded(Exception):
    """A workflow pass whose claim is no longer the run's: its transaction rolls back."""


class RunWorker:
    """Claims runs and drives them. One instance per worker process."""

    def __init__(
        self,
        *,
        engine: AsyncEngine,
        identity: Identity,
        agents: Agents,
        providers: Providers,
        tools: Tools,
        runner: Runner,
        descriptors: tuple[EngineDescriptor, ...],
        threads: Threads | None = None,
        addresses: BoxAddresses | None = None,
        cpu: float = 1.0,
        memory_mb: int = 1024,
        disk_mb: int = 2048,
        workspace_mb: int = DEFAULT_WORKSPACE_MB,
        poll_s: float = 0.05,
        renew_every_s: float = RENEW_EVERY_S,
        lease_s: float = LEASE_S,
        renew_timeout_s: float = RENEW_TIMEOUT_S,
        lease_margin_s: float = LEASE_MARGIN_S,
        waiting_check_timeout_s: float = WAITING_CHECK_TIMEOUT_S,
        start_box_timeout_s: float = START_BOX_TIMEOUT_S,
        start_outage_s: float = START_OUTAGE_S,
        start_retry_first_s: float = START_RETRY_FIRST_S,
        start_retry_longest_s: float = START_RETRY_LONGEST_S,
        now: Any = None,
        diagnostic_image: str | None = None,
        workflows: Workflows | None = None,
        workflow_image: str | None = None,
        idle_pause_s: float = DEFAULT_IDLE_PAUSE_S,
        idle_check_every_s: float = 1.0,
        pressure_idle_s: float = PRESSURE_IDLE_S,
        pressure_wait_s: float = PRESSURE_WAIT_S,
        notifications: Notifications | None = None,
        default_run_time_s: int = DEFAULT_RUN_TIME_S,
        ingestion_image: str | None = None,
        assistant: AssistantDefinitions | None = None,
        generations: ReleaseGenerations | None = None,
        files: Files | None = None,
        file_refs_bound_s: float = FILE_REFS_BOUND_S,
    ) -> None:
        self._engine = engine
        #: M18's ``get_file`` (OpenAgenticFramework#37): a succeeded run's files are recorded as
        #: ``FileRef``s at its end. ``None`` records none, and a parent's agent node then carries
        #: each file by id alone.
        self._files = files
        self._file_refs_bound_s = file_refs_bound_s
        #: M05's ``get_release_generation`` (OpenAgenticFramework#33, #34): a run that records a
        #: generation takes its engine image from that generation's descriptors, never from the
        #: file. ``None`` fails such a run at its claim (``platform.unavailable``).
        self._generations = generations
        #: M15's ``get_assistant_definition`` (glue#377), read at every claim of an assistant
        #: run. ``None`` fails every assistant run at its claim (``platform.unavailable``),
        #: before any box, rather than running it as something else.
        self._assistant = assistant
        #: ``OAF_INGESTION_IMAGE``: the knowledge ingestion box image by digest (the minimal
        #: image's ingestion entry point, oaf-box#5). ``None`` fails every ingestion run at its
        #: start (``engine.not_found``) rather than guessing an image.
        self._ingestion_image = ingestion_image
        #: M13's ``notify_pending_action``, for the pending actions a workflow run's human nodes
        #: create at a claim (Task 5). Unwired, the logging stand-in (``LoggedNotifications``).
        self._notifications: Notifications = notifications or LoggedNotifications()
        self._identity = identity
        self._agents = agents
        self._providers = providers
        self._tools = tools
        self._runner = runner
        self._descriptors = descriptors
        #: M06's thread operations, for a succeeded run's append (slices 3 and 4). Production
        #: wiring always passes it; without it a run's append stays flagged for the next start.
        self._threads = threads
        self._addresses = addresses or BoxAddresses()
        self._cpu = cpu
        self._memory_mb = memory_mb
        self._disk_mb = disk_mb
        self._workspace_mb = workspace_mb
        self._poll_s = poll_s
        self._renew_every_s = renew_every_s
        self._lease_s = lease_s
        self._renew_timeout_s = renew_timeout_s
        self._lease_margin_s = lease_margin_s
        self._waiting_check_timeout_s = waiting_check_timeout_s
        self._start_box_timeout_s = start_box_timeout_s
        self._start_outage_s = start_outage_s
        self._start_retry_first_s = start_retry_first_s
        self._start_retry_longest_s = start_retry_longest_s
        self._now = now or (lambda: datetime.now(UTC))
        #: ``OAF_DIAGNOSTIC_IMAGE``: the diagnostic box image by digest. ``None`` fails every
        #: diagnostic run at its start (``engine.not_found``) rather than guessing an image.
        self._diagnostic_image = diagnostic_image
        #: M08, for a workflow run's frozen graph, and ``OAF_WORKFLOW_IMAGE``, the one workflow box
        #: image (phase 4). Without M08 every workflow run fails at its claim; without the image
        #: one fails at its first box step (``engine.not_found``), and a platform-only run needs
        #: neither box nor image.
        self._workflows = workflows
        self._workflow_image = workflow_image
        #: Starts the child runs a workflow run's frontier asks for (agent nodes, sub-workflows,
        #: error workflows), in the transaction that stores that frontier.
        self._children = WorkflowChildren(
            identity=identity,
            agents=agents,
            workflows=workflows,
            threads=threads,
            files=files,
            default_run_time_s=default_run_time_s,
        )
        #: A long-lived diagnostic run idle this long is paused (contract M06 section 3: 600 s). An
        #: agent run uses its frozen definition's ``limits.idle_pause_s`` instead (oaf-kernel#175).
        self._idle_pause_s = idle_pause_s
        #: How often a long-lived run's idleness is read, at most: each read is a query, and the
        #: stop rule's an internal call.
        self._idle_check_every_s = idle_check_every_s
        #: While a run has waited ``pressure_wait_s`` in the queue, an idle long-lived run is
        #: paused after ``pressure_idle_s`` instead of its own period (contract M09, amended
        #: 2026-11-26, oaf-orchestrator#147): each worker drives one run, so N idle conversations
        #: would otherwise hold N workers while a person's run waits.
        self._pressure_idle_s = pressure_idle_s
        self._pressure_wait_s = pressure_wait_s
        #: Since when (monotonic) this worker has seen the queue non-empty, and when it last
        #: warned that the count could not be read (at most once a minute).
        self._queue_seen_since: float | None = None
        self._depth_warned_at: float | None = None

    # --- one run ------------------------------------------------------------------------------

    @property
    def engine(self) -> AsyncEngine:
        """The worker's database engine (its ``oaf_worker`` login)."""
        return self._engine

    async def run_once(self) -> str | None:
        """Claim a run and drive it to the end; the run's id, or ``None`` when none was queued.

        The two answers are kept apart on purpose. A run that was claimed and then failed at its
        start still answers with its id, so the worker's loop asks for the next run at once
        instead of waiting out its idle pause: a queue of runs that all fail to start would
        otherwise drain one run per poll.
        """
        active = await self.claim_and_start()
        if active is None:
            return None
        await self.drive(active)
        return active.run_id

    async def claim_and_start(self) -> ActiveRun | None:
        """Claim the oldest queued run, resolve its engine, and start its box.

        Everything after the claim speaks as the run: its definition is read with the run's own
        credential, and so is its box started, so a worker cannot reach anything the run was not
        given. A failure anywhere in here ends the run rather than leaving it ``starting`` with a
        lease nobody renews -- that state is reapable, but it costs the lease's 30 seconds and
        tells a reader nothing about why.
        """
        sent = time.monotonic()
        claim = await claim_run(self._engine)
        if claim is None:
            return None
        ctx = run_context(claim)
        active = ActiveRun(claim=claim, ctx=ctx, deadline=self._now(), lease_sent_at=sent)
        # The lease is held from here, before anything slow: the claim leased the run for 30
        # seconds, and ``start_box`` alone can take longer than that on an engine's first pull.
        active.heartbeat = asyncio.create_task(self._heartbeat(active))
        try:
            return await self._start_through_outage(active)
        except BaseException:
            await self._stop_heartbeat(active)
            raise

    async def _start_through_outage(self, active: ActiveRun) -> ActiveRun:
        """``_start``, tried again while an internal listener cannot be reached (#154).

        Restarting ``api-internal`` used to fail every run claimed in that window
        ``platform.unavailable``: a run a person had queued, failed by a few seconds of upgrade.
        Only a transport failure is tried again -- a refusal (``ApiError``) is an answer, and a
        listener this release does not wire is a port that is ``None``, which no wait mends.

        Each try is the whole start from the top, under the same claim: the pins, the limit and a
        cancel are read again, and every mutating call goes out under the key it went out under
        before (``_step_key``: the run and the claim's generation), so a ``start_box`` whose answer
        was lost returns the box it made rather than a second one. Between tries the claim is
        held and the lease renewed; a claim the heartbeat lost stops the retrying and the run
        ends through the run-end order, whose fencing match writes nothing to a run that is no
        longer this claim's. Past ``START_OUTAGE_S`` the run fails ``platform.unavailable``.

        **No verdict is set while a try waits.** The heartbeat stops renewing the moment the claim
        reads as stopped (``_stopped``), and a verdict is one of the things that make it so: a
        failed try that set its verdict and then slept would end the heartbeat quietly, and the
        run would go on to start a box on a lease nobody renews. The verdict is set only once the
        retrying ends without a start.
        """
        since: float | None = None
        delay = self._start_retry_first_s
        while True:
            await self._start(active)
            if not active.start_unreachable:
                return active
            now = time.monotonic()
            if since is None:
                since = now
            if now - since >= self._start_outage_s:
                # Whatever the heartbeat decided during the last try stands (as after a wait).
                if active.verdict is None and not (active.parked or active.abandoned):
                    active.verdict = _UNREACHABLE_VERDICT
                return active
            logger.warning(
                "an internal listener was unreachable at the run's start; trying again in %.1fs",
                delay,
                extra={"run_id": active.run_id, "fencing": active.claim.fencing},
            )
            await asyncio.sleep(delay)
            delay = min(delay * 2, self._start_retry_longest_s)
            # Read after the sleep, so whatever the heartbeat decided during the try or the wait
            # is seen before another try; nothing awaits between here and the next ``_start``.
            if _stopped(active):
                if active.verdict is None and not (active.parked or active.abandoned):
                    # Refused and still being asked about (``suspect``): ended as the failed try
                    # would have ended it, through the fenced run end.
                    active.verdict = _UNREACHABLE_VERDICT
                return active
            _reset_for_restart(active)

    async def _start(self, active: ActiveRun) -> ActiveRun:
        """``claim_and_start`` after the claim: the definition, the routes, the box."""
        claim, ctx = active.claim, active.ctx
        try:
            async with scoped_transaction(self._engine, ctx) as conn:
                run_uuid = str(to_uuid(claim.run_id, "run"))
                pins = (await conn.execute(_PINS, {"id": run_uuid})).one()
                # Contract M9 section 2: an intent an earlier claim left becomes an unknown
                # outcome at the next claim -- this one -- before its box can ask again.
                await mark_lost_intents(
                    conn,
                    ctx.tenant_id,
                    run_uuid,
                    claim.fencing,
                    Actor(kind="system", id="oaf-orchestrator-worker"),
                )
                if pins.status_reason == RESUMED:
                    wait_kind = (
                        await conn.execute(_LAST_WAIT_KIND, {"id": run_uuid})
                    ).scalar_one_or_none()
                    active.wait_kind = wait_kind or "pending_action"
                if pins.status_reason == RESUMED or claim.attempt > 1:
                    # A claim after an earlier one reads from the end of the stream, after the
                    # marks above: the earlier claim's ``run.run.waiting``, its box's stop or the
                    # reaper's ``run.box.lost`` are that claim's story, and read again they would
                    # park this claim or fail it.
                    end = (await conn.execute(_STREAM_END, {"id": run_uuid})).one_or_none()
                    if end is not None:
                        active.position = EventCursor(end.epoch, end.seq)
            # From the run's start, not from now: the claim set ``started_at``, and a run that is
            # claimed again (``max_attempts`` above 1) must not be handed a fresh full limit by
            # each attempt. Phase 6 G12 says the same thing from the other side -- a run's time
            # counts from the claim.
            started = pins.started_at or self._now()
            active.deadline = started + timedelta(seconds=pins.max_run_time_s)
            if pins.parent_deadline is not None and pins.parent_deadline < active.deadline:
                # A child's ceiling is its parent's deadline, however long it was queued.
                active.deadline = pins.parent_deadline
                active.deadline_limit = PARENT_LIMIT
            if pins.status_reason != CANCEL_REQUESTED and self._limit_passed(active, pins):
                # Claimed after its limit (read on the database's clock): its parent's deadline,
                # or its own time limit passed while no worker held it -- a reclaim after a
                # downtime. No box is started, and the run ends through the run-end order,
                # naming the limit. An earlier claim's box, if one was recorded, is stopped by
                # that run end, as on a cancel found at the claim below.
                await self._take_over_earlier_box(active, run_uuid, pins.box_id)
                return active
            if pins.status_reason == CANCEL_REQUESTED:
                # Cancelled while an earlier claim held the run, which ended without applying it
                # (that worker died; its lease ran out and the run was reclaimed). No box is
                # started: the run ends here, through the run-end order, with this claim's
                # credential -- which also revokes every broker token of the run.
                #
                # The earlier claim's box, if it recorded one, is stopped by this run end. The
                # row's ``box_id`` is read first; the reaper's requeue clears that column, so the
                # box the run's last ``run.run.started`` named is the fallback. The earlier claim's
                # run credential and broker tokens need no second revocation here: M1's mint in
                # this claim (A13, oaf-api#376) revoked them, and this run end's
                # ``revoke_broker_tokens`` is by run id besides.
                run_uuid = str(to_uuid(claim.run_id, "run"))
                async with scoped_transaction(self._engine, ctx) as conn:
                    request = (
                        await conn.execute(
                            _CANCEL_REQUEST, {"id": run_uuid, "type": CANCEL_REQUESTED_EVENT}
                        )
                    ).scalar_one_or_none()
                    last_box = (
                        await conn.execute(_LAST_BOX, {"id": run_uuid})
                    ).scalar_one_or_none()
                active.box_id = pins.box_id or last_box
                _apply_cancel(active, request or {})
                return active
            active.resumed = pins.status_reason == RESUMED
            active.max_attempts = int(pins.max_attempts)
            active.can_resume = self._can_resume(pins.engine_id, pins.engine_version)
            active.long_lived = bool(pins.long_lived)
            active.idle_pause_s = self._idle_pause_s
            if pins.definition_kind == "agent" and not pins.test:
                active.agent_id = pins.definition_id
            if pins.definition_kind == "workflow":
                # A workflow run's state is its frontier, so it can always wait without a box and
                # resume in a fresh one (M09 *Waiting*).
                active.can_resume = True
                if not await self._workflow_pass(active):
                    return active  # ended, or superseded, with no box
                spec = await self._workflow_spec(active, pins)
            elif pins.definition_kind == "assistant":
                active.assistant = True
                # M15's definition, read at this claim with the run's own credential (glue#377).
                spec = await self._assistant_spec(active, pins)
                # On a FIRST launch the row carried no pin, so ``can_resume`` above read
                # ``(None, None)`` and answered no; it is recomputed from the engine just chosen.
                # On a later claim ``_assistant_spec`` reuses the row's own pin, which is what
                # ``can_resume`` above already read -- so there is nothing to correct and the two
                # cannot disagree.
                if active.launched_engine is not None:
                    active.can_resume = self._can_resume(*active.launched_engine)
            elif pins.definition_kind == "system":
                spec = await self._system_spec(active, pins)
            elif pins.definition_kind == "diagnostic":
                spec = await self._diagnostic_spec(active, pins)
                update: dict[str, Any] = {}
                if active.long_lived:
                    # M10's ``idle_pause_s`` on the box (design 6.10); the pause itself is M9's.
                    update["idle_pause_s"] = max(1, int(self._idle_pause_s))
                resumed_from = _paused_snapshot(active, pins)
                if resumed_from is not None:
                    update["workspace_snapshot"] = resumed_from
                if update:
                    spec = spec.model_copy(update=update)
            else:
                spec = await self._agent_spec(active, pins)
            async with scoped_transaction(self._engine, ctx) as conn:
                now_past = (await conn.execute(_PAST_LIMIT, {"id": run_uuid})).one()
            if self._limit_passed(active, now_past):
                # Read again just before the box, on the database's clock: building the spec made
                # internal calls, and a run out of time gets no box. The earlier claim's box, if
                # any, is stopped by the run end, as at the claim above.
                await self._take_over_earlier_box(active, run_uuid, pins.box_id)
                return active
            with (
                idempotency_key(_step_key(active, "start_box")),
                _deadline(self._start_box_timeout_s),
            ):
                box = await self._runner.start_box(ctx, spec)
        except ApiError as exc:
            if active.assistant and exc.code == CONVERSATION_CLOSED:
                # The conversation ended (M15: a completed onboarding) while the run was away from
                # a box: it ends as it would have at idle, with no box (M09, amended 2026-11-26),
                # and an earlier claim's box is stopped by the run end, as at the time limit.
                await self._take_over_earlier_box(
                    active, str(to_uuid(claim.run_id, "run")), pins.box_id
                )
                active.verdict = ("succeeded", CONVERSATION_CLOSED_REASON, None)
                return active
            # The run never ran. It ends with the code that refused it, through the same run-end
            # order a finished run goes through -- including the revocations, because a run that
            # never started must not leave a live run credential behind.
            active.verdict = ("failed", exc.code, None)
            active.refusal_details = _refusal_details(exc)
            return active
        except httpx.HTTPError:
            # An internal listener could not be reached or did not answer (a transport error, not
            # a refusal, which arrives as ``ApiError``). The run fails with the platform's code
            # rather than taking the worker process down with it and leaving the run ``starting``
            # for the reaper.
            logger.exception(
                "an internal call at the run's start failed",
                extra={"run_id": claim.run_id, "fencing": claim.fencing},
            )
            # No verdict yet: ``_start_through_outage`` decides whether this ends the run.
            active.start_unreachable = True
            return active
        except GitBindingError as exc:
            # The version's git setting cannot become a binding: a connection outside its
            # ``bound_connection_ids``, a malformed setting, or routes that are not the two the
            # contract names. M06 refuses each at publish, so this is a defect upstream; the run
            # fails before any box, on the same reason a spec the box could not load gets. The
            # message names the rule and holds no value.
            logger.error(
                "git binding refused: %s",
                exc,
                extra={"run_id": claim.run_id, "fencing": claim.fencing},
            )
            active.verdict = ("failed", "engine_spec_invalid", None)
            return active
        except ValidationError as exc:
            # The engine spec would not load in the box (``BoxSpec`` checks it as ``EngineRunSpec``
            # before anything is sent): a definition or an input the engine cannot read. The run
            # fails here, the same way, rather than escaping the worker's loop with the run left
            # ``starting``. The errors are logged without their input, which is the run's own;
            # the kernel's engine-spec messages name fields and rules, never a value.
            logger.error(
                "engine spec refused: %s",
                [
                    f"{'.'.join(str(part) for part in error['loc']) or '(root)'}: {error['msg']}"
                    for error in exc.errors(include_input=False)
                ],
                extra={"run_id": claim.run_id, "fencing": claim.fencing},
            )
            active.verdict = ("failed", "engine_spec_invalid", None)
            return active
        except Exception:
            # Anything else after the claim -- the database read of the run's pins, a defect.
            # The claim is ours and the run credential is live, so the run still ends through
            # the run-end order rather than escaping the worker's loop, which would leave the run
            # ``starting`` and its credential live until the reaper. If the database itself is
            # down, ``_end`` fails too, and that is the reaper's case.
            logger.exception(
                "the run's start failed", extra={"run_id": claim.run_id, "fencing": claim.fencing}
            )
            active.verdict = ("failed", "platform.internal", None)
            return active
        active.box_id = box.id
        try:
            async with scoped_transaction(self._engine, ctx) as conn:
                moved = await conn.execute(
                    _RUNNING,
                    {
                        "box": box.id,
                        "image": spec.image,
                        "engine_id": (
                            active.launched_engine[0] if active.launched_engine else None
                        ),
                        "engine_version": (
                            active.launched_engine[1] if active.launched_engine else None
                        ),
                        "id": str(to_uuid(claim.run_id, "run")),
                        "fencing": claim.fencing,
                        "resumed": RESUMED,
                    },
                )
                if moved.rowcount == 0:
                    # Superseded, reaped or ended between the claim and here. A verdict is set so
                    # ``drive`` does not wait for events that will never come; ``_end``'s fencing
                    # match stops it writing to the run, and its lost-claim path stops this claim's
                    # box and revokes this claim's credential -- both this worker's own, never the
                    # other claim's.
                    active.verdict = ("failed", "superseded", None)
                    return active
                started = [RunEventIn(type="run.run.started", payload={"box_id": box.id})]
                if active.resumed:
                    # Contract M9 section 4: the wait it came back from, and the fresh box.
                    started.append(
                        RunEventIn(
                            type="run.run.resumed",
                            payload={
                                "run_id": claim.run_id,
                                "wait_kind": active.wait_kind,
                                "box_id": box.id,
                            },
                        )
                    )
                await insert_events(
                    conn,
                    ctx.tenant_id,
                    claim.run_id,
                    started,
                    Actor(kind="system", id="oaf-orchestrator-worker"),
                )
        except Exception:
            # The box exists and its id is known, so the run must still end through the run-end
            # order, which stops it; escaping here would leave a live box and credential behind
            # with nobody to stop them but the sweeper and the reaper.
            logger.exception(
                "recording the run's start failed",
                extra={"run_id": claim.run_id, "fencing": claim.fencing},
            )
            active.verdict = ("failed", "platform.internal", None)
            return active
        if active.long_lived and spec.engine_spec is not None:
            # oaf-runner#94: read after ``_RUNNING`` committed. An append that started an input
            # while this box had no id recorded committed before ``_RUNNING`` got the run row's
            # lock (the append reads ``box_id`` under the same lock), so it is seen here; one of
            # the two always sees the other.
            await self._catch_up_input(active, box.id, spec.input_seq)
        return active

    async def _catch_up_input(self, active: ActiveRun, box_id: str, spec_input: int | None) -> None:
        """The box started an input before M9 recorded its id (oaf-runner#94): tell the broker now,
        as ``append_events`` would have. Bounded; a failure, of the read or the call, is logged and
        fails closed (the broker keeps counting the input the spec named: fewer steps, never
        more), and never fails the run's start."""
        claim, ctx = active.claim, active.ctx
        try:
            async with scoped_transaction(self._engine, ctx) as conn:
                counted = await input_steps(conn, claim.run_id)
            if counted.input_seq is None or counted.input_seq <= (spec_input or 0):
                return
            key = f"begin_input:{claim.run_id}:{claim.fencing}:{counted.input_seq}:catch-up"
            with _deadline(BEGIN_INPUT_BOUND_S), idempotency_key(key):
                await self._runner.begin_input(
                    ctx, box_id, claim.fencing, counted.input_seq, counted.model_calls_used
                )
        except Exception as exc:
            logger.warning(
                "the broker was not told of a long-lived run's next input (%s)",
                type(exc).__name__,
                extra={"run_id": claim.run_id, "fencing": claim.fencing},
            )

    async def _workflow_pass(self, active: ActiveRun) -> bool:
        """A workflow run at its claim: run every ready platform step on its frontier and write the
        frontier back; ``True`` when a box step is waiting for the workflow box.

        The frozen graph is the run's own pin, read with the run's credential outside any
        transaction. Then one transaction: the row lock **first**, then the generation and the
        lease on ``clock_timestamp()`` in a separate statement, the frontier under that lock (a
        first claim starts it from the input; a later claim resumes it), the platform steps, and
        the frontier with its events (``store.commit``). A run that has nothing left for a box --
        it only branched and merged -- reaches its outcome here and ends with no box ever started
        (M09 *Platform steps and box steps*): it is moved to ``running`` with ``run.run.started``
        in the same transaction, so its history still reads queued, started, steps, end.
        """
        claim, ctx = active.claim, active.ctx
        run_uuid = str(to_uuid(claim.run_id, "run"))
        if self._workflows is None:
            raise ApiError("platform.unavailable", status=503, details={"operation": "m08"})
        async with scoped_transaction(self._engine, ctx) as conn:
            pinned = await load_state(conn, claim.run_id)
        try:
            graph = await read_frozen(self._workflows, ctx, pinned)
        except UnsupportedLanguage:
            active.verdict = ("failed", "expression.language_unsupported", None)
            return False
        active.graph = graph
        for _ in range(_WORKFLOW_PASSES):
            try:
                async with scoped_transaction(self._engine, ctx) as conn:
                    row = (await conn.execute(_LOCK_RUN, {"id": run_uuid})).one_or_none()
                    live = (await conn.execute(_LEASE_LIVE, {"id": run_uuid})).scalar_one_or_none()
                    if row is None or row.fencing != claim.fencing or not live:
                        raise _Superseded
                    result = await self._workflow_pass_locked(active, graph, conn)
            except _Superseded:
                # Nothing of this pass is kept: no child it started, no wait it wrote.
                active.verdict = ("failed", "superseded", None)
                return False
            status, cancel, frontier, notices, needs_box = result
            # Persist before notify: the pending actions this pass created are committed now.
            await send_now(self._notifications, ctx, notices)
            if not frontier.effects:
                break
            # The commit stopped at its round cap with effects still to perform: they are stored
            # with the frontier, and the next pass performs them rather than leaving the run
            # stalled on them.
        return self._after_workflow_pass(active, status, cancel, frontier, needs_box)

    async def _workflow_pass_locked(
        self, active: ActiveRun, graph: Any, conn: Any
    ) -> tuple[str, dict[str, Any] | None, Any, list[Any], bool]:
        """``_workflow_pass`` under the run's row lock, its claim checked; raises ``_Superseded``
        when the frontier's save no longer matches the claim, which rolls the pass back."""
        claim, ctx = active.claim, active.ctx
        run_uuid = str(to_uuid(claim.run_id, "run"))
        state = await load_state(conn, claim.run_id)
        ended_before = state.frontier is not None and state.frontier.outcome is not None
        interp = interpreter_for(graph, state)
        # Timers A15 woke, pending actions answered, children that ended and events delivered
        # while the run waited resume first (once: a resumed step leaves ``parked``), so what
        # they make ready runs in this pass.
        await wake_waits(conn, claim.run_id, interp)
        # The children this pass asks for start before the box decision: a detached
        # sub-workflow completes as soon as its child exists, and what follows it may be a
        # box step. The claim was checked under the lock above, so the save below matches;
        # if it did not, the pass rolls back with them.
        await self._children.perform(conn, ctx, claim.run_id, interp)
        frontier = interp.frontier
        needs_box = frontier.outcome is None and bool(frontier.box_queue or frontier.assigned)
        if not needs_box:
            moved = await conn.execute(
                _RUNNING_NO_BOX,
                {"id": run_uuid, "fencing": claim.fencing, "resumed": RESUMED},
            )
            if moved.rowcount:
                started = [RunEventIn(type="run.run.started", payload={})]
                if active.resumed:
                    # The wait it came back from; no box, so none is named.
                    started.append(
                        RunEventIn(
                            type="run.run.resumed",
                            payload={"run_id": claim.run_id, "wait_kind": active.wait_kind},
                        )
                    )
                await insert_events(
                    conn,
                    ctx.tenant_id,
                    claim.run_id,
                    started,
                    Actor(kind="system", id="oaf-orchestrator-worker"),
                )
        if not await commit(
            conn,
            ctx,
            claim.run_id,
            claim.fencing,
            interp,
            ended_before=ended_before,
            summary_only=state.summary_only,
            children=self._children,
        ):
            raise _Superseded
        status = (await conn.execute(_STATUS_AT, {"id": run_uuid})).one().status
        cancel = None
        if parked_on_waits(frontier) and status != "waiting":
            # Nothing left but waits, and the run was asked to cancel (``commit`` leaves such
            # a run running): its lease holder ends it, as it would any cancel.
            cancel = (
                await conn.execute(
                    _CANCEL_REQUEST, {"id": run_uuid, "type": CANCEL_REQUESTED_EVENT}
                )
            ).scalar_one_or_none()
        return status, cancel, frontier, list(interp.notices), needs_box

    def _after_workflow_pass(
        self,
        active: ActiveRun,
        status: str,
        cancel: dict[str, Any] | None,
        frontier: Any,
        needs_box: bool,
    ) -> bool:
        """What the claim does after a committed workflow pass: park, end, or start its box."""
        if parked_on_waits(frontier):
            if status == "waiting":
                # Waiting on timers and people only: the claim is given up with no box (``drive``
                # parks it), and A15 or an answer queues the run again.
                active.parked = True
            else:
                _apply_cancel(active, cancel or {})
            return False
        outcome = frontier.outcome
        if outcome is not None:
            if outcome.status == "succeeded":
                active.output = outcome.output
                active.verdict = ("succeeded", None, None)
            elif outcome.status == "timed_out":
                active.verdict = ("timed_out", outcome.reason, outcome.reason)
            else:
                active.failed_step = outcome.failed_step
                active.verdict = ("failed", outcome.reason or "failed", None)
            return False
        if not needs_box:
            # Nothing ready, nothing for the box and no outcome: a frontier this build cannot
            # move (a wait kind of a later task). Failed with a reason rather than left to time out.
            active.verdict = ("failed", "workflow_stalled", None)
            return False
        return True

    async def _workflow_spec(self, active: ActiveRun, pins: Any) -> BoxSpec:
        """The workflow box (M09 *The step executor*): ``kind = "workflow"``, the one workflow image
        by digest, the run's limits. No engine spec: the executor asks for its steps with
        ``get_step_work`` under the run's credential.

        **Packages and routes** (OpenAgenticFramework#671): the packages of the graph's
        ``tool_pins`` and the broker bindings of its ``bound_connections``, by the functions an
        agent box uses; a graph with neither makes no M05 call. No connection is minted or injected
        into this box: a step is given broker routes only, so a secret placed in the box would be
        there for nothing that may use it."""
        if self._workflow_image is None:
            raise ApiError("engine.not_found", status=404, details={"engine": "workflow"})
        graph = active.graph
        if graph is None:  # set by the pass that asked for this box
            raise ApiError("platform.internal", status=500, details={"reason": "no_graph"})
        connections = await connection_routes(
            active.ctx,
            tools=self._tools,
            connection_ids=graph.bound_connections,
            broker_url=self._addresses.broker_url,
        )
        return BoxSpec(
            run_id=active.run_id,
            fencing=active.claim.fencing,
            kind="workflow",
            image=self._workflow_image,
            limits=Limits(
                cpu=self._cpu,
                memory_mb=self._memory_mb,
                disk_mb=self._disk_mb,
                run_time_s=pins.max_run_time_s,
            ),
            routes=list(connections.bindings),
            packages=package_pins(graph.tool_pins.values()),
            runner_labels=[],
            run_token=active.claim.run_token,
            engine_spec=None,
            # OpenAgenticFramework#55: the mode frozen at the start. None (a run started before
            # 0004g in a workspace with no row) is listed_only.
            web_access=pins.web_access,
        )

    async def _agent_spec(self, active: ActiveRun, pins: Any) -> BoxSpec:
        """An agent run's box: its frozen version, its engine, its routes and its git binding."""
        claim, ctx = active.claim, active.ctx
        # The run's pin, read again at this claim: its version, or a test run's snapshot --
        # never the agent's draft or current version, so a resume runs what the run started on.
        if pins.definition_kind == "quick_agent":
            # An inline agent is its own node of the parent's pinned graph, read from M08, never
            # an M06 agent (OpenAgenticFramework#741).
            if self._workflows is None:
                raise ApiError("platform.unavailable", status=503, details={"operation": "m08"})
            quick = DefinitionRef(
                kind="quick_agent",
                id=pins.definition_id,
                version=pins.definition_version,
                test_snapshot_id=pins.test_snapshot_id,
                node_id=pins.node_id,
            )
            frozen = await read_quick_agent(self._workflows, ctx, quick)
        else:
            definition = DefinitionRef(
                kind="agent",
                id=pins.definition_id,
                version=pins.definition_version,
                test_snapshot_id=pins.test_snapshot_id,
            )
            frozen = await read_definition(self._agents, ctx, definition)
        if active.long_lived:
            # oaf-kernel#175: the agent's own idle pause, from the version the run is pinned to.
            active.idle_pause_s = frozen.limits.idle_pause_s
        # The run's own pins, not the definition's: a published version is frozen, and the
        # engine the run starts with is the one recorded when it was queued.
        engines = await self._engines_of(ctx, pins)
        descriptor = get_engine_in(engines, pins.engine_id, pins.engine_version)
        routes = await self._routes(ctx, frozen.model.provider_ids)
        # Slice 2: the bound repository, read from M05 with the run's own credential. ``None``
        # for an agent with no ``git`` setting, whose spec then carries no connection route,
        # no workspace and no checkout.
        git = await resolve_git_binding(
            ctx,
            run_id=claim.run_id,
            frozen=frozen,
            tools=self._tools,
            broker_url=self._addresses.broker_url,
        )
        # Phase 3: every bound connection's routes, read from M05 with the run's own credential,
        # less the two routes the git binding above already bound -- by route name, so another
        # route of the git connection still reaches the box.
        connections = await connection_routes(
            ctx,
            tools=self._tools,
            connection_ids=frozen.bound_connection_ids,
            broker_url=self._addresses.broker_url,
            skip_routes=() if git is None else {b.route for b in git.bindings},
        )
        # oaf-kernel#179: the model calls the run already made, read under this claim. A count
        # that cannot be read raises, and the start fails: never a box counted from zero.
        # oaf-runner#94: a long-lived run with a current input counts that input's calls only.
        async with scoped_transaction(self._engine, ctx) as conn:
            counted = await input_steps(conn, claim.run_id)
        return build_box_spec(
            run_id=claim.run_id,
            fencing=claim.fencing,
            frozen=frozen,
            descriptor=descriptor,
            run_token=claim.run_token,
            run_time_s=pins.max_run_time_s,
            cpu=self._cpu,
            memory_mb=self._memory_mb,
            disk_mb=self._disk_mb,
            routes=routes,
            task_input=pins.input or {},
            model_calls_used=counted.model_calls_used,
            input_seq=counted.input_seq,
            untrusted_input_seen=bool(pins.untrusted_input_seen),
            idle_pause_s=frozen.limits.idle_pause_s if active.long_lived else None,
            workspace_snapshot=_paused_snapshot(active, pins),
            addresses=self._addresses,
            git=git,
            workspace_mb=self._workspace_mb,
            thread_id=pins.thread_id,
            conversation=pins.conversation or (),
            packages=package_pins(tool.pin for tool in frozen.tools),
            connections=connections,
            # 0003z: the cap fixed when the run was queued (an awaited child's, P3S-18).
            spend_cap=pins.max_spend,
            # OpenAgenticFramework#55: the mode frozen at the start. None (a run started before
            # 0004g in a workspace with no row) is listed_only.
            web_access=pins.web_access,
        )

    async def _assistant_spec(self, active: ActiveRun, pins: Any) -> BoxSpec:
        """An assistant run's box (``agent_runs.assistant``; glue#377): M15's definition, read now
        with the claim's own run credential so a resume rebuilds it, on the newest ``minimal``
        engine this installation runs.

        The provider is the one the run's scope recorded at start (R22): the definition's
        ``provider_ref`` must be the start input's ``model``, or the run fails here rather than
        handing the box a model its broker would refuse. The run time never exceeds the row's.
        """
        claim, ctx = active.claim, active.ctx
        if self._assistant is None:
            raise ApiError(
                "platform.unavailable", status=503, details={"operation": "m15.definition"}
            )
        definition = await self._assistant.get_assistant_definition(ctx, claim.run_id)
        if definition.provider_ref != assistant_model(pins.input or {}):
            logger.error(
                "an assistant run's definition names another model than its start",
                extra={"run_id": claim.run_id, "fencing": claim.fencing},
            )
            raise ApiError("platform.internal", status=500)
        # **The row wins once it has a pin.** An assistant run is queued without one and takes the
        # installation's current minimal engine at its FIRST launch. A later claim -- a retry, a
        # resume, or a takeover of an earlier claim's box -- must use what that first launch
        # recorded, not whatever is current now.
        #
        # A review round found the divergence the other way round: choosing the current engine on
        # every claim while ``COALESCE`` kept the row's original meant ``active.can_resume`` could
        # describe one version while ``_require_resumable`` read another off the row -- and the row
        # is what the ledger trusts to decide whether a wait may stop the box. One side would have
        # been wrong, and with ``_take_over_earlier_box`` the box could be an earlier claim's while
        # the record named a newer engine.
        descriptor: EngineDescriptor | None
        engines = await self._engines_of(active.ctx, pins)
        if pins.engine_id is not None and pins.engine_version is not None:
            descriptor = get_engine_in(
                with_diagnostic(engines, self._diagnostic_image),
                pins.engine_id,
                pins.engine_version,
            )
        else:
            descriptor = assistant_engine(engines)
            if descriptor is None:
                raise ApiError(
                    "engine.not_found", status=404, details={"engine": ASSISTANT_ENGINE_ID}
                )
            # Only a first launch records: the row had neither column, so the pair cannot be torn.
            active.launched_engine = (descriptor.engine_id, descriptor.version)
        frozen = assistant_frozen(definition, descriptor)
        if active.long_lived:
            active.idle_pause_s = definition.limits.idle_pause_s
        run_time_s = assistant_run_time_s(int(pins.max_run_time_s), definition.limits)
        started = pins.started_at or self._now()
        active.deadline = min(active.deadline, started + timedelta(seconds=run_time_s))
        routes = await self._routes(ctx, frozen.model.provider_ids)
        async with scoped_transaction(self._engine, ctx) as conn:
            counted = await input_steps(conn, claim.run_id)
        return build_box_spec(
            run_id=claim.run_id,
            fencing=claim.fencing,
            frozen=frozen,
            descriptor=descriptor,
            run_token=claim.run_token,
            run_time_s=run_time_s,
            cpu=self._cpu,
            memory_mb=self._memory_mb,
            disk_mb=self._disk_mb,
            routes=routes,
            task_input=pins.input or {},
            model_calls_used=counted.model_calls_used,
            input_seq=counted.input_seq,
            untrusted_input_seen=bool(pins.untrusted_input_seen),
            idle_pause_s=definition.limits.idle_pause_s if active.long_lived else None,
            workspace_snapshot=_paused_snapshot(active, pins),
            addresses=self._addresses,
            spend_cap=pins.max_spend,
            memory_binding=definition.memory_binding,
            web_access=pins.web_access,
            # The oaf/assistant copy M15 fixed for this run (oaf-orchestrator#6): the same pin
            # get_run_pins answers, so M05's package_mounts admits it for this run's box.
            packages=package_pins(tool.pin for tool in frozen.tools),
        )

    async def _system_spec(self, active: ActiveRun, pins: Any) -> BoxSpec:
        """A knowledge ingestion run's box (``agent_runs.ingestion``): ``kind = "system"``, the
        ingestion image by digest, the embedding provider's route when the input names one (asked
        of M04 with the run's credential, so a removed provider fails the run here), the run's
        own time and this installation's resources. No engine spec, no packages, no connection:
        the box reads its input with ``getRun`` on its own run."""
        if self._ingestion_image is None:
            raise ApiError("engine.not_found", status=404, details={"engine": INGESTION_TASK})
        start = IngestionStart.model_validate(pins.input or {})
        wanted = (
            frozenset()
            if start.embedding_model is None
            else frozenset({start.embedding_model.provider_id})
        )
        routes = await self._routes(active.ctx, wanted)
        return system_box_spec(
            run_id=active.run_id,
            fencing=active.claim.fencing,
            image=self._ingestion_image,
            run_token=active.claim.run_token,
            cpu=self._cpu,
            memory_mb=self._memory_mb,
            disk_mb=self._disk_mb,
            run_time_s=pins.max_run_time_s,
            provider_ids=[route.provider_id for route in routes],
            credential_free_hosts=ingestion_hosts(start),
        )

    async def _diagnostic_spec(self, active: ActiveRun, pins: Any) -> BoxSpec:
        """A diagnostic run's box (contract M9 *The diagnostic task*): ``kind = "diagnostic"``,
        the diagnostic image by digest, the one provider route its input names (asked of M04 with
        the run's credential, so a removed provider fails the run here with M04's code), and the
        run's own limits. No engine spec: the box reads its script with ``getRun``."""
        if self._diagnostic_image is None:
            raise ApiError(
                "engine.not_found",
                status=404,
                details={
                    "engine": DIAGNOSTIC_ENGINE_ID,
                    "engine_version": DIAGNOSTIC_ENGINE_VERSION,
                },
            )
        script = DiagnosticInput.model_validate(pins.input or {})
        provider_ids = frozenset() if script.provider_id is None else {script.provider_id}
        routes = await self._routes(active.ctx, frozenset(provider_ids))
        own = script.limits
        return diagnostic_box_spec(
            run_id=active.run_id,
            fencing=active.claim.fencing,
            image=self._diagnostic_image,
            run_token=active.claim.run_token,
            cpu=(own.cpu if own is not None and own.cpu is not None else self._cpu),
            memory_mb=(
                own.memory_mb if own is not None and own.memory_mb is not None else self._memory_mb
            ),
            disk_mb=(own.disk_mb if own is not None and own.disk_mb is not None else self._disk_mb),
            run_time_s=pins.max_run_time_s,
            provider_ids=[route.provider_id for route in routes],
        )

    async def drive(self, active: ActiveRun) -> None:
        """Watch the run until it ends, holding its lease while it runs."""
        if active.verdict is not None:
            # Nothing to watch: the start already decided. Recorded here so that every run,
            # however it ended, ends in one place and in one order.
            status, reason, limit_hit = active.verdict
            await self._end(active, status, reason, limit_hit)
            return
        if active.heartbeat is None:
            # A run handed to ``drive`` without ``claim_and_start``; the lease is held all the same.
            active.heartbeat = asyncio.create_task(self._heartbeat(active))
        try:
            while await self._advance_or_retry(active):
                await asyncio.sleep(self._poll_s)
            await self._settle_heartbeat(active)
        except BaseException:
            await self._stop_heartbeat(active)
            raise
        if active.abandoned and active.verdict is None and not active.parked:
            # Uncertain whether the claim is still held, and nothing definite came from the run:
            # stop, write nothing, leave the run to the reaper. A verdict the run's own stream
            # gave still ends it below, behind the fencing match.
            await self._abandon(active)
            return
        if active.verdict is None and active.parked:
            await self._park(active)
            return
        if active.verdict is not None and active.requeue:
            await self._requeue(active)
            return
        status, reason, limit_hit = active.verdict or ("failed", "box_lost", None)
        await self._end(active, status, reason, limit_hit)

    async def _advance_or_retry(self, active: ActiveRun) -> bool:
        """``advance``, read again on the next pass when the database connection was lost.

        A connection that dies under a read (the peer restarted or moved, or one of the bounds in
        ``worker_main.worker_connect_args`` ran out) is not the run's failure: the pool connects
        afresh on the next pass and the run carries on under the same claim, which the heartbeat
        keeps renewing. The retries are bounded by the lease: once reads have failed for that
        long the error is raised, ``drive`` gives the claim up, and the reaper decides the run,
        as for a worker that died (oaf-orchestrator#69).
        """
        try:
            more = await self.advance(active)
        except _CONNECTION_LOST as exc:
            if _stopped(active):
                # The heartbeat gave the claim up meanwhile: nothing more is read.
                return False
            now = time.monotonic()
            if active.reads_failing_since is None:
                active.reads_failing_since = now
            if now - active.reads_failing_since >= self._lease_s:
                raise
            logger.warning(
                "reading the run failed (%s); reading again on the next pass",
                type(exc).__name__,
                extra={"run_id": active.run_id, "fencing": active.claim.fencing},
            )
            return True
        active.reads_failing_since = None
        return more

    async def advance(self, active: ActiveRun) -> bool:
        """Read what is new in the run's stream and decide; ``False`` once the run has a verdict.

        The time limit is checked **before** the stream, so a run whose box is producing events
        faster than the worker reads them still ends on time rather than whenever the stream
        happens to go quiet. It is read on the database's clock (``_PAST_LIMIT``), never the
        worker's, so a worker whose clock runs fast cannot end a live run early.
        """
        if _stopped(active):
            return False
        async with scoped_transaction(self._engine, active.ctx) as conn:
            past = (
                await conn.execute(_PAST_LIMIT, {"id": str(to_uuid(active.run_id, "run"))})
            ).one()
            if self._limit_passed(active, past):
                return False
            batch = await read_events(
                conn, active.ctx.tenant_id, active.run_id, active.position, 200
            )
        if batch.reset:
            # The store's epoch moved under this worker: its position names nothing in the stream
            # it is now reading. Back to the start, and read again on the next pass rather than
            # acting on a page whose place in the run's history is unknown.
            active.position = None
            return True
        for event in batch.items:
            active.position = EventCursor(event.epoch, event.seq)
            if event.type == _OUTPUT:
                # The one place contract M9 section 4's ``run.output.produced`` payload is read.
                # Both shapes it can take are accepted: the output under an ``output`` key, or the
                # payload itself being the output.
                payload = event.payload
                value = payload.get("output", payload)
                active.output = value if isinstance(value, dict) else {"output": value}
            elif event.type == _ENGINE_FINISHED:
                active.verdict = ("succeeded", None, None)
            elif event.type == _ENGINE_FAILED:
                active.verdict = ("failed", str(event.payload.get("code") or "engine_failed"), None)
                step = event.payload.get("step_id")
                active.failed_step = step if isinstance(step, str) else None
            elif event.type == _LIMIT:
                limit = str(event.payload.get("limit") or "unknown")
                active.verdict = ("timed_out", limit, limit)
            elif event.type == _BOX_LOST:
                if active.verdict is not None:
                    # The engine reported its end first: the box going away after that is
                    # the end of a run already decided, not a loss.
                    continue
                active.verdict = ("failed", "box_lost", None)
                if self._may_retry(active):
                    active.requeue = True
            elif event.type == CANCEL_REQUESTED_EVENT:
                # A person asked to cancel the run. The lease holder applies it, in the run-end
                # order: the terminal state and ``run.run.cancelled``, then ``stop_box``, then the
                # revocations (``_end``).
                _apply_cancel(active, event.payload)
            elif event.type == _WAITING and event.payload.get("wait_kind") == "input":
                # The pause's own event, written by this claim just before it parks; never read
                # back by it (``_maybe_pause`` parks at once), so a later claim's stream skips it.
                continue
            elif event.type == _WAITING and not active.can_resume:
                # Its engine cannot resume: the box, the claim and the credential stay while it
                # waits, with its run-time limit still counting (contract M9 section 2).
                active.holding = True
                active.wait_kind = str(event.payload.get("wait_kind") or "pending_action")
            elif event.type == _WAITING:
                # A pending action holds the run. Nothing after it in this page is acted on: the
                # box is about to be stopped, and the resume is a new claim's.
                active.parked = True
                return False
            elif event.type == _BOX_EXITED and active.verdict is None:
                # The box is gone and the engine said nothing terminal: that is a failure, and
                # naming it ``box_exited`` rather than ``box_lost`` keeps "the box went away under
                # us" apart from "the box stopped without finishing".
                active.verdict = ("failed", "box_exited", None)
                if self._may_retry(active):
                    active.requeue = True
        if active.verdict is None and active.holding:
            await self._check_held_wait(active)
        elif active.verdict is None and active.long_lived and not active.parked:
            await self._maybe_pause(active)
        return active.verdict is None and not active.parked

    # --- waiting ------------------------------------------------------------------------------

    def _limit_passed(self, active: ActiveRun, past: Any) -> bool:
        """Whether the run is out of time, as the database's clock read it: ``past`` carries
        ``past_parent_deadline`` and ``past_run_time`` (``_PINS`` at the claim, ``_PAST_LIMIT``
        just before ``start_box`` and on every pass of ``advance``). The worker's own clock is
        never asked, so its skew cannot start a box after the limit nor time out a run inside it.
        When the run is out of time the verdict is ``timed_out`` naming the limit that passed --
        the earlier one when both have (issue 56: a run reclaimed after its limit must not get a
        box)."""
        past_parent, past_own = bool(past.past_parent_deadline), bool(past.past_run_time)
        if not (past_parent or past_own):
            return False
        if past_parent and past_own:
            limit = active.deadline_limit
        else:
            limit = PARENT_LIMIT if past_parent else "max_run_time"
        active.verdict = ("timed_out", limit, limit)
        return True

    async def _take_over_earlier_box(
        self, active: ActiveRun, run_uuid: str, row_box_id: str | None
    ) -> None:
        """Name the box an earlier claim of the run started, so the run end stops it: the row's
        ``box_id``, or (the reaper's requeue clears that column) the box the run's last
        ``run.run.started`` named. ``None`` on a first claim."""
        async with scoped_transaction(self._engine, active.ctx) as conn:
            last_box = (await conn.execute(_LAST_BOX, {"id": run_uuid})).scalar_one_or_none()
        active.box_id = row_box_id or last_box

    async def apply_deadlines(self) -> int:
        """Apply every passed pending-action deadline (A15), once each; how many were applied."""
        return await apply_due_deadlines(self._engine)

    async def reap_expired(self) -> list[ExpiredRun]:
        """Sweep every lapsed lease (A21) and log what became of each run.

        A21 writes the row and its events in one transaction. Nothing of the run end is left for
        this process to finish: the dead claim's run credential and broker tokens expired with its
        lease (0003b), a requeued run's next claim revokes them anyway (A13), and the box is M10's
        sweeper's, which removes a box whose claim A20 no longer calls current.
        """
        reaped = await claim_expired_runs(self._engine)
        for run in reaped:
            logger.warning(
                "lease lapsed; run %s",
                run.outcome,
                extra={"run_id": run.run_id, "fencing": run.fencing, "outcome": run.outcome},
            )
        return reaped

    async def _park(self, active: ActiveRun) -> None:
        """Give the claim up while the run waits: the box, then the claim's credentials.

        The same order as a run end, without the terminal state (contract M9 *Run credentials,
        claims, waiting and run end*: a waiting run of an engine that can resume holds no box, no
        claim and no credential). **The box is stopped while the lease is still on the row**, so
        an answer that arrives meanwhile cannot queue the run for a second box: it is recorded as
        ``resume_requested`` and applied here, in the statement that gives the lease up. Then the
        claim's run credential is revoked, last. Broker tokens are revoked by run id, so only after
        re-reading that the run is still at this generation.
        """
        await self._stop_heartbeat(active)
        run_uuid = str(to_uuid(active.run_id, "run"))
        try:
            async with scoped_transaction(self._engine, active.ctx) as conn:
                marked = (
                    await conn.execute(
                        _CANCEL_MARKED,
                        {
                            "id": run_uuid,
                            "fencing": active.claim.fencing,
                            "cancel": CANCEL_REQUESTED,
                        },
                    )
                ).scalar_one_or_none()
                request = None
                if marked:
                    request = (
                        await conn.execute(
                            _CANCEL_REQUEST, {"id": run_uuid, "type": CANCEL_REQUESTED_EVENT}
                        )
                    ).scalar_one_or_none()
        except Exception:
            marked = False
        if marked:
            # Cancelled while this claim held it, before it went waiting: the run ends cancelled
            # through the run-end order (terminal state and event, the box, the credentials), and
            # its open action is cancelled with it. Never parked, so no answer can resume it.
            _apply_cancel(active, request or {})
            status, reason, limit_hit = active.verdict or ("cancelled", None, None)
            await self._end(active, status, reason, limit_hit)
            return
        if active.box_id is not None:
            reason = "paused" if active.paused else "waiting"
            await self._attempt(
                active, "stop_box", self._runner.stop_box(active.ctx, active.box_id, reason)
            )
        if await self._still_this_claim(active):
            await self._attempt(
                active,
                "revoke_broker_tokens",
                self._identity.revoke_broker_tokens(active.ctx, active.run_id),
            )
        try:
            async with scoped_transaction(self._engine, active.ctx) as conn:
                moved = (
                    await conn.execute(
                        _PARK,
                        {
                            "id": run_uuid,
                            "fencing": active.claim.fencing,
                            "cancel": CANCEL_REQUESTED,
                            "resume": RESUME_REQUESTED,
                            "timeout": TIMEOUT_REQUESTED,
                            "resumed": RESUMED,
                        },
                    )
                ).scalar_one_or_none()
                if moved == "failed":
                    await insert_events(
                        conn,
                        active.ctx.tenant_id,
                        active.run_id,
                        [
                            RunEventIn(
                                type="run.run.failed",
                                payload={
                                    "run_id": active.run_id,
                                    "reason": "pending_action_timeout",
                                },
                            )
                        ],
                        Actor(kind="system", id="oaf-orchestrator-worker"),
                    )
        except Exception:
            # The credential may already have lapsed (a slow stop). The lease is then gone too, and
            # A15 applies a recorded answer once it sees that; nothing here is lost.
            logger.exception(
                "giving up the waiting run's lease failed; A15 applies what it owes",
                extra={"run_id": active.run_id, "fencing": active.claim.fencing},
            )
        await self._attempt(
            active, "revoke_run_credential", self._identity.revoke_run_credential(active.ctx)
        )

    # --- long-lived runs and held waits (P3-5c) ------------------------------------------------

    async def _engines_of(self, ctx: TenantContext, pins: Any) -> tuple[EngineDescriptor, ...]:
        """The descriptors a run's engine resolves against (M09 *Amendments (2026-12-09,
        OpenAgenticFramework#33)* points 2 and 4): its recorded generation's, read with the run's
        credential, or the descriptor file's for a run that records none (queued by an
        orchestrator from before the generation, or while the api records none)."""
        if pins.release_generation is None:
            return self._descriptors
        if self._generations is None:
            raise ApiError("platform.unavailable", status=503, details={"operation": "m05"})
        stored = await self._generations.get_release_generation(ctx, pins.release_generation)
        return tuple(stored.engine_descriptors)

    def _can_resume(self, engine_id: str | None, engine_version: str | None) -> bool:
        """``can_resume`` of the run's own engine pin, the built-in diagnostic engine included
        (as production wires it, ``worker_main.load_descriptors``). An engine this installation
        does not run cannot resume: its run keeps its box rather than being stopped on a guess."""
        if engine_id is None or engine_version is None:
            return False
        engines = with_diagnostic(self._descriptors, self._diagnostic_image)
        try:
            return get_engine(engines, engine_id, engine_version).can_resume
        except ApiError:
            return False

    async def _check_held_wait(self, active: ActiveRun) -> None:
        """A held wait, read from the row: resumed in this box once A15 marks it
        ``resume_requested``; failed on a ``fail_run`` deadline (``timeout_requested``); and,
        if a person cancelled it meanwhile (the run is terminal), cleaned up through the run end,
        which writes nothing to the run and stops this claim's box."""
        run_uuid = str(to_uuid(active.run_id, "run"))
        async with scoped_transaction(self._engine, active.ctx) as conn:
            row = (await conn.execute(_HELD_STATE, {"id": run_uuid})).one_or_none()
            if row is None or row.fencing != active.claim.fencing:
                return  # no longer this claim's: the heartbeat finds that out and stops
            if row.status in ("succeeded", "failed", "cancelled", "timed_out"):
                active.verdict = (row.status, row.status_reason, None)
                return
            if row.status != "waiting":
                return
            if row.status_reason == TIMEOUT_REQUESTED:
                active.verdict = ("failed", "pending_action_timeout", None)
                return
            if row.status_reason != RESUME_REQUESTED:
                return
            if not await resume_held_wait(conn, active.run_id, active.claim.fencing):
                return
            await insert_events(
                conn,
                active.ctx.tenant_id,
                active.run_id,
                [
                    RunEventIn(
                        type="run.run.resumed",
                        payload={
                            "run_id": active.run_id,
                            "wait_kind": active.wait_kind,
                            "box_id": active.box_id,
                        },
                    )
                ],
                Actor(kind="system", id="oaf-orchestrator-worker"),
            )
        active.holding = False

    async def _maybe_pause(self, active: ActiveRun) -> None:
        """Pause an idle long-lived run, or end it if its agent was stopped or its assistant
        conversation ended (``long_lived.pause``).

        Read at most every ``idle_check_every_s``. The idle period is the run's own
        ``idle_pause_s``, or the shorter ``pressure_idle_s`` while a run waits for a worker
        (``_runs_waiting``; contract M09, amended 2026-11-26, oaf-orchestrator#147). Idle, a run
        of a stopped agent has drained its queue and finished its last input, so it ends
        ``succeeded`` (P3S-12) rather than pausing: nothing more can be sent to it. An assistant
        run whose conversation M15 says has ended ends the same way. Otherwise a run whose engine
        can resume is snapshotted and paused; one whose engine cannot is left running in its box
        (ruling T5). A snapshot that is refused leaves the run running too, asked again after
        another idle period.
        """
        if active.box_id is None:
            return
        now = time.monotonic()
        if active.idle_checked_at is not None and (
            now - active.idle_checked_at < self._idle_check_every_s
        ):
            return
        active.idle_checked_at = now
        period = active.idle_pause_s
        shortest = min(period, self._pressure_idle_s)
        async with scoped_transaction(self._engine, active.ctx) as conn:
            if not await is_idle(conn, active.run_id, shortest):
                return
            full = shortest == period or await is_idle(conn, active.run_id, period)
        if not full:
            if not (active.can_resume or active.assistant):
                return  # nothing the pressure could pause or end early: no query per second
            if not await self._runs_waiting(active):
                return
            period = shortest  # the pause, and its locked re-read, answer to this period
        if active.assistant and await self._conversation_ended(active, now, period):
            # Decided under the row lock, and marked there: an input that waited on the lock is
            # refused by ``queue_input`` from here to the terminal write (#147).
            async with scoped_transaction(self._engine, active.ctx) as conn:
                closing = await mark_closing(conn, active.run_id, active.claim.fencing, period)
            if closing:
                active.verdict = ("succeeded", CONVERSATION_CLOSED_REASON, None)
            return
        if active.agent_id is not None and await self._agent_stopped(active, active.agent_id):
            # The stop is known first, then the queue is read again under the run's row lock: an
            # input committed before this lock is seen and delivered (the run carries on), and one
            # sent after it meets the stop under the same lock in ``sendRunInput`` and is refused.
            async with scoped_transaction(self._engine, active.ctx) as conn:
                drained = await idle_under_lock(conn, active.run_id, active.claim.fencing, period)
            if drained:
                active.verdict = ("succeeded", "agent_stopped", None)
            return
        if not active.can_resume:
            return
        if active.pause_retry_at is not None and now < active.pause_retry_at:
            return
        try:
            with idempotency_key(_step_key(active, f"snapshot_workspace:{now:.3f}")):
                snapshot = await self._runner.snapshot_workspace(
                    active.ctx, active.box_id, active.claim.fencing
                )
        except (ApiError, httpx.HTTPError) as exc:
            # Not paused: the run keeps its box, as one whose engine cannot resume does, and the
            # snapshot is asked for again after another idle period. M10 resumes a box whose store
            # failed (``box.snapshot_failed``), so the run carries on in it meanwhile.
            active.pause_retry_at = now + period
            logger.warning(
                "workspace snapshot refused (%s); the run keeps its box",
                getattr(exc, "code", type(exc).__name__),
                extra={"run_id": active.run_id, "fencing": active.claim.fencing},
            )
            return
        async with scoped_transaction(self._engine, active.ctx) as conn:
            paused = await mark_paused(
                conn, active.ctx, active.run_id, active.claim.fencing, snapshot, period
            )
        if not paused:
            # The box is quiesced and M10 has no call that thaws it: hand the run to a fresh box
            # restored from this snapshot instead of keeping a frozen one (``long_lived.pause``).
            async with scoped_transaction(self._engine, active.ctx) as conn:
                paused = await mark_snapshot_woken(
                    conn, active.ctx, active.run_id, active.claim.fencing, snapshot
                )
            if not paused:
                logger.warning(
                    "pause refused after the snapshot and the claim is no longer this worker's",
                    extra={"run_id": active.run_id, "fencing": active.claim.fencing},
                )
                return
        active.paused = True
        active.parked = True

    async def _runs_waiting(self, active: ActiveRun) -> bool:
        """Whether a run has waited at least ``pressure_wait_s`` in the queue, by A30
        (``oaf.queue_depth()``: two numbers, no tenant, no run). It counts a run its tenant's cap
        holds back too; pausing for it is a cost accepted by the contract, never a fault.

        A count that cannot be read is no pressure: the run keeps its own idle period, which is
        what it had before this rule, and the failure is logged rather than answered as one."""
        try:
            async with no_tenant_transaction(self._engine) as conn:
                found = (await conn.execute(_QUEUE_DEPTH)).one()
        except DBAPIError:
            now = time.monotonic()
            if self._depth_warned_at is None or now - self._depth_warned_at >= 60:
                self._depth_warned_at = now
                logger.warning(
                    "the queue depth could not be read; the run keeps its own idle period",
                    extra={"run_id": active.run_id, "fencing": active.claim.fencing},
                    exc_info=True,
                )
            return False
        now = time.monotonic()
        if not found.depth:
            self._queue_seen_since = None
            return False
        # Measured here, not by A30's ``oldest_wait_s``: ``queued_at`` is not reset when a paused
        # run is queued again, so a resumed run would read as long-waiting at once and pause every
        # idle run in the installation in the second before a free worker claims it.
        if self._queue_seen_since is None:
            self._queue_seen_since = now
        return now - self._queue_seen_since >= self._pressure_wait_s

    async def _conversation_ended(self, active: ActiveRun, now: float, period: float) -> bool:
        """Whether M15 says the assistant run's conversation has ended: its definition read answers
        ``assistant.conversation_closed`` (a completed onboarding; M15, amended 2026-11-26). Asked
        with the claim's run credential, at most once per idle period. Any other answer -- the
        definition, another refusal, an unreachable M15 -- is not an end: the run is paused."""
        if self._assistant is None:
            return False
        if active.ended_asked_at is not None and now - active.ended_asked_at < period:
            return False
        active.ended_asked_at = now
        try:
            await self._assistant.get_assistant_definition(active.ctx, active.run_id)
        except ApiError as exc:
            if exc.code == CONVERSATION_CLOSED:
                return True
            logger.warning(
                "M15 refused the definition at idle (%s); the run is not ended",
                exc.code,
                extra={"run_id": active.run_id, "fencing": active.claim.fencing},
            )
        except Exception:  # noqa: BLE001 -- any other failure is "not ended", never a crash
            logger.warning(
                "M15 could not be asked whether the conversation ended; the run is not ended",
                extra={"run_id": active.run_id, "fencing": active.claim.fencing},
                exc_info=True,
            )
        return False

    async def _agent_stopped(self, active: ActiveRun, agent_id: str) -> bool:
        """Whether M06 no longer publishes the run's agent (``agent.not_published``). Any other
        answer, a refusal or an unreachable M06, is not a stop: the run carries on."""
        try:
            await self._agents.current_published(active.ctx, agent_id)
        except ApiError as exc:
            if exc.code == "agent.not_published":
                return True
            logger.warning(
                "could not ask whether the agent was stopped (%s)",
                exc.code,
                extra={"run_id": active.run_id, "fencing": active.claim.fencing},
            )
        except httpx.HTTPError:
            logger.warning(
                "could not ask whether the agent was stopped",
                extra={"run_id": active.run_id, "fencing": active.claim.fencing},
            )
        return False

    @staticmethod
    def _may_retry(active: ActiveRun) -> bool:
        """A lost box with attempts left and nobody asking to cancel: the run resumes in a fresh
        claim (``max_attempts``, contract M9 *Phase 2 values*). An agent run has one attempt in
        this slice, so this is never true for one."""
        return active.cancel is None and active.claim.attempt < active.max_attempts

    async def _requeue(self, active: ActiveRun) -> None:
        """Give the claim up after a lost box, in the park's order: the box, the broker tokens
        while the run is still at this generation, the row back in the queue, then this claim's
        run credential, last. If the row no longer matches (a cancel was asked meanwhile, or the
        claim was superseded), the run ends through the run-end order instead, with the verdict
        the loss gave it -- and a cancel request found there wins."""
        await self._stop_heartbeat(active)
        run_uuid = str(to_uuid(active.run_id, "run"))
        if active.box_id is not None:
            await self._attempt(
                active, "stop_box", self._runner.stop_box(active.ctx, active.box_id, "box_lost")
            )
        if await self._still_this_claim(active):
            await self._attempt(
                active,
                "revoke_broker_tokens",
                self._identity.revoke_broker_tokens(active.ctx, active.run_id),
            )
        moved = 0
        request = None
        try:
            async with scoped_transaction(self._engine, active.ctx) as conn:
                moved = (
                    await conn.execute(
                        _REQUEUE,
                        {
                            "id": run_uuid,
                            "fencing": active.claim.fencing,
                            "cancel": CANCEL_REQUESTED,
                        },
                    )
                ).rowcount
                if moved == 0:
                    request = (
                        await conn.execute(
                            _CANCEL_REQUEST, {"id": run_uuid, "type": CANCEL_REQUESTED_EVENT}
                        )
                    ).scalar_one_or_none()
        except Exception:
            logger.exception(
                "requeueing the run after a lost box failed; the lease reaper applies it",
                extra={"run_id": active.run_id, "fencing": active.claim.fencing},
            )
            moved = -1
        if moved == 0:
            if request is not None:
                _apply_cancel(active, request)
            status, reason, limit_hit = active.verdict or ("failed", "box_lost", None)
            # The box is already stopped; ``_end`` stops it again, which M10 answers as a no-op.
            await self._end(active, status, reason, limit_hit)
            return
        await self._attempt(
            active, "revoke_run_credential", self._identity.revoke_run_credential(active.ctx)
        )

    async def _still_this_claim(self, active: ActiveRun) -> bool:
        """Whether the run is still at this claim's generation, read just before a by-run-id
        revocation. M1's ``revoke_broker_tokens`` takes only the run, so revoking after a newer
        claim minted would drop that claim's tokens. A window remains between this read and the
        call; it fails safe (the newer attempt's broker calls are refused) and closes only with an
        attempt-scoped revoke in M1."""
        try:
            async with scoped_transaction(self._engine, active.ctx) as conn:
                row = (
                    await conn.execute(_FENCING, {"id": str(to_uuid(active.run_id, "run"))})
                ).one_or_none()
        except Exception:
            return False
        return row is not None and row.fencing == active.claim.fencing

    # --- run end ------------------------------------------------------------------------------

    async def _end(
        self, active: ActiveRun, status: RunStatus, reason: str | None, limit_hit: str | None
    ) -> None:
        """The run-end order (rule 3). See this module's docstring for why it is this order."""
        if status == "succeeded":
            # Before the heartbeat stops: the lease is still renewed while M18 answers, so the
            # lookup cannot cost the run its terminal write (bounded by ``file_refs_bound_s``).
            await self._record_file_refs(active)
        await self._stop_heartbeat(active)
        run_uuid = str(to_uuid(active.run_id, "run"))
        async with scoped_transaction(self._engine, active.ctx) as conn:
            mine = (await conn.execute(_THREAD_OF, {"id": run_uuid})).one_or_none()
            if status == "failed" and reason == _GAVE_UP:
                refused = await conn.execute(
                    _SITE_REFUSED, {"id": run_uuid, "code": _HOST_NOT_ALLOWED}
                )
                if refused.scalar_one_or_none():
                    reason = _HOST_NOT_ALLOWED
            thread_id: str | None = None if mine is None else mine.thread_id
            if thread_id is not None:
                # S30-2: every terminal transition of a run with a thread holds the thread's lock
                # while it writes, so a start of the same thread sees this run either still in
                # flight or ended with its append flagged -- never in between.
                await lock_thread(conn, thread_id)
            moved = await conn.execute(
                _TERMINAL,
                {
                    "status": status,
                    "reason": reason,
                    "limit_hit": limit_hit,
                    "failed_step": active.failed_step if status == "failed" else None,
                    "output": None if active.output is None else json.dumps(active.output),
                    "id": str(to_uuid(active.run_id, "run")),
                    "fencing": active.claim.fencing,
                },
            )
            lost = moved.rowcount == 0
            same_claim = True
            if lost:
                # Already terminal, or no longer this worker's claim: nothing is written to the
                # run. What is this claim's own is still cleaned up -- its box and its run
                # credential, which no other claim shares. Broker tokens are revoked by run id,
                # so they are revoked only while the run is still at this generation; a newer
                # claim's tokens are not this worker's to drop.
                # A run put back in the queue at this generation is no longer this claim's
                # either: its next claim revokes the earlier tokens itself (A13).
                row = (
                    await conn.execute(_STATUS_AT, {"id": str(to_uuid(active.run_id, "run"))})
                ).one_or_none()
                same_claim = (
                    row is not None
                    and row.fencing == active.claim.fencing
                    and row.status != "queued"
                )
            else:
                worker = Actor(kind="system", id="oaf-orchestrator-worker")
                # A run that ends while an action holds it takes the action with it.
                await cancel_open_actions(conn, active.ctx.tenant_id, run_uuid, worker)
                await insert_events(
                    conn,
                    active.ctx.tenant_id,
                    active.run_id,
                    [
                        RunEventIn(
                            type=f"run.run.{status}",
                            payload=_terminal_payload(active, status, reason),
                        )
                    ],
                    worker,
                )
        if lost:
            logger.warning(
                "claim no longer the run's at its end; cleaning up this claim's own box and "
                "credential",
                # The code a box of this claim is answered with: the run end is refused as stale.
                extra={
                    "run_id": active.run_id,
                    "fencing": active.claim.fencing,
                    "code": "run_operation.stale_fencing",
                },
            )
        # Each step is attempted whatever the one before it did, in the documented order: a
        # ``stop_box`` that failed must not leave the run credential live to its horizon.
        if active.box_id is not None:
            box_id = active.box_id
            # A cancel's reason is the person's text and stays on the run; M10 is told only that
            # it was a cancel.
            stop_reason = status if status == "cancelled" else (reason or status)
            await self._attempt(
                active, "stop_box", self._runner.stop_box(active.ctx, box_id, stop_reason)
            )
        if not lost and status == "succeeded" and thread_id is not None and mine is not None:
            # After the box is stopped and before the credentials are revoked: the append is made
            # with the run's own credential (M9 *Run end order*, S30-2).
            await self._append_turns(active, thread_id, run_uuid, mine.input)
        if same_claim and await self._still_this_claim(active):
            await self._attempt(
                active,
                "revoke_broker_tokens",
                self._identity.revoke_broker_tokens(active.ctx, active.run_id),
            )
        await self._attempt(
            active, "revoke_run_credential", self._identity.revoke_run_credential(active.ctx)
        )

    async def _record_file_refs(self, active: ActiveRun) -> None:
        """Add ``files`` to a succeeded run's output: each stored file its ``file_ids`` names, as
        a ``FileRef`` (OpenAgenticFramework#37). A parent's agent node carries these to the steps
        after it, and only the run's own credential may look them up, so it is done at the run
        end, while the lease and the credential are still held.

        Each file is looked up on its own: one M18 does not answer for (not the run's own, or
        gone) or one never uploaded is left out, and the others keep their references. The whole
        lookup is bounded by ``file_refs_bound_s``; past it the output keeps the references found
        so far, and with none it is left as the engine wrote it. Nothing here fails the run: a
        file left out is still named in ``file_ids``, and the agent node carries it by id."""
        output, files = active.output, self._files
        if files is None or output is None or "files" in output:
            return
        file_ids = [f for f in output.get("file_ids") or [] if isinstance(f, str)]
        if not file_ids:
            return
        refs: list[dict[str, Any]] = []
        extra = {"run_id": active.run_id, "fencing": active.claim.fencing}
        try:
            async with asyncio.timeout(self._file_refs_bound_s):
                with _deadline(self._file_refs_bound_s):
                    for file_id in file_ids:
                        ref = await _file_ref(files, active, file_id)
                        if ref is not None:
                            refs.append(ref)
        except TimeoutError:
            logger.warning(
                "run end: M18 did not answer for every file in time; the rest go by id", extra=extra
            )
        if refs:
            active.output = {**output, "files": refs}

    async def _append_turns(
        self, active: ActiveRun, thread_id: str, run_uuid: str, task_input: dict[str, Any] | None
    ) -> None:
        """Append a succeeded run's two turns to its thread, then clear its flag.

        Not re-raised, like every run-end step: the terminal state is committed and the flag is
        set, so a failure here -- or this process dying before the clear -- is recovered by the
        next start on the thread, which flushes every flag still set before it loads the history.
        ``append_turns`` is idempotent per run, so that flush adds nothing if this call landed.
        """
        if self._threads is None:
            logger.error(
                "no thread client wired; the append stays flagged for the next start",
                extra={"run_id": active.run_id, "fencing": active.claim.fencing},
            )
            return
        try:
            turns = run_turns(task_input, active.output)
            if turns is not None:  # no answer text: nothing is appended, the flag is cleared
                with idempotency_key(_step_key(active, "append_turns")):
                    await self._threads.append_turns(active.ctx, thread_id, active.run_id, turns)
            async with scoped_transaction(self._engine, active.ctx) as conn:
                await clear_pending(conn, run_uuid)
        except Exception:
            logger.exception(
                "run end: append_turns failed; the next start on the thread flushes it",
                extra={"run_id": active.run_id, "fencing": active.claim.fencing},
            )

    async def _attempt(self, active: ActiveRun, step: str, call: Awaitable[None]) -> None:
        """One step of the run end; a failure is logged and the next step still runs.

        Not re-raised: the run's terminal state is already committed, so nothing would retry the
        step, and an exception here would only skip the steps after it and end the worker
        process. What is left behind is named in the log -- a box M10's sweeper will find stale
        (its claim is no longer current), or a credential that lives to its horizon.

        Every run-end step is a mutating internal call, so each is sent under its own idempotency
        key, bound here around the await (the coroutine's body runs only once awaited).
        """
        try:
            with idempotency_key(_step_key(active, step)):
                await call
        except Exception:
            logger.exception(
                "run end: %s failed; continuing with the next step",
                step,
                extra={"run_id": active.run_id, "fencing": active.claim.fencing},
            )

    # --- internals ----------------------------------------------------------------------------

    async def _routes(
        self, ctx: TenantContext, provider_ids: frozenset[str]
    ) -> list[ProviderRoute]:
        """M04's route for each provider the frozen model may reach, in id order.

        The route is asked for rather than assumed: a version pinned to a provider the tenant has
        since removed must fail the run at its start, with M04's own code, instead of starting a
        box whose broker has a route to nothing. The answer also carries the provider's wire
        protocol, which the box's engine spec needs (``BoxRoute.protocol``).
        """
        return [
            await self._providers.get_provider_route(ctx, provider_id)
            for provider_id in sorted(provider_ids)
        ]

    async def _stop_heartbeat(self, active: ActiveRun) -> None:
        """Cancel the lease renewal, once; a renewal that already failed is logged, not raised."""
        task, active.heartbeat = active.heartbeat, None
        if task is None:
            return
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        except Exception:
            logger.exception(
                "lease renewal failed",
                extra={"run_id": active.run_id, "fencing": active.claim.fencing},
            )

    async def _heartbeat(self, active: ActiveRun) -> None:
        """Hold the lease while the run runs, and stop the moment it is not certainly ours.

        The claim counts as held until the send time of the request that last took or renewed the
        lease, plus the lease A74 granted (capped at ``lease_s``), less ``lease_margin_s`` --
        never from when an answer arrived (oaf-orchestrator#69). Every wait here is bounded inside
        that: a renewal may take ``renew_timeout_s`` plus a second, and never past the held time
        less the margin.

        Two kinds of ending. **Definite:** A74 refused the renewal (the claim is not this one any
        more) and the run is not waiting at this claim -- the verdict is ``lease_lost`` and the
        run end goes through ``_end``, whose fencing match writes nothing to a run another claim
        holds. **Uncertain:** anything else -- a renewal that failed or was not confirmed, a held
        time run out, the waiting question unanswered, any failure of this task. The claim is
        abandoned: ``advance`` stops and nothing is written, so a blip never becomes a failed run;
        the reaper decides once the lease lapses.
        """
        sent = active.lease_sent_at if active.lease_sent_at is not None else time.monotonic()
        held_until = sent + self._lease_s - self._lease_margin_s
        try:
            while not _stopped(active):
                await asyncio.sleep(self._renew_every_s)
                if _stopped(active):
                    return
                sent = time.monotonic()
                wait_s = min(self._renew_timeout_s + 1.0, held_until - sent - self._lease_margin_s)
                if wait_s <= 0:
                    self._abandon_claim(active, "lease no longer certainly held")
                    return
                left = await self._renew_within(active, wait_s)
                if left is None:
                    # Refused. Nothing is advanced while the reason is asked (``suspect``).
                    active.suspect = True
                    waiting = await self._waiting_within(active)
                    if waiting is None:
                        self._abandon_claim(active, "lease refused; whether it waits is unknown")
                    elif waiting:
                        active.parked = True
                    else:
                        if active.verdict is None:
                            active.verdict = ("failed", "lease_lost", None)
                        logger.warning(
                            "lease lost; stopping",
                            extra={"run_id": active.run_id, "fencing": active.claim.fencing},
                        )
                    return
                held_until = sent + min(left, self._lease_s) - self._lease_margin_s
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            self._abandon_claim(active, f"renewal failed ({type(exc).__name__})")
            if not isinstance(exc, Exception):
                raise

    def _abandon_claim(self, active: ActiveRun, why: str) -> None:
        """Stop on an uncertain claim: ``advance`` stops on its next pass, nothing is written."""
        active.abandoned = True
        logger.warning(
            "%s; abandoning the claim to the lease reaper",
            why,
            extra={"run_id": active.run_id, "fencing": active.claim.fencing},
        )

    async def _settle_heartbeat(self, active: ActiveRun) -> None:
        """When ``advance`` stopped on a refused renewal, wait (bounded) for the heartbeat to say
        why; a heartbeat that does not settle in time leaves the claim abandoned."""
        task = active.heartbeat
        if task is None or task.done() or not active.suspect:
            return
        await asyncio.wait({task}, timeout=self._waiting_check_timeout_s + 1.0)
        if not task.done() and not active.parked and active.verdict is None:
            self._abandon_claim(active, "the refused renewal was not settled in time")

    async def _abandon(self, active: ActiveRun) -> None:
        """The run end of an abandoned claim: the heartbeat stopped and this claim's box stopped
        (an outward call, with the claim's own credential, so a database blip does not stop it),
        and nothing written to the run. The run credential and broker tokens lapse with the lease;
        the next claim's mint revokes them anyway (A13). The reaper requeues the run, or fails it
        once it has no attempt left."""
        await self._stop_heartbeat(active)
        if active.box_id is not None:
            await self._attempt(
                active, "stop_box", self._runner.stop_box(active.ctx, active.box_id, "lease_lost")
            )

    async def _renew_within(self, active: ActiveRun, wait_s: float) -> float | None:
        """One renewal, bounded on both sides: the server's ``statement_timeout`` and this
        worker's own wait, ``wait_s``. Raises ``TimeoutError`` when it is not confirmed in time.
        The renewal is left to finish in the background rather than waited on, since a connection
        that answers nothing would hold the wait as well."""
        call = asyncio.ensure_future(
            renew_run_lease_within(
                self._engine,
                active.run_id,
                active.claim.fencing,
                min(self._renew_timeout_s, wait_s),
            )
        )
        return await _bounded(call, wait_s, "the lease renewal was not confirmed in time")

    async def _waiting_within(self, active: ActiveRun) -> bool | None:
        """Whether the run is ``waiting`` at this claim's generation -- A74 renews no waiting run's
        lease, and a refused renewal of one is a run to park, not a lost claim -- within
        ``waiting_check_timeout_s``; ``None`` when it did not answer in time or failed."""
        call = asyncio.ensure_future(self._waiting_or_raise(active))
        try:
            return await _bounded(call, self._waiting_check_timeout_s, "no answer in time")
        except Exception:
            return None

    async def _waiting_or_raise(self, active: ActiveRun) -> bool:
        async with scoped_transaction(self._engine, active.ctx) as conn:
            row = (
                await conn.execute(_STATUS_AT, {"id": str(to_uuid(active.run_id, "run"))})
            ).one_or_none()
        return row is not None and row.status == "waiting" and row.fencing == active.claim.fencing


#: A start that could not reach an internal listener within ``START_OUTAGE_S``.
_UNREACHABLE_VERDICT: Verdict = ("failed", "platform.unavailable", None)

#: What a start may not wipe when it is tried again: the claim and its scope, and what the
#: heartbeat -- already running against this same object -- owns and reports.
_KEPT_ACROSS_STARTS = frozenset(
    {"claim", "ctx", "lease_sent_at", "heartbeat", "suspect", "abandoned"}
)


def _reset_for_restart(active: ActiveRun) -> None:
    """Put every field a start writes back to its default, in place: the heartbeat holds this
    object, so a fresh one would leave it renewing for a claim nobody reads. A field added to
    ``ActiveRun`` later is reset too, unless it is named in ``_KEPT_ACROSS_STARTS``."""
    fresh = ActiveRun(claim=active.claim, ctx=active.ctx, deadline=active.deadline)
    for f in fields(ActiveRun):
        if f.name not in _KEPT_ACROSS_STARTS:
            setattr(active, f.name, getattr(fresh, f.name))


def _stopped(active: ActiveRun) -> bool:
    """Whether the claim is no longer being advanced: decided, parked, refused, or abandoned."""
    return active.verdict is not None or active.parked or active.suspect or active.abandoned


async def _bounded[T](call: "asyncio.Future[T]", wait_s: float, why: str) -> T:
    """``call``'s result within ``wait_s``, or ``TimeoutError``; an abandoned call is cancelled
    and left to finish on its own."""
    try:
        done, _ = await asyncio.wait({call}, timeout=wait_s)
    except asyncio.CancelledError:
        _cancel_and_forget(call)
        raise
    if call not in done:
        _cancel_and_forget(call)
        raise TimeoutError(why)
    return call.result()


def _cancel_and_forget(task: "asyncio.Future[Any]") -> None:
    """Cancel ``task`` without waiting for it, and retrieve whatever it ends with."""
    task.cancel()
    task.add_done_callback(lambda done: done.cancelled() or done.exception())
