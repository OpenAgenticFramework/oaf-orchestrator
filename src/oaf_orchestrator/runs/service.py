# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M9's run operations: ``Runs``, ``RunEvents`` and ``BoxReports``.

What this module is, and is not. It is the **caller's** side of a run: start one, read one, list
them, read and append its events, and take M10's report that its box started, exited or was lost.
It is not the engine: nothing here claims a run, holds a lease or starts a box -- that is
``oaf_orchestrator.engine``, which runs in the worker process.

Four rules show up as code rather than as prose, so they are worth naming here:

* **The tenant comes from the credential, never from a request** (rule 6). No method takes a tenant
  id. Every statement runs in a transaction scoped to the caller's credential -- the one the
  internal adapter opened, or a fresh one (``oaf_orchestrator.db``) -- which is what the database
  derives the tenant from, and row-level security does the rest: a run of another tenant is not
  filtered out, it is not there.
* **A run credential reaches its own run and nothing else.** The wall is per *tenant*, so one
  tenant's run credential would otherwise read its neighbour's run. ``_own_run_only`` closes that,
  comparing the run asked for against the subject the internal adapter resolved **from the
  database** for that credential -- not against anything the caller sent.
* **Persist before notify** (rule 1): every state change and its events are one transaction, with
  no ``NOTIFY``.
* **Fencing on every box call** (rule 2): ``append_events`` and ``report_box_state`` take the
  claim's generation and refuse a stale one with ``run_operation.stale_fencing``, so the box of a
  superseded claim cannot append to, or end, a run that has moved on.
"""

import asyncio
import json
import logging
import re
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Literal

import httpx
from oaf_kernel.context import Actor, TenantContext
from oaf_kernel.contracts.m01_identity import (
    CURRENT_OPERATION,
    Target,
    TargetRef,
    serving_operation,
)
from oaf_kernel.contracts.m06_agents import ERROR_CODES as M06_ERROR_CODES
from oaf_kernel.contracts.m06_agents import (
    AgentVersionRef,
    ConversationTurn,
    FrozenAgent,
    check_thread_key,
)
from oaf_kernel.contracts.m07_engines import EngineDescriptor, cap_conversation, get_engine_in
from oaf_kernel.contracts.m08_workflows import WorkflowVersionRef
from oaf_kernel.contracts.m09_orchestrator import (
    BOX_REPORTABLE_TYPES,
    DEFAULT_RUN_TIME_S,
    ERROR_CODES,
    IDEMPOTENCY_KEY_TTL_S,
    MAX_EVENT_PAYLOAD_BYTES,
    STEP_ITEMS_ON_BEHALF_OF_OPERATION,
    BoxState,
    DefinitionRef,
    EventBatch,
    PackagePin,
    QueueHealth,
    Run,
    RunEventIn,
    RunExportRecord,
    RunFilter,
    RunInput,
    RunInputAck,
    RunPins,
    RunStatus,
    RunSummary,
    StartRunRequest,
    Step,
    StepAssignment,
    StepResult,
    TriggeredRunRef,
    TriggerLimits,
    TriggerResponse,
    allowed_response_headers,
    check_box_event_payload,
    llm_call_started_names_a_pinned_model,
    start_body_digest,
)
from oaf_kernel.contracts.m11_triggers import TriggerTarget
from oaf_kernel.contracts.m18_files import MAX_GRANTED_RUN_FILES
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid, new_id, parse_id, to_uuid
from oaf_kernel.internal import call_deadline, idempotency_key
from oaf_kernel.pagination import Page, PageParams, decode_cursor, encode_cursor
from oaf_kernel.run_events import EventCursor, RunEvent
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from oaf_orchestrator.agent_runs.assistant import (
    ADMIN_ROLES,
    ASSISTANT_DEFINITION_ID,
    ASSISTANT_LONG_LIVED,
    ASSISTANT_MAX_RUN_TIME_S,
    ASSISTANT_START_ACTION,
    ON_BEHALF_OF_TEST_ACTION,
    ON_BEHALF_OF_TEST_OPERATION,
    ON_BEHALF_OF_WORKFLOW_TEST_ACTION,
    ON_BEHALF_OF_WORKFLOW_TEST_OPERATION,
    assistant_model,
    assistant_scope,
    is_test_of_draft,
    on_behalf_of_user,
)
from oaf_orchestrator.agent_runs.children import is_own_awaited_child, require_readable_by_run
from oaf_orchestrator.agent_runs.ingestion import (
    INGESTION_START_ACTION,
    INGESTION_TASK,
    IngestionStart,
    ingestion_scope,
)
from oaf_orchestrator.agent_runs.input_check import check_agent_input
from oaf_orchestrator.agent_runs.quick_agent import read_quick_agent
from oaf_orchestrator.agent_runs.scope import agent_scope
from oaf_orchestrator.agent_runs.spec_builder import package_pins, read_definition, resolve_start
from oaf_orchestrator.agent_runs.spend import RunTreeSpend, child_max_spend, spent, tree_spend
from oaf_orchestrator.agent_runs.steps import record_engine_steps
from oaf_orchestrator.children import (
    ParentFacts,
    check_child_request,
    check_parent,
    lock_parent,
    require_pinned,
    require_within_scope,
    wait_for_child,
)
from oaf_orchestrator.clients import LoggedNotifications
from oaf_orchestrator.db import joined_or_new, joined_or_untenanted
from oaf_orchestrator.diagnostic.definition import (
    DIAGNOSTIC_DEFINITION,
    DIAGNOSTIC_ENGINE_ID,
    DIAGNOSTIC_ENGINE_VERSION,
    DIAGNOSTIC_REF,
    START_ACTION,
    DiagnosticInput,
    is_diagnostic,
    store_input,
    validate_input,
)
from oaf_orchestrator.diagnostic.scope import diagnostic_scope
from oaf_orchestrator.events import insert_events, read_events
from oaf_orchestrator.interpreter.graph import Graph
from oaf_orchestrator.interpreter.interpreter import InlineOverThreshold, Interpreter, StaleStep
from oaf_orchestrator.interpreter.step_tools import StepTool, StepToolNeeded
from oaf_orchestrator.interpreter.store import (
    Notice,
    UnsupportedLanguage,
    WorkflowState,
    commit,
    expressions,
    load_state,
    read_frozen,
    wake_waits,
)
from oaf_orchestrator.interpreter.waits import MAX_EVENT_KEY
from oaf_orchestrator.ledger.gate import RunTools, ToolResolver
from oaf_orchestrator.long_lived.input_steps import input_steps
from oaf_orchestrator.long_lived.resume import (
    InputRefused,
    list_inputs_after,
    mark_finished,
    mark_handled,
    queue_event,
    queue_input,
)
from oaf_orchestrator.notify import send_after_commit, send_now
from oaf_orchestrator.pending.store import cancel_open_actions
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
from oaf_orchestrator.runs.step_tools import resolve_step_tool
from oaf_orchestrator.runs.steps import PERSON_KINDS, list_run_steps
from oaf_orchestrator.threads import flush_pending, lock_thread
from oaf_orchestrator.untrusted import marks_untrusted, needs_pinned_tools
from oaf_orchestrator.web_access import MODE_AT_START, typed_hosts_at_start
from oaf_orchestrator.workflow_children import (
    WORKFLOW_MAX_ATTEMPTS,
    WorkflowChildren,
    workflow_scope,
)

__all__ = [
    "CANCEL_REQUESTED",
    "CANCEL_REQUESTED_EVENT",
    "DATA_FIELDS",
    "EXPORT_PAGE_SIZE",
    "LIVE_STATUSES",
    "MAX_RESPONSE_WAIT_S",
    "TERMINAL_STATUSES",
    "TRIGGERED_SCRIPT",
    "RunService",
    "error",
]

#: The states a run never leaves, and the ones it can still move from. Written out, because
#: neither half is a safe default for a state somebody adds later: a new state treated as terminal
#: would silently refuse appends to a live run, and one treated as live would accept them on a dead
#: one. ``test_every_run_status_is_classified`` ties the two together against the contract's
#: ``RunStatus``, so a state added there fails a test rather than landing in whichever half.
TERMINAL_STATUSES: frozenset[RunStatus] = frozenset(
    {"succeeded", "failed", "cancelled", "timed_out"}
)
LIVE_STATUSES: frozenset[RunStatus] = frozenset({"queued", "starting", "running", "waiting"})

# Every column ``_run`` and ``_summary`` read, in one place: two readers of one row shape.
_COLUMNS = """
    id, kind, definition_kind, definition_id, definition_version, test_snapshot_id, node_id,
    system_task, status, status_reason, failed_step, limit_hit, parent_run_id, root_run_id,
    awaited, trigger, started_by_kind, started_by_id, test, summary_only, long_lived,
    untrusted_input_seen, input, output, queued_at, started_at, ended_at, fencing, attempt,
    max_attempts, max_run_time_s, box_id, engine_id, engine_version, engine_image, thread_id,
    release_generation, refused_hosts, denied_hosts
"""

_INSERT_RUN = text(
    f"""
    INSERT INTO m09_orchestrator.runs
         (tenant_id, id, kind, definition_kind, definition_id, definition_version,
          test_snapshot_id, node_id, system_task, status, parent_run_id, root_run_id, awaited,
          started_by_kind, started_by_id, test, summary_only, max_run_time_s, max_attempts,
          input, idempotency_key, engine_id, engine_version, untrusted_input_seen, thread_id,
          conversation, parent_deadline, trigger, long_lived, release_generation, web_access,
          typed_hosts)
    VALUES ((SELECT oaf.current_tenant()), :id, :kind, :definition_kind, :definition_id,
            :definition_version, :test_snapshot_id, :node_id, :system_task, 'queued',
            :parent_run_id, :root_run_id, :awaited, :started_by_kind, :started_by_id, :test,
            :summary_only, :max_run_time_s, :max_attempts, CAST(:input AS jsonb),
            :idempotency_key, :engine_id,
            :engine_version, :untrusted_input_seen, :thread_id, CAST(:conversation AS jsonb),
            :parent_deadline, CAST(:trigger AS jsonb), :long_lived, :release_generation,
            {MODE_AT_START}, CAST(:typed_hosts AS text[]))
 RETURNING {_COLUMNS}
    """
)
# Every write that stores a release generation holds this shared, so M05's collection (which
# takes it exclusive, ``RELEASE_LOCK = (5, 2)`` in oaf-api) never removes a generation a run is
# being written with (M05 *Amendments (2026-12-10, OpenAgenticFramework#35)*).
_SHARE_RELEASE_LOCK = text("SELECT pg_advisory_xact_lock_shared(5, 2)")
# The runs that start an engine box, whose image a release generation names.
_ENGINE_RUN_KINDS = frozenset({"agent", "quick_agent", "assistant"})
# S30-3's key, per (tenant, caller, key). The tenant is the wall's, never a parameter.
_EXPIRE_KEY = text(
    """
    DELETE FROM m09_orchestrator.run_idempotency
     WHERE caller = :caller AND key = :key
       AND created_at < now() - make_interval(secs => :ttl)
    """
)
_CLAIM_KEY = text(
    """
    INSERT INTO m09_orchestrator.run_idempotency (tenant_id, caller, key, body_digest, run_id)
    VALUES ((SELECT oaf.current_tenant()), :caller, :key, :digest, CAST(:run AS uuid))
    ON CONFLICT (tenant_id, caller, key) DO NOTHING
 RETURNING run_id
    """
)
_HELD_KEY = text(
    """
    SELECT body_digest, run_id FROM m09_orchestrator.run_idempotency
     WHERE caller = :caller AND key = :key
    """
)
# S30-2: a thread is busy while one of its runs is not terminal. Read under the thread's lock.
_LIVE_ON_THREAD = text(
    """
    SELECT 1 FROM m09_orchestrator.runs
     WHERE thread_id = :thread AND status IN ('queued', 'starting', 'running', 'waiting')
     LIMIT 1
    """
)
_SELECT_RUN = text(f"SELECT {_COLUMNS} FROM m09_orchestrator.runs WHERE id = :id")
# The run's spend cap (0003z), written in the start's transaction right after the insert: a root
# agent run's frozen ``limits.max_spend``, an awaited child's capped at its parent's remaining
# spend.
_SET_MAX_SPEND = text("UPDATE m09_orchestrator.runs SET max_spend = :spend WHERE id = :id")
# An assistant run's conversation (0003z), written in its start's transaction after the insert.
_SET_CONVERSATION = text(
    "UPDATE m09_orchestrator.runs SET conversation_id = :conversation WHERE id = :id"
)
# What a run credential's own run says about whom it acts for (``agent_runs.assistant``).
_OWN_ROW = text(
    "SELECT definition_kind, started_by_kind, started_by_id FROM m09_orchestrator.runs "
    "WHERE id = :id"
)
# The same, plus what an on-behalf-of test run inherits from the assistant run (``_start_agent``).
_OWN_ASSISTANT_ROW = text(
    "SELECT definition_kind, started_by_kind, started_by_id, untrusted_input_seen "
    "FROM m09_orchestrator.runs WHERE id = :id"
)


@dataclass(frozen=True)
class _Behalf:
    """The user an assistant run's credential acts for, and whether that run has seen outside
    text (``RunService._on_behalf_of_caller``)."""

    user_id: str
    untrusted_input_seen: bool


# Every run below ``:id`` (P3-5b): all of them for a tree's total, or only the chain of awaited
# ones for the spend an awaited child counts against (``awaited_only``). Read behind the wall.
_DESCENDANTS = text(
    """
    WITH RECURSIVE below(id) AS (
        SELECT id FROM m09_orchestrator.runs
         WHERE parent_run_id = CAST(:id AS uuid) AND (awaited OR NOT :awaited_only)
        UNION
        SELECT r.id FROM m09_orchestrator.runs AS r JOIN below AS b ON r.parent_run_id = b.id
         WHERE r.awaited OR NOT :awaited_only
    )
    SELECT id FROM below
    """
)
# A30: two numbers across the installation, through the fleet owner's definer.
_QUEUE_DEPTH = text("SELECT depth, oldest_wait_s FROM oaf.queue_depth()")
_INSERT_SEQ = text(
    """
    INSERT INTO m09_orchestrator.run_seq (tenant_id, run_id, seq)
    VALUES ((SELECT oaf.current_tenant()), :run, 0)
    """
)
# The claim's generation, the run's status and its box, for a fencing check that needs no row map.
_CLAIM = text(
    "SELECT fencing, status, box_id, summary_only FROM m09_orchestrator.runs WHERE id = :id"
)
#: M08's answers for a version or snapshot it does not have, or will not show this caller: refused
#: as ``run.definition_not_found``, the same as no permission on the workflow.
_WORKFLOW_NOT_THERE = frozenset(
    {
        "workflow.version_not_found",
        "workflow.snapshot_not_found",
        "workflow.not_found",
        "auth.forbidden",
    }
)
# ``getStepItems``: a node's latest succeeded step record in the run, behind the wall.
# The latest succeeded row by ``seq``, the run's insert order (0003y): the order the steps started
# in, held by the database rather than by a wall clock that can step back between two passes, and
# the order ``_STEP_OUTPUT_EVENT`` reads the same rows in from their events (glue#507).
_STEP_OUTPUT = text(
    """
    SELECT output, output_file_id FROM m09_orchestrator.steps
     WHERE run_id = :run AND node_id = :node AND status = 'succeeded'
     ORDER BY seq DESC
     LIMIT 1
    """
)
# A node's items as M08's test-grading job reads them (glue#507). A job reaches ``run_events`` and
# never ``steps`` (contract M9 section 1), so this rebuilds, from the events ``record_steps`` writes
# the rows from, exactly the row ``_STEP_OUTPUT`` would pick: a row is the first
# ``run.step.started`` of a (step, attempt) -- its node is that event's -- ended by the first
# ``run.step.succeeded`` or ``run.step.failed`` of the same (step, attempt) after it; an end with no
# started row ends nothing. Of the rows that succeeded, the latest started wins: the started events'
# order is the order ``record_steps`` inserts the rows in, which is ``steps.seq``. (Rows older than
# 0003y had ``seq`` backfilled from ``started_at``; M08 grades a test run when it ends, so it never
# reads a run that old.) ``attempt`` is read as ``record_steps`` reads it: absent or 0 is 1.
_STEP_OUTPUT_EVENT = text(
    """
    WITH started AS (
        SELECT DISTINCT ON (step, att) step, att, seq
          FROM (
            SELECT payload ->> 'step_id' AS step, seq,
                   COALESCE(NULLIF((payload ->> 'attempt')::int, 0), 1) AS att
              FROM m09_orchestrator.run_events
             WHERE run_id = :run AND type = 'run.step.started' AND payload ->> 'node_id' = :node
          ) s
         ORDER BY step, att, seq
    ), ended AS (
        SELECT DISTINCT ON (st.step, st.att) st.seq AS started_seq, st.att, e.type, e.payload
          FROM started st
          JOIN m09_orchestrator.run_events e
            ON e.run_id = :run
           AND e.type IN ('run.step.succeeded', 'run.step.failed')
           AND e.payload ->> 'step_id' = st.step
           AND COALESCE(NULLIF((e.payload ->> 'attempt')::int, 0), 1) = st.att
           AND e.seq > st.seq
         ORDER BY st.step, st.att, e.seq
    )
    SELECT payload -> 'output' AS output, payload -> 'output_refs' AS output_refs
      FROM ended
     WHERE type = 'run.step.succeeded'
     ORDER BY started_seq DESC
     LIMIT 1
    """
)
_DEFINITION_KIND = text("SELECT definition_kind FROM m09_orchestrator.runs WHERE id = :id")
# The step-work operations' lease check, a statement of its own after the row lock: the wall clock
# (``clock_timestamp()``), not the transaction's start, because the lock may have waited.
_LEASE_LIVE = text(
    "SELECT lease_expires_at IS NOT NULL AND lease_expires_at > clock_timestamp() "
    "FROM m09_orchestrator.runs WHERE id = :id"
)
# The same read for ``append_events``, holding the run row until the append commits: a claim, a
# reap or a run end that would move the generation waits for it, so the fencing checked here is
# still the run's when the events and the flag are written.
_CLAIM_LOCKED = text(
    "SELECT fencing, status, box_id, summary_only, kind FROM m09_orchestrator.runs "
    "WHERE id = :id FOR UPDATE"
)
# Rule 7: the flag only ever goes to true. The fencing is matched again in the ``WHERE``, under the
# row lock, and a match of no row fails the whole append as stale -- events included -- rather
# than storing history whose flag was never set. No ``AND NOT untrusted_input_seen``: an already
# set flag still matches one row, so "no row" means only "not this generation".
_MARK_UNTRUSTED = text(
    """
    UPDATE m09_orchestrator.runs
       SET untrusted_input_seen = true
     WHERE id = :id AND fencing = :fencing
    """
)
# ``cancelRun``'s two statements. The thread is read first and locked before the run row, the
# order the worker's run end takes them in (``engine/worker.py``), so a cancel and a run end of
# the same thread run queue on one lock instead of deadlocking on two.
#: A running assistant run M9 is ending because its conversation ended (``long_lived.pause``).
CONVERSATION_CLOSING = "conversation_closed"
_THREAD_ONLY = text("SELECT thread_id FROM m09_orchestrator.runs WHERE id = :id")
# ``cancel_runs_of``: the live runs of one definition, any version, oldest first, less those already
# asked to cancel.
_LIVE_OF_DEFINITION = text(
    """
    SELECT id FROM m09_orchestrator.runs
     WHERE definition_kind = ANY(CAST(:kinds AS text[])) AND definition_id = :id
       AND status IN ('queued', 'starting', 'running', 'waiting')
       AND status_reason IS DISTINCT FROM :marker
     ORDER BY queued_at, id
    """
)
_STATUS = text("SELECT status, long_lived FROM m09_orchestrator.runs WHERE id = :id")
_STATUS_LOCKED = text(
    "SELECT status, long_lived, attempt, max_attempts FROM m09_orchestrator.runs "
    "WHERE id = :id FOR UPDATE"
)
# A cancel of a run that holds no claim (``queued``, ``waiting``): there is no box and no credential
# of a claim to clean up, so the terminal state and its event are the whole run end. A waiting run
# whose engine cannot resume still holds its claim and box (P3-5c): the claim is cleared here too,
# and its worker, finding the run ended, stops that box and revokes its own credential.
_CANCEL_UNCLAIMED = text(
    f"""
    UPDATE m09_orchestrator.runs
       SET status = 'cancelled', status_reason = :reason, ended_at = now(),
           lease_owner = NULL, lease_expires_at = NULL, box_id = NULL
     WHERE id = :id AND status IN ('queued', 'waiting')
 RETURNING {_COLUMNS}
    """
)
# A cancel of a run that holds a claim (``starting``, ``running``) is a **request**: the marker on
# the live row, and nothing else. The status, the lease and the fencing are left exactly as they
# are, so the run end is the lease holder's, made in the run-end order with the claim's
# credential -- and if that worker dies, the lease runs out and the run is reclaimable like any
# lost claim, and the next claim finds the marker and ends it (contract M9 *Run credentials,
# claims, waiting and run end*: "a user's cancel of a running run is applied by the lease-holding
# worker in that order").
#
# **One attempt is kept in hand.** The lease reaper (A21) requeues a lost claim only while
# ``attempt < max_attempts`` and otherwise fails the run ``box_lost``; a request made on the last
# allowed attempt would then end as a failure if its worker died. So the request raises
# ``max_attempts`` to ``attempt + 1`` when it is not above it already: the reclaim it guarantees
# starts no box (the claim finds the marker and goes straight to the run end), so the extra
# attempt runs nothing and the run ends ``cancelled`` with the request's actor and reason.
_REQUEST_CANCEL = text(
    f"""
    UPDATE m09_orchestrator.runs
       SET status_reason = :marker, max_attempts = GREATEST(max_attempts, attempt + 1)
     WHERE id = :id AND status IN ('starting', 'running')
 RETURNING {_COLUMNS}
    """
)
# --- triggered starts (oaf-orchestrator#48) ---------------------------------------------------
# One trigger's starts queue on one lock, held to the end of the start's transaction: the count of
# its live runs and the insert that may make it one more are then one step, so two firings that
# both read "nine of ten" cannot both start. The key is the tenant (from the wall, never a
# parameter) and the trigger id; ``hashtextextended`` is the 64-bit hash M01's A13 keys its own
# lock with.
_TRIGGER_LOCK = text(
    """
    SELECT pg_advisory_xact_lock(hashtextextended(
        'm09.trigger:' || CAST((SELECT oaf.current_tenant()) AS text) || ':' || :trigger, 0))
    """
)
_RUN_OF_FIRING = text(
    """
    SELECT id FROM m09_orchestrator.runs
     WHERE trigger IS NOT NULL
       AND trigger ->> 'id' = :trigger AND trigger ->> 'firing_key' = :firing
    """
)
_TRIGGER_OF_RUN = text("SELECT trigger FROM m09_orchestrator.runs WHERE id = :id")
_LIVE_OF_TRIGGER = text(
    """
    SELECT count(*) FROM m09_orchestrator.runs
     WHERE trigger IS NOT NULL AND trigger ->> 'id' = :trigger
       AND status IN ('queued', 'starting', 'running', 'waiting')
    """
)
# M01's read of the job credential in scope (m01/0026): its bound source kind, the scope its
# binding definer recorded at mint (``{"trigger_id": <uuid>}`` for a webhook firing) and whether it
# is live now. M9 reads M01's answer, never ``oaf.credentials`` (minor m3-3).
_JOB_BINDING = text("SELECT source_kind, scope, live FROM oaf.current_job_binding()")
# M11's read of the trigger the job credential in scope is bound to, the target that trigger's
# row pins now (oaf-kernel#216) and the workflow trigger node the row belongs to
# (oaf-orchestrator#104, oaf-triggers 0010). M11's own definer over M11's own row (R24), keyed on
# the calling credential's binding alone, so nothing the caller sends chooses the trigger it
# answers for. No row for a credential bound to no live firing.
_BOUND_TARGET = text(
    "SELECT trigger_id, target_kind, target_id, target_version, source_node_id "
    "FROM oaf.bound_trigger_target()"
)
#: An owner's answer for a triggered target that does not exist in the job credential's tenant.
_TARGET_NOT_FOUND = frozenset({"agent.not_found", "workflow.not_found"})
#: An owner's answer for a triggered target that exists and has no live version.
_TARGET_NOT_PUBLISHED = frozenset({"agent.not_published", "workflow.not_published"})


#: The bound ``job`` kind ``start_run`` admits: M13's delivery of an alert whose channel is a
#: workflow (glue#372, P4S-40), scope ``{"alert_rule_id", "workflow_id"}``.
ALERT_RULE_SOURCE_KIND = "alert_rule"
#: The bound ``job`` kinds a triggered start runs under: every firing's (M01 *Amendments
#: (2026-11-17, oaf-api#420)* items 1 and 6; oaf-api#421 binds the four besides a webhook's).
FIRING_SOURCE_KINDS = frozenset(
    {"webhook_firing", "schedule_firing", "watcher_poll", "email_firing", "test_firing"}
)
#: A watcher poll's bound kind: its binding names the trigger and no firing key, since one poll
#: starts a run per new item (``oaf.dequeue_firing_job``).
WATCHER_POLL_SOURCE_KIND = "watcher_poll"
#: The firing key prefix of a watcher item's start (oaf-triggers ``M9_KEY_PREFIX``).
WATCHER_KEY_PREFIX = "watcher:"

#: A boundary id: a short prefix and 32 lowercase hex, as M01 reads one (``ref_uuid``).
_BOUNDARY = re.compile(r"[a-z]{2,5}_([0-9a-f]{32})")


def _names_bound_workflow(workflow_id: str, bound: object) -> bool:
    """True when ``workflow_id`` (``wf_`` and 32 hex) is the workflow an alert binding's scope
    names. M01 records scope ids as uuid text, as a firing's ``trigger_id``; anything else in the
    scope, or a request id of another prefix, names nothing."""
    found = _BOUNDARY.fullmatch(workflow_id)
    if found is None or not workflow_id.startswith("wf_") or not isinstance(bound, str):
        return False
    try:
        return uuid.UUID(bound) == uuid.UUID(hex=found.group(1))
    except ValueError:
        return False


#: ``response``: what a workflow's first respond node wrote into its frontier (Task 5b), answered
#: as soon as it is stored, whether or not the run has ended.
_TRIGGERED_END = text(
    "SELECT trigger, status, output, summary_only, program_counter -> 'response' AS response "
    "FROM m09_orchestrator.runs WHERE id = :id"
)
_MARKED_UNTRUSTED = "run.input.marked_untrusted"


#: A cancel of a claimed run waiting for its lease holder (``cancel_run``): the marker on the live
#: row, and the event that carries who asked and why until the worker writes the terminal event.
CANCEL_REQUESTED = "cancel_requested"
CANCEL_REQUESTED_EVENT = "run.run.cancel_requested"

#: The credential kinds a person's operation admits (contract M9 section 3: ``cancelRun``,
#: ``sendRunInput``). ``delegation`` is listed because the contract lists it; the gateway's door
#: refuses it today (``forwarded.forwarded_context``) until phase 5 gives it an actor.
_PERSON_KINDS = frozenset({"session", "api_key", "delegation"})
#: The longest event key a ``logic.wait`` waits on (``waits.event_key``, 0003w).
_MAX_EVENT_KEY = MAX_EVENT_KEY

#: A triggered run's program (contract M9 *The diagnostic task*): "a triggered diagnostic run never
#: takes its script from the firing", so a triggered start runs exactly this, with the firing's
#: payload kept under ``trigger_payload`` as data. The kernel fake's ``TRIGGERED_SCRIPT``.
TRIGGERED_SCRIPT: tuple[dict[str, str], ...] = ({"kind": "emit_log"}, {"kind": "succeed"})

#: The longest a with-result webhook waits for its run (P2-G12: default 30 s, maximum 120 s). A
#: longer ``timeout_s`` is cut to this, and to what the internal call's deadline leaves.
MAX_RESPONSE_WAIT_S = 120.0

#: How much of the call's deadline the wait leaves unused, so its ``None`` is answered before the
#: adapter's own timer turns the call into a 504.
_DEADLINE_MARGIN_S = 0.5

#: The permission a cancel is checked against. Contract M9 names no run action of its own, and
#: ``agent.run`` (M06 section 3, operator and above) is the one that admitted the start: whoever
#: may start an agent's runs may stop them. Ruled in the pull request that added cancellation.
_CANCEL_ACTION = "agent.run"

#: The permission the owner's export is checked against. Contract M9 says ``session (owner)`` and
#: names no run action of its own; M02's ``tenancy.export`` is the action that admitted the export
#: this call serves (minimum role owner, ``reads_only`` so a suspended workspace can still take its
#: data out, design 6.2), and M01's registry already knows it. Ruled in oaf-orchestrator#46.
_EXPORT_ACTION = "tenancy.export"

#: Runs per export page. Each record carries the run's input and output, so a page is kept well
#: below the size of a list page of summaries; the caller follows ``next_cursor`` to the end.
EXPORT_PAGE_SIZE = 50


logger = logging.getLogger("oaf_orchestrator.runs")

#: How long an append waits for ``M10.begin_input`` before it answers anyway (contract M9 section
#: 2, oaf-runner#94): the call is bounded, and its failure fails closed.
BEGIN_INPUT_BOUND_S = 5.0

#: Box-reportable: the engine started work on input ``seq`` of a long-lived run (section 4).
_INPUT_ACCEPTED = "run.input.accepted"


def _accepted_seq(event: RunEventIn) -> int | None:
    """The ``seq`` a ``run.input.accepted`` names, or ``None`` when it names none usable."""
    seq = event.payload.get("seq")
    return seq if isinstance(seq, int) and not isinstance(seq, bool) and seq >= 1 else None


def error(code: str, **details: object) -> ApiError:
    """An M09 error with the status its contract row gives it (contract M9 section 5)."""
    return ApiError(code, status=ERROR_CODES[code], details=dict(details))


def _no_current_generation(refused: ApiError) -> bool:
    """Whether M05's refusal means *no generation is recorded* rather than *could not answer*.

    ``release.no_current_generation`` says so (oaf-kernel#31). Any other 404 is an api from before
    OpenAgenticFramework#33, which has no generation route. ``platform.unavailable`` is M05 not
    answering, so it fails the start like any other error: the caller tries again."""
    return refused.code == "release.no_current_generation" or refused.status == 404


class RunService:
    """``Runs``, ``RunEvents`` and ``BoxReports``, over this module's own schema."""

    def __init__(
        self,
        *,
        engine: AsyncEngine,
        identity: Identity,
        agents: Agents,
        threads: Threads | None = None,
        default_run_time_s: int = DEFAULT_RUN_TIME_S,
        descriptors: tuple[EngineDescriptor, ...] = (),
        response_poll_s: float = 0.25,
        tools: Tools | None = None,
        workflows: Workflows | None = None,
        notifications: Notifications | None = None,
        providers: Providers | None = None,
        assistant: AssistantDefinitions | None = None,
        runner: Runner | None = None,
        box_broker_url: str | None = None,
        generations: ReleaseGenerations | None = None,
        files: Files | None = None,
    ) -> None:
        self._engine = engine
        #: M18, to hand the files a person's input names to the new run (oaf-box#16). ``None`` in
        #: wiring with no M18: such a start is refused, never started with files it cannot read.
        self._files = files
        #: The broker as the box sees it (``OAF_BOX_BROKER_URL``): a step's routes are addresses on
        #: it, and the box refuses a step whose address is not exactly its own broker's, so this
        #: must be the value oaf-runner was given. ``None``: a step that names a connection is
        #: ``platform.unavailable``, never given an address nobody configured.
        self._box_broker_url = box_broker_url
        #: M10, for ``begin_input`` (oaf-runner#94): a long-lived run's box started its next input,
        #: and the broker must count ``max_steps`` for it. ``None`` in wiring with no M10: the
        #: broker then keeps counting the earlier input, which is fewer steps, never more.
        self._runner = runner
        #: M15's ``get_assistant_definition`` (oaf-orchestrator#6): an assistant run's package pin
        #: comes from its definition's ``tool_pins``. ``None`` in wiring with no M15: an assistant
        #: run's pins are then refused (``platform.unavailable``), never answered as "none".
        self._assistant = assistant
        #: M04's ``get_run_spend`` (oaf-kernel#170): an awaited child's cap at its start
        #: (P3S-18) and a run tree's total. ``None`` in wiring with no M04: a child of a parent
        #: with a spend cap is then refused (``platform.unavailable``), never started uncapped.
        self._providers = providers
        self._identity = identity
        self._agents = agents
        #: M13's ``notify_pending_action``, for a human node a box step's report makes ready
        #: (Task 5). Unwired, the logging stand-in (``LoggedNotifications``): never dropped.
        self._notifications: Notifications = notifications or LoggedNotifications()
        #: M05's release generation reads (OpenAgenticFramework#33 and #34): the generation a new
        #: run records, and the one ``get_run_pins`` reads back. ``None`` in wiring with no M05:
        #: runs then record none and resolve from the descriptor file, as before.
        self._generations = generations
        #: M08, for a workflow run's frozen graph at each step report (phase 4). ``None`` in
        #: wiring that serves no workflow run: its step work is then refused, never guessed.
        self._workflows = workflows
        #: M05, for the descriptors of an agent run's pinned tools: the untrusted marking reads
        #: them (``untrusted.py``). ``None`` counts every tool M05 would describe as outside.
        self._tools = tools
        self._pinned = ToolResolver(
            engine=engine, agents=agents, tools=tools, assistant=assistant, workflows=workflows
        )
        #: The engines this installation runs: an awaited child stops its parent's box, which
        #: only an engine that can resume survives. Empty means none can: an awaited child is
        #: then refused.
        self._descriptors = descriptors
        #: M06's thread operations (slices 3 and 4). ``None`` only in wiring that starts no run
        #: with a ``thread_key``; such a start is refused, never served without its thread.
        self._threads = threads
        self._default_run_time_s = default_run_time_s
        #: Starts the child runs a workflow run's frontier asks for when a box step's report moves
        #: it on, in the transaction that stores that frontier (``workflow_children``).
        self._children = WorkflowChildren(
            identity=identity,
            agents=agents,
            workflows=workflows,
            threads=threads,
            default_run_time_s=default_run_time_s,
        )
        #: How often ``await_trigger_response`` looks at the run while it waits.
        self._response_poll_s = response_poll_s

    @property
    def identity(self) -> Identity:
        """M01's client, shared with the pending-action service built beside this one."""
        return self._identity

    @property
    def agents(self) -> Agents:
        """M06's client, shared with the ledger and the pending-action service."""
        return self._agents

    @property
    def workflows(self) -> Workflows | None:
        """M08's client, shared with the pending-action service (workflow ``assistant_change``)."""
        return self._workflows

    @property
    def tools(self) -> Tools | None:
        """M05's client, shared with the ledger."""
        return self._tools

    @property
    def assistant(self) -> AssistantDefinitions | None:
        """M15's client, shared with the ledger: an assistant run's own tool pins."""
        return self._assistant

    # --- Runs ---------------------------------------------------------------------------------

    async def start_run(
        self, ctx: TenantContext, req: StartRunRequest, *, internal: bool = False
    ) -> Run:
        """Create a queued run; the same key from the same caller answers with the same run.

        ``internal``: the call came through the internal listener, where only oaf-api's modules
        reach M9. Only there is a ``run`` credential's test of a draft taken as the assistant's
        on-behalf-of test run (``_start_agent``); through the public door it is a child start.

        The order is contract M9's *Slices 3 and 4 additions* start order, and it is the whole
        start path:

        1. refuse what this slice does not serve, check the permission, validate the request (the
           ``thread_key`` pattern) and allocate the run's id;
        2. **claim the idempotency key first** (``_claim_key``): insert the ``run_idempotency``
           row with the allocated id. A concurrent request with the same key waits here on the
           unique key; a committed row answers as a replay (same body) or
           ``run.idempotency_conflict`` (different body), and nothing below runs -- so a replay
           re-reads no definition, records no second scope and never meets ``thread.busy``;
        3. read the version's **frozen** definition and, for a ``thread_key``, check that it has
           conversation memory (``agent.memory_off``);
        4. ``M06.open_thread`` with the starter's credential;
        5. lock the thread's ``run_threads`` row and refuse ``thread.busy`` while a run of the
           thread is not terminal;
        6. flush the thread's pending appends, then load and cap its history;
        7. record the run's scope, insert the run and its first events.

        Steps 2 to 7 are **one transaction** (the caller's, or one opened here), so any refusal
        or failure after step 2 rolls the key row back with everything else: no run, and the key
        is free for the request that was waiting on it. Step 7 records the scope before the
        insert because a run that became claimable before its scope was recorded could be claimed
        -- and minted a run credential -- with no scope behind it.
        """
        if ctx.credential == "run":
            if internal and is_test_of_draft(req):
                # The assistant's ``startAgentTestRun`` or ``startWorkflowTestRun``, forwarded by
                # M06 or M08 once it has checked the person's approval (contract M9 section 2: "run
                # (on-behalf-of: a test run through M06/M08, started for the on-behalf-of user)").
                # Any other run, and any start through the public door, is a child start and is
                # held to the pin below.
                behalf = await self._on_behalf_of_caller(ctx)
                if behalf is not None:
                    if req.definition.kind == "workflow":
                        return await self._start_workflow(ctx, req, behalf=behalf)
                    return await self._start_agent(ctx, req, behalf=behalf)
            # A run starts only the children its own version pins (``children.py``).
            return await self._start_child(ctx, req)
        if ctx.credential == "job":
            # Only an alert rule's bound job, for its rule's published workflow (glue#372).
            return await self._start_workflow(ctx, req, alert=True)
        if req.parent is not None:
            # Only a run attaches a child to itself: a person cannot make one run another's child,
            # which would hand the parent's wait, limit and cancellation to a run it never started.
            raise ApiError("auth.forbidden", status=403, details={"reason": "parent_needs_run"})
        if req.definition.kind == "diagnostic":
            return await self._start_diagnostic(ctx, req)
        if req.definition.kind == "workflow":
            return await self._start_workflow(ctx, req)
        if req.definition.kind == "assistant":
            return await self._start_assistant(ctx, req)
        if req.definition.kind == "system":
            return await self._start_system(ctx, req)
        if req.definition.kind != "agent":
            # The slice runs agents. Refused by the code that names the reason rather than by a
            # later failure inside the worker, where a reader would have to guess.
            raise error("run.definition_not_found", kind=req.definition.kind)
        return await self._start_agent(ctx, req)

    async def _on_behalf_of_caller(self, ctx: TenantContext) -> _Behalf | None:
        """The user a ``run`` credential acts for, read from its own run's row: an assistant run
        started by that user's session (``agent_runs.assistant.on_behalf_of_user``). ``None`` for
        every other run, whose start then stays a child start."""
        async with joined_or_new(self._engine, ctx) as conn:
            own = (
                await conn.execute(_OWN_ASSISTANT_ROW, {"id": str(to_uuid(ctx.actor.id, "run"))})
            ).one_or_none()
        user = on_behalf_of_user(own)
        if own is None or user is None:
            return None
        return _Behalf(user_id=user, untrusted_input_seen=bool(own.untrusted_input_seen))

    async def _hand_input_files(self, ctx: TenantContext, run_id: str, task_input: Any) -> None:
        """A person's start hands the files its input names (``FileRef``, ``{"$file": ...}``) to
        the new run (oaf-box#16): M18 checks each under the person's own credential, all or none,
        and refuses the start for a file they may not read. A start under any other credential
        hands nothing, so its run reads only its own files, as before."""
        file_ids = tuple(dict.fromkeys(input_file_ids(task_input)))
        if not file_ids or ctx.credential not in ("session", "api_key"):
            return
        if len(file_ids) > MAX_GRANTED_RUN_FILES:
            raise ApiError("request.validation", status=400, details={"field": "input"})
        if self._files is None:
            raise ApiError("platform.unavailable", status=503)
        await self._files.grant_run_files(ctx, run_id, file_ids)

    async def _start_agent(
        self, ctx: TenantContext, req: StartRunRequest, *, behalf: _Behalf | None = None
    ) -> Run:
        """An agent run that is a root of its own: a person's start, or (``behalf``) the test run
        of a draft the assistant's run starts for its user through M06 (``start_run``).

        For ``behalf`` the run is the user's: ``started_by`` is that user, so the user and the
        assistant (``_assistant_view``) both see it. The permission asked is the one the served
        operation checks, ``agent.test`` on this agent while ``startAgentTestRun`` is served, so
        M1 decides it for the user with the user's permissions as the ceiling; the assistant run
        has no ``agent.run`` of its own. The test run inherits whether the assistant run has seen
        outside text, as a child does (``children.py``): the input it is handed came from there.
        """
        if not 1 <= len(req.idempotency_key) <= 255:
            raise ApiError("request.validation", status=400, details={"field": "idempotency_key"})
        if req.thread_key is not None:
            if behalf is not None:
                # An assistant test run is one turn on a snapshot; it opens no thread of anyone's.
                raise ApiError("request.validation", status=400, details={"field": "thread_key"})
            check_thread_key(req.thread_key)
        if behalf is None:
            await self._identity.authorize(ctx, "agent.run")
        else:
            with serving_operation(ON_BEHALF_OF_TEST_OPERATION):
                await self._identity.authorize(
                    ctx,
                    ON_BEHALF_OF_TEST_ACTION,
                    Target(ref=TargetRef(kind="agent", id=req.definition.id)),
                )
        started_by = ctx.actor if behalf is None else Actor(kind="user", id=behalf.user_id)
        untrusted = req.untrusted_input or (behalf is not None and behalf.untrusted_input_seen)
        run_id = new_id("run")
        run_uuid = str(to_uuid(run_id, "run"))
        digest = start_body_digest(req.model_dump(mode="json", exclude={"idempotency_key"}))

        async with joined_or_new(self._engine, ctx) as conn:
            kept = await self._claim_key(conn, ctx, req.idempotency_key, digest, run_uuid)
            if kept is not None:
                return _run(kept, ctx.tenant_id)

            # The version named, the current published one (an omitted version, resolved now and
            # stored, Gaps 10), or a test run's snapshot (``agent_runs.spec_builder``).
            definition, frozen = await resolve_start(
                self._agents, ctx, req.definition, test=req.test
            )
            # OpenAgenticFramework#593: the input meets the pinned definition, before any row.
            # #601: with the schema's defaults filled in; that is the input the row stores.
            agent_input = check_agent_input(frozen, req.input, ref=_definition_label(definition))
            thread_id: str | None = None
            conversation: tuple[ConversationTurn, ...] = ()
            if req.thread_key is not None:
                if not frozen.memory.conversation:
                    raise ApiError("agent.memory_off", status=M06_ERROR_CODES["agent.memory_off"])
                threads = self._require_threads()
                with idempotency_key(f"{run_id}:open_thread"):
                    thread_id = await threads.open_thread(ctx, definition.id, req.thread_key)
                await lock_thread(conn, thread_id)
                busy = (await conn.execute(_LIVE_ON_THREAD, {"thread": thread_id})).first()
                if busy is not None:
                    raise error("thread.busy")
                await flush_pending(conn, ctx, threads, thread_id, key_prefix=run_id)
                conversation = cap_conversation(await threads.load_conversation(ctx, thread_id))

            scope = agent_scope(
                frozen, definition=definition, started_by=started_by.id, thread_id=thread_id
            )
            if behalf is None:
                await self._hand_input_files(ctx, run_id, agent_input)
            # M01's ``record_run_scope`` is a mutating internal call: its key is the new run's
            # id, which names this one scope and no other.
            with idempotency_key(f"{run_id}:record_run_scope"):
                await self._identity.record_run_scope(ctx, run_id, scope)

            limit = frozen.limits.max_run_time_s or self._default_run_time_s
            generation, assigned = await self._run_generation(
                conn, ctx, run_id, getattr(frozen, "release_generation", None)
            )
            row = (
                await conn.execute(
                    _INSERT_RUN,
                    {
                        "release_generation": generation,
                        "id": run_uuid,
                        "kind": "agent",
                        "definition_kind": definition.kind,
                        "definition_id": definition.id,
                        "definition_version": definition.version,
                        "test_snapshot_id": definition.test_snapshot_id,
                        "node_id": definition.node_id,
                        "system_task": definition.system_task,
                        # A person's start is a root of its own; a child is ``_start_child``'s.
                        "parent_run_id": None,
                        "root_run_id": run_uuid,
                        "awaited": True,
                        "started_by_kind": started_by.kind,
                        "started_by_id": started_by.id,
                        "test": req.test,
                        "summary_only": False,
                        "max_run_time_s": limit,
                        # An agent's box is never resumed after a loss in this slice.
                        "max_attempts": 1,
                        "input": json.dumps(agent_input),
                        # The replay rule lives in ``run_idempotency`` (S30-3), per caller; this
                        # column keeps its uniqueness by holding the run's own id, so two callers
                        # who chose the same key can never meet on it.
                        "idempotency_key": run_id,
                        "engine_id": frozen.engine_id,
                        "engine_version": frozen.engine_version,
                        "untrusted_input_seen": untrusted,
                        # OpenAgenticFramework#55: the sites the person typed, when they
                        # started it themselves.
                        "typed_hosts": typed_hosts_at_start(
                            ctx,
                            kind="agent",
                            trigger=None,
                            parent_run_id=None,
                            behalf=behalf is not None,
                            untrusted=untrusted,
                            task_input=agent_input,
                        ),
                        "thread_id": thread_id,
                        "conversation": json.dumps(
                            [turn.model_dump(mode="json") for turn in conversation]
                        ),
                        "parent_deadline": None,
                        "trigger": None,
                        # Long-lived exactly when the frozen definition says so (oaf-kernel#175).
                        "long_lived": frozen.long_lived,
                    },
                )
            ).one()
            await conn.execute(_INSERT_SEQ, {"run": row.id})
            if frozen.limits.max_spend is not None:
                # The version's own limit, fixed on the run (0003z): the cap its children start
                # under and the one every claim of it puts on its box.
                await conn.execute(_SET_MAX_SPEND, {"spend": frozen.limits.max_spend, "id": row.id})
            events = [
                RunEventIn(
                    type="run.run.queued",
                    payload={
                        "kind": "agent",
                        "definition": definition.model_dump(mode="json", exclude_none=True),
                        "test": req.test,
                    },
                )
            ]
            if untrusted:
                # S30-3: the starter says the input holds outside text. Recorded with the flag in
                # the run's first transaction, so the history explains the flag from its start.
                events.append(RunEventIn(type=_MARKED_UNTRUSTED, payload={"source": "run_input"}))
            events.extend(assigned)
            await insert_events(conn, ctx.tenant_id, run_id, events, ctx.actor)
            return _run(row, ctx.tenant_id)

    async def _start_workflow(
        self,
        ctx: TenantContext,
        req: StartRunRequest,
        *,
        alert: bool = False,
        behalf: _Behalf | None = None,
    ) -> Run:
        """Queue a workflow run of the version (or test snapshot) named (oaf-orchestrator#9).

        The agent start's order, without what a workflow does not have (threads, engines): the
        request; the permission **on this workflow** (``workflow.edit`` with the workflow as its
        target, before anything of it is read -- ruling: M08's action table names ``workflow.edit``
        for ``startWorkflowTestRun`` and M9 names no run action of its own; published runs come from
        triggers); the idempotency key; the frozen graph read with the starter's credential, and a
        test snapshot held to the workflow the request names; the scope; then the queued run and
        ``run.run.queued`` in one transaction. The run pins the version it names: every later read
        of its graph names that version.

        **One refusal for "not yours" and "not there"**: no permission on the workflow, a version or
        snapshot M08 does not have, and a snapshot of another workflow all answer
        ``run.definition_not_found``, so a caller cannot probe another workflow's ids. Without the
        target, permission on one workflow would start -- and record the bound connections of --
        any other.

        ``alert``: the caller is a ``job`` credential (``start_run`` sends every job here), and
        ``_admit_alert_job`` replaces the person's permission step (glue#372, P4S-40).

        ``behalf``: the test run of a draft the assistant's run starts for its user through M08
        (``start_run``; oaf-api#594), as ``_start_agent`` does for an agent's draft. The run is the
        user's (``started_by`` and its scope), M1 decides ``workflow.edit`` on this workflow for the
        user while ``startWorkflowTestRun`` is served, and the run inherits whether the assistant
        run has seen outside text.
        """
        if alert:
            # Before anything else is read or validated, so the refusal says nothing.
            await self._admit_alert_job(ctx, req)
        if self._workflows is None:
            raise error("run.definition_not_found", kind="workflow")
        if not 1 <= len(req.idempotency_key) <= 255:
            raise ApiError("request.validation", status=400, details={"field": "idempotency_key"})
        if req.thread_key is not None:
            raise ApiError("request.validation", status=400, details={"field": "thread_key"})
        definition = req.definition
        if behalf is not None:
            try:
                with serving_operation(ON_BEHALF_OF_WORKFLOW_TEST_OPERATION):
                    await self._identity.authorize(
                        ctx,
                        ON_BEHALF_OF_WORKFLOW_TEST_ACTION,
                        Target(ref=TargetRef(kind="workflow", id=definition.id)),
                    )
            except ApiError as refused:
                if refused.code != "auth.forbidden":
                    raise
                raise error("run.definition_not_found", kind="workflow") from None
        elif not alert:
            try:
                await self._identity.authorize(
                    ctx, "workflow.edit", Target(ref=TargetRef(kind="workflow", id=definition.id))
                )
            except ApiError as refused:
                if refused.code != "auth.forbidden":
                    raise
                raise error("run.definition_not_found", kind="workflow") from None
        started_by = ctx.actor if behalf is None else Actor(kind="user", id=behalf.user_id)
        untrusted = req.untrusted_input or (behalf is not None and behalf.untrusted_input_seen)
        run_id = new_id("run")
        run_uuid = str(to_uuid(run_id, "run"))
        digest = start_body_digest(req.model_dump(mode="json", exclude={"idempotency_key"}))
        async with joined_or_new(self._engine, ctx) as conn:
            kept = await self._claim_key(conn, ctx, req.idempotency_key, digest, run_uuid)
            if kept is not None:
                return _run(kept, ctx.tenant_id)
            try:
                if definition.test_snapshot_id is not None:
                    frozen = await self._workflows.get_test_snapshot(
                        ctx, definition.test_snapshot_id
                    )
                else:
                    assert (
                        definition.version is not None
                    )  # DefinitionRef refuses a workflow without
                    frozen = await self._workflows.get_frozen(
                        ctx,
                        WorkflowVersionRef(workflow_id=definition.id, version=definition.version),
                    )
            except ApiError as refused:
                if refused.code not in _WORKFLOW_NOT_THERE:
                    raise
                raise error("run.definition_not_found", kind="workflow") from None
            if frozen.workflow_id != definition.id:
                # A snapshot of another workflow: the permission above was for this one.
                raise error("run.definition_not_found", kind="workflow")
            # The children its version pins are its scope's ``child_refs`` (P4S-9).
            scope = workflow_scope(frozen, definition=definition, started_by=started_by.id)
            if behalf is None:
                await self._hand_input_files(ctx, run_id, req.input)
            with idempotency_key(f"{run_id}:record_run_scope"):
                await self._identity.record_run_scope(ctx, run_id, scope)
            generation, assigned = await self._run_generation(
                conn, ctx, run_id, frozen.release_generation
            )
            row = (
                await conn.execute(
                    _INSERT_RUN,
                    {
                        "release_generation": generation,
                        "id": run_uuid,
                        "kind": "workflow",
                        "definition_kind": "workflow",
                        "definition_id": definition.id,
                        "definition_version": definition.version,
                        "test_snapshot_id": definition.test_snapshot_id,
                        "node_id": None,
                        "system_task": None,
                        "parent_run_id": None,
                        "root_run_id": run_uuid,
                        "awaited": True,
                        "started_by_kind": started_by.kind,
                        "started_by_id": started_by.id,
                        "test": req.test,
                        "summary_only": frozen.settings.summary_only,
                        # P4S-23: the version's limit, or the installation default.
                        "max_run_time_s": frozen.settings.max_run_time_s
                        or self._default_run_time_s,
                        # The workflow box can always resume (M09 *Waiting*): a lost box is a new
                        # claim at the same frontier, its unreported step a new attempt.
                        "max_attempts": WORKFLOW_MAX_ATTEMPTS,
                        "input": json.dumps(req.input),
                        "idempotency_key": run_id,
                        "engine_id": None,
                        "engine_version": None,
                        "untrusted_input_seen": untrusted,
                        "typed_hosts": typed_hosts_at_start(
                            ctx,
                            kind="workflow",
                            trigger=None,
                            parent_run_id=None,
                            behalf=behalf is not None,
                            untrusted=untrusted,
                            task_input=req.input,
                        ),
                        "thread_id": None,
                        "conversation": "[]",
                        "parent_deadline": None,
                        "trigger": None,
                        "long_lived": False,
                    },
                )
            ).one()
            await conn.execute(_INSERT_SEQ, {"run": row.id})
            events = [
                RunEventIn(
                    type="run.run.queued",
                    payload={
                        "kind": "workflow",
                        "definition": definition.model_dump(mode="json", exclude_none=True),
                        "test": req.test,
                    },
                )
            ]
            if untrusted:
                events.append(RunEventIn(type=_MARKED_UNTRUSTED, payload={"source": "run_input"}))
            events.extend(assigned)
            await insert_events(conn, ctx.tenant_id, run_id, events, ctx.actor)
            return _run(row, ctx.tenant_id)

    async def _admit_alert_job(self, ctx: TenantContext, req: StartRunRequest) -> None:
        """``start_run`` under a ``job`` (contract M9 *Amendments (2026-11-20, glue#372)*, P4S-40).

        Only a job bound to an alert rule (M01 ``bound_source_kind = "alert_rule"``, read through
        ``oaf.current_job_binding()``) starts, and only the rule's own workflow, read from the
        binding's ``bound_scope`` and never from the request, at the version
        ``M08.current_published`` answers now under the same credential. A plain job, a job bound
        to anything else, a dead binding, another definition kind or workflow, a version not
        named, a test run or snapshot, a parent, a thread and a conversation are one
        ``auth.forbidden``, before any definition is looked up and before the idempotency key is
        claimed. The bound workflow itself having no live version is
        ``run.definition_not_published``: it is the workflow the job is bound to, so the answer
        tells it nothing it was not bound to. Another version of it is ``auth.forbidden``. Then
        M01 decides ``workflow.run`` on that workflow, M08's action for this start alone.

        The key is claimed per caller (``run_idempotency``), and every delivery holds its own
        credential, so a replay can only answer a run this same job started.
        """
        definition = req.definition
        async with joined_or_new(self._engine, ctx) as conn:
            row = (await conn.execute(_JOB_BINDING)).first()
        scope = {} if row is None else (row.scope or {})
        if (
            row is None
            or not row.live
            or row.source_kind != ALERT_RULE_SOURCE_KIND
            or definition.kind != "workflow"
            or not _names_bound_workflow(definition.id, scope.get("workflow_id"))
            or definition.version is None
            or definition.test_snapshot_id is not None
            or req.test
            or req.parent is not None
            or req.thread_key is not None
            or req.conversation_id is not None
        ):
            raise ApiError("auth.forbidden", status=403, details={"reason": "not_this_alert"})
        if self._workflows is None:
            raise error("run.definition_not_published", kind="workflow")
        try:
            live = await self._workflows.current_published(ctx, definition.id)
        except ApiError as refused:
            if refused.code not in ("workflow.not_found", "workflow.not_published"):
                raise
            raise error("run.definition_not_published", kind="workflow") from None
        if live.version != definition.version:
            raise ApiError("auth.forbidden", status=403, details={"reason": "not_this_alert"})
        await self._identity.authorize(
            ctx, "workflow.run", Target(ref=TargetRef(kind="workflow", id=definition.id))
        )

    def _plain_insert(
        self,
        ctx: TenantContext,
        run_uuid: str,
        run_id: str,
        req: StartRunRequest,
        *,
        kind: str,
        long_lived: bool,
        max_run_time_s: int | None = None,
    ) -> dict[str, Any]:
        """The insert of a root run with no engine pin, thread, parent or trigger: an assistant
        run's (long-lived, ``ASSISTANT_LONG_LIVED``) and an ingestion run's (one-shot). The caller
        says which, so neither inherits the other's."""
        definition = req.definition
        return {
            "id": run_uuid,
            "kind": kind,
            "definition_kind": definition.kind,
            "definition_id": definition.id,
            "definition_version": definition.version,
            "test_snapshot_id": None,
            "node_id": None,
            "system_task": definition.system_task,
            "parent_run_id": None,
            "root_run_id": run_uuid,
            "awaited": True,
            "started_by_kind": ctx.actor.kind,
            "started_by_id": ctx.actor.id,
            "test": False,
            "summary_only": False,
            "max_run_time_s": max_run_time_s or self._default_run_time_s,
            "max_attempts": 1,
            "input": json.dumps(req.input),
            "idempotency_key": run_id,
            "engine_id": None,
            "engine_version": None,
            "untrusted_input_seen": req.untrusted_input,
            "thread_id": None,
            "conversation": "[]",
            "parent_deadline": None,
            "trigger": None,
            "long_lived": long_lived,
        }

    async def _run_generation(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run_id: str,
        frozen_generation: str | None,
    ) -> tuple[str | None, list[RunEventIn]]:
        """The release generation a new run records, in ``start_run``'s transaction (M09
        *Amendments (2026-12-09, OpenAgenticFramework#34)* point 1), and the
        ``run.run.generation_assigned`` event that records it.

        A run of a frozen version or test snapshot takes the object's own generation; every other
        run one read of ``M05.current_release_generation``. The shared release lock is taken
        before the row is written, so a collection cannot remove the generation meanwhile.

        **No generation is not an error here yet.** An api from before OpenAgenticFramework#33
        records none and serves no read, and a frozen object from before the backfill names none:
        the run is then written with ``NULL`` and resolves from the descriptor file at its claim,
        exactly as before, and the runner admits its image from the release list.
        """
        source = "frozen"
        generation = frozen_generation
        if generation is None:
            source = "current"
            generation = await self._current_generation(ctx)
        if generation is None:
            return None, []
        await conn.execute(_SHARE_RELEASE_LOCK)
        event = RunEventIn(
            type="run.run.generation_assigned",
            payload={
                "run_id": run_id,
                "release_generation": generation,
                "reason": "created",
                "source": source,
            },
        )
        return generation, [event]

    async def _current_generation(self, ctx: TenantContext) -> str | None:
        """M05's current generation, or ``None`` when the api records none.

        Exactly two answers mean *none*: ``platform.unavailable`` with status 503, which is how
        the contract says no generation is recorded (``current_release_generation``), and a 404,
        which is an api from before OpenAgenticFramework#33 that serves no such route. Any other
        failure is raised, so the start fails and is retried, and no run is queued with ``NULL``
        because M05 could not be asked.
        """
        if self._generations is None:
            return None
        try:
            return (await self._generations.current_release_generation(ctx)).generation
        except ApiError as refused:
            if not _no_current_generation(refused):
                raise
            logger.warning(
                "no current release generation (%s %s); the run resolves from the descriptor file",
                refused.status,
                refused.code,
            )
            return None

    async def _queue_plain(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run_id: str,
        insert: dict[str, Any],
        req: StartRunRequest,
    ) -> Any:
        """Insert the run and its first events, in the start's transaction."""
        generation, assigned = await self._run_generation(conn, ctx, run_id, None)
        row = (
            await conn.execute(
                _INSERT_RUN, {**insert, "release_generation": generation, "typed_hosts": []}
            )
        ).one()
        await conn.execute(_INSERT_SEQ, {"run": row.id})
        events = [
            RunEventIn(
                type="run.run.queued",
                payload={
                    "kind": insert["kind"],
                    "definition": req.definition.model_dump(mode="json", exclude_none=True),
                    "test": False,
                },
            )
        ]
        if req.untrusted_input:
            events.append(RunEventIn(type=_MARKED_UNTRUSTED, payload={"source": "run_input"}))
        events.extend(assigned)
        await insert_events(conn, ctx.tenant_id, run_id, events, ctx.actor)
        return row

    async def _start_assistant(self, ctx: TenantContext, req: StartRunRequest) -> Run:
        """A conversation's run of M15's assistant (``agent_runs.assistant``): started by the
        user's own session only, for the one assistant definition, naming the conversation it
        serves. The scope records the session's user as the on-behalf-of user and the kernel's
        ``ASSISTANT_ALLOWED_OPERATIONS``, before the run is claimable; the conversation is kept on
        the run (0003z) for the engine's ``assistant_conversation`` memory binding."""
        if ctx.credential != "session" or ctx.actor.kind != "user":
            # R12: an assistant acts for the person whose session opened the conversation; an API
            # key, a delegation or a job has no such person.
            raise ApiError("auth.forbidden", status=403, details={"reason": "assistant_session"})
        if req.definition.id != ASSISTANT_DEFINITION_ID or req.definition.system_task is not None:
            raise error("run.definition_not_found", kind="assistant")
        if req.conversation_id is None or not 1 <= len(req.conversation_id) <= 80:
            raise ApiError("request.validation", status=400, details={"field": "conversation_id"})
        if req.test or req.thread_key is not None:
            field = "test" if req.test else "thread_key"
            raise ApiError("request.validation", status=400, details={"field": field})
        if not 1 <= len(req.idempotency_key) <= 255:
            raise ApiError("request.validation", status=400, details={"field": "idempotency_key"})
        # R22 (glue#377): the model M15 read for this conversation. Its provider is the one the
        # run's scope admits, and M15 answers the same pair as the definition's ``provider_ref``.
        model = assistant_model(req.input)
        if model is None:
            raise ApiError("request.validation", status=400, details={"field": "input.model"})
        await self._identity.authorize(ctx, ASSISTANT_START_ACTION)
        run_id = new_id("run")
        run_uuid = str(to_uuid(run_id, "run"))
        digest = start_body_digest(req.model_dump(mode="json", exclude={"idempotency_key"}))
        async with joined_or_new(self._engine, ctx) as conn:
            kept = await self._claim_key(conn, ctx, req.idempotency_key, digest, run_uuid)
            if kept is not None:
                return _run(kept, ctx.tenant_id)
            scope = assistant_scope(
                req.definition, user_id=ctx.actor.id, provider_id=model.provider_id
            )
            with idempotency_key(f"{run_id}:record_run_scope"):
                await self._identity.record_run_scope(ctx, run_id, scope)
            # RunKind has no ``assistant``: the assistant is an agent on the minimal engine
            # (ADR 0001 rule 8), and its definition kind says which.
            insert = self._plain_insert(
                ctx,
                run_uuid,
                run_id,
                req,
                kind="agent",
                long_lived=ASSISTANT_LONG_LIVED,
                max_run_time_s=ASSISTANT_MAX_RUN_TIME_S,
            )
            row = await self._queue_plain(conn, ctx, run_id, insert, req)
            await conn.execute(
                _SET_CONVERSATION, {"conversation": req.conversation_id, "id": row.id}
            )
            return _run(row, ctx.tenant_id)

    async def _start_system(self, ctx: TenantContext, req: StartRunRequest) -> Run:
        """M06's knowledge ingestion run for one set (``agent_runs.ingestion``): a person's
        credential, ``agent.edit`` on the agent the definition names, an input whose agent is that
        agent, and a scope naming the one set it may write and the one provider it may reach."""
        if req.definition.system_task != INGESTION_TASK:
            raise error("run.definition_not_found", kind="system")
        if ctx.credential not in PERSON_KINDS:
            raise ApiError("auth.forbidden", status=403, details={"reason": "system_run_starter"})
        if req.test or req.thread_key is not None or req.conversation_id is not None:
            raise ApiError("request.validation", status=400, details={"field": "definition"})
        if not 1 <= len(req.idempotency_key) <= 255:
            raise ApiError("request.validation", status=400, details={"field": "idempotency_key"})
        try:
            start = IngestionStart.model_validate(req.input)
        except ValueError:
            raise ApiError("request.validation", status=400, details={"field": "input"}) from None
        if start.agent_id != req.definition.id:
            raise ApiError("request.validation", status=400, details={"field": "input.agent_id"})
        await self._identity.authorize(
            ctx,
            INGESTION_START_ACTION,
            Target(ref=TargetRef(kind="agent", id=req.definition.id)),
        )
        run_id = new_id("run")
        run_uuid = str(to_uuid(run_id, "run"))
        digest = start_body_digest(req.model_dump(mode="json", exclude={"idempotency_key"}))
        async with joined_or_new(self._engine, ctx) as conn:
            kept = await self._claim_key(conn, ctx, req.idempotency_key, digest, run_uuid)
            if kept is not None:
                return _run(kept, ctx.tenant_id)
            scope = ingestion_scope(req.definition, start, started_by=ctx.actor.id)
            with idempotency_key(f"{run_id}:record_run_scope"):
                await self._identity.record_run_scope(ctx, run_id, scope)
            insert = self._plain_insert(ctx, run_uuid, run_id, req, kind="system", long_lived=False)
            row = await self._queue_plain(conn, ctx, run_id, insert, req)
            return _run(row, ctx.tenant_id)

    async def _assistant_view(self, conn: AsyncConnection, ctx: TenantContext) -> str | None:
        """For an assistant run's credential, the condition on ``runs`` its user may see:
        ``"all"`` for an admin or owner of the tenant, else that user's id; ``None`` for any other
        credential (``agent_runs.assistant``)."""
        if ctx.credential != "run":
            return None
        own = (
            await conn.execute(_OWN_ROW, {"id": str(to_uuid(ctx.actor.id, "run"))})
        ).one_or_none()
        user = on_behalf_of_user(own)
        if user is None:
            return None
        admins = await self._identity.list_members_with_role(ctx, list(ADMIN_ROLES))
        return "all" if user in admins else user

    async def _start_child(self, ctx: TenantContext, req: StartRunRequest) -> Run:
        """A run starts one of the children its version pins (``children.py`` says what a child
        can never do, and why each check is here).

        The order: the request alone; the key (a replay answers with the child the first attempt
        made, before anything about the parent is read -- the first attempt may already have put
        the parent in ``waiting``); the parent's row ``FOR UPDATE``; the pin, from the parent's
        frozen version and from M1 against the parent's recorded scope; the child's own frozen
        version and scope; the child, clamped to the parent's remaining time; and the parent's
        side -- ``run.child.started`` and, for an awaited child, its wait. One transaction.
        """
        parent_id, awaited = check_child_request(ctx, req)
        if not 1 <= len(req.idempotency_key) <= 255:
            raise ApiError("request.validation", status=400, details={"field": "idempotency_key"})
        if req.definition.kind == "diagnostic":
            return await self._start_diagnostic_child(ctx, req, parent_id, awaited)
        assert req.definition.version is not None  # check_child_request refused anything else
        ref = AgentVersionRef(id=req.definition.id, version=req.definition.version)
        run_id = new_id("run")
        run_uuid = str(to_uuid(run_id, "run"))
        parent_uuid = str(to_uuid(parent_id, "run"))
        digest = start_body_digest(req.model_dump(mode="json", exclude={"idempotency_key"}))

        async with joined_or_new(self._engine, ctx) as conn:
            # No expiry for a run's keys: a reclaim days later must still find the child.
            kept = await self._claim_key(
                conn, ctx, req.idempotency_key, digest, run_uuid, expires=False
            )
            if kept is not None:
                return _run(kept, ctx.tenant_id)
            row, remaining_s, deadline = await lock_parent(conn, parent_uuid)
            parent = check_parent(row, remaining_s, deadline)
            if row.definition_kind != "agent":
                # A diagnostic run's scope pins diagnostic children only.
                raise ApiError("run.child_not_pinned", status=403)
            # The parent's own pin: its version, or a test run's snapshot (``read_definition``).
            parent_frozen = await read_definition(self._agents, ctx, parent.definition)
            require_pinned(parent_frozen, ref)
            await self._identity.authorize(
                ctx, "agent.run", Target(ref=TargetRef(kind="agent", id=ref.agent_id))
            )
            frozen = await self._agents.get_frozen(ctx, ref)
            require_within_scope(parent_frozen, frozen)
            # #593, #601: checked with its defaults filled in, and stored that way.
            agent_input = check_agent_input(frozen, req.input, ref=f"{ref.id}@{ref.version}")
            scope = agent_scope(
                frozen,
                definition=DefinitionRef(kind="agent", id=ref.id, version=ref.version),
                started_by=ctx.actor.id,
            )
            with idempotency_key(f"{run_id}:record_run_scope"):
                await self._identity.record_run_scope(ctx, run_id, scope)
            own_limit = frozen.limits.max_run_time_s or self._default_run_time_s
            # P3S-18: an awaited child spends from its parent. Read before the insert, under the
            # parent's row lock, so the child's cap is fixed with it.
            max_spend = frozen.limits.max_spend
            if awaited:
                max_spend = await self._child_max_spend(
                    conn, ctx, parent_id, parent_uuid, row, parent_frozen, frozen
                )
            untrusted = parent.untrusted_input_seen or req.untrusted_input
            generation, assigned = await self._run_generation(
                conn, ctx, run_id, frozen.release_generation
            )
            row = (
                await conn.execute(
                    _INSERT_RUN,
                    {
                        "release_generation": generation,
                        "typed_hosts": [],
                        "id": run_uuid,
                        "kind": "agent",
                        "definition_kind": "agent",
                        "definition_id": ref.agent_id,
                        "definition_version": ref.version,
                        "test_snapshot_id": None,
                        "node_id": None,
                        "system_task": None,
                        "parent_run_id": parent_uuid,
                        # The parent's root, not the parent: a tree has one root.
                        "root_run_id": parent.root_run_id,
                        "awaited": awaited,
                        "started_by_kind": ctx.actor.kind,
                        "started_by_id": ctx.actor.id,
                        "test": parent.test,
                        "summary_only": parent.summary_only,
                        # Its own limit; the parent's deadline is its ceiling (parent_deadline).
                        "max_run_time_s": own_limit,
                        "max_attempts": 1,
                        "input": json.dumps(agent_input),
                        "idempotency_key": run_id,
                        "engine_id": frozen.engine_id,
                        "engine_version": frozen.engine_version,
                        "untrusted_input_seen": untrusted,
                        "thread_id": None,
                        "conversation": "[]",
                        "parent_deadline": parent.deadline,
                        "trigger": None,
                        # As a root's (oaf-kernel#175: "exactly when"); its parent's deadline
                        # still caps it, so an awaited long-lived child cannot outlive the parent.
                        "long_lived": frozen.long_lived,
                    },
                )
            ).one()
            await conn.execute(_INSERT_SEQ, {"run": row.id})
            if max_spend is not None:
                await conn.execute(_SET_MAX_SPEND, {"spend": max_spend, "id": row.id})
            events = [
                RunEventIn(
                    type="run.run.queued",
                    payload={
                        "kind": "agent",
                        "definition": {"kind": "agent", "id": ref.agent_id, "version": ref.version},
                        "test": parent.test,
                        "parent_run_id": parent_id,
                    },
                )
            ]
            if untrusted:
                source = "parent" if parent.untrusted_input_seen else "run_input"
                events.append(RunEventIn(type=_MARKED_UNTRUSTED, payload={"source": source}))
            events.extend(assigned)
            await insert_events(conn, ctx.tenant_id, run_id, events, ctx.actor)
            await wait_for_child(conn, ctx.tenant_id, parent_id, run_id, awaited, ctx.actor)
            return _run(row, ctx.tenant_id)

    async def _child_max_spend(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        parent_id: str,
        parent_uuid: str,
        parent_row: Any,
        parent_frozen: FrozenAgent,
        child_frozen: FrozenAgent,
    ) -> Decimal | None:
        """An awaited child's spend cap: its own version's limit, capped at what its parent has
        left (``agent_runs.spend``). The parent's cap is its stored one (0003z), or its frozen
        version's for a run queued before that column existed."""
        parent_cap = parent_row.max_spend
        if parent_cap is None:
            parent_cap = parent_frozen.limits.max_spend
        own = child_frozen.limits.max_spend
        if parent_cap is None:
            return own
        if self._providers is None:
            # No way to read what the parent spent: refused rather than started uncapped.
            raise ApiError("platform.unavailable", status=503, details={"operation": "m04"})
        below = (
            await conn.execute(_DESCENDANTS, {"id": parent_uuid, "awaited_only": True})
        ).scalars()
        total = (await spent(self._providers, ctx, parent_id))[0]
        for child_uuid in below:
            total += (await spent(self._providers, ctx, from_uuid(child_uuid, "run")))[0]
        return child_max_spend(own, parent_cap, total)

    async def run_tree_spend(self, ctx: TenantContext, run_id: str) -> RunTreeSpend:
        """The run's own recorded spend and the computed total over it and every run below it,
        awaited or detached (oaf-kernel#170's ruling: summed from ``M04.get_run_spend`` per run,
        never stored). Readable by whoever may read the run (``get_run``'s rule, refusals
        included); each run's figure is read from M04 under the same credential."""
        await self.get_run(ctx, run_id)
        if self._providers is None:
            raise ApiError("platform.unavailable", status=503, details={"operation": "m04"})
        async with joined_or_new(self._engine, ctx) as conn:
            below = (
                await conn.execute(
                    _DESCENDANTS, {"id": str(to_uuid(run_id, "run")), "awaited_only": False}
                )
            ).scalars()
            descendants = [from_uuid(found, "run") for found in below]
        return await tree_spend(self._providers, ctx, run_id, descendants)

    # --- the diagnostic task (P2-5) -----------------------------------------------------------

    async def _start_diagnostic(self, ctx: TenantContext, req: StartRunRequest) -> Run:
        """A person's start of the built-in diagnostic definition (contract M9 *The diagnostic
        task*): ``run.start_diagnostic`` (admin), the input validated before anything is written,
        then the same key, scope and insert order as an agent's start, in one transaction."""
        if not is_diagnostic(req.definition):
            raise error("run.definition_not_found", kind=req.definition.kind)
        if req.thread_key is not None or req.conversation_id is not None:
            raise ApiError("request.validation", status=400, details={"field": "thread_key"})
        if not 1 <= len(req.idempotency_key) <= 255:
            raise ApiError("request.validation", status=400, details={"field": "idempotency_key"})
        # Permission before validation: a caller who may not start one learns nothing about what
        # the input would have needed.
        await self._identity.authorize(ctx, START_ACTION)
        script = validate_input(req.input)
        run_id = new_id("run")
        run_uuid = str(to_uuid(run_id, "run"))
        digest = start_body_digest(req.model_dump(mode="json", exclude={"idempotency_key"}))
        async with joined_or_new(self._engine, ctx) as conn:
            kept = await self._claim_key(conn, ctx, req.idempotency_key, digest, run_uuid)
            if kept is not None:
                return _run(kept, ctx.tenant_id)
            return await self._queue_diagnostic(
                conn,
                ctx,
                run_id,
                req.input,
                script,
                parent=None,
                awaited=True,
                test=req.test,
                untrusted=req.untrusted_input,
            )

    async def _start_diagnostic_child(
        self, ctx: TenantContext, req: StartRunRequest, parent_id: str, awaited: bool
    ) -> Run:
        """A diagnostic run's own ``start_child``: admitted only by its scope's
        ``child_refs {"diagnostic:1"}`` (M01's ``pinned_child`` rule on ``run.start_diagnostic``),
        and only from a diagnostic parent. Everything ``_start_child`` holds for an agent child
        holds here too: the key first, the parent locked and fenced to its live claim, the
        parent's ``test``, ``summary_only`` and ``untrusted_input_seen`` inherited, its deadline
        the child's ceiling, and a provider only if it is the parent's own."""
        script = validate_input(req.input)
        run_id = new_id("run")
        run_uuid = str(to_uuid(run_id, "run"))
        parent_uuid = str(to_uuid(parent_id, "run"))
        digest = start_body_digest(req.model_dump(mode="json", exclude={"idempotency_key"}))
        async with joined_or_new(self._engine, ctx) as conn:
            kept = await self._claim_key(
                conn, ctx, req.idempotency_key, digest, run_uuid, expires=False
            )
            if kept is not None:
                return _run(kept, ctx.tenant_id)
            row, remaining_s, deadline = await lock_parent(conn, parent_uuid)
            parent = check_parent(row, remaining_s, deadline)
            if row.definition_kind != "diagnostic":
                # An agent's pinned children are agents (its scope names no diagnostic:1).
                raise ApiError("run.child_not_pinned", status=403)
            await self._identity.authorize(
                ctx, START_ACTION, Target(ref=TargetRef(kind="diagnostic", id=DIAGNOSTIC_REF))
            )
            parent_provider = (row.input or {}).get("provider_id")
            if script.provider_id is not None and script.provider_id != parent_provider:
                raise ApiError(
                    "run.child_not_pinned", status=403, details={"reason": "scope_exceeds_parent"}
                )
            child = await self._queue_diagnostic(
                conn,
                ctx,
                run_id,
                req.input,
                script,
                parent=parent,
                parent_id=parent_id,
                awaited=awaited,
                test=parent.test,
                untrusted=parent.untrusted_input_seen or req.untrusted_input,
            )
            await wait_for_child(conn, ctx.tenant_id, parent_id, run_id, awaited, ctx.actor)
            return child

    async def _queue_diagnostic(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run_id: str,
        raw: dict[str, Any],
        script: DiagnosticInput,
        *,
        parent: ParentFacts | None,
        awaited: bool,
        test: bool,
        untrusted: bool,
        parent_id: str | None = None,
        trigger: dict[str, str] | None = None,
    ) -> Run:
        """Record the scope, then insert the queued diagnostic run and its first events.

        The scope is recorded before the insert, as for an agent: a run claimable before its
        scope exists could be minted a credential with nothing behind it."""
        run_uuid = str(to_uuid(run_id, "run"))
        scope = diagnostic_scope(ctx.actor.id, script.provider_id)
        with idempotency_key(f"{run_id}:record_run_scope"):
            # A triggered start names the trigger it serves (the one on the run row it is about
            # to write); M01 checks it against the firing credential's binding (oaf-kernel#156).
            await self._identity.record_run_scope(
                ctx, run_id, scope, trigger_id=None if trigger is None else trigger["id"]
            )
        summary_only = script.summary_only or (parent is not None and parent.summary_only)
        kept_input = store_input(raw, script)
        if summary_only and not script.summary_only:
            # Inherited from the parent: the child keeps its script as the parent keeps its own.
            kept_input = {k: v for k, v in kept_input.items() if k != "trigger_payload"}
        generation, assigned = await self._run_generation(conn, ctx, run_id, None)
        row = (
            await conn.execute(
                _INSERT_RUN,
                {
                    "release_generation": generation,
                    "typed_hosts": [],
                    "id": run_uuid,
                    "kind": "diagnostic",
                    "definition_kind": DIAGNOSTIC_DEFINITION.kind,
                    "definition_id": DIAGNOSTIC_DEFINITION.id,
                    "definition_version": DIAGNOSTIC_DEFINITION.version,
                    "test_snapshot_id": None,
                    "node_id": None,
                    "system_task": None,
                    "parent_run_id": None if parent_id is None else str(to_uuid(parent_id, "run")),
                    "root_run_id": run_uuid if parent is None else parent.root_run_id,
                    "awaited": awaited,
                    "started_by_kind": ctx.actor.kind,
                    "started_by_id": ctx.actor.id,
                    "test": test,
                    "summary_only": summary_only,
                    "max_run_time_s": script.run_time_s or self._default_run_time_s,
                    "max_attempts": script.attempts,
                    "input": json.dumps(kept_input),
                    "idempotency_key": run_id,
                    "engine_id": DIAGNOSTIC_ENGINE_ID,
                    "engine_version": DIAGNOSTIC_ENGINE_VERSION,
                    "untrusted_input_seen": untrusted,
                    "thread_id": None,
                    "conversation": "[]",
                    "parent_deadline": None if parent is None else parent.deadline,
                    "trigger": None if trigger is None else json.dumps(trigger),
                    "long_lived": script.long_lived,
                },
            )
        ).one()
        await conn.execute(_INSERT_SEQ, {"run": row.id})
        queued: dict[str, Any] = {
            "kind": "diagnostic",
            "definition": DIAGNOSTIC_DEFINITION.model_dump(mode="json", exclude_none=True),
            "test": test,
        }
        if parent_id is not None:
            queued["parent_run_id"] = parent_id
        if trigger is not None:
            queued["trigger"] = trigger
        events = [RunEventIn(type="run.run.queued", payload=queued)]
        if untrusted:
            source = "parent" if parent is not None and parent.untrusted_input_seen else "run_input"
            events.append(RunEventIn(type=_MARKED_UNTRUSTED, payload={"source": source}))
        events.extend(assigned)
        await insert_events(conn, ctx.tenant_id, run_id, events, ctx.actor)
        return _run(row, ctx.tenant_id)

    # --- triggered starts (oaf-orchestrator#48) -----------------------------------------------

    async def _require_firing_of(self, conn: AsyncConnection, trigger_id: str) -> str | None:
        """The firing key bound to the credential in scope, which must be a live firing
        credential **of this trigger** that names its key; else ``auth.forbidden``.

        Without this a firing's credential is just "some job of the tenant", and trigger A's
        firing could start runs for trigger B, find B's firings and read B's outputs. The binding
        is M01's (``oaf.current_job_binding()``), written once at mint from M11's own row, so
        nothing the caller sends can choose it. A plain job (no bound source), a bound kind that
        is not a firing, a dead row and a trigger id that is not the binding's are one refusal.

        **The firing key** (M01 *Amendments (2026-11-17, oaf-api#420)* item 2, oaf-api#421). Every
        firing's binding names the key M9 deduplicates on (``delivery:…``, ``test:…``,
        ``schedule:<slot>``). Each operation then holds its firing to it: start and lookup name
        the key, and the wait names a run whose recorded key must be it. A binding with no key is
        refused for all three (``not_this_firing``), so one firing's credential can never reach
        another firing of its own trigger -- not even its run's output.

        **A watcher poll names no key, by design** (``oaf.dequeue_firing_job``): one poll finds
        several new items and starts one run per item, each keyed ``watcher:<item key>``, so no
        single key can be bound when the poll's job is minted. Its binding answers ``None`` here,
        and ``_require_key`` then admits only a ``watcher:`` key of this same trigger for a start
        or a lookup; the wait refuses it (a watcher's run has no sender waiting on a response).
        Refusing it outright (#73) left every watcher's start ``auth.forbidden``
        (OpenAgenticFramework#656).
        """
        found = _BOUNDARY.fullmatch(trigger_id)
        row = (await conn.execute(_JOB_BINDING)).first()
        scope = {} if row is None else (row.scope or {})
        bound = scope.get("trigger_id")
        if (
            found is None
            or row is None
            or not row.live
            or row.source_kind not in FIRING_SOURCE_KINDS
            or bound is None
            or uuid.UUID(str(bound)) != uuid.UUID(hex=found.group(1))
        ):
            raise ApiError("auth.forbidden", status=403, details={"reason": "not_this_trigger"})
        bound_key = scope.get("firing_key")
        if not bound_key:
            if row.source_kind == WATCHER_POLL_SOURCE_KIND and "firing_key" not in scope:
                return None
            raise ApiError("auth.forbidden", status=403, details={"reason": "not_this_firing"})
        return str(bound_key)

    @staticmethod
    def _require_key(bound_key: str | None, firing_key: str | None) -> None:
        """``firing_key`` is the binding's key; under a watcher poll's binding (``None``), a
        ``watcher:`` key with an item key after it."""
        if bound_key is None:
            if (
                firing_key is not None
                and firing_key.startswith(WATCHER_KEY_PREFIX)
                and len(firing_key) > len(WATCHER_KEY_PREFIX)
            ):
                return
            raise ApiError("auth.forbidden", status=403, details={"reason": "not_this_firing"})
        if firing_key is None or firing_key != bound_key:
            raise ApiError("auth.forbidden", status=403, details={"reason": "not_this_firing"})

    async def start_triggered_run(
        self,
        ctx: TenantContext,
        trigger_id: str,
        firing_key: str,
        payload: dict[str, Any],
        limits: TriggerLimits,
        run_id: str,
        target: TriggerTarget,
        source_node_id: str | None,
    ) -> TriggeredRunRef:
        """Queue the run of one firing, under that firing's bound ``job`` credential, with the id
        M11's firing definer pre-allocated (contract M9 *Triggered starts*, M11 section 2).

        The order, all in the caller's transaction:

        1. the credential: only a live firing credential bound to **this trigger** starts its
           run (``_require_firing_of``; the internal declaration admits ``job`` alone);
        2. the trigger's lock, so steps 3 to 7 are one step for that trigger;
        3. **the pin** (oaf-kernel#216): ``target`` must be exactly what the bound trigger's row
           pins now, and ``source_node_id`` exactly the row's trigger node (oaf-orchestrator#104;
           ``None`` equals only ``None``), read through M11's ``oaf.bound_trigger_target()`` in
           this transaction -- never the caller's word -- or ``auth.forbidden``, so a firing of
           trigger A cannot start B's target, any other definition of the tenant, or another
           branch of the same workflow. The definer holds the trigger row ``FOR SHARE`` to commit,
           so a change of target either waits for this start (which then ran the old pin,
           committed before the change) or came first (and this start is refused). The run's
           trigger reference records the **row's** node as ``node_id``, and a workflow run starts
           there (``interpreter_for``);
        4. **same firing, same run**: a run already started for ``(trigger, firing key)`` is the
           answer, ``created = false``, and nothing else happens -- no limit is counted against a
           replay, and what is published meanwhile does not matter;
        5. the pre-allocated id must not name a run of another firing (``auth.forbidden``);
        6. ``limits.max_running`` against the trigger's non-terminal runs
           (``run.trigger_limit_reached``, 429);
        7. an ``agent`` or ``workflow`` target must be its owner's current published version in
           the job credential's tenant (``run.definition_not_found`` when the definition is not
           there, ``run.definition_not_published`` when it is a draft, stopped or live at another
           version); then the scope, recorded with M01 as every start records one, and the queued
           run and its first events.

        **The commit check needs no statement of its own.** The transaction was scoped to the
        firing credential by M01's ``oaf.current_credential_kind()``, which takes that credential's
        row ``FOR SHARE`` and holds it to commit. M11 revokes a firing's credentials only by
        updating those rows, so a revocation either commits before this transaction's scope was
        set (then the scope is refused ``auth.unauthenticated`` and nothing is written) or waits
        for this transaction to end (then the run it finds committed is real).

        **What runs.** The ``diagnostic`` target is the built-in definition on
        ``TRIGGERED_SCRIPT``, with the firing payload kept under ``trigger_payload`` (ruling,
        oaf-orchestrator#48). An ``agent`` or ``workflow`` target runs exactly the pinned frozen
        version with the firing payload as its input; a workflow run is the interpreter's from its
        first claim, as any workflow run is.
        """
        if ctx.credential != "job":
            raise ApiError("auth.forbidden", status=403, details={"reason": "job_only"})
        run_id = parse_id(run_id, "run")
        run_uuid = str(to_uuid(run_id, "run"))
        async with joined_or_new(self._engine, ctx) as conn:
            self._require_key(await self._require_firing_of(conn, trigger_id), firing_key)
            await conn.execute(_TRIGGER_LOCK, {"trigger": trigger_id})
            # After the lock and in this transaction: M11's definer takes the trigger row FOR
            # SHARE, so a retarget or republish waits until this start commits or rolls back. The
            # start runs the pin M11 answered, never only the request's word.
            target, node = await self._require_pinned_target(
                conn, trigger_id, target, source_node_id
            )
            trigger = {"kind": "trigger", "id": trigger_id, "firing_key": firing_key}
            if node is not None:
                # The node the run starts at (M09 section 9 *Entry node*): M11's answer, which
                # equals the request's here. Left out when the trigger names none, so the
                # reference stays a string map.
                trigger["node_id"] = node
            seen = (
                await conn.execute(_RUN_OF_FIRING, {"trigger": trigger_id, "firing": firing_key})
            ).first()
            if seen is not None:
                return TriggeredRunRef(run_id=from_uuid(seen.id, "run"), created=False)
            taken = (await conn.execute(_TRIGGER_OF_RUN, {"id": run_uuid})).first()
            if taken is not None:
                # The id is this tenant's run of something else. Answering with it would hand
                # one firing another's run; answering ``created`` would be a lie.
                raise ApiError("auth.forbidden", status=403, details={"reason": "run_id_taken"})
            live = (await conn.execute(_LIVE_OF_TRIGGER, {"trigger": trigger_id})).scalar_one()
            if live >= limits.max_running:
                raise error("run.trigger_limit_reached", trigger_id=trigger_id)
            if target.kind == "diagnostic":
                raw = {"actions": list(TRIGGERED_SCRIPT), "trigger_payload": payload}
                await self._queue_diagnostic(
                    conn,
                    ctx,
                    run_id,
                    raw,
                    validate_input(raw, triggered=True),
                    parent=None,
                    awaited=True,
                    test=False,
                    # Trigger input is outside text (6.5): every triggered start sets the flag.
                    untrusted=True,
                    trigger=trigger,
                )
            else:
                await self._queue_triggered_target(conn, ctx, run_id, target, payload, trigger)
        return TriggeredRunRef(run_id=run_id, created=True)

    async def _require_pinned_target(
        self,
        conn: AsyncConnection,
        trigger_id: str,
        target: TriggerTarget,
        source_node_id: str | None,
    ) -> tuple[TriggerTarget, str | None]:
        """``target`` is exactly what the job credential's bound trigger pins, ``source_node_id``
        exactly that row's trigger node, and that trigger is ``trigger_id``; else
        ``auth.forbidden`` (oaf-kernel#216, oaf-orchestrator#104).

        M11 answers from its own row, keyed on the credential's binding (``_BOUND_TARGET``). No
        row -- a credential bound to no live firing, or a trigger gone -- is the same refusal as a
        different trigger or a different pin: the request's target is never trusted on its own.
        """
        found = _BOUNDARY.fullmatch(trigger_id)
        row = (await conn.execute(_BOUND_TARGET)).first()
        if (
            found is None
            or row is None
            or uuid.UUID(str(row.trigger_id)) != uuid.UUID(hex=found.group(1))
            or (row.target_kind, row.target_id, row.target_version)
            != (target.kind, target.id, target.version)
        ):
            raise ApiError("auth.forbidden", status=403, details={"reason": "not_this_target"})
        if row.source_node_id != source_node_id:
            # Another trigger node of the same workflow, a node where the row names none, or none
            # where it names one: the request does not choose the branch a firing runs.
            raise ApiError("auth.forbidden", status=403, details={"reason": "not_this_node"})
        # M11's answer is the source of truth; it equals the request's here.
        pinned = TriggerTarget(kind=row.target_kind, id=row.target_id, version=row.target_version)
        return pinned, row.source_node_id

    async def _live_target_version(self, ctx: TenantContext, target: TriggerTarget) -> int:
        """The owner's current published version of a triggered ``agent`` or ``workflow`` target,
        read with the firing's credential, so the owner answers for that tenant only.

        Fails closed: wiring without M08 refuses a workflow target rather than start it unchecked.
        """
        try:
            if target.kind == "agent":
                return (await self._agents.current_published(ctx, target.id)).version
            if self._workflows is None:
                raise error("run.definition_not_found", kind="workflow")
            return (await self._workflows.current_published(ctx, target.id)).version
        except ApiError as refused:
            if refused.code in _TARGET_NOT_FOUND:
                raise error("run.definition_not_found", kind=target.kind) from None
            if refused.code in _TARGET_NOT_PUBLISHED:
                raise error("run.definition_not_published", kind=target.kind) from None
            raise

    async def _queue_triggered_target(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run_id: str,
        target: TriggerTarget,
        payload: dict[str, Any],
        trigger: dict[str, str],
    ) -> None:
        """Queue a triggered ``agent`` or ``workflow`` run of exactly the pinned version
        (oaf-kernel#216): refused unless that version is live now, then its scope, the queued row
        and its first events, in the caller's transaction.

        The frozen content is read with the firing's credential: the agent's model, connections,
        children and engine, or the workflow's bound connections and settings, are what the scope
        and the row record. The firing payload is the run's input as sent, and the run is marked
        untrusted from its first transaction (6.5).
        """
        if await self._live_target_version(ctx, target) != target.version:
            # The trigger still names a version that is no longer the live one.
            raise error("run.definition_not_published", kind=target.kind)
        definition = DefinitionRef(kind=target.kind, id=target.id, version=target.version)
        params: dict[str, Any]
        if target.kind == "agent":
            agent = await self._agents.get_frozen(
                ctx, AgentVersionRef(id=target.id, version=target.version)
            )
            # OpenAgenticFramework#593: a firing payload that misses the schema starts nothing.
            # #601: a schedule or webhook that sends no value gets the declared default.
            payload = check_agent_input(agent, payload, ref=f"{target.id}@{target.version}")
            scope = agent_scope(agent, definition=definition, started_by=ctx.actor.id)
            frozen_generation = agent.release_generation
            params = {
                "summary_only": False,
                "max_run_time_s": agent.limits.max_run_time_s or self._default_run_time_s,
                # An agent's box is never resumed after a loss in this slice.
                "max_attempts": 1,
                "engine_id": agent.engine_id,
                "engine_version": agent.engine_version,
                "long_lived": agent.long_lived,
            }
        else:
            assert self._workflows is not None  # _live_target_version refused without M08
            workflow = await self._workflows.get_frozen(
                ctx, WorkflowVersionRef(workflow_id=target.id, version=target.version)
            )
            scope = workflow_scope(workflow, definition=definition, started_by=ctx.actor.id)
            frozen_generation = workflow.release_generation
            params = {
                "summary_only": workflow.settings.summary_only,
                "max_run_time_s": workflow.settings.max_run_time_s or self._default_run_time_s,
                "max_attempts": WORKFLOW_MAX_ATTEMPTS,
                "engine_id": None,
                "engine_version": None,
                "long_lived": False,
            }
        with idempotency_key(f"{run_id}:record_run_scope"):
            # M01 checks the trigger named here against the firing credential's binding
            # (oaf-kernel#156), as for a triggered diagnostic run.
            await self._identity.record_run_scope(ctx, run_id, scope, trigger_id=trigger["id"])
        run_uuid = str(to_uuid(run_id, "run"))
        generation, assigned = await self._run_generation(conn, ctx, run_id, frozen_generation)
        row = (
            await conn.execute(
                _INSERT_RUN,
                {
                    "release_generation": generation,
                    "typed_hosts": [],
                    "id": run_uuid,
                    "kind": target.kind,
                    "definition_kind": target.kind,
                    "definition_id": target.id,
                    "definition_version": target.version,
                    "test_snapshot_id": None,
                    "node_id": None,
                    "system_task": None,
                    "parent_run_id": None,
                    "root_run_id": run_uuid,
                    "awaited": True,
                    "started_by_kind": ctx.actor.kind,
                    "started_by_id": ctx.actor.id,
                    "test": False,
                    "input": json.dumps(payload),
                    "idempotency_key": run_id,
                    # Trigger input is outside text (6.5): every triggered start sets the flag.
                    "untrusted_input_seen": True,
                    "thread_id": None,
                    "conversation": "[]",
                    "parent_deadline": None,
                    "trigger": json.dumps(trigger),
                    **params,
                },
            )
        ).one()
        await conn.execute(_INSERT_SEQ, {"run": row.id})
        events = [
            RunEventIn(
                type="run.run.queued",
                payload={
                    "kind": target.kind,
                    "definition": definition.model_dump(mode="json", exclude_none=True),
                    "test": False,
                    "trigger": trigger,
                },
            ),
            RunEventIn(type=_MARKED_UNTRUSTED, payload={"source": "run_input"}),
        ]
        events.extend(assigned)
        await insert_events(conn, ctx.tenant_id, run_id, events, ctx.actor)

    async def get_triggered_run(
        self, ctx: TenantContext, trigger_id: str, firing_key: str
    ) -> TriggeredRunRef | None:
        """The run a ``(trigger, firing key)`` started in the caller's tenant, or None.

        Read behind the wall under the firing's credential, so a None is "none committed in this
        tenant". A revoked credential never gets here: the scope is refused first.
        """
        if ctx.credential != "job":
            raise ApiError("auth.forbidden", status=403, details={"reason": "job_only"})
        async with joined_or_new(self._engine, ctx) as conn:
            self._require_key(await self._require_firing_of(conn, trigger_id), firing_key)
            seen = (
                await conn.execute(_RUN_OF_FIRING, {"trigger": trigger_id, "firing": firing_key})
            ).first()
        return (
            None
            if seen is None
            else TriggeredRunRef(run_id=from_uuid(seen.id, "run"), created=False)
        )

    async def await_trigger_response(
        self, ctx: TenantContext, trigger_id: str, run_id: str, timeout_s: float
    ) -> TriggerResponse | None:
        """Wait for a triggered run to end and answer its webhook response; None on timeout.

        Timing out never touches the run: it carries on, and the handler answers 202 with its id
        (M11 section 3). The wait is cut to ``MAX_RESPONSE_WAIT_S`` and to what the internal
        call's deadline leaves, so the answer is a None and never the adapter's 504.

        The response (rulings, oaf-orchestrator#48; contract M9 *Triggered starts* says "for an
        agent, the final output", and phase 2's triggered runs are diagnostic ones):

        * ``succeeded``: 200 with the run's output (None when the run kept none -- summary-only,
          or a script that emitted none);
        * any other end (``failed``, ``cancelled``, ``timed_out``): 500 with ``{"run_id",
          "status"}`` and nothing else -- no reason, no failing step, no output, because the
          webhook's sender is outside the tenant.

        A workflow run whose first ``output.respond_webhook`` was reached answers what that node
        wrote (Task 5b, M09 *Triggered starts*): its status, its body, and its headers through
        ``TriggerResponse``'s allow-list -- as soon as the frontier holding it commits, while the
        run carries on, and whatever the run's end is. With no respond node reached, the rules
        above apply when the run ends (the last node's output, ``{"items": [...]}``).

        A run id that is not this trigger's run in the caller's tenant is ``auth.forbidden`` (the
        one error the operation's row allows), so a firing's credential can never wait on, and
        read the output of, a run some other trigger started.
        """
        if ctx.credential != "job":
            raise ApiError("auth.forbidden", status=403, details={"reason": "job_only"})
        run_id = parse_id(run_id, "run")
        run_uuid = str(to_uuid(run_id, "run"))
        wait = min(max(timeout_s, 0.0), MAX_RESPONSE_WAIT_S)
        deadline = call_deadline.get()
        if deadline is not None:
            wait = min(wait, deadline - time.time() - _DEADLINE_MARGIN_S)
        ends_at = time.monotonic() + wait
        async with joined_or_new(self._engine, ctx) as conn:
            bound_key = await self._require_firing_of(conn, trigger_id)
            if bound_key is None:
                # A watcher poll: its runs have no sender waiting on a response.
                raise ApiError("auth.forbidden", status=403, details={"reason": "not_this_firing"})
            while True:
                row = (await conn.execute(_TRIGGERED_END, {"id": run_uuid})).first()
                if row is None or (row.trigger or {}).get("id") != trigger_id:
                    raise ApiError(
                        "auth.forbidden", status=403, details={"reason": "not_trigger_run"}
                    )
                # The run of this firing only: another slot's run of the same trigger is not
                # this credential's to wait on or read.
                self._require_key(bound_key, (row.trigger or {}).get("firing_key"))
                if row.response is not None:
                    return _responded(row.response)
                if row.status in TERMINAL_STATUSES:
                    return _trigger_response(run_id, row)
                left = ends_at - time.monotonic()
                if left <= 0:
                    return None
                await asyncio.sleep(min(self._response_poll_s, left))

    async def _claim_key(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        key: str,
        digest: str,
        run_uuid: str,
        *,
        expires: bool = True,
    ) -> Any | None:
        """Step 2: claim ``(tenant, caller, key)`` for this start, or answer with its run.

        ``None`` when this start now holds the key and goes on. A row for the key that is past its
        24 hours is removed first, so the key is free again (S30-3). The insert is ``ON CONFLICT
        DO NOTHING``: a concurrent holder's uncommitted row makes it **wait**, and once that
        transaction ends it either inserts (the holder rolled back) or does nothing (it
        committed), and the read after it -- a new statement, so a new snapshot -- finds the
        committed row. Same digest: that run, as a replay. Another digest:
        ``run.idempotency_conflict``. A **legacy** row (no digest), carried over by migration 0003
        from a start made before it, matches on the key alone: the old start stored no whole
        request to compare with, so the run is returned as the old start would have returned it.
        """
        caller = _caller(ctx)
        params = {"caller": caller, "key": key}
        if expires:
            await conn.execute(_EXPIRE_KEY, {**params, "ttl": IDEMPOTENCY_KEY_TTL_S})
        claimed = (
            await conn.execute(_CLAIM_KEY, {**params, "digest": digest, "run": run_uuid})
        ).first()
        if claimed is not None:
            return None
        held = (await conn.execute(_HELD_KEY, params)).one()
        if held.body_digest is not None and held.body_digest != digest:
            raise error("run.idempotency_conflict")
        return await self._row(conn, from_uuid(held.run_id, "run"))

    def _require_threads(self) -> Threads:
        if self._threads is None:
            # A wiring defect, not a caller's: production wiring always passes M06's client.
            raise ApiError("platform.internal", status=500)
        return self._threads

    async def get_run(self, ctx: TenantContext, run_id: str) -> Run:
        """One run of the caller's tenant. A run credential reads its own run and its own awaited
        children, and nothing else (``agent_runs.children``)."""
        if ctx.credential == "run" and ctx.actor.id != run_id:
            async with joined_or_new(self._engine, ctx) as conn:
                child = (
                    await conn.execute(_SELECT_RUN, {"id": str(to_uuid(run_id, "run"))})
                ).one_or_none()
                if not is_own_awaited_child(ctx, child):
                    view = await self._assistant_view(conn, ctx)
                    if view is not None and _visible_to(view, child):
                        return _run(child, ctx.tenant_id)
            # Refused alike whether or not the run exists: no probing of the tenant's run ids.
            require_readable_by_run(ctx, run_id, child)
            return _run(child, ctx.tenant_id)
        async with joined_or_new(self._engine, ctx) as conn:
            row = await self._row(conn, run_id)
        run = _run(row, ctx.tenant_id)
        if row.summary_only and row.kind == "diagnostic" and ctx.credential == "run":
            # The script is the run's program, which its own box reads to run and to resume
            # (``diagnostic/definition.py``); ``_own_run_only`` above has already refused any other
            # run's credential. Every other reader sees ``input: null`` and ``data_kept: false``.
            run = run.model_copy(update={"input": row.input})
        return run

    async def list_run_steps(self, ctx: TenantContext, run_id: str, page: PageParams) -> Page[Step]:
        """A run's step rows for the run view (``listRunSteps``; contract M9 section 2, glue#356),
        in ``seq`` ascending (``runs/steps.py``). Who may read them is who may read the run
        (6.1): a person's credential, behind the tenant wall exactly as ``get_run`` reads it, so
        another tenant's run is ``run.not_found``. A run or job credential is refused: section 2
        admits session, api_key and delegation only."""
        if ctx.credential not in PERSON_KINDS:
            raise ApiError("auth.forbidden", status=403)
        async with joined_or_new(self._engine, ctx) as conn:
            return await list_run_steps(conn, ctx, run_id, page)

    async def list_runs(
        self, ctx: TenantContext, filters: RunFilter, page: PageParams
    ) -> Page[RunSummary]:
        """The tenant's runs, newest first, filtered as the contract's query parameters allow.

        The keyset is ``(queued_at, id)`` and both halves travel in the cursor: two runs queued in
        the same instant are still ordered, so a page can neither repeat a row nor skip one. Every
        filter is part of the one ``WHERE``, before ``LIMIT`` and the cursor, so a filtered page is
        full and the next one starts where it ended.

        Each row carries ``started_by`` from its own columns, the value ``get_run`` returns: no
        read per row. Which rows are listed is the scope above, never wider than what ``get_run``
        would answer for the same credential.
        """
        where, params = _list_scope(ctx)
        if ctx.credential == "run":
            async with joined_or_new(self._engine, ctx) as conn:
                view = await self._assistant_view(conn, ctx)
            if view == "all":
                where, params = ["true"], {}
            elif view is not None:
                # The runs its user started, and the assistant's own run (which that user started).
                where = ["started_by_kind = 'user' AND started_by_id = :on_behalf_of"]
                params = {"on_behalf_of": view}
        params["limit"] = page.limit + 1
        if filters.agent_id is not None:
            where.append("definition_kind = 'agent' AND definition_id = :agent_id")
            params["agent_id"] = filters.agent_id
        if filters.workflow_id is not None:
            where.append("definition_kind = 'workflow' AND definition_id = :workflow_id")
            params["workflow_id"] = filters.workflow_id
        if filters.trigger_id is not None:
            where.append("trigger ->> 'id' = :trigger_id")
            params["trigger_id"] = filters.trigger_id
        if filters.status is not None:
            where.append("status = :status")
            params["status"] = filters.status
        if filters.parent_run_id is not None:
            where.append("parent_run_id = :parent_run_id")
            params["parent_run_id"] = str(to_uuid(filters.parent_run_id, "run"))
        if filters.started_after is not None:
            where.append("started_at > :started_after")
            params["started_after"] = filters.started_after
        if filters.started_before is not None:
            where.append("started_at < :started_before")
            params["started_before"] = filters.started_before
        if filters.definition_kind is not None:
            # On the definition, not the run's ``kind``: an assistant run's run kind is ``agent``.
            where.append("definition_kind = :definition_kind")
            params["definition_kind"] = filters.definition_kind
        if filters.started_by is not None:
            where.append("started_by_id = :started_by")
            params["started_by"] = filters.started_by
        if page.cursor is not None:
            position = decode_cursor(page.cursor, ctx)
            queued_at, after_id = position.get("q"), position.get("i")
            if not isinstance(queued_at, str) or not isinstance(after_id, str):
                raise ApiError("request.bad_cursor", status=400)
            where.append("(queued_at, id) < (CAST(:q AS timestamptz), CAST(:i AS uuid))")
            params["q"] = queued_at
            params["i"] = after_id

        statement = text(
            f"SELECT {_COLUMNS} FROM m09_orchestrator.runs WHERE {' AND '.join(where)} "
            "ORDER BY queued_at DESC, id DESC LIMIT :limit"
        )
        async with joined_or_new(self._engine, ctx) as conn:
            rows = (await conn.execute(statement, params)).all()
        more = len(rows) > page.limit
        rows = rows[: page.limit]
        next_cursor = (
            encode_cursor({"q": rows[-1].queued_at.isoformat(), "i": str(rows[-1].id)}, ctx)
            if more and rows
            else None
        )
        return Page(items=[_summary(row) for row in rows], next_cursor=next_cursor)

    async def get_run_pins(self, ctx: TenantContext, run_id: str) -> RunPins:
        """The versions a run is pinned to (contract M9 ``getRunPins``), which M10's box start
        and M5's and M18's package checks read (oaf-kernel#185).

        **Where the pins come from.** The run row stores its definition pin -- an agent's
        published version, or a test run's snapshot -- at queue time, and both are immutable in
        M06. The package pins are derived from that frozen definition, read again under the
        caller's credential, exactly as the worker derives the box's mounts at every claim
        (``agent_runs.spec_builder.package_pins``), so the pins a box start is checked against
        and the mounts the box spec names are the same set by construction. A diagnostic run's
        tools are M9's built-in pseudo-tools, which come from no package.

        **One refusal for missing and not-yours** (the declaration's ``run.not_found``): a run of
        another tenant is not there behind the wall, and a ``run`` credential asking about any
        run but its own (``ctx.actor.id``, resolved from the database) gets the same answer, so
        a box cannot probe its tenant's run ids. A run credential does not read its children's
        pins: the declaration admits it for its own run only.

        **No lock.** Nothing read here changes after queue time: the definition columns are
        written once by ``start_run``, and a fencing check would answer nothing a pin depends on.

        **When M06 cannot answer**, its error is raised as it is: never an empty package list,
        which a box start would read as "this run pins nothing" rather than as the platform being
        unable to say.

        ``image_versions`` is ``{}`` and ``expression_language_version`` ``None``, as the
        kernel's reference implementation answers: no caller reads either yet, and the
        expression language is the workflow interpreter's (phase 4).
        """
        if ctx.credential == "run" and ctx.actor.id != run_id:
            raise error("run.not_found")
        async with joined_or_new(self._engine, ctx) as conn:
            row = await self._row(conn, run_id)
        definition = _definition(row)
        if row.definition_kind == "diagnostic":
            packages: list[PackagePin] = []
        elif row.definition_kind == "agent":
            frozen = await read_definition(self._agents, ctx, definition)
            packages = package_pins(tool.pin for tool in frozen.tools)
        elif row.definition_kind == "quick_agent":
            # An inline agent has no tools (P4S-10), so no package -- read from its pinned node
            # all the same, so a node its graph does not pin is refused here too
            # (OpenAgenticFramework#741).
            if self._workflows is None:
                raise ApiError("platform.unavailable", status=503, details={"operation": "m08"})
            frozen = await read_quick_agent(self._workflows, ctx, definition)
            packages = package_pins(tool.pin for tool in frozen.tools)
        elif row.definition_kind == "assistant":
            packages = await self._assistant_package_pins(ctx, run_id)
        elif row.definition_kind == "workflow":
            packages = await self._workflow_package_pins(ctx, run_id)
        else:
            # A kind with no pins here yet: an empty list would read as "pins nothing".
            raise NotImplementedError(f"pins of a {row.definition_kind} run")
        return RunPins(
            definition=definition,
            packages=packages,
            image_versions=await self._image_versions(ctx, row),
            expression_language_version=None,
            release_generation=row.release_generation,
        )

    async def _image_versions(self, ctx: TenantContext, row: Any) -> dict[str, str]:
        """The engine image a run of a release generation starts, as
        ``{"<engine_id>@<version>": digest}`` (M09 *Amendments (2026-12-09,
        OpenAgenticFramework#33)* point 1), from that generation's descriptors through
        ``get_engine_in`` -- the same resolution the claim's box spec makes, so the runner admits
        exactly the image the worker asks for.

        Empty for a run with no generation (it resolves from the descriptor file, and the runner
        admits it from the release list) and for one that starts no engine box. An assistant run
        records its engine at its first launch; until then it is the generation's assistant
        engine, which is what that launch picks.
        """
        if row.release_generation is None or row.definition_kind not in _ENGINE_RUN_KINDS:
            return {}
        if self._generations is None:
            raise ApiError("platform.unavailable", status=503, details={"operation": "m05"})
        from oaf_orchestrator.engine.boxspec import assistant_engine

        stored = await self._generations.get_release_generation(ctx, row.release_generation)
        if row.engine_id is not None and row.engine_version is not None:
            descriptor = get_engine_in(stored.engine_descriptors, row.engine_id, row.engine_version)
        else:
            found = assistant_engine(stored.engine_descriptors)
            if found is None:
                return {}
            descriptor = found
        return {f"{descriptor.engine_id}@{descriptor.version}": descriptor.image_digest}

    async def _workflow_package_pins(self, ctx: TenantContext, run_id: str) -> list[PackagePin]:
        """A workflow run's package pins (OpenAgenticFramework#671): those of its frozen graph's
        ``tool_pins``, by the function the claim's box spec uses, read from M08 under the caller's
        credential. A graph that cannot be read raises, never an empty list."""
        if self._workflows is None:
            raise ApiError("platform.unavailable", status=503, details={"operation": "m08"})
        async with joined_or_new(self._engine, ctx) as conn:
            state = await load_state(conn, run_id)
        try:
            graph = await read_frozen(self._workflows, ctx, state)
        except UnsupportedLanguage:
            raise ApiError(
                "platform.unavailable", status=503, details={"operation": "m08"}
            ) from None
        return package_pins(graph.tool_pins.values())

    async def _assistant_package_pins(self, ctx: TenantContext, run_id: str) -> list[PackagePin]:
        """An assistant run's package pins (M09 *Amendments (2026-11-20, oaf-orchestrator#6)*):
        the one ``oaf/assistant`` copy its definition's ``tool_pins`` name, read from M15 under
        the caller's credential as the claim reads it. M15 fixes that copy at the run's first
        definition and answers it unchanged afterwards, so the pins a box start is checked against
        and the mount the claim's spec names are the same, as an agent run's are derived from its
        immutable frozen definition. M15's refusal is raised as it is (``platform.unavailable``
        when no copy is stored): never an empty list, which would read as "pins nothing"."""
        if self._assistant is None:
            raise ApiError(
                "platform.unavailable", status=503, details={"operation": "m15.definition"}
            )
        definition = await self._assistant.get_assistant_definition(ctx, run_id)
        package, version, digest = definition.package_pin
        return [PackagePin(package=package, version=version, identity_digest=digest)]

    async def export_runs_for_tenant(
        self, ctx: TenantContext, cursor: str | None
    ) -> Page[RunExportRecord]:
        """One page of M02's owner export (6.2): every run of the caller's tenant, oldest first.

        **The tenant is the wall's, not this query's.** The statement names no tenant: it runs in
        the transaction scoped to the owner's credential, and row-level security on ``runs`` is
        what leaves every other tenant's runs out. There is no filter here to get wrong.

        **A summary-only run exports only its summary**: ``_run`` answers ``input`` and
        ``output`` as ``None`` and ``data_kept`` false whatever the row holds (a summary-only
        diagnostic run keeps its script in the row for its own box; the export never sees it).

        **Paging is a keyset on ``(queued_at, id)``**, ascending, both halves in the cursor.
        ``queued_at`` is written once at the start and never updated, and ``id`` breaks ties, so
        every run present for the whole export is returned exactly once across its pages. The
        export covers the runs that existed when it started; a run created while it is paging
        may or may not appear, and no run ever appears twice.

        Kinds: ``session`` (owner). The adapter admits only a session; the owner role is M01's
        decision on ``tenancy.export``. A non-session credential is refused here too, so the
        service never answers one whatever the adapter in front of it does.
        """
        if ctx.credential != "session":
            raise ApiError("auth.forbidden", status=403)
        await self._identity.authorize(ctx, _EXPORT_ACTION)
        where = "true"
        params: dict[str, Any] = {"limit": EXPORT_PAGE_SIZE + 1}
        if cursor is not None:
            position = decode_cursor(cursor, ctx)
            queued_at, after_id = position.get("q"), position.get("i")
            if not isinstance(queued_at, str) or not isinstance(after_id, str):
                raise ApiError("request.bad_cursor", status=400)
            where = "(queued_at, id) > (CAST(:q AS timestamptz), CAST(:i AS uuid))"
            params["q"] = queued_at
            params["i"] = after_id
        statement = text(
            f"SELECT {_COLUMNS} FROM m09_orchestrator.runs WHERE {where} "
            "ORDER BY queued_at, id LIMIT :limit"
        )
        async with joined_or_new(self._engine, ctx) as conn:
            rows = (await conn.execute(statement, params)).all()
        more = len(rows) > EXPORT_PAGE_SIZE
        rows = rows[:EXPORT_PAGE_SIZE]
        next_cursor = (
            encode_cursor({"q": rows[-1].queued_at.isoformat(), "i": str(rows[-1].id)}, ctx)
            if more and rows
            else None
        )
        return Page(
            items=[RunExportRecord(run=_run(row, ctx.tenant_id)) for row in rows],
            next_cursor=next_cursor,
        )

    async def cancel_run(self, ctx: TenantContext, run_id: str, reason: str | None) -> Run:
        """Cancel a run of the caller's tenant.

        A run holding **no claim** (``queued``, ``waiting``) has no box and no claim's credential,
        so the terminal state and ``run.run.cancelled`` are the whole run end, written here.

        A run holding a **claim** (``starting``, ``running``) is cancelled by its lease holder, in
        the *Run end* order, with the claim's credential; this call records the request and
        answers the run as it stands (``status_reason`` ``cancel_requested``). The request is the
        marker on the row and ``run.run.cancel_requested {by, reason}`` in the stream, in one
        transaction. The lease is **not** touched: if the worker dies before it applies the
        request, the lease runs out, the run is reclaimed like any lost claim, and the next claim
        finds the marker and ends the run as cancelled without starting a box. Ending the run here
        instead would clear the lease of a run whose box and credentials nobody had cleaned up,
        leaving no claim from which anyone could.

        Kinds: session, api_key, delegation (contract M9 section 3). A run credential is refused:
        a box does not end its own run, or another one, by asking.
        """
        if ctx.credential not in _PERSON_KINDS:
            raise ApiError("auth.forbidden", status=403)
        await self._identity.authorize(ctx, _CANCEL_ACTION)
        async with joined_or_new(self._engine, ctx) as conn:
            return await self._cancel_in(conn, ctx, run_id, reason)

    async def cancel_runs_of(
        self, ctx: TenantContext, kind: Literal["agent", "workflow"], definition_id: str
    ) -> int:
        """M06's and M08's "stop": cancel every live run of one agent or workflow, any version
        (contract M9 section 2). The count is of the runs this call cancelled or asked to cancel.

        Each run is cancelled exactly as ``cancel_run`` cancels it, in one transaction: a run with
        no claim ends here, and a claimed one is marked for its lease holder, which ends it in the
        run-end order. A run already asked to cancel is not counted again, so a repeated stop
        answers 0 once nothing new is running. A workflow's runs include its inline agents
        (``quick_agent``, phase 4), which name the workflow's id.

        Kinds: session, api_key (the adapter admits only those; the service refuses any other).
        """
        if ctx.credential not in ("session", "api_key"):
            raise ApiError("auth.forbidden", status=403)
        await self._identity.authorize(ctx, _CANCEL_ACTION)
        kinds = ["agent"] if kind == "agent" else ["workflow", "quick_agent"]
        async with joined_or_new(self._engine, ctx) as conn:
            doomed = (
                await conn.execute(
                    _LIVE_OF_DEFINITION,
                    {"kinds": kinds, "id": definition_id, "marker": CANCEL_REQUESTED},
                )
            ).all()
            count = 0
            for found in doomed:
                try:
                    await self._cancel_in(
                        conn, ctx, from_uuid(found.id, "run"), "definition_stopped"
                    )
                except ApiError as exc:
                    # Ended between the read and its cancel: nothing left to stop.
                    if exc.code != "run.not_cancellable":
                        raise
                    continue
                count += 1
            return count

    async def _cancel_in(
        self, conn: AsyncConnection, ctx: TenantContext, run_id: str, reason: str | None
    ) -> Run:
        """``cancel_run``'s body, in the caller's transaction, after its checks."""
        run_uuid = str(to_uuid(run_id, "run"))
        mine = (await conn.execute(_THREAD_ONLY, {"id": run_uuid})).one_or_none()
        if mine is None:
            raise error("run.not_found")
        if mine.thread_id is not None:
            await lock_thread(conn, mine.thread_id)
        current = (await conn.execute(_STATUS_LOCKED, {"id": run_uuid})).one()
        if current.status in TERMINAL_STATUSES:
            raise error("run.not_cancellable", status=current.status)
        payload = {"by": ctx.actor.model_dump(mode="json"), "reason": reason}
        if current.status in ("queued", "waiting"):
            row = (await conn.execute(_CANCEL_UNCLAIMED, {"id": run_uuid, "reason": reason})).one()
            event = RunEventIn(type="run.run.cancelled", payload=payload)
            # A waiting run's open action goes with it, before the terminal event: nothing
            # could resume the run now, so nothing may answer for it.
            await cancel_open_actions(conn, ctx.tenant_id, run_uuid, ctx.actor)
        else:
            held = await self._row(conn, run_id)
            if held.status_reason in (CANCEL_REQUESTED, CONVERSATION_CLOSING):
                # Already asked: the first request's reason and actor stand, nothing is written.
                # Or already ending because its conversation ended (#147): the mark stays, since
                # it is what refuses input until the terminal write, and the run is answered as it
                # stands.
                return _run(held, ctx.tenant_id)
            row = (
                await conn.execute(_REQUEST_CANCEL, {"id": run_uuid, "marker": CANCEL_REQUESTED})
            ).one()
            event = RunEventIn(type=CANCEL_REQUESTED_EVENT, payload=payload)
        await insert_events(conn, ctx.tenant_id, run_id, [event], ctx.actor)
        return _run(row, ctx.tenant_id)

    async def send_input(
        self,
        ctx: TenantContext,
        run_id: str,
        payload: dict[str, Any],
        event_key: str | None = None,
    ) -> RunInputAck:
        """Queue input for a long-lived run, acknowledged with its sequence number (design 6.6).

        Kinds: session, api_key, delegation. Checked in the contract's order: the run is there
        behind the tenant wall (``run.not_found``), it is long-lived (``run.not_long_lived``), it
        has not ended (``run.not_accepting_input``). Then the stop rule (P3S-12): a long-lived run
        of an agent that has been stopped finishes what it was sent and takes nothing more, with
        the same ``run.not_accepting_input``. The queue, the ``seq`` and the resume of a paused
        run are ``long_lived.resume.queue_input``, in one transaction under the run's row lock.
        """
        if ctx.credential not in _PERSON_KINDS:
            raise ApiError("auth.forbidden", status=403)
        if event_key is not None:
            # Phase 4 (P4S-19): an event for a workflow run waiting on exactly that key.
            if not 1 <= len(event_key) <= _MAX_EVENT_KEY:
                raise ApiError("request.validation", status=400, details={"field": "event_key"})
            try:
                async with joined_or_new(self._engine, ctx) as conn:
                    return await queue_event(conn, ctx, run_id, payload, event_key)
            except InputRefused as refused:
                raise error(refused.code) from None

        async def admit(row: Any) -> None:
            # Under the run's row lock (``queue_input``): the worker decides a stopped run's drain
            # under the same lock, so an input either lands before that decision and is delivered,
            # or meets the stop here and is refused.
            if row.definition_kind == "agent" and not row.test:
                await self._refuse_if_stopped(ctx, row.definition_id)

        try:
            async with joined_or_new(self._engine, ctx) as conn:
                return await queue_input(conn, ctx, run_id, payload, admit=admit)
        except InputRefused as refused:
            raise error(refused.code) from None

    async def _refuse_if_stopped(self, ctx: TenantContext, agent_id: str) -> None:
        """P3S-12: an agent with no current published version (stopped, or back to a draft) takes
        no new input on its long-lived runs. Asked of M06 with the caller's credential."""
        try:
            await self._agents.current_published(ctx, agent_id)
        except ApiError as exc:
            if exc.code == "agent.not_published":
                raise error("run.not_accepting_input") from None
            raise

    async def list_inputs(
        self, ctx: TenantContext, run_id: str, fencing: int, after_seq: int
    ) -> list[RunInput]:
        """The inputs after ``after_seq``, in ``seq`` order, for the run's own box at the current
        claim.

        Kinds: run (own run only), and the claim's generation is checked as on every box call: a
        box of a superseded claim is refused with ``run_operation.stale_fencing``, so a paused
        run's old box cannot read what is sent to its resumed one.
        """
        if ctx.credential != "run":
            raise ApiError("auth.forbidden", status=403)
        _own_run_only(ctx, run_id)
        async with joined_or_new(self._engine, ctx) as conn:
            claim = await self._claim(conn, run_id)
            if claim.fencing != fencing:
                raise error("run_operation.stale_fencing")
            return await list_inputs_after(conn, run_id, after_seq)

    # --- StepWork (phase 4, oaf-orchestrator#9 slice 1) -----------------------------------------

    async def _box_step_claim(self, conn: AsyncConnection, run_id: str, fencing: int) -> Any:
        """The two box-facing step-work operations' checks: the row lock first, then the status,
        the generation and -- in a separate statement, on the wall clock -- the lease. A claim
        whose lease has lapsed is no longer the run's, whatever its generation says."""
        claim = await self._claim(conn, run_id, lock=True)
        if claim.status in TERMINAL_STATUSES:
            raise error("run.ended")
        if claim.fencing != fencing:
            raise error("run_operation.stale_fencing")
        live = (await conn.execute(_LEASE_LIVE, {"id": str(to_uuid(run_id, "run"))})).scalar_one()
        if not live:
            raise error("run_operation.stale_fencing")
        return claim

    async def _workflow_step(
        self,
        ctx: TenantContext,
        run_id: str,
        fencing: int,
        act: Callable[[Interpreter, Mapping[str, StepTool]], Any],
    ) -> Any:
        """One step-work operation on a workflow run's frontier, under the run's row lock.

        The order (ADR 0013; M9 *Step work*): the claim checks once before anything else, so a
        stale box is refused without an outward call; the run's pinned graph from M08 with the
        run's own credential, outside any transaction; then, in **one** transaction, the row lock
        **first**, the status and generation, the lease on ``clock_timestamp()`` in a separate
        statement after the lock (``_box_step_claim``), the frontier read under that lock, the
        interpreter's decision, and the new frontier with its events (``store.commit``). Nothing
        is written unless the claim still holds when the lock is held.

        ``act`` is given what M05 answered for the tool nodes asked about so far. One it needs and
        does not have (``StepToolNeeded``) rolls the transaction back, is resolved with no
        transaction open (``step_tools.resolve_step_tool``), and the pass is made again: once per
        tool node of the graph at most, because every answer is kept for the rest of this call.

        ``None`` when the run is not a workflow run or its frontier is not started yet (the
        worker starts it at the claim).
        """
        async with joined_or_new(self._engine, ctx) as conn:
            await self._box_step_claim(conn, run_id, fencing)
            kind = (
                await conn.execute(_DEFINITION_KIND, {"id": str(to_uuid(run_id, "run"))})
            ).scalar_one()
            state: WorkflowState | None = None
            if kind == "workflow":
                state = await load_state(conn, run_id)
        if state is None or state.frontier is None:
            return None
        if self._workflows is None:
            raise error("run.step_not_found")
        try:
            graph = await read_frozen(self._workflows, ctx, state)
        except UnsupportedLanguage:
            raise error("run.step_not_found") from None
        resolved: dict[str, StepTool] = {}
        while True:
            try:
                answer, notices = await self._workflow_step_locked(
                    ctx, run_id, fencing, graph, act, resolved
                )
            except StepToolNeeded as needed:
                resolved[needed.node_id] = await resolve_step_tool(
                    ctx, self._tools, graph, needed.node_id, broker_url=self._box_broker_url
                )
                continue
            # Persist before notify: the pending actions a human node created are sent only once
            # their transaction has committed (``notify.py``).
            await send_after_commit(self._notifications, ctx, notices)
            return answer

    async def _workflow_step_locked(
        self,
        ctx: TenantContext,
        run_id: str,
        fencing: int,
        graph: Graph,
        act: Callable[[Interpreter, Mapping[str, StepTool]], Any],
        resolved: Mapping[str, StepTool],
    ) -> tuple[Any, list[Any]]:
        """``_workflow_step``'s one transaction, and what to notify once it has committed."""
        async with joined_or_new(self._engine, ctx) as conn:
            await self._box_step_claim(conn, run_id, fencing)
            state = await load_state(conn, run_id)
            assert state.frontier is not None  # only ever written, never cleared
            ended_before = state.frontier.outcome is not None
            interp = Interpreter(
                graph,
                state.scope,
                expressions(),
                state.frontier,
                item_reference_threshold_bytes=state.threshold_bytes,
            )
            # A timer A15 woke while a box ran another branch resumes here, under the lock.
            await wake_waits(conn, run_id, interp)
            answer = act(interp, resolved)
            await commit(
                conn,
                ctx,
                run_id,
                fencing,
                interp,
                ended_before=ended_before,
                summary_only=state.summary_only,
                children=self._children,
            )
        return answer, list(interp.notices)

    async def notify_committed(self, notices: list[tuple[TenantContext, Notice]]) -> None:
        """Send what a ``notify.deferred()`` block collected, once its transaction committed."""
        for ctx, notice in notices:
            await send_now(self._notifications, ctx, [notice])

    async def get_step_work(
        self, ctx: TenantContext, run_id: str, fencing: int, idempotency_key: str
    ) -> StepAssignment | None:
        """The next box step for the run's own box at the current claim, or None (204).

        Kinds: run (own run only). The frontier decides (``Interpreter.next_box_step``): the step
        already answered under ``idempotency_key`` at this generation (kept in the frontier, so a
        retry after the step was reported is given that assignment again, never the next step),
        the step already assigned to this claim, the unreported step of an earlier claim as a new
        attempt, or the next queued box step. A run that is not a workflow run has no box steps.
        """
        if ctx.credential != "run":
            raise ApiError("auth.forbidden", status=403)
        _own_run_only(ctx, run_id)
        step: StepAssignment | None = await self._workflow_step(
            ctx,
            run_id,
            fencing,
            lambda interp, tools: interp.next_box_step(fencing, idempotency_key, tools),
        )
        return step

    async def report_step_result(
        self, ctx: TenantContext, run_id: str, step_id: str, fencing: int, result: StepResult
    ) -> None:
        """Record a box step's result: the frontier advances, with the step's events and -- when
        the run's last step is done -- the engine's terminal report, in one transaction. Only the
        step assigned to this claim is accepted (``run.step_not_found`` otherwise)."""
        if ctx.credential != "run":
            raise ApiError("auth.forbidden", status=403)
        _own_run_only(ctx, run_id)

        def report(interp: Interpreter, _tools: Mapping[str, StepTool]) -> bool:
            try:
                interp.report(step_id, fencing, result)
            except StaleStep:
                raise error("run.step_not_found") from None
            except InlineOverThreshold as over:
                # M09 *Step work* rules: over the threshold is an ``ItemsRef``, never inline.
                # Nothing is advanced; the box may report again by reference.
                raise ApiError(
                    "request.validation",
                    status=400,
                    details={"field": f"result.outputs.{over.port}", "reason": "over_threshold"},
                ) from None
            return True

        if await self._workflow_step(ctx, run_id, fencing, report) is None:
            raise error("run.step_not_found")

    async def get_step_items(
        self, ctx: TenantContext, run_id: str, node_id: str, item_index: int | None
    ) -> list[dict[str, Any]]:
        """A node's output items in a past run, for a person (session, api_key, delegation), for
        the assistant's ``run (on-behalf-of)`` only as ``_assistant_step_items`` admits it, and for
        M08's test-grading ``job`` only as ``_test_run_step_items`` admits it (glue#507).
        A summary-only run kept none (``run.data_not_kept``). The items are the node's latest
        succeeded step record (0003r; in a loop body, the last iteration's); ``item_index`` picks
        one of them. A node with no succeeded step, or an index past its items, is
        ``run.step_not_found``. A node whose output the box stored by reference (P4S-17) is not
        read back here: ``request.validation`` with ``reason = "items_by_reference"``."""
        if ctx.credential == "job":
            return await self._test_run_step_items(ctx, run_id, node_id, item_index)
        if ctx.credential == "run":
            await self._assistant_step_items(ctx, run_id)
        elif ctx.credential not in {"session", "api_key", "delegation"}:
            raise ApiError("auth.forbidden", status=403)
        async with joined_or_new(self._engine, ctx) as conn:
            claim = await self._claim(conn, run_id)
            row = None
            if not claim.summary_only:
                row = (
                    await conn.execute(
                        _STEP_OUTPUT, {"run": str(to_uuid(run_id, "run")), "node": node_id}
                    )
                ).one_or_none()
        if claim.summary_only:
            raise error("run.data_not_kept")
        output = None if row is None else row.output
        if row is not None and row.output_file_id is not None:
            raise ApiError(
                "request.validation",
                status=400,
                details={"field": "node_id", "reason": "items_by_reference"},
            )
        return _pick_items(output, item_index)

    async def _test_run_step_items(
        self, ctx: TenantContext, run_id: str, node_id: str, item_index: int | None
    ) -> list[dict[str, Any]]:
        """``get_step_items`` for a job credential (M09 amended 2026-11-26, glue#507): M08's
        ``run.run.*`` consumer grading a node-named workflow test at its run's end.

        Only a plain job: one bound to any source -- an alert rule, a trigger firing, an OAuth
        flow (``oaf.current_job_binding()`` names it) -- is ``auth.forbidden`` before any run is
        read. Only an ended workflow test run of a frozen test snapshot, behind the tenant wall
        as ``get_run`` admits a job: another tenant's run is ``run.not_found`` exactly as an
        unknown one, and any other run of the tenant -- or this one before it ends -- is
        ``auth.forbidden``. The items are the step row's, rebuilt from the step events
        (``_STEP_OUTPUT_EVENT``), because a job reaches ``run_events`` and not ``steps``."""
        async with joined_or_new(self._engine, ctx) as conn:
            binding = (await conn.execute(_JOB_BINDING)).first()
            if binding is None or not binding.live or binding.source_kind is not None:
                raise ApiError("auth.forbidden", status=403)
            row = (
                await conn.execute(_SELECT_RUN, {"id": str(to_uuid(run_id, "run"))})
            ).one_or_none()
            if row is None:
                raise error("run.not_found")
            if (
                row.definition_kind != "workflow"
                or not row.test
                or row.test_snapshot_id is None
                or row.status not in TERMINAL_STATUSES
            ):
                raise ApiError("auth.forbidden", status=403)
            found = None
            if not row.summary_only:
                found = (
                    await conn.execute(
                        _STEP_OUTPUT_EVENT,
                        {"run": str(to_uuid(run_id, "run")), "node": node_id},
                    )
                ).one_or_none()
        if row.summary_only:
            raise error("run.data_not_kept")
        if found is not None and found.output_refs:
            raise ApiError(
                "request.validation",
                status=400,
                details={"field": "node_id", "reason": "items_by_reference"},
            )
        return _pick_items(None if found is None else found.output, item_index)

    async def _assistant_step_items(self, ctx: TenantContext, run_id: str) -> None:
        """``get_step_items`` for a run credential (M09 amended 2026-11-19, glue#367,
        oaf-kernel#241): the assistant's ``run (on-behalf-of)`` only, only while
        ``previewExpression`` is served (``STEP_ITEMS_ON_BEHALF_OF_OPERATION``, carried in the
        request's ``operation_id`` because ``CURRENT_OPERATION`` does not cross from oaf-api), and
        only for a workflow run its user may see whose workflow M1 admits as ``workflow.read``
        under the same credential. That last question is asked of M1 here, under the operation
        being served, so M1 applies M15's ``run_workflows`` row itself; M9 trusts no earlier check
        by M8 and keeps no copy of the binding.

        Any other run credential, another operation or none, is ``auth.forbidden`` before any run
        is read. A run the user may not see answers ``run.not_found``, exactly as an unknown one
        does, so the tenant's run ids cannot be probed. A run of anything but a workflow is
        ``auth.forbidden``: only a workflow is ever in a ``run_workflows`` binding."""
        if CURRENT_OPERATION.get() != STEP_ITEMS_ON_BEHALF_OF_OPERATION:
            raise ApiError("auth.forbidden", status=403)
        async with joined_or_new(self._engine, ctx) as conn:
            view = await self._assistant_view(conn, ctx)
            if view is None:
                # A plain run, even one whose own scope pins the workflow: not the assistant's.
                raise ApiError("auth.forbidden", status=403)
            row = (
                await conn.execute(_SELECT_RUN, {"id": str(to_uuid(run_id, "run"))})
            ).one_or_none()
        if row is None or not _visible_to(view, row):
            raise error("run.not_found")
        if row.definition_kind != "workflow":
            raise ApiError("auth.forbidden", status=403)
        await self._identity.authorize(
            ctx, "workflow.read", Target(ref=TargetRef(kind="workflow", id=row.definition_id))
        )

    # --- RunEvents ----------------------------------------------------------------------------

    async def append_events(
        self, ctx: TenantContext, run_id: str, fencing: int, events: list[RunEventIn]
    ) -> list[RunEvent]:
        """Store a box's own events, in one transaction, after three checks in this order.

        The order matters. **Type** first, then **size**, then **fencing**: the first two are
        decided from the request alone, so a box that sent something M9 will never accept is told
        so without a database read, and a stale claim's refusal is never masked by a bad request.
        M9 decides every transition itself, so only the box-reportable types are accepted here -- a
        box cannot end its own run by appending ``run.run.succeeded``.

        The tool-call events (``run.tool_call.started`` / ``.completed``) and
        ``run.input.marked_untrusted`` are box-reportable and take the same checks. A batch that
        reports outside input sets ``untrusted_input_seen`` in the same transaction as the events
        (``untrusted.marks_untrusted``), so the flag and the history that explains it land together.
        """
        if ctx.credential != "run":
            # Kinds: run (own run only), contract M9 section 2. The internal declaration enforces
            # that on its door; the public route has no declaration to enforce it, so it is decided
            # here, where both doors meet. Without it a session or API key of the tenant could
            # append ``run.output.produced`` and ``run.engine.finished`` to any run and the worker
            # would take that as the run's output and outcome.
            raise ApiError("auth.credential_kind_not_accepted", status=403)
        _own_run_only(ctx, run_id)
        for event in events:
            if event.type not in BOX_REPORTABLE_TYPES:
                raise error("run.event_type_invalid", type=event.type)
            if len(json.dumps(event.payload).encode()) > MAX_EVENT_PAYLOAD_BYTES:
                raise error("run.event_too_large", limit=MAX_EVENT_PAYLOAD_BYTES)
            problems = check_box_event_payload(event.type, event.payload)
            if problems:
                # oaf-kernel#178: a closed schema, refused with a count. Never a field's name or
                # value: either could be the prompt text or the secret the schema keeps out.
                raise _payload_refused(event.type, problems)
        # ``run.llm_call.started`` names only a model the run's frozen definition pins (M06
        # ``pinned_models``, oaf-kernel#178 review round 2): a pattern cannot tell a model id from
        # a secret, a pinned list can. Read before the transaction, as the pinned tools are; a
        # definition that cannot be read refuses the batch with M06's error, never admits it.
        started = [event for event in events if event.type == LLM_CALL_STARTED]
        if started:
            models = await self._pinned.pinned_models(ctx, run_id)
            if models is not None:
                for event in started:
                    if not llm_call_started_names_a_pinned_model(event.payload, models):
                        raise _payload_refused(event.type, 1)
                # Contract M9 section 4: M9 adds ``run_id`` itself; the box cannot send one.
                events = [
                    event.model_copy(update={"payload": {"run_id": run_id, **event.payload}})
                    if event.type == LLM_CALL_STARTED
                    else event
                    for event in events
                ]
        # (c) needs the run's pinned tools, read before the transaction (M06 and M05 are calls
        # out); ``None`` when they cannot be read, which the marking reads as outside.
        pinned: RunTools | None = None
        if needs_pinned_tools(events):
            try:
                pinned = await self._pinned.run_tools(ctx, run_id)
            except ApiError:
                pinned = None
        async with joined_or_new(self._engine, ctx) as conn:
            claim = await self._claim(conn, run_id, lock=True)
            if claim.status in TERMINAL_STATUSES:
                raise error("run.ended", status=claim.status)
            if claim.fencing != fencing:
                # No ``current`` in the details: a box that lost its generation needs to know it is
                # stale, not which generation replaced it.
                raise error("run_operation.stale_fencing")
            reported = list(events)
            if claim.summary_only:
                # Contract M9 section 4: in a summary-only run the payload fields marked *data*
                # are omitted, so what the box reported is never stored.
                events = [without_data(event) for event in events]
            # Decided on what the box sent, before a summary-only run drops its payload fields.
            raise_flag = marks_untrusted(reported, pinned)
            stored = await insert_events(conn, ctx.tenant_id, run_id, events, ctx.actor)
            if claim.kind == "agent":
                # Section 2: an agent run's engine steps are its ``listRunSteps`` rows, written
                # with the events that report them (oaf-orchestrator#112).
                await record_engine_steps(conn, run_id, stored)
            accepted = [_accepted_seq(event) for event in events if event.type == _INPUT_ACCEPTED]
            if accepted:
                # A long-lived run's engine started work on these inputs: the queue rows are
                # handled in the same transaction as the events that say so (design 6.6).
                await mark_handled(
                    conn, run_id, [s for s in accepted if s is not None], claim.summary_only
                )
            for event in events:
                if event.type == "run.output.produced":
                    # Its answer to the input it is working on: that input is finished.
                    await mark_finished(conn, run_id)
            if raise_flag:
                marked = await conn.execute(
                    _MARK_UNTRUSTED, {"id": str(to_uuid(run_id, "run")), "fencing": fencing}
                )
                if marked.rowcount != 1:
                    # Raised inside the transaction, so the events above roll back with it.
                    raise error("run_operation.stale_fencing")
            named = {seq for seq in accepted if seq is not None}
            if named and claim.box_id is not None:
                # ``box_id`` read under the run row's lock (``_CLAIM_LOCKED``): a box M9 has not
                # recorded yet is told by the worker when it records it (``engine.worker``), never
                # by both or neither. Told here, before the answer, so the engine's next model call
                # is counted against the input it just started (contract M9 section 2,
                # oaf-runner#94).
                await self._tell_broker(conn, ctx, run_id, str(claim.box_id), fencing, named)
            return stored

    async def _tell_broker(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run_id: str,
        box_id: str,
        fencing: int,
        named: set[int],
    ) -> None:
        """``M10.begin_input`` for the run's current input when this append named it, with the
        count read on the append's own connection, bounded (``BEGIN_INPUT_BOUND_S``, one retry).

        **Inside the append's transaction**, which is the box's call's own: both the internal
        listener and the public route publish their transaction around the handler and commit it
        after it returns, so a read on a fresh connection here could not see this append. A
        rollback after the call can only leave the broker on an input whose start M9 did not keep;
        the box's next acceptance of that queued row starts it again, and the broker keeps the
        larger count for one input, so no input ever gets more than ``max_steps``.

        Safe to repeat by M10's rule. A failure of the call is logged and never fails the append:
        the broker keeps counting the earlier input, which is fewer steps, never more. Only M9
        makes this call; nothing the box sends reaches M10 here.
        """
        if self._runner is None:
            return
        counted = await input_steps(conn, run_id)
        if counted.input_seq is None or counted.input_seq not in named:
            return  # this append named no current input: nothing to tell
        key = f"begin_input:{run_id}:{fencing}:{counted.input_seq}:{counted.model_calls_used}"
        try:
            async with asyncio.timeout(BEGIN_INPUT_BOUND_S):
                for attempt in (1, 2):
                    try:
                        with idempotency_key(key):
                            await self._runner.begin_input(
                                ctx, box_id, fencing, counted.input_seq, counted.model_calls_used
                            )
                        return
                    except (ApiError, httpx.HTTPError):
                        if attempt == 2:
                            raise
        except Exception as exc:  # the append stands; only the broker's word is lost
            logger.warning(
                "the broker was not told of a long-lived run's next input (%s)",
                type(exc).__name__,
                extra={"run_id": run_id, "fencing": fencing},
            )

    async def read_events(
        self, ctx: TenantContext, run_id: str, after: EventCursor | None, limit: int
    ) -> EventBatch:
        """The run's events after a position, with the epoch read in the same snapshot. A run
        credential reads its own run's; an assistant run's also those of every run its user may
        see (``listRunEvents``, R20)."""
        async with joined_or_new(self._engine, ctx) as conn:
            if ctx.credential == "run" and ctx.actor.id != run_id:
                view = await self._assistant_view(conn, ctx)
                found = (
                    await conn.execute(_SELECT_RUN, {"id": str(to_uuid(run_id, "run"))})
                ).one_or_none()
                if view is None or not _visible_to(view, found):
                    raise ApiError("auth.forbidden", status=403)
            await self._row(conn, run_id)  # run.not_found rather than an empty page
            return await read_events(conn, ctx.tenant_id, run_id, after, limit)

    # --- BoxReports ---------------------------------------------------------------------------

    async def report_box_state(
        self,
        ctx: TenantContext,
        run_id: str,
        fencing: int,
        state: BoxState,
        reason: str | None,
    ) -> None:
        """M10 reports that the run's box started, exited or was lost.

        The slice records what the report says and leaves the decision to the engine: ``started``
        notes the box on the run, and ``exited`` and ``lost`` write the event the worker and the
        lease reaper read. A report at a generation that is no longer the run's is refused, so a
        runner still holding a superseded box cannot move a run that has been claimed again.

        Narrowed to the reporting credential's **own** run for the same reason ``append_events``
        is: the credential M10 presents is the box's, the wall admits every run of the tenant, and
        without this one box could report its neighbour's box lost and end that run.
        """
        _own_run_only(ctx, run_id)
        async with joined_or_new(self._engine, ctx) as conn:
            claim = await self._claim(conn, run_id)
            if claim.fencing != fencing:
                raise error("run_operation.stale_fencing", current=claim.fencing)
            if state == "started":
                return
            await insert_events(
                conn,
                ctx.tenant_id,
                run_id,
                [
                    RunEventIn(
                        type="run.box.lost" if state == "lost" else "run.box.exited",
                        payload={"reason": reason} if reason is not None else {},
                    )
                ],
                Actor(kind="system", id="m10_runner"),
            )

    async def claim_is_current(self, run_id: str, fencing: int) -> bool:
        """Whether that claim is still the run's: a boolean, no tenant data, no credential.

        Served through the definer, which is keyed on the run row, because the caller (M10's box
        sweeper) holds no tenant credential and the run table is behind the tenant wall.
        """
        async with joined_or_untenanted(self._engine) as conn:
            answer = (
                await conn.execute(
                    text("SELECT oaf.claim_is_current(CAST(:run AS uuid), :fencing)"),
                    {"run": str(to_uuid(run_id, "run")), "fencing": fencing},
                )
            ).scalar_one()
        return bool(answer)

    async def generations_in_use(self) -> list[str]:
        """Every release generation a run that has not ended names, sorted (M09 *Amendments
        (2026-12-10, OpenAgenticFramework#35)*): what M05's collection must keep.

        Installation scope, no credential (``kinds=None``): served through the definer
        ``oaf.generations_in_use()`` (0004e), because the run table is behind the tenant wall and
        the caller holds no tenant credential. The answer is digests only.
        """
        async with joined_or_untenanted(self._engine) as conn:
            rows = (await conn.execute(text("SELECT oaf.generations_in_use()"))).scalars().all()
        return sorted({str(row) for row in rows})

    async def queue_health(self) -> QueueHealth:
        """Platform health, counts only: how many runs are queued, and the oldest one's wait.

        Installation scope, no credential (``kinds=None``): served through A30
        (``oaf.queue_depth()``), a definer owned by the fleet owner that reads two columns of
        ``runs`` across tenants and answers two numbers. No tenant, run or definition leaves it.
        ``oldest_wait_s`` is ``None`` when nothing is queued.
        """
        async with joined_or_untenanted(self._engine) as conn:
            row = (await conn.execute(_QUEUE_DEPTH)).one()
        wait = None if row.oldest_wait_s is None else max(0.0, float(row.oldest_wait_s))
        return QueueHealth(depth=int(row.depth), oldest_wait_s=wait)

    # --- internals ----------------------------------------------------------------------------

    async def _row(self, conn: AsyncConnection, run_id: str) -> Any:
        row = (await conn.execute(_SELECT_RUN, {"id": str(to_uuid(run_id, "run"))})).one_or_none()
        if row is None:
            raise error("run.not_found")
        return row

    async def _claim(self, conn: AsyncConnection, run_id: str, *, lock: bool = False) -> Any:
        statement = _CLAIM_LOCKED if lock else _CLAIM
        row = (await conn.execute(statement, {"id": str(to_uuid(run_id, "run"))})).one_or_none()
        if row is None:
            raise error("run.not_found")
        return row


def _pick_items(output: Any, item_index: int | None) -> list[dict[str, Any]]:
    """A node's items (all, or the one at ``item_index``); ``run.step_not_found`` for a node with
    no succeeded step, or an index past its items."""
    if not isinstance(output, list):
        raise error("run.step_not_found")
    if item_index is None:
        return [dict(i) for i in output]
    if not 0 <= item_index < len(output):
        raise error("run.step_not_found")
    return [dict(output[item_index])]


#: Contract M9 section 4: the payload fields marked *data* (``line``, ``answer``, ``data``,
#: ``input``, ``output``) and the ledger's ``result``, omitted from a summary-only run's events.
DATA_FIELDS = frozenset(
    # ``input_ref`` and ``output_refs`` (oaf-orchestrator#11) name the run's stored lists: a
    # summary-only run's steps keep neither, so neither do its events.
    {"answer", "data", "input", "line", "output", "result", "input_ref", "output_refs"}
)


#: Free text a box reports about a failure: "errors carry no data" in a summary-only run (section
#: 4), so ``run.engine.failed`` keeps its catalogue ``code`` and loses its ``message``. A progress
#: report's ``message`` is kept: it is the box's resume marker (``diag:<n>:done``, P2-G32).
ERROR_TEXT_FIELDS = {"run.engine.failed": frozenset({"message"})}


def without_data(event: RunEventIn) -> RunEventIn:
    dropped = DATA_FIELDS | ERROR_TEXT_FIELDS.get(event.type, frozenset())
    kept = {k: v for k, v in event.payload.items() if k not in dropped}
    return event if kept == event.payload else event.model_copy(update={"payload": kept})


#: oaf-kernel#176: sent by the box before every model call. Its payload is a closed schema of
#: identifiers with no *data* field, so a summary-only run keeps it whole; the worker counts it at
#: every box start (``BoxSpec.model_calls_used``, oaf-kernel#179).
LLM_CALL_STARTED = "run.llm_call.started"


def _payload_refused(event_type: str, problems: int) -> ApiError:
    """``request.validation`` for a box event outside its closed schema: the type and how many
    problems, nothing the box sent."""
    return ApiError(
        "request.validation", status=400, details={"type": event_type, "problems": problems}
    )


def _own_run_only(ctx: TenantContext, run_id: str) -> None:
    """A ``run`` credential may reach only the run it belongs to (contract M9 section 6).

    The tenant wall is not enough on its own: it admits every run of the tenant, so without this a
    run credential could read its neighbour's run. The comparison is against ``ctx.actor.id``,
    which the internal adapter resolved from the database for the presented credential, never
    against anything in the request body.
    """
    if ctx.credential == "run" and ctx.actor.id != run_id:
        raise ApiError("auth.forbidden", status=403)


def _visible_to(view: str, row: Any) -> bool:
    """Whether an assistant run whose user's view is ``view`` may read ``row``: any run for
    ``"all"``, else a run that user started. A missing row is refused, never ``run.not_found``."""
    if row is None:
        return False
    if view == "all":
        return True
    return bool(row.started_by_kind == "user" and str(row.started_by_id) == view)


def _list_scope(ctx: TenantContext) -> tuple[list[str], dict[str, Any]]:
    """Where ``list_runs`` starts from: the whole tenant, or a run credential's own run.

    The declaration admits a ``run`` credential on ``listRuns``, and the tenant wall alone would
    hand a box every run of its tenant -- ids, definitions, statuses, triggers -- which is reachable
    by whatever the agent inside the box is told to do. A run credential lists its own run and
    nothing else, compared against the actor resolved from the database, as ``_own_run_only`` is.
    """
    if ctx.credential == "run":
        return ["id = CAST(:own_run AS uuid)"], {"own_run": str(to_uuid(ctx.actor.id, "run"))}
    return ["true"], {}


def _definition(row: Any) -> DefinitionRef:
    return DefinitionRef(
        kind=row.definition_kind,
        id=row.definition_id,
        version=row.definition_version,
        test_snapshot_id=row.test_snapshot_id,
        node_id=row.node_id,
        system_task=row.system_task,
    )


def _started_by(row: Any) -> Actor:
    """Who started the run, as ``get_run`` and ``list_runs`` both return it."""
    return Actor(kind=row.started_by_kind, id=row.started_by_id)


def input_file_ids(value: Any) -> list[str]:
    """Every file ``value`` names by a ``FileRef`` (``{"$file": ...}``), at any depth, in order."""
    if isinstance(value, dict):
        own = value.get("$file")
        found = [own] if isinstance(own, str) else []
        return found + [f for v in value.values() for f in input_file_ids(v)]
    if isinstance(value, list):
        return [f for v in value for f in input_file_ids(v)]
    return []


def _run(row: Any, tenant_id: str) -> Run:
    return Run(
        id=from_uuid(row.id, "run"),
        kind=row.kind,
        definition=_definition(row),
        status=row.status,
        status_reason=row.status_reason,
        failed_step=row.failed_step,
        limit_hit=row.limit_hit,
        parent_run_id=None if row.parent_run_id is None else from_uuid(row.parent_run_id, "run"),
        root_run_id=from_uuid(row.root_run_id, "run"),
        awaited=row.awaited,
        trigger=row.trigger,
        started_by=_started_by(row),
        test=row.test,
        summary_only=row.summary_only,
        long_lived=row.long_lived,
        untrusted_input_seen=row.untrusted_input_seen,
        # A summary-only run stores neither, and says so with ``data_kept`` rather than with an
        # empty object a reader could mistake for "it produced nothing".
        input=None if row.summary_only else row.input,
        output=None if row.summary_only else row.output,
        data_kept=not row.summary_only,
        started_at=row.started_at,
        ended_at=row.ended_at,
        thread_id=row.thread_id,
        refused_hosts=tuple(row.refused_hosts or ()),
        denied_hosts=tuple(row.denied_hosts or ()),
    )


def _responded(stored: dict[str, Any]) -> TriggerResponse:
    """A respond node's reply as the frontier stored it. Validated again, so the header allow-list
    holds at this boundary too, whatever wrote the frontier."""
    return TriggerResponse.model_validate(
        {**stored, "headers": allowed_response_headers(stored.get("headers") or {})}
    )


def _trigger_response(run_id: str, row: Any) -> TriggerResponse:
    """The webhook response of a triggered run that has ended (``await_trigger_response``)."""
    if row.status == "succeeded":
        return TriggerResponse(status=200, body=None if row.summary_only else row.output)
    return TriggerResponse(status=500, body={"run_id": run_id, "status": row.status})


def _caller(ctx: TenantContext) -> str:
    """Who a key belongs to (S30-3): the credential's actor -- the user, the API key or the run --
    as ``<kind>:<id>``, resolved from the database for the presented credential."""
    return f"{ctx.actor.kind}:{ctx.actor.id}"


def _summary(row: Any) -> RunSummary:
    return RunSummary(
        id=from_uuid(row.id, "run"),
        kind=row.kind,
        definition=_definition(row),
        status=row.status,
        trigger_id=None if row.trigger is None else row.trigger.get("id"),
        parent_run_id=None if row.parent_run_id is None else from_uuid(row.parent_run_id, "run"),
        test=row.test,
        started_at=row.started_at,
        ended_at=row.ended_at,
        started_by=_started_by(row),
    )


def _definition_label(definition: DefinitionRef) -> str:
    """The pinned version or test snapshot, for a log line (never shown to a caller)."""
    if definition.test_snapshot_id is not None:
        return f"{definition.id}@{definition.test_snapshot_id}"
    return f"{definition.id}@{definition.version}"
