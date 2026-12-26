# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M9's ``PendingActions``: create, read, list and answer (contract M9 section 2, P2-4).

A pending action is a question a person must answer: approve or reject a step, fill a form. One
that names a run holds the run in ``waiting`` until it is answered or its deadline passes.

**The rules, each one a check here and a test beside it:**

* **The tenant comes from the credential.** Every id is read behind the tenant wall in the
  transaction scoped to the caller, so another tenant's action is ``pending_action.not_found`` --
  the same answer as an id never issued -- for every operation, and another tenant's run is
  ``pending_action.run_not_waitable`` (create declares no ``run.not_found``).
* **A run credential reaches only its own run.** It may create an ``assistant_change``, a
  ``workflow_approval`` or a ``form`` for itself, read its own run's actions, and consume its own
  approved ``assistant_change``; it lists none and answers none (R12), so the assistant can never
  approve its own. ``tool_approval`` and ``unknown_outcome`` are the ledger's alone.
* **A ``tool_approval`` shows the call it gates** (OpenAgenticFramework#27) to a person who reads
  or answers it, from the ledger entry (``pending/store.py`` ``approval_call_of``). Never in a
  list, to a link or to a run.
* **An ``assistant_change`` binds a frozen snapshot** (R26, ``pending/assistant_change.py``): the
  draft's content hash and the platform-rendered diff from the target's ``approval_view`` at
  creation, checked again by ``consume_approved_action``; its approval is signalled to the
  assistant's run as ``run.input.received`` (R14).
* **Who may answer** is M1's ``authorize`` on ``agent.run``, the permission that admits starting a
  run and cancelling one; contract M9 names no pending-action permission of its own. **The creator
  rule** applies only to an action a person created, and compares people (oaf-orchestrator#61): M1's
  A170 ``oaf.current_credential_person()`` names the user behind the creating credential, stored as
  ``created_by_user``, and behind the answering one, read in the answering transaction. Two equal
  people are ``pending_action.self_answer``, so a person who created an action with their API key
  cannot answer it from their session, nor the other way round. Where either is unknown (a
  delegation, a buyer's first key, an action older than 0003k) the answering credential's subject is
  compared with ``created_by_subject``, as before. An action a run created has the run as its
  creator, so the person who started the run may answer it.
* **A chat or email link** (``approval_link``, R16) reads and answers only its own action, only
  for its recipient: M1 decides, under ``pending_action.answer`` on that action and the public
  operation being served (``getPendingAction``, ``approvePendingAction``,
  ``rejectPendingAction``). An answer first asks M1 under the read operation, which spends
  nothing, before any lookup, so a link learns nothing about another action; it asks again under
  the answer's own operation last, after every refusal of M9's own, because an admitted answer
  spends the link. A link never submits a form.
* **A form submit is validated** against the action's ``form_schema`` (JSON Schema 2020-12, no
  reference outside the schema): ``pending_action.form_invalid``. A human node's form (0003v
  ``ask_key``) is answered by a submit or a rejection, never a bare approval.
* **Answered once.** The answer takes the run row and then the action row ``FOR UPDATE`` and
  re-reads the status under the lock, so of two answers at the same moment exactly one finds it
  ``open``; the other gets ``pending_action.already_answered``. A passed deadline is
  ``pending_action.expired`` even before A15 has applied it.
* **A timeout is never a yes** (R25). A run-created action may not name ``approve`` as its
  deadline outcome (``pending_action.deadline_outcome_not_allowed``), and the table refuses the
  combination as well.
* **One open connection form per assistant run and kind** (OpenAgenticFramework#667): a repeat is
  answered with the open one.
* **A site card** (``host_access``, OpenAgenticFramework#55) is made by ``ask_host`` alone and
  never holds its run: answering it neither resumes nor moves the run. Approving it takes
  ``host_scope`` (``once`` when none; ``always`` stores a grant on the agent through M06's
  ``add_host_grant`` under the answering session, before the answer is written, so a refusal
  leaves the card open). ``always`` needs a session and an agent run's card; ``host_scope``
  anywhere else is ``pending_action.host_scope_invalid``. A denied card's host is recorded in
  ``runs.denied_hosts``.
* **A deadline is in the future and within the run's time limit**
  (``pending_action.deadline_invalid``): the run's time counts from its first claim and a wait
  does not stop it.

**Waiting holds no box.** An action on a ``running`` run puts it in ``waiting``; the lease-holding
worker sees ``run.run.waiting``, stops the box with the claim's credential and revokes the claim
(``engine/worker.py``). The answer puts the run back in the queue and the next claim starts a fresh
box -- but only once no claim holds it: an answer that arrives while the waiting claim still holds
the run (its box possibly still running) is recorded as ``resume_requested`` and applied by that
lease holder after it has stopped the box, or by A15 once its lease has run out.

A run whose engine cannot resume would have to keep its box and its claim while it waits, and
A74 renews no lease of a waiting run, so that run is refused ``pending_action.run_not_waitable``
until the keep-the-box path lands. A ``queued`` run has no box and waits whatever its engine.
"""

import json
from datetime import timedelta
from typing import Any

from jsonschema import Draft202012Validator, SchemaError
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m01_identity import Target, TargetRef, serving_operation
from oaf_kernel.contracts.m06_agents import HostGrantCreate
from oaf_kernel.contracts.m07_engines import EngineDescriptor, get_engine
from oaf_kernel.contracts.m08_workflows import TRIGGERS_OPERATIONS
from oaf_kernel.contracts.m09_orchestrator import (
    ANSWER_ACTION as LINK_ACTION,
)
from oaf_kernel.contracts.m09_orchestrator import (
    ANSWER_OPERATIONS,
    CATALOGUE_IMPORT_OPERATION_ID,
    CATALOGUE_TARGET_KIND,
    ERROR_CODES,
    ConfirmedCall,
    PendingAction,
    PendingActionAnswer,
    PendingActionCreate,
    PendingActionFilter,
    RunEventIn,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid, new_id, to_uuid
from oaf_kernel.pagination import Page, PageParams, decode_cursor, encode_cursor
from referencing import Registry
from referencing.exceptions import Unresolvable
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from oaf_orchestrator.act_without_asking import build_facts_of, change_facts_of, waiver_of
from oaf_orchestrator.db import joined_or_new
from oaf_orchestrator.diagnostic.definition import approval_outcome
from oaf_orchestrator.events import insert_events
from oaf_orchestrator.pending.assistant_change import (
    BoundView,
    approved_signal,
    bind_view,
    consume,
    queue_approval,
)
from oaf_orchestrator.pending.store import (
    CANCEL_REQUESTED,
    COLUMNS,
    RESUME_REQUESTED,
    RESUMED,
    action_event,
    action_view,
    approval_call_of,
)
from oaf_orchestrator.ports import (
    Agents,
    ApiCatalogue,
    AssistantDefinitions,
    HostGrants,
    Identity,
    Workflows,
)
from oaf_orchestrator.web_access import record_host_sql

__all__ = ["ANSWER_ACTION", "PendingActionService"]

#: The permission creating or answering a pending action is checked against (see the docstring).
ANSWER_ACTION = "agent.run"

_PERSON_KINDS = frozenset({"session", "api_key", "delegation"})
#: The confirmed calls whose ``assistant_change`` the workspace's *act without asking* setting may
#: answer (OpenAgenticFramework#572): publishing, test runs and, as the change-risk cards it waives
#: (the *triggers* row of OpenAgenticFramework#597), a start or stop of a live version's triggers
#: (OpenAgenticFramework#657). Nothing else.
_SETTING_ANSWERS = frozenset(
    {
        "publishAgent",
        "publishWorkflow",
        "startAgentTestRun",
        "startWorkflowTestRun",
        *TRIGGERS_OPERATIONS,
    }
)
#: **The operation binds the target's kind** (glue#596 review): an agent operation answers only an
#: ``agent`` target with an ``agt_`` id, a workflow operation only a ``workflow`` with a ``wf_`` id.
#: A membership test on the id alone would answer ``publishAgent`` naming a workflow the
#: conversation created. Applies to every rule below, the workspace setting's included.
_OPERATION_KIND: dict[str, tuple[str, str]] = {
    "publishAgent": ("agent", "agt_"),
    "startAgentTestRun": ("agent", "agt_"),
    "publishWorkflow": ("workflow", "wf_"),
    "startWorkflowTestRun": ("workflow", "wf_"),
    **{operation: ("workflow", "wf_") for operation in TRIGGERS_OPERATIONS},
}
#: A catalogue import (OpenAgenticFramework#598 items 2 and 3): the workspace setting answers it
#: whatever its ``targets``, and a first build only an eligible import for an unpublished target.
_CATALOGUE_IMPORT = (CATALOGUE_TARGET_KIND, CATALOGUE_IMPORT_OPERATION_ID)
#: A first build answers the test runs of a never-published target (OpenAgenticFramework#591).
_FIRST_BUILD_ANSWERS = frozenset({"startAgentTestRun", "startWorkflowTestRun"})
#: Created only by ``begin_operation``, never through ``createPendingAction`` (section 2).
_LEDGER_KINDS = frozenset({"tool_approval", "unknown_outcome"})
#: Created only by ``ask_host`` (OpenAgenticFramework#55), never through ``createPendingAction``.
_ASKED_KINDS = frozenset({"host_access"})
#: What a run may create for itself (section 2 *Pending actions*).
_RUN_MAY_CREATE = frozenset({"assistant_change", "workflow_approval", "form"})
#: A run that can be put in ``waiting`` now: one with no claim, or one whose box is running. A
#: ``starting`` run's worker is between its claim and its box and would read ``waiting`` as a
#: superseded claim.
_WAITABLE = frozenset({"queued", "running"})

#: The public operation an ``approval_link`` reads its own action under (oaf-kernel#220).
LINK_READ_OPERATION = "getPendingAction"

_NOW = text("SELECT now()")
# Whether the action is one a workflow run's human node asked (0003v): such a form is answered by
# a submit or a rejection, never a bare approval that would leave its output item empty.
_IS_ASK = text("SELECT ask_key IS NOT NULL FROM m09_orchestrator.pending_actions WHERE id = :id")
_RUN_LOCKED = text(
    """
    SELECT status, status_reason, started_at, max_run_time_s, engine_id, engine_version,
           definition_kind, input
      FROM m09_orchestrator.runs WHERE id = :id FOR UPDATE
    """
)
#: Where a connection form names its kind (``oaf_box.assistant_tools.connections``).
CONNECTION_KIND_KEY = "x-oaf-connection-kind"
# The run's open connection form for one kind. Read once the run's row is locked: every create and
# every answer takes that lock first, so of two creates at one moment the second finds the first's.
_OPEN_CONNECTION_FORM = text(
    f"""
    SELECT {COLUMNS} FROM m09_orchestrator.pending_actions
     WHERE run_id = :run AND created_by_run = :run AND kind = 'form' AND status = 'open'
       AND form_schema -> '{CONNECTION_KIND_KEY}' = to_jsonb(CAST(:connection_kind AS text))
    """
)
# The run's state and whether a claim still holds it. A waiting run whose lease is gone (parked,
# or lapsed with its worker) has no box to stop: an answer may queue it at once.
_RUN_STATUS_LOCKED = text(
    """
    SELECT status, status_reason, definition_kind, definition_id,
           (lease_owner IS NULL OR lease_expires_at IS NULL OR lease_expires_at <= now())
             AS unclaimed
      FROM m09_orchestrator.runs WHERE id = :id FOR UPDATE
    """
)
_INSERT = text(
    f"""
    INSERT INTO m09_orchestrator.pending_actions
         (tenant_id, id, kind, run_id, step_id, created_by_kind, created_by_subject,
          created_by_user, created_by_run, subject, description, form_schema, deadline,
          deadline_outcome, confirms, content_hash, change_diff)
    VALUES ((SELECT oaf.current_tenant()), :id, :kind, :run_id, :step_id, :created_by_kind,
            :created_by_subject,
            CASE WHEN :by_person THEN (SELECT oaf.current_credential_person()) END,
            :created_by_run, :subject, :description,
            CAST(:form_schema AS jsonb), :deadline, :deadline_outcome,
            CAST(:confirms AS jsonb), :content_hash, :change_diff)
 RETURNING {COLUMNS}
    """
)
# M1's A170: the user behind the credential in scope, or NULL (a delegation, a key with no member
# behind it). Read in the caller's own scoped transaction, so it is the presenting credential's.
_PERSON = text("SELECT oaf.current_credential_person()")
_WAIT = text("UPDATE m09_orchestrator.runs SET status = 'waiting' WHERE id = :id")
_SELECT = text(f"SELECT {COLUMNS} FROM m09_orchestrator.pending_actions WHERE id = :id")
_SELECT_LOCKED = text(
    f"SELECT {COLUMNS} FROM m09_orchestrator.pending_actions WHERE id = :id FOR UPDATE"
)
# Read in its own statement once the row lock is held, on the wall clock: an expression in the
# locking statement is evaluated before that statement waits for the lock, and ``now()`` is the
# transaction's start, so either would let an answer that waited past the deadline through.
_PAST_DEADLINE = text(
    "SELECT deadline IS NOT NULL AND deadline <= clock_timestamp() "
    "FROM m09_orchestrator.pending_actions WHERE id = :id"
)
_ANSWER = text(
    f"""
    UPDATE m09_orchestrator.pending_actions
       SET status = :status, answered_by_kind = :by_kind, answered_by_actor_kind = :actor_kind,
           answered_by_actor_id = :actor_id, comment = :comment,
           form_values = CAST(:form_values AS jsonb), answered_at = now(),
           host_scope = :host_scope
     WHERE id = :id AND status = 'open'
 RETURNING {COLUMNS}
    """
)
# The resume: back in the queue for a fresh claim, lease and box cleared (a waiting run whose
# worker has not parked it yet still names them, and a queued row may name neither).
_RESUME = text(
    """
    UPDATE m09_orchestrator.runs
       SET status = 'queued', status_reason = :reason, lease_owner = NULL,
           lease_expires_at = NULL, box_id = NULL
     WHERE id = :id AND status = 'waiting'
    """
)
# An answer while the claim that waited still holds the run: recorded on the row, applied by the
# lease holder once its box is stopped (``engine/worker.py``), as a cancel of a claimed run is.
_REQUEST_RESUME = text(
    """
    UPDATE m09_orchestrator.runs SET status_reason = :reason
     WHERE id = :id AND status = 'waiting'
    """
)


def error(code: str, **details: object) -> ApiError:
    return ApiError(code, status=ERROR_CODES[code], details=dict(details))


class PendingActionService:
    """``PendingActions`` over this module's own schema."""

    def __init__(
        self,
        *,
        engine: AsyncEngine,
        identity: Identity,
        descriptors: tuple[EngineDescriptor, ...] = (),
        agents: Agents | None = None,
        workflows: Workflows | None = None,
        assistant: AssistantDefinitions | None = None,
        catalogue: ApiCatalogue | None = None,
        host_grants: HostGrants | None = None,
    ) -> None:
        self._engine = engine
        #: M06's ``add_host_grant``, for **Always for this agent** on a ``host_access`` card
        #: (OpenAgenticFramework#55). ``None`` refuses ``always`` rather than answering it
        #: without the grant it promises.
        self._host_grants = host_grants
        #: M05's ``catalogue_approval_view``, for an ``assistant_change`` that confirms a catalogue
        #: import (OpenAgenticFramework#598); ``None`` refuses it, as for the other two.
        self._catalogue = catalogue
        #: M15's definition, read for an assistant run's ``assistant_change`` to learn whether the
        #: workspace's act-without-asking setting answers it (OpenAgenticFramework#572). ``None``
        #: never answers: every card waits for a person.
        self._assistant = assistant
        self._identity = identity
        #: M06's ``approval_view``, which an ``assistant_change`` binds (R26). ``None`` refuses
        #: every ``assistant_change`` rather than storing one without its hash and diff.
        self._agents = agents
        #: M08's ``approval_view``, for an ``assistant_change`` that confirms a workflow call; the
        #: same rule: ``None`` refuses it.
        self._workflows = workflows
        #: The engines this installation runs, to tell whether a running run's engine can resume.
        #: Empty means "none can": a listener with no descriptor file refuses to park a running
        #: run rather than guessing that its box may be stopped.
        self._descriptors = descriptors

    async def create_pending_action(
        self, ctx: TenantContext, req: PendingActionCreate
    ) -> PendingAction:
        """Create an action; one naming a run puts the run in ``waiting``, in one transaction."""
        if req.kind in _LEDGER_KINDS or req.kind in _ASKED_KINDS:
            raise error("pending_action.kind_not_allowed", kind=req.kind)
        by_run = ctx.credential == "run"
        if by_run:
            if req.kind not in _RUN_MAY_CREATE:
                raise error("pending_action.kind_not_allowed", kind=req.kind)
            if req.run_id != ctx.actor.id:
                # A run creates actions for itself and for no other run.
                raise ApiError("auth.forbidden", status=403)
            if req.deadline_outcome == "approve":
                raise error("pending_action.deadline_outcome_not_allowed")
        elif ctx.credential in _PERSON_KINDS:
            await self._identity.authorize(ctx, ANSWER_ACTION)
        else:
            raise ApiError("auth.forbidden", status=403)
        if req.deadline_outcome is not None and req.deadline is None:
            raise error("pending_action.deadline_invalid")
        bound: BoundView | None = None
        if req.kind == "assistant_change":
            # The model requires ``confirms``; the hash and the diff are the target's, read with
            # the creator's own credential, before the transaction (a call out).
            assert req.confirms is not None
            bound = await bind_view(
                self._agents,
                self._workflows,
                ctx,
                req.confirms,
                catalogue=self._catalogue,
                catalogue_import=req.catalogue_import,
            )
        elif req.confirms is not None:
            # Only an ``assistant_change`` confirms a call; on anything else it would be stored
            # and shown as if it bound one.
            raise ApiError("request.validation", status=400, details={"field": "confirms"})
        waiver = await self._setting_answer(ctx, req, bound) if by_run else None
        run_uuid = None if req.run_id is None else str(to_uuid(req.run_id, "run"))
        action_id = new_id("pact")
        async with joined_or_new(self._engine, ctx) as conn:
            now = (await conn.execute(_NOW)).scalar_one()
            if req.deadline is not None and req.deadline <= now:
                raise error("pending_action.deadline_invalid")
            deadline_outcome: str | None = req.deadline_outcome
            run = None
            if by_run and run_uuid is not None:
                asked = await self._open_connection_form(conn, run_uuid, req, now)
                if asked is not None:
                    return action_view(asked)
            if run_uuid is not None:
                run = await self._check_waitable(conn, run_uuid, req, now)
                if (
                    by_run
                    and req.kind == "workflow_approval"
                    and run.definition_kind == "diagnostic"
                ):
                    # P2-G3, C54: a diagnostic run's approval takes its deadline outcome from the
                    # run's stored input -- the ``wait_for_approval`` its ``step_id`` names --
                    # never from the request (R25).
                    outcome = approval_outcome(run.input, req.step_id)
                    deadline_outcome = outcome if req.deadline is not None else None
            row = (
                await conn.execute(
                    _INSERT,
                    {
                        "id": str(to_uuid(action_id, "pact")),
                        "kind": req.kind,
                        "run_id": run_uuid,
                        "step_id": req.step_id,
                        "created_by_kind": "run" if by_run else ctx.credential,
                        "created_by_subject": None if by_run else ctx.actor.id,
                        "by_person": not by_run,
                        "created_by_run": run_uuid if by_run else None,
                        # A trigger card's title is this module's, never the request's
                        # (OpenAgenticFramework#657).
                        "subject": bound.title
                        if bound is not None and bound.title
                        else req.subject,
                        "description": req.description,
                        "form_schema": _json(req.form_schema),
                        "deadline": req.deadline,
                        "deadline_outcome": deadline_outcome,
                        "confirms": None
                        if req.confirms is None
                        else req.confirms.model_dump_json(),
                        "content_hash": None if bound is None else bound.content_hash,
                        "change_diff": None if bound is None else bound.diff,
                    },
                )
            ).one()
            if (
                waiver is not None
                and run_uuid is not None
                and req.run_id is not None
                and run is not None
                and run.definition_kind == "assistant"
            ):
                # **Answered by the setting** (OpenAgenticFramework#572): bound exactly as a
                # person's approval would be (the row above holds ``confirms`` and the hash), stored
                # approved in this transaction, the run not put in ``waiting``, and the approval
                # signalled as its next input (R14). Only here, at creation, inside this module.
                row = (
                    await conn.execute(
                        _ANSWER,
                        {
                            "id": str(to_uuid(action_id, "pact")),
                            "status": "approved",
                            "by_kind": "setting",
                            "actor_kind": "user",
                            "actor_id": waiver[0],
                            "comment": None,
                            "form_values": None,
                            "host_scope": None,
                        },
                    )
                ).one()
                seq = await queue_approval(conn, run_uuid, action_id)
                approved = action_event("approved", action_id, req.kind, req.run_id, None)
                approved = approved.model_copy(
                    update={
                        "payload": {
                            **approved.payload,
                            "approval": waiver[1],
                            "enabled_by": waiver[0],
                        }
                    }
                )
                await insert_events(
                    conn,
                    ctx.tenant_id,
                    req.run_id,
                    [
                        action_event("created", action_id, req.kind, req.run_id, ctx.actor),
                        approved,
                        RunEventIn(
                            type="run.input.received",
                            payload=approved_signal(action_id, req.run_id, seq),
                        ),
                    ],
                    ctx.actor,
                )
                return action_view(row)
            if req.run_id is not None and run_uuid is not None:
                await conn.execute(_WAIT, {"id": run_uuid})
                waiting: dict[str, Any] = {
                    "run_id": req.run_id,
                    "wait_kind": "pending_action",
                    "pending_action_id": action_id,
                }
                if req.deadline is not None:
                    waiting["wake_at"] = req.deadline.isoformat()
                await insert_events(
                    conn,
                    ctx.tenant_id,
                    req.run_id,
                    [
                        action_event("created", action_id, req.kind, req.run_id, ctx.actor),
                        RunEventIn(type="run.run.waiting", payload=waiting),
                    ],
                    ctx.actor,
                )
            # A pending action with no run has no run stream; its event belongs to the module
            # outbox (ruling R10), which lands with 0004.
            return action_view(row)

    async def _setting_answer(
        self, ctx: TenantContext, req: PendingActionCreate, bound: BoundView | None
    ) -> tuple[str, str] | None:
        """Who answers this run's ``assistant_change`` in place of a person, and by which rule --
        ``(user, approval)`` -- or ``None`` when a person must. Read now, under the run's own
        credential, so a setting turned off reaches the next card. The first rule that matches
        decides (M09 *Amendments (2026-11-27, OpenAgenticFramework#591)* item 2):

        1. the workspace's act-without-asking setting on one of its targets
           (OpenAgenticFramework#572): the admin who turned it on;
        2. a first build: a test run of a target the conversation created and never published;
        3. the conversation's *Build and publish without asking* switch: a publish or test run of
           any target the conversation created; never a start or stop of triggers
           (OpenAgenticFramework#657): a build's rules waive no change-risk card, and only a
           published target has triggers;
        4. a change conversation's *Change and publish without asking* switch
           (OpenAgenticFramework#634): a publish, a test run, or a start or stop of the triggers of
           its one target, of its kind.

        2 to 4 answer in the name of the conversation's user. Anything this cannot read or does
        not recognise is ``None``: a card waits for a person, never the other way round.

        A catalogue import has its own two rules (``_catalogue_answer``)."""
        if (
            self._assistant is not None
            and req.kind == "assistant_change"
            and req.confirms is not None
            and req.run_id is not None
            and (req.confirms.target_kind, req.confirms.operation_id) == _CATALOGUE_IMPORT
        ):
            return await self._catalogue_answer(ctx, req, bound)
        if (
            self._assistant is None
            or req.kind != "assistant_change"
            or req.confirms is None
            or req.run_id is None
            or req.confirms.operation_id not in _SETTING_ANSWERS
        ):
            return None
        operation = req.confirms.operation_id
        kind, prefix = _OPERATION_KIND[operation]
        target = req.confirms.target_id
        if req.confirms.target_kind != kind or not target.startswith(prefix):
            return None
        try:
            definition = await self._assistant.get_assistant_definition(ctx, req.run_id)
        except ApiError:
            return None
        # One validator each, shared with the gate: the whole setting, or nothing.
        waiver = waiver_of(definition)
        if waiver is not None and target in waiver.targets:
            return waiver.enabled_by, "act_without_asking"
        build = build_facts_of(definition)
        if build is not None:
            if operation in _FIRST_BUILD_ANSWERS and target in build.unpublished:
                return build.owner, "first_build"
            if (
                build.without_asking_at is not None
                and target in build.created
                and operation not in TRIGGERS_OPERATIONS
            ):
                return build.owner, "build_without_asking"
            return None
        change = change_facts_of(definition)
        if change is not None and change.target_id == target and change.target_kind == kind:
            return change.owner, "change_without_asking"
        return None

    async def _catalogue_answer(
        self, ctx: TenantContext, req: PendingActionCreate, bound: BoundView | None
    ) -> tuple[str, str] | None:
        """Who answers an assistant's catalogue import in place of a person (M09 *Amendments
        (2026-11-27, OpenAgenticFramework#598)* items 2 and 3), first match deciding:

        1. the workspace's act-without-asking setting, whenever it is on: the entry is not an agent
           or workflow, so its ``targets`` do not apply;
        2. a first build: the request's ``for_target_id`` is one of ``build_waiver.unpublished``
           **and** M05's view answered ``first_build_eligible`` (an enabled entry, no connection,
           every operation a read that needs none).

        Never the per-build switch: an import that adds a connection or a write waits for a person
        in a build conversation whatever that switch says."""
        assert self._assistant is not None and req.run_id is not None
        try:
            definition = await self._assistant.get_assistant_definition(ctx, req.run_id)
        except ApiError:
            return None
        waiver = waiver_of(definition)
        if waiver is not None:
            return waiver.enabled_by, "act_without_asking"
        build = build_facts_of(definition)
        request = req.catalogue_import
        target = None if request is None else request.for_target_id
        if (
            build is not None
            and bound is not None
            and bound.first_build_eligible
            # Held here too, not only in M05's answer: a named connection is never a first build's.
            and request is not None
            and request.connection_id is None
            and target is not None
            and target in build.unpublished
        ):
            return build.owner, "first_build"
        return None

    async def _open_connection_form(
        self, conn: AsyncConnection, run_uuid: str, req: PendingActionCreate, now: Any
    ) -> Any | None:
        """The assistant run's open form for the connection kind ``req`` asks for, which a repeat
        is answered with: no second row, event or wait (OpenAgenticFramework#667, M09 *Amendments
        (2026-11-28, OpenAgenticFramework#667)* item 3). ``None`` for anything else. A run that
        ends cancels what it left open, so it is always this run's own question."""
        schema = req.form_schema if req.kind == "form" else None
        kind = None if schema is None else schema.get(CONNECTION_KIND_KEY)
        if not isinstance(kind, str):
            return None
        run = (await conn.execute(_RUN_LOCKED, {"id": run_uuid})).one_or_none()
        if run is None or run.definition_kind != "assistant":
            return None
        found = (
            await conn.execute(_OPEN_CONNECTION_FORM, {"run": run_uuid, "connection_kind": kind})
        ).one_or_none()
        if found is not None:
            # A request no form would be created for is not answered with one either.
            self._check_deadline(run, req, now)
        return found

    async def _check_waitable(
        self, conn: AsyncConnection, run_uuid: str, req: PendingActionCreate, now: Any
    ) -> Any:
        """The run must exist behind the wall, be waitable now, and outlive the deadline."""
        run = (await conn.execute(_RUN_LOCKED, {"id": run_uuid})).one_or_none()
        if run is None or run.status not in _WAITABLE:
            raise error("pending_action.run_not_waitable", run_id=req.run_id)
        if run.status_reason == CANCEL_REQUESTED:
            # Its lease holder is about to end it as cancelled: it waits for nobody now.
            raise error("pending_action.run_not_waitable", run_id=req.run_id)
        if run.status == "running" and not self._can_resume(run.engine_id, run.engine_version):
            raise error("pending_action.run_not_waitable", run_id=req.run_id)
        self._check_deadline(run, req, now)
        return run

    @staticmethod
    def _check_deadline(run: Any, req: PendingActionCreate, now: Any) -> None:
        """A deadline is within the run's time limit."""
        if req.deadline is not None:
            # Counted from the first claim, as the worker counts it; a queued run that has never
            # been claimed has its whole limit ahead of it.
            limit_end = (run.started_at or now) + timedelta(seconds=run.max_run_time_s)
            if req.deadline > limit_end:
                raise error("pending_action.deadline_invalid")

    def _can_resume(self, engine_id: str | None, engine_version: str | None) -> bool:
        if engine_id is None or engine_version is None:
            return False
        try:
            return get_engine(self._descriptors, engine_id, engine_version).can_resume
        except ApiError:  # engine.not_found: an engine this installation does not run
            return False

    async def get_pending_action(self, ctx: TenantContext, action_id: str) -> PendingAction:
        """One action of the caller's tenant; a run credential reads only its own run's."""
        action_uuid = str(to_uuid(action_id, "pact"))
        if ctx.credential == "approval_link":
            # Which action a link may read, and whether its recipient still may, is M1's to
            # decide (R16, oaf-kernel#220), before anything is read: an id that is not the link's
            # own is ``auth.forbidden`` whether or not it exists. A read spends nothing.
            with serving_operation(LINK_READ_OPERATION):
                await self._identity.authorize(ctx, LINK_ACTION.name, _action_target(action_id))
        async with joined_or_new(self._engine, ctx) as conn:
            row = (await conn.execute(_SELECT, {"id": action_uuid})).one_or_none()
            call = None if row is None else await approval_call_of(conn, ctx, row)
        if row is None:
            raise error("pending_action.not_found")
        if ctx.credential == "approval_link" and row.status != "open":
            # Only while it is pending: M1 never sees an answer someone else gave.
            raise ApiError("auth.forbidden", status=403)
        if ctx.credential == "run" and (
            row.run_id is None or from_uuid(row.run_id, "run") != ctx.actor.id
        ):
            raise ApiError("auth.forbidden", status=403)
        return action_view(row, call)

    async def list_pending_actions(
        self, ctx: TenantContext, filters: PendingActionFilter, page: PageParams
    ) -> Page[PendingAction]:
        """The tenant's actions, newest first, by status, kind and run. People only."""
        if ctx.credential not in _PERSON_KINDS:
            raise ApiError("auth.forbidden", status=403)
        where = ["true"]
        params: dict[str, Any] = {"limit": page.limit + 1}
        if filters.status is not None:
            where.append("status = :status")
            params["status"] = filters.status
        if filters.kind is not None:
            where.append("kind = :kind")
            params["kind"] = filters.kind
        if filters.run_id is not None:
            where.append("run_id = CAST(:run_id AS uuid)")
            params["run_id"] = str(to_uuid(filters.run_id, "run"))
        if page.cursor is not None:
            position = decode_cursor(page.cursor, ctx)
            created, after = position.get("c"), position.get("i")
            if not isinstance(created, str) or not isinstance(after, str):
                raise ApiError("request.bad_cursor", status=400)
            where.append("(created_at, id) < (CAST(:c AS timestamptz), CAST(:i AS uuid))")
            params["c"] = created
            params["i"] = after
        statement = text(
            f"SELECT {COLUMNS} FROM m09_orchestrator.pending_actions "
            f"WHERE {' AND '.join(where)} ORDER BY created_at DESC, id DESC LIMIT :limit"
        )
        async with joined_or_new(self._engine, ctx) as conn:
            rows = (await conn.execute(statement, params)).all()
        more = len(rows) > page.limit
        rows = rows[: page.limit]
        cursor = (
            encode_cursor({"c": rows[-1].created_at.isoformat(), "i": str(rows[-1].id)}, ctx)
            if more and rows
            else None
        )
        return Page(items=[action_view(row) for row in rows], next_cursor=cursor)

    async def answer_pending_action(
        self, ctx: TenantContext, action_id: str, answer: PendingActionAnswer
    ) -> PendingAction:
        """Approve, reject or submit once; never by its creator; resumes the waiting run."""
        if ctx.credential == "run":
            # A run never answers a pending action (R12): not its own, not another's.
            raise ApiError("auth.forbidden", status=403)
        if answer.host_scope is not None and answer.decision != "approve":
            raise error("pending_action.host_scope_invalid")
        if answer.host_scope == "always" and ctx.credential != "session":
            # A grant changes the agent for good: a signed-in person's own answer only, refused
            # before a link is asked about, so no link is spent on it.
            raise ApiError("auth.forbidden", status=403)
        link_operation: str | None = None
        if ctx.credential == "approval_link":
            # R16: a chat or email link answers only its own action, only for its recipient, and
            # only to approve or reject (``ANSWER_OPERATIONS``); a form submit names no operation
            # a link is accepted for. M1 decides, and is asked last (below).
            link_operation = ANSWER_OPERATIONS.get(answer.decision)
            if link_operation is None:
                raise ApiError("auth.forbidden", status=403)
            # First, before any lookup of the action: is this the link's own action, for its
            # recipient? Asked under the read operation, which M1 admits on the same conditions
            # and which spends nothing, so a link for one action learns nothing about another --
            # a foreign, missing or answered id is the same ``auth.forbidden``.
            with serving_operation(LINK_READ_OPERATION):
                await self._identity.authorize(ctx, LINK_ACTION.name, _action_target(action_id))
        elif ctx.credential not in _PERSON_KINDS:
            # Every other kind answers nothing.
            raise ApiError("auth.forbidden", status=403)
        else:
            await self._identity.authorize(ctx, ANSWER_ACTION)
        action_uuid = str(to_uuid(action_id, "pact"))
        async with joined_or_new(self._engine, ctx) as conn:
            seen = (await conn.execute(_SELECT, {"id": action_uuid})).one_or_none()
            if seen is None:
                raise error("pending_action.not_found")
            run = None
            if seen.run_id is not None:
                # The run row before the action row: the order A15 and a run's end take them in.
                run = (
                    await conn.execute(_RUN_STATUS_LOCKED, {"id": str(seen.run_id)})
                ).one_or_none()
            row = (await conn.execute(_SELECT_LOCKED, {"id": action_uuid})).one()
            if row.status == "expired":
                raise error("pending_action.expired")
            if row.status != "open":
                raise error("pending_action.already_answered", status=row.status)
            past = (await conn.execute(_PAST_DEADLINE, {"id": action_uuid})).scalar_one()
            if past:
                # Passed, and A15 has not applied it yet: the deadline's outcome is still owed.
                raise error("pending_action.expired")
            if run is not None and run.status_reason == CANCEL_REQUESTED:
                # A cancel of the run is waiting for its lease holder, which ends the run and
                # cancels this action with it; an answer now would resume a cancelled run.
                raise error("pending_action.already_answered", reason="run_cancel_requested")
            if row.created_by_kind in _PERSON_KINDS:
                me = (await conn.execute(_PERSON)).scalar_one()
                if _same_person(row.created_by_user, me) or row.created_by_subject == ctx.actor.id:
                    raise error("pending_action.self_answer")
            if answer.decision == "submit" and not _form_values_valid(
                row.form_schema, answer.form_values
            ):
                # Section 9: the values are validated against the node's ``form_schema``.
                raise error("pending_action.form_invalid")
            if (
                answer.decision == "approve"
                and row.kind == "form"
                and (await conn.execute(_IS_ASK, {"id": action_uuid})).scalar_one()
            ):
                # A human node's form becomes its submitted values: an approval carries none.
                raise error("pending_action.form_invalid")
            host_scope = await self._host_scope(ctx, row, run, answer)
            if link_operation is not None:
                # The answer itself is asked last, before anything is written: an answer M1
                # admits spends the link in M1, outside this transaction, so a refusal raised
                # above must not have spent it.
                with serving_operation(link_operation):
                    await self._identity.authorize(ctx, LINK_ACTION.name, _action_target(action_id))
            status = "rejected" if answer.decision == "reject" else "approved"
            answered = (
                await conn.execute(
                    _ANSWER,
                    {
                        "id": action_uuid,
                        "status": status,
                        "by_kind": ctx.credential,
                        "actor_kind": ctx.actor.kind,
                        "actor_id": ctx.actor.id,
                        "comment": answer.comment,
                        "form_values": _json(answer.form_values),
                        "host_scope": host_scope,
                    },
                )
            ).one()
            if row.kind == "host_access" and row.run_id is not None:
                # A site card never holds its run: its answer moves nothing but the card, and a
                # deny is remembered on the run.
                run_id = from_uuid(row.run_id, "run")
                if status == "rejected":
                    await conn.execute(
                        record_host_sql("denied_hosts"),
                        {"run": str(row.run_id), "host": row.host},
                    )
                await insert_events(
                    conn,
                    ctx.tenant_id,
                    run_id,
                    [action_event(status, action_id, row.kind, run_id, ctx.actor)],
                    ctx.actor,
                )
            elif row.run_id is not None:
                run_id = from_uuid(row.run_id, "run")
                events = [action_event(status, action_id, row.kind, run_id, ctx.actor)]
                if row.kind == "assistant_change" and status == "approved":
                    # R14: the approval reaches the assistant's run as its next input, stored
                    # with the answer; a rejection signals nothing.
                    seq = await queue_approval(conn, str(row.run_id), action_id)
                    events.append(
                        RunEventIn(
                            type="run.input.received",
                            payload=approved_signal(action_id, run_id, seq),
                        )
                    )
                await insert_events(conn, ctx.tenant_id, run_id, events, ctx.actor)
                if run is not None and run.status == "waiting":
                    if run.unclaimed:
                        await conn.execute(_RESUME, {"id": str(row.run_id), "reason": RESUMED})
                    else:
                        # Its box may still be running: no second claim until this one has
                        # stopped it. The lease holder queues the run at the end of its park.
                        await conn.execute(
                            _REQUEST_RESUME, {"id": str(row.run_id), "reason": RESUME_REQUESTED}
                        )
            return action_view(answered, await approval_call_of(conn, ctx, answered))

    async def _host_scope(
        self, ctx: TenantContext, row: Any, run: Any, answer: PendingActionAnswer
    ) -> str | None:
        """The ``host_scope`` the answer stores, after its checks; for ``always`` the grant is
        stored here, before the answer is written, so M06's refusal leaves the card open."""
        if row.kind != "host_access":
            if answer.host_scope is not None:
                raise error("pending_action.host_scope_invalid")
            return None
        if answer.decision != "approve":
            return None
        if answer.host_scope != "always":
            return "once"
        if run is None or run.definition_kind != "agent":
            # A grant is an agent's: a workflow run's card is allowed for the run only.
            raise error("pending_action.host_scope_invalid")
        if self._host_grants is None:
            raise ApiError("auth.forbidden", status=403)
        await self._host_grants.add_host_grant(
            ctx,
            HostGrantCreate(
                agent_id=run.definition_id,
                host=row.host,
                from_run_id=from_uuid(row.run_id, "run"),
            ),
        )
        return "always"

    async def consume_approved_action(
        self, ctx: TenantContext, action_id: str, call: ConfirmedCall, content_hash: str
    ) -> None:
        """Use up an approved ``assistant_change`` once, for its call only (R14, R25, R26)."""
        if ctx.credential != "run":
            # Kinds: run (the assistant's own run, forwarded by M06/M08).
            raise ApiError("auth.forbidden", status=403)
        async with joined_or_new(self._engine, ctx) as conn:
            await consume(conn, ctx, action_id, call, content_hash)


def _action_target(action_id: str) -> Target:
    return Target(ref=TargetRef(kind="pending_action", id=action_id))


#: A form's schema is the node's own: it may refer only within itself, never to a URL.
_NO_RETRIEVAL: Registry[Any] = Registry()


def _form_values_valid(schema: dict[str, Any] | None, values: dict[str, Any] | None) -> bool:
    """A submit needs a form, values, and values the form's JSON Schema (2020-12) accepts. A
    schema that is itself invalid, or that reaches outside itself, accepts nothing."""
    if schema is None or values is None:
        return False
    try:
        Draft202012Validator.check_schema(schema)
        return bool(Draft202012Validator(schema, registry=_NO_RETRIEVAL).is_valid(values))
    except (SchemaError, Unresolvable):
        return False


def _same_person(creator: Any, answerer: Any) -> bool:
    """Whether both people are known and are the same one. An unknown side decides nothing here:
    the subject compare beside it still applies."""
    return creator is not None and answerer is not None and str(creator) == str(answerer)


def _json(value: dict[str, Any] | None) -> str | None:
    return None if value is None else json.dumps(value)
