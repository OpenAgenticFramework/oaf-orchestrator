# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The assistant's change requests, ``assistant_change`` (P3-5d; contract M9 section 2, R14, R26).

An ``assistant_change`` asks a person to allow **one** API call -- ``confirms``: the operation, the
target and the draft revision -- and binds the approval to a frozen snapshot of that draft.

* **At creation** M9 calls the target module's ``approval_view(ctx, target_id, revision)`` with the
  creator's credential and stores what it answers: the draft's ``content_hash`` and the
  **platform-rendered diff** the approver sees, never anything from the request. A revision that is
  not the current draft has nothing to approve: ``pending_action.changed_since_approval``. The
  targets are M06's agents and M08's workflows; any other ``target_kind`` is refused. The call
  carries the operation being served, ``createPendingAction``, and the one target the action
  confirms (oaf-kernel#236): oaf-api serves the read inside ``serving_confirmed_read`` with them,
  so M1 admits it for the assistant's run as that operation's named read, on that target alone.
  M08's diff is a list of node, edge and setting entries; it is stored as their compact JSON, the
  text M08 rendered, never the assistant's.
* **A catalogue import** (target kind ``api_catalogue_entry``, OpenAgenticFramework#598 item 1)
  confirms ``importApiFromCatalogue`` only. Its card and hash depend on the request, not the
  entry, so the request (``PendingActionCreate.catalogue_import``) is handed to M05's
  ``catalogue_approval_view`` with the slug and settings revision from ``confirms``. M05 also
  answers whether a first build's waiver may answer it (``first_build_eligible``), which the
  service reads; nothing else from the request is stored or trusted.
* **At consumption** the receiving module passes the target's current hash, and
  ``consume_approved_action`` allows the call only when the action is an ``assistant_change``
  approved by a person or a permitted API/MCP caller (never a deadline, never a run), was created by
  the caller's own run, confirms exactly this call at this revision, still has the approved hash,
  and was never used. Everything is re-read under the action's row lock, and the spend re-checks
  ``used_at IS NULL`` in its own statement, so of two concurrent consumptions one succeeds.
* **On approval** M9 signals the assistant's run in the answer's transaction (R14): the next
  ``run_inputs`` row of the run, payload ``{"approved_action_id": …}``, which the box reads with
  ``listInputs``, and ``run.input.received`` with its ``seq`` and the action. A rejection signals
  nothing. An input whose action the run has used by the time its box lists it is listed empty
  (``long_lived.resume.list_inputs_after``, OpenAgenticFramework#750), so it starts no turn.

An id that names no action of the tenant is ``pending_action.not_approved``: the operation declares
no not-found code, and the answer is the same as for another run's action, so a run cannot probe
which action ids exist.
"""

import json
from typing import Any, NamedTuple

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m01_identity import TargetRef
from oaf_kernel.contracts.m05_tools import CatalogueApprovalViewRequest
from oaf_kernel.contracts.m08_workflows import (
    START_TRIGGERS_OPERATION,
    TRIGGERS_OPERATIONS,
    triggers_card_diff,
)
from oaf_kernel.contracts.m08_workflows import ApprovalView as WorkflowApprovalView
from oaf_kernel.contracts.m09_orchestrator import (
    CATALOGUE_IMPORT_OPERATION_ID,
    CATALOGUE_TARGET_KIND,
    ERROR_CODES,
    ConfirmedCall,
    ConfirmedCatalogueImport,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid, to_uuid
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from oaf_orchestrator.long_lived.resume import APPROVED_ACTION_KEY, append_input
from oaf_orchestrator.ports import Agents, ApiCatalogue, Workflows

__all__ = [
    "CONSUMABLE_BY",
    "BoundView",
    "STALE_DRAFT_CODES",
    "approved_signal",
    "queue_approval",
    "bind_view",
    "consume",
]

#: Who may have approved an action that is consumed (R25): a person or a permitted API/MCP caller.
#: ``setting``: the workspace's act-without-asking setting answered it at creation, only ever on an
#: assistant run's own ``assistant_change`` (OpenAgenticFramework#572; a schema check holds that).
CONSUMABLE_BY = frozenset({"session", "api_key", "approval_link", "setting"})
#: The answers that mean "that revision is not the current draft" (``approval_view``): M06's, and
#: M08's, which is already M9's own code.
STALE_DRAFT_CODES = frozenset({"agent.stale_draft", "pending_action.changed_since_approval"})
#: The targets an ``assistant_change`` may confirm.
_TARGETS = frozenset({"agent", "workflow", CATALOGUE_TARGET_KIND})
#: The public operation every confirmation read serves (M09 section 3).
SERVED_OPERATION = "createPendingAction"

_LOCKED = text(
    """
    SELECT kind, status, answered_by_kind, created_by_run, confirms, content_hash, used_at
      FROM m09_orchestrator.pending_actions WHERE id = :id FOR UPDATE
    """
)
_SPEND = text(
    """
    UPDATE m09_orchestrator.pending_actions SET used_at = clock_timestamp()
     WHERE id = :id AND used_at IS NULL
 RETURNING id
    """
)


def _error(code: str) -> ApiError:
    return ApiError(code, status=ERROR_CODES[code])


class BoundView(NamedTuple):
    """What an ``assistant_change`` is bound to at creation (R26): the draft's or import's content
    hash and the platform-rendered card, and -- for a catalogue import only -- whether M05 said a
    first build's waiver may answer it. ``False`` for every other target."""

    content_hash: str
    diff: str
    first_build_eligible: bool = False
    #: A trigger card's title, stored in place of the request's ``subject``
    #: (OpenAgenticFramework#657); ``None`` for every other card.
    title: str | None = None


async def bind_view(
    agents: Agents | None,
    workflows: Workflows | None,
    ctx: TenantContext,
    call: ConfirmedCall,
    *,
    catalogue: ApiCatalogue | None = None,
    catalogue_import: ConfirmedCatalogueImport | None = None,
) -> BoundView:
    """The ``content_hash`` and platform-rendered diff of ``call``'s draft revision (R26)."""
    if call.target_kind not in _TARGETS:
        raise ApiError("request.validation", status=400, details={"field": "confirms.target_kind"})
    triggers = call.operation_id in TRIGGERS_OPERATIONS
    if triggers and call.target_kind != "workflow":
        raise ApiError("request.validation", status=400, details={"field": "confirms.target_kind"})
    # The one target the action confirms, and nothing the request says besides.
    confirmed = TargetRef(kind=call.target_kind, id=call.target_id)
    try:
        if call.target_kind == CATALOGUE_TARGET_KIND:
            return await _bind_catalogue(catalogue, ctx, call, confirmed, catalogue_import)
        if call.target_kind == "agent":
            if agents is None:
                raise ApiError("platform.unavailable", status=503, details={"operation": "m06"})
            view = await agents.approval_view(
                ctx,
                call.target_id,
                call.revision,
                operation_id=SERVED_OPERATION,
                confirmed_target=confirmed,
            )
            return BoundView(view.content_hash, view.diff)
        if workflows is None:
            raise ApiError("platform.unavailable", status=503, details={"operation": "m08"})
        # A trigger card's view is the live version's and its direction's, and M08 refuses a digest
        # that is not that version's (OpenAgenticFramework#657). Sent for no other card: an M08 on
        # an earlier kernel does not know the fields.
        graph = await workflows.approval_view(
            ctx,
            call.target_id,
            call.revision,
            operation_id=SERVED_OPERATION,
            confirmed_target=confirmed,
            confirmed_operation_id=call.operation_id if triggers else None,
            request_digest=call.request_digest if triggers else None,
        )
    except ApiError as exc:
        if exc.code in STALE_DRAFT_CODES:
            raise _error("pending_action.changed_since_approval") from None
        raise
    diff = json.dumps(
        [entry.model_dump(mode="json") for entry in graph.diff],
        separators=(",", ":"),
        sort_keys=True,
    )
    title = _triggers_title(call, graph) if triggers else None
    return BoundView(graph.content_hash, diff, title=title)


def _triggers_title(call: ConfirmedCall, view: WorkflowApprovalView) -> str:
    """A trigger card's title, from the operation it confirms and the version M08 rendered, never
    from the request (OpenAgenticFramework#657). A view that is not a trigger card's, or not this
    direction's, stores nothing: the card would not say what it approves."""
    start = call.operation_id == START_TRIGGERS_OPERATION
    after = view.diff[0].after if view.diff else None
    version = after.get("version") if isinstance(after, dict) else None
    # The whole view, not parts of it: exactly the entry the kernel renders for this card.
    if type(version) is not int or view.diff != triggers_card_diff(call.operation_id, version):
        raise ApiError("platform.unavailable", status=503, details={"operation": "m08"})
    return f"{'Start' if start else 'Stop'} the triggers of published version {version}"


async def _bind_catalogue(
    catalogue: ApiCatalogue | None,
    ctx: TenantContext,
    call: ConfirmedCall,
    confirmed: TargetRef,
    request: ConfirmedCatalogueImport | None,
) -> BoundView:
    """M05's view of one catalogue import request (module docstring). The kernel model already
    pairs the target kind with the operation and the request; this holds it again here, so a
    caller that built the model some other way still cannot bind another operation."""
    if call.operation_id != CATALOGUE_IMPORT_OPERATION_ID:
        raise _error("pending_action.kind_not_allowed")
    if request is None:
        raise ApiError("request.validation", status=400, details={"field": "catalogue_import"})
    if catalogue is None:
        raise ApiError("platform.unavailable", status=503, details={"operation": "m05"})
    try:
        view_request = CatalogueApprovalViewRequest(
            slug=call.target_id,
            revision=call.revision,
            operations=request.operations,
            connection_id=request.connection_id,
            for_target_id=request.for_target_id,
            operation_id=SERVED_OPERATION,
            confirmed_target=confirmed,
        )
    except ValueError:
        # A target id that is not a slug names no entry; the request is what is wrong.
        raise ApiError(
            "request.validation", status=400, details={"field": "confirms.target_id"}
        ) from None
    view = await catalogue.catalogue_approval_view(ctx, view_request)
    return BoundView(view.content_hash, view.diff, view.first_build_eligible)


async def consume(
    conn: AsyncConnection,
    ctx: TenantContext,
    action_id: str,
    call: ConfirmedCall,
    content_hash: str,
) -> None:
    """Use up an approved ``assistant_change`` once (module docstring)."""
    if ctx.credential != "run":
        raise ApiError("auth.forbidden", status=403)
    try:
        action_uuid = str(to_uuid(action_id, "pact"))
    except (ApiError, ValueError):
        raise _error("pending_action.not_approved") from None
    row = (await conn.execute(_LOCKED, {"id": action_uuid})).one_or_none()
    if row is None or not _approved_for(row, ctx, call):
        raise _error("pending_action.not_approved")
    if row.used_at is not None:
        raise _error("pending_action.already_used")
    if row.content_hash != content_hash:
        raise _error("pending_action.changed_since_approval")
    if (await conn.execute(_SPEND, {"id": action_uuid})).one_or_none() is None:
        raise _error("pending_action.already_used")


def _approved_for(row: Any, ctx: TenantContext, call: ConfirmedCall) -> bool:
    if row.kind != "assistant_change" or row.status != "approved":
        return False
    if row.answered_by_kind not in CONSUMABLE_BY:
        return False
    if row.created_by_run is None or from_uuid(row.created_by_run, "run") != ctx.actor.id:
        return False
    if row.confirms is None:
        return False
    return _confirms(ConfirmedCall.model_validate(row.confirms), call)


def _confirms(approved: ConfirmedCall, call: ConfirmedCall) -> bool:
    """Whether the approved call is ``call`` (R26; oaf-kernel#204).

    The operation, the target kind and id and the revision must be the approved ones. The request
    digest is compared **only when the approval carries one**: then ``call`` must name that body,
    and a call naming none is not it. An approval with no digest is not bound to a body, so a digest
    the receiving module computed anyway is not compared. Whole-model equality refused every such
    call, so a module that began sending a digest refused every approval made without one."""
    if approved.request_digest is not None and call.request_digest != approved.request_digest:
        return False
    unbound = {"request_digest": None}
    return approved.model_copy(update=unbound) == call.model_copy(update=unbound)


def approved_signal(action_id: str, run_id: str, seq: int) -> dict[str, Any]:
    """The payload of ``run.input.received`` that tells the assistant's run its change was
    approved: the input's ``seq`` and the action to pass on as ``approved_action_id`` (R14)."""
    return {
        "run_id": run_id,
        "seq": seq,
        "pending_action_id": action_id,
        "approved_action_id": action_id,
    }


async def queue_approval(conn: AsyncConnection, run_uuid: str, action_id: str) -> int:
    """The approval as the run's next input, under the run's row lock the answer already holds
    (so two inputs cannot take one ``seq``); returns its ``seq``."""
    return await append_input(conn, run_uuid, {APPROVED_ACTION_KEY: action_id})
