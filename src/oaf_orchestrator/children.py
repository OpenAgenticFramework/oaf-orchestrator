# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Child runs: what a run may start, what it inherits, and how its parent waits (P2-3b).

Contract M9 section 2 (``startRun`` under a run credential: "pinned children only") and design 6.6.
``RunService.start_run`` calls into this module when the caller is a run; everything a child start
decides that a person's start does not is here, so the two paths cannot quietly converge.

**What a child can never do** -- the security half, each one a check below and a test beside it:

* **reach another tenant.** The child is inserted in the caller's transaction, behind the tenant
  wall, so its tenant is the parent's; no request field names a tenant.
* **be started by anyone but its parent, for anyone but its parent.** Only a run credential starts a
  child, and the parent is always that credential's own run (``ctx.actor.id``, resolved from the
  database); a ``parent.run_id`` naming any other run is refused. A person's credential may not
  attach a run to a parent at all.
* **exceed its parent's scope.** The definition must be one the parent's **frozen** version pins
  as a child (``run.child_not_pinned`` otherwise), read with the parent's own credential, and M1's
  ``authorize`` is asked the same question against the parent's recorded scope. And the child may
  need nothing the parent lacks: a connection or a provider outside the parent's is refused
  (``run.child_not_pinned``, reason ``scope_exceeds_parent``) -- so the scope recorded for the
  child, its own version's, is always inside the parent's.
* **outlive its parent's limit.** The parent's absolute deadline is stored on the child
  (``parent_deadline``) and is the child's ceiling however long it was queued: the worker applies it
  at the claim and while running, and A15 ends any run past it, detached or not. A parent that ends
  first also ends the children it awaited (A15, migration 0003e).
* **shed what its parent saw.** ``test``, ``summary_only`` and ``untrusted_input_seen`` are
  inherited: a parent that has read outside text cannot launder it through a child whose approval
  gate thinks its input is clean.

**Exactly once across retries and reclaims.** A child start must carry an ``Idempotency-Key``, and a
run caller's key does not expire while the run exists: the box's retry of the same start -- after a
timeout, or from the next claim's fresh box -- answers with the child the first attempt created.
"""

from typing import Any

from oaf_kernel.context import Actor, TenantContext
from oaf_kernel.contracts.m06_agents import AgentVersionRef, FrozenAgent
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, RunEventIn, StartRunRequest
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id, to_uuid
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from oaf_orchestrator.diagnostic.definition import is_diagnostic
from oaf_orchestrator.events import insert_events

__all__ = [
    "AUTO_KEY_PREFIX",
    "ParentFacts",
    "child_refs",
    "check_child_request",
    "check_parent",
    "lock_parent",
    "require_pinned",
    "require_within_scope",
    "wait_for_child",
]

#: The prefix ``startRun``'s route gives a request that sent no ``Idempotency-Key``. Such a start is
#: deduplicated by nothing, which a child start must be.
AUTO_KEY_PREFIX = "auto."

# The parent's row, held until the child is inserted: a cancel, a time-out or a claim of the parent
# waits for the start, so the status checked here is still the parent's when the child commits.
# What is left of its time is read on the wall clock, after the lock: ``now()`` is the
# transaction's start and would hand a child time the parent spent waiting for the lock.
_PARENT_LOCKED = text(
    """
    SELECT status, status_reason, definition_kind, definition_id, definition_version,
           test_snapshot_id, root_run_id, test, summary_only, untrusted_input_seen, engine_id,
           engine_version, started_at, max_run_time_s, input, max_spend
      FROM m09_orchestrator.runs WHERE id = :id FOR UPDATE
    """
)
# The caller's subject, only while its credential is live (M1's ``oaf.current_subject()``).
_CALLER_IS_LIVE = text("SELECT oaf.current_subject()")
# The parent's deadline: its own limit, capped by its own parent's deadline, and what is left of it
# on the wall clock.
_DEADLINE = text(
    """
    SELECT d.deadline,
           floor(extract(epoch FROM (d.deadline - clock_timestamp())))::bigint AS remaining
      FROM (SELECT LEAST(started_at + max_run_time_s * interval '1 second',
                         COALESCE(parent_deadline, 'infinity'::timestamptz)) AS deadline
              FROM m09_orchestrator.runs WHERE id = :id) AS d
    """
)
_INSERT_WAIT = text(
    """
    INSERT INTO m09_orchestrator.waits (tenant_id, id, run_id, kind, target_id)
    VALUES ((SELECT oaf.current_tenant()), :id, :run, 'child', :child)
    """
)
_PARENT_WAITS = text("UPDATE m09_orchestrator.runs SET status = 'waiting' WHERE id = :id")


class ParentFacts:
    """What a child takes from its parent, read under the parent's row lock."""

    def __init__(self, row: Any, remaining_s: int, deadline: Any = None) -> None:
        self.root_run_id: str = str(row.root_run_id)
        self.test: bool = bool(row.test)
        self.summary_only: bool = bool(row.summary_only)
        self.untrusted_input_seen: bool = bool(row.untrusted_input_seen)
        self.remaining_s = remaining_s
        #: The parent's absolute deadline, stored on the child as its ceiling.
        self.deadline = deadline
        #: The parent's own pin: a version, or a test run's snapshot (P3-5b), read again with
        #: ``agent_runs.spec_builder.read_definition``.
        self.definition = DefinitionRef(
            kind="agent",
            id=row.definition_id,
            version=row.definition_version,
            test_snapshot_id=row.test_snapshot_id,
        )


def check_child_request(ctx: TenantContext, req: StartRunRequest) -> tuple[str, bool]:
    """The request alone: the parent it names, and whether it is awaited. No database read.

    Returns the parent's boundary id and ``awaited`` (true unless the request says otherwise).
    """
    parent_id = ctx.actor.id
    if req.parent is not None and req.parent.run_id != parent_id:
        # A run starts children of its own and of no other run.
        raise ApiError("auth.forbidden", status=403, details={"reason": "not_own_child"})
    definition = req.definition
    if definition.kind == "diagnostic":
        # A diagnostic run's one pinned child is the built-in definition itself (its scope's
        # ``child_refs {"diagnostic:1"}``); any other diagnostic reference is not pinned.
        if not is_diagnostic(definition):
            raise ApiError("run.child_not_pinned", status=403)
    elif (
        definition.kind != "agent"
        or definition.version is None
        or definition.test_snapshot_id is not None
        or definition.node_id is not None
        or definition.system_task is not None
    ):
        # The pinned children a phase 2 run can have are published agent versions, and the
        # diagnostic definition for a diagnostic parent.
        raise ApiError("run.child_not_pinned", status=403)
    if req.thread_key is not None or req.conversation_id is not None:
        # A child's memory is its own version's; a parent does not hand it a thread.
        raise ApiError("request.validation", status=400, details={"field": "thread_key"})
    if req.idempotency_key.startswith(AUTO_KEY_PREFIX):
        raise ApiError("request.validation", status=400, details={"header": "Idempotency-Key"})
    return parent_id, True if req.parent is None else req.parent.awaited


async def lock_parent(conn: AsyncConnection, parent_uuid: str) -> tuple[Any, int, Any]:
    """The parent's row ``FOR UPDATE``; then its deadline and the whole seconds left of it."""
    row = (await conn.execute(_PARENT_LOCKED, {"id": parent_uuid})).one_or_none()
    if row is None:
        raise ApiError("auth.forbidden", status=403, details={"reason": "parent_not_found"})
    # Fenced to the parent's current claim. A run credential lives exactly one claim (A13 revokes
    # the previous claim's when the run is claimed again), so the credential this start was
    # authenticated with must still be live *now*, read in a statement of its own after the lock:
    # the locking statement's snapshot predates the wait, and a reclaim that committed while this
    # start waited would otherwise go unseen.
    subject = (await conn.execute(_CALLER_IS_LIVE)).scalar_one_or_none()
    if subject is None or str(subject) != parent_uuid:
        raise ApiError("auth.unauthenticated", status=401, details={"reason": "claim_superseded"})
    found = (await conn.execute(_DEADLINE, {"id": parent_uuid})).one()
    remaining = 0 if found.remaining is None else int(found.remaining)
    return row, remaining, found.deadline


def check_parent(row: Any, remaining_s: int, deadline: Any = None) -> ParentFacts:
    """The parent may start a child now: running, not being cancelled, and with time left."""
    if row.status != "running" or row.status_reason == "cancel_requested":
        raise ApiError("auth.forbidden", status=403, details={"reason": "parent_not_running"})
    pinned = row.definition_version is not None or (
        # A test run of an agent is pinned to its snapshot (P3-5b), whose children it may start.
        row.definition_kind == "agent" and row.test_snapshot_id is not None
    )
    if row.definition_kind not in ("agent", "diagnostic") or not pinned:
        # Which children each kind pins is the caller's check (``RunService._start_child`` for an
        # agent, ``_start_diagnostic_child`` for a diagnostic run).
        raise ApiError("run.child_not_pinned", status=403)
    if remaining_s < 1:
        raise ApiError("auth.forbidden", status=403, details={"reason": "parent_out_of_time"})
    return ParentFacts(row, remaining_s, deadline)


def require_pinned(parent: FrozenAgent, child: AgentVersionRef) -> None:
    """The child is one the parent's frozen version pins, at that exact version."""
    if child not in parent.child_agents:
        raise ApiError("run.child_not_pinned", status=403)


def require_within_scope(parent: FrozenAgent, child: FrozenAgent) -> None:
    """The child needs nothing its parent was not given: every connection it binds and every
    provider it may reach is one the parent's own version binds. Refused, never narrowed: a child
    run with less than its definition needs would fail later, inside its box, for no stated reason.

    The parent's recorded scope is built from the same frozen version (``start_run``), and each
    level of a tree is checked against the one above when it starts, so a grandchild is bounded by
    the root too.
    """
    extra_connections = child.bound_connection_ids - parent.bound_connection_ids
    extra_providers = child.model.provider_ids - parent.model.provider_ids
    if extra_connections or extra_providers:
        raise ApiError(
            "run.child_not_pinned",
            status=403,
            details={"reason": "scope_exceeds_parent"},
        )


def child_refs(frozen: FrozenAgent) -> frozenset[str]:
    """A run scope's ``child_refs`` for a version's pinned children.

    Each child twice: its version reference ``agent:<id>:<version>``, which M9 reads, and its agent
    id, which M1's ``pinned_child`` rule compares a target against (``authorize`` and M06's
    ``get_frozen`` under a run credential pass the agent id). The version is M9's check, from the
    frozen definition; the id alone admits nothing M9 has not already pinned.
    """
    return frozenset(
        ref for c in frozen.child_agents for ref in (f"agent:{c.agent_id}:{c.version}", c.agent_id)
    )


async def wait_for_child(
    conn: AsyncConnection,
    tenant_id: str,
    parent_id: str,
    child_id: str,
    awaited: bool,
    actor: Actor,
) -> None:
    """The parent's side of a child's start, in the start's transaction.

    ``run.child.started`` always; for an awaited child also the ``child`` wait and the parent in
    ``waiting``, with ``run.run.waiting`` -- which the parent's lease holder reads and parks on,
    stopping the box, exactly as it does for a pending action. A parent whose engine cannot resume
    keeps its box and its claim while it waits instead (contract M9 section 2; P3-5c): its lease
    holder holds the wait, and A15's ``resume_requested`` puts it back to ``running`` in that box.
    """
    parent_uuid = str(to_uuid(parent_id, "run"))
    events = [
        RunEventIn(
            type="run.child.started",
            payload={"run_id": parent_id, "child_run_id": child_id, "awaited": awaited},
        )
    ]
    if awaited:
        await conn.execute(
            _INSERT_WAIT,
            {
                "id": str(to_uuid(new_id("wait"), "wait")),
                "run": parent_uuid,
                "child": str(to_uuid(child_id, "run")),
            },
        )
        await conn.execute(_PARENT_WAITS, {"id": parent_uuid})
        events.append(
            RunEventIn(
                type="run.run.waiting",
                payload={"run_id": parent_id, "wait_kind": "child", "child_run_id": child_id},
            )
        )
    await insert_events(conn, tenant_id, parent_id, events, actor)
