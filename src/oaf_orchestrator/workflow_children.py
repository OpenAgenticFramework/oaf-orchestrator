# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Child runs a workflow run starts: agent nodes, sub-workflows and error workflows (M09 section 9;
oaf-orchestrator#10 slice 2b).

The interpreter never starts a run. It writes a ``start_run`` effect per child into the frontier
(``interpreter/agents.py``), and the run's **lease holder** performs it here, in the transaction
that stores that frontier (``store.commit``) -- so a child exists exactly when the frontier that
asked for it is stored, and a pass that rolls back leaves neither. Every caller of ``perform``
already holds the run's row lock and has checked, after it, that its claim's generation is the
run's and its lease is live (ADR 0013).

**Exactly once.** The effect leaves the frontier in the same transaction that inserts the child,
so no later pass sees it again; a resumed run asks for no second child. The child's
``idempotency_key`` column holds its own id, as every start's does.

**What a workflow's child can never do** -- the checks of ``children.py`` for a run's children,
each one here too:

* **be anything its parent's frozen version does not pin.** An agent node's child is the M06
  version ``agent_pins`` names for that node; a sub-workflow's is the version ``workflow_pins``
  names for it; an error workflow is the version ``error_workflow`` names; a quick agent's is this
  version's own ``agent.quick`` node and the engine ``quick_agent_engines`` pinned for it (see
  below). Any other request, and a node with no pin, are refused, and the node's item fails with
  the code. The frozen graph is the run's own pin, read with its own credential at this pass.
* **reach past its parent's credential.** Every read of the child's definition and the scope it
  records are made with the parent run's credential: M01 admits an agent's ``authorize`` and an
  M08 ``get_frozen`` for a workflow run only for the versions its scope's ``child_refs`` name
  (P4S-9), and those are exactly the frozen version's pins (``workflow_child_refs``).
* **outlive its parent's limit.** Every child, an error workflow included, stores its parent's
  absolute deadline (itself capped by the parent's own ceiling) as its ceiling
  (``parent_deadline``).
* **start a second error workflow.** An error workflow names the run it reports on
  (``runs.error_workflow_of``), and every workflow run below it inherits that name, so no run of
  its tree starts another error workflow (G13, depth 1).
* **read a file its parent cannot.** The files a child's input names are handed to it under the
  parent run's credential (``_hand_files``, oaf-orchestrator#40), so M18 admits only those the
  parent may read: its own, a child's it awaited, and those handed to it.
* **shed what its parent saw.** ``test``, ``summary_only`` and ``untrusted_input_seen`` are
  inherited.

**Quick agents** (P4S-39) are started like any other child, with one difference: there is no other
module to pin them. A quick agent lives inside its node, so the child's definition is
``DefinitionRef(kind="quick_agent", id=<this workflow>, version=<this version>, node_id=<node>)``
and what it is checked against is the run's **own** frozen version -- it must name this version and
one of its ``agent.quick`` nodes. Its engine is the version that frozen version pinned for that
node (``quick_agent_engines``), never the newest the release ships; a node with no entry is a
version no box can start for, and the child is refused. Its scope names the **parent workflow
version** and no child refs, so M08 admits it to read the node it runs and nothing else the parent
pins, and it has no memory and no thread (P4S-10).
"""

import json
import logging
from typing import TYPE_CHECKING, Any

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m01_identity import RunScope as IdentityRunScope
from oaf_kernel.contracts.m01_identity import Target, TargetRef
from oaf_kernel.contracts.m06_agents import ERROR_CODES as M06_ERROR_CODES
from oaf_kernel.contracts.m06_agents import AgentVersionRef, ConversationTurn, check_thread_key
from oaf_kernel.contracts.m07_engines import cap_conversation
from oaf_kernel.contracts.m08_workflows import (
    FrozenWorkflow,
    QuickAgent,
    WorkflowVersionRef,
)
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, RunEventIn, StartRunRequest
from oaf_kernel.contracts.m18_files import MAX_GRANTED_RUN_FILES
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id, parse_id, to_uuid
from oaf_kernel.internal import idempotency_key
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from oaf_orchestrator.agent_runs.input_check import check_agent_input, input_file_ids
from oaf_orchestrator.agent_runs.quick_agent import QUICK_AGENT_ENGINE
from oaf_orchestrator.agent_runs.scope import agent_scope, version_ref
from oaf_orchestrator.events import insert_events
from oaf_orchestrator.interpreter.frontier import Effect
from oaf_orchestrator.interpreter.graph import Graph
from oaf_orchestrator.ports import Agents, Files, Identity, Threads, Workflows
from oaf_orchestrator.threads import flush_pending, lock_thread
from oaf_orchestrator.web_access import mode_at_start

if TYPE_CHECKING:
    from oaf_orchestrator.interpreter.interpreter import Interpreter

__all__ = ["WORKFLOW_MAX_ATTEMPTS", "WorkflowChildren", "workflow_child_refs", "workflow_scope"]

logger = logging.getLogger("oaf_orchestrator.workflow_children")

#: A workflow run's claims before a lost box fails it (ruling, oaf-orchestrator#9).
WORKFLOW_MAX_ATTEMPTS = 3

_MARKED_UNTRUSTED = "run.input.marked_untrusted"

# The parent's facts, read under the row lock its caller already holds; and its deadline: its own
# limit, capped by its own parent's deadline, and the whole seconds left of it on the wall clock.
_PARENT = text(
    """
    SELECT r.status, r.status_reason, r.root_run_id, r.test, r.summary_only,
           r.untrusted_input_seen, r.error_workflow_of, r.release_generation, d.deadline,
           floor(extract(epoch FROM (d.deadline - clock_timestamp())))::bigint AS remaining
      FROM m09_orchestrator.runs AS r,
           LATERAL (SELECT LEAST(COALESCE(r.started_at, now())
                                 + r.max_run_time_s * interval '1 second',
                                 COALESCE(r.parent_deadline, 'infinity'::timestamptz))
                           AS deadline) AS d
     WHERE r.id = :id
    """
)
_INSERT_RUN = text(
    """
    INSERT INTO m09_orchestrator.runs
         (tenant_id, id, kind, definition_kind, definition_id, definition_version,
          test_snapshot_id, node_id, status, parent_run_id, root_run_id, awaited, started_by_kind,
          started_by_id, test, summary_only, max_run_time_s, max_attempts, input,
          idempotency_key, engine_id, engine_version, untrusted_input_seen, thread_id,
          conversation, parent_deadline, long_lived, error_workflow_of, release_generation,
          web_access)
    VALUES ((SELECT oaf.current_tenant()), :id, :run_kind, :kind, :definition_id,
            :definition_version, :test_snapshot_id, :node_id, 'queued', :parent_run_id,
            :root_run_id, :awaited,
            :started_by_kind, :started_by_id, :test, :summary_only, :max_run_time_s, :max_attempts,
            CAST(:input AS jsonb), :id_text, :engine_id, :engine_version, :untrusted, :thread_id,
            CAST(:conversation AS jsonb), :parent_deadline, :long_lived, :error_workflow_of,
            :release_generation, """
    # OpenAgenticFramework#55: a child reads its workspace's mode at its own start; it never
    # keeps typed sites, since no person typed its input.
    + mode_at_start("run_kind")
    + """)
    """
)
# The shared release lock every write that stores a generation holds (``runs.service``).
_SHARE_RELEASE_LOCK = text("SELECT pg_advisory_xact_lock_shared(5, 2)")
_INSERT_SEQ = text(
    """
    INSERT INTO m09_orchestrator.run_seq (tenant_id, run_id, seq)
    VALUES ((SELECT oaf.current_tenant()), :run, 0)
    """
)
# The parent's wait for an awaited child, keyed by the frontier's call (0003w ``step_key``). The
# parent's status is the frontier's to decide (``store.commit``), never this insert's.
_INSERT_WAIT = text(
    """
    INSERT INTO m09_orchestrator.waits (tenant_id, id, run_id, kind, target_id, step_key)
    VALUES ((SELECT oaf.current_tenant()), :id, :run, 'child', :child, :key)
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

_LIVE = frozenset({"starting", "running"})


def workflow_child_refs(frozen: FrozenWorkflow) -> frozenset[str]:
    """A workflow run scope's ``child_refs``: every version its frozen graph pins as a child.

    Each twice, as an agent's scope names its children (``children.child_refs``): the version
    reference ``<kind>:<id>:<version>``, which M9 reads, and the bare id, which M01's
    ``pinned_child`` rule compares a target against (``authorize`` for an agent node's child,
    ``M08.get_frozen`` for a sub-workflow or the error workflow, P4S-9)."""
    refs: set[str] = set()
    for pin in frozen.agent_pins.values():
        refs.update({f"agent:{pin.agent_id}:{pin.version}", pin.agent_id})
    pinned = list(frozen.workflow_pins.values())
    if frozen.error_workflow is not None:
        pinned.append(frozen.error_workflow)
    for ref in pinned:
        refs.update({f"workflow:{ref.workflow_id}:{ref.version}", ref.workflow_id})
    return frozenset(refs)


def workflow_scope(
    frozen: FrozenWorkflow, *, definition: DefinitionRef, started_by: str
) -> IdentityRunScope:
    """The scope M01 records for a workflow run: its version, its bound connections and the
    children its version pins. A workflow reaches no provider itself."""
    return IdentityRunScope(
        version_ref=version_ref(definition),
        started_by=started_by,
        bound_connection_ids=frozenset(frozen.bound_connections),
        providers=frozenset(),
        child_refs=workflow_child_refs(frozen),
    )


def quick_agent_version_ref(definition: DefinitionRef) -> str:
    """A quick-agent run's ``version_ref``: its **parent workflow** version, or that run's test
    snapshot (P4S-39).

    Not ``version_ref(definition)``, which would spell the run's own kind: a quick agent has no
    definition of its own, so what M01 records -- and what ``M08.get_frozen`` compares a request
    against -- is the workflow version whose frozen graph holds the node.
    """
    pinned = definition.test_snapshot_id or definition.version
    if pinned is None:
        raise ValueError("a quick-agent run's definition names a version or a test snapshot")
    return f"workflow:{definition.id}:{pinned}"


def quick_agent_scope(
    *, definition: DefinitionRef, started_by: str, provider_ids: frozenset[str]
) -> IdentityRunScope:
    """The scope M01 records for a quick-agent child run (P4S-39).

    ``child_refs`` is **empty**: the run does not inherit its parent's, so the sub-workflow and
    error-workflow versions the parent version pins are not readable under it, and the one version
    it may read is the one ``version_ref`` names. ``providers`` is its own node's model (R22) --
    without it the broker refuses the provider and the quick agent cannot call the model its node
    pins. It binds no connection: a quick agent has no tools.
    """
    return IdentityRunScope(
        version_ref=quick_agent_version_ref(definition),
        started_by=started_by,
        bound_connection_ids=frozenset(),
        providers=provider_ids,
        child_refs=frozenset(),
    )


#: The tail of the kernel's reason for an input missing a required top-level field (jsonschema's
#: ``required`` message, ``'<name>' is a required property``).
_REQUIRED = " is a required property"
#: The reason of an agent node's refused start whose item mapped ``input`` to an agent that has no
#: input fields (OpenAgenticFramework#645).
NO_INPUT_FIELDS = "this agent has no input fields"


def input_refusal_message(node_id: str | None, error: ApiError) -> str | None:
    """The step error for an agent node's child refused because its input missed the agent's
    schema (OpenAgenticFramework#645): which fields are missing, and which do not fit. Only field
    names and paths -- never the reason's text otherwise, which quotes the item's values. ``None``
    for any other refusal."""
    details = error.details if isinstance(error.details, dict) else {}
    if error.code != "request.validation" or details.get("field") != "input":
        return None
    where = f'the agent step "{node_id}"' if node_id else "the agent step"
    errors = details.get("errors") or []
    if any(found.get("reason") == NO_INPUT_FIELDS for found in errors):
        return (
            f'{where} mapped "input", but its agent has no input fields: map its message into '
            '"task" instead, for example task = item.question'
        )
    missing: list[str] = []
    invalid: list[str] = []
    for found in errors:
        reason, path = str(found.get("reason", "")), str(found.get("path", ""))
        where_at = path.lstrip("/").replace("/", ".")
        if reason.endswith(_REQUIRED):
            name = reason[: -len(_REQUIRED)].strip("'\"")
            missing.append(f"{where_at}.{name}" if where_at else name)
        else:
            invalid.append(where_at or "input")
    parts = []
    if missing:
        parts.append("is missing the required input field(s) " + ", ".join(missing))
    if invalid:
        parts.append(
            "has input that does not fit the agent's input fields at " + ", ".join(invalid)
        )
    if not parts:
        parts.append("has input the agent does not accept")
    return (
        f'{where} {" and ".join(parts)}. Map each of the agent\'s input fields into "input" on '
        'the incoming connection, for example input = {"title": item.title}'
    )


def _is_file_id(value: str) -> bool:
    try:
        parse_id(value, "fil")
    except ApiError:
        return False
    return True


def _refused(code: str, **details: Any) -> ApiError:
    status = 404 if code == "run.definition_not_found" else 403
    return ApiError(code, status=status, details=details)


class WorkflowChildren:
    """Performs a frontier's ``start_run`` effects for the run's lease holder."""

    def __init__(
        self,
        *,
        identity: Identity,
        agents: Agents,
        workflows: Workflows | None,
        threads: Threads | None,
        files: Files | None = None,
        default_run_time_s: int,
    ) -> None:
        self._identity = identity
        self._agents = agents
        self._workflows = workflows
        self._threads = threads
        self._files = files
        self._default_run_time_s = default_run_time_s

    async def perform(
        self, conn: AsyncConnection, ctx: TenantContext, run_id: str, interp: "Interpreter"
    ) -> bool:
        """Start every ``start_run`` effect's child and drop the effect; ``True`` when the
        frontier changed. A refused start creates nothing and fails its item with the code."""
        frontier = interp.frontier
        wanted = [e for e in frontier.effects if e.kind == "start_run"]
        if not wanted:
            return False
        frontier.effects = [e for e in frontier.effects if e.kind != "start_run"]
        parent = (await conn.execute(_PARENT, {"id": str(to_uuid(run_id, "run"))})).one()
        started: dict[str, str] = {}
        refused: dict[str, str] = {}
        messages: dict[str, str] = {}
        for effect in wanted:
            try:
                started[effect.key] = await self._start(conn, ctx, run_id, parent, interp, effect)
            except ApiError as no:
                refused[effect.key] = no.code
                parent_link = (effect.request or {}).get("parent") or {}
                message = input_refusal_message(parent_link.get("node_id"), no)
                if message is not None:
                    messages[effect.key] = message
        if started:
            interp.children_started(started)
        if refused:
            interp.children_refused(refused, messages)
        return True

    async def _start(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run_id: str,
        parent: Any,
        interp: "Interpreter",
        effect: Effect,
    ) -> str:
        assert effect.request is not None  # every start_run effect carries its request
        req = StartRunRequest.model_validate(effect.request)
        graph = interp.graph
        error_workflow = effect.purpose == "error_workflow"
        if error_workflow and parent.error_workflow_of is not None:
            # G13, depth 1: nothing in an error workflow's tree starts another error workflow.
            raise _refused("run.child_not_pinned", reason="error_workflow_tree")
        if parent.status not in _LIVE or parent.status_reason == "cancel_requested":
            raise _refused("auth.forbidden", reason="parent_not_running")
        if not error_workflow and (parent.remaining is None or parent.remaining < 1):
            raise _refused("auth.forbidden", reason="parent_out_of_time")
        node_id = None if req.parent is None else req.parent.node_id
        definition = req.definition
        if definition.kind == "quick_agent":
            # Pinned by this run's own frozen version, and the only child kind that names a node
            # and may name a test snapshot, so it is decided before the guard below (P4S-39).
            return await self._quick_agent(conn, ctx, run_id, parent, req, effect, graph)
        if (
            definition.test_snapshot_id is not None
            or definition.node_id is not None
            or definition.version is None
        ):
            raise _refused("run.child_not_pinned")
        if definition.kind == "agent" and not error_workflow:
            pin = graph.agent_pins.get(node_id or "")
            if pin is None or (pin.id, pin.version) != (definition.id, definition.version):
                raise _refused("run.child_not_pinned")
            return await self._agent(conn, ctx, run_id, parent, req, effect)
        if definition.kind == "workflow":
            expected = (
                graph.error_workflow if error_workflow else graph.workflow_pins.get(node_id or "")
            )
            if expected is None or (expected.id, expected.version) != (
                definition.id,
                definition.version,
            ):
                raise _refused("run.child_not_pinned")
            return await self._workflow(conn, ctx, run_id, parent, req, effect, graph)
        raise _refused("run.child_not_pinned")

    async def _agent(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run_id: str,
        parent: Any,
        req: StartRunRequest,
        effect: Effect,
    ) -> str:
        assert req.definition.version is not None
        ref = AgentVersionRef(agent_id=req.definition.id, version=req.definition.version)
        child_id = new_id("run")
        await self._identity.authorize(
            ctx, "agent.run", Target(ref=TargetRef(kind="agent", id=ref.agent_id))
        )
        frozen = await self._agents.get_frozen(ctx, ref)
        message = (req.input or {}).get("message")
        if frozen.input_schema is None and not (isinstance(message, str) and message.strip()):
            # OpenAgenticFramework#645: an item that mapped structured ``input`` to an agent with
            # no input fields. Started, the child would have no message to act on. (The interpreter
            # never sends a blank mapped ``task``, so only structured input reaches this.)
            raise ApiError(
                "request.validation",
                status=400,
                details={
                    "field": "input",
                    "errors": [{"path": "", "reason": NO_INPUT_FIELDS}],
                },
            )
        # OpenAgenticFramework#593: an agent node's item must meet the agent's input schema.
        # #601: with its defaults filled in; that is the input the child row stores.
        agent_input = check_agent_input(frozen, req.input, ref=f"{ref.agent_id}@{ref.version}")
        thread_id: str | None = None
        conversation: tuple[ConversationTurn, ...] = ()
        if req.thread_key is not None:
            # P4S-10: an agent node's ``thread_key``, as a person's start opens one.
            check_thread_key(req.thread_key)
            if not frozen.memory.conversation:
                raise ApiError("agent.memory_off", status=M06_ERROR_CODES["agent.memory_off"])
            if self._threads is None:
                raise ApiError("platform.internal", status=500)
            with idempotency_key(f"{child_id}:open_thread"):
                thread_id = await self._threads.open_thread(ctx, ref.agent_id, req.thread_key)
            await lock_thread(conn, thread_id)
            if (await conn.execute(_LIVE_ON_THREAD, {"thread": thread_id})).first() is not None:
                raise ApiError("thread.busy", status=409)
            await flush_pending(conn, ctx, self._threads, thread_id, key_prefix=child_id)
            conversation = cap_conversation(await self._threads.load_conversation(ctx, thread_id))
        definition = DefinitionRef(kind="agent", id=ref.agent_id, version=ref.version)
        scope = agent_scope(
            frozen, definition=definition, started_by=ctx.actor.id, thread_id=thread_id
        )
        with idempotency_key(f"{child_id}:record_run_scope"):
            await self._identity.record_run_scope(ctx, child_id, scope)
        await self._insert(
            conn,
            ctx,
            run_id,
            child_id,
            parent,
            # The row stores the input with its defaults filled in (#601).
            req.model_copy(update={"input": agent_input}),
            effect,
            definition=definition,
            summary_only=bool(parent.summary_only),
            max_run_time_s=frozen.limits.max_run_time_s or self._default_run_time_s,
            max_attempts=1,
            engine=(frozen.engine_id, frozen.engine_version),
            long_lived=frozen.long_lived,
            thread_id=thread_id,
            conversation=[turn.model_dump(mode="json") for turn in conversation],
            generation=frozen.release_generation,
        )
        return child_id

    async def _quick_agent(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run_id: str,
        parent: Any,
        req: StartRunRequest,
        effect: Effect,
        graph: Graph,
    ) -> str:
        """A quick agent's child run (P4S-39), pinned by the parent's own frozen version.

        Nothing is read from another module: the definition must name **this** version and one of
        its ``agent.quick`` nodes, and the engine is the version this version pinned for that node.
        A pin that is missing is a refusal, never a reason to start on whatever the release ships.
        """
        definition = req.definition
        node_id = definition.node_id
        if (
            node_id is None
            or definition.id != graph.workflow_id
            or definition.version != graph.version
            or definition.test_snapshot_id != graph.test_snapshot_id
        ):
            raise _refused("run.child_not_pinned")
        node = graph.by_id.get(node_id)
        if node is None or node.kind.slug != "agent.quick":
            raise _refused("run.child_not_pinned")
        engine_version = graph.quick_agent_engines.get(node_id)
        if engine_version is None:
            # A quick node its own version pinned no engine for: no box can be started for it, and
            # choosing one here would be the drift the pin exists to stop.
            raise _refused("run.child_not_pinned", reason="quick_agent_engine_unpinned")
        try:
            quick = QuickAgent.model_validate(node.settings.get("quick_agent"))
        except ValidationError:
            # Publish admits no such version, so this is a frozen graph nobody can run.
            raise _refused("run.child_not_pinned", reason="quick_agent_invalid") from None
        child_id = new_id("run")
        scope = quick_agent_scope(
            definition=definition,
            started_by=ctx.actor.id,
            provider_ids=frozenset({quick.model.provider_id}),
        )
        with idempotency_key(f"{child_id}:record_run_scope"):
            await self._identity.record_run_scope(ctx, child_id, scope)
        await self._insert(
            conn,
            ctx,
            run_id,
            child_id,
            parent,
            req,
            effect,
            definition=definition,
            # An agent run in every lifecycle sense; ``definition_kind`` is what says it is inline.
            run_kind="agent",
            summary_only=bool(parent.summary_only),
            max_run_time_s=self._default_run_time_s,
            max_attempts=1,
            engine=(QUICK_AGENT_ENGINE, engine_version),
            long_lived=False,
            thread_id=None,
            conversation=[],
        )
        return child_id

    async def _workflow(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run_id: str,
        parent: Any,
        req: StartRunRequest,
        effect: Effect,
        graph: Graph,
    ) -> str:
        if self._workflows is None:
            raise _refused("run.definition_not_found", kind="workflow")
        assert req.definition.version is not None
        ref = WorkflowVersionRef(workflow_id=req.definition.id, version=req.definition.version)
        frozen = await self._workflows.get_frozen(ctx, ref)
        child_id = new_id("run")
        definition = DefinitionRef(kind="workflow", id=ref.workflow_id, version=ref.version)
        scope = workflow_scope(frozen, definition=definition, started_by=ctx.actor.id)
        with idempotency_key(f"{child_id}:record_run_scope"):
            await self._identity.record_run_scope(ctx, child_id, scope)
        await self._insert(
            conn,
            ctx,
            run_id,
            child_id,
            parent,
            req,
            effect,
            definition=definition,
            summary_only=bool(parent.summary_only) or frozen.settings.summary_only,
            max_run_time_s=frozen.settings.max_run_time_s or self._default_run_time_s,
            max_attempts=WORKFLOW_MAX_ATTEMPTS,
            engine=(None, None),
            long_lived=False,
            thread_id=None,
            conversation=[],
            generation=frozen.release_generation,
        )
        return child_id

    async def _hand_files(self, ctx: TenantContext, child_id: str, child_input: Any) -> None:
        """The files ``child_input`` names, handed to the child under the parent run's credential
        (oaf-orchestrator#40), before the child's row exists.

        A file the parent may not read is left out and the child still starts: an input can carry
        a reference nobody handed over (a webhook's body, a file deleted since), and the child is
        refused that file when it asks for it. M18 answers for a set as a whole, so a refused set
        is asked again file by file.

        Only the first ``MAX_GRANTED_RUN_FILES`` are asked for: this runs under the parent's row
        lock and the input may be an outsider's, so the calls are bounded."""
        if self._files is None:
            return
        named = [f for f in dict.fromkeys(input_file_ids(child_input)) if _is_file_id(f)]
        if len(named) > MAX_GRANTED_RUN_FILES:
            logger.warning(
                "child input names more files than a run is handed",
                extra={"run": child_id, "files": len(named), "handed": MAX_GRANTED_RUN_FILES},
            )
        file_ids = tuple(named[:MAX_GRANTED_RUN_FILES])
        if not file_ids or await self._hand(ctx, child_id, file_ids) or len(file_ids) == 1:
            return
        for file_id in file_ids:
            await self._hand(ctx, child_id, (file_id,))

    async def _hand(self, ctx: TenantContext, child_id: str, file_ids: tuple[str, ...]) -> bool:
        assert self._files is not None
        try:
            await self._files.grant_run_files(ctx, child_id, file_ids)
        except ApiError as no:
            if no.code not in ("file.not_found", "file.not_uploaded"):
                raise
            if len(file_ids) == 1:
                logger.info("file not handed to child", extra={"run": child_id, "code": no.code})
            return False
        return True

    async def _insert(
        self,
        conn: AsyncConnection,
        ctx: TenantContext,
        run_id: str,
        child_id: str,
        parent: Any,
        req: StartRunRequest,
        effect: Effect,
        *,
        definition: DefinitionRef,
        summary_only: bool,
        max_run_time_s: int,
        max_attempts: int,
        engine: tuple[str | None, str | None],
        long_lived: bool,
        thread_id: str | None,
        conversation: list[dict[str, Any]],
        run_kind: str | None = None,
        generation: str | None = None,
    ) -> None:
        """The queued child, its first events, and the parent's side: ``run.child.started`` and,
        for an awaited child, its ``child`` wait keyed by the frontier's call."""
        await self._hand_files(ctx, child_id, req.input)
        error_workflow = effect.purpose == "error_workflow"
        awaited = req.parent is not None and req.parent.awaited and not error_workflow
        child_uuid = str(to_uuid(child_id, "run"))
        parent_uuid = str(to_uuid(run_id, "run"))
        untrusted = bool(parent.untrusted_input_seen) or req.untrusted_input
        # The error-workflow lineage (G13, depth 1): an error workflow names the run it reports
        # on, and every workflow run below it inherits that name, so no run of its tree starts an
        # error workflow. An agent child starts no workflow, so it carries none.
        lineage = parent_uuid if error_workflow else None
        if not error_workflow and definition.kind == "workflow":
            lineage = None if parent.error_workflow_of is None else str(parent.error_workflow_of)
        # The child's release generation (M09 *Amendments (2026-12-09, OpenAgenticFramework#34)*
        # point 1): its own frozen version's when it has one, else the parent run's -- a quick
        # agent's is the workflow version it came from, which is the parent's. ``None`` only when
        # neither records one, and then it resolves from the descriptor file, as before.
        release_generation = generation or parent.release_generation
        if release_generation is not None:
            await conn.execute(_SHARE_RELEASE_LOCK)
        await conn.execute(
            _INSERT_RUN,
            {
                "id": child_uuid,
                # ``kind`` is the lifecycle kind the table admits ('agent', 'workflow', …) and
                # ``definition_kind`` is what was pinned: the two differ for a quick agent alone,
                # which is an agent run of a workflow's inline definition.
                "run_kind": run_kind or definition.kind,
                "kind": definition.kind,
                "definition_id": definition.id,
                "definition_version": definition.version,
                "test_snapshot_id": definition.test_snapshot_id,
                "node_id": definition.node_id,
                "parent_run_id": parent_uuid,
                # The parent's root, not the parent: a tree has one root.
                "root_run_id": parent.root_run_id,
                "awaited": awaited,
                "started_by_kind": ctx.actor.kind,
                "started_by_id": ctx.actor.id,
                "test": bool(parent.test),
                "summary_only": summary_only,
                "max_run_time_s": max_run_time_s,
                "max_attempts": max_attempts,
                "input": json.dumps(req.input),
                "id_text": child_id,
                "engine_id": engine[0],
                "engine_version": engine[1],
                "untrusted": untrusted,
                "thread_id": thread_id,
                "conversation": json.dumps(conversation),
                # Every child's ceiling is its parent's deadline (itself capped by the parent's own
                # ceiling), so no run of a tree outlives the one above it.
                "parent_deadline": parent.deadline,
                "long_lived": long_lived,
                "error_workflow_of": lineage,
                "release_generation": release_generation,
            },
        )
        await conn.execute(_INSERT_SEQ, {"run": child_uuid})
        queued: dict[str, Any] = {
            "kind": definition.kind,
            "definition": definition.model_dump(mode="json", exclude_none=True),
            "test": bool(parent.test),
            "parent_run_id": run_id,
        }
        events = [RunEventIn(type="run.run.queued", payload=queued)]
        if release_generation is not None:
            events.append(
                RunEventIn(
                    type="run.run.generation_assigned",
                    payload={
                        "run_id": child_id,
                        "release_generation": release_generation,
                        "reason": "created",
                        "source": "frozen",
                    },
                )
            )
        if untrusted:
            source = "parent" if parent.untrusted_input_seen else "run_input"
            events.append(RunEventIn(type=_MARKED_UNTRUSTED, payload={"source": source}))
        await insert_events(conn, ctx.tenant_id, child_id, events, ctx.actor)
        if awaited:
            await conn.execute(
                _INSERT_WAIT,
                {
                    "id": str(to_uuid(new_id("wait"), "wait")),
                    "run": parent_uuid,
                    "child": child_uuid,
                    "key": effect.key,
                },
            )
        started = RunEventIn(
            type="run.child.started",
            payload={"run_id": run_id, "child_run_id": child_id, "awaited": awaited},
        )
        await insert_events(conn, ctx.tenant_id, run_id, [started], ctx.actor)
