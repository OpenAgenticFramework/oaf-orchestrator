# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Child runs against a real database: exit check E7, the cascade both ways, and the walls.

Contract M9 section 7's child names and the Task 3b exit check E7 ("a failed or lost child
resolves its parent's wait"). The parent's box is played by the test with the parent claim's own
run credential, as a box calls ``startRun``; A15 (migration 0003e) is the one place a child wait is
settled, so each test calls it where the worker's loop would.
"""

import uuid
from dataclasses import dataclass
from typing import Any

import psycopg
import pytest
from oaf_kernel.contracts.m06_agents import AgentVersionRef
from oaf_kernel.contracts.m09_orchestrator import (
    DefinitionRef,
    ParentLink,
    Run,
    RunEventIn,
    StartRunRequest,
)
from oaf_kernel.errors import ApiError
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.engine.claim import claim_expired_runs
from oaf_orchestrator.engine.worker import ActiveRun
from oaf_orchestrator.pending.deadlines import apply_due_deadlines
from oaf_orchestrator.runs.service import RunService
from tests.db.support import Wiring, start_request, wiring
from tests.dbfixtures import Credential, Rows
from tests.fakes import descriptor, frozen_agent

PARENT_ID = "agt_00000000000000000000000000000002"
CHILD_ID = "agt_00000000000000000000000000000003"
UNPINNED_ID = "agt_00000000000000000000000000000004"
#: A pinned child whose version binds a connection, and one that reaches another provider.
BINDING_ID = "agt_00000000000000000000000000000005"
OTHER_PROVIDER_ID = "agt_00000000000000000000000000000006"
CONNECTION_C = "con_00000000000000000000000000000007"
RESUMABLE = (descriptor(can_resume=True),)


def as_uuid(prefixed: str) -> uuid.UUID:
    return uuid.UUID(prefixed.partition("_")[2])


@pytest.fixture
def links(su: psycopg.Connection) -> Any:
    """M1's authority copy of each tenant's lifecycle state, which A15 reads; removed after."""
    planted: list[uuid.UUID] = []

    def set_state(tenant_id: str, state: str = "active") -> None:
        tenant = as_uuid(tenant_id)
        su.execute(
            "INSERT INTO oaf.tenant_links (tenant_id, state) VALUES (%s, %s) "
            "ON CONFLICT (tenant_id) DO UPDATE SET state = EXCLUDED.state",
            (tenant, state),
        )
        planted.append(tenant)

    yield set_state
    if planted:
        su.execute("DELETE FROM oaf.tenant_links WHERE tenant_id = ANY(%s)", (planted,))


@dataclass
class Tree:
    kit: Wiring
    service: RunService
    caller: Credential
    su: psycopg.Connection
    worker_engine: AsyncEngine

    async def parent(self, key: str = "p-1") -> ActiveRun:
        """A running parent: started by a person, claimed, its box up."""
        req = StartRunRequest(
            definition=DefinitionRef(kind="agent", id=PARENT_ID, version=1),
            input={"question": "delegate"},
            idempotency_key=key,
        )
        run = await self.service.start_run(self.caller.context(), req)
        active = await self.kit.worker.claim_and_start()
        assert active is not None and active.run_id == run.id
        return active

    async def child(
        self,
        parent: ActiveRun,
        *,
        key: str = "c-1",
        awaited: bool = True,
        agent: str = CHILD_ID,
        parent_run_id: str | None = None,
    ) -> Run:
        """The parent's box starts a child with the parent claim's own credential."""
        req = StartRunRequest(
            definition=DefinitionRef(kind="agent", id=agent, version=1),
            input={"task": "sub"},
            idempotency_key=key,
            parent=ParentLink(run_id=parent_run_id or parent.run_id, awaited=awaited),
        )
        return await self.service.start_run(parent.ctx, req)

    async def claim(self, run_id: str) -> ActiveRun:
        active = await self.kit.worker.claim_and_start()
        assert active is not None and active.run_id == run_id, "not the run expected"
        return active

    async def finish(self, active: ActiveRun, how: str = "run.engine.finished") -> None:
        await self.kit.service.append_events(
            active.ctx, active.run_id, active.claim.fencing, [RunEventIn(type=how, payload={})]
        )
        await self.kit.worker.drive(active)

    async def sweep(self) -> int:
        return await apply_due_deadlines(self.worker_engine)

    def row(self, run_id: str, *cols: str) -> tuple[Any, ...]:
        found = self.su.execute(
            f"SELECT {', '.join(cols)} FROM m09_orchestrator.runs WHERE id = %s",
            (as_uuid(run_id),),
        ).fetchone()
        assert found is not None
        return tuple(found)

    def wait(self, parent_id: str) -> tuple[Any, ...] | None:
        found = self.su.execute(
            "SELECT state, outcome FROM m09_orchestrator.waits WHERE run_id = %s",
            (as_uuid(parent_id),),
        ).fetchone()
        return None if found is None else tuple(found)

    def events(self, run_id: str) -> list[tuple[str, dict[str, Any]]]:
        found = self.su.execute(
            "SELECT type, payload FROM m09_orchestrator.run_events WHERE run_id = %s ORDER BY seq",
            (as_uuid(run_id),),
        ).fetchall()
        return [(r[0], r[1]) for r in found]

    def types(self, run_id: str) -> list[str]:
        return [t for t, _ in self.events(run_id)]

    def payload(self, run_id: str, type_: str) -> dict[str, Any]:
        found = [p for t, p in self.events(run_id) if t == type_]
        assert found, f"no {type_} on {run_id}"
        return found[-1]


@pytest.fixture
def tree(
    app_engine: AsyncEngine, worker_engine: AsyncEngine, rows: Rows, mint: str, su, links
) -> Tree:
    caller = rows.credential("session")
    links(caller.tenant_id)
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(
        PARENT_ID,
        1,
        frozen_agent().model_copy(
            update={
                "child_agents": (
                    AgentVersionRef(agent_id=CHILD_ID, version=1),
                    AgentVersionRef(agent_id=BINDING_ID, version=1),
                    AgentVersionRef(agent_id=OTHER_PROVIDER_ID, version=1),
                )
            }
        ),
    )
    kit.agents.publish(CHILD_ID, 1, frozen_agent())
    kit.agents.publish(
        BINDING_ID,
        1,
        frozen_agent().model_copy(update={"bound_connection_ids": frozenset({CONNECTION_C})}),
    )
    base = frozen_agent()
    kit.agents.publish(
        OTHER_PROVIDER_ID,
        1,
        base.model_copy(
            update={
                "model": base.model.model_copy(
                    update={"provider_ids": base.model.provider_ids | {"prv_" + "8" * 32}}
                )
            }
        ),
    )
    kit.agents.publish(UNPINNED_ID, 1, frozen_agent())
    service = RunService(
        engine=app_engine,
        identity=kit.identity,
        agents=kit.agents,
        threads=kit.threads,
        descriptors=RESUMABLE,
    )
    return Tree(kit=kit, service=service, caller=caller, su=su, worker_engine=worker_engine)


async def _park(tree: Tree, parent: ActiveRun) -> None:
    """The parent's lease holder reads ``run.run.waiting`` and parks: the box stops."""
    await tree.kit.worker.drive(parent)
    assert tree.row(parent.run_id, "status", "lease_owner") == ("waiting", None)


# --- an awaited child resolves its parent, however it ends (E7) --------------------------------


async def test_an_awaited_child_puts_its_parent_waiting_without_a_box(tree: Tree) -> None:
    parent = await tree.parent()
    child = await tree.child(parent)
    assert (child.parent_run_id, child.root_run_id, child.awaited) == (
        parent.run_id,
        parent.run_id,
        True,
    )
    assert tree.wait(parent.run_id) == ("open", None)
    assert tree.types(parent.run_id)[-2:] == ["run.child.started", "run.run.waiting"]
    assert tree.payload(parent.run_id, "run.run.waiting")["wait_kind"] == "child"
    await _park(tree, parent)
    assert ("m10", "stop_box", parent.box_id) in tree.kit.log.calls
    c = await tree.claim(child.id)
    await tree.kit.worker._stop_heartbeat(c)


async def test_a_succeeded_child_resumes_its_parent_in_a_fresh_box(tree: Tree) -> None:
    parent = await tree.parent()
    child = await tree.child(parent)
    await _park(tree, parent)
    c = await tree.claim(child.id)
    await tree.finish(c)
    assert tree.row(child.id, "status") == ("succeeded",)
    assert await tree.sweep() == 1
    assert tree.wait(parent.run_id) == ("resolved", "succeeded")
    assert tree.payload(parent.run_id, "run.child.resolved") == {
        "run_id": parent.run_id,
        "child_run_id": child.id,
        "outcome": "succeeded",
    }
    assert tree.row(parent.run_id, "status", "status_reason") == ("queued", "resumed")
    again = await tree.claim(parent.run_id)
    assert again.box_id != parent.box_id
    assert tree.payload(parent.run_id, "run.run.resumed")["wait_kind"] == "child"
    assert await tree.sweep() == 0, "a resolved wait is settled once"
    await tree.kit.worker._stop_heartbeat(again)


@pytest.mark.parametrize("ending", ["lost", "failed", "cancelled", "timed_out"])
async def test_failed_lost_or_timed_out_child_resolves_parent_wait(
    tree: Tree, worker_engine: AsyncEngine, ending: str
) -> None:
    """E7: a child that fails, loses its box past its attempts, is cancelled or times out always
    resolves its parent's wait, with that outcome."""
    parent = await tree.parent()
    child = await tree.child(parent)
    await _park(tree, parent)
    c = await tree.claim(child.id)
    expected = {"lost": "failed", "failed": "failed"}.get(ending, ending)
    if ending == "lost":
        await tree.kit.worker._stop_heartbeat(c)
        tree.su.execute(
            "UPDATE m09_orchestrator.runs SET lease_expires_at = now() - interval '1 second' "
            "WHERE id = %s",
            (as_uuid(child.id),),
        )
        assert [r.outcome for r in await claim_expired_runs(worker_engine)] == ["failed"]
    elif ending == "failed":
        await tree.finish(c, "run.engine.failed")
    elif ending == "cancelled":
        await tree.kit.service.cancel_run(tree.caller.context(), child.id, "enough")
        await tree.kit.worker.drive(c)
    else:
        tree.su.execute(
            "UPDATE m09_orchestrator.runs SET started_at = now() - interval '1 hour' WHERE id = %s",
            (as_uuid(child.id),),
        )
        c.deadline = c.deadline.replace(year=2000)
        await tree.kit.worker.drive(c)
    assert tree.row(child.id, "status") == (expected,)
    assert await tree.sweep() == 1
    assert tree.wait(parent.run_id) == ("resolved", expected)
    assert tree.payload(parent.run_id, "run.child.resolved")["outcome"] == expected
    assert tree.row(parent.run_id, "status") == ("queued",)


async def test_a_child_resolved_while_the_parent_claim_holds_it_waits_for_the_park(
    tree: Tree,
) -> None:
    """The parent's box may still be running: no second claim of the parent until its lease
    holder has stopped the box (0003d ruling 5, applied to a child's resolution)."""
    parent = await tree.parent()
    child = await tree.child(parent)
    c = await tree.claim(child.id)
    await tree.finish(c)
    assert await tree.sweep() == 1
    assert tree.row(parent.run_id, "status", "status_reason") == ("waiting", "resume_requested")
    await tree.kit.worker.drive(parent)  # the park stops the box, then queues the parent
    assert tree.row(parent.run_id, "status", "status_reason") == ("queued", "resumed")


# --- a parent that ends takes its awaited children with it -------------------------------------


async def test_cancel_destroys_box_and_cancels_awaited_children(tree: Tree) -> None:
    """A queued child is ended at once; a running one is asked to stop and its lease holder ends
    it in the run-end order (box first, then the credentials)."""
    parent = await tree.parent()
    running_child = await tree.child(parent, key="c-run")
    await _park(tree, parent)
    rc = await tree.claim(running_child.id)
    await tree.kit.service.cancel_run(tree.caller.context(), parent.run_id, "stop it all")
    assert tree.row(parent.run_id, "status") == ("cancelled",)
    assert await tree.sweep() == 1
    assert tree.wait(parent.run_id) == ("abandoned", None)
    assert tree.row(running_child.id, "status", "status_reason") == (
        "running",
        "cancel_requested",
    )
    tree.kit.log.calls.clear()
    await tree.kit.worker.drive(rc)
    assert tree.row(running_child.id, "status", "status_reason") == ("cancelled", "parent_ended")
    ops = tree.kit.log.operations()
    assert ops.index("stop_box") < ops.index("revoke_run_credential")
    # Its result arrived after the parent moved on: recorded, applied to nothing.
    assert await tree.sweep() == 1
    assert tree.wait(parent.run_id) == ("ignored", "cancelled")
    assert "run.child_result.ignored" in tree.types(parent.run_id)
    assert tree.row(parent.run_id, "status") == ("cancelled",)


async def test_a_queued_child_of_a_cancelled_parent_is_ended_at_once(tree: Tree) -> None:
    parent = await tree.parent()
    child = await tree.child(parent)
    await _park(tree, parent)
    await tree.kit.service.cancel_run(tree.caller.context(), parent.run_id, None)
    assert await tree.sweep() == 1
    assert tree.row(child.id, "status", "status_reason") == ("cancelled", "parent_ended")
    assert tree.types(child.id)[-1] == "run.run.cancelled"
    assert await tree.sweep() == 1  # its result, ignored
    assert tree.wait(parent.run_id) == ("ignored", "cancelled")


async def test_detached_child_survives_parent_cancel(tree: Tree) -> None:
    parent = await tree.parent()
    child = await tree.child(parent, awaited=False)
    assert child.awaited is False
    assert tree.wait(parent.run_id) is None
    assert tree.row(parent.run_id, "status") == ("running",), "a detached child holds nothing"
    await tree.kit.service.cancel_run(tree.caller.context(), parent.run_id, None)
    await tree.kit.worker.drive(parent)
    assert tree.row(parent.run_id, "status") == ("cancelled",)
    assert await tree.sweep() == 0
    assert tree.row(child.id, "status") == ("queued",)


async def test_parent_never_waits_past_its_time_limit(tree: Tree) -> None:
    """A wait does not stop the parent's clock: past its limit it times out, and the child it
    awaited ends ``timed_out`` naming ``parent_limit``."""
    parent = await tree.parent()
    child = await tree.child(parent)
    await _park(tree, parent)
    tree.su.execute(
        "UPDATE m09_orchestrator.runs SET started_at = now() - interval '1 second' "
        "- make_interval(secs => max_run_time_s) WHERE id = %s",
        (as_uuid(parent.run_id),),
    )
    assert await tree.sweep() == 2  # the parent's time-out, then its child
    assert tree.row(parent.run_id, "status", "limit_hit") == ("timed_out", "max_run_time")
    assert tree.row(child.id, "status", "limit_hit") == ("timed_out", "parent_limit")
    assert tree.payload(child.id, "run.run.timed_out")["limit"] == "parent_limit"


async def test_a_running_child_of_a_timed_out_parent_ends_naming_parent_limit(tree: Tree) -> None:
    parent = await tree.parent()
    child = await tree.child(parent)
    await _park(tree, parent)
    c = await tree.claim(child.id)
    tree.su.execute(
        "UPDATE m09_orchestrator.runs SET started_at = now() - interval '1 second' "
        "- make_interval(secs => max_run_time_s) WHERE id = %s",
        (as_uuid(parent.run_id),),
    )
    assert await tree.sweep() == 2
    assert tree.payload(child.id, "run.run.cancel_requested")["limit"] == "parent_limit"
    await tree.kit.worker.drive(c)
    assert tree.row(child.id, "status", "limit_hit") == ("timed_out", "parent_limit")


async def test_late_child_result_is_recorded_and_ignored(tree: Tree) -> None:
    """The parent moved on (cancelled) before the child's result: the result is recorded on the
    parent's stream and resumes nothing."""
    parent = await tree.parent()
    child = await tree.child(parent)
    await _park(tree, parent)
    c = await tree.claim(child.id)
    await tree.finish(c)  # succeeded, not yet swept
    await tree.kit.service.cancel_run(tree.caller.context(), parent.run_id, None)
    assert await tree.sweep() == 1
    assert tree.wait(parent.run_id) == ("ignored", "succeeded")
    assert tree.types(parent.run_id)[-1] == "run.child_result.ignored"
    assert "run.child.resolved" not in tree.types(parent.run_id)
    assert tree.row(parent.run_id, "status") == ("cancelled",)


# --- what a child inherits, and exactly once ----------------------------------------------------


async def test_a_child_inherits_the_parents_flags_and_its_time_counts_against_it(
    tree: Tree,
) -> None:
    parent = await tree.parent()
    tree.su.execute(
        "UPDATE m09_orchestrator.runs SET untrusted_input_seen = true, test = true, "
        "summary_only = true, started_at = now() - make_interval(secs => max_run_time_s - 30) "
        "WHERE id = %s",
        (as_uuid(parent.run_id),),
    )
    child = await tree.child(parent, awaited=False)
    flags = tree.row(child.id, "untrusted_input_seen", "test", "summary_only")
    assert flags == (True, True, True)
    # Its ceiling is the parent's absolute deadline, stored at the start.
    same = tree.su.execute(
        "SELECT c.parent_deadline = p.started_at + p.max_run_time_s * interval '1 second' "
        "FROM m09_orchestrator.runs c JOIN m09_orchestrator.runs p ON p.id = c.parent_run_id "
        "WHERE c.id = %s",
        (as_uuid(child.id),),
    ).fetchone()
    assert same == (True,), "the child's ceiling is its parent's deadline"
    assert "run.input.marked_untrusted" in tree.types(child.id)
    assert tree.row(child.id, "tenant_id") == tree.row(parent.run_id, "tenant_id")
    await tree.kit.worker._stop_heartbeat(parent)


async def test_child_creation_is_exactly_once_across_retries_and_reclaims(tree: Tree) -> None:
    parent = await tree.parent()
    first = await tree.child(parent, key="once")
    assert (await tree.child(parent, key="once")).id == first.id  # the box retried
    await _park(tree, parent)
    c = await tree.claim(first.id)
    await tree.finish(c)
    await tree.sweep()
    again = await tree.claim(parent.run_id)  # a new claim, a new credential
    replay = await tree.child(again, key="once")
    assert replay.id == first.id
    count = tree.su.execute(
        "SELECT count(*) FROM m09_orchestrator.runs WHERE parent_run_id = %s",
        (as_uuid(parent.run_id),),
    ).fetchone()
    assert count == (1,)
    # A key older than the person-caller window still names the child: a run's keys do not expire.
    tree.su.execute(
        "UPDATE m09_orchestrator.run_idempotency SET created_at = now() - interval '3 days'"
    )
    assert (await tree.child(again, key="once")).id == first.id
    await tree.kit.worker._stop_heartbeat(again)


# --- the walls ----------------------------------------------------------------------------------


async def test_run_token_may_start_only_pinned_children(tree: Tree) -> None:
    parent = await tree.parent()
    with pytest.raises(ApiError) as unpinned:
        await tree.child(parent, agent=UNPINNED_ID)
    assert (unpinned.value.code, unpinned.value.status) == ("run.child_not_pinned", 403)
    # M1 is asked too, against the parent's recorded scope; its refusal stops the start.
    tree.kit.identity.refuse_targets.add(CHILD_ID)
    with pytest.raises(ApiError) as m1:
        await tree.child(parent, key="c-m1")
    assert m1.value.code == "auth.forbidden"
    assert ("agent.run", "agent", CHILD_ID) in tree.kit.identity.targets
    tree.kit.identity.refuse_targets.clear()
    with pytest.raises(ApiError) as version:
        req = StartRunRequest(
            definition=DefinitionRef(kind="agent", id=CHILD_ID, version=2),
            input={},
            idempotency_key="c-v2",
        )
        await tree.service.start_run(parent.ctx, req)
    assert version.value.code == "run.child_not_pinned"
    count = tree.su.execute(
        "SELECT count(*) FROM m09_orchestrator.runs WHERE parent_run_id = %s",
        (as_uuid(parent.run_id),),
    ).fetchone()
    assert count == (0,)
    assert tree.row(parent.run_id, "status") == ("running",)
    await tree.kit.worker._stop_heartbeat(parent)


async def test_a_child_is_only_ever_its_own_parents(tree: Tree, rows: Rows) -> None:
    """A run names no other run as the parent; a person attaches no run to a parent; a start
    with no key is refused (nothing would make it exactly once)."""
    parent = await tree.parent("p-a")
    with pytest.raises(ApiError) as other:
        await tree.child(parent, parent_run_id=f"run_{uuid.uuid4().hex}")
    assert other.value.code == "auth.forbidden"
    with pytest.raises(ApiError) as person:
        req = StartRunRequest(
            definition=DefinitionRef(kind="agent", id=CHILD_ID, version=1),
            input={},
            idempotency_key="pp",
            parent=ParentLink(run_id=parent.run_id, awaited=True),
        )
        await tree.service.start_run(tree.caller.context(), req)
    assert person.value.code == "auth.forbidden"
    with pytest.raises(ApiError) as keyless:
        await tree.child(parent, key="auto.0123456789abcdef0123456789abcdef")
    assert keyless.value.code == "request.validation"
    await tree.kit.worker._stop_heartbeat(parent)


async def test_one_awaited_child_at_a_time_and_only_from_a_running_parent(tree: Tree) -> None:
    parent = await tree.parent()
    await tree.child(parent)
    with pytest.raises(ApiError) as second:
        await tree.child(parent, key="c-2")
    assert (second.value.code, second.value.details.get("reason")) == (
        "auth.forbidden",
        "parent_not_running",
    )
    await _park(tree, parent)


async def test_a_suspended_tenants_child_waits_stay_unsettled(tree: Tree, links: Any) -> None:
    """A15 settles nothing for a tenant that is not active: its waiting runs cannot resume."""
    parent = await tree.parent()
    child = await tree.child(parent)
    await _park(tree, parent)
    c = await tree.claim(child.id)
    await tree.finish(c)
    links(tree.caller.tenant_id, "suspended")
    assert await tree.sweep() == 0
    assert tree.wait(parent.run_id) == ("open", None)
    links(tree.caller.tenant_id, "active")
    assert await tree.sweep() == 1


async def test_a_child_needing_what_its_parent_lacks_is_refused(tree: Tree) -> None:
    """Review round 1: the parent binds no connection C and reaches one provider; a pinned child
    whose version binds C, or reaches another provider, is refused before anything is recorded."""
    parent = await tree.parent()
    scopes = tree.kit.log.operations().count("record_run_scope")
    for agent, key in ((BINDING_ID, "c-bind"), (OTHER_PROVIDER_ID, "c-prv")):
        with pytest.raises(ApiError) as refused:
            await tree.child(parent, key=key, agent=agent)
        assert (refused.value.code, refused.value.details.get("reason")) == (
            "run.child_not_pinned",
            "scope_exceeds_parent",
        )
    assert tree.kit.log.operations().count("record_run_scope") == scopes
    count = tree.su.execute(
        "SELECT count(*) FROM m09_orchestrator.runs WHERE parent_run_id = %s",
        (as_uuid(parent.run_id),),
    ).fetchone()
    assert count == (0,)
    await tree.kit.worker._stop_heartbeat(parent)


def _past_parent_deadline(tree: Tree, child_id: str) -> None:
    tree.su.execute(
        "UPDATE m09_orchestrator.runs "
        "SET parent_deadline = clock_timestamp() - interval '1 second' WHERE id = %s",
        (as_uuid(child_id),),
    )


async def test_a_child_queued_past_its_parents_deadline_ends_without_starting(tree: Tree) -> None:
    """Review round 1: a child's clock starts at its claim, but its ceiling is the parent's
    absolute deadline. Queued past it, a detached child is ended ``parent_limit`` by A15 and no
    box is ever started for it."""
    parent = await tree.parent()
    child = await tree.child(parent, awaited=False)
    _past_parent_deadline(tree, child.id)
    assert await tree.sweep() == 1
    assert tree.row(child.id, "status", "limit_hit") == ("timed_out", "parent_limit")
    assert ("m10", "start_box", child.id) not in tree.kit.log.calls
    await tree.kit.worker._stop_heartbeat(parent)


async def test_a_child_claimed_past_its_parents_deadline_starts_no_box(tree: Tree) -> None:
    """The same ceiling at the claim, before A15 has run: the run ends through the run-end order
    without a box."""
    parent = await tree.parent()
    child = await tree.child(parent, awaited=False)
    _past_parent_deadline(tree, child.id)
    c = await tree.claim(child.id)
    assert c.box_id is None
    await tree.kit.worker.drive(c)
    assert tree.row(child.id, "status", "limit_hit") == ("timed_out", "parent_limit")
    assert ("m10", "start_box", child.id) not in tree.kit.log.calls
    assert tree.payload(child.id, "run.run.timed_out")["limit"] == "parent_limit"
    await tree.kit.worker._stop_heartbeat(parent)


async def test_a_running_detached_child_is_stopped_at_its_parents_deadline(tree: Tree) -> None:
    parent = await tree.parent()
    child = await tree.child(parent, awaited=False)
    c = await tree.claim(child.id)
    assert c.box_id is not None
    _past_parent_deadline(tree, child.id)
    assert await tree.sweep() == 1
    assert tree.payload(child.id, "run.run.cancel_requested")["limit"] == "parent_limit"
    await tree.kit.worker.drive(c)
    assert tree.row(child.id, "status", "limit_hit") == ("timed_out", "parent_limit")
    await tree.kit.worker._stop_heartbeat(parent)


async def test_a_child_start_from_a_superseded_claim_is_refused(tree: Tree) -> None:
    """Review round 2: the start was authenticated under the parent's claim, then waited on the
    parent's row while the run was claimed again -- which revokes that claim's credential (A13).
    Under the lock the credential is read again, live or not: refused, and no child exists."""
    import asyncio

    from tests.dbfixtures import _require_database

    parent = await tree.parent()
    url, _ = _require_database()
    holder = psycopg.connect(url)  # the reclaim's transaction, holding the parent's row
    try:
        holder.execute(
            "SELECT 1 FROM m09_orchestrator.runs WHERE id = %s FOR UPDATE",
            (as_uuid(parent.run_id),),
        )
        start = asyncio.create_task(tree.child(parent, awaited=False))
        await asyncio.sleep(0.5)
        assert not start.done(), "the start did not wait on the parent's row"
        holder.execute(
            "UPDATE oaf.credentials SET revoked = true WHERE hash = %s",
            (parent.claim.run_token_hash.get_secret_value(),),
        )
        holder.commit()
        with pytest.raises(ApiError) as refused:
            await start
        assert (refused.value.code, refused.value.status) == ("auth.unauthenticated", 401)
    finally:
        holder.close()
    count = tree.su.execute(
        "SELECT count(*) FROM m09_orchestrator.runs WHERE parent_run_id = %s",
        (as_uuid(parent.run_id),),
    ).fetchone()
    assert count == (0,)
    await tree.kit.worker._stop_heartbeat(parent)


def test_start_request_helper_still_builds_a_root_start() -> None:
    """The helper the other database tests use names no parent."""
    assert start_request().parent is None
