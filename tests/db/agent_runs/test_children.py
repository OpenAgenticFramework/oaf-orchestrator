# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Child runs of agent runs (P3-5b) against a real database: the pin, the cascade, and what a run's
credential may read of its children.

The parent's box is played by the test with the parent claim's own run credential, as in
``tests/db/test_children.py``, whose ``tree`` fixture this module reuses.
"""

import pytest
from oaf_kernel.contracts.m06_agents import AgentVersionRef
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, StartRunRequest
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id

from oaf_orchestrator.engine.worker import ActiveRun
from tests.db.test_children import CHILD_ID, PARENT_ID, UNPINNED_ID, Tree
from tests.fakes import frozen_agent


async def _park(tree: Tree, parent: ActiveRun) -> None:
    await tree.kit.worker.drive(parent)
    assert tree.row(parent.run_id, "status", "lease_owner") == ("waiting", None)


async def _test_parent(tree: Tree, snapshot: str) -> ActiveRun:
    """A running **test** run of the parent's draft: its snapshot pins the child."""
    req = StartRunRequest(
        definition=DefinitionRef(kind="agent", id=PARENT_ID, test_snapshot_id=snapshot),
        input={"question": "delegate"},
        test=True,
        idempotency_key=new_id("idm"),
    )
    run = await tree.service.start_run(tree.caller.context(), req)
    return await tree.claim(run.id)


async def test_unpinned_child_refused(tree: Tree) -> None:
    parent = await tree.parent()
    with pytest.raises(ApiError) as unpinned:
        await tree.child(parent, agent=UNPINNED_ID)
    assert (unpinned.value.code, unpinned.value.status) == ("run.child_not_pinned", 403)
    await tree.kit.worker._stop_heartbeat(parent)
    # A test run's pins are its snapshot's: a child the snapshot pins starts, one it does not is
    # refused -- whatever the published version pins.
    tree.kit.agents.freeze(
        "snp_parent",
        frozen_agent().model_copy(
            update={"child_agents": (AgentVersionRef(id=UNPINNED_ID, version=1),)}
        ),
    )
    tested = await _test_parent(tree, "snp_parent")
    with pytest.raises(ApiError) as published_pin:
        await tree.child(tested, key="c-published", agent=CHILD_ID, awaited=False)
    assert published_pin.value.code == "run.child_not_pinned"
    started = await tree.child(tested, key="c-snapshot", agent=UNPINNED_ID, awaited=False)
    assert started.test is True and started.parent_run_id == tested.run_id
    await tree.kit.worker._stop_heartbeat(tested)


async def test_cancelling_parent_cancels_its_awaited_child(tree: Tree) -> None:
    parent = await tree.parent()
    child = await tree.child(parent)
    await _park(tree, parent)
    running = await tree.claim(child.id)
    await tree.kit.service.cancel_run(tree.caller.context(), parent.run_id, "stop")
    assert tree.row(parent.run_id, "status") == ("cancelled",)
    assert await tree.sweep() == 1
    assert tree.row(child.id, "status_reason") == ("cancel_requested",)
    await tree.kit.worker.drive(running)
    assert tree.row(child.id, "status", "status_reason") == ("cancelled", "parent_ended")


async def test_a_run_reads_only_its_own_awaited_children(tree: Tree) -> None:
    """M07: the parent reads its awaited child's outcome with ``getRun``; nothing else."""
    parent = await tree.parent()
    detached = await tree.child(parent, key="c-detached", awaited=False)
    awaited = await tree.child(parent, key="c-awaited")
    seen = await tree.service.get_run(parent.ctx, awaited.id)
    assert (seen.id, seen.parent_run_id, seen.awaited) == (awaited.id, parent.run_id, True)
    # A detached child is started and forgotten, not read.
    with pytest.raises(ApiError) as forgotten:
        await tree.service.get_run(parent.ctx, detached.id)
    assert forgotten.value.code == "auth.forbidden"
    # Another person's run of the tenant, and a run id that names nothing, are refused alike.
    other = await tree.service.start_run(
        tree.caller.context(),
        StartRunRequest(
            definition=DefinitionRef(kind="agent", id=CHILD_ID, version=1),
            input={},
            idempotency_key=new_id("idm"),
        ),
    )
    for run_id in (other.id, new_id("run")):
        with pytest.raises(ApiError) as refused:
            await tree.service.get_run(parent.ctx, run_id)
        assert (refused.value.code, refused.value.status) == ("auth.forbidden", 403)
    await _park(tree, parent)
    # The child cannot read its parent: the link runs one way.
    child = await tree.claim(detached.id)
    with pytest.raises(ApiError) as upward:
        await tree.service.get_run(child.ctx, parent.run_id)
    assert upward.value.code == "auth.forbidden"
    await tree.kit.worker._stop_heartbeat(child)
