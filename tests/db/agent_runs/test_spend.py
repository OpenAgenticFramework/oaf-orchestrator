# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Spend across a run tree (P3-5b) against a real database: an awaited child's cap (P3S-18) and the
tree's computed total (oaf-kernel#170's ruling).

M04's records are the fake's ``spend`` map, set per run as the broker would have recorded them. The
parent's box is played by the test with the parent claim's own credential, as in
``tests/db/test_children.py``, whose ``tree`` fixture this module reuses with M04 wired in.
"""

import dataclasses
from decimal import Decimal

import pytest
from oaf_kernel.errors import ApiError

from oaf_orchestrator.runs.service import RunService
from tests.db.test_children import CHILD_ID, PARENT_ID, RESUMABLE, Tree
from tests.fakes import frozen_agent


def _with_m04(tree: Tree, *, parent_cap: str | None, child_cap: str | None) -> Tree:
    """The tree with M04 wired into its service, and the two versions' spend limits set."""
    child_agents = tree.kit.agents.versions[(PARENT_ID, 1)].child_agents
    parent = frozen_agent()
    tree.kit.agents.publish(
        PARENT_ID,
        1,
        parent.model_copy(
            update={
                "child_agents": child_agents,
                "limits": parent.limits.model_copy(
                    update={"max_spend": None if parent_cap is None else Decimal(parent_cap)}
                ),
            }
        ),
    )
    child = frozen_agent()
    tree.kit.agents.publish(
        CHILD_ID,
        1,
        child.model_copy(
            update={
                "limits": child.limits.model_copy(
                    update={"max_spend": None if child_cap is None else Decimal(child_cap)}
                )
            }
        ),
    )
    service = RunService(
        engine=tree.service._engine,
        identity=tree.kit.identity,
        agents=tree.kit.agents,
        threads=tree.kit.threads,
        descriptors=RESUMABLE,
        providers=tree.kit.providers,
    )
    return dataclasses.replace(tree, service=service)


def _stored_cap(tree: Tree, run_id: str) -> Decimal | None:
    (cap,) = tree.row(run_id, "max_spend")
    return None if cap is None else Decimal(cap)


async def test_an_awaited_child_is_capped_at_its_parents_remaining_spend(tree: Tree) -> None:
    tree = _with_m04(tree, parent_cap="10", child_cap="5")
    parent = await tree.parent()
    # The root keeps its version's own limit, and its box is started with it.
    assert _stored_cap(tree, parent.run_id) == Decimal(10)
    assert tree.kit.runner.specs[-1].max_spend == Decimal(10)

    tree.kit.providers.spend[parent.run_id] = (Decimal(7), 3)
    # A detached child is not the parent's to pay for: it keeps its own limit.
    detached = await tree.child(parent, key="c-detached", awaited=False)
    assert _stored_cap(tree, detached.id) == Decimal(5)
    child = await tree.child(parent, key="c-capped")
    # Its own 5 capped at the parent's 10 - 7 = 3 left.
    assert _stored_cap(tree, child.id) == Decimal(3)
    await tree.kit.worker.drive(parent)  # the parent parks while it waits
    # The detached child was queued first, so it is claimed first.
    await tree.kit.worker._stop_heartbeat(await tree.claim(detached.id))
    assert tree.kit.runner.specs[-1].max_spend == Decimal(5)
    claimed = await tree.claim(child.id)
    assert tree.kit.runner.specs[-1].run_id == child.id
    assert tree.kit.runner.specs[-1].max_spend == Decimal(3)
    await tree.kit.worker._stop_heartbeat(claimed)


async def test_earlier_awaited_children_count_against_the_parent(tree: Tree) -> None:
    tree = _with_m04(tree, parent_cap="10", child_cap=None)
    parent = await tree.parent()
    tree.kit.providers.spend[parent.run_id] = (Decimal(2), 1)
    first = await tree.child(parent, key="c-first")
    # An uncapped child under a capped parent gets exactly what the parent has left.
    assert _stored_cap(tree, first.id) == Decimal(8)
    tree.kit.providers.spend[first.id] = (Decimal(5), 4)
    await tree.kit.worker.drive(parent)
    child_run = await tree.claim(first.id)
    await tree.finish(child_run)
    await tree.sweep()
    resumed = await tree.claim(parent.run_id)
    second = await tree.child(resumed, key="c-second")
    # 10 - (2 parent + 5 first awaited child) = 3.
    assert _stored_cap(tree, second.id) == Decimal(3)
    await tree.kit.worker._stop_heartbeat(resumed)


async def test_a_capped_parents_child_without_m04_is_refused(tree: Tree) -> None:
    tree = _with_m04(tree, parent_cap="10", child_cap="5")
    tree = dataclasses.replace(
        tree,
        service=RunService(
            engine=tree.service._engine,
            identity=tree.kit.identity,
            agents=tree.kit.agents,
            threads=tree.kit.threads,
            descriptors=RESUMABLE,
        ),
    )
    parent = await tree.parent()
    with pytest.raises(ApiError) as refused:
        await tree.child(parent, key="c-blind")
    assert (refused.value.code, refused.value.status) == ("platform.unavailable", 503)
    await tree.kit.worker._stop_heartbeat(parent)


async def test_each_run_records_only_its_own_usage_and_tree_total_is_computed(tree: Tree) -> None:
    tree = _with_m04(tree, parent_cap=None, child_cap=None)
    parent = await tree.parent()
    # The detached one first: an awaited start puts the parent waiting, which starts no child.
    detached = await tree.child(parent, key="c-detached", awaited=False)
    awaited = await tree.child(parent, key="c-awaited")
    tree.kit.providers.spend.update(
        {
            parent.run_id: (Decimal("1.25"), 2),
            awaited.id: (Decimal("0.50"), 1),
            detached.id: (Decimal("2"), 3),
        }
    )
    person = tree.caller.context()

    total = await tree.service.run_tree_spend(person, parent.run_id)
    assert (total.own_cost, total.own_calls) == (Decimal("1.25"), 2)
    assert (total.tree_cost, total.tree_calls) == (Decimal("3.75"), 6)
    # A child's own figure is its own, and its tree is itself.
    of_child = await tree.service.run_tree_spend(person, awaited.id)
    assert (of_child.own_cost, of_child.tree_cost) == (Decimal("0.50"), Decimal("0.50"))
    # A run M04 has no record for has spent nothing; it is not an error.
    del tree.kit.providers.spend[detached.id]
    assert (await tree.service.run_tree_spend(person, parent.run_id)).tree_cost == Decimal("1.75")
    # No row stores a usage figure: the total is computed on every read.
    columns = {
        r[0]
        for r in tree.su.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'm09_orchestrator' AND table_name = 'runs'"
        ).fetchall()
    }
    assert not {c for c in columns if "cost" in c or "usage" in c or "total" in c}
    # Whoever may not read the run may not read its spend: another run's credential is refused.
    with pytest.raises(ApiError) as hidden:
        await tree.service.run_tree_spend(parent.ctx, detached.id)
    assert hidden.value.code == "auth.forbidden"
    await tree.kit.worker._stop_heartbeat(parent)


def test_the_cap_is_the_smaller_of_the_two_and_never_negative() -> None:
    from oaf_orchestrator.agent_runs.spend import child_max_spend

    assert child_max_spend(Decimal(5), Decimal(10), Decimal(7)) == Decimal(3)
    assert child_max_spend(Decimal(2), Decimal(10), Decimal(7)) == Decimal(2)
    assert child_max_spend(None, Decimal(10), Decimal(7)) == Decimal(3)
    assert child_max_spend(Decimal(5), None, Decimal(70)) == Decimal(5)
    assert child_max_spend(None, None, Decimal(70)) is None
    # Spent past the parent's cap: nothing left, never a negative limit.
    assert child_max_spend(Decimal(5), Decimal(10), Decimal(12)) == Decimal(0)
