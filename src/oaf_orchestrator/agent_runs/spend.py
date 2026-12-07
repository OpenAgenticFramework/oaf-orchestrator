# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Spend across a run tree (P3-5b): an awaited child's cap, and the tree's computed total.

**The child's cap** (ruling P3S-18). Design 6.6 says an awaited child's time and spend count against
its parent, and the broker enforces spend per run (``BoxSpec.max_spend``). So at the child's start
M9 caps the child's limit at what its parent has left:

    parent's remaining = parent's own cap - (parent's recorded spend + every earlier awaited
                         descendant's recorded spend)

and the child runs with ``min(its own version's max_spend, parent's remaining)``, floored at zero. A
parent with no cap leaves the child its own limit (``None`` stays ``None``). The parent's own cap is
its stored ``runs.max_spend``, which is itself capped when the parent is a child, so a grandchild is
bounded by every ancestor above it. Spend comes from M04's ``get_run_spend``, the broker's record
(ADR 0001 rule 7); a run M04 holds no record for has spent nothing. Several concurrent children can
still overshoot the parent by their in-flight calls: accepted by P3S-18.

**The tree total** (oaf-kernel#170's ruling: "``Run`` gets no usage field. The run tree's total is
computed by summing ``M04.get_run_spend`` over the run tree"). Each run's own figure is M04's for
that run alone; the total is computed here on every read and stored nowhere.
"""

from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal

from oaf_kernel.context import TenantContext
from oaf_kernel.errors import ApiError

from oaf_orchestrator.ports import Providers

__all__ = ["RunTreeSpend", "child_max_spend", "spent", "tree_spend"]

#: M04's answer for a run it holds no usage record for: nothing spent, not a failure.
NO_RECORD = "usage.run_not_found"


@dataclass(frozen=True)
class RunTreeSpend:
    """One run's own recorded spend, and the computed total of it and every run below it."""

    run_id: str
    own_cost: Decimal
    own_calls: int
    tree_cost: Decimal
    tree_calls: int
    #: Calls with no known price anywhere in the tree: they add nothing to ``tree_cost``.
    tree_unpriced_calls: int


async def spent(providers: Providers, ctx: TenantContext, run_id: str) -> tuple[Decimal, int, int]:
    """``(total_cost, calls, unpriced_calls)`` M04 recorded for ``run_id`` alone; zeros when it
    recorded nothing. Any other refusal is raised: a cap computed from a read that failed would be
    a guess."""
    try:
        record = await providers.get_run_spend(ctx, run_id)
    except ApiError as exc:
        if exc.code == NO_RECORD:
            return Decimal(0), 0, 0
        raise
    return record.total_cost, record.calls, record.unpriced_calls


async def tree_spend(
    providers: Providers, ctx: TenantContext, run_id: str, descendants: Iterable[str]
) -> RunTreeSpend:
    """``run_id``'s own spend and the sum over it and ``descendants`` (each read once)."""
    own_cost, own_calls, own_unpriced = await spent(providers, ctx, run_id)
    cost, calls, unpriced = own_cost, own_calls, own_unpriced
    for child in sorted(set(descendants) - {run_id}):
        c, n, u = await spent(providers, ctx, child)
        cost, calls, unpriced = cost + c, calls + n, unpriced + u
    return RunTreeSpend(
        run_id=run_id,
        own_cost=own_cost,
        own_calls=own_calls,
        tree_cost=cost,
        tree_calls=calls,
        tree_unpriced_calls=unpriced,
    )


def child_max_spend(
    own: Decimal | None, parent_cap: Decimal | None, parent_spent: Decimal
) -> Decimal | None:
    """The cap an awaited child starts with (module docstring)."""
    if parent_cap is None:
        return own
    remaining = max(Decimal(0), parent_cap - parent_spent)
    return remaining if own is None else min(own, remaining)
