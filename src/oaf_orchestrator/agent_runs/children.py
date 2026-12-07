# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""What a run's own credential may read of another run: only its own awaited children (P3-5b).

M07 *Depends on*: an awaited child is ``startRun`` then ``getRun`` -- the parent waits, is resumed,
and reads its child's outcome, whose output becomes the parent's tool result. So ``getRun`` under a
``run`` credential admits two runs and no others: the credential's own run, and a run whose
``parent_run_id`` is that run **and** that the parent awaited. A detached child is the parent's to
start and forget, not to read; a sibling, a grandchild or any other run of the tenant is refused.

The parent is the credential's own run as the internal adapter resolved it **from the database**
(``ctx.actor.id``), and the child's parent link is the child row's own column, written by the
child's start under the parent's row lock. Nothing in the request names either.

The refusal is the same ``auth.forbidden`` whether or not the run exists, so a box cannot probe the
tenant's run ids by the difference between ``run.not_found`` and a refusal.
"""

from typing import Any

from oaf_kernel.context import TenantContext
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import to_uuid

__all__ = ["is_own_awaited_child", "require_readable_by_run"]


def is_own_awaited_child(ctx: TenantContext, row: Any) -> bool:
    """Whether ``row`` is an awaited child of the run whose credential ``ctx`` is."""
    if ctx.credential != "run" or row is None:
        return False
    own = str(to_uuid(ctx.actor.id, "run"))
    return bool(row.awaited) and row.parent_run_id is not None and str(row.parent_run_id) == own


def require_readable_by_run(ctx: TenantContext, run_id: str, row: Any) -> None:
    """Refuse a ``run`` credential any run but its own and its own awaited children."""
    if ctx.credential != "run" or ctx.actor.id == run_id:
        return
    if not is_own_awaited_child(ctx, row):
        raise ApiError("auth.forbidden", status=403)
