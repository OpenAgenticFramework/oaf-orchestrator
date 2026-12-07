# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Deadlines: the worker's call of A15, ``oaf.enqueue_due_waits()`` (migration 0003d).

A deadline is not a timer in this process. It is a timestamp on the action row, and A15 applies
every one that has passed, each exactly once, whenever it is called -- so an orchestrator that was
down past a deadline applies it on its first call after, and two workers calling at once apply it
once between them (the row is taken ``FOR UPDATE SKIP LOCKED`` and must still be ``open``).

It runs as the worker's login with no tenant credential: the deadlines of every tenant are due on
one clock, and A15's owner reads across tenants for that one purpose and answers a count.
"""

import logging

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.db import joined_or_untenanted

__all__ = ["apply_due_deadlines"]

logger = logging.getLogger("oaf_orchestrator.pending")

_APPLY = text("SELECT oaf.enqueue_due_waits()")


async def apply_due_deadlines(engine: AsyncEngine) -> int:
    """Apply every passed deadline (one batch); how many were applied."""
    async with joined_or_untenanted(engine) as conn:
        applied = int((await conn.execute(_APPLY)).scalar_one())
    if applied:
        logger.info("applied %d pending-action deadline(s)", applied)
    return applied
