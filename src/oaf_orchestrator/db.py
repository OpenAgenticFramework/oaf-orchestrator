# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Joining the transaction the internal adapter already opened, or opening one.

The adapter (``mount_internal``) opens the call's transaction, resolves the caller's context,
binds it and publishes the connection before the handler runs. A handler that opened a *second*
transaction would take another connection from the pool, commit separately from the idempotency
record the adapter writes, and -- on the untenanted path -- be refused outright, because
``no_tenant_transaction`` will not open while a credential is bound.

So the service joins what is published, and opens its own only when nothing is. Both doors check
that what is published is for the caller they were handed, as M13's audit does for the same
reason: a published connection with no bound credential, or one bound to another credential, is a
refusal and never a quiet read that returns an empty page.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from oaf_kernel.context import TenantContext
from oaf_kernel.db import current_tenant_context, no_tenant_transaction, scoped_transaction
from oaf_kernel.errors import ApiError
from oaf_kernel.internal import current_connection
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

__all__ = ["joined_or_new", "joined_or_untenanted"]


@asynccontextmanager
async def joined_or_new(engine: AsyncEngine, ctx: TenantContext) -> AsyncIterator[AsyncConnection]:
    """The caller's transaction: the published one when it is theirs, else a fresh scoped one."""
    published = current_connection.get()
    if published is None:
        async with scoped_transaction(engine, ctx) as conn:
            yield conn
        return
    bound = current_tenant_context.get()
    if (
        bound is None
        or bound.tenant_id != ctx.tenant_id
        or bound.credential_hash.get_secret_value() != ctx.credential_hash.get_secret_value()
    ):
        # The connection on this call is scoped to somebody else, or to nobody. Reading a tenant's
        # runs on it would not cross the wall -- it would answer "this tenant has no runs", which
        # is worse than an error because it looks like an answer.
        raise ApiError("platform.internal", status=500)
    yield published


@asynccontextmanager
async def joined_or_untenanted(engine: AsyncEngine) -> AsyncIterator[AsyncConnection]:
    """The transaction of a call that carries no credential (ADR 0020 point 4).

    A published connection is joined only when nothing is bound to the call: the untenanted path
    is the only one the adapter publishes without binding, so a bound credential means this is a
    tenant call and the caller asked for the wrong door.
    """
    published = current_connection.get()
    if published is not None and current_tenant_context.get() is None:
        yield published
        return
    async with no_tenant_transaction(engine) as conn:
        yield conn
