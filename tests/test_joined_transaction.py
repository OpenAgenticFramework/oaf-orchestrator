# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Joining the adapter's transaction, and refusing to join somebody else's.

``oaf_orchestrator.db`` is four lines of plumbing with one dangerous case in it. The internal
adapter publishes the call's connection and binds the caller's credential to the call; the service
joins that connection instead of opening a second one. If what is published is scoped to **another**
credential, or to none, joining it does not cross the tenant wall -- ``oaf.current_tenant()`` is
somebody else's or NULL, so the policy matches no row -- it does something worse: it answers "this
tenant has no runs", which reads as an answer.

So that case is a refusal, and this is the test for it. No database: the published connection is a
sentinel, and the point is which branch is taken.
"""

from typing import cast

import pytest
from oaf_kernel.db import bind_credential
from oaf_kernel.errors import ApiError
from oaf_kernel.internal import current_connection
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from oaf_orchestrator.db import joined_or_new, joined_or_untenanted
from tests.support import TENANT_A, TENANT_B, context, sha256

SENTINEL = cast(AsyncConnection, object())
NO_ENGINE = cast(AsyncEngine, None)


async def test_a_published_connection_bound_to_the_caller_is_joined() -> None:
    ctx = context(credential_hash=sha256("one"))
    token = current_connection.set(SENTINEL)
    try:
        with bind_credential(ctx):
            async with joined_or_new(NO_ENGINE, ctx) as conn:
                assert conn is SENTINEL
    finally:
        current_connection.reset(token)


async def test_a_published_connection_bound_to_another_tenant_is_refused() -> None:
    mine = context(tenant_id=TENANT_A, credential_hash=sha256("one"))
    theirs = context(tenant_id=TENANT_B, credential_hash=sha256("two"))
    token = current_connection.set(SENTINEL)
    try:
        with bind_credential(theirs):
            with pytest.raises(ApiError) as raised:
                async with joined_or_new(NO_ENGINE, mine):
                    pass
    finally:
        current_connection.reset(token)
    assert (raised.value.code, raised.value.status) == ("platform.internal", 500)


async def test_a_published_connection_bound_to_another_credential_is_refused() -> None:
    """Same tenant, different credential: the hash is compared, not only the tenant.

    Two credentials of one tenant are not interchangeable -- a run credential is narrowed to its
    own run -- so joining a transaction opened for one while acting for the other would run a
    statement under the wrong caller.
    """
    mine = context(tenant_id=TENANT_A, credential_hash=sha256("one"))
    other = context(tenant_id=TENANT_A, credential_hash=sha256("two"))
    token = current_connection.set(SENTINEL)
    try:
        with bind_credential(other):
            with pytest.raises(ApiError):
                async with joined_or_new(NO_ENGINE, mine):
                    pass
    finally:
        current_connection.reset(token)


async def test_a_published_connection_with_nothing_bound_is_refused_for_a_tenant_read() -> None:
    """The untenanted path publishes a connection and binds nothing; a tenant read must not join
    it, because ``oaf.current_tenant()`` is NULL there and every page comes back empty."""
    ctx = context(credential_hash=sha256("one"))
    token = current_connection.set(SENTINEL)
    try:
        with pytest.raises(ApiError):
            async with joined_or_new(NO_ENGINE, ctx):
                pass
    finally:
        current_connection.reset(token)


async def test_the_untenanted_door_joins_only_when_nothing_is_bound() -> None:
    """``claim_is_current``'s door. A bound credential means this is a tenant call."""
    token = current_connection.set(SENTINEL)
    try:
        async with joined_or_untenanted(NO_ENGINE) as conn:
            assert conn is SENTINEL
        # With a credential bound, it must not join: it falls through to opening its own, which
        # the kernel refuses while a credential is bound. ``NO_ENGINE`` makes that attempt an
        # AttributeError rather than a silent join, which is the distinction being tested.
        with bind_credential(context()):
            with pytest.raises((AttributeError, RuntimeError, TypeError)):
                async with joined_or_untenanted(NO_ENGINE):
                    pass
    finally:
        current_connection.reset(token)
