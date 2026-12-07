# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Who is calling, for M9's two doors (ADR 0020, ruling R11).

Both the internal listener and the public run API are reached **only** through ``oaf-api``'s
gateway, with the gateway's own service token and the caller's credential hash forwarded. So
neither door authenticates a person: the gateway did that, and this module turns what it forwarded
into the ``TenantContext`` the service works with.

**The actor comes from the database, never from the request.** The scope is set from the forwarded
hash first; then ``oaf.current_subject()`` and ``oaf.current_credential_id()`` say who that hash
is, inside the transaction scoped to it. A dead, expired or foreign credential has already been
refused by then -- ``scope_transaction`` raises ``auth.unauthenticated`` when the database does not
know the hash for that tenant -- so there is no path here that invents an actor for a credential
nobody vouched for.

A ``run`` credential's subject **is the run**, which is what makes "this credential may read only
its own run" checkable: the service compares the run asked for against this actor's id.
"""

import logging
from collections.abc import AsyncIterator
from contextlib import ExitStack, asynccontextmanager
from typing import cast, get_args

from fastapi import Request
from oaf_kernel.context import Actor, CredentialKind, TenantContext
from oaf_kernel.db import bind_credential, scope_transaction
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import from_uuid, new_id
from oaf_kernel.internal import ForwardedCall, current_connection
from oaf_kernel.internal.http import internal_masking_filter
from oaf_kernel.internal.identity import (
    AUTHORIZATION,
    ON_BEHALF_OF,
    SOURCE,
    ServiceLookupError,
    check_sizes,
    parse_on_behalf_of,
    parse_service_token,
    parse_source,
    secrets_in,
    single,
    verify_service_token,
)
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

logger = logging.getLogger("oaf_orchestrator.forwarded")

#: The one caller either door admits (ruling R11): the gateway, as ``oaf.service_identities``
#: names it.
GATEWAY_SERVICE = "api"

#: Every credential kind the kernel names. Read from it, so a kind added there is admitted here
#: for narrowing rather than silently refused by a copy of the list that nobody updated.
_KINDS: frozenset[str] = frozenset(get_args(CredentialKind))

_SUBJECT = text("SELECT oaf.current_subject()")
_CREDENTIAL_ID = text("SELECT oaf.current_credential_id()")

__all__ = ["GATEWAY_SERVICE", "forwarded_context", "gateway_call"]


async def forwarded_context(conn: AsyncConnection, forwarded: ForwardedCall) -> TenantContext:
    """The ``TenantContext`` of a forwarded credential, read from the database.

    Runs inside the scoped transaction, after the kind check. The forwarded hash is carried in the
    context only -- request-scoped, never logged -- because every door the context reaches needs to
    name it, and ``SecretStr`` keeps it out of reprs and dumps.
    """
    if forwarded.kind in ("session", "approval_link"):
        # An ``approval_link``'s subject is its recipient (R16): the person who answers through
        # it. Only the routes that admit a link reach here with one (``gateway_call``).
        subject = (await conn.execute(_SUBJECT)).scalar_one()
        if subject is None:
            raise ApiError("auth.unauthenticated", status=401)
        actor = Actor(kind="user", id=from_uuid(subject, "usr"))
    elif forwarded.kind == "run":
        # A run credential's subject is its run. This is the value the service's "own run only"
        # check compares against, so it must come from here and not from a path parameter.
        subject = (await conn.execute(_SUBJECT)).scalar_one()
        if subject is None:
            raise ApiError("auth.unauthenticated", status=401)
        actor = Actor(kind="run", id=from_uuid(subject, "run"))
    elif forwarded.kind == "api_key":
        credential = (await conn.execute(_CREDENTIAL_ID)).scalar_one()
        if credential is None:
            raise ApiError("auth.unauthenticated", status=401)
        actor = Actor(kind="api_key", id=from_uuid(credential, "key"))
    elif forwarded.kind == "job":
        # A firing's bound job credential (M11's triggered starts, oaf-orchestrator#48), the one
        # kind the internal declaration admits on them and on nothing else. Named as M01's own
        # resolver names it: the job its subject records, else the credential itself.
        subject = (await conn.execute(_SUBJECT)).scalar_one()
        if subject is not None:
            actor = Actor(kind="job", id=from_uuid(subject, "job"))
        else:
            credential = (await conn.execute(_CREDENTIAL_ID)).scalar_one()
            if credential is None:
                raise ApiError("auth.unauthenticated", status=401)
            actor = Actor(kind="job", id=from_uuid(credential, "cred"))
    else:
        # Every other kind, including ``delegation``, which the declaration admits on
        # ``start_run`` for phase 5's installations (P5-10) and which has no actor M9 can name
        # honestly today. An actor is written into every event a credential causes, so a guessed
        # one is a wrong audit of a real action -- refusing is the smaller fault and it is visible.
        raise ApiError("auth.credential_kind_not_accepted", status=403)
    return TenantContext(
        tenant_id=forwarded.tenant_id,
        actor=actor,
        credential=forwarded.kind,
        credential_hash=forwarded.credential_hash,
        source=forwarded.source,
        request_id=new_id("req"),
    )


@asynccontextmanager
async def gateway_call(
    request: Request, engine: AsyncEngine, *, admits_approval_link: bool = False
) -> AsyncIterator[tuple[AsyncConnection, TenantContext]]:
    """The public run API's door: verify the gateway, scope the transaction, resolve the caller.

    The same three steps the internal adapter takes, in the same order, because the public routes
    are forwarded the same way (ruling R11) and a second way of deciding who is calling is a
    second way of getting it wrong. The connection is published while the body runs, so the
    service joins this transaction instead of opening another.

    Every secret in the headers is held by the masking filter for the whole call, so a handler
    that outlives the filter's own time-to-live -- and the error handling after it -- still cannot
    log the value.

    ``admits_approval_link``: the route is one of the three a chat or email link may call
    (``getPendingAction``, ``approvePendingAction``, ``rejectPendingAction``; R16). Every other
    route refuses the kind at the door, so no service has to remember to.
    """
    headers = request.headers
    with ExitStack() as held:
        for value in secrets_in(headers):
            held.enter_context(internal_masking_filter.hold(value))
        check_sizes(headers)
        token = parse_service_token(single(headers, AUTHORIZATION, authentication=True))
        try:
            service = await verify_service_token(engine, token)
        except ServiceLookupError as exc:
            logger.warning("service token lookup failed: %s", type(exc).__name__)
            raise ApiError("platform.unavailable", status=503) from None
        if service != GATEWAY_SERVICE:
            raise ApiError("auth.forbidden", status=403)
        behalf = single(headers, ON_BEHALF_OF)
        if behalf is None:
            # Every public run operation acts for somebody; none is installation scope.
            raise ApiError("auth.unauthenticated", status=401)
        credential_hash, tenant = parse_on_behalf_of(behalf)
        source = parse_source(single(headers, SOURCE))
        secret = SecretStr(credential_hash)
        with ExitStack() as bound:
            async with scope_transaction(engine, secret, tenant) as (conn, raw_kind):
                # The database said which kind the hash is, as a string. Narrowed against the
                # kernel's own list rather than cast: a kind the kernel does not name is a
                # credential this process has no rules for, and guessing one would be worse than
                # refusing.
                if raw_kind == "approval_link" and not admits_approval_link:
                    raise ApiError("auth.credential_kind_not_accepted", status=403)
                if raw_kind not in _KINDS or raw_kind == "job":
                    # ``job`` too: no public run route admits one (contract M9 section 3), and a
                    # firing's credential reaches M9 only through the internal triggered starts.
                    raise ApiError("auth.credential_kind_not_accepted", status=403)
                kind = cast(CredentialKind, raw_kind)
                forwarded = ForwardedCall(secret, tenant, kind, service, source)
                ctx = await forwarded_context(conn, forwarded)
                bound.enter_context(bind_credential(ctx))
                published = current_connection.set(conn)
                try:
                    yield conn, ctx
                finally:
                    current_connection.reset(published)
