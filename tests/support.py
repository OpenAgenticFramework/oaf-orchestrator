# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Contexts and payloads the tests build, with no database behind them."""

import hashlib
import secrets
import uuid

from oaf_kernel.context import Actor, CredentialKind, TenantContext
from oaf_kernel.ids import from_uuid, new_id
from pydantic import SecretStr

__all__ = ["TENANT_A", "TENANT_B", "context", "run_context_for", "sha256"]

TENANT_A = from_uuid(uuid.UUID("11111111-1111-1111-1111-111111111111"), "ten")
TENANT_B = from_uuid(uuid.UUID("22222222-2222-2222-2222-222222222222"), "ten")


def sha256(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def context(
    *,
    tenant_id: str = TENANT_A,
    kind: CredentialKind = "session",
    actor: Actor | None = None,
    credential_hash: str | None = None,
) -> TenantContext:
    """A caller's context. The hash is a fresh random value unless a test needs a known one."""
    return TenantContext(
        tenant_id=tenant_id,
        actor=actor or Actor(kind="user", id=new_id("usr")),
        credential=kind,
        credential_hash=SecretStr(credential_hash or sha256(secrets.token_hex(16))),
        source="ui" if kind == "session" else "api_key",
        request_id=new_id("req"),
    )


def run_context_for(
    run_id: str, *, tenant_id: str = TENANT_A, credential_hash: str | None = None
) -> TenantContext:
    """A run credential's context: the actor **is** the run, which is what makes "its own run
    only" a checkable claim."""
    return TenantContext(
        tenant_id=tenant_id,
        actor=Actor(kind="run", id=run_id),
        credential="run",
        credential_hash=SecretStr(credential_hash or sha256(secrets.token_hex(16))),
        source="system",
        request_id=new_id("req"),
    )
