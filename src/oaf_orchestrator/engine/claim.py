# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The claim, its lease and the lease reaper: the Python side of A12, A74 and A21.

Thin on purpose. Everything that must be atomic -- picking a run, raising its fencing generation,
taking the lease, minting the credential and writing ``run.run.starting`` -- happens inside the
definers (``migrations/versions/0002_run_engine_definers.py``), in one transaction. What is left
here is calling them and turning the row they return into values the worker can use.

**The claim's transaction carries no credential.** A worker asks for *any* tenant's oldest queued
run, so there is nothing to scope the transaction to; ``no_tenant_transaction`` is the door for
exactly that (ADR 0020 point 4), and it refuses to open while a credential is bound, which stops a
worker already driving one run from claiming another inside that run's scope.

**The run token is a secret from the moment it is read.** It arrives as a column value, is wrapped
in ``SecretStr`` here, and is never logged, returned by an API or put in an error. The one place it
leaves this process is ``BoxSpec.run_token``, which M10 hands to the box.

**Two halves, used in different places.** The claim answers with the credential's value *and* its
hash. The value is the bearer the box presents, so it goes in the box spec and nowhere else; the
hash is what a transaction is scoped by, so it is what ``run_context`` puts in the context. Mixing
them up fails at the first scoped transaction rather than quietly, which is the point of keeping
them as two named fields instead of one "token".
"""

from dataclasses import dataclass
from datetime import datetime

from oaf_kernel.context import Actor, TenantContext
from oaf_kernel.db import no_tenant_transaction
from oaf_kernel.ids import from_uuid, new_id, to_uuid
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

__all__ = [
    "Claim",
    "ExpiredRun",
    "claim_expired_runs",
    "claim_run",
    "renew_run_lease",
    "renew_run_lease_within",
    "run_context",
]

_CLAIM = text("SELECT * FROM oaf.claim_run()")
_RENEW = text("SELECT oaf.renew_run_lease(CAST(:run AS uuid), :fencing)")
# The renewal with its own bound: a statement timeout for this transaction only, then A74 and how
# much of the lease it granted, on the database's clock. ``now()`` is the transaction's start,
# which is after the worker sent the renewal, so ``expires - now()`` never overstates the lease.
_RENEW_LEFT = text(
    "SELECT EXTRACT(EPOCH FROM (expires - now()))::float8 AS left_s"
    "  FROM (SELECT oaf.renew_run_lease(CAST(:run AS uuid), :fencing) AS expires) AS renewed"
)
_REAP = text("SELECT * FROM oaf.claim_expired_runs()")


@dataclass(frozen=True)
class Claim:
    """What one claim hands a worker: the run, its tenant, the generation and the credential."""

    run_id: str
    tenant_id: str
    fencing: int
    attempt: int
    lease_expires_at: datetime
    #: The bearer the box presents. It leaves this process only in ``BoxSpec.run_token``.
    run_token: SecretStr
    #: ``sha256`` hex of the value: what a transaction scoped to this run is opened with.
    run_token_hash: SecretStr

    def __repr__(self) -> str:
        # Written out, because the default dataclass repr would print the token's object and a
        # future field could print worse. A claim is logged; its credential is not.
        return f"Claim(run_id={self.run_id!r}, fencing={self.fencing}, attempt={self.attempt})"


@dataclass(frozen=True)
class ExpiredRun:
    """One run whose lease the reaper took, and what it did with it.

    ``outcome`` is ``"failed"`` when the run had no attempt left -- with ``max_attempts`` 1, the
    slice's default, that is every lost box -- and ``"requeued"`` when it did. ``box_id`` is the
    box the lost claim held, so the caller can finish the run-end order outside the database.
    """

    run_id: str
    tenant_id: str
    fencing: int
    box_id: str | None
    outcome: str


def run_context(claim: Claim, *, request_id: str | None = None) -> TenantContext:
    """The context of the claim's run credential: how the worker speaks for the run it holds.

    ``credential`` is ``run`` and the actor is the run itself, so every call the worker makes on
    the run's behalf -- reading its definition, starting its box, revoking at the end -- is made
    with exactly the authority the run was given, and never with the worker's own.
    """
    return TenantContext(
        tenant_id=claim.tenant_id,
        actor=Actor(kind="run", id=claim.run_id),
        credential="run",
        credential_hash=claim.run_token_hash,
        source="system",
        request_id=request_id or new_id("req"),
    )


async def claim_run(engine: AsyncEngine) -> Claim | None:
    """Claim the oldest queued run of any tenant, or ``None`` when there is none to claim."""
    async with no_tenant_transaction(engine) as conn:
        row = (await conn.execute(_CLAIM)).one_or_none()
    if row is None:
        return None
    return Claim(
        run_id=from_uuid(row.run_id, "run"),
        tenant_id=from_uuid(row.tenant_id, "ten"),
        fencing=row.fencing,
        attempt=row.attempt,
        lease_expires_at=row.lease_expires_at,
        run_token=SecretStr(row.run_token),
        run_token_hash=SecretStr(row.run_token_hash),
    )


async def renew_run_lease(engine: AsyncEngine, run_id: str, fencing: int) -> datetime | None:
    """Extend the lease of that claim; ``None`` when the claim is no longer the run's.

    A worker calls this every 10 seconds on a 30-second lease, so two heartbeats can be lost
    before another worker may take the run. ``None`` is the answer that matters: it means this
    worker has been superseded and must stop, which is the same thing a stale fencing refusal
    tells it from the other direction.
    """
    async with no_tenant_transaction(engine) as conn:
        expires: datetime | None = (
            await conn.execute(_RENEW, {"run": str(to_uuid(run_id, "run")), "fencing": fencing})
        ).scalar_one()
    return expires


async def renew_run_lease_within(
    engine: AsyncEngine, run_id: str, fencing: int, timeout_s: float
) -> float | None:
    """``renew_run_lease`` bounded by ``timeout_s`` on the server: how many seconds of lease A74
    granted, counted from the start of the renewal's transaction, or ``None`` when the claim is no
    longer the run's (oaf-orchestrator#69).

    A renewal waiting on a lock past the lease would come back with a claim that may already be
    the reaper's, so this one statement gets its own ``statement_timeout``, well inside the lease,
    instead of the connection's.
    """
    async with no_tenant_transaction(engine) as conn:
        # ``SET LOCAL`` takes no bound parameter; the value is an int this module computed.
        await conn.execute(text(f"SET LOCAL statement_timeout = {max(1, int(timeout_s * 1000))}"))
        left: float | None = (
            await conn.execute(
                _RENEW_LEFT, {"run": str(to_uuid(run_id, "run")), "fencing": fencing}
            )
        ).scalar_one()
    return left


async def claim_expired_runs(engine: AsyncEngine) -> list[ExpiredRun]:
    """Reap every lease that has run out, and say what became of each run.

    Called on the run worker's login (``oaf_worker``, 0003j), in a transaction with no credential:
    there is no user behind a lease running out, and the runs it touches belong to many tenants,
    as the claim's do. An empty answer also means another worker holds the sweep right now (A21's
    advisory lock), which is the same thing to the caller: nothing for it to reap.
    """
    async with no_tenant_transaction(engine) as conn:
        rows = (await conn.execute(_REAP)).all()
    return [
        ExpiredRun(
            run_id=from_uuid(row.run_id, "run"),
            tenant_id=from_uuid(row.tenant_id, "ten"),
            fencing=row.fencing,
            box_id=row.box_id,
            outcome=row.outcome,
        )
        for row in rows
    ]
