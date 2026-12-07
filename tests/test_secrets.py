# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A run token is read from one column and leaves this process in one field. Nothing else.

The claim hands the worker a credential value. Between the claim and ``BoxSpec.run_token`` it sits
in a ``Claim``, which is a value a worker logs, so the test is not "is it a ``SecretStr``" but
"can it be printed". Both the dataclass's own rendering and the one ``logging`` would produce are
checked, because ``%s`` on a dataclass is not the same call as ``repr``.
"""

import hashlib
import logging
from datetime import UTC, datetime

import pytest
from oaf_kernel.ids import new_id
from pydantic import SecretStr

from oaf_orchestrator.engine.claim import Claim, run_context

TOKEN = "planted-run-token-c0ffee"
HASH = hashlib.sha256(TOKEN.encode()).hexdigest()


def claim() -> Claim:
    return Claim(
        run_id=new_id("run"),
        tenant_id=new_id("ten"),
        fencing=4,
        attempt=1,
        lease_expires_at=datetime.now(UTC),
        run_token=SecretStr(TOKEN),
        run_token_hash=SecretStr(HASH),
    )


def test_a_claim_cannot_be_printed_with_its_token_in_it() -> None:
    held = claim()
    assert held.run_token.get_secret_value() == TOKEN
    for rendering in (repr(held), str(held), f"{held}", f"{held!r}"):
        assert TOKEN not in rendering
        # The hash is not a secret in the same way -- the database stores it -- but a claim's
        # rendering has no reason to carry it either, and printing it would identify the run's
        # credential in a log.
        assert HASH not in rendering


def test_a_claim_logged_with_a_format_placeholder_carries_no_token(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The way it would actually be logged: ``logger.info("claimed %s", claim)``."""
    held = claim()
    with caplog.at_level(logging.INFO):
        logging.getLogger("test").info("claimed %s", held)
    assert TOKEN not in caplog.text


def test_the_runs_context_keeps_the_token_out_of_its_own_rendering() -> None:
    """``run_context`` puts the token in a ``TenantContext``, which is logged with a request."""
    ctx = run_context(claim())
    assert ctx.credential == "run"
    # The context is scoped by the **hash**: the value is the bearer the box presents, and it must
    # not travel in a context that every service call carries.
    assert ctx.credential_hash.get_secret_value() == HASH
    for rendering in (repr(ctx), str(ctx), ctx.model_dump_json()):
        assert TOKEN not in rendering
        assert HASH not in rendering


def test_the_contexts_actor_is_the_run_itself() -> None:
    """What makes "a run credential reaches its own run" checkable at all."""
    held = claim()
    ctx = run_context(held)
    assert (ctx.actor.kind, ctx.actor.id) == ("run", held.run_id)
