# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Sending the pending actions a human node created (Task 5), once each, after their commit.

**Persist before notify.** M13 sends each recipient a link carrying an ``approval_link`` that M01
mints only for an action it can read as open (``oaf.pending_action_binding``, 0003t), so a
notification sent from inside the creating transaction would name an action nobody else can see
yet. ``store.commit`` therefore only collects a ``Notice`` per created action, and its caller sends
them once that transaction has committed:

* the worker's claim pass and any in-process call commit their own transaction and send at once;
* a box's ``getStepWork`` or ``reportStepResult`` runs in the gateway's transaction, which commits
  after the service returns, so its route (oaf-orchestrator#11's public step-work door) opens
  ``deferred()`` around the call and sends what it collected, through
  ``RunService.notify_committed``, once the gateway's block has exited.

**Once.** A notice exists only for the commit that inserted the action (the insert is keyed by the
ask, so a repeat inserts nothing and notices nothing), so each action is sent at most once. A send
that fails is logged by action id and not retried: the action is still listed for every permitted
person, and its deadline still applies. No recipient means nothing is sent (Gaps G14: a run no
person started, from a node that names nobody).
"""

import logging
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar

from oaf_kernel.context import TenantContext
from oaf_kernel.internal import current_connection

from oaf_orchestrator.interpreter.store import Notice
from oaf_orchestrator.ports import Notifications

__all__ = ["deferred", "send_after_commit", "send_now", "summary_key"]

logger = logging.getLogger("oaf_orchestrator.notify")

_DEFERRED: ContextVar[list[tuple[TenantContext, Notice]] | None] = ContextVar(
    "oaf_orchestrator_deferred_notices", default=None
)


def summary_key(kind: str) -> str:
    """The message M13 renders in each recipient's language: one per action kind."""
    return f"pending_action.notify.{kind}"


async def send_now(
    notifications: Notifications | None, ctx: TenantContext, notices: Sequence[Notice]
) -> None:
    for notice in notices:
        if not notice.recipients:
            logger.info("pending action %s: no recipient to notify", notice.action_id)
            continue
        if notifications is None:
            logger.warning("pending action %s: no notifier is wired", notice.action_id)
            continue
        try:
            await notifications.notify_pending_action(
                ctx,
                notice.action_id,
                list(notice.recipients),
                summary_key(notice.kind),
                {"subject": notice.subject},
            )
        except Exception as exc:  # the action stands; only the message is lost
            logger.warning(
                "pending action %s: notification failed (%s)", notice.action_id, type(exc).__name__
            )


@contextmanager
def deferred() -> Iterator[list[tuple[TenantContext, Notice]]]:
    """Collect the notices of calls made inside, for the caller to send after its commit."""
    collected: list[tuple[TenantContext, Notice]] = []
    token = _DEFERRED.set(collected)
    try:
        yield collected
    finally:
        _DEFERRED.reset(token)


async def send_after_commit(
    notifications: Notifications | None, ctx: TenantContext, notices: Sequence[Notice]
) -> None:
    """From a service that has just left its transaction block: send now if that block committed
    its own transaction, else hand the notices to the enclosing ``deferred()``. Joined to a
    transaction nobody collects for, they are dropped with a log line rather than sent before
    the commit."""
    if not notices:
        return
    if current_connection.get() is None:
        await send_now(notifications, ctx, notices)
        return
    collected = _DEFERRED.get()
    if collected is None:
        for notice in notices:
            logger.warning("pending action %s: not notified (no collector)", notice.action_id)
        return
    collected.extend((ctx, n) for n in notices)
