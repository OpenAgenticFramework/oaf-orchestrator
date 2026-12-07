# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``streamRunEvents``' body: the SSE frames of one run's stream (ADR 0015 rules 6-7, contract M9
section 3).

In order: ``retry: 1000``; **register with the hub, then read the backlog** with the caller's own
credential, so nothing committed between the two is missed; then the live events the hub queues.
Anything at or below the last seq sent is dropped, so the overlap between backlog and live reads is
never sent twice. Ids are ``<epoch>.<seq>``; a position from another epoch, or an epoch change
mid-stream, ends the stream with ``event: reset``. A comment every 15 s keeps proxies from cutting
an idle stream. A slow client's stream ends (its queue is bounded) and the client resumes from the
table with ``Last-Event-ID``.

The credential re-check every 5 s (``TokenStreamGuard``) wraps this generator in the route.
"""

from collections.abc import AsyncIterator

from oaf_kernel.context import TenantContext
from oaf_kernel.run_events import EventCursor, RunEvent, format_cursor
from oaf_kernel.streams import sse_frame

from oaf_orchestrator.events.hub import EventHubs, StreamEnded

__all__ = ["HEARTBEAT_S", "RETRY", "event_frame", "reset_frame", "run_event_stream"]

#: Sent first on every stream: the browser reconnects after 1 s rather than its default ~3 s.
RETRY = b"retry: 1000\n\n"
#: An idle stream gets a comment this often.
HEARTBEAT_S = 15.0
_KEEPALIVE = b": keep-alive\n\n"
_BACKLOG_PAGE = 500


def event_frame(event: RunEvent) -> bytes:
    return sse_frame(
        format_cursor(EventCursor(event.epoch, event.seq)), event.type, event.model_dump_json()
    )


def reset_frame() -> bytes:
    return sse_frame(None, "reset", "{}")


async def run_event_stream(
    hubs: EventHubs,
    ctx: TenantContext,
    run_id: str,
    position: EventCursor | None,
    *,
    heartbeat_s: float = HEARTBEAT_S,
) -> AsyncIterator[bytes]:
    """The frames after ``position`` (``None``: from the start), until the client goes away."""
    yield RETRY
    sub = hubs.subscribe(ctx, run_id, position)
    try:
        sent = 0 if position is None else position.seq
        epoch = None if position is None else position.epoch
        after = position
        while True:
            batch = await hubs.read(ctx, run_id, after, _BACKLOG_PAGE)
            if batch.reset:
                yield reset_frame()
                return
            for event in batch.items:
                if event.seq > sent:
                    yield event_frame(event)
                    sent, epoch = event.seq, event.epoch
            if len(batch.items) < _BACKLOG_PAGE:
                break
            last = batch.items[-1]
            after = EventCursor(last.epoch, last.seq)
        while True:
            try:
                live = await sub.next(heartbeat_s)
            except StreamEnded as ended:
                if ended.reason == "reset":
                    yield reset_frame()
                return
            if live is None:
                yield _KEEPALIVE
                continue
            if live.seq <= sent:
                continue
            if epoch is not None and live.epoch != epoch:
                yield reset_frame()
                return
            yield event_frame(live)
            sent, epoch = live.seq, live.epoch
    finally:
        hubs.unsubscribe(sub)
