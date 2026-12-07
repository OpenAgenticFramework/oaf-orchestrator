# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A test client for ``streamRunEvents``: a real server on a local port and a frame parser.

``httpx``'s ASGI transport buffers a whole response, so a stream that never ends cannot be read
through it; the stream tests and ADR 0015 gate 1 serve the app with ``uvicorn`` on 127.0.0.1 and
read it as a browser's ``EventSource`` would: frames split on blank lines, ``id``, ``event`` and
``data`` fields, comments ignored.
"""

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

import httpx
import uvicorn

__all__ = ["Frame", "frames", "serve"]


@dataclass(frozen=True)
class Frame:
    id: str | None
    event: str | None
    data: str
    retry: int | None = None

    def json(self) -> Any:
        return json.loads(self.data)


async def frames(response: httpx.Response) -> AsyncIterator[Frame]:
    """Each frame of an open ``text/event-stream`` response, as it arrives."""
    fields: dict[str, list[str]] = {}
    async for line in response.aiter_lines():
        if line == "":
            if fields:
                retry = fields.get("retry", [None])[0]
                yield Frame(
                    id=fields.get("id", [None])[0],
                    event=fields.get("event", [None])[0],
                    data="\n".join(fields.get("data", [])),
                    retry=int(retry) if retry is not None else None,
                )
            fields = {}
            continue
        if line.startswith(":"):
            continue
        name, _, value = line.partition(":")
        fields.setdefault(name, []).append(value[1:] if value.startswith(" ") else value)


@contextlib.asynccontextmanager
async def serve(app: Any) -> AsyncIterator[str]:
    """``app`` served on a free local port, lifespan included; yields its base URL."""
    server = uvicorn.Server(
        uvicorn.Config(
            app,
            host="127.0.0.1",
            port=0,
            lifespan="on",
            log_level="warning",
            timeout_graceful_shutdown=2,
        )
    )
    task = asyncio.create_task(server.serve())
    try:
        for _ in range(200):
            if server.started:
                break
            await asyncio.sleep(0.05)
        assert server.started, "the test server did not start"
        port = server.servers[0].sockets[0].getsockname()[1]
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, 15)
