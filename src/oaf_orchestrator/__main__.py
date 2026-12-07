# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``oaf-orchestrator``: serve the public run API and the internal listener from one process."""

import asyncio

import uvicorn

from oaf_orchestrator.app import create_app, create_internal_app
from oaf_orchestrator.settings import Settings


async def _serve(settings: Settings) -> None:
    public = uvicorn.Server(
        uvicorn.Config(create_app(settings), host="0.0.0.0", port=settings.port, log_config=None)
    )
    internal = uvicorn.Server(
        uvicorn.Config(
            create_internal_app(settings),
            host="0.0.0.0",
            port=settings.internal_port,
            log_config=None,
        )
    )
    await asyncio.gather(public.serve(), internal.serve())


def main() -> None:
    asyncio.run(_serve(Settings()))


if __name__ == "__main__":
    main()
