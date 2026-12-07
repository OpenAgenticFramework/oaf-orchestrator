# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""One API process of ADR 0015 gate 1: the public run app, served by ``uvicorn`` on a local port.

Started with ``multiprocessing``'s ``spawn``, so each is a fresh interpreter with its own
coalescer, its own one ``LISTEN`` connection and its own hubs, exactly as an ``oaf-orchestrator``
process (a pod) is. The app is ``create_app`` itself, with the test fakes for the other modules;
the run stream it serves is the production route, hub and listener. When it is stopped it reports
how often its listener connected and how long it was deaf before each reconnect.
"""

import asyncio
import logging
from typing import Any

import uvicorn

__all__ = ["api_entry"]


async def _serve(port: int, out: Any, stop: Any) -> None:
    from oaf_orchestrator.app import create_app
    from oaf_orchestrator.diagnostic.definition import with_diagnostic
    from oaf_orchestrator.events.hub import EventHubs
    from oaf_orchestrator.runs.service import RunService
    from oaf_orchestrator.settings import Settings
    from tests.db.support import ScopedIdentity
    from tests.dbfixtures import _engine_for
    from tests.fakes import DIAGNOSTIC_IMAGE, CallLog, StubAgents

    engine = _engine_for("oaf_app")
    service = RunService(
        engine=engine,
        identity=ScopedIdentity(log=CallLog()),
        agents=StubAgents(),
        descriptors=with_diagnostic((), DIAGNOSTIC_IMAGE),
    )
    hubs = EventHubs(engine, liveness=service.identity)
    app = create_app(Settings(), engine=engine, service=service, hubs=hubs)
    server = uvicorn.Server(
        uvicorn.Config(
            app,
            host="127.0.0.1",
            port=port,
            lifespan="on",
            log_level="warning",
            timeout_graceful_shutdown=2,
        )
    )

    async def stopper() -> None:
        # Stopped by an event, not a signal: uvicorn re-raises a captured SIGTERM once it has
        # shut down, which would end the process before it reports.
        await asyncio.to_thread(stop.wait)
        server.should_exit = True

    watch = asyncio.create_task(stopper())
    try:
        await server.serve()
    finally:
        watch.cancel()
        out.put(
            {
                "port": port,
                "connects": hubs.connects,
                "deaf_ms": [round(d * 1000, 1) for d in hubs.deaf_s],
            }
        )
        await engine.dispose()


def api_entry(port: int, out: Any, stop: Any) -> None:
    """The process's entry: plant the mutation this run is under, then serve until stopped."""
    from tests.gates import mutations

    logging.basicConfig(level=logging.WARNING, format="%(process)d %(name)s %(message)s")
    mutations.apply(mutations.active())
    asyncio.run(_serve(port, out, stop))
