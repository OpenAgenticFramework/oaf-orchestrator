# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``oaf-orchestrator-worker``: claim runs and drive them, one at a time, until stopped.

A separate process from the listeners, and a separate database login (``oaf_worker``): only the
worker holds ``EXECUTE`` on the claim and the lease, so a compromised listener cannot take a run
or mint a run credential.

The loop is deliberately dull. It asks for a run; if there is none it waits and asks again; if
there is one it drives that run to a terminal state before asking for another. Nothing here
retries a failed run: an attempt is the claim's, and whether a run gets another is the lease
reaper's decision (``oaf.claim_expired_runs``) against ``max_attempts``.

**The lease reaper is scheduled here** (oaf-orchestrator#54), on a task of its own beside A15's,
every ``OAF_REAP_EVERY_S`` (10 seconds, the renewal interval). A killed worker cannot reap its own
run, so every worker sweeps: A21's advisory lock lets one sweep at a time, and a worker that finds
it held gets no rows. A run whose worker died is therefore requeued, or failed ``box_lost`` once
it has no attempt left, at most lease (30 s) + one interval after its last renewal, plus the
sweep's own time, with no manual call.

**Every wait on the database is bounded** (oaf-orchestrator#69). A peer that disappears without
closing the connection -- a database restarted elsewhere, a container that came back on a new
address -- answers nothing, and an unbounded connection waits for it for ever: the run this loop
was driving never ends and nothing is claimed again. So the worker's connections carry a connect
timeout, TCP keepalives and a TCP user timeout (a dead peer raises within about 20 seconds,
inside the 30-second lease), plus a statement and an idle-in-transaction timeout on the server
(``worker_connect_args``). A connection that raises is replaced by the pool; the run's reads and
its lease renewals try again within the lease (``RunWorker``), and a run that escapes anyway is
logged and the loop claims again.
"""

import asyncio
import logging
import signal
from collections.abc import Sequence
from typing import Any, Protocol

from oaf_kernel.contracts.m07_engines import EngineDescriptor, list_engines
from oaf_kernel.db import create_engine
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.clients import Clients, build_clients
from oaf_orchestrator.diagnostic.definition import with_diagnostic
from oaf_orchestrator.engine.boxspec import BoxAddresses
from oaf_orchestrator.engine.worker import RunWorker
from oaf_orchestrator.events import coalescer
from oaf_orchestrator.settings import SettingError, Settings

logger = logging.getLogger("oaf_orchestrator.worker")

__all__ = [
    "build_worker",
    "create_worker_engine",
    "load_descriptors",
    "main",
    "serve",
    "worker_connect_args",
]

#: How long a new connection may take before it fails.
CONNECT_TIMEOUT_S = 10
#: TCP keepalives on an idle connection: the first probe after 5 seconds of silence, then one every
#: 5 seconds, and the connection is dead after 3 unanswered -- about 20 seconds.
KEEPALIVES_IDLE_S = 5
KEEPALIVES_INTERVAL_S = 5
KEEPALIVES_COUNT = 3
#: How long data the worker sent may go unacknowledged before the connection is dead: the bound on
#: a connection waiting on a statement it sent, which keepalives do not cover.
TCP_USER_TIMEOUT_MS = 20_000
#: The server's own bounds, for a peer that is alive but stuck: no statement of the worker's and no
#: open transaction of its runs for anything like this long. Every transaction the worker opens is
#: a few short statements with no outward call inside it.
STATEMENT_TIMEOUT_MS = 60_000
IDLE_IN_TRANSACTION_TIMEOUT_MS = 60_000


class _Worker(Protocol):
    async def run_once(self) -> str | None: ...

    async def apply_deadlines(self) -> int: ...

    async def reap_expired(self) -> Sequence[object]: ...


def load_descriptors(settings: Settings) -> tuple[EngineDescriptor, ...]:
    """The engines this installation runs, from ``OAF_ENGINES_DESCRIPTOR`` (M07 section 1), or
    ``SettingError``: a worker that cannot resolve an engine can run nothing, so it does not
    start."""
    if settings.engines_descriptor is None:
        raise SettingError("set OAF_ENGINES_DESCRIPTOR")
    try:
        descriptors = list_engines(settings.engines_descriptor)
    except OSError:
        raise SettingError("OAF_ENGINES_DESCRIPTOR cannot be read") from None
    except ValueError:
        # A pydantic ``ValidationError`` or a JSON error: a malformed file is a broken release.
        raise SettingError("OAF_ENGINES_DESCRIPTOR is not an engine descriptor file") from None
    if not descriptors:
        raise SettingError("OAF_ENGINES_DESCRIPTOR lists no engine")
    # Plus the built-in diagnostic engine (P2-5), whose image is ``OAF_DIAGNOSTIC_IMAGE``.
    return with_diagnostic(descriptors, settings.diagnostic_image)


def worker_connect_args(settings: Settings) -> dict[str, Any]:
    """The worker's libpq connection options: its lease-owner name and every bound on a wait.

    ``application_name`` is what A12 writes as the lease owner, so an operator reading the
    ``runs`` row can tell which worker holds a run. Without it the claim falls back to the
    backend pid, which says nothing once the process is gone. The rest is this module's
    docstring's *every wait on the database is bounded*.
    """
    return {
        "application_name": settings.worker_name,
        "connect_timeout": CONNECT_TIMEOUT_S,
        "keepalives": 1,
        "keepalives_idle": KEEPALIVES_IDLE_S,
        "keepalives_interval": KEEPALIVES_INTERVAL_S,
        "keepalives_count": KEEPALIVES_COUNT,
        "tcp_user_timeout": TCP_USER_TIMEOUT_MS,
        "options": (
            f"-c statement_timeout={STATEMENT_TIMEOUT_MS} "
            f"-c idle_in_transaction_session_timeout={IDLE_IN_TRANSACTION_TIMEOUT_MS}"
        ),
    }


def create_worker_engine(settings: Settings) -> AsyncEngine:
    """The worker's database engine: its own login, with ``worker_connect_args``. A pooled
    connection is pinged before use, so one the peer dropped while it sat idle is replaced."""
    return create_engine(
        settings.database_conninfo_url(),
        pool_pre_ping=True,
        connect_args=worker_connect_args(settings),
    )


def build_worker(settings: Settings) -> tuple[RunWorker, Clients]:
    """The worker from settings alone: its database login (``create_worker_engine``), the four
    clients and the engines."""
    descriptors = load_descriptors(settings)
    engine = create_worker_engine(settings)
    clients = build_clients(settings)
    worker = RunWorker(
        engine=engine,
        identity=clients.identity,
        agents=clients.agents,
        workflows=clients.workflows,
        providers=clients.providers,
        tools=clients.tools,
        runner=clients.runner,
        descriptors=descriptors,
        threads=clients.agents,
        addresses=BoxAddresses(broker_url=settings.box_broker_url, api_url=settings.box_api_url),
        diagnostic_image=settings.diagnostic_image,
        workflow_image=settings.workflow_image,
        ingestion_image=settings.ingestion_image,
        notifications=clients.notifications,
        assistant=clients.assistant,
        generations=clients.tools,
        files=clients.files,
    )
    return worker, clients


async def serve(settings: Settings, worker: _Worker | None = None) -> None:
    """Claim and drive runs until the process is asked to stop.

    ``worker`` is injected in tests; otherwise it is built from the settings (``build_worker``)
    and its clients are closed when the loop stops.
    """
    clients = None
    if worker is None:
        worker, clients = build_worker(settings)
        # The worker's transitions (claim, run end, box reports it applies) write events too;
        # their pointers go through this process's coalescer after commit (ADR 0015 rule 2).
        coalescer.configure([worker.engine])
    try:
        await _loop(settings, worker)
    finally:
        await coalescer.process_coalescer().aclose()
        if clients is not None:
            await clients.aclose()


async def _loop(settings: Settings, worker: _Worker) -> None:
    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    for name in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(name, stopping.set)
    # Deadlines, recorded resumes and waiting runs' time limits (A15) on their own task, so a long
    # run this loop is driving never starves them.
    sweeper = asyncio.create_task(_deadline_loop(settings, worker, stopping))
    # The lease reaper (A21), likewise on its own task: the run this loop drives may take hours.
    reaper = asyncio.create_task(_reap_loop(settings, worker, stopping))
    try:
        await _claim_loop(settings, worker, stopping)
    finally:
        for task in (sweeper, reaper):
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


async def _reap_loop(settings: Settings, worker: _Worker, stopping: asyncio.Event) -> None:
    """Sweep lapsed leases (A21) every ``reap_every_s`` until stopping. A failure is logged with
    its type only and retried: a lease not reaped now is still lapsed on the next pass."""
    while not stopping.is_set():
        try:
            await worker.reap_expired()
        except Exception as exc:
            # The type, never the message: a database error carries its statement's parameters.
            logger.warning(
                "sweeping lapsed leases failed (%s); retrying next pass", type(exc).__name__
            )
        try:
            await asyncio.wait_for(stopping.wait(), timeout=settings.reap_every_s)
        except TimeoutError:
            continue


async def _deadline_loop(settings: Settings, worker: _Worker, stopping: asyncio.Event) -> None:
    """Apply A15 every idle interval until stopping. A failure is logged and retried: a deadline
    not applied now is still due on the next pass, and is applied once whenever it is."""
    while not stopping.is_set():
        try:
            await worker.apply_deadlines()
        except Exception:
            logger.exception("applying pending-action deadlines failed; retrying next pass")
        try:
            await asyncio.wait_for(stopping.wait(), timeout=max(settings.idle_poll_s, 1.0))
        except TimeoutError:
            continue


async def _claim_loop(settings: Settings, worker: _Worker, stopping: asyncio.Event) -> None:
    while not stopping.is_set():
        try:
            run_id = await worker.run_once()
        except Exception as exc:
            # The claim, or a run the worker gave up on (its database connection failed for a
            # whole lease, oaf-orchestrator#69). The run is the reaper's now; the loop pauses and
            # claims again on a fresh connection rather than taking the process down. The type,
            # never the message: a database error carries its statement's parameters.
            logger.warning(
                "claiming or driving a run failed (%s); claiming again", type(exc).__name__
            )
            run_id = None
        if run_id is None:
            # Nothing queued. A short wait rather than a tight loop; the claim is a single
            # statement, so the cost of asking again is small and the latency of a new run matters.
            try:
                await asyncio.wait_for(stopping.wait(), timeout=settings.idle_poll_s)
            except TimeoutError:
                continue


def main() -> None:
    asyncio.run(serve(Settings()))


if __name__ == "__main__":
    main()
