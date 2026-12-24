# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The two listeners of ``oaf-orchestrator`` (ADR 0020 point 1, ruling R11).

* ``create_app``: the public run API (``:8003``). ``oaf-api``'s gateway routes ``/v1/runs…`` here
  rather than serving it itself, because the run's event stream has to be served by the process
  that holds it.
* ``create_internal_app``: the internal listener (``:9000``), serving ``OrchestratorInternalV1``
  through the kernel's adapter. Never published outside the internal network; a box never routes
  to it.

Both doors are reached only through the gateway, with its service token and the caller's
credential hash forwarded, and both resolve the caller the same way
(``oaf_orchestrator.forwarded``).

The listeners' outward calls -- M01's ``authorize`` and ``record_run_scope``, and M06's
``get_frozen`` -- are supplied by the caller in tests and otherwise built from the settings here
(``oaf_orchestrator.clients``): ADR 0020 internal calls to oaf-api's internal listener with this
service's own token. A process with no token refuses to start (``SettingError``) rather than
failing every request. Nothing in this module decides policy.
"""

import logging
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

from fastapi import FastAPI
from oaf_kernel.contracts.m07_engines import EngineDescriptor, list_engines
from oaf_kernel.contracts.m09_orchestrator import OrchestratorInternalV1
from oaf_kernel.db import create_engine
from oaf_kernel.errors import install_error_handler
from oaf_kernel.internal import mount_internal
from oaf_kernel.internal.http import internal_masking_filter
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.clients import Clients, LoggedNotifications, build_clients
from oaf_orchestrator.diagnostic.definition import with_diagnostic
from oaf_orchestrator.events import coalescer
from oaf_orchestrator.events.hub import EventHubs
from oaf_orchestrator.forwarded import forwarded_context
from oaf_orchestrator.host_access import HostAccessService
from oaf_orchestrator.internal_api import OrchestratorInternal
from oaf_orchestrator.ledger import OperationLedgerService
from oaf_orchestrator.ledger.routes import ledger_router
from oaf_orchestrator.pending import PendingActionService
from oaf_orchestrator.pending.routes import pending_action_router
from oaf_orchestrator.ports import (
    Agents,
    ApiCatalogue,
    ClassifiesChanges,
    HostGrants,
    Identity,
    Threads,
)
from oaf_orchestrator.run_settings import RunSettingsService, run_settings_router
from oaf_orchestrator.runs.routes import run_router
from oaf_orchestrator.runs.service import RunService
from oaf_orchestrator.settings import SettingError, Settings
from oaf_orchestrator.stepwork.routes import step_work_router

logger = logging.getLogger("oaf_orchestrator")

#: This module's own schema holds the two idempotency tables the adapter deduplicates mutating
#: internal calls with (ADR 0020 point 6); they are created by ``migrations`` 0001.
SCHEMA = "m09_orchestrator"

__all__ = ["SCHEMA", "create_app", "create_internal_app"]


def _engine(settings: Settings) -> AsyncEngine:
    return create_engine(settings.database_conninfo_url(), pool_pre_ping=True)


def _service(
    settings: Settings,
    engine: AsyncEngine,
    identity: Identity | None,
    agents: Agents | None,
    threads: Threads | None = None,
) -> tuple[RunService, Clients | None]:
    """The run service, with production clients for whichever of the three was not supplied; the
    clients are returned so the listener can close them when it stops."""
    clients = None
    if identity is None or agents is None or threads is None:
        clients = build_clients(settings)
        if identity is None:
            identity = clients.identity
        if agents is None:
            agents = clients.agents
        if threads is None:
            # M06's threads are on the same client as its frozen definitions.
            threads = clients.agents
    service = RunService(
        engine=engine,
        identity=identity,
        agents=agents,
        threads=threads,
        descriptors=_descriptors(settings),
        # M05's describe_tool, for the gate and the untrusted marking (oaf-engines#30); without
        # production clients (a test that supplied its own three) there is none, and every
        # pinned tool counts as outside.
        tools=None if clients is None else clients.tools,
        workflows=None if clients is None else clients.workflows,
        notifications=LoggedNotifications() if clients is None else clients.notifications,
        providers=None if clients is None else clients.providers,
        # M15's definition, for an assistant run's package pin (oaf-orchestrator#6).
        assistant=None if clients is None else clients.assistant,
        # M10's begin_input, for a long-lived run's next input (oaf-runner#94).
        runner=None if clients is None else clients.runner,
        # The broker as a box sees it, for a workflow step's routes (OpenAgenticFramework#671).
        box_broker_url=settings.box_broker_url,
        # M05's release generation reads (OpenAgenticFramework#33, #34): what a new run records.
        generations=None if clients is None else clients.tools,
        # M18's grant_run_files: a start hands the files of its input to the run it starts
        # (oaf-box#16).
        files=None if clients is None else clients.files,
    )
    return service, clients


def _descriptors(settings: Settings) -> tuple[EngineDescriptor, ...]:
    """The engines this installation runs, to tell whether a running run's engine can resume.

    That decides whether a run may wait -- on a pending action, an approval in the ledger, or an
    awaited child -- because a wait stops the box. Without ``OAF_ENGINES_DESCRIPTOR`` no engine is
    known to resume, and a running run is refused a wait rather than parked on a guess; a queued
    run waits either way.
    """
    if settings.engines_descriptor is None:
        return with_diagnostic((), settings.diagnostic_image)
    try:
        found = tuple(list_engines(settings.engines_descriptor))
    except (OSError, ValueError):
        raise SettingError("OAF_ENGINES_DESCRIPTOR cannot be read") from None
    # The built-in diagnostic engine resumes (P2-5), whatever the engines file lists.
    return with_diagnostic(found, settings.diagnostic_image)


def _pending(settings: Settings, engine: AsyncEngine, service: RunService) -> PendingActionService:
    """The pending-action service, sharing the run service's M01 client."""
    return PendingActionService(
        engine=engine,
        identity=service.identity,
        agents=service.agents,
        workflows=service.workflows,
        assistant=service.assistant,
        # M05's catalogue_approval_view, for an assistant's catalogue import (#598).
        catalogue=_catalogue(service.tools),
        descriptors=_descriptors(settings),
        # M06's add_host_grant, for "Always for this agent" (OpenAgenticFramework#55).
        host_grants=_host_grants(service.agents),
    )


def _ledger(settings: Settings, engine: AsyncEngine, service: RunService) -> OperationLedgerService:
    """The operation ledger, sharing the run service's clients: M06 and M05 for a run's pinned
    tools, M01 and M05 for the recheck before an approved call (``ledger/gate.py``)."""
    return OperationLedgerService(
        engine=engine,
        descriptors=_descriptors(settings),
        agents=service.agents,
        tools=service.tools,
        identity=service.identity,
        # M15's definition, for an assistant run's own pins rather than the diagnostic
        # pseudo-tools (oaf-orchestrator#127).
        assistant=service.assistant,
        # M08's frozen graph, for a workflow run's own nodes (OpenAgenticFramework#671).
        workflows=service.workflows,
        # M06's and M08's classify_change, for the change-risk gate (OpenAgenticFramework#597).
        agent_changes=_classifier(service.agents),
        workflow_changes=_classifier(service.workflows),
    )


def _classifier(client: object) -> ClassifiesChanges | None:
    """The client when it serves ``classify_change`` (the internal clients do), else ``None``,
    which the gate refuses on rather than deciding a change unclassified."""
    return client if hasattr(client, "classify_change") else None


def _host_grants(client: object) -> HostGrants | None:
    """The client when it serves ``add_host_grant`` (the internal client does), else ``None``,
    which refuses "Always for this agent" rather than answering it with no grant."""
    return client if hasattr(client, "add_host_grant") else None


def _catalogue(client: object) -> ApiCatalogue | None:
    """The client when it serves ``catalogue_approval_view`` (the internal client does), else
    ``None``, which refuses a catalogue import's ``assistant_change`` rather than storing one
    without its hash and card."""
    return client if hasattr(client, "catalogue_approval_view") else None


def _run_settings(engine: AsyncEngine, service: RunService) -> RunSettingsService:
    """Run settings and the operator's caps, sharing the run service's M01 client."""
    return RunSettingsService(engine=engine, identity=service.identity)


def _lifespan(
    clients: Clients | None,
    engine: AsyncEngine,
    hubs: EventHubs | None = None,
) -> Callable[[FastAPI], AbstractAsyncContextManager[None]]:
    """Start this process's coalescer (and, on the public listener, its one ``LISTEN``
    connection); close them and the clients this module built, and only those, when the listener
    stops."""

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        # One coalescer per process, whichever listener starts first (ADR 0015 rule 2): both
        # write events, and both hand their pointers to it after commit.
        coalescer.configure([engine])
        if hubs is not None:
            hubs.start()
        try:
            yield
        finally:
            if hubs is not None:
                await hubs.aclose()
            await coalescer.process_coalescer().aclose()
            if clients is not None:
                await clients.aclose()

    return lifespan


def create_app(
    settings: Settings | None = None,
    *,
    engine: AsyncEngine | None = None,
    service: RunService | None = None,
    identity: Identity | None = None,
    agents: Agents | None = None,
    threads: Threads | None = None,
    pending: PendingActionService | None = None,
    ledger: OperationLedgerService | None = None,
    hubs: EventHubs | None = None,
    run_settings: RunSettingsService | None = None,
) -> FastAPI:
    """The public run API: ``uvicorn oaf_orchestrator.app:create_app --factory --port 8003``.

    It holds this process's one ``LISTEN`` connection and the run hubs that serve
    ``streamRunEvents`` (ADR 0015 rule 6); the internal listener holds none.
    """
    settings = settings or Settings()
    engine = engine or _engine(settings)
    clients = None
    if service is None:
        service, clients = _service(settings, engine, identity, agents, threads)
    if pending is None:
        pending = _pending(settings, engine, service)
    if ledger is None:
        ledger = _ledger(settings, engine, service)
    if hubs is None:
        hubs = EventHubs(engine, liveness=service.identity)
    if run_settings is None:
        run_settings = _run_settings(engine, service)
    app = FastAPI(
        title="OpenAgenticFramework runs",
        openapi_url=None,
        docs_url=None,
        redoc_url=None,
        lifespan=_lifespan(clients, engine, hubs),
    )
    install_error_handler(app)
    app.include_router(
        run_router(engine=engine, service=service, hubs=hubs, liveness=service.identity)
    )
    app.include_router(pending_action_router(engine=engine, service=pending))
    app.include_router(ledger_router(engine=engine, service=ledger))
    app.include_router(step_work_router(engine=engine, service=service))
    app.include_router(run_settings_router(engine=engine, service=run_settings))

    @app.get("/healthz", include_in_schema=False)
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    app.state.engine = engine
    app.state.service = service
    app.state.pending = pending
    app.state.ledger = ledger
    app.state.hubs = hubs
    app.state.run_settings = run_settings
    return app


def create_internal_app(
    settings: Settings | None = None,
    *,
    engine: AsyncEngine | None = None,
    service: RunService | None = None,
    identity: Identity | None = None,
    agents: Agents | None = None,
    threads: Threads | None = None,
    pending: PendingActionService | None = None,
    ledger: OperationLedgerService | None = None,
    run_settings: RunSettingsService | None = None,
    host_access: HostAccessService | None = None,
) -> FastAPI:
    """The internal listener.

    ``uvicorn oaf_orchestrator.app:create_internal_app --factory --port 9000``.
    """
    settings = settings or Settings()
    engine = engine or _engine(settings)
    clients = None
    if service is None:
        service, clients = _service(settings, engine, identity, agents, threads)
    if pending is None:
        pending = _pending(settings, engine, service)
    if ledger is None:
        ledger = _ledger(settings, engine, service)
    if run_settings is None:
        run_settings = _run_settings(engine, service)
    if host_access is None:
        host_access = HostAccessService(engine=engine)
    app = FastAPI(
        openapi_url=None, docs_url=None, redoc_url=None, lifespan=_lifespan(clients, engine)
    )
    install_error_handler(app)
    mount_internal(
        app,
        "m09",
        1,
        OrchestratorInternal(
            service=service,
            pending=pending,
            ledger=ledger,
            run_settings=run_settings,
            host_access=host_access,
        ),
        OrchestratorInternalV1,
        engine=engine,
        context_resolver=forwarded_context,
        masking_filter=internal_masking_filter,
        idempotency_schema=SCHEMA,
    )
    app.state.engine = engine
    app.state.service = service
    app.state.pending = pending
    app.state.ledger = ledger
    app.state.run_settings = run_settings
    app.state.host_access = host_access
    return app
