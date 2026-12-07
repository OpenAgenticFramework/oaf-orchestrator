# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""One worker process of the gate suites: the real ``RunWorker`` in the real worker loop.

Started by :class:`tests.gates.harness.WorkerPool` with ``multiprocessing``'s ``spawn``, so each is
a fresh interpreter with its own database connections, exactly as ``oaf-orchestrator-worker``
processes are. The loop is ``worker_main._loop`` itself -- the claim loop, the deadline loop (A15)
and the lease reaper (A21, oaf-orchestrator#54) side by side -- on real :class:`Settings`, so the
reaper runs on the worker's own login every ``OAF_REAP_EVERY_S``, exactly as in production, and a
setting the loop reads later gets its production default rather than an ``AttributeError`` that
kills one of its tasks unseen (oaf-orchestrator#77). A process dies the way the production one does:
an exception escaping the claim loop ends it, and the pool restarts it, as a container's restart
policy would.

The only subclassing is :class:`GateWorker`, which adds the one kill point that lives inside the
worker rather than the box -- after the box's terminal report was read and before the terminal
state commits (ADR 0013 gate (e), "after the box exits but before the commit") -- and records each
lease sweep that returned, so a gate can show the reaper was live while it ran
(``harness.reaper_liveness``).
"""

import asyncio
import logging
import os
from typing import Any

from oaf_kernel.contracts.m09_orchestrator import RunStatus

from oaf_orchestrator.diagnostic.definition import with_diagnostic
from oaf_orchestrator.engine.claim import ExpiredRun
from oaf_orchestrator.engine.worker import RunWorker
from oaf_orchestrator.ledger.service import OperationLedgerService
from oaf_orchestrator.pending.service import PendingActionService
from oaf_orchestrator.runs.service import RunService
from oaf_orchestrator.settings import Settings
from oaf_orchestrator.worker_main import _loop
from tests.db.support import ScopedIdentity
from tests.dbfixtures import _engine_for
from tests.fakes import (
    DIAGNOSTIC_IMAGE,
    WORKFLOW_IMAGE,
    CallLog,
    RecordingIdentity,
    RecordingProviders,
    RecordingTools,
    StubAgents,
    descriptor,
    fake_runner,
)
from tests.gates import mutations
from tests.gates.box import ApprovalOff, BoxServices, GateRunner, Outside
from tests.gates.workflows import GateWorkflows

__all__ = ["GateWorker", "build", "gate_settings", "main"]


class GateWorker(RunWorker):
    """``RunWorker`` with the before-commit kill point and a record of every lease sweep."""

    def __init__(self, *, outside: Outside, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self._outside = outside

    async def _end(
        self, active: Any, status: RunStatus, reason: str | None, limit_hit: str | None
    ) -> None:
        await self._outside.maybe_kill(active.run_id, active.claim.fencing, "before_commit")
        await super()._end(active, status, reason, limit_hit)

    async def reap_expired(self) -> list[ExpiredRun]:
        """A21 exactly as the production loop calls it; a sweep that returned is then recorded
        with what it reaped. One that raised (a refused login, a database away) records nothing,
        which is what makes a reaper that cannot run visible."""
        reaped = await super().reap_expired()
        await self._outside.sweep([run.run_id for run in reaped])
        return reaped


def build(
    *, autostart: bool = True, renew_every_s: float | None = None, poll_s: float = 0.05
) -> tuple[GateWorker, GateRunner, BoxServices, list[Any]]:
    """The worker, its runner, the box's services, and the engines to dispose of."""
    url = os.environ["OAF_TEST_DATABASE_URL"]
    worker_engine = _engine_for("oaf_worker")
    app_engine = _engine_for("oaf_app")
    descriptors = with_diagnostic((), DIAGNOSTIC_IMAGE)
    log = CallLog()
    box_identity = ScopedIdentity(log=log)
    outside = Outside(url)
    services = BoxServices(
        runs=RunService(
            engine=app_engine,
            identity=box_identity,
            agents=StubAgents(),
            descriptors=descriptors,
            workflows=GateWorkflows(),
        ),
        ledger=OperationLedgerService(
            engine=app_engine, descriptors=descriptors, gate=ApprovalOff()
        ),
        pending=PendingActionService(
            engine=app_engine, identity=box_identity, descriptors=descriptors
        ),
        outside=outside,
    )
    runner = GateRunner(runner=fake_runner(), services=services, autostart=autostart)
    identity = RecordingIdentity(log=log)
    extra: dict[str, Any] = {} if renew_every_s is None else {"renew_every_s": renew_every_s}
    worker = GateWorker(
        outside=outside,
        engine=worker_engine,
        identity=identity,
        agents=StubAgents(log=log),
        providers=RecordingProviders(log=log),
        tools=RecordingTools(log=log, identity=identity),
        runner=runner,
        descriptors=(descriptor(),),
        poll_s=poll_s,
        diagnostic_image=DIAGNOSTIC_IMAGE,
        workflows=GateWorkflows(),
        workflow_image=WORKFLOW_IMAGE,
        **extra,
    )
    return worker, runner, services, [worker_engine, app_engine]


def gate_settings() -> Settings:
    """The worker loop's settings: production's, from ``OAF_*`` like the real process reads them,
    with a shorter idle poll so a gate's queue drains in seconds. The reaper's interval is
    production's (``OAF_REAP_EVERY_S``, 10 s unless set)."""
    return Settings(idle_poll_s=0.2)


async def _serve() -> None:
    worker, _runner, _services, engines = build()
    try:
        await _loop(gate_settings(), worker)
    finally:
        for engine in engines:
            await engine.dispose()


def main() -> None:
    """The process's entry: plant the mutation this run is under, then serve until stopped."""
    logging.basicConfig(level=logging.WARNING, format="%(process)d %(name)s %(message)s")
    mutations.apply(mutations.active())
    asyncio.run(_serve())
