# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Building the service and the worker against a real database, with the four modules faked."""

import uuid
from dataclasses import dataclass
from typing import Any

import psycopg
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m01_identity import RunScope
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, StartRunRequest
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.diagnostic.definition import with_diagnostic
from oaf_orchestrator.engine.worker import PRESSURE_IDLE_S, PRESSURE_WAIT_S, RunWorker
from oaf_orchestrator.runs.service import ASSISTANT_DEFINITION_ID, RunService
from tests.dbfixtures import _require_database
from tests.fakes import (
    ASSISTANT_MODEL,
    DIAGNOSTIC_IMAGE,
    WORKFLOW_IMAGE,
    CallLog,
    RecordingIdentity,
    RecordingNotifications,
    RecordingProviders,
    RecordingRunner,
    RecordingThreads,
    RecordingTools,
    SnapshotStore,
    StubAgents,
    StubAssistant,
    StubGenerations,
    StubWorkflows,
    descriptor,
    fake_runner,
    frozen_agent,
)

AGENT_ID = "agt_00000000000000000000000000000001"

#: The broker as a box sees it (``OAF_BOX_BROKER_URL``): deliberately not the default.
BOX_BROKER_URL = "http://broker.planted:8080"

__all__ = ["AGENT_ID", "BOX_BROKER_URL", "Wiring", "start_request", "wiring"]


class ScopedIdentity(RecordingIdentity):
    """The recording fake, plus the one row the real ``record_run_scope`` writes.

    M01's A13 takes the run's tenant from ``m01_identity.run_scopes`` by run id, so a claim of a
    run nobody recorded a scope for is refused (oaf-api#298). The real operation writes that row
    behind the tenant wall; here the superuser plants it, as it plants every other M01 row.
    """

    async def record_run_scope(
        self, ctx: TenantContext, run_id: str, scope: RunScope, *, trigger_id: str | None = None
    ) -> None:
        await super().record_run_scope(ctx, run_id, scope, trigger_id=trigger_id)
        url, _ = _require_database()
        with psycopg.connect(url, autocommit=True) as su:
            su.execute(
                "INSERT INTO m01_identity.run_scopes (tenant_id, run_id, version_ref, started_by) "
                "VALUES (%s, %s, 'agent:planted:1', %s) ON CONFLICT DO NOTHING",
                (
                    uuid.UUID(ctx.tenant_id.partition("_")[2]),
                    uuid.UUID(run_id.partition("_")[2]),
                    uuid.uuid4(),
                ),
            )


@dataclass
class Wiring:
    """One log, five fakes, the service and the worker: what a database test drives."""

    log: CallLog
    identity: RecordingIdentity
    agents: StubAgents
    providers: RecordingProviders
    tools: RecordingTools
    runner: RecordingRunner
    threads: RecordingThreads
    service: RunService
    worker: RunWorker
    workflows: StubWorkflows
    notifications: RecordingNotifications
    assistant: StubAssistant
    generations: StubGenerations


def wiring(
    app_engine: AsyncEngine,
    worker_engine: AsyncEngine,
    *,
    max_run_time_s: int | None = None,
    poll_s: float = 0.01,
    renew_every_s: float = 10.0,
    lease_s: float = 30.0,
    renew_timeout_s: float = 5.0,
    lease_margin_s: float = 5.0,
    waiting_check_timeout_s: float = 1.0,
    now: object | None = None,
    diagnostic_image: str | None = DIAGNOSTIC_IMAGE,
    can_resume: bool = True,
    idle_pause_s: float = 600.0,
    idle_check_every_s: float = 0.0,
    pressure_idle_s: float = PRESSURE_IDLE_S,
    pressure_wait_s: float = PRESSURE_WAIT_S,
    ingestion_image: str | None = None,
    engines: tuple[Any, ...] = (),
    files: Any = None,
) -> Wiring:
    """The service on the listener's login and the worker on its own, sharing one call log.

    Two engines, because the privileges are part of what these tests measure: a worker that could
    claim through ``oaf_app`` would pass tests that are supposed to prove it cannot.

    The worker's agent engine resumes unless ``can_resume`` says otherwise: a wait then stops the
    box (the minimal engine's declaration); with ``False`` the run keeps its box while it waits.
    """
    log = CallLog()
    identity = ScopedIdentity(log=log)
    agents = StubAgents(log=log)
    providers = RecordingProviders(log=log)
    tools = RecordingTools(log=log, identity=identity)
    runner = RecordingRunner(runner=fake_runner(SnapshotStore()), log=log)
    threads = RecordingThreads(log=log, identity=identity)
    agents.publish(AGENT_ID, 1, frozen_agent(max_run_time_s=max_run_time_s))
    workflows = StubWorkflows(log=log)
    notifications = RecordingNotifications()
    assistant = StubAssistant(log=log)
    generations = StubGenerations()
    wired = Wiring(
        log=log,
        identity=identity,
        agents=agents,
        providers=providers,
        tools=tools,
        runner=runner,
        threads=threads,
        service=RunService(
            engine=app_engine,
            identity=identity,
            agents=agents,
            threads=threads,
            # The production wiring's: the built-in diagnostic engine always resumes (P2-5).
            descriptors=with_diagnostic(engines, diagnostic_image),
            tools=tools,
            workflows=workflows,
            notifications=notifications,
            assistant=assistant,
            runner=runner,
            box_broker_url=BOX_BROKER_URL,
            generations=generations,
            files=files,
        ),
        worker=RunWorker(
            engine=worker_engine,
            identity=identity,
            agents=agents,
            providers=providers,
            tools=tools,
            runner=runner,
            descriptors=(descriptor(can_resume=can_resume),),
            threads=threads,
            poll_s=poll_s,
            renew_every_s=renew_every_s,
            lease_s=lease_s,
            renew_timeout_s=renew_timeout_s,
            lease_margin_s=lease_margin_s,
            waiting_check_timeout_s=waiting_check_timeout_s,
            now=now,
            diagnostic_image=diagnostic_image,
            workflows=workflows,
            workflow_image=WORKFLOW_IMAGE,
            idle_pause_s=idle_pause_s,
            idle_check_every_s=idle_check_every_s,
            pressure_idle_s=pressure_idle_s,
            pressure_wait_s=pressure_wait_s,
            notifications=notifications,
            ingestion_image=ingestion_image,
            assistant=assistant,
            generations=generations,
            files=files,
        ),
        workflows=workflows,
        notifications=notifications,
        assistant=assistant,
        generations=generations,
    )
    # The fake runner checks a box's packages against M09's get_run_pins, as the real one does
    # (oaf-kernel#185): this service's answer, so a claim mounts only what the run pins.
    runner.runner.run_pins = wired.service
    return wired


def assistant_start_request(
    *, key: str = "idem-assistant-1", message: str = "build me an agent"
) -> StartRunRequest:
    """An assistant run's start. It carries **no engine pin** -- M15's definition names none, so
    the box takes the installation's current minimal engine at launch (oaf-orchestrator#127)."""
    return StartRunRequest(
        # The one assistant definition, and a conversation it belongs to: the start refuses any
        # other id and a missing conversation (``_start_assistant``).
        definition=DefinitionRef(kind="assistant", id=ASSISTANT_DEFINITION_ID, version=1),
        # ``input.model`` is required: the one model M15 read for the conversation, which is also
        # the run's only provider (ruling R22). Refused ``request.validation`` on ``input.model``
        # without it -- which is the field the refusal itself named.
        # The SAME pair ``StubAssistant`` answers as the definition's ``provider_ref``: the
        # worker refuses a run whose definition names another model than its start (ruling R22),
        # and an invented pair fails the claim with ``platform.internal`` rather than a clear
        # message -- which is how I first wrote this.
        input={"message": message, "model": ASSISTANT_MODEL.model_dump(mode="json")},
        idempotency_key=key,
        conversation_id="asc_" + "c" * 32,
    )


def start_request(
    *,
    key: str = "idem-planted-1",
    version: int = 1,
    thread_key: str | None = None,
    message: str | None = None,
    untrusted_input: bool = False,
) -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(kind="agent", id=AGENT_ID, version=version),
        input={"question": "what is the slice?"} if message is None else {"message": message},
        idempotency_key=key,
        thread_key=thread_key,
        untrusted_input=untrusted_input,
    )
