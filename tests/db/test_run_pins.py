# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``get_run_pins`` (contract M9 ``getRunPins``, oaf-orchestrator#83) against a real database.

What it is for: oaf-api's ``package_mounts`` and ``get_installation_object_for_run`` answer a box
start only for packages equal to a pin of the caller's own run, digest included (oaf-kernel#185).
So the claims pinned here are the ones those two checks lean on:

* an agent run's package pins are its **frozen** definition's package tools, digest included, and
  stay so when the agent publishes a later version;
* a test run's pins are its snapshot's;
* a diagnostic run pins no package;
* one refusal, ``run.not_found``, for a run that does not exist, a run of another tenant, and
  another run of the same tenant asked by a ``run`` credential;
* an M06 failure is raised, never answered as an empty pin list.
"""

import uuid

import pytest
from oaf_kernel.contracts.m06_agents import PinnedAgentTool
from oaf_kernel.contracts.m09_orchestrator import (
    DefinitionRef,
    PackagePin,
    RunPins,
    StartRunRequest,
    ToolPin,
)
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id

from tests.db.support import AGENT_ID, wiring
from tests.db.test_diagnostic import diagnostic
from tests.dbfixtures import Rows
from tests.fakes import frozen_agent

PINNED = (
    PackagePin(package="pkg.alpha", version="1.2.0", identity_digest="sha256:" + "a" * 64),
    PackagePin(package="pkg.beta", version="0.3.1", identity_digest="sha256:" + "b" * 64),
)


def _tool(package: str | None, version: str | None, digest: str | None, tool: str):
    return PinnedAgentTool(
        pin=ToolPin(
            package=package,
            package_version=version,
            tool_id=tool,
            schema_version=1,
            identity_digest=digest,
        )
    )


def _agent_with_packages(*pins: PackagePin):
    """A published agent whose tools come from ``pins`` (two tools from the first), plus a built-in
    tool that comes from no package."""
    tools = [_tool(p.package, p.version, p.identity_digest, f"{p.package}.t1") for p in pins]
    if pins:
        first = pins[0]
        tools.append(_tool(first.package, first.version, first.identity_digest, "second.tool"))
    tools.append(_tool(None, None, None, "builtin.fetch"))
    return frozen_agent().model_copy(update={"tools": tuple(tools)})


def _start(version: int | None = 1, snapshot: str | None = None) -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(
            kind="agent", id=AGENT_ID, version=version, test_snapshot_id=snapshot
        ),
        input={},
        test=snapshot is not None,
        idempotency_key=new_id("idm"),
    )


async def test_an_agent_runs_pins_are_its_frozen_versions_packages(
    app_engine, worker_engine, rows: Rows
) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, 1, _agent_with_packages(*PINNED))
    run = await kit.service.start_run(caller.context(), _start(1))

    expected = RunPins(
        definition=DefinitionRef(kind="agent", id=AGENT_ID, version=1),
        packages=sorted(PINNED, key=lambda p: p.package),
        image_versions={},
        expression_language_version=None,
    )
    assert await kit.service.get_run_pins(caller.context(), run.id) == expected
    # The run's own credential reads the same pins: that is how oaf-api asks.
    box = rows.run_credential_for(run.id, caller.tenant_id)
    assert await kit.service.get_run_pins(box.context(), run.id) == expected
    # A later version with another package moves nothing: the run is pinned to version 1.
    other = PackagePin(package="pkg.gamma", version="9.0.0", identity_digest="sha256:" + "c" * 64)
    kit.agents.publish(AGENT_ID, 2, _agent_with_packages(other))
    assert await kit.service.get_run_pins(box.context(), run.id) == expected
    # Read with the caller's credential, of the run's own version.
    assert ("m06", "get_frozen", f"{AGENT_ID}:1") in kit.log.calls
    assert ("m06", "get_frozen", f"{AGENT_ID}:2") not in kit.log.calls


async def test_a_test_runs_pins_are_its_snapshots(app_engine, worker_engine, rows: Rows) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.agents.freeze("snp_pins_1", _agent_with_packages(PINNED[1]))
    run = await kit.service.start_run(caller.context(), _start(None, "snp_pins_1"))
    pins = await kit.service.get_run_pins(caller.context(), run.id)
    assert pins.definition == DefinitionRef(
        kind="agent", id=AGENT_ID, test_snapshot_id="snp_pins_1"
    )
    assert pins.packages == [PINNED[1]]


async def test_a_diagnostic_run_pins_no_package(app_engine, worker_engine, rows: Rows) -> None:
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    run = await kit.service.start_run(caller.context(), diagnostic())
    pins = await kit.service.get_run_pins(caller.context(), run.id)
    assert pins.definition.kind == "diagnostic"
    assert pins.packages == []


async def test_missing_and_not_yours_get_one_refusal(app_engine, worker_engine, rows: Rows) -> None:
    """Each refusal follows a success by the right caller, so none of them passes because the
    operation answers ``run.not_found`` to everybody."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, 1, _agent_with_packages(*PINNED))
    mine = await kit.service.start_run(caller.context(), _start(1))
    neighbour = await kit.service.start_run(caller.context(), _start(1))
    box = rows.run_credential_for(mine.id, caller.tenant_id)
    assert (await kit.service.get_run_pins(box.context(), mine.id)).packages
    assert (await kit.service.get_run_pins(caller.context(), neighbour.id)).packages

    stranger = rows.credential("session")  # another tenant
    missing = "run_" + uuid.uuid4().hex
    refusals = [
        (box, neighbour.id),  # same tenant, another run, asked by a run credential
        (box, missing),
        (caller, missing),
        (stranger, mine.id),  # another tenant's run is not there behind the wall
    ]
    for who, run_id in refusals:
        with pytest.raises(ApiError) as refused:
            await kit.service.get_run_pins(who.context(), run_id)
        assert (refused.value.code, refused.value.status) == ("run.not_found", 404), run_id
        assert refused.value.details == {}


async def test_an_m06_failure_is_raised_never_an_empty_pin_list(
    app_engine, worker_engine, rows: Rows
) -> None:
    """oaf-api reads an empty list as "this run pins nothing" and refuses the mount as missing; a
    platform that could not look must say so instead."""
    caller = rows.credential("session")
    kit = wiring(app_engine, worker_engine)
    kit.agents.publish(AGENT_ID, 1, _agent_with_packages(*PINNED))
    run = await kit.service.start_run(caller.context(), _start(1))
    assert (await kit.service.get_run_pins(caller.context(), run.id)).packages
    del kit.agents.versions[(AGENT_ID, 1)]
    with pytest.raises(ApiError) as failed:
        await kit.service.get_run_pins(caller.context(), run.id)
    assert failed.value.code == "agent.not_found"
