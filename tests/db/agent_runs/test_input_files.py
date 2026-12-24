# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A person's start hands the files its input names to the new run (oaf-box#16).

A run reads only its own files over M18's listener, so a PDF a person uploaded for an agent was
never readable by the agent's run. The start now calls M18's ``grant_run_files`` under the
person's own credential for every ``FileRef`` (``{"$file": ...}``) in the input, before the run's
row exists, and M18 refuses a file that person may not read. A workflow run does the same for its
agent steps, with what it may read itself (oaf-orchestrator#40). A trigger's start (a webhook body,
an email) hands nothing: no person checked the file.
"""

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest
from oaf_kernel.contracts.m06_agents import AgentVersionRef
from oaf_kernel.contracts.m11_triggers import TriggerTarget
from oaf_kernel.contracts.m18_files import MAX_GRANTED_RUN_FILES
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id, to_uuid

from oaf_orchestrator.runs.service import RunService
from oaf_orchestrator.workflow_children import WorkflowChildren
from tests.db.support import AGENT_ID, start_request, wiring
from tests.db.test_triggered import (  # noqa: F401  (``_bound_target`` is a fixture)
    TRIGGER,
    _bound_target,
    firing_credential,
    job,
    limits,
)
from tests.db.test_workflow_children import (
    DRIVE_S,
    agent_flow,
    as_run,
    claim,
    row,
    runs_of,
    with_pins,
)
from tests.db.test_workflow_children import start as workflow_start
from tests.dbfixtures import Rows
from tests.fakes import frozen_agent, frozen_workflow
from tests.interpreter.support import edge, node

READABLE = "fil_" + "1" * 32
HIDDEN = "fil_" + "2" * 32


class GrantingFiles:
    """M18's ``grant_run_files``: records each call; ``HIDDEN`` is one the caller may not read.
    With ``su``, it also records whether the run's row already existed when it was asked."""

    def __init__(self, su: Any = None) -> None:
        self.grants: list[tuple[str, str, tuple[str, ...]]] = []
        self.row_existed: list[bool] = []
        self._su = su

    async def get_file(self, ctx: Any, file_id: str) -> Any:
        raise AssertionError("a start reads no file")

    async def grant_run_files(self, ctx: Any, run_id: str, file_ids: tuple[str, ...]) -> None:
        if self._su is not None:
            found = self._su.execute(
                "SELECT count(*) FROM m09_orchestrator.runs WHERE id = %s",
                (str(to_uuid(run_id, "run")),),
            ).fetchone()[0]
            self.row_existed.append(found > 0)
        if HIDDEN in file_ids:
            raise ApiError("file.not_found", status=404)
        self.grants.append((ctx.credential, run_id, file_ids))


class ParentsFiles(GrantingFiles):
    """M18 for a workflow run: it may read ``READABLE``, which its start handed to it, and no
    other file. ``down`` is an M18 that does not answer a run."""

    down = False

    async def grant_run_files(self, ctx: Any, run_id: str, file_ids: tuple[str, ...]) -> None:
        if ctx.credential == "run" and self.down:
            raise ApiError("platform.unavailable", status=503)
        if ctx.credential == "run" and set(file_ids) - {READABLE}:
            raise ApiError("file.not_found", status=404)
        await super().grant_run_files(ctx, run_id, file_ids)


def _ref(file_id: str) -> dict[str, Any]:
    return {"$file": file_id, "name": "invoice.pdf", "content_type": "application/pdf", "size": 3}


def _runs(su: Any) -> int:
    return su.execute("SELECT count(*) FROM m09_orchestrator.runs").fetchone()[0]


async def test_a_person_hands_the_files_of_the_input_to_the_new_run(
    app_engine: Any, worker_engine: Any, rows: Rows, su: Any
) -> None:
    files = GrantingFiles(su)
    kit = wiring(app_engine, worker_engine, files=files)
    caller = rows.credential("session")
    task_input = {"message": "read it", "invoice": _ref(READABLE), "again": [_ref(READABLE)]}
    req = start_request(key="with-file").model_copy(update={"input": task_input})
    run = await kit.service.start_run(caller.context(), req)
    # Once, named once, for the run that was started, under the person's own credential, and
    # before that run's row existed.
    assert files.grants == [("session", run.id, (READABLE,))]
    assert files.row_existed == [False]
    # A replay of the same start answers the same run and hands nothing again.
    assert (await kit.service.start_run(caller.context(), req)).id == run.id
    assert len(files.grants) == 1
    # An input with no file asks nothing.
    await kit.service.start_run(caller.context(), start_request(key="no-file"))
    assert len(files.grants) == 1


async def test_an_api_key_hands_files_and_so_does_a_workflow_start(
    app_engine: Any, worker_engine: Any, rows: Rows, su: Any
) -> None:
    files = GrantingFiles()
    kit = wiring(app_engine, worker_engine, files=files)
    key = rows.credential("api_key")
    req = start_request(key="by-key").model_copy(
        update={"input": {"message": "read it", "invoice": _ref(READABLE)}}
    )
    run = await kit.service.start_run(key.context(), req)
    kit.workflows.publish(agent_flow())
    session = rows.credential("session", tenant=to_uuid(key.tenant_id, "ten"))
    flow = await kit.service.start_run(
        session.context(), workflow_start(key="wf-file", items=[{"text": "x", "f": _ref(READABLE)}])
    )
    assert files.grants == [("api_key", run.id, (READABLE,)), ("session", flow.id, (READABLE,))]


async def test_a_file_the_person_may_not_read_refuses_the_start(
    app_engine: Any, worker_engine: Any, rows: Rows, su: Any
) -> None:
    files = GrantingFiles()
    kit = wiring(app_engine, worker_engine, files=files)
    caller = rows.credential("session")
    before = _runs(su)
    req = start_request(key="hidden").model_copy(
        update={"input": {"message": "read it", "invoice": _ref(HIDDEN)}}
    )
    with pytest.raises(ApiError) as refused:
        await kit.service.start_run(caller.context(), req)
    assert refused.value.code == "file.not_found"
    assert _runs(su) == before  # no run was queued


async def test_a_trigger_start_hands_no_file(
    app_engine: Any, worker_engine: Any, rows: Rows, su: Any
) -> None:
    files = GrantingFiles()
    agent = "agt_" + "8" * 32
    pin = TriggerTarget(kind="agent", id=agent, version=1)
    kit = wiring(app_engine, worker_engine, files=files)
    kit.agents.publish(agent, 1, frozen_agent())
    cred = firing_credential(rows, target=pin)
    payload = {"message": "an outsider's body", "invoice": _ref(HIDDEN)}
    await kit.service.start_triggered_run(
        job(cred), TRIGGER, "f1", payload, limits(), new_id("run"), pin, None
    )
    assert files.grants == []


def _file_flow() -> Any:
    """manual -> agent step, with the item's files mapped beside its message."""
    return with_pins(
        frozen_workflow(
            [node("manual", "trigger.manual"), node("ask", "agent.published")],
            [edge("manual", "ask", task="item.text", files="item.f")],
        ),
        agent_pins={"ask": AgentVersionRef(agent_id=AGENT_ID, version=1)},
    )


async def _agent_step_of(kit: Any, caller: Any, su: Any, files: list[dict[str, Any]]) -> Any:
    kit.workflows.publish(_file_flow())
    run = await kit.service.start_run(
        caller.context(), workflow_start(items=[{"text": "read it", "f": files}])
    )
    await asyncio.wait_for(kit.worker.drive(await claim(kit, run.id)), DRIVE_S)
    return run, runs_of(su, run.id)


async def test_an_agent_step_is_handed_the_files_of_its_input(
    app_engine: Any, worker_engine: Any, rows: Rows, su: Any
) -> None:
    """oaf-orchestrator#40: the workflow run hands its child the file it was started with, under
    its own credential."""
    granting = ParentsFiles()
    kit = wiring(app_engine, worker_engine, files=granting)
    run, [child] = await _agent_step_of(kit, rows.credential("session"), su, [_ref(READABLE)])
    assert child[9] == {"message": "read it", "files": [_ref(READABLE)]}
    assert granting.grants == [
        ("session", run.id, (READABLE,)),
        ("run", as_run(child[0]), (READABLE,)),
    ]


async def test_a_file_the_workflow_may_not_read_is_not_handed_to_its_agent_step(
    app_engine: Any, worker_engine: Any, rows: Rows, su: Any
) -> None:
    """The step still starts, with the readable file and without the others: M18 refuses the child
    those when it asks. A reference that is no file id is never sent to M18."""
    granting = ParentsFiles()
    kit = wiring(app_engine, worker_engine, files=granting)
    gone = "fil_" + "3" * 32
    _, [child] = await _agent_step_of(
        kit,
        rows.credential("session"),
        su,
        [_ref(""), _ref(gone), _ref("nonsense"), _ref(READABLE)],
    )
    assert child[4] == "queued"
    assert [g for g in granting.grants if g[0] == "run"] == [("run", as_run(child[0]), (READABLE,))]


async def test_an_agent_step_is_not_started_without_its_file_when_m18_is_down(
    app_engine: Any, worker_engine: Any, rows: Rows, su: Any
) -> None:
    granting = ParentsFiles()
    granting.down = True
    kit = wiring(app_engine, worker_engine, files=granting)
    run, children = await _agent_step_of(kit, rows.credential("session"), su, [_ref(READABLE)])
    assert children == []
    status, reason = row(su, run.id, "status, status_reason")
    assert (status, reason) == ("failed", "platform.unavailable")


async def test_a_child_is_handed_a_bounded_number_of_files() -> None:
    """An outsider's input may name any number of files; the calls to M18 stay bounded."""
    asked: list[tuple[str, ...]] = []

    class Refusing(GrantingFiles):
        async def grant_run_files(self, ctx: Any, run_id: str, file_ids: tuple[str, ...]) -> None:
            asked.append(file_ids)
            raise ApiError("file.not_found", status=404)

    children = WorkflowChildren(
        identity=None,  # type: ignore[arg-type]
        agents=None,  # type: ignore[arg-type]
        workflows=None,
        threads=None,
        files=Refusing(),
        default_run_time_s=1,
    )
    many = [_ref(f"fil_{n:032x}") for n in range(5000)]
    await children._hand_files(_ctx("run"), "run_x", {"files": many})
    assert len(asked) == 1 + MAX_GRANTED_RUN_FILES
    assert len(asked[0]) == MAX_GRANTED_RUN_FILES


# --- who hands files, without a database (``RunService._hand_input_files``) -----------------------


def _service(files: Any) -> Any:
    return SimpleNamespace(_files=files)


def _ctx(credential: str) -> Any:
    return SimpleNamespace(credential=credential)


@pytest.mark.parametrize("credential", ["run", "job", "delegation"])
async def test_only_a_person_hands_files(credential: str) -> None:
    files = GrantingFiles()
    await RunService._hand_input_files(  # type: ignore[arg-type]
        _service(files), _ctx(credential), "run_x", {"f": _ref(READABLE)}
    )
    assert files.grants == []
    await RunService._hand_input_files(  # type: ignore[arg-type]
        _service(files), _ctx("session"), "run_x", {"f": _ref(READABLE)}
    )
    assert files.grants == [("session", "run_x", (READABLE,))]


async def test_a_start_with_files_and_no_m18_or_too_many_files_is_refused() -> None:
    with pytest.raises(ApiError) as refused:
        await RunService._hand_input_files(  # type: ignore[arg-type]
            _service(None), _ctx("session"), "run_x", {"f": _ref(READABLE)}
        )
    assert refused.value.code == "platform.unavailable"
    many = [_ref(f"fil_{n:032x}") for n in range(MAX_GRANTED_RUN_FILES + 1)]
    files = GrantingFiles()
    with pytest.raises(ApiError) as refused:
        await RunService._hand_input_files(  # type: ignore[arg-type]
            _service(files), _ctx("session"), "run_x", {"files": many}
        )
    assert refused.value.code == "request.validation" and files.grants == []
