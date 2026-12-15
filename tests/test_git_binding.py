# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Slice 2 in M9: a run bound to a repository, its tool events, and the untrusted-input flag.

The issue's five named tests are here, with no database: what M9 builds for a run with a ``git``
setting is decided from the frozen definition and two M05 reads, and what ``appendRunEvents`` does
with tool events is decided by the statements it sends. The database half (the flag landing on the
row, ``getRun`` returning the pull request) is in ``tests/db/test_slice2.py``.

M05 is the kernel's ``FakeTools`` (through ``RecordingTools``), so a connection the run's scope
does not hold is refused by the fake as it is by the real M05, and the route specs are the kernel's
one expansion of the ``github_token`` kind's templates.
"""

import json
from collections.abc import Iterator, Mapping
from dataclasses import replace
from types import SimpleNamespace
from typing import Any, cast

import pytest
from oaf_kernel.contracts.m01_identity import RunScope
from oaf_kernel.contracts.m05_tools import ConnectionInfo
from oaf_kernel.contracts.m07_engines import EngineRunSpec, run_branch
from oaf_kernel.contracts.m09_orchestrator import (
    DefinitionRef,
    RunEventIn,
    StartRunRequest,
)
from oaf_kernel.contracts.m10_runner import DEFAULT_WORKSPACE_MB, BoxSpec
from oaf_kernel.db import bind_credential
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id, to_uuid
from oaf_kernel.internal import current_connection
from pydantic import SecretBytes, SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine

from oaf_orchestrator.engine.boxspec import build_box_spec
from oaf_orchestrator.git_binding import GitBindingError, git_setting, resolve_git_binding
from oaf_orchestrator.ledger import gate as gate_module
from oaf_orchestrator.runs import service as service_module
from oaf_orchestrator.runs.service import RunService
from tests.fakes import (
    PROVIDER_ID,
    RecordingIdentity,
    RecordingProviders,
    RecordingTools,
    StubAgents,
    descriptor,
    frozen_agent,
    git_agent,
    planted_forms,
    provider_route,
)
from tests.support import context, run_context_for

BROKER = "http://broker:8080"
AGENT_ID = "agt_00000000000000000000000000000001"


def with_connection(repository: str = "acme/widgets") -> tuple[RecordingTools, ConnectionInfo]:
    tools = RecordingTools(bind_all=True)
    info = tools.tools.add_connection(context(), name="widgets", repository=repository)
    return tools, info


def box_spec(run_id: str, frozen: Any, git: Any, **overrides: Any) -> Any:
    arguments: dict[str, Any] = {
        "run_id": run_id,
        "fencing": 1,
        "frozen": frozen,
        "descriptor": descriptor(),
        "run_token": SecretStr("planted-run-token"),
        "run_time_s": 600,
        "cpu": 1.0,
        "memory_mb": 1024,
        "disk_mb": 2048,
        "routes": [provider_route()],
        "task_input": {"message": "add HELLO.md"},
        "model_calls_used": 0,
        "git": git,
    }
    arguments.update(overrides)
    return build_box_spec(**arguments)


async def bound(tools: RecordingTools, run_id: str, frozen: Any) -> Any:
    return await resolve_git_binding(
        run_context_for(run_id), run_id=run_id, frozen=frozen, tools=tools, broker_url=BROKER
    )


# --- the binding ---------------------------------------------------------------------------


async def test_git_connection_becomes_two_routes_and_a_checkout() -> None:
    """Both sides of each route, the workspace, the checkout and its size, from one connection.

    The two ``RouteBinding``s name the connection (M10 resolves the upstream itself); the two
    ``BoxRoute``s are the broker's ``/c/<connection_id>.<template>``; the checkout's remote is the
    ``github_git`` box route plus the repository, its branch is the kernel's ``run_branch``, and
    the spec loads as the ``EngineRunSpec`` the box will read.
    """
    tools, conn = with_connection("acme/widgets")
    cid = conn.connection_id
    run_id = new_id("run")
    frozen = git_agent(cid, base_ref="release-1")
    built = box_spec(run_id, frozen, await bound(tools, run_id, frozen))

    assert [(b.route, b.provider_id, b.connection_id) for b in built.routes] == [
        (f"provider-{PROVIDER_ID}", PROVIDER_ID, None),
        (f"{cid}.github_api", None, cid),
        (f"{cid}.github_git", None, cid),
    ]
    assert built.limits.workspace_mb == DEFAULT_WORKSPACE_MB == 512

    document = json.loads(built.engine_spec_document())
    connection_routes = [r for r in document["routes"] if r.get("connection_id")]
    assert connection_routes == [
        {"route": f"{cid}.github_api", "base_url": f"{BROKER}/c/{cid}.github_api",
         "connection_id": cid},
        {"route": f"{cid}.github_git", "base_url": f"{BROKER}/c/{cid}.github_git",
         "connection_id": cid},
    ]  # fmt: skip
    assert document["workspace_path"] == "/w"
    assert document["checkout"] == {
        "path": "/w/repo",
        "remote": f"{BROKER}/c/{cid}.github_git/acme/widgets.git",
        "ref": "release-1",
        "branch": run_branch(run_id),
    }
    assert document["checkout"]["branch"] == "oaf/run-" + run_id.partition("_")[2]
    EngineRunSpec.model_validate({**document, "fencing": 1, "broker_token": "x", "run_token": "y"})
    assert [op for _, op, _ in tools.log.calls] == ["get_connection", "route_specs"]


async def test_a_run_without_git_gets_no_workspace_routes_or_checkout() -> None:
    """The negative control: the thin slice's spec, unchanged, and no M05 call at all."""
    tools, _conn = with_connection()
    run_id = new_id("run")
    frozen = frozen_agent()
    git = await bound(tools, run_id, frozen)
    assert git is None
    built = box_spec(run_id, frozen, git)
    assert [b.provider_id for b in built.routes] == [PROVIDER_ID]
    assert all(b.connection_id is None for b in built.routes)
    assert built.limits.workspace_mb is None
    document = json.loads(built.engine_spec_document())
    assert document.get("workspace_path") is None
    assert document.get("checkout") is None
    assert tools.log.calls == []


async def test_an_engine_that_needs_a_workspace_gets_one_without_git() -> None:
    """A coding engine (``needs_workspace``) works in ``/w`` when the agent names no repository.

    Before this, ``/w`` came only with a git binding, so the opencode engine failed every run on a
    real install with ``engine.setting_unsupported`` ("the run has none"). The workspace comes
    alone: no checkout, no connection route, no M05 call."""
    tools, _conn = with_connection()
    run_id = new_id("run")
    frozen = frozen_agent()
    git = await bound(tools, run_id, frozen)
    assert git is None
    built = box_spec(run_id, frozen, git, descriptor=descriptor(needs_workspace=True))
    assert built.limits.workspace_mb == DEFAULT_WORKSPACE_MB
    assert all(b.connection_id is None for b in built.routes)
    document = json.loads(built.engine_spec_document())
    assert document["workspace_path"] == "/w"
    assert document.get("checkout") is None
    EngineRunSpec.model_validate({**document, "fencing": 1, "broker_token": "x", "run_token": "y"})
    assert tools.log.calls == []


async def test_the_minimal_engine_gets_no_workspace_without_git() -> None:
    """The control, with the minimal engine's real declaration (0.2.0 on): ``needs_workspace``
    only for a checkout (``needs_git_checkout``), so a run with no ``git`` gets no ``/w``.
    """
    tools, _conn = with_connection()
    run_id = new_id("run")
    frozen = frozen_agent()
    git = await bound(tools, run_id, frozen)
    minimal = descriptor(needs_workspace=True, needs_git_checkout=True)
    built = box_spec(run_id, frozen, git, descriptor=minimal)
    assert built.limits.workspace_mb is None
    assert json.loads(built.engine_spec_document()).get("workspace_path") is None


#: Planted **in the answers M9 reads** (``RecordingTools.planted``, ``RecordingProviders.
#: planted_key``): M05's connection and route specs and M04's provider route carry these in every
#: field M9 is not meant to copy. The test proves M9 copies none of them into what it hands M10.
GITHUB_TOKEN_VALUE = "github_pat_PLANTED0s15tokenVALUE0000000000"
PROVIDER_KEY_VALUE = "sk-PLANTED-s15-provider-key-0000000000"


def credential_forms() -> dict[str, str]:
    """Every form of the two planted credentials a leak could take (M10 S10-3)."""
    forms = {f"token {name}": value for name, value in planted_forms(GITHUB_TOKEN_VALUE).items()}
    forms |= {f"key {name}": value for name, value in planted_forms(PROVIDER_KEY_VALUE).items()}
    return forms


def _unmasked(value: Any) -> Iterator[str]:
    """Every string in ``value`` with secrets **revealed**: ``SecretStr`` and ``SecretBytes``
    through ``get_secret_value``, mappings by key and value, sequences by item."""
    if isinstance(value, SecretStr):
        yield value.get_secret_value()
    elif isinstance(value, SecretBytes):
        yield value.get_secret_value().decode(errors="replace")
    elif isinstance(value, Mapping):
        for key, item in value.items():
            yield from _unmasked(key)
            yield from _unmasked(item)
    elif isinstance(value, (list, tuple, set, frozenset)):
        for item in value:
            yield from _unmasked(item)
    elif value is not None:
        yield str(value)


def leaks(spec: BoxSpec) -> list[str]:
    """The credential forms found in what ``start_box`` is handed: the whole ``BoxSpec`` dumped
    in Python mode and walked with its secrets unmasked, plus the engine spec as the box reads
    it."""
    sent = "\n".join(_unmasked(spec.model_dump(mode="python")))
    sent += "\n" + spec.engine_spec_document().decode()
    return sorted(name for name, form in credential_forms().items() if form in sent)


async def planted_spec() -> tuple[BoxSpec, RecordingTools, RecordingProviders]:
    """A git run's box spec built from M05 and M04 answers that carry both credentials."""
    tools, conn = with_connection()
    tools.planted = GITHUB_TOKEN_VALUE
    providers = RecordingProviders(planted_key=PROVIDER_KEY_VALUE)
    run_id = new_id("run")
    frozen = git_agent(conn.connection_id)
    route = await providers.get_provider_route(run_context_for(run_id), PROVIDER_ID)
    built = box_spec(run_id, frozen, await bound(tools, run_id, frozen), routes=[route])
    return built, tools, providers


async def test_engine_spec_carries_no_token() -> None:
    """M9 copies no form of a credential it is handed into anything it hands M10.

    M05's ``get_connection`` and ``route_specs`` answers and M04's provider route are planted with
    the GitHub token and the provider key in every field M9 is not meant to copy (name, secret
    handle, hosts, upstream URLs, injection schemes). The scan reveals every ``SecretStr`` field of
    the ``BoxSpec`` (``model_dump_json`` prints ``**********``) and reads the engine spec
    document. First it checks the plant took: the answers M9 read really carried the token.
    """
    built, tools, providers = await planted_spec()
    run_ctx = run_context_for(built.run_id)
    cid = next(b.connection_id for b in built.routes if b.connection_id)
    answered = (await tools.get_connection(run_ctx, cid)).model_dump_json()
    answered += "".join(s.model_dump_json() for s in await tools.route_specs(run_ctx, [cid]))
    answered += (await providers.get_provider_route(run_ctx, PROVIDER_ID)).model_dump_json()
    assert GITHUB_TOKEN_VALUE in answered and PROVIDER_KEY_VALUE in answered, "plant did not take"

    assert leaks(built) == [], "a credential form M9 was handed reached the box spec"
    document = json.loads(built.engine_spec_document())
    assert not {"run_token", "broker_token", "fencing"} & set(document)
    assert "planted-run-token" not in built.engine_spec_document().decode()
    assert "api.github.com" not in built.engine_spec_document().decode()


@pytest.mark.parametrize("form", sorted(credential_forms()))
@pytest.mark.parametrize("where", ["run_token", "task_input", "checkout_remote"])
async def test_the_leak_scan_finds_each_form_wherever_it_is_planted(form: str, where: str) -> None:
    """The scan's own control, kept in the suite: each credential form, planted in a
    secret-valued ``BoxSpec`` field (masked by ``model_dump_json``), in the engine spec's input,
    or in the checkout's remote, is found. A scan that missed one would pass the test above."""
    tools, conn = with_connection()
    run_id = new_id("run")
    frozen = git_agent(conn.connection_id)
    git = await bound(tools, run_id, frozen)
    value = credential_forms()[form]
    arguments: dict[str, Any] = {}
    if where == "run_token":
        arguments["run_token"] = SecretStr(value)
    elif where == "task_input":
        arguments["task_input"] = {"message": "hi", "note": value}
    else:
        remote = f"{git.checkout.remote}?x={value}"
        git = replace(git, checkout=git.checkout.model_copy(update={"remote": remote}))
    built = box_spec(run_id, frozen, git, **arguments)
    if where == "run_token":
        assert value not in built.model_dump_json(), "model_dump_json masks it, so must be walked"
    assert form in leaks(built)


async def test_unbound_git_connection_fails_before_any_m05_call() -> None:
    """A ``git`` setting naming a connection the version did not bind is refused by M9 itself,
    before it asks M05 anything: the recorded scope (``bound_connection_ids``) is the only list
    of connections the run may reach."""
    tools, conn = with_connection()
    run_id = new_id("run")
    frozen = git_agent(conn.connection_id, bound=frozenset({"conn_other"}))
    with pytest.raises(GitBindingError):
        await bound(tools, run_id, frozen)
    assert tools.log.calls == []


@pytest.mark.parametrize(
    "setting",
    [
        "conn_x",
        {"connection_id": "conn_x"},
        {"connection_id": "conn_x", "base_ref": ""},
        {"connection_id": "", "base_ref": "main"},
        {"connection_id": "conn_x", "base_ref": "main", "remote": "https://evil.example/x.git"},
        {"connection_id": ["conn_x"], "base_ref": "main"},
    ],
)
def test_a_malformed_git_setting_is_refused(setting: object) -> None:
    """Exactly ``{connection_id, base_ref}``, two non-empty strings: an extra key such as a
    ``remote`` of the agent's choosing is not read, and not silently dropped either."""
    with pytest.raises(GitBindingError):
        git_setting(git_agent("conn_x", git=setting))


async def test_a_connection_outside_the_run_scope_is_m05s_refusal() -> None:
    """The version binds it, but M05's run scope does not hold it: M05's ``auth.forbidden``
    reaches the worker, which fails the run with that code."""
    tools, conn = with_connection()
    tools.bind_all = False
    run_id = new_id("run")
    with pytest.raises(ApiError) as raised:
        await bound(tools, run_id, git_agent(conn.connection_id))
    assert raised.value.code == "auth.forbidden"


async def test_routes_other_than_the_two_templates_are_refused() -> None:
    """A route set missing ``github_git`` (no clone) or carrying a third template is refused,
    rather than a box given routes the contract does not name."""
    tools, conn = with_connection()
    run_id = new_id("run")
    frozen = git_agent(conn.connection_id)
    real = tools.tools.route_specs

    async def only_api(ctx: Any, ids: list[str]) -> Any:
        return [spec for spec in await real(ctx, ids) if spec.template == "github_api"]

    async def doubled(ctx: Any, ids: list[str]) -> Any:
        specs = await real(ctx, ids)
        return [*specs, specs[0]]

    for fake in (only_api, doubled):
        tools.tools.route_specs = fake  # type: ignore[method-assign]
        with pytest.raises(GitBindingError):
            await bound(tools, run_id, frozen)


# --- the run scope -------------------------------------------------------------------------


class _Stop(Exception):
    """Raised by the scripted connection at the run's insert: the test is about what came first."""


class _UpToTheInsert:
    """Lets ``start_run`` claim its idempotency key, and stops at the insert."""

    async def execute(self, statement: Any, params: dict[str, Any]) -> Any:
        if statement is service_module._EXPIRE_KEY:
            return SimpleNamespace(rowcount=0)
        if statement is service_module._CLAIM_KEY:
            return SimpleNamespace(first=lambda: SimpleNamespace(run_id=params["run"]))
        raise _Stop


async def test_run_scope_records_bound_connection() -> None:
    """``record_run_scope`` carries the frozen version's ``bound_connection_ids``, and is sent
    before the run exists: the broker and M03 admit that connection for this run and no other."""
    identity, agents = RecordingIdentity(), StubAgents()
    agents.publish(AGENT_ID, 1, git_agent("conn_bound"))
    service = RunService(engine=cast(AsyncEngine, None), identity=identity, agents=agents)
    caller = context()
    published = current_connection.set(cast(Any, _UpToTheInsert()))
    try:
        with bind_credential(caller), pytest.raises(_Stop):
            await service.start_run(
                caller,
                StartRunRequest(
                    definition=DefinitionRef(kind="agent", id=AGENT_ID, version=1),
                    input={"message": "add HELLO.md"},
                    idempotency_key="slice2-scope",
                ),
            )
    finally:
        current_connection.reset(published)
    [scope] = identity.scopes.values()
    assert isinstance(scope, RunScope)
    assert scope.bound_connection_ids == frozenset({"conn_bound"})
    assert scope.providers == frozenset({PROVIDER_ID})


# --- tool events and the flag --------------------------------------------------------------


class _Run:
    """The run row as ``append_events`` sees it, and every statement it sent after the check."""

    def __init__(self, fencing: int, marked_rows: int = 1) -> None:
        self.fencing = fencing
        #: What the flag update matches: 0 is a generation that moved after the check.
        self.marked_rows = marked_rows
        self.claim_reads: list[Any] = []
        self.sent: list[tuple[Any, dict[str, Any]]] = []

    async def execute(self, statement: Any, params: dict[str, Any]) -> Any:
        if statement is gate_module._DEFINITION:
            # The untrusted marking's read of the run's pin (P3-5d), before the transaction's
            # check: an agent run of version 1, which ``append`` publishes with no tools.
            pin = SimpleNamespace(
                definition_kind="agent",
                definition_id=AGENT_ID,
                definition_version=1,
                test_snapshot_id=None,
            )
            return SimpleNamespace(one_or_none=lambda: pin)
        if statement in (service_module._CLAIM, service_module._CLAIM_LOCKED):
            self.claim_reads.append(statement)
            row = SimpleNamespace(
                fencing=self.fencing,
                status="running",
                box_id="box_1",
                summary_only=False,
                kind="agent",
            )
            return SimpleNamespace(one_or_none=lambda: row)
        self.sent.append((statement, params))
        if statement is service_module._MARK_UNTRUSTED:
            return SimpleNamespace(rowcount=self.marked_rows)
        return SimpleNamespace(rowcount=1)


@pytest.fixture
def stored(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """The event types ``insert_events`` was handed, in order."""
    types: list[str] = []

    async def insert_events(_conn: Any, _tenant: str, _run: str, events: Any, _actor: Any) -> list:
        types.extend(event.type for event in events)
        return []

    monkeypatch.setattr(service_module, "insert_events", insert_events)
    return types


async def append(run: _Run, run_id: str, fencing: int, events: list[RunEventIn]) -> None:
    ctx = run_context_for(run_id)
    agents = StubAgents()
    agents.publish(AGENT_ID, 1, frozen_agent())
    service = RunService(
        engine=cast(AsyncEngine, None), identity=RecordingIdentity(), agents=agents
    )
    published = current_connection.set(cast(Any, run))
    try:
        with bind_credential(ctx):
            await service.append_events(ctx, run_id, fencing, events)
    finally:
        current_connection.reset(published)


def tool_events(tool_id: str = "files.write", untrusted: bool = False) -> list[RunEventIn]:
    started = {"tool_id": tool_id, "schema_version": 1, "input": {"path": "HELLO.md"}}
    return [
        RunEventIn(type="run.tool_call.started", payload=started),
        RunEventIn(
            type="run.tool_call.completed",
            payload={**started, "output": {"written": 12}, "untrusted": untrusted},
        ),
    ]


def marked(run: _Run) -> list[dict[str, Any]]:
    return [params for statement, params in run.sent if statement is service_module._MARK_UNTRUSTED]


async def test_tool_call_events_admitted_with_fencing(stored: list[str]) -> None:
    """The two tool events are box-reportable and stored at the claim's generation; at a stale
    one nothing is stored and the box is told ``run_operation.stale_fencing``."""
    run_id = new_id("run")
    run = _Run(fencing=2)
    with pytest.raises(ApiError) as raised:
        await append(run, run_id, 1, tool_events())
    assert raised.value.code == "run_operation.stale_fencing"
    assert stored == [] and run.sent == []

    await append(run, run_id, 2, tool_events())
    assert stored == ["run.tool_call.started", "run.tool_call.completed"]
    assert marked(run) == [], "files.write reads nothing from outside"


async def test_marked_untrusted_sets_run_flag(stored: list[str]) -> None:
    """``run.input.marked_untrusted`` sets ``untrusted_input_seen`` in the same transaction as
    the event, at the claim's generation; the statement only ever sets the flag to true."""
    run_id = new_id("run")
    run = _Run(fencing=3)
    event = RunEventIn(
        type="run.input.marked_untrusted",
        payload={"source": "tool_result", "ref": "files.list"},
    )
    await append(run, run_id, 3, [event])
    assert stored == ["run.input.marked_untrusted"]
    [params] = marked(run)
    assert params["fencing"] == 3
    assert params["id"] == str(to_uuid(run_id, "run"))
    statement = str(service_module._MARK_UNTRUSTED)
    assert "SET untrusted_input_seen = true" in statement
    assert "fencing = :fencing" in statement


@pytest.mark.parametrize("tool_id", ["files.list", "files.read", "git.open_pull_request"])
async def test_an_outside_tool_completion_sets_the_flag_whatever_the_box_says(
    stored: list[str], tool_id: str
) -> None:
    """Judged by M9 from the tool id (S10-2), never from the box's ``untrusted`` field: an engine
    that reports ``untrusted: false`` and skips ``run.input.marked_untrusted`` still sets it."""
    run = _Run(fencing=1)
    await append(run, new_id("run"), 1, tool_events(tool_id, untrusted=False))
    assert len(marked(run)) == 1


async def test_an_ordinary_batch_does_not_touch_the_flag(stored: list[str]) -> None:
    """The negative control: log lines and progress send no update at all."""
    run = _Run(fencing=1)
    await append(
        run,
        new_id("run"),
        1,
        [
            RunEventIn(type="run.log.appended", payload={"line": "cloned"}),
            RunEventIn(
                type="run.tool_call.completed", payload={"tool_id": ["files.read"], "output": {}}
            ),
        ],
    )
    assert marked(run) == []


async def test_append_reads_the_claim_under_a_row_lock(stored: list[str]) -> None:
    """The fencing is checked on a locked row, so no claim, reap or run end can move the
    generation between the check and the writes that depend on it."""
    run = _Run(fencing=1)
    await append(run, new_id("run"), 1, tool_events("files.read"))
    assert run.claim_reads == [service_module._CLAIM_LOCKED]
    assert str(service_module._CLAIM_LOCKED).rstrip().endswith("FOR UPDATE")


async def test_a_flag_update_matching_no_row_fails_the_append_as_stale(stored: list[str]) -> None:
    """The flag update matches the fencing again; matching no row is a stale claim, and the
    append fails (its events roll back with the transaction) instead of storing outside input
    on a run whose flag was never set."""
    run = _Run(fencing=1, marked_rows=0)
    with pytest.raises(ApiError) as raised:
        await append(run, new_id("run"), 1, tool_events("files.list"))
    assert raised.value.code == "run_operation.stale_fencing"
    assert "NOT untrusted_input_seen" not in str(service_module._MARK_UNTRUSTED), (
        "an already-set flag must still match one row, or a second report reads as stale"
    )
