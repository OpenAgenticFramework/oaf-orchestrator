# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The meta assistant's runs (P3-5b, R12, R20) against a real database: what a start records, what
its credential may read, and the box its claim builds from M15's definition (glue#377).

The assistant run's credential is planted as M1 would mint it (a ``run`` credential whose subject is
the run), so what its reads see is decided by this module from the run's own row, as in production.
"""

import json
import uuid
from decimal import Decimal

import psycopg
import pytest
from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m01_identity import serving_operation
from oaf_kernel.contracts.m06_agents import MAX_RUN_TIME_LONG_LIVED_DEFAULT_S
from oaf_kernel.contracts.m09_orchestrator import (
    STEP_ITEMS_ON_BEHALF_OF_OPERATION,
    DefinitionRef,
    RunEventIn,
    RunFilter,
    StartRunRequest,
)
from oaf_kernel.contracts.m15_assistant import ASSISTANT_ALLOWED_OPERATIONS
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id, to_uuid
from oaf_kernel.pagination import PageParams

from tests.db.support import AGENT_ID, Wiring, start_request, wiring
from tests.dbfixtures import Credential, Rows
from tests.fakes import (
    ASSISTANT_MODEL,
    ASSISTANT_PACKAGE_COPY,
    IMAGE_DIGEST,
    PROVIDER_ID,
    WORKFLOW_ID,
    frozen_agent,
    frozen_workflow,
)
from tests.interpreter.support import edge, node

#: Every item leaves ``check`` by ``true``, so ``big`` records both as its output.
ALL_BIG = frozen_workflow(
    [
        node("manual", "trigger.manual"),
        node("check", "logic.if", condition="item.n > 0"),
        node("big", "logic.merge", inputs=1),
        node("small", "logic.merge", inputs=1),
    ],
    [
        edge("manual", "check"),
        edge("check", "big", "true", "in_1"),
        edge("check", "small", "false", "in_1"),
    ],
)


def workflow_start(key: str) -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(kind="workflow", id=WORKFLOW_ID, version=1),
        input={"items": [{"n": 1}, {"n": 2}]},
        idempotency_key=key,
    )


async def _drive(kit: Wiring) -> None:
    active = await kit.worker.claim_and_start()
    assert active is not None
    await kit.worker.drive(active)


def _assistant_start(key: str = "conv-1", conversation: str | None = "cnv_1") -> StartRunRequest:
    return StartRunRequest(
        definition=DefinitionRef(kind="assistant", id="assistant", version=2),
        # As oaf-api sends it: the mode, the target, and the model M15 read at this start (R22).
        input={
            "mode": "build_agent",
            "target_id": None,
            "model": ASSISTANT_MODEL.model_dump(mode="json"),
        },
        conversation_id=conversation,
        idempotency_key=key,
    )


def _run_credential(rows: Rows, tenant_of: Credential, run_id: str) -> Credential:
    """The run's own credential, as M1's mint gives it: kind ``run``, subject the run."""
    return rows.credential(
        "run",
        tenant=to_uuid(tenant_of.tenant_id, "ten"),
        subject=to_uuid(run_id, "run"),
    )


def _user(credential: Credential) -> str:
    return credential.context().actor.id


async def test_an_assistant_start_records_the_on_behalf_of_scope(
    app_engine, worker_engine, rows: Rows, mint: str, su: psycopg.Connection
) -> None:
    kit = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    run = await kit.service.start_run(builder.context(), _assistant_start())
    scope = kit.identity.scopes[run.id]
    assert scope.on_behalf_of_user_id == _user(builder)
    assert scope.allowed_operations == ASSISTANT_ALLOWED_OPERATIONS
    assert scope.version_ref == "assistant:assistant:2"
    # R22: the one provider of the model M15 read at the start, and nothing bound or pinned.
    assert (scope.providers, scope.bound_connection_ids, scope.child_refs) == (
        frozenset({ASSISTANT_MODEL.provider_id}),
        frozenset(),
        frozenset(),
    )
    assert ("m01", "authorize", "assistant.converse") in kit.log.calls
    assert run.kind == "agent" and run.definition.kind == "assistant"
    found = su.execute(
        "SELECT conversation_id FROM m09_orchestrator.runs WHERE id = %s",
        (to_uuid(run.id, "run"),),
    ).fetchone()
    assert found == ("cnv_1",)
    # The same key from the same session is the same run, with no second scope.
    again = await kit.service.start_run(builder.context(), _assistant_start())
    assert again.id == run.id and kit.log.operations().count("record_run_scope") == 1
    # The table holds the rule too: no other kind of run carries a conversation.
    other = await kit.service.start_run(builder.context(), start_request(key="plain"))
    with pytest.raises(psycopg.errors.CheckViolation):
        su.execute(
            "UPDATE m09_orchestrator.runs SET conversation_id = 'cnv_x' WHERE id = %s",
            (to_uuid(other.id, "run"),),
        )


async def test_an_assistant_run_takes_every_message_of_its_conversation(
    app_engine, worker_engine, rows: Rows, mint: str, su: psycopg.Connection
) -> None:
    """oaf-orchestrator#115: M15 sends each message of a conversation as an input to its one run
    (``sendRunInput``), so the run is stored long-lived, with the long-lived run time (M15's
    ``LIMITS``). A one-shot agent run started by the same session still refuses input."""
    kit = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    run = await kit.service.start_run(builder.context(), _assistant_start())
    stored = su.execute(
        "SELECT long_lived, max_run_time_s FROM m09_orchestrator.runs WHERE id = %s",
        (to_uuid(run.id, "run"),),
    ).fetchone()
    assert stored == (True, MAX_RUN_TIME_LONG_LIVED_DEFAULT_S)
    first = await kit.service.send_input(
        builder.context(), run.id, {"kind": "message", "text": "why did it fail?"}
    )
    second = await kit.service.send_input(
        builder.context(), run.id, {"kind": "message", "text": "and how do I fix it?"}
    )
    assert (first.seq, second.seq) == (1, 2)

    plain = await kit.service.start_run(builder.context(), start_request(key="one-shot"))
    with pytest.raises(ApiError) as refused:
        await kit.service.send_input(builder.context(), plain.id, {"message": "planted"})
    assert (refused.value.code, refused.value.status) == ("run.not_long_lived", 409)


async def test_an_assistant_start_is_refused_unless_it_is_a_sessions_for_the_assistant(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    kit = wiring(app_engine, worker_engine)
    session = rows.credential("session")
    with pytest.raises(ApiError) as key:
        await kit.service.start_run(rows.credential("api_key").context(), _assistant_start())
    assert (key.value.code, key.value.status) == ("auth.forbidden", 403)
    with pytest.raises(ApiError) as no_conversation:
        await kit.service.start_run(session.context(), _assistant_start(conversation=None))
    assert no_conversation.value.code == "request.validation"
    other = _assistant_start().model_copy(
        update={"definition": DefinitionRef(kind="assistant", id="not-the-assistant", version=2)}
    )
    with pytest.raises(ApiError) as unknown:
        await kit.service.start_run(session.context(), other)
    assert unknown.value.code == "run.definition_not_found"
    # No model, or something that is not a model: the run could reach no provider (R22).
    for planted in ({}, {"model": None}, {"model": {"provider_id": "x", "model_name": "y"}}):
        bad = _assistant_start(key=f"bad-{len(str(planted))}").model_copy(
            update={"input": {"mode": "build_agent", **planted}}
        )
        with pytest.raises(ApiError) as no_model:
            await kit.service.start_run(session.context(), bad)
        assert (no_model.value.code, no_model.value.details) == (
            "request.validation",
            {"field": "input.model"},
        ), planted
    assert kit.identity.scopes == {}, "a refused start records no scope"


async def test_assistant_run_reads_only_runs_its_user_may_see(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    kit: Wiring = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    tenant = to_uuid(builder.tenant_id, "ten")
    admin = rows.credential("session", tenant=tenant)
    kit.identity.roles[(builder.tenant_id, _user(admin))] = "admin"
    kit.identity.roles[(builder.tenant_id, _user(builder))] = "builder"
    mine = (await kit.service.start_run(builder.context(), start_request(key="mine"))).id
    theirs = (await kit.service.start_run(admin.context(), start_request(key="theirs"))).id

    run = await kit.service.start_run(builder.context(), _assistant_start("conv-b"))
    assistant = _run_credential(rows, builder, run.id).context()
    assert (await kit.service.get_run(assistant, mine)).id == mine
    with pytest.raises(ApiError) as hidden:
        await kit.service.get_run(assistant, theirs)
    assert (hidden.value.code, hidden.value.status) == ("auth.forbidden", 403)
    listed = await kit.service.list_runs(assistant, RunFilter(), PageParams(limit=100))
    seen = {r.id for r in listed.items}
    assert mine in seen and run.id in seen and theirs not in seen
    assert (await kit.service.read_events(assistant, mine, None, 10)).items
    with pytest.raises(ApiError) as events_hidden:
        await kit.service.read_events(assistant, theirs, None, 10)
    assert events_hidden.value.code == "auth.forbidden"
    # A run id that does not exist is refused the same way: no probing of the tenant's ids.
    with pytest.raises(ApiError) as missing:
        await kit.service.get_run(assistant, new_id("run"))
    assert missing.value.code == "auth.forbidden"

    # An admin's assistant sees what the admin sees.
    admins_run = await kit.service.start_run(admin.context(), _assistant_start("conv-a"))
    admins = _run_credential(rows, admin, admins_run.id).context()
    assert (await kit.service.get_run(admins, mine)).id == mine
    every = await kit.service.list_runs(admins, RunFilter(), PageParams(limit=100))
    assert {mine, theirs} <= {r.id for r in every.items}
    # Its user's role is read now, not when the run started: demoted, it sees only their own.
    kit.identity.roles[(builder.tenant_id, _user(admin))] = "builder"
    with pytest.raises(ApiError):
        await kit.service.get_run(admins, mine)

    # Any other run credential still reads only its own run.
    plain = _run_credential(rows, builder, mine).context()
    for read in (
        kit.service.get_run(plain, theirs),
        kit.service.read_events(plain, theirs, None, 10),
    ):
        with pytest.raises(ApiError) as own_only:
            await read
        assert (own_only.value.code, own_only.value.status) == ("auth.forbidden", 403)
    own = await kit.service.list_runs(plain, RunFilter(), PageParams(limit=100))
    assert {r.id for r in own.items} == {mine}
    # Another tenant's assistant run sees nothing of this tenant: the wall holds under the view.
    stranger = rows.credential("session", tenant=uuid.uuid4())
    kit.identity.roles[(stranger.tenant_id, _user(stranger))] = "owner"
    far = await kit.service.start_run(stranger.context(), _assistant_start("conv-s"))
    far_ctx = _run_credential(rows, stranger, far.id).context()
    with pytest.raises(ApiError):
        await kit.service.get_run(far_ctx, mine)
    far_list = await kit.service.list_runs(far_ctx, RunFilter(), PageParams(limit=100))
    assert {r.id for r in far_list.items} == {far.id}


async def test_list_runs_tells_an_assistant_run_apart_and_pages_the_filtered_runs(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """``definition_kind`` reads the definition, so an assistant run (run kind ``agent``) is
    filtered apart from an agent's; with ``started_by`` too, both are in the query before the
    page, so every page but the last is full and the cursor walks the filtered runs in order."""
    kit: Wiring = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    other = rows.credential("session", tenant=to_uuid(builder.tenant_id, "ten"))
    builders_assistants: list[str] = []
    for i in range(5):
        await kit.service.start_run(builder.context(), start_request(key=f"agent-{i}"))
        run = await kit.service.start_run(builder.context(), _assistant_start(f"b-{i}", f"cb{i}"))
        builders_assistants.append(run.id)
        await kit.service.start_run(other.context(), _assistant_start(f"o-{i}", f"co{i}"))
    assert (await kit.service.get_run(builder.context(), builders_assistants[0])).kind == "agent"

    pages: list[list[str]] = []
    cursor: str | None = None
    for _page in range(10):
        page = await kit.service.list_runs(
            builder.context(),
            RunFilter(definition_kind="assistant", started_by=_user(builder)),
            PageParams(limit=2, cursor=cursor),
        )
        pages.append([r.id for r in page.items])
        assert all(r.started_by.id == _user(builder) for r in page.items)
        assert all(r.definition.kind == "assistant" for r in page.items)
        cursor = page.next_cursor
        if cursor is None:
            break
    assert [len(page) for page in pages] == [2, 2, 1]
    assert [run for page in pages for run in page] == list(reversed(builders_assistants))

    agents = await kit.service.list_runs(
        builder.context(), RunFilter(definition_kind="agent"), PageParams(limit=100)
    )
    assert len(agents.items) == 5
    assert {r.definition.kind for r in agents.items} == {"agent"}
    every_assistant = await kit.service.list_runs(
        builder.context(), RunFilter(definition_kind="assistant"), PageParams(limit=100)
    )
    assert len(every_assistant.items) == 10


async def test_list_runs_filters_on_definition_kind_and_started_by(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """Section 7 (M9 amendment 2026-12-17): an assistant run is selected by
    ``definition_kind="assistant"`` and not by ``agent``; ``started_by`` selects one actor's runs;
    the two filters combine; a filtered page holds ``limit`` rows and its cursor resumes without gap
    or duplicate.

    Two actors each start agent and assistant runs, interleaved, so a filter applied to a page
    instead of the query would leave short pages and the walk would not be the filtered runs."""
    kit: Wiring = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    other = rows.credential("session", tenant=to_uuid(builder.tenant_id, "ten"))
    ctx = builder.context()
    agents: dict[str, list[str]] = {_user(builder): [], _user(other): []}
    assistants: dict[str, list[str]] = {_user(builder): [], _user(other): []}
    for i in range(5):
        for who in (builder, other):
            starter = who.context()
            run = await kit.service.start_run(starter, start_request(key=f"a-{_user(who)}-{i}"))
            agents[_user(who)].append(run.id)
            run = await kit.service.start_run(
                starter, _assistant_start(f"s-{_user(who)}-{i}", f"c-{_user(who)}-{i}")
            )
            assistants[_user(who)].append(run.id)
    every_agent = {r for ids in agents.values() for r in ids}
    every_assistant = {r for ids in assistants.values() for r in ids}
    assert (await kit.service.get_run(ctx, next(iter(every_assistant)))).kind == "agent"

    async def listed(filters: RunFilter) -> set[str]:
        page = await kit.service.list_runs(ctx, filters, PageParams(limit=100))
        assert page.next_cursor is None
        return {r.id for r in page.items}

    async def walk(filters: RunFilter, limit: int) -> list[list[str]]:
        pages: list[list[str]] = []
        cursor: str | None = None
        for _page in range(20):
            page = await kit.service.list_runs(ctx, filters, PageParams(limit=limit, cursor=cursor))
            pages.append([r.id for r in page.items])
            cursor = page.next_cursor
            if cursor is None:
                return pages
        raise AssertionError("the cursor never ended")

    # An assistant run is selected by definition_kind="assistant" and not by agent.
    assert await listed(RunFilter(definition_kind="assistant")) == every_assistant
    assert await listed(RunFilter(definition_kind="agent")) == every_agent
    assert await listed(RunFilter(agent_id=AGENT_ID)) == every_agent
    assert await listed(RunFilter(agent_id="assistant")) == set()

    # started_by selects one actor's runs.
    for who in (builder, other):
        mine = set(agents[_user(who)]) | set(assistants[_user(who)])
        assert await listed(RunFilter(started_by=_user(who))) == mine
    assert await listed(RunFilter(started_by="usr_nobody")) == set()

    # The two filters combine.
    for who in (builder, other):
        assert await listed(RunFilter(definition_kind="assistant", started_by=_user(who))) == set(
            assistants[_user(who)]
        )
        assert await listed(RunFilter(definition_kind="agent", started_by=_user(who))) == set(
            agents[_user(who)]
        )

    # A filtered page holds `limit` rows and the cursor resumes without gap or duplicate.
    queued = {  # oldest first: the starts above alternate builder, other, agent, assistant
        _user(who): [
            r for pair in zip(agents[_user(who)], assistants[_user(who)], strict=True) for r in pair
        ]
        for who in (builder, other)
    }
    for filters, want in (
        (RunFilter(definition_kind="assistant"), None),
        (RunFilter(started_by=_user(builder)), queued[_user(builder)]),
        (
            RunFilter(definition_kind="assistant", started_by=_user(other)),
            assistants[_user(other)],
        ),
    ):
        pages = await walk(filters, 3)
        flat = [run for page in pages for run in page]
        assert len(flat) == len(set(flat)), "no duplicate"
        assert all(len(page) == 3 for page in pages[:-1]), "every page but the last is full"
        assert 0 < len(pages[-1]) <= 3
        if want is None:
            assert set(flat) == every_assistant
        else:
            assert flat == list(reversed(want)), "no gap, newest first"


async def test_a_run_credential_lists_only_runs_get_run_answers_with_the_same_starter(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """Visibility holds under the new fields and filters: whatever a run credential lists,
    ``getRun`` answers for it with the same ``started_by``, and a filter naming another user's
    runs never widens what it sees."""
    kit: Wiring = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    tenant = to_uuid(builder.tenant_id, "ten")
    admin = rows.credential("session", tenant=tenant)
    kit.identity.roles[(builder.tenant_id, _user(admin))] = "admin"
    kit.identity.roles[(builder.tenant_id, _user(builder))] = "builder"
    mine = (await kit.service.start_run(builder.context(), start_request(key="mine"))).id
    theirs = (await kit.service.start_run(admin.context(), start_request(key="theirs"))).id
    run = await kit.service.start_run(builder.context(), _assistant_start("conv-v"))
    assistant = _run_credential(rows, builder, run.id).context()
    plain = _run_credential(rows, builder, mine).context()

    for ctx in (assistant, plain):
        for filters in (
            RunFilter(),
            RunFilter(started_by=_user(admin)),
            RunFilter(started_by=_user(builder)),
            RunFilter(definition_kind="agent"),
            RunFilter(definition_kind="assistant"),
        ):
            listed = await kit.service.list_runs(ctx, filters, PageParams(limit=100))
            assert theirs not in {r.id for r in listed.items}, filters
            for item in listed.items:
                assert item.started_by == (await kit.service.get_run(ctx, item.id)).started_by

    by_admin = await kit.service.list_runs(
        assistant, RunFilter(started_by=_user(admin)), PageParams(limit=100)
    )
    assert by_admin.items == []
    by_builder = await kit.service.list_runs(
        assistant, RunFilter(started_by=_user(builder)), PageParams(limit=100)
    )
    assert {r.id for r in by_builder.items} == {mine, run.id}
    own = await kit.service.list_runs(plain, RunFilter(definition_kind="agent"), PageParams())
    assert [r.id for r in own.items] == [mine]
    assert own.items[0].started_by.id == _user(builder)


def _draft_test(
    key: str, snapshot_id: str = "snp_obo_1", *, thread_key: str | None = None
) -> StartRunRequest:
    """What M06's ``startAgentTestRun`` sends M9 for the assistant (oaf-api ``m06_agents``)."""
    return StartRunRequest(
        definition=DefinitionRef(kind="agent", id=AGENT_ID, test_snapshot_id=snapshot_id),
        input={"message": "try it"},
        test=True,
        idempotency_key=key,
        thread_key=thread_key,
    )


async def test_an_assistant_starts_its_users_test_run_of_a_draft_through_m06(
    app_engine, worker_engine, rows: Rows, mint: str, su: psycopg.Connection
) -> None:
    """OpenAgenticFramework#76: the assistant's approved ``startAgentTestRun`` reaches M9 under
    its own run credential, through the internal door. Contract M9 section 2 admits it as "a test
    run through M06/M08, started for the on-behalf-of user": a root run of that user's, decided by
    M1 as ``agent.test`` on the agent while ``startAgentTestRun`` is served, never as a child."""
    kit = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    user = _user(builder)
    run = await kit.service.start_run(builder.context(), _assistant_start("conv-t"))
    assistant = _run_credential(rows, builder, run.id).context()
    kit.agents.freeze("snp_obo_1", frozen_agent())

    test = await kit.service.start_run(assistant, _draft_test("agent-test-run:1"), internal=True)
    # M1 decided the operation the assistant serves, for its user, on this agent.
    assert kit.identity.targets[-1] == ("agent.test", "agent", AGENT_ID)
    assert kit.identity.operations[-1] == "startAgentTestRun"
    assert ("m01", "authorize", "agent.run") not in kit.log.calls
    assert test.definition.test_snapshot_id == "snp_obo_1" and test.definition.version is None
    stored = su.execute(
        "SELECT started_by_kind, started_by_id, parent_run_id, root_run_id = id, test, awaited "
        "FROM m09_orchestrator.runs WHERE id = %s",
        (to_uuid(test.id, "run"),),
    ).fetchone()
    assert stored == ("user", user, None, True, True, True)
    scope = kit.identity.scopes[test.id]
    assert scope.version_ref == f"agent:{AGENT_ID}:snp_obo_1"
    assert scope.started_by == user and scope.on_behalf_of_user_id is None
    assert scope.allowed_operations is None and scope.child_refs == frozenset()
    # The run is the user's: the assistant reads it through its user's view, and so does the user.
    assert (await kit.service.get_run(assistant, test.id)).id == test.id
    assert (await kit.service.get_run(builder.context(), test.id)).id == test.id
    # M06's retry with the same key is the same run, with no second scope.
    again = await kit.service.start_run(assistant, _draft_test("agent-test-run:1"), internal=True)
    assert again.id == test.id and kit.log.operations().count("record_run_scope") == 2

    # An assistant run that has read outside text hands that to the test run it starts.
    su.execute(
        "UPDATE m09_orchestrator.runs SET untrusted_input_seen = true WHERE id = %s",
        (to_uuid(run.id, "run"),),
    )
    kit.agents.freeze("snp_obo_2", frozen_agent())
    tainted = await kit.service.start_run(
        assistant, _draft_test("agent-test-run:2", "snp_obo_2"), internal=True
    )
    flagged = su.execute(
        "SELECT untrusted_input_seen FROM m09_orchestrator.runs WHERE id = %s",
        (to_uuid(tainted.id, "run"),),
    ).fetchone()
    assert flagged == (True,)

    # M1 refusing the user refuses the start, and nothing is recorded.
    kit.identity.allow = False
    kit.agents.freeze("snp_obo_3", frozen_agent())
    with pytest.raises(ApiError) as refused:
        await kit.service.start_run(
            assistant, _draft_test("agent-test-run:3", "snp_obo_3"), internal=True
        )
    assert (refused.value.code, refused.value.status) == ("auth.forbidden", 403)
    assert kit.log.operations().count("record_run_scope") == 3


async def test_a_run_credentials_test_of_a_draft_is_otherwise_still_a_child_start(
    app_engine, worker_engine, rows: Rows, mint: str, su: psycopg.Connection
) -> None:
    """The pin rule is unchanged for everything but the one shape above: the same request
    through the public door, and from an ordinary agent run through either door, is a child start,
    and a run pins no draft (``run.child_not_pinned``)."""
    kit = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    run = await kit.service.start_run(builder.context(), _assistant_start("conv-p"))
    assistant = _run_credential(rows, builder, run.id).context()
    plain_run = await kit.service.start_run(builder.context(), start_request(key="plain"))
    plain = _run_credential(rows, builder, plain_run.id).context()
    kit.agents.freeze("snp_obo_1", frozen_agent())
    scopes_before = dict(kit.identity.scopes)

    refusals = [
        # The assistant's credential straight at the public door: no approval was used up.
        kit.service.start_run(assistant, _draft_test("public-1")),
        # An ordinary agent run, even through the internal door.
        kit.service.start_run(plain, _draft_test("plain-1"), internal=True),
        kit.service.start_run(plain, _draft_test("plain-2")),
    ]
    for attempt in refusals:
        with pytest.raises(ApiError) as refused:
            await attempt
        assert (refused.value.code, refused.value.status) == ("run.child_not_pinned", 403)
    # An assistant test run is one turn on a snapshot and opens nobody's thread.
    with pytest.raises(ApiError) as threaded:
        await kit.service.start_run(
            assistant, _draft_test("thread-1", thread_key="t-1"), internal=True
        )
    assert (threaded.value.code, threaded.value.details) == (
        "request.validation",
        {"field": "thread_key"},
    )
    assert kit.identity.scopes == scopes_before, "a refused start records no scope"
    count = su.execute(
        "SELECT count(*) FROM m09_orchestrator.runs WHERE test_snapshot_id IS NOT NULL"
    ).fetchone()
    assert count == (0,)


def _workflow_draft_test(key: str, snapshot_id: str = "wfs_obo_1") -> StartRunRequest:
    """What M08's ``startWorkflowTestRun`` sends M9 for the assistant (oaf-api ``m08_workflows``
    ``tests_runner``)."""
    return StartRunRequest(
        definition=DefinitionRef(
            kind="workflow", id=WORKFLOW_ID, version=None, test_snapshot_id=snapshot_id
        ),
        input={"items": [{"n": 1}]},
        test=True,
        idempotency_key=key,
    )


async def test_an_assistant_starts_its_users_test_run_of_a_workflow_draft_through_m08(
    app_engine, worker_engine, rows: Rows, mint: str, su: psycopg.Connection
) -> None:
    """oaf-api#594: the assistant's approved ``startWorkflowTestRun`` reaches M9 under its own run
    credential, through the internal door, exactly as ``startAgentTestRun`` does. Before this it
    was a child start, refused ``run.child_not_pinned``. A root run of the user's, decided by M1 as
    ``workflow.edit`` on the workflow while ``startWorkflowTestRun`` is served."""
    kit = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    user = _user(builder)
    run = await kit.service.start_run(builder.context(), _assistant_start("conv-w"))
    assistant = _run_credential(rows, builder, run.id).context()
    kit.workflows.snapshots["wfs_obo_1"] = ALL_BIG.model_copy(deep=True)

    test = await kit.service.start_run(
        assistant, _workflow_draft_test("workflow-test-run:1"), internal=True
    )
    assert kit.identity.targets[-1] == ("workflow.edit", "workflow", WORKFLOW_ID)
    assert kit.identity.operations[-1] == "startWorkflowTestRun"
    assert test.definition.test_snapshot_id == "wfs_obo_1" and test.definition.version is None
    stored = su.execute(
        "SELECT kind, started_by_kind, started_by_id, parent_run_id, root_run_id = id, test "
        "FROM m09_orchestrator.runs WHERE id = %s",
        (to_uuid(test.id, "run"),),
    ).fetchone()
    assert stored == ("workflow", "user", user, None, True, True)
    scope = kit.identity.scopes[test.id]
    assert scope.version_ref == f"workflow:{WORKFLOW_ID}:wfs_obo_1"
    assert scope.started_by == user and scope.on_behalf_of_user_id is None
    # The run is the user's: the assistant and the user both read it.
    assert (await kit.service.get_run(assistant, test.id)).id == test.id
    assert (await kit.service.get_run(builder.context(), test.id)).id == test.id
    # M08's retry with the same key is the same run.
    again = await kit.service.start_run(
        assistant, _workflow_draft_test("workflow-test-run:1"), internal=True
    )
    assert again.id == test.id

    # An assistant run that has read outside text hands that to the test run it starts.
    su.execute(
        "UPDATE m09_orchestrator.runs SET untrusted_input_seen = true WHERE id = %s",
        (to_uuid(run.id, "run"),),
    )
    kit.workflows.snapshots["wfs_obo_2"] = ALL_BIG.model_copy(deep=True)
    tainted = await kit.service.start_run(
        assistant, _workflow_draft_test("workflow-test-run:2", "wfs_obo_2"), internal=True
    )
    flagged = su.execute(
        "SELECT untrusted_input_seen FROM m09_orchestrator.runs WHERE id = %s",
        (to_uuid(tainted.id, "run"),),
    ).fetchone()
    assert flagged == (True,)

    # M1 refusing the user refuses the start, as "not there", and nothing is recorded.
    scopes = len(kit.identity.scopes)
    kit.identity.allow = False
    kit.workflows.snapshots["wfs_obo_3"] = ALL_BIG.model_copy(deep=True)
    with pytest.raises(ApiError) as refused:
        await kit.service.start_run(
            assistant, _workflow_draft_test("workflow-test-run:3", "wfs_obo_3"), internal=True
        )
    assert refused.value.code == "run.definition_not_found"
    assert len(kit.identity.scopes) == scopes


async def test_a_run_credentials_test_of_a_workflow_draft_is_otherwise_still_a_child_start(
    app_engine, worker_engine, rows: Rows, mint: str, su: psycopg.Connection
) -> None:
    """The same workflow request through the public door, and from an ordinary run through
    either door, is still a child start held to the pin."""
    kit = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    run = await kit.service.start_run(builder.context(), _assistant_start("conv-wp"))
    assistant = _run_credential(rows, builder, run.id).context()
    plain_run = await kit.service.start_run(builder.context(), start_request(key="plain-w"))
    plain = _run_credential(rows, builder, plain_run.id).context()
    kit.workflows.snapshots["wfs_obo_1"] = ALL_BIG.model_copy(deep=True)
    for attempt in (
        kit.service.start_run(assistant, _workflow_draft_test("public-w")),
        kit.service.start_run(plain, _workflow_draft_test("plain-w1"), internal=True),
        kit.service.start_run(plain, _workflow_draft_test("plain-w2")),
    ):
        with pytest.raises(ApiError) as refused:
            await attempt
        assert (refused.value.code, refused.value.status) == ("run.child_not_pinned", 403)
    count = su.execute(
        "SELECT count(*) FROM m09_orchestrator.runs WHERE test_snapshot_id IS NOT NULL"
    ).fetchone()
    assert count == (0,)


async def test_an_assistant_runs_claim_builds_its_box_from_m15s_definition(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """glue#377: the claim reads the definition with the run's own credential, before the box,
    and the box carries its prompt, its ``assistant_conversation`` binding, the model the run
    started on (the route of that one provider), its limits, and the minimal engine."""
    kit = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    run = await kit.service.start_run(builder.context(), _assistant_start())
    kit.assistant.conversations[run.id] = "cnv_1"
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run.id and active.verdict is None
    ops = kit.log.operations()
    assert ops.index("get_assistant_definition") < ops.index("start_box")
    assert ("m15", "get_assistant_definition", run.id) in kit.log.calls
    assert ("m04", "get_provider_route", PROVIDER_ID) in kit.log.calls
    spec = kit.runner.specs[-1]
    assert spec.kind == "agent" and spec.image == IMAGE_DIGEST
    assert [r.provider_id for r in spec.routes] == [PROVIDER_ID]
    assert spec.limits.run_time_s == MAX_RUN_TIME_LONG_LIVED_DEFAULT_S
    assert spec.idle_pause_s == kit.assistant.limits.idle_pause_s
    document = json.loads(spec.engine_spec_document())
    assert document["memory_binding"] == {
        "kind": "assistant_conversation",
        "conversation_id": "cnv_1",
    }
    definition = document["definition"]
    assert definition["configuration"]["prompt"] == "You are the workspace's assistant."
    assert definition["model"]["model"] == ASSISTANT_MODEL.model_dump(mode="json")
    assert definition["model"]["provider_ids"] == [PROVIDER_ID]
    assert definition["engine_id"] == "minimal" and definition["long_lived"] is True
    # oaf-orchestrator#6: the tools are the oaf/assistant copy M15 fixed for the run, and the box
    # mounts that one package version, the same pin get_run_pins answers for the run.
    version, digest = ASSISTANT_PACKAGE_COPY
    assert {(t["pin"]["package"], t["pin"]["package_version"]) for t in definition["tools"]} == {
        ("oaf/assistant", version)
    }
    assert all(t["approval_off"] for t in definition["tools"])
    assert [(p.package, p.version, p.identity_digest) for p in spec.packages] == [
        ("oaf/assistant", version, digest)
    ]
    box = _run_credential(rows, builder, run.id).context()
    pins = await kit.service.get_run_pins(box, run.id)
    assert pins.packages == list(spec.packages)
    assert document["limits"]["max_steps"] == 200
    assert document["task_input"]["mode"] == "build_agent"
    assert "conversation" not in document


async def test_an_assistant_box_never_outlives_the_stored_run_time(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """The definition narrows the run time; it never widens what the start stored."""
    kit = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    kit.assistant.limits = kit.assistant.limits.model_copy(
        update={"max_run_time_s": 600, "max_spend": Decimal("2")}
    )
    await kit.service.start_run(builder.context(), _assistant_start())
    active = await kit.worker.claim_and_start()
    assert active is not None and active.verdict is None
    assert kit.runner.specs[-1].limits.run_time_s == 600
    assert kit.runner.specs[-1].max_spend == Decimal("2")

    longer = wiring(app_engine, worker_engine)
    longer.assistant.limits = longer.assistant.limits.model_copy(
        update={"max_run_time_s": MAX_RUN_TIME_LONG_LIVED_DEFAULT_S * 2}
    )
    await longer.service.start_run(builder.context(), _assistant_start("conv-2"))
    again = await longer.worker.claim_and_start()
    assert again is not None and again.verdict is None
    assert longer.runner.specs[-1].limits.run_time_s == MAX_RUN_TIME_LONG_LIVED_DEFAULT_S


@pytest.mark.parametrize(
    ("plant", "reason"),
    [
        ("other_model", "platform.internal"),
        ("not_assistant", "assistant.not_assistant_run"),
        ("no_client", "platform.unavailable"),
        # No stored oaf/assistant copy: no box starts without its tools (oaf-orchestrator#6).
        ("no_package", "platform.unavailable"),
    ],
)
async def test_an_assistant_run_is_refused_at_its_claim_before_any_box(
    app_engine, worker_engine, rows: Rows, mint: str, plant: str, reason: str
) -> None:
    """A definition naming another model than the start recorded (R22), M15's refusal, and a
    worker with no M15 client each fail the run at its claim, with no box."""
    kit = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    run = await kit.service.start_run(builder.context(), _assistant_start())
    if plant == "other_model":
        kit.assistant.models[run.id] = ASSISTANT_MODEL.model_copy(
            update={"model_name": "another-model"}
        )
    elif plant == "not_assistant":
        kit.assistant.not_assistant.add(run.id)
    elif plant == "no_package":
        kit.assistant.package = None
    else:
        kit.worker._assistant = None
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run.id
    await kit.worker.drive(active)
    ended = await kit.service.get_run(builder.context(), run.id)
    assert (ended.status, ended.status_reason) == ("failed", reason)
    assert "start_box" not in kit.log.operations()
    # The run end still revokes what the claim minted.
    assert "revoke_run_credential" in kit.log.operations()


async def test_an_assistant_runs_pins_are_its_definitions_package_and_nothing_else(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """``get_run_pins`` of an assistant run (M09 amendment of 2026-11-20, oaf-orchestrator#6): the
    one oaf/assistant copy of its definition, asked of M15 under the caller's credential. With no
    stored copy, or no M15, it is refused: never an empty list, which reads as "pins nothing"."""
    kit = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    run = await kit.service.start_run(builder.context(), _assistant_start())
    box = _run_credential(rows, builder, run.id).context()
    pins = await kit.service.get_run_pins(box, run.id)
    version, digest = ASSISTANT_PACKAGE_COPY
    assert [(p.package, p.version, p.identity_digest) for p in pins.packages] == [
        ("oaf/assistant", version, digest)
    ]
    assert ("m15", "get_assistant_definition", run.id) in kit.log.calls
    kit.assistant.package = None
    with pytest.raises(ApiError) as missing:
        await kit.service.get_run_pins(box, run.id)
    assert missing.value.code == "platform.unavailable"
    kit.assistant.package = ASSISTANT_PACKAGE_COPY
    kit.service._assistant = None
    with pytest.raises(ApiError) as unwired:
        await kit.service.get_run_pins(box, run.id)
    assert unwired.value.code == "platform.unavailable"


async def test_assistant_run_reads_step_items_only_while_previewing_a_bound_run(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    """``get_step_items`` for the assistant's run (M09 amended 2026-11-19, oaf-kernel#241): only
    while ``previewExpression`` is served, only for a workflow run its user may see, and only once
    M1 admits ``workflow.read`` on that run's workflow, asked here under the same credential and
    the same operation. A run its user may not see answers ``run.not_found`` as an unknown one does;
    a plain run is refused even while previewing."""
    kit: Wiring = wiring(app_engine, worker_engine)
    kit.workflows.publish(ALL_BIG)
    builder = rows.credential("session")
    tenant = to_uuid(builder.tenant_id, "ten")
    other = rows.credential("session", tenant=tenant)
    kit.identity.roles[(builder.tenant_id, _user(builder))] = "builder"
    kit.identity.roles[(builder.tenant_id, _user(other))] = "builder"
    mine = (await kit.service.start_run(builder.context(), workflow_start("wf-mine"))).id
    await _drive(kit)
    theirs = (await kit.service.start_run(other.context(), workflow_start("wf-theirs"))).id
    await _drive(kit)
    agent_run = (await kit.service.start_run(builder.context(), start_request(key="agent"))).id
    run = await kit.service.start_run(builder.context(), _assistant_start("conv-items"))
    assistant = _run_credential(rows, builder, run.id).context()

    with serving_operation(STEP_ITEMS_ON_BEHALF_OF_OPERATION):
        items = await kit.service.get_step_items(assistant, mine, "big", None)
    assert items == [{"n": 1}, {"n": 2}]
    # M1 was asked for the bound read on the run's workflow, under the operation being served.
    assert kit.identity.targets[-1] == ("workflow.read", "workflow", WORKFLOW_ID)
    assert kit.identity.operations[-1] == STEP_ITEMS_ON_BEHALF_OF_OPERATION

    async def refused(ctx: TenantContext, run_id: str, operation: str | None) -> tuple:
        """The refusal's code and status, and how many targets M1 was asked about meanwhile."""
        asked = len(kit.identity.targets)
        with pytest.raises(ApiError) as raised:
            if operation is None:
                await kit.service.get_step_items(ctx, run_id, "big", None)
            else:
                with serving_operation(operation):
                    await kit.service.get_step_items(ctx, run_id, "big", None)
        return raised.value.code, raised.value.status, len(kit.identity.targets) - asked

    preview = STEP_ITEMS_ON_BEHALF_OF_OPERATION
    forbidden_unasked = ("auth.forbidden", 403, 0)
    # Outside ``previewExpression``: refused before any run is read or M1 is asked.
    for operation in (None, "checkExpression", "getWorkflow", "getRun"):
        assert await refused(assistant, mine, operation) == forbidden_unasked, operation
    # M1 refuses the run's workflow (outside ``run_workflows``), so the read is refused.
    kit.identity.refuse_targets.add(WORKFLOW_ID)
    assert await refused(assistant, mine, preview) == ("auth.forbidden", 403, 1)
    kit.identity.refuse_targets.clear()
    # A run its user did not start, and a run that does not exist, answer alike.
    assert await refused(assistant, theirs, preview) == ("run.not_found", 404, 0)
    assert await refused(assistant, new_id("run"), preview) == ("run.not_found", 404, 0)
    # A run of anything but a workflow is never in a ``run_workflows`` binding.
    assert await refused(assistant, agent_run, preview) == forbidden_unasked
    # A plain run credential is refused while previewing, even on its own workflow run.
    plain = _run_credential(rows, builder, mine).context()
    assert await refused(plain, mine, preview) == forbidden_unasked
    # A person's session is decided as before, with or without an operation.
    assert await kit.service.get_step_items(other.context(), theirs, "big", 1) == [{"n": 2}]
    with serving_operation("getRun"):
        assert await kit.service.get_step_items(other.context(), theirs, "big", 0) == [{"n": 1}]


async def test_an_assistant_box_reports_its_model_call_on_the_model_its_run_started_on(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    """``run.llm_call.started`` names only a pinned model (oaf-kernel#178). The assistant's run has
    no M06 definition; its one pinned model is the one its start recorded (R22), so the box's
    report of a call to it is stored, and a report naming any other model is refused."""
    kit = wiring(app_engine, worker_engine)
    builder = rows.credential("session")
    run = await kit.service.start_run(builder.context(), _assistant_start())
    kit.assistant.conversations[run.id] = "cnv_1"
    active = await kit.worker.claim_and_start()
    assert active is not None and active.run_id == run.id and active.verdict is None
    started = "run.llm_call.started"

    async def says(provider: str, model: str) -> None:
        payload = {"provider": provider, "requested_model": model, "step": 1}
        event = RunEventIn(type=started, payload=payload)
        await kit.service.append_events(active.ctx, active.run_id, active.claim.fencing, [event])

    with pytest.raises(ApiError) as refused:
        await says(PROVIDER_ID, ASSISTANT_MODEL.model_name + "-other")
    assert (refused.value.code, refused.value.status) == ("request.validation", 400)
    await says(ASSISTANT_MODEL.provider_id, ASSISTANT_MODEL.model_name)
    kept = su.execute(
        "SELECT payload FROM m09_orchestrator.run_events WHERE run_id = %s AND type = %s",
        (to_uuid(run.id, "run"), started),
    ).fetchall()
    assert [(r[0]["provider"], r[0]["requested_model"]) for r in kept] == [
        (ASSISTANT_MODEL.provider_id, ASSISTANT_MODEL.model_name)
    ]
    await kit.worker._stop_heartbeat(active)
