# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Agent and quick-agent nodes (M09 section 9; Task 3b): one awaited child run per item."""

import pytest
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, ParentLink

from tests.interpreter.parking import settle, start, with_fields
from tests.interpreter.support import FakeBox, edge, graph, node, run_scope

AGENT = "agt_" + "a" * 32
RUN = run_scope().id


def _agent_graph(slug: str = "agent.published", **settings):
    g = graph(
        [node("t", "trigger.manual"), node("a", slug, **settings), node("after", "data.set")],
        [edge("t", "a", task="item.text"), edge("a", "after")],
    )
    return with_fields(g, **{"agent_pins": {"a": {"agent_id": AGENT, "version": 3}}})


def test_agent_node_once_per_item_starts_one_child_per_item():
    interp, m9, _ = start(_agent_graph(), [{"text": "one"}, {"text": "two"}])
    assert interp.frontier.outcome is None  # parked: waiting for both children
    assert [r.input for r in m9.requests] == [{"message": "one"}, {"message": "two"}]
    for request in m9.requests:
        assert request.definition == DefinitionRef(kind="agent", id=AGENT, version=3)
        assert request.parent == ParentLink(run_id=RUN, awaited=True, node_id="a")
    assert len({r.idempotency_key for r in m9.requests}) == 2
    # Holding no box while waiting.
    assert interp.frontier.box_queue == [] and interp.frontier.assigned is None


@pytest.mark.parametrize("slug", ["agent.published", "agent.quick"])
def test_agent_node_passes_the_mapped_files_to_its_child(slug):
    """oaf-orchestrator#40: ``files`` beside ``task`` reaches the child as a person's attached files
    do; before, it was dropped without a word. Nothing mapped, or an empty list, adds no key."""
    ref = {"$file": "fil_1", "name": "invoice.pdf"}
    g = graph(
        [node("t", "trigger.manual"), node("a", slug)],
        [edge("t", "a", task="item.text", files="item.files")],
    )
    if slug == "agent.published":
        g = with_fields(g, agent_pins={"a": {"agent_id": AGENT, "version": 3}})
    _, m9, _ = start(g, [{"text": "one", "files": [ref]}, {"text": "two", "files": []}])
    assert [r.input for r in m9.requests] == [
        {"message": "one", "files": [ref]},
        {"message": "two"},
    ]


def test_a_list_or_object_mapped_as_the_task_reaches_the_agent_as_json():
    _, m9, _ = start(_agent_graph(), [{"text": {"name": "Zoë", "ok": True}}, {"text": ["a", 1]}])
    assert [r.input["message"] for r in m9.requests] == ['{"name":"Zoë","ok":true}', '["a",1]']


def test_a_number_mapped_as_the_task_reaches_the_agent_in_plain_notation():
    """oaf-orchestrator#54: a JSON integer enters a mapping as a double, so ``str`` sent the Hacker
    News story id 51125724 to the child as ``51125724.0`` -- wrong for anything that puts the id
    back into a URL. Every non-string task now goes through the same renderer a ``{{ ... }}`` hole
    uses: a whole double loses its ``.0``, a fraction keeps its digits and never shows an exponent,
    and an integer too large to be a double stays exact."""
    items = [{"text": 51125724}, {"text": 0.5}, {"text": 1e21}, {"text": 2**53 + 1}]
    _, m9, _ = start(_agent_graph(), items)
    assert [r.input["message"] for r in m9.requests] == [
        "51125724",
        "0.5",
        "1000000000000000000000",
        "9007199254740993",
    ]


def test_a_boolean_mapped_as_the_task_reaches_the_agent_as_cel_writes_it():
    """The same renderer, so the child reads ``true``/``false`` -- the form every other hole in a
    workflow produces -- and not Python's ``True``/``False``."""
    _, m9, _ = start(_agent_graph(), [{"text": True}, {"text": False}])
    assert [r.input["message"] for r in m9.requests] == ["true", "false"]


ANSWER_REF = {"$file": "fil_1", "name": "answer.md", "content_type": "text/markdown", "size": 70000}


def test_agent_node_output_item_shape():
    """The child's files are ``FileRef`` items (OpenAgenticFramework#37), as its run end
    recorded them, so a box step after the node reads them with ``oaf.read_file``."""
    interp, m9, box = start(_agent_graph(), [{"text": "one"}])
    output = {"answer": "42", "data": {"n": 1}, "file_ids": ["fil_1"], "files": [ANSWER_REF]}
    interp.child_ended("run_child_1", "succeeded", output)
    settle(interp, m9, box)
    assert interp.frontier.outcome is not None and interp.frontier.outcome.status == "succeeded"
    [item] = interp.frontier.outputs["a"]
    assert item == {"answer": "42", "data": {"n": 1}, "files": [ANSWER_REF], "run": "run_child_1"}
    assert set(item) == {"answer", "data", "files", "run"}


def test_agent_node_files_without_a_recorded_file_ref_keep_the_reference_key():
    """A child whose run end could not look its files up names them by id only: the item still
    carries each under ``$file``, the key ``oaf.read_file`` reads, never a bare ``file_id``."""
    interp, m9, box = start(_agent_graph(), [{"text": "one"}])
    interp.child_ended("run_child_1", "succeeded", {"answer": "42", "file_ids": ["fil_1"]})
    settle(interp, m9, box)
    [item] = interp.frontier.outputs["a"]
    assert item["files"] == [{"$file": "fil_1"}]


def test_child_failure_resolves_agent_node_as_failed_item():
    interp, m9, box = start(_agent_graph(on_error="continue"), [{"text": "ok"}, {"text": "bad"}])
    interp.child_ended("run_child_1", "succeeded", {"answer": "fine"})
    assert interp.frontier.outcome is None  # still waiting for the second child
    interp.child_ended("run_child_2", "failed", None)
    settle(interp, m9, box)
    out = interp.frontier.outputs["a"]
    assert out[0]["answer"] == "fine"
    assert out[1]["error"]["code"] == "run.child_failed" and out[1]["error"]["item_index"] == 1

    stopping, m9, box = start(_agent_graph(), [{"text": "bad"}])
    stopping.child_ended("run_child_1", "failed", None)
    settle(stopping, m9, box)
    assert stopping.frontier.outcome is not None
    assert stopping.frontier.outcome.status == "failed"
    assert stopping.frontier.outcome.reason == "run.child_failed"


def test_quick_agent_run_names_workflow_version_and_node():
    g = _agent_graph("agent.quick")
    _, m9, _ = start(g, [{"text": "hi"}])
    [request] = m9.requests
    assert request.definition == DefinitionRef(
        kind="quick_agent", id=g.workflow_id, version=g.version, node_id="a"
    )
    snapshot = with_fields(g, **{"version": None, "test_snapshot_id": "wts_" + "b" * 32})
    _, m9, _ = start(snapshot, [{"text": "hi"}])
    [request] = m9.requests
    assert request.definition.test_snapshot_id == snapshot.test_snapshot_id
    assert request.definition.node_id == "a" and request.test is True


def test_thread_key_is_rendered_per_item_and_empty_means_no_memory():
    g = _agent_graph(thread_key="{{ item.task }}")
    _, m9, _ = start(g, [{"text": "cust-7"}])
    assert m9.requests[0].thread_key == "cust-7"
    _, m9, _ = start(_agent_graph(thread_key=""), [{"text": "x"}])
    assert m9.requests[0].thread_key is None


def test_a_resumed_frontier_asks_for_the_same_children():
    from oaf_orchestrator.interpreter.frontier import Frontier

    interp, m9, _ = start(_agent_graph(), [{"text": "one"}])
    keys = [c.key for p in interp.frontier.parked for c in p.children]
    copy = Frontier.model_validate(interp.frontier.model_dump(mode="json"))
    assert [c.key for p in copy.parked for c in p.children] == keys
    assert copy.parked[0].children[0].run_id == "run_child_1"


def test_an_unpinned_agent_node_fails_the_run():
    g = graph([node("t", "trigger.manual"), node("a", "agent.published")], [edge("t", "a")])
    interp, m9, _ = start(g, [{"task": "x"}])
    assert m9.requests == []
    assert (
        interp.frontier.outcome is not None and interp.frontier.outcome.reason == "agent_not_pinned"
    )


def test_on_error_stop_fails_before_any_child_when_an_item_fails_its_settings():
    """oaf-orchestrator#105: under ``stop``, one item whose settings do not resolve fails the step
    before a child starts for any other item, as a loop and a box step do. Under ``continue`` the
    other items still start their children and the failed one becomes an error item."""
    items = [{"text": {"k": "cust-7"}}, {"text": "no key here"}]
    interp, m9, _ = start(_agent_graph(thread_key="{{ item.task.k }}"), items)
    assert m9.requests == []  # no child started, not even for the item that resolved
    assert interp.frontier.outcome is not None
    assert interp.frontier.outcome.status == "failed"
    assert interp.frontier.effects == [] and interp.frontier.parked == []

    going, m9, box = start(_agent_graph(thread_key="{{ item.task.k }}", on_error="continue"), items)
    assert [r.thread_key for r in m9.requests] == ["cust-7"]
    going.child_ended("run_child_1", "succeeded", {"answer": "fine"})
    settle(going, m9, box)
    out = going.frontier.outputs["a"]
    assert out[0]["answer"] == "fine" and out[1]["error"]["item_index"] == 1


def test_on_error_stop_fails_before_any_child_when_an_item_fails_its_edge_mapping():
    """oaf-orchestrator#105: the same for an item whose incoming edge mapping failed."""
    g = graph(
        [node("t", "trigger.manual"), node("a", "agent.published"), node("after", "data.set")],
        [edge("t", "a", task="item.text", fields="item.f.g"), edge("a", "after")],
    )
    g = with_fields(g, **{"agent_pins": {"a": {"agent_id": AGENT, "version": 3}}})
    interp, m9, _ = start(g, [{"text": "one", "f": {"g": {"x": 1}}}, {"text": "two"}])
    assert m9.requests == []
    assert interp.frontier.outcome is not None
    assert interp.frontier.outcome.status == "failed"


def _webhook_graph(mapping: dict[str, str] | None, on_error: str = "stop"):
    """OpenAgenticFramework#534's workflow: a webhook item ``{body: {question}}`` into an agent."""
    g = graph(
        [
            node("hook", "trigger.manual"),
            node("ask_support", "agent.published", on_error=on_error),
            node("after", "data.set"),
        ],
        [edge("hook", "ask_support", **(mapping or {})), edge("ask_support", "after")],
    )
    return with_fields(g, **{"agent_pins": {"ask_support": {"agent_id": AGENT, "version": 3}}})


QUESTION = {"body": {"question": "What are your support hours?"}}


def test_a_mapping_without_task_fails_the_step_naming_it_and_starts_no_child():
    """#534: the mapping ``{question: item.body.question}`` gave the child ``{"message": ""}``,
    which could only end ``engine.gave_up``. Now no child starts and the step says why."""
    interp, m9, _ = start(_webhook_graph({"question": "item.body.question"}), [QUESTION])
    assert m9.requests == []
    outcome = interp.frontier.outcome
    assert outcome is not None and outcome.status == "failed"
    assert outcome.reason == "step.agent_message_missing"
    assert outcome.failed_node == "ask_support"
    failed = [p for kind, p in interp.events if kind == "run.step.failed"]
    error = failed[-1]["error"]
    assert error["code"] == "step.agent_message_missing"
    assert '"ask_support"' in error["message"] and '"task"' in error["message"]
    assert "has no task field" in error["message"]
    assert "support hours" not in error["message"]  # no item data in the step error


def test_an_unmapped_edge_and_a_blank_task_fail_the_same_way():
    for mapping, item in (
        (None, QUESTION),  # the whole webhook item: no ``task`` field at all
        ({"task": "item.body.question"}, {"body": {"question": "   "}}),
    ):
        interp, m9, _ = start(_webhook_graph(mapping), [item])
        assert m9.requests == []
        assert interp.frontier.outcome is not None
        assert interp.frontier.outcome.reason == "step.agent_message_missing"


def test_task_from_the_webhook_body_reaches_the_child_as_its_message():
    _, m9, _ = start(_webhook_graph({"task": "item.body.question"}), [QUESTION])
    assert [r.input for r in m9.requests] == [{"message": "What are your support hours?"}]


def test_under_continue_only_the_item_without_a_message_fails():
    items = [{"body": {"question": "hours?"}}, {"body": {"question": ""}}]
    interp, m9, box = start(_webhook_graph({"task": "item.body.question"}, "continue"), items)
    assert [r.input for r in m9.requests] == [{"message": "hours?"}]
    interp.child_ended("run_child_1", "succeeded", {"answer": "9 to 5"})
    settle(interp, m9, box)
    out = interp.frontier.outputs["ask_support"]
    assert out[0]["answer"] == "9 to 5"
    assert out[1]["error"]["code"] == "step.agent_message_missing"
    assert out[1]["error"]["item_index"] == 1


def test_an_error_item_names_its_input_index_after_an_earlier_mapping_failure():
    """Review of #534: item 1 fails its edge mapping, so ``activation.items`` is shorter, and the
    blank-task item at position 1 is input item 2. Its error item must say 2, not 1."""
    g = graph(
        [
            node("t", "trigger.manual"),
            node("a", "agent.published", on_error="continue"),
            node("after", "data.set"),
        ],
        [edge("t", "a", task="item.text", fields="item.f.g"), edge("a", "after")],
    )
    g = with_fields(g, **{"agent_pins": {"a": {"agent_id": AGENT, "version": 3}}})
    items = [{"text": "a", "f": {"g": 1}}, {"text": "b"}, {"text": " ", "f": {"g": 1}}]
    interp, m9, box = start(g, items)
    assert [r.input["message"] for r in m9.requests] == ["a"]
    interp.child_ended("run_child_1", "succeeded", {"answer": "x"})
    settle(interp, m9, box)
    errors = {
        o["error"]["item_index"]: o["error"]["code"]
        for o in interp.frontier.outputs["a"]
        if "error" in o
    }
    assert errors[2] == "step.agent_message_missing"
    assert sorted(errors) == [1, 2]


# OpenAgenticFramework#645: a published agent's item may carry structured ``input``.


def _input_graph(mapping: dict[str, str], slug: str = "agent.published", on_error: str = "stop"):
    g = graph(
        [
            node("t", "trigger.manual"),
            node("a", slug, on_error=on_error),
            node("after", "data.set"),
        ],
        [edge("t", "a", **mapping), edge("a", "after")],
    )
    return with_fields(g, **{"agent_pins": {"a": {"agent_id": AGENT, "version": 3}}})


ARTICLE = {"title": "Rust 2", "summary": "s", "source": "Hacker News"}


def test_a_mapped_input_object_is_the_childs_input_and_needs_no_task():
    mapping = {"input": '{"title": item.title, "source": item.source}'}
    interp, m9, _ = start(_input_graph(mapping), [ARTICLE])
    assert interp.frontier.outcome is None  # parked on the child, not failed for a missing task
    assert [r.input for r in m9.requests] == [{"title": "Rust 2", "source": "Hacker News"}]


def test_input_wins_over_task_and_is_sent_without_a_message():
    mapping = {"task": "item.title", "input": '{"title": item.title}'}
    _, m9, _ = start(_input_graph(mapping), [ARTICLE])
    assert [r.input for r in m9.requests] == [{"title": "Rust 2"}]


def test_an_input_that_is_not_an_object_fails_the_step_naming_input():
    interp, m9, _ = start(_input_graph({"input": "item.title"}), [ARTICLE])
    assert m9.requests == []
    outcome = interp.frontier.outcome
    assert outcome is not None and outcome.reason == "step.agent_input_invalid"
    error = [p for kind, p in interp.events if kind == "run.step.failed"][-1]["error"]
    assert '"input"' in error["message"] and "Rust 2" not in error["message"]


def test_a_quick_agent_ignores_input_and_still_needs_its_task():
    interp, m9, _ = start(
        _input_graph({"input": '{"title": item.title}'}, "agent.quick"), [ARTICLE]
    )
    assert m9.requests == []
    assert interp.frontier.outcome is not None
    assert interp.frontier.outcome.reason == "step.agent_message_missing"


def test_a_refusal_with_a_message_is_the_step_error_text():
    interp, m9, box = start(_input_graph({"input": "{}"}, on_error="continue"), [ARTICLE])
    [call] = [c for p in interp.frontier.parked for c in p.children]
    # The fake started it; plant the refusal M9 gives for a missing required field instead.
    call.run_id = None
    interp.children_refused(
        {call.key: "request.validation"}, {call.key: 'the agent step "a" is missing title'}
    )
    settle(interp, m9, box)
    [item] = interp.frontier.outputs["a"]
    assert item["error"]["code"] == "request.validation"
    assert item["error"]["message"] == 'the agent step "a" is missing title'


def test_an_input_refusal_names_missing_fields_at_any_depth_and_no_values():
    from oaf_kernel.errors import ApiError

    from oaf_orchestrator.workflow_children import input_refusal_message

    error = ApiError(
        "request.validation",
        status=400,
        details={
            "field": "input",
            "errors": [
                {"path": "", "reason": "'title' is a required property"},
                {"path": "/author", "reason": "'name' is a required property"},
                {"path": "/count", "reason": "'s3cr3t' is not of type 'integer'"},
            ],
        },
    )
    message = input_refusal_message("classify", error)
    assert message is not None
    assert "title, author.name" in message and "at count" in message and '"classify"' in message
    assert "s3cr3t" not in message
    assert input_refusal_message("classify", ApiError("auth.forbidden", status=403)) is None


def test_a_null_input_fails_as_not_an_object():
    interp, m9, _ = start(_input_graph({"task": "item.title", "input": "null"}), [ARTICLE])
    assert m9.requests == []
    assert interp.frontier.outcome is not None
    assert interp.frontier.outcome.reason == "step.agent_input_invalid"


def _failed_step(interp):
    return next(p for t, p in interp.events if t == "run.step.failed")


def test_an_unpinned_agent_node_says_why_and_what_to_do():
    """OpenAgenticFramework#704: the step failed with the bare code ``agent_not_pinned`` and no
    message, so the run page said "Step failed agent_not_pinned" and the assistant could not tell
    that the agent had to be published first (live, 3 Dec 2026, a workflow test before its agent's
    publish was approved). The code stays; a fixed message says what it means."""
    g = graph([node("t", "trigger.manual"), node("a", "agent.published")], [edge("t", "a")])
    interp, _, _ = start(g, [{"task": "x"}])
    error = _failed_step(interp)["error"]
    assert error["code"] == "agent_not_pinned"
    assert error["message"] == (
        "The agent this step calls has no published version this run can use. Publish it, or "
        "choose an agent that is published, then run the test again."
    )
    assert interp.frontier.outcome is not None
    assert interp.frontier.outcome.reason == "agent_not_pinned"


def test_an_unpinned_subworkflow_node_says_why_and_what_to_do():
    g = graph(
        [node("t", "trigger.manual"), node("s", "logic.subworkflow", mode="all_items")],
        [edge("t", "s")],
    )
    interp, _, _ = start(g, [{"task": "x"}])
    error = _failed_step(interp)["error"]
    assert error["code"] == "workflow_not_pinned"
    assert error["message"] == (
        "The workflow this step calls has no published version this run can use. Publish it, or "
        "choose a workflow that is published, then run the test again."
    )


def _code_then_agent(mode: str, **settings):
    """A ``data.code`` step returning ``[{"url": ...}]`` into an agent step whose edge maps
    ``task = item``: the shape a real run had when the agent step crashed in ``all_items``."""
    g = graph(
        [
            node("t", "trigger.manual"),
            node("code", "data.code", source="def run(items): return items", mode="all_items"),
            node("a", "agent.published", mode=mode, agent_id=AGENT, **settings),
        ],
        [edge("t", "code"), edge("code", "a", task="item")],
    )
    return with_fields(g, **{"agent_pins": {"a": {"agent_id": AGENT, "version": 3}}})


def test_an_all_items_agent_step_starts_one_child_per_item():
    """In ``all_items`` the settings resolve once, as one dict, and every item's child uses them.
    Reading them as a per-item list raised StopIteration and failed the step result with a 500."""
    items = [{"url": "https://example.test/a"}, {"url": "https://example.test/b"}]
    for mode in ("per_item", "all_items"):
        interp, m9, _ = start(_code_then_agent(mode), items)
        assert interp.frontier.outcome is None, mode  # parked on its children
        assert [r.input for r in m9.requests] == [
            {"message": '{"url":"https://example.test/a"}'},
            {"message": '{"url":"https://example.test/b"}'},
        ], mode
        assert [r.thread_key for r in m9.requests] == [None, None], mode


def test_an_all_items_agent_step_gives_every_child_the_one_thread_key():
    items = [{"url": "https://example.test/a"}, {"url": "https://example.test/b"}]
    _, m9, _ = start(_code_then_agent("all_items", thread_key="{{ items[0].task.url }}"), items)
    assert [r.thread_key for r in m9.requests] == ["https://example.test/a"] * 2


OWN_REF = {"$file": "fil_2", "name": "digest.json", "content_type": "application/json", "size": 9}


class _ArtifactBox(FakeBox):
    """The box's ``output.artifact``: each item gains ``file``, a file of the workflow run."""

    def execute(self, step):
        result = super().execute(step)
        if step.node_kind.slug != "output.artifact":
            return result
        saved = [{**i, "file": OWN_REF} for i in result.outputs["main"]]
        return result.model_copy(update={"outputs": {"main": saved}})


def test_a_child_files_are_not_the_workflow_runs_own_files():
    """M09 section 4: a run's ``file_ids`` are the files the run made. A child's files travel in
    the agent items to the run's last output, and are still not listed as the run's own: only
    the child's own credential can look them up at the run end (OpenAgenticFramework#37)."""
    g = graph(
        [
            node("t", "trigger.manual"),
            node("a", "agent.published"),
            node("after", "output.artifact"),
        ],
        [edge("t", "a", task="item.text"), edge("a", "after")],
    )
    g = with_fields(g, **{"agent_pins": {"a": {"agent_id": AGENT, "version": 3}}})
    interp, m9, box = start(g, [{"text": "one"}], box=_ArtifactBox())
    output = {"answer": "long", "file_ids": ["fil_1"], "files": [ANSWER_REF]}
    interp.child_ended("run_child_1", "succeeded", output)
    settle(interp, m9, box)
    outcome = interp.frontier.outcome
    assert outcome is not None and outcome.status == "succeeded", outcome
    assert outcome.output is not None
    [item] = outcome.output["items"]
    assert item["files"] == [ANSWER_REF] and item["file"] == OWN_REF
    assert outcome.output["file_ids"] == ["fil_2"]


def test_a_file_the_child_end_could_not_look_up_keeps_its_place_by_id():
    """The child's run end recorded a ``FileRef`` for one file and not the other: the item
    carries both, in ``file_ids`` order, the second by id."""
    interp, m9, box = start(_agent_graph(), [{"text": "one"}])
    output = {"answer": "42", "file_ids": ["fil_0", "fil_1"], "files": [ANSWER_REF]}
    interp.child_ended("run_child_1", "succeeded", output)
    settle(interp, m9, box)
    [item] = interp.frontier.outputs["a"]
    assert item["files"] == [{"$file": "fil_0"}, ANSWER_REF]


# ---------------------------------------------------------- the item each answer came from (#9)

ENTRY_1 = {"text": "one", "link": "https://x.example/1", "title": "First"}
ENTRY_2 = {"text": "two", "link": "https://x.example/2", "title": "Second"}


def _answered(interp, m9, box, *outputs):
    """End the children in the reverse of their order, so nothing rests on the order they end."""
    for n, output in reversed(list(enumerate(outputs, start=1))):
        interp.child_ended(f"run_child_{n}", "succeeded", output)
    settle(interp, m9, box)
    return interp.frontier.outputs["a"]


@pytest.mark.parametrize("slug", ["agent.published", "agent.quick"])
def test_agent_item_carries_its_source_when_kept(slug):
    """An RSS digest reads each answer beside the entry it is about, and the agent says neither."""
    interp, m9, box = start(_agent_graph(slug, keep_source=True), [ENTRY_1, ENTRY_2])
    out = _answered(interp, m9, box, {"data": {"topic": "a"}}, {"data": {"topic": "b"}})
    assert [(i["data"]["topic"], i["source"]) for i in out] == [("a", ENTRY_1), ("b", ENTRY_2)]
    assert set(out[0]) == {"answer", "data", "files", "run", "source"}


@pytest.mark.parametrize("settings", [{}, {"keep_source": False}])
def test_agent_item_has_no_source_by_default(settings):
    interp, m9, box = start(_agent_graph(**settings), [ENTRY_1])
    assert interp.frontier.parked[0].activation.sources is None  # nor is it stored meanwhile
    [item] = _answered(interp, m9, box, {"answer": "x"})
    assert set(item) == {"answer", "data", "files", "run"}


def test_source_is_the_item_before_the_edge_mapping():
    """``task = item.text`` drops the link; ``source`` still has it. With no mapping on the edge it
    is the item the node was given."""
    interp, m9, box = start(_agent_graph(keep_source=True), [ENTRY_1])
    assert interp.frontier.parked[0].activation.items == [{"task": "one"}]
    [item] = _answered(interp, m9, box, {"answer": "x"})
    assert item["source"] == ENTRY_1

    g = graph(
        [node("t", "trigger.manual"), node("a", "agent.published", keep_source=True)],
        [edge("t", "a")],
    )
    g = with_fields(g, **{"agent_pins": {"a": {"agent_id": AGENT, "version": 3}}})
    given = {"task": "one", "link": "https://x.example/1"}
    interp, m9, box = start(g, [given])
    [item] = _answered(interp, m9, box, {"answer": "x"})
    assert item["source"] == given


def test_source_stays_with_its_answer_when_another_item_failed():
    """The first item fails its mapping, the second its message and the third its child: the fourth
    answer still names the fourth item, and no error item has a source."""
    items = [{"link": "no text"}, {"text": " "}, ENTRY_1, ENTRY_2]
    interp, m9, box = start(_agent_graph(keep_source=True, on_error="continue"), items)
    assert [r.input for r in m9.requests] == [{"message": "one"}, {"message": "two"}]
    interp.child_ended("run_child_1", "failed", None)
    interp.child_ended("run_child_2", "succeeded", {"answer": "fine"})
    settle(interp, m9, box)
    answer, *errors = interp.frontier.outputs["a"]
    assert answer["answer"] == "fine" and answer["source"] == ENTRY_2
    assert [e["error"]["item_index"] for e in errors] == [0, 1, 2]
    assert all(set(e) == {"error"} for e in errors)


def test_source_over_several_edges_is_each_edges_own_item():
    g = graph(
        [
            node("t", "trigger.manual"),
            node("x", "logic.if", condition="item.text == 'one'"),
            node("a", "agent.published", keep_source=True),
        ],
        [
            edge("t", "x"),
            edge("x", "a", from_port="true", task="'yes ' + item.text"),
            edge("x", "a", from_port="false", task="'no ' + item.text"),
        ],
    )
    g = with_fields(g, **{"agent_pins": {"a": {"agent_id": AGENT, "version": 3}}})
    interp, m9, box = start(g, [ENTRY_2, ENTRY_1])
    out = _answered(interp, m9, box, {"answer": "1"}, {"answer": "2"})
    sent = [r.input["message"] for r in m9.requests]
    assert sorted(sent) == ["no two", "yes one"]
    assert [i["source"]["text"] for i in out] == [m.split()[1] for m in sent]


def test_child_input_never_holds_the_source():
    interp, m9, _ = start(_agent_graph(keep_source=True), [ENTRY_1])
    assert m9.requests[0].input == {"message": "one"}
    [started] = [p for k, p in interp.events if k == "run.step.started" and p["node_id"] == "a"]
    assert started["input"] == [{"task": "one"}]


def test_kept_sources_over_the_threshold_fail_output_too_large():
    """Each list fits alone; the answers and their sources together do not. Nothing is cut."""
    interp, m9, box = start(_agent_graph(keep_source=True), [{"text": "one", "body": "x" * 600}])
    interp.threshold = 1000
    interp.child_ended("run_child_1", "succeeded", {"answer": "y" * 600})
    settle(interp, m9, box)
    assert interp.frontier.outcome is not None
    assert interp.frontier.outcome.status == "failed"
    assert interp.frontier.outcome.reason == "step.output_too_large"


def test_a_frontier_stored_without_sources_completes_without_them():
    """A step parked by the version before this one: it completes, and its answers name none. And a
    step that keeps none is stored as that version reads it, so going back still works."""
    interp, m9, box = start(_agent_graph(keep_source=True), [ENTRY_1])
    interp.frontier.parked[0].activation.sources = None
    [item] = _answered(interp, m9, box, {"answer": "x"})
    assert "source" not in item

    interp, _, _ = start(_agent_graph(), [ENTRY_1])
    stored = interp.frontier.model_dump(mode="json")
    assert "sources" not in stored["parked"][0]["activation"]
