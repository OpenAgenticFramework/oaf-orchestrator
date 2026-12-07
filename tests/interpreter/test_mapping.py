# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Edge mappings and resolved settings: CEL per field, holes rendered, expression time fixed."""

import ast
import pathlib

import pytest

from oaf_orchestrator.interpreter.expressions import ExpressionError
from oaf_orchestrator.interpreter.frontier import Frontier
from oaf_orchestrator.interpreter.interpreter import Interpreter
from tests.interpreter.support import (
    LIBRARY,
    STARTED_AT,
    THRESHOLD,
    edge,
    graph,
    node,
    run,
    run_scope,
)

STAMP = STARTED_AT.isoformat().replace("+00:00", "Z")  # the JSON form of run.started_at
SRC = pathlib.Path(__file__).resolve().parents[2] / "src" / "oaf_orchestrator"


def _stamped():  # type: ignore[no-untyped-def]
    return graph(
        [
            node("manual", "trigger.manual"),
            node("set", "data.set", fields={"label": "{{ item.name }} at {{ run.started_at }}"}),
        ],
        [edge("manual", "set", at="run.started_at", name="item.first + ' ' + item.last")],
    )


def test_edge_mapping_builds_each_item_and_settings_are_resolved_for_the_box() -> None:
    view = run(_stamped(), [{"first": "Ada", "last": "Lovelace"}])
    (step,) = view.box.assignments
    assert step.items == [{"at": STAMP, "name": "Ada Lovelace"}]
    # The box is handed the evaluated settings, never an expression.
    assert step.resolved_settings == [{"fields": {"label": f"Ada Lovelace at {STAMP}"}}]


def test_mapping_uses_run_started_at_not_clock() -> None:
    interp = Interpreter.start(
        _stamped(),
        run_scope(),
        LIBRARY,
        [{"first": "Ada", "last": "Lovelace"}],
        item_reference_threshold_bytes=THRESHOLD,
    )
    first = interp.next_box_step(1)
    saved = interp.frontier.model_dump(mode="json")

    # "An hour later": the step is taken over by a new claim from the stored frontier. Nothing in
    # the evaluation reads a clock, so the items and settings are identical; only the attempt moves.
    later = Interpreter(
        _stamped(),
        run_scope(),
        LIBRARY,
        Frontier.model_validate(saved),
        item_reference_threshold_bytes=THRESHOLD,
    )
    again = later.next_box_step(2)
    assert first is not None and again is not None
    assert (again.items, again.resolved_settings) == (first.items, first.resolved_settings)
    assert (again.step_id, again.attempt) == (first.step_id, first.attempt + 1)

    with pytest.raises(ExpressionError):  # there is no now()
        LIBRARY.parse("now()")


def test_only_the_mapping_module_calls_the_evaluator() -> None:
    """Rule 8 and the issue's done-when: no code path outside ``mapping.py`` evaluates."""
    callers: set[str] = set()
    for path in SRC.rglob("*.py"):
        for found in ast.walk(ast.parse(path.read_text())):
            if (
                isinstance(found, ast.Call)
                and isinstance(found.func, ast.Attribute)
                and found.func.attr in {"evaluate", "render", "parse"}
                and isinstance(found.func.value, ast.Name)
                and found.func.value.id == "exprs"
            ):
                callers.add(path.relative_to(SRC).as_posix())
    assert callers == {"interpreter/mapping.py"}


def test_vars_and_earlier_node_outputs_are_in_scope() -> None:
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("set", "data.set", fields={"region": "vars.region", "first": "node.manual[0].n"}),
        ],
        [edge("manual", "set")],
        region="eu",
    )
    view = run(g, [{"n": 5}, {"n": 6}])
    assert view.output("set") == [
        {"n": 5, "region": "eu", "first": 5},
        {"n": 6, "region": "eu", "first": 5},
    ]


class _Recording:
    """The real library, recording the scope each evaluation was handed."""

    language_version = LIBRARY.language_version

    def __init__(self) -> None:
        self.scopes: list[tuple[str, object]] = []

    def parse(self, text: str):  # type: ignore[no-untyped-def]
        return LIBRARY.parse(text)

    def evaluate(self, expr, scope):  # type: ignore[no-untyped-def]
        self.scopes.append((expr.text, scope))
        return LIBRARY.evaluate(expr, scope)

    def render(self, text, scope):  # type: ignore[no-untyped-def]
        self.scopes.append((text, scope))
        return LIBRARY.render(text, scope)


def test_an_expression_is_sent_only_the_variables_it_names() -> None:
    """Each evaluation ships its scope to a worker process: an expression that does not name
    ``node`` (every earlier node's items), ``items`` or ``vars`` is not sent them. Without this a
    loop over the item bound sends every earlier item with every evaluation."""
    g = graph(
        [
            node("manual", "trigger.manual"),
            node("check", "logic.if", condition="item.ok"),
            node("set", "data.set", fields={"first": "node.manual[0].n", "r": "vars.region"}),
        ],
        [edge("manual", "check"), edge("check", "set", "true")],
        region="eu",
    )
    recording = _Recording()
    view = run(g, [{"ok": True, "n": 1}, {"ok": False, "n": 2}], exprs=recording)  # type: ignore[arg-type]
    assert view.output("set") == [{"ok": True, "n": 1, "first": 1, "r": "eu"}]
    by_text = {text: scope for text, scope in recording.scopes}
    condition = by_text["item.ok"]
    assert (condition.node, condition.vars, condition.items) == ({}, {}, None)  # type: ignore[attr-defined]
    assert by_text["node.manual[0].n"].node["manual"][0]["n"] == 1  # type: ignore[attr-defined]
    assert by_text["vars.region"].vars == {"region": "eu"}  # type: ignore[attr-defined]


# A watcher's item as M11 starts a run with it: the feed entry under ``item``.
WATCHER_ITEM = {
    "item": {"guid": "g1", "link": "https://x/1", "title": "T", "summary": "S"},
    "watcher": {"source": "rss", "item_key": "k1"},
}


def _mapped_failure(**fields: str) -> tuple[str, dict[str, object]]:
    from oaf_orchestrator.interpreter.graph import Edge
    from oaf_orchestrator.interpreter.mapping import apply_mapping, scope_for

    edge_ = Edge.model_validate(edge("feed", "next", **fields))
    _, failures = apply_mapping(LIBRARY, edge_, [WATCHER_ITEM], scope_for(run_scope(), {}, {}))
    (failure,) = failures
    return failure.message, failure.params


def test_a_missing_field_names_the_fields_that_exist_there() -> None:
    """OpenAgenticFramework#628: the builder mapped ``item.id`` over a watcher's item, which
    holds ``item`` and ``watcher``, and every test run failed with only ``field "id" not found``.
    The failure now lists what is there, at the level the path looked."""
    message, params = _mapped_failure(id="item.id")
    assert message == 'field "id" not found in item 0; item has: item, watcher'
    assert (params["at"], params["available"]) == ("item", ["item", "watcher"])
    message, params = _mapped_failure(text="item.item.description")
    assert message.endswith("; item.item has: guid, link, summary, title")
    assert params["at"] == "item.item"


def test_a_missing_field_with_no_object_to_list_keeps_the_plain_message() -> None:
    message, params = _mapped_failure(x="nothing_here.id")
    assert "has:" not in message and "available" not in params


def test_a_missing_field_that_could_have_failed_in_two_places_lists_neither() -> None:
    """Which of two paths failed is not in the error, so neither is named."""
    message, params = _mapped_failure(x="false ? item.item.id : item.watcher.id")
    assert "has:" not in message and "available" not in params


def _settings_failure(content: str) -> tuple[str, dict[str, object]]:
    from oaf_orchestrator.interpreter.graph import Node
    from oaf_orchestrator.interpreter.mapping import resolve_settings, scope_for

    save = Node.model_validate(
        {
            "id": "save",
            "kind": {"slug": "output.write_file", "version": 1},
            "mode": "per_item",
            "settings": {"name": "news-item.txt", "content": content},
        }
    )
    agent_item = {"run": "run_1", "data": None, "files": [], "answer": "Security"}
    base = scope_for(run_scope(), {}, {"feed": [WATCHER_ITEM], "classify": [agent_item]})
    _, failures = resolve_settings(LIBRARY, save, [agent_item], base)
    (failure,) = failures
    return failure.message, failure.params


def test_a_type_mismatch_names_the_expression_and_the_type_it_met() -> None:
    """OpenAgenticFramework#628, live 2 Dec: the file step's content read ``node.feed`` as one
    item, and the run failed with the message ``expression.type_mismatch`` and nothing else, so
    nobody could tell which of three holes was wrong. ``node.feed`` is a list of items."""
    message, params = _settings_failure(
        "Title: {{ node.feed.item.item.title }}\nLink: {{ node.feed.item.item.link }}\n"
        "Topic: {{ item.answer }}"
    )
    assert message == (
        'expression.type_mismatch in "node.feed.item.item.title": node.feed is a list, so it '
        'has no field "item" (node.<step> is the list of that step\'s output items; index it, '
        "for example node.feed[0])"
    )
    assert (params["expression"], params["at"], params["field"], params["type"]) == (
        "node.feed.item.item.title",
        "node.feed",
        "item",
        "list",
    )


def test_a_type_mismatch_on_a_scalar_names_its_type() -> None:
    message, params = _settings_failure("{{ item.answer.label }}")
    assert message == (
        'expression.type_mismatch in "item.answer.label": item.answer is a string, so it has no '
        'field "label"'
    )
    assert params["type"] == "string"


def test_a_type_mismatch_with_no_path_to_blame_quotes_the_text_and_the_detail() -> None:
    message, params = _settings_failure("{{ item.answer + 1 }}")
    assert message.startswith('expression.type_mismatch in "{{ item.answer + 1 }}"')
    assert params["expression"] == "{{ item.answer + 1 }}" and "at" not in params


def test_a_path_that_was_not_evaluated_is_not_blamed() -> None:
    """Review round 1: ``node.feed.item`` would fail, but the condition never reaches it; the
    mismatch is ``item.answer + 1``. Naming ``node.feed`` would send the reader the wrong way."""
    message, params = _settings_failure("false ? node.feed.item : item.answer + 1")
    assert message.startswith(
        'expression.type_mismatch in "false ? node.feed.item : item.answer + 1"'
    )
    assert "at" not in params and "node.feed is" not in message


def test_of_two_paths_that_would_fail_the_evaluated_one_is_blamed() -> None:
    message, params = _settings_failure("false ? node.feed.item : item.answer.label")
    assert (params["at"], params["field"], params["type"]) == ("item.answer", "label", "string")


def test_a_field_read_from_null_names_the_null_type() -> None:
    message, params = _settings_failure("{{ item.data.topic }}")
    assert message == (
        'expression.type_mismatch in "item.data.topic": item.data is a null, so it has no field '
        '"topic"'
    )
    assert params["type"] == "null"


def test_the_blamed_path_is_quoted_at_most_200_characters() -> None:
    long_tail = ".".join(["f" * 30] * 8)  # a 250-character path, within the depth bound
    _, params = _settings_failure("{{ item.answer." + long_tail + " }}")
    assert params["at"] == "item.answer" and len(str(params["expression"])) == 200
