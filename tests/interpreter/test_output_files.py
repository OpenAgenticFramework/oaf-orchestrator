# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A workflow run's output lists its files in ``file_ids`` (M09 section 4 ``run.output.produced``).

Two rules from M08's node table: an ``output.artifact`` file is always listed, wherever the step
was; any other file is listed when the run's final items carry it. The item shapes are the ones
the step executor reports for ``output.write_file`` (an item gains ``file``, a ``FileRef``).
"""

from typing import Any

from oaf_kernel.contracts.m09_orchestrator import StepResult

from oaf_orchestrator.interpreter.frontier import Frontier
from oaf_orchestrator.interpreter.graph import Graph
from oaf_orchestrator.interpreter.interpreter import Interpreter
from tests.interpreter.support import LIBRARY, THRESHOLD, edge, graph, node, run_scope

NEWS = "fil_01a2584b1eaa71d5b3203209ed00adb1"
OTHER = "fil_01a2584b1eaa71d5b3203209ed00adb2"


def _file(file_id: str, name: str = "news.json") -> dict[str, Any]:
    return {"name": name, "size": 9118, "$file": file_id, "content_type": "application/json"}


def _chain(*slugs: str) -> Graph:
    """A manual trigger, then one node per slug, in a line: ``n0``, ``n1``, ..."""
    nodes = [node("manual", "trigger.manual")]
    edges = []
    previous = "manual"
    for n, slug in enumerate(slugs):
        settings: dict[str, Any] = {}
        if slug.startswith("output."):
            settings = {"name": "'news.json'", "content_type": "application/json"}
            settings["content"] = "item.text"
        nodes.append(node(f"n{n}", slug, **settings))
        edges.append(edge(previous, f"n{n}"))
        previous = f"n{n}"
    return graph(nodes, edges)


def _run(g: Graph, answers: list[list[dict[str, Any]]], *, resume: bool = False) -> Interpreter:
    """Run ``g`` with the box answering each step's items in turn."""
    interp = Interpreter.start(
        g, run_scope(), LIBRARY, [{"text": "[]"}], item_reference_threshold_bytes=THRESHOLD
    )
    for items in answers:
        if resume:  # as a new claim would: the frontier read back from the run row
            interp = Interpreter(
                g,
                run_scope(),
                LIBRARY,
                Frontier.model_validate_json(interp.frontier.model_dump_json()),
                item_reference_threshold_bytes=THRESHOLD,
            )
        step = interp.next_box_step(1)
        assert step is not None
        interp.report(
            step.step_id,
            1,
            StepResult(
                status="succeeded", outputs={"main": items}, error=None, duration_ms=1, tokens=None
            ),
        )
    assert interp.next_box_step(1) is None
    return interp


def _output(interp: Interpreter) -> dict[str, Any]:
    outcome = interp.frontier.outcome
    assert outcome is not None and outcome.status == "succeeded"
    assert outcome.output is not None
    return outcome.output


def test_a_file_the_last_step_wrote_is_listed() -> None:
    # The RSS workflow's run: its last step saved news.json, and file_ids was empty.
    saved = [{"file": _file(NEWS), "text": "[]"}]
    out = _output(_run(_chain("output.write_file"), [saved]))
    assert out == {"items": saved, "file_ids": [NEWS]}


def test_an_artifact_is_listed_even_when_later_steps_drop_it() -> None:
    out = _output(
        _run(
            _chain("output.artifact", "data.map"),
            [[{"file": _file(NEWS), "text": "[]"}], [{"done": True}]],
        )
    )
    assert out == {"items": [{"done": True}], "file_ids": [NEWS]}


def test_an_artifact_saved_before_a_new_claim_is_still_listed() -> None:
    out = _output(
        _run(
            _chain("output.artifact", "data.map"),
            [[{"file": _file(NEWS), "text": "[]"}], [{"done": True}]],
            resume=True,
        )
    )
    assert out["file_ids"] == [NEWS]


def test_a_written_file_later_steps_drop_is_not_listed() -> None:
    # M08: only output.artifact lists its file wherever it was; write_file's only via the items.
    out = _output(
        _run(
            _chain("output.write_file", "data.map"),
            [[{"file": _file(NEWS), "text": "[]"}], [{"done": True}]],
        )
    )
    assert out == {"items": [{"done": True}]}


def test_each_file_is_listed_once_in_the_order_it_was_saved() -> None:
    out = _output(
        _run(
            _chain("output.artifact", "output.write_file"),
            [
                [{"file": _file(NEWS), "text": "[]"}, {"file": _file(NEWS), "text": "[]"}],
                [
                    {"file": _file(OTHER, "b.json"), "first": {"file": _file(NEWS)}},
                    {"file": _file(NEWS)},
                ],
            ],
        )
    )
    assert out["file_ids"] == [NEWS, OTHER]


def test_a_run_without_files_keeps_its_output_as_it_was() -> None:
    out = _output(_run(_chain("data.map"), [[{"n": 1}]]))
    assert out == {"items": [{"n": 1}]}
