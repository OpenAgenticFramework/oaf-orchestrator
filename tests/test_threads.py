# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The two turns a run appends (M06 *The turns of a run*), with no database.

The user turn is the run's ``input.message`` and nothing else: the run's other input keys are its
data, not something the user said, and never reach the thread's history.
"""

import pytest

from oaf_orchestrator.threads import assistant_text, run_turns, user_text


@pytest.mark.parametrize(
    "task_input,expected",
    [
        ({"message": "My name is Ana"}, "My name is Ana"),
        ({"message": "Fix it", "issue": {"number": 7, "title": "Café"}}, "Fix it"),
        ({"question": "what?", "a": 1}, ""),
        ({"message": "   ", "b": True}, "   "),
        ({"message": 42}, "42"),
        ({"message": {"b": ["x"], "a": "é"}, "z": None}, '{"a":"é","b":["x"]}'),
        # OpenAgenticFramework#593 point 4: an input with nothing in it is the platform's turn,
        # which is what the engine sent the model.
        ({}, "Run your task."),
        (None, "Run your task."),
        ({"message": "  "}, "Run your task."),
    ],
)
def test_the_user_turn_is_the_message_only(
    task_input: dict[str, object] | None, expected: str
) -> None:
    assert user_text(task_input) == expected


@pytest.mark.parametrize(
    "output,expected",
    [
        ({"answer": "Hello Ana"}, "Hello Ana"),
        ({"answer": "Opened.", "data": {"n": 1}}, "Opened."),
        ({"answer": ""}, None),
        ({"answer": "  \n"}, None),
        ({"answer": 3, "data": "x"}, None),
        ({"result": {"b": 2, "a": 1}}, None),
        ({}, None),
        (None, None),
    ],
)
def test_the_assistant_turn_is_a_non_empty_answer_and_nothing_else(
    output: dict[str, object] | None, expected: str | None
) -> None:
    assert assistant_text(output) == expected


def test_a_run_appends_its_user_turn_then_its_assistant_turn() -> None:
    pair = run_turns({"message": "hi"}, {"answer": "hello"})
    assert pair is not None
    assert [(t.role, t.text) for t in pair] == [("user", "hi"), ("assistant", "hello")]


@pytest.mark.parametrize("output", [None, {}, {"answer": ""}, {"data": {"answer": "nested"}}])
def test_a_run_without_answer_text_appends_neither_turn(output: dict[str, object] | None) -> None:
    assert run_turns({"message": "hi"}, output) is None
