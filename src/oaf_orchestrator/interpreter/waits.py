# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``logic.wait``: a timer or an event, waited for without a box (M09 section 9; Task 3b).

The node runs **once for all items** and has exactly one of three settings (M08 catalogue):

* ``until`` -- a CEL expression yielding an RFC 3339 time -- or ``for_s`` (1 .. 2,592,000): a
  ``timer`` wait. The caller writes it (``Effect(kind="timer")``); ``oaf.enqueue_due_waits()`` wakes
  it **once**, also when the platform was down past its time, and the caller answers ``wait_due``.
  ``for_s`` is counted from the transaction that writes the wait (the caller's wall clock): the
  interpreter reads no clock.
* ``event_key`` -- a holed text -- an ``event`` wait, resumed by ``sendRunInput`` with exactly that
  key (P4S-19, Gaps G8); its payload is added to each item as ``event``. An input with another key
  resumes nothing.

Either way the run holds no box while it waits (the frontier's ``box_queue`` and ``assigned`` are
untouched, and a run that only branches and waits never starts one). The items pass through on
``main``.
"""

from datetime import datetime
from typing import TYPE_CHECKING, Any

from oaf_orchestrator.interpreter.frontier import Effect, NodeActivation, Parked
from oaf_orchestrator.interpreter.graph import Node

if TYPE_CHECKING:
    from oaf_orchestrator.interpreter.interpreter import Interpreter

__all__ = ["KINDS", "MAX_EVENT_KEY", "MAX_FOR_S", "start", "with_event"]

KINDS = frozenset({"logic.wait"})
MAX_FOR_S = 2_592_000
#: The longest event key a run waits on (``waits.event_key``, 0003w); a longer one fails the step.
MAX_EVENT_KEY = 1000


def _rfc3339(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None  # a time with no offset names no instant
    return parsed.isoformat()


def start(interp: "Interpreter", node: Node, activation: NodeActivation) -> None:
    settings, failures = interp._resolved(node, activation.items)
    if failures:
        interp._complete_platform(node, activation, {}, failures)
        return
    if not isinstance(settings, dict):  # the catalogue runs a wait once for all items
        interp._fail_at(activation, "wait_setting_invalid")
        return
    key = f"{activation.step_id}:{activation.attempt}"
    chosen = [k for k in ("until", "for_s", "event_key") if node.settings.get(k) is not None]
    if len(chosen) != 1:
        interp._fail_at(activation, "wait_setting_invalid")
        return
    if chosen == ["event_key"]:
        event_key = str(settings.get("event_key", ""))
        if not event_key:
            interp._fail_at(activation, "wait_event_key_empty")
            return
        if len(event_key) > MAX_EVENT_KEY:
            interp._fail_at(activation, "wait_event_key_too_long")
            return
        interp._park(
            Parked(activation=activation, kind="event", wait_key=key, event_key=event_key),
            [Effect(kind="event", key=key, step_id=activation.step_id, event_key=event_key)],
        )
        return
    effect = Effect(kind="timer", key=key, step_id=activation.step_id)
    if chosen == ["until"]:
        due = _rfc3339(settings.get("until"))
        if due is None:
            interp._fail_at(activation, "wait_until_invalid")
            return
        effect.due_at = due
    else:
        for_s = settings.get("for_s")
        if not isinstance(for_s, int) or isinstance(for_s, bool) or not 1 <= for_s <= MAX_FOR_S:
            interp._fail_at(activation, "wait_for_s_invalid")
            return
        effect.for_s = for_s
    interp._park(Parked(activation=activation, kind="timer", wait_key=key), [effect])


def with_event(items: list[dict[str, Any]], payload: Any) -> list[dict[str, Any]]:
    return [{**item, "event": payload} for item in items]
