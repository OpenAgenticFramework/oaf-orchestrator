# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Untrusted-input marking: when a run has seen outside text (P3-5d; contract M9 section 2).

``untrusted_input_seen`` is M9's own flag. It rises, and never falls, on

* (a) every triggered start, (e) a start whose caller says its input is outside text, and a child
  of a run that has seen outside text (``runs/service.py``, at the insert);
* (b) a ledger completion of a tool whose pinned descriptor reaches outside
  (``ledger/service.py``, ``complete_operation``);
* (c) **every** ``run.tool_call.completed`` that may carry outside text, and (d) the engine's own
  ``run.input.marked_untrusted`` (here, for ``append_events``).

**(c) is decided from the platform's record, never from the box.** The event's ``untrusted`` field
decides nothing, and neither does the ``tool_id`` it reports on its own:

* a completion is judged by **all** the run's pinned tools: if any of them reaches outside, the
  result may be outside text. A read call never passes the ledger, so nothing M9 recorded ties a
  completion to one tool;
* a ``ledger_key`` the box attaches decides nothing either. The kernel fake judges a keyed
  completion by the tool its entry pins; here a key naming a local tool's entry does not vouch for
  the completion, or a box could report an outside read under a local write's key and keep the flag
  down. A completion of an outside tool through the ledger is marked by (b) as well;
* the static catalogue's ``UNTRUSTED_RESULT_TOOLS`` (S10-2) still mark by their id, as in slice 2.

When the run's pinned tools cannot be read (M06 or M05 unreachable), a completion counts as outside:
the flag only makes the gate stricter, so failing closed costs a person's approval, never an
effect.
"""

from collections.abc import Sequence

from oaf_kernel.contracts.m05_tools import UNTRUSTED_RESULT_TOOLS
from oaf_kernel.contracts.m09_orchestrator import RunEventIn

from oaf_orchestrator.ledger.gate import RunTools

__all__ = ["MARKED_UNTRUSTED", "TOOL_COMPLETED", "marks_untrusted", "needs_pinned_tools"]

MARKED_UNTRUSTED = "run.input.marked_untrusted"
TOOL_COMPLETED = "run.tool_call.completed"


def needs_pinned_tools(events: Sequence[RunEventIn]) -> bool:
    """Whether deciding this batch needs the run's pinned tools: it reports a tool completion."""
    return any(event.type == TOOL_COMPLETED for event in events)


def marks_untrusted(events: Sequence[RunEventIn], pinned: RunTools | None) -> bool:
    """Whether a batch of box events sets the run's flag ((c) and (d), module docstring).
    ``pinned`` is ``None`` when the run's tools could not be read."""
    for event in events:
        if event.type == MARKED_UNTRUSTED:
            return True
        if event.type != TOOL_COMPLETED:
            continue
        tool_id = event.payload.get("tool_id")
        # ``isinstance`` first: the payload is the box's JSON, and a list there is unhashable.
        if isinstance(tool_id, str) and tool_id in UNTRUSTED_RESULT_TOOLS:
            return True
        if pinned is None or pinned.any_outside:
            return True
    return False
