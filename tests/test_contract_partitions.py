# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Where this repository splits one of the contract's own sets in two, the halves must cover it.

Two partitions, and each one is a decision that would be wrong by default for anything added to
the set later:

* ``TERMINAL_STATUSES`` and ``LIVE_STATUSES`` over ``RunStatus``. A new state treated as terminal
  would silently refuse appends to a live run; one treated as live would accept them on a dead
  one. Neither default is safe, so the test is the thing that makes somebody choose.
* The event types the worker acts on, against ``BOX_REPORTABLE_TYPES``. A box-reportable type the
  worker ignores is a report that reaches the run's history and changes nothing, which is the
  quietest kind of gap.

Also here: the internal declaration is served whole. ``mount_internal`` refuses to mount a
contract whose implementation is missing an operation, so a missing method is caught at start-up
in production -- but only if something starts it. This checks the surface without a database.
"""

from typing import get_args

from oaf_kernel.contracts.m09_orchestrator import (
    BOX_REPORTABLE_TYPES,
    OrchestratorInternalV1,
    RunStatus,
)
from oaf_kernel.internal.contract import declared_operations

from oaf_orchestrator.engine import worker
from oaf_orchestrator.internal_api import OrchestratorInternal
from oaf_orchestrator.runs.service import LIVE_STATUSES, TERMINAL_STATUSES


def test_every_run_status_is_classified() -> None:
    declared = set(get_args(RunStatus))
    assert TERMINAL_STATUSES | LIVE_STATUSES == declared
    assert not (TERMINAL_STATUSES & LIVE_STATUSES)


def test_the_worker_acts_on_every_box_reportable_type_or_names_why_not() -> None:
    """The worker reads the run's own stream, so a type it does not read is a type it ignores.

    ``IGNORED`` is the deliberate half: a type the box reports for a reader's benefit, which
    changes nothing about the run's state. Listing it here is cheap and makes the other list
    exhaustive, which is the point -- a type in neither list fails this test.
    """
    acted_on = {
        worker._ENGINE_FINISHED,
        worker._ENGINE_FAILED,
        worker._OUTPUT,
        worker._LIMIT,
    }
    ignored = {
        # The engine's first event (M07 ``STARTED_EVENT``). By the time it arrives the run is
        # already ``running`` -- M9 moved it there when ``start_box`` returned -- so it confirms
        # what the state already says and moves nothing.
        "run.engine.started",
        # For the run's history and the UI; none of these moves the run.
        "run.log.appended",
        "run.llm_call.completed",
        # oaf-kernel#176: the engine's record of a model call. It moves nothing; it is counted at
        # every box start instead (``BoxSpec.model_calls_used``, oaf-kernel#179).
        "run.llm_call.started",
        "run.tool_call.started",
        "run.tool_call.completed",
        "run.progress.reported",
        "run.input.accepted",
        # M9's own flag, set from the marking path rather than from reading the stream (rule 7);
        # it is deferred with the rest of untrusted-input marking (P3-5d).
        "run.input.marked_untrusted",
    }
    assert acted_on | ignored == set(BOX_REPORTABLE_TYPES)
    assert not (acted_on & ignored)


def test_the_two_box_reports_the_worker_acts_on_are_m9s_own() -> None:
    """``run.box.lost`` and ``run.box.exited`` end a run, so neither may come from a box."""
    for event_type in (worker._BOX_LOST, worker._BOX_EXITED):
        assert event_type not in BOX_REPORTABLE_TYPES


def test_the_internal_declaration_is_served_whole() -> None:
    """Every operation the contract declares exists on the implementation.

    ``mount_internal`` raises ``TypeError`` for a missing one, which is a start-up failure in
    production and nothing at all in a test run that never starts a listener.
    """
    missing = [
        op.name
        for op in declared_operations(OrchestratorInternalV1)
        if not callable(getattr(OrchestratorInternal, op.name, None))
    ]
    assert missing == []
