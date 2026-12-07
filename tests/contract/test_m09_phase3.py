# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""M09's phase 3 names (oaf-kernel#168, P3-0f), reconciled here, and the ones P3-5b builds.

**Why the kernel suite is not run here.** This repository does not subclass
``M09OrchestratorSuite``: ``tests/contract/suite.py`` says why (the kernel's audit plugin refuses a
half-supplied suite, and this repository runs its own two-harness slice instead). So pinning the
kernel at a649f7e turned on **no** kernel test in this repository -- there was nothing to deselect.
What the pin did is move fourteen names out of ``oaf_kernel.testing.m09_orchestrator.DEFERRED``.
``PHASE_3_NAMES`` below is every one of them with the ticket of this repository that builds its
behaviour, and ``test_phase3_map_is_exactly_the_kernels_names`` fails if the kernel's suite and the
map disagree in either direction, or if the count moves.

**What P3-5b builds here.** The issue gives this task three names; two of them are written
below under their own names against a real database, with the kernel's assertions in this
repository's terms (``test_test_run_resumes_on_its_snapshot``,
``test_cancel_runs_of_cancels_every_running_run_of_definition``), together with the start rule its
start path brings (``test_start_run_refuses_unpublished_version_outside_test``). The third,
``test_assistant_run_reads_only_runs_its_user_may_see``, needed the assistant's run kind and M15's
``ASSISTANT_ALLOWED_OPERATIONS`` (oaf-kernel#29, on the pin since oaf-kernel#171); it is a test of
that name in ``tests/db/agent_runs/test_assistant.py`` (oaf-orchestrator#6 item 2).

**What P3-5c builds.** Its two names, ``test_long_lived_input_acknowledged_in_sequence_order`` and
``test_waiting_run_of_non_resumable_engine_keeps_its_box``, are tests of those names in
``tests/db/long_lived/test_pause_resume.py`` (oaf-orchestrator#7), which the check below holds to.

**What the kernel pin at 1d6ec9f adds** (oaf-kernel#178, oaf-kernel#180). Three M09 names, built
by the change that bumped the pin (oaf-kernel#179's oaf-orchestrator part) as tests of those names
in ``tests/db/agent_runs/test_llm_calls_and_snapshots.py``. The suite is still not subclassed
here, so nothing needed deselecting.

**What the kernel pin at 09d5567 adds** (oaf-kernel#216). Three M09 names for a triggered start's
pinned target, built by the change that bumped the pin as tests of those names in
``tests/db/test_triggered.py`` (``TRIGGER_TARGET_NAMES`` below).
"""

import pytest
from oaf_kernel.contracts.m06_agents import AgentVersionRef
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef, RunEventIn, StartRunRequest
from oaf_kernel.errors import ApiError
from oaf_kernel.ids import new_id
from oaf_kernel.testing.m09_assignments import ASSIGNMENTS_NAMES, M09AssignmentsSuite
from oaf_kernel.testing.m09_orchestrator import DEFERRED, M09OrchestratorSuite

from oaf_orchestrator.engine.worker import ActiveRun
from tests.db.support import wiring
from tests.db.test_children import CHILD_ID, PARENT_ID, Tree
from tests.dbfixtures import Rows
from tests.fakes import frozen_agent

_HERE = "oaf-orchestrator#6"  # P3-5b, this ticket
_LONG_LIVED = "oaf-orchestrator#7"  # P3-5c
_GATE = "oaf-orchestrator#8"  # P3-5d
# The assistant's run kind (oaf-orchestrator#6 item 2), built once the pin carried M15's contract
# (oaf-kernel#29); its test is in ``tests/db/agent_runs/test_assistant.py``.
_M15 = "oaf-orchestrator#6 (assistant runs)"
# oaf-kernel#178 and #180's oaf-orchestrator steps, done under oaf-kernel#179.
_KERNEL_PINS = "oaf-kernel#179"
# oaf-kernel#253/#254's ``listRunOperations``, built under oaf-engines#42; its tests are in
# ``tests/db/test_ledger.py``, beside the rest of the operation ledger.
_LIST_OPERATIONS = "oaf-engines#42"

PHASE_3_NAMES: dict[str, str] = {
    # P3-5b: agent runs, test snapshots, stop
    "test_start_run_refuses_unpublished_version_outside_test": _HERE,
    "test_test_run_resumes_on_its_snapshot": _HERE,
    "test_cancel_runs_of_cancels_every_running_run_of_definition": _HERE,
    "test_assistant_run_reads_only_runs_its_user_may_see": _M15,
    # P3-5c: long-lived runs, and the box a non-resumable engine keeps while it waits
    "test_waiting_run_of_non_resumable_engine_keeps_its_box": _LONG_LIVED,
    "test_long_lived_input_acknowledged_in_sequence_order": _LONG_LIVED,
    # P3-5d: the approval gate, untrusted input, assistant_change
    "test_on_behalf_of_user_may_answer_the_assistants_action": _GATE,
    "test_consume_approved_action_once_for_its_call_only": _GATE,
    "test_assistant_change_cannot_be_approved_by_deadline": _GATE,
    "test_consume_refused_when_draft_changed_since_approval": _GATE,
    "test_assistant_change_shows_platform_rendered_diff": _GATE,
    "test_approved_assistant_change_is_signalled_to_assistant_run": _GATE,
    "test_read_tool_result_from_outside_sets_untrusted_input_seen": _GATE,
    "test_outside_tool_completion_sets_untrusted_input_seen": _GATE,
    # oaf-kernel#176 and #178: llm_call.started kept whole, closed, only pinned models; args_digest
    "test_summary_only_run_keeps_step_and_write_record_across_a_new_box": _KERNEL_PINS,
    "test_llm_call_started_refuses_any_field_outside_its_schema": _KERNEL_PINS,
    "test_llm_call_started_refused_for_a_run_that_pins_no_model": _KERNEL_PINS,
    # oaf-kernel#253/#254: listRunOperations, so a resuming box can see the row a dead box left
    "test_run_operations_are_ordered_by_step_then_item": _LIST_OPERATIONS,
    "test_run_operations_page_without_skipping_a_shared_item_index": _LIST_OPERATIONS,
    "test_the_states_filter_leaves_out_only_what_does_not_match": _LIST_OPERATIONS,
    "test_a_cursor_may_not_be_reused_under_another_filter": _LIST_OPERATIONS,
    "test_the_row_a_dead_box_left_is_visible_to_the_next_one": _LIST_OPERATIONS,
    "test_results_and_errors_are_not_handed_back_by_the_list": _LIST_OPERATIONS,
    "test_another_runs_rows_are_not_listed": _LIST_OPERATIONS,
    "test_a_run_with_no_operations_is_empty_not_refused": _LIST_OPERATIONS,
}

#: The names this module runs under their own names.
BUILT_HERE = frozenset(name for name, owner in PHASE_3_NAMES.items() if owner == _HERE)
#: The names P3-5c built, run under their own names in ``tests/db/long_lived/test_pause_resume.py``.
BUILT_LONG_LIVED = frozenset(name for name, owner in PHASE_3_NAMES.items() if owner == _LONG_LIVED)
#: The names P3-5d builds under their own names, against a real database, in ``tests/db/gate``
#: (an agent run stands in for the assistant's, whose run kind is M15's, oaf-kernel#29).
BUILT_BY_GATE = frozenset(name for name, owner in PHASE_3_NAMES.items() if owner == _GATE)
#: The eight names oaf-engines#42 builds, in ``tests/db/test_ledger.py``.
BUILT_LIST_OPERATIONS = frozenset(
    name for name, owner in PHASE_3_NAMES.items() if owner == _LIST_OPERATIONS
)
#: The names the kernel pin at 1d6ec9f added, in ``tests/db/agent_runs``.
BUILT_FOR_KERNEL_PINS = frozenset(
    name for name, owner in PHASE_3_NAMES.items() if owner == _KERNEL_PINS
)


def _suite_names() -> set[str]:
    return {n for n in dir(M09OrchestratorSuite) if n.startswith("test_")}


def test_phase3_map_is_exactly_the_kernels_names() -> None:
    """Twenty-five names, every one in the kernel's M09 suite, none still deferred there, and each
    owned by a ticket.

    It said seventeen while asserting twenty-five, which is the sort of stale sentence a reader
    trusts instead of the code. And its second claim was false: *"a name the kernel adds to phase 3
    later ... fails here"* is true only of a name added to ``DEFERRED``, which the kernel's own
    fake-contract test forbids for a name its suite writes. The assertion that actually catches an
    addition is ``test_every_kernel_suite_name_is_built_here_deferred_or_knowingly_not`` below.
    """
    assert len(PHASE_3_NAMES) == 25
    names = _suite_names()
    assert set(PHASE_3_NAMES) <= names, sorted(set(PHASE_3_NAMES) - names)
    assert not set(PHASE_3_NAMES) & set(DEFERRED), "the pinned kernel still defers one of them"
    # Nothing in the kernel defers to phase 3 any more: the map is the whole of phase 3's batch.
    assert [n for n, phase in DEFERRED.items() if phase == 3] == []
    assert set(PHASE_3_NAMES.values()) <= {
        _HERE,
        _LONG_LIVED,
        _GATE,
        _M15,
        _KERNEL_PINS,
        _LIST_OPERATIONS,
    }
    assert len(BUILT_HERE) == 3


def test_the_assistant_name_is_a_test_of_its_module() -> None:
    from tests.db.agent_runs import test_assistant

    built = {name for name, owner in PHASE_3_NAMES.items() if owner == _M15}
    there = {n for n in dir(test_assistant) if n.startswith("test_")}
    assert built == {"test_assistant_run_reads_only_runs_its_user_may_see"}
    assert built <= there, sorted(built - there)


def test_every_name_built_here_is_a_test_of_this_module() -> None:
    here = {n for n, v in globals().items() if n.startswith("test_") and callable(v)}
    assert BUILT_HERE <= here, sorted(BUILT_HERE - here)


def test_every_long_lived_name_is_a_test_of_its_module() -> None:
    """P3-5c's two kernel names, each a test of that name against a real database."""
    from tests.db.long_lived import test_pause_resume

    there = {n for n in dir(test_pause_resume) if n.startswith("test_")}
    assert len(BUILT_LONG_LIVED) == 2
    assert BUILT_LONG_LIVED <= there, sorted(BUILT_LONG_LIVED - there)


def test_every_name_the_gate_builds_is_a_test_there() -> None:
    from tests.db.gate import test_assistant_change, test_gate, test_untrusted

    there = {
        name
        for module in (test_assistant_change, test_gate, test_untrusted)
        for name, value in vars(module).items()
        if name.startswith("test_") and callable(value)
    }
    assert len(BUILT_BY_GATE) == 8
    assert BUILT_BY_GATE <= there, sorted(BUILT_BY_GATE - there)


def test_every_name_the_kernel_pin_added_is_a_test_there() -> None:
    from tests.db.agent_runs import test_llm_calls_and_snapshots

    there = {n for n in dir(test_llm_calls_and_snapshots) if n.startswith("test_")}
    assert len(BUILT_FOR_KERNEL_PINS) == 3
    assert BUILT_FOR_KERNEL_PINS <= there, sorted(BUILT_FOR_KERNEL_PINS - there)


#: oaf-kernel#216: a triggered start runs its bound trigger's pinned target and nothing else. Not
#: phase 3 names; kept here beside the other kernel-pin names for the same two checks.
TRIGGER_TARGET_NAMES = frozenset(
    {
        "test_triggered_start_runs_the_targets_frozen_version",
        "test_triggered_start_refuses_a_target_that_is_not_live",
        "test_triggered_start_refuses_a_target_its_trigger_does_not_pin",
    }
)


def test_every_trigger_target_name_is_in_the_kernel_suite_and_a_test_here() -> None:
    from tests.db import test_triggered

    assert TRIGGER_TARGET_NAMES <= _suite_names(), sorted(TRIGGER_TARGET_NAMES - _suite_names())
    assert not TRIGGER_TARGET_NAMES & set(DEFERRED), "the pinned kernel still defers one of them"
    there = {n for n in dir(test_triggered) if n.startswith("test_")}
    assert TRIGGER_TARGET_NAMES <= there, sorted(TRIGGER_TARGET_NAMES - there)


def test_a_name_missing_from_the_suite_is_found() -> None:
    """The negative control for the first test: a planted name is not in the kernel's suite."""
    planted = {**PHASE_3_NAMES, "test_planted_name_no_suite_has": _HERE}
    assert set(planted) - _suite_names() == {"test_planted_name_no_suite_has"}


# --- the names P3-5b builds, against a real database ---------------------------------------------


async def test_start_run_refuses_unpublished_version_outside_test(
    app_engine, worker_engine, rows: Rows, mint: str
) -> None:
    ctx = rows.credential("session").context()
    kit = wiring(app_engine, worker_engine)
    agent = "agt_" + "a" * 32

    def start(version: int | None, snapshot: str | None = None) -> StartRunRequest:
        return StartRunRequest(
            definition=DefinitionRef(
                kind="agent", id=agent, version=version, test_snapshot_id=snapshot
            ),
            input={},
            test=snapshot is not None,
            idempotency_key=new_id("idm"),
        )

    with pytest.raises(ApiError) as draft:
        await kit.service.start_run(ctx, start(1))
    assert (draft.value.code, draft.value.status) == ("run.definition_not_published", 409)
    # A test run of the draft names its snapshot and is not refused.
    kit.agents.freeze("snp_planted_1", frozen_agent())
    tested = await kit.service.start_run(ctx, start(None, "snp_planted_1"))
    assert tested.test is True and tested.definition.test_snapshot_id == "snp_planted_1"
    assert tested.definition.version is None
    kit.agents.publish(agent, 1, frozen_agent())
    assert (await kit.service.start_run(ctx, start(1))).definition.version == 1
    # A version not published is refused; an omitted one is the current published version,
    # resolved and stored at queue time.
    with pytest.raises(ApiError) as unpublished:
        await kit.service.start_run(ctx, start(2))
    assert (unpublished.value.code, unpublished.value.status) == (
        "run.definition_not_published",
        409,
    )
    latest = await kit.service.start_run(ctx, start(None))
    assert latest.definition.version == 1
    kit.agents.publish(agent, 2, frozen_agent())
    stored = await kit.service.get_run(ctx, latest.id)
    assert stored.definition.version == 1, "a republish moved a queued run"
    assert kit.identity.scopes[latest.id].version_ref == f"agent:{agent}:1"


async def _park(tree: Tree, parent: ActiveRun) -> None:
    await tree.kit.worker.drive(parent)
    assert tree.row(parent.run_id, "status", "lease_owner") == ("waiting", None)


async def test_test_run_resumes_on_its_snapshot(tree: Tree) -> None:
    """A test run waits on a child, the agent moves on meanwhile -- a new published version and an
    edited draft -- and the resumed claim still runs the snapshot it started on."""
    snapshot = "snp_planted_2"
    tree.kit.agents.freeze(
        snapshot,
        frozen_agent().model_copy(
            update={
                "configuration": frozen_agent().configuration.model_copy(
                    update={"prompt": "the snapshot's prompt"}
                ),
                "child_agents": (AgentVersionRef(id=CHILD_ID, version=1),),
            }
        ),
    )
    ref = DefinitionRef(kind="agent", id=PARENT_ID, test_snapshot_id=snapshot)
    started = await tree.service.start_run(
        tree.caller.context(),
        StartRunRequest(definition=ref, input={}, test=True, idempotency_key=new_id("idm")),
    )
    first = await tree.claim(started.id)
    child = await tree.child(first)
    await _park(tree, first)
    assert (await tree.service.get_run(tree.caller.context(), started.id)).status == "waiting"
    # The agent moves on: a later published version, and a later snapshot of an edited draft.
    tree.kit.agents.publish(
        PARENT_ID,
        2,
        frozen_agent().model_copy(
            update={
                "configuration": frozen_agent().configuration.model_copy(
                    update={"prompt": "the published prompt"}
                )
            }
        ),
    )
    tree.kit.agents.freeze("snp_planted_3", frozen_agent())
    c = await tree.claim(child.id)
    await tree.finish(c)
    assert await tree.sweep() == 1
    tree.kit.log.calls.clear()
    tree.kit.runner.specs.clear()
    again = await tree.claim(started.id)
    resumed = await tree.service.get_run(tree.caller.context(), started.id)
    assert (resumed.test, resumed.definition) == (True, ref)
    # The kernel's last assertion of this name: the pins, read with the resumed claim's own run
    # credential, name the snapshot (``get_run_pins``, oaf-orchestrator#83).
    assert (await tree.service.get_run_pins(again.ctx, started.id)).definition == ref
    # Read at this claim, with this claim's credential, and only the snapshot.
    assert ("m06", "get_test_snapshot", snapshot) in tree.kit.log.calls
    assert not [c for c in tree.kit.log.calls if c[1] == "get_frozen" and PARENT_ID in str(c[2])]
    [spec] = tree.kit.runner.specs
    assert spec.engine_spec is not None
    assert spec.engine_spec["definition"]["configuration"]["prompt"] == "the snapshot's prompt"
    assert tree.kit.identity.scopes[started.id].version_ref == f"agent:{PARENT_ID}:{snapshot}"
    await tree.kit.worker._stop_heartbeat(again)


async def test_cancel_runs_of_cancels_every_running_run_of_definition(
    app_engine, worker_engine, rows: Rows, mint: str, su
) -> None:
    ctx = rows.credential("session").context()
    kit = wiring(app_engine, worker_engine)
    stopped, kept = "agt_" + "c" * 32, "agt_" + "d" * 32
    for agent in (stopped, kept):
        kit.agents.publish(agent, 1, frozen_agent())
    kit.agents.publish(stopped, 2, frozen_agent())

    def start(agent: str, version: int) -> StartRunRequest:
        return StartRunRequest(
            definition=DefinitionRef(kind="agent", id=agent, version=version),
            input={},
            idempotency_key=new_id("idm"),
        )

    finished = (await kit.service.start_run(ctx, start(stopped, 1))).id
    done = await kit.worker.claim_and_start()
    assert done is not None and done.run_id == finished
    await kit.service.append_events(
        done.ctx, finished, done.claim.fencing, [RunEventIn(type="run.engine.finished", payload={})]
    )
    await kit.worker.drive(done)
    running = (await kit.service.start_run(ctx, start(stopped, 1))).id
    claim = await kit.worker.claim_and_start()
    assert claim is not None and claim.run_id == running
    queued = (await kit.service.start_run(ctx, start(stopped, 2))).id  # any version
    other = (await kit.service.start_run(ctx, start(kept, 1))).id

    assert await kit.service.cancel_runs_of(ctx, "agent", stopped) == 2
    assert (await kit.service.get_run(ctx, queued)).status == "cancelled"
    # The claimed one is ended by its lease holder, in the run-end order.
    assert (await kit.service.get_run(ctx, running)).status_reason == "cancel_requested"
    await kit.worker.drive(claim)
    assert (await kit.service.get_run(ctx, running)).status == "cancelled"
    assert (await kit.service.get_run(ctx, finished)).status == "succeeded"
    assert (await kit.service.get_run(ctx, other)).status == "queued"
    # Nothing left to stop.
    assert await kit.service.cancel_runs_of(ctx, "agent", stopped) == 0
    # Only a person's credential stops an agent; a run's never does.
    with pytest.raises(ApiError) as box:
        await kit.service.cancel_runs_of(claim.ctx, "agent", kept)
    assert box.value.code == "auth.forbidden"
    assert (await kit.service.get_run(ctx, other)).status == "queued"


#: glue#372 (P4S-40): an alert rule's bound job starts its rule's published workflow and nothing
#: else. Added by the kernel pin that carries oaf-kernel#240; built in
#: ``tests/db/test_alert_start.py``.
ALERT_JOB_NAMES = frozenset(
    {
        "test_alert_job_starts_its_rules_published_workflow",
        "test_alert_job_start_refused_for_another_workflow_version_or_tenant",
    }
)


def test_every_alert_job_name_is_in_the_kernel_suite_and_a_test_here() -> None:
    from tests.db import test_alert_start

    assert ALERT_JOB_NAMES <= _suite_names(), sorted(ALERT_JOB_NAMES - _suite_names())
    assert not ALERT_JOB_NAMES & set(DEFERRED), "the pinned kernel still defers one of them"
    there = {n for n in dir(test_alert_start) if n.startswith("test_")}
    assert ALERT_JOB_NAMES <= there, sorted(ALERT_JOB_NAMES - there)


#: **Every suite name this repository has not built, exactly.**
#:
#: The assertions above are one-directional -- each map is a SUBSET of the kernel's names -- so a
#: name the kernel ADDS is invisible to them. ``DEFERRED`` cannot cover the gap either: it maps a
#: name to the phase that will write it, and the kernel's own ``tests/contract/test_m09_fake.py``
#: asserts no written name appears in it. So nothing here failed when the pin moved and eight new
#: conformance names arrived, and two of them would have gone unbuilt in silence (oaf-engines#42).
#:
#: This closes that direction. It is compared for EQUALITY, so a kernel addition fails here until
#: somebody classifies it, and a name built later fails here until it leaves the list. It records a
#: pre-existing gap and is not a licence: these 42 predate this ticket and are filed as their own
#: backlog item.
KNOWN_UNBUILT: frozenset[str] = frozenset(
    {
        "test_approval_link_answers_only_its_pending_action",
        "test_begin_operation_after_approval_is_answered_from_ledger_state_not_replayed",
        "test_box_lost_fails_or_resumes_with_reason",
        "test_box_stopped_before_credentials_revoked_at_run_end",
        "test_broker_token_is_refused_by_every_endpoint",
        "test_cancel_of_ended_run_is_refused",
        "test_claim_round_robin_across_tenants_within_cap",
        "test_consume_refused_when_the_request_differs_from_the_approved_one",
        "test_deleted_tenant_waiting_runs_cancelled_and_restore_resumes_nothing",
        "test_event_inserted_only_when_state_transaction_commits",
        "test_events_seq_contiguous_and_in_commit_order",
        "test_fake_approval_rule_requires_approval_for_write_act_unless_off_and_not_untrusted_or_safe_after_untrusted",
        "test_fake_triggered_start_refused_after_firing_credential_revoked",
        "test_get_triggered_run_none_after_revocation_stays_none_for_that_credential",
        "test_job_credential_admitted_only_on_listed_tables",
        "test_job_credential_gets_not_found_for_another_tenants_run",
        "test_job_credential_reads_a_run_of_its_own_tenant",
        "test_ledger_unknown_outcome_reconciles_before_retry",
        "test_ledger_unknown_outcome_without_reconcile_waits_for_person",
        "test_lifecycle_definer_takes_tenant_from_event_row",
        "test_limit_hit_ends_run_timed_out_naming_the_limit",
        "test_m9_event_readers_have_no_grant_outside_their_table",
        "test_new_claim_revokes_previous_claims_credential",
        "test_only_box_reportable_event_types_accepted_from_run_credential",
        "test_operator_run_cap_override_applies_to_that_tenant_only",
        "test_pending_action_answered_once",
        "test_pending_action_creator_cannot_answer",
        "test_pending_action_deadline_applies_its_outcome",
        "test_queue_health_has_no_tenant_data",
        "test_retention_change_pushes_expiry_to_files",
        "test_run_cannot_create_tool_approval_or_unknown_outcome_directly",
        "test_run_committed_executable_only_by_firing_outcome_owner",
        "test_run_credential_expiry_follows_lease_renewal",
        "test_run_credential_reads_only_its_own_run",
        "test_stale_claim_box_events_and_inputs_refused",
        "test_starter_may_answer_action_created_by_their_run",
        "test_summary_only_run_stores_no_inputs_outputs_or_item_data",
        "test_suspended_tenant_runs_cancelled_waiting_kept",
        "test_tenant_over_cap_does_not_delay_another_tenant",
        "test_trigger_response_carries_allow_listed_headers_and_drops_the_rest",
        "test_triggered_start_sets_untrusted_input_seen",
        "test_waiting_run_holds_no_box",
    }
)


def _built_anywhere() -> set[str]:
    """Every test function name under ``tests/``, read with ``ast`` rather than imported.

    Importing would need a database and every optional dependency; the question here is only which
    names EXIST, and a parse answers it for the whole tree in milliseconds.
    """
    import ast
    import pathlib

    root = pathlib.Path(__file__).resolve().parents[2]
    found: set[str] = set()
    for path in (root / "tests").rglob("test_*.py"):
        try:
            tree = ast.parse(path.read_text())
        except SyntaxError:  # pragma: no cover - a broken test file fails its own run
            continue
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith(
                "test_"
            ):
                found.add(node.name)
    return found


def test_every_kernel_suite_name_is_built_here_deferred_or_knowingly_not() -> None:
    """The direction the other assertions do not check: nothing in the kernel's M09 suite is
    unaccounted for. A name the kernel adds fails here rather than leaving quietly."""
    unbuilt = _suite_names() - _built_anywhere() - set(DEFERRED)
    assert unbuilt == KNOWN_UNBUILT, (
        "the kernel's M09 suite and this repository have drifted. "
        f"New and unbuilt, so classify or build: {sorted(unbuilt - KNOWN_UNBUILT)}. "
        f"Now built, so remove from KNOWN_UNBUILT: {sorted(KNOWN_UNBUILT - unbuilt)}"
    )


def test_the_known_unbuilt_list_holds_only_real_suite_names() -> None:
    """A stale entry would hide a real gap behind a name the suite no longer has."""
    assert KNOWN_UNBUILT <= _suite_names(), sorted(KNOWN_UNBUILT - _suite_names())
    assert not KNOWN_UNBUILT & set(PHASE_3_NAMES), sorted(KNOWN_UNBUILT & set(PHASE_3_NAMES))


def test_every_list_operations_name_is_a_test_of_the_ledger_module() -> None:
    """oaf-engines#42's eight names, each a test of the operation ledger's own module."""
    from tests.db import test_ledger

    there = {n for n in dir(test_ledger) if n.startswith("test_")}
    assert len(BUILT_LIST_OPERATIONS) == 8, sorted(BUILT_LIST_OPERATIONS)
    assert BUILT_LIST_OPERATIONS <= there, sorted(BUILT_LIST_OPERATIONS - there)


def test_every_assignments_name_is_a_test_here() -> None:
    """oaf-kernel#333's ``M09AssignmentsSuite`` (OpenAgenticFramework#671 slice 1b): the kernel's
    list is its suite's, and both names are tests of one module here, over the real worker and
    interpreter."""
    from tests.db.gate import test_secret_assignments

    suite = {n for n in dir(M09AssignmentsSuite) if n.startswith("test_")}
    assert (
        set(ASSIGNMENTS_NAMES)
        == suite
        == {
            "test_run_of_an_unassigned_target_fails_at_start_naming_the_connection",
            "test_the_brokers_refusal_is_the_steps_tool_error_and_names_the_nodes_connection",
        }
    )
    there = {n for n in dir(test_secret_assignments) if n.startswith("test_")}
    assert suite <= there, sorted(suite - there)
