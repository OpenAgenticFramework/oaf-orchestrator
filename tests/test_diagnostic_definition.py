# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The diagnostic task: definition, input, scope, engine and box spec, with no database (P2-5)."""

import pytest
from oaf_kernel.errors import ApiError
from pydantic import SecretStr

from oaf_orchestrator.diagnostic.definition import (
    DIAGNOSTIC_DEFINITION,
    approval_outcome,
    is_diagnostic,
    store_input,
    validate_input,
    with_diagnostic,
)
from oaf_orchestrator.diagnostic.scope import diagnostic_scope
from oaf_orchestrator.engine.boxspec import diagnostic_box_spec
from oaf_orchestrator.settings import Settings
from tests.fakes import DIAGNOSTIC_IMAGE, PROVIDER_ID, descriptor

EVERY_KIND = [
    {"kind": "emit_log"},
    {"kind": "emit_progress"},
    {"kind": "emit_output", "answer": "a"},
    {"kind": "sleep", "seconds": 1},
    {"kind": "wait_for_approval"},
    {"kind": "side_effect", "tool": "diag.effect.keyed", "then": "crash_after_call"},
    {"kind": "brokered_call"},
    {"kind": "llm_call", "model": "m"},
    {"kind": "save_artifact"},
    {"kind": "start_child", "actions": [{"kind": "succeed"}], "awaited": False},
    {"kind": "probe_isolation", "targets": {"database": ["db:5432"]}},
    {"kind": "crash"},
    {"kind": "hang"},
    {"kind": "fail"},
    {"kind": "succeed"},
]


def test_every_action_kind_the_box_runs_is_accepted() -> None:
    script = validate_input({"actions": EVERY_KIND, "limits": {"run_time_s": 5}})
    assert [a.kind for a in script.actions] == [a["kind"] for a in EVERY_KIND]
    assert (script.run_time_s, script.attempts) == (5, 3)


def test_a_triggered_start_may_carry_a_payload_and_a_person_may_not() -> None:
    raw = {"actions": [{"kind": "succeed"}], "trigger_payload": {"body": "outside"}}
    assert validate_input(raw, triggered=True).trigger_payload == {"body": "outside"}
    with pytest.raises(ApiError):
        validate_input(raw)


def test_a_summary_only_run_keeps_the_script_and_drops_the_payload() -> None:
    raw = {"actions": [{"kind": "succeed"}], "summary_only": True, "trigger_payload": "x"}
    kept = store_input(raw, validate_input(raw, triggered=True))
    assert kept == {"actions": [{"kind": "succeed"}], "summary_only": True}
    plain = {"actions": [{"kind": "succeed"}], "trigger_payload": "x"}
    assert store_input(plain, validate_input(plain, triggered=True)) == plain


def test_the_deadline_outcome_is_the_stored_inputs() -> None:
    stored = {
        "actions": [
            {"kind": "emit_log"},
            {"kind": "wait_for_approval", "deadline_outcome": "fail_run"},
            {"kind": "wait_for_approval"},
        ]
    }
    assert approval_outcome(stored, "diag:1") == "fail_run"
    assert approval_outcome(stored, "diag:2") == "reject"
    for step in ("diag:0", "diag:3", "diag:-1", "diag:x", "step", None, "diag:0001"):
        with pytest.raises(ApiError):
            approval_outcome(stored, step)
    with pytest.raises(ApiError):
        approval_outcome(None, "diag:1")


def test_only_the_built_in_definition_is_diagnostic() -> None:
    assert is_diagnostic(DIAGNOSTIC_DEFINITION)
    assert not is_diagnostic(DIAGNOSTIC_DEFINITION.model_copy(update={"version": 2}))
    assert not is_diagnostic(DIAGNOSTIC_DEFINITION.model_copy(update={"id": "other"}))
    assert not is_diagnostic(DIAGNOSTIC_DEFINITION.model_copy(update={"test_snapshot_id": "s"}))


def test_scope_names_its_provider_and_diagnostic_children_only() -> None:
    scope = diagnostic_scope("usr_x", PROVIDER_ID)
    assert (scope.version_ref, scope.child_refs) == ("diagnostic:1", frozenset({"diagnostic:1"}))
    assert scope.providers == frozenset({PROVIDER_ID})
    assert scope.bound_connection_ids == frozenset()
    assert diagnostic_scope("usr_x", None).providers == frozenset()


def test_the_built_in_engine_resumes_and_replaces_a_file_entry_of_the_same_pin() -> None:
    planted = descriptor(engine_id="diagnostic", version="1", can_resume=False)
    engines = with_diagnostic((descriptor(), planted), DIAGNOSTIC_IMAGE)
    found = [d for d in engines if d.engine_id == "diagnostic"]
    assert len(found) == 1 and found[0].can_resume and found[0].image_digest == DIAGNOSTIC_IMAGE
    assert any(d.engine_id == "minimal" for d in engines)


def test_the_box_spec_is_a_diagnostic_box_of_the_image_with_its_one_route() -> None:
    spec = diagnostic_box_spec(
        run_id="run_" + "1" * 32,
        fencing=1,
        image=DIAGNOSTIC_IMAGE,
        run_token=SecretStr("planted-token"),
        cpu=1,
        memory_mb=1024,
        disk_mb=2048,
        run_time_s=20,
        provider_ids=[PROVIDER_ID],
    )
    assert (spec.kind, spec.image, spec.engine_spec, spec.limits.workspace_mb) == (
        "diagnostic",
        DIAGNOSTIC_IMAGE,
        None,
        None,
    )
    assert [r.route for r in spec.routes] == [f"provider-{PROVIDER_ID}"]
    assert "planted-token" not in repr(spec)


def test_the_diagnostic_image_setting_takes_a_digest_never_a_tag(monkeypatch) -> None:
    monkeypatch.setenv("OAF_DIAGNOSTIC_IMAGE", DIAGNOSTIC_IMAGE)
    assert Settings().diagnostic_image == DIAGNOSTIC_IMAGE
    monkeypatch.setenv(
        "OAF_DIAGNOSTIC_IMAGE", "ghcr.io/openagenticframework/oaf-box-diagnostic:latest"
    )
    with pytest.raises(ValueError):
        Settings()
