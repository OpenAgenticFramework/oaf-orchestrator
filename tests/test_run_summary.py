# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A run's summary row (``listRuns``) against its whole view (``getRun``), with no database."""

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest
from oaf_kernel.contracts.m09_orchestrator import Actor

from oaf_orchestrator.runs.service import _run, _summary

TENANT = "ten_00000000000000000000000000000001"


def _row(**changes: Any) -> SimpleNamespace:
    """A ``runs`` row as ``_COLUMNS`` reads it."""
    run_id = uuid.uuid4()
    row: dict[str, Any] = {
        "id": run_id,
        "kind": "agent",
        "definition_kind": "assistant",
        "definition_id": "assistant",
        "definition_version": 2,
        "test_snapshot_id": None,
        "node_id": None,
        "system_task": None,
        "status": "succeeded",
        "status_reason": None,
        "failed_step": None,
        "limit_hit": None,
        "parent_run_id": None,
        "root_run_id": run_id,
        "awaited": True,
        "trigger": None,
        "started_by_kind": "user",
        "started_by_id": "usr_00000000000000000000000000000002",
        "test": False,
        "summary_only": False,
        "long_lived": False,
        "untrusted_input_seen": False,
        "input": {"secret": "kept out of the summary"},
        "output": {"answer": 42},
        "started_at": datetime(2026, 12, 17, 10, 0, tzinfo=UTC),
        "ended_at": datetime(2026, 12, 17, 10, 1, tzinfo=UTC),
        "thread_id": None,
        "refused_hosts": [],
        "denied_hosts": [],
    }
    row.update(changes)
    return SimpleNamespace(**row)


@pytest.mark.parametrize(
    ("kind", "actor_id"),
    [
        ("user", "usr_00000000000000000000000000000002"),
        ("api_key", "key_00000000000000000000000000000003"),
        ("run", "run_00000000000000000000000000000004"),
        ("publisher", "usr_00000000000000000000000000000005"),
        ("system", "system"),
        ("assistant", "assistant"),
        ("job", "job_00000000000000000000000000000006"),
    ],
)
def test_the_summary_names_the_starter_exactly_as_get_run_does(kind: str, actor_id: str) -> None:
    row = _row(started_by_kind=kind, started_by_id=actor_id)
    summary = _summary(row)
    assert summary.started_by == Actor(kind=kind, id=actor_id)
    assert summary.started_by == _run(row, TENANT).started_by


def test_a_summary_only_run_still_says_who_started_it() -> None:
    """Summary-only drops the payloads, never the starter: ``getRun`` keeps it too."""
    row = _row(summary_only=True)
    assert _summary(row).started_by == _run(row, TENANT).started_by
    assert "input" not in _summary(row).model_dump()
