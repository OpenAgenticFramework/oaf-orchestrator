# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The lifecycle consumer's pieces that need no database: its settings and its grouping.

The grouping is what keeps the cursor honest: it may move only past a whole outbox transaction,
because the next read is strictly after the cursor and would skip the rest of a transaction it
stopped inside.
"""

import uuid
from pathlib import Path

import pytest
from sqlalchemy.engine import make_url

from oaf_orchestrator.consumers import LIFECYCLE_TYPES, _by_transaction, _Event
from oaf_orchestrator.settings import SettingError, Settings


def event(xact: int, event_type: str = "tenancy.tenant.suspended") -> _Event:
    return _Event(xact, uuid.uuid4(), event_type)


def test_events_are_grouped_by_whole_transaction_in_the_readers_order() -> None:
    a1, a2, b1, c1, c2 = event(7), event(7), event(9), event(12), event(12)
    groups = _by_transaction([a1, a2, b1, c1, c2])
    assert [(xact, [e.event_id for e in group]) for xact, group in groups] == [
        (7, [a1.event_id, a2.event_id]),
        (9, [b1.event_id]),
        (12, [c1.event_id, c2.event_id]),
    ]
    assert _by_transaction([]) == []


def test_the_lifecycle_types_are_exactly_the_four_a78_answers() -> None:
    assert {t.removeprefix("tenancy.tenant.") for t in LIFECYCLE_TYPES} == {
        "suspended",
        "reactivated",
        "deleted",
        "restored",
    }


def test_the_maintenance_login_needs_its_own_password_file(tmp_path: Path) -> None:
    worker = tmp_path / "worker.password"
    worker.write_text("worker-secret\n")
    base = Settings(database_user="oaf_worker", database_password_file=worker)
    with pytest.raises(SettingError, match="OAF_MAINT_DATABASE_PASSWORD_FILE"):
        base.maint_conninfo_url()

    maint = tmp_path / "maint.password"
    maint.write_text("maint-secret\n")
    url = make_url(
        Settings(
            database_user="oaf_worker",
            database_password_file=worker,
            maint_database_password_file=maint,
        ).maint_conninfo_url()
    )
    assert (url.username, url.password, url.host, url.database) == (
        "oaf_orchestrator_consumers",
        "maint-secret",
        "postgres",
        "oaf",
    )


def test_an_empty_maintenance_password_file_is_refused(tmp_path: Path) -> None:
    worker = tmp_path / "worker.password"
    worker.write_text("worker-secret")
    empty = tmp_path / "maint.password"
    empty.write_text("\n")
    settings = Settings(database_password_file=worker, maint_database_password_file=empty)
    with pytest.raises(SettingError, match="is empty"):
        settings.maint_conninfo_url()


def test_the_maintenance_url_keeps_the_query_of_the_process_url(tmp_path: Path) -> None:
    """TLS settings in the URL hold for the maintenance connection too."""
    maint = tmp_path / "maint.password"
    maint.write_text("maint-secret")
    worker = tmp_path / "worker.password"
    worker.write_text("worker-secret")
    url = make_url(
        Settings(
            database_url="postgresql+psycopg://oaf_worker@db.internal:6432/oaf"
            "?sslmode=verify-full&sslrootcert=/run/ca.pem",
            database_password_file=worker,
            maint_database_password_file=maint,
        ).maint_conninfo_url()
    )
    assert (url.drivername, url.username, url.password, url.host, url.port, url.database) == (
        "postgresql+psycopg",
        "oaf_orchestrator_consumers",
        "maint-secret",
        "db.internal",
        6432,
        "oaf",
    )
    assert dict(url.query) == {"sslmode": "verify-full", "sslrootcert": "/run/ca.pem"}


def test_the_operators_login_is_refused_before_any_password_is_read(tmp_path: Path) -> None:
    """``oaf_maint``'s password is stored nowhere and A85 refuses it: the process stops at start."""
    worker = tmp_path / "worker.password"
    worker.write_text("worker-secret")
    maint = tmp_path / "maint.password"
    maint.write_text("maint-secret")
    settings = Settings(
        database_password_file=worker,
        maint_database_user="oaf_maint",
        maint_database_password_file=maint,
    )
    with pytest.raises(SettingError, match="must not be oaf_maint") as refused:
        settings.maint_conninfo_url()
    assert "secret" not in str(refused.value)


def test_the_maintenance_login_is_read_from_the_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What a deployment sets: ``OAF_MAINT_DATABASE_PASSWORD_FILE``, and ``OAF_MAINT_DATABASE_USER``
    left at its default."""
    worker = tmp_path / "worker.password"
    worker.write_text("worker-secret")
    maint = tmp_path / "oaf_orchestrator_consumers.password"
    maint.write_text("consumers-secret")
    monkeypatch.setenv("OAF_DATABASE_USER", "oaf_worker")
    monkeypatch.setenv("OAF_DATABASE_PASSWORD_FILE", str(worker))
    monkeypatch.setenv("OAF_MAINT_DATABASE_PASSWORD_FILE", str(maint))
    monkeypatch.delenv("OAF_MAINT_DATABASE_USER", raising=False)
    settings = Settings()
    assert make_url(settings.database_conninfo_url()).username == "oaf_worker"
    url = make_url(settings.maint_conninfo_url())
    assert (url.username, url.password) == ("oaf_orchestrator_consumers", "consumers-secret")
