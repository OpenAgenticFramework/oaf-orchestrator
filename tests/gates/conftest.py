# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Fixtures of the gate suites: the outside world's tables, the caller, the mutation.

The database is the one ``scripts/db_setup.sh`` prepares for the database tests, with one
difference the workflow arranges: its data directory is on the runner's disk, not on tmpfs, because
gate (e) restarts it mid-step and ADR 0015 gate 4 is measured "on the target disk".

There is no reaper fixture: the lease reaper is the worker processes' own (``harness``).
"""

import uuid
from collections.abc import Iterator

import psycopg
import pytest

from tests.dbfixtures import Credential, Rows
from tests.gates import mutations
from tests.gates.box import GATE_SCHEMA, GATE_TABLES
from tests.gates.harness import record


@pytest.fixture(scope="session", autouse=True)
def planted() -> str | None:
    """The mutation this run is under, planted in the test process too (gates (c) and (g) drive
    the services in-process)."""
    name = mutations.active()
    mutations.apply(name)
    return name


@pytest.fixture
def outside(su: psycopg.Connection) -> Iterator[psycopg.Connection]:
    """The outside world's tables, emptied before each gate."""
    su.execute(GATE_SCHEMA)
    su.execute(f"TRUNCATE {GATE_TABLES}")
    yield su


@pytest.fixture
def caller(rows: Rows, su: psycopg.Connection, mint: str) -> Iterator[Credential]:
    """An admin's session in an active tenant (A15 applies deadlines only for active tenants)."""
    found = rows.credential("session")
    tenant = uuid.UUID(found.tenant_id.partition("_")[2])
    su.execute(
        "INSERT INTO oaf.tenant_links (tenant_id, state) VALUES (%s, 'active') "
        "ON CONFLICT (tenant_id) DO UPDATE SET state = 'active'",
        (tenant,),
    )
    try:
        yield found
    finally:
        su.execute("DELETE FROM oaf.tenant_links WHERE tenant_id = %s", (tenant,))


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[None]):  # type: ignore[no-untyped-def]
    """Every failed gate in the result file too, with its first line: a gate that failed before
    reaching its verdict (a run that never ended) must not be missing from the record."""
    outcome = yield
    report = outcome.get_result()
    if report.when == "call" and report.failed:
        first = str(call.excinfo.value).splitlines()[0][:300] if call.excinfo else ""
        record(item.name, "FAILED", reason=repr(first))
