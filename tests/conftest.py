# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The database fixtures, visible to every test package.

They live in ``tests/dbfixtures.py`` and are imported here rather than defined in one package's
``conftest.py``, because two packages need them: ``tests/db`` drives the schema and the engine
directly, and ``tests/contract`` runs the slice's suite over the same database. A fixture is only
built when a test asks for it, so the tests that need no database -- which is most of them -- are
untouched by this import.

**The gate suites are collected only when asked for** (``OAF_GATES=1``). They run alone, on the
self-hosted runner, nightly and on demand (``.github/workflows/gates.yml``), and take minutes of
wall clock by design; collecting them into every ``pytest`` run would either run them where they
must not run or report them skipped in a database suite that must show 0 skipped.
"""

import os

from tests.dbfixtures import (  # noqa: F401  (re-exported as fixtures)
    app_engine,
    bound_target,
    consumers_engine,
    files_maintenance_engine,
    maint_engine,
    mint,
    rows,
    su,
    worker_engine,
)

collect_ignore = [] if os.environ.get("OAF_GATES") == "1" else ["gates"]
