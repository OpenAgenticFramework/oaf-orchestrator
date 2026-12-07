# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The licence gate's expression reader, which decides whether a build is refused.

``scripts/check_licences.py`` is a CI gate, so its own logic needs a test: a reader that accepted
everything would make the gate green for ever, and one that refused everything would be removed
within a day. The interesting rules are that ``AND`` binds tighter than ``OR``, that an expression
with an operator it does not understand is **not** allowed, and that a package whose metadata says
nothing is reported rather than passed.
"""

import pytest
from scripts.check_licences import ALLOWED, allowed


@pytest.mark.parametrize(
    "expression",
    [
        "MIT",
        "Apache-2.0",
        "MIT AND Python-2.0",
        "Apache-2.0 OR BSD-3-Clause",
        "Apache-2.0 OR Nonsense-1.0",  # a choice is enough: one allowed disjunct
        "Nonsense-1.0 OR MIT",
    ],
)
def test_an_allowed_combination(expression: str) -> None:
    # A package name is required now (#587): entries may be limited to named distributions,
    # and a caller that omitted it would make every such entry cover everything. These
    # expressions are permissive, so any name does. LGPL moved out of this list -- it is
    # admitted for psycopg only, and tests/test_image_licences.py covers both halves.
    assert allowed(expression, "any-package") is True


@pytest.mark.parametrize(
    "expression",
    [
        "",
        "Nonsense-1.0",
        "MIT AND Nonsense-1.0",  # a conjunction binds every licence it names
        "GPL-2.0-only",
        "(MIT OR Apache-2.0)",  # parentheses: an expression this reader does not understand
        "GPL-3.0-only WITH Classpath-exception-2.0",
        "LGPL-2.1+",
        "MIT or Apache-2.0",  # SPDX operators are upper case; lower case is not an operator
    ],
)
def test_a_refused_or_unreadable_expression(expression: str) -> None:
    assert allowed(expression, "any-package") is False


def test_and_binds_tighter_than_or() -> None:
    """``A AND B OR C`` is ``(A AND B) OR C``, so an allowed ``C`` alone is enough."""
    assert allowed("Nonsense-1.0 AND MIT OR Apache-2.0", "any-package") is True
    assert allowed("Nonsense-1.0 AND MIT OR Other-1.0", "any-package") is False


def test_the_allowlist_is_a_list_of_spdx_identifiers() -> None:
    """Each entry is a single identifier: an expression in the list would never be matched.

    ``allowed`` splits on the operators before looking anything up, so ``"MIT AND Python-2.0"``
    sitting in ``ALLOWED`` would be dead weight that looks like a permission.
    """
    for entry in ALLOWED:
        assert " AND " not in entry and " OR " not in entry, entry
        assert entry == entry.strip() and entry
