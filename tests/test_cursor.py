# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""An event position is read by the kernel's parser, so a bad one is 400 and never 500.

The slice's ``test_malformed_cursor_is_400``. It is a route-level test with no database because
that is where the decision is: the position is parsed before anything is read, so a client that
sends nonsense gets a refusal that names the field rather than a server error that names nothing.

Both halves are here. Refusing the malformed is only half a cursor parser: one that refused
everything would pass that half and make the stream unreadable, so the shapes that **are**
positions are checked too.
"""

import pytest
from oaf_kernel.errors import ApiError
from oaf_kernel.run_events import EventCursor, format_cursor, parse_cursor

MALFORMED = [
    "",
    "1",
    "1.",
    ".1",
    "1.2.3",
    "a.b",
    "1.-2",
    "-1.2",
    "1 . 2",
    " 1.2",
    "1.2 ",
    "1,2",
    "٣.٤",  # Arabic-Indic digits: ``\\d`` would take these, the parser's ASCII class does not
    "1.2\n",
    "99999999999999999999.1",  # past a bigint, so it can name no stored event
    "1.99999999999999999999",
]


@pytest.mark.parametrize("raw", MALFORMED)
def test_malformed_cursor_is_400(raw: str) -> None:
    with pytest.raises(ApiError) as raised:
        parse_cursor(raw)
    assert (raised.value.code, raised.value.status) == ("run.event_cursor_invalid", 400)


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("0.0", EventCursor(0, 0)),
        ("1.0", EventCursor(1, 0)),
        ("1.1", EventCursor(1, 1)),
        ("2.4096", EventCursor(2, 4096)),
        ("9223372036854775807.9223372036854775807", EventCursor(2**63 - 1, 2**63 - 1)),
    ],
)
def test_a_position_round_trips(raw: str, expected: EventCursor) -> None:
    assert parse_cursor(raw) == expected
    assert format_cursor(expected) == raw
