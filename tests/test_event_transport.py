# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The coalescer's payloads, without a database: chunked under the NOTIFY limit, read back whole."""

import uuid

from oaf_orchestrator.events.coalescer import MAX_PAYLOAD_BYTES, chunk_payloads, parse_payload


def test_payloads_stay_under_the_notify_limit_and_lose_no_pointer() -> None:
    pointers = {uuid.uuid4().hex: n for n in range(1, 1001)}  # ~40 kB of pointers
    chunks = chunk_payloads(pointers)
    assert len(chunks) > 1
    assert all(len(chunk.encode()) <= MAX_PAYLOAD_BYTES < 8000 for chunk in chunks)
    read: dict[str, int] = {}
    for chunk in chunks:
        read.update(parse_payload(chunk))
    assert read == pointers


def test_a_malformed_pointer_is_skipped_never_trusted() -> None:
    good = uuid.uuid4().hex
    found = parse_payload(f"{good}:7,not-a-run:3,{'g' * 32}:1,{good}:x,{good}:9")
    assert found == {good: 9}


def test_payload_names_no_tenant() -> None:
    run = uuid.uuid4().hex
    assert chunk_payloads({run: 12}) == [f"{run}:12"]
