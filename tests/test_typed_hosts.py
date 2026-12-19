# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The sites a person typed into their own start (OpenAgenticFramework#55, ``web_access.py``).

A host the person named themselves is allowed for the run with no card; anything else gets one.
So the reader must never turn junk into a host (an address, a path, a mail address, a port), and
must say nothing at all for a start a signed-in person did not make themselves.
"""

from typing import Any

import pytest
from oaf_kernel.context import Actor, TenantContext
from pydantic import SecretStr

from oaf_orchestrator.web_access import typed_hosts, typed_hosts_at_start


def ctx(kind: str = "session") -> TenantContext:
    return TenantContext(
        tenant_id="ten_" + "a" * 32,
        actor=Actor(kind="user", id="usr_" + "b" * 32),
        credential=kind,  # type: ignore[arg-type]
        credential_hash=SecretStr("x"),
        source="ui",
        request_id="req",
    )


def test_urls_and_bare_names_in_any_string() -> None:
    value = {
        "q": "summarise https://Mistral.AI/news and see openmedia.org.",
        "n": [{"u": "http://opencode.ai:8080/x"}],
    }
    assert typed_hosts(value) == ["mistral.ai", "openmedia.org", "opencode.ai"]


def test_junk_is_never_a_host() -> None:
    assert typed_hosts("10.0.0.1 localhost http://[::1]/ a/b") == []
    found = typed_hosts(
        "mail bob@example.com, http://user:pw@8.8.8.8:80/p, http://printer.local/, "
        "ftp://x, https://, metadata.google.internal 1.2.3.4"
    )
    for host in found:
        assert not any(c in host for c in "@/:"), host
        assert not host.replace(".", "").isdigit(), host
    assert "example.com" not in found


def test_idna_names_come_back_ascii() -> None:
    assert typed_hosts("https://bücher.example") == ["xn--bcher-kva.example"]


def test_at_most_64_first_seen_kept() -> None:
    text = " ".join(f"https://h{i}.example/" for i in range(70)) + " https://h0.example/again"
    found = typed_hosts(text)
    assert found == [f"h{i}.example" for i in range(64)]


def test_non_strings_are_skipped() -> None:
    assert typed_hosts({"a": 1, "b": None, "c": True, "d": ["x.example"]}) == ["x.example"]


@pytest.mark.parametrize(
    "change",
    [
        {"ctx": ctx("api_key")},
        {"ctx": ctx("job")},
        {"ctx": ctx("run")},
        {"ctx": ctx("delegation")},
        {"trigger": {"kind": "trigger", "id": "trg_1"}},
        {"parent_run_id": "run_" + "c" * 32},
        {"behalf": True},
        {"untrusted": True},
        {"kind": "system"},
        {"kind": "assistant"},
    ],
)
def test_only_a_signed_in_persons_own_start_keeps_them(change: dict[str, Any]) -> None:
    """Review Focus 4: a webhook, a schedule, an API key, another run, a start on someone's
    behalf or with outside text: every site gets a card."""
    arguments: dict[str, Any] = {
        "ctx": ctx(),
        "kind": "agent",
        "trigger": None,
        "parent_run_id": None,
        "behalf": False,
        "untrusted": False,
        "task_input": {"message": "read https://mistral.ai"},
    }
    assert typed_hosts_at_start(**arguments) == ["mistral.ai"]
    assert typed_hosts_at_start(**{**arguments, "kind": "workflow"}) == ["mistral.ai"]
    arguments.update(change)
    assert typed_hosts_at_start(**arguments) == []


def test_a_name_idna_would_rewrite_is_not_a_typed_host() -> None:
    """``faß.de`` and ``fass.de`` are different sites; the older IDNA rules map one onto the
    other, so a name that does not survive the round trip is left to the card."""
    assert typed_hosts("see faß.de and https://faß.de/x") == []


def test_a_long_word_with_no_site_is_read_in_linear_time() -> None:
    """A run's input may be long; a run of letters with no ``://`` must not cost quadratic time."""
    import time

    started = time.monotonic()
    assert typed_hosts("a" * 200_000) == []
    assert typed_hosts("a." * 100_000) == []
    assert time.monotonic() - started < 2.0
