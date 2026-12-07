# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A knowledge ingestion box's credential-free hosts (oaf-orchestrator#6 item 5;
OpenAgenticFramework#379): only URL sources name one, and only a host ``start_box`` admits."""

from oaf_kernel.contracts.m10_runner import credential_free_hosts_admitted
from pydantic import SecretStr

from oaf_orchestrator.agent_runs.ingestion import IngestionStart, ingestion_hosts
from oaf_orchestrator.engine.boxspec import system_box_spec


def _start(*sources: dict[str, object]) -> IngestionStart:
    return IngestionStart(
        knowledge_set_id="ks_1",
        agent_id="agt_1",
        embedding_model=None,
        sources=list(sources),
    )


def _url(url: str, kind: str = "url") -> dict[str, object]:
    return {"source_id": "ksrc_1", "kind": kind, "name": "a", "language": "simple", "url": url}


def test_url_sources_name_their_hosts_sorted_and_once() -> None:
    start = _start(
        _url("https://docs.example.com/guide?page=2"),
        _url("https://cdn.example.org/a.pdf"),
        _url("http://docs.example.com/other"),
        _url("https://Docs.Example.com/case"),
    )
    assert ingestion_hosts(start) == ["cdn.example.org", "docs.example.com"]


def test_only_a_url_source_names_a_host() -> None:
    start = _start(
        _url("https://text.example.com/", kind="text"),
        _url("https://file.example.com/", kind="file"),
        {"source_id": "ksrc_2", "kind": "url", "name": "b", "language": "simple"},
    )
    assert ingestion_hosts(start) == []


def test_a_host_the_runner_would_refuse_is_left_out_and_the_rest_kept() -> None:
    start = _start(
        _url("https://10.0.0.5/admin"),
        _url("https://[::1]/x"),
        _url("https://[broken/x"),
        _url("https://good.example.com/x"),
    )
    hosts = ingestion_hosts(start)
    assert hosts == ["good.example.com"]
    assert credential_free_hosts_admitted("system", hosts)
    # A name that resolves inside (``localhost``) is the broker's address check's to refuse, at
    # the fetch: a plain DNS name is all the start can check.


def test_the_system_box_spec_carries_the_hosts() -> None:
    spec = system_box_spec(
        run_id="run_1",
        fencing=1,
        image="img@sha256:" + "1" * 64,
        run_token=SecretStr("planted-run-token"),
        cpu=1,
        memory_mb=256,
        disk_mb=256,
        run_time_s=60,
        provider_ids=[],
        credential_free_hosts=["docs.example.com"],
    )
    assert (spec.kind, spec.credential_free_hosts) == ("system", ["docs.example.com"])
    plain = system_box_spec(
        run_id="run_1",
        fencing=1,
        image="img@sha256:" + "1" * 64,
        run_token=SecretStr("planted-run-token"),
        cpu=1,
        memory_mb=256,
        disk_mb=256,
        run_time_s=60,
        provider_ids=[],
    )
    assert plain.credential_free_hosts == []
