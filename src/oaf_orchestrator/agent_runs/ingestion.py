# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Knowledge ingestion as a system run (P3-5b; ADR 0005 rule 7, contract M06 *Knowledge*).

**The start.** M06 (``oaf-api``) starts one run per knowledge set it builds, with the editor's own
credential, after the draft write that asked for the set commits:
``DefinitionRef(kind="system", id=<the agent>, version=1, system_task="knowledge_ingestion")`` and
the set, its sources and the tenant's embedding model as the input (``IngestionInput``, mirrored
here as ``IngestionStart``). The version is 1 and means nothing: a system task has no published
versions, and the kernel's ``DefinitionRef`` requires one for every kind but ``agent``.

* **Who may start it**: the agent's editor -- ``agent.edit`` on that agent, asked of M01 with the
  starter's credential. A person's credential only: a run never starts an ingestion run.
* **What its credential may do**, through the scope recorded before it is claimable (R13):
  ``agent_id`` and ``knowledge_set_id`` name the one set it writes (M1 admits ``knowledge.write``
  on the chunk endpoints only for the set its scope names, and M6 then checks the set names this
  run), and ``providers`` holds the embedding model's provider and nothing else, so the broker
  reaches no other provider. No connection and no child.
* The input is checked before anything is written: the agent it names must be the definition's,
  so a start cannot record a scope for one agent's set under another agent's permission.

**The box** (``engine/worker.py``): ``kind="system"``, the ingestion image by digest
(``OAF_INGESTION_IMAGE``, the minimal image's ingestion entry point, oaf-box#5), the embedding
provider's broker route when the input names one, and no engine spec: the box reads its input
with ``getRun`` on its own run, as the diagnostic box reads its script. Each URL source's host is
in ``BoxSpec.credential_free_hosts`` (oaf-orchestrator#6 item 5; OpenAgenticFramework#379, ruling
P4S-41), so the broker opens ``free.<host>`` for it with the caps of a system box's free routes
(``GET`` only, 25 MiB, 30 s, five re-checked redirects): ``ingestion_hosts``. Only a URL source's
host is named, never anything from a text or file source, and a host the runner would refuse (an
address, a name that is not plain lowercase DNS) is left out, so that one source fails inside the
box rather than the whole set failing at the start.
"""

from typing import Any, Literal
from urllib.parse import urlsplit

from oaf_kernel.contracts.m01_identity import RunScope
from oaf_kernel.contracts.m04_providers import ModelRef
from oaf_kernel.contracts.m09_orchestrator import DefinitionRef
from oaf_kernel.contracts.m10_runner import credential_free_hosts_admitted
from pydantic import BaseModel, ConfigDict, Field

from oaf_orchestrator.agent_runs.scope import version_ref

__all__ = [
    "INGESTION_START_ACTION",
    "INGESTION_TASK",
    "IngestionStart",
    "ingestion_hosts",
    "ingestion_scope",
]

INGESTION_TASK: Literal["knowledge_ingestion"] = "knowledge_ingestion"
#: Who may build an agent's knowledge: its editor (M06's draft writes take ``agent.edit``).
INGESTION_START_ACTION = "agent.edit"


class IngestionStart(BaseModel):
    """What this module reads of an ingestion run's input (M06's ``IngestionInput``). The sources
    are the box's to read; they are kept as they came, each an object."""

    model_config = ConfigDict(frozen=True, extra="forbid", hide_input_in_errors=True)

    knowledge_set_id: str = Field(min_length=1, max_length=80)
    agent_id: str = Field(min_length=1, max_length=80)
    embedding_model: ModelRef | None
    sources: list[dict[str, Any]]


def ingestion_scope(
    definition: DefinitionRef, start: IngestionStart, *, started_by: str
) -> RunScope:
    """The scope of one ingestion run (module docstring)."""
    providers = (
        frozenset() if start.embedding_model is None else {start.embedding_model.provider_id}
    )
    return RunScope(
        version_ref=version_ref(definition),
        started_by=started_by,
        bound_connection_ids=frozenset(),
        providers=frozenset(providers),
        child_refs=frozenset(),
        agent_id=definition.id,
        knowledge_set_id=start.knowledge_set_id,
    )


def ingestion_hosts(start: IngestionStart) -> list[str]:
    """The hosts of the run's URL sources, for ``BoxSpec.credential_free_hosts``: sorted, each
    once, and only those ``start_box`` admits (``credential_free_hosts_admitted``). A source that
    is not ``kind="url"`` names none, whatever it carries."""
    hosts: set[str] = set()
    for source in start.sources:
        url = source.get("url")
        if source.get("kind") != "url" or not isinstance(url, str):
            continue
        try:
            host = urlsplit(url).hostname
        except ValueError:
            continue
        if host and credential_free_hosts_admitted("system", [host]):
            hosts.add(host)
    return sorted(hosts)
