# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Web access at a run's start (contract M09 *Amendments (2026-12-19, OpenAgenticFramework#55)*).

Two things are decided when a run is written, and never again for it:

* **The mode.** An ``agent`` or ``workflow`` run copies its workspace's web access mode into
  ``runs.web_access`` (``MODE_AT_START``), so an admin's later change moves the next run and not a
  running one. A workspace that never chose is on ``ask`` (``NO_ROW_MODE``,
  OpenAgenticFramework#176): 0004g gave every workspace that existed before an explicit
  ``listed_only`` row, so only a new workspace reads it. Every other run kind stores ``NULL``, as
  did a browsing run started before 0004g in a workspace with no row; ``NULL`` reads
  ``listed_only``.
* **The sites the person typed.** When a signed-in person starts the run themselves, a host they
  wrote in their own input is allowed for this run with no card (``typed_hosts_at_start``). A run
  started by a trigger, an API key, another run, on someone's behalf or with outside text gets a
  card for every new site: its input could come from anyone.

``record_host_sql`` is the one statement that adds a host to ``refused_hosts`` or
``denied_hosts``: once, first seen first, and silently not past ``MAX_RECORDED_HOSTS``.
"""

import re
from collections.abc import Iterator
from typing import Any, Literal
from urllib.parse import urlsplit

from oaf_kernel.context import TenantContext
from oaf_kernel.contracts.m06_agents import check_host_name
from oaf_kernel.contracts.m09_orchestrator import MAX_RECORDED_HOSTS, WebAccessMode
from sqlalchemy import TextClause, text

__all__ = [
    "MODE_AT_START",
    "NO_ROW_MODE",
    "mode_at_start",
    "record_host_sql",
    "typed_hosts",
    "typed_hosts_at_start",
]


#: The mode of a workspace with no ``web_access_settings`` row: a workspace created after 0004g,
#: whose admin never chose (OpenAgenticFramework#176).
NO_ROW_MODE: WebAccessMode = "ask"


def mode_at_start(kind_param: str) -> str:
    """The ``web_access`` value a run insert writes, from the run kind bound as ``kind_param``:
    the workspace's mode, ``NO_ROW_MODE`` when it has no row, ``NULL`` for a kind that never
    browses."""
    return (
        f"CASE WHEN :{kind_param} IN ('agent', 'workflow') THEN COALESCE((SELECT w.mode "
        "FROM m09_orchestrator.web_access_settings AS w "
        f"WHERE w.tenant_id = (SELECT oaf.current_tenant())), '{NO_ROW_MODE}') END"
    )


#: The ``web_access`` value ``runs.service``'s insert writes, from its ``:kind``.
MODE_AT_START = mode_at_start("kind")

#: The run kinds that read the workspace's mode and keep the sites their person typed.
_BROWSING_KINDS = frozenset({"agent", "workflow"})

# ``scheme://`` and everything up to whitespace or a quote: the host is read by ``urlsplit``.
# The scheme starts where no scheme character precedes it and is at most 32 long, so a long run of
# letters with no ``://`` is read once, not once per position (linear, not quadratic, time).
_URL = re.compile(r"(?<![a-z0-9+.-])[a-z][a-z0-9+.-]{0,31}://[^\s<>\"'`]+", re.IGNORECASE)
# A bare ``name.tld``: labels of letters, digits and hyphens (any script), a last label of letters
# only. Not after ``@`` (a mail address names no site) or another name character, not followed by
# one, so ``a/b``, ``v1.2`` and ``1.2.3.4`` are never read as hosts.
_LABEL = r"[^\W_](?:[\w-]{0,61}[^\W_])?"
_BARE = re.compile(rf"(?<![\w@.\-/:])((?:{_LABEL}\.)+[^\W\d_]{{2,63}})(?![\w\-]|\.[\w])")


def _strings(value: Any) -> Iterator[str]:
    """Every string in ``value``, depth first, in order."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from _strings(item)
    elif isinstance(value, list | tuple):
        for item in value:
            yield from _strings(item)


def _normal(candidate: str) -> str | None:
    """The host as a box would name it, or ``None`` when it is not a plain public name."""
    name = candidate.strip().lower().rstrip(".")
    if not name:
        return None
    try:
        encoded = name.encode("idna")
        # The older IDNA rules map some names onto others (``faß.de`` becomes ``fass.de``): a name
        # that does not come back as itself is not what the person typed, so it is not read.
        if encoded.decode("idna") != name:
            return None
        name = encoded.decode("ascii")
    except UnicodeError:
        return None
    try:
        return check_host_name(name)
    except ValueError:
        return None


def _candidates(value: str) -> Iterator[str]:
    """Hosts in one string, in the order they appear."""
    found: list[tuple[int, str]] = []
    rest = list(value)
    for match in _URL.finditer(value):
        try:
            host = urlsplit(match.group(0)).hostname
        except ValueError:
            host = None
        if host:
            found.append((match.start(), host))
        rest[match.start() : match.end()] = " " * (match.end() - match.start())
    blanked = "".join(rest)
    found.extend((match.start(), match.group(1)) for match in _BARE.finditer(blanked))
    for _position, host in sorted(found, key=lambda pair: pair[0]):
        yield host


def typed_hosts(value: Any) -> list[str]:
    """Every host named in a string of ``value``: each ``scheme://host[...]`` and each bare
    ``name.tld``; lowercased, trailing dot dropped, IDNA to ASCII, kept only if M06's
    ``check_host_name`` accepts it. Exact hosts, first seen first, each once, at most 64."""
    hosts: list[str] = []
    for string in _strings(value):
        for candidate in _candidates(string):
            host = _normal(candidate)
            if host is None or host in hosts:
                continue
            hosts.append(host)
            if len(hosts) == MAX_RECORDED_HOSTS:
                return hosts
    return hosts


def typed_hosts_at_start(
    ctx: TenantContext,
    *,
    kind: str,
    trigger: object | None,
    parent_run_id: str | None,
    behalf: bool,
    untrusted: bool,
    task_input: Any,
) -> list[str]:
    """The hosts a signed-in person typed into their own start of an agent or a workflow;
    ``[]`` for any other start."""
    if (
        kind not in _BROWSING_KINDS
        or ctx.credential != "session"
        or trigger is not None
        or parent_run_id is not None
        or behalf
        or untrusted
    ):
        return []
    return typed_hosts(task_input)


def record_host_sql(column: Literal["refused_hosts", "denied_hosts"]) -> TextClause:
    """Add ``:host`` to the run ``:run``'s ``column``: absent, and under the cap, or nothing."""
    if column not in ("refused_hosts", "denied_hosts"):
        raise ValueError(column)
    return text(
        f"UPDATE m09_orchestrator.runs SET {column} = {column} || ARRAY[CAST(:host AS text)] "  # noqa: S608
        f"WHERE id = CAST(:run AS uuid) AND NOT (CAST(:host AS text) = ANY({column})) "
        f"AND cardinality({column}) < {MAX_RECORDED_HOSTS}"
    )
