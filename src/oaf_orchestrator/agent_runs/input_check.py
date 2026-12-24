# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The input of an agent run, checked at every start (M09 *Amendments (2026-11-27,
OpenAgenticFramework#593)*; M06 the same, points 2 and 3).

``check_agent_input`` is called with the frozen definition a start is about to pin -- the version,
or a test run's snapshot -- and the input as sent, **before** the run row is inserted, on each path
that starts an agent run: ``startRun`` (a person's run, a test run), a child start, a workflow agent
node, and a triggered start. The rule is the kernel's ``agent_input_errors``, so
``oaf-api`` and every fake agree with it exactly:

* no ``input_schema``: any input with a string ``message`` or none, the empty one included;
* an ``input_schema``: the input (an omitted one is ``{}``) must meet it;
* either way, ``message`` when present is a string.

**Defaults first** (M09 *Amendments (2026-11-28, OpenAgenticFramework#601)*): before the check,
each absent top-level key the schema gives a ``default`` is filled in (the kernel's
``apply_input_defaults``), and the filled input is what is checked, **returned**, and inserted as
the run row's ``input`` by every caller, so the run shows the value it used. With no
``input_schema`` the input is returned exactly as sent.

A refusal is ``request.validation`` (400) with ``{field: "input", errors: [{path, reason}]}``, at
most 20. A validator that fails rather than reporting a mismatch -- which M06's save and publish
checks exist to prevent -- refuses the start with ``platform.unavailable``, creates no run and is
logged with the agent version, never reported as the input's fault.
"""

import logging
from collections.abc import Mapping
from typing import Any

from oaf_kernel.agent_input import agent_input_errors, apply_input_defaults
from oaf_kernel.contracts.m06_agents import FrozenAgent
from oaf_kernel.errors import ApiError

__all__ = ["check_agent_input", "input_file_ids"]

logger = logging.getLogger("oaf_orchestrator.agent_runs.input_check")


def check_agent_input(
    frozen: FrozenAgent, agent_input: Mapping[str, Any] | None, *, ref: str
) -> Any:
    """The input to start with: ``agent_input`` with the schema's defaults filled in. Refuses a
    start whose filled input the agent's frozen definition does not admit (module docstring).

    ``ref`` names the version or snapshot for the log line only; it is never shown to the caller.
    """
    schema = frozen.input_schema
    try:
        # Inside the guard with the check: a stored schema either step cannot apply is the
        # platform's fault, never the input's.
        filled = agent_input if schema is None else apply_input_defaults(schema, agent_input)
        errors = agent_input_errors(schema, filled)
    except Exception:  # noqa: BLE001 - a fault of the stored schema, never the input's
        logger.exception("agent input schema could not be applied", extra={"definition": ref})
        raise ApiError("platform.unavailable", status=503) from None
    if errors:
        raise ApiError(
            "request.validation",
            status=400,
            details={"field": "input", "errors": [e.as_detail() for e in errors]},
        )
    return filled


def input_file_ids(value: Any) -> list[str]:
    """Every file ``value`` names by a ``FileRef`` (``{"$file": ...}``), at any depth, in order."""
    if isinstance(value, dict):
        own = value.get("$file")
        found = [own] if isinstance(own, str) else []
        return found + [f for v in value.values() for f in input_file_ids(v)]
    if isinstance(value, list):
        return [f for v in value for f in input_file_ids(v)]
    return []
