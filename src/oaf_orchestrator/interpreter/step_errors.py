# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""What a box step's failure says (OpenAgenticFramework#704).

The box reports a failed step as a ``StepError``: a section 4 code, a message and ``details`` with
the reason it gave up and, for a tool's failure, the tool's error **code**. A person and the
assistant were shown only "The tool returned an error.", which neither could act on.

``said(error, settings)`` is the message recorded instead, made **here, from fixed text**: the
catalogue's text of a code the kernel declares, this module's text for a reason the box is known to
give, and a setting's name only when the node's kind declares that setting. Nothing else of
``details`` is read, and the ``message`` the box sent is never recorded, whatever its code: a box
runs the workflow's code, so what it reports may not choose words a person reads.
"""

from functools import cache

from oaf_kernel.contracts.m09_orchestrator import StepError
from oaf_kernel.errors import load_messages
from oaf_kernel.workflows.node_kinds import CATALOGUE_V1, FIXED_TOOLS

from oaf_orchestrator.interpreter.graph import NodeKind

__all__ = ["NOT_ASSIGNED", "not_assigned", "not_assigned_details", "said"]

#: The broker's refusal of a secret that is not assigned to the run's agent or workflow
#: (OpenAgenticFramework#671, M09 amended 2026-11-29 item 3).
NOT_ASSIGNED = "broker.connection_not_assigned"

#: What each reason of a ``step.tool_error`` means, in words that say what to do.
_REASONS: dict[str, str] = {
    "no_tool_pinned": (
        "A workflow step cannot run this tool yet. Give the tool to an agent and use an agent "
        "step, or start the workflow with a Watcher trigger to read a feed."
    ),
    "connection_does_not_fit": "The step's connection does not fit its tool.",
    "kind_not_supported": "This kind of step cannot run in this version's workflow box.",
    "setting_invalid": "A setting of the step has a value the step cannot use.",
    "rejected": "A person rejected this call.",
    "outcome_unknown": (
        "The outcome of the call is unknown: it may have taken effect, so it is not sent again."
    ),
    "not_found_after_unknown": (
        "The outcome of the call was unknown and the check did not find its effect."
    ),
    "ledger_unsettled": "The platform could not settle whether the call was made.",
}
#: ``no_tool_pinned`` of a kind whose tool the platform pins: only a version published before it
#: did has none, so publishing again is the repair.
_NO_PLATFORM_TOOL = (
    "This version of the workflow was published before this step could send. Set the step's "
    "connection and path, then publish the workflow again."
)
#: A catalogued text that is about an agent, said of a step.
_STEP_TEXTS: dict[str, str] = {
    "tool.host_not_allowed": (
        "A workflow step cannot reach this site. Give the tool to an agent and use an agent step, "
        "or start the workflow with a Watcher trigger to read a feed."
    ),
}


@cache
def _catalogue() -> dict[str, str]:
    return load_messages("en")


def not_assigned(error: StepError | None) -> bool:
    """Whether this error is that refusal: a person has to assign the secret, so the call is never
    made again by itself."""
    return (
        error is not None
        and error.code == "step.tool_error"
        and error.details.get("tool_code") == NOT_ASSIGNED
    )


def not_assigned_details(error: StepError, connection_id: str | None) -> dict[str, str] | None:
    """What is recorded of that refusal: its code, and the connection the **node** names in the
    frozen graph. Nothing is read from what the box sent beside the code, so a box naming another
    connection is not believed. ``None`` for every other error."""
    if not not_assigned(error):
        return None
    details = {"tool_code": NOT_ASSIGNED}
    if connection_id:
        details["connection_id"] = connection_id
    return details


def _tool_code(error: StepError) -> str | None:
    """The tool's error code, when the box reported one the kernel's catalogue has."""
    code = error.details.get("tool_code")
    return code if isinstance(code, str) and code in _catalogue() else None


def _text(code: str) -> str:
    text = _STEP_TEXTS.get(code) or _catalogue()[code]
    return "" if "{" in text else text  # a text with a blank to fill is not said unfilled


def _settings_of(kind: NodeKind) -> frozenset[str]:
    """The setting names the node kind itself declares: never a key a node or a box brought."""
    known = CATALOGUE_V1.get(kind.slug, kind.version)
    properties = known.settings_schema.get("properties") if known is not None else None
    return frozenset(properties) if isinstance(properties, dict) else frozenset()


def said(error: StepError, kind: NodeKind) -> str:
    """The message of ``error`` as M9 records it. ``kind`` is the node's own."""
    if error.code != "step.tool_error":
        return _catalogue()[error.code]
    code = _tool_code(error)
    if code is not None:
        return f"The tool returned an error ({code}). {_text(code)}".strip()
    reason = error.details.get("reason")
    text = _REASONS.get(reason) if isinstance(reason, str) else None
    if text is None:
        return _catalogue()["step.tool_error"]
    if reason == "no_tool_pinned" and kind.slug in FIXED_TOOLS:
        return _NO_PLATFORM_TOOL
    setting = error.details.get("setting")
    if reason == "setting_invalid" and isinstance(setting, str) and setting in _settings_of(kind):
        return f"The step's setting '{setting}' has a value the step cannot use."
    return text
