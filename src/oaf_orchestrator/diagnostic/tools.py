# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The diagnostic task's three pseudo-tools, declared by M9 (contract M9 *The diagnostic task*).

One per write/act tool class ADR 0013 gate (g) asks for, each ``effect = "write_act"`` and pinned
like any tool (a built-in ``ToolPin``: no package, no digest):

* ``diag.effect.keyed`` -- accepts the ledger's idempotency key **and** has a reconcile operation
  (Phase 2 plan, Task 3b: "idempotency key and reconcile"), so an unknown outcome is reconciled;
* ``diag.effect.reconcile`` -- no key, a reconcile operation: an unknown outcome is reconciled;
* ``diag.effect.plain`` -- neither: an unknown outcome waits for a person (``unknown_outcome``).

M5 does not exist until phase 3, so these declarations are the whole of what the ledger knows about
a tool in phase 2. A pin that names none of them is not a tool the ledger can decide for, and is
refused (``ledger/service.py``) rather than guessed at.

**Their approval settings** are ``approval_off = False`` and ``safe_after_untrusted = False``
(run-ahead amendment 5), so every call passes the one approval gate and waits for a person once.
"""

from dataclasses import dataclass

from oaf_kernel.contracts.m09_orchestrator import ToolPin

__all__ = ["PSEUDO_TOOLS", "PseudoTool", "declared", "pin_of"]


@dataclass(frozen=True)
class PseudoTool:
    """A tool's declaration, reduced to what the ledger and the approval gate read."""

    tool_id: str
    schema_version: int
    effect: str
    accepts_idempotency_key: bool
    has_reconcile: bool
    approval_off: bool
    safe_after_untrusted: bool


PSEUDO_TOOLS: dict[str, PseudoTool] = {
    tool.tool_id: tool
    for tool in (
        PseudoTool("diag.effect.keyed", 1, "write_act", True, True, False, False),
        PseudoTool("diag.effect.reconcile", 1, "write_act", False, True, False, False),
        PseudoTool("diag.effect.plain", 1, "write_act", False, False, False, False),
    )
}


def pin_of(tool_id: str) -> ToolPin:
    """The pin a box sends for a pseudo-tool: built in, so no package and no digest."""
    tool = PSEUDO_TOOLS[tool_id]
    return ToolPin(
        package=None,
        package_version=None,
        tool_id=tool.tool_id,
        schema_version=tool.schema_version,
        identity_digest=None,
    )


def declared(pin: ToolPin) -> PseudoTool | None:
    """The declaration a pin names, or ``None``. Every field of the pin must match: a pseudo-tool
    pinned with a package, or at another schema version, is not the declared tool."""
    tool = PSEUDO_TOOLS.get(pin.tool_id)
    if tool is None or pin != pin_of(tool.tool_id):
        return None
    return tool
