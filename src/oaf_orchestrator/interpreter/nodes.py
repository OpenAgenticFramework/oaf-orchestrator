# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Platform nodes: the kinds M9 executes itself, without a box (P4S-15).

Each takes the activation's items and the node's resolved settings (from
``mapping.resolve_settings``; nothing here evaluates an expression) and answers the items per output
port, the items that failed, or that the run must stop.

* ``trigger.*`` passes its input items on ``main``.
* ``logic.if`` sends each item out of exactly one of ``true`` / ``false`` by its ``condition``.
* ``logic.switch`` sends each item out of ``case_<n>`` for the first true case, else ``default``.
* ``logic.merge`` emits the items its ports delivered, already appended in port order
  (``merge.py``).
* ``logic.stop_error`` fails the run with the node's rendered ``message``.

The loop (``loop.py``), agents, sub-workflows and waits (Task 3b) and human nodes (Task 5,
``human.py``) and respond to webhook (Task 5b, ``respond.py``) are not here.
"""

from dataclasses import dataclass, field
from typing import Any

from oaf_kernel.contracts.m09_orchestrator import ItemsRef

from oaf_orchestrator.interpreter.mapping import ItemFailure

__all__ = ["NodeResult", "run_platform_node"]


@dataclass
class NodeResult:
    outputs: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    failures: list[ItemFailure] = field(default_factory=list)
    stop_message: str | None = None  # set: the run fails at this node
    refs: dict[str, ItemsRef] = field(default_factory=dict)  # ports the box stored (P4S-17)


def run_platform_node(
    slug: str,
    items: list[dict[str, Any]],
    settings: list[dict[str, Any]] | dict[str, Any],
    resolved_indexes: list[int],
    *,
    case_count: int = 0,
) -> NodeResult:
    """``settings`` is aligned with ``resolved_indexes`` (the items whose settings resolved) for a
    per-item kind, and one dict for an all-items kind. ``case_count`` is a switch's number of
    cases: its resolved ``cases`` stop at the first true one, so they do not say how many exist."""
    if slug.startswith("trigger.") or slug == "logic.merge":
        return NodeResult(outputs={"main": list(items)})
    if slug == "logic.if":
        assert isinstance(settings, list)
        yes: list[dict[str, Any]] = []
        no: list[dict[str, Any]] = []
        for index, resolved in zip(resolved_indexes, settings, strict=True):
            (yes if resolved.get("condition") is True else no).append(items[index])
        return NodeResult(outputs={"true": yes, "false": no})
    if slug == "logic.switch":
        assert isinstance(settings, list)
        ports: dict[str, list[dict[str, Any]]] = {f"case_{n}": [] for n in range(1, case_count + 1)}
        ports["default"] = []
        for index, resolved in zip(resolved_indexes, settings, strict=True):
            hit = next((n for n, v in enumerate(resolved.get("cases", []), 1) if v is True), None)
            ports["default" if hit is None else f"case_{hit}"].append(items[index])
        return NodeResult(outputs=ports)
    if slug == "logic.stop_error":
        assert isinstance(settings, dict)
        return NodeResult(stop_message=str(settings.get("message", "")))
    raise ValueError(f"{slug} is not a platform node this interpreter executes")
