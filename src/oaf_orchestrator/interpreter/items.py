# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Items between nodes: error items, and when an empty port means "not taken".

Data between nodes is a list of JSON objects (design 6.8). Two rules live here so every node kind
applies them the same way:

* **An error item** is ``{"error": {code, message, node_id, item_index}}`` (M09 section 9,
  *On-error*): ``continue`` puts it on the node's normal output, ``error_edge`` on its ``error``
  port.
* **An empty port is "not taken" only where taking is a choice**: the ports of ``logic.if`` and
  ``logic.switch``, the decision ports of ``human.approval`` and ``human.form`` (a rejection takes
  ``rejected`` and leaves ``approved`` / ``submitted`` untaken, oaf-orchestrator#105), a loop's
  ``body``, and the ``error`` port. A node fed only by such a port is
  skipped ``branch_not_taken`` (P4S-15). Any other port that produced no items *delivered* an empty
  list, and its node is skipped ``no_items`` unless it is set to ``always_run``.
"""

from typing import Any

__all__ = ["branch_port", "error_item"]

_CHOICE_KINDS = frozenset({"logic.if", "logic.switch", "human.approval", "human.form"})


def error_item(code: str, message: str, node_id: str, item_index: int | None) -> dict[str, Any]:
    return {
        "error": {"code": code, "message": message, "node_id": node_id, "item_index": item_index}
    }


def branch_port(slug: str, port: str) -> bool:
    """Whether an empty ``port`` of a node of kind ``slug`` means the branch was not taken."""
    return slug in _CHOICE_KINDS or port == "error" or (slug == "logic.loop" and port == "body")
