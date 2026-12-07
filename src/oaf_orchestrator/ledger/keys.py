# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The operation key: derived by M9 from ``(run, step, item)``, never chosen by the box.

Contract M9 section 2 *begin_operation rules*: the key is the same on every retry of that step, so
a retry after a timeout, a crash or a lost box finds the entry the first attempt recorded. It is the
hex SHA-256 of the three values as a JSON array -- an encoding in which no two different triples
can produce the same bytes, which a plain join on a separator would not give (a step id may hold
the separator).

The run is the **boundary** id (``run_<hex>``), the one the box and every caller see, so the key a
box is handed can be recomputed from what it already knows and from nothing else.
"""

import hashlib
import json

__all__ = ["operation_key"]


def operation_key(run_id: str, step_id: str, item_index: int) -> str:
    """The ledger key of one write/act call: 64 lower-case hex characters."""
    material = json.dumps([run_id, step_id, item_index], separators=(",", ":"))
    return hashlib.sha256(material.encode()).hexdigest()
