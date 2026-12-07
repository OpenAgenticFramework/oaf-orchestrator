# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Retries, and the errors M9 itself gives a step (M09 section 9; P4S-4, P4S-17).

**Retries** (P4S-4). Per node ``RetryPolicy`` (M08), opt-in: ``count`` 0 unless the builder set it,
at most 10. A box step whose result is ``failed`` -- a whole-step ``error`` or any ``item_errors``
-- goes back to the box while retries are left, as a new ``attempt`` of the **same** step id, so
every ledgered ``write_act`` call inside it derives the same key and is answered from the ledger.
A retried step re-runs all its items and the last attempt's result counts (P4S-25). Between
attempts the run waits as a ``timer`` (``Parked.retry``), holding no box. ``on_error`` is applied
only after the last attempt.

What is not retried: ``limit_hit`` (a run limit, which the run ends ``timed_out`` on), and errors
M9 decides before the box (an expression error in a mapping or a setting, an input it cannot take
by reference), which are the same on every attempt. A new claim that hands an unreported step out
again moves ``attempt`` on but uses no retry: a lost box is not a failed attempt.

**The back-off.** ``fixed``: ``delay_s`` every time. ``exponential``: ``delay_s × 2^(attempt−2)``
for the attempt about to run, capped at ``max_delay_s`` -- ``delay_s`` before the first retry, then
twice that, and so on.

**Errors of M9's own** for a step, applied through the node's ``on_error`` as any item error is:

* ``expression.limit_exceeded`` with ``bound = "items_by_reference"`` (P4S-17, M08 section 4): a
  node that needs to read items held by reference -- an ``items`` or ``item`` expression, an edge
  mapping, a platform node, or a merge of a stored list with others. "Use a code node".
* ``step.output_too_large``: a list M9 itself would carry over the tenant's threshold (a platform
  node's port, a mapped input, a loop's collected results). M9 has no way to store one through M18
  (``FilesInternalV1`` admits no ``orchestrator`` caller), so it refuses it rather than keep it
  inline: no run row, step row or event payload holds a list over the threshold.
"""

import json

from oaf_kernel.contracts.m08_workflows import RetryPolicy
from oaf_kernel.contracts.m09_orchestrator import Item, port_inline_bytes

__all__ = [
    "BY_REFERENCE",
    "inline_bytes_of",
    "list_bytes",
    "LIMIT_EXCEEDED",
    "OUTPUT_TOO_LARGE",
    "over_threshold",
    "retry_delay_s",
    "should_retry",
]

LIMIT_EXCEEDED = "expression.limit_exceeded"
BY_REFERENCE = "items_by_reference"  # M08 section 4's ``bound`` for an ``items`` over a stored list
OUTPUT_TOO_LARGE = "step.output_too_large"


def should_retry(policy: RetryPolicy, retries_used: int) -> bool:
    """Whether a failed attempt is followed by another: while the policy's count is not used up."""
    return retries_used < policy.count


def retry_delay_s(policy: RetryPolicy, retries_used: int) -> int:
    """The wait before the next attempt, ``retries_used`` retries having been made before it
    (so the attempt about to run is ``retries_used + 2`` counting from the first)."""
    if policy.backoff == "fixed":
        return policy.delay_s
    return int(min(policy.delay_s * 2**retries_used, policy.max_delay_s))


def inline_bytes_of(item: Item) -> int:
    """One item's share of a list's size as ``port_inline_bytes`` measures it: its compact UTF-8
    JSON plus the comma that joins it to the next."""
    dumped = json.dumps(item, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    return len(dumped.encode()) + 1


def list_bytes(shares: int, count: int) -> int:
    """The size of a list whose items' shares (``inline_bytes_of``) add up to ``shares``: the two
    brackets, less the comma the last item does not have. Equal to ``port_inline_bytes``."""
    return shares + 1 if count else 2


def over_threshold(items: list[Item], threshold_bytes: int) -> bool:
    """A list over the item-reference threshold, measured as the contract measures it (compact
    UTF-8 JSON, ``port_inline_bytes``)."""
    return port_inline_bytes(items) > threshold_bytes
