# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""An agent run's engine steps as ``steps`` rows (oaf-orchestrator#112; contract M9 section 1
``steps``, section 2 ``Step``).

Section 2: "``node_id`` is ``None`` for an agent run's engine steps", so an agent run has step
rows, one per engine step: a model call or a tool call. The engine reports both on
``appendRunEvents`` (``run.llm_call.started`` / ``.completed``, ``run.tool_call.started`` /
``.completed``), and the rows are written from those events **in the transaction that stores
them**, so a row and the event that explains it land together, under the run's row lock that
numbers ``seq`` (0003y).

* **One row per engine step.** A ``*.started`` event inserts a ``running`` row. A ``*.completed``
  event ends the newest ``running`` row of the same step (``succeeded``, or ``failed`` when a tool
  call reports an ``error``); with none open -- an engine that reports only completions, as the
  minimal engine does -- it inserts the row already ended.
* **Which step.** When the event names a ``step_id`` in the shape ``run.llm_call.started`` admits
  (``LLM_CALL_STARTED_STEP_ID_PATTERN``), a completion ends only a row started with that id;
  a completion without one ends the newest open row of its kind (model call or tool call), named
  or not. Calls of one kind open at once with no ids cannot be told apart, so they pair newest
  first. A ``step_id`` in any other shape is ignored, never stored: ``run.*.completed`` payloads
  are not a closed schema.
* **What is stored.** Section 1 says the column holds the "node id (workflows) or engine step", so
  ``node_id`` holds the engine-step key (``engine:llm_call`` or ``engine:tool_call``, and
  ``:<step_id>`` when there is one). ``listRunSteps`` reports ``node_id=None`` on an agent run's
  rows (``runs/steps.py``). No input, output or error text: those stay in the events, where a
  summary-only run's *data* fields are already dropped. A model call keeps its ``usage`` counts in
  ``tokens``, integers under the kernel's ``Usage`` keys only.
* **The row id** is ``stp_`` and 32 hex derived from the run and the event that inserted the row, so
  it is stable and never collides with another row of the run.
"""

import hashlib
import json
import re
from collections.abc import Sequence
from typing import Any

from oaf_kernel.contracts.m09_orchestrator import LLM_CALL_STARTED_STEP_ID_PATTERN
from oaf_kernel.ids import to_uuid
from oaf_kernel.run_events import RunEvent
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

__all__ = ["ENGINE_STEP_PREFIX", "record_engine_steps"]

#: Every engine-step key starts with this; no workflow node is ever written to an agent run.
ENGINE_STEP_PREFIX = "engine:"

#: event type -> (engine step kind, starts a step)
_EVENTS: dict[str, tuple[str, bool]] = {
    "run.llm_call.started": ("llm_call", True),
    "run.llm_call.completed": ("llm_call", False),
    "run.tool_call.started": ("tool_call", True),
    "run.tool_call.completed": ("tool_call", False),
}

_STEP_ID = re.compile(LLM_CALL_STARTED_STEP_ID_PATTERN)

_NEXT_SEQ = (
    "(SELECT COALESCE(max(n.seq), 0) + 1 FROM m09_orchestrator.steps AS n WHERE n.run_id = :run)"
)
_INSERT = text(
    f"""
    INSERT INTO m09_orchestrator.steps
         (tenant_id, run_id, step_id, attempt, node_id, status, ended_at, tokens, seq)
    VALUES ((SELECT oaf.current_tenant()), :run, :step, 1, :node, CAST(:status AS text),
            CASE WHEN CAST(:status AS text) = 'running' THEN NULL ELSE clock_timestamp() END,
            CAST(:tokens AS jsonb), {_NEXT_SEQ})
    ON CONFLICT (tenant_id, run_id, step_id, attempt) DO NOTHING
    """
)
# The newest open row of that engine step, ended in place. A completion that names no step id
# (``:any``) may end a row started with one: the engine left the id off the second event only.
_END_OPEN = text(
    """
    UPDATE m09_orchestrator.steps AS s
       SET status = :status, ended_at = clock_timestamp(), tokens = CAST(:tokens AS jsonb)
     WHERE (s.tenant_id, s.run_id, s.step_id, s.attempt) = (
            SELECT o.tenant_id, o.run_id, o.step_id, o.attempt FROM m09_orchestrator.steps AS o
             WHERE o.run_id = :run AND o.status = 'running'
               AND (o.node_id = :node OR (:any AND starts_with(o.node_id, :node || ':')))
             ORDER BY o.seq DESC LIMIT 1)
    """
)


def _node(kind: str, payload: dict[str, Any]) -> str:
    step = payload.get("step_id")
    key = f"{ENGINE_STEP_PREFIX}{kind}"
    if isinstance(step, str) and _STEP_ID.fullmatch(step):
        return f"{key}:{step}"
    return key


#: The kernel's ``Usage`` counts (M07): the only keys kept, so no text can ride in a key's name.
_USAGE_KEYS = frozenset({"input_tokens", "output_tokens", "cached_tokens"})


def _tokens(kind: str, payload: dict[str, Any]) -> str | None:
    """A model call's ``usage`` counts under the known keys, non-negative integers only."""
    usage = payload.get("usage") if kind == "llm_call" else None
    if not isinstance(usage, dict):
        return None
    counts = {
        k: v
        for k, v in usage.items()
        if k in _USAGE_KEYS and isinstance(v, int) and not isinstance(v, bool) and v >= 0
    }
    return json.dumps(counts) if counts else None


def _status(kind: str, payload: dict[str, Any]) -> str:
    if kind == "tool_call" and payload.get("error") not in (None, "", {}):
        return "failed"
    return "succeeded"


def _row_id(run_id: str, event_id: str) -> str:
    return "stp_" + hashlib.sha256(f"{run_id}:engine:{event_id}".encode()).hexdigest()[:32]


async def record_engine_steps(
    conn: AsyncConnection, run_id: str, events: Sequence[RunEvent]
) -> None:
    """Write the step rows ``events`` say, in order, in ``conn``'s transaction. The caller holds
    the run's row lock and has checked the run is an agent run."""
    run = str(to_uuid(run_id, "run"))
    for event in events:
        known = _EVENTS.get(event.type)
        if known is None:
            continue
        kind, starts = known
        payload = dict(event.payload)
        node = _node(kind, payload)
        if starts:
            params = {"status": "running", "tokens": None}
        else:
            params = {"status": _status(kind, payload), "tokens": _tokens(kind, payload)}
            unnamed = node == f"{ENGINE_STEP_PREFIX}{kind}"
            ended = await conn.execute(
                _END_OPEN, {"run": run, "node": node, "any": unnamed, **params}
            )
            if ended.rowcount:
                continue
        await conn.execute(
            _INSERT, {"run": run, "step": _row_id(run_id, str(event.id)), "node": node, **params}
        )
