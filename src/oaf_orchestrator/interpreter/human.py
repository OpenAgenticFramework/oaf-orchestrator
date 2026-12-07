# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``human.approval`` and ``human.form``: a person decides, and the run waits without a box (M09
section 9 *Approvals and forms*; P4S-5, P4S-11; R25; Task 5).

Both are platform steps that **park**. The interpreter stays pure: it writes one
``Effect(kind="pending_action")`` per action to ask, and the lease holder creates the action in the
transaction that stores the frontier (``store.py``), notifies its recipients once that transaction
has committed, and later answers ``action_answered`` with what the person (or the deadline) said.

* **Once for all items** (the catalogue's default mode) asks one action for every item; **once per
  item** asks one per item. An approval is a ``workflow_approval`` action, a form a ``form`` action
  carrying the node's ``form_schema``.
* **Text.** ``subject`` is the node's text as written (the catalogue gives it no expression slot);
  ``description`` is a holed text rendered per action, over the item (per item) or the items.
* **Deadline.** ``deadline_s`` seconds after the transaction that creates the action, or
  ``deadline``, a CEL expression yielding an RFC 3339 time. The outcome is the pinned node's
  ``deadline_outcome``, ``reject`` or ``fail_run`` only: ``approve`` fails the step with
  ``pending_action.deadline_outcome_not_allowed`` (R25: a timeout is never a yes), whatever the
  publish check let through. A deadline with no outcome takes ``reject``.
* **Recipients.** The node's ``recipients`` (user ids); otherwise the run's starter when that is a
  person (``store.py`` reads it, the interpreter has no run row).
* **Ports.** An approval sends its items out of ``approved`` or ``rejected``, each with
  ``approval: {decision, comment, by}``. A form's submitted values become the output item on
  ``submitted``; a rejection (by a person, or by a ``reject`` deadline) sends the items out of
  ``rejected`` with ``approval`` as an approval's are. A ``fail_run`` deadline fails the run at the
  step with ``pending_action_timeout``.
"""

from datetime import datetime
from typing import TYPE_CHECKING, Any

from jsonschema import Draft202012Validator, SchemaError

from oaf_orchestrator.interpreter.frontier import (
    Ask,
    Effect,
    NodeActivation,
    Parked,
    PendingError,
)
from oaf_orchestrator.interpreter.graph import Node
from oaf_orchestrator.interpreter.mapping import ItemFailure

if TYPE_CHECKING:
    from oaf_orchestrator.interpreter.interpreter import Interpreter

__all__ = ["ACTION_KINDS", "KINDS", "outputs_for", "start"]

ACTION_KINDS = {"human.approval": "workflow_approval", "human.form": "form"}
KINDS = frozenset(ACTION_KINDS)

#: The port a decision sends its items out of, by kind.
_PORTS = {
    "human.approval": {"approved": "approved", "rejected": "rejected"},
    "human.form": {"submitted": "submitted", "rejected": "rejected"},
}
_SUBJECT_MAX = 200


def _rfc3339(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None  # a time with no offset names no instant
    return parsed.isoformat()


def _static_problem(node: Node) -> str | None:
    """What is wrong with the node's own settings, before any item: a reason the step fails with,
    or None."""
    s = node.settings
    outcome = s.get("deadline_outcome")
    if outcome == "approve":
        return "pending_action.deadline_outcome_not_allowed"
    if outcome not in (None, "reject", "fail_run"):
        return "human_setting_invalid"
    subject = s.get("subject")
    if not isinstance(subject, str) or not subject or len(subject) > _SUBJECT_MAX:
        return "human_setting_invalid"
    if s.get("deadline_s") is not None and s.get("deadline") is not None:
        return "human_setting_invalid"
    deadline_s = s.get("deadline_s")
    if deadline_s is not None and (
        not isinstance(deadline_s, int) or isinstance(deadline_s, bool) or deadline_s < 1
    ):
        return "human_setting_invalid"
    recipients = s.get("recipients")
    if recipients is not None and (
        not isinstance(recipients, list)
        or not all(isinstance(r, str) and _is_user_id(r) for r in recipients)
    ):
        return "human_setting_invalid"
    if node.kind.slug == "human.form":
        schema = s.get("form_schema")
        if not isinstance(schema, dict):
            return "human_form_schema_invalid"
        try:
            Draft202012Validator.check_schema(schema)
        except SchemaError:
            return "human_form_schema_invalid"
    return None


def _is_user_id(value: str) -> bool:
    head, sep, tail = value.partition("_")
    return (
        sep == "_"
        and head == "usr"
        and len(tail) == 32
        and all(c in "0123456789abcdef" for c in tail)
    )


def start(interp: "Interpreter", node: Node, activation: NodeActivation) -> None:
    problem = _static_problem(node)
    if problem is not None:
        interp._fail_at(activation, problem)
        return
    settings, failures = interp._resolved(node, activation.items)
    s = node.settings
    has_deadline = s.get("deadline_s") is not None or s.get("deadline") is not None
    outcome = (s.get("deadline_outcome") or "reject") if has_deadline else None
    request_base: dict[str, Any] = {
        "kind": ACTION_KINDS[node.kind.slug],
        "node_id": node.id,
        "subject": s["subject"],
        "form_schema": s.get("form_schema") if node.kind.slug == "human.form" else None,
        "deadline_outcome": outcome,
        "recipients": list(s["recipients"]) if s.get("recipients") is not None else None,
    }
    # (positions in ``activation.items``, that action's resolved settings)
    groups: list[tuple[list[int], dict[str, Any]]] = []
    if isinstance(settings, dict):
        if failures:
            interp._complete_platform(node, activation, {}, failures)
            return
        groups.append((list(range(len(activation.items))), settings))
    else:
        failed = {f.item_index for f in failures}
        resolved = [i for i in range(len(activation.items)) if i not in failed]
        groups.extend(([i], one) for i, one in zip(resolved, settings, strict=True))

    asks: list[Ask] = []
    effects: list[Effect] = []
    late: list[ItemFailure] = []
    for positions, resolved_settings in groups:
        tag = "all" if isinstance(settings, dict) else str(positions[0])
        key = f"{activation.step_id}:{activation.attempt}:{tag}"
        effect = Effect(
            kind="pending_action",
            key=key,
            step_id=activation.step_id,
            request={**request_base, "description": str(resolved_settings.get("description", ""))},
        )
        if s.get("deadline_s") is not None:
            effect.for_s = int(s["deadline_s"])
        elif s.get("deadline") is not None:
            due = _rfc3339(resolved_settings.get("deadline"))
            if due is None:
                if isinstance(settings, dict):
                    interp._fail_at(activation, "pending_action.deadline_invalid")
                    return
                late.append(
                    ItemFailure(positions[0], "pending_action.deadline_invalid", "deadline", {})
                )
                continue
            effect.due_at = due
        asks.append(Ask(key=key, item_indexes=positions))
        effects.append(effect)

    errors = [*failures, *late]
    if not asks:
        interp._complete_platform(node, activation, {}, errors)
        return
    # Items that failed before anything was asked follow the node's ``on_error`` when the step
    # completes, as an edge mapping's failures do (``activation.errors``, in input indexes).
    activation.errors.extend(
        PendingError(
            item_index=activation.input_index(f.item_index), code=f.code, message=f.message
        )
        for f in errors
    )
    interp._park(Parked(activation=activation, kind="pending_action", asks=asks), effects)


def outputs_for(node: Node, parked: Parked) -> dict[str, list[dict[str, Any]]]:
    """The step's output per port once every ask is answered, in input order."""
    ports = _PORTS[node.kind.slug]
    out: dict[str, list[dict[str, Any]]] = {port: [] for port in ports.values()}
    items = parked.activation.items
    for ask in parked.asks:
        decision = ask.decision or "rejected"
        port = ports.get(decision, "rejected")
        if node.kind.slug == "human.form" and decision == "submitted":
            out[port].append(dict(ask.values or {}))
            continue
        approval = {"decision": decision, "comment": ask.comment, "by": ask.by}
        covered = [items[i] for i in ask.item_indexes] or [{}]
        out[port].extend({**item, "approval": approval} for item in covered)
    return out
