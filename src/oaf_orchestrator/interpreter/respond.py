# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``output.respond_webhook`` (Task 5b; M09 section 9 *Respond to webhook*, P4S-3, P4S-26).

The **first** respond node a run reaches writes the webhook's response into the frontier
(``Frontier.response``), which the lease holder stores in ``runs.program_counter`` in the same
transaction as the step; ``await_trigger_response`` answers it from there as soon as that commits,
whether or not the run has ended. The node passes its items on ``main`` unchanged, so the run
carries on after responding.

* ``status``: the node's setting, default 200, 100..599 (a value outside it, which publish's schema
  refuses, fails the step ``respond_invalid`` rather than sending something no HTTP client reads).
* ``headers``: the node's, through the kernel's ``allowed_response_headers`` -- ``content-type``
  and ``cache-control``, lower-cased; ``Set-Cookie`` and every other name dropped, never refused.
  ``TriggerResponse`` applies the same rule when it is validated; it is applied here too, so what
  the frontier stores is already the reply's and no read of it depends on validating it again.
* ``body``: resolved by ``mapping.resolve_settings`` (a ``Mapping`` per field, or one CEL
  expression), once over the node's items; an expression error is the step's, by its ``on_error``.

A respond node reached after the first answers nothing: its step is recorded ``skipped`` with
``already_responded`` and its items pass on ``main``, so a no-op responder never cuts the branch
it sits on.
"""

from typing import TYPE_CHECKING, Any

from oaf_kernel.contracts.m09_orchestrator import TriggerResponse, allowed_response_headers
from pydantic import ValidationError

from oaf_orchestrator.interpreter.frontier import NodeActivation
from oaf_orchestrator.interpreter.graph import Node
from oaf_orchestrator.interpreter.nodes import NodeResult

if TYPE_CHECKING:
    from oaf_orchestrator.interpreter.interpreter import Interpreter

__all__ = ["KIND", "RESPOND_INVALID", "respond"]

KIND = "output.respond_webhook"
#: The step's failure reason for a status or header value no reply can carry.
RESPOND_INVALID = "respond_invalid"
DEFAULT_STATUS = 200


def response_of(settings: dict[str, Any]) -> dict[str, Any]:
    """The reply as the frontier stores it, or ``ValueError`` when no reply can carry it."""
    headers = settings.get("headers") or {}
    if not isinstance(headers, dict):
        raise ValueError("headers")
    try:
        reply = TriggerResponse(
            status=settings.get("status", DEFAULT_STATUS),
            headers=allowed_response_headers(headers),
            body=settings.get("body"),
        )
    except ValidationError as error:
        raise ValueError("response") from error
    return reply.model_dump(mode="json")


def respond(interp: "Interpreter", node: Node, activation: NodeActivation) -> None:
    """Run a respond node's activation: answer, or record that an earlier one already did."""
    items = activation.items
    if interp.frontier.response is not None:
        interp._complete(
            node,
            activation,
            NodeResult(outputs={"main": [dict(i) for i in items]}),
            skipped="already_responded",
        )
        return
    interp._started_platform(activation)
    settings, failures = interp._resolved(node, items)
    if failures:
        interp._complete(node, activation, NodeResult(failures=failures))
        return
    try:
        if not isinstance(settings, dict):  # an ``all_items`` kind: one dict over the items
            raise ValueError("mode")
        interp.frontier.response = response_of(settings)
    except ValueError:
        interp._fail_at(activation, RESPOND_INVALID)
        return
    interp._complete(node, activation, NodeResult(outputs={"main": [dict(i) for i in items]}))
