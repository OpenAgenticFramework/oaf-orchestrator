# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Edge mappings and node settings: the only code in this repository that evaluates an expression.

Rule 8 and ADR 0003: expressions are evaluated in this process, only here. ``apply_mapping``
evaluates an edge's ``Mapping`` per item, and ``resolve_settings`` evaluates every expression in a
node's settings, per item for a ``per_item`` node or once over ``items`` for an ``all_items`` node.
The box is given the result (``StepAssignment.resolved_settings``) and never evaluates.

**An expression error is an error for that item** (M09 section 9): both functions answer the
failure of one item as a ``ItemFailure`` with its index, and the caller hands it to the node's
``on_error``. Expression time is ``run.started_at``: the scope's ``run`` is the run's, and nothing
here reads a clock.

Which settings are expressions is the catalogue's (M08 *The node-kind catalogue*): a CEL setting is
a whole expression, a holed setting a text with ``{{ … }}`` holes, and a mapping setting a
``{field: expression}`` map. Every other setting is passed through as written.
"""

import re
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel

from oaf_orchestrator.interpreter.expressions import (
    ExpressionError,
    Expressions,
    RunScope,
    Scope,
    ScopeShape,
    trim,
)
from oaf_orchestrator.interpreter.graph import Edge, Node

__all__ = [
    "ItemFailure",
    "SETTING_FORMS",
    "apply_mapping",
    "resolve_settings",
    "resolve_settings_by_reference",
    "scope_for",
]

# Catalogue settings that are expressions, by kind: (CEL, holed, mapping). ``cases`` is a list of
# CEL expressions.
SETTING_FORMS: dict[str, tuple[frozenset[str], frozenset[str], frozenset[str]]] = {
    "logic.if": (frozenset({"condition"}), frozenset(), frozenset()),
    "logic.switch": (frozenset({"cases"}), frozenset(), frozenset()),
    "logic.stop_error": (frozenset(), frozenset({"message"}), frozenset()),
    "data.set": (frozenset(), frozenset(), frozenset({"fields"})),
    "data.map": (frozenset(), frozenset(), frozenset({"fields"})),
    "data.filter": (frozenset({"keep"}), frozenset(), frozenset()),
    "data.sort": (frozenset({"key"}), frozenset(), frozenset()),
    "data.aggregate": (frozenset({"value", "group_by"}), frozenset(), frozenset()),
    "tool.call": (frozenset(), frozenset(), frozenset({"args"})),
    "output.webhook": (frozenset(), frozenset({"path"}), frozenset({"body"})),
    # ``body`` is a ``Mapping`` or one CEL expression (kernel slot ``mapping_or_cel``): a text is
    # the CEL form, a dict the mapping form; ``status`` and ``headers`` are literal.
    "output.respond_webhook": (frozenset({"body"}), frozenset(), frozenset({"body"})),
    "output.write_file": (frozenset({"content"}), frozenset({"name"}), frozenset()),
    "output.artifact": (frozenset({"content"}), frozenset({"name"}), frozenset()),
    "output.message": (frozenset(), frozenset({"to", "subject", "body"}), frozenset()),
    "agent.published": (frozenset(), frozenset({"thread_key"}), frozenset()),
    "agent.quick": (frozenset(), frozenset({"thread_key"}), frozenset()),
    "logic.wait": (frozenset({"until"}), frozenset({"event_key"}), frozenset()),
    "human.approval": (frozenset({"deadline"}), frozenset({"description"}), frozenset()),
    "human.form": (frozenset({"deadline"}), frozenset({"description"}), frozenset()),
}
# ``all_items`` kinds whose settings are still per-item expressions (M09 *Step work*: data.sort
# and data.aggregate keys), resolved as a list aligned with the items.
_PER_ITEM_IN_ALL_ITEMS = frozenset({"data.sort", "data.aggregate"})


@dataclass(frozen=True)
class ItemFailure:
    """One item's error: what ``on_error`` is applied to."""

    item_index: int
    code: str
    message: str
    params: dict[str, Any]
    #: What the failed step's record says beside the code and the message, when anything.
    details: dict[str, str] | None = None


def scope_for(
    run: RunScope,
    vars_: dict[str, Any],
    node_outputs: dict[str, list[dict[str, Any]]],
    *,
    item: dict[str, Any] | None = None,
    items: list[dict[str, Any]] | None = None,
) -> Scope:
    # Not re-validated: every value here is already JSON the frontier holds, and validating copies
    # every earlier node's items on each evaluation, which is quadratic over a long loop.
    return Scope.model_construct(item=item, items=items, node=node_outputs, run=run, vars=vars_)


def _failure(index: int, error: ExpressionError) -> ItemFailure:
    params = {**error.problem.params, "item_index": index}
    field = params.get("field")
    message = (
        f'field "{field}" not found in item {index}'
        if error.problem.code == "expression.field_missing"
        else error.problem.code
    )
    available = params.get("available")
    if isinstance(available, list) and isinstance(params.get("at"), str):
        message += f"; {params['at']} has: {', '.join(available) or 'no fields'}"
    if error.problem.code == "expression.type_mismatch" and isinstance(
        params.get("expression"), str
    ):
        message = _type_mismatch_message(params)
    return ItemFailure(index, error.problem.code, message, params)


def _type_mismatch_message(params: dict[str, Any]) -> str:
    """``expression.type_mismatch`` with the expression it happened in and, when a field was read
    from something that is not an object, what that was (OpenAgenticFramework#628)."""
    message = f'expression.type_mismatch in "{params["expression"]}"'
    at, field, kind = params.get("at"), params.get("field"), params.get("type")
    if isinstance(at, str) and isinstance(field, str) and isinstance(kind, str):
        article = "an" if kind[:1] in "aeiou" else "a"
        message += f': {at} is {article} {kind}, so it has no field "{field}"'
        if at.startswith("node.") and kind == "list":
            message += (
                " (node.<step> is the list of that step's output items; index it, for example "
                f"{at}[0])"
            )
    elif isinstance(params.get("detail"), str) and params["detail"]:
        message += f": {params['detail']}"
    return message


#: A dotted field path as an expression spells it (``item.item.title``).
_PATH = r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*"
#: At most this many field names are listed, so a wide object does not flood the error.
_MAX_LISTED = 50


def _value_at(scope: Scope, path: list[str]) -> Any:
    """The value a dotted path names in the scope (``item``, ``items``, ``node``, ``run``,
    ``vars`` and below), or ``None`` when any step of it is missing."""
    value: Any = getattr(scope, path[0], None) if path[0] in Scope.model_fields else None
    for key in path[1:]:
        if isinstance(value, BaseModel):
            value = value.model_dump(mode="json")
        if not isinstance(value, dict) or key not in value:
            return None
        value = value[key]
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json")
    return value


def _with_available(error: ExpressionError, text: str, scope: Scope) -> ExpressionError:
    """A missing field, with the fields that do exist where it was looked for
    (OpenAgenticFramework#628): ``item.id`` over a watcher's item names ``item, watcher``, so the
    person or the assistant sees the real paths instead of guessing again. The level is found
    from the expression's own text: the path before ``.<field>`` that resolves to an object
    without that field. Anything else is left as it was."""
    if error.problem.code != "expression.field_missing":
        return error
    field = error.problem.params.get("field")
    if not isinstance(field, str) or not field:
        return error
    found: dict[str, dict[str, Any]] = {}
    for match in re.finditer(rf"({_PATH})\.{re.escape(field)}\b", text):
        prefix = match.group(1)
        value = _value_at(scope, prefix.split("."))
        if isinstance(value, dict) and field not in value:
            found[prefix] = value
    if len(found) != 1:
        # None, or two places the field could have been missed (``c ? item.a.id : item.b.id``):
        # the error does not say which one failed, so naming either could mislead.
        return error
    ((prefix, value),) = found.items()
    listed = sorted(str(k) for k in value)[:_MAX_LISTED]
    params = {**error.problem.params, "at": prefix, "available": listed}
    return ExpressionError(error.problem.model_copy(update={"params": params}), str(error))


def _cel_type(value: Any) -> str:
    """The CEL type name of a JSON value, as the expression error states it."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "double"
    if isinstance(value, str):
        return "string"
    if isinstance(value, list):
        return "list"
    return "map"


#: At most this many characters of an expression are quoted in its error.
_MAX_QUOTED = 200


_MISSING = object()


def _lookup(scope: Scope, path: list[str]) -> Any:
    """The value a dotted path names in the scope, ``_MISSING`` when any step of it is absent
    (unlike ``_value_at``, a JSON ``null`` is found, not missing)."""
    value: Any = getattr(scope, path[0], _MISSING) if path[0] in Scope.model_fields else _MISSING
    for key in path[1:]:
        if isinstance(value, BaseModel):
            value = value.model_dump(mode="json")
        if not isinstance(value, dict) or key not in value:
            return _MISSING
        value = value[key]
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json")
    return value


def _replaced(scope: Scope, path: list[str], value: Any) -> Scope:
    """``scope`` with the value at ``path`` replaced, the rest shared (nothing is mutated)."""
    head = getattr(scope, path[0])
    if isinstance(head, BaseModel):
        head = head.model_dump(mode="json")

    def put(container: Any, keys: list[str]) -> Any:
        if not keys:
            return value
        out = dict(container)
        out[keys[0]] = put(container[keys[0]], keys[1:])
        return out

    return scope.model_copy(update={path[0]: put(head, path[1:])})


def _same(a: ExpressionError, b: ExpressionError) -> bool:
    return (a.problem.code, a.problem.params) == (b.problem.code, b.problem.params)


Evaluate = Callable[[Scope], Any]


def _causes(evaluate: Evaluate, error: ExpressionError, scope: Scope, at: list[str]) -> bool:
    """Whether the value at ``at`` is what the error came from: with it replaced by an empty
    object, the text no longer fails the same way. A path the evaluation never reached (the
    untaken side of a condition) leaves the error as it was, so it is not blamed."""
    try:
        evaluate(_replaced(scope, at, {}))
    except ExpressionError as again:
        return not _same(again, error)
    return True


def _with_type(
    error: ExpressionError, text: str, scope: Scope, evaluate: Evaluate
) -> ExpressionError:
    """A type mismatch, with the expression it happened in and, when a dotted path reads a field
    from a value that is not an object (``node.feed.item`` over the list ``node.feed``), that
    path, the value's place and its type (OpenAgenticFramework#628). A path is named only when
    it is the one that failed (``_causes``); otherwise only the expression's text is named."""
    if error.problem.code != "expression.type_mismatch":
        return error
    params: dict[str, Any] = {**error.problem.params, "expression": text[:_MAX_QUOTED]}
    for match in re.finditer(_PATH, text):
        before = text[match.start() - 1] if match.start() else ""
        if before == "." or before == "_" or before.isalnum():
            continue  # the tail of a longer name, not a path of its own
        path = match.group(0).split(".")
        if path[0] not in Scope.model_fields:
            continue
        for depth in range(1, len(path)):
            value = _lookup(scope, path[:depth])
            if value is _MISSING or isinstance(value, dict):
                continue
            if _causes(evaluate, error, scope, path[:depth]):
                params.update(
                    expression=match.group(0)[:_MAX_QUOTED],
                    at=".".join(path[:depth]),
                    field=path[depth],
                    type=_cel_type(value),
                )
            break
        if "at" in params:
            break
    return ExpressionError(error.problem.model_copy(update={"params": params}), str(error))


def _evaluate_text(exprs: Expressions, text: str, scope: Scope) -> Any:
    def evaluate(s: Scope) -> Any:
        return exprs.evaluate(exprs.parse(text), trim(s, text))

    try:
        return evaluate(scope)
    except ExpressionError as error:
        raise _with_type(_with_available(error, text, scope), text, scope, evaluate) from None


def _render_text(exprs: Expressions, text: str, scope: Scope) -> Any:
    def evaluate(s: Scope) -> Any:
        return exprs.render(text, trim(s, text))

    try:
        return evaluate(scope)
    except ExpressionError as error:
        raise _with_type(_with_available(error, text, scope), text, scope, evaluate) from None


def apply_mapping(
    exprs: Expressions, edge: Edge, items: list[dict[str, Any]], base: Scope
) -> tuple[list[dict[str, Any]], list[ItemFailure]]:
    """The edge's mapping applied to each item (CEL per field, holes rendered): the mapped items,
    in order, and the failures by index. An edge with no mapping passes items unchanged."""
    if edge.mapping is None:
        return [dict(i) for i in items], []
    mapped: list[dict[str, Any]] = []
    failures: list[ItemFailure] = []
    for index, item in enumerate(items):
        scope = base.model_copy(update={"item": item, "items": None})
        try:
            mapped.append(
                {k: _evaluate_text(exprs, v, scope) for k, v in edge.mapping.fields.items()}
            )
        except ExpressionError as error:
            failures.append(_failure(index, error))
    return mapped, failures


def _first_true(exprs: Expressions, cases: list[str], scope: Scope) -> list[Any]:
    """A switch's cases in order, up to and including the first true one (P4S-15 "first matching
    case"): a later case is never evaluated, so its error cannot fail an item already routed."""
    values: list[Any] = []
    for text in cases:
        values.append(_evaluate_text(exprs, text, scope))
        if values[-1] is True:
            break
    return values


def _resolve_one(exprs: Expressions, node: Node, scope: Scope) -> dict[str, Any]:
    cel, holed, mappings = SETTING_FORMS.get(
        node.kind.slug, (frozenset(), frozenset(), frozenset())
    )
    out: dict[str, Any] = {}
    for key, value in node.settings.items():
        if node.kind.slug == "logic.switch" and key == "cases" and isinstance(value, list):
            out[key] = _first_true(exprs, value, scope)
        elif key in cel and isinstance(value, list):
            out[key] = [_evaluate_text(exprs, v, scope) for v in value]
        elif key in cel and isinstance(value, str):
            out[key] = _evaluate_text(exprs, value, scope)
        elif key in holed and isinstance(value, str):
            out[key] = _render_text(exprs, value, scope)
        elif key in mappings and isinstance(value, dict):
            fields = value.get("fields", value)
            out[key] = {k: _evaluate_text(exprs, v, scope) for k, v in fields.items()}
        else:
            out[key] = value
    return out


def resolve_settings(
    exprs: Expressions, node: Node, items: list[dict[str, Any]], base: Scope
) -> tuple[list[dict[str, Any]] | dict[str, Any], list[ItemFailure]]:
    """Every expression in the node's settings, evaluated. ``per_item`` (and the per-item keys of
    ``data.sort`` / ``data.aggregate``): a list aligned with the items that resolved, plus the
    failures by index. ``all_items``: one dict over ``items``; its failure fails every item."""
    if node.mode == "per_item" or node.kind.slug in _PER_ITEM_IN_ALL_ITEMS:
        resolved: list[dict[str, Any]] = []
        failures: list[ItemFailure] = []
        for index, item in enumerate(items):
            scope = base.model_copy(update={"item": item, "items": None})
            try:
                resolved.append(_resolve_one(exprs, node, scope))
            except ExpressionError as error:
                failures.append(_failure(index, error))
        return resolved, failures
    scope = base.model_copy(update={"item": None, "items": items})
    try:
        return _resolve_one(exprs, node, scope), []
    except ExpressionError as error:
        return {}, [_failure(i, error) for i in range(max(len(items), 1))]


#: The library's static check, over a scope with no ``item`` and no ``items``: each read of either
#: is a problem naming it, found from the parsed expression's identifiers (a string literal that
#: spells ``items`` is not a read, and neither is a field selected as ``x.items``).
_NO_ITEMS = ScopeShape(item=None, items=False)


def _reads_items(exprs: Expressions, text: str) -> bool:
    """Whether the expression reads ``item`` or ``items``. A text that does not parse is left to
    the resolution, which reports its own error for it."""
    try:
        problems = exprs.check(exprs.parse(text), _NO_ITEMS)
    except ExpressionError:
        return False
    return any(
        p.code == "expression.syntax" and p.params.get("name") in ("item", "items")
        for p in problems
    )


def _expression_texts(node: Node) -> list[str]:
    """Every expression text in the node's settings, by the catalogue's forms: CEL settings and
    mapping values whole, holed settings only when they have a hole (``{{``)."""
    cel, holed, mappings = SETTING_FORMS.get(
        node.kind.slug, (frozenset(), frozenset(), frozenset())
    )
    texts: list[str] = []
    for key, value in node.settings.items():
        if key in cel or key in holed:
            values = value if isinstance(value, list) else [value]
            texts.extend(v for v in values if isinstance(v, str) and (key in cel or "{{" in v))
        elif key in mappings and isinstance(value, dict):
            fields = value.get("fields", value)
            texts.extend(v for v in fields.values() if isinstance(v, str))
    return texts


def resolve_settings_by_reference(
    exprs: Expressions, node: Node, base: Scope
) -> tuple[dict[str, Any] | None, ItemFailure | None]:
    """The settings of a box node whose items are held by reference (P4S-17): resolved once,
    with no ``item`` and no ``items``, as one dict. A setting that reads ``item`` or ``items``
    cannot be resolved without the items, which M9 never reads back: ``expression.limit_exceeded``
    with ``bound = "items_by_reference"`` (M08 section 4, "use a code node"), for the whole step."""
    if any(_reads_items(exprs, text) for text in _expression_texts(node)):
        return None, ItemFailure(
            0,
            "expression.limit_exceeded",
            "items_by_reference",
            {"bound": "items_by_reference"},
        )
    scope = base.model_copy(update={"item": None, "items": None})
    try:
        return _resolve_one(exprs, node, scope), None
    except ExpressionError as error:
        return None, _failure(0, error)
