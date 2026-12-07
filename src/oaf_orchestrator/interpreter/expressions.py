# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The expression evaluator the interpreter calls: the kernel's library (oaf-kernel#35).

**One evaluator** (ADR 0003, rule 8): ``oaf_kernel.expressions.CelExpressionLibrary``, M08's
``ExpressionLibrary``, evaluated in killable worker processes. Only ``mapping.py`` calls it. The
models are the kernel's; they are re-exported here so the interpreter imports one module.

**What a call sends.** The library ships the scope to a worker as one pickled value per call, and a
per-item scope changes with every item. So ``trim`` drops the parts of a scope an expression's
text cannot name -- ``node`` (every earlier node's items), ``items`` and ``vars`` -- before it is
sent. A CEL expression reaches a variable only by its identifier, so a text without the word
``node`` cannot read ``node``; nothing is loosened, and the bounds are the library's own.
"""

import re
from typing import Protocol

from oaf_kernel.expressions import (
    LANGUAGE_VERSION,
    CelExpressionLibrary,
    Expression,
    ExpressionError,
    Problem,
    RunScope,
    Scope,
    ScopeShape,
    Value,
)

__all__ = [
    "LANGUAGE_VERSION",
    "CelExpressionLibrary",
    "Expression",
    "ExpressionError",
    "Expressions",
    "Problem",
    "RunScope",
    "Scope",
    "ScopeShape",
    "Value",
    "trim",
]


class Expressions(Protocol):
    """The operations the interpreter calls, typed with ``oaf_kernel.expressions``' models.

    M08's ``ExpressionLibrary`` Protocol in ``oaf_kernel.contracts.m08_workflows`` is typed with
    that module's own ``Scope`` and ``Expression``, which are separate classes from the library's
    (the kernel defines both), so ``CelExpressionLibrary`` does not satisfy it under mypy. This
    Protocol is the same three signatures over the models the library takes.
    """

    language_version: str

    def parse(self, text: str) -> Expression: ...

    def evaluate(self, expr: Expression, scope: Scope) -> Value: ...

    def render(self, text_with_holes: str, scope: Scope) -> str: ...

    def check(self, expr: Expression, scope_shape: ScopeShape) -> list[Problem]: ...


_NAMES = {name: re.compile(rf"\b{name}\b") for name in ("node", "items", "vars")}


def trim(scope: Scope, text: str) -> Scope:
    """The scope with every variable the text does not name emptied."""
    update: dict[str, object] = {}
    if scope.node and not _NAMES["node"].search(text):
        update["node"] = {}
    if scope.items is not None and not _NAMES["items"].search(text):
        update["items"] = None
    if scope.vars and not _NAMES["vars"].search(text):
        update["vars"] = {}
    return scope.model_copy(update=update) if update else scope
