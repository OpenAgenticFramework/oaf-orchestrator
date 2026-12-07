# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""A diagnostic run's ``RunScope`` (contract M9 *The diagnostic task*: Scope).

``version_ref = "diagnostic:1"``, ``child_refs = {"diagnostic:1"}``, ``providers`` = the provider
its input names (none when absent), and no bound connection. M01 checks every later call of the
run against this: a broker token only for that provider, and a child start only of the built-in
definition (``run.start_diagnostic``'s ``pinned_child`` rule against ``child_refs``).
"""

from oaf_kernel.contracts.m01_identity import RunScope

from oaf_orchestrator.diagnostic.definition import DIAGNOSTIC_REF

__all__ = ["diagnostic_scope"]


def diagnostic_scope(started_by: str, provider_id: str | None) -> RunScope:
    return RunScope(
        version_ref=DIAGNOSTIC_REF,
        started_by=started_by,
        bound_connection_ids=frozenset(),
        providers=frozenset() if provider_id is None else frozenset({provider_id}),
        child_refs=frozenset({DIAGNOSTIC_REF}),
    )
