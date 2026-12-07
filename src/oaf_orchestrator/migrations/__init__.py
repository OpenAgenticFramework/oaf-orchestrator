# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``m09_orchestrator``'s migrations, for ``oaf-migrate upgrade --module m09_orchestrator
--migrations oaf_orchestrator.migrations`` (ADR 0010). They run after ``oaf-api``'s, as
``oaf_owner``.

``oaf-api`` owns the guard for this schema, and ships none of this SQL: it pins every table,
policy and definer here by **digest**, generated from this package with
``scripts/gen_external_chain.py --module m09_orchestrator --source ../oaf-orchestrator``. So every
definer below is written in the one shape that generator can read -- ``RETURNS``, ``LANGUAGE``,
volatility, ``SECURITY DEFINER``, ``SET search_path``, then a dollar-quoted body whose tag holds
letters and underscores only -- and each definition is kept whole in one Python string literal.
Reformatting one moves its digest, which turns ``oaf-api`` red until the artefact is regenerated.
"""
