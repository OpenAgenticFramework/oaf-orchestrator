# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""The workflow interpreter (M09 section 9): frontier, items, mappings, branches, merge, loop,
skips.

Pure over a frozen graph, a run scope, the kernel's expression library and a frontier. The engine
wiring -- the frontier in ``runs.program_counter``, the step-work operations and the worker's
dispatch of ``kind="workflow"`` runs -- is slice 2 of oaf-orchestrator#9.
"""
