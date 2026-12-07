# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Agent runs from frozen definitions (phase 3, P3-5b): what a start resolves and records, and
what a claim reads and builds.

* ``spec_builder`` -- the definition a run executes: the version an agent start names (or the
  current published one, resolved at queue time), or a test run's snapshot, read again at every
  claim; and the parts of the box spec a frozen definition decides beyond the slice's (its
  packages and its connection routes).
* ``scope`` -- the ``RunScope`` recorded for an agent run before it is claimable.
* ``children`` -- what a run's credential may read of its own awaited children.
"""
