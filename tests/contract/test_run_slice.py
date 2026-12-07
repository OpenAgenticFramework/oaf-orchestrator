# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""Run the slice's suite against both harnesses (``tests/contract/suite.py``)."""

from tests.contract.suite import RunSliceSuite


class TestRunSlice(RunSliceSuite):
    """One class, two harnesses: the ``harness`` fixture is parameterised."""
