# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""``describe_tools`` for a test's M05 port, built from its own ``describe_tool``.

What M05's listener does for the batch read: each ref answered as ``describe_tool`` answers it, in
order, a refusal kept as that ref's own code. A failure that is not an ``ApiError`` is raised for
the whole call, as the listener fails the whole call on it.
"""

from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from oaf_kernel.contracts.m05_tools import DescribedTool, ToolDescriptor, ToolRef
from oaf_kernel.errors import ApiError

__all__ = ["each"]


async def each(
    describe: Callable[[Any, ToolRef], Awaitable[ToolDescriptor]],
    ctx: Any,
    refs: Sequence[ToolRef],
) -> list[DescribedTool]:
    """One ``DescribedTool`` per ref, in order."""
    answers: list[DescribedTool] = []
    for ref in refs:
        try:
            answers.append(DescribedTool(descriptor=await describe(ctx, ref)))
        except ApiError as refused:
            answers.append(DescribedTool(error=refused.code))
    return answers
