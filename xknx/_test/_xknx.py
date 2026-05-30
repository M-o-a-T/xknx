"""
Test-only :class:`XKNX` subclass with an ad-hoc task group.

Use this in tests that need to interact with an :class:`xknx.XKNX` instance
*without* entering the ``async with`` context.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import anyio
import pytest

from ..xknx import XKNX as _XKNX

if TYPE_CHECKING:
    from typing import Self

__all__ = ["XKNX"]


@pytest.mark.no_header
class XKNX(_XKNX):
    """A :class:`xknx.XKNX` shim that doesn't call start/stop."""

    tg = None
    __test__ = False

    @asynccontextmanager
    async def __asynccontextmanager__(self) -> AsyncGenerator[Self]:
        assert self.tg is None
        async with anyio.create_task_group() as self.tg:
            try:
                yield self
            finally:
                self.tg.cancel_scope.cancel()
                self.tg = None
