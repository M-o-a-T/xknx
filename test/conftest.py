"""Conftest for XKNX."""

import anyio
import sys
from unittest.mock import AsyncMock, Mock, patch

import pytest

from xknx import XKNX


@pytest.fixture
async def time_travel(delay:int):
    """Advance loop time"""
    await anyio.sleep(delay or 0.05)


@pytest.fixture
def xknx_no_interface() -> XKNX:
    """Return XKNX instance without KNX/IP interface."""

    def knx_ip_interface_mock() -> Mock:
        """Create a xknx knx ip interface mock."""
        mock = Mock()
        mock.__aenter__ = _aenter
        mock.__aexit__ = _aexit
        mock.send_cemi = AsyncMock()
        return mock

    with patch("xknx.xknx.knx_interface_factory", return_value=knx_ip_interface_mock()):
        return XKNX()

@pytest.fixture
async def taskgroup():
    async with anyio.create_task_group() as tg:
        yield tg
        tg.cancel_scope.cancel()

# py3.10 doesn't properly support patch() with wraps and autospec https://github.com/python/cpython/pull/117124
skip_3_10 = pytest.mark.skipif(
    sys.version_info < (3, 11),
    reason="requires Python 3.11 or higher",
)
