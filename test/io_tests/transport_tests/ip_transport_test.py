"""
Unit test for the KNX/IP transport base class.

After the asyncio→anyio refactor, frames are dispatched through async
``filter`` streams rather than through callback objects.  This test
exercises that mechanism using the abstract base class directly.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import patch

import anyio
import pytest

from xknx import XKNX
from xknx.io.transport import KNXIPTransport
from xknx.knxip import (
    HPAI,
    ConnectionStateRequest,
    ConnectionStateResponse,
    KNXIPFrame,
    KNXIPServiceType,
)


@patch.multiple(KNXIPTransport, __abstractmethods__=set())
async def test_filter_dispatches_only_matching_service_types() -> None:
    """``filter`` yields only frames matching the requested service types."""
    xknx = XKNX()
    transport: Any = KNXIPTransport(xknx)  # type: ignore[abstract]

    wrong_frame = KNXIPFrame.init_from_body(ConnectionStateRequest())
    right_frame = KNXIPFrame.init_from_body(ConnectionStateResponse())

    async with transport.filter([KNXIPServiceType.CONNECTIONSTATE_RESPONSE]) as stream:
        transport._dispatch_frame(wrong_frame, HPAI())
        transport._dispatch_frame(right_frame, HPAI())

        with anyio.fail_after(1):
            frame, source = await stream.receive()

        assert frame is right_frame
        assert source == HPAI()

        # The wrong-typed frame was never delivered.
        with pytest.raises(anyio.WouldBlock):
            stream.receive_nowait()


@patch.multiple(KNXIPTransport, __abstractmethods__=set())
async def test_filter_with_none_matches_all() -> None:
    """A ``None`` filter accepts every frame."""
    xknx = XKNX()
    transport: Any = KNXIPTransport(xknx)  # type: ignore[abstract]

    frame = KNXIPFrame.init_from_body(ConnectionStateResponse())

    async with transport.filter(None) as stream:
        transport._dispatch_frame(frame, HPAI())
        with anyio.fail_after(1):
            received, _ = await stream.receive()
        assert received is frame


@patch.multiple(KNXIPTransport, __abstractmethods__=set())
async def test_filter_removed_after_exit() -> None:
    """Exiting the ``filter`` context tears the filter down."""
    xknx = XKNX()
    transport: Any = KNXIPTransport(xknx)  # type: ignore[abstract]

    async with transport.filter([KNXIPServiceType.CONNECTIONSTATE_RESPONSE]):
        assert len(transport._filters) == 1
    assert transport._filters == []
