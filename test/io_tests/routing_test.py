"""Tests for KNX/IP routing connections."""

from __future__ import annotations

from unittest.mock import AsyncMock, Mock, call, patch

import anyio

from xknx._test import XKNX
from xknx.cemi import CEMIFrame, CEMILData, CEMIMessageCode
from xknx.io import Routing
from xknx.io.routing import (
    BUSY_INCREMENT_COOLDOWN,
    ROUTING_INDICATION_WAIT_TIME,
    _RoutingFlowControl,
)
from xknx.knxip import HPAI, KNXIPFrame, RoutingBusy, RoutingIndication
from xknx.telegram import IndividualAddress, Telegram, TelegramDirection, tpci


class TestRouting:
    """Test class for xknx/io/Routing objects."""

    @patch("xknx.io.Routing._send_knxipframe", new_callable=AsyncMock)
    async def test_request_received_callback(
        self, send_knxipframe_mock: AsyncMock
    ) -> None:
        """Routing replies to an incoming T_Connect with T_Disconnect."""
        async with anyio.create_task_group() as tg:
            xknx = XKNX()
            xknx.tg = tg
            try:
                xknx.current_address = IndividualAddress("1.0.255")
                routing = Routing(
                    xknx,
                    individual_address=None,
                    cemi_received_callback=xknx.knxip_interface.cemi_received,
                    local_ip="192.168.1.1",
                )
                xknx.knxip_interface._interface = routing

                # L_Data.ind T_Connect from 1.0.250 to 1.0.255 (xknx tunnel endpoint)
                raw_ind = bytes.fromhex("0610 0530 0010 2900b06010fa10ff0080")
                frame, _ = KNXIPFrame.from_knx(raw_ind)
                _cemi = CEMIFrame.from_knx(raw_ind[6:])
                test_telegram = _cemi.data.telegram()
                test_telegram.direction = TelegramDirection.INCOMING

                response_telegram = Telegram(
                    destination_address=IndividualAddress(
                        test_telegram.source_address
                    ),
                    tpci=tpci.TDisconnect(),
                )
                response_cemi = CEMIFrame(
                    code=CEMIMessageCode.L_DATA_IND,
                    data=CEMILData.init_from_telegram(
                        telegram=response_telegram,
                        src_addr=IndividualAddress("1.0.255"),
                    ),
                )
                response_frame = KNXIPFrame.init_from_body(
                    RoutingIndication(raw_cemi=response_cemi.to_knx())
                )

                # Spin up the routing listener task without binding a socket.
                tg.start_soon(routing._listener_task)
                await anyio.sleep(0)
                # Dispatch a fake incoming frame.
                routing.transport._dispatch_frame(
                    frame, HPAI("192.168.1.2", 3671)
                )

                for _ in range(50):
                    await anyio.sleep(0.01)
                    if send_knxipframe_mock.await_args_list:
                        break
                assert send_knxipframe_mock.await_args_list == [call(response_frame)]
            finally:
                tg.cancel_scope.cancel()

    @patch("logging.Logger.warning")
    async def test_routing_lost_message(self, logging_mock: Mock) -> None:
        """Test class for received RoutingLostMessage frames."""
        async with anyio.create_task_group() as tg:
            xknx = XKNX()
            xknx.tg = tg
            try:
                routing = Routing(
                    xknx,
                    individual_address=None,
                    cemi_received_callback=AsyncMock(),
                    local_ip="192.168.1.1",
                )
                tg.start_soon(routing._listener_task)
                await anyio.sleep(0)

                raw = bytes(
                    (0x06, 0x10, 0x05, 0x31, 0x00, 0x0A, 0x04, 0x00, 0x00, 0x05)
                )
                frame, _ = KNXIPFrame.from_knx(raw)
                routing.transport._dispatch_frame(
                    frame, HPAI("192.168.1.2", 3671)
                )

                for _ in range(50):
                    await anyio.sleep(0.01)
                    if any(
                        "RoutingLostMessage" in str(c.args)
                        for c in logging_mock.call_args_list
                    ):
                        break
                logging_mock.assert_any_call(
                    "RoutingLostMessage received from %s - %s lost messages.",
                    "192.168.1.2",
                    5,
                )
            finally:
                tg.cancel_scope.cancel()


class TestFlowControl:
    """Test class for KNXnet/IP routing flow control."""

    async def test_basic_throttling(self) -> None:
        """Test throttling outgoing frames."""
        async with anyio.create_task_group() as tg:
            xknx = XKNX()
            xknx.tg = tg
            try:
                flow_control = _RoutingFlowControl(xknx)
                mock = Mock()

                async def test_send() -> None:
                    async with flow_control.throttle():
                        mock()

                # first send is called immediately
                tg.start_soon(test_send)
                await anyio.sleep(0.01)
                assert mock.call_count == 1
                mock.reset_mock()

                # second send is throttled
                done = anyio.Event()

                async def throttled_send() -> None:
                    async with flow_control.throttle():
                        mock()
                    done.set()

                tg.start_soon(throttled_send)
                await anyio.sleep(ROUTING_INDICATION_WAIT_TIME / 4)
                assert mock.call_count == 0
                await anyio.sleep(ROUTING_INDICATION_WAIT_TIME)
                assert done.is_set()
                assert mock.call_count == 1
                mock.reset_mock()

                # later send is called immediately
                await anyio.sleep(ROUTING_INDICATION_WAIT_TIME * 2)
                tg.start_soon(test_send)
                await anyio.sleep(0.01)
                assert mock.call_count == 1
            finally:
                tg.cancel_scope.cancel()

    @patch("random.random", return_value=0.5)
    async def test_routing_busy(self, _random_mock: Mock) -> None:
        """Test throttling on received RoutingBusy frame."""
        async with anyio.create_task_group() as tg:
            xknx = XKNX()
            xknx.tg = tg
            try:
                flow_control = _RoutingFlowControl(xknx)
                mock = Mock()
                test_wait_time_ms = 100

                async def test_send() -> None:
                    async with flow_control.throttle():
                        mock()

                test_busy = RoutingBusy(wait_time=test_wait_time_ms)

                flow_control.handle_routing_busy(test_busy)
                tg.start_soon(test_send)
                await anyio.sleep(0.01)
                assert mock.call_count == 0
                await anyio.sleep(test_wait_time_ms / 1000 + 0.05)
                assert mock.call_count == 1
                mock.reset_mock()

                # multiple RoutingBusy frames
                flow_control.handle_routing_busy(test_busy)
                await anyio.sleep(BUSY_INCREMENT_COOLDOWN * 2)
                flow_control.handle_routing_busy(
                    RoutingBusy(wait_time=test_wait_time_ms // 2)
                )
                assert flow_control._received_busy_frames == 1
                # New (lower) wait time is ignored because we are still in the
                # window covered by the previous (higher) wait time.
                assert flow_control._wait_time_ms == test_wait_time_ms
                # A *higher* wait time updates the window.
                flow_control.handle_routing_busy(
                    RoutingBusy(wait_time=test_wait_time_ms * 2)
                )
                assert flow_control._wait_time_ms == test_wait_time_ms * 2
                await anyio.sleep(BUSY_INCREMENT_COOLDOWN * 2)
                flow_control.handle_routing_busy(
                    RoutingBusy(wait_time=test_wait_time_ms // 2)
                )
                assert flow_control._wait_time_ms == test_wait_time_ms * 2
                assert flow_control._received_busy_frames == 2
            finally:
                tg.cancel_scope.cancel()
