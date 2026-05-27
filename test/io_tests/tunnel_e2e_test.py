"""End-to-end tests for KNX/IP UDP tunnelling against a real ``knxd`` daemon.

These tests intentionally avoid mocking and exercise the actual transport
and protocol code paths against a locally spawned ``knxd`` process. They
use the :mod:`anyio` pytest plugin and run on both the ``asyncio`` and
``trio`` backends to verify the code is backend-agnostic.
"""

from __future__ import annotations

import anyio
import pytest

from xknx import XKNX
from xknx.dpt.payload import DPTBinary
from xknx.io import ConnectionConfig, ConnectionType
from xknx.io.tunnel import UDPTunnel
from xknx.telegram import GroupAddress, Telegram, TelegramDirection
from xknx.telegram.apci import GroupValueWrite

from ..conftest import KnxdEndpoint

#: Run every test in this module on both anyio backends.
pytestmark = pytest.mark.anyio


@pytest.fixture(params=["asyncio", "trio"])
def anyio_backend(request: pytest.FixtureRequest) -> str:
    """Override the project-wide ``anyio_backend`` to parametrize the backend."""
    return request.param


def _make_config(knxd: KnxdEndpoint) -> ConnectionConfig:
    return ConnectionConfig(
        connection_type=ConnectionType.TUNNELING,
        gateway_ip=knxd.host,
        gateway_port=knxd.port,
        local_ip="127.0.0.1",
        auto_reconnect=False,
    )


async def test_tunnel_connect_disconnect(knxd_server: KnxdEndpoint) -> None:
    """Connect to a real knxd, then disconnect cleanly."""
    async with XKNX(connection_config=_make_config(knxd_server)) as xknx:
        # knxd's ``-E`` client range starts at 1.1.129
        assert str(xknx.current_address) == "1.1.129"
        assert xknx.connection_manager.connected.is_set()


async def test_tunnel_send_group_value_write(knxd_server: KnxdEndpoint) -> None:
    """Send a GroupValueWrite telegram through a real tunnel."""
    seen_outgoing = anyio.Event()

    def callback(telegram: Telegram) -> None:
        if telegram.direction is TelegramDirection.OUTGOING:
            seen_outgoing.set()

    async with XKNX(
        connection_config=_make_config(knxd_server),
        telegram_received_cb=callback,
    ) as xknx:
        xknx.telegram_queue.register_telegram_received_cb(
            callback, match_for_outgoing=True
        )
        outgoing = Telegram(
            destination_address=GroupAddress("1/2/3"),
            payload=GroupValueWrite(DPTBinary(1)),
        )
        await xknx.telegrams.put(outgoing)
        await xknx.telegrams.join()

        with anyio.fail_after(2):
            await seen_outgoing.wait()


async def test_tunnel_two_clients_exchange(knxd_server: KnxdEndpoint) -> None:
    """Two XKNX clients connected to the same knxd see each other's telegrams."""
    received: list[Telegram] = []
    incoming = anyio.Event()

    def on_telegram(telegram: Telegram) -> None:
        if telegram.direction is TelegramDirection.INCOMING:
            received.append(telegram)
            incoming.set()

    cfg = _make_config(knxd_server)

    async with (
        XKNX(connection_config=cfg) as sender,
        XKNX(connection_config=cfg, telegram_received_cb=on_telegram) as receiver,
    ):
        assert sender.current_address != receiver.current_address

        outgoing = Telegram(
            destination_address=GroupAddress("4/5/6"),
            payload=GroupValueWrite(DPTBinary(0)),
        )
        await sender.telegrams.put(outgoing)
        await sender.telegrams.join()

        with anyio.fail_after(2):
            await incoming.wait()

    assert any(
        t.destination_address == GroupAddress("4/5/6")
        and isinstance(t.payload, GroupValueWrite)
        for t in received
    )


async def test_tunnel_underlying_objects_use_xknx_taskgroup(
    knxd_server: KnxdEndpoint,
) -> None:
    """Sanity check that the tunnel's heartbeat & listener run in xknx.tg."""
    async with XKNX(connection_config=_make_config(knxd_server)) as xknx:
        tunnel = xknx.knxip_interface._interface  # type: ignore[attr-defined]
        assert isinstance(tunnel, UDPTunnel)
        # Yield once so ``start_soon`` callbacks above can actually run.
        await anyio.sleep(0)
        # Heartbeat scope is set up via xknx.tg.start_soon
        assert tunnel._heartbeat_scope is not None
        # Listener scope is set up via xknx.tg.start_soon
        assert tunnel._listener_scope is not None
