"""
UDPTransport is an abstraction for handling a KNX/IP connection over UDP.

A reader task continuously receives UDP datagrams, parses them into
``KNXIPFrame`` objects and dispatches them to interested consumers via
:meth:`KNXIPTransport.filter`.
"""

from __future__ import annotations

import logging
import socket
import sys
from typing import TYPE_CHECKING

import anyio
import anyio.abc

from ...exceptions import CommunicationError, CouldNotParseKNXIP
from ...knxip import HPAI, KNXIPFrame
from .ip_transport import KNXIPTransport

if TYPE_CHECKING:
    from ...xknx import XKNX

raw_socket_logger = logging.getLogger("xknx.raw_socket")
logger = logging.getLogger("xknx.log")
knx_logger = logging.getLogger("xknx.knx")


class UDPTransport(KNXIPTransport):
    """Class for handling (sending and receiving) UDP packets."""

    __slots__ = (
        "_local_addr_assigned",
        "_main_socket",
        "_multicast_socket",
        "_wlock",
        "local_addr",
        "multicast",
    )

    def __init__(
        self,
        xknx: XKNX,
        local_addr: tuple[str, int],
        remote_addr: tuple[str, int],
        multicast: bool = False,
    ) -> None:
        """Initialize UDPTransport class."""
        super().__init__(xknx)
        if not isinstance(local_addr, tuple):
            raise TypeError("local_addr must be a tuple")
        if not isinstance(remote_addr, tuple):
            raise TypeError("remote_addr must be a tuple")
        self.local_addr = local_addr
        self.remote_addr = remote_addr
        self.multicast = multicast

        self._main_socket: anyio.abc.UDPSocket | None = None
        self._multicast_socket: anyio.abc.UDPSocket | None = None
        self._local_addr_assigned: tuple[str, int] | None = None
        self._wlock: anyio.Lock = anyio.Lock()

    @staticmethod
    def create_multicast_sock(
        own_ip: str, remote_addr: tuple[str, int]
    ) -> socket.socket:
        """Create a UDP multicast socket bound for receiving."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.setblocking(False)

        sock.setsockopt(
            socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(own_ip)
        )
        sock.setsockopt(
            socket.IPPROTO_IP,
            socket.IP_ADD_MEMBERSHIP,
            socket.inet_aton(remote_addr[0]) + socket.inet_aton(own_ip),
        )
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 2)

        if sys.platform == "win32":
            sock.bind(("", remote_addr[1]))
        elif sys.platform == "darwin":
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
            sock.bind(("", remote_addr[1]))
        else:
            sock.bind((remote_addr[0], remote_addr[1]))

        return sock

    async def connect(self) -> None:
        """Open the UDP socket(s) and start the reader task(s)."""
        if self.multicast:
            raw_sock = UDPTransport.create_multicast_sock(
                self.local_addr[0], self.remote_addr
            )
            self._multicast_socket = await anyio.abc.UDPSocket.from_socket(raw_sock)

        # Plain UDP socket bound to ``local_addr``.
        local_host, local_port = self.local_addr
        if not local_host:
            local_host = "0.0.0.0"
        try:
            self._main_socket = await anyio.create_udp_socket(
                family=socket.AF_INET,
                local_host=local_host,
                local_port=local_port,
                reuse_port=False,
            )
        except OSError as err:
            raise CommunicationError(
                f"Could not bind UDP socket {self.local_addr}: {err}"
            ) from err
        sockname = self._main_socket.extra(anyio.abc.SocketAttribute.local_address)
        if isinstance(sockname, tuple) and len(sockname) >= 2:
            self._local_addr_assigned = (str(sockname[0]), int(sockname[1]))

        self._closed = False
        assert self.xknx.tg is not None
        self.xknx.tg.start_soon(self._reader_task, self._main_socket)
        if self._multicast_socket is not None:
            assert self.xknx.tg is not None
            self.xknx.tg.start_soon(self._reader_task, self._multicast_socket)

    async def _reader_task(self, sock: anyio.abc.UDPSocket) -> None:
        """Receive datagrams on ``sock`` and dispatch them."""
        try:
            while True:
                data, addr = await sock.receive()
                source = (str(addr[0]), int(addr[1]))
                raw_socket_logger.debug("Received from %s: %s", source, data.hex())
                if self.multicast and source == self._local_addr_assigned:
                    raw_socket_logger.debug("Discarded echoed datagram")
                    continue
                if not data:
                    continue
                try:
                    knxipframe, _ = KNXIPFrame.from_knx(data)
                except CouldNotParseKNXIP as couldnotparseknxip:
                    knx_logger.debug(
                        "Unsupported KNXIPFrame from %s:%s: %s in %s",
                        source[0],
                        source[1],
                        couldnotparseknxip.description,
                        data.hex(),
                    )
                    continue
                knx_logger.debug(
                    "Received from %s:%s: %s", source[0], source[1], knxipframe
                )
                self.handle_knxipframe(knxipframe, HPAI(*source))
        except (anyio.EndOfStream, anyio.ClosedResourceError, OSError) as exc:
            logger.debug("UDP read loop ended: %s", exc)

    def handle_knxipframe(self, knxipframe: KNXIPFrame, source: HPAI) -> None:
        """Dispatch a received frame. May be overridden by subclasses (secure)."""
        self._dispatch_frame(knxipframe, source)

    async def send(
        self, knxipframe: KNXIPFrame, addr: tuple[str, int] | None = None
    ) -> None:
        """Send a KNX/IP frame."""
        _addr = addr or self.remote_addr
        knx_logger.debug("Sending to %s:%s: %s", _addr[0], _addr[1], knxipframe)
        sock = self._main_socket
        if sock is None or self._closed:
            raise CommunicationError("Transport not connected")
        if self.multicast and addr is not None:
            logger.warning(
                "Multicast send to specific address is invalid. %s", knxipframe
            )
            _addr = self.remote_addr
        try:
            async with self._wlock:
                await sock.sendto(knxipframe.to_knx(), _addr[0], _addr[1])
        except (anyio.ClosedResourceError, anyio.BrokenResourceError) as err:
            raise CommunicationError(f"UDP send failed: {err}") from err

    def stop(self) -> None:
        """Stop the transport."""
        self._closed = True
        try:
            tg = self.xknx.tg
        except AttributeError:
            tg = None
        for sock in (self._multicast_socket, self._main_socket):
            if sock is None:
                continue
            if tg is not None:
                tg.start_soon(sock.aclose)
        self._multicast_socket = None
        self._main_socket = None

    async def aclose(self) -> None:
        """Asynchronously close the transport."""
        self._closed = True
        for sock in (self._multicast_socket, self._main_socket):
            if sock is None:
                continue
            try:
                await sock.aclose()
            except Exception:
                pass
        self._multicast_socket = None
        self._main_socket = None

    def getsockname(self) -> tuple[str, int]:
        """Return the bound local address."""
        if self._local_addr_assigned is None:
            raise CommunicationError("Transport not connected")
        return self._local_addr_assigned

    def getremote(self) -> str | None:
        """Return a textual representation of the remote endpoint."""
        return f"{self.remote_addr[0]}:{self.remote_addr[1]}"

    @property
    def transport(self) -> object | None:
        """Truthiness mirrors socket-alive state."""
        return None if self._closed or self._main_socket is None else self._main_socket
