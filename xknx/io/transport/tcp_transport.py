"""
TCPTransport is an abstraction for handling a KNX/IP connection over TCP.

A reader task continuously reads bytes from the TCP stream, parses them into
``KNXIPFrame`` objects and dispatches them to interested consumers via
:meth:`KNXIPTransport.filter`.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import anyio
import anyio.abc

from ...exceptions import CommunicationError, CouldNotParseKNXIP, IncompleteKNXIPFrame
from ...knxip import HPAI, HostProtocol, KNXIPFrame
from .ip_transport import KNXIPTransport

if TYPE_CHECKING:
    from ...xknx import XKNX

raw_socket_logger = logging.getLogger("xknx.raw_socket")
logger = logging.getLogger("xknx.log")
knx_logger = logging.getLogger("xknx.knx")


class TCPTransport(KNXIPTransport):
    """Class for handling (sending and receiving) TCP packets."""

    __slots__ = ("_local_addr", "_stream", "_wlock", "remote_hpai")

    def __init__(
        self,
        xknx: XKNX,
        remote_addr: tuple[str, int],
    ) -> None:
        """Initialize TCPTransport class."""
        super().__init__(xknx)
        self.remote_addr = remote_addr
        self.remote_hpai = HPAI(*remote_addr, protocol=HostProtocol.IPV4_TCP)
        self._stream: anyio.abc.SocketStream | None = None
        self._local_addr: tuple[str, int] | None = None
        self._wlock: anyio.Lock = anyio.Lock()

    async def connect(self) -> None:
        """Connect the TCP socket and start the reader task."""
        try:
            self._stream = await anyio.connect_tcp(
                remote_host=self.remote_hpai.ip_addr,
                remote_port=self.remote_hpai.port,
            )
        except OSError as err:
            raise CommunicationError(
                f"Could not connect TCP to {self.remote_addr}: {err}"
            ) from err
        sockname = self._stream.extra(anyio.abc.SocketAttribute.local_address)
        if isinstance(sockname, tuple) and len(sockname) >= 2:
            self._local_addr = (str(sockname[0]), int(sockname[1]))
        self._closed = False
        assert self.xknx.tg is not None
        self.xknx.tg.start_soon(self._reader_task)

    async def _reader_task(self) -> None:
        """Read frames from the TCP stream and dispatch them."""
        assert self._stream is not None
        buffer = b""
        try:
            async for chunk in self._stream:
                raw_socket_logger.debug("Received via tcp: %s", chunk.hex())
                buffer += chunk
                while buffer:
                    try:
                        knxipframe, rest = KNXIPFrame.from_knx(buffer)
                    except IncompleteKNXIPFrame:
                        raw_socket_logger.debug(
                            "Incomplete KNX/IP frame. Waiting for rest: %s",
                            buffer.hex(),
                        )
                        break
                    except CouldNotParseKNXIP as couldnotparseknxip:
                        knx_logger.debug(
                            "Unsupported KNXIPFrame from %s: %s in %s",
                            self.remote_hpai,
                            couldnotparseknxip.description,
                            buffer.hex(),
                        )
                        buffer = b""
                        break
                    knx_logger.debug(
                        "Received from %s: %s", self.remote_hpai, knxipframe
                    )
                    self.handle_knxipframe(knxipframe, self.remote_hpai)
                    buffer = rest
        except (anyio.EndOfStream, anyio.ClosedResourceError, OSError) as exc:
            logger.debug("TCP read loop ended: %s", exc)
        finally:
            await self._mark_closed()

    def handle_knxipframe(self, knxipframe: KNXIPFrame, source: HPAI) -> None:
        """Dispatch a received frame. May be overridden by subclasses (secure)."""
        self._dispatch_frame(knxipframe, source)

    async def _mark_closed(self) -> None:
        """Mark the transport as closed and tear down the stream."""
        if self._closed:
            return
        self._closed = True
        if self._stream is not None:
            try:
                await self._stream.aclose()
            except Exception:
                pass

    def stop(self) -> None:
        """Stop the transport. Reader task will exit on stream close."""
        self._closed = True
        stream = self._stream
        if stream is not None:
            try:
                # Schedule a closure: ``aclose`` is async but we want this to
                # be callable from sync contexts. Spawn into the task group if
                # one is available.
                try:
                    tg = self.xknx.tg
                except AttributeError:
                    tg = None
                if tg is not None:
                    tg.start_soon(stream.aclose)
                else:  # pragma: no cover - fallback when no tg is around
                    pass
            except Exception:
                pass

    async def aclose(self) -> None:
        """Asynchronously close the transport."""
        self._closed = True
        if self._stream is not None:
            try:
                await self._stream.aclose()
            except Exception:
                pass

    async def send(
        self, knxipframe: KNXIPFrame, addr: tuple[str, int] | None = None
    ) -> None:
        """Send a KNX/IP frame to the connected peer. ``addr`` is ignored on TCP."""
        knx_logger.debug("Sending to %s: %s", self.remote_hpai, knxipframe)
        stream = self._stream
        if stream is None or self._closed:
            raise CommunicationError("Transport not connected")
        try:
            async with self._wlock:
                await stream.send(knxipframe.to_knx())
        except (anyio.ClosedResourceError, anyio.BrokenResourceError) as err:
            raise CommunicationError(f"TCP send failed: {err}") from err

    def getsockname(self) -> tuple[str, int]:
        """Return the bound local address."""
        if self._local_addr is None:
            raise CommunicationError("Transport not connected")
        return self._local_addr

    def getremote(self) -> str | None:
        """Return a textual representation of the remote endpoint."""
        return f"{self.remote_addr[0]}:{self.remote_addr[1]}"

    @property
    def transport(self) -> object | None:
        """Compatibility shim - truthiness mirrors socket-alive state."""
        return None if self._closed or self._stream is None else self._stream
