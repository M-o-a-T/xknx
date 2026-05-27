"""
Abstract base for a specific IP transports (TCP or UDP).

Frames received from the wire are dispatched to consumers via the
:meth:`KNXIPTransport.filter` async context manager which yields a memory
object receive stream. This replaces the callback-driven design of the
previous asyncio Protocol/Transport-based implementation.
"""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import anyio
from anyio.streams.memory import (
    MemoryObjectReceiveStream,
    MemoryObjectSendStream,
)

from xknx.exceptions import CommunicationError
from xknx.knxip import HPAI, KNXIPFrame, KNXIPServiceType

if TYPE_CHECKING:
    from xknx.xknx import XKNX

knx_logger = logging.getLogger("xknx.knx")


#: Item produced by :meth:`KNXIPTransport.filter` streams.
FrameItem = tuple[KNXIPFrame, HPAI]


class KNXIPTransport(ABC):
    """Abstract base class for KNX/IP transports.

    Lifecycle:

    * :meth:`connect` opens the underlying socket and spawns a reader task in
      :attr:`xknx.tg <xknx.XKNX.tg>`.
    * :meth:`stop` (synchronous, idempotent) shuts the socket down so the
      reader task can exit. Callers may also ``await aclose()`` for a graceful
      shutdown.

    Receiving frames:

    * ``async with transport.filter([service_types]) as stream:`` yields a
      :class:`~anyio.streams.memory.MemoryObjectReceiveStream` that emits
      ``(frame, source)`` tuples matching the requested service types. Passing
      ``None`` matches every frame.
    """

    __slots__ = (
        "_closed",
        "_filters",
        "local_hpai",
        "remote_addr",
        "xknx",
    )

    local_hpai: HPAI

    def __init__(self, xknx: XKNX) -> None:
        self.xknx = xknx
        self.remote_addr: tuple[str, int]
        self._filters: list[
            tuple[set[KNXIPServiceType] | None, MemoryObjectSendStream[FrameItem]]
        ] = []
        self._closed = False

    # ------------------------------------------------------------------
    # frame dispatch / filtering
    # ------------------------------------------------------------------

    @asynccontextmanager
    async def filter(
        self,
        service_types: Iterable[KNXIPServiceType] | None = None,
        max_buffer_size: int = 32,
    ) -> AsyncIterator[MemoryObjectReceiveStream[FrameItem]]:
        """Yield a receive stream for incoming KNX/IP frames.

        :param service_types: iterable of accepted service types or ``None``
            to receive every dispatched frame.
        :param max_buffer_size: capacity of the underlying memory stream.
        """
        send_stream, receive_stream = anyio.create_memory_object_stream[FrameItem](
            max_buffer_size
        )
        entry: tuple[
            set[KNXIPServiceType] | None, MemoryObjectSendStream[FrameItem]
        ] = (set(service_types) if service_types is not None else None, send_stream)
        self._filters.append(entry)
        try:
            async with receive_stream:
                yield receive_stream
        finally:
            try:
                self._filters.remove(entry)
            except ValueError:
                pass
            send_stream.close()

    def _dispatch_frame(self, knxipframe: KNXIPFrame, source: HPAI) -> None:
        """Push ``knxipframe``/``source`` into all matching filter streams."""
        handled = False
        for service_set, send_stream in list(self._filters):
            if (
                service_set is None
                or knxipframe.header.service_type_ident in service_set
            ):
                try:
                    send_stream.send_nowait((knxipframe, source))
                except anyio.WouldBlock:
                    knx_logger.warning(
                        "Filter buffer full, dropping frame: %s", knxipframe
                    )
                except (anyio.BrokenResourceError, anyio.ClosedResourceError):
                    pass
                handled = True
        if not handled:
            knx_logger.debug(
                "Unhandled: %s from: %s",
                knxipframe.header.service_type_ident,
                source,
            )

    # ------------------------------------------------------------------
    # lifecycle / abstract API
    # ------------------------------------------------------------------

    @abstractmethod
    async def connect(self) -> None:
        """Connect the transport and start its reader task."""

    @abstractmethod
    async def send(
        self, knxipframe: KNXIPFrame, addr: tuple[str, int] | None = None
    ) -> None:
        """Send a KNX/IP frame."""

    @abstractmethod
    def getsockname(self) -> tuple[str, int]:
        """Return the locally-bound socket address."""

    def getremote(self) -> str | None:
        """Return a textual representation of the remote endpoint, if any."""
        try:
            return f"{self.remote_addr[0]}:{self.remote_addr[1]}"
        except AttributeError:
            return None

    def stop(self) -> None:
        """Close the socket synchronously. Idempotent."""
        # subclasses override; keep the base no-op for compatibility.
        self._closed = True

    async def aclose(self) -> None:
        """Asynchronously close the transport."""
        self.stop()

    @property
    def closed(self) -> bool:
        """Return ``True`` once :meth:`stop` was called."""
        return self._closed

    # Compatibility: a couple of call sites use ``transport.transport`` as a
    # truthiness check meaning "is the underlying socket still alive?".
    @property
    def transport(self) -> object | None:  # pragma: no cover - thin shim
        return None if self._closed else self
