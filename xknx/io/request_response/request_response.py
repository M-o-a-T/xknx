"""
Base class for sending a specific type of KNX/IP Packet to a KNX/IP device and wait for the corresponding answer.

Will report if the corresponding answer was not received.
"""

from __future__ import annotations

import logging

import anyio

from xknx.exceptions import CommunicationError
from xknx.io.transport import KNXIPTransport
from xknx.knxip import HPAI, ErrorCode, KNXIPBody, KNXIPBodyResponse, KNXIPFrame
from xknx.util import anyio_timeout

logger = logging.getLogger("xknx.log")


class RequestResponse:
    """Send a KNX/IP request and wait for the matching response.

    Receives via :meth:`KNXIPTransport.filter` rather than via callbacks.
    """

    def __init__(
        self,
        transport: KNXIPTransport,
        awaited_response_class: type[KNXIPBody],
        timeout_in_seconds: float = 1.0,
    ) -> None:
        """Initialize RequestResponse class."""
        self.transport = transport
        self.awaited_response_class: type[KNXIPBody] = awaited_response_class
        self.success = False
        self.timeout_in_seconds = timeout_in_seconds

        self.response_status_code: ErrorCode | None = None

    def create_knxipframe(self) -> KNXIPFrame:
        """Create KNX/IP Frame object to be sent to device."""
        raise NotImplementedError("create_knxipframe has to be implemented")

    async def start(self) -> None:
        """Send the request and wait for the awaited response."""
        try:
            async with self.transport.filter(
                [self.awaited_response_class.SERVICE_TYPE]
            ) as stream:
                await self.send_request()
                try:
                    async with anyio_timeout(self.timeout_in_seconds):
                        async for frame, source in stream:
                            if self._handle_response(frame, source):
                                return
                except TimeoutError:
                    logger.debug(
                        "Error: KNX bus did not respond in time (%s secs) to request of type '%s'",
                        self.timeout_in_seconds,
                        self.__class__.__name__,
                    )
        except CommunicationError as err:
            logger.warning(
                "Sending request of type '%s' failed: %s",
                self.__class__.__name__,
                err,
            )

    async def send_request(self) -> None:
        """Build the knxipframe (in the derived class) and send via the transport."""
        await self.transport.send(self.create_knxipframe())

    def _handle_response(self, knxipframe: KNXIPFrame, source: HPAI) -> bool:
        """Verify and handle a received frame. Return ``True`` once we are done."""
        if not isinstance(knxipframe.body, self.awaited_response_class):
            logger.warning("Could not understand knxipframe")
            return False

        if isinstance(knxipframe.body, KNXIPBodyResponse):
            self.response_status_code = knxipframe.body.status_code
            if knxipframe.body.status_code != ErrorCode.E_NO_ERROR:
                logger.debug(
                    "Error: KNX bus responded to request of type '%s' with error in '%s': %s",
                    self.__class__.__name__,
                    self.awaited_response_class.__name__,
                    knxipframe.body.status_code,
                )
                return True
        self.success = True
        self.on_success_hook(knxipframe)
        return True

    def on_success_hook(self, knxipframe: KNXIPFrame) -> None:
        """Hook for derived classes: do something after a successful response."""
