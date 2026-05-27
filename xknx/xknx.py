"""XKNX is an Asynchronous Python module for reading and writing KNX/IP packets."""

from __future__ import annotations

import logging
import sys
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path
from typing import TYPE_CHECKING

import anyio

from xknx._queue import _Queue
from xknx.cemi import CEMIHandler
from xknx.core import (
    ConnectionManager,
    GroupAddressDPT,
    TaskRegistry,
    TelegramQueue,
)
from xknx.core.state_updater import StateUpdater, TrackerOptionType
from xknx.devices import Device, Devices
from xknx.io import (
    DEFAULT_MCAST_GRP,
    DEFAULT_MCAST_PORT,
    ConnectionConfig,
    knx_interface_factory,
)
from xknx.management import Management
from xknx.telegram import GroupAddress, GroupAddressType, IndividualAddress, Telegram
from xknx.typing import (
    ConnectionChangeCallbackType,
    DeviceCallbackType,
    TelegramCallbackType,
)

from .__version__ import __version__ as VERSION

if TYPE_CHECKING:
    from typing_extensions import Self

logger = logging.getLogger("xknx.log")


class XKNX:
    """Class for reading and writing KNX/IP packets.

    Use as an asynchronous context manager::

        async with XKNX(...) as xknx:
            ...

    The context manager opens an :mod:`anyio` task group, exposed as
    ``self.tg``, in which all background tasks (telegram queue, state
    updater, transport reader tasks, ...) run.
    """

    __slots__ = (
        "cemi_handler",
        "connection_manager",
        "current_address",
        "devices",
        "group_address_dpt",
        "knxip_interface",
        "management",
        "multicast_group",
        "multicast_port",
        "rate_limit",
        "started",
        "state_updater",
        "task_registry",
        "telegram_queue",
        "telegrams",
        "tg",
        "version",
    )

    #: Task group exposed for the lifetime of the ``async with`` block.
    tg: anyio.abc.TaskGroup

    def __init__(
        self,
        address_format: GroupAddressType = GroupAddressType.LONG,
        telegram_received_cb: TelegramCallbackType | None = None,
        device_updated_cb: DeviceCallbackType[Device] | None = None,
        connection_state_changed_cb: ConnectionChangeCallbackType | None = None,
        rate_limit: int = 0,
        multicast_group: str = DEFAULT_MCAST_GRP,
        multicast_port: int = DEFAULT_MCAST_PORT,
        log_directory: str | None = None,
        state_updater: TrackerOptionType = False,
        connection_config: ConnectionConfig | None = None,
    ) -> None:
        """Initialize XKNX class."""
        self.connection_manager = ConnectionManager()
        self.knxip_interface = knx_interface_factory(
            self, connection_config=connection_config or ConnectionConfig()
        )
        self.management = Management(self)
        self.telegrams: _Queue[Telegram | None] = _Queue()
        self.telegram_queue = TelegramQueue(self)
        self.cemi_handler = CEMIHandler(self)
        self.state_updater = StateUpdater(self, default_tracker_option=state_updater)
        self.task_registry = TaskRegistry(self)
        self.group_address_dpt = GroupAddressDPT()

        self.current_address = IndividualAddress(0)
        self.multicast_group = multicast_group
        self.multicast_port = multicast_port
        self.rate_limit = rate_limit
        self.started = anyio.Event()
        self.devices = Devices(started=self.started)
        self.version = VERSION

        GroupAddress.address_format = address_format  # for global string representation
        if log_directory is not None:
            self.setup_logging(log_directory)

        if telegram_received_cb is not None:
            self.telegram_queue.register_telegram_received_cb(telegram_received_cb)

        if device_updated_cb is not None:
            self.devices.register_device_updated_cb(device_updated_cb)

        if connection_state_changed_cb is not None:
            self.connection_manager.register_connection_state_changed_cb(
                connection_state_changed_cb
            )

    async def __aenter__(self) -> Self:
        """Enter the asynchronous context, start XKNX and return ``self``."""
        await self.start()
        return self

    async def start(self) -> None:
        """Start XKNX outside of an ``async with`` block.

        Tests and simple scripts may prefer this two-step API over the
        ``async with`` form. Call :meth:`stop` to tear everything down.
        """
        self.tg = anyio.create_task_group()
        await self.tg.__aenter__()
        try:
            await self._start()
        except BaseException:
            exc_info = sys.exc_info()
            try:
                await self.tg.__aexit__(*exc_info)
            except BaseExceptionGroup as group:  # noqa: F821
                # Re-raise the originating exception directly rather than as
                # a group so callers can ``except CommunicationError:`` etc.
                _, primary, _ = exc_info
                if primary is not None and self._group_contains(group, primary):
                    raise primary from None
                raise
            finally:
                # Drop the attribute again so the instance is back in its
                # "not running" state.
                try:
                    del self.tg
                except AttributeError:
                    pass
            raise

    @staticmethod
    def _group_contains(
        group: BaseExceptionGroup, exc: BaseException  # noqa: F821
    ) -> bool:
        for sub in group.exceptions:
            if sub is exc:
                return True
            if isinstance(sub, BaseExceptionGroup) and XKNX._group_contains(  # noqa: F821
                sub, exc
            ):
                return True
        return False

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: object,
    ) -> bool | None:
        """Exit the asynchronous context. Stop XKNX."""
        return await self._aexit_or_stop(exc_type, exc, tb)

    async def stop(self) -> None:
        """Stop XKNX outside of an ``async with`` block."""
        await self._aexit_or_stop(None, None, None)

    async def _aexit_or_stop(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: object,
    ) -> bool | None:
        tg = getattr(self, "tg", None)
        if tg is None:
            # ``stop()`` was called before a successful ``start()``.
            return None
        try:
            with anyio.CancelScope(shield=True), anyio.move_on_after(2):
                await self._stop()
        finally:
            tg.cancel_scope.cancel()
            try:
                return await tg.__aexit__(exc_type, exc, tb)
            finally:
                try:
                    del self.tg
                except AttributeError:
                    pass

    async def _start(self) -> None:
        """Start XKNX module. Connect to KNX/IP devices and start state updater."""
        self.task_registry.start()
        logger.info(
            "XKNX v%s starting %s connection to KNX bus.",
            VERSION,
            self.knxip_interface.connection_config.connection_type.name.lower(),
        )
        await self.knxip_interface.start()
        await self.telegram_queue.start()
        self.state_updater.start()
        self.devices.async_start_device_tasks()
        self.started.set()

    async def join(self) -> None:
        """Wait until all telegrams were processed."""
        await self.telegrams.join()

    async def _stop(self) -> None:
        """Stop XKNX module."""
        self.devices.async_remove_device_tasks()
        self.task_registry.stop()
        self.state_updater.stop()
        await self.join()
        await self.telegram_queue.stop()
        await self.knxip_interface.stop()
        self.started = anyio.Event()

    @staticmethod
    def setup_logging(log_directory: str) -> None:
        """Configure logging to file."""
        log_path = Path(log_directory)
        if not log_path.is_dir():
            logger.warning("The provided log directory does not exist.")
            return

        _handler = TimedRotatingFileHandler(
            filename=log_path / "xknx.log",
            when="midnight",
            backupCount=7,
            encoding="utf-8",
        )
        _formatter = logging.Formatter(
            "%(asctime)s | %(name)s | %(levelname)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        _handler.setFormatter(_formatter)
        _handler.setLevel(logging.DEBUG)

        for log_namespace in [
            "xknx.cemi",
            "xknx.log",
            "xknx.knx",
            "xknx.raw_socket",
            "xknx.telegram",
            "xknx.state_updater",
        ]:
            _logger = logging.getLogger(log_namespace)
            _logger.addHandler(_handler)
