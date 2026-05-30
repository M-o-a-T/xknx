"""XKNX is an Asynchronous Python module for reading and writing KNX/IP packets."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
import logging
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path
from typing import TYPE_CHECKING

import anyio

from .__version__ import __version__ as VERSION
from ._queue import _Queue
from .cemi import CEMIHandler
from .core import (
    ConnectionManager,
    GroupAddressDPT,
    TaskRegistry,
    TelegramQueue,
)
from .core.state_updater import StateUpdater, TrackerOptionType
from .devices import Device, Devices
from .io import (
    DEFAULT_MCAST_GRP,
    DEFAULT_MCAST_PORT,
    ConnectionConfig,
    knx_interface_factory,
)
from .management import Management
from .telegram import GroupAddress, GroupAddressType, IndividualAddress, Telegram
from .typing import (
    ConnectionChangeCallbackType,
    DeviceCallbackType,
    TelegramCallbackType,
)

if TYPE_CHECKING:
    from typing import Self

logger = logging.getLogger("xknx.log")


class XKNX(anyio.AsyncContextManagerMixin):
    """
    Class for reading and writing KNX/IP packets.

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
    tg: anyio.abc.TaskGroup | None  # type: ignore[name-defined]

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

    @asynccontextmanager
    async def __asynccontextmanager__(self) -> AsyncGenerator[Self]:
        """Run XKNX from context manager."""
        async with anyio.create_task_group() as self.tg:
            try:
                await self._start()
                try:
                    yield self
                except Exception as exc:
                    import traceback

                    traceback.print_exception(exc)
                    raise
                self.tg.cancel_scope.cancel()
            finally:
                with anyio.move_on_after(2, shield=True):
                    await self._stop()
                self.tg = None

    @staticmethod
    def _group_contains(
        group: BaseExceptionGroup,
        exc: BaseException,
    ) -> bool:
        for sub in group.exceptions:
            if sub is exc:
                return True
            if isinstance(sub, BaseExceptionGroup) and XKNX._group_contains(sub, exc):
                return True
        return False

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

    async def stop(self) -> None:
        """Stop XKNX module."""
        assert self.tg is not None
        self.tg.cancel_scope.cancel()

    async def _stop(self) -> None:
        """Stop XKNX module."""
        self.devices.async_remove_device_tasks()
        self.task_registry.stop()
        self.state_updater.stop()
        await self.join()
        await self.telegram_queue.stop()
        await self.knxip_interface.stop()
        self.started = anyio.Event()
        assert self.tg is not None
        self.tg.cancel_scope.cancel()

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
