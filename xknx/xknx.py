"""XKNX is an Asynchronous Python module for reading and writing KNX/IP packets."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path
from typing import TYPE_CHECKING, Any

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


class _AdHocCancelScope:
    """Drop-in for :class:`anyio.CancelScope` used by :class:`_AdHocTaskGroup`."""

    def __init__(self, tg: _AdHocTaskGroup) -> None:
        self._tg = tg

    def cancel(self) -> None:
        self._tg._cancel_all()  # noqa: SLF001


class _AdHocTaskGroup:
    """Lightweight task group shim used before :meth:`XKNX.__aenter__`.

    Tests frequently instantiate :class:`XKNX` outside an ``async with`` block
    and still expect background tasks (telegram queue, state updater, etc.) to
    run.  This shim provides ``start_soon`` compatible with
    :class:`anyio.abc.TaskGroup` by scheduling tasks directly on the running
    asyncio loop.
    """

    def __init__(self) -> None:
        import asyncio

        self._asyncio = asyncio
        self._tasks: set[asyncio.Task[Any]] = set()
        self.cancel_scope = _AdHocCancelScope(self)

    def start_soon(
        self,
        func: Callable[..., Coroutine[Any, Any, Any] | Awaitable[Any]],
        *args: Any,
        name: str | None = None,
    ) -> None:
        coro = func(*args)
        task = self._asyncio.ensure_future(coro)
        if name is not None:
            try:
                task.set_name(name)
            except AttributeError:  # pragma: no cover - very old asyncio
                pass
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _cancel_all(self) -> None:
        for task in list(self._tasks):
            task.cancel()

    async def __aenter__(self) -> _AdHocTaskGroup:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        self._cancel_all()


class XKNX:
    """Class for reading and writing KNX/IP packets."""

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

    tg: anyio.abc.TaskGroup | _AdHocTaskGroup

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

        # Background tasks scheduled before ``async with self`` runs through
        # this ad-hoc group; tests rely on that.  ``__aenter__`` upgrades it
        # to a real :class:`anyio.abc.TaskGroup`.
        self.tg = _AdHocTaskGroup()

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
        ``async with`` form.  Call :meth:`stop` to tear everything down.
        """
        import sys

        if isinstance(self.tg, _AdHocTaskGroup):
            self.tg._cancel_all()  # noqa: SLF001
        self.tg = anyio.create_task_group()
        await self.tg.__aenter__()
        try:
            await self._start()
        except BaseException:
            exc_info = sys.exc_info()
            try:
                await self.tg.__aexit__(*exc_info)
            except BaseExceptionGroup as group:  # noqa: F821
                # Reraise the originating exception directly rather than as a
                # group: callers expect to ``except CommunicationError:`` and
                # most are not group-aware.
                _, primary, _ = exc_info
                if primary is not None and self._group_contains(group, primary):
                    self.tg = _AdHocTaskGroup()
                    raise primary from None
                self.tg = _AdHocTaskGroup()
                raise
            self.tg = _AdHocTaskGroup()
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
        if isinstance(self.tg, _AdHocTaskGroup):
            # ``stop()`` was called before a successful ``start()``.
            return None
        try:
            with anyio.CancelScope(shield=True), anyio.move_on_after(2):
                await self._stop()
        finally:
            self.tg.cancel_scope.cancel()
            try:
                return await self.tg.__aexit__(exc_type, exc, tb)
            finally:
                # restore a fresh ad-hoc shim so the instance stays usable
                self.tg = _AdHocTaskGroup()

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
