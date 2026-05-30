"""Manages global tasks."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Coroutine
import inspect
import logging
from typing import TYPE_CHECKING, Any

import anyio

from ..core import XknxConnectionState

AsyncCallbackType = Callable[[], Coroutine[Any, Any, None]]

if TYPE_CHECKING:
    from .. import XKNX

logger = logging.getLogger("xknx.log")


class Task:
    """Handles a long-running task that is restartable across reconnects."""

    __slots__ = (
        "_scope",
        "name",
        "repeat_after",
        "restart_after_reconnect",
        "target",
        "wait_before_start",
        "wait_for_connection",
        "xknx",
    )

    def __init__(
        self,
        name: str,
        target: AsyncCallbackType | Callable[[], None],
        *,
        restart_after_reconnect: bool = False,
        wait_before_start: float = 0,
        wait_for_connection: bool = False,
        repeat_after: float | None = None,
    ) -> None:
        """Initialize a Task. See class docstring for parameter semantics."""
        self.xknx: XKNX | None = None  # used as flag for registration in TaskRegistry
        self.name = name
        self.target = target
        self.restart_after_reconnect = restart_after_reconnect
        self.wait_before_start = wait_before_start
        self.wait_for_connection = wait_for_connection
        self.repeat_after = repeat_after
        self._scope: anyio.CancelScope | None = None

    def _start(self) -> None:
        """Start a task. Shall be called by TaskRegistry.start_task()."""
        if self.xknx is None:
            raise RuntimeError("Task must be registered before start().")
        assert self.xknx.tg is not None
        # Create the cancel scope synchronously so ``done()`` reflects the
        # ``started`` state even before the scheduled coroutine has actually
        # been entered.
        scope = anyio.CancelScope()
        self._scope = scope
        self.xknx.tg.start_soon(self._run, scope, name=self.name)

    async def _run(self, scope: anyio.CancelScope) -> None:
        """Run the task body inside the cancel scope created by ``_start``."""
        if scope.cancel_called:
            # ``cancel()`` was called before we got to run; clear _scope if it
            # still points to this (now-abandoned) scope so done() reflects reality
            if self._scope is scope:
                self._scope = None
            return
        try:
            with scope:
                await self._start_internal()
        finally:
            if self._scope is scope:
                self._scope = None

    async def _start_internal(self) -> None:
        """Drive the task body. Handles wait/connect/repeat logic."""
        while True:
            if self.wait_before_start:
                await anyio.sleep(self.wait_before_start)
            if self.wait_for_connection:
                assert self.xknx is not None
                if not self.xknx.connection_manager.connected.is_set():
                    if self.restart_after_reconnect:
                        # ``reconnected()`` restarts the task when the
                        # connection is reestablished, which will trigger
                        # ``wait_before_start`` again.
                        return
                    await self.xknx.connection_manager.connected.wait()

            job = self.target()
            if inspect.isawaitable(job):
                await job

            if self.repeat_after is None:
                break
            await anyio.sleep(self.repeat_after)

    def cancel(self) -> None:
        """Cancel a task."""
        scope = self._scope
        if scope is not None:
            self._scope = None
            scope.cancel()

    def restart(self) -> None:
        """Restart a task."""
        self.cancel()
        self._start()

    def done(self) -> bool:
        """Return if task is finished."""
        return self._scope is None

    def connection_lost(self) -> None:
        """Cancel a task if connection was lost and the task is reconnect-aware."""
        if self.restart_after_reconnect and self._scope is not None:
            logger.debug("Stopping task %s because of connection loss.", self.name)
            self.cancel()

    def reconnected(self) -> None:
        """Restart when reconnected to bus."""
        if self.restart_after_reconnect:
            logger.debug(
                "Restarting task %s as the connection to the bus was reestablished.",
                self.name,
            )
            self.restart()


class TaskRegistry:
    """Manages async tasks in XKNX."""

    __slots__ = ("tasks", "xknx")

    def __init__(self, xknx: XKNX) -> None:
        """Initialize TaskRegistry class."""
        self.xknx = xknx
        self.tasks: set[Task] = set()

    def start_task(self, task: Task) -> None:
        """Register a task and start it. If it is already running, it will be restarted."""
        self.remove_task(task)
        _task = task
        # set xknx to flag registration and allow starting the task
        _task.xknx = self.xknx
        self.tasks.add(_task)
        # ruff: noqa: SLF001
        _task._start()  # pylint: disable=protected-access

    def remove_task(self, task: Task) -> None:
        """Cancel and unregister task."""
        if task in self.tasks:
            task.cancel()
            task.xknx = None  # reset xknx to flag unregistration
            self.tasks.remove(task)

    def start(self) -> None:
        """Start task registry."""
        self.xknx.connection_manager.register_connection_state_changed_cb(
            self.connection_state_changed_cb
        )

    def stop(self) -> None:
        """Stop task registry and cancel all tasks."""
        self.xknx.connection_manager.unregister_connection_state_changed_cb(
            self.connection_state_changed_cb
        )

        for task in self.tasks:
            task.cancel()
        self.tasks = set()

    def connection_state_changed_cb(self, state: XknxConnectionState) -> None:
        """Handle connection state changes."""
        for task in self.tasks:
            if state == XknxConnectionState.CONNECTED:
                task.reconnected()
            else:
                task.connection_lost()

    def background(
        self, async_func: Coroutine[Any, Any, None] | Awaitable[None]
    ) -> None:
        """Run an awaitable in the background, owned by the XKNX task group."""
        assert self.xknx.tg is not None

        async def _runner() -> None:
            await async_func

        self.xknx.tg.start_soon(_runner)
