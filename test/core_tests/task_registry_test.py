"""Unit tests for the task registry.

The previous tests heavily relied on advancing the event loop clock by hand
and on internal attributes like ``_task``/``_background_task`` that no
longer exist after the anyio conversion.  These rewritten tests use short
``anyio.sleep`` delays and the public API only.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, Mock

import anyio
import pytest

from xknx._test import XKNX
from xknx.core import XknxConnectionState
from xknx.core.task_registry import Task


class TestTaskRegistry:
    """Test class for task registry."""

    @pytest.mark.parametrize("target", ["async", "sync"])
    async def test_start_task(self, target: str) -> None:
        """``start_task`` schedules the target and tracks completion."""
        xknx = XKNX()
        mock = AsyncMock() if target == "async" else Mock()

        task = Task(name="test", target=mock)
        xknx.task_registry.start_task(task)

        assert len(xknx.task_registry.tasks) == 1
        assert not task.done()

        await anyio.sleep(0.01)
        assert mock.call_count == 1
        assert task.done()

    async def test_remove_task(self) -> None:
        """Removing a registered task cancels it."""
        xknx = XKNX()
        task = Task(name="test", target=Mock())
        xknx.task_registry.start_task(task)
        xknx.task_registry.remove_task(task)
        assert len(xknx.task_registry.tasks) == 0
        assert task.done()

    async def test_stop(self) -> None:
        """``stop`` cancels all registered tasks."""
        xknx = XKNX()

        async def callback() -> None:
            await anyio.sleep(60)
            raise AssertionError("Task should have been cancelled")

        task = Task(name="test", target=callback)
        xknx.task_registry.start_task(task)
        await anyio.sleep(0)  # let the task enter its sleep
        xknx.task_registry.stop()
        assert len(xknx.task_registry.tasks) == 0
        assert task.done()

    async def test_reconnect_handling(self) -> None:
        """Restart-after-reconnect tasks follow connection state changes."""
        xknx = XKNX()
        xknx.task_registry.start()
        assert len(xknx.connection_manager._connection_state_changed_cbs) == 1
        xknx.connection_manager.connection_state_changed(XknxConnectionState.CONNECTED)

        running = anyio.Event()
        cancelled = anyio.Event()

        async def callback() -> None:
            running.set()
            try:
                await anyio.sleep(60)
            except anyio.get_cancelled_exc_class():
                cancelled.set()
                raise

        task = Task(name="test", target=callback, restart_after_reconnect=True)
        xknx.task_registry.start_task(task)

        with anyio.fail_after(1):
            await running.wait()
        assert not task.done()

        xknx.connection_manager.connection_state_changed(
            XknxConnectionState.DISCONNECTED
        )
        await anyio.sleep(0)
        assert task.done()
        assert cancelled.is_set()

        # reconnect → task restarts
        running = anyio.Event()  # type: ignore[assignment]
        cancelled = anyio.Event()  # type: ignore[assignment]
        xknx.connection_manager.connection_state_changed(XknxConnectionState.CONNECTED)
        with anyio.fail_after(1):
            await running.wait()
        assert not task.done()

        xknx.task_registry.stop()
        await anyio.sleep(0)
        assert task.done()
        assert len(xknx.task_registry.tasks) == 0
        assert len(xknx.connection_manager._connection_state_changed_cbs) == 0

    async def test_wait_before_start(self) -> None:
        """``wait_before_start`` delays the target invocation."""
        xknx = XKNX()
        mock = AsyncMock()
        task = Task(name="test", target=mock, wait_before_start=0.1)
        xknx.task_registry.start_task(task)

        await anyio.sleep(0.02)
        assert mock.call_count == 0
        assert not task.done()

        await anyio.sleep(0.15)
        assert mock.call_count == 1
        assert task.done()

    async def test_wait_for_connection(self) -> None:
        """``wait_for_connection`` blocks until the bus is connected.``"""
        xknx = XKNX()
        mock = Mock()
        task = Task(name="test", target=mock, wait_for_connection=True)
        xknx.task_registry.start_task(task)

        await anyio.sleep(0.01)
        assert mock.call_count == 0
        assert not task.done()

        xknx.connection_manager.connection_state_changed(XknxConnectionState.CONNECTED)
        await anyio.sleep(0.01)
        assert mock.call_count == 1
        assert task.done()

    async def test_repeat_after(self) -> None:
        """``repeat_after`` runs the task in a loop."""
        xknx = XKNX()
        mock = Mock()
        task = Task(name="test", target=mock, repeat_after=0.05)
        xknx.task_registry.start_task(task)

        await anyio.sleep(0.12)
        assert mock.call_count >= 2
        assert not task.done()

        task.cancel()
        await anyio.sleep(0)
        assert task.done()

    async def test_wait_before_start_no_connection_with_restart(self) -> None:
        """Reconnect-aware tasks restart with ``wait_before_start`` again."""
        xknx = XKNX()
        xknx.task_registry.start()
        mock = Mock()

        task = Task(
            name="test",
            target=mock,
            restart_after_reconnect=True,
            wait_before_start=0.1,
            wait_for_connection=True,
        )
        xknx.task_registry.start_task(task)

        await anyio.sleep(0.15)
        assert mock.call_count == 0
        assert task.done()

        xknx.connection_manager.connection_state_changed(XknxConnectionState.CONNECTED)
        await anyio.sleep(0.01)
        assert not task.done()
        assert mock.call_count == 0

        await anyio.sleep(0.15)
        assert mock.call_count == 1
        assert task.done()

    async def test_start_before_register(self) -> None:
        """``Task._start`` raises if the task was not registered first."""
        task = Task(name="test", target=Mock())
        with pytest.raises(RuntimeError, match="Task must be registered before start"):
            task._start()

    async def test_background(self) -> None:
        """Background coroutines run via the XKNX task group."""
        xknx = XKNX()
        ran = anyio.Event()

        async def callback() -> None:
            ran.set()

        xknx.task_registry.background(callback())
        with anyio.fail_after(1):
            await ran.wait()
