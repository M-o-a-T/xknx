"""
Ad-hoc task-group / cancel-scope shims for test code.

These mimic the relevant parts of :class:`anyio.abc.TaskGroup` and
:class:`anyio.CancelScope` while operating directly on the running
``asyncio`` event loop. They are **not** structured-concurrency primitives:
unhandled exceptions from spawned tasks are logged, not propagated.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Coroutine
import logging
from typing import Any

logger = logging.getLogger("xknx.log")


class AdHocCancelScope:
    """Drop-in for :class:`anyio.CancelScope` used by :class:`AdHocTaskGroup`."""

    __slots__ = ("_tg",)

    def __init__(self, tg: AdHocTaskGroup) -> None:
        self._tg = tg

    def cancel(self) -> None:
        self._tg._cancel_all()  # noqa: SLF001


class AdHocTaskGroup:
    """
    Lightweight task-group shim usable outside an ``async with`` block.

    Tests frequently instantiate :class:`xknx._test.XKNX` synchronously and
    expect background tasks (telegram queue, state updater, etc.) to still
    run. This shim provides a ``start_soon`` interface compatible with
    :class:`anyio.abc.TaskGroup` by scheduling tasks via
    :func:`asyncio.ensure_future`.

    Unlike a real task group, spawned tasks are not awaited on exit and
    exceptions raised inside them are not propagated to the caller. The
    shim is therefore only suitable for tests where the production code's
    expected behaviour is to be driven from outside.
    """

    __slots__ = ("_tasks", "cancel_scope")

    def __init__(self) -> None:
        self._tasks: set[asyncio.Task[Any]] = set()
        self.cancel_scope = AdHocCancelScope(self)

    def start_soon(
        self,
        func: Callable[..., Coroutine[Any, Any, Any] | Awaitable[Any]],
        *args: Any,
        name: str | None = None,
    ) -> None:
        coro = func(*args)
        task = asyncio.ensure_future(coro)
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

    async def __aenter__(self) -> AdHocTaskGroup:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        self._cancel_all()
