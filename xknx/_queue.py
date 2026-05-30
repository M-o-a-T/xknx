"""
An anyio-based queue with a ``task_done()``/``join()`` interface.

Roughly mirrors :class:`asyncio.Queue` so existing call sites need minimal changes.
"""

from __future__ import annotations

from types import GenericAlias
from typing import Generic, TypeVar

import anyio

__all__ = (
    "QueueEmpty",
    "QueueFull",
    "QueueShutDown",
    "_Queue",
)


class QueueEmpty(Exception):
    """Raised when ``get_nowait()`` is called on an empty queue."""


class QueueFull(Exception):
    """Raised when ``put_nowait()`` is called on a full queue."""


class QueueShutDown(Exception):
    """Raised when putting on to or getting from a shut-down queue."""


T = TypeVar("T")


class _Queue(Generic[T]):
    """A bounded FIFO queue mirroring :class:`asyncio.Queue`."""

    def __init__(self, maxsize: int = 0) -> None:
        # anyio memory-object streams require a non-negative size; map ``0``
        # (unbounded in asyncio) to an effectively infinite buffer.
        self._w, self._r = anyio.create_memory_object_stream[T](
            maxsize if maxsize > 0 else float("inf")
        )

        self._unfinished_tasks = 0
        self._finished = anyio.Event()
        self._finished.set()

    __class_getitem__ = classmethod(GenericAlias)

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {id(self):#x}>"

    def __str__(self) -> str:
        return f"<{type(self).__name__}>"

    def qsize(self) -> int:
        """Return the number of items in the queue."""
        return self._r.statistics().current_buffer_used

    @property
    def maxsize(self) -> float:
        """Number of items allowed in the queue."""
        return self._r.statistics().max_buffer_size

    def empty(self) -> bool:
        """Return ``True`` if the queue is empty."""
        return self._r.statistics().current_buffer_used == 0

    def full(self) -> bool:
        """Return ``True`` if the queue is full."""
        s = self._r.statistics()
        return s.current_buffer_used >= s.max_buffer_size

    def _account_put(self) -> None:
        if self._unfinished_tasks == 0:
            self._finished = anyio.Event()
        self._unfinished_tasks += 1

    async def put(self, item: T) -> None:
        """Put an item into the queue, blocking if necessary."""
        try:
            await self._w.send(item)
        except (anyio.BrokenResourceError, anyio.ClosedResourceError):
            raise QueueShutDown from None
        self._account_put()

    def put_nowait(self, item: T) -> None:
        """Put an item into the queue without blocking."""
        try:
            self._w.send_nowait(item)
        except (anyio.BrokenResourceError, anyio.ClosedResourceError):
            raise QueueShutDown from None
        except anyio.WouldBlock:
            raise QueueFull from None
        self._account_put()

    async def get(self) -> T:
        """Remove and return an item from the queue, blocking if necessary."""
        try:
            return await self._r.receive()
        except (anyio.EndOfStream, anyio.ClosedResourceError):
            raise QueueShutDown from None

    def get_nowait(self) -> T:
        """Remove and return an item from the queue without blocking."""
        try:
            return self._r.receive_nowait()
        except (anyio.EndOfStream, anyio.ClosedResourceError):
            raise QueueShutDown from None
        except anyio.WouldBlock:
            raise QueueEmpty from None

    def task_done(self) -> None:
        """Indicate that a formerly enqueued task is complete."""
        if self._unfinished_tasks <= 0:
            raise ValueError("task_done() called too many times")
        self._unfinished_tasks -= 1
        if self._unfinished_tasks == 0:
            self._finished.set()

    async def join(self) -> None:
        """Block until all items in the queue have been processed."""
        await self._finished.wait()

    def shutdown(self, immediate: bool = False) -> None:
        """Shut the queue down."""
        self._w.close()
        if immediate:
            self._r.close()
            if self._unfinished_tasks > 0:
                self._unfinished_tasks = 0
                self._finished.set()
