"""
This module contains an awaitable value.
"""

from __future__ import annotations

from concurrent.futures import CancelledError
from typing import TYPE_CHECKING, Any, TypeVar

import anyio
import attr
import outcome

if TYPE_CHECKING:
    from anyio.abc import CancelScope

__all__ = ["ValueEvent"]

T = TypeVar("T")


@attr.s
class _Future:
    """
    Something anyio-compatible that looks like a Future.

    Note that the value can only be read once.
    """

    event: anyio.Event = attr.ib(factory=anyio.Event, init=False)
    value: outcome.Value[Any] | outcome.Error | None = attr.ib(default=None, init=False)
    scope: CancelScope | None = attr.ib(default=None, init=True)

    def set(self, value: Any) -> None:
        """Set the result to return this value, and wake any waiting task."""
        self.value = outcome.Value(value)  # support for attrs
        self.event.set()

    set_result = set

    def set_error(self, exc: Exception) -> None:
        """Set the result to raise this exceptio, and wake any waiting task."""
        self.value = outcome.Error(exc)  # support for attrs
        self.event.set()

    set_exception = set_error

    def is_set(self) -> bool:
        """Check whether the event has occurred."""
        return self.value is not None

    done = is_set

    def cancel(self) -> None:
        """
        Send a cancelation to the recipient.

        TODO: Trio can't do that cleanly.
        """
        if self.scope is not None:
            self.scope.cancel()
        self.set_error(CancelledError())

    async def wait(self) -> None:
        """
        Block until the value is set.

        If it's already set, then this method returns immediately.

        The value is not (yet) read; if it's an error, it will not be raised from here.
        """
        await self.event.wait()

    async def get(self) -> Any:
        """
        Block until the value is set, then return it.

        If it's already set, then this method returns immediately.

        The value can only be read once.
        """
        await self.event.wait()
        return self.value.unwrap()  # ty:ignore[unresolved-attribute]  # value is set after wait

    @property
    def __await__(self):
        return self.get().__await__
