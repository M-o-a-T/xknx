"""Helper functions for XKNX."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import anyio


@asynccontextmanager
async def anyio_timeout(delay: float | None) -> AsyncIterator[anyio.CancelScope]:
    """Async context manager that raises ``TimeoutError`` after ``delay`` seconds.

    A thin async wrapper around :func:`anyio.fail_after`.
    """
    with anyio.fail_after(delay) as scope:
        yield scope


# Backwards-compatible alias used while the asyncio→anyio migration is in progress.
asyncio_timeout = anyio_timeout


__all__ = ["anyio_timeout", "asyncio_timeout"]
