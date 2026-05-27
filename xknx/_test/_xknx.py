"""Test-only :class:`XKNX` subclass with an ad-hoc task group.

Use this in tests that need to interact with an :class:`xknx.XKNX` instance
*without* entering the ``async with`` context. The subclass installs an
:class:`AdHocTaskGroup` on construction so calls like
``xknx.tg.start_soon(...)`` work immediately.

Tests that exercise the full lifecycle (e.g. against a real ``knxd``
daemon) should use the regular :class:`xknx.XKNX` class instead - that
class is structured-concurrency-safe and runs on both ``asyncio`` and
``trio``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from xknx.xknx import XKNX as _XKNX

from ._adhoc import AdHocTaskGroup

if TYPE_CHECKING:
    from typing_extensions import Self

__all__ = ["XKNX"]


class XKNX(_XKNX):
    """:class:`xknx.XKNX` variant with an ad-hoc task group preinstalled.

    The shim is installed in :meth:`__init__` and after :meth:`stop` so
    ``xknx.tg.start_soon(...)`` calls work in both pre-start and
    post-stop test code. :meth:`start` upgrades it to a real anyio task
    group for the duration of the run.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.tg = AdHocTaskGroup()

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def start(self) -> None:
        """Start XKNX, replacing the ad-hoc shim with a real task group."""
        shim = getattr(self, "tg", None)
        if isinstance(shim, AdHocTaskGroup):
            shim._cancel_all()  # noqa: SLF001
            del self.tg
        await super().start()

    async def stop(self) -> None:
        """Stop XKNX, then reinstall the ad-hoc shim for further use."""
        try:
            await super().stop()
        finally:
            self.tg = AdHocTaskGroup()
