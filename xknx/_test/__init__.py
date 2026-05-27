"""Test-only utilities for :mod:`xknx`.

This package is for use by the xknx test suite (and third-party test code
that wants to mimic its style). It is **not** part of the public API and
may change without notice.

Production users of xknx should always use the :class:`XKNX` context manager
form (``async with XKNX(...) as xknx:``) which sets up a real anyio task
group. Tests that need to drive lower-level code without entering the
context can import :class:`XKNX` from here instead, which sets up an
ad-hoc task-group shim that schedules tasks directly on the running
asyncio event loop.
"""

from __future__ import annotations

from ._adhoc import AdHocCancelScope, AdHocTaskGroup
from ._xknx import XKNX

__all__ = ["AdHocCancelScope", "AdHocTaskGroup", "XKNX"]
