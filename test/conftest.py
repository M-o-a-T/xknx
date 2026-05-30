"""Conftest for XKNX."""

from __future__ import annotations

from collections.abc import Awaitable, Iterator
from dataclasses import dataclass
import os
import shutil
import socket
import subprocess
import sys
import time
from typing import Any, Self
from unittest.mock import AsyncMock, Mock, patch

import anyio
from anyio import get_cancelled_exc_class
import anyio.abc
import pytest

from xknx._test import XKNX


class EventLoopClockAdvancer:
    """
    Advance the event-loop clock to fast-forward sleeps.

    Works under asyncio (monkey-patches loop.time) and under Trio
    (wraps a trio.testing.MockClock).
    """

    __slots__ = ("_base_time", "_loop", "_trio_clock", "offset")

    def __init__(
        self,
        loop: object = None,
        *,
        trio_clock: object = None,
    ) -> None:
        self._trio_clock = trio_clock
        if trio_clock is None:
            # asyncio path
            import asyncio  # local import to avoid pulling asyncio unconditionally

            if loop is None:
                loop = asyncio.get_running_loop()
            self._loop = loop
            self.offset = 0.0
            self._base_time = self._loop.time  # type: ignore[attr-defined]
            # incorporate the offset into loop.time so anyio's clock follows along
            self._loop.time = self._time  # type: ignore[attr-defined,method-assign]
        else:
            # Trio path — clock is controlled via MockClock.jump()
            self._loop = None
            self._base_time = None
            self.offset = 0.0  # unused but keeps slot consistent

    def _time(self) -> float:
        return self._base_time() + self.offset  # type: ignore[no-any-return]

    async def _exhaust_callbacks(self) -> None:
        # ``_ready`` is a private asyncio implementation detail but used by
        # the original implementation as well.
        while getattr(self._loop, "_ready", []):
            await anyio.lowlevel.checkpoint()

    async def __call__(self, seconds: float) -> None:
        try:
            import sniffio
        except ImportError:
            current_lib = "asyncio"
        else:
            current_lib = sniffio.current_async_library()

        if current_lib == "trio":
            from trio._core._run import GLOBAL_RUN_CONTEXT
            import trio.testing

            await trio.testing.wait_all_tasks_blocked()
            if seconds > 0:
                # Access the runner's clock directly to ensure we're using the right one
                runner = GLOBAL_RUN_CONTEXT.runner
                runner.clock.jump(seconds)  # type: ignore[union-attr]
                # Let newly-woken tasks run repeatedly until everything settles
                while True:
                    before_time = runner.clock.current_time()  # type: ignore[union-attr]
                    await trio.testing.wait_all_tasks_blocked(cushion=0.001)
                    after_time = runner.clock.current_time()  # type: ignore[union-attr]
                    # If the clock didn't advance, we've settled
                    if before_time == after_time:
                        break
        else:  # asyncio
            await self._exhaust_callbacks()
            if seconds > 0:
                self.offset += seconds
                await anyio.lowlevel.checkpoint()
                await self._exhaust_callbacks()


@pytest.fixture(scope="module")
def _trio_mock_clock() -> object:
    """Create a module-scoped Trio MockClock for injection into the test runner."""
    import trio.testing

    return trio.testing.MockClock(autojump_threshold=0)


@pytest.fixture
async def time_travel(_trio_mock_clock: object) -> EventLoopClockAdvancer:
    """Fast-forward the event-loop clock (asyncio or Trio)."""
    try:
        import sniffio

        backend = sniffio.current_async_library()
    except (ImportError, sniffio.AsyncLibraryNotFoundError):
        backend = "asyncio"

    if backend == "trio":
        return EventLoopClockAdvancer(trio_clock=_trio_mock_clock)

    import asyncio

    return EventLoopClockAdvancer(asyncio.get_running_loop())


@pytest.fixture
async def xknx() -> XKNX:
    """Return XKNX test instance."""

    async with XKNX() as xknx:
        yield xknx


@pytest.fixture
async def xknx_no_interface() -> XKNX:
    """Return XKNX instance without KNX/IP interface."""

    def knx_ip_interface_mock() -> Mock:
        """Create a xknx knx ip interface mock."""
        mock = Mock()
        mock.start = AsyncMock()
        mock.stop = AsyncMock()
        mock.send_cemi = AsyncMock()
        return mock

    with patch("xknx.xknx.knx_interface_factory", return_value=knx_ip_interface_mock()):
        async with XKNX() as xknx:
            yield xknx


# py3.10 doesn't properly support patch() with wraps and autospec https://github.com/python/cpython/pull/117124
skip_3_10 = pytest.mark.skipif(
    sys.version_info < (3, 11),
    reason="requires Python 3.11 or higher",
)


# ---------------------------------------------------------------------------
# test helpers
# ---------------------------------------------------------------------------


class _PendingTask:
    """
    Handle returned by :func:`spawn` to inspect a spawned task.

    Replaces the asyncio-specific ``task = asyncio.create_task(...)`` pattern
    used in the legacy test suite. Tests typically::

        async with anyio.create_task_group() as tg:
            task = spawn(tg, some_coro(arg1))
            await anyio.sleep(0)
            # inspect what was sent, trigger completion, ...
        # the task group awaits the runner; result/error are populated
        assert task.result == expected
    """

    __slots__ = ("done", "error", "result")

    def __init__(self) -> None:
        self.done = False
        self.error: BaseException | None = None
        self.result: Any = None


def spawn(
    tg: anyio.abc.TaskGroup,
    coro: Awaitable[Any],
    *,
    name: str | None = None,
) -> _PendingTask:
    """
    Run ``coro`` as a background task inside ``tg``; return a handle.

    The handle's ``result``/``error``/``done`` attributes are populated when
    the runner finishes - which the surrounding task group guarantees has
    happened by the time it exits.
    """
    handle = _PendingTask()

    async def _runner() -> None:
        try:
            handle.result = await coro
        except BaseException as exc:
            handle.error = exc
        finally:
            handle.done = True

    tg.start_soon(_runner, name=name)
    return handle


# ---------------------------------------------------------------------------
# knxd integration fixture
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class KnxdEndpoint:
    """Connection information for the ``knxd`` fixture."""

    host: str
    port: int
    individual_address: str
    client_address_range: str


def _free_udp_port() -> int:
    """Return a free UDP port suitable for the EIBnet/IP server."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
def knxd_server(
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[KnxdEndpoint]:
    """
    Spawn a ``knxd`` daemon as a KNXnet/IP tunnelling server.

    The daemon runs with a ``dummy`` backend so no real KNX hardware is
    required. The fixture yields a :class:`KnxdEndpoint` describing where to
    point an XKNX client.

    The fixture is skipped if the ``knxd`` binary is unavailable.
    """
    knxd_path = shutil.which("knxd")
    if knxd_path is None:
        pytest.skip("knxd binary not installed")

    port = _free_udp_port()
    # Use a documented test multicast group so we don't collide with running
    # production knxd instances which typically listen on the default group.
    multicast_group = "224.0.23.13"
    server_address = "1.1.128"
    client_range = "1.1.129:8"

    args = [
        knxd_path,
        "-e",
        server_address,
        "-E",
        client_range,
        "-D",  # discovery
        "-T",  # tunnelling
        "-R",  # routing
        "-S",
        f"{multicast_group}:{port}",
        "-b",
        "dummy:",
    ]

    log_dir = tmp_path_factory.mktemp("knxd")
    log_path = log_dir / "knxd.log"
    with log_path.open("wb") as logfile:
        proc = subprocess.Popen(
            args,
            stdout=logfile,
            stderr=subprocess.STDOUT,
            close_fds=True,
            env={**os.environ, "TZ": "UTC"},
        )
        # Wait for knxd to bind to the requested port.
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
                probe.settimeout(0.05)
                try:
                    probe.bind(("127.0.0.1", port))
                    bound = True
                except OSError:
                    bound = False
            if not bound:
                break
            if proc.poll() is not None:
                logfile.flush()
                pytest.fail(
                    f"knxd exited before binding (rc={proc.returncode}); see {log_path}"
                )
            time.sleep(0.05)
        else:
            proc.terminate()
            proc.wait(timeout=2)
            pytest.fail(f"knxd did not start listening on {port}; see {log_path}")

        try:
            yield KnxdEndpoint(
                host="127.0.0.1",
                port=port,
                individual_address=server_address,
                client_address_range=client_range,
            )
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=2)


class _Ungroup:
    """
    A sync+async context manager that unwraps single-element
    exception groups.
    """

    def __call__(self) -> Self:
        """Singleton. Returns itself."""
        return self

    @staticmethod
    def one(e: BaseException) -> BaseException:
        """Convert the exceptiongroup @e to a single exception"""
        if not isinstance(e, BaseExceptionGroup):
            return e

        try:
            Cancel = get_cancelled_exc_class()
        except Exception:  # no need to be more selective
            pass
        else:
            c, e_split = e.split(Cancel)
            if e_split is not None:
                e = e_split
            elif c is not None:
                e = c

        while isinstance(e, BaseExceptionGroup):
            if len(e.exceptions) != 1:
                break
            e = e.exceptions[0]
        return e

    def __enter__(self) -> Self:
        return self

    async def __aenter__(self) -> Self:
        return self

    def __exit__(
        self,
        c: type[BaseException] | None,
        e: BaseException | None,
        t: object,
    ) -> None:
        if e is None:
            return
        if "MOAT_TB" in os.environ:
            return
        e = self.one(e)
        raise e from None

    async def __aexit__(
        self,
        c: type[BaseException] | None,
        e: BaseException | None,
        t: object,
    ) -> None:
        return self.__exit__(c, e, t)


ungroup: _Ungroup = _Ungroup()
