"""Conftest for XKNX."""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import time
from collections.abc import Awaitable, Iterator
from dataclasses import dataclass
from typing import Any
from unittest.mock import AsyncMock, Mock, patch

import anyio
import anyio.abc
import pytest

from xknx import XKNX


@pytest.fixture
def anyio_backend() -> str:
    """Run async tests on asyncio.

    xknx still has hard dependencies on the running event loop being asyncio
    (e.g. ``anyio.create_udp_socket`` works on top of asyncio sockets).
    """
    return "asyncio"


class EventLoopClockAdvancer:
    """Advance the asyncio event loop's monotonic clock to fast-forward sleeps.

    Adapted from the original asyncio-based implementation; works because the
    anyio asyncio backend ultimately uses ``loop.time()`` for its deadlines.
    """

    __slots__ = ("_base_time", "loop", "offset")

    def __init__(self, loop: object) -> None:
        import asyncio  # local import to avoid pulling asyncio in unconditionally

        if loop is None:
            loop = asyncio.get_running_loop()
        self.loop = loop
        self.offset = 0.0
        self._base_time = loop.time  # type: ignore[attr-defined]
        # incorporate the offset into loop.time so anyio's clock follows along
        self.loop.time = self.time  # type: ignore[attr-defined,method-assign]

    def time(self) -> float:
        return self._base_time() + self.offset  # type: ignore[no-any-return]

    async def _exhaust_callbacks(self) -> None:
        # ``_ready`` is a private asyncio implementation detail but used by
        # the original implementation as well.
        while getattr(self.loop, "_ready", []):  # noqa: ASYNC110
            await anyio.sleep(0)

    async def __call__(self, seconds: float) -> None:
        await self._exhaust_callbacks()
        if seconds > 0:
            self.offset += seconds
            await anyio.sleep(0)
            await self._exhaust_callbacks()


@pytest.fixture
async def time_travel() -> EventLoopClockAdvancer:
    """Fast-forward the asyncio event loop clock."""
    import asyncio

    return EventLoopClockAdvancer(asyncio.get_running_loop())


@pytest.fixture
def xknx_no_interface() -> XKNX:
    """Return XKNX instance without KNX/IP interface."""

    def knx_ip_interface_mock() -> Mock:
        """Create a xknx knx ip interface mock."""
        mock = Mock()
        mock.start = AsyncMock()
        mock.stop = AsyncMock()
        mock.send_cemi = AsyncMock()
        return mock

    with patch("xknx.xknx.knx_interface_factory", return_value=knx_ip_interface_mock()):
        return XKNX()


# py3.10 doesn't properly support patch() with wraps and autospec https://github.com/python/cpython/pull/117124
skip_3_10 = pytest.mark.skipif(
    sys.version_info < (3, 11),
    reason="requires Python 3.11 or higher",
)


# ---------------------------------------------------------------------------
# test helpers
# ---------------------------------------------------------------------------


class _PendingTask:
    """Handle returned by :func:`spawn` to inspect a spawned task.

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
    """Run ``coro`` as a background task inside ``tg``; return a handle.

    The handle's ``result``/``error``/``done`` attributes are populated when
    the runner finishes - which the surrounding task group guarantees has
    happened by the time it exits.
    """
    handle = _PendingTask()

    async def _runner() -> None:
        try:
            handle.result = await coro
        except BaseException as exc:  # noqa: BLE001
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
    """Spawn a ``knxd`` daemon as a KNXnet/IP tunnelling server.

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
        proc = subprocess.Popen(  # noqa: S603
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
                    f"knxd exited before binding (rc={proc.returncode}); "
                    f"see {log_path}"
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
