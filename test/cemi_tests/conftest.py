"""Sub-conftest: inject Trio MockClock for time_travel tests."""

import pytest


@pytest.fixture(scope="module", params=["asyncio", "trio"])
def anyio_backend(request: pytest.FixtureRequest, _trio_mock_clock: object) -> object:
    """Override anyio_backend to inject MockClock into the Trio runner."""
    if request.param == "trio":
        return ("trio", {"clock": _trio_mock_clock})
    return request.param
