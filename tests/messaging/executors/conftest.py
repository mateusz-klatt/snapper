"""Keep executor tests with repository doubles away from the live halt venue check."""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.messaging.executors import base as base_module


@pytest.fixture(autouse=True)
def released_venue_guard(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """Report no stop to every reconciliation cycle.

    The doubles in these modules have no latch to read. The check itself runs
    against a real repository in ``test_executor_live_halt``.

    Args:
        request: Requesting test.
        monkeypatch: Patch helper.
    """
    if request.module.__name__.endswith("test_executor_live_halt"):
        return
    guard = MagicMock(return_value=MagicMock(enforce=AsyncMock()))
    monkeypatch.setattr(base_module, "LiveHaltVenueGuard", guard)
