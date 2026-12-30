"""Tests for what the futures target keeper needs from Kraken."""

from collections.abc import Collection
from datetime import UTC
from datetime import datetime
from decimal import Decimal

import pytest

from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperVenue
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.types import TradeSideEnum

_NOW = datetime(2026, 1, 5, 17, 0, tzinfo=UTC)
_SCOPE = KeeperScope("019e873c-0000-7000-8000-000000000001", "live", "ETH-USD-PERP")
_ORDER = KeeperOrder(_SCOPE, _NOW.date(), 0, "open", 1)
_SENT = KeeperRecord(_ORDER, SENT, TradeSideEnum.BUY, Decimal("0.01"), _NOW, ends_at=_NOW)


class _SilentVenue:
    """A venue whose readings fail and whose orders get no reply."""

    async def read_position(self, instrument: str) -> KeeperPosition:
        """Fail like a broken reply."""
        raise KeeperVenueError(f"openpositions: no position list for {instrument}")

    async def read_positions(
        self, instruments: Collection[str]
    ) -> dict[str, KeeperPosition | None]:
        """Fail the whole snapshot when its position list is unreadable."""
        raise KeeperVenueError("openpositions: no position list")

    async def read_account(self, instrument: str) -> KeeperAccount:
        """Fail like a broken reply."""
        raise KeeperVenueError(f"accounts: no portfolio value for {instrument}")

    async def read_mark(self, instrument: str) -> tuple[Decimal, datetime] | None:
        """Fail like a broken public ticker reply."""
        raise KeeperVenueError(f"tickers: no mark for {instrument}")

    async def read_fills(self, orders: Collection[KeeperOrder]) -> tuple[KeeperRecord, ...]:
        """Know nothing about any order."""
        return tuple(_SENT for order in orders if order != _ORDER)

    async def send(
        self, record: KeeperRecord, *, send_before: datetime | None = None
    ) -> KeeperAnswer:
        """Lose the reply."""
        return KeeperAnswer(None, f"{NO_REPLY} to {record.event}")


async def test_a_venue_that_knows_nothing_says_so() -> None:
    """An unreadable Kraken is an error or a missing answer, never a flat account.

    Given: A venue that gets no usable reply.
    When: The loop reads both numbers, looks for fills and sends an order.
    Then: Both readings raise, no fill is claimed and the answer has a problem but no record.
    """
    venue: KeeperVenue = _SilentVenue()

    with pytest.raises(KeeperVenueError, match="no position list"):
        await venue.read_position(_SCOPE.instrument)
    with pytest.raises(KeeperVenueError, match="no position list"):
        await venue.read_positions([_SCOPE.instrument])
    with pytest.raises(KeeperVenueError, match="no portfolio value"):
        await venue.read_account(_SCOPE.instrument)
    with pytest.raises(KeeperVenueError, match="no mark"):
        await venue.read_mark(_SCOPE.instrument)
    assert await venue.read_fills([_ORDER]) == ()
    assert await venue.send(_SENT) == KeeperAnswer(None, "no_reply to sent")


def test_an_ordinary_answer_has_no_problem() -> None:
    """The owner hears nothing about an order that went as planned.

    Given: The record of an executed order.
    When: The venue answers with it.
    Then: The answer names no problem.
    """
    executed = KeeperRecord(
        _ORDER, ACCEPTED, TradeSideEnum.BUY, Decimal("0.01"), _NOW, Decimal(2000)
    )

    assert KeeperAnswer(executed).problem is None
