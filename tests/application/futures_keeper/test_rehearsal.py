"""Verify the played Kraken of the mode ``dry_run``."""

from collections.abc import Callable
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from snapper.application.futures_keeper.rehearsal import REHEARSAL_EQUITY_USD
from snapper.application.futures_keeper.rehearsal import RehearsalVenue
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperPurpose
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.types import TradeSideEnum
from tests.application.futures_keeper.fakes import BTC
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import MIDNIGHT
from tests.application.futures_keeper.fakes import NOTHING
from tests.application.futures_keeper.fakes import PRICE
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import scope_of

NOW = at("9:03")


@pytest.fixture
def kraken() -> FakeKraken:
    """Provide a real Kraken that holds positions the rehearsal has nothing to do with."""
    real = FakeKraken(FakeTables(), FakeClock(NOW))
    real.sizes = {ETH: Decimal(7), BTC: Decimal(-7)}
    return real


def _held(size: str) -> Callable[[str], Decimal]:
    """Return a function that shows a played position in ETH and none in BTC."""
    return lambda instrument: Decimal(size) if instrument == ETH else NOTHING


def _order(purpose: KeeperPurpose, side: TradeSideEnum) -> KeeperRecord:
    """Return the record of an order over one lot, sent a moment ago."""
    order = KeeperOrder(scope_of(mode="dry_run"), MIDNIGHT.date(), 0, purpose, 1)
    ends_at = at("15:00") if purpose == "open" else None
    return KeeperRecord(order, SENT, side, LOT, at("9:02"), reason="a test", ends_at=ends_at)


async def test_only_position_and_account_are_played(kraken: FakeKraken) -> None:
    """Rehearse with the real clocks and the real price.

    Given: A real account with positions, and a played short position.
    When: Position, account and fills are read.
    Then: Times and price are Kraken's. Position, open orders and equity are played, and
        nobody asks Kraken for fills of orders that it has never seen.
    """
    venue = RehearsalVenue(kraken, _held("-0.015"))
    assert await venue.read_position(ETH) == KeeperPosition(
        Decimal("-0.015"), NOW, NOW, 1, mark_price=PRICE, mark_at=NOW
    )
    assert await venue.read_position(BTC) == KeeperPosition(
        NOTHING, NOW, NOW, 1, mark_price=PRICE, mark_at=NOW
    )
    account = KeeperAccount(NOW, 0, REHEARSAL_EQUITY_USD, PRICE, NOW, mark_price=PRICE, mark_at=NOW)
    assert await venue.read_account(ETH) == account
    assert await venue.read_fills([_order("open", TradeSideEnum.BUY).order]) == ()
    assert kraken.asked == []


async def test_rehearsal_reuses_one_snapshot_and_preserves_partial_failure(
    kraken: FakeKraken, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Substitute a played size only on positions the real snapshot proved readable.

    Given: A batch with readable ETH and unreadable BTC,
    When: The rehearsal reads both positions,
    Then: It preserves the mark and clocks, plays ETH's size and leaves BTC unreadable.
    """
    snapshot = {
        ETH: KeeperPosition(Decimal(7), NOW, NOW, 1, mark_price=PRICE, mark_at=NOW),
        BTC: None,
    }
    batch = AsyncMock(return_value=snapshot)
    monkeypatch.setattr(kraken, "read_positions", batch)
    venue = RehearsalVenue(kraken, _held("-0.015"))

    assert await venue.read_positions((BTC, ETH)) == {
        ETH: KeeperPosition(Decimal("-0.015"), NOW, NOW, 1, mark_price=PRICE, mark_at=NOW),
        BTC: None,
    }
    batch.assert_awaited_once_with((BTC, ETH))


async def test_rehearsal_reuses_public_marks(kraken: FakeKraken) -> None:
    """Value played positions with the observed marks of the same contracts.

    Given: A real mark on ETH and no real mark on BTC.
    When: The rehearsal reads both marks.
    Then: The observed ETH mark and clock pass through, and BTC remains unavailable.
    """
    mark = Decimal("1605.5")
    kraken.marks = {ETH: mark, BTC: None}
    venue = RehearsalVenue(kraken, _held("-0.015"))

    assert await venue.read_mark(ETH) == (mark, NOW)
    assert await venue.read_mark(BTC) is None
    assert kraken.marks_read == 2
    assert kraken.accounts_read == 0


@pytest.mark.parametrize("method", ["read_position", "read_account", "read_mark"])
async def test_missing_reply_is_not_played_over(kraken: FakeKraken, method: str) -> None:
    """Notice in the rehearsal what would go wrong with real orders.

    Given: A Kraken that doesn't answer one of the questions.
    When: The rehearsal asks it.
    Then: The error comes through.
    """
    kraken.failures.add(method)
    venue = RehearsalVenue(kraken, _held("0"))
    with pytest.raises(KeeperVenueError):
        await getattr(venue, method)(ETH)


@pytest.mark.parametrize("side", list(TradeSideEnum))
async def test_opening_order_is_executed_at_the_last_price(
    kraken: FakeKraken, side: TradeSideEnum
) -> None:
    """Answer a played order at once, without sending anything.

    Given: An opening order in the rehearsal.
    When: It is sent.
    Then: The whole size is executed at Kraken's last price, at the time of that reading. The
        answer has neither the end nor the reason of the order. Kraken got no order.
    """
    sent = _order("open", side)
    answer = await RehearsalVenue(kraken, _held("0")).send(sent)
    assert answer == KeeperAnswer(KeeperRecord(sent.order, ACCEPTED, side, LOT, NOW, PRICE))
    assert kraken.sent == []


@pytest.mark.parametrize(
    ("held", "event", "size"),
    [
        ("0.015", ACCEPTED, "0.015"),
        ("-0.015", ACCEPTED, "0.015"),
        ("0.040", ACCEPTED, "0.015"),
        ("-0.004", ACCEPTED, "0.004"),
        ("0", EMPTY, "0"),
    ],
)
async def test_closing_order_only_reduces(
    kraken: FakeKraken, held: str, event: str, size: str
) -> None:
    """Close at most what is held, as a real order that may only reduce.

    Given: A played position as large as the order, larger, smaller, or none.
    When: A closing order is sent.
    Then: It executes the smaller of both sizes, or finds nothing.
    """
    side = TradeSideEnum.BUY if held.startswith("-") else TradeSideEnum.SELL
    sent = _order("close", side)
    answer = await RehearsalVenue(kraken, _held(held)).send(sent)
    assert answer == KeeperAnswer(KeeperRecord(sent.order, event, side, Decimal(size), NOW, PRICE))


@pytest.mark.parametrize(("elapsed", "event"), [(0, ACCEPTED), (1, EXPIRED)])
async def test_rehearsal_checks_loss_close_deadline(
    kraken: FakeKraken, elapsed: int, event: str
) -> None:
    """Apply the loss-close bound to the time of the played execution.

    Given: A played long position and a closing order with an ownership deadline.
    When: Its execution would occur on or after that deadline.
    Then: Only the execution on time can reduce the played position.
    """
    venue = RehearsalVenue(kraken, _held("0.015"))
    order = _order("close", TradeSideEnum.SELL)

    answer = await venue.send(order, send_before=NOW - timedelta(seconds=elapsed))

    assert answer.record is not None
    assert answer.record.event == event
    assert answer.record.size == (LOT if event == ACCEPTED else NOTHING)
    assert kraken.sent == []


@pytest.mark.parametrize("purpose", ["open", "close"])
async def test_order_without_a_price_has_no_answer(
    kraken: FakeKraken, purpose: KeeperPurpose
) -> None:
    """Play a lost answer when Kraken's price can't be read.

    Given: A Kraken that doesn't answer.
    When: An order is sent.
    Then: Nobody knows what became of it, as with a real one.
    """
    kraken.failures.add("read_account")
    venue = RehearsalVenue(kraken, _held("0.015"))
    assert await venue.send(_order(purpose, TradeSideEnum.BUY)) == KeeperAnswer(None, NO_REPLY)
