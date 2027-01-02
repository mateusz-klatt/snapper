"""A small futures keeper journal for the tests of the read-only round view (#1420)."""

from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

from snapper.core.futures_keeper_funding import FundingPosting
from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.core.futures_keeper_funding import RoundFunding
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPurpose
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.types import TradeSideEnum

KEEPER_WALLET = "0194f000-0000-7000-8000-00000000a001"
OTHER_KEEPER_WALLET = "0194f000-0000-7000-8000-00000000b002"
KEEPER_DAY = date(2026, 12, 31)
KEEPER_START = datetime(2026, 12, 31, 2, 14, tzinfo=UTC)


def keeper_order(
    round_number: int,
    purpose: KeeperPurpose = "open",
    *,
    scope: KeeperScope | None = None,
    day: date = KEEPER_DAY,
) -> KeeperOrder:
    """Name the first order of one purpose in one round.

    Args:
        round_number: 0 for the strategy, else a test by hand.
        purpose: ``open`` or ``close``.
        scope: Wallet, mode and contract, the live BTC contract of the keeper wallet by default.
        day: Trading day of the round.

    Returns:
        The identity of the order.
    """
    named = scope or KeeperScope(KEEPER_WALLET, "live", "BTC-USD-PERP")
    return KeeperOrder(named, day, round_number, purpose, 1)


def keeper_record(order: KeeperOrder, event: str, minute: int, *amounts: str) -> KeeperRecord:
    """Build one record of an order.

    Args:
        order: The order.
        event: What happened.
        minute: Minutes after the start of the journal.
        *amounts: Size (zero when absent), then the price and the fee that Kraken named.

    Returns:
        The record. A sent opening order ends one hour after it was sent.
    """
    size, price, fee = (*amounts, None, None, None)[:3] if amounts else ("0", None, None)
    happened_at = KEEPER_START + timedelta(minutes=minute)
    side = TradeSideEnum.BUY if order.purpose == "open" else TradeSideEnum.SELL
    return KeeperRecord(
        order=order,
        event=event,
        side=side,
        size=Decimal(size or "0"),
        happened_at=happened_at,
        price=None if price is None else Decimal(price),
        fee=None if fee is None else Decimal(fee),
        reason="test",
        ends_at=(
            happened_at + timedelta(hours=1) if event == SENT and order.purpose == "open" else None
        ),
    )


def closed_strategy_round(scope: KeeperScope | None = None) -> list[KeeperRecord]:
    """Return a strategy round that opened, closed and finished with Kraken's fees.

    Args:
        scope: Wallet, mode and contract, the live BTC contract by default.

    Returns:
        Its records. The result is ``0.0017`` USD after ``0.0283`` USD fees.
    """
    opening, closing = keeper_order(0, scope=scope), keeper_order(0, "close", scope=scope)
    return [
        keeper_record(opening, SENT, 0, "0.0003", "94000"),
        keeper_record(opening, "fill:a", 0, "0.0003", "94000", "0.0141"),
        keeper_record(opening, ACCEPTED, 0, "0.0003", "94000"),
        keeper_record(closing, SENT, 2, "0.0003", "94100"),
        keeper_record(closing, "fill:b", 2, "0.0003", "94100", "0.0142"),
        keeper_record(opening, FINISHED, 3),
    ]


def open_operator_round(
    mode: KeeperMode = "live", wallet: str = KEEPER_WALLET
) -> list[KeeperRecord]:
    """Return a test by hand that holds its position, executed without Kraken's fee.

    Args:
        mode: ``live`` or ``dry_run``.
        wallet: Wallet of the futures account.

    Returns:
        Its records.
    """
    scope = KeeperScope(wallet, mode, "ETH-USD-PERP")
    opening = keeper_order(1, scope=scope)
    return [
        keeper_record(opening, SENT, 10, "0.001", "3500"),
        keeper_record(opening, ACCEPTED, 10, "0.001", "3500"),
    ]


def unknown_round() -> list[KeeperRecord]:
    """Return a finished test by hand whose executions don't add up.

    Returns:
        Its records.
    """
    opening, closing = keeper_order(2), keeper_order(2, "close")
    return [
        keeper_record(opening, SENT, 20, "0.0002", "94000"),
        keeper_record(opening, ACCEPTED, 20, "0.0002", "94000"),
        keeper_record(closing, SENT, 22, "0.0002", "94050"),
        keeper_record(closing, ACCEPTED, 22, "0.0001", "94050"),
        keeper_record(opening, FINISHED, 23),
    ]


def refused_round() -> list[KeeperRecord]:
    """Return a strategy round of the day before whose opening order Kraken refused.

    Returns:
        Its records.
    """
    opening = keeper_order(0, day=KEEPER_DAY - timedelta(days=1))
    return [
        keeper_record(opening, SENT, -1440, "0.0003", "93000"),
        keeper_record(opening, REFUSED, -1440),
    ]


def keeper_funding(order: KeeperOrder, *, is_complete: bool = True) -> RoundFunding:
    """Return a reading with one booking of ``-0.0004`` USD at the first full hour.

    Args:
        order: First opening order of the round.
        is_complete: Whether nothing can follow any more.

    Returns:
        The reading.
    """
    booked_at = KEEPER_START.replace(hour=3, minute=0)
    verdict = FundingVerdict(
        "complete" if is_complete else "partial",
        "" if is_complete else "round_open",
        (FundingPosting(4711, booked_at, Decimal("-0.0004")),),
    )
    return RoundFunding(
        round_public_id=order.client_order_id,
        wallet_public_id=order.scope.wallet_public_id,
        instrument=order.scope.instrument,
        account_digest="d" * 64,
        verdict=verdict,
        covered_from=booked_at - timedelta(hours=2),
        covered_until=booked_at + timedelta(minutes=2),
        observed_at=booked_at + timedelta(minutes=2),
    )
