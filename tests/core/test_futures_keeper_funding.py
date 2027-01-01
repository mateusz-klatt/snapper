"""Tests for the funding that a reading of Kraken's account log proves (#1431)."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.core.futures_keeper_funding import FundingPosting
from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.core.futures_keeper_funding import RoundFunding

_AT = datetime(2026, 8, 24, 18, tzinfo=UTC)
_PAID = FundingPosting(11, _AT, Decimal("-0.0004"))
_GOT = FundingPosting(12, _AT + timedelta(hours=1), Decimal("0.0001"))


def _reading(verdict: FundingVerdict) -> RoundFunding:
    """Build a reading of an invented round."""
    return RoundFunding(
        "12345678-1000-4000-8000-000000000001",
        "12345678-1000-4000-8000-000000000002",
        "BTC-USD-PERP",
        "digest",
        verdict,
        _AT - timedelta(hours=2),
        _AT,
        _AT,
    )


@pytest.mark.parametrize(
    ("postings", "expected"),
    [(None, None), ((), Decimal(0)), ((_PAID, _GOT), Decimal("-0.0003"))],
)
def test_sum_tells_nothing_booked_from_nothing_known(
    postings: tuple[FundingPosting, ...] | None, expected: Decimal | None
) -> None:
    """Zero is a fact about the log, and None means that the log proves nothing.

    Given: Unknown, no, and two bookings with different signs.
    When: They are added up.
    Then: The sum is unknown, zero, and the exact difference.
    """
    assert FundingVerdict("partial", "round_open", postings).funding_usd == expected


@pytest.mark.parametrize(
    ("earlier", "later", "expected"),
    [
        (FundingVerdict("partial", "a"), FundingVerdict("partial", "b"), True),
        (FundingVerdict("partial", "a", (_PAID,)), FundingVerdict("complete", "", ()), False),
        (FundingVerdict("partial", "a", (_PAID,)), FundingVerdict("partial", "b"), False),
        (
            FundingVerdict("partial", "a", (_PAID,)),
            FundingVerdict("complete", "", (_PAID, _GOT)),
            True,
        ),
        (
            FundingVerdict("partial", "a", (_PAID,)),
            FundingVerdict("complete", "", (replace(_PAID, amount_usd=Decimal("-0.0005")),)),
            False,
        ),
        (
            FundingVerdict("partial", "a", (_PAID,)),
            FundingVerdict("unassigned", "foreign_trade"),
            True,
        ),
    ],
)
def test_later_reading_may_not_lose_a_booking(
    earlier: FundingVerdict, later: FundingVerdict, expected: bool
) -> None:
    """Kraken's log only grows, so a booking can't disappear or change.

    Given: An earlier and a later reading of the same round.
    When: The later one wants to replace the earlier one.
    Then: It may, if every earlier booking is still there with the same amount, or if it
        proves that the bookings don't belong to this round alone.
    """
    assert _reading(later).may_replace(_reading(earlier)) is expected
