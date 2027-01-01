"""Tests for the funding that a reading of Kraken's account log proves (#1431)."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.core.futures_keeper_funding import FundingPosting
from snapper.core.futures_keeper_funding import FundingReadingStatus
from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.core.futures_keeper_funding import RoundExecution
from snapper.core.futures_keeper_funding import RoundFunding
from snapper.core.types import TradeSideEnum

_AT = datetime(2026, 8, 24, 18, tzinfo=UTC)
_PAID = FundingPosting(11, _AT, Decimal("-0.0004"))
_GOT = FundingPosting(12, _AT + timedelta(hours=1), Decimal("0.0001"))
_OPENED = RoundExecution(
    "fill-alpha",
    "12345678-1000-4000-8000-000000000001",
    TradeSideEnum.BUY,
    _AT - timedelta(hours=1),
    Decimal("0.0003"),
    Decimal(94000),
    Decimal("0.0141"),
)
_CLOSED = replace(_OPENED, execution_id="fill-beta", side=TradeSideEnum.SELL, executed_at=_AT)


def _reading(verdict: FundingVerdict, minute: int = 0) -> RoundFunding:
    """Build a reading of an invented round, made some minutes after the full hour."""
    observed_at = _AT + timedelta(minutes=minute)
    return RoundFunding(
        "12345678-1000-4000-8000-000000000001",
        "12345678-1000-4000-8000-000000000002",
        "BTC-USD-PERP",
        "digest",
        verdict,
        _AT - timedelta(hours=2),
        observed_at,
        observed_at,
    )


@pytest.mark.parametrize(
    ("status", "postings", "expected"),
    [
        ("partial", None, None),
        ("partial", (), None),
        ("partial", (_PAID, _GOT), Decimal("-0.0003")),
        ("complete", (), Decimal(0)),
        ("complete", (_PAID, _GOT), Decimal("-0.0003")),
        ("unassigned", None, None),
    ],
)
def test_sum_tells_nothing_booked_from_nothing_known(
    status: FundingReadingStatus,
    postings: tuple[FundingPosting, ...] | None,
    expected: Decimal | None,
) -> None:
    """Zero is an answer only when nothing can follow any more.

    Given: Unknown, no, and two bookings with different signs.
    When: They are added up in a reading that is complete or not.
    Then: The sum is the exact difference. Without a booking only a complete reading says zero.
    """
    assert FundingVerdict(status, "", postings).funding_usd == expected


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
    assert _reading(later, 5).may_replace(_reading(earlier)) is expected


@pytest.mark.parametrize(
    ("status", "executions", "expected"),
    [
        ("partial", (_OPENED, _CLOSED), True),
        ("partial", (_OPENED,), True),
        ("partial", None, False),
        ("unassigned", None, True),
        ("partial", (replace(_OPENED, fee_usd=Decimal("0.0142")), _CLOSED), False),
    ],
)
def test_later_reading_may_not_lose_an_execution(
    status: FundingReadingStatus, executions: tuple[RoundExecution, ...] | None, expected: bool
) -> None:
    """What the log has confirmed once can't become unknown, unless the log contradicts it.

    Given: A reading of an open round with one confirmed execution.
    When: A later one has it too, doesn't confirm it any more, or has another fee.
    Then: It may replace the earlier one with the same execution, or if it shows a
        contradiction. Otherwise a closed round could keep the sum of an open one for ever.
    """
    stored = _reading(FundingVerdict("partial", "round_open", (), (_OPENED,)))

    later = _reading(FundingVerdict(status, "b", None, executions), 5)

    assert later.may_replace(stored) is expected


@pytest.mark.parametrize("minute", [-5, 0])
def test_only_a_later_reading_may_replace_another(minute: int) -> None:
    """A slow answer can arrive after a faster, newer one.

    Given: An older and an equally old reading that have more bookings than the stored one.
    When: They want to replace it.
    Then: They may not.
    """
    stored = _reading(FundingVerdict("partial", "a", (_PAID,)))

    assert not _reading(FundingVerdict("complete", "", (_PAID, _GOT)), minute).may_replace(stored)


@pytest.mark.parametrize(
    "later",
    [FundingVerdict("complete", "", (_PAID, _GOT)), FundingVerdict("unassigned", "foreign_trade")],
)
def test_complete_reading_is_never_replaced(later: FundingVerdict) -> None:
    """Nothing can follow after a complete reading.

    Given: A complete reading.
    When: A later one has one booking more, or proves another owner.
    Then: The complete one stays.
    """
    complete = _reading(FundingVerdict("complete", "", (_PAID,)))

    assert not _reading(later, 5).may_replace(complete)
