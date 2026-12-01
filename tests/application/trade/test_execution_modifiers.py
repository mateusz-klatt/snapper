"""Unit tests for venue execution-modifier policies."""

import pytest

from snapper.application.trade.execution_modifiers import modifier_refusal
from snapper.application.trade.execution_modifiers import venue_supports_reduce_only
from snapper.core.types import ExchangeEnum


@pytest.mark.parametrize(
    ("exchange", "leverage", "expected"),
    [
        (ExchangeEnum.KRAKEN, None, False),
        (ExchangeEnum.KRAKEN, 2, True),
        (ExchangeEnum.KRAKEN_FUTURES, None, True),
        (ExchangeEnum.KRAKEN_FUTURES, 5, True),
        (ExchangeEnum.PAPER, None, True),
        (ExchangeEnum.PAPER, 2, True),
        (ExchangeEnum.WALUTOMAT, None, False),
        (ExchangeEnum.WALUTOMAT, 2, False),
        (ExchangeEnum.KRAKEN_EQUITIES, None, False),
        ("future_venue", None, False),
    ],
)
def test_venue_supports_reduce_only_matrix(
    exchange: str,
    leverage: int | None,
    expected: bool,
) -> None:
    """Verify reduce_only support across venues and cash vs margin leverage.

    Given: A venue identifier and optional margin leverage.
    When: venue_supports_reduce_only is queried.
    Then: Kraken Spot requires leverage, Futures and Paper allow it, and other
        venues fail closed.
    """
    assert venue_supports_reduce_only(exchange, leverage=leverage) is expected


def test_modifier_refusal_matches_kraken_spot_margin_gate() -> None:
    """Manual modifier_refusal agrees with venue_supports_reduce_only on Kraken Spot.

    Given: A Kraken Spot order requesting reduce_only with or without leverage.
    When: modifier_refusal evaluates the modifiers.
    Then: Cash orders are refused with reduce_only_requires_margin while margin
        orders pass.
    """
    cash_refusal = modifier_refusal(
        ExchangeEnum.KRAKEN,
        order_type="market",
        leverage=None,
        post_only=False,
        reduce_only=True,
    )
    assert cash_refusal is not None
    assert cash_refusal.error_code == "reduce_only_requires_margin"

    margin_refusal = modifier_refusal(
        ExchangeEnum.KRAKEN,
        order_type="market",
        leverage=2,
        post_only=False,
        reduce_only=True,
    )
    assert margin_refusal is None
