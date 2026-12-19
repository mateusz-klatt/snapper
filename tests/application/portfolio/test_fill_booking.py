"""Tests for caller-side position quantity booking rules."""

import pytest
from loguru import logger

from snapper.application.portfolio.fill_booking import AmbiguousSpotFinancingError
from snapper.application.portfolio.fill_booking import FillBooking
from snapper.application.portfolio.fill_booking import FillBookingInput
from snapper.application.portfolio.fill_booking import SpotFillFinancing
from snapper.application.portfolio.fill_booking import booked_signed_quantity
from snapper.application.portfolio.fill_booking import cash_fee
from snapper.application.portfolio.fill_booking import clamp_signed_quantity
from snapper.application.portfolio.fill_booking import fill_allows_short
from snapper.application.portfolio.fill_booking import native_base_asset
from snapper.application.portfolio.fill_booking import native_quote_asset
from snapper.application.portfolio.fill_booking import next_spot_pool_financing
from snapper.application.portfolio.fill_booking import record_unpriced_fee
from snapper.application.portfolio.fill_booking import resolve_effective_signed_quantity
from snapper.application.portfolio.fill_booking import resolve_fill_booking
from snapper.application.portfolio.fill_booking import resolve_position_quantity_unit
from snapper.application.portfolio.fill_booking import validate_spot_pool_financing


def test_base_fee_reduces_received_buy_quantity() -> None:
    """A base-asset BUY fee lowers the received inventory by the fee.

    Given: A 20.04 EUR BUY charged a 0.04 EUR base fee,
    When: its booked position delta is resolved,
    Then: only the 20.00 EUR actually received is booked long.
    """
    assert booked_signed_quantity("buy", 20.04, 0.04, "EUR", "EUR", "base_asset") == pytest.approx(
        20.0
    )


def test_base_fee_increases_delivered_sell_quantity() -> None:
    """A base-asset SELL fee costs extra base beyond the sold size.

    Given: A 20.00 EUR SELL charged a 0.04 EUR base fee,
    When: its booked position delta is resolved,
    Then: the base balance falls by the sold size plus the fee.
    """
    assert booked_signed_quantity("sell", 20.0, 0.04, "EUR", "EUR", "base_asset") == pytest.approx(
        -20.04
    )


def test_quote_denominated_fee_leaves_quantity_gross() -> None:
    """A fee charged in the quote asset never changes booked base quantity.

    Given: A BUY whose fee is charged in the quote asset,
    When: its booked position delta is resolved,
    Then: the full gross base fill is booked.
    """
    assert booked_signed_quantity("buy", 20.04, 0.04, "PLN", "EUR", "base_asset") == pytest.approx(
        20.04
    )


def test_fee_at_least_fill_size_never_flips_direction() -> None:
    """A base fee larger than the fill cannot cross zero into a spurious flip.

    Given: A 2.0 BUY whose base fee exceeds the fill size,
    When: its booked position delta is resolved,
    Then: it falls back to the gross long instead of flipping short.
    """
    assert booked_signed_quantity("buy", 2.0, 3.0, "EUR", "EUR", "base_asset") == pytest.approx(2.0)


def test_cash_fee_zero_when_fee_booked_against_base_quantity() -> None:
    """A base fee already in quantity is not charged again to cash.

    Given: A 20.04 EUR BUY on EUR-PLN whose 0.04 EUR base fee reduced booked quantity,
    When: its cash-leg fee is resolved,
    Then: the cash leg charges no fee, avoiding a double count.
    """
    assert cash_fee(20.04, 0.04, "EUR", "EUR-PLN", "base_asset") == pytest.approx(0.0)


def test_cash_fee_full_for_quote_denominated_fee() -> None:
    """A quote fee that left quantity gross is charged in full to cash.

    Given: A BUY on EUR-PLN whose fee is charged in the quote asset PLN,
    When: its cash-leg fee is resolved,
    Then: the full fee is charged to the cash leg.
    """
    assert cash_fee(20.04, 0.04, "PLN", "EUR-PLN", "base_asset") == pytest.approx(0.04)


def test_cash_fee_zero_when_base_fee_exceeds_fill_size() -> None:
    """An unbooked base fee is never subtracted 1:1 from quote cash.

    Given: A 2.0 EUR BUY on EUR-PLN whose 3.0 EUR base fee exceeds the fill size,
    When: its cash-leg fee is resolved,
    Then: quote cash is untouched because EUR is not the quote asset PLN.
    """
    assert cash_fee(2.0, 3.0, "EUR", "EUR-PLN", "base_asset") == pytest.approx(0.0)


@pytest.mark.parametrize("fee_asset", ["KFEE", "KSM", "USD", "", None])
def test_cash_fee_zero_for_third_currency_or_missing_fee_asset(fee_asset: str | None) -> None:
    """Third-currency or unspecified fees never deduct 1:1 from quote cash.

    Given: A BTC-EUR fill whose fee asset is neither BTC nor EUR,
    When: its cash-leg fee is resolved,
    Then: zero is deducted from EUR quote cash.
    """
    assert cash_fee(1.0, 100.0, fee_asset, "BTC-EUR", "base_asset") == pytest.approx(0.0)


def test_cash_fee_futures_charges_quote_asset_and_skips_collateral_asset() -> None:
    """Derivative fills charge quote-currency fees and guard non-quote collateral fees.

    Given: An ETH-USD-PERP contract fill with a USD fee and separately an ETH fee,
    When: each cash-leg fee is resolved,
    Then: the USD quote fee applies to cash while the ETH collateral fee returns zero.
    """
    assert cash_fee(5.0, 0.25, "USD", "ETH-USD-PERP", "contract_count") == pytest.approx(0.25)
    assert cash_fee(5.0, 0.001, "ETH", "ETH-USD-PERP", "contract_count") == pytest.approx(0.0)


@pytest.mark.parametrize("fee", [float("nan"), float("inf"), float("-inf")])
def test_cash_fee_zero_for_non_finite_quote_fee(fee: float) -> None:
    """A non-finite quote fee cannot poison cash.

    Given: A BTC-EUR fill carrying a NaN or infinite EUR fee,
    When: its cash-leg fee is resolved,
    Then: resolution fails closed with zero.
    """
    assert cash_fee(1.0, fee, "EUR", "BTC-EUR", "base_asset") == pytest.approx(0.0)


@pytest.mark.parametrize("instrument", ["EURPLN", "-PLN", "EUR-", "BTC--PERP", "A-B-C-D"])
def test_native_quote_asset_rejects_malformed_symbols(instrument: str) -> None:
    """Malformed native symbols do not invent a quote-asset identity.

    Given: A symbol missing its separator, base, quote, or carrying extra segments,
    When: its quote asset is resolved for fee booking,
    Then: resolution fails closed with an empty identity.
    """
    assert native_quote_asset(instrument) == ""


@pytest.mark.parametrize(
    ("instrument", "expected"),
    [("EUR-PLN", "PLN"), ("BTC-EUR", "EUR"), ("ETH-USD-PERP", "USD")],
)
def test_native_quote_asset_resolves_spot_and_derivative_symbols(
    instrument: str,
    expected: str,
) -> None:
    """Canonical spot pairs and three-token derivative symbols expose their quote asset.

    Given: A valid canonical spot or perpetual instrument symbol,
    When: its quote asset is resolved,
    Then: the exact quote currency identity is returned.
    """
    assert native_quote_asset(instrument) == expected


@pytest.mark.parametrize("instrument", ["EURPLN", "-PLN", "EUR-"])
def test_native_base_asset_rejects_malformed_symbols(instrument: str) -> None:
    """Malformed native symbols do not invent a base-asset identity.

    Given: A symbol missing its separator, base, or quote component,
    When: its base asset is resolved for fee booking,
    Then: resolution fails closed with an empty identity.
    """
    assert native_base_asset(instrument) == ""


def test_native_base_asset_resolves_canonical_pair() -> None:
    """A canonical pair exposes its exact base identity.

    Given: Snapper's canonical EUR-PLN native symbol,
    When: its base asset is resolved,
    Then: the exact canonical EUR identity is returned.
    """
    assert native_base_asset("EUR-PLN") == "EUR"


def test_empty_asset_identities_never_match_as_a_base_fee() -> None:
    """Missing asset identities cannot turn an unclassified fee into a base fee.

    Given: A BUY whose base and fee asset identities are both unresolved,
    When: its signed booked quantity is calculated,
    Then: the full gross fill is retained without a guessed fee deduction.
    """
    assert booked_signed_quantity("buy", 2.0, 0.1, "", "", "base_asset") == pytest.approx(2.0)


@pytest.mark.parametrize("fee", [float("nan"), float("inf")])
def test_non_finite_base_fee_preserves_gross_quantity(fee: float) -> None:
    """A corrupt fee cannot introduce a non-finite position delta.

    Given: A finite BUY size and a non-finite fee labelled as the base asset,
    When: its booked position quantity is resolved,
    Then: quantity retains the pre-existing gross behavior without poisoning.
    """
    assert booked_signed_quantity("buy", 2.0, fee, "EUR", "EUR", "base_asset") == pytest.approx(2.0)


def test_overflowing_gross_plus_fee_magnitude_never_deducts_base_from_quote_cash() -> None:
    """An overflowing base fee preserves gross quantity without deducting base units from quote cash.

    Given: A finite SELL on EUR-PLN whose base fee overflows gross plus fee,
    When: its booked quantity and cash-leg fee are resolved,
    Then: quantity keeps the finite gross SELL delta and quote cash is untouched.
    """
    assert booked_signed_quantity(
        "sell", 1e308, 9e307, "EUR", "EUR", "base_asset"
    ) == pytest.approx(-1e308)
    assert cash_fee(1e308, 9e307, "EUR", "EUR-PLN", "base_asset") == pytest.approx(0.0)


def test_zero_size_fill_cannot_become_inventory_from_a_fee() -> None:
    """A status-only execution frame never creates position quantity.

    Given: A zero-size BUY frame carrying a nonzero base-labelled fee,
    When: its position delta is resolved,
    Then: it remains a zero-quantity status frame.
    """
    assert booked_signed_quantity("buy", 0.0, 0.1, "EUR", "EUR", "base_asset") == pytest.approx(0.0)


def test_contract_count_position_ignores_base_asset_fee() -> None:
    """A collateral fee never changes derivative contract exposure.

    Given: A five-contract futures BUY with a fee denominated in ETH,
    When: the symbol base is also ETH but quantity is contract count,
    Then: the booked position remains five contracts.
    """
    assert booked_signed_quantity(
        "buy", 5.0, 0.001, "ETH", "ETH", "contract_count"
    ) == pytest.approx(5.0)


def test_quantity_unit_resolution_gates_derivative_venue() -> None:
    """Quantity-unit resolution distinguishes derivative and spot venues.

    Given: Execution rows from the futures venue and a spot venue,
    When: their position quantity units are resolved,
    Then: futures book contracts while spot venues book base inventory.
    """
    assert resolve_position_quantity_unit("kraken_futures") == "contract_count"
    assert resolve_position_quantity_unit("walutomat") == "base_asset"


def test_resolve_fill_booking_quote_base_and_third_currency_fees() -> None:
    """Fill booking resolves position, cash fee, and realized fee consistently across fee assets.

    Given: Spot fills with quote-denominated, base-denominated, and third-currency fees,
    When: resolve_fill_booking evaluates each fill,
    Then: quote fees hit cash and realized fee, base fees reduce quantity and realize
        fee * fill_price without hitting cash, and third-currency fees charge zero to both.
    """
    quote_booking = resolve_fill_booking(
        FillBookingInput("BTC-EUR", "kraken", "buy", 1.0, 100.0, 0.80, "EUR")
    )
    assert quote_booking == FillBooking(signed_quantity=1.0, cash_fee=0.80, realized_fee=0.80)

    base_booking = resolve_fill_booking(
        FillBookingInput("BTC-EUR", "kraken", "buy", 1.0, 100.0, 0.01, "BTC")
    )
    assert base_booking == FillBooking(signed_quantity=0.99, cash_fee=0.0, realized_fee=1.0)

    third_booking = resolve_fill_booking(
        FillBookingInput("BTC-EUR", "kraken", "buy", 1.0, 100.0, 100.0, "KFEE")
    )
    assert third_booking == FillBooking(
        signed_quantity=1.0,
        cash_fee=0.0,
        realized_fee=0.0,
        fee_unpriced=True,
        unpriced_fee_amount=100.0,
        unpriced_fee_asset="KFEE",
    )


@pytest.mark.parametrize(
    ("fill_size", "fill_price", "fee"),
    [
        (1.0, 0.0, 0.01),
        (1.0, -10.0, 0.01),
        (1.0, float("nan"), 0.01),
        (1.0, float("inf"), 0.01),
        (1e200, 1e200, 1e199),
    ],
)
def test_resolve_fill_booking_base_fee_non_positive_or_overflow_price_fails_closed(
    fill_size: float,
    fill_price: float,
    fee: float,
) -> None:
    """Base-fee quote valuation fails closed when fill_price is non-positive or overflows.

    Given: A spot base-fee fill with zero, negative, non-finite, or overflowing quote product,
    When: resolve_fill_booking computes the realized fee in quote currency,
    Then: realized_fee falls back to zero and fee_unpriced is flagged for operator visibility.
    """
    booking = resolve_fill_booking(
        FillBookingInput("BTC-EUR", "kraken", "buy", fill_size, fill_price, fee, "BTC")
    )
    assert booking.cash_fee == pytest.approx(0.0)
    assert booking.realized_fee == pytest.approx(0.0)
    assert booking.fee_unpriced is True
    assert booking.unpriced_fee_amount == pytest.approx(fee)
    assert booking.unpriced_fee_asset == "BTC"


@pytest.mark.parametrize("fee_asset", ["", None, "USD", "EUR", "BTC"])
def test_resolve_fill_booking_exact_zero_fee_is_not_unpriced(fee_asset: str | None) -> None:
    """Exact zero fees never raise an unpriced-fee warning marker.

    Given: A BTC-EUR fill with an exact zero fee and any reported fee asset,
    When: resolve_fill_booking resolves the fill,
    Then: cash_fee and realized_fee are zero and fee_unpriced stays False.
    """
    booking = resolve_fill_booking(
        FillBookingInput("BTC-EUR", "kraken", "buy", 1.0, 100.0, 0.0, fee_asset)
    )
    assert booking == FillBooking(signed_quantity=1.0, cash_fee=0.0, realized_fee=0.0)


@pytest.mark.parametrize(
    ("fee", "fee_asset", "expected_asset"),
    [
        (0.70, "USD", "USD"),
        (-0.44, "USD", "USD"),
        (0.50, "", ""),
        (0.50, None, ""),
        (float("nan"), "EUR", "EUR"),
        (float("inf"), "EUR", "EUR"),
    ],
)
def test_resolve_fill_booking_marks_non_quote_or_non_finite_fees_unpriced(
    fee: float,
    fee_asset: str | None,
    expected_asset: str,
) -> None:
    """Unpriced third-currency, missing-asset, or non-finite fees stay visibly flagged.

    Given: A BTC-EUR fill with a USD, missing-asset, or non-finite fee,
    When: resolve_fill_booking resolves the fill,
    Then: cash_fee and realized_fee are 0.0 and fee_unpriced carries the raw fee metadata.
    """
    booking = resolve_fill_booking(
        FillBookingInput("BTC-EUR", "kraken", "buy", 1.0, 100.0, fee, fee_asset)
    )
    assert booking.cash_fee == pytest.approx(0.0)
    assert booking.realized_fee == pytest.approx(0.0)
    assert booking.fee_unpriced is True
    assert booking.unpriced_fee_asset == expected_asset


def test_record_unpriced_fee_logs_warning_and_accumulates_finite_amounts() -> None:
    """Unpriced fees emit a warning with instrument, asset, and amount and accumulate safely.

    Given: Priced, finite-unpriced, empty-asset-unpriced, and non-finite-unpriced bookings,
    When: record_unpriced_fee processes each booking,
    Then: Priced bookings stay silent while unpriced bookings warn and accumulate only finite values.
    """
    messages: list[str] = []
    sink_id = logger.add(lambda msg: messages.append(str(msg)), level="WARNING")
    accumulator: dict[str, float] = {}
    try:
        assert not record_unpriced_fee(
            "BTC-EUR",
            FillBooking(signed_quantity=1.0, cash_fee=0.8, realized_fee=0.8),
            accumulator,
        )
        assert accumulator == {}
        assert messages == []

        assert record_unpriced_fee(
            "BTC-EUR",
            FillBooking(
                signed_quantity=1.0,
                cash_fee=0.0,
                realized_fee=0.0,
                fee_unpriced=True,
                unpriced_fee_amount=0.7,
                unpriced_fee_asset="USD",
            ),
            accumulator,
        )
        assert record_unpriced_fee(
            "BTC-EUR",
            FillBooking(
                signed_quantity=1.0,
                cash_fee=0.0,
                realized_fee=0.0,
                fee_unpriced=True,
                unpriced_fee_amount=0.3,
                unpriced_fee_asset="",
            ),
            accumulator,
        )
        assert record_unpriced_fee(
            "BTC-EUR",
            FillBooking(
                signed_quantity=1.0,
                cash_fee=0.0,
                realized_fee=0.0,
                fee_unpriced=True,
                unpriced_fee_amount=float("nan"),
                unpriced_fee_asset="USD",
            ),
            accumulator,
        )
    finally:
        logger.remove(sink_id)

    assert accumulator == {"USD": pytest.approx(0.7), "UNKNOWN": pytest.approx(0.3)}
    assert len(messages) == 3
    assert "BTC-EUR" in messages[0] and "USD" in messages[0] and "0.7" in messages[0]
    assert "BTC-EUR" in messages[1] and "0.3" in messages[1]
    assert "BTC-EUR" in messages[2] and "nan" in messages[2]


@pytest.mark.parametrize(
    ("exchange", "leverage", "expected"),
    [
        ("kraken_futures", None, True),
        ("paper", None, True),
        ("kraken", None, False),
        ("kraken", 1, True),
        ("kraken", 2, True),
        ("kraken", 0, False),
        ("kraken", -2, False),
        ("kraken", True, False),
        ("walutomat", None, False),
        ("walutomat", 2, False),
        ("kraken_equities", None, False),
        ("unknown", None, False),
    ],
)
def test_fill_allows_short_gates_unleveraged_spot_venues(
    exchange: str,
    leverage: int | None,
    expected: bool,
) -> None:
    """Short capability requires a derivative, paper, or positively leveraged Kraken fill.

    Given: An execution venue and optional per-order leverage,
    When: short-position permission is resolved,
    Then: futures, paper, and positively leveraged Kraken fills allow shorts while
        unleveraged Kraken spot, Walutomat, Kraken Equities, non-positive/boolean
        leverage, and unknown venues fail closed.
    """
    assert fill_allows_short(exchange, leverage=leverage) is expected


def test_clamp_signed_quantity_preserves_allowed_shorts_and_non_finite_values() -> None:
    """Short-permitted fills, buys, and non-finite operands pass through unchanged.

    Given: Fills that either permit shorting, buy inventory, or carry NaN/Inf,
    When: signed quantity clamping runs,
    Then: the original delta is preserved verbatim.
    """
    assert clamp_signed_quantity(0.0, -0.1, allow_short=True) == pytest.approx(-0.1)
    assert clamp_signed_quantity(0.0, 0.5, allow_short=False) == pytest.approx(0.5)
    assert clamp_signed_quantity(0.0, 0.0, allow_short=False) == pytest.approx(0.0)
    assert clamp_signed_quantity(float("nan"), -1.0, allow_short=False) == pytest.approx(-1.0)
    assert clamp_signed_quantity(0.0, float("-inf"), allow_short=False) == float("-inf")


def test_clamp_signed_quantity_bounds_unleveraged_spot_sells() -> None:
    """Unleveraged spot SELL fills cannot create or deepen a negative position.

    Given: Flat, negative, partial-long, and fully covered long positions,
    When: an unleveraged spot SELL delta is clamped,
    Then: flat and already-negative positions yield 0.0, overshooting sells clamp
        to -position_qty, and fully covered sells pass through unchanged.
    """
    assert clamp_signed_quantity(0.0, -0.10, allow_short=False) == pytest.approx(0.0)
    assert clamp_signed_quantity(-0.5, -0.10, allow_short=False) == pytest.approx(0.0)
    assert clamp_signed_quantity(0.04, -0.10, allow_short=False) == pytest.approx(-0.04)
    assert clamp_signed_quantity(0.10, -0.04, allow_short=False) == pytest.approx(-0.04)
    assert clamp_signed_quantity(0.10, -0.10, allow_short=False) == pytest.approx(-0.10)


@pytest.mark.parametrize(
    ("spot_financing", "expected"),
    [
        ("spot", False),
        ("margin", True),
        ("unknown", False),
    ],
)
def test_fill_allows_short_respects_durable_spot_financing(
    spot_financing: SpotFillFinancing,
    expected: bool,
) -> None:
    """Durable spot financing takes precedence over in-memory leverage on Kraken Spot.

    Given: A Kraken Spot fill carrying an explicit durable financing classification
        alongside an in-memory margin leverage of two,
    When: short-selling permission is evaluated,
    Then: only proven ``"margin"`` permits shorts while ``"spot"`` and ``"unknown"`` refuse.
    """
    assert fill_allows_short("kraken", spot_financing=spot_financing, leverage=2) is expected


def test_resolve_effective_signed_quantity_clamps_cash_and_raises_on_ambiguous_short() -> None:
    """Proven cash clamps at flat, proven margin shorts, and unknown short-crossing sells raise.

    Given: Kraken Spot positions with cash, margin, and unknown financing across flat,
        partial-long, floating-point rounding dust, and material-overshoot sells,
    When: effective signed deltas are resolved,
    Then: cash clamps at flat, rounding dust at flat closes cleanly without error,
        margin preserves shorts, and material unknown negative crossings raise.
    """
    assert resolve_effective_signed_quantity(
        "kraken", 0.0, -0.10, spot_financing="spot"
    ) == pytest.approx(0.0)
    assert resolve_effective_signed_quantity(
        "kraken", 0.04, -0.10, spot_financing="spot"
    ) == pytest.approx(-0.04)
    assert resolve_effective_signed_quantity(
        "kraken", 0.0, -0.10, spot_financing="margin"
    ) == pytest.approx(-0.10)
    assert resolve_effective_signed_quantity(
        "kraken", 0.5, -0.2, spot_financing="unknown"
    ) == pytest.approx(-0.2)
    residual_long = 0.3 - 0.1
    assert residual_long - 0.2 < 0.0
    assert resolve_effective_signed_quantity(
        "kraken", residual_long, -0.2, spot_financing="unknown"
    ) == pytest.approx(-residual_long)
    assert resolve_effective_signed_quantity(
        "kraken", 0.0, 0.2, spot_financing="unknown"
    ) == pytest.approx(0.2)
    assert resolve_effective_signed_quantity(
        "kraken", 0.0, float("-inf"), spot_financing="unknown"
    ) == float("-inf")
    with pytest.raises(AmbiguousSpotFinancingError):
        resolve_effective_signed_quantity("kraken", 0.0, -0.10, spot_financing="unknown")
    with pytest.raises(AmbiguousSpotFinancingError):
        resolve_effective_signed_quantity(
            "kraken", residual_long, -0.200001, spot_financing="unknown"
        )


def test_validate_and_next_spot_pool_financing_reject_mixed_cash_and_margin_pools() -> None:
    """Active Kraken Spot pools reject mixed cash and margin fills and clear on flat.

    Given: Open and flat Kraken Spot and non-Kraken pools under cash, margin,
        unknown, and unspecified financing transitions,
    When: pool financing compatibility and post-fill transitions are evaluated,
    Then: mixing cash and margin on an open Kraken Spot pool or applying unknown
        financing onto an open margin pool raises while flat transitions reset cleanly.
    """
    validate_spot_pool_financing("kraken_futures", 1.0, "margin", "spot")
    validate_spot_pool_financing("kraken", float("nan"), "margin", "spot")
    validate_spot_pool_financing("kraken", 0.0, "margin", "spot")
    validate_spot_pool_financing("kraken", 1.0, None, "spot")
    validate_spot_pool_financing("kraken", 1.0, "spot", None)
    validate_spot_pool_financing("kraken", 1.0, "spot", "spot")
    validate_spot_pool_financing("kraken", -1.0, "margin", "margin")
    validate_spot_pool_financing("kraken", 1.0, "unknown", "unknown")

    with pytest.raises(AmbiguousSpotFinancingError):
        resolve_effective_signed_quantity("kraken", 0.0, 0.10, spot_financing="conflict")
    with pytest.raises(AmbiguousSpotFinancingError):
        validate_spot_pool_financing("kraken", 0.0, None, "conflict")
    with pytest.raises(AmbiguousSpotFinancingError):
        validate_spot_pool_financing("kraken", 1.0, "spot", "conflict")
    with pytest.raises(AmbiguousSpotFinancingError):
        validate_spot_pool_financing("kraken", 1.0, "spot", "unknown")
    with pytest.raises(AmbiguousSpotFinancingError):
        validate_spot_pool_financing("kraken", 1.0, "margin", "spot")
    with pytest.raises(AmbiguousSpotFinancingError):
        validate_spot_pool_financing("kraken", -1.0, "margin", "spot")
    with pytest.raises(AmbiguousSpotFinancingError):
        validate_spot_pool_financing("kraken", 1.0, "spot", "margin")
    with pytest.raises(AmbiguousSpotFinancingError):
        validate_spot_pool_financing("kraken", 1.0, "margin", "unknown")
    with pytest.raises(AmbiguousSpotFinancingError):
        validate_spot_pool_financing("kraken", 1.0, "unknown", "margin")
    with pytest.raises(AmbiguousSpotFinancingError):
        validate_spot_pool_financing("kraken", 1.0, "unknown", "spot")
    with pytest.raises(AmbiguousSpotFinancingError):
        validate_spot_pool_financing("kraken", -1.0, None, "spot")

    assert next_spot_pool_financing("kraken_futures", 1.0, None, "margin") is None
    assert next_spot_pool_financing("kraken", float("nan"), "margin", "margin") is None
    assert next_spot_pool_financing("kraken", 0.0, "margin", "margin") is None
    assert next_spot_pool_financing("kraken", 1.0, "margin", "margin") == "margin"
    assert next_spot_pool_financing("kraken", 1.0, None, "spot") == "spot"
    assert next_spot_pool_financing("kraken", 1.0, None, "margin") == "margin"
    assert next_spot_pool_financing("kraken", -1.0, None, None) == "margin"
    assert next_spot_pool_financing("kraken", 1.0, None, "unknown") == "unknown"
    assert next_spot_pool_financing("kraken", 1.0, None, None) is None
    with pytest.raises(AmbiguousSpotFinancingError):
        resolve_effective_signed_quantity("kraken", 0.04, -0.10, spot_financing="unknown")
    with pytest.raises(AmbiguousSpotFinancingError):
        resolve_effective_signed_quantity("kraken", -0.10, -0.05, spot_financing="unknown")
