"""Tests for caller-side position quantity booking rules."""

import pytest

from snapper.application.portfolio.fill_booking import FillBooking
from snapper.application.portfolio.fill_booking import FillBookingInput
from snapper.application.portfolio.fill_booking import booked_signed_quantity
from snapper.application.portfolio.fill_booking import cash_fee
from snapper.application.portfolio.fill_booking import native_base_asset
from snapper.application.portfolio.fill_booking import native_quote_asset
from snapper.application.portfolio.fill_booking import resolve_fill_booking
from snapper.application.portfolio.fill_booking import resolve_position_quantity_unit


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
    assert third_booking == FillBooking(signed_quantity=1.0, cash_fee=0.0, realized_fee=0.0)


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
    Then: realized_fee falls back to zero instead of poisoning realized PnL.
    """
    booking = resolve_fill_booking(
        FillBookingInput("BTC-EUR", "kraken", "buy", fill_size, fill_price, fee, "BTC")
    )
    assert booking.cash_fee == pytest.approx(0.0)
    assert booking.realized_fee == pytest.approx(0.0)
