"""Position and cash booking rules for execution fills.

Projection calculation versions identify the deterministic folds used to
derive trade projection checkpoints. Changes to a fold must bump the version
of each affected product in the same commit.
That makes older persisted state rebuildable instead of allowing it to pass
as output from the current rules.
"""

import math
from dataclasses import dataclass
from decimal import Decimal

from snapper.core.strategy_order_cap import parse_positive_decimal
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum

_BASE_ASSET_QUANTITY_UNIT = "base_asset"
_CONTRACT_QUANTITY_UNIT = "contract_count"
PROJECTION_CALC_VERSION = 3
FUTURES_PROJECTION_CALC_VERSION = 4


@dataclass(frozen=True)
class FillBookingInput:
    """Normalized fill fields required to resolve position and fee booking.

    Attributes:
        instrument: Canonical native instrument symbol.
        exchange: Immutable execution venue identity.
        side: Fill side, already normalized to BUY or SELL.
        fill_size: Gross traded quantity.
        fill_price: Execution fill price in the quote currency.
        fee: Fee quantity reported by the venue.
        fee_asset: Canonical asset in which the venue charged the fee.
    """

    instrument: str
    exchange: str
    side: str
    fill_size: float
    fill_price: float
    fee: float
    fee_asset: str | None


@dataclass(frozen=True)
class FillBooking:
    """Resolved position, cash-fee, and realized-fee effects of one fill.

    Attributes:
        signed_quantity: Signed inventory or contract delta booked to the
            position.
        cash_fee: Fee charged against quote-currency cash. Zero when booked
            against base inventory or denominated in a non-quote currency.
        realized_fee: Fee deducted from quote-currency realized P&L. Equals
            ``cash_fee`` for quote-denominated fees, ``fee * fill_price`` when
            a spot base-asset fee reduced booked inventory, and ``0.0`` when
            denominated in an unpriced third currency or non-quote collateral.
    """

    signed_quantity: float
    cash_fee: float
    realized_fee: float


def linear_contract_size(
    quantity_unit: str | None, payoff_model: str | None, multiplier: object
) -> Decimal | None:
    """Resolve base units per contract from explicit linear payoff evidence.

    Args:
        quantity_unit: Unit in which the position is measured.
        payoff_model: Contract payoff model published in the instrument spec.
        multiplier: Base units per contract from the instrument spec.

    Returns:
        A positive finite multiplier for a linear contract, otherwise None.
    """
    if quantity_unit != _CONTRACT_QUANTITY_UNIT or payoff_model != "linear":
        return None
    return parse_positive_decimal(multiplier)


def resolve_position_quantity_unit(exchange: str) -> str:
    """Resolve whether an execution books base inventory or contract count.

    Args:
        exchange: Immutable execution venue identity.

    Returns:
        Contract count for the derivative execution venue, otherwise base
        asset for the spot execution venues.
    """
    if exchange == ExchangeEnum.KRAKEN_FUTURES:
        return _CONTRACT_QUANTITY_UNIT
    return _BASE_ASSET_QUANTITY_UNIT


def native_base_asset(instrument: str) -> str:
    """Return the base asset from a valid canonical ``BASE-QUOTE`` symbol.

    Args:
        instrument: Snapper native instrument symbol.

    Returns:
        The exact base identity, or an empty string for a malformed symbol.
    """
    base_asset, separator, quote_asset = instrument.partition("-")
    if separator and base_asset and quote_asset:
        return base_asset
    return ""


def native_quote_asset(instrument: str) -> str:
    """Return the quote asset from a valid canonical native symbol.

    Supports both two-token spot pairs (``BASE-QUOTE``) and three-token
    derivative symbols (``BASE-QUOTE-SUFFIX``, such as ``ETH-USD-PERP``).
    Malformed symbols fail closed with an empty string.

    Args:
        instrument: Snapper native instrument symbol.

    Returns:
        The exact quote asset identity, or an empty string for a malformed
        symbol.
    """
    parts = instrument.split("-")
    if len(parts) in (2, 3) and all(parts):
        return parts[1]
    return ""


def _base_fee_reduces_quantity(
    fill_size: float,
    fee: float,
    fee_asset: str | None,
    base_asset: str,
    quantity_unit: str,
) -> bool:
    """Return whether a fee is booked against base inventory rather than cash.

    A base-denominated fee is deducted from the received (BUY) or delivered
    (SELL) base quantity, not paid in the quote/cash currency. It qualifies only
    for spot inventory measured in the base asset, on a canonical base identity,
    with a finite fee strictly smaller than the fill so the signed quantity can
    never cross zero, and whose gross-plus-fee magnitude stays finite so the
    booked net quantity is always finite. Every other case (contract-count
    venues, a non-base fee asset, a non-finite fee, a fee at least as large as
    the fill, or a non-finite gross-plus-fee magnitude) leaves the fee on the
    cash leg. This single predicate keeps the quantity and the cash treatments
    exactly complementary, so a base fee is counted once — never in both position
    quantity and cash, and never in neither.

    Args:
        fill_size: Gross traded base quantity.
        fee: Fee quantity in ``fee_asset``.
        fee_asset: Canonical asset in which the venue charged the fee.
        base_asset: Canonical base asset of the traded instrument.
        quantity_unit: Unit represented by the position quantity.

    Returns:
        True when the fee reduces booked base quantity, False when it belongs to
        the cash leg.
    """
    if fill_size <= 0.0 or quantity_unit != _BASE_ASSET_QUANTITY_UNIT or not base_asset:
        return False
    if fee_asset != base_asset or not math.isfinite(fee) or fee >= fill_size:
        return False
    return math.isfinite(fill_size + fee)


def booked_signed_quantity(
    side: str,
    fill_size: float,
    fee: float,
    fee_asset: str | None,
    base_asset: str,
    quantity_unit: str,
) -> float:
    """Return the signed venue base-asset delta represented by one fill.

    A fee charged in the instrument's base asset reduces received inventory on
    a BUY and increases delivered inventory on a SELL. Fees in every other
    asset leave booked base quantity unchanged. Asset comparison is exact
    because callers supply canonical identities.

    Args:
        side: Fill side, already validated by the caller as BUY or SELL.
        fill_size: Gross traded base quantity.
        fee: Fee quantity in ``fee_asset``.
        fee_asset: Canonical asset in which the venue charged the fee.
        base_asset: Canonical base asset of the traded instrument.
        quantity_unit: Unit represented by the position quantity.

    Returns:
        Signed inventory or contract delta, with a base-denominated fee applied
        only when the position itself is measured in the base asset.
    """
    gross_delta = fill_size if side == TradeSideEnum.BUY else -fill_size
    if not _base_fee_reduces_quantity(fill_size, fee, fee_asset, base_asset, quantity_unit):
        return gross_delta
    return gross_delta - fee


def _quote_fee_applies_to_cash(
    fee: float,
    fee_asset: str | None,
    quote_asset: str,
) -> bool:
    """Return whether a fee is denominated in the instrument's quote asset.

    Args:
        fee: Fee quantity reported by the venue.
        fee_asset: Canonical asset in which the venue charged the fee.
        quote_asset: Canonical quote asset of the traded instrument.

    Returns:
        True when the fee is finite and denominated in the resolved quote asset.
    """
    return bool(quote_asset) and fee_asset == quote_asset and math.isfinite(fee)


def _base_fee_in_quote(fill_price: float, fee: float) -> float:
    """Return the quote-currency value of a base-asset fee at the fill price.

    Args:
        fill_price: Execution fill price in the quote currency.
        fee: Base-denominated fee quantity that reduced booked inventory.

    Returns:
        Finite quote-currency fee cost, or ``0.0`` when the price is non-positive
        or the quote valuation is non-finite.
    """
    if not math.isfinite(fill_price) or fill_price <= 0.0:
        return 0.0
    fee_in_quote = fee * fill_price
    if not math.isfinite(fee_in_quote):
        return 0.0
    return fee_in_quote


def cash_fee(
    fill_size: float,
    fee: float,
    fee_asset: str | None,
    instrument: str,
    quantity_unit: str,
) -> float:
    """Return the fee charged against quote cash after asset verification.

    Zero when the fee was booked against base inventory by
    :func:`booked_signed_quantity`, when ``fee`` is non-finite, or when
    ``fee_asset`` does not match the instrument's canonical quote asset
    (preventing third-currency fee credits such as ``KFEE`` or non-quote
    collateral fees from being subtracted 1:1 from quote cash).

    Args:
        fill_size: Gross traded base quantity.
        fee: Fee quantity in ``fee_asset``.
        fee_asset: Canonical asset in which the venue charged the fee.
        instrument: Canonical native instrument symbol.
        quantity_unit: Unit represented by the position quantity.

    Returns:
        ``fee`` when the fee belongs on the quote cash leg, otherwise ``0.0``.
    """
    base_asset = native_base_asset(instrument)
    if _base_fee_reduces_quantity(fill_size, fee, fee_asset, base_asset, quantity_unit):
        return 0.0
    quote_asset = native_quote_asset(instrument)
    if _quote_fee_applies_to_cash(fee, fee_asset, quote_asset):
        return fee
    return 0.0


def resolve_fill_booking(fill: FillBookingInput) -> FillBooking:
    """Resolve signed position delta, quote cash fee, and realized fee together.

    Keeps position quantity, quote cash, and quote realized P&L mutually
    consistent for every fill:

    - Spot base-asset fees that reduce booked base inventory charge ``0.0`` to
      quote cash and realize ``fee * fill_price`` in quote realized P&L.
    - Quote-asset fees leave booked quantity gross and charge ``fee`` to both
      quote cash and quote realized P&L.
    - Third-currency, missing-asset, non-finite, or non-quote collateral fees
      charge ``0.0`` to both quote cash and quote realized P&L so foreign units
      are never mixed 1:1 with quote currency.

    Args:
        fill: Normalized fill inputs for booking resolution.

    Returns:
        A :class:`FillBooking` carrying the resolved signed quantity delta,
        quote cash fee, and quote realized fee.
    """
    base_asset = native_base_asset(fill.instrument)
    quantity_unit = resolve_position_quantity_unit(fill.exchange)
    signed_qty = booked_signed_quantity(
        fill.side,
        fill.fill_size,
        fill.fee,
        fill.fee_asset,
        base_asset,
        quantity_unit,
    )
    if _base_fee_reduces_quantity(
        fill.fill_size, fill.fee, fill.fee_asset, base_asset, quantity_unit
    ):
        return FillBooking(
            signed_quantity=signed_qty,
            cash_fee=0.0,
            realized_fee=_base_fee_in_quote(fill.fill_price, fill.fee),
        )
    charged_cash = cash_fee(
        fill.fill_size,
        fill.fee,
        fill.fee_asset,
        fill.instrument,
        quantity_unit,
    )
    return FillBooking(
        signed_quantity=signed_qty,
        cash_fee=charged_cash,
        realized_fee=charged_cash,
    )
