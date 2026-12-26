"""Position and cash booking rules for execution fills.

Projection calculation versions identify the deterministic folds used to
derive trade projection checkpoints. Changes to a fold must bump the version
of each affected product in the same commit.
That makes older persisted state rebuildable instead of allowing it to pass
as output from the current rules.
"""

import math
from collections.abc import Iterable
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Final
from typing import Literal
from typing import TypeGuard

from loguru import logger

from snapper.core.json_types import JsonValue
from snapper.core.numeric import is_positive_finite
from snapper.core.strategy_order_cap import parse_positive_decimal
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum

type SpotFillFinancing = Literal["spot", "margin", "unknown", "conflict"]
"""Durable financing classification for a Kraken Spot fill."""

type SpotPoolFinancing = Literal["spot", "margin", "unknown"]
"""Active financing regime held by a non-flat Kraken Spot inventory pool."""


class UnusableFillAmountError(ValueError):
    """Raised when a fill's size, price or fee cannot be booked."""


def _is_finite_number(value: object) -> TypeGuard[int | float]:
    """Return True for a finite int or float representable as float, excluding booleans."""
    if not isinstance(value, int | float) or isinstance(value, bool):
        return False
    try:
        return math.isfinite(float(value))
    except OverflowError:
        return False


def cumulative_fill_size_is_usable(size: object) -> TypeGuard[int | float]:
    """Check that a fill's cumulative quantity can safely project to guards and paired legs.

    Args:
        size: Cumulative filled quantity carried on an execution event.

    Returns:
        True for a finite, non-negative, non-boolean number.
    """
    return _is_finite_number(size) and size >= 0


def optional_cumulative_fill_size_is_usable(size: object) -> bool:
    """Check an optional persisted cumulative fill quantity, preserving explicit None.

    Args:
        size: Persisted cumulative filled quantity, or None for legacy observations.

    Returns:
        True when absent (None) or a finite, non-negative, non-boolean number.
    """
    return size is None or cumulative_fill_size_is_usable(size)


@dataclass(frozen=True, slots=True)
class FillUsabilityContext:
    """Optional venue, instrument, side, and fee-asset context for fill staging."""

    instrument: str | None = None
    exchange: str | None = None
    side: str | None = None
    fee_asset: str | None = None
    multiplier: Decimal | float | None = None


def _fill_notional_value(
    size: int | float, price: int | float, multiplier: Decimal | float | None
) -> float | None:
    """Return the exact finite quote notional for a fill, or None on overflow."""
    size_f = float(size)
    price_f = float(price)
    if multiplier is None:
        notional = size_f * price_f
        return notional if math.isfinite(notional) else None
    mult_f = float(multiplier)
    scaled_size = size_f * mult_f
    if not (math.isfinite(mult_f) and math.isfinite(scaled_size)):
        return None
    mult_dec = multiplier if isinstance(multiplier, Decimal) else Decimal(str(multiplier))
    notional = float(Decimal(str(size)) * mult_dec * Decimal(str(price)))
    return notional if math.isfinite(notional) else None


def _fee_amounts_are_usable(
    size: float,
    price: float,
    fee: float,
    notional: float,
    context: FillUsabilityContext | None,
) -> bool:
    """Check that fee-adjusted cash deltas stay finite using actual fee units and side."""
    side_lower = (context.side or "").lower() if context is not None else ""
    if (
        context is not None
        and context.instrument
        and context.exchange
        and side_lower in (TradeSideEnum.BUY, TradeSideEnum.SELL)
    ):
        booking = resolve_fill_booking(
            FillBookingInput(
                instrument=context.instrument,
                exchange=context.exchange,
                side=side_lower,
                fill_size=size,
                fill_price=price,
                fee=fee,
                fee_asset=context.fee_asset,
            )
        )
        cash_delta = (
            notional + booking.cash_fee
            if side_lower == TradeSideEnum.BUY
            else notional - booking.cash_fee
        )
        return (
            math.isfinite(cash_delta)
            and math.isfinite(booking.signed_quantity)
            and math.isfinite(booking.realized_fee)
        )
    return math.isfinite(notional + fee) and math.isfinite(notional - fee)


def fill_scalars_are_usable(size: object, price: object, fee: object) -> bool:
    """Check multiplier-independent fill scalar validity before term lookup.

    Args:
        size: Filled quantity of this fill alone.
        price: Price of this fill alone.
        fee: Signed fee, or None when the venue reported none.

    Returns:
        True when size and price are positive non-boolean finite numbers and
        fee is absent or a finite non-boolean number.
    """
    if not _is_finite_number(size) or not _is_finite_number(price):
        return False
    if not is_positive_finite(size) or not is_positive_finite(price):
        return False
    return fee is None or _is_finite_number(fee)


def fill_amounts_are_usable(
    size: object,
    price: object,
    fee: object,
    *,
    multiplier: Decimal | float | None = None,
    context: FillUsabilityContext | None = None,
) -> bool:
    """Check that a fill can change a position without corrupting it.

    Args:
        size: Filled quantity of this fill alone.
        price: Price of this fill alone.
        fee: Signed fee, or None when the venue reported none.
        multiplier: Optional linear contract multiplier for futures fills.
        context: Optional venue, instrument, side, and fee-asset context so
            quote and base fees are checked in their actual units and side.

    Returns:
        True when size and price are positive, non-boolean finite numbers and
        their multiplier-adjusted notional, scaled quantity, and fee-adjusted
        cash delta stay finite.
    """
    if not fill_scalars_are_usable(size, price, fee):
        return False
    assert isinstance(size, int | float) and isinstance(price, int | float)
    effective_multiplier = (
        context.multiplier if context is not None and context.multiplier is not None else multiplier
    )
    notional = _fill_notional_value(size, price, effective_multiplier)
    if notional is None:
        return False
    if fee is None:
        return True
    assert isinstance(fee, int | float)
    return _fee_amounts_are_usable(float(size), float(price), float(fee), notional, context)


class AmbiguousSpotFinancingError(ValueError):
    """Raised when Kraken Spot financing is unproven or mixes cash and margin pools."""


FLAT_POSITION_TOLERANCE: Final[float] = 1e-12
"""Quantity magnitude at or below which residual position dust snaps to flat."""

SPOT_POOL_DUST_QUANTITY: Final[float] = 1.5e-8
"""Largest Kraken Spot remainder that a differently financed fill may supersede.

Kraken quotes base quantities to eight decimals, so an order rounded to the
venue step can leave one step (``1e-8``) behind. The extra half step absorbs
binary rounding without admitting a two-step remainder.
"""

_BASE_ASSET_QUANTITY_UNIT = "base_asset"
_CONTRACT_QUANTITY_UNIT = "contract_count"
PROJECTION_CALC_VERSION = 5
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
    """Resolved position, cash-fee, realized-fee, and unpriced-fee effects of one fill.

    Attributes:
        signed_quantity: Signed inventory or contract delta booked to the
            position.
        cash_fee: Fee charged against quote-currency cash. Zero when booked
            against base inventory or denominated in a non-quote currency.
        realized_fee: Fee deducted from quote-currency realized P&L. Equals
            ``cash_fee`` for quote-denominated fees, ``fee * fill_price`` when
            a spot base-asset fee reduced booked inventory, and ``0.0`` when
            denominated in an unpriced third currency or non-quote collateral.
        fee_unpriced: True when the fill carried a non-zero or non-finite fee
            that could not be booked in either the base or quote asset.
        unpriced_fee_amount: Raw reported fee quantity when ``fee_unpriced``
            is True, otherwise ``0.0``.
        unpriced_fee_asset: Reported fee asset when ``fee_unpriced`` is True,
            otherwise an empty string.
    """

    signed_quantity: float
    cash_fee: float
    realized_fee: float
    fee_unpriced: bool = False
    unpriced_fee_amount: float = 0.0
    unpriced_fee_asset: str = ""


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


def fill_allows_short(
    exchange: str,
    *,
    spot_financing: SpotFillFinancing | None = None,
    leverage: int | None = None,
) -> bool:
    """Return whether a fill on this venue and financing may open or deepen a short.

    Derivative venues (Kraken Futures) and practice venues (Paper) allow short
    positions without a per-order leverage parameter. Kraken Spot allows a
    short only when durable financing is proven ``"margin"`` (or, for direct
    in-memory calls without durable financing, an explicit positive integer
    margin leverage); an unleveraged spot sale delivers pre-existing cash
    inventory and cannot establish a short. Pure cash venues (Walutomat,
    Kraken Equities, or any unknown venue) never allow shorts.

    Args:
        exchange: Immutable execution venue identity.
        spot_financing: Durable scoped financing classification when resolved
            from persistence (``"spot"``, ``"margin"``, or ``"unknown"``).
        leverage: Direct in-memory order margin leverage when ``spot_financing``
            is omitted.

    Returns:
        ``True`` when the fill may open or deepen a negative position,
        ``False`` when negative overshoot must clamp at flat.
    """
    if exchange in (ExchangeEnum.KRAKEN_FUTURES, ExchangeEnum.PAPER):
        return True
    if exchange == ExchangeEnum.KRAKEN:
        if spot_financing is not None:
            return spot_financing == "margin"
        return type(leverage) is int and leverage > 0
    return False


def clamp_signed_quantity(
    position_qty: float,
    signed_qty: float,
    *,
    allow_short: bool,
) -> float:
    """Clamp an unleveraged spot SELL delta so it cannot create or deepen a short.

    When a cash spot sale exceeds Snapper's recorded long inventory (for example
    selling coins already held on the venue before tracking began), only the
    recorded long portion closes recorded inventory; the excess was delivered
    from unrecorded cash holdings and must not open a phantom short. Non-finite
    operands pass through unchanged so downstream integrity checks still catch
    corrupt ledger values.

    Args:
        position_qty: Signed position quantity before the fill.
        signed_qty: Booked signed quantity delta before short-capability clamping.
        allow_short: Whether the fill is permitted to open or deepen a short.

    Returns:
        Effective signed quantity delta safe to apply to the position pool.
    """
    if (
        allow_short
        or not math.isfinite(position_qty)
        or not math.isfinite(signed_qty)
        or signed_qty >= 0.0
    ):
        return signed_qty
    if position_qty <= 0.0:
        return 0.0
    if position_qty + signed_qty < 0.0:
        return -position_qty
    return signed_qty


def resolve_effective_signed_quantity(
    exchange: str,
    position_qty: float,
    signed_qty: float,
    *,
    spot_financing: SpotFillFinancing | None = None,
    leverage: int | None = None,
) -> float:
    """Resolve effective signed delta while failing closed on ambiguous spot sells.

    Proven cash spot sales exceeding recorded inventory clamp at flat so
    unrecorded holdings never open a phantom short. Proven margin spot sales,
    futures fills, and paper fills pass through unchanged. When durable
    financing evidence for a Kraken Spot sale is missing or contradictory
    (``spot_financing == "unknown"``) and the sale would cross below zero,
    raises :class:`AmbiguousSpotFinancingError` so the caller holds the shard
    or timeline for reconciliation instead of guessing cash or margin.

    Args:
        exchange: Immutable execution venue identity.
        position_qty: Signed position quantity before the fill.
        signed_qty: Booked signed quantity delta before short-capability clamping.
        spot_financing: Durable scoped financing classification when available.
        leverage: Direct in-memory margin leverage when ``spot_financing`` is omitted.

    Returns:
        Effective signed quantity delta safe to apply to the position pool.

    Raises:
        AmbiguousSpotFinancingError: If a Kraken Spot sale with unproven
            financing would create or deepen a negative position.
    """
    if exchange == ExchangeEnum.KRAKEN and spot_financing == "conflict":
        raise AmbiguousSpotFinancingError(
            "Kraken Spot fill has conflicting cash/margin financing witnesses"
        )
    if (
        exchange == ExchangeEnum.KRAKEN
        and spot_financing == "unknown"
        and math.isfinite(position_qty)
        and math.isfinite(signed_qty)
        and signed_qty < 0.0
        and position_qty + signed_qty <= -FLAT_POSITION_TOLERANCE
    ):
        raise AmbiguousSpotFinancingError(
            "Kraken Spot sell exceeding recorded inventory has unproven financing"
        )
    allow_short = fill_allows_short(
        exchange,
        spot_financing=spot_financing,
        leverage=leverage,
    )
    return clamp_signed_quantity(position_qty, signed_qty, allow_short=allow_short)


CORRECTIVE_EXEC_ID_PREFIX: Final[str] = "recon-"
"""Prefix of the synthetic execution id that a corrective fill carries."""

AGGREGATED_FILL_KEY: Final[str] = "aggregated_fill"
"""Payload key of a stored fill that covers more than its venue execution."""


def recorded_fee_entries(entries: Iterable[JsonValue]) -> list[JsonValue]:
    """Return the fee entries of a stored fill payload without the aggregate mark."""
    return [
        entry for entry in entries if not (isinstance(entry, dict) and AGGREGATED_FILL_KEY in entry)
    ]


def proven_fill_time(
    fill_ids: Iterable[str | None], payload: str | None, reported_at: datetime | None
) -> datetime | None:
    """Return the venue time of a fill, or ``None`` when it doesn't date the whole fill.

    A corrective fill carries the opening time of its order or the local clock.
    A fill that absorbed a missed execution carries only the time of the newest
    one. Neither shows on which side of another fill the quantity belongs.

    Args:
        fill_ids: Execution and trade ids of the fill.
        payload: Stored payload of the durable fill event.
        reported_at: Time stamped on the fill.

    Returns:
        The reported time if it is an aware time of one venue execution.
    """
    if reported_at is None or reported_at.tzinfo is None:
        return None
    if any((fill_id or "").startswith(CORRECTIVE_EXEC_ID_PREFIX) for fill_id in fill_ids):
        return None
    return None if f'"{AGGREGATED_FILL_KEY}"' in (payload or "") else reported_at


@dataclass(frozen=True)
class UncoveredSale:
    """Part of a cash sale that exceeded the recorded inventory.

    Attributes:
        quantity: Sold base quantity that still matches no purchase.
        price: Sale price in the quote currency.
        sold_at: Proven venue time of the sale, or ``None``.
        alone: True while the sale met a flat position and nothing was booked
            since. Only then does a larger late purchase leave a rest whose
            entry price is known.
        settled: True once a late purchase was matched with the sale. The sale
            is then kept even with no quantity left, because a fill that turns
            out to be older still would change the result already booked.
    """

    quantity: float
    price: float
    sold_at: datetime | None
    alone: bool
    settled: bool = False


type UncoveredSales = tuple[UncoveredSale, ...]
"""Uncovered cash sales of one shard, oldest first."""


@dataclass(frozen=True)
class CashFillTerms:
    """What decides whether a fill can belong to an uncovered cash sale.

    Attributes:
        exchange: Immutable execution venue identity.
        spot_financing: Durable financing classification of the fill.
        price: Execution price in the quote currency.
        executed_at: Venue time from :func:`proven_fill_time`.
    """

    exchange: str
    spot_financing: SpotFillFinancing | None
    price: float
    executed_at: datetime | None

    @property
    def is_cash(self) -> bool:
        """Return whether this is a proven Kraken Spot cash fill."""
        return self.exchange == ExchangeEnum.KRAKEN and self.spot_financing == "spot"


@dataclass(frozen=True)
class LatePurchase:
    """Result of matching one fill with earlier booked, uncovered sales.

    Attributes:
        signed_quantity: Signed quantity that is still to be booked.
        realized_pnl: Result of the matched quantity before fees.
        uncovered_sales: Uncovered sales that remain.
    """

    signed_quantity: float
    realized_pnl: float
    uncovered_sales: UncoveredSales


class UnresolvedLatePurchaseError(AmbiguousSpotFinancingError):
    """Raised when the arrival order leaves the entry price or the result unproven."""


def _refuse_sale_older_than_a_settled_one(terms: CashFillTerms, sales: UncoveredSales) -> None:
    """Refuse a sale that may have used the purchase a newer sale was settled with."""
    if any(
        sale.settled
        and (terms.executed_at is None or sale.sold_at is None or terms.executed_at <= sale.sold_at)
        for sale in sales
    ):
        raise UnresolvedLatePurchaseError(
            "Cash sale may precede a sale that a late purchase already settled"
        )


def _is_late_for(bought_at: datetime | None, sale: UncoveredSale) -> bool:
    """Return whether a purchase precedes a sale, refusing an unproven order."""
    if bought_at is None or sale.sold_at is None or bought_at == sale.sold_at:
        raise UnresolvedLatePurchaseError(
            "Cash purchase and an uncovered sale have no proven order in time"
        )
    return bought_at < sale.sold_at


def settle_late_purchase(
    terms: CashFillTerms, signed_qty: float, sales: UncoveredSales
) -> LatePurchase:
    """Match a purchase that arrives after the sale it paid for.

    A lost private stream can deliver a purchase after the sale of the same
    coins. The sale was then booked against a flat position and clamped, so
    booking the purchase in full would leave a position the venue doesn't hold.
    A cash purchase with an earlier venue time than an uncovered sale therefore
    settles that sale first. Only the rest changes the position.

    A purchase made after the sale is new inventory and matches nothing. Margin
    fills and unproven financing match nothing either.

    A purchase that the sales use up closes every lot, so its result doesn't
    depend on the order. If a rest stays open, its average entry price does. It
    is known only for a single sale that met a flat position with nothing booked
    since. The shard is held instead of showing a wrong entry price or result
    for every other rest, for a fill whose order in time isn't proven, and for a
    fill older than a sale that was already settled.

    Args:
        terms: Venue, financing, price and proven time of the fill.
        signed_qty: Booked signed quantity of the fill.
        sales: Uncovered sales of the shard, oldest first.

    Returns:
        The quantity left to book, the realized result and the remaining sales.

    Raises:
        UnresolvedLatePurchaseError: If the entry price or result isn't provable.
    """
    if not sales or not terms.is_cash:
        return LatePurchase(signed_qty, 0.0, sales)
    if signed_qty < 0.0:
        _refuse_sale_older_than_a_settled_one(terms, sales)
    if not signed_qty > 0.0:
        return LatePurchase(signed_qty, 0.0, sales)
    left = signed_qty
    realized = 0.0
    late = False
    remaining: list[UncoveredSale] = []
    for sale in sales:
        if not _is_late_for(terms.executed_at, sale):
            remaining.append(sale)
            continue
        late = True
        matched = min(left, sale.quantity)
        left -= matched
        realized += matched * (sale.price - terms.price)
        remaining.append(
            replace(sale, quantity=sale.quantity - matched, settled=sale.settled or matched > 0.0)
        )
    if left < FLAT_POSITION_TOLERANCE:
        left = 0.0
    if late and left > 0.0 and not (len(sales) == 1 and sales[0].alone):
        raise UnresolvedLatePurchaseError(
            "Late cash purchase exceeds the sales it settles and its entry price is unproven"
        )
    return LatePurchase(left, realized, tuple(remaining))


def remember_uncovered_sale(
    terms: CashFillTerms, signed_qty: float, effective_qty: float, sales: UncoveredSales
) -> UncoveredSales:
    """Keep the part of a cash sale that the clamp at flat left out.

    Args:
        terms: Venue, financing, price and proven time of the fill.
        signed_qty: Booked signed quantity before clamping.
        effective_qty: Signed quantity that was applied to the position.
        sales: Uncovered sales known before this fill.

    Returns:
        The sales in time order, with this one added when it is a proven cash
        sale that exceeds the position. Sales from before this fill are no
        longer alone.
    """
    known = tuple(replace(sale, alone=False) for sale in sales)
    excess = effective_qty - signed_qty
    if not terms.is_cash or signed_qty >= 0.0 or not excess >= FLAT_POSITION_TOLERANCE:
        return known
    alone = not sales and effective_qty >= 0.0
    sale = UncoveredSale(excess, terms.price, terms.executed_at, alone)
    undated = datetime.min.replace(tzinfo=UTC)
    return tuple(sorted((*known, sale), key=lambda item: item.sold_at or undated))


def spot_pool_before_fill(
    exchange: str,
    position_qty: float,
    pool_spot_financing: SpotPoolFinancing | None,
    spot_financing: SpotFillFinancing | None,
) -> tuple[float, SpotPoolFinancing | None]:
    """Return the pool a fill books against, ending a superseded dust cycle.

    Selling a position rounded to the venue step can leave one step of
    inventory, which keeps the pool open under its original financing. Cash
    holdings and margin positions are separate venue inventories, so a later
    fill with the other financing never trades that remainder: it starts its
    own cycle from flat. The remainder is dropped from the projection and stays
    in the venue account.

    Only proven and different financing on both sides ends the cycle. Larger
    remainders and ``unknown`` or ``conflict`` evidence are returned unchanged
    so :func:`validate_spot_pool_financing` still refuses them.

    Args:
        exchange: Immutable execution venue identity.
        position_qty: Signed position quantity held before the fill.
        pool_spot_financing: Active financing of the open pool, when known.
        spot_financing: Durable financing classification of the incoming fill.

    Returns:
        ``(0.0, None)`` when the fill supersedes a dust remainder, otherwise
        the unchanged quantity and financing.
    """
    unchanged = (position_qty, pool_spot_financing)
    if exchange != ExchangeEnum.KRAKEN or spot_financing not in ("spot", "margin"):
        return unchanged
    if not FLAT_POSITION_TOLERANCE <= abs(position_qty) <= SPOT_POOL_DUST_QUANTITY:
        return unchanged
    active = "margin" if pool_spot_financing is None and position_qty < 0 else pool_spot_financing
    if active not in ("spot", "margin") or active == spot_financing:
        return unchanged
    return 0.0, None


def validate_spot_pool_financing(
    exchange: str,
    position_qty: float,
    pool_spot_financing: SpotPoolFinancing | None,
    spot_financing: SpotFillFinancing | None,
) -> None:
    """Reject Kraken Spot fills that mix cash and margin on one active inventory pool.

    On Kraken Spot, cash wallet holdings and margin positions are distinct
    exchange inventories. Applying a cash fill against an open margin position
    (or a margin fill against an open cash position) within a single netted
    shard would corrupt position quantity and realized P&L. Callers must fail
    closed rather than blending the two regimes.

    Args:
        exchange: Immutable execution venue identity.
        position_qty: Signed position quantity held before the fill.
        pool_spot_financing: Proven active financing of the open Kraken Spot
            pool, or ``None`` when flat or unspecified.
        spot_financing: Durable financing classification of the incoming fill.

    Raises:
        AmbiguousSpotFinancingError: If the incoming fill conflicts with an
            open Kraken Spot pool's financing regime.
    """
    if exchange != ExchangeEnum.KRAKEN:
        return
    if spot_financing == "conflict":
        raise AmbiguousSpotFinancingError(
            "Kraken Spot fill has conflicting cash/margin financing witnesses"
        )
    if not math.isfinite(position_qty) or abs(position_qty) < FLAT_POSITION_TOLERANCE:
        return
    active_financing: SpotPoolFinancing | None = (
        "margin"
        if pool_spot_financing is None and position_qty <= -FLAT_POSITION_TOLERANCE
        else pool_spot_financing
    )
    if active_financing is None or spot_financing is None:
        return
    if spot_financing != active_financing:
        raise AmbiguousSpotFinancingError(
            "Kraken Spot fill financing conflicts with open position pool financing"
        )


def next_spot_pool_financing(
    exchange: str,
    new_qty: float,
    pool_spot_financing: SpotPoolFinancing | None,
    spot_financing: SpotFillFinancing | None,
) -> SpotPoolFinancing | None:
    """Return the active Kraken Spot pool financing after applying a fill.

    Flattening a position clears the active financing so a subsequent cycle may
    legitimately open in either cash or margin mode without conflict.

    Args:
        exchange: Immutable execution venue identity.
        new_qty: Signed position quantity after applying the fill.
        pool_spot_financing: Active financing before the fill.
        spot_financing: Durable financing classification of the applied fill.

    Returns:
        Updated active pool financing, or ``None`` when flat, non-Kraken Spot,
        or unspecified.
    """
    if (
        exchange != ExchangeEnum.KRAKEN
        or not math.isfinite(new_qty)
        or abs(new_qty) < FLAT_POSITION_TOLERANCE
    ):
        return None
    if pool_spot_financing is not None:
        return pool_spot_financing
    if spot_financing == "spot":
        return "spot"
    if spot_financing == "margin" or new_qty <= -FLAT_POSITION_TOLERANCE:
        return "margin"
    if spot_financing == "unknown":
        return "unknown"
    return None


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
    return fee_asset == base_asset and math.isfinite(fee) and fee < fill_size


def _base_fee_applies_to_side(
    gross_delta: float,
    fee: float,
    fee_asset: str | None,
    base_asset: str,
    quantity_unit: str,
) -> bool:
    """Return whether a base-asset fee folds finitely into one signed fill delta."""
    return _base_fee_reduces_quantity(
        abs(gross_delta), fee, fee_asset, base_asset, quantity_unit
    ) and math.isfinite(gross_delta - fee)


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
    if not _base_fee_applies_to_side(gross_delta, fee, fee_asset, base_asset, quantity_unit):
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


def _fee_requires_booking(fee: float) -> bool:
    """Return whether a reported fill fee is non-zero or non-finite.

    Args:
        fee: Raw fee quantity reported by the venue.

    Returns:
        True when the fee is non-finite or non-zero, False for an exact zero
        fee.
    """
    return not math.isfinite(fee) or not math.isclose(fee, 0.0, abs_tol=0.0)


def record_unpriced_fee(
    instrument: str,
    booking: FillBooking,
    unpriced_fees: dict[str, float],
) -> bool:
    """Log an unpriced fill fee and accumulate it on the position map.

    Args:
        instrument: Canonical native instrument symbol of the fill.
        booking: Resolved fill booking from :func:`resolve_fill_booking`.
        unpriced_fees: Mutable per-position accumulator keyed by fee asset.

    Returns:
        True when ``booking`` carried an unpriced fee, False otherwise.
    """
    if not booking.fee_unpriced:
        return False
    asset_key = booking.unpriced_fee_asset or "UNKNOWN"
    if math.isfinite(booking.unpriced_fee_amount):
        unpriced_fees[asset_key] = unpriced_fees.get(asset_key, 0.0) + booking.unpriced_fee_amount
    logger.warning(
        "Unpriced fill fee on {}: amount={} fee_asset={!r}; "
        "position fee accounting marked incomplete",
        instrument,
        booking.unpriced_fee_amount,
        booking.unpriced_fee_asset,
    )
    return True


def resolve_fill_booking(fill: FillBookingInput) -> FillBooking:
    """Resolve signed position delta, quote cash fee, and realized fee together.

    Keeps position quantity, quote cash, and quote realized P&L mutually
    consistent for every fill:

    - Spot base-asset fees that reduce booked base inventory charge ``0.0`` to
      quote cash and realize ``fee * fill_price`` in quote realized P&L (or
      flag ``fee_unpriced=True`` when the quote valuation cannot be computed).
    - Quote-asset fees leave booked quantity gross and charge ``fee`` to both
      quote cash and quote realized P&L.
    - Third-currency, missing-asset, non-finite, or non-quote collateral fees
      charge ``0.0`` to both quote cash and quote realized P&L so foreign units
      are never mixed 1:1 with quote currency, and set ``fee_unpriced=True``
      so callers log and mark the position's fee accounting incomplete instead
      of silently treating the charge as zero.

    Args:
        fill: Normalized fill inputs for booking resolution.

    Returns:
        A :class:`FillBooking` carrying the resolved signed quantity delta,
        quote cash fee, quote realized fee, and unpriced-fee metadata.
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
    gross_delta = fill.fill_size if fill.side == TradeSideEnum.BUY else -fill.fill_size
    if _base_fee_applies_to_side(gross_delta, fill.fee, fill.fee_asset, base_asset, quantity_unit):
        realized = _base_fee_in_quote(fill.fill_price, fill.fee)
        if _fee_requires_booking(fill.fee) and math.isclose(realized, 0.0, abs_tol=0.0):
            return FillBooking(
                signed_quantity=signed_qty,
                cash_fee=0.0,
                realized_fee=0.0,
                fee_unpriced=True,
                unpriced_fee_amount=fill.fee,
                unpriced_fee_asset=fill.fee_asset or "",
            )
        return FillBooking(
            signed_quantity=signed_qty,
            cash_fee=0.0,
            realized_fee=realized,
        )
    quote_asset = native_quote_asset(fill.instrument)
    if _quote_fee_applies_to_cash(fill.fee, fill.fee_asset, quote_asset):
        return FillBooking(
            signed_quantity=signed_qty,
            cash_fee=fill.fee,
            realized_fee=fill.fee,
        )
    if _fee_requires_booking(fill.fee):
        return FillBooking(
            signed_quantity=signed_qty,
            cash_fee=0.0,
            realized_fee=0.0,
            fee_unpriced=True,
            unpriced_fee_amount=fill.fee,
            unpriced_fee_asset=fill.fee_asset or "",
        )
    return FillBooking(
        signed_quantity=signed_qty,
        cash_fee=0.0,
        realized_fee=0.0,
    )
