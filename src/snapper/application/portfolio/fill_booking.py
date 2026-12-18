"""Position and cash booking rules for execution fills.

Projection calculation versions identify the deterministic folds used to
derive trade projection checkpoints. Changes to a fold must bump the version
of each affected product in the same commit.
That makes older persisted state rebuildable instead of allowing it to pass
as output from the current rules.
"""

import math
from decimal import Decimal
from typing import Final
from typing import Literal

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


def fill_amounts_are_usable(size: object, price: object, fee: object) -> bool:
    """Check that a fill can change a position without corrupting it.

    Args:
        size: Filled quantity of this fill alone.
        price: Price of this fill alone.
        fee: Signed fee, or None when the venue reported none.

    Returns:
        True when size and price are positive, and they, their product and the
        fee are finite.
    """
    if not isinstance(size, int | float) or not isinstance(price, int | float):
        return False
    if fee is not None and not (isinstance(fee, int | float) and math.isfinite(fee)):
        return False
    return is_positive_finite(size) and is_positive_finite(price) and math.isfinite(size * price)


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
PROJECTION_CALC_VERSION = 4
FUTURES_PROJECTION_CALC_VERSION = 3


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


def cash_fee(
    fill_size: float,
    fee: float,
    fee_asset: str | None,
    base_asset: str,
    quantity_unit: str,
) -> float:
    """Return the fee charged against the cash leg after base-asset booking.

    Zero exactly when the fee was booked against base inventory by
    :func:`booked_signed_quantity`, so a base-asset fee is never subtracted from
    both position quantity and cash; otherwise the full fee, which the cash leg
    charges as a quote-denominated cost.

    Args:
        fill_size: Gross traded base quantity.
        fee: Fee quantity in ``fee_asset``.
        fee_asset: Canonical asset in which the venue charged the fee.
        base_asset: Canonical base asset of the traded instrument.
        quantity_unit: Unit represented by the position quantity.

    Returns:
        ``0.0`` when the fee reduced booked base quantity, otherwise ``fee``.
    """
    if _base_fee_reduces_quantity(fill_size, fee, fee_asset, base_asset, quantity_unit):
        return 0.0
    return fee
