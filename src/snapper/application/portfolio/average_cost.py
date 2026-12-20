"""Pure volume-weighted average-cost position accounting kernel.

Single source of truth for the average-cost position transition shared by the
live ``TradeService`` projection (the authoritative fill-derived position feed)
and the P&L timeline reconstruction (``pnl_timeline``). Routing both through this
kernel is what makes the timeline's realized/unrealized decomposition provably
consistent with the ``positions`` surface, since that surface is written from the
same ``TradeService`` projection. ``PortfolioTracker`` keeps a legacy in-memory
copy of the same VWAP / reduce / flip math for the engine's local cash view; it
is not the durable positions source and is left on its own copy for now.

The kernel is fee-exclusive and funding-exclusive: :attr:`PoolFillOutcome.
realized_delta` is price-realized profit and loss only. Execution fees and
funding accruals are tracked separately by the callers: ``TradeService`` folds
quote/base execution fees and funding accruals downstream into
``Position.realized_pnl``, while ``pnl_timeline`` tracks ``realized_pnl``,
``fee_pnl``, and ``accrual_pnl`` in distinct columns.

The flat threshold is ``1e-12`` to match the zero-snap the legacy call sites
used, so quantities below it are indistinguishable from flat.
"""

import math
from dataclasses import dataclass
from decimal import Decimal
from typing import Final
from typing import Literal

FLAT_EPSILON: Final[float] = 1e-12
"""Absolute quantity at or below which a position is treated as flat."""

CycleTransition = Literal["open", "close", "flip", "scale_up"]
"""Lifecycle transition a single fill induces on the open cycle."""


@dataclass(frozen=True)
class PoolFillOutcome:
    """Result of applying one fill to an average-cost pool.

    Attributes:
        position_qty: Signed position quantity after the fill, snapped to
            exactly ``0.0`` when within :data:`FLAT_EPSILON` of flat.
        entry_price: Volume-weighted average entry price after the fill, or
            ``None`` when the resulting position is flat.
        realized_delta: Price-realized profit and loss produced by this fill
            alone (fee-exclusive, funding-exclusive). Non-zero only for the
            portion of the fill that closed pre-fill inventory.
        closed_qty: Quantity of the pre-fill pool this fill closed. Allocated
            pro-rata against the pre-fill origin/strategy weights by attribution
            consumers. Zero for a pure position-increasing fill.
        added_qty: Quantity this fill added to a same-direction side, or the
            overshoot quantity that opened the new side on a flip. Assigned to
            the incoming fill's origin bucket by attribution consumers.
        transition: Cycle lifecycle classification, or ``None`` when the fill
            required no cycle boundary change (flat-to-flat or scale-down/hold).
        opened_new_side: ``True`` when the fill established a fresh open side —
            opening from flat or the overshoot side of a flip — which the live
            projection uses to stamp the open-cycle timestamp.
    """

    position_qty: float
    entry_price: float | None
    realized_delta: float
    closed_qty: float
    added_qty: float
    transition: CycleTransition | None
    opened_new_side: bool


@dataclass(frozen=True)
class _FillAccounting:
    """Intermediate entry-price and quantity accounting for one fill."""

    entry_price: float | None
    realized_delta: float
    closed_qty: float
    added_qty: float
    opened_new_side: bool


def classify_transition(old_qty: float, new_qty: float) -> CycleTransition | None:
    """Classify a signed position change into a cycle lifecycle transition.

    Pure helper with no side effects. ``open``: flat became non-flat. ``close``:
    non-flat returned to flat. ``flip``: direction reversed in a single fill.
    ``scale_up``: same direction with strictly larger absolute quantity.
    ``None``: flat-to-flat, or a scale-down / hold where the absolute quantity
    did not grow. The epsilon matches :data:`FLAT_EPSILON`.

    Args:
        old_qty: Signed position quantity before the fill.
        new_qty: Signed position quantity after the fill.

    Returns:
        The transition label, or ``None`` when no cycle boundary changed.
    """
    old_flat = abs(old_qty) < FLAT_EPSILON
    new_flat = abs(new_qty) < FLAT_EPSILON
    if old_flat and new_flat:
        return None
    if old_flat:
        return "open"
    if new_flat:
        return "close"
    same_sign = (old_qty > 0.0) == (new_qty > 0.0)
    if not same_sign:
        return "flip"
    if abs(new_qty) > abs(old_qty):
        return "scale_up"
    return None


def fill_notional(
    size: float,
    price: float,
    multiplier: Decimal | float | None = None,
) -> float:
    """Compute quote notional identically across live portfolio and replay projections.

    Args:
        size: Unsigned fill quantity.
        price: Execution price.
        multiplier: Optional linear contract multiplier (Decimal or float).

    Returns:
        Quote notional in float64 using Decimal multiplication whenever a
        contract multiplier is supplied so live and replay match bit-for-bit.
    """
    if multiplier is None:
        return size * price
    mult_dec = multiplier if isinstance(multiplier, Decimal) else Decimal(str(multiplier))
    return float(Decimal(str(size)) * mult_dec * Decimal(str(price)))


def weighted_average_price(
    old_qty: float,
    old_price: float,
    added_qty: float,
    fill_price: float,
) -> float:
    """Compute an overflow- and cancellation-safe volume-weighted average entry price.

    Evaluates ``(old_qty * old_price + added_qty * fill_price) / (old_qty + added_qty)``
    with exact IEEE-754 float-to-Decimal conversion so large-notional legs never
    overflow float64 intermediates and dominant added legs at lower prices never
    suffer catastrophic cancellation.

    Args:
        old_qty: Existing unsigned inventory quantity.
        old_price: Existing average entry price.
        added_qty: Additional unsigned quantity in the same direction.
        fill_price: Execution price of the added fill.

    Returns:
        Volume-weighted average entry price.
    """
    new_qty = old_qty + added_qty
    if new_qty <= 0.0:
        return fill_price
    if not math.isfinite(new_qty):
        return new_qty
    d_old_q = Decimal.from_float(old_qty)
    d_old_p = Decimal.from_float(old_price)
    d_add_q = Decimal.from_float(added_qty)
    d_fill_p = Decimal.from_float(fill_price)
    return float((d_old_q * d_old_p + d_add_q * d_fill_p) / (d_old_q + d_add_q))


def scaled_realized_close_pnl(
    position_qty: float,
    entry_price: float | None,
    close_qty: float,
    fill_price: float,
    multiplier: Decimal | float | None = None,
) -> float:
    """Compute realized price P&L for a closing fill without pre-multiplier overflow.

    Guards exact-zero unit P&L (preventing ``inf * 0.0`` NaN) and uses one
    unified Decimal calculation whenever a contract multiplier is supplied so
    live portfolio and replay projections never diverge at float boundaries.

    Args:
        position_qty: Signed pre-fill position quantity.
        entry_price: Pre-fill average entry price, or None when flat.
        close_qty: Unsigned quantity closed by the fill.
        fill_price: Execution price of the closing fill.
        multiplier: Optional linear contract multiplier (Decimal or float).

    Returns:
        Realized price P&L in quote currency.
    """
    if entry_price is None or close_qty <= 0.0:
        return 0.0
    pnl_per_unit = entry_price - fill_price if position_qty < 0.0 else fill_price - entry_price
    if math.isclose(pnl_per_unit, 0.0, abs_tol=0.0):
        return 0.0
    if multiplier is None:
        return close_qty * pnl_per_unit
    mult_dec = multiplier if isinstance(multiplier, Decimal) else Decimal(str(multiplier))
    unit_diff = (
        Decimal(str(entry_price)) - Decimal(str(fill_price))
        if position_qty < 0.0
        else Decimal(str(fill_price)) - Decimal(str(entry_price))
    )
    return float(Decimal(str(close_qty)) * unit_diff * mult_dec)


def _increasing_fill(
    position_qty: float,
    entry_price: float | None,
    fill_size: float,
    fill_price: float,
) -> _FillAccounting:
    """Resolve accounting for a same-direction or flat-opening fill."""
    old_qty = abs(position_qty)
    new_abs = old_qty + fill_size
    if entry_price is not None and old_qty > 0.0 and new_abs > 0.0:
        new_entry = weighted_average_price(old_qty, entry_price, fill_size, fill_price)
        opened_new_side = False
    else:
        new_entry = fill_price
        opened_new_side = True
    return _FillAccounting(new_entry, 0.0, 0.0, fill_size, opened_new_side)


def _decreasing_fill(
    position_qty: float,
    entry_price: float | None,
    fill_size: float,
    fill_price: float,
) -> _FillAccounting:
    """Resolve accounting for a reducing, closing, or flipping fill."""
    close_qty = min(fill_size, abs(position_qty))
    overshoot = fill_size - close_qty
    realized_delta = scaled_realized_close_pnl(position_qty, entry_price, close_qty, fill_price)
    new_entry: float | None
    if overshoot > FLAT_EPSILON:
        new_entry = fill_price
        opened_new_side = True
    else:
        new_entry = entry_price
        opened_new_side = False
    return _FillAccounting(
        new_entry,
        realized_delta,
        close_qty,
        overshoot,
        opened_new_side,
    )


def apply_fill(
    position_qty: float,
    entry_price: float | None,
    signed_qty: float,
    fill_size: float,
    fill_price: float,
) -> PoolFillOutcome:
    """Apply one fill to an average-cost pool and return the transition outcome.

    Reproduces the legacy ``TradeService._update_position`` /
    ``PortfolioTracker.update_fill`` position math exactly: same-direction fills
    recompute the weighted-average entry over absolute quantity; opposite-
    direction fills realize price P&L on the closed portion (sign-aware for
    shorts) and reset the entry to the fill price only on overshoot; the
    resulting quantity is snapped to flat within :data:`FLAT_EPSILON`.

    Args:
        position_qty: Signed position quantity before the fill.
        entry_price: Weighted-average entry price before the fill, or ``None``
            when the pre-fill position is flat.
        signed_qty: Fill quantity with sign — positive for BUY, negative for
            SELL.
        fill_size: Unsigned fill quantity (``abs(signed_qty)``).
        fill_price: Execution price of the fill.

    Returns:
        The :class:`PoolFillOutcome` describing the post-fill pool and the
        per-fill realized/closed/added decomposition.
    """
    is_increasing = (position_qty >= 0.0 and signed_qty > 0.0) or (
        position_qty <= 0.0 and signed_qty < 0.0
    )
    if is_increasing:
        accounting = _increasing_fill(position_qty, entry_price, fill_size, fill_price)
    else:
        accounting = _decreasing_fill(position_qty, entry_price, fill_size, fill_price)

    new_qty = position_qty + signed_qty
    if abs(new_qty) < FLAT_EPSILON:
        new_qty = 0.0
        accounting = _FillAccounting(
            None,
            accounting.realized_delta,
            accounting.closed_qty,
            accounting.added_qty,
            accounting.opened_new_side,
        )
    transition = classify_transition(position_qty, new_qty)
    return PoolFillOutcome(
        position_qty=new_qty,
        entry_price=accounting.entry_price,
        realized_delta=accounting.realized_delta,
        closed_qty=accounting.closed_qty,
        added_qty=accounting.added_qty,
        transition=transition,
        opened_new_side=accounting.opened_new_side,
    )
