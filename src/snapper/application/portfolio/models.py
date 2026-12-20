"""Portfolio tracking models module.

This module provides portfolio and position tracking for the trading system.
It maintains cash balances, position states, and calculates realized PnL.
"""

import math
from dataclasses import dataclass
from dataclasses import field
from decimal import Decimal
from typing import Final

from snapper.application.portfolio.average_cost import fill_notional
from snapper.application.portfolio.average_cost import scaled_realized_close_pnl
from snapper.application.portfolio.average_cost import weighted_average_price
from snapper.application.portfolio.fill_booking import FillBooking
from snapper.application.portfolio.fill_booking import FillBookingInput
from snapper.application.portfolio.fill_booking import record_unpriced_fee
from snapper.core.types import TradeSideEnum

EPSILON_MICRO: Final[float] = 1e-6
"""Tolerance for clamping very small positive cash values."""

EPSILON_NANO: Final[float] = 1e-9
"""Tolerance for detecting near-zero negatives and division guards."""

EPSILON_PICO: Final[float] = 1e-12
"""Threshold below which a position is considered fully closed."""


@dataclass
class PositionStateModel:
    """State of a single position in an instrument.

    Tracks quantity, average entry price, and realized profit/loss.

    Attributes:
        quantity: Current position size (positive = long, negative = short).
        average_price: Volume-weighted average entry price.
        realized_pnl: Total realized profit/loss from closed trades.
        fee_accounting_incomplete: True when at least one fill carried an
            unpriced non-quote/non-base fee that could not be deducted in quote
            currency.
        unpriced_fees: Cumulative unpriced fee amounts keyed by reported asset
            (or ``"UNKNOWN"`` when the fee asset was empty).
    """

    quantity: float = 0.0
    average_price: float = 0.0
    realized_pnl: float = 0.0
    fee_accounting_incomplete: bool = False
    unpriced_fees: dict[str, float] = field(default_factory=dict)


class PortfolioTracker:
    """Tracks portfolio cash, positions, and calculates equity.

    Maintains a simple portfolio model with:
    - Cash balance (updated on fills)
    - Position states per instrument
    - Turnover tracking

    Attributes:
        cash: Available cash balance.
        positions: Dict mapping instrument to PositionStateModel.
        turnover: Total trading volume (notional).
    """

    def __init__(self, cash: float = 10_000.0) -> None:
        """Initialize portfolio tracker.

        Args:
            cash: Initial cash balance. Defaults to 10,000.
        """
        self.cash = cash
        self.positions: dict[str, PositionStateModel] = {}
        self.contract_multipliers: dict[str, float] = {}
        self._contract_multiplier_decimals: dict[str, Decimal] = {}
        self.turnover: float = 0.0

    def set_contract_multiplier(self, instrument: str, multiplier: float | Decimal) -> None:
        """Register the base-asset contract multiplier for an instrument.

        Args:
            instrument: Symbol whose positions are denominated in contracts.
            multiplier: Base-asset units represented by one contract.
        """
        self.contract_multipliers[instrument] = float(multiplier)
        self._contract_multiplier_decimals[instrument] = (
            multiplier if isinstance(multiplier, Decimal) else Decimal(str(multiplier))
        )

    def _contract_multiplier(self, instrument: str) -> float:
        """Return the registered contract multiplier for an instrument."""
        return self.contract_multipliers.get(instrument, 1.0)

    def _fill_multiplier(self, instrument: str) -> Decimal | float | None:
        """Return the exact registered contract multiplier, or None for spot."""
        if instrument in self._contract_multiplier_decimals:
            return self._contract_multiplier_decimals[instrument]
        return self.contract_multipliers.get(instrument)

    def position_qty(self, instrument: str) -> float:
        """Get current position quantity for an instrument.

        Args:
            instrument: Symbol to query.

        Returns:
            Position quantity, or 0.0 if no position.
        """
        return self.positions.get(instrument, PositionStateModel()).quantity

    def notional_exposure(self, instrument: str, price: float) -> float:
        """Calculate notional exposure for an instrument.

        Args:
            instrument: Symbol to calculate exposure for.
            price: Current market price.

        Returns:
            Absolute notional value of position.
        """
        qty = self.position_qty(instrument)
        return abs(qty) * self._contract_multiplier(instrument) * price

    def equity(self, prices: dict[str, float] | None = None) -> float:
        """Calculate total portfolio equity.

        Args:
            prices: Optional dict mapping instrument to current price.
                If provided, includes unrealized PnL in calculation.

        Returns:
            Total equity (cash + position values).
        """
        eq = self.cash
        if prices:
            for inst, pos in self.positions.items():
                px = prices.get(inst)
                if px is not None:
                    eq += pos.quantity * self._contract_multiplier(inst) * px
        return eq

    def _clamp_cash(self) -> None:
        """Clamp cash to avoid floating point issues near zero.

        Prevents negative cash from rounding errors.
        """
        if -EPSILON_NANO < self.cash < EPSILON_MICRO:
            self.cash = EPSILON_MICRO
        elif self.cash < 0 and self.cash > -EPSILON_NANO:
            self.cash = 0.0

    def accrue_funding(self, instrument: str, amount: float) -> None:
        """Apply a funding/rollover charge to in-memory portfolio state.

        Mirrors the mutation performed by ``TradeService.add_funding_accrual``
        so the engine's local cash view stays consistent between checkpoint
        writes. This is NOT the durable source of truth — the
        ``AccrualLedger`` table and ``TradeService`` shards are.

        Args:
            instrument: Native symbol of the charged instrument.
            amount: Signed charge. Positive reduces cash (holder pays),
                negative increases cash (holder receives).
        """
        pos = self.positions.setdefault(instrument, PositionStateModel())
        self.cash -= amount
        pos.realized_pnl -= amount
        self._clamp_cash()

    def update_fill(
        self,
        instrument: str,
        side: str,
        size: float,
        price: float,
        fee: float,
        *,
        booking: FillBooking | None = None,
    ) -> None:
        """Update portfolio state from a fill.

        Supports both long and short positions. Uses signed-delta model
        ported from TradeService._update_position:

        - Same-direction fills (adding to position): VWAP avg_price with abs(qty)
        - Opposite-direction fills (reducing/flipping): realize PnL, reset on flip
        - Fees: deduct quote- and base-denominated realized fee from realized_pnl
        - Cash: BUY deducts notional+cash_fee, SELL adds notional-cash_fee

        Args:
            instrument: Symbol that was traded.
            side: "buy" or "sell".
            size: Fill quantity.
            price: Fill price.
            fee: Trading fee paid.
            booking: Optional caller-resolved fill booking carrying signed
                inventory delta, quote cash fee, and quote realized fee. When
                omitted, gross quantity and full ``fee`` are applied to both
                cash and realized P&L.
        """
        pos = self.positions.setdefault(instrument, PositionStateModel())
        multiplier = self._fill_multiplier(instrument)
        notional = fill_notional(size, price, multiplier)
        self.turnover += notional
        if booking is not None:
            signed_delta = booking.signed_quantity
            charged_fee = booking.cash_fee
            realized_fee = booking.realized_fee
            if record_unpriced_fee(instrument, booking, pos.unpriced_fees):
                pos.fee_accounting_incomplete = True
        else:
            signed_delta = size if side == TradeSideEnum.BUY else -size
            charged_fee = fee
            realized_fee = fee
        position_size = abs(signed_delta)
        is_increasing = (pos.quantity >= 0 and signed_delta > 0) or (
            pos.quantity <= 0 and signed_delta < 0
        )
        if is_increasing:
            self._increase_position(pos, position_size, price)
        else:
            self._decrease_position(pos, position_size, price, multiplier)
        pos.realized_pnl -= realized_fee
        pos.quantity += signed_delta
        if abs(pos.quantity) < EPSILON_PICO:
            pos.quantity = 0.0
            pos.average_price = 0.0
        if side == TradeSideEnum.BUY:
            self.cash -= notional + charged_fee
        else:
            self.cash += notional - charged_fee
        self._clamp_cash()

    def can_apply_fill(
        self,
        fill: FillBookingInput,
        booking: FillBooking,
        *,
        multiplier: Decimal | float | None = None,
        reset_position: bool = False,
    ) -> bool:
        """Return True when applying a fill keeps every portfolio scalar finite.

        Args:
            fill: Normalized fill inputs (instrument, side, size, price, fee).
            booking: Resolved fill booking carrying signed delta and fees.
            multiplier: Optional contract multiplier override for this fill.
            reset_position: Whether superseded spot dust resets the position to flat first.

        Returns:
            True when proposed quantity, average price, realized P&L, cash,
            turnover, and unpriced fee accumulators remain finite.
        """
        mult = multiplier if multiplier is not None else self._fill_multiplier(fill.instrument)
        notional = fill_notional(fill.fill_size, fill.fill_price, mult)
        new_turnover = self.turnover + notional
        new_cash = (
            self.cash - (notional + booking.cash_fee)
            if fill.side == TradeSideEnum.BUY
            else self.cash + (notional - booking.cash_fee)
        )
        probe = self._clone_position_for_preview(fill.instrument, reset_position=reset_position)
        signed_delta = booking.signed_quantity
        is_increasing = (probe.quantity >= 0 and signed_delta > 0) or (
            probe.quantity <= 0 and signed_delta < 0
        )
        if is_increasing:
            self._increase_position(probe, abs(signed_delta), fill.fill_price)
        else:
            self._decrease_position(probe, abs(signed_delta), fill.fill_price, mult)
        probe.realized_pnl -= booking.realized_fee
        probe.quantity += signed_delta
        if booking.fee_unpriced:
            asset_key = booking.unpriced_fee_asset or "UNKNOWN"
            if not math.isfinite(
                probe.unpriced_fees.get(asset_key, 0.0) + booking.unpriced_fee_amount
            ):
                return False
        return all(
            math.isfinite(value)
            for value in (
                signed_delta,
                probe.quantity,
                probe.average_price,
                probe.realized_pnl,
                new_cash,
                new_turnover,
            )
        )

    def _clone_position_for_preview(
        self, instrument: str, *, reset_position: bool
    ) -> PositionStateModel:
        """Return a non-mutating copy of one instrument's position state."""
        existing = self.positions.get(instrument)
        if existing is None:
            return PositionStateModel()
        return PositionStateModel(
            quantity=0.0 if reset_position else existing.quantity,
            average_price=0.0 if reset_position else existing.average_price,
            realized_pnl=existing.realized_pnl,
            unpriced_fees=dict(existing.unpriced_fees),
        )

    @staticmethod
    def _increase_position(pos: PositionStateModel, fill_size: float, fill_price: float) -> None:
        """Recalculate VWAP entry price for a position-increasing fill.

        Args:
            pos: Current position state.
            fill_size: Unsigned fill quantity.
            fill_price: Fill execution price.
        """
        old_qty = abs(pos.quantity)
        new_qty = old_qty + fill_size
        if pos.average_price > 0 and old_qty > 0 and new_qty > 0:
            pos.average_price = weighted_average_price(
                old_qty, pos.average_price, fill_size, fill_price
            )
        else:
            pos.average_price = fill_price

    @staticmethod
    def _decrease_position(
        pos: PositionStateModel,
        fill_size: float,
        fill_price: float,
        multiplier: Decimal | float | None = None,
    ) -> None:
        """Realize PnL and handle overshoot for a position-decreasing fill.

        Args:
            pos: Current position state.
            fill_size: Unsigned fill quantity.
            fill_price: Fill execution price.
            multiplier: Base-asset contract multiplier for realized PnL.
        """
        close_qty = min(fill_size, abs(pos.quantity))
        overshoot = fill_size - close_qty
        pos.realized_pnl += scaled_realized_close_pnl(
            pos.quantity,
            pos.average_price if pos.average_price > 0 else None,
            close_qty,
            fill_price,
            multiplier,
        )
        if overshoot > EPSILON_PICO:
            pos.average_price = fill_price
