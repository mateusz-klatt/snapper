"""Backtest fill simulation model.

Simulates market orders at a selected candle price with configurable
slippage and commission. A zero-strength instruction is reduce-only.
"""

from dataclasses import dataclass
from datetime import datetime

from snapper.application.portfolio.models import PortfolioTracker
from snapper.core.types import TradeSideEnum
from snapper.strategies.models import StrategySignal


@dataclass
class BacktestFill:
    """Simulated trade fill from a backtest.

    Attributes:
        exchange: Exchange where the fill occurred.
        instrument: Trading pair symbol.
        side: Trade direction ('buy' or 'sell').
        size: Fill quantity.
        price: Execution price (after slippage).
        fee: Trading fee.
        fee_currency: Currency of the fee.
        fill_at: Timestamp of the fill.
        pnl: Realized PnL net of entry and exit commissions (None for entries).
        signal_reason: Strategy signal reason.
        signal_strength: Strategy signal strength.
    """

    exchange: str
    instrument: str
    side: str
    size: float
    price: float
    fee: float
    fee_currency: str
    fill_at: datetime
    pnl: float | None
    signal_reason: str | None
    signal_strength: float | None


@dataclass
class DelayedFill:
    """A signal linked to its trade and the earliest eligible market open."""

    signal: StrategySignal
    signal_public_id: str
    exchange: str
    ready_at: datetime
    bars_remaining: int


def simulate_market_fill(
    exchange: str,
    instrument: str,
    side: str,
    close_price: float,
    fill_at: datetime,
    portfolio: PortfolioTracker,
    slippage_bps: float = 0.0,
    commission_bps: float = 0.0,
    signal_strength: float | None = None,
    signal_reason: str | None = None,
) -> BacktestFill | None:
    """Simulate a market fill at the supplied reference price.

    For buys: size = signal_strength * (portfolio.cash / fill_price).
    Sells close long positions. Zero strength closes either direction.
    The run's commission rate is fixed, so the rate times aggregate
    entry notional recovers the commissions paid across all entries.

    Args:
        exchange: Exchange name.
        instrument: Trading pair symbol.
        side: 'buy' or 'sell'.
        close_price: Reference price (a candle open or close).
        fill_at: Candle timestamp.
        portfolio: Current portfolio state (mutated in place).
        slippage_bps: Slippage in basis points.
        commission_bps: Commission in basis points.
        signal_strength: Signal strength (0-1 for buys).
        signal_reason: Human-readable signal reason.

    Returns:
        BacktestFill or None if fill cannot be executed (zero size/price).
    """
    if close_price <= 0:
        return None

    position = portfolio.positions.get(instrument)
    quantity = position.quantity if position is not None else 0.0
    close_position = signal_strength == 0 or side == TradeSideEnum.SELL
    if signal_strength == 0:
        side = TradeSideEnum.BUY if quantity < 0 else TradeSideEnum.SELL
    direction = 1.0 if side == TradeSideEnum.BUY else -1.0
    fill_price = close_price * (1.0 + direction * slippage_bps / 10_000)
    fee_rate = commission_bps / 10_000

    if close_position:
        size = -direction * quantity
    else:
        strength = signal_strength if signal_strength is not None else 1.0
        size = strength * portfolio.cash / (fill_price * (1.0 + fee_rate))
        if strength <= 0 or portfolio.cash <= 0:
            return None
    if size <= 0:
        return None

    fee = size * fill_price * fee_rate
    pnl = None
    if close_position and position is not None:
        entry_notional = size * position.average_price
        pnl = -direction * (size * fill_price - entry_notional) - entry_notional * fee_rate - fee
    portfolio.update_fill(instrument, side, size, fill_price, fee)

    return BacktestFill(
        exchange=exchange,
        instrument=instrument,
        side=side,
        size=size,
        price=fill_price,
        fee=fee,
        fee_currency="USD",
        fill_at=fill_at,
        pnl=pnl,
        signal_reason=signal_reason,
        signal_strength=signal_strength,
    )
