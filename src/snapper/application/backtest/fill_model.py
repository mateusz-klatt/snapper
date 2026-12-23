"""Backtest fill simulation model.

Simulates market orders at a selected candle price with configurable
slippage and commission. A zero-strength instruction is reduce-only.
Short entries from flat are opt-in and sized against unencumbered
1x capital so short-sale proceeds never compound into leverage.
"""

from collections.abc import Mapping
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


@dataclass(frozen=True, slots=True)
class MarketFillRequest:
    """Inputs describing one simulated market order execution.

    Attributes:
        exchange: Exchange name.
        instrument: Trading pair symbol.
        side: 'buy' or 'sell'.
        close_price: Reference price (a candle open or close).
        fill_at: Candle timestamp.
        slippage_bps: Slippage in basis points.
        commission_bps: Commission in basis points.
        signal_strength: Signal strength (0-1 for entries; 0 reduces only).
        signal_reason: Human-readable signal reason.
        latest_closes: Optional latest marks for sizing against other open shorts.
    """

    exchange: str
    instrument: str
    side: str
    close_price: float
    fill_at: datetime
    slippage_bps: float = 0.0
    commission_bps: float = 0.0
    signal_strength: float | None = None
    signal_reason: str | None = None
    latest_closes: Mapping[str, float] | None = None


def _short_mark_price(symbol: str, average_price: float, request: MarketFillRequest) -> float:
    """Resolve the valuation mark used to reserve collateral for an open short."""
    if symbol == request.instrument:
        return request.close_price
    if request.latest_closes is not None:
        return request.latest_closes.get(symbol, average_price)
    return average_price


def _available_unlevered_capital(portfolio: PortfolioTracker, request: MarketFillRequest) -> float:
    """Compute cash available for a new 1x-collateralized entry.

    Short-sale proceeds are booked into ``portfolio.cash``, so subtracting
    twice the marked short exposure equals ``equity - gross_exposure`` and
    prevents short proceeds from funding additional leverage.
    """
    short_exposure = sum(
        abs(position.quantity) * _short_mark_price(symbol, position.average_price, request)
        for symbol, position in portfolio.positions.items()
        if position.quantity < 0
    )
    return max(0.0, portfolio.cash - 2.0 * short_exposure)


def _resolve_fill_intent(
    request: MarketFillRequest, quantity: float, *, allow_short: bool
) -> tuple[str, bool] | None:
    """Map requested side, current position, and short flag to ``(side, close_position)``."""
    if request.signal_strength == 0:
        if quantity == 0:
            return None
        return (TradeSideEnum.BUY if quantity < 0 else TradeSideEnum.SELL, True)
    if request.side == TradeSideEnum.SELL:
        if quantity > 0:
            return (TradeSideEnum.SELL, True)
        return (TradeSideEnum.SELL, False) if allow_short else None
    if quantity < 0:
        return (TradeSideEnum.BUY, True)
    return (TradeSideEnum.BUY, False)


def execute_market_fill(
    request: MarketFillRequest,
    portfolio: PortfolioTracker,
    *,
    allow_short: bool = False,
) -> BacktestFill | None:
    """Execute one simulated market fill with optional 1x short entries.

    Args:
        request: Order and pricing parameters for this fill.
        portfolio: Current portfolio state (mutated in place).
        allow_short: When True, SELL from flat opens a short sized from
            unencumbered 1x capital.

    Returns:
        BacktestFill or None if the order cannot execute.
    """
    if request.close_price <= 0:
        return None

    position = portfolio.positions.get(request.instrument)
    quantity = position.quantity if position is not None else 0.0
    average_price = position.average_price if position is not None else 0.0
    intent = _resolve_fill_intent(request, quantity, allow_short=allow_short)
    if intent is None:
        return None

    side, close_position = intent
    direction = 1.0 if side == TradeSideEnum.BUY else -1.0
    fill_price = request.close_price * (1.0 + direction * request.slippage_bps / 10_000)
    fee_rate = request.commission_bps / 10_000

    if close_position:
        size = abs(quantity)
    else:
        raw_strength = 1.0 if request.signal_strength is None else request.signal_strength
        strength = min(raw_strength, 1.0)
        available = _available_unlevered_capital(portfolio, request)
        if strength <= 0 or available <= 0:
            return None
        size = strength * available / (fill_price * (1.0 + fee_rate))

    fee = size * fill_price * fee_rate
    pnl = None
    if close_position:
        entry_notional = size * average_price
        pnl = -direction * (size * fill_price - entry_notional) - entry_notional * fee_rate - fee
    portfolio.update_fill(request.instrument, side, size, fill_price, fee)

    return BacktestFill(
        exchange=request.exchange,
        instrument=request.instrument,
        side=side,
        size=size,
        price=fill_price,
        fee=fee,
        fee_currency="USD",
        fill_at=request.fill_at,
        pnl=pnl,
        signal_reason=request.signal_reason,
        signal_strength=request.signal_strength,
    )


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
    return execute_market_fill(
        MarketFillRequest(
            exchange,
            instrument,
            side,
            close_price,
            fill_at,
            slippage_bps,
            commission_bps,
            signal_strength,
            signal_reason,
        ),
        portfolio,
        allow_short=False,
    )
