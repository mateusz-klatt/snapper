"""Shared bar scheduling, execution, and artifact recording for both replay modes."""

from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from typing import NamedTuple
from typing import cast
from uuid import uuid7

from snapper.application.backtest.calendar import candle_close_time
from snapper.application.backtest.calendar import parse_timeframe
from snapper.application.backtest.config import BacktestConfig
from snapper.application.backtest.fill_model import DelayedFill
from snapper.application.backtest.fill_model import MarketFillRequest
from snapper.application.backtest.fill_model import execute_market_fill
from snapper.application.backtest.fill_model import simulate_market_fill
from snapper.application.backtest.options import backtest_options
from snapper.application.backtest.progress import BacktestProgressEmitter
from snapper.application.backtest.result_collector import ResultCollector
from snapper.application.portfolio.models import PortfolioTracker
from snapper.core.types import MarketDataExchange
from snapper.data.repository_types import CandleRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import CandleData
from snapper.strategies.base import BaseStrategy
from snapper.strategies.models import StrategySignal


class CandleEvent(NamedTuple):
    """A candle row with exchange/instrument context for sorting."""

    open_at: datetime
    exchange: str
    instrument: str
    row: CandleRow


def candle_row_to_data(event: CandleEvent, timeframe: str) -> CandleData:
    """Convert a CandleEvent to a CandleData schema object.

    Args:
        event: Candle event with row data.
        timeframe: Candle timeframe string.

    Returns:
        CandleData suitable for strategy consumption.
    """
    row = event.row
    return CandleData(
        public_id=row["public_id"],
        timestamp=row["timestamp"],
        session_id=row["session_id"],
        sequence_id=row["sequence_id"],
        instrument=event.instrument,
        exchange=cast(MarketDataExchange, event.exchange),
        timeframe=timeframe,
        open_at=row["open_at"],
        open=row["open"],
        high=row["high"],
        low=row["low"],
        close=row["close"],
        volume=row["volume"],
    )


@dataclass
class _BatchExecution:
    """Shared fill and artifact context for one bar batch."""

    run_public_id: str
    config: BacktestConfig
    portfolio: PortfolioTracker
    collector: ResultCollector
    tracker: SequenceTracker
    snapshot_as_of: datetime
    latest_marks: Mapping[str, float] = field(default_factory=dict)

    @property
    def interval(self) -> tuple[int, str]:
        """Get the candle interval for this batch."""
        market = self.collector.market
        return market.interval if market is not None else parse_timeframe(self.config.timeframe)

    @property
    def allow_short(self) -> bool:
        """Return whether short entries are enabled for this run."""
        market = self.collector.market
        if market is not None:
            return market.options.allow_short
        return backtest_options(self.config.strategy_params).allow_short

    def fill_order(
        self,
        order: DelayedFill,
        price: float,
        when: datetime,
        marks: Mapping[str, float] | None = None,
    ) -> None:
        """Execute at the supplied bar price and link the trade to its signal."""
        signal = order.signal
        if self.allow_short:
            fill = execute_market_fill(
                MarketFillRequest(
                    order.exchange,
                    signal.instrument,
                    str(signal.side),
                    price,
                    when,
                    self.config.slippage_bps,
                    self.config.commission_bps,
                    signal.strength,
                    signal.reason,
                    marks,
                ),
                self.portfolio,
                allow_short=True,
            )
        else:
            fill = simulate_market_fill(
                exchange=order.exchange,
                instrument=signal.instrument,
                side=str(signal.side),
                close_price=price,
                fill_at=when,
                portfolio=self.portfolio,
                slippage_bps=self.config.slippage_bps,
                commission_bps=self.config.commission_bps,
                signal_strength=signal.strength,
                signal_reason=signal.reason,
            )
        if fill is None:
            return
        market = self.collector.market
        if fill.pnl is not None and market is not None:
            fill.pnl -= market.funding.open_costs.pop(signal.instrument, 0.0)
        self.collector.record_trade(
            run_public_id=self.run_public_id,
            fill=fill,
            portfolio=self.portfolio,
            signal_public_id=order.signal_public_id,
            session_id=self.tracker.session_id,
            sequence_id=self.tracker.next_sequence("bt"),
            bus_time=self.snapshot_as_of,
        )

    def advance_open(self, batch: list[CandleEvent]) -> None:
        """Settle funding and execute eligible orders before seeing bar closes."""
        when = batch[0].open_at
        opens = {(event.exchange, event.instrument): float(event.row["open"]) for event in batch}
        market = self.collector.market
        if market is not None and market.funding.rates:
            market.funding.advance(when, opens, self.portfolio)
            if market.options.fill_delay_bars == 0:
                closes = {
                    (event.exchange, event.instrument): float(event.row["close"]) for event in batch
                }
                market.funding.advance(
                    candle_close_time(when, market.interval), closes, self.portfolio
                )
        open_marks = {
            **self.latest_marks,
            **{event.instrument: float(event.row["open"]) for event in batch},
        }
        for key, price in opens.items():
            pending = self.collector.pending_fills.pop(key, [])
            remaining = []
            for order in pending:
                if when >= order.ready_at:
                    order.bars_remaining -= 1
                if order.bars_remaining == 0:
                    self.fill_order(order, price, when, open_marks)
                else:
                    remaining.append(order)
            if remaining:
                self.collector.pending_fills[key] = remaining

    def handle_signal(
        self, signal: StrategySignal, event: CandleEvent, latest_closes: dict[str, float]
    ) -> None:
        """Queue a next-open order or execute the explicit same-close option."""
        target_exchange = self.config.target_execution_exchange or event.exchange
        market = self.collector.market
        delay = (
            market.options.fill_delay_bars
            if market is not None
            else backtest_options(self.config.strategy_params).fill_delay_bars
        )
        order = DelayedFill(signal, str(uuid7()), target_exchange, event.open_at, delay)
        price = latest_closes.get(signal.instrument)
        if delay == 0:
            if price is None:
                self.collector.increment_blocked_fill(reason="missing_target_close")
            else:
                self.fill_order(order, price, event.open_at, latest_closes)
        else:
            self._schedule_order(order, event)
        self.collector.record_signal(
            run_public_id=self.run_public_id,
            public_id=order.signal_public_id,
            signal_time=event.open_at,
            signal_type=str(signal.side),
            instrument=signal.instrument,
            price=price if price is not None else signal.price,
            indicators=cast(dict[str, object], getattr(signal, "indicators", {})),
            session_id=self.tracker.session_id,
            sequence_id=self.tracker.next_sequence("bt"),
            bus_time=self.snapshot_as_of,
        )

    def _schedule_order(self, order: DelayedFill, event: CandleEvent) -> None:
        """Queue against a specific observed venue and the source bar's close time."""
        instrument = order.signal.instrument
        exchange = _price_feed(self.config, order.exchange, instrument, event)
        if exchange is None:
            self.collector.increment_blocked_fill(reason="missing_target_feed")
            return
        order.ready_at = candle_close_time(event.open_at, self.interval)
        self.collector.pending_fills.setdefault((exchange, instrument), []).append(order)


def _price_feed(
    config: BacktestConfig, destination: str, instrument: str, event: CandleEvent
) -> str | None:
    """Resolve the target feed from explicit venue, source, or unique symbol match."""
    if instrument in config.instruments.get(destination, []):
        return destination
    if instrument == event.instrument:
        return event.exchange
    sources = [venue for venue, symbols in config.instruments.items() if instrument in symbols]
    return sources[0] if len(sources) == 1 else None


async def process_time_batch(
    batch: list[CandleEvent],
    run_public_id: str,
    config: BacktestConfig,
    strategy: BaseStrategy,
    portfolio: PortfolioTracker,
    latest_closes: dict[str, float],
    collector: ResultCollector,
    tracker: SequenceTracker,
    snapshot_as_of: datetime,
    emitter: BacktestProgressEmitter | None = None,
) -> None:
    """Run opening fills, consume completed candles, and sample closing equity.

    Args:
        batch: Candles sharing an opening timestamp.
        run_public_id: Backtest run identifier.
        config: Backtest configuration.
        strategy: Strategy instance.
        portfolio: Portfolio mutated by fills.
        latest_closes: Closing marks by instrument.
        collector: Run-local execution state and artifact collector.
        tracker: Tracker for artifact sequence IDs.
        snapshot_as_of: Temporal snapshot and artifact bus time.
        emitter: Optional progress reporting.
    """
    execution = _BatchExecution(
        run_public_id,
        config,
        portfolio,
        collector,
        tracker,
        snapshot_as_of,
        latest_closes,
    )
    open_at = batch[0].open_at
    active = open_at >= config.start_date
    if not active and candle_close_time(open_at, execution.interval) > config.start_date:
        return
    if active:
        execution.advance_open(batch)
    for event in batch:
        latest_closes[event.instrument] = float(event.row["close"])
    for event in batch:
        candle_data = candle_row_to_data(event, config.timeframe)
        signals = await strategy._handle_candle_data(
            event.instrument, candle_data.model_dump_json()
        )
        if active:
            for signal in signals:
                execution.handle_signal(signal, event, latest_closes)
    if not active:
        return

    collector.maybe_record_equity(
        run_public_id=run_public_id,
        point_time=batch[0].open_at,
        portfolio=portfolio,
        latest_closes=latest_closes,
        session_id=tracker.session_id,
        sequence_id=tracker.next_sequence("bt"),
        bus_time=snapshot_as_of,
    )

    if emitter is not None:
        current_equity = collector.equity_points[-1]["equity"] if collector.equity_points else 0.0
        await emitter.on_candle_processed(
            equity=current_equity,
            signals_count=len(collector.signals),
            trades_count=len(collector.trades),
        )
