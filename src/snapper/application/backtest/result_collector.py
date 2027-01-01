"""In-memory artifact collector for backtest runs.

Buffers signals, trades, and equity points during engine execution.
Downstream callers compute metrics and persist the collected artifacts.
"""

import logging
from datetime import datetime

from snapper.application.backtest.calendar import candle_close_time
from snapper.application.backtest.fill_model import BacktestFill
from snapper.application.backtest.fill_model import DelayedFill
from snapper.application.backtest.market import FUNDING_METRIC
from snapper.application.backtest.market import BacktestMarket
from snapper.application.backtest.market import MarketKey
from snapper.application.backtest.metrics import MetricWarning
from snapper.application.portfolio.models import PortfolioTracker
from snapper.core.json_types import JsonObject
from snapper.data.repository_types import BacktestEquityPointInsertRow
from snapper.data.repository_types import BacktestSignalInsertRow
from snapper.data.repository_types import BacktestTradeInsertRow

logger = logging.getLogger(__name__)


class ResultCollector:
    """Buffers backtest artifacts in memory during engine execution.

    Signals, trades, and equity points are accumulated in lists.
    The collector also holds pending fills and market inputs shared
    between the replay batch calls.
    """

    def __init__(self) -> None:
        """Initialize empty artifact buffers."""
        self.market: BacktestMarket | None = None
        self.pending_fills: dict[MarketKey, list[DelayedFill]] = {}
        self.signals: list[BacktestSignalInsertRow] = []
        self.trades: list[BacktestTradeInsertRow] = []
        self.equity_points: list[BacktestEquityPointInsertRow] = []
        self._last_equity_time: datetime | None = None
        self.cross_asset_blocked_fills: int = 0
        self.unfilled_orders_at_end: int = 0

    @property
    def periods_per_year(self) -> float | None:
        """Return the annualization factor selected by the engine.

        Returns:
            Expected annual candle periods, or None before engine setup.
        """
        return self.market.periods_per_year if self.market is not None else None

    @property
    def market_warnings(self) -> list[MetricWarning]:
        """Get warnings about the run's market inputs.

        Returns:
            Warnings generated while resolving the run's market inputs.
        """
        return self.market.warnings if self.market is not None else []

    def result_extra_metrics(self) -> JsonObject:
        """Collect execution costs and diagnostics for the persisted result.

        Returns:
            Measured costs and nonzero diagnostics keyed by metric name.
        """
        counters = {
            "annualization_calendar_warnings": sum(
                warning.metric == "periods_per_year" for warning in self.market_warnings
            ),
            "futures_funding_warnings": sum(
                warning.metric == FUNDING_METRIC for warning in self.market_warnings
            ),
            "cross_asset_blocked_fills": self.cross_asset_blocked_fills,
            "unfilled_orders_at_end": self.unfilled_orders_at_end,
        }
        metrics: JsonObject = {key: count for key, count in counters.items() if count > 0}
        if self.trades:
            metrics["trading_fees"] = sum(trade["fee"] for trade in self.trades)
        if self.market is not None and (
            self.market.funding.rates or counters["futures_funding_warnings"]
        ):
            funding = self.market.funding
            metrics["futures_funding_model"] = "historical_events"
            if funding.carried_marks:
                metrics["futures_funding_carried_marks"] = funding.carried_marks
            if funding.unpriced_events:
                metrics["futures_funding_unpriced_events"] = funding.unpriced_events
            if not (counters["futures_funding_warnings"] or funding.unpriced_events):
                metrics["futures_funding_cost"] = funding.net_cost
            elif funding.priced_events:
                metrics["futures_funding_partial_cost"] = funding.net_cost
        return metrics

    def finish(self, run_public_id: str, end_date: datetime, portfolio: PortfolioTracker) -> None:
        """Validate the run, settle funding and count unfilled orders.

        Each in-period batch records equity even when no signals fire.
        Warmup batches can update closing prices without recording equity.

        Args:
            run_public_id: Run identifier for terminal diagnostics.
            end_date: Upper bound on the funding observation window.
            portfolio: Final simulated portfolio.

        Raises:
            ValueError: If no candle was processed in the requested period.
        """
        if not self.equity_points:
            raise ValueError(
                "No candles in the requested backtest period. "
                "Check the exchange, instrument, timeframe and date range, "
                "then import any missing candles."
            )
        self.finish_funding(end_date, portfolio)
        pending = sum(len(orders) for orders in self.pending_fills.values())
        if pending:
            self.unfilled_orders_at_end += pending
            self.pending_fills.clear()
            logger.warning(
                "Backtest %s has unfilled orders at end of data (count=%d)", run_public_id, pending
            )

    def finish_funding(self, end_date: datetime, portfolio: PortfolioTracker) -> None:
        """Settle through the final observed bar and reconcile its equity point.

        Args:
            end_date: Upper bound on the funding observation window.
            portfolio: Final portfolio whose held positions receive funding.
        """
        market = self.market
        if market is None or not market.funding.rates or not self.equity_points:
            return
        point = self.equity_points[-1]
        cutoff = min(end_date, candle_close_time(point["point_time"], market.interval))
        market.funding.advance(cutoff, {}, portfolio)
        point["cash"] = portfolio.cash
        point["equity"] = portfolio.cash + point["position_value"]

    def increment_blocked_fill(self, *, reason: str) -> None:
        """Record a cross-asset fill that was blocked by a missing target price feed or close.

        Delayed orders need an identifiable configured feed. Same-close
        orders need an observed closing price. Both retain the signal
        artifact when blocked, and the runner exposes the count in
        ``BacktestResultInsertRow.extra_metrics``.

        Args:
            reason: Short structured tag describing the block cause
                (for example, ``missing_target_close``) — logged
                for debugging when runs show unexpected block counts.
        """
        self.cross_asset_blocked_fills += 1
        logger.debug("cross_asset_blocked_fill reason=%s", reason)

    def record_signal(
        self,
        run_public_id: str,
        public_id: str,
        signal_time: datetime,
        signal_type: str,
        instrument: str,
        price: float,
        indicators: dict[str, object],
        session_id: str,
        sequence_id: int,
        bus_time: datetime,
    ) -> None:
        """Buffer a strategy signal.

        Args:
            run_public_id: Backtest run identifier.
            public_id: Pre-allocated UUID7 for this signal; the matching trade
                row carries the same value in ``signal_public_id`` so engines
                emit FK-linkable artifact pairs.
            signal_time: When the signal was generated.
            signal_type: Signal direction (buy/sell/hold).
            instrument: Target instrument.
            price: Price at signal time.
            indicators: Strategy indicator values at signal time.
            session_id: Producer session ID.
            sequence_id: Sequence counter.
            bus_time: Bus time for temporal tracking.
        """
        self.signals.append(
            BacktestSignalInsertRow(
                run_public_id=run_public_id,
                public_id=public_id,
                signal_time=signal_time,
                signal_type=signal_type,
                instrument=instrument,
                price=price,
                indicators=dict(indicators),
                session_id=session_id,
                sequence_id=sequence_id,
                timestamp=bus_time,
            )
        )

    def record_trade(
        self,
        run_public_id: str,
        fill: BacktestFill,
        portfolio: PortfolioTracker,
        signal_public_id: str | None,
        session_id: str,
        sequence_id: int,
        bus_time: datetime,
    ) -> None:
        """Buffer a simulated trade fill.

        Args:
            run_public_id: Backtest run identifier.
            fill: Simulated fill from fill_model.
            portfolio: Portfolio state after fill (for position_after).
            signal_public_id: Pre-allocated public_id of the signal that triggered
                this fill. Required (no default) so callers consciously pass the
                linkage; pass None only for synthetic fills with no originating
                signal.
            session_id: Producer session ID.
            sequence_id: Sequence counter.
            bus_time: Bus time for temporal tracking.
        """
        self.trades.append(
            BacktestTradeInsertRow(
                run_public_id=run_public_id,
                executed_at=fill.fill_at,
                instrument=fill.instrument,
                side=fill.side,
                quantity=fill.size,
                price=fill.price,
                fee=fill.fee,
                pnl=fill.pnl,
                position_after=portfolio.position_qty(fill.instrument),
                signal_public_id=signal_public_id,
                session_id=session_id,
                sequence_id=sequence_id,
                timestamp=bus_time,
            )
        )

    def maybe_record_equity(
        self,
        run_public_id: str,
        point_time: datetime,
        portfolio: PortfolioTracker,
        latest_closes: dict[str, float],
        session_id: str,
        sequence_id: int,
        bus_time: datetime,
    ) -> None:
        """Buffer an equity point if the timestamp has advanced.

        Only records one equity point per unique timestamp to avoid
        duplicate entries when multiple candles share the same time.

        Args:
            run_public_id: Backtest run identifier.
            point_time: Candle timestamp.
            portfolio: Current portfolio state.
            latest_closes: Latest close prices per instrument.
            session_id: Producer session ID.
            sequence_id: Sequence counter.
            bus_time: Bus time for temporal tracking.
        """
        if self._last_equity_time == point_time:
            return
        self._last_equity_time = point_time

        equity = portfolio.equity(prices=latest_closes)
        self.equity_points.append(
            BacktestEquityPointInsertRow(
                run_public_id=run_public_id,
                point_time=point_time,
                equity=equity,
                cash=portfolio.cash,
                position_value=equity - portfolio.cash,
                drawdown=0.0,
                session_id=session_id,
                sequence_id=sequence_id,
                timestamp=bus_time,
            )
        )
