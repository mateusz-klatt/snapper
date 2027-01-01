"""Regression tests for causal execution, net returns, and market inputs."""

from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from math import sqrt
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from snapper.api.schemas.backtest import BacktestCreateBody
from snapper.application.backtest.batch_processor import CandleEvent
from snapper.application.backtest.batch_processor import process_time_batch
from snapper.application.backtest.calendar import candle_close_time
from snapper.application.backtest.calendar import parse_timeframe
from snapper.application.backtest.calendar import periods_per_year
from snapper.application.backtest.config import BacktestConfig
from snapper.application.backtest.config import compute_fingerprint
from snapper.application.backtest.direct_engine import DirectDbEngine
from snapper.application.backtest.fill_model import simulate_market_fill
from snapper.application.backtest.market import load_market
from snapper.application.backtest.metrics import compute_metrics
from snapper.application.backtest.result_collector import ResultCollector
from snapper.application.backtest.runner import BacktestRunnerProcess
from snapper.application.backtest.zmq_engine import ZmqReplayEngine
from snapper.application.portfolio.models import PortfolioTracker
from snapper.core.json_types import JsonObject
from snapper.core.types import OrderExchange
from snapper.data.backtest_repository import BacktestRepository
from snapper.data.repository import Repository
from snapper.data.repository_types import CandleRow
from snapper.data.repository_types import FundingRateRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import CandleData
from snapper.strategies.base import BaseStrategy
from snapper.strategies.factory import StrategyFactory
from snapper.strategies.macd import MACDCrossover
from snapper.strategies.models import StrategyConfig
from snapper.strategies.models import StrategySignal

START = datetime(2026, 4, 13, tzinfo=UTC)
HOUR = timedelta(hours=1)
END = START + 10 * HOUR
SNAPSHOT = END + HOUR


@pytest.fixture(autouse=True)
def registered_strategy() -> Iterator[None]:
    """Keep strategy validation independent of test collection order."""
    with patch.dict(StrategyFactory.STRATEGY_CLASSES, {"MACDCrossover": MACDCrossover}):
        yield


def _config(
    params: JsonObject | None = None,
    instruments: dict[str, list[str]] | None = None,
    commission_bps: float = 0.0,
) -> BacktestConfig:
    """Build a bounded run with optional costs, feeds, and execution settings."""
    return BacktestConfig(
        strategy_class="MACDCrossover",
        instruments=instruments or {"kraken": ["BTC-USD"]},
        wallet_public_id="wallet",
        initial_balance=1020.0,
        start_date=START,
        end_date=END,
        commission_bps=commission_bps,
        strategy_params=params or {},
    )


def _bar(
    hour: float,
    opening: float,
    close: float,
    market: tuple[str, str] = ("kraken", "BTC-USD"),
) -> CandleEvent:
    """Build a completed bar with distinguishable opening and closing marks."""
    when = START + hour * HOUR
    row = CandleRow(
        open_at=when,
        timeframe="1h",
        open=opening,
        high=max(opening, close),
        low=min(opening, close),
        close=close,
        volume=1.0,
        vwap=None,
        trades=None,
        source="native",
        complete=True,
        public_id=f"bar-{market[1]}-{hour}",
        timestamp=when,
        session_id="candle-stream",
        sequence_id=int(hour * 10) + 1,
    )
    return CandleEvent(when, *market, row)


def _strategy(groups: list[list[StrategySignal]]) -> MagicMock:
    """Build a strategy that emits the supplied signals as it sees each close."""
    strategy = MagicMock(spec=BaseStrategy)
    strategy._handle_candle_data = AsyncMock(side_effect=groups)
    return strategy


def _buy(instrument: str = "BTC-USD", strength: float = 1.0) -> StrategySignal:
    """Return a buy signal for the chosen instrument."""
    return StrategySignal(instrument, "buy", strength, "entry", 100.0)


async def _batches(
    config: BacktestConfig, bars: list[CandleEvent], strategy: BaseStrategy
) -> tuple[ResultCollector, PortfolioTracker]:
    """Run a sequence of one-candle batches with a shared execution state."""
    collector = ResultCollector()
    portfolio = PortfolioTracker(config.initial_balance)
    tracker = SequenceTracker()
    closes: dict[str, float] = {}
    for bar in bars:
        await process_time_batch(
            [bar], "run", config, strategy, portfolio, closes, collector, tracker, SNAPSHOT
        )
    return collector, portfolio


@pytest.mark.asyncio
async def test_three_bars_fill_next_open_and_classify_net_loss() -> None:
    """Use actual opening prices, and count a fee-erased gross win as a loss.

    Given: Three bars open at 98, 100, and 103 with very different closes.
    When: A buy on the first close and a sell on the second pay 200 bps each.
    Then: Ten units execute at 100 and 103, with fees of 20 and 20.60
        and a net loss of 10.60 in the trade metrics and closing equity.
    """
    sell = StrategySignal("BTC-USD", "sell", 1.0, "exit", 80.0)
    config = _config(commission_bps=200.0)
    bars = [_bar(0, 98, 50), _bar(1, 100, 80), _bar(2, 103, 140)]
    collector, portfolio = await _batches(config, bars, _strategy([[_buy()], [sell], []]))

    entry, exit_ = collector.trades
    assert (entry["executed_at"], exit_["executed_at"]) == (START + HOUR, START + 2 * HOUR)
    assert (entry["price"], exit_["price"]) == (100.0, 103.0)
    assert (entry["quantity"], exit_["quantity"]) == pytest.approx((10.0, 10.0))
    assert (entry["fee"], exit_["fee"]) == pytest.approx((20.0, 20.6))
    assert entry["pnl"] is None
    assert exit_["pnl"] == pytest.approx(-10.6)
    assert [trade["signal_public_id"] for trade in collector.trades] == [
        signal["public_id"] for signal in collector.signals
    ]
    assert [point["equity"] for point in collector.equity_points] == pytest.approx(
        [1020.0, 800.0, 1009.4], abs=2e-6
    )
    metrics = compute_metrics(collector.equity_points, collector.trades, config.initial_balance)
    assert metrics.winning_trades == 0
    assert metrics.losing_trades == 1
    assert metrics.win_rate == metrics.profit_factor == 0.0
    assert metrics.avg_trade_pnl == pytest.approx(-10.6)
    assert metrics.expectancy == pytest.approx(-10.6)
    assert metrics.total_pnl == pytest.approx(portfolio.cash - config.initial_balance, abs=2e-6)


@pytest.mark.asyncio
async def test_emit_flat_closes_on_next_open() -> None:
    """Translate a canonical zero-strength BUY into a reduce-only exit.

    Given: A long position and a flat instruction built by the strategy.
    When: The next candle opens after the flat signal.
    Then: The whole position is sold and any final-bar signal remains unfilled.
    """
    flat = BaseStrategy.emit_flat(MagicMock(spec=BaseStrategy), "BTC-USD", "flat", 100.0)
    bars = [_bar(0, 100, 100), _bar(1, 100, 100), _bar(2, 110, 50)]
    collector, portfolio = await _batches(_config(), bars, _strategy([[_buy()], [flat], [_buy()]]))

    assert [fill["side"] for fill in collector.trades] == ["buy", "sell"]
    assert collector.trades[-1]["price"] == 110.0
    assert portfolio.position_qty("BTC-USD") == 0.0
    assert collector.signals[1]["signal_type"] == "buy"
    assert len(collector.signals) == 3


@pytest.mark.asyncio
async def test_delay_counts_target_opens_after_source_bar_is_closed() -> None:
    """Count eligible target bars across gaps and offset feed opens.

    Given: A one-hour observation bar and a separate target feed.
    When: A two-bar order sees a target open before the observation closes
        and then two eligible opens separated by unrelated feed bars.
    Then: The trade occurs at the second eligible target open.
    """
    target = ("kraken_futures", "BTC-USD")
    source = ("kraken", "ETH-USD")
    config = _config(
        {"_backtest": {"fill_delay_bars": 2}},
        {"kraken": ["ETH-USD"], "kraken_futures": ["BTC-USD"]},
    )
    bars = [
        _bar(0, 10, 11, source),
        _bar(0.5, 90, 99, target),
        _bar(1.5, 95, 98, target),
        _bar(2, 15, 16, source),
        _bar(4, 80, 120, target),
    ]
    collector, _ = await _batches(config, bars, _strategy([[_buy()], [], [], [], []]))

    (fill,) = collector.trades
    assert fill["price"] == 80
    assert fill["executed_at"] == START + 4 * HOUR


@pytest.mark.asyncio
async def test_unknown_target_is_recorded_without_executing() -> None:
    """Keep the original signal even when the target has no configured feed.

    Given: A strategy returning a signal for an unobserved instrument.
    When: The simulator tries to schedule a default next-open order.
    Then: It preserves the signal, counts a blocked fill, and creates no trade.
    """
    collector, _ = await _batches(_config(), [_bar(0, 100, 101)], _strategy([[_buy("ETH-USD")]]))

    assert collector.cross_asset_blocked_fills == 1
    assert collector.trades == []
    assert collector.signals[0]["price"] == 100.0


@pytest.mark.parametrize(
    ("timeframe", "expected"),
    [
        ("1m", 525_600.0),
        ("5m", 105_120.0),
        ("15m", 35_040.0),
        ("1h", 8_760.0),
        ("4h", 2_190.0),
        ("1d", 365.0),
        ("1w", 365 / 7),
        ("2M", 6.0),
    ],
)
def test_continuous_market_periods(timeframe: str, expected: float) -> None:
    """Annualize around-the-clock candle intervals.

    Given: An interval used by a continuously trading instrument.
    When: The annual periodic-return factor is calculated.
    Then: The factor equals the expected annual number of candle periods.
    """
    assert periods_per_year(timeframe) == pytest.approx(expected)


@pytest.mark.parametrize(
    ("timeframe", "year", "expected"),
    [
        ("1d", 2026, 251.0),
        ("15m", 2026, 251.0 * 26),
        ("1h", 2026, 251.0 * 7),
        ("1w", 2026, 365 / 7),
        ("1M", 2026, 12.0),
        ("5m", 2024, 252.0 * 78),
        ("12h", 2026, 251.0),
    ],
)
def test_equity_market_periods(timeframe: str, year: int, expected: float) -> None:
    """Annualize equity returns with regular sessions and full-day closures.

    Given: An equity timeframe and mapped US session calendar year.
    When: Annual periods are calculated.
    Then: Intraday and daily counts use sessions and higher periods use cadence.
    """
    run = (datetime(year, 1, 1, tzinfo=UTC), datetime(year + 1, 1, 1, tzinfo=UTC))
    assert periods_per_year(timeframe, equity_run=run) == pytest.approx(expected)


@pytest.mark.parametrize(
    ("start", "end", "bars_per_session"),
    [
        (datetime(2026, 1, 5, tzinfo=UTC), datetime(2026, 2, 28, tzinfo=UTC), 3.0),
        (datetime(2026, 6, 1, tzinfo=UTC), datetime(2026, 8, 1, tzinfo=UTC), 2.0),
        (datetime(2026, 3, 2, tzinfo=UTC), datetime(2026, 3, 14, tzinfo=UTC), 2.5),
        (datetime(2026, 10, 26, tzinfo=UTC), datetime(2026, 11, 7, tzinfo=UTC), 2.5),
        (datetime(2026, 3, 7, tzinfo=UTC), datetime(2026, 3, 14, tzinfo=UTC), 2.0),
        (datetime(2026, 12, 21, tzinfo=UTC), datetime(2027, 1, 9, tzinfo=UTC), 3.0),
        (datetime(2026, 1, 10, tzinfo=UTC), datetime(2026, 1, 11, tzinfo=UTC), 3.0),
    ],
)
def test_four_hour_equity_bars_follow_the_new_york_clock(
    start: datetime, end: datetime, bars_per_session: float
) -> None:
    """Count UTC-aligned 4h candles in winter, in summer and across a change of the clocks.

    Given: Runs in one season, a week on each side of a change of the clocks, a run
        that starts after the last winter session, one over the new year and a weekend.
    When: Their annual 4h periods are calculated.
    Then: Three candles count per winter session and two per summer session,
        weighted by the sessions that open during the run.
    """
    assert periods_per_year("4h", (start, end)) == pytest.approx(251.0 * bars_per_session)


@pytest.mark.parametrize("timeframe", ["1m", "5m", "15m", "30m", "1h", "1d", "1w", "1M"])
def test_change_of_the_clocks_leaves_other_equity_periods_alone(timeframe: str) -> None:
    """Keep every other stored interval at the same factor all year.

    Given: A winter run, a summer run and a run across a change of the clocks.
    When: The annual periods of an interval other than 4h are calculated.
    Then: The three runs get exactly the same factor.
    """
    dates = [(1, 5), (2, 27), (3, 20), (7, 31)]
    first, second, third, last = (datetime(2026, *day, tzinfo=UTC) for day in dates)
    runs = [(first, second), (second, third), (third, last)]
    assert len({periods_per_year(timeframe, run) for run in runs}) == 1


def test_monthly_signal_matures_at_the_next_calendar_month() -> None:
    """Align month-sized bars with the calendar.

    Given: A bar opened on January 31.
    When: The simulator computes its closing time one calendar month later.
    Then: The close is February 28 in a non-leap year.
    """
    assert candle_close_time(datetime(2026, 1, 31, tzinfo=UTC), parse_timeframe("1M")) == datetime(
        2026, 2, 28, tzinfo=UTC
    )


@pytest.mark.parametrize("timeframe", ["0h", "hour", "5"])
def test_invalid_timeframe_is_rejected(timeframe: str) -> None:
    """Fail early when a timeframe cannot drive execution.

    Given: An invalid candle interval.
    When: A backtest configuration is parsed.
    Then: Validation fails with the offending timeframe in the error.
    """
    with pytest.raises(ValidationError, match="unsupported backtest timeframe"):
        BacktestConfig.model_validate({**_config().model_dump(), "timeframe": timeframe})


@pytest.mark.parametrize(
    "settings", [{"fill_delay_bars": -1}, {"accrue_funding": "yes"}, {"allow_short": "yes"}]
)
def test_bad_public_options_are_rejected(settings: JsonObject) -> None:
    """Validate the engine options at the REST request boundary.

    Given: A request with an invalid fill delay or funding switch.
    When: The public create body is parsed.
    Then: The engine options are rejected before creating a run.
    """
    with pytest.raises(ValidationError, match="strategy_params"):
        BacktestCreateBody(
            strategy_class="MACDCrossover",
            instrument_public_id="id",
            exchange="kraken",
            start_date=START,
            end_date=END,
            strategy_params={"_backtest": settings},
        )


def test_option_values_participate_in_run_pairing() -> None:
    """Fingerprint the effective engine settings.

    Given: Default, explicit equivalent, and economically different settings.
    When: Pairing hashes are computed.
    Then: Only configurations with the equivalent settings hash together.
    """
    default = compute_fingerprint(_config(), for_pairing=True)
    explicit = _config(
        {"_backtest": {"fill_delay_bars": 1, "accrue_funding": False, "allow_short": False}}
    )
    legacy = _config({"_backtest": {"fill_delay_bars": 0}})
    funding = _config({"_backtest": {"accrue_funding": True}})
    shorting = _config({"_backtest": {"allow_short": True}})
    assert compute_fingerprint(explicit, for_pairing=True) == default
    assert compute_fingerprint(legacy, for_pairing=True) != default
    assert compute_fingerprint(funding, for_pairing=True) != default
    assert compute_fingerprint(shorting, for_pairing=True) != default


def test_native_futures_funding_default_participates_in_pairing() -> None:
    """Use the effective funding policy when pairing runs for a native futures feed.

    Given: The same native Futures run with an omitted, enabled, or disabled option.
    When: Computing the pairing fingerprint.
    Then: The default pairs with explicit funding disabled, while enabled differs.
    """
    instruments = {"kraken_futures": ["BTC-USD-PERP"]}
    default = _config(instruments=instruments)
    enabled = _config({"_backtest": {"accrue_funding": True}}, instruments)
    disabled = _config({"_backtest": {"accrue_funding": False}}, instruments)

    fingerprint = compute_fingerprint(default, for_pairing=True)

    assert fingerprint == compute_fingerprint(disabled, for_pairing=True)
    assert fingerprint != compute_fingerprint(enabled, for_pairing=True)


@pytest.mark.asyncio
async def test_risk_ratios_use_bar_cadence_and_cagr_uses_calendar_time() -> None:
    """Scale periodic risk ratios independently of annual growth.

    Given: A series of equity returns including both a gain and a loss.
    When: Annualizing its hourly Sharpe and Sortino.
    Then: Both scale by the square root of 24 versus daily, while CAGR stays equal.
    """
    bars = [_bar(0, 100, 100), _bar(1, 100, 110), _bar(2, 110, 107), _bar(3, 107, 112)]
    collector, _ = await _batches(_config(), bars, _strategy([[_buy()], [], [], []]))
    daily = compute_metrics(collector.equity_points, collector.trades)
    hourly = compute_metrics(
        collector.equity_points, collector.trades, periods_per_year=periods_per_year("1h")
    )
    assert daily.sharpe_ratio > 0
    assert daily.sortino_ratio > 0
    assert hourly.sharpe_ratio == pytest.approx(daily.sharpe_ratio * sqrt(24))
    assert hourly.sortino_ratio == pytest.approx(daily.sortino_ratio * sqrt(24))
    assert hourly.cagr == daily.cagr


def _rate(hour: float, rate: float) -> FundingRateRow:
    """Build one signed perpetual funding event."""
    return FundingRateRow(
        public_id=f"rate-{hour}",
        instrument_public_id="perp-id",
        exchange="kraken_futures",
        rate_type="perpetual_funding",
        direction="both",
        rate=rate,
        notional_asset="USD",
        effective_from=START + hour * HOUR,
        source="historical",
        timestamp=SNAPSHOT,
        session_id="funding-stream",
        sequence_id=int(hour * 10),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(("enabled", "expected"), [(False, 0.0), (True, -18.36), (None, 0.0)])
async def test_funding_is_opt_in_and_only_charges_held_positions(
    enabled: bool | None, expected: float
) -> None:
    """Feed effective-time funding through the engine and include it in exit PnL.

    Given: An event at entry before the fill, a 1% charge within the holding
        interval, and another 1% charge at the exit open.
    When: The run executes with the funding switch omitted, enabled, or disabled.
    Then: Only held-period events change cash, equity, and round-trip PnL.
    """
    instruments = {"kraken_futures": ["BTC-USD-PERP"]}
    config = _config(instruments=instruments)
    if enabled is not None:
        config = _config({"_backtest": {"accrue_funding": enabled}}, instruments)
    market = ("kraken_futures", "BTC-USD-PERP")
    bars = [_bar(0, 100, 100, market), _bar(1, 100, 140, market), _bar(2, 80, 80, market)]
    repository = AsyncMock(spec=Repository)
    repository.get_candles.return_value = [bar.row for bar in bars]
    repository.get_instrument_public_id_by_symbol.return_value = "perp-id"
    repository.get_instrument_spec.return_value = {"instrument_kind": "perpetual"}
    repository.get_funding_rates.return_value = [_rate(1, 0.5), _rate(1.5, 0.01), _rate(2, 0.01)]
    sell = StrategySignal(market[1], "sell", 1.0, "exit", 140.0)
    strategy = _strategy([[_buy(market[1])], [sell], []])
    collector = ResultCollector()
    with (
        patch.dict(
            StrategyFactory.STRATEGY_CLASSES, {"MACDCrossover": MagicMock(return_value=strategy)}
        ),
        patch("snapper.strategies.models.is_tradeable", return_value=True),
    ):
        portfolio, _ = await DirectDbEngine(repository, SNAPSHOT).run("run", config, collector)

    assert repository.get_funding_rates.await_count == int(enabled is True)
    assert collector.trades[-1]["pnl"] == pytest.approx(-204 + expected)
    assert portfolio.cash == pytest.approx(816 + expected, abs=2e-6)
    assert collector.equity_points[-1]["equity"] == pytest.approx(816 + expected, abs=2e-6)
    assert collector.periods_per_year == 8760.0
    result_metrics = collector.result_extra_metrics()
    assert result_metrics["trading_fees"] == 0.0
    assert "futures_funding_cost" not in result_metrics
    if enabled is not True:
        assert "futures_funding_warnings" not in result_metrics
    else:
        assert result_metrics["futures_funding_partial_cost"] == pytest.approx(-expected)
        assert result_metrics["futures_funding_model"] == "historical_events"
        assert result_metrics["futures_funding_warnings"] == 1
        assert result_metrics["futures_funding_carried_marks"] == 1
        assert collector.market_warnings[0].reason.endswith(
            "8 missing hourly rates, 1 off-boundary or duplicate events."
        )
        assert "annualization_calendar_warnings" not in result_metrics


@pytest.mark.asyncio
async def test_equity_calendar_is_loaded_from_instrument_metadata() -> None:
    """Apply the session calendar when Polygon identifies a cash equity.

    Given: A Polygon feed linked to an equity underlying.
    When: Run market inputs are loaded at the candle snapshot.
    Then: The backtest gets the expected 2026 regular-session hourly factor.
    """
    repository = AsyncMock(spec=Repository)
    repository.get_instrument_public_id_by_symbol.return_value = "equity-id"
    repository.get_underlying_for_instrument.return_value = {"asset_class": "equity"}
    market = await load_market(_config(instruments={"polygon": ["AAPL"]}), repository, SNAPSHOT)
    assert market.periods_per_year == pytest.approx(251.0 * 7)
    repository.get_underlying_for_instrument.assert_awaited_once_with("equity-id", SNAPSHOT)
    repository.get_funding_rates.assert_not_called()


@pytest.mark.asyncio
async def test_equity_run_is_annualized_from_its_own_dates() -> None:
    """Give the start and the end of the run to the annualization.

    Given: A 4h equity run with one week on each side of the March change of the clocks.
    When: Run market inputs are loaded at the candle snapshot.
    Then: The factor averages three winter and two summer candles per session.
    """
    config = _config(instruments={"polygon": ["AAPL"]})
    config.timeframe = "4h"
    config.start_date = datetime(2026, 3, 2, tzinfo=UTC)
    config.end_date = datetime(2026, 3, 14, tzinfo=UTC)
    market = await load_market(config, _polygon_repository("id", "equity"), SNAPSHOT)
    assert market.periods_per_year == pytest.approx(251.0 * 2.5)


def test_zero_strength_can_cover_an_existing_short() -> None:
    """Close a seeded short at the buy price.

    Given: A short position in a portfolio.
    When: A zero-strength sell signal asks to flatten.
    Then: The simulator buys back the whole quantity and realizes the gain.
    """
    portfolio = PortfolioTracker()
    portfolio.update_fill("BTC-USD", "sell", 2.0, 110.0, 0.0)
    fill = simulate_market_fill(
        "kraken", "BTC-USD", "sell", 100.0, START, portfolio, signal_strength=0
    )
    assert fill is not None
    assert fill.side == "buy"
    assert fill.pnl == pytest.approx(20.0)
    assert portfolio.position_qty("BTC-USD") == 0.0


@pytest.mark.asyncio
@pytest.mark.parametrize("delay", [0, 1])
async def test_funding_marks_terminal_open_position(delay: int) -> None:
    """Settle a signed funding credit inside the final bar.

    Given: Two completed bars and a negative rate between the final open and close,
        recorded for a perpetual with no active instrument specification.
    When: A position enters with same-close or next-open execution and remains open.
    Then: The final marked equity includes the credit while realized PnL stays empty.
    """
    key = ("kraken_futures", "BTC-USD-PERP")
    config = _config(
        {"_backtest": {"accrue_funding": True, "fill_delay_bars": delay}},
        {key[0]: [key[1]]},
    )
    repository = AsyncMock(spec=Repository)
    repository.get_instrument_public_id_by_symbol.return_value = "perp-id"
    repository.get_instrument_spec.return_value = None
    repository.get_funding_rates.return_value = [_rate(1.5, -0.01)]
    collector = ResultCollector()
    collector.market = await load_market(config, repository, SNAPSHOT)
    portfolio = PortfolioTracker(config.initial_balance)
    strategy = _strategy([[_buy(key[1])], []])
    tracker = SequenceTracker()
    closes: dict[str, float] = {}
    for bar in (_bar(0, 99, 100, key), _bar(1, 100, 105, key)):
        await process_time_batch(
            [bar], "run", config, strategy, portfolio, closes, collector, tracker, SNAPSHOT
        )
    collector.finish_funding(config.end_date, portfolio)

    assert portfolio.cash == pytest.approx(10.2, abs=2e-6)
    assert collector.equity_points[-1]["equity"] == pytest.approx(1081.2, abs=2e-6)
    assert collector.trades[0]["pnl"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("instrument_id", "kind", "venue"),
    [
        (None, "perpetual", None),
        ("id", "future", None),
        ("id", None, "kraken_futures"),
        ("id", "perpetual", "paper"),
        ("id", "perpetual", "kraken_futures"),
    ],
)
async def test_funding_requires_matching_perpetual_metadata(
    instrument_id: str | None, kind: str | None, venue: OrderExchange | None
) -> None:
    """Bound funding lookup to the resolved perpetual on the execution venue.

    Given: A feed that may lack a matching instrument, contract kind, or venue.
    When: Funding is enabled and no historical rate rows are available.
    Then: Only the verified contract triggers a funding query and no events are scheduled.
    """
    config = _config({"_backtest": {"accrue_funding": True}}, {"kraken_futures": ["BTC-USD-PERP"]})
    config.target_execution_exchange = venue
    repository = AsyncMock(spec=Repository)
    repository.get_instrument_public_id_by_symbol.return_value = instrument_id
    repository.get_instrument_spec.return_value = {"instrument_kind": kind} if kind else None
    repository.get_funding_rates.return_value = [_rate(1, float("nan"))]

    market = await load_market(config, repository, SNAPSHOT)

    assert not market.funding.rates
    if venue == "kraken_futures":
        repository.get_funding_rates.assert_awaited_once_with(
            instrument_public_id="id",
            exchange="kraken_futures",
            rate_type="perpetual_funding",
            direction="both",
            as_of=SNAPSHOT,
            range_start=START,
            range_end=END,
        )
        assert (
            market.warnings[0].reason
            == "No usable funding rates for BTC-USD-PERP. 10 expected hours."
        )
    else:
        repository.get_funding_rates.assert_not_called()
        if instrument_id is None:
            assert market.warnings[0].reason == "Unresolved contract BTC-USD-PERP."
        else:
            assert not market.warnings


@pytest.mark.asyncio
async def test_native_futures_funding_distinguishes_complete_rates_from_no_cost() -> None:
    """Treat a fully observed sequence of zero rates as complete.

    Given: A native perpetual with a zero funding rate for each expected hour.
    When: Market inputs are loaded with funding enabled.
    Then: Coverage produces no warning and the zero rates remain scheduled.
    """
    instrument = "BTC-USD-PERP"
    config = _config({"_backtest": {"accrue_funding": True}}, {"kraken_futures": [instrument]})
    repository = AsyncMock(spec=Repository)
    repository.get_instrument_public_id_by_symbol.return_value = "perp-id"
    repository.get_instrument_spec.return_value = {"instrument_kind": "perpetual"}
    repository.get_funding_rates.return_value = [_rate(hour, 0.0) for hour in range(1, 11)]

    market = await load_market(config, repository, SNAPSHOT)

    assert len(market.funding.rates[("kraken_futures", instrument)]) == 10
    assert not market.warnings
    collector = ResultCollector()
    collector.market = market
    assert collector.result_extra_metrics()["futures_funding_cost"] == 0.0


@pytest.mark.asyncio
@pytest.mark.parametrize("mark", [None, float("nan"), 0.0])
async def test_missing_usable_mark_is_not_reported_as_zero_funding(mark: float | None) -> None:
    """Keep the funding amount unknown when a held event cannot be priced.

    Given: A held perpetual with complete rates and no usable price for an event.
    When: The event is processed and the run result is collected.
    Then: The result counts an unpriced event and omits the funding cost.
    """
    instrument = "BTC-USD-PERP"
    feed = ("kraken_futures", instrument)
    config = _config({"_backtest": {"accrue_funding": True}}, {feed[0]: [instrument]})
    repository = AsyncMock(spec=Repository)
    repository.get_instrument_public_id_by_symbol.return_value = "perp-id"
    repository.get_instrument_spec.return_value = {"instrument_kind": "perpetual"}
    repository.get_funding_rates.return_value = [_rate(hour, 0.01) for hour in range(1, 11)]
    market = await load_market(config, repository, SNAPSHOT)
    portfolio = PortfolioTracker()
    portfolio.update_fill(instrument, "buy", 1.0, 100.0, 0.0)
    collector = ResultCollector()
    collector.market = market

    market.funding.advance(START + HOUR, {} if mark is None else {feed: mark}, portfolio)

    metrics = collector.result_extra_metrics()
    assert metrics["futures_funding_unpriced_events"] == 1
    assert "futures_funding_cost" not in metrics
    assert "futures_funding_partial_cost" not in metrics


@pytest.mark.asyncio
async def test_funding_does_not_charge_a_position_with_an_ambiguous_venue() -> None:
    """Refuse to apply Kraken funding to a position that might be a spot fill.

    Given: The same symbol is observed on Spot and Futures without a target venue.
    When: Funding would otherwise be enabled for the Futures feed.
    Then: A warning explains why no funding is scheduled for that symbol.
    """
    instrument = "BTC-USD"
    config = _config(
        {"_backtest": {"accrue_funding": True}},
        {"kraken": [instrument], "kraken_futures": [instrument]},
    )
    repository = AsyncMock(spec=Repository)
    repository.get_instrument_public_id_by_symbol.return_value = "perp-id"

    market = await load_market(config, repository, SNAPSHOT)

    assert not market.funding.rates
    assert (
        market.warnings[0].reason == "BTC-USD has multiple feeds without a single execution venue."
    )
    repository.get_funding_rates.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("identity", "asset_class", "spec_source", "expected", "warns"),
    [
        (None, None, None, 1757.0, True),
        ("id", "crypto", None, 8760.0, False),
        ("id", None, None, 1757.0, True),
        ("id", None, "polygon_rest_ticker_reference", 1757.0, False),
        ("id", None, "other", 1757.0, True),
    ],
)
async def test_polygon_calendar_uses_evidence_or_warns(
    identity: str | None,
    asset_class: str | None,
    spec_source: str | None,
    expected: float,
    warns: bool,
) -> None:
    """Use a conservative annualization factor when the catalog is incomplete.

    Given: Polygon feeds with varying levels of instrument evidence.
    When: The simulator loads the applicable trading calendar.
    Then: Unclassified equity-like feeds use US sessions and produce a warning.
    """
    repository = _polygon_repository(identity, asset_class, spec_source)
    market = await load_market(_config(instruments={"polygon": ["TEST"]}), repository, SNAPSHOT)

    assert market.periods_per_year == pytest.approx(expected)
    assert bool(market.warnings) is warns


def _polygon_repository(
    identity: str | None, asset_class: str | None, spec_source: str | None = None
) -> AsyncMock:
    """Return a Polygon metadata repository with the supplied snapshot evidence."""
    repository = AsyncMock(spec=Repository)
    repository.get_instrument_public_id_by_symbol.return_value = identity
    repository.get_underlying_for_instrument.return_value = (
        {"asset_class": asset_class} if asset_class is not None else None
    )
    repository.get_instrument_spec.return_value = (
        {"spec_source": spec_source} if spec_source is not None else None
    )
    return repository


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("asset_class", "spec_source", "message"),
    [
        ("unknown", None, "Invalid Polygon asset classification for AAPL"),
        (
            "crypto",
            "polygon_rest_ticker_reference",
            "Conflicting Polygon asset classification for AAPL",
        ),
    ],
)
async def test_polygon_invalid_or_conflicting_evidence_fails_closed(
    asset_class: str, spec_source: str | None, message: str
) -> None:
    """Reject a catalog that supplies unusable or contradictory information.

    Given: A Polygon instrument with invalid or conflicting asset evidence.
    When: The simulator tries to choose its annualization factor.
    Then: It fails with an error identifying the Polygon symbol.
    """
    config = _config(instruments={"polygon": ["AAPL"]})
    with pytest.raises(ValueError, match=message):
        await load_market(config, _polygon_repository("id", asset_class, spec_source), SNAPSHOT)


@pytest.mark.asyncio
async def test_explicit_polygon_crypto_prefix_can_use_continuous_calendar() -> None:
    """Recognize explicitly namespaced non-equity feeds without equity warnings.

    Given: An explicit Polygon crypto identifier with no catalog entry.
    When: The simulator selects a calendar.
    Then: The namespaced feed uses continuous annualization.
    """
    config = _config(instruments={"polygon": ["X:BTCUSD"]})
    market = await load_market(config, _polygon_repository(None, None), SNAPSHOT)

    assert market.periods_per_year == 8760.0
    assert market.warnings == []


@pytest.mark.asyncio
@pytest.mark.parametrize("equity_first", [True, False])
async def test_mixed_run_uses_the_equity_calendar(equity_first: bool) -> None:
    """Choose one conservative factor regardless of feed order.

    Given: A mixed run with confirmed US equity and continuous crypto candles.
    When: The simulator selects one factor for the portfolio's periodic returns.
    Then: The equity-session factor applies to the mixed run.
    """
    feeds = [("polygon", ["AAPL"]), ("kraken", ["BTC-USD"])]
    if not equity_first:
        feeds.reverse()
    config = _config(instruments=dict(feeds))
    market = await load_market(config, _polygon_repository("id", "equity"), SNAPSHOT)

    assert market.periods_per_year == 1757.0
    assert market.warnings == []


@pytest.mark.asyncio
async def test_attribution_can_reuse_the_observing_feed_for_paper() -> None:
    """Price a paper-attributed order on its observed market.

    Given: A strategy observing a Kraken instrument and attributing orders to paper.
    When: It buys on the first close of a two-bar run.
    Then: It executes at the second Kraken bar's open with no blocked fill.
    """
    config = _config()
    config.target_execution_exchange = "paper"
    bars = [_bar(0, 100, 101), _bar(1, 102, 110)]
    collector, _ = await _batches(config, bars, _strategy([[_buy()], []]))

    assert collector.trades[0]["price"] == 102.0
    assert collector.cross_asset_blocked_fills == 0


@pytest.mark.asyncio
async def test_trade_pnl_reconciles_multiple_commissioned_entries() -> None:
    """Include actual entry notional across two separately priced buys.

    Given: A strategy buying half the available cash twice with commission and slippage.
    When: It closes the full accumulated position.
    Then: Realized net PnL equals exit proceeds minus both entries and all commissions.
    """
    config = _config(commission_bps=200.0)
    config.slippage_bps = 100.0
    sell = StrategySignal("BTC-USD", "sell", 1.0, "exit", 300.0)
    bars = [_bar(0, 90, 90), _bar(1, 100, 100), _bar(2, 200, 300), _bar(3, 300, 400)]
    collector, portfolio = await _batches(
        config, bars, _strategy([[_buy(strength=0.5)], [_buy(strength=0.5)], [sell], []])
    )

    first, second, close = collector.trades
    assert (first["price"], second["price"], close["price"]) == (101.0, 202.0, 297.0)
    assert close["pnl"] == pytest.approx(portfolio.cash - config.initial_balance)


@pytest.mark.asyncio
async def test_daily_warmup_excludes_the_candle_straddling_start() -> None:
    """Keep the entire straddling OHLC bar out of strategy warmup.

    Given: A daily run starting at noon, with one fully closed warmup bar and
        a midnight bar whose close falls after the start.
    When: A strategy buys on its second observed candle.
    Then: The strategy sees the prior day and the first full active day, and
        the buy fills at the following day's open.
    """
    config = _config()
    config.start_date = START + 12 * HOUR
    config.end_date = START + 72 * HOUR
    config.timeframe = "1d"
    strategy = _strategy([[], [_buy()], [], []])
    bars = [
        _bar(-24, 80, 90),
        _bar(0, 100, 999),
        _bar(24, 101, 105),
        _bar(48, 150, 200),
    ]

    collector, _ = await _batches(config, bars, strategy)

    observed = [
        CandleData.model_validate_json(call.args[1]).open_at
        for call in strategy._handle_candle_data.await_args_list
    ]
    assert observed == [bars[0].open_at, bars[2].open_at, bars[3].open_at]
    (trade,) = collector.trades
    assert trade["executed_at"] == START + 48 * HOUR
    assert trade["price"] == 150.0


async def _run_direct(
    config: BacktestConfig,
    repository: AsyncMock,
    bars: list[CandleEvent],
    strategy: BaseStrategy,
) -> ResultCollector:
    """Run the actual direct engine with isolated strategy and instrument fixtures."""
    repository.get_candles.return_value = [bar.row for bar in bars]
    collector = ResultCollector()
    with (
        patch.dict(
            StrategyFactory.STRATEGY_CLASSES,
            {"MACDCrossover": MagicMock(return_value=strategy)},
        ),
        patch("snapper.strategies.models.is_tradeable", return_value=True),
    ):
        await DirectDbEngine(repository, config.end_date + HOUR).run("run", config, collector)
    return collector


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("timeframe", "first_open", "next_open", "factor"),
    [("4h", -56.0, 14.5, 502.0), ("1h", 14.5, 17.5, 1757.0)],
)
async def test_equity_session_gap_does_not_change_annualization_or_fill_delay(
    timeframe: str, first_open: float, next_open: float, factor: float
) -> None:
    """Keep regular-session scaling across weekends and gaps within a session.

    Given: Two equity candles separated by a weekend or missing intraday candles.
    When: The strategy buys after the first observed bar.
    Then: It fills on the next observed open and uses the scheduled session factor.
    """
    key = ("polygon", "AAPL")
    config = _config(instruments={key[0]: [key[1]]})
    config.start_date = START - timedelta(days=3)
    config.timeframe = timeframe
    bars = [_bar(first_open, 95, 98, key), _bar(next_open, 120, 121, key)]
    config.end_date = START + 20 * HOUR

    collector = await _run_direct(
        config, _polygon_repository("id", "equity"), bars, _strategy([[_buy(key[1])], []])
    )

    (trade,) = collector.trades
    assert trade["executed_at"] == bars[1].open_at
    assert trade["price"] == 120.0
    assert collector.periods_per_year == factor


@pytest.mark.asyncio
async def test_same_close_funding_uses_the_exact_boundary_close_mark() -> None:
    """Price a print at the close before executing a same-close sell.

    Given: A position of 10.2 units and an exit bar with open 105 and close 120.
    When: A 1% funding charge occurs at that bar's close as the position exits.
    Then: Funding costs 12.24 and reduces the 204.00 gross gain to 191.76.
    """
    key = ("kraken_futures", "BTC-USD-PERP")
    config = _config(
        {"_backtest": {"accrue_funding": True, "fill_delay_bars": 0}},
        {key[0]: [key[1]]},
    )
    repository = AsyncMock(spec=Repository)
    repository.get_instrument_public_id_by_symbol.return_value = "perp-id"
    repository.get_instrument_spec.return_value = None
    repository.get_funding_rates.return_value = [_rate(2, 0.01)]
    sell = StrategySignal(key[1], "sell", 1.0, "exit", 120.0)

    collector = await _run_direct(
        config,
        repository,
        [_bar(0, 99, 100, key), _bar(1, 105, 120, key)],
        _strategy([[_buy(key[1])], [sell]]),
    )

    assert collector.trades[-1]["pnl"] == pytest.approx(191.76)
    assert collector.equity_points[-1]["equity"] == pytest.approx(1211.76, abs=2e-6)


@pytest.mark.asyncio
async def test_end_of_data_persists_unfilled_count_and_calendar_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Surface terminal orders and unclassified-calendar assumptions in the persisted result.

    Given: A buy on the last bar of a Polygon run without catalog metadata.
    When: The engine reaches the end of data and the runner persists the artifacts.
    Then: The result contains one unfilled order, a calendar warning event, and a log warning.
    """
    key = ("polygon", "AAPL")
    config = _config(instruments={key[0]: [key[1]]})
    collector = await _run_direct(
        config,
        _polygon_repository(None, None),
        [_bar(0, 100, 101, key)],
        _strategy([[_buy(key[1])]]),
    )
    artifacts = AsyncMock(spec=BacktestRepository)
    artifacts.complete_run.return_value = True
    assert await BacktestRunnerProcess("run", "sqlite+aiosqlite://")._persist_artifacts(
        artifacts, "run", collector, config
    )

    assert collector.trades == []
    assert collector.pending_fills == {}
    artifacts.complete_run.assert_awaited_once()
    transition, stored = artifacts.complete_run.await_args.args
    assert transition.public_id == "run"
    result = stored.result
    assert result["extra_metrics"] == {
        "annualization_calendar_warnings": 1,
        "unfilled_orders_at_end": 1,
    }
    assert any(
        item["event_type"] == "metric_warning"
        and item["detail"]
        == {
            "metric": "periods_per_year",
            "reason": "Unclassified Polygon feed AAPL. Using US equity sessions.",
        }
        for item in stored.events
    )
    assert "Backtest run has unfilled orders at end of data (count=1)" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("delay", [0, 1])
async def test_allow_short_round_trip_via_batch_processor_without_loaded_market(
    delay: int,
) -> None:
    """Exercise batch-processor allow_short fallback when collector.market is None.

    Given: A backtest config with allow_short=True and no loaded market metadata,
    When: A SELL enters from flat and a BUY covers on same-close or next-open,
    Then: The trade sequence realizes the expected short profit.
    """
    config = _config({"_backtest": {"allow_short": True, "fill_delay_bars": delay}})
    bars = [_bar(0, 100, 100), _bar(1, 100, 80), _bar(2, 80, 80)]
    sell = StrategySignal("BTC-USD", "sell", 1.0, "short_entry", 100.0)
    buy = StrategySignal("BTC-USD", "buy", 1.0, "short_cover", 80.0)
    collector, portfolio = await _batches(config, bars, _strategy([[sell], [buy], []]))
    assert len(collector.trades) == 2
    assert collector.trades[0]["side"] == "sell"
    assert collector.trades[0]["pnl"] is None
    assert collector.trades[1]["side"] == "buy"
    assert collector.trades[1]["pnl"] == pytest.approx(204.0)
    assert portfolio.position_qty("BTC-USD") == pytest.approx(0.0)
    assert portfolio.cash == pytest.approx(1224.0)


@pytest.mark.asyncio
async def test_allow_short_direct_and_zmq_parity_with_funding() -> None:
    """Verify short round-trip parity across DirectDbEngine and ZmqReplayEngine.

    Given: Perpetual candles with a positive funding rate while short,
    When: DirectDbEngine and ZmqReplayEngine run with allow_short and accrue_funding enabled,
    Then: Both engines credit the short holder and produce identical metrics.
    """
    market = ("kraken_futures", "BTC-USD")
    config = _config(
        {"_backtest": {"allow_short": True, "accrue_funding": True}},
        {market[0]: [market[1]]},
    )
    bars = [_bar(0, 100, 100, market), _bar(1, 100, 80, market), _bar(2, 80, 80, market)]
    repository = AsyncMock(spec=Repository)
    repository.get_candles.return_value = [bar.row for bar in bars]
    repository.get_instrument_public_id_by_symbol.return_value = "perp-id"
    repository.get_instrument_spec.return_value = {"instrument_kind": "perpetual"}
    repository.get_funding_rates.return_value = [_rate(1.5, 0.01)]
    sell = StrategySignal(market[1], "sell", 1.0, "short_entry", 100.0)
    buy = StrategySignal(market[1], "buy", 1.0, "short_cover", 80.0)

    def _build_stub(*_args: object, **_kwargs: object) -> BaseStrategy:
        """Build a fresh deterministic short round-trip stub per engine run."""
        return _strategy([[sell], [buy], []])

    class _ReplayShortStrategy(BaseStrategy):
        """Deterministic short round-trip strategy for ZMQ replay parity."""

        def __init__(self, strategy_config: StrategyConfig) -> None:
            """Initialize the stub candle counter."""
            super().__init__(strategy_config)
            self._index = 0

        async def reset(self) -> None:
            """Reset the stub candle counter."""
            self._index = 0

        async def _handle_candle_data(self, instrument: str, payload: str) -> list[StrategySignal]:
            """Emit short entry on bar 0 and cover on bar 1."""
            idx = self._index
            self._index += 1
            if idx == 0:
                return [sell]
            if idx == 1:
                return [buy]
            return []

    direct_collector = ResultCollector()
    zmq_collector = ResultCollector()
    with (
        patch.dict(
            StrategyFactory.STRATEGY_CLASSES,
            {"MACDCrossover": MagicMock(side_effect=_build_stub)},
        ),
        patch("snapper.strategies.models.is_tradeable", return_value=True),
    ):
        direct_portfolio, _ = await DirectDbEngine(repository, SNAPSHOT).run(
            "run-dir", config, direct_collector
        )
    with (
        patch.dict(
            StrategyFactory.STRATEGY_CLASSES,
            {"MACDCrossover": _ReplayShortStrategy},
        ),
        patch("snapper.strategies.models.is_tradeable", return_value=True),
    ):
        zmq_portfolio, _ = await ZmqReplayEngine(repository, SNAPSHOT).run(
            "run-zmq", config, zmq_collector
        )

    assert len(direct_collector.trades) == 2
    assert len(zmq_collector.trades) == 2
    expected_pnl = 204.0 + 10.2
    assert direct_collector.trades[-1]["pnl"] == pytest.approx(expected_pnl)
    assert zmq_collector.trades[-1]["pnl"] == pytest.approx(expected_pnl)
    assert direct_portfolio.cash == pytest.approx(1020.0 + expected_pnl, abs=2e-6)
    assert zmq_portfolio.cash == pytest.approx(1020.0 + expected_pnl, abs=2e-6)
    direct_metrics = compute_metrics(direct_collector.equity_points, direct_collector.trades)
    zmq_metrics = compute_metrics(zmq_collector.equity_points, zmq_collector.trades)
    assert direct_metrics.total_trades == 1
    assert direct_metrics.win_rate == pytest.approx(1.0)
    assert direct_metrics.total_pnl == pytest.approx(zmq_metrics.total_pnl)
