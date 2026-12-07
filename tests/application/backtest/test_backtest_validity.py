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
from snapper.application.portfolio.models import PortfolioTracker
from snapper.core.json_types import JsonObject
from snapper.core.types import OrderExchange
from snapper.data.repository import Repository
from snapper.data.repository_types import CandleRow
from snapper.data.repository_types import FundingRateRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.strategies.base import BaseStrategy
from snapper.strategies.factory import StrategyFactory
from snapper.strategies.macd import MACDCrossover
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
    assert periods_per_year(timeframe, equity_year=year) == pytest.approx(expected)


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


@pytest.mark.parametrize("settings", [{"fill_delay_bars": -1}, {"accrue_funding": "yes"}])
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
    explicit = _config({"_backtest": {"fill_delay_bars": 1, "accrue_funding": False}})
    legacy = _config({"_backtest": {"fill_delay_bars": 0}})
    funding = _config({"_backtest": {"accrue_funding": True}})
    assert compute_fingerprint(explicit, for_pairing=True) == default
    assert compute_fingerprint(legacy, for_pairing=True) != default
    assert compute_fingerprint(funding, for_pairing=True) != default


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
@pytest.mark.parametrize(("enabled", "expected"), [(False, 0.0), (True, -18.36)])
async def test_funding_is_opt_in_and_only_charges_held_positions(
    enabled: bool, expected: float
) -> None:
    """Feed effective-time funding through the engine and include it in exit PnL.

    Given: An event at entry before the fill, a 1% charge within the holding
        interval, and another 1% charge at the exit open.
    When: The run executes with the funding switch off or on.
    Then: Only held-period events change cash, equity, and round-trip PnL.
    """
    config = _config(
        {"_backtest": {"accrue_funding": enabled}}, {"kraken_futures": ["BTC-USD-PERP"]}
    )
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

    assert repository.get_funding_rates.await_count == int(enabled)
    assert collector.trades[-1]["pnl"] == pytest.approx(-204 + expected)
    assert portfolio.cash == pytest.approx(816 + expected, abs=2e-6)
    assert collector.equity_points[-1]["equity"] == pytest.approx(816 + expected, abs=2e-6)
    assert collector.periods_per_year == 8760.0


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
    assert market.periods_per_year == pytest.approx(251.0 * 6.5)
    repository.get_underlying_for_instrument.assert_awaited_once_with("equity-id", SNAPSHOT)
    repository.get_funding_rates.assert_not_called()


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
    repository.get_funding_rates.return_value = []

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
    else:
        repository.get_funding_rates.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("identity", "asset_class", "spec_source", "expected"),
    [
        (None, None, None, 8760.0),
        ("id", "crypto", None, 8760.0),
        ("id", None, None, 8760.0),
        ("id", None, "polygon_rest_ticker_reference", 1631.5),
        ("id", None, "other", 8760.0),
    ],
)
async def test_cash_equity_metadata_and_continuous_fallback(
    identity: str | None, asset_class: str | None, spec_source: str | None, expected: float
) -> None:
    """Select the calendar using equity metadata rather than venue alone.

    Given: Polygon feeds with varying levels of instrument evidence.
    When: The simulator loads the applicable trading calendar.
    Then: Verified cash shares use US sessions and the remaining feeds use continuous cadence.
    """
    repository = AsyncMock(spec=Repository)
    repository.get_instrument_public_id_by_symbol.return_value = identity
    repository.get_underlying_for_instrument.return_value = (
        {"asset_class": asset_class} if asset_class is not None else None
    )
    repository.get_instrument_spec.return_value = (
        {"spec_source": spec_source} if spec_source is not None else None
    )

    market = await load_market(_config(instruments={"polygon": ["TEST"]}), repository, SNAPSHOT)

    assert market.periods_per_year == pytest.approx(expected)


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
