"""Market metadata and optional historical funding for a backtest run."""

from collections import deque
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from math import isfinite

from snapper.application.backtest.calendar import parse_timeframe
from snapper.application.backtest.calendar import periods_per_year
from snapper.application.backtest.config import BacktestConfig
from snapper.application.backtest.metrics import MetricWarning
from snapper.application.backtest.options import BacktestOptions
from snapper.application.backtest.options import backtest_options
from snapper.application.portfolio.models import PortfolioTracker
from snapper.application.updaters.symbols.polygon_cash_profile import POLYGON_CASH_PROFILE_SOURCE
from snapper.core.types import AssetTypeEnum
from snapper.core.types import ExchangeEnum
from snapper.core.types import InstrumentKindEnum
from snapper.data.repository import Repository
from snapper.data.repository_types import FundingRateRow

MarketKey = tuple[str, str]
FUNDING_METRIC = "futures_funding"


@dataclass
class FundingAccruals:
    """Track unsettled historical events and funding attributed to open trades."""

    rates: dict[MarketKey, deque[FundingRateRow]] = field(default_factory=dict)
    marks: dict[MarketKey, float] = field(default_factory=dict)
    open_costs: dict[str, float] = field(default_factory=dict)
    net_cost: float = 0.0
    priced_events: int = 0
    carried_marks: int = 0
    unpriced_events: int = 0

    def advance(
        self,
        boundary: datetime,
        boundary_marks: dict[MarketKey, float],
        portfolio: PortfolioTracker,
    ) -> None:
        """Settle through a bar boundary before orders and refresh the known marks.

        Args:
            boundary: The current simulation boundary.
            boundary_marks: Opening or closing marks known at the boundary, keyed by feed.
            portfolio: Portfolio to charge for positions held at each event.
        """
        for market, rates in self.rates.items():
            while rates and rates[0]["effective_from"] <= boundary:
                rate = rates.popleft()
                exact = boundary_marks.get(market) if rate["effective_from"] == boundary else None
                self._settle(market[1], rate["rate"], exact, self.marks.get(market), portfolio)
        self.marks.update(boundary_marks)

    def _settle(
        self,
        instrument: str,
        rate: float,
        exact_mark: float | None,
        carried_mark: float | None,
        portfolio: PortfolioTracker,
    ) -> None:
        """Apply one charge to the holder immediately before the boundary."""
        quantity = portfolio.position_qty(instrument)
        if quantity == 0:
            return
        mark = exact_mark if exact_mark is not None else carried_mark
        if mark is None or not isfinite(mark) or mark <= 0:
            self.unpriced_events += 1
            return
        if exact_mark is None:
            self.carried_marks += 1
        charge = quantity * mark * rate
        portfolio.accrue_funding(instrument, charge)
        self.open_costs[instrument] = self.open_costs.get(instrument, 0.0) + charge
        self.net_cost += charge
        self.priced_events += 1


@dataclass
class BacktestMarket:
    """Calendar and point-in-time market inputs shared by both engines."""

    periods_per_year: float
    options: BacktestOptions
    interval: tuple[int, str]
    funding: FundingAccruals
    warnings: list[MetricWarning] = field(default_factory=list)


async def load_market(
    config: BacktestConfig, repository: Repository, snapshot_as_of: datetime
) -> BacktestMarket:
    """Load instrument metadata and optional funding at the candle snapshot.

    Args:
        config: Backtest configuration and observed instruments.
        repository: Source of instrument metadata and historical funding.
        snapshot_as_of: Bitemporal snapshot shared with the candle queries.

    Returns:
        Market calendar and optional funding for this simulation.
    """
    options = backtest_options(config.strategy_params)
    funding = FundingAccruals()
    has_equity_session = False
    warnings: list[MetricWarning] = []
    for exchange, instruments in config.instruments.items():
        for instrument in instruments:
            market = (exchange, instrument)
            needs_funding = (
                options.accrue_funding
                and exchange == ExchangeEnum.KRAKEN_FUTURES
                and config.target_execution_exchange in (None, exchange)
            )
            instrument_id = await _resolve_market(repository, market, snapshot_as_of, needs_funding)
            if exchange == ExchangeEnum.POLYGON:
                uses_sessions = await _uses_equity_calendar(
                    repository, instrument, instrument_id, snapshot_as_of, warnings
                )
                has_equity_session = has_equity_session or uses_sessions
            if needs_funding:
                rows, warning = await _load_funding(
                    repository, market, instrument_id, config, snapshot_as_of
                )
                if rows:
                    funding.rates[market] = deque(rows)
                if warning is not None:
                    warnings.append(warning)
    equity_run = (config.start_date, config.end_date) if has_equity_session else None
    return BacktestMarket(
        periods_per_year(config.timeframe, equity_run),
        options,
        parse_timeframe(config.timeframe),
        funding,
        warnings,
    )


async def _resolve_market(
    repository: Repository, market: MarketKey, snapshot_as_of: datetime, needs_funding: bool
) -> str | None:
    """Resolve instruments that require calendar or funding metadata."""
    exchange, instrument = market
    if exchange == ExchangeEnum.POLYGON or needs_funding:
        return await repository.get_instrument_public_id_by_symbol(
            instrument, exchange, snapshot_as_of
        )
    return None


async def _uses_equity_calendar(
    repository: Repository,
    instrument: str,
    instrument_id: str | None,
    snapshot_as_of: datetime,
    warnings: list[MetricWarning],
) -> bool:
    """Classify a Polygon feed and warn if the catalog cannot resolve its cadence."""
    if instrument_id is not None:
        underlying = await repository.get_underlying_for_instrument(instrument_id, snapshot_as_of)
        if underlying is not None and underlying["asset_class"] == AssetTypeEnum.EQUITY:
            return True

        spec = await repository.get_instrument_spec(instrument_id, as_of=snapshot_as_of)
        if spec is not None and spec["spec_source"] == POLYGON_CASH_PROFILE_SOURCE:
            if underlying is not None:
                raise ValueError(f"Conflicting Polygon asset classification for {instrument}")
            return True
        if underlying is not None:
            try:
                AssetTypeEnum(underlying["asset_class"])
            except ValueError as exc:
                raise ValueError(f"Invalid Polygon asset classification for {instrument}") from exc
            return False

    if instrument.startswith(("X:", "C:", "I:")):
        return False

    warnings.append(
        MetricWarning(
            "periods_per_year", f"Unclassified Polygon feed {instrument}. Using US equity sessions."
        )
    )
    return True


async def _load_funding(
    repository: Repository,
    market: MarketKey,
    instrument_id: str | None,
    config: BacktestConfig,
    snapshot_as_of: datetime,
) -> tuple[list[FundingRateRow], MetricWarning | None]:
    """Read finalized, signed funding rates for a perpetual contract."""
    exchange, instrument = market
    if instrument_id is None:
        return [], MetricWarning(FUNDING_METRIC, f"Unresolved contract {instrument}.")
    ambiguous = config.target_execution_exchange is None and any(
        market_exchange != exchange and instrument in instruments
        for market_exchange, instruments in config.instruments.items()
    )
    if ambiguous:
        return [], MetricWarning(
            FUNDING_METRIC, f"{instrument} has multiple feeds without a single execution venue."
        )
    spec = await repository.get_instrument_spec(instrument_id, as_of=snapshot_as_of)
    if spec is not None and spec["instrument_kind"] not in (None, InstrumentKindEnum.PERPETUAL):
        return [], None
    rows = await repository.get_funding_rates(
        instrument_public_id=instrument_id,
        exchange=exchange,
        rate_type="perpetual_funding",
        direction="both",
        as_of=snapshot_as_of,
        range_start=config.start_date,
        range_end=config.end_date,
    )
    usable = [row for row in rows if isfinite(row["rate"])]
    return usable, _kraken_futures_coverage(instrument, usable, config)


def _kraken_futures_coverage(
    instrument: str, rows: list[FundingRateRow], config: BacktestConfig
) -> MetricWarning | None:
    """Report missing hourly rates inside a native Kraken Futures run window."""
    start_hour = int(config.start_date.timestamp() // 3600)
    end_hour = int(config.end_date.timestamp() // 3600)
    if not rows:
        return MetricWarning(
            FUNDING_METRIC,
            f"No usable funding rates for {instrument}. {end_hour - start_hour} expected hours.",
        )
    timestamps = [row["effective_from"].timestamp() for row in rows]
    covered_hours = {int(stamp // 3600) for stamp in timestamps if stamp % 3600 == 0}
    missing_hours = (
        end_hour - start_hour - sum(start_hour < hour <= end_hour for hour in covered_hours)
    )
    off_boundary_or_duplicate = len(rows) - len(covered_hours)
    if not (missing_hours or off_boundary_or_duplicate):
        return None
    return MetricWarning(
        FUNDING_METRIC,
        f"{instrument}: {missing_hours} missing hourly rates, "
        f"{off_boundary_or_duplicate} off-boundary or duplicate events.",
    )
