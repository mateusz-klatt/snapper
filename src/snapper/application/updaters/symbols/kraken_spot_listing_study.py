"""Paper outcome evaluator for newly tradable Kraken Spot crypto listings.

Evaluates 5-minute, 1-hour, and 24-hour paper outcomes after a crypto Spot asset
becomes tradable on Kraken, measuring spread, order-book depth, cumulative
traded volume, book-walking fills, slippage, trading fees, missing feeds, and
delistings. Strictly separates the verified low-cap cohort from the broad
listing cohort without placing any orders or mutating live trading state.
"""

import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from statistics import median
from typing import Final
from typing import Literal

from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue

HORIZON_MINUTES: Final[tuple[int, ...]] = (5, 60, 1440)
_BPS_SCALE: Final[float] = 10_000.0

HorizonStatus = Literal["measurable", "partial_fill", "unfillable", "missing_feed", "delisted"]
MarketCapMatchStatus = Literal["matched", "unknown", "ambiguous"]
CohortName = Literal["low_cap", "broad"]


@dataclass(frozen=True, slots=True)
class BookLevel:
    """One price/quantity level in a synthetic or recorded order-book snapshot."""

    price: float
    quantity: float


@dataclass(frozen=True, slots=True)
class BookSnapshot:
    """Point-in-time top-of-book and depth snapshot for one trading pair."""

    timestamp: datetime
    bids: tuple[BookLevel, ...]
    asks: tuple[BookLevel, ...]


@dataclass(frozen=True, slots=True)
class TradePrint:
    """One recorded public trade print for volume and first-trade measurement."""

    timestamp: datetime
    price: float
    size: float
    side: Literal["buy", "sell"] = "buy"


@dataclass(frozen=True, slots=True)
class PaperStudyConfig:
    """Parameters governing realistic paper execution and cohort classification.

    Attributes:
        notional_usd: Hypothetical entry notional walked through ask liquidity.
        taker_fee_bps: Per-leg Kraken Spot taker fee in basis points.
        low_cap_threshold_usd: Maximum verified circulating market cap for the
            separate low-cap cohort.
        max_quote_staleness_seconds: Maximum age of a book snapshot accepted at
            entry or at a horizon checkpoint before treating the feed as missing.
    """

    notional_usd: float = 100.0
    taker_fee_bps: float = 40.0
    low_cap_threshold_usd: float = 100_000_000.0
    max_quote_staleness_seconds: float = 60.0


@dataclass(frozen=True, slots=True)
class MarketCapEvidence:
    """Point-in-time market-cap classification carried into paper cohort evaluation."""

    status: MarketCapMatchStatus = "unknown"
    circulating_market_cap_usd: float | None = None
    observed_at: datetime | None = None
    source: str | None = None


@dataclass(frozen=True, slots=True)
class ListingPaperInput:
    """Recorded lifecycle and market-data evidence for one observed Spot listing."""

    canonical_base: str
    pair: str
    first_observed_at: datetime
    first_tradable_at: datetime
    feed_subscribed_at: datetime | None
    first_trade_at: datetime | None
    delisted_at: datetime | None
    market_cap: MarketCapEvidence
    book_snapshots: tuple[BookSnapshot, ...]
    trades: tuple[TradePrint, ...]


@dataclass(frozen=True, slots=True)
class FillSimulation:
    """Result of walking one side of an order book for a paper entry or exit."""

    filled_base: float
    filled_notional_usd: float
    vwap: float | None
    fill_ratio: float
    slippage_bps: float | None
    fee_usd: float


@dataclass(frozen=True, slots=True)
class HorizonOutcome:
    """Measured market quality and paper round-trip outcome at one horizon."""

    horizon_minutes: int
    checkpoint_at: datetime
    status: HorizonStatus
    spread_bps: float | None
    top_bid_depth_usd: float | None
    top_ask_depth_usd: float | None
    total_bid_depth_usd: float | None
    total_ask_depth_usd: float | None
    cumulative_volume_base: float
    cumulative_volume_usd: float
    trade_count: int
    entry_fill_ratio: float
    exit_fill_ratio: float
    entry_slippage_bps: float | None
    exit_slippage_bps: float | None
    total_fee_bps: float | None
    gross_return_bps: float | None
    net_return_bps: float | None
    measurable_roundtrip_fill: bool


@dataclass(frozen=True, slots=True)
class ListingStudyResult:
    """Per-listing paper evaluation across 5m, 1h, and 24h horizons."""

    canonical_base: str
    pair: str
    cohort: CohortName
    market_cap_status: MarketCapMatchStatus
    market_cap_usd: float | None
    first_observed_at: datetime
    first_tradable_at: datetime
    feed_subscribed_at: datetime | None
    first_trade_at: datetime | None
    entry_timestamp: datetime | None
    ack_delay_seconds: float | None
    first_trade_delay_seconds: float | None
    horizons: dict[int, HorizonOutcome]


@dataclass(frozen=True, slots=True)
class CohortHorizonSummary:
    """Aggregate statistics for one cohort at one evaluation horizon."""

    horizon_minutes: int
    total_listings: int
    measurable_fill_count: int
    partial_or_unfillable_count: int
    missing_feed_count: int
    delisted_count: int
    median_spread_bps: float | None
    median_bid_depth_usd: float | None
    median_ask_depth_usd: float | None
    median_volume_usd: float | None
    median_gross_return_bps: float | None
    median_net_return_bps: float | None
    median_total_cost_bps: float | None


@dataclass(frozen=True, slots=True)
class CohortStudySummary:
    """Cohort-level report separating low-cap and broad listing populations."""

    cohort_name: CohortName
    listing_count: int
    matched_low_cap_count: int
    matched_non_low_cap_count: int
    unknown_market_cap_count: int
    ambiguous_market_cap_count: int
    horizons: dict[int, CohortHorizonSummary]


@dataclass(frozen=True, slots=True)
class ListingStudyReport:
    """Complete paper study output keeping low-cap separate from broad listings."""

    config: PaperStudyConfig
    results: tuple[ListingStudyResult, ...]
    low_cap_cohort: CohortStudySummary
    broad_cohort: CohortStudySummary

    def to_dict(self) -> JsonObject:
        """Serialize the study report to a deterministic JSON-compatible mapping.

        Returns:
            JSON-serializable dictionary containing study config and cohort summaries.
        """
        return {
            "config": {
                "notional_usd": self.config.notional_usd,
                "taker_fee_bps": self.config.taker_fee_bps,
                "low_cap_threshold_usd": self.config.low_cap_threshold_usd,
                "max_quote_staleness_seconds": self.config.max_quote_staleness_seconds,
            },
            "listing_count": len(self.results),
            "low_cap_cohort": _cohort_to_dict(self.low_cap_cohort),
            "broad_cohort": _cohort_to_dict(self.broad_cohort),
        }


def classify_study_cohort(
    market_cap: MarketCapEvidence,
    *,
    low_cap_threshold_usd: float,
) -> CohortName:
    """Assign ``low_cap`` only on an unambiguous matched circulating cap at or below threshold.

    Args:
        market_cap: Point-in-time circulating market-cap resolution for the asset.
        low_cap_threshold_usd: Inclusive upper bound in USD for the low-cap cohort.

    Returns:
        ``"low_cap"`` when unambiguously matched at or below threshold, else ``"broad"``.
    """
    if market_cap.status != "matched":
        return "broad"
    value = market_cap.circulating_market_cap_usd
    if value is None or not math.isfinite(value) or value <= 0.0:
        return "broad"
    return "low_cap" if value <= low_cap_threshold_usd else "broad"


def _valid_levels(levels: Sequence[BookLevel], *, descending: bool) -> list[BookLevel]:
    """Keep strictly positive finite book levels ordered from best to deepest."""
    cleaned = [
        lvl
        for lvl in levels
        if math.isfinite(lvl.price)
        and math.isfinite(lvl.quantity)
        and lvl.price > 0.0
        and lvl.quantity > 0.0
    ]
    cleaned.sort(key=lambda lvl: lvl.price, reverse=descending)
    return cleaned


def _book_metrics(
    snapshot: BookSnapshot,
) -> tuple[float, float, float, float, float, float, list[BookLevel], list[BookLevel]] | None:
    """Extract mid, spread, and USD depth from one non-crossed book snapshot."""
    bids = _valid_levels(snapshot.bids, descending=True)
    asks = _valid_levels(snapshot.asks, descending=False)
    if not bids or not asks:
        return None
    best_bid = bids[0].price
    best_ask = asks[0].price
    if best_ask < best_bid:
        return None
    mid = (best_bid + best_ask) / 2.0
    spread_bps = ((best_ask - best_bid) / mid) * _BPS_SCALE
    top_bid_usd = best_bid * bids[0].quantity
    top_ask_usd = best_ask * asks[0].quantity
    total_bid_usd = sum(lvl.price * lvl.quantity for lvl in bids)
    total_ask_usd = sum(lvl.price * lvl.quantity for lvl in asks)
    return (
        mid,
        spread_bps,
        top_bid_usd,
        top_ask_usd,
        total_bid_usd,
        total_ask_usd,
        bids,
        asks,
    )


def _walk_buy_asks(
    asks: Sequence[BookLevel],
    *,
    notional_usd: float,
    reference_mid: float,
    taker_fee_bps: float,
) -> FillSimulation:
    """Simulate a paper market buy walking ascending ask levels for ``notional_usd``."""
    remaining_usd = notional_usd
    filled_base = 0.0
    spent_usd = 0.0
    for level in asks:
        level_usd = level.price * level.quantity
        take_usd = min(remaining_usd, level_usd)
        filled_base += take_usd / level.price
        spent_usd += take_usd
        remaining_usd -= take_usd
        if remaining_usd <= 1e-12:
            break
    vwap = spent_usd / filled_base
    fill_ratio = min(1.0, spent_usd / notional_usd)
    slippage_bps = ((vwap - reference_mid) / reference_mid) * _BPS_SCALE
    fee_usd = spent_usd * (taker_fee_bps / _BPS_SCALE)
    return FillSimulation(filled_base, spent_usd, vwap, fill_ratio, slippage_bps, fee_usd)


def _walk_sell_bids(
    bids: Sequence[BookLevel],
    *,
    base_quantity: float,
    reference_mid: float,
    taker_fee_bps: float,
) -> FillSimulation:
    """Simulate a paper market sell walking descending bid levels for ``base_quantity``."""
    remaining_base = base_quantity
    sold_base = 0.0
    proceeds_usd = 0.0
    for level in bids:
        take_base = min(remaining_base, level.quantity)
        sold_base += take_base
        proceeds_usd += take_base * level.price
        remaining_base -= take_base
        if remaining_base <= 1e-12:
            break
    vwap = proceeds_usd / sold_base
    fill_ratio = min(1.0, sold_base / base_quantity)
    slippage_bps = ((reference_mid - vwap) / reference_mid) * _BPS_SCALE
    fee_usd = proceeds_usd * (taker_fee_bps / _BPS_SCALE)
    return FillSimulation(sold_base, proceeds_usd, vwap, fill_ratio, slippage_bps, fee_usd)


def _latest_fresh_snapshot(
    snapshots: Sequence[BookSnapshot],
    *,
    target_time: datetime,
    max_staleness_seconds: float,
) -> BookSnapshot | None:
    """Return the latest snapshot at or before ``target_time`` within staleness bounds."""
    earliest = target_time - timedelta(seconds=max_staleness_seconds)
    candidates = [s for s in snapshots if earliest <= s.timestamp <= target_time]
    if not candidates:
        return None
    return max(candidates, key=lambda snap: snap.timestamp)


def _first_entry_snapshot(
    snapshots: Sequence[BookSnapshot],
    *,
    entry_floor: datetime,
    max_wait_seconds: float,
) -> BookSnapshot | None:
    """Return the earliest valid snapshot at or after ``entry_floor`` within wait budget."""
    ceiling = entry_floor + timedelta(seconds=max_wait_seconds)
    candidates = [s for s in snapshots if entry_floor <= s.timestamp <= ceiling]
    if not candidates:
        return None
    for snap in sorted(candidates, key=lambda item: item.timestamp):
        if _book_metrics(snap) is not None:
            return snap
    return None


def _window_volume(
    trades: Sequence[TradePrint],
    *,
    start_at: datetime,
    end_at: datetime,
) -> tuple[float, float, int]:
    """Accumulate base volume, USD turnover, and print count across ``(start_at, end_at]``."""
    base_vol = 0.0
    usd_vol = 0.0
    count = 0
    for trade in trades:
        if start_at < trade.timestamp <= end_at and trade.price > 0.0 and trade.size > 0.0:
            base_vol += trade.size
            usd_vol += trade.price * trade.size
            count += 1
    return base_vol, usd_vol, count


def _empty_horizon_outcome(
    *,
    horizon_minutes: int,
    checkpoint_at: datetime,
    status: HorizonStatus,
    volume: tuple[float, float, int],
    entry_fill_ratio: float,
) -> HorizonOutcome:
    """Build a missing-feed or delisted horizon outcome without fabricating returns."""
    vol_base, vol_usd, trade_count = volume
    return HorizonOutcome(
        horizon_minutes=horizon_minutes,
        checkpoint_at=checkpoint_at,
        status=status,
        spread_bps=None,
        top_bid_depth_usd=None,
        top_ask_depth_usd=None,
        total_bid_depth_usd=None,
        total_ask_depth_usd=None,
        cumulative_volume_base=vol_base,
        cumulative_volume_usd=vol_usd,
        trade_count=trade_count,
        entry_fill_ratio=entry_fill_ratio,
        exit_fill_ratio=0.0,
        entry_slippage_bps=None,
        exit_slippage_bps=None,
        total_fee_bps=None,
        gross_return_bps=None,
        net_return_bps=None,
        measurable_roundtrip_fill=False,
    )


def _evaluate_horizon(
    *,
    listing: ListingPaperInput,
    horizon_minutes: int,
    entry_context: tuple[datetime, float, FillSimulation] | None,
    config: PaperStudyConfig,
) -> HorizonOutcome:
    """Evaluate one horizon checkpoint against entry fill, fees, slippage, and book depth."""
    checkpoint_at = listing.first_tradable_at + timedelta(minutes=horizon_minutes)
    vol_start = entry_context[0] if entry_context is not None else listing.first_tradable_at
    volume = _window_volume(listing.trades, start_at=vol_start, end_at=checkpoint_at)
    entry_ratio = entry_context[2].fill_ratio if entry_context is not None else 0.0
    if listing.delisted_at is not None and listing.delisted_at <= checkpoint_at:
        return _empty_horizon_outcome(
            horizon_minutes=horizon_minutes,
            checkpoint_at=checkpoint_at,
            status="delisted",
            volume=volume,
            entry_fill_ratio=entry_ratio,
        )
    if entry_context is None:
        return _empty_horizon_outcome(
            horizon_minutes=horizon_minutes,
            checkpoint_at=checkpoint_at,
            status="missing_feed",
            volume=volume,
            entry_fill_ratio=0.0,
        )
    snap = _latest_fresh_snapshot(
        listing.book_snapshots,
        target_time=checkpoint_at,
        max_staleness_seconds=config.max_quote_staleness_seconds,
    )
    if snap is None:
        return _empty_horizon_outcome(
            horizon_minutes=horizon_minutes,
            checkpoint_at=checkpoint_at,
            status="missing_feed",
            volume=volume,
            entry_fill_ratio=entry_ratio,
        )
    metrics = _book_metrics(snap)
    if metrics is None:
        return _empty_horizon_outcome(
            horizon_minutes=horizon_minutes,
            checkpoint_at=checkpoint_at,
            status="unfillable",
            volume=volume,
            entry_fill_ratio=entry_ratio,
        )
    _, entry_mid, entry_fill = entry_context
    mid, spread_bps, top_bid, top_ask, total_bid, total_ask, bids, _ = metrics
    exit_fill = _walk_sell_bids(
        bids,
        base_quantity=entry_fill.filled_base,
        reference_mid=mid,
        taker_fee_bps=config.taker_fee_bps,
    )
    return _assemble_filled_outcome(
        horizon_minutes=horizon_minutes,
        checkpoint_at=checkpoint_at,
        book_stats=(mid, spread_bps, top_bid, top_ask, total_bid, total_ask),
        volume=volume,
        fills=(entry_mid, entry_fill, exit_fill),
    )


def _assemble_filled_outcome(
    *,
    horizon_minutes: int,
    checkpoint_at: datetime,
    book_stats: tuple[float, float, float, float, float, float],
    volume: tuple[float, float, int],
    fills: tuple[float, FillSimulation, FillSimulation],
) -> HorizonOutcome:
    """Compute gross/net returns and fill status from simulated entry and exit fills."""
    mid, spread_bps, top_bid, top_ask, total_bid, total_ask = book_stats
    vol_base, vol_usd, trade_count = volume
    entry_mid, entry_fill, exit_fill = fills
    full_roundtrip = entry_fill.fill_ratio >= 1.0 - 1e-9 and exit_fill.fill_ratio >= 1.0 - 1e-9
    status: HorizonStatus = "measurable" if full_roundtrip else "partial_fill"
    gross_bps = ((mid - entry_mid) / entry_mid) * _BPS_SCALE
    net_bps: float | None = None
    total_fee_bps: float | None = None
    if full_roundtrip:
        net_pnl_usd = (
            exit_fill.filled_notional_usd
            - entry_fill.filled_notional_usd
            - entry_fill.fee_usd
            - exit_fill.fee_usd
        )
        net_bps = (net_pnl_usd / entry_fill.filled_notional_usd) * _BPS_SCALE
        total_fee_bps = (
            (entry_fill.fee_usd + exit_fill.fee_usd) / entry_fill.filled_notional_usd
        ) * _BPS_SCALE
    return HorizonOutcome(
        horizon_minutes=horizon_minutes,
        checkpoint_at=checkpoint_at,
        status=status,
        spread_bps=spread_bps,
        top_bid_depth_usd=top_bid,
        top_ask_depth_usd=top_ask,
        total_bid_depth_usd=total_bid,
        total_ask_depth_usd=total_ask,
        cumulative_volume_base=vol_base,
        cumulative_volume_usd=vol_usd,
        trade_count=trade_count,
        entry_fill_ratio=entry_fill.fill_ratio,
        exit_fill_ratio=exit_fill.fill_ratio,
        entry_slippage_bps=entry_fill.slippage_bps,
        exit_slippage_bps=exit_fill.slippage_bps,
        total_fee_bps=total_fee_bps,
        gross_return_bps=gross_bps,
        net_return_bps=net_bps,
        measurable_roundtrip_fill=full_roundtrip,
    )


def evaluate_listing_paper_outcome(
    listing: ListingPaperInput,
    config: PaperStudyConfig | None = None,
) -> ListingStudyResult:
    """Evaluate one observed Kraken Spot listing at 5m, 1h, and 24h without live orders.

    Args:
        listing: Lifecycle timestamps, market-cap evidence, order books, and trades.
        config: Optional execution cost and cohort configuration.

    Returns:
        Per-listing paper evaluation result across all standard horizons.
    """
    study_config = config if config is not None else PaperStudyConfig()
    cohort = classify_study_cohort(
        listing.market_cap,
        low_cap_threshold_usd=study_config.low_cap_threshold_usd,
    )
    entry_context: tuple[datetime, float, FillSimulation] | None = None
    entry_timestamp: datetime | None = None
    if listing.feed_subscribed_at is not None:
        entry_floor = max(listing.first_tradable_at, listing.feed_subscribed_at)
        entry_snap = _first_entry_snapshot(
            listing.book_snapshots,
            entry_floor=entry_floor,
            max_wait_seconds=study_config.max_quote_staleness_seconds,
        )
        if entry_snap is not None:
            metrics = _book_metrics(entry_snap)
            assert metrics is not None
            entry_mid = metrics[0]
            asks = metrics[7]
            entry_fill = _walk_buy_asks(
                asks,
                notional_usd=study_config.notional_usd,
                reference_mid=entry_mid,
                taker_fee_bps=study_config.taker_fee_bps,
            )
            entry_timestamp = entry_snap.timestamp
            entry_context = (entry_snap.timestamp, entry_mid, entry_fill)
    horizons = {
        minutes: _evaluate_horizon(
            listing=listing,
            horizon_minutes=minutes,
            entry_context=entry_context,
            config=study_config,
        )
        for minutes in HORIZON_MINUTES
    }
    ack_delay = (
        (listing.feed_subscribed_at - listing.first_tradable_at).total_seconds()
        if listing.feed_subscribed_at is not None
        else None
    )
    first_trade_delay = (
        (listing.first_trade_at - listing.first_tradable_at).total_seconds()
        if listing.first_trade_at is not None
        else None
    )
    return ListingStudyResult(
        canonical_base=listing.canonical_base,
        pair=listing.pair,
        cohort=cohort,
        market_cap_status=listing.market_cap.status,
        market_cap_usd=listing.market_cap.circulating_market_cap_usd,
        first_observed_at=listing.first_observed_at,
        first_tradable_at=listing.first_tradable_at,
        feed_subscribed_at=listing.feed_subscribed_at,
        first_trade_at=listing.first_trade_at,
        entry_timestamp=entry_timestamp,
        ack_delay_seconds=ack_delay,
        first_trade_delay_seconds=first_trade_delay,
        horizons=horizons,
    )


def _safe_median(values: Sequence[float]) -> float | None:
    """Compute the median of a non-empty float sequence, or ``None`` when empty."""
    return float(median(values)) if values else None


def _summarize_cohort_horizon(
    results: Sequence[ListingStudyResult],
    horizon_minutes: int,
) -> CohortHorizonSummary:
    """Aggregate one horizon's market quality and paper returns for one cohort."""
    outcomes = [item.horizons[horizon_minutes] for item in results]
    spreads = [o.spread_bps for o in outcomes if o.spread_bps is not None]
    bid_depths = [o.total_bid_depth_usd for o in outcomes if o.total_bid_depth_usd is not None]
    ask_depths = [o.total_ask_depth_usd for o in outcomes if o.total_ask_depth_usd is not None]
    volumes = [o.cumulative_volume_usd for o in outcomes]
    gross_returns = [o.gross_return_bps for o in outcomes if o.gross_return_bps is not None]
    net_returns = [o.net_return_bps for o in outcomes if o.net_return_bps is not None]
    total_costs = [
        o.entry_slippage_bps + o.exit_slippage_bps + o.total_fee_bps
        for o in outcomes
        if o.entry_slippage_bps is not None
        and o.exit_slippage_bps is not None
        and o.total_fee_bps is not None
    ]
    return CohortHorizonSummary(
        horizon_minutes=horizon_minutes,
        total_listings=len(outcomes),
        measurable_fill_count=sum(1 for o in outcomes if o.status == "measurable"),
        partial_or_unfillable_count=sum(
            1 for o in outcomes if o.status in ("partial_fill", "unfillable")
        ),
        missing_feed_count=sum(1 for o in outcomes if o.status == "missing_feed"),
        delisted_count=sum(1 for o in outcomes if o.status == "delisted"),
        median_spread_bps=_safe_median(spreads),
        median_bid_depth_usd=_safe_median(bid_depths),
        median_ask_depth_usd=_safe_median(ask_depths),
        median_volume_usd=_safe_median(volumes),
        median_gross_return_bps=_safe_median(gross_returns),
        median_net_return_bps=_safe_median(net_returns),
        median_total_cost_bps=_safe_median(total_costs),
    )


def _build_cohort_summary(
    cohort_name: CohortName,
    results: Sequence[ListingStudyResult],
) -> CohortStudySummary:
    """Summarize market-cap breakdown and all horizons for one cohort."""
    matched_low_cap = sum(
        1 for item in results if item.market_cap_status == "matched" and item.cohort == "low_cap"
    )
    matched_non_low_cap = sum(
        1 for item in results if item.market_cap_status == "matched" and item.cohort == "broad"
    )
    unknown_cap = sum(1 for item in results if item.market_cap_status == "unknown")
    ambiguous_cap = sum(1 for item in results if item.market_cap_status == "ambiguous")
    horizons = {minutes: _summarize_cohort_horizon(results, minutes) for minutes in HORIZON_MINUTES}
    return CohortStudySummary(
        cohort_name=cohort_name,
        listing_count=len(results),
        matched_low_cap_count=matched_low_cap,
        matched_non_low_cap_count=matched_non_low_cap,
        unknown_market_cap_count=unknown_cap,
        ambiguous_market_cap_count=ambiguous_cap,
        horizons=horizons,
    )


def _cohort_to_dict(cohort: CohortStudySummary) -> JsonObject:
    """Serialize one cohort summary to a JSON-compatible dictionary."""
    horizons_json: dict[str, JsonValue] = {}
    for minutes, summary in cohort.horizons.items():
        horizons_json[f"{minutes}m"] = {
            "total_listings": summary.total_listings,
            "measurable_fill_count": summary.measurable_fill_count,
            "partial_or_unfillable_count": summary.partial_or_unfillable_count,
            "missing_feed_count": summary.missing_feed_count,
            "delisted_count": summary.delisted_count,
            "median_spread_bps": summary.median_spread_bps,
            "median_bid_depth_usd": summary.median_bid_depth_usd,
            "median_ask_depth_usd": summary.median_ask_depth_usd,
            "median_volume_usd": summary.median_volume_usd,
            "median_gross_return_bps": summary.median_gross_return_bps,
            "median_net_return_bps": summary.median_net_return_bps,
            "median_total_cost_bps": summary.median_total_cost_bps,
        }
    return {
        "cohort_name": cohort.cohort_name,
        "listing_count": cohort.listing_count,
        "matched_low_cap_count": cohort.matched_low_cap_count,
        "matched_non_low_cap_count": cohort.matched_non_low_cap_count,
        "unknown_market_cap_count": cohort.unknown_market_cap_count,
        "ambiguous_market_cap_count": cohort.ambiguous_market_cap_count,
        "horizons": horizons_json,
    }


def evaluate_listing_study(
    listings: Sequence[ListingPaperInput],
    config: PaperStudyConfig | None = None,
) -> ListingStudyReport:
    """Evaluate a collection of observed listings with low-cap kept separate from broad.

    Args:
        listings: Observed Kraken Spot listing inputs.
        config: Optional execution cost and cohort configuration.

    Returns:
        A :class:`ListingStudyReport` with distinct ``low_cap_cohort`` and
        ``broad_cohort`` aggregates.
    """
    study_config = config if config is not None else PaperStudyConfig()
    results = tuple(evaluate_listing_paper_outcome(item, study_config) for item in listings)
    low_cap_results = [item for item in results if item.cohort == "low_cap"]
    return ListingStudyReport(
        config=study_config,
        results=results,
        low_cap_cohort=_build_cohort_summary("low_cap", low_cap_results),
        broad_cohort=_build_cohort_summary("broad", results),
    )
