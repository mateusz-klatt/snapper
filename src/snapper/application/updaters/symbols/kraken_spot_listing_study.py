"""Paper outcome evaluator for newly tradable Kraken Spot crypto listings.

Evaluates 5-minute, 1-hour, and 24-hour paper outcomes after a crypto Spot asset
becomes tradable on Kraken, measuring spread, USD-converted order-book depth,
observed cumulative traded volume, book-walking fills, slippage, trading fees,
missing feeds, and delistings. Enforces strict causal ordering (entry before
exit, market cap observed by classification time), requires explicit USD quote
currency or timestamped FX conversion, distinguishes missing trade coverage from
confirmed zero turnover, and keeps the verified low-cap cohort strictly separate
from the broad listing cohort. Only observed books and trade prints supply
execution and turnover evidence. Candle availability is immaterial: no candle,
including an open candle at a checkpoint, can substitute for a missing book.
"""

import math
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from decimal import Context
from decimal import Decimal
from decimal import localcontext
from statistics import median
from typing import Final
from typing import Literal

from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue

HORIZON_MINUTES: Final[tuple[int, ...]] = (5, 60, 1440)
_BPS_SCALE: Final = Decimal(10_000)
_ZERO: Final = Decimal(0)
_ONE: Final = Decimal(1)
_FULL_FILL: Final = Decimal("0.999999999")
_MAX_MARKET_AMOUNT: Final = Decimal(str(sys.float_info.max))
_MIN_MARKET_INPUT: Final = Decimal("1e-1000")
_STUDY_CONTEXT: Final = Context(prec=34)

type DecimalInput = Decimal | float
type BookMetrics = tuple[Decimal, Decimal, Decimal, Decimal, Decimal, Decimal]
type ObservedVolume = tuple[bool, Decimal | None, Decimal | None, int | None]
_USD_QUOTE_CODES: Final[frozenset[str]] = frozenset({"USD", "ZUSD"})

HorizonStatus = Literal["measurable", "partial_fill", "unfillable", "missing_feed", "delisted"]
MarketCapMatchStatus = Literal["matched", "unknown", "ambiguous"]
CohortName = Literal["low_cap", "broad"]


@dataclass(frozen=True, slots=True)
class BookLevel:
    """One price/quantity level in a synthetic or recorded order-book snapshot."""

    price: DecimalInput
    quantity: DecimalInput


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
    price: DecimalInput
    size: DecimalInput
    side: Literal["buy", "sell"] = "buy"


@dataclass(frozen=True, slots=True)
class QuoteUsdRate:
    """Timestamped FX conversion factor from one pair quote currency to USD."""

    timestamp: datetime
    quote_currency: str
    usd_per_quote: DecimalInput


@dataclass(frozen=True, slots=True)
class PaperStudyConfig:
    """Parameters governing realistic paper execution and cohort classification.

    Attributes:
        notional_usd: Hypothetical entry notional walked through ask liquidity.
        taker_fee_bps: Per-leg Kraken Spot taker fee in basis points.
        low_cap_threshold_usd: Maximum verified circulating market cap for the
            separate low-cap cohort.
        max_quote_staleness_seconds: Maximum age of a book snapshot or FX rate
            accepted at entry or at a horizon checkpoint before treating the
            feed as missing.
        max_market_cap_age_seconds: Maximum point-in-time market-cap age prior
            to classification before rejecting it as stale.
    """

    notional_usd: DecimalInput = Decimal(100)
    taker_fee_bps: DecimalInput = Decimal(40)
    low_cap_threshold_usd: float = 100_000_000.0
    max_quote_staleness_seconds: float = 60.0
    max_market_cap_age_seconds: float = 86_400.0

    def __post_init__(self) -> None:
        """Reject invalid sizing and fees before evaluating any fill."""
        notional = Decimal(str(self.notional_usd))
        fee = Decimal(str(self.taker_fee_bps))
        if not _is_market_input(notional):
            raise ValueError("Paper notional must be a positive finite market amount")
        if not fee.is_finite() or not _ZERO <= fee <= _BPS_SCALE:
            raise ValueError("Paper taker fee must be between zero and 10000 basis points")
        object.__setattr__(self, "notional_usd", notional)
        object.__setattr__(self, "taker_fee_bps", fee)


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
    trade_coverage_start: datetime | None = None
    trade_coverage_end: datetime | None = None
    quote_to_usd_rates: tuple[QuoteUsdRate, ...] = ()


@dataclass(frozen=True, slots=True)
class FillSimulation:
    """Result of walking one side of an order book for a paper entry or exit."""

    filled_base: Decimal
    filled_notional_usd: Decimal
    vwap_usd: Decimal | None
    fill_ratio: Decimal
    slippage_bps: Decimal | None
    fee_usd: Decimal


@dataclass(frozen=True, slots=True)
class HorizonOutcome:
    """Measured market quality and paper round-trip outcome at one horizon."""

    horizon_minutes: int
    checkpoint_at: datetime
    status: HorizonStatus
    spread_bps: Decimal | None
    top_bid_depth_usd: Decimal | None
    top_ask_depth_usd: Decimal | None
    total_bid_depth_usd: Decimal | None
    total_ask_depth_usd: Decimal | None
    trade_coverage_complete: bool
    cumulative_volume_base: Decimal | None
    cumulative_volume_usd: Decimal | None
    trade_count: int | None
    entry_fill_ratio: Decimal
    exit_fill_ratio: Decimal
    entry_slippage_bps: Decimal | None
    exit_slippage_bps: Decimal | None
    total_fee_bps: Decimal | None
    gross_return_bps: Decimal | None
    net_return_bps: Decimal | None
    measurable_roundtrip_fill: bool


@dataclass(frozen=True, slots=True)
class ListingStudyResult:
    """Per-listing paper evaluation across 5m, 1h, and 24h horizons."""

    canonical_base: str
    pair: str
    quote_currency: str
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
    observed_volume_count: int
    median_spread_bps: Decimal | None
    median_bid_depth_usd: Decimal | None
    median_ask_depth_usd: Decimal | None
    median_volume_usd: Decimal | None
    median_gross_return_bps: Decimal | None
    median_net_return_bps: Decimal | None
    median_total_cost_bps: Decimal | None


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
                "notional_usd": str(self.config.notional_usd),
                "taker_fee_bps": str(self.config.taker_fee_bps),
                "low_cap_threshold_usd": self.config.low_cap_threshold_usd,
                "max_quote_staleness_seconds": self.config.max_quote_staleness_seconds,
                "max_market_cap_age_seconds": self.config.max_market_cap_age_seconds,
            },
            "listing_count": len(self.results),
            "low_cap_cohort": _cohort_to_dict(self.low_cap_cohort),
            "broad_cohort": _cohort_to_dict(self.broad_cohort),
        }


def _is_market_input(value: Decimal) -> bool:
    """Bound exponents while keeping prices and quantities in decimal form."""
    return value.is_finite() and _MIN_MARKET_INPUT <= value <= _MAX_MARKET_AMOUNT


@dataclass(frozen=True, slots=True)
class _UsdLevel:
    """A validated order-book level with a USD price and base quantity."""

    price: Decimal
    quantity: Decimal


def _extract_quote_currency(pair: str) -> str:
    """Extract normalized quote currency from ``BASE/QUOTE`` or ``BASE-QUOTE``."""
    for sep in ("/", "-"):
        if sep in pair:
            return pair.rsplit(sep, maxsplit=1)[1].strip().upper()
    return ""


def _resolve_usd_per_quote(
    *,
    quote_currency: str,
    target_time: datetime,
    rates: Sequence[QuoteUsdRate],
    max_staleness_seconds: float,
) -> Decimal | None:
    """Return one for USD or a fresh causal timestamped FX conversion rate."""
    if quote_currency in _USD_QUOTE_CODES:
        return _ONE
    if not quote_currency:
        return None
    earliest = target_time - timedelta(seconds=max_staleness_seconds)
    candidates = [
        (rate.timestamp, value)
        for rate in rates
        if rate.quote_currency.strip().upper() == quote_currency
        and earliest <= rate.timestamp <= target_time
        and _is_market_input(value := Decimal(str(rate.usd_per_quote)))
    ]
    if not candidates:
        return None
    return max(candidates, key=lambda item: item[0])[1]


def _effective_market_cap(
    market_cap: MarketCapEvidence,
    *,
    reference_at: datetime,
    max_age_seconds: float,
) -> MarketCapEvidence:
    """Enforce causal provenance: source and timestamp must be known by ``reference_at``."""
    if market_cap.status != "matched":
        return MarketCapEvidence(status=market_cap.status)
    value = market_cap.circulating_market_cap_usd
    if value is None or not math.isfinite(value) or value <= 0.0:
        return MarketCapEvidence(status="unknown")
    if not market_cap.source or not market_cap.source.strip():
        return MarketCapEvidence(status="unknown")
    observed_at = market_cap.observed_at
    if observed_at is None or observed_at.tzinfo is None:
        return MarketCapEvidence(status="unknown")
    age_seconds = (reference_at - observed_at).total_seconds()
    if age_seconds < 0.0 or age_seconds > max_age_seconds:
        return MarketCapEvidence(status="unknown")
    return market_cap


def classify_study_cohort(
    market_cap: MarketCapEvidence,
    *,
    low_cap_threshold_usd: float,
    reference_at: datetime | None = None,
    max_age_seconds: float = 86_400.0,
) -> CohortName:
    """Assign ``low_cap`` only on an unambiguous matched cap known by classification time.

    Args:
        market_cap: Point-in-time circulating market-cap resolution for the asset.
        low_cap_threshold_usd: Inclusive upper bound in USD for the low-cap cohort.
        reference_at: Optional classification timestamp enforcing causal provenance
            (no future-dated or stale market caps). When omitted, source, positive
            finite value, and timezone-aware timestamp are still required.
        max_age_seconds: Maximum allowed age prior to ``reference_at``.

    Returns:
        ``"low_cap"`` when unambiguously matched at or below threshold, else ``"broad"``.
    """
    check_time = reference_at if reference_at is not None else market_cap.observed_at
    if check_time is None:
        return "broad"
    validated = _effective_market_cap(
        market_cap, reference_at=check_time, max_age_seconds=max_age_seconds
    )
    if validated.status != "matched" or validated.circulating_market_cap_usd is None:
        return "broad"
    return "low_cap" if validated.circulating_market_cap_usd <= low_cap_threshold_usd else "broad"


def _valid_levels(
    levels: Sequence[BookLevel],
    *,
    descending: bool,
    usd_per_quote: Decimal,
) -> list[_UsdLevel]:
    """Keep usable book levels with bounded USD prices and notionals."""
    cleaned: list[_UsdLevel] = []
    for level in levels:
        price = Decimal(str(level.price))
        quantity = Decimal(str(level.quantity))
        if not (_is_market_input(price) and _is_market_input(quantity)):
            continue
        usd_price = price * usd_per_quote
        if usd_price > _MAX_MARKET_AMOUNT or usd_price * quantity > _MAX_MARKET_AMOUNT:
            continue
        cleaned.append(_UsdLevel(price=usd_price, quantity=quantity))
    cleaned.sort(key=lambda lvl: lvl.price, reverse=descending)
    return cleaned


def _book_metrics_usd(
    snapshot: BookSnapshot,
    *,
    usd_per_quote: Decimal,
) -> tuple[BookMetrics, list[_UsdLevel], list[_UsdLevel]] | None:
    """Extract USD mid, spread, and depth from one non-crossed finite book snapshot."""
    bids = _valid_levels(snapshot.bids, descending=True, usd_per_quote=usd_per_quote)
    asks = _valid_levels(snapshot.asks, descending=False, usd_per_quote=usd_per_quote)
    if not bids or not asks:
        return None
    best_bid = bids[0].price
    best_ask = asks[0].price
    if best_ask < best_bid:
        return None
    mid = (best_bid + best_ask) / 2
    spread_bps = ((best_ask - best_bid) / mid) * _BPS_SCALE
    top_bid_usd = best_bid * bids[0].quantity
    top_ask_usd = best_ask * asks[0].quantity
    total_bid_usd = sum((lvl.price * lvl.quantity for lvl in bids), _ZERO)
    total_ask_usd = sum((lvl.price * lvl.quantity for lvl in asks), _ZERO)
    if max(total_bid_usd, total_ask_usd) > _MAX_MARKET_AMOUNT:
        return None
    stats = (mid, spread_bps, top_bid_usd, top_ask_usd, total_bid_usd, total_ask_usd)
    return stats, bids, asks


def _walk_buy_asks(
    asks: Sequence[_UsdLevel],
    *,
    notional_usd: Decimal,
    reference_mid_usd: Decimal,
    taker_fee_bps: Decimal,
) -> FillSimulation:
    """Simulate a paper market buy walking ascending USD-converted ask levels."""
    remaining_usd = notional_usd
    filled_base = _ZERO
    spent_usd = _ZERO
    for level in asks:
        level_usd = level.price * level.quantity
        take_usd = min(remaining_usd, level_usd)
        filled_base += take_usd / level.price
        spent_usd += take_usd
        remaining_usd -= take_usd
        if remaining_usd <= _ZERO:
            break
    vwap_usd = spent_usd / filled_base
    fill_ratio = min(_ONE, spent_usd / notional_usd)
    slippage_bps = ((vwap_usd - reference_mid_usd) / reference_mid_usd) * _BPS_SCALE
    fee_usd = spent_usd * (taker_fee_bps / _BPS_SCALE)
    return FillSimulation(filled_base, spent_usd, vwap_usd, fill_ratio, slippage_bps, fee_usd)


def _walk_sell_bids(
    bids: Sequence[_UsdLevel],
    *,
    base_quantity: Decimal,
    reference_mid_usd: Decimal,
    taker_fee_bps: Decimal,
) -> FillSimulation:
    """Simulate a paper market sell walking descending USD-converted bid levels."""
    remaining_base = base_quantity
    sold_base = _ZERO
    proceeds_usd = _ZERO
    for level in bids:
        take_base = min(remaining_base, level.quantity)
        sold_base += take_base
        proceeds_usd += take_base * level.price
        remaining_base -= take_base
        if remaining_base <= _ZERO:
            break
    vwap_usd = proceeds_usd / sold_base
    fill_ratio = min(_ONE, sold_base / base_quantity)
    slippage_bps = ((reference_mid_usd - vwap_usd) / reference_mid_usd) * _BPS_SCALE
    fee_usd = proceeds_usd * (taker_fee_bps / _BPS_SCALE)
    return FillSimulation(sold_base, proceeds_usd, vwap_usd, fill_ratio, slippage_bps, fee_usd)


def _latest_fresh_post_entry_snapshot(
    snapshots: Sequence[BookSnapshot],
    *,
    after_entry_at: datetime,
    target_time: datetime,
    max_staleness_seconds: float,
) -> BookSnapshot | None:
    """Return the latest snapshot strictly after ``after_entry_at`` within staleness bounds."""
    earliest = target_time - timedelta(seconds=max_staleness_seconds)
    candidates = [
        snap
        for snap in snapshots
        if snap.timestamp > after_entry_at and earliest <= snap.timestamp <= target_time
    ]
    if not candidates:
        return None
    return max(candidates, key=lambda snap: snap.timestamp)


def _first_entry_snapshot(
    listing: ListingPaperInput,
    *,
    quote_currency: str,
    entry_floor: datetime,
    config: PaperStudyConfig,
) -> tuple[BookSnapshot, Decimal] | None:
    """Return the earliest valid USD-convertible entry snapshot within the wait budget."""
    ceiling = entry_floor + timedelta(seconds=config.max_quote_staleness_seconds)
    candidates = [
        snap
        for snap in listing.book_snapshots
        if entry_floor <= snap.timestamp <= ceiling
        and (listing.delisted_at is None or snap.timestamp < listing.delisted_at)
    ]
    if not candidates:
        return None
    for snap in sorted(candidates, key=lambda item: item.timestamp):
        fx = _resolve_usd_per_quote(
            quote_currency=quote_currency,
            target_time=snap.timestamp,
            rates=listing.quote_to_usd_rates,
            max_staleness_seconds=config.max_quote_staleness_seconds,
        )
        if fx is None:
            continue
        if _book_metrics_usd(snap, usd_per_quote=fx) is not None:
            return snap, fx
    return None


def _window_volume(
    listing: ListingPaperInput,
    *,
    quote_currency: str,
    start_at: datetime,
    end_at: datetime,
    max_staleness_seconds: float,
) -> ObservedVolume:
    """Compute observed trade volume or report unavailable on missing/non-finite tape."""
    cov_start = listing.trade_coverage_start
    cov_end = listing.trade_coverage_end
    if cov_start is None or cov_end is None or cov_start > start_at or cov_end < end_at:
        return False, None, None, None
    base_vol = _ZERO
    usd_vol = _ZERO
    count = 0
    for trade in listing.trades:
        if not (start_at < trade.timestamp <= end_at):
            continue
        price = Decimal(str(trade.price))
        size = Decimal(str(trade.size))
        if not (_is_market_input(price) and _is_market_input(size)):
            return False, None, None, None
        fx = _resolve_usd_per_quote(
            quote_currency=quote_currency,
            target_time=trade.timestamp,
            rates=listing.quote_to_usd_rates,
            max_staleness_seconds=max_staleness_seconds,
        )
        if fx is None:
            return False, None, None, None
        next_base = base_vol + size
        next_usd = usd_vol + (price * size * fx)
        if max(next_base, next_usd) > _MAX_MARKET_AMOUNT:
            return False, None, None, None
        base_vol = next_base
        usd_vol = next_usd
        count += 1
    return True, base_vol, usd_vol, count


def _empty_horizon_outcome(
    *,
    horizon_minutes: int,
    checkpoint_at: datetime,
    status: HorizonStatus,
    volume: ObservedVolume,
    entry_fill_ratio: Decimal,
) -> HorizonOutcome:
    """Build a missing-feed, unfillable, or delisted horizon outcome without fabricating returns."""
    cov_complete, vol_base, vol_usd, trade_count = volume
    return HorizonOutcome(
        horizon_minutes=horizon_minutes,
        checkpoint_at=checkpoint_at,
        status=status,
        spread_bps=None,
        top_bid_depth_usd=None,
        top_ask_depth_usd=None,
        total_bid_depth_usd=None,
        total_ask_depth_usd=None,
        trade_coverage_complete=cov_complete,
        cumulative_volume_base=vol_base,
        cumulative_volume_usd=vol_usd,
        trade_count=trade_count,
        entry_fill_ratio=entry_fill_ratio,
        exit_fill_ratio=_ZERO,
        entry_slippage_bps=None,
        exit_slippage_bps=None,
        total_fee_bps=None,
        gross_return_bps=None,
        net_return_bps=None,
        measurable_roundtrip_fill=False,
    )


def _resolve_exit_metrics(
    *,
    listing: ListingPaperInput,
    quote_currency: str,
    entry_at: datetime,
    checkpoint_at: datetime,
    config: PaperStudyConfig,
) -> tuple[
    HorizonStatus | None,
    tuple[BookMetrics, list[_UsdLevel], list[_UsdLevel]] | None,
]:
    """Resolve fresh post-entry USD book metrics at ``checkpoint_at`` or a failure status."""
    snap = _latest_fresh_post_entry_snapshot(
        listing.book_snapshots,
        after_entry_at=entry_at,
        target_time=checkpoint_at,
        max_staleness_seconds=config.max_quote_staleness_seconds,
    )
    if snap is None:
        return "missing_feed", None
    exit_fx = _resolve_usd_per_quote(
        quote_currency=quote_currency,
        target_time=snap.timestamp,
        rates=listing.quote_to_usd_rates,
        max_staleness_seconds=config.max_quote_staleness_seconds,
    )
    if exit_fx is None:
        return "missing_feed", None
    metrics = _book_metrics_usd(snap, usd_per_quote=exit_fx)
    if metrics is None:
        return "unfillable", None
    return None, metrics


def _evaluate_horizon(
    *,
    listing: ListingPaperInput,
    quote_currency: str,
    horizon_minutes: int,
    entry_context: tuple[datetime, Decimal, FillSimulation] | None,
    config: PaperStudyConfig,
) -> HorizonOutcome:
    """Evaluate one horizon checkpoint enforcing causal entry-before-exit ordering."""
    checkpoint_at = listing.first_tradable_at + timedelta(minutes=horizon_minutes)
    volume = _window_volume(
        listing,
        quote_currency=quote_currency,
        start_at=listing.first_tradable_at,
        end_at=checkpoint_at,
        max_staleness_seconds=config.max_quote_staleness_seconds,
    )
    entry_ratio = entry_context[2].fill_ratio if entry_context is not None else _ZERO
    if listing.delisted_at is not None and listing.delisted_at <= checkpoint_at:
        return _empty_horizon_outcome(
            horizon_minutes=horizon_minutes,
            checkpoint_at=checkpoint_at,
            status="delisted",
            volume=volume,
            entry_fill_ratio=entry_ratio,
        )
    if entry_context is None or entry_context[0] >= checkpoint_at:
        return _empty_horizon_outcome(
            horizon_minutes=horizon_minutes,
            checkpoint_at=checkpoint_at,
            status="missing_feed",
            volume=volume,
            entry_fill_ratio=_ZERO,
        )
    entry_at, entry_mid, entry_fill = entry_context
    failure_status, metrics = _resolve_exit_metrics(
        listing=listing,
        quote_currency=quote_currency,
        entry_at=entry_at,
        checkpoint_at=checkpoint_at,
        config=config,
    )
    if metrics is None:
        assert failure_status is not None
        return _empty_horizon_outcome(
            horizon_minutes=horizon_minutes,
            checkpoint_at=checkpoint_at,
            status=failure_status,
            volume=volume,
            entry_fill_ratio=entry_ratio,
        )
    book_stats, bids, _ = metrics
    exit_fill = _walk_sell_bids(
        bids,
        base_quantity=entry_fill.filled_base,
        reference_mid_usd=book_stats[0],
        taker_fee_bps=Decimal(str(config.taker_fee_bps)),
    )
    return _assemble_filled_outcome(
        horizon_minutes=horizon_minutes,
        checkpoint_at=checkpoint_at,
        book_stats=book_stats,
        volume=volume,
        fills=(entry_mid, entry_fill, exit_fill),
    )


def _assemble_filled_outcome(
    *,
    horizon_minutes: int,
    checkpoint_at: datetime,
    book_stats: BookMetrics,
    volume: ObservedVolume,
    fills: tuple[Decimal, FillSimulation, FillSimulation],
) -> HorizonOutcome:
    """Compute gross/net USD returns and fill status from simulated entry and exit fills."""
    mid, spread_bps, top_bid, top_ask, total_bid, total_ask = book_stats
    cov_complete, vol_base, vol_usd, trade_count = volume
    entry_mid, entry_fill, exit_fill = fills
    full_roundtrip = entry_fill.fill_ratio >= _FULL_FILL and exit_fill.fill_ratio >= _FULL_FILL
    status: HorizonStatus = "measurable" if full_roundtrip else "partial_fill"
    gross_bps = ((mid - entry_mid) / entry_mid) * _BPS_SCALE
    net_bps: Decimal | None = None
    total_fee_bps: Decimal | None = None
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
        trade_coverage_complete=cov_complete,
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
    with localcontext(_STUDY_CONTEXT):
        return _evaluate_listing_paper_outcome(listing, study_config)


def _evaluate_listing_paper_outcome(
    listing: ListingPaperInput, study_config: PaperStudyConfig
) -> ListingStudyResult:
    """Evaluate the listing with fixed decimal precision independent of the caller."""
    quote_currency = _extract_quote_currency(listing.pair)
    entry_context: tuple[datetime, Decimal, FillSimulation] | None = None
    entry_timestamp: datetime | None = None
    if listing.feed_subscribed_at is not None:
        entry_floor = max(listing.first_tradable_at, listing.feed_subscribed_at)
        entry_found = _first_entry_snapshot(
            listing,
            quote_currency=quote_currency,
            entry_floor=entry_floor,
            config=study_config,
        )
        if entry_found is not None:
            entry_snap, entry_fx = entry_found
            metrics = _book_metrics_usd(entry_snap, usd_per_quote=entry_fx)
            assert metrics is not None
            entry_mid = metrics[0][0]
            asks = metrics[2]
            entry_fill = _walk_buy_asks(
                asks,
                notional_usd=Decimal(str(study_config.notional_usd)),
                reference_mid_usd=entry_mid,
                taker_fee_bps=Decimal(str(study_config.taker_fee_bps)),
            )
            entry_timestamp = entry_snap.timestamp
            entry_context = (entry_snap.timestamp, entry_mid, entry_fill)
    classification_time = listing.first_tradable_at
    effective_cap = _effective_market_cap(
        listing.market_cap,
        reference_at=classification_time,
        max_age_seconds=study_config.max_market_cap_age_seconds,
    )
    cohort = classify_study_cohort(
        effective_cap,
        low_cap_threshold_usd=study_config.low_cap_threshold_usd,
        reference_at=classification_time,
        max_age_seconds=study_config.max_market_cap_age_seconds,
    )
    horizons = {
        minutes: _evaluate_horizon(
            listing=listing,
            quote_currency=quote_currency,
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
        quote_currency=quote_currency,
        cohort=cohort,
        market_cap_status=effective_cap.status,
        market_cap_usd=effective_cap.circulating_market_cap_usd,
        first_observed_at=listing.first_observed_at,
        first_tradable_at=listing.first_tradable_at,
        feed_subscribed_at=listing.feed_subscribed_at,
        first_trade_at=listing.first_trade_at,
        entry_timestamp=entry_timestamp,
        ack_delay_seconds=ack_delay,
        first_trade_delay_seconds=first_trade_delay,
        horizons=horizons,
    )


def _safe_median(values: Sequence[Decimal]) -> Decimal | None:
    """Compute the median of a non-empty decimal sequence, or ``None`` when empty."""
    return median(values) if values else None


def _summarize_cohort_horizon(
    results: Sequence[ListingStudyResult],
    horizon_minutes: int,
) -> CohortHorizonSummary:
    """Aggregate one horizon's market quality and paper returns for one cohort."""
    outcomes = [item.horizons[horizon_minutes] for item in results]
    spreads = [o.spread_bps for o in outcomes if o.spread_bps is not None]
    bid_depths = [o.total_bid_depth_usd for o in outcomes if o.total_bid_depth_usd is not None]
    ask_depths = [o.total_ask_depth_usd for o in outcomes if o.total_ask_depth_usd is not None]
    volumes = [
        o.cumulative_volume_usd
        for o in outcomes
        if o.trade_coverage_complete and o.cumulative_volume_usd is not None
    ]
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
        observed_volume_count=len(volumes),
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


def _decimal_text(value: Decimal | None) -> str | None:
    """Keep decimal outputs exact in JSON and retain missing values as null."""
    return str(value) if value is not None else None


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
            "observed_volume_count": summary.observed_volume_count,
            "median_spread_bps": _decimal_text(summary.median_spread_bps),
            "median_bid_depth_usd": _decimal_text(summary.median_bid_depth_usd),
            "median_ask_depth_usd": _decimal_text(summary.median_ask_depth_usd),
            "median_volume_usd": _decimal_text(summary.median_volume_usd),
            "median_gross_return_bps": _decimal_text(summary.median_gross_return_bps),
            "median_net_return_bps": _decimal_text(summary.median_net_return_bps),
            "median_total_cost_bps": _decimal_text(summary.median_total_cost_bps),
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
    with localcontext(_STUDY_CONTEXT):
        results = tuple(_evaluate_listing_paper_outcome(item, study_config) for item in listings)
        low_cap_results = [item for item in results if item.cohort == "low_cap"]
        return ListingStudyReport(
            config=study_config,
            results=results,
            low_cap_cohort=_build_cohort_summary("low_cap", low_cap_results),
            broad_cohort=_build_cohort_summary("broad", results),
        )
