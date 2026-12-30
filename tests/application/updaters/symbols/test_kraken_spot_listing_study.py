"""Synthetic tests for the 5m/1h/24h Kraken Spot listing paper outcome study."""

import json
import math
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.application.updaters.symbols.kraken_spot_listing_study import HORIZON_MINUTES
from snapper.application.updaters.symbols.kraken_spot_listing_study import BookLevel
from snapper.application.updaters.symbols.kraken_spot_listing_study import BookSnapshot
from snapper.application.updaters.symbols.kraken_spot_listing_study import ListingPaperInput
from snapper.application.updaters.symbols.kraken_spot_listing_study import MarketCapEvidence
from snapper.application.updaters.symbols.kraken_spot_listing_study import PaperStudyConfig
from snapper.application.updaters.symbols.kraken_spot_listing_study import QuoteUsdRate
from snapper.application.updaters.symbols.kraken_spot_listing_study import TradePrint
from snapper.application.updaters.symbols.kraken_spot_listing_study import classify_study_cohort
from snapper.application.updaters.symbols.kraken_spot_listing_study import (
    evaluate_listing_paper_outcome,
)
from snapper.application.updaters.symbols.kraken_spot_listing_study import evaluate_listing_study


def _ts(offset_minutes: float, *, offset_seconds: float = 0.0) -> datetime:
    """Return a deterministic UTC timestamp relative to the synthetic study epoch."""
    base = datetime(2026, 12, 28, 10, 0, tzinfo=UTC)
    return base + timedelta(minutes=offset_minutes, seconds=offset_seconds)


def test_cohort_classification_keeps_unknown_ambiguous_and_invalid_out_of_low_cap() -> None:
    """Assign ``low_cap`` only on unambiguous finite positive matched circulating cap.

    Given: Matched low-cap, matched large-cap, matched non-positive, unknown, and
        ambiguous market-cap evidence records.
    When: ``classify_study_cohort`` evaluates each record.
    Then: Only the valid matched low-cap record enters ``low_cap``; all others stay ``broad``.
    """
    threshold = 100_000_000.0
    assert (
        classify_study_cohort(
            MarketCapEvidence(
                status="matched",
                circulating_market_cap_usd=25_000_000.0,
                observed_at=_ts(0),
                source="coingecko",
            ),
            low_cap_threshold_usd=threshold,
        )
        == "low_cap"
    )
    assert (
        classify_study_cohort(
            MarketCapEvidence(
                status="matched",
                circulating_market_cap_usd=250_000_000.0,
                observed_at=_ts(0),
                source="coingecko",
            ),
            low_cap_threshold_usd=threshold,
        )
        == "broad"
    )
    assert (
        classify_study_cohort(
            MarketCapEvidence(
                status="matched",
                circulating_market_cap_usd=0.0,
                observed_at=_ts(0),
                source="coingecko",
            ),
            low_cap_threshold_usd=threshold,
        )
        == "broad"
    )
    assert (
        classify_study_cohort(
            MarketCapEvidence(status="matched", circulating_market_cap_usd=10_000_000.0),
            low_cap_threshold_usd=threshold,
        )
        == "broad"
    )
    assert (
        classify_study_cohort(MarketCapEvidence(status="unknown"), low_cap_threshold_usd=threshold)
        == "broad"
    )
    assert (
        classify_study_cohort(
            MarketCapEvidence(status="ambiguous"), low_cap_threshold_usd=threshold
        )
        == "broad"
    )


def test_measurable_roundtrip_walks_book_and_applies_slippage_and_fees() -> None:
    """Measure spread, depth, volume, book-walking fills, slippage, and fees at 5m/1h/24h.

    Given: A verified low-cap listing whose entry walks two ask levels and whose
        5m, 1h, and 24h order books have measurable bid depth and public trades.
    When: ``evaluate_listing_paper_outcome`` evaluates the listing.
    Then: All three horizons report ``measurable`` round-trip fills with exact
        spread, depth, cumulative volume, positive slippage, taker fees, and
        net returns strictly below gross returns.
    """
    config = PaperStudyConfig(notional_usd=100.0, taker_fee_bps=40.0, low_cap_threshold_usd=50e6)
    listing = ListingPaperInput(
        canonical_base="TINY",
        pair="TINY/USD",
        first_observed_at=_ts(-2),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(0, offset_seconds=5),
        first_trade_at=_ts(0, offset_seconds=12),
        delisted_at=None,
        market_cap=MarketCapEvidence(
            status="matched",
            circulating_market_cap_usd=12_000_000.0,
            observed_at=_ts(-5),
            source="catalog_circulating",
        ),
        book_snapshots=(
            BookSnapshot(
                timestamp=_ts(0, offset_seconds=6),
                bids=(BookLevel(price=1.00, quantity=50.0), BookLevel(price=0.99, quantity=100.0)),
                asks=(BookLevel(price=1.02, quantity=50.0), BookLevel(price=1.04, quantity=100.0)),
            ),
            BookSnapshot(
                timestamp=_ts(5),
                bids=(BookLevel(price=1.10, quantity=200.0),),
                asks=(BookLevel(price=1.12, quantity=200.0),),
            ),
            BookSnapshot(
                timestamp=_ts(60),
                bids=(BookLevel(price=1.20, quantity=60.0), BookLevel(price=1.18, quantity=100.0)),
                asks=(BookLevel(price=1.22, quantity=200.0),),
            ),
            BookSnapshot(
                timestamp=_ts(1440),
                bids=(BookLevel(price=0.90, quantity=300.0),),
                asks=(BookLevel(price=0.92, quantity=300.0),),
            ),
        ),
        trades=(
            TradePrint(timestamp=_ts(0, offset_seconds=12), price=1.03, size=20.0, side="buy"),
            TradePrint(timestamp=_ts(4), price=1.10, size=30.0, side="buy"),
            TradePrint(timestamp=_ts(50), price=1.21, size=50.0, side="buy"),
            TradePrint(timestamp=_ts(1200), price=0.95, size=100.0, side="sell"),
        ),
        trade_coverage_start=_ts(0),
        trade_coverage_end=_ts(1440),
    )

    result = evaluate_listing_paper_outcome(listing, config)

    assert result.cohort == "low_cap"
    assert result.ack_delay_seconds == pytest.approx(5.0)
    assert result.first_trade_delay_seconds == pytest.approx(12.0)
    assert result.entry_timestamp == _ts(0, offset_seconds=6)
    for minutes in HORIZON_MINUTES:
        outcome = result.horizons[minutes]
        assert outcome.status == "measurable"
        assert outcome.measurable_roundtrip_fill is True
        assert outcome.spread_bps is not None and outcome.spread_bps > 0.0
        assert outcome.total_bid_depth_usd is not None and outcome.total_bid_depth_usd > 0.0
        assert outcome.total_ask_depth_usd is not None and outcome.total_ask_depth_usd > 0.0
        assert outcome.entry_slippage_bps is not None and outcome.entry_slippage_bps > 0.0
        assert outcome.total_fee_bps is not None and outcome.total_fee_bps > 0.0
        assert outcome.gross_return_bps is not None
        assert outcome.net_return_bps is not None
        assert outcome.net_return_bps < outcome.gross_return_bps
    assert result.horizons[5].trade_count == 2
    assert result.horizons[60].trade_count == 3
    assert result.horizons[1440].trade_count == 4
    assert result.horizons[60].exit_slippage_bps is not None
    assert result.horizons[60].exit_slippage_bps > 0.0
    assert result.horizons[1440].net_return_bps is not None
    assert result.horizons[1440].net_return_bps < 0.0


def test_study_handles_partial_fills_unfillable_missing_feeds_delistings_and_cohort_split() -> None:
    """Keep low-cap separate from broad while honestly accounting for adverse outcomes.

    Given: Four listings covering (1) thin partial fill + crossed/empty unfillable 1h book
        + delisted before 24h, (2) missing subscription ack / missing feed, (3) subscribed
        with stale/missing entry snapshot, and (4) a verified low-cap listing with a missing
        24h snapshot.
    When: ``evaluate_listing_study`` aggregates all listings.
    Then: Partial fills, unfillable snapshots, missing feeds, and delistings are explicitly
        counted without fabricating returns, and ``low_cap_cohort`` remains strictly
        disjoint from unknown/ambiguous broad listings.
    """
    thin_then_delisted = ListingPaperInput(
        canonical_base="THIN",
        pair="THIN/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(0, offset_seconds=1),
        first_trade_at=None,
        delisted_at=_ts(120),
        market_cap=MarketCapEvidence(status="unknown"),
        book_snapshots=(
            BookSnapshot(
                timestamp=_ts(0, offset_seconds=2),
                bids=(BookLevel(price=1.00, quantity=5.0),),
                asks=(BookLevel(price=1.02, quantity=20.0),),
            ),
            BookSnapshot(
                timestamp=_ts(5),
                bids=(BookLevel(price=1.05, quantity=5.0),),
                asks=(BookLevel(price=1.07, quantity=10.0),),
            ),
            BookSnapshot(
                timestamp=_ts(60),
                bids=(BookLevel(price=1.10, quantity=10.0),),
                asks=(BookLevel(price=1.05, quantity=10.0),),
            ),
        ),
        trades=(),
    )
    missing_ack = ListingPaperInput(
        canonical_base="NOFEED",
        pair="NOFEED/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=None,
        first_trade_at=None,
        delisted_at=None,
        market_cap=MarketCapEvidence(status="ambiguous"),
        book_snapshots=(),
        trades=(),
    )
    no_valid_entry = ListingPaperInput(
        canonical_base="EMPTYBOOK",
        pair="EMPTYBOOK/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(0, offset_seconds=1),
        first_trade_at=None,
        delisted_at=None,
        market_cap=MarketCapEvidence(
            status="matched",
            circulating_market_cap_usd=500_000_000.0,
            observed_at=_ts(0),
            source="catalog",
        ),
        book_snapshots=(
            BookSnapshot(
                timestamp=_ts(0, offset_seconds=5),
                bids=(),
                asks=(BookLevel(price=1.0, quantity=100.0),),
            ),
        ),
        trades=(),
    )
    low_cap_missing_24h = ListingPaperInput(
        canonical_base="MICRO",
        pair="MICRO/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(0, offset_seconds=2),
        first_trade_at=_ts(0, offset_seconds=10),
        delisted_at=None,
        market_cap=MarketCapEvidence(
            status="matched",
            circulating_market_cap_usd=10_000_000.0,
            observed_at=_ts(-1),
            source="catalog",
        ),
        book_snapshots=(
            BookSnapshot(
                timestamp=_ts(0, offset_seconds=3),
                bids=(BookLevel(price=2.0, quantity=200.0),),
                asks=(BookLevel(price=2.02, quantity=200.0),),
            ),
            BookSnapshot(
                timestamp=_ts(5),
                bids=(BookLevel(price=2.10, quantity=200.0),),
                asks=(BookLevel(price=2.12, quantity=200.0),),
            ),
            BookSnapshot(
                timestamp=_ts(60),
                bids=(BookLevel(price=2.20, quantity=200.0),),
                asks=(BookLevel(price=2.22, quantity=200.0),),
            ),
        ),
        trades=(TradePrint(timestamp=_ts(1), price=2.05, size=50.0, side="buy"),),
        trade_coverage_start=_ts(0),
        trade_coverage_end=_ts(60),
    )

    report = evaluate_listing_study(
        (thin_then_delisted, missing_ack, no_valid_entry, low_cap_missing_24h)
    )

    thin_result = report.results[0]
    assert thin_result.horizons[5].status == "partial_fill"
    assert thin_result.horizons[5].net_return_bps is None
    assert thin_result.horizons[60].status == "unfillable"
    assert thin_result.horizons[1440].status == "delisted"

    assert report.results[1].horizons[5].status == "missing_feed"
    assert report.results[2].horizons[5].status == "missing_feed"
    assert report.results[3].horizons[5].status == "measurable"
    assert report.results[3].horizons[1440].status == "missing_feed"

    assert report.low_cap_cohort.listing_count == 1
    assert report.low_cap_cohort.matched_low_cap_count == 1
    assert report.low_cap_cohort.unknown_market_cap_count == 0
    assert report.low_cap_cohort.ambiguous_market_cap_count == 0
    assert report.low_cap_cohort.horizons[5].measurable_fill_count == 1
    assert report.low_cap_cohort.horizons[1440].missing_feed_count == 1

    assert report.broad_cohort.listing_count == 4
    assert report.broad_cohort.matched_low_cap_count == 1
    assert report.broad_cohort.matched_non_low_cap_count == 1
    assert report.broad_cohort.unknown_market_cap_count == 1
    assert report.broad_cohort.ambiguous_market_cap_count == 1
    assert report.broad_cohort.horizons[5].partial_or_unfillable_count == 1
    assert report.broad_cohort.horizons[60].partial_or_unfillable_count == 1
    assert report.broad_cohort.horizons[1440].delisted_count == 1
    assert report.broad_cohort.horizons[1440].missing_feed_count == 3

    exported = report.to_dict()
    assert exported["listing_count"] == 4
    assert isinstance(exported["low_cap_cohort"], dict)
    assert isinstance(exported["broad_cohort"], dict)

    stale_only = evaluate_listing_paper_outcome(
        ListingPaperInput(
            canonical_base="LATE",
            pair="LATE/USD",
            first_observed_at=_ts(0),
            first_tradable_at=_ts(0),
            feed_subscribed_at=_ts(0, offset_seconds=1),
            first_trade_at=None,
            delisted_at=None,
            market_cap=MarketCapEvidence(status="unknown"),
            book_snapshots=(
                BookSnapshot(
                    timestamp=_ts(10),
                    bids=(BookLevel(price=1.0, quantity=100.0),),
                    asks=(BookLevel(price=1.01, quantity=100.0),),
                ),
            ),
            trades=(),
        )
    )
    assert stale_only.entry_timestamp is None
    assert stale_only.horizons[5].status == "missing_feed"


def test_late_subscription_and_stale_or_pre_entry_books_keep_exits_after_entry() -> None:
    """Require causal entry-before-exit ordering and fresh post-entry exit snapshots.

    Given: (1) A 10:00 listing whose feed subscription ack arrives late at 10:06:00
        with entry at 10:06:01 while a 10:05:00 book is also present, (2) a listing
        with only a pre-entry/entry-timestamp book at 5m, and (3) a listing whose
        post-entry book is stale before the 5m checkpoint.
    When: ``evaluate_listing_paper_outcome`` evaluates each listing.
    Then: The 10:06:01 late entry never fills its 5m exit from the 10:05 book
        (reporting ``missing_feed`` at 5m while remaining ``measurable`` at 1h/24h),
        and both the pre-entry-only and stale-exit cases report ``missing_feed``.
    """
    late_sub = ListingPaperInput(
        canonical_base="LATESUB",
        pair="LATESUB/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(6),
        first_trade_at=_ts(6, offset_seconds=5),
        delisted_at=None,
        market_cap=MarketCapEvidence(status="unknown"),
        book_snapshots=(
            BookSnapshot(
                timestamp=_ts(5),
                bids=(BookLevel(price=1.50, quantity=500.0),),
                asks=(BookLevel(price=1.51, quantity=500.0),),
            ),
            BookSnapshot(
                timestamp=_ts(6, offset_seconds=1),
                bids=(BookLevel(price=1.00, quantity=500.0),),
                asks=(BookLevel(price=1.01, quantity=500.0),),
            ),
            BookSnapshot(
                timestamp=_ts(60),
                bids=(BookLevel(price=1.20, quantity=500.0),),
                asks=(BookLevel(price=1.21, quantity=500.0),),
            ),
            BookSnapshot(
                timestamp=_ts(1440),
                bids=(BookLevel(price=1.30, quantity=500.0),),
                asks=(BookLevel(price=1.31, quantity=500.0),),
            ),
        ),
        trades=(),
    )
    late_res = evaluate_listing_paper_outcome(late_sub)
    assert late_res.entry_timestamp == _ts(6, offset_seconds=1)
    assert late_res.horizons[5].status == "missing_feed"
    assert late_res.horizons[5].measurable_roundtrip_fill is False
    assert late_res.horizons[5].net_return_bps is None
    assert late_res.horizons[5].entry_fill_ratio == 0.0
    assert late_res.horizons[60].status == "measurable"
    assert late_res.horizons[1440].status == "measurable"

    pre_entry_only = ListingPaperInput(
        canonical_base="PREONLY",
        pair="PREONLY/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(4, offset_seconds=30),
        first_trade_at=None,
        delisted_at=None,
        market_cap=MarketCapEvidence(status="unknown"),
        book_snapshots=(
            BookSnapshot(
                timestamp=_ts(4, offset_seconds=30),
                bids=(BookLevel(price=1.00, quantity=500.0),),
                asks=(BookLevel(price=1.01, quantity=500.0),),
            ),
        ),
        trades=(),
    )
    pre_res = evaluate_listing_paper_outcome(pre_entry_only)
    assert pre_res.entry_timestamp == _ts(4, offset_seconds=30)
    assert pre_res.horizons[5].status == "missing_feed"

    stale_exit = ListingPaperInput(
        canonical_base="STALEEXIT",
        pair="STALEEXIT/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(0, offset_seconds=1),
        first_trade_at=None,
        delisted_at=None,
        market_cap=MarketCapEvidence(status="unknown"),
        book_snapshots=(
            BookSnapshot(
                timestamp=_ts(0, offset_seconds=2),
                bids=(BookLevel(price=1.00, quantity=500.0),),
                asks=(BookLevel(price=1.01, quantity=500.0),),
            ),
            BookSnapshot(
                timestamp=_ts(2),
                bids=(BookLevel(price=1.10, quantity=500.0),),
                asks=(BookLevel(price=1.11, quantity=500.0),),
            ),
        ),
        trades=(),
    )
    stale_res = evaluate_listing_paper_outcome(stale_exit)
    assert stale_res.entry_timestamp == _ts(0, offset_seconds=2)
    assert stale_res.horizons[5].status == "missing_feed"


def test_quote_currency_validation_and_timestamped_fx_conversion() -> None:
    """Reject unconverted non-USD quotes and apply timestamped USD FX conversion cleanly.

    Given: A ``BTC/EUR`` listing without FX rates, an invalid separator-free pair,
        a ``BTC/EUR`` listing with entry FX only (missing exit FX and trade FX), and
        a ``BTC/EUR`` listing with fresh timestamped ``EUR -> 1.10 USD`` rates.
    When: ``evaluate_listing_paper_outcome`` evaluates each input.
    Then: Non-USD pairs without fresh FX rates stay ``missing_feed`` with ``None``
        USD volume, while timestamped FX rates convert depth, sizing, fees, returns,
        and traded volume accurately into USD.
    """
    eur_books = (
        BookSnapshot(
            timestamp=_ts(0, offset_seconds=5),
            bids=(BookLevel(price=10.0, quantity=100.0),),
            asks=(BookLevel(price=10.0, quantity=100.0),),
        ),
        BookSnapshot(
            timestamp=_ts(5),
            bids=(BookLevel(price=11.0, quantity=100.0),),
            asks=(BookLevel(price=11.0, quantity=100.0),),
        ),
    )
    eur_trades = (TradePrint(timestamp=_ts(2), price=10.0, size=5.0, side="buy"),)

    no_fx = evaluate_listing_paper_outcome(
        ListingPaperInput(
            canonical_base="BTC",
            pair="BTC/EUR",
            first_observed_at=_ts(0),
            first_tradable_at=_ts(0),
            feed_subscribed_at=_ts(0, offset_seconds=1),
            first_trade_at=_ts(2),
            delisted_at=None,
            market_cap=MarketCapEvidence(status="unknown"),
            book_snapshots=eur_books,
            trades=eur_trades,
            trade_coverage_start=_ts(0),
            trade_coverage_end=_ts(5),
        )
    )
    assert no_fx.quote_currency == "EUR"
    assert no_fx.entry_timestamp is None
    assert no_fx.horizons[5].status == "missing_feed"
    assert no_fx.horizons[5].trade_coverage_complete is False
    assert no_fx.horizons[5].cumulative_volume_usd is None

    no_sep = evaluate_listing_paper_outcome(
        ListingPaperInput(
            canonical_base="BTC",
            pair="BTCEUR",
            first_observed_at=_ts(0),
            first_tradable_at=_ts(0),
            feed_subscribed_at=_ts(0, offset_seconds=1),
            first_trade_at=None,
            delisted_at=None,
            market_cap=MarketCapEvidence(status="unknown"),
            book_snapshots=eur_books,
            trades=(),
        )
    )
    assert no_sep.quote_currency == ""
    assert no_sep.entry_timestamp is None

    entry_fx_only = evaluate_listing_paper_outcome(
        ListingPaperInput(
            canonical_base="BTC",
            pair="BTC/EUR",
            first_observed_at=_ts(0),
            first_tradable_at=_ts(0),
            feed_subscribed_at=_ts(0, offset_seconds=1),
            first_trade_at=_ts(2),
            delisted_at=None,
            market_cap=MarketCapEvidence(status="unknown"),
            book_snapshots=eur_books,
            trades=eur_trades,
            trade_coverage_start=_ts(0),
            trade_coverage_end=_ts(5),
            quote_to_usd_rates=(
                QuoteUsdRate(timestamp=_ts(0), quote_currency="EUR", usd_per_quote=1.10),
            ),
        )
    )
    assert entry_fx_only.entry_timestamp == _ts(0, offset_seconds=5)
    assert entry_fx_only.horizons[5].status == "missing_feed"
    assert entry_fx_only.horizons[5].cumulative_volume_usd is None

    converted = evaluate_listing_paper_outcome(
        ListingPaperInput(
            canonical_base="BTC",
            pair="BTC/EUR",
            first_observed_at=_ts(0),
            first_tradable_at=_ts(0),
            feed_subscribed_at=_ts(0, offset_seconds=1),
            first_trade_at=_ts(2),
            delisted_at=None,
            market_cap=MarketCapEvidence(status="unknown"),
            book_snapshots=eur_books,
            trades=eur_trades,
            trade_coverage_start=_ts(0),
            trade_coverage_end=_ts(5),
            quote_to_usd_rates=(
                QuoteUsdRate(timestamp=_ts(0), quote_currency="EUR", usd_per_quote=1.10),
                QuoteUsdRate(timestamp=_ts(2), quote_currency="EUR", usd_per_quote=1.10),
                QuoteUsdRate(timestamp=_ts(5), quote_currency="EUR", usd_per_quote=1.10),
            ),
        ),
        PaperStudyConfig(notional_usd=110.0, taker_fee_bps=0.0),
    )
    h5 = converted.horizons[5]
    assert h5.status == "measurable"
    assert h5.total_bid_depth_usd == pytest.approx(Decimal("1210.0"))
    assert h5.trade_coverage_complete is True
    assert h5.cumulative_volume_usd == pytest.approx(Decimal("55.0"))
    assert h5.gross_return_bps == pytest.approx(Decimal("1000.0"))
    assert h5.net_return_bps == pytest.approx(Decimal("1000.0"))


def test_causal_market_cap_provenance_and_absent_vs_confirmed_zero_volume() -> None:
    """Reject future/unproven market caps and separate missing trade data from zero volume.

    Given: Listings carrying a future-dated market cap, stale/missing-source/naive
        market caps, absent trade coverage, partial trade coverage, and confirmed
        zero-trade coverage across the full window.
    When: ``classify_study_cohort`` and ``evaluate_listing_study`` evaluate them.
    Then: Future-dated or unproven market caps stay ``unknown`` / ``broad``, absent
        trade coverage reports ``None`` volume and ``observed_volume_count == 0``,
        and confirmed zero-trade windows report ``0.0`` volume with ``trade_count == 0``.
    """
    threshold = 100_000_000.0
    assert (
        classify_study_cohort(
            MarketCapEvidence(
                status="matched",
                circulating_market_cap_usd=10_000_000.0,
                observed_at=_ts(10),
                source="coingecko",
            ),
            low_cap_threshold_usd=threshold,
            reference_at=_ts(0),
        )
        == "broad"
    )
    assert (
        classify_study_cohort(
            MarketCapEvidence(
                status="matched",
                circulating_market_cap_usd=10_000_000.0,
                observed_at=_ts(-2000),
                source="coingecko",
            ),
            low_cap_threshold_usd=threshold,
            reference_at=_ts(0),
        )
        == "broad"
    )
    assert (
        classify_study_cohort(
            MarketCapEvidence(
                status="matched",
                circulating_market_cap_usd=10_000_000.0,
                observed_at=_ts(0),
                source="   ",
            ),
            low_cap_threshold_usd=threshold,
            reference_at=_ts(0),
        )
        == "broad"
    )
    assert (
        classify_study_cohort(
            MarketCapEvidence(
                status="matched",
                circulating_market_cap_usd=10_000_000.0,
                observed_at=datetime(2026, 12, 28, 10, 0),
                source="coingecko",
            ),
            low_cap_threshold_usd=threshold,
            reference_at=_ts(0),
        )
        == "broad"
    )

    books = (
        BookSnapshot(
            timestamp=_ts(0, offset_seconds=2),
            bids=(BookLevel(price=1.0, quantity=500.0),),
            asks=(BookLevel(price=1.01, quantity=500.0),),
        ),
        BookSnapshot(
            timestamp=_ts(5),
            bids=(BookLevel(price=1.02, quantity=500.0),),
            asks=(BookLevel(price=1.03, quantity=500.0),),
        ),
    )
    future_cap_no_cov = ListingPaperInput(
        canonical_base="FUTCAP",
        pair="FUTCAP/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(0, offset_seconds=1),
        first_trade_at=None,
        delisted_at=None,
        market_cap=MarketCapEvidence(
            status="matched",
            circulating_market_cap_usd=5_000_000.0,
            observed_at=_ts(30),
            source="future_catalog",
        ),
        book_snapshots=books,
        trades=(),
    )
    confirmed_zero = ListingPaperInput(
        canonical_base="ZERO",
        pair="ZERO/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(0, offset_seconds=1),
        first_trade_at=None,
        delisted_at=None,
        market_cap=MarketCapEvidence(status="unknown"),
        book_snapshots=books,
        trades=(),
        trade_coverage_start=_ts(0),
        trade_coverage_end=_ts(5),
    )

    report = evaluate_listing_study((future_cap_no_cov, confirmed_zero))

    fut_res = report.results[0]
    assert fut_res.cohort == "broad"
    assert fut_res.market_cap_status == "unknown"
    assert fut_res.market_cap_usd is None
    assert fut_res.horizons[5].trade_coverage_complete is False
    assert fut_res.horizons[5].cumulative_volume_usd is None
    assert fut_res.horizons[5].cumulative_volume_base is None
    assert fut_res.horizons[5].trade_count is None

    zero_res = report.results[1]
    assert zero_res.horizons[5].trade_coverage_complete is True
    assert zero_res.horizons[5].cumulative_volume_usd == 0.0
    assert zero_res.horizons[5].cumulative_volume_base == 0.0
    assert zero_res.horizons[5].trade_count == 0
    assert zero_res.horizons[60].trade_coverage_complete is False
    assert zero_res.horizons[60].cumulative_volume_usd is None

    assert report.low_cap_cohort.listing_count == 0
    assert report.broad_cohort.horizons[5].observed_volume_count == 1
    assert report.broad_cohort.horizons[5].median_volume_usd == 0.0
    assert report.broad_cohort.horizons[60].observed_volume_count == 0
    assert report.broad_cohort.horizons[60].median_volume_usd is None


def test_late_entry_pins_cumulative_volume_and_cohort_to_first_tradable_at() -> None:
    """Keep cumulative volume monotonic from ``first_tradable_at`` and pin cohort causally.

    Given: A listing tradable at 10:00 with heavy volume ($100,000) at 10:01, a market
        cap observed only later at 10:03, late subscription ack and entry at 10:06:00 /
        10:06:01, and a smaller trade ($1,000) at 10:30 under full 24h trade coverage.
    When: ``evaluate_listing_paper_outcome`` evaluates all three horizons.
    Then: Cumulative volume starts at ``first_tradable_at`` across every horizon
        (5m = $100,000, 1h = $101,000, 24h = $101,000 — never decreasing after late
        entry), and the 10:03 market cap is rejected because it postdates 10:00.
    """
    listing = ListingPaperInput(
        canonical_base="LATEVOL",
        pair="LATEVOL/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(6),
        first_trade_at=_ts(1),
        delisted_at=None,
        market_cap=MarketCapEvidence(
            status="matched",
            circulating_market_cap_usd=15_000_000.0,
            observed_at=_ts(3),
            source="late_catalog",
        ),
        book_snapshots=(
            BookSnapshot(
                timestamp=_ts(6, offset_seconds=1),
                bids=(BookLevel(price=1.00, quantity=500.0),),
                asks=(BookLevel(price=1.01, quantity=500.0),),
            ),
            BookSnapshot(
                timestamp=_ts(60),
                bids=(BookLevel(price=1.10, quantity=500.0),),
                asks=(BookLevel(price=1.11, quantity=500.0),),
            ),
            BookSnapshot(
                timestamp=_ts(1440),
                bids=(BookLevel(price=1.20, quantity=500.0),),
                asks=(BookLevel(price=1.21, quantity=500.0),),
            ),
        ),
        trades=(
            TradePrint(timestamp=_ts(1), price=1.00, size=100_000.0, side="buy"),
            TradePrint(timestamp=_ts(30), price=1.00, size=1_000.0, side="buy"),
        ),
        trade_coverage_start=_ts(0),
        trade_coverage_end=_ts(1440),
    )

    result = evaluate_listing_paper_outcome(listing)

    assert result.entry_timestamp == _ts(6, offset_seconds=1)
    assert result.cohort == "broad"
    assert result.market_cap_status == "unknown"
    assert result.market_cap_usd is None
    assert result.horizons[5].status == "missing_feed"
    assert result.horizons[5].trade_coverage_complete is True
    assert result.horizons[5].cumulative_volume_usd == pytest.approx(Decimal("100_000.0"))
    assert result.horizons[60].status == "measurable"
    assert result.horizons[60].trade_coverage_complete is True
    assert result.horizons[60].cumulative_volume_usd == pytest.approx(Decimal("101_000.0"))
    assert result.horizons[1440].status == "measurable"
    assert result.horizons[1440].trade_coverage_complete is True
    assert result.horizons[1440].cumulative_volume_usd == pytest.approx(Decimal("101_000.0"))


def test_non_finite_and_overflowing_trades_or_books_never_corrupt_strict_json() -> None:
    """Treat non-finite or overflowing trade/book values as unavailable and keep JSON valid.

    Given: Listings with infinite trade prices, finite trades whose product overflows
        to infinity, and books containing non-finite, overflowing-product, and
        overflowing-sum depth levels.
    When: ``evaluate_listing_study`` evaluates all listings and exports strict JSON.
    Then: Malformed volume evidence returns ``trade_coverage_complete=False`` with
        ``None`` volume, overflowing book snapshots are rejected cleanly, and
        ``json.dumps(..., allow_nan=False)`` succeeds without error.
    """
    valid_books = (
        BookSnapshot(
            timestamp=_ts(0, offset_seconds=2),
            bids=(BookLevel(price=1.0, quantity=500.0),),
            asks=(BookLevel(price=1.01, quantity=500.0),),
        ),
        BookSnapshot(
            timestamp=_ts(5),
            bids=(BookLevel(price=1.02, quantity=500.0),),
            asks=(BookLevel(price=1.03, quantity=500.0),),
        ),
    )
    inf_trade = ListingPaperInput(
        canonical_base="INFTRADE",
        pair="INFTRADE/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(0, offset_seconds=1),
        first_trade_at=_ts(1),
        delisted_at=None,
        market_cap=MarketCapEvidence(status="unknown"),
        book_snapshots=valid_books,
        trades=(TradePrint(timestamp=_ts(1), price=math.inf, size=10.0, side="buy"),),
        trade_coverage_start=_ts(0),
        trade_coverage_end=_ts(5),
    )
    overflow_trade = ListingPaperInput(
        canonical_base="OVFTRADE",
        pair="OVFTRADE/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(0, offset_seconds=1),
        first_trade_at=_ts(1),
        delisted_at=None,
        market_cap=MarketCapEvidence(status="unknown"),
        book_snapshots=valid_books,
        trades=(TradePrint(timestamp=_ts(1), price=1e200, size=1e200, side="buy"),),
        trade_coverage_start=_ts(0),
        trade_coverage_end=_ts(5),
    )
    overflow_book = ListingPaperInput(
        canonical_base="OVFBOOK",
        pair="OVFBOOK/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(0, offset_seconds=1),
        first_trade_at=None,
        delisted_at=None,
        market_cap=MarketCapEvidence(status="unknown"),
        book_snapshots=(
            BookSnapshot(
                timestamp=_ts(0, offset_seconds=2),
                bids=(
                    BookLevel(price=math.inf, quantity=1.0),
                    BookLevel(price=1e200, quantity=1e200),
                    BookLevel(price=1.0, quantity=1e308),
                    BookLevel(price=0.9, quantity=1e308),
                ),
                asks=(BookLevel(price=1.1, quantity=10.0),),
            ),
        ),
        trades=(),
    )

    report = evaluate_listing_study((inf_trade, overflow_trade, overflow_book))

    assert report.results[0].horizons[5].trade_coverage_complete is False
    assert report.results[0].horizons[5].cumulative_volume_usd is None
    assert report.results[1].horizons[5].trade_coverage_complete is False
    assert report.results[1].horizons[5].cumulative_volume_usd is None
    assert report.results[2].entry_timestamp is None
    assert report.results[2].horizons[5].status == "missing_feed"
    strict_json = json.dumps(report.to_dict(), allow_nan=False)
    assert '"listing_count": 3' in strict_json


def test_paper_outcome_retains_decimal_prices_and_refuses_future_evidence() -> None:
    """Preserve decimal execution evidence and keep a missing 5m book missing.

    Given: A book just after 5 minutes, absent checkpoint tape, and a 1h bid one
        exact decimal tick above entry at a quantity of one coin.
    When: The evaluator simulates the listing.
    Then: The later book cannot fill the 5m checkpoint and the exact 1h return
        survives even when both USD prices would round to the same float.
    """
    entry = Decimal("1.000000000000000001")
    exit_price = Decimal("1.000000000000000002")
    listing = ListingPaperInput(
        canonical_base="EXACT",
        pair="EXACT/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(0),
        first_trade_at=None,
        delisted_at=None,
        market_cap=MarketCapEvidence(),
        book_snapshots=(
            BookSnapshot(_ts(0), (BookLevel(entry, 1),), (BookLevel(entry, 1),)),
            BookSnapshot(_ts(5, offset_seconds=1), (BookLevel(100, 1),), (BookLevel(100, 1),)),
            BookSnapshot(_ts(60), (BookLevel(exit_price, 1),), (BookLevel(exit_price, 1),)),
        ),
        trades=(TradePrint(_ts(5, offset_seconds=1), exit_price, 1),),
        trade_coverage_start=_ts(0),
        trade_coverage_end=_ts(60),
    )
    report = evaluate_listing_study(
        (listing,), PaperStudyConfig(notional_usd=entry, taker_fee_bps=0)
    )
    outcomes = report.results[0].horizons
    assert outcomes[5].status == "missing_feed"
    assert outcomes[5].net_return_bps is None
    assert outcomes[5].cumulative_volume_usd == 0
    assert outcomes[60].top_bid_depth_usd == exit_price
    assert outcomes[60].gross_return_bps == Decimal("9.999999999999999990000000000000000E-15")
    assert outcomes[60].net_return_bps == outcomes[60].gross_return_bps
    assert outcomes[60].cumulative_volume_usd == exit_price
    assert "9.999999999999999990000000000000000E-15" in json.dumps(report.to_dict())


@pytest.mark.parametrize(
    ("notional", "fee", "error"),
    [
        (Decimal(0), Decimal(0), "notional"),
        (Decimal(1), Decimal("NaN"), "fee"),
        (Decimal(1), Decimal("-0.01"), "fee"),
    ],
)
def test_paper_study_rejects_invalid_sizing_or_fees(
    notional: Decimal, fee: Decimal, error: str
) -> None:
    """Keep invalid fill assumptions out of the paper evaluator.

    Given: An invalid position size or fee.
    When: A paper configuration is constructed.
    Then: The invalid input is rejected before costing any fills.
    """
    with pytest.raises(ValueError, match=error):
        PaperStudyConfig(notional_usd=notional, taker_fee_bps=fee)


def test_delisted_checkpoint_cannot_use_an_entry_after_delisting() -> None:
    """Keep delisted horizons free of fills from later evidence.

    Given: Feed acknowledgement after delisting and a valid book six minutes into the study.
    When: The evaluator simulates the five-minute and later checkpoints.
    Then: Every checkpoint reports delisting and carries zero entry fills.
    """
    listing = ListingPaperInput(
        canonical_base="ENDED",
        pair="ENDED/USD",
        first_observed_at=_ts(0),
        first_tradable_at=_ts(0),
        feed_subscribed_at=_ts(6),
        first_trade_at=None,
        delisted_at=_ts(4),
        market_cap=MarketCapEvidence(),
        book_snapshots=(BookSnapshot(_ts(6), (BookLevel(1, 200),), (BookLevel(1, 200),)),),
        trades=(),
    )
    result = evaluate_listing_paper_outcome(listing)
    assert result.entry_timestamp is None
    assert {outcome.status for outcome in result.horizons.values()} == {"delisted"}
    assert all(outcome.entry_fill_ratio == 0 for outcome in result.horizons.values())
