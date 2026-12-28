"""Synthetic tests for the 5m/1h/24h Kraken Spot listing paper outcome study."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta

import pytest

from snapper.application.updaters.symbols.kraken_spot_listing_study import HORIZON_MINUTES
from snapper.application.updaters.symbols.kraken_spot_listing_study import BookLevel
from snapper.application.updaters.symbols.kraken_spot_listing_study import BookSnapshot
from snapper.application.updaters.symbols.kraken_spot_listing_study import ListingPaperInput
from snapper.application.updaters.symbols.kraken_spot_listing_study import MarketCapEvidence
from snapper.application.updaters.symbols.kraken_spot_listing_study import PaperStudyConfig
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
            MarketCapEvidence(status="matched", circulating_market_cap_usd=0.0),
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
