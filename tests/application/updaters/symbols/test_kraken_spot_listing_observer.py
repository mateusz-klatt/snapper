"""Synthetic lifecycle tests for the Kraken Spot new-listing observer."""

from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import pytest

from snapper.application.notify.rules.kraken_spot_listing import KRAKEN_SPOT_NEW_LISTING_TOPIC
from snapper.application.notify.rules.kraken_spot_listing import KrakenSpotNewListingPage
from snapper.application.updaters.symbols.kraken_spot_listing_observer import (
    KrakenSpotListingObserver,
)
from snapper.application.updaters.symbols.kraken_spot_listing_observer import (
    KrakenSpotListingStateStore,
)
from snapper.application.updaters.symbols.kraken_spot_listing_observer import ListingEventKind
from snapper.application.updaters.symbols.kraken_spot_listing_observer import MarketCapQuote
from snapper.application.updaters.symbols.kraken_spot_listing_observer import ObserverConfig
from snapper.application.updaters.symbols.kraken_spot_listing_observer import is_crypto_spot_pair
from snapper.application.updaters.symbols.kraken_spot_listing_observer import (
    normalize_kraken_spot_asset,
)
from snapper.application.updaters.symbols.kraken_spot_listing_observer import (
    resolve_unambiguous_market_cap,
)
from snapper.infrastructure.exchanges.kraken_instrument_feed import KrakenInstrumentAssetRecord
from snapper.infrastructure.exchanges.kraken_instrument_feed import KrakenInstrumentFrame
from snapper.infrastructure.exchanges.kraken_instrument_feed import KrakenInstrumentPairRecord
from snapper.infrastructure.exchanges.kraken_instrument_feed import ScopedKrakenCatalogSnapshot


def _ts(minutes: int, *, seconds: int = 0) -> datetime:
    """Return a deterministic UTC timestamp relative to the synthetic test epoch."""
    return datetime(2026, 12, 28, 12, 0, tzinfo=UTC) + timedelta(minutes=minutes, seconds=seconds)


def _pair(
    symbol: str,
    base: str,
    quote: str,
    status: str = "online",
    aclass_base: str | None = "currency",
) -> KrakenInstrumentPairRecord:
    """Build one synthetic Kraken Spot instrument pair record."""
    return KrakenInstrumentPairRecord(
        symbol=symbol,
        base=base,
        quote=quote,
        status=status,
        aclass_base=aclass_base,
        aclass_quote="currency",
    )


class _StubCatalogFetcher:
    """In-memory scoped catalog fetcher tracking exact queried symbols."""

    def __init__(
        self,
        *,
        pairs: Sequence[KrakenInstrumentPairRecord] = (),
        assets: Sequence[KrakenInstrumentAssetRecord] = (),
        error: Exception | None = None,
    ) -> None:
        """Configure canned catalog results or an injected recovery failure."""
        self._pairs = tuple(pairs)
        self._assets = tuple(assets)
        self._error = error
        self.calls: list[tuple[tuple[str, ...], tuple[str, ...]]] = []

    async def fetch_scoped_catalog(
        self,
        *,
        pairs: Sequence[str],
        assets: Sequence[str],
    ) -> ScopedKrakenCatalogSnapshot:
        """Record the scoped request and return the canned snapshot."""
        self.calls.append((tuple(pairs), tuple(assets)))
        if self._error is not None:
            raise self._error
        return ScopedKrakenCatalogSnapshot(
            observed_at=_ts(50),
            assets=self._assets,
            pairs=self._pairs,
            queried_pairs=tuple(pairs),
            queried_assets=tuple(assets),
        )


def test_crypto_spot_filter_and_market_cap_provenance_rules() -> None:
    """Restrict observation to crypto Spot and refuse ambiguous or proxy market caps.

    Given: Crypto Spot pairs (including ``ZCHF/USD`` Frankencoin), tokenized stocks,
        Bitnomial relays, Kraken Futures, and fiat-to-fiat FX pairs, plus valid,
        ambiguous, stale, future, non-circulating, and price/turnover proxy quotes.
    When: ``is_crypto_spot_pair`` and ``resolve_unambiguous_market_cap`` evaluate them.
    Then: Only genuine crypto Spot pairs pass, and market cap resolves exclusively on
        a single fresh circulating market-cap quote.
    """
    assets = {
        "BTC": KrakenInstrumentAssetRecord(asset_id="BTC", aclass="currency"),
        "AAPLX": KrakenInstrumentAssetRecord(asset_id="AAPLX", aclass="tokenized_asset"),
    }
    assert normalize_kraken_spot_asset("XBT") == "BTC"
    assert is_crypto_spot_pair(_pair("BTC/USD", "BTC", "USD"), assets) is True
    assert is_crypto_spot_pair(_pair("ZCHF/USD", "ZCHF", "USD"), assets) is True
    assert (
        is_crypto_spot_pair(
            _pair("AAPLX/USD", "AAPLX", "USD", aclass_base="tokenized_asset"), assets
        )
        is False
    )
    assert (
        is_crypto_spot_pair(_pair("AAPLX/USD", "AAPLX", "USD", aclass_base=None), assets) is False
    )
    assert is_crypto_spot_pair(_pair("BTC/USD:BTNL", "BTC", "USD"), assets) is False
    assert is_crypto_spot_pair(_pair("PF_XBTUSD", "BTC", "USD"), assets) is False
    assert is_crypto_spot_pair(_pair("EUR/USD", "EUR", "USD"), assets) is False
    assert (
        is_crypto_spot_pair(
            KrakenInstrumentPairRecord(
                symbol="BTC/USD",
                base="BTC",
                quote="USD",
                status="online",
                aclass_base="currency",
                aclass_quote="tokenized_asset",
            ),
            assets,
        )
        is False
    )

    ref = _ts(10)
    matched = resolve_unambiguous_market_cap(
        "TINY",
        [
            MarketCapQuote(
                symbol="TINY",
                circulating_market_cap_usd=18_000_000.0,
                observed_at=_ts(9),
                source="coingecko_circulating",
            )
        ],
        reference_at=ref,
    )
    assert matched.status == "matched"
    assert matched.circulating_market_cap_usd == 18_000_000.0
    assert matched.source == "coingecko_circulating"

    ambiguous = resolve_unambiguous_market_cap(
        "DUP",
        [
            MarketCapQuote(
                symbol="DUP",
                circulating_market_cap_usd=5_000_000.0,
                observed_at=_ts(9),
                source="src_a",
            ),
            MarketCapQuote(
                symbol="DUP",
                circulating_market_cap_usd=500_000_000.0,
                observed_at=_ts(9),
                source="src_b",
            ),
        ],
        reference_at=ref,
    )
    assert ambiguous.status == "ambiguous"
    assert ambiguous.circulating_market_cap_usd is None
    assert ambiguous.source is None

    proxy_only = resolve_unambiguous_market_cap(
        "TINY",
        [
            MarketCapQuote(
                symbol="TINY",
                circulating_market_cap_usd=9_000_000.0,
                observed_at=_ts(9),
                source="volume_proxy",
                is_price_or_turnover_proxy=True,
            ),
            MarketCapQuote(
                symbol="TINY",
                circulating_market_cap_usd=9_000_000.0,
                observed_at=_ts(9),
                source="fdv_only",
                is_circulating_market_cap=False,
            ),
            MarketCapQuote(
                symbol="TINY",
                circulating_market_cap_usd=-1.0,
                observed_at=_ts(9),
                source="neg",
            ),
            MarketCapQuote(
                symbol="TINY",
                circulating_market_cap_usd=9_000_000.0,
                observed_at=datetime(2026, 12, 28, 12, 9),
                source="naive_dt",
            ),
            MarketCapQuote(
                symbol="TINY",
                circulating_market_cap_usd=9_000_000.0,
                observed_at=_ts(9),
                source="   ",
            ),
            MarketCapQuote(
                symbol="TINY",
                circulating_market_cap_usd=9_000_000.0,
                observed_at=ref - timedelta(days=3),
                source="stale",
            ),
            MarketCapQuote(
                symbol="TINY",
                circulating_market_cap_usd=9_000_000.0,
                observed_at=ref + timedelta(hours=2),
                source="future",
            ),
        ],
        reference_at=ref,
    )
    assert proxy_only.status == "unknown"
    assert proxy_only.circulating_market_cap_usd is None


@pytest.mark.asyncio
async def test_clean_boot_new_asset_quote_addition_duplicates_and_restart_dedup(
    tmp_path: Path,
) -> None:
    """Seed baseline quietly, emit once per new asset, and deduplicate after restart.

    Given: A fresh state store, a clean boot snapshot with crypto + non-crypto pairs,
        followed by a new base asset observed first as ``post_only``, then ``online``,
        duplicate announcements, a second quote pair, feed ack + first trade timestamps,
        and an observer restart loading persisted state.
    When: All frames and callbacks are processed.
    Then: Clean boot emits 0 alerts, ``post_only`` sets ``first_observed_at`` only,
        transition to ``online`` sets ``first_tradable_at`` and emits exactly 1 alert,
        duplicate/quote/post-restart replays emit 0 alerts, and all four lifecycle
        timestamps remain distinct.
    """
    state_path = tmp_path / "listing_state.json"
    published: list[tuple[str, KrakenSpotNewListingPage]] = []

    async def capture_alert(topic: str, page: KrakenSpotNewListingPage) -> None:
        published.append((topic, page))

    async def lookup_cap(asset: str, ref_at: datetime) -> list[MarketCapQuote]:
        return [
            MarketCapQuote(
                symbol=asset,
                circulating_market_cap_usd=22_000_000.0,
                observed_at=ref_at - timedelta(minutes=1),
                source="coingecko_circulating",
            )
        ]

    observer = KrakenSpotListingObserver(
        state_store=KrakenSpotListingStateStore(state_path),
        alert_publisher=capture_alert,
        market_cap_lookup=lookup_cap,
    )

    boot_events = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(
                KrakenInstrumentAssetRecord(asset_id="BTC", altname="XBT", aclass="currency"),
                KrakenInstrumentAssetRecord(asset_id="ETH", aclass="currency"),
            ),
            pairs=(
                _pair("BTC/USD", "BTC", "USD", "online"),
                _pair("BTC/EUR", "BTC", "EUR", "online"),
                _pair("ETH/USD", "ETH", "USD", "halted"),
                _pair("EUR/USD", "EUR", "USD", "online"),
                _pair("AAPLX/USD", "AAPLX", "USD", "online", aclass_base="tokenized_asset"),
            ),
            observed_at=_ts(0),
            reconnect_epoch=1,
        )
    )
    assert any(e.kind == ListingEventKind.BASELINE_SEEDED for e in boot_events)
    assert any(e.kind == ListingEventKind.NON_CRYPTO_SPOT_IGNORED for e in boot_events)
    assert published == []

    pre_events = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(
                _pair("NEWCOIN/USD", "NEWCOIN", "USD", "post_only"),
                _pair("EUR/USD", "EUR", "USD", "online"),
            ),
            observed_at=_ts(5),
            reconnect_epoch=1,
        )
    )
    assert pre_events[0].kind == ListingEventKind.OBSERVED_NOT_TRADABLE
    assert pre_events[1].kind == ListingEventKind.NON_CRYPTO_SPOT_IGNORED
    assert published == []
    assert observer.state.assets["NEWCOIN"].first_observed_at == _ts(5)
    assert observer.state.assets["NEWCOIN"].first_tradable_at is None

    online_events = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("NEWCOIN/USD", "NEWCOIN", "USD", "online"),),
            observed_at=_ts(8),
            reconnect_epoch=1,
        )
    )
    assert len(online_events) == 1
    assert online_events[0].kind == ListingEventKind.NEW_BASE_ASSET
    assert online_events[0].alert_emitted is True
    assert len(published) == 1

    assert published[0][0] == KRAKEN_SPOT_NEW_LISTING_TOPIC
    assert published[0][1].cohort == "low_cap"
    assert published[0][1].market_cap_usd == 22_000_000.0

    dup_events = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("NEWCOIN/USD", "NEWCOIN", "USD", "online"),),
            observed_at=_ts(9),
            reconnect_epoch=1,
        )
    )
    assert dup_events == []
    assert len(published) == 1

    quote_events = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("NEWCOIN/EUR", "NEWCOIN", "EUR", "online"),),
            observed_at=_ts(10),
            reconnect_epoch=1,
        )
    )
    assert [e.kind for e in quote_events] == [ListingEventKind.NEW_QUOTE_PAIR]
    assert len(published) == 1

    assert observer.record_feed_subscription_ack("NEWCOIN/USD", acknowledged_at=_ts(8, seconds=4))
    assert not observer.record_feed_subscription_ack(
        "NEWCOIN/USD", acknowledged_at=_ts(8, seconds=9)
    )
    assert not observer.record_feed_subscription_ack(
        "UNKNOWN/USD", acknowledged_at=_ts(8, seconds=9)
    )
    assert observer.record_first_trade("NEWCOIN/USD", traded_at=_ts(8, seconds=17))
    assert not observer.record_first_trade("NEWCOIN/USD", traded_at=_ts(8, seconds=25))
    assert not observer.record_first_trade("UNKNOWN/USD", traded_at=_ts(8, seconds=25))

    restarted = KrakenSpotListingObserver(
        state_store=KrakenSpotListingStateStore(state_path),
        alert_publisher=capture_alert,
    )
    state_coin = restarted.state.assets["NEWCOIN"]
    assert state_coin.first_observed_at == _ts(5)
    assert state_coin.first_tradable_at == _ts(8)
    assert state_coin.feed_subscribed_at == _ts(8, seconds=4)
    assert state_coin.first_trade_at == _ts(8, seconds=17)

    await restarted.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(
                _pair("BTC/USD", "BTC", "USD", "online"),
                _pair("ETH/USD", "ETH", "USD", "online"),
                _pair("NEWCOIN/USD", "NEWCOIN", "USD", "online"),
                _pair("NEWCOIN/EUR", "NEWCOIN", "EUR", "online"),
            ),
            observed_at=_ts(12),
            reconnect_epoch=2,
        )
    )
    assert len(published) == 1


@pytest.mark.asyncio
async def test_halted_to_online_delist_relist_and_symbol_renames_emit_zero_alerts(
    tmp_path: Path,
) -> None:
    """Distinguish halted-to-online, delist/relist, and symbol renames from new assets.

    Given: A seeded baseline containing ``BTC``, ``MATIC``, ``OLD``, and ``HALTED``
        (initially halted), plus a rename mapping ``MATIC -> POL``.
    When: ``HALTED`` becomes online, ``OLD`` is delisted and later relisted (both via
        explicit status and snapshot disappearance), and ``POL/USD`` / ``RNDR->RENDER``
        alias updates arrive.
    Then: None of those transitions emit new-base-asset alerts, while explicit
        ``STATUS_CHANGE``, ``DELISTED``, ``RELISTING``, and ``SYMBOL_RENAME`` events
        are recorded accurately.
    """
    published: list[tuple[str, KrakenSpotNewListingPage]] = []

    async def capture_alert(topic: str, page: KrakenSpotNewListingPage) -> None:
        published.append((topic, page))

    fetcher = _StubCatalogFetcher(pairs=())
    observer = KrakenSpotListingObserver(
        state_store=KrakenSpotListingStateStore(tmp_path / "state.json"),
        alert_publisher=capture_alert,
        catalog_fetcher=fetcher,
        config=ObserverConfig(rename_pairs=(("MATIC", "POL"),)),
    )

    await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(
                KrakenInstrumentAssetRecord(asset_id="RNDR", altname="RNDR", aclass="currency"),
            ),
            pairs=(
                _pair("BTC/USD", "BTC", "USD", "online"),
                _pair("MATIC/USD", "MATIC", "USD", "online"),
                _pair("RNDR/USD", "RNDR", "USD", "online"),
                _pair("OLD/USD", "OLD", "USD", "online"),
                _pair("HALTED/USD", "HALTED", "USD", "online"),
            ),
            observed_at=_ts(0),
            reconnect_epoch=1,
        )
    )

    to_halted = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("HALTED/USD", "HALTED", "USD", "halted"),),
            observed_at=_ts(2),
            reconnect_epoch=1,
        )
    )
    assert [e.kind for e in to_halted] == [ListingEventKind.STATUS_CHANGE]

    back_online = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("HALTED/USD", "HALTED", "USD", "online"),),
            observed_at=_ts(4),
            reconnect_epoch=1,
        )
    )
    assert [e.kind for e in back_online] == [ListingEventKind.STATUS_CHANGE]

    delist_events = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("OLD/USD", "OLD", "USD", "delisted"),),
            observed_at=_ts(6),
            reconnect_epoch=1,
        )
    )
    assert [e.kind for e in delist_events] == [ListingEventKind.DELISTED]
    assert observer.state.assets["OLD"].delisted_at == _ts(6)

    relist_events = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("OLD/USD", "OLD", "USD", "online"),),
            observed_at=_ts(8),
            reconnect_epoch=1,
        )
    )
    assert [e.kind for e in relist_events] == [ListingEventKind.RELISTING]
    assert observer.state.assets["OLD"].relist_count == 1
    assert observer.state.assets["OLD"].relisted_at == _ts(8)

    snapshot_delist = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(
                _pair("BTC/USD", "BTC", "USD", "online"),
                _pair("MATIC/USD", "MATIC", "USD", "online"),
                _pair("RNDR/USD", "RNDR", "USD", "online"),
                _pair("HALTED/USD", "HALTED", "USD", "online"),
            ),
            observed_at=_ts(10),
            reconnect_epoch=1,
        )
    )
    assert any(
        e.kind == ListingEventKind.DELISTED and e.canonical_base == "OLD" for e in snapshot_delist
    )

    relist_new_quote = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("OLD/EUR", "OLD", "EUR", "online"),),
            observed_at=_ts(12),
            reconnect_epoch=1,
        )
    )
    assert [e.kind for e in relist_new_quote] == [ListingEventKind.RELISTING]
    assert observer.state.assets["OLD"].relist_count == 2

    rename_events = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(
                KrakenInstrumentAssetRecord(asset_id="RENDER", altname="RNDR", aclass="currency"),
            ),
            pairs=(
                _pair("POL/USD", "POL", "USD", "online"),
                _pair("RENDER/USD", "RENDER", "USD", "online"),
            ),
            observed_at=_ts(14),
            reconnect_epoch=1,
        )
    )
    assert [e.kind for e in rename_events] == [
        ListingEventKind.SYMBOL_RENAME,
        ListingEventKind.SYMBOL_RENAME,
    ]
    assert published == []


@pytest.mark.asyncio
async def test_missing_snapshots_queue_overflow_reconnect_and_wave_suppression(
    tmp_path: Path,
) -> None:
    """Suppress alert waves on missing snapshots, queue overflows, and bad recovery checks.

    Given: An observer receiving updates before any snapshot, then a baseline snapshot,
        then a queue-overflow update, then a recovery snapshot with a single scoped-catalog
        verified new asset, and finally a reconnect wave exceeding the wave cap.
    When: All frames are processed with scoped catalog recovery.
    Then: Missing-snapshot and overflow updates wait for the snapshot without REST calls,
        a single verified post-overflow listing emits 1 alert (leaving market cap unknown
        if lookup fails), and a reconnect wave above threshold suppresses alerts cleanly.
    """
    published: list[tuple[str, KrakenSpotNewListingPage]] = []

    async def capture_alert(topic: str, page: KrakenSpotNewListingPage) -> None:
        published.append((topic, page))

    async def failing_cap_lookup(_asset: str, _ref: datetime) -> list[MarketCapQuote]:
        raise RuntimeError("catalog offline")

    fetcher = _StubCatalogFetcher(
        pairs=(_pair("VERIFIED/USD", "VERIFIED", "USD", "online"),),
        assets=(KrakenInstrumentAssetRecord(asset_id="VERIFIED", aclass="currency"),),
    )
    observer = KrakenSpotListingObserver(
        state_store=KrakenSpotListingStateStore(tmp_path / "state.json"),
        alert_publisher=capture_alert,
        catalog_fetcher=fetcher,
        market_cap_lookup=failing_cap_lookup,
        config=ObserverConfig(max_recovery_new_assets_before_wave_suppression=1),
    )

    unbaselined = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("EARLY/USD", "EARLY", "USD", "online"),),
            observed_at=_ts(0),
            reconnect_epoch=1,
        )
    )
    assert [e.kind for e in unbaselined] == [ListingEventKind.RECOVERY_RECONCILED]
    assert fetcher.calls == []
    assert published == []

    await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(_pair("BTC/USD", "BTC", "USD", "online"),),
            observed_at=_ts(1),
            reconnect_epoch=1,
        )
    )

    overflow_update = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("VERIFIED/USD", "VERIFIED", "USD", "online"),),
            observed_at=_ts(2),
            reconnect_epoch=1,
            overflow_count_before=1,
        )
    )
    assert [e.kind for e in overflow_update] == [ListingEventKind.RECOVERY_RECONCILED]
    assert observer.state.awaiting_recovery_snapshot is True
    assert published == []

    recovery_ok = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(
                _pair("BTC/USD", "BTC", "USD", "online"),
                _pair("VERIFIED/USD", "VERIFIED", "USD", "online"),
            ),
            observed_at=_ts(3),
            reconnect_epoch=1,
            overflow_count_before=1,
        )
    )
    assert any(e.kind == ListingEventKind.NEW_BASE_ASSET and e.alert_emitted for e in recovery_ok)
    assert any(e.kind == ListingEventKind.RECOVERY_RECONCILED for e in recovery_ok)
    assert len(published) == 1

    assert published[0][1].canonical_base == "VERIFIED"
    assert published[0][1].market_cap_status == "unknown"
    assert published[0][1].market_cap_usd is None

    wave_events = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(
                _pair("BTC/USD", "BTC", "USD", "online"),
                _pair("VERIFIED/USD", "VERIFIED", "USD", "online"),
                _pair("WAVE1/USD", "WAVE1", "USD", "online"),
                _pair("WAVE2/USD", "WAVE2", "USD", "online"),
            ),
            observed_at=_ts(5),
            reconnect_epoch=2,
            overflow_count_before=1,
        )
    )
    assert any("suppressed alert wave" in e.detail for e in wave_events)
    assert len(published) == 1

    failing_fetcher = _StubCatalogFetcher(error=RuntimeError("rest outage"))
    observer_fail = KrakenSpotListingObserver(
        state_store=KrakenSpotListingStateStore(tmp_path / "state.json"),
        alert_publisher=capture_alert,
        catalog_fetcher=failing_fetcher,
    )
    await observer_fail.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(
                _pair("BTC/USD", "BTC", "USD", "online"),
                _pair("UNVERIFIED/USD", "UNVERIFIED", "USD", "online"),
            ),
            observed_at=_ts(7),
            reconnect_epoch=3,
            overflow_count_before=1,
        )
    )
    assert len(published) == 1
    assert observer_fail.state.assets["UNVERIFIED"].awaiting_catalog_confirmation
    assert observer_fail.state.assets["UNVERIFIED"].first_tradable_at == _ts(7)

    recovered_fetcher = _StubCatalogFetcher(
        pairs=(_pair("UNVERIFIED/USD", "UNVERIFIED", "USD", "online"),)
    )
    reopened = KrakenSpotListingObserver(
        state_store=KrakenSpotListingStateStore(tmp_path / "state.json"),
        alert_publisher=capture_alert,
        catalog_fetcher=recovered_fetcher,
    )
    await reopened.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(_pair("BTC/USD", "BTC", "USD", "online"),),
            observed_at=_ts(8),
            reconnect_epoch=4,
        )
    )
    await reopened.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(
                _pair("UNVERIFIED/USD", "UNVERIFIED", "USD", "online"),
                _pair("FRESH/USD", "FRESH", "USD", "online"),
            ),
            observed_at=_ts(9),
            reconnect_epoch=4,
        )
    )
    assert recovered_fetcher.calls[-1] == (("UNVERIFIED/USD",), ("UNVERIFIED",))
    assert published[1][1].canonical_base == "UNVERIFIED"
    assert published[1][1].first_tradable_at == _ts(7)
    assert published[2][1].canonical_base == "FRESH"
    assert len(published) == 3


@pytest.mark.asyncio
async def test_observer_edge_cases_cover_persistence_errors_partial_delists_and_recovery(
    tmp_path: Path,
) -> None:
    """Cover atomic save cleanup, ambiguous cap persistence, partial delist, and recovery paths.

    Given: Persisted state stores, failing atomic replace, reverse rename maps,
        second-quote promotion of a non-tradable new asset, partial pair delisting,
        snapshot removal guarded by scoped catalog confirmation, and publisher-free runs.
    When: Each edge-case transition executes.
    Then: State cleanup, delist confirmation, quote promotion, and recovery guards behave
        deterministically without emitting false alerts.
    """
    store_path = tmp_path / "edge_state.json"
    store = KrakenSpotListingStateStore(store_path)
    assert store.path == store_path

    observer = KrakenSpotListingObserver(
        state_store=store,
        config=ObserverConfig(rename_pairs=(("OLD_BTC", "BTC"), ("LATE_OLD", "LATE_NEW"))),
    )
    await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(
                _pair("BTC/USD", "BTC", "USD", "halted"),
                _pair("BTC/EUR", "BTC", "EUR", "online"),
                _pair("TWO/USD", "TWO", "USD", "online"),
                _pair("TWO/EUR", "TWO", "EUR", "online"),
                _pair("HALTBASE/USD", "HALTBASE", "USD", "halted"),
            ),
            observed_at=_ts(0),
            reconnect_epoch=1,
        )
    )
    assert observer.state.assets["BTC"].first_tradable_at == _ts(0)

    reloaded = KrakenSpotListingObserver(
        state_store=store,
        config=ObserverConfig(rename_pairs=(("OLD_BTC", "BTC"), ("LATE_OLD", "LATE_NEW"))),
    )
    assert "OLD_BTC" in reloaded.state.assets["BTC"].aliases
    await reloaded.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(
                _pair("BTC/USD", "BTC", "USD", "halted"),
                _pair("BTC/EUR", "BTC", "EUR", "online"),
                _pair("TWO/USD", "TWO", "USD", "online"),
                _pair("TWO/EUR", "TWO", "EUR", "online"),
                _pair("HALTBASE/USD", "HALTBASE", "USD", "halted"),
            ),
            observed_at=_ts(0, seconds=30),
            reconnect_epoch=1,
        )
    )

    halt_new_quote = await reloaded.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("HALTBASE/EUR", "HALTBASE", "EUR", "online"),),
            observed_at=_ts(1),
            reconnect_epoch=1,
        )
    )
    assert [e.kind for e in halt_new_quote] == [ListingEventKind.NEW_QUOTE_PAIR]
    assert reloaded.state.assets["HALTBASE"].first_tradable_at == _ts(1)

    await reloaded.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(
                KrakenInstrumentAssetRecord(asset_id="STAGE", altname="STG", aclass="currency"),
            ),
            pairs=(
                _pair("LATE_OLD/USD", "LATE_OLD", "USD", "online"),
                _pair("STAGE/USD", "STAGE", "USD", "post_only"),
            ),
            observed_at=_ts(2),
            reconnect_epoch=1,
        )
    )
    rename_post = await reloaded.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("LATE_NEW/USD", "LATE_NEW", "USD", "online"),),
            observed_at=_ts(3),
            reconnect_epoch=1,
        )
    )
    assert [e.kind for e in rename_post] == [ListingEventKind.SYMBOL_RENAME]

    promoted_by_quote = await reloaded.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("STAGE/EUR", "STAGE", "EUR", "online"),),
            observed_at=_ts(4),
            reconnect_epoch=1,
        )
    )
    assert [e.kind for e in promoted_by_quote] == [ListingEventKind.NEW_BASE_ASSET]
    assert promoted_by_quote[0].alert_emitted is False
    assert reloaded.state.assets["STAGE"].alert_pending is True
    assert reloaded.state.assets["STAGE"].alert_emitted_at is None

    partial_delist = await reloaded.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("TWO/USD", "TWO", "USD", "delisted"),),
            observed_at=_ts(5),
            reconnect_epoch=1,
        )
    )
    assert [e.kind for e in partial_delist] == [ListingEventKind.STATUS_CHANGE]
    assert reloaded.state.assets["TWO"].delisted_at is None

    reloaded.state.assets["STAGE"].market_cap = resolve_unambiguous_market_cap(
        "STAGE",
        [
            MarketCapQuote("STAGE", 1e6, _ts(4), "a"),
            MarketCapQuote("STAGE", 2e6, _ts(4), "b"),
        ],
        reference_at=_ts(4),
    )
    store.save(reloaded.state)
    loaded_ambig = store.load()
    assert loaded_ambig.assets["STAGE"].market_cap.status == "ambiguous"

    with patch("os.replace", side_effect=OSError("disk full")), pytest.raises(
        OSError, match="disk full"
    ):
        store.save(loaded_ambig)
    assert not list(tmp_path.glob("*.tmp"))

    active_fetcher = _StubCatalogFetcher(
        pairs=(
            _pair("TWO/EUR", "TWO", "EUR", "online"),
            _pair("CAND/USD", "CAND", "USD", "post_only"),
        )
    )
    guarded = KrakenSpotListingObserver(state_store=store, catalog_fetcher=active_fetcher)
    await guarded.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(
                _pair("BTC/USD", "BTC", "USD", "online"),
                _pair("CAND/USD", "CAND", "USD", "online"),
                _pair("PREONLY/USD", "PREONLY", "USD", "post_only"),
            ),
            observed_at=_ts(6),
            reconnect_epoch=2,
        )
    )
    assert guarded.state.assets["TWO"].delisted_at is None
    assert guarded.state.assets["CAND"].alert_emitted_at is None

    no_fetcher = KrakenSpotListingObserver(state_store=store)
    await no_fetcher.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("X/USD", "X", "USD", "online"),),
            observed_at=_ts(7),
            reconnect_epoch=3,
        )
    )
    await no_fetcher.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(_pair("BTC/USD", "BTC", "USD", "online"),),
            observed_at=_ts(8),
            reconnect_epoch=3,
        )
    )
    assert no_fetcher.state.assets["TWO"].delisted_at == _ts(8)

    await no_fetcher.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(_pair("BTC/USD", "BTC", "USD", "online"),),
            observed_at=_ts(9),
            reconnect_epoch=3,
        )
    )

    fail_unbaselined = KrakenSpotListingObserver(
        state_store=KrakenSpotListingStateStore(tmp_path / "fail_unbaselined.json"),
        catalog_fetcher=_StubCatalogFetcher(error=RuntimeError("boom")),
    )
    res_fail = await fail_unbaselined.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("Y/USD", "Y", "USD", "online"),),
            observed_at=_ts(10),
            reconnect_epoch=1,
        )
    )
    assert [e.kind for e in res_fail] == [ListingEventKind.RECOVERY_RECONCILED]


@pytest.mark.asyncio
async def test_dry_run_and_publish_failure_preserve_pending_eligibility_until_flushed(
    tmp_path: Path,
) -> None:
    """Keep alert eligibility pending across dry runs and publish errors until flushed.

    Given: A dry-run observer (``alert_publisher=None``) that observes two newly
        tradable assets (one remaining online and one later delisted), plus an
        observer with a transiently failing publisher.
    When: Dry-run frames run, state is reloaded with a failing publisher, and finally
        a healthy publisher calls ``flush_pending_alerts``.
    Then: Dry runs and failed publishes keep ``alert_pending=True`` and
        ``alert_emitted_at=None``; flushing with a healthy publisher delivers every
        still-tradable pending asset once and skips delisted assets without error.
    """
    store = KrakenSpotListingStateStore(tmp_path / "pending_state.json")
    dry_observer = KrakenSpotListingObserver(state_store=store)
    await dry_observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(_pair("BTC/USD", "BTC", "USD", "online"),),
            observed_at=_ts(0),
            reconnect_epoch=1,
        )
    )
    dry_events = await dry_observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(
                _pair("DRYCOIN/USD", "DRYCOIN", "USD", "online"),
                _pair("GONECOIN/USD", "GONECOIN", "USD", "online"),
            ),
            observed_at=_ts(1),
            reconnect_epoch=1,
        )
    )
    assert [e.alert_emitted for e in dry_events] == [False, False]
    assert dry_observer.state.assets["DRYCOIN"].alert_pending is True
    assert dry_observer.state.assets["DRYCOIN"].alert_emitted_at is None
    assert await dry_observer.flush_pending_alerts(observed_at=_ts(2)) == []

    await dry_observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("GONECOIN/USD", "GONECOIN", "USD", "delisted"),),
            observed_at=_ts(3),
            reconnect_epoch=1,
        )
    )

    async def failing_publisher(_topic: str, _page: KrakenSpotNewListingPage) -> None:
        raise RuntimeError("bus unavailable")

    failing_observer = KrakenSpotListingObserver(
        state_store=store,
        alert_publisher=failing_publisher,
    )
    assert failing_observer.state.assets["DRYCOIN"].alert_pending is True
    assert await failing_observer.flush_pending_alerts(observed_at=_ts(4)) == []
    assert failing_observer.state.assets["DRYCOIN"].alert_pending is True
    assert failing_observer.state.assets["DRYCOIN"].alert_emitted_at is None

    published: list[tuple[str, KrakenSpotNewListingPage]] = []

    async def healthy_publisher(topic: str, page: KrakenSpotNewListingPage) -> None:
        published.append((topic, page))

    live_observer = KrakenSpotListingObserver(
        state_store=store,
        alert_publisher=healthy_publisher,
    )
    flushed = await live_observer.flush_pending_alerts(observed_at=_ts(5))
    assert [e.canonical_base for e in flushed] == ["DRYCOIN"]
    assert flushed[0].alert_emitted is True
    assert len(published) == 1
    assert published[0][1].canonical_base == "DRYCOIN"
    assert live_observer.state.assets["DRYCOIN"].alert_pending is False
    assert live_observer.state.assets["DRYCOIN"].alert_emitted_at == _ts(5)
    assert await live_observer.flush_pending_alerts(observed_at=_ts(6)) == []


@pytest.mark.asyncio
async def test_recovery_wave_cap_counts_known_post_only_assets_becoming_online(
    tmp_path: Path,
) -> None:
    """Count previously observed ``post_only`` assets becoming online toward recovery wave cap.

    Given: A seeded observer that already recorded two non-baseline assets in
        ``post_only`` status and configures ``max_recovery_new_assets_before_wave_suppression=1``.
    When: A reconnect snapshot transitions both ``post_only`` assets to ``online``
        simultaneously, and separately transitions one ``post_only`` asset with
        scoped catalog verification.
    Then: The two-asset wave is suppressed with zero alerts, while the single
        scoped-catalog-verified ``post_only``-to-``online`` transition emits one alert.
    """
    published: list[tuple[str, KrakenSpotNewListingPage]] = []

    async def capture_alert(topic: str, page: KrakenSpotNewListingPage) -> None:
        published.append((topic, page))

    observer = KrakenSpotListingObserver(
        state_store=KrakenSpotListingStateStore(tmp_path / "wave_post_only.json"),
        alert_publisher=capture_alert,
        config=ObserverConfig(max_recovery_new_assets_before_wave_suppression=1),
    )
    await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(_pair("BTC/USD", "BTC", "USD", "online"),),
            observed_at=_ts(0),
            reconnect_epoch=1,
        )
    )
    await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(
                _pair("PRE1/USD", "PRE1", "USD", "post_only"),
                _pair("PRE2/USD", "PRE2", "USD", "post_only"),
            ),
            observed_at=_ts(1),
            reconnect_epoch=1,
        )
    )
    wave = await observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(
                _pair("BTC/USD", "BTC", "USD", "online"),
                _pair("PRE1/USD", "PRE1", "USD", "online"),
                _pair("PRE2/USD", "PRE2", "USD", "online"),
            ),
            observed_at=_ts(2),
            reconnect_epoch=2,
        )
    )
    assert any("suppressed alert wave" in e.detail for e in wave)
    assert published == []

    fetcher = _StubCatalogFetcher(pairs=(_pair("PRE3/USD", "PRE3", "USD", "online"),))
    scoped_observer = KrakenSpotListingObserver(
        state_store=KrakenSpotListingStateStore(tmp_path / "single_post_only.json"),
        alert_publisher=capture_alert,
        catalog_fetcher=fetcher,
        config=ObserverConfig(max_recovery_new_assets_before_wave_suppression=1),
    )
    await scoped_observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(_pair("BTC/USD", "BTC", "USD", "online"),),
            observed_at=_ts(0),
            reconnect_epoch=1,
        )
    )
    await scoped_observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("PRE3/USD", "PRE3", "USD", "post_only"),),
            observed_at=_ts(1),
            reconnect_epoch=1,
        )
    )
    await scoped_observer.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(
                KrakenInstrumentAssetRecord(asset_id="XBTALIAS", altname="BTC", aclass="currency"),
            ),
            pairs=(
                _pair("BTC/USD", "BTC", "USD", "online"),
                _pair("XBTALIAS/USD", "XBTALIAS", "USD", "online"),
                _pair("PRE3/USD", "PRE3", "USD", "online"),
            ),
            observed_at=_ts(2),
            reconnect_epoch=2,
        )
    )
    assert fetcher.calls == [(("PRE3/USD",), ("PRE3",))]
    assert [page.canonical_base for _, page in published] == ["PRE3"]


@pytest.mark.asyncio
async def test_warm_start_resets_overflow_bookkeeping_and_waits_for_snapshot(
    tmp_path: Path,
) -> None:
    """Reset overflow counters across warm restarts and await a fresh snapshot.

    Given: A persisted observer state saved after ``overflow_count_before=3`` at
        ``reconnect_epoch=1``.
    When: A restarted observer starts a fresh stream epoch at ``reconnect_epoch=1``
        and ``overflow_count_before=0``, receives repeated updates before the recovery
        snapshot, reconciles the snapshot, and then sees ``overflow_count_before=1``.
    Then: Warm-start updates defer alerts and REST until snapshot recovery resets ``last_overflow_count`` to ``0``,
        and the subsequent ``overflow_count_before=1`` frame triggers recovery mode.
    """
    store = KrakenSpotListingStateStore(tmp_path / "warm_state.json")
    published: list[tuple[str, KrakenSpotNewListingPage]] = []

    async def capture_alert(topic: str, page: KrakenSpotNewListingPage) -> None:
        published.append((topic, page))

    initial = KrakenSpotListingObserver(state_store=store, alert_publisher=capture_alert)
    await initial.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(_pair("BTC/USD", "BTC", "USD", "online"),),
            observed_at=_ts(0),
            reconnect_epoch=1,
            overflow_count_before=0,
        )
    )
    await initial.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(_pair("BTC/USD", "BTC", "USD", "online"),),
            observed_at=_ts(1),
            reconnect_epoch=1,
            overflow_count_before=3,
        )
    )
    assert initial.state.last_overflow_count == 3

    fetcher = _StubCatalogFetcher(pairs=(_pair("WARM/USD", "WARM", "USD", "online"),))
    restarted = KrakenSpotListingObserver(
        state_store=store,
        alert_publisher=capture_alert,
        catalog_fetcher=fetcher,
    )
    for minute in (2, 3, 4):
        deferred = await restarted.process_frame(
            KrakenInstrumentFrame(
                frame_type="update",
                assets=(),
                pairs=(_pair("WARM/USD", "WARM", "USD", "online"),),
                observed_at=_ts(minute),
                reconnect_epoch=1,
                overflow_count_before=0,
            )
        )
        assert [e.kind for e in deferred] == [ListingEventKind.RECOVERY_RECONCILED]
    assert fetcher.calls == []
    assert restarted.state.last_overflow_count == 0
    assert published == []

    await restarted.process_frame(
        KrakenInstrumentFrame(
            frame_type="snapshot",
            assets=(),
            pairs=(_pair("BTC/USD", "BTC", "USD", "online"),),
            observed_at=_ts(5),
            reconnect_epoch=1,
            overflow_count_before=0,
        )
    )
    assert restarted.state.awaiting_recovery_snapshot is False
    assert restarted.state.last_overflow_count == 0

    after_overflow = await restarted.process_frame(
        KrakenInstrumentFrame(
            frame_type="update",
            assets=(),
            pairs=(_pair("POSTOV/USD", "POSTOV", "USD", "online"),),
            observed_at=_ts(6),
            reconnect_epoch=1,
            overflow_count_before=1,
        )
    )
    assert [e.kind for e in after_overflow] == [ListingEventKind.RECOVERY_RECONCILED]
    assert restarted.state.awaiting_recovery_snapshot is True
    assert published == []
