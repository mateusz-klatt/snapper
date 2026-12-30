"""Kraken Spot crypto listing observer with persisted state and informational alerts.

Consumes intact Kraken WS v2 ``instrument`` envelopes (``snapshot`` and
``update`` frames) without running full forced static symbol imports or touching
any order/execution path. Persists baseline and per-asset lifecycle state
atomically to disk, reconciles reconnects, queue overflows, and missing
snapshots via a scoped catalog check, distinguishes new crypto Spot base assets
from quote additions, renames, status transitions, and relistings, records
point-in-time circulating market cap only on an unambiguous asset match, and
emits one informational notice per canonical base asset.
"""

import contextlib
import json
import math
import os
import tempfile
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Final
from uuid import uuid7

from loguru import logger

from snapper.application.notify.rules.kraken_spot_listing import KRAKEN_SPOT_NEW_LISTING_TOPIC
from snapper.application.notify.rules.kraken_spot_listing import KrakenSpotNewListingPage
from snapper.application.notify.rules.kraken_spot_listing import ListingCohort
from snapper.application.notify.rules.kraken_spot_listing import kraken_spot_listing_dedup_key
from snapper.application.updaters.symbols.kraken_spot_listing_study import MarketCapEvidence
from snapper.application.updaters.symbols.kraken_spot_listing_study import classify_study_cohort
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.infrastructure.exchanges.kraken_instrument_feed import KrakenInstrumentAssetRecord
from snapper.infrastructure.exchanges.kraken_instrument_feed import KrakenInstrumentFrame
from snapper.infrastructure.exchanges.kraken_instrument_feed import KrakenInstrumentPairRecord
from snapper.infrastructure.exchanges.kraken_instrument_feed import ScopedKrakenCatalogFetcher

_STATE_SCHEMA_VERSION: Final[int] = 1
_TRADABLE_STATUSES: Final[frozenset[str]] = frozenset({"online"})
_DELISTED_STATUSES: Final[frozenset[str]] = frozenset({"delisted"})
_FUTURES_PREFIXES: Final[tuple[str, ...]] = ("PF_", "PI_", "FI_", "FF_")
_NON_SPOT_SUFFIXES: Final[tuple[str, ...]] = (":BTNL", ".EQ", ".S")

_FIAT_ASSET_CODES: Final[frozenset[str]] = frozenset(
    {
        "USD",
        "EUR",
        "GBP",
        "JPY",
        "CAD",
        "AUD",
        "CHF",
        "ZUSD",
        "ZEUR",
        "ZGBP",
        "ZJPY",
        "ZCAD",
        "ZAUD",
    }
)
"""Kraken fiat currency codes excluded as crypto bases (``ZCHF`` is Frankencoin crypto)."""

_KRAKEN_LEGACY_BASE_ALIASES: Final[dict[str, str]] = {
    "XBT": "BTC",
    "XXBT": "BTC",
    "XDG": "DOGE",
    "XXDG": "DOGE",
    "XETH": "ETH",
    "XXRP": "XRP",
    "XLTC": "LTC",
    "XXLM": "XLM",
    "XETC": "ETC",
    "XREP": "REP",
    "XMLN": "MLN",
    "XZEC": "ZEC",
    "XXMR": "XMR",
}


class ListingEventKind(Enum):
    """Explicit classification of every observation processed by the observer."""

    BASELINE_SEEDED = "baseline_seeded"
    OBSERVED_NOT_TRADABLE = "observed_not_tradable"
    NEW_BASE_ASSET = "new_base_asset"
    NEW_QUOTE_PAIR = "new_quote_pair"
    STATUS_CHANGE = "status_change"
    DELISTED = "delisted"
    RELISTING = "relisting"
    SYMBOL_RENAME = "symbol_rename"
    RECOVERY_RECONCILED = "recovery_reconciled"
    NON_CRYPTO_SPOT_IGNORED = "non_crypto_spot_ignored"


@dataclass(frozen=True, slots=True)
class MarketCapQuote:
    """Candidate point-in-time circulating market-cap quote from an external catalog."""

    symbol: str
    circulating_market_cap_usd: float | None
    observed_at: datetime | None
    source: str | None
    asset_name: str | None = None
    is_circulating_market_cap: bool = True
    is_price_or_turnover_proxy: bool = False


@dataclass(frozen=True, slots=True)
class ObserverConfig:
    """Tuning bounds for listing recovery, market-cap freshness, and cohorting."""

    low_cap_threshold_usd: float = 100_000_000.0
    max_recovery_new_assets_before_wave_suppression: int = 3
    max_market_cap_age_seconds: float = 86_400.0
    max_market_cap_future_skew_seconds: float = 0.0
    rename_pairs: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True, slots=True)
class _PairUpdateContext:
    """Shared context threaded across per-pair state transitions."""

    asset_meta: KrakenInstrumentAssetRecord | None
    status: str
    observed_at: datetime
    allow_new_alert: bool


@dataclass(slots=True)
class PairObservationState:
    """Persisted state of one observed Kraken Spot crypto pair."""

    symbol: str
    exchange_base: str
    quote: str
    status: str
    first_observed_at: datetime
    last_seen_at: datetime
    first_tradable_at: datetime | None = None
    feed_subscribed_at: datetime | None = None
    first_trade_at: datetime | None = None
    delisted_at: datetime | None = None


@dataclass(slots=True)
class AssetListingState:
    """Persisted lifecycle state for one canonical Kraken Spot crypto base asset."""

    canonical_base: str
    exchange_bases: set[str]
    aliases: set[str]
    first_observed_at: datetime
    last_seen_at: datetime
    first_tradable_at: datetime | None = None
    feed_subscribed_at: datetime | None = None
    first_trade_at: datetime | None = None
    delisted_at: datetime | None = None
    relisted_at: datetime | None = None
    relist_count: int = 0
    was_in_baseline: bool = False
    was_ever_tradable: bool = False
    alert_pending: bool = False
    awaiting_catalog_confirmation: bool = False
    alert_emitted_at: datetime | None = None
    alert_dedup_key: str | None = None
    market_cap: MarketCapEvidence = field(default_factory=MarketCapEvidence)
    pairs: dict[str, PairObservationState] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ListingObservationEvent:
    """Structured record returned for every classified listing transition."""

    kind: ListingEventKind
    canonical_base: str
    pair: str | None
    observed_at: datetime
    detail: str
    alert_emitted: bool = False


@dataclass(slots=True)
class ListingObserverState:
    """Durable baseline and per-asset registry maintained across restarts."""

    schema_version: int = _STATE_SCHEMA_VERSION
    baseline_established: bool = False
    baseline_established_at: datetime | None = None
    last_reconnect_epoch: int | None = None
    last_overflow_count: int = 0
    awaiting_recovery_snapshot: bool = False
    assets: dict[str, AssetListingState] = field(default_factory=dict)
    alias_to_canonical: dict[str, str] = field(default_factory=dict)


AlertPublisher = Callable[[str, KrakenSpotNewListingPage], Awaitable[None]]
MarketCapLookup = Callable[[str, datetime], Awaitable[Sequence[MarketCapQuote]]]


def normalize_kraken_spot_asset(code: str) -> str:
    """Normalize a Kraken Spot asset identifier into its canonical uppercase ticker.

    Args:
        code: Venue or canonical asset identifier.

    Returns:
        Canonical uppercase ticker with Kraken legacy prefixes resolved.
    """
    cleaned = code.strip().upper()
    return _KRAKEN_LEGACY_BASE_ALIASES.get(cleaned, cleaned)


def is_crypto_spot_pair(
    pair: KrakenInstrumentPairRecord,
    asset_index: Mapping[str, KrakenInstrumentAssetRecord],
) -> bool:
    """Return True only when ``pair`` is a Kraken crypto Spot instrument.

    Excludes tokenized equities/xStocks, Bitnomial relays, Kraken Futures
    contracts, and pure fiat-to-fiat FX pairs while retaining crypto assets such
    as ``ZCHF`` (Frankencoin).

    Args:
        pair: Decoded Kraken instrument pair record.
        asset_index: Mapping of uppercase asset IDs/altnames to asset metadata.

    Returns:
        True when the pair is a crypto Spot pair; False otherwise.
    """
    symbol_upper = pair.symbol.strip().upper()
    if symbol_upper.startswith(_FUTURES_PREFIXES) or symbol_upper.endswith(_NON_SPOT_SUFFIXES):
        return False
    if pair.aclass_base and pair.aclass_base.strip().lower() != "currency":
        return False
    if pair.aclass_quote and pair.aclass_quote.strip().lower() != "currency":
        return False
    base_upper = pair.base.strip().upper()
    if base_upper in _FIAT_ASSET_CODES:
        return False
    asset_meta = asset_index.get(base_upper)
    if asset_meta is not None and asset_meta.aclass:
        if asset_meta.aclass.strip().lower() != "currency":
            return False
    return "/" in symbol_upper


def _is_valid_market_cap_quote(
    quote: MarketCapQuote,
    *,
    reference_at: datetime,
    config: ObserverConfig,
) -> bool:
    """Validate that a candidate quote carries genuine, fresh circulating market cap."""
    if not quote.is_circulating_market_cap or quote.is_price_or_turnover_proxy:
        return False
    cap = quote.circulating_market_cap_usd
    if cap is None or not math.isfinite(cap) or cap <= 0.0:
        return False
    if quote.observed_at is None or quote.observed_at.tzinfo is None:
        return False
    if not quote.source or not quote.source.strip():
        return False
    age = (reference_at - quote.observed_at).total_seconds()
    if age > config.max_market_cap_age_seconds:
        return False
    return age >= -config.max_market_cap_future_skew_seconds


def resolve_unambiguous_market_cap(
    canonical_base: str,
    quotes: Sequence[MarketCapQuote],
    *,
    reference_at: datetime,
    config: ObserverConfig | None = None,
) -> MarketCapEvidence:
    """Resolve point-in-time circulating market cap only on an unambiguous match.

    Args:
        canonical_base: Canonical crypto base asset ticker.
        quotes: Candidate quotes returned by a metadata source.
        reference_at: Listing tradable timestamp used to check quote freshness.
        config: Freshness bounds; defaults to :class:`ObserverConfig`.

    Returns:
        :class:`MarketCapEvidence` with ``status="matched"`` only when exactly
        one valid circulating market-cap candidate matches ``canonical_base``.
        Ambiguous multi-matches return ``status="ambiguous"`` with ``None``
        value; missing, stale, or proxy-only inputs return ``status="unknown"``.
    """
    bounds = config if config is not None else ObserverConfig()
    target = normalize_kraken_spot_asset(canonical_base)
    symbol_matches = [
        quote
        for quote in quotes
        if normalize_kraken_spot_asset(quote.symbol) == target
        and _is_valid_market_cap_quote(quote, reference_at=reference_at, config=bounds)
    ]
    if not symbol_matches:
        return MarketCapEvidence(status="unknown")
    if len(symbol_matches) > 1:
        return MarketCapEvidence(status="ambiguous")
    matched = symbol_matches[0]
    assert matched.observed_at is not None
    assert matched.source is not None
    return MarketCapEvidence(
        status="matched",
        circulating_market_cap_usd=matched.circulating_market_cap_usd,
        observed_at=matched.observed_at.astimezone(UTC),
        source=matched.source.strip(),
    )


def _iso_or_none(value: datetime | None) -> str | None:
    """Serialize an optional datetime to ISO-8601 UTC."""
    return value.astimezone(UTC).isoformat() if value is not None else None


def _parse_dt(value: object) -> datetime | None:
    """Parse an optional ISO-8601 timestamp string into a UTC datetime."""
    if not isinstance(value, str) or not value:
        return None
    parsed = datetime.fromisoformat(value)
    return parsed.astimezone(UTC) if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _pair_to_dict(pair: PairObservationState) -> JsonObject:
    """Serialize one :class:`PairObservationState` to JSON."""
    return {
        "symbol": pair.symbol,
        "exchange_base": pair.exchange_base,
        "quote": pair.quote,
        "status": pair.status,
        "first_observed_at": pair.first_observed_at.astimezone(UTC).isoformat(),
        "last_seen_at": pair.last_seen_at.astimezone(UTC).isoformat(),
        "first_tradable_at": _iso_or_none(pair.first_tradable_at),
        "feed_subscribed_at": _iso_or_none(pair.feed_subscribed_at),
        "first_trade_at": _iso_or_none(pair.first_trade_at),
        "delisted_at": _iso_or_none(pair.delisted_at),
    }


def _pair_from_dict(raw: Mapping[str, object]) -> PairObservationState:
    """Deserialize one :class:`PairObservationState` from persisted JSON."""
    first_obs = _parse_dt(raw["first_observed_at"])
    last_seen = _parse_dt(raw["last_seen_at"])
    assert first_obs is not None and last_seen is not None
    return PairObservationState(
        symbol=str(raw["symbol"]),
        exchange_base=str(raw["exchange_base"]),
        quote=str(raw["quote"]),
        status=str(raw["status"]),
        first_observed_at=first_obs,
        last_seen_at=last_seen,
        first_tradable_at=_parse_dt(raw.get("first_tradable_at")),
        feed_subscribed_at=_parse_dt(raw.get("feed_subscribed_at")),
        first_trade_at=_parse_dt(raw.get("first_trade_at")),
        delisted_at=_parse_dt(raw.get("delisted_at")),
    )


def _asset_to_dict(asset: AssetListingState) -> JsonObject:
    """Serialize one :class:`AssetListingState` to JSON."""
    exchange_bases: list[JsonValue] = [*sorted(asset.exchange_bases)]
    aliases: list[JsonValue] = [*sorted(asset.aliases)]
    return {
        "canonical_base": asset.canonical_base,
        "exchange_bases": exchange_bases,
        "aliases": aliases,
        "first_observed_at": asset.first_observed_at.astimezone(UTC).isoformat(),
        "last_seen_at": asset.last_seen_at.astimezone(UTC).isoformat(),
        "first_tradable_at": _iso_or_none(asset.first_tradable_at),
        "feed_subscribed_at": _iso_or_none(asset.feed_subscribed_at),
        "first_trade_at": _iso_or_none(asset.first_trade_at),
        "delisted_at": _iso_or_none(asset.delisted_at),
        "relisted_at": _iso_or_none(asset.relisted_at),
        "relist_count": asset.relist_count,
        "was_in_baseline": asset.was_in_baseline,
        "was_ever_tradable": asset.was_ever_tradable,
        "alert_pending": asset.alert_pending,
        "awaiting_catalog_confirmation": asset.awaiting_catalog_confirmation,
        "alert_emitted_at": _iso_or_none(asset.alert_emitted_at),
        "alert_dedup_key": asset.alert_dedup_key,
        "market_cap": {
            "status": asset.market_cap.status,
            "circulating_market_cap_usd": asset.market_cap.circulating_market_cap_usd,
            "observed_at": _iso_or_none(asset.market_cap.observed_at),
            "source": asset.market_cap.source,
        },
        "pairs": {sym: _pair_to_dict(st) for sym, st in sorted(asset.pairs.items())},
    }


def _asset_from_dict(raw: Mapping[str, object]) -> AssetListingState:
    """Deserialize one :class:`AssetListingState` from persisted JSON."""
    first_obs = _parse_dt(raw["first_observed_at"])
    last_seen = _parse_dt(raw["last_seen_at"])
    assert first_obs is not None and last_seen is not None
    raw_cap = raw.get("market_cap")
    cap = _market_cap_from_dict(raw_cap) if isinstance(raw_cap, Mapping) else MarketCapEvidence()
    raw_pairs = raw.get("pairs")
    pairs: dict[str, PairObservationState] = (
        {
            str(sym): _pair_from_dict(pair_raw)
            for sym, pair_raw in raw_pairs.items()
            if isinstance(pair_raw, Mapping)
        }
        if isinstance(raw_pairs, Mapping)
        else {}
    )
    raw_bases = raw.get("exchange_bases")
    raw_aliases = raw.get("aliases")
    relist_raw = raw.get("relist_count")
    relist_count = relist_raw if isinstance(relist_raw, int) else 0
    return AssetListingState(
        canonical_base=str(raw["canonical_base"]),
        exchange_bases={str(v) for v in raw_bases} if isinstance(raw_bases, list) else set(),
        aliases={str(v) for v in raw_aliases} if isinstance(raw_aliases, list) else set(),
        first_observed_at=first_obs,
        last_seen_at=last_seen,
        first_tradable_at=_parse_dt(raw.get("first_tradable_at")),
        feed_subscribed_at=_parse_dt(raw.get("feed_subscribed_at")),
        first_trade_at=_parse_dt(raw.get("first_trade_at")),
        delisted_at=_parse_dt(raw.get("delisted_at")),
        relisted_at=_parse_dt(raw.get("relisted_at")),
        relist_count=relist_count,
        was_in_baseline=bool(raw.get("was_in_baseline", False)),
        was_ever_tradable=bool(raw.get("was_ever_tradable", False)),
        alert_pending=bool(raw.get("alert_pending", False)),
        awaiting_catalog_confirmation=raw.get("awaiting_catalog_confirmation") is True,
        alert_emitted_at=_parse_dt(raw.get("alert_emitted_at")),
        alert_dedup_key=(
            str(raw["alert_dedup_key"]) if raw.get("alert_dedup_key") is not None else None
        ),
        market_cap=cap,
        pairs=pairs,
    )


def _market_cap_from_dict(raw: Mapping[str, object]) -> MarketCapEvidence:
    """Deserialize :class:`MarketCapEvidence` preserving strict status values."""
    status_raw = raw.get("status")
    if status_raw == "ambiguous":
        return MarketCapEvidence(status="ambiguous")
    if status_raw != "matched":
        return MarketCapEvidence(status="unknown")
    val_raw = raw.get("circulating_market_cap_usd")
    value = float(val_raw) if isinstance(val_raw, (int, float)) else None
    source_raw = raw.get("source")
    source = str(source_raw) if isinstance(source_raw, str) else None
    return MarketCapEvidence(
        status="matched",
        circulating_market_cap_usd=value,
        observed_at=_parse_dt(raw.get("observed_at")),
        source=source,
    )


class KrakenSpotListingStateStore:
    """Atomic JSON persistence for Kraken Spot listing baseline and per-asset state."""

    def __init__(self, path: Path) -> None:
        """Bind the store to ``path`` without creating directories until first save."""
        self._path = path

    @property
    def path(self) -> Path:
        """Return the configured state-file path.

        Returns:
            Filesystem path where observer state is stored.
        """
        return self._path

    def load(self) -> ListingObserverState:
        """Load persisted observer state or return a clean initial state when absent.

        Returns:
            Restored :class:`ListingObserverState` or a fresh empty state.
        """
        if not self._path.exists():
            return ListingObserverState()
        payload = json.loads(self._path.read_text(encoding="utf-8"))
        raw_assets = payload.get("assets", {})
        assets = {str(k): _asset_from_dict(v) for k, v in raw_assets.items()}
        raw_aliases = payload.get("alias_to_canonical", {})
        aliases = {str(k): str(v) for k, v in raw_aliases.items()}
        epoch_raw = payload.get("last_reconnect_epoch")
        return ListingObserverState(
            schema_version=int(payload.get("schema_version", _STATE_SCHEMA_VERSION)),
            baseline_established=bool(payload.get("baseline_established", False)),
            baseline_established_at=_parse_dt(payload.get("baseline_established_at")),
            last_reconnect_epoch=int(epoch_raw) if isinstance(epoch_raw, int) else None,
            last_overflow_count=int(payload.get("last_overflow_count", 0)),
            awaiting_recovery_snapshot=bool(payload.get("awaiting_recovery_snapshot", False)),
            assets=assets,
            alias_to_canonical=aliases,
        )

    def save(self, state: ListingObserverState) -> None:
        """Atomically persist ``state`` via temp-file write, fsync, and ``os.replace``.

        Args:
            state: Current observer baseline and per-asset state to persist.
        """
        self._path.parent.mkdir(parents=True, exist_ok=True)
        payload: JsonObject = {
            "schema_version": state.schema_version,
            "baseline_established": state.baseline_established,
            "baseline_established_at": _iso_or_none(state.baseline_established_at),
            "last_reconnect_epoch": state.last_reconnect_epoch,
            "last_overflow_count": state.last_overflow_count,
            "awaiting_recovery_snapshot": state.awaiting_recovery_snapshot,
            "assets": {k: _asset_to_dict(v) for k, v in sorted(state.assets.items())},
            "alias_to_canonical": dict(sorted(state.alias_to_canonical.items())),
        }
        serialized = json.dumps(payload, indent=2, sort_keys=True) + "\n"
        fd, temp_name = tempfile.mkstemp(
            prefix=f".{self._path.name}.",
            suffix=".tmp",
            dir=str(self._path.parent),
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                handle.write(serialized)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_name, self._path)
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(temp_name)
            raise


class KrakenSpotListingObserver:
    """Stateful observer for Kraken Spot crypto listings and informational alerts."""

    def __init__(
        self,
        *,
        state_store: KrakenSpotListingStateStore,
        alert_publisher: AlertPublisher | None = None,
        catalog_fetcher: ScopedKrakenCatalogFetcher | None = None,
        market_cap_lookup: MarketCapLookup | None = None,
        config: ObserverConfig | None = None,
    ) -> None:
        """Initialise the observer by loading persisted baseline and asset state."""
        self._store = state_store
        self._publisher = alert_publisher
        self._catalog_fetcher = catalog_fetcher
        self._market_cap_lookup = market_cap_lookup
        self._config = config if config is not None else ObserverConfig()
        self._session_id = str(uuid7())
        self._sequence_id = 0
        self._rename_map = {
            normalize_kraken_spot_asset(old): normalize_kraken_spot_asset(new)
            for old, new in self._config.rename_pairs
        }
        self._state = self._store.load()
        self._awaiting_first_process_frame = self._state.baseline_established
        self._sync_rename_aliases()

    @property
    def state(self) -> ListingObserverState:
        """Expose current in-memory observer state for inspection and reporting.

        Returns:
            Active :class:`ListingObserverState` instance.
        """
        return self._state

    def _sync_rename_aliases(self) -> None:
        """Index configured symbol renames onto existing canonical asset records."""
        for old_code, new_code in self._rename_map.items():
            if old_code in self._state.assets:
                self._state.alias_to_canonical[new_code] = old_code
                self._state.assets[old_code].aliases.add(new_code)
            elif new_code in self._state.assets:
                self._state.alias_to_canonical[old_code] = new_code
                self._state.assets[new_code].aliases.add(old_code)

    def _build_asset_index(
        self, assets: Sequence[KrakenInstrumentAssetRecord]
    ) -> dict[str, KrakenInstrumentAssetRecord]:
        """Index asset metadata by uppercase ``asset_id`` and ``altname``."""
        index: dict[str, KrakenInstrumentAssetRecord] = {}
        for asset in assets:
            index[asset.asset_id.strip().upper()] = asset
            if asset.altname:
                index[asset.altname.strip().upper()] = asset
        return index

    def _resolve_canonical_base(
        self,
        exchange_base: str,
        asset_meta: KrakenInstrumentAssetRecord | None,
    ) -> tuple[str, bool]:
        """Resolve canonical base asset and report whether it matched an alias/rename."""
        normalized = normalize_kraken_spot_asset(exchange_base)
        if normalized in self._state.assets:
            return normalized, False
        mapped = self._state.alias_to_canonical.get(normalized)
        if mapped is not None and mapped in self._state.assets:
            return mapped, True
        if asset_meta is not None and asset_meta.altname:
            alt_norm = normalize_kraken_spot_asset(asset_meta.altname)
            alt_target = self._state.alias_to_canonical.get(alt_norm, alt_norm)
            if alt_target in self._state.assets:
                self._state.alias_to_canonical[normalized] = alt_target
                return alt_target, True
        for old_code, new_code in self._rename_map.items():
            if normalized == new_code and old_code in self._state.assets:
                self._state.alias_to_canonical[normalized] = old_code
                return old_code, True
        return normalized, False

    def _detect_stream_discontinuity(self, frame: KrakenInstrumentFrame) -> bool:
        """Detect warm process restart, reconnect, or queue overflow since the last frame."""
        if self._awaiting_first_process_frame:
            self._awaiting_first_process_frame = False
            self._state.last_reconnect_epoch = frame.reconnect_epoch
            self._state.last_overflow_count = frame.overflow_count_before
            return True
        reconnected = (
            self._state.last_reconnect_epoch is not None
            and frame.reconnect_epoch != self._state.last_reconnect_epoch
        )
        overflowed = frame.overflow_count_before != self._state.last_overflow_count
        self._state.last_reconnect_epoch = frame.reconnect_epoch
        self._state.last_overflow_count = frame.overflow_count_before
        return reconnected or overflowed

    async def process_frame(
        self,
        frame: KrakenInstrumentFrame,
    ) -> list[ListingObservationEvent]:
        """Process one intact Kraken WS v2 instrument frame and persist updated state.

        Args:
            frame: Validated ``snapshot`` or ``update`` instrument envelope.

        Returns:
            Classified events produced for this frame.
        """
        discontinuity = self._detect_stream_discontinuity(frame)
        asset_index = self._build_asset_index(frame.assets)
        if frame.frame_type == "snapshot":
            events = await self._handle_snapshot(
                frame, asset_index=asset_index, from_discontinuity=discontinuity
            )
            self._store.save(self._state)
            return events
        events = await self._handle_update(
            frame, asset_index=asset_index, discontinuity=discontinuity
        )
        self._store.save(self._state)
        return events

    async def _handle_snapshot(
        self,
        frame: KrakenInstrumentFrame,
        *,
        asset_index: Mapping[str, KrakenInstrumentAssetRecord],
        from_discontinuity: bool,
    ) -> list[ListingObservationEvent]:
        """Seed cold baseline or reconcile a reconnect/recovery snapshot without alert waves."""
        if not self._state.baseline_established:
            return self._seed_baseline(frame, asset_index=asset_index)
        was_recovery = from_discontinuity or self._state.awaiting_recovery_snapshot
        self._state.awaiting_recovery_snapshot = False
        return await self._reconcile_snapshot(
            frame, asset_index=asset_index, is_recovery=was_recovery
        )

    def _seed_baseline(
        self,
        frame: KrakenInstrumentFrame,
        *,
        asset_index: Mapping[str, KrakenInstrumentAssetRecord],
    ) -> list[ListingObservationEvent]:
        """Record all crypto Spot assets from the first snapshot with zero alerts."""
        events: list[ListingObservationEvent] = []
        for pair in frame.pairs:
            if not is_crypto_spot_pair(pair, asset_index):
                events.append(
                    ListingObservationEvent(
                        kind=ListingEventKind.NON_CRYPTO_SPOT_IGNORED,
                        canonical_base=normalize_kraken_spot_asset(pair.base),
                        pair=pair.symbol,
                        observed_at=frame.observed_at,
                        detail="non-crypto or non-spot pair ignored during baseline",
                    )
                )
                continue
            asset_meta = asset_index.get(pair.base.strip().upper())
            canonical = normalize_kraken_spot_asset(pair.base)
            self._record_baseline_pair(canonical, pair, asset_meta, frame.observed_at)
        self._state.baseline_established = True
        self._state.baseline_established_at = frame.observed_at
        self._state.awaiting_recovery_snapshot = False
        self._sync_rename_aliases()
        events.append(
            ListingObservationEvent(
                kind=ListingEventKind.BASELINE_SEEDED,
                canonical_base="*",
                pair=None,
                observed_at=frame.observed_at,
                detail=f"seeded {len(self._state.assets)} crypto Spot base assets",
            )
        )
        return events

    def _record_baseline_pair(
        self,
        canonical: str,
        pair: KrakenInstrumentPairRecord,
        asset_meta: KrakenInstrumentAssetRecord | None,
        observed_at: datetime,
    ) -> None:
        """Upsert one pair into persisted baseline state without emitting alerts."""
        status = (pair.status or "unknown").strip().lower()
        is_tradable = status in _TRADABLE_STATUSES
        is_delisted = status in _DELISTED_STATUSES
        asset = self._state.assets.get(canonical)
        if asset is None:
            asset = AssetListingState(
                canonical_base=canonical,
                exchange_bases={pair.base},
                aliases=self._initial_aliases(canonical, pair.base, asset_meta),
                first_observed_at=observed_at,
                last_seen_at=observed_at,
                first_tradable_at=observed_at if is_tradable else None,
                delisted_at=observed_at if is_delisted else None,
                was_in_baseline=True,
                was_ever_tradable=is_tradable,
            )
            self._state.assets[canonical] = asset
        else:
            asset.exchange_bases.add(pair.base)
            asset.aliases |= self._initial_aliases(canonical, pair.base, asset_meta)
            asset.last_seen_at = observed_at
            if is_tradable and asset.first_tradable_at is None:
                asset.first_tradable_at = observed_at
                asset.was_ever_tradable = True
        for alias in asset.aliases:
            self._state.alias_to_canonical[alias] = canonical
        asset.pairs[pair.symbol] = PairObservationState(
            symbol=pair.symbol,
            exchange_base=pair.base,
            quote=pair.quote,
            status=status,
            first_observed_at=observed_at,
            last_seen_at=observed_at,
            first_tradable_at=observed_at if is_tradable else None,
            delisted_at=observed_at if is_delisted else None,
        )

    def _initial_aliases(
        self,
        canonical: str,
        exchange_base: str,
        asset_meta: KrakenInstrumentAssetRecord | None,
    ) -> set[str]:
        """Collect normalized alias identifiers for one base asset."""
        aliases = {canonical, normalize_kraken_spot_asset(exchange_base), exchange_base.upper()}
        if asset_meta is not None and asset_meta.altname:
            aliases.add(normalize_kraken_spot_asset(asset_meta.altname))
            aliases.add(asset_meta.altname.strip().upper())
        return aliases

    async def _reconcile_snapshot(
        self,
        frame: KrakenInstrumentFrame,
        *,
        asset_index: Mapping[str, KrakenInstrumentAssetRecord],
        is_recovery: bool,
    ) -> list[ListingObservationEvent]:
        """Reconcile a subsequent snapshot with wave suppression and scoped catalog verification."""
        crypto_pairs = [p for p in frame.pairs if is_crypto_spot_pair(p, asset_index)]
        events: list[ListingObservationEvent] = []
        seen_pair_symbols = {p.symbol for p in frame.pairs}
        alertable_bases = self._collect_alertable_tradable_bases(crypto_pairs, asset_index)
        suppress_wave = (
            len(alertable_bases) > self._config.max_recovery_new_assets_before_wave_suppression
        )
        deferred = (
            await self._defer_unconfirmed_candidates(alertable_bases)
            if not suppress_wave
            else set()
        )
        for pair in crypto_pairs:
            events.extend(
                await self._process_recovery_pair(
                    pair,
                    frame=frame,
                    asset_index=asset_index,
                    deferred=deferred,
                    suppress_wave=suppress_wave,
                )
            )
        events.extend(
            await self._detect_snapshot_removals(seen_pair_symbols, observed_at=frame.observed_at)
        )
        if is_recovery or suppress_wave:
            events.append(
                ListingObservationEvent(
                    kind=ListingEventKind.RECOVERY_RECONCILED,
                    canonical_base="*",
                    pair=None,
                    observed_at=frame.observed_at,
                    detail=(
                        "suppressed alert wave during snapshot recovery"
                        if suppress_wave
                        else "reconciled snapshot after stream discontinuity"
                    ),
                )
            )
        return events

    def _collect_alertable_tradable_bases(
        self,
        crypto_pairs: Sequence[KrakenInstrumentPairRecord],
        asset_index: Mapping[str, KrakenInstrumentAssetRecord],
    ) -> dict[str, list[KrakenInstrumentPairRecord]]:
        """Group pairs for brand-new or first-tradable non-baseline assets during recovery."""
        candidates: dict[str, list[KrakenInstrumentPairRecord]] = {}
        for pair in crypto_pairs:
            if (pair.status or "").strip().lower() not in _TRADABLE_STATUSES:
                continue
            canonical, is_alias = self._resolve_canonical_base(
                pair.base, asset_index.get(pair.base.strip().upper())
            )
            if is_alias:
                continue
            existing = self._state.assets.get(canonical)
            if existing is not None and (
                existing.was_in_baseline
                or (existing.was_ever_tradable and not existing.awaiting_catalog_confirmation)
                or existing.alert_emitted_at is not None
            ):
                continue
            candidates.setdefault(canonical, []).append(pair)
        return candidates

    async def _defer_unconfirmed_candidates(
        self, candidates: Mapping[str, Sequence[KrakenInstrumentPairRecord]]
    ) -> set[str]:
        """Keep candidate bases eligible until a scoped read confirms tradability."""
        if not candidates or self._catalog_fetcher is None:
            return set(candidates)
        verified = await self._verify_candidates_via_scoped_catalog(candidates)
        if verified is None:
            return set(candidates)
        return {
            base
            for base, pairs in candidates.items()
            if verified.isdisjoint(pair.symbol for pair in pairs)
        }

    async def _verify_candidates_via_scoped_catalog(
        self,
        candidates: Mapping[str, Sequence[KrakenInstrumentPairRecord]],
    ) -> set[str] | None:
        """Query only candidate pairs/assets via existing routed REST catalog recovery."""
        assert self._catalog_fetcher is not None
        queried_pairs = sorted({p.symbol for pairs in candidates.values() for p in pairs})
        queried_assets = sorted({p.base for pairs in candidates.values() for p in pairs})
        try:
            scoped = await self._catalog_fetcher.fetch_scoped_catalog(
                pairs=queried_pairs,
                assets=queried_assets,
            )
        except Exception as exc:
            logger.warning("Scoped Kraken catalog recovery failed ({err})", err=type(exc).__name__)
            return None
        scoped_asset_index = self._build_asset_index(scoped.assets)
        verified: set[str] = set()
        for pair in scoped.pairs:
            if (
                is_crypto_spot_pair(pair, scoped_asset_index)
                and (pair.status or "").strip().lower() in _TRADABLE_STATUSES
            ):
                verified.add(pair.symbol)
        return verified

    async def _detect_snapshot_removals(
        self,
        seen_pair_symbols: set[str],
        *,
        observed_at: datetime,
    ) -> list[ListingObservationEvent]:
        """Mark known assets delisted when all their pairs disappear from a full snapshot."""
        events: list[ListingObservationEvent] = []
        missing_pairs_by_asset: dict[str, list[str]] = {}
        for canonical, asset in self._state.assets.items():
            if not asset.pairs or asset.delisted_at is not None:
                continue
            still_present = [sym for sym in asset.pairs if sym in seen_pair_symbols]
            if not still_present:
                missing_pairs_by_asset[canonical] = sorted(asset.pairs)
        if not missing_pairs_by_asset:
            return events
        confirmed_active = await self._confirm_active_pairs(missing_pairs_by_asset)
        if confirmed_active is None:
            return events
        for canonical, symbols in missing_pairs_by_asset.items():
            if any(sym in confirmed_active for sym in symbols):
                continue
            asset = self._state.assets[canonical]
            asset.delisted_at = observed_at
            for sym in symbols:
                asset.pairs[sym].status = "delisted"
                asset.pairs[sym].delisted_at = observed_at
            events.append(
                ListingObservationEvent(
                    kind=ListingEventKind.DELISTED,
                    canonical_base=canonical,
                    pair=symbols[0],
                    observed_at=observed_at,
                    detail="all crypto Spot pairs removed from snapshot",
                )
            )
        return events

    async def _confirm_active_pairs(self, missing: Mapping[str, list[str]]) -> set[str] | None:
        """Check apparent removals, preserving state on failed or unmatched REST replies."""
        if self._catalog_fetcher is None:
            return set()
        all_missing = {symbol for symbols in missing.values() for symbol in symbols}
        try:
            scoped = await self._catalog_fetcher.fetch_scoped_catalog(
                pairs=sorted(all_missing), assets=sorted(missing)
            )
        except Exception as exc:
            logger.warning(
                "Scoped delist confirmation failed ({err}); keeping assets active",
                err=type(exc).__name__,
            )
            return None
        if any(pair.symbol not in all_missing for pair in scoped.pairs):
            return None
        return {
            pair.symbol
            for pair in scoped.pairs
            if (pair.status or "").strip().lower() not in _DELISTED_STATUSES
        }

    async def _handle_update(
        self,
        frame: KrakenInstrumentFrame,
        *,
        asset_index: Mapping[str, KrakenInstrumentAssetRecord],
        discontinuity: bool,
    ) -> list[ListingObservationEvent]:
        """Handle incremental updates while suppressing alerts on missing snapshots or overflow."""
        if discontinuity:
            self._state.awaiting_recovery_snapshot = True
        if not self._state.baseline_established or self._state.awaiting_recovery_snapshot:
            return self._handle_unbaselined_update(frame)
        deferred = await self._retry_deferred_candidates(frame, asset_index)
        events: list[ListingObservationEvent] = []
        for pair in frame.pairs:
            if not is_crypto_spot_pair(pair, asset_index):
                events.append(
                    ListingObservationEvent(
                        kind=ListingEventKind.NON_CRYPTO_SPOT_IGNORED,
                        canonical_base=normalize_kraken_spot_asset(pair.base),
                        pair=pair.symbol,
                        observed_at=frame.observed_at,
                        detail="non-crypto or non-spot pair ignored on update",
                    )
                )
                continue
            events.extend(
                await self._process_recovery_pair(
                    pair, frame=frame, asset_index=asset_index, deferred=deferred
                )
            )
        return events

    async def _retry_deferred_candidates(
        self, frame: KrakenInstrumentFrame, asset_index: Mapping[str, KrakenInstrumentAssetRecord]
    ) -> set[str]:
        """Retry scoped confirmation when a deferred candidate appears in an update."""
        crypto_pairs = [pair for pair in frame.pairs if is_crypto_spot_pair(pair, asset_index)]
        candidates = {
            base: pairs
            for base, pairs in self._collect_alertable_tradable_bases(
                crypto_pairs, asset_index
            ).items()
            if base in self._state.assets and self._state.assets[base].awaiting_catalog_confirmation
        }
        return await self._defer_unconfirmed_candidates(candidates)

    async def _process_recovery_pair(
        self,
        pair: KrakenInstrumentPairRecord,
        *,
        frame: KrakenInstrumentFrame,
        asset_index: Mapping[str, KrakenInstrumentAssetRecord],
        deferred: set[str],
        suppress_wave: bool = False,
    ) -> list[ListingObservationEvent]:
        """Record original observation times even while a recovery alert is unconfirmed."""
        asset_meta = asset_index.get(pair.base.strip().upper())
        canonical, is_alias = self._resolve_canonical_base(pair.base, asset_meta)
        events = await self._process_crypto_pair(
            pair,
            asset_meta=asset_meta,
            observed_at=frame.observed_at,
            allow_new_alert=canonical not in deferred and not suppress_wave,
        )
        if is_alias or (pair.status or "").strip().lower() not in _TRADABLE_STATUSES:
            return events
        asset = self._state.assets[canonical]
        if canonical in deferred:
            asset.awaiting_catalog_confirmation = True
        elif asset.awaiting_catalog_confirmation:
            asset.awaiting_catalog_confirmation = False
            emitted = await self._maybe_emit_listing_alert(
                asset,
                exchange_base=pair.base,
                observed_at=frame.observed_at,
                allow_emit=not suppress_wave,
            )
            events.append(
                ListingObservationEvent(
                    kind=ListingEventKind.RECOVERY_RECONCILED,
                    canonical_base=canonical,
                    pair=pair.symbol,
                    observed_at=frame.observed_at,
                    detail="resolved deferred listing alert eligibility",
                    alert_emitted=emitted,
                )
            )
        return events

    def _handle_unbaselined_update(
        self, frame: KrakenInstrumentFrame
    ) -> list[ListingObservationEvent]:
        """Defer all changes until the isolated stream supplies a complete snapshot."""
        self._state.awaiting_recovery_snapshot = True
        return [
            ListingObservationEvent(
                kind=ListingEventKind.RECOVERY_RECONCILED,
                canonical_base="*",
                pair=None,
                observed_at=frame.observed_at,
                detail="update received without active snapshot baseline; awaiting recovery snapshot",
            )
        ]

    async def _process_crypto_pair(
        self,
        pair: KrakenInstrumentPairRecord,
        *,
        asset_meta: KrakenInstrumentAssetRecord | None,
        observed_at: datetime,
        allow_new_alert: bool,
    ) -> list[ListingObservationEvent]:
        """Classify and record one crypto Spot pair update against persisted asset state."""
        canonical, matched_alias = self._resolve_canonical_base(pair.base, asset_meta)
        status = (pair.status or "unknown").strip().lower()
        ctx = _PairUpdateContext(
            asset_meta=asset_meta,
            status=status,
            observed_at=observed_at,
            allow_new_alert=allow_new_alert,
        )
        existing = self._state.assets.get(canonical)
        if existing is None:
            return await self._register_new_base_asset(canonical, pair, ctx)
        if matched_alias:
            return self._record_symbol_rename(existing, pair, ctx)
        return await self._update_existing_asset(existing, pair, ctx)

    async def _register_new_base_asset(
        self,
        canonical: str,
        pair: KrakenInstrumentPairRecord,
        ctx: _PairUpdateContext,
    ) -> list[ListingObservationEvent]:
        """Create state for a genuinely unseen crypto Spot base asset."""
        is_tradable = ctx.status in _TRADABLE_STATUSES
        aliases = self._initial_aliases(canonical, pair.base, ctx.asset_meta)
        asset = AssetListingState(
            canonical_base=canonical,
            exchange_bases={pair.base},
            aliases=aliases,
            first_observed_at=ctx.observed_at,
            last_seen_at=ctx.observed_at,
            first_tradable_at=ctx.observed_at if is_tradable else None,
            was_in_baseline=False,
            was_ever_tradable=is_tradable,
            pairs={
                pair.symbol: PairObservationState(
                    symbol=pair.symbol,
                    exchange_base=pair.base,
                    quote=pair.quote,
                    status=ctx.status,
                    first_observed_at=ctx.observed_at,
                    last_seen_at=ctx.observed_at,
                    first_tradable_at=ctx.observed_at if is_tradable else None,
                )
            },
        )
        self._state.assets[canonical] = asset
        for alias in aliases:
            self._state.alias_to_canonical[alias] = canonical
        if not is_tradable:
            return [
                ListingObservationEvent(
                    kind=ListingEventKind.OBSERVED_NOT_TRADABLE,
                    canonical_base=canonical,
                    pair=pair.symbol,
                    observed_at=ctx.observed_at,
                    detail=f"new base asset observed with non-tradable status={ctx.status}",
                )
            ]
        emitted = await self._maybe_emit_listing_alert(
            asset,
            exchange_base=pair.base,
            observed_at=ctx.observed_at,
            allow_emit=ctx.allow_new_alert,
        )
        return [
            ListingObservationEvent(
                kind=ListingEventKind.NEW_BASE_ASSET,
                canonical_base=canonical,
                pair=pair.symbol,
                observed_at=ctx.observed_at,
                detail="newly tradable crypto Spot base asset",
                alert_emitted=emitted,
            )
        ]

    def _record_symbol_rename(
        self,
        asset: AssetListingState,
        pair: KrakenInstrumentPairRecord,
        ctx: _PairUpdateContext,
    ) -> list[ListingObservationEvent]:
        """Merge a renamed ticker into its existing canonical asset without alerting."""
        asset.exchange_bases.add(pair.base)
        asset.aliases |= self._initial_aliases(asset.canonical_base, pair.base, ctx.asset_meta)
        for alias in asset.aliases:
            self._state.alias_to_canonical[alias] = asset.canonical_base
        asset.last_seen_at = ctx.observed_at
        asset.pairs[pair.symbol] = PairObservationState(
            symbol=pair.symbol,
            exchange_base=pair.base,
            quote=pair.quote,
            status=ctx.status,
            first_observed_at=ctx.observed_at,
            last_seen_at=ctx.observed_at,
            first_tradable_at=ctx.observed_at if ctx.status in _TRADABLE_STATUSES else None,
        )
        return [
            ListingObservationEvent(
                kind=ListingEventKind.SYMBOL_RENAME,
                canonical_base=asset.canonical_base,
                pair=pair.symbol,
                observed_at=ctx.observed_at,
                detail=f"renamed/aliased base {pair.base} mapped to {asset.canonical_base}",
            )
        ]

    async def _update_existing_asset(
        self,
        asset: AssetListingState,
        pair: KrakenInstrumentPairRecord,
        ctx: _PairUpdateContext,
    ) -> list[ListingObservationEvent]:
        """Classify quote additions, first-time tradability, relistings, delistings, and status changes."""
        asset.exchange_bases.add(pair.base)
        asset.last_seen_at = ctx.observed_at
        is_tradable = ctx.status in _TRADABLE_STATUSES
        is_delisted = ctx.status in _DELISTED_STATUSES
        prior_pair = asset.pairs.get(pair.symbol)
        if prior_pair is None:
            asset.pairs[pair.symbol] = PairObservationState(
                symbol=pair.symbol,
                exchange_base=pair.base,
                quote=pair.quote,
                status=ctx.status,
                first_observed_at=ctx.observed_at,
                last_seen_at=ctx.observed_at,
                first_tradable_at=ctx.observed_at if is_tradable else None,
                delisted_at=ctx.observed_at if is_delisted else None,
            )
            if asset.delisted_at is not None and is_tradable:
                return self._mark_relisted(asset, pair=pair.symbol, observed_at=ctx.observed_at)
            if is_tradable and not asset.was_ever_tradable:
                if not asset.was_in_baseline:
                    return await self._promote_first_tradable(asset, pair, ctx)
                asset.first_tradable_at = ctx.observed_at
                asset.was_ever_tradable = True
            return [
                ListingObservationEvent(
                    kind=ListingEventKind.NEW_QUOTE_PAIR,
                    canonical_base=asset.canonical_base,
                    pair=pair.symbol,
                    observed_at=ctx.observed_at,
                    detail=f"additional quote pair {pair.symbol} for existing asset",
                )
            ]
        return await self._update_existing_pair(asset, prior_pair, pair, ctx)

    async def _update_existing_pair(
        self,
        asset: AssetListingState,
        prior_pair: PairObservationState,
        pair: KrakenInstrumentPairRecord,
        ctx: _PairUpdateContext,
    ) -> list[ListingObservationEvent]:
        """Handle status transitions on a previously observed pair."""
        previous_status = prior_pair.status
        prior_pair.status = ctx.status
        prior_pair.last_seen_at = ctx.observed_at
        is_tradable = ctx.status in _TRADABLE_STATUSES
        is_delisted = ctx.status in _DELISTED_STATUSES
        if is_tradable and prior_pair.first_tradable_at is None:
            prior_pair.first_tradable_at = ctx.observed_at
        if is_delisted:
            prior_pair.delisted_at = ctx.observed_at
            if all(p.status in _DELISTED_STATUSES for p in asset.pairs.values()):
                asset.delisted_at = ctx.observed_at
                return [
                    ListingObservationEvent(
                        kind=ListingEventKind.DELISTED,
                        canonical_base=asset.canonical_base,
                        pair=pair.symbol,
                        observed_at=ctx.observed_at,
                        detail=f"all pairs delisted after {pair.symbol} transitioned to {ctx.status}",
                    )
                ]
        if is_tradable and asset.delisted_at is not None:
            return self._mark_relisted(asset, pair=pair.symbol, observed_at=ctx.observed_at)
        if is_tradable and not asset.was_ever_tradable:
            if not asset.was_in_baseline:
                return await self._promote_first_tradable(asset, pair, ctx)
            asset.first_tradable_at = ctx.observed_at
            asset.was_ever_tradable = True
        if previous_status == ctx.status:
            return []
        return [
            ListingObservationEvent(
                kind=ListingEventKind.STATUS_CHANGE,
                canonical_base=asset.canonical_base,
                pair=pair.symbol,
                observed_at=ctx.observed_at,
                detail=f"{pair.symbol} status {previous_status} -> {ctx.status}",
            )
        ]

    def _mark_relisted(
        self,
        asset: AssetListingState,
        *,
        pair: str,
        observed_at: datetime,
    ) -> list[ListingObservationEvent]:
        """Record a relisting of a previously delisted asset without firing a new-asset alert."""
        asset.delisted_at = None
        asset.relisted_at = observed_at
        asset.relist_count += 1
        asset.was_ever_tradable = True
        return [
            ListingObservationEvent(
                kind=ListingEventKind.RELISTING,
                canonical_base=asset.canonical_base,
                pair=pair,
                observed_at=observed_at,
                detail=f"relisting #{asset.relist_count} for previously delisted asset",
            )
        ]

    async def _promote_first_tradable(
        self,
        asset: AssetListingState,
        pair: KrakenInstrumentPairRecord,
        ctx: _PairUpdateContext,
    ) -> list[ListingObservationEvent]:
        """Promote a previously non-tradable new asset when it becomes online for the first time."""
        asset.first_tradable_at = ctx.observed_at
        asset.was_ever_tradable = True
        emitted = await self._maybe_emit_listing_alert(
            asset,
            exchange_base=pair.base,
            observed_at=ctx.observed_at,
            allow_emit=ctx.allow_new_alert,
        )
        return [
            ListingObservationEvent(
                kind=ListingEventKind.NEW_BASE_ASSET,
                canonical_base=asset.canonical_base,
                pair=pair.symbol,
                observed_at=ctx.observed_at,
                detail="previously observed non-tradable asset became tradable",
                alert_emitted=emitted,
            )
        ]

    async def _resolve_market_cap_if_needed(
        self,
        asset: AssetListingState,
        *,
        reference_at: datetime,
    ) -> None:
        """Populate point-in-time market cap when unknown and a lookup is configured."""
        if self._market_cap_lookup is None or asset.market_cap.status != "unknown":
            return
        try:
            quotes = await self._market_cap_lookup(asset.canonical_base, reference_at)
            asset.market_cap = resolve_unambiguous_market_cap(
                asset.canonical_base,
                quotes,
                reference_at=reference_at,
                config=self._config,
            )
        except Exception as exc:
            logger.warning(
                "Market-cap lookup failed for {asset} ({err}); leaving unknown",
                asset=asset.canonical_base,
                err=type(exc).__name__,
            )
            asset.market_cap = MarketCapEvidence(status="unknown")

    def _build_listing_page(
        self,
        asset: AssetListingState,
        *,
        exchange_base: str,
        observed_at: datetime,
    ) -> KrakenSpotNewListingPage:
        """Assemble one validated ``KrakenSpotNewListingPage`` bus notice."""
        assert asset.first_tradable_at is not None
        tradable_pairs = tuple(
            sorted(sym for sym, st in asset.pairs.items() if st.status in _TRADABLE_STATUSES)
        )
        cohort: ListingCohort = classify_study_cohort(
            asset.market_cap,
            low_cap_threshold_usd=self._config.low_cap_threshold_usd,
            reference_at=asset.first_tradable_at,
            max_age_seconds=self._config.max_market_cap_age_seconds,
        )
        self._sequence_id += 1
        return KrakenSpotNewListingPage(
            public_id=str(uuid7()),
            timestamp=observed_at,
            session_id=self._session_id,
            sequence_id=self._sequence_id,
            canonical_base=asset.canonical_base,
            exchange_base=exchange_base,
            pairs=tradable_pairs,
            first_observed_at=asset.first_observed_at,
            first_tradable_at=asset.first_tradable_at,
            feed_subscribed_at=asset.feed_subscribed_at,
            first_trade_at=asset.first_trade_at,
            market_cap_usd=asset.market_cap.circulating_market_cap_usd,
            market_cap_observed_at=asset.market_cap.observed_at,
            market_cap_source=asset.market_cap.source,
            market_cap_status=asset.market_cap.status,
            cohort=cohort,
        )

    async def _maybe_emit_listing_alert(
        self,
        asset: AssetListingState,
        *,
        exchange_base: str,
        observed_at: datetime,
        allow_emit: bool,
    ) -> bool:
        """Emit a best-effort bus notice once per canonical base while preserving pending state.

        Dry runs (``alert_publisher is None``) and failed publishes keep
        ``alert_pending=True`` and leave ``alert_emitted_at=None`` so enabling
        publication or retrying later still delivers the first alert. Bus
        publication is explicitly best-effort handoff; durable per-recipient
        deduplication is enforced atomically in ``NotifySidecar._insert_alert_event``.
        """
        if not allow_emit or asset.alert_emitted_at is not None:
            return False
        assert asset.first_tradable_at is not None
        await self._resolve_market_cap_if_needed(asset, reference_at=asset.first_tradable_at)
        asset.alert_dedup_key = kraken_spot_listing_dedup_key(asset.canonical_base)
        if self._publisher is None:
            asset.alert_pending = True
            return False
        page = self._build_listing_page(
            asset,
            exchange_base=exchange_base,
            observed_at=observed_at,
        )
        try:
            await self._publisher(KRAKEN_SPOT_NEW_LISTING_TOPIC, page)
        except Exception as exc:
            logger.warning(
                "Listing alert publish failed for {asset} ({err}); keeping pending",
                asset=asset.canonical_base,
                err=type(exc).__name__,
            )
            asset.alert_pending = True
            return False
        asset.alert_pending = False
        asset.alert_emitted_at = observed_at
        return True

    async def flush_pending_alerts(
        self,
        *,
        observed_at: datetime,
    ) -> list[ListingObservationEvent]:
        """Publish any pending alerts accumulated during dry runs or publish errors.

        Args:
            observed_at: UTC timestamp stamped onto flushed bus notices.

        Returns:
            ``NEW_BASE_ASSET`` events for every pending asset published on this flush.
        """
        if self._publisher is None:
            return []
        events: list[ListingObservationEvent] = []
        for asset in sorted(self._state.assets.values(), key=lambda item: item.canonical_base):
            if not asset.alert_pending:
                continue
            tradable_pair = next(
                (st for _, st in sorted(asset.pairs.items()) if st.status in _TRADABLE_STATUSES),
                None,
            )
            if tradable_pair is None:
                continue
            emitted = await self._maybe_emit_listing_alert(
                asset,
                exchange_base=tradable_pair.exchange_base,
                observed_at=observed_at,
                allow_emit=True,
            )
            if emitted:
                events.append(
                    ListingObservationEvent(
                        kind=ListingEventKind.NEW_BASE_ASSET,
                        canonical_base=asset.canonical_base,
                        pair=tradable_pair.symbol,
                        observed_at=observed_at,
                        detail="flushed pending listing alert",
                        alert_emitted=True,
                    )
                )
        if events:
            self._store.save(self._state)
        return events

    def record_feed_subscription_ack(
        self,
        pair_symbol: str,
        *,
        acknowledged_at: datetime,
    ) -> bool:
        """Record the first actual market-data subscription acknowledgement timestamp.

        Args:
            pair_symbol: Kraken Spot pair symbol whose subscription was acknowledged.
            acknowledged_at: UTC timestamp of the subscription acknowledgement.

        Returns:
            True when state was updated and persisted; False if unknown or already set.
        """
        target = self._find_pair(pair_symbol)
        if target is None:
            return False
        asset, pair_state = target
        updated = False
        if pair_state.feed_subscribed_at is None:
            pair_state.feed_subscribed_at = acknowledged_at.astimezone(UTC)
            updated = True
        if asset.feed_subscribed_at is None:
            asset.feed_subscribed_at = acknowledged_at.astimezone(UTC)
            updated = True
        if updated:
            self._store.save(self._state)
        return updated

    def record_first_trade(
        self,
        pair_symbol: str,
        *,
        traded_at: datetime,
    ) -> bool:
        """Record the first observed public trade timestamp separately from listing/ack.

        Args:
            pair_symbol: Kraken Spot pair symbol on which the first trade printed.
            traded_at: UTC timestamp of the first observed trade.

        Returns:
            True when state was updated and persisted; False if unknown or already set.
        """
        target = self._find_pair(pair_symbol)
        if target is None:
            return False
        asset, pair_state = target
        updated = False
        if pair_state.first_trade_at is None:
            pair_state.first_trade_at = traded_at.astimezone(UTC)
            updated = True
        if asset.first_trade_at is None:
            asset.first_trade_at = traded_at.astimezone(UTC)
            updated = True
        if updated:
            self._store.save(self._state)
        return updated

    def _find_pair(self, pair_symbol: str) -> tuple[AssetListingState, PairObservationState] | None:
        """Look up one persisted pair state across all canonical assets."""
        for asset in self._state.assets.values():
            pair_state = asset.pairs.get(pair_symbol)
            if pair_state is not None:
                return asset, pair_state
        return None
