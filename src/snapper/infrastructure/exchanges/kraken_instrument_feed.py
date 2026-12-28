"""Envelope-preserving parser and scoped catalog recovery for Kraken WS v2 instruments.

The public Kraken WebSocket v2 ``instrument`` channel delivers ``snapshot`` and
``update`` frames containing both ``assets`` and ``pairs`` arrays. This module
preserves those frame boundaries, carries explicit queue-overflow and reconnect
counters, and defines a scoped REST catalog recovery interface that queries only
specific candidate pairs or assets through existing routed exchange clients.
"""

from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import Literal
from typing import Protocol

from pydantic import ValidationError

from snapper.infrastructure.exchanges.schemas.kraken import KrakenInstrumentAssetSchema
from snapper.infrastructure.exchanges.schemas.kraken import KrakenInstrumentPairSchema

InstrumentFrameType = Literal["snapshot", "update"]


@dataclass(frozen=True, slots=True)
class KrakenInstrumentAssetRecord:
    """Normalized asset entry decoded from one Kraken v2 instrument frame."""

    asset_id: str
    status: str | None = None
    altname: str | None = None
    aclass: str | None = None
    precision: int | None = None
    precision_display: int | None = None
    borrowable: bool | None = None


@dataclass(frozen=True, slots=True)
class KrakenInstrumentPairRecord:
    """Normalized trading pair entry decoded from one Kraken v2 instrument frame."""

    symbol: str
    base: str
    quote: str
    status: str | None = None
    wsname: str | None = None
    altname: str | None = None
    aclass_base: str | None = None
    aclass_quote: str | None = None
    marginable: bool | None = None
    has_index: bool | None = None
    cost_min: float | None = None
    qty_min: float | None = None
    tick_size: float | None = None


@dataclass(frozen=True, slots=True)
class KrakenInstrumentFrame:
    """One intact Kraken v2 ``instrument`` message preserving frame boundaries.

    Attributes:
        frame_type: ``"snapshot"`` for full channel baselines or ``"update"``
            for incremental deltas.
        assets: Asset metadata entries included in the frame.
        pairs: Pair entries included in the frame.
        observed_at: UTC timestamp when the frame was received.
        reconnect_epoch: Monotonic connection generation for reconnect tracking.
        overflow_count_before: Cumulative queue-drop count observed prior to
            this frame so consumers can trigger scoped recovery instead of
            assuming continuity.
    """

    frame_type: InstrumentFrameType
    assets: tuple[KrakenInstrumentAssetRecord, ...]
    pairs: tuple[KrakenInstrumentPairRecord, ...]
    observed_at: datetime
    reconnect_epoch: int = 0
    overflow_count_before: int = 0


@dataclass(frozen=True, slots=True)
class ScopedKrakenCatalogSnapshot:
    """Result of a scoped REST catalog recovery check for candidate pairs/assets."""

    observed_at: datetime
    assets: tuple[KrakenInstrumentAssetRecord, ...]
    pairs: tuple[KrakenInstrumentPairRecord, ...]
    queried_pairs: tuple[str, ...] = ()
    queried_assets: tuple[str, ...] = ()


class ScopedKrakenCatalogFetcher(Protocol):
    """Protocol for targeted Kraken Spot catalog recovery without full polling."""

    async def fetch_scoped_catalog(
        self,
        *,
        pairs: Sequence[str],
        assets: Sequence[str],
    ) -> ScopedKrakenCatalogSnapshot:
        """Query only the specified Kraken Spot pairs and assets via existing egress.

        Args:
            pairs: Candidate Kraken Spot pair identifiers to verify.
            assets: Candidate Kraken Spot asset codes to verify.

        Returns:
            Decoded :class:`ScopedKrakenCatalogSnapshot` for the requested items.
        """
        ...


def _clean_optional_str(value: str | None) -> str | None:
    """Strip whitespace and convert blank strings to ``None``."""
    if value is None:
        return None
    stripped = value.strip()
    return stripped if stripped else None


def _decode_asset_record(raw: object) -> KrakenInstrumentAssetRecord | None:
    """Validate and normalize one asset entry from a WS v2 instrument frame."""
    if not isinstance(raw, Mapping):
        return None
    try:
        schema = KrakenInstrumentAssetSchema.model_validate(raw)
    except ValidationError:
        return None
    asset_id = _clean_optional_str(schema.id) or _clean_optional_str(schema.asset)
    if asset_id is None:
        return None
    return KrakenInstrumentAssetRecord(
        asset_id=asset_id,
        status=_clean_optional_str(schema.status),
        altname=_clean_optional_str(schema.altname),
        aclass=_clean_optional_str(schema.aclass),
        precision=schema.precision if schema.precision is not None else schema.decimals,
        precision_display=schema.precision_display,
        borrowable=schema.borrowable,
    )


def _split_symbol_currencies(symbol: str) -> tuple[str | None, str | None]:
    """Fallback split for slash-delimited Kraken Spot symbols like ``BTC/USD``."""
    if "/" not in symbol:
        return None, None
    base, quote = symbol.split("/", maxsplit=1)
    return _clean_optional_str(base), _clean_optional_str(quote)


def _decode_pair_record(raw: object) -> KrakenInstrumentPairRecord | None:
    """Validate and normalize one pair entry from a WS v2 instrument frame."""
    if not isinstance(raw, Mapping):
        return None
    try:
        schema = KrakenInstrumentPairSchema.model_validate(raw)
    except ValidationError:
        return None
    symbol = _clean_optional_str(schema.symbol)
    if symbol is None:
        return None
    split_base, split_quote = _split_symbol_currencies(symbol)
    base = (
        _clean_optional_str(schema.base_asset)
        or _clean_optional_str(schema.base_currency)
        or split_base
    )
    quote = (
        _clean_optional_str(schema.quote_asset)
        or _clean_optional_str(schema.quote_currency)
        or split_quote
    )
    if base is None or quote is None:
        return None
    return KrakenInstrumentPairRecord(
        symbol=symbol,
        base=base,
        quote=quote,
        status=_clean_optional_str(schema.status),
        wsname=_clean_optional_str(schema.wsname),
        altname=_clean_optional_str(schema.altname),
        aclass_base=_clean_optional_str(schema.aclass_base),
        aclass_quote=_clean_optional_str(schema.aclass_quote),
        marginable=schema.marginable,
        has_index=schema.has_index,
        cost_min=schema.cost_min,
        qty_min=schema.qty_min,
        tick_size=schema.tick_size,
    )


def parse_kraken_instrument_frame(
    message_dict: Mapping[str, object],
    *,
    observed_at: datetime | None = None,
    reconnect_epoch: int = 0,
    overflow_count_before: int = 0,
) -> KrakenInstrumentFrame | None:
    """Parse a raw Kraken WS v2 ``instrument`` message preserving frame type.

    Args:
        message_dict: Raw decoded JSON dictionary received from the WebSocket.
        observed_at: Explicit UTC observation timestamp; defaults to current UTC.
        reconnect_epoch: Connection generation counter.
        overflow_count_before: Cumulative dropped-frame count before this frame.

    Returns:
        A validated :class:`KrakenInstrumentFrame`, or ``None`` when the message
        is not a recognized ``snapshot`` or ``update`` instrument envelope.
    """
    if message_dict.get("channel") != "instrument":
        return None
    raw_type = message_dict.get("type")
    if raw_type not in ("snapshot", "update"):
        return None
    data = message_dict.get("data")
    if not isinstance(data, Mapping):
        return None
    raw_assets = data.get("assets")
    raw_pairs = data.get("pairs")
    assets: list[KrakenInstrumentAssetRecord] = []
    if isinstance(raw_assets, list):
        for entry in raw_assets:
            decoded_asset = _decode_asset_record(entry)
            if decoded_asset is not None:
                assets.append(decoded_asset)
    pairs: list[KrakenInstrumentPairRecord] = []
    if isinstance(raw_pairs, list):
        for entry in raw_pairs:
            decoded_pair = _decode_pair_record(entry)
            if decoded_pair is not None:
                pairs.append(decoded_pair)
    frame_type: InstrumentFrameType = "snapshot" if raw_type == "snapshot" else "update"
    timestamp = observed_at if observed_at is not None else datetime.now(UTC)
    return KrakenInstrumentFrame(
        frame_type=frame_type,
        assets=tuple(assets),
        pairs=tuple(pairs),
        observed_at=timestamp,
        reconnect_epoch=reconnect_epoch,
        overflow_count_before=overflow_count_before,
    )


def parse_scoped_rest_catalog(
    *,
    assets_result: Mapping[str, object],
    pairs_result: Mapping[str, object],
    observed_at: datetime,
    queried_pairs: Sequence[str],
    queried_assets: Sequence[str],
) -> ScopedKrakenCatalogSnapshot:
    """Convert scoped Kraken REST ``Assets`` and ``AssetPairs`` payloads to records.

    Args:
        assets_result: ``result`` mapping returned by ``public/Assets``.
        pairs_result: ``result`` mapping returned by ``public/AssetPairs``.
        observed_at: UTC timestamp of the catalog check.
        queried_pairs: Pair codes requested during scoped recovery.
        queried_assets: Asset codes requested during scoped recovery.

    Returns:
        A :class:`ScopedKrakenCatalogSnapshot` containing decoded asset and pair
        records.
    """
    assets: list[KrakenInstrumentAssetRecord] = []
    for asset_code, entry in assets_result.items():
        if not isinstance(entry, Mapping):
            continue
        merged: dict[str, object] = dict(entry)
        merged.setdefault("id", asset_code)
        decoded_asset = _decode_asset_record(merged)
        if decoded_asset is not None:
            assets.append(decoded_asset)
    pairs: list[KrakenInstrumentPairRecord] = []
    for pair_code, entry in pairs_result.items():
        if not isinstance(entry, Mapping):
            continue
        merged_pair: dict[str, object] = dict(entry)
        wsname = entry.get("wsname")
        merged_pair["symbol"] = wsname if isinstance(wsname, str) and wsname.strip() else pair_code
        decoded_pair = _decode_pair_record(merged_pair)
        if decoded_pair is not None:
            pairs.append(decoded_pair)
    return ScopedKrakenCatalogSnapshot(
        observed_at=observed_at,
        assets=tuple(assets),
        pairs=tuple(pairs),
        queried_pairs=tuple(queried_pairs),
        queried_assets=tuple(queried_assets),
    )
