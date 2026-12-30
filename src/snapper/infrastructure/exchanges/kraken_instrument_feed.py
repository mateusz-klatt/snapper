"""Envelope-preserving parser and scoped catalog recovery for Kraken WS v2 instruments.

The public Kraken WebSocket v2 ``instrument`` channel delivers ``snapshot`` and
``update`` frames containing both ``assets`` and ``pairs`` arrays. This module
preserves those frame boundaries, carries explicit queue-overflow and reconnect
counters, and defines a scoped REST catalog recovery interface that queries only
specific candidate pairs or assets through existing routed exchange clients.
"""

import asyncio
from collections.abc import AsyncGenerator
from collections.abc import Callable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import Literal
from typing import Protocol
from typing import cast

from pydantic import ValidationError

from snapper.infrastructure.exchanges._ws_queue import iter_ws_queue
from snapper.infrastructure.exchanges._ws_queue import wake_ws_queue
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
    assets = _decode_records(data.get("assets", []), _decode_asset_record)
    pairs = _decode_records(data.get("pairs", []), _decode_pair_record)
    if assets is None or pairs is None:
        return None
    if raw_type == "snapshot" and (not assets or not pairs):
        return None
    frame_type: InstrumentFrameType = "snapshot" if raw_type == "snapshot" else "update"
    timestamp = observed_at if observed_at is not None else datetime.now(UTC)
    return KrakenInstrumentFrame(
        frame_type=frame_type,
        assets=assets,
        pairs=pairs,
        observed_at=timestamp,
        reconnect_epoch=reconnect_epoch,
        overflow_count_before=overflow_count_before,
    )


def _decode_records[T](raw: object, decode: Callable[[object], T | None]) -> tuple[T, ...] | None:
    """Decode one complete array or reject the envelope if any entry is malformed."""
    if not isinstance(raw, list):
        return None
    records: list[T] = []
    for entry in raw:
        record = decode(entry)
        if record is None:
            return None
        records.append(record)
    return tuple(records)


class KrakenInstrumentInbox:
    """Bound one active observer socket's backlog and invalidate it on discontinuity."""

    def __init__(self, epoch: int, overflow_count: int, *, capacity: int = 64) -> None:
        """Create a fresh, initially unbaselined socket inbox."""
        self._queue: asyncio.Queue[tuple[Mapping[str, object], datetime]] = asyncio.Queue(capacity)
        self._epoch = epoch
        self._connected = False
        self._interrupted = False
        self.overflow_count = overflow_count

    def wake(self) -> None:
        """Wake the consumer when the connector terminates."""
        wake_ws_queue(self._queue)

    async def receive(self, message: object) -> None:
        """Accept instrument data from this socket until the first lost frame.

        Args:
            message: Decoded message delivered by the public Kraken SDK connection.
        """
        if self._interrupted or not isinstance(message, dict):
            return
        channel = message.get("channel")
        if channel == "status":
            if self._connected:
                self._interrupted = True
                self.wake()
            self._connected = True
        if channel != "instrument":
            return
        try:
            self._queue.put_nowait((message, datetime.now(UTC)))
        except asyncio.QueueFull:
            self.overflow_count += 1
            self._interrupted = True

    async def frames(self, stopped: Callable[[], bool]) -> AsyncGenerator[KrakenInstrumentFrame]:
        """Yield complete frames starting with a snapshot, ending on any gap.

        Args:
            stopped: Predicate reporting a terminal connection failure.

        Yields:
            Complete instrument frames from the current socket generation.
        """
        baselined = False
        async for message, received_at in iter_ws_queue(
            self._queue, lambda: self._interrupted or stopped()
        ):
            frame = await asyncio.to_thread(
                parse_kraken_instrument_frame,
                message,
                observed_at=received_at,
                reconnect_epoch=self._epoch,
                overflow_count_before=self.overflow_count,
            )
            if self._interrupted or stopped() or frame is None:
                return
            if not baselined and frame.frame_type != "snapshot":
                return
            baselined = True
            yield frame


class ScopedCatalogDecodeError(ValueError):
    """A scoped venue response cannot establish catalog presence or absence."""


def scoped_catalog_result(response: object) -> dict[str, object]:
    """Require a successful REST result before treating an empty catalog as evidence.

    Args:
        response: Decoded response from the routed public Kraken REST call.

    Returns:
        The validated result object, including an empty successful result.

    Raises:
        ScopedCatalogDecodeError: The response reports an error or lacks a result object.
    """
    if not isinstance(response, dict) or response.get("error", []) != []:
        raise ScopedCatalogDecodeError("Kraken returned an unsuccessful scoped catalog reply")
    result = response.get("result")
    if not isinstance(result, dict):
        raise ScopedCatalogDecodeError("Kraken scoped catalog result is missing or malformed")
    return cast(dict[str, object], result)


def _decode_rest_asset(asset_code: str, entry: object) -> KrakenInstrumentAssetRecord:
    """Project only listing metadata from the REST asset format."""
    if not isinstance(entry, Mapping):
        raise ScopedCatalogDecodeError("Malformed Kraken REST asset")
    projected = {key: entry.get(key) for key in ("aclass", "altname", "decimals", "status")}
    projected["id"] = asset_code
    asset = _decode_asset_record(projected)
    if asset is None:
        raise ScopedCatalogDecodeError("Malformed Kraken REST asset metadata")
    return asset


def _decode_rest_pair(pair_code: str, entry: object) -> KrakenInstrumentPairRecord:
    """Project pair identity and status without imposing the WS trading constraint types."""
    if not isinstance(entry, Mapping):
        raise ScopedCatalogDecodeError("Malformed Kraken REST pair")
    projected = {
        key: entry.get(key)
        for key in ("base", "quote", "wsname", "altname", "aclass_base", "aclass_quote", "status")
    }
    projected["symbol"] = entry.get("wsname") or pair_code
    pair = _decode_pair_record(projected)
    if pair is None or pair.status is None:
        raise ScopedCatalogDecodeError("Malformed Kraken REST pair metadata")
    return pair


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
    return ScopedKrakenCatalogSnapshot(
        observed_at=observed_at,
        assets=tuple(_decode_rest_asset(code, entry) for code, entry in assets_result.items()),
        pairs=tuple(_decode_rest_pair(code, entry) for code, entry in pairs_result.items()),
        queried_pairs=tuple(queried_pairs),
        queried_assets=tuple(queried_assets),
    )
