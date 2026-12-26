"""Prove execution alias equivalence using immutable durable fill witnesses."""

from collections.abc import Collection
from datetime import datetime

from snapper.application.portfolio.fill_booking import AmbiguousSpotFinancingError
from snapper.application.portfolio.fill_booking import fill_window
from snapper.core.types import ExchangeEnum
from snapper.data.order_locks import canonical_wallet
from snapper.data.repository_types import VenueEventRow

_FILL_FIELDS = (
    "shard_key",
    "exchange",
    "instrument",
    "mode",
    "client_order_id",
    "exchange_order_id",
    "cum_fill_size",
    "venue_timestamp",
    "side",
    "fill_size",
    "fill_price",
    "fee",
    "fee_asset",
)
_LIVE_IDENTITY_FIELDS = (
    "shard_key",
    "exchange",
    "instrument",
    "mode",
    "client_order_id",
    "exchange_order_id",
    "cum_fill_size",
    "venue_timestamp",
    "side",
    "fill_price",
    "fee_asset",
)


def fill_aliases(event: VenueEventRow) -> tuple[str, ...]:
    """Return the same native or id-less aliases used by TradeService dedup.

    Args:
        event: Fill observation whose aliases are needed.

    Returns:
        Native identifiers, or the shared live/replay fallback identifier.
    """
    native = tuple(key for key in (event.get("exec_id"), event.get("trade_id")) if key)
    return native or (
        f"fallback-{event.get('client_order_id')}-{event.get('fill_size')}-{event.get('fill_price')}",
    )


def _fill_wallet_identity(event: VenueEventRow) -> str | None:
    """Canonicalize wallet UUIDs while preserving missing and opaque wallet IDs."""
    wallet = event.get("wallet_public_id")
    return canonical_wallet(wallet) if wallet is not None else None


def cash_fill_time_witness(event: VenueEventRow) -> tuple[bool, datetime] | None:
    """Read the execution-time witness of a potentially cash Kraken Spot fill.

    Args:
        event: Durable observation, possibly before financing classification.

    Returns:
        Its normalized time witness, or None outside the cash fill path.
    """
    if event.get("exchange") != ExchangeEnum.KRAKEN or event.get("spot_financing") == "margin":
        return None
    return fill_window(
        event.get("client_order_id"),
        (event.get("exec_id"), event.get("trade_id")),
        event.get("payload_json"),
        event.get("venue_timestamp"),
    ).time_witness


def require_agreeing_cash_fill_times(events: list[VenueEventRow]) -> None:
    """Refuse contradictory time evidence before a cash replay discards duplicates.

    Args:
        events: Full input sequence before fill deduplication.

    Raises:
        AmbiguousSpotFinancingError: Two observations disagree on a fill's time.
    """
    witnesses: dict[str, tuple[bool, datetime]] = {}
    for event in events:
        if event["event_type"] != "fill_observed":
            continue
        witness = cash_fill_time_witness(event)
        if witness is not None and any(
            witnesses.setdefault(alias, witness) != witness for alias in fill_aliases(event)
        ):
            raise AmbiguousSpotFinancingError("Cash fill observations disagree on execution time")


def _fill_witness(event: VenueEventRow) -> tuple[object, ...]:
    """Identify one fill by its native identifiers, scope, economics and time evidence."""
    return (
        event.get("exec_id"),
        event.get("trade_id"),
        _fill_wallet_identity(event),
        cash_fill_time_witness(event),
    ) + tuple(event.get(field) for field in _FILL_FIELDS)


def _alias_witnesses(events: list[VenueEventRow]) -> dict[str, VenueEventRow]:
    """Index every durable fill without discarding duplicate collision evidence.

    Args:
        events: Complete durable observations for the scope being verified.

    Returns:
        Each alias mapped to its sole immutable fill witness.

    Raises:
        ValueError: One alias denotes distinct fills or contradictory witnesses.
    """
    witnesses: dict[str, VenueEventRow] = {}
    for event in events:
        if event["event_type"] != "fill_observed":
            continue
        witness = _fill_witness(event)
        for alias in fill_aliases(event):
            if _fill_witness(witnesses.setdefault(alias, event)) != witness:
                raise ValueError(f"ambiguous execution alias: {alias}")
    return witnesses


def aliases_cover_same_fills(
    restored: Collection[str], replayed: Collection[str], events: list[VenueEventRow]
) -> bool:
    """Require complete equality of uniquely witnessed fills before normalization.

    Args:
        restored: Legacy checkpoint aliases before any normalization.
        replayed: Aliases produced by the current chronological replay.
        events: Full durable history, including duplicates hidden by replay dedup.

    Returns:
        Whether both unsaturated alias sets name exactly all durable fills.
        Unknown aliases, ambiguous witnesses and missing fills always refuse.
    """
    if len(restored) >= 10_000 or len(replayed) >= 10_000:
        return False
    try:
        witnesses = _alias_witnesses(events)
        restored_fills = {_fill_witness(witnesses[alias]) for alias in restored}
        replayed_fills = {_fill_witness(witnesses[alias]) for alias in replayed}
    except (KeyError, ValueError):
        return False
    return (
        restored_fills == replayed_fills == {_fill_witness(event) for event in witnesses.values()}
    )


def _live_identity_matches(durable: VenueEventRow, live: VenueEventRow) -> bool:
    """Match stable order and cumulative identity without comparing absorbed deltas."""
    return _fill_wallet_identity(durable) == _fill_wallet_identity(live) and all(
        durable.get(field) == live.get(field) for field in _LIVE_IDENTITY_FIELDS
    )


def resolve_live_fill_event(
    live: VenueEventRow, events: list[VenueEventRow]
) -> VenueEventRow | None:
    """Resolve a live native identifier to exactly one matching durable fill.

    ExecutionData.trade_id carries the venue exec identifier. Its other native
    alias is read from the already committed fill row, never inferred from a
    spelling or borrowed from another fill in the order's history. Published
    quantity and fees can absorb an earlier unpublished durable fill, so they
    do not bind the alias. Durable witnesses must still agree on all economics;
    startup separately compares the complete replay's exact economic digest.

    Args:
        live: Live shadow observation carrying the published native identifier.
        events: Durable fill history for this client order.

    Returns:
        The exact durable fill, or None when no durable alias is available yet.

    Raises:
        ValueError: An alias is ambiguous or its durable fill contradicts live data.
    """
    witnesses = _alias_witnesses(events)
    event = witnesses.get(fill_aliases(live)[0])
    if event is None and not (live.get("exec_id") or live.get("trade_id")):
        candidates = {
            _fill_witness(durable): durable
            for durable in witnesses.values()
            if _live_identity_matches(durable, live)
        }
        if len(candidates) > 1:
            raise ValueError("ambiguous execution alias for an id-less publication")
        event = next(iter(candidates.values()), None)
    if event is None:
        return None
    if not _live_identity_matches(event, live):
        raise ValueError("live execution contradicts its durable fill witness")
    return event
