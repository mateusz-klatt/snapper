"""Read-only MCP market-data feed-health tool.

Projects persisted current-state per-symbol subscription health rows from
:meth:`snapper.data.repository.Repository.list_instrument_feed_health`
into explicit ``healthy``, ``stale``, or ``unknown`` verdicts without
making external HTTP calls, mutating state, inferring prices/rates, or
relaying raw error strings.

Authorization reuses
:data:`snapper.auth.domain.permissions.Permission.READ_SYSTEM_STATUS`
(matching ``GET /api/market/feed-health``), enforced both by the central
MCP catalog and per call inside the tool handler.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from typing import Final
from typing import cast

from mcp.server import MCPServer
from mcp.types import CallToolResult
from mcp.types import ToolAnnotations

from snapper.application.market_data_watchdog.feed_lag import FeedLagSnapshot
from snapper.application.market_data_watchdog.feed_lag import get_active_feed_lag_snapshots
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.permissions import has_effective_permission
from snapper.auth.schemas.tokens import TokenClaims
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.data.repository import Repository
from snapper.data.repository_types import InstrumentFeedHealthRow
from snapper.mcp.error_envelope import to_call_tool_result
from snapper.mcp.output_sanitizer import sanitize_output

SNAPSHOT_STALE_THRESHOLD_SECONDS: Final[int] = 90
"""Maximum ``snapshot_at`` age in seconds before an observation is stale.

Aligned with the publisher feed-health flush cadence (30 s interval) and
its 3-consecutive-failure heartbeat alert threshold (3 * 30 s = 90 s).
"""

DATA_STALE_THRESHOLD_SECONDS: Final[int] = 300
"""Maximum data silence in seconds before a confirmed feed is stale.

Aligned with :class:`SubscriptionHealthTracker` default
``data_stale_threshold_s`` (300.0 s).
"""

DEFAULT_MARKET_DATA_HEALTH_LIMIT: Final[int] = 50
"""Default maximum number of feed entries returned per call."""

MAX_MARKET_DATA_HEALTH_LIMIT: Final[int] = 200
"""Hard upper bound on feed entries returned per call for broad queries."""

_VALID_SUBSCRIPTION_STATUSES: Final[frozenset[str]] = frozenset({"pending", "confirmed", "failed"})
_UNCONFIRMED_REASONS: Final[dict[str, str]] = {
    "failed": "subscription_failed",
    "pending": "subscription_pending",
}


@dataclass(frozen=True, slots=True)
class _QueryFilters:
    """Validated and normalized query filters for ``market_data_health``."""

    exchange: str | None
    channel: str | None
    symbol: str | None
    limit: int


@dataclass(frozen=True, slots=True)
class _NormalizedTimestamps:
    """UTC-normalized timestamps extracted from one feed-health row."""

    snapshot_at: datetime
    requested_at: datetime
    confirmed_at: datetime | None
    last_seen_data_at: datetime | None


@dataclass(frozen=True, slots=True)
class _FeedClassification:
    """Derived health verdict and computed ages for one persisted row."""

    status: str
    reason: str
    subscription_status: str | None
    snapshot_age_seconds: float | None
    data_age_seconds: float | None


def _invalid_argument(message: str, details: JsonObject) -> CallToolResult:
    """Return the canonical ``invalid_argument`` MCP error envelope.

    Args:
        message: Fixed human-readable validation message.
        details: Structured validation details to sanitize.

    Returns:
        Structured error :class:`CallToolResult`.
    """
    return to_call_tool_result(
        success=False,
        error_code="invalid_argument",
        message=message,
        details=cast(JsonObject, sanitize_output(details)),
    )


def _normalize_filter(
    value: str | None,
    *,
    field_name: str,
    lowercase: bool,
) -> tuple[str | None, CallToolResult | None]:
    """Validate and normalize one optional string filter.

    Args:
        value: Caller-supplied optional filter string.
        field_name: Parameter name reported on validation failure.
        lowercase: Whether to lowercase the trimmed string.

    Returns:
        Pair of ``(normalized_value, error_envelope)``.
    """
    if value is None:
        return None, None
    cleaned = value.strip()
    if not cleaned:
        return None, _invalid_argument(
            f"{field_name} must not be blank.",
            {"field": field_name},
        )
    normalized = cleaned.lower() if lowercase else cleaned
    max_length = 32 if field_name == "exchange" else 64
    if len(normalized) > max_length or "\x00" in normalized:
        return None, _invalid_argument(
            f"{field_name} must contain at most {max_length} characters and no NUL bytes.",
            {"field": field_name},
        )
    return normalized, None


def _parse_query_filters(
    *,
    exchange: str | None,
    channel: str | None,
    symbol: str | None,
    limit: int,
) -> _QueryFilters | CallToolResult:
    """Validate tool inputs and clamp ``limit`` to the hard upper bound.

    Args:
        exchange: Optional venue exchange filter (normalized to lowercase).
        channel: Optional feed channel filter (e.g. ``ticker``, ``trade``, ``ohlc:1m``).
        symbol: Optional wire-format instrument symbol filter.
        limit: Maximum number of feed entries to return (must be >= 1).

    Returns:
        Validated :class:`_QueryFilters`, or an ``invalid_argument`` envelope.
    """
    if limit < 1:
        return _invalid_argument(
            "limit must be a positive integer.",
            {"limit": limit, "max_limit": MAX_MARKET_DATA_HEALTH_LIMIT},
        )
    norm_exchange, err = _normalize_filter(exchange, field_name="exchange", lowercase=True)
    if err is not None:
        return err
    norm_channel, err = _normalize_filter(channel, field_name="channel", lowercase=False)
    if err is not None:
        return err
    norm_symbol, err = _normalize_filter(symbol, field_name="symbol", lowercase=False)
    if err is not None:
        return err
    return _QueryFilters(
        exchange=norm_exchange,
        channel=norm_channel,
        symbol=norm_symbol,
        limit=min(limit, MAX_MARKET_DATA_HEALTH_LIMIT),
    )


def _format_timestamp(value: datetime | None) -> str | None:
    """Format a timestamp as UTC ISO-8601 when aware, preserving naive ISO verbatim.

    Args:
        value: Optional timestamp to serialize.

    Returns:
        ISO-8601 string or ``None`` when absent.
    """
    if value is None:
        return None
    if value.utcoffset() is None:
        return value.isoformat()
    return value.astimezone(UTC).isoformat()


def _extract_utc_timestamps(row: InstrumentFeedHealthRow) -> _NormalizedTimestamps | None:
    """Convert all present timestamps to UTC, returning ``None`` if any is naive.

    Args:
        row: Persisted feed-health row from the repository.

    Returns:
        UTC-normalized timestamps, or ``None`` when any timestamp lacks a UTC offset.
    """
    snapshot_at = row["snapshot_at"]
    requested_at = row["requested_at"]
    confirmed_at = row["confirmed_at"]
    last_seen_data_at = row["last_seen_data_at"]
    present = [snapshot_at, requested_at]
    if confirmed_at is not None:
        present.append(confirmed_at)
    if last_seen_data_at is not None:
        present.append(last_seen_data_at)
    if any(ts.utcoffset() is None for ts in present):
        return None
    return _NormalizedTimestamps(
        snapshot_at=snapshot_at.astimezone(UTC),
        requested_at=requested_at.astimezone(UTC),
        confirmed_at=confirmed_at.astimezone(UTC) if confirmed_at is not None else None,
        last_seen_data_at=(
            last_seen_data_at.astimezone(UTC) if last_seen_data_at is not None else None
        ),
    )


def _has_future_timestamp(ts: _NormalizedTimestamps, checked_at: datetime) -> bool:
    """Return whether any present timestamp lies ahead of ``checked_at``.

    Args:
        ts: UTC-normalized timestamps for one feed-health row.
        checked_at: Server UTC instant when health is evaluated.

    Returns:
        ``True`` when any present timestamp is strictly after ``checked_at``.
    """
    present = (ts.snapshot_at, ts.requested_at, ts.confirmed_at, ts.last_seen_data_at)
    return any(item is not None and item > checked_at for item in present)


def _has_temporal_or_retry_contradiction(
    row: InstrumentFeedHealthRow,
    ts: _NormalizedTimestamps,
) -> bool:
    """Return whether row timestamps or retry counters contradict each other.

    Args:
        row: Persisted feed-health row from the repository.
        ts: UTC-normalized timestamps for ``row``.

    Returns:
        ``True`` when ``retry_count`` is negative or any event timestamp is
        strictly later than ``snapshot_at``.
    """
    if row["retry_count"] < 0:
        return True
    after_snapshot = (ts.requested_at, ts.confirmed_at, ts.last_seen_data_at)
    return any(item is not None and item > ts.snapshot_at for item in after_snapshot)


def _classify_confirmed_evidence(
    *,
    row: InstrumentFeedHealthRow,
    ts: _NormalizedTimestamps,
    checked_at: datetime,
) -> _FeedClassification:
    """Classify a validated ``confirmed`` subscription row.

    Args:
        row: Persisted feed-health row with ``status == "confirmed"``.
        ts: UTC-normalized timestamps already checked for future/snapshot bounds.
        checked_at: Server UTC instant when health is evaluated.

    Returns:
        Health classification with status, reason, and computed ages.
    """
    confirmed_at = ts.confirmed_at
    if confirmed_at is None or confirmed_at < ts.requested_at or row["last_error"] is not None:
        return _FeedClassification("unknown", "contradictory_evidence", "confirmed", None, None)
    raw_snapshot_age = (checked_at - ts.snapshot_at).total_seconds()
    snapshot_age = round(raw_snapshot_age, 3)
    last_seen_data_at = ts.last_seen_data_at
    data_age = (
        round((checked_at - last_seen_data_at).total_seconds(), 3)
        if last_seen_data_at is not None
        else None
    )
    if raw_snapshot_age >= SNAPSHOT_STALE_THRESHOLD_SECONDS:
        return _FeedClassification("stale", "snapshot_stale", "confirmed", snapshot_age, data_age)
    if last_seen_data_at is None:
        confirmed_age = (checked_at - confirmed_at).total_seconds()
        if confirmed_age >= DATA_STALE_THRESHOLD_SECONDS:
            return _FeedClassification("stale", "data_stale", "confirmed", snapshot_age, None)
        return _FeedClassification("unknown", "no_data_observed", "confirmed", snapshot_age, None)
    raw_data_age = (checked_at - last_seen_data_at).total_seconds()
    if raw_data_age >= DATA_STALE_THRESHOLD_SECONDS:
        return _FeedClassification("stale", "data_stale", "confirmed", snapshot_age, data_age)
    if last_seen_data_at < confirmed_at:
        return _FeedClassification(
            "unknown", "awaiting_current_data", "confirmed", snapshot_age, data_age
        )
    return _FeedClassification(
        "healthy", "fresh_confirmed_feed", "confirmed", snapshot_age, data_age
    )


def _classify_feed_row(
    row: InstrumentFeedHealthRow,
    checked_at: datetime,
) -> _FeedClassification:
    """Classify one persisted feed-health row fail-closed at ``checked_at``.

    Args:
        row: Persisted feed-health row from the repository.
        checked_at: Server UTC instant when health is evaluated.

    Returns:
        Unambiguous health classification (``healthy``, ``stale``, or ``unknown``).
    """
    subscription_status = row["status"]
    if subscription_status not in _VALID_SUBSCRIPTION_STATUSES:
        return _FeedClassification("unknown", "unknown_subscription_status", None, None, None)
    ts = _extract_utc_timestamps(row)
    if ts is None:
        return _FeedClassification(
            "unknown", "invalid_timestamp_evidence", subscription_status, None, None
        )
    if _has_future_timestamp(ts, checked_at):
        return _FeedClassification("unknown", "future_timestamp", subscription_status, None, None)
    if _has_temporal_or_retry_contradiction(row, ts):
        return _FeedClassification(
            "unknown", "contradictory_evidence", subscription_status, None, None
        )
    if subscription_status == "confirmed":
        return _classify_confirmed_evidence(row=row, ts=ts, checked_at=checked_at)
    raw_snapshot_age = (checked_at - ts.snapshot_at).total_seconds()
    snapshot_age = round(raw_snapshot_age, 3)
    data_age = (
        round((checked_at - ts.last_seen_data_at).total_seconds(), 3)
        if ts.last_seen_data_at is not None
        else None
    )
    if raw_snapshot_age >= SNAPSHOT_STALE_THRESHOLD_SECONDS:
        return _FeedClassification(
            "stale", "snapshot_stale", subscription_status, snapshot_age, data_age
        )
    return _FeedClassification(
        "unknown",
        _UNCONFIRMED_REASONS[subscription_status],
        subscription_status,
        snapshot_age,
        data_age,
    )


def _serialize_feed_entry(
    row: InstrumentFeedHealthRow,
    classification: _FeedClassification,
    checked_at: datetime,
) -> JsonObject:
    """Serialize one classified feed-health row without relaying raw errors.

    Args:
        row: Persisted feed-health row from the repository.
        classification: Derived verdict and ages for ``row``.
        checked_at: Server UTC instant when health was evaluated.

    Returns:
        JSON-safe per-feed dictionary with unambiguous timestamps and status.
    """
    return {
        "coordinator": row["coordinator"],
        "exchange": row["exchange"],
        "channel": row["channel"],
        "symbol": row["symbol"],
        "status": classification.status,
        "reason": classification.reason,
        "subscription_status": classification.subscription_status,
        "observed": True,
        "snapshot_at": _format_timestamp(row["snapshot_at"]),
        "last_seen_data_at": _format_timestamp(row["last_seen_data_at"]),
        "checked_at": checked_at.isoformat(),
        "snapshot_age_seconds": classification.snapshot_age_seconds,
        "data_age_seconds": classification.data_age_seconds,
    }


def _build_unmatched_feed(filters: _QueryFilters, checked_at: datetime) -> JsonObject:
    """Build an explicit ``unknown`` entry when no persisted row matches.

    Args:
        filters: Normalized query filters that matched zero rows.
        checked_at: Server UTC instant when health was evaluated.

    Returns:
        Synthetic ``unknown`` feed object keeping missing data visible.
    """
    return {
        "coordinator": None,
        "exchange": filters.exchange,
        "channel": filters.channel,
        "symbol": filters.symbol,
        "status": "unknown",
        "reason": "no_matching_feed",
        "subscription_status": None,
        "observed": False,
        "snapshot_at": None,
        "last_seen_data_at": None,
        "checked_at": checked_at.isoformat(),
        "snapshot_age_seconds": None,
        "data_age_seconds": None,
    }


def _serialize_candle_build_lag(
    snapshots: list[FeedLagSnapshot],
    exchange_filter: str | None,
) -> list[JsonValue]:
    """Project live trade-candle build lag snapshots matching ``exchange_filter``.

    Args:
        snapshots: Current per-exchange feed-lag snapshots from heartbeats.
        exchange_filter: Optional normalized exchange filter.

    Returns:
        Deterministically ordered list of serialized candle-build lag entries.
    """
    matched = [
        item
        for item in sorted(snapshots, key=lambda snap: snap.exchange)
        if exchange_filter is None or item.exchange == exchange_filter
    ]
    return [
        {
            "exchange": item.exchange,
            "status": item.status.value,
            "lag_seconds": item.lag_seconds,
            "completed_through": item.completed_through.isoformat(),
            "heartbeat_at": item.heartbeat_at.isoformat(),
            "threshold_seconds": item.threshold_seconds,
            "duration_seconds": item.duration_seconds,
        }
        for item in matched
    ]


def _build_health_envelope(
    rows: list[InstrumentFeedHealthRow],
    filters: _QueryFilters,
    checked_at: datetime,
    candle_build_lag: list[JsonValue],
) -> CallToolResult:
    """Filter, order, classify, bound, and wrap feed-health rows into an envelope.

    Args:
        rows: All feed-health rows returned for ``filters.exchange``.
        filters: Validated query filters and limit.
        checked_at: Server UTC instant captured after the repository read.
        candle_build_lag: Serialized per-exchange trade-candle build lag items.

    Returns:
        Canonical success :class:`CallToolResult` envelope.
    """
    filtered = [
        row
        for row in rows
        if (filters.channel is None or row["channel"] == filters.channel)
        and (filters.symbol is None or row["symbol"] == filters.symbol)
    ]
    ordered = sorted(
        filtered,
        key=lambda row: (row["exchange"], row["channel"], row["symbol"], row["coordinator"]),
    )
    thresholds: JsonObject = {
        "snapshot_stale_after_seconds": SNAPSHOT_STALE_THRESHOLD_SECONDS,
        "data_stale_after_seconds": DATA_STALE_THRESHOLD_SECONDS,
    }
    applied_filters: JsonObject = {
        "exchange": filters.exchange,
        "channel": filters.channel,
        "symbol": filters.symbol,
    }
    if not ordered:
        unmatched_feeds: list[JsonValue] = [_build_unmatched_feed(filters, checked_at)]
        empty_details: JsonObject = {
            "checked_at": checked_at.isoformat(),
            "filters": applied_filters,
            "thresholds": thresholds,
            "counts": {"healthy": 0, "stale": 0, "unknown": 1},
            "total_count": 0,
            "returned_count": 1,
            "limit": filters.limit,
            "truncated": False,
            "candle_build_lag": candle_build_lag,
            "feeds": unmatched_feeds,
        }
        return to_call_tool_result(
            success=True,
            error_code=None,
            message="No persisted feed-health rows matched the requested filters; status is unknown.",
            details=cast(JsonObject, sanitize_output(empty_details)),
        )
    classified = [(row, _classify_feed_row(row, checked_at)) for row in ordered]
    counts: dict[str, int] = {"healthy": 0, "stale": 0, "unknown": 0}
    for _, classification in classified:
        counts[classification.status] += 1
    returned: list[JsonValue] = [
        _serialize_feed_entry(row, classification, checked_at)
        for row, classification in classified[: filters.limit]
    ]
    total_count = len(classified)
    truncated = total_count > len(returned)
    counts_text = (
        f"{counts['healthy']} healthy, {counts['stale']} stale, {counts['unknown']} unknown"
    )
    if truncated:
        message = (
            f"Returned {len(returned)} of {total_count} matching feeds "
            f"(truncated; {counts_text}). "
            "Narrow filters with exchange, channel, or symbol."
        )
    else:
        message = f"Returned {len(returned)} of {total_count} matching feeds ({counts_text})."
    result_details: JsonObject = {
        "checked_at": checked_at.isoformat(),
        "filters": applied_filters,
        "thresholds": thresholds,
        "counts": {
            "healthy": counts["healthy"],
            "stale": counts["stale"],
            "unknown": counts["unknown"],
        },
        "total_count": total_count,
        "returned_count": len(returned),
        "limit": filters.limit,
        "truncated": truncated,
        "candle_build_lag": candle_build_lag,
        "feeds": returned,
    }
    return to_call_tool_result(
        success=True,
        error_code=None,
        message=message,
        details=cast(JsonObject, sanitize_output(result_details)),
    )


async def _describe_market_data_health(
    repo: Repository,
    filters: _QueryFilters,
    feed_lag_getter: Callable[[], list[FeedLagSnapshot]],
) -> CallToolResult:
    """Query persisted feed-health rows without dropping stale snapshots.

    Args:
        repo: Active repository providing ``list_instrument_feed_health``.
        filters: Validated query filters and output bound.
        feed_lag_getter: Zero-arg callable returning live feed-lag snapshots.

    Returns:
        Canonical MCP tool result envelope.
    """
    rows = await repo.list_instrument_feed_health(
        exchange=filters.exchange,
        fresh_within_seconds=None,
    )
    checked_at = datetime.now(UTC)
    candle_build_lag = _serialize_candle_build_lag(feed_lag_getter(), filters.exchange)
    return _build_health_envelope(rows, filters, checked_at, candle_build_lag)


def register_market_data_health_tools(
    mcp_server: MCPServer,
    *,
    repository_getter: Callable[[], Repository | None],
    claims_getter: Callable[[], TokenClaims],
    feed_lag_getter: Callable[[], list[FeedLagSnapshot]] = get_active_feed_lag_snapshots,
) -> None:
    """Register the read-only ``market_data_health`` MCP tool.

    Args:
        mcp_server: The :class:`MCPServer` hosting Snapper's authenticated tools.
        repository_getter: Zero-arg callable returning the active
            :class:`Repository` singleton, or ``None`` before lifespan startup.
        claims_getter: Zero-arg callable returning authenticated
            :class:`TokenClaims` for the current call.
        feed_lag_getter: Zero-arg callable returning live trade-candle build lag
            snapshots from recent feed heartbeats.
    """
    read_only = ToolAnnotations(
        read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=False
    )

    @mcp_server.tool(annotations=read_only)
    async def market_data_health(
        exchange: str | None = None,
        channel: str | None = None,
        symbol: str | None = None,
        limit: int = DEFAULT_MARKET_DATA_HEALTH_LIMIT,
    ) -> CallToolResult:
        """Inspect persisted per-feed market-data health without external calls.

        Reads current-state subscription health snapshots from
        ``instrument_feed_health`` (never dropping stale rows and never making
        live HTTP or venue requests). Classifies each feed explicitly as
        ``healthy``, ``stale``, or ``unknown`` with a stable machine-readable
        ``reason`` using explicit UTC thresholds:

        - ``snapshot_stale_after_seconds`` = 90 s (3 x 30 s flush interval).
        - ``data_stale_after_seconds`` = 300 s (tracker data-liveness window).

        ``snapshot_at`` is the publisher snapshot time. ``last_seen_data_at``
        records receipt at Snapper. ``checked_at`` is the evaluation time.
        The source does not record venue event time. A healthy subscription
        alone cannot establish that an exchange quote is current.

        Missing or unmatched queries stay visible as a single ``unknown``
        entry (``reason="no_matching_feed"``, ``observed=false``). Stale
        snapshots, silent confirmed feeds, pending or failed subscriptions,
        naive/future timestamps, and contradictory rows are never marked
        ``healthy``. Raw error text (``last_error``), logs, secrets, and
        inferred prices or rates are never emitted.

        Requires :data:`Permission.READ_SYSTEM_STATUS`.

        Args:
            exchange: Optional venue exchange filter (normalized to lowercase,
                e.g. ``kraken``, ``kraken_futures``, ``kraken_equities``).
            channel: Optional feed channel filter (e.g. ``ticker``, ``trade``,
                ``ohlc:1m``).
            symbol: Optional wire-format instrument symbol filter matching
                ``instrument_feed_health.symbol`` (e.g. ``BTC/USD``,
                ``PI_XBTUSD``).
            limit: Maximum number of feed entries to return (default 50,
                clamped to 200). Must be a positive integer.

        Returns:
            Canonical MCP envelope containing ``checked_at``, applied
            ``filters``, ``thresholds``, full-match ``counts``,
            ``total_count``, ``returned_count``, ``limit``, ``truncated``,
            per-exchange ``candle_build_lag`` snapshots, and deterministically
            ordered ``feeds``.
        """
        claims = claims_getter()
        if not has_effective_permission(
            role=claims.role,
            token_permissions=claims.permissions,
            permission_scope_version=claims.permission_scope_version,
            permission=Permission.READ_SYSTEM_STATUS,
        ):
            return to_call_tool_result(
                success=False,
                error_code="permission_denied",
                message=(
                    f"Tool requires permission '{Permission.READ_SYSTEM_STATUS.value}' "
                    f"which is not granted to this '{claims.role.value}' token."
                ),
                details={},
            )
        repo = repository_getter()
        if repo is None:
            return to_call_tool_result(
                success=False,
                error_code="service_unavailable",
                message=(
                    "Repository not yet initialized; MCP tool dispatched before lifespan startup."
                ),
                details={},
            )
        filters = _parse_query_filters(
            exchange=exchange,
            channel=channel,
            symbol=symbol,
            limit=limit,
        )
        if isinstance(filters, CallToolResult):
            return filters
        return await _describe_market_data_health(repo, filters, feed_lag_getter)
