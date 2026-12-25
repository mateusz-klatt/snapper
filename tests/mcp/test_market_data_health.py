"""Tests for the read-only ``market_data_health`` MCP tool.

Covers registration metadata, central catalog and per-call RBAC
enforcement, input validation and normalization, explicit staleness
thresholds, missing/no-match ``unknown`` visibility, evidence guards
(unrecognized status, naive/future/contradictory timestamps, negative
retries, unconfirmed/failed subscriptions), error redaction, output
sanitization, deterministic ordering and bounded truncation, real SQLite
repository reads, and full HTTP/ASGI transport composition including
bearer auth and rate limiting.
"""

import json
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock
from unittest.mock import patch
from uuid import uuid7

import pytest
from limits import parse
from mcp.server import MCPServer
from mcp.types import CallToolResult
from mcp.types import TextContent
from starlette.testclient import TestClient
from starlette.types import ASGIApp

from snapper.application.market_data_watchdog.feed_lag import FeedLagSnapshot
from snapper.application.market_data_watchdog.feed_lag import FeedLagSnapshotStatus
from snapper.application.services.settings import SettingsService
from snapper.auth.domain.permissions import ROLE_PERMISSIONS
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import TokenClaims
from snapper.auth.tokens import VerifyOutcome
from snapper.core.json_types import JsonObject
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import InstrumentFeedHealthRow
from snapper.data.repository_types import InstrumentFeedHealthUpsertRow
from snapper.mcp import market_data_health as health_module
from snapper.mcp import server as mcp_server_module
from snapper.mcp.market_data_health import DATA_STALE_THRESHOLD_SECONDS
from snapper.mcp.market_data_health import DEFAULT_MARKET_DATA_HEALTH_LIMIT
from snapper.mcp.market_data_health import MAX_MARKET_DATA_HEALTH_LIMIT
from snapper.mcp.market_data_health import SNAPSHOT_STALE_THRESHOLD_SECONDS
from snapper.mcp.rate_limiting import PrincipalRateLimitMiddleware
from snapper.mcp.server import TOKEN_CLAIMS_CTX
from snapper.mcp.server import PermissionAwareMCPServer
from snapper.mcp.server import build_mcp_app
from snapper.mcp.server import get_current_claims
from snapper.mcp.tools import register_mcp_tools
from snapper.server.rate_limiting import limiter
from tests.mcp.raw_dispatch import call_raw_tool

_NOW = datetime(2026, 6, 3, 12, 0, 30, tzinfo=UTC)
_SNAPSHOT_FRESH = _NOW - timedelta(seconds=10)
_DATA_FRESH = _NOW - timedelta(seconds=15)
_CONFIRMED_FRESH = _NOW - timedelta(seconds=20)
_REQUESTED_FRESH = _NOW - timedelta(seconds=25)
_HTTP_ACCEPT = "application/json, text/event-stream"
_TEST_BEARER = "dummy.health.bearer.token"


@pytest.fixture
def enabled_limiter() -> Iterator[None]:
    """Re-enable the shared slowapi limiter for one transport rate-limit test."""
    previous = limiter.enabled
    limiter.enabled = True
    yield
    limiter.enabled = previous


class _TightRateLimitMiddleware(PrincipalRateLimitMiddleware):
    """Test subclass applying a 1/minute per-token billable quota."""

    def __init__(self, app: ASGIApp) -> None:
        """Bind a 1/minute billable limit to the downstream app.

        Args:
            app: Downstream ASGI application.
        """
        super().__init__(app, rate_limit_item=parse("1/minute"))


def _make_claims(
    role: UserRole = UserRole.AI_DELEGATE,
    permissions: list[str] | None = None,
    permission_scope_version: int = 4,
) -> TokenClaims:
    """Build authenticated token claims for one MCP test principal.

    Args:
        role: Named Snapper role ceiling.
        permissions: Explicit token permission strings, or ``None`` for full role.
        permission_scope_version: Permission-scope compatibility version.

    Returns:
        Constructed :class:`TokenClaims`.
    """
    now = int(_NOW.timestamp())
    return TokenClaims(
        sub=f"{role.value}-user",
        username=f"{role.value}-health-test",
        role=role,
        permissions=permissions,
        permission_scope_version=permission_scope_version,
        exp=now + 3600,
        iat=now,
        jti=f"jti-{uuid7()}",
        sid=f"sid-{uuid7()}",
        user_public_id=f"user-{uuid7()}",
        operator_public_ids=["op-1"],
        primary_operator_public_id="op-1",
    )


def _feed_row(
    *,
    exchange: str = "kraken",
    channel: str = "ticker",
    symbol: str = "BTC/USD",
    overrides: dict[str, object] | None = None,
) -> InstrumentFeedHealthRow:
    """Build one persisted feed-health row with optional field overrides.

    Args:
        exchange: Lowercase exchange identifier.
        channel: Feed channel key.
        symbol: Wire-format symbol.
        overrides: Optional field replacements applied to the base healthy row.

    Returns:
        :class:`InstrumentFeedHealthRow` suitable for repository doubles.
    """
    base: dict[str, object] = {
        "coordinator": "coord-0",
        "exchange": exchange,
        "channel": channel,
        "symbol": symbol,
        "status": "confirmed",
        "requested_at": _REQUESTED_FRESH,
        "confirmed_at": _CONFIRMED_FRESH,
        "last_seen_data_at": _DATA_FRESH,
        "last_error": None,
        "retry_count": 0,
        "snapshot_at": _SNAPSHOT_FRESH,
    }
    if overrides is not None:
        base.update(overrides)
    return cast(InstrumentFeedHealthRow, base)


def _mock_repo(rows: list[InstrumentFeedHealthRow]) -> MagicMock:
    """Build a repository double returning ``rows`` from ``list_instrument_feed_health``.

    Args:
        rows: Feed-health rows returned by the mock repository.

    Returns:
        Configured :class:`MagicMock` matching :class:`Repository`.
    """
    repo = MagicMock(spec=Repository)
    repo.list_instrument_feed_health = AsyncMock(return_value=rows)
    return repo


def _build_server(
    *,
    repository: Repository | None,
    claims: TokenClaims | None = None,
) -> PermissionAwareMCPServer:
    """Register the full production MCP catalog on a permission-aware server.

    Args:
        repository: Repository instance or ``None`` for pre-lifespan state.
        claims: Claims returned when invoked without ``TOKEN_CLAIMS_CTX``.

    Returns:
        Configured :class:`PermissionAwareMCPServer`.
    """
    server = PermissionAwareMCPServer("market-data-health-test")
    resolved_claims = claims or _make_claims()
    register_mcp_tools(
        server,
        repository_getter=lambda: repository,
        caps_enforcer_getter=lambda: None,
        claims_getter=lambda: resolved_claims,
    )
    return server


def _decode(result: object) -> tuple[CallToolResult, str, JsonObject]:
    """Decode one canonical MCP tool envelope along with its raw JSON text.

    Args:
        result: Raw value returned by :func:`call_raw_tool`.

    Returns:
        Tuple of ``(CallToolResult, raw_json_text, parsed_envelope)``.
    """
    assert isinstance(result, CallToolResult)
    assert len(result.content) == 1
    first = result.content[0]
    assert isinstance(first, TextContent)
    envelope = cast(JsonObject, json.loads(first.text))
    return result, first.text, envelope


def _pin_clock(monkeypatch: pytest.MonkeyPatch, now: datetime = _NOW) -> None:
    """Pin ``datetime.now`` inside :mod:`snapper.mcp.market_data_health`.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        now: Fixed UTC instant returned by ``datetime.now``.
    """
    monkeypatch.setattr(health_module, "datetime", Mock(now=Mock(return_value=now)))


def _parse_http_jsonrpc(response_text: str, content_type: str) -> JsonObject:
    """Decode a JSON-RPC response from either JSON or SSE Streamable HTTP.

    Args:
        response_text: Raw HTTP response body.
        content_type: HTTP ``Content-Type`` header value.

    Returns:
        Parsed ``result`` JSON object.
    """
    body = response_text
    if content_type.startswith("text/event-stream"):
        body = next(
            line.removeprefix("data: ") for line in body.splitlines() if line.startswith("data: ")
        )
    envelope = cast(JsonObject, json.loads(body))
    result = envelope["result"]
    assert isinstance(result, dict)
    return result


@pytest.mark.asyncio
async def test_tool_metadata_annotations_and_schema() -> None:
    """The registered tool declares read-only, closed-world metadata and bounded inputs.

    Given: The complete production MCP tool registration on MCPServer.
    When: Tool descriptors are inspected via the unfiltered catalog.
    Then: market_data_health carries read_only_hint=True, open_world_hint=False,
        and the Snapper exchange/channel/symbol/limit input schema.
    """
    server: MCPServer[None] = MCPServer("metadata-test")
    register_mcp_tools(
        server,
        repository_getter=lambda: None,
        caps_enforcer_getter=lambda: None,
        claims_getter=get_current_claims,
    )

    tool = next(item for item in await server.list_tools() if item.name == "market_data_health")

    assert tool.annotations is not None
    assert tool.annotations.read_only_hint is True
    assert tool.annotations.destructive_hint is False
    assert tool.annotations.idempotent_hint is True
    assert tool.annotations.open_world_hint is False
    properties = tool.input_schema["properties"]
    assert set(properties) == {"exchange", "channel", "symbol", "limit"}
    assert properties["limit"]["default"] == DEFAULT_MARKET_DATA_HEALTH_LIMIT


@pytest.mark.asyncio
@pytest.mark.parametrize("role", list(UserRole))
async def test_role_catalog_visibility_and_call_enforcement(role: UserRole) -> None:
    """Catalog visibility and per-call authorization preserve existing role ceilings.

    Given: Authenticated claims for each Snapper UserRole, including forged full claims
        for roles lacking READ_SYSTEM_STATUS.
    When: Each role lists tools and invokes market_data_health directly.
    Then: Roles holding READ_SYSTEM_STATUS see and execute the tool, while AI_RESEARCHER
        neither sees nor executes it.
    """
    expected_allowed = Permission.READ_SYSTEM_STATUS in ROLE_PERMISSIONS[role]
    claims = _make_claims(role=role, permissions=[perm.value for perm in Permission])
    repo = _mock_repo([])
    server = _build_server(repository=cast(Repository, repo), claims=claims)

    ctx_token = TOKEN_CLAIMS_CTX.set(claims)
    try:
        visible_names = {tool.name for tool in await server.list_tools()}
    finally:
        TOKEN_CLAIMS_CTX.reset(ctx_token)

    assert ("market_data_health" in visible_names) is expected_allowed

    raw, _, envelope = _decode(await call_raw_tool(server, "market_data_health", {}))
    if expected_allowed:
        assert raw.is_error is False
        assert envelope["success"] is True
        repo.list_instrument_feed_health.assert_awaited_once_with(
            exchange=None,
            fresh_within_seconds=None,
        )
    else:
        assert raw.is_error is True
        assert envelope["success"] is False
        assert envelope["error_code"] == "permission_denied"
        repo.list_instrument_feed_health.assert_not_awaited()


@pytest.mark.asyncio
async def test_narrow_token_without_read_system_status_denied_before_repo_access() -> None:
    """A narrowed token without READ_SYSTEM_STATUS is hidden and refused before repo access.

    Given: An AI_DELEGATE token narrowed to READ_MARKET_DATA only.
    When: The token lists tools and directly invokes market_data_health.
    Then: The tool is omitted from the catalog, direct execution returns permission_denied,
        and repository_getter is never called.
    """
    claims = _make_claims(
        role=UserRole.AI_DELEGATE,
        permissions=[Permission.READ_MARKET_DATA.value],
    )
    repo_getter = MagicMock(return_value=_mock_repo([]))
    server = PermissionAwareMCPServer("narrow-token-test")
    register_mcp_tools(
        server,
        repository_getter=repo_getter,
        caps_enforcer_getter=lambda: None,
        claims_getter=lambda: claims,
    )

    ctx_token = TOKEN_CLAIMS_CTX.set(claims)
    try:
        visible_names = {tool.name for tool in await server.list_tools()}
    finally:
        TOKEN_CLAIMS_CTX.reset(ctx_token)

    raw, _, envelope = _decode(await call_raw_tool(server, "market_data_health", {}))

    assert "market_data_health" not in visible_names
    assert raw.is_error is True
    assert envelope["success"] is False
    assert envelope["error_code"] == "permission_denied"
    assert repo_getter.call_count == 0


@pytest.mark.asyncio
async def test_uninitialized_repository_returns_service_unavailable() -> None:
    """An authorized call before lifespan startup receives service_unavailable.

    Given: A permitted AI_DELEGATE caller and an uninitialized repository getter.
    When: market_data_health is called.
    Then: The tool returns the canonical service_unavailable error envelope.
    """
    server = _build_server(repository=None)

    raw, _, envelope = _decode(await call_raw_tool(server, "market_data_health", {}))

    assert raw.is_error is True
    assert envelope["success"] is False
    assert envelope["error_code"] == "service_unavailable"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("arguments", "expected_field"),
    [
        ({"limit": 0}, "limit"),
        ({"limit": -3}, "limit"),
        ({"exchange": ""}, "exchange"),
        ({"exchange": "   "}, "exchange"),
        ({"channel": "   "}, "channel"),
        ({"exchange": "a" * 33}, "exchange"),
        ({"channel": "b" * 65}, "channel"),
        ({"symbol": "c" * 65}, "symbol"),
        ({"symbol": "ETH\x00USD"}, "symbol"),
        ({"symbol": "   "}, "symbol"),
    ],
)
async def test_invalid_arguments_return_invalid_argument_envelope(
    arguments: dict[str, object],
    expected_field: str,
) -> None:
    """Invalid limits or blank filters fail cleanly before touching the repository.

    Given: A permitted caller supplying a non-positive limit or blank string filter.
    When: market_data_health validates its inputs.
    Then: It returns invalid_argument without querying the repository.
    """
    repo = _mock_repo([])
    server = _build_server(repository=cast(Repository, repo))

    raw, _, envelope = _decode(await call_raw_tool(server, "market_data_health", arguments))

    assert raw.is_error is True
    assert envelope["success"] is False
    assert envelope["error_code"] == "invalid_argument"
    details = cast(JsonObject, envelope["details"])
    if expected_field == "limit":
        assert details["max_limit"] == MAX_MARKET_DATA_HEALTH_LIMIT
    else:
        assert details["field"] == expected_field
    repo.list_instrument_feed_health.assert_not_awaited()


@pytest.mark.asyncio
async def test_filter_normalization_and_no_match_returns_explicit_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Missing or unmatched feed queries stay explicitly visible as unknown.

    Given: Mixed-case exchange and padded channel/symbol filters with no matching rows.
    When: market_data_health queries the repository.
    Then: Exchange is normalized to lowercase, fresh_within_seconds is None, and a single
        unobserved unknown feed entry with reason no_matching_feed is returned.
    """
    _pin_clock(monkeypatch)
    repo = _mock_repo([_feed_row(exchange="kraken", channel="trade", symbol="ETH/USD")])
    server = _build_server(repository=cast(Repository, repo))

    raw, _, envelope = _decode(
        await call_raw_tool(
            server,
            "market_data_health",
            {"exchange": "  Kraken  ", "channel": " ticker ", "symbol": " BTC/USD "},
        )
    )

    assert raw.is_error is False
    assert envelope["success"] is True
    repo.list_instrument_feed_health.assert_awaited_once_with(
        exchange="kraken",
        fresh_within_seconds=None,
    )
    details = cast(JsonObject, envelope["details"])
    assert details["checked_at"] == _NOW.isoformat()
    assert details["filters"] == {
        "exchange": "kraken",
        "channel": "ticker",
        "symbol": "BTC/USD",
    }
    assert details["thresholds"] == {
        "snapshot_stale_after_seconds": SNAPSHOT_STALE_THRESHOLD_SECONDS,
        "data_stale_after_seconds": DATA_STALE_THRESHOLD_SECONDS,
    }
    assert details["counts"] == {"healthy": 0, "stale": 0, "unknown": 1}
    assert details["total_count"] == 0
    assert details["returned_count"] == 1
    assert details["truncated"] is False
    assert details["feeds"] == [
        {
            "coordinator": None,
            "exchange": "kraken",
            "channel": "ticker",
            "symbol": "BTC/USD",
            "status": "unknown",
            "reason": "no_matching_feed",
            "subscription_status": None,
            "observed": False,
            "snapshot_at": None,
            "last_seen_data_at": None,
            "checked_at": _NOW.isoformat(),
            "snapshot_age_seconds": None,
            "data_age_seconds": None,
        }
    ]


@pytest.mark.asyncio
async def test_healthy_confirmed_feed_and_timezone_normalization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A confirmed fresh feed with aware timestamps classifies as healthy in UTC.

    Given: A confirmed row with non-UTC offset timestamps inside both freshness thresholds.
    When: market_data_health evaluates the row.
    Then: The feed is classified healthy with UTC ISO timestamps, numeric ages, and no
        prices, rates, or raw error fields.
    """
    _pin_clock(monkeypatch)
    plus_two = timezone(timedelta(hours=2))
    row = _feed_row(
        overrides={
            "requested_at": (_NOW - timedelta(seconds=330)).astimezone(plus_two),
            "confirmed_at": (_NOW - timedelta(seconds=325)).astimezone(plus_two),
            "last_seen_data_at": (_NOW - timedelta(seconds=299)).astimezone(plus_two),
            "snapshot_at": (_NOW - timedelta(seconds=89)).astimezone(plus_two),
        }
    )
    repo = _mock_repo([row])
    server = _build_server(repository=cast(Repository, repo))

    raw, _, envelope = _decode(await call_raw_tool(server, "market_data_health", {}))

    assert raw.is_error is False
    assert envelope["success"] is True
    details = cast(JsonObject, envelope["details"])
    assert details["counts"] == {"healthy": 1, "stale": 0, "unknown": 0}
    feeds = cast(list[JsonObject], details["feeds"])
    assert feeds == [
        {
            "coordinator": "coord-0",
            "exchange": "kraken",
            "channel": "ticker",
            "symbol": "BTC/USD",
            "status": "healthy",
            "reason": "fresh_confirmed_feed",
            "subscription_status": "confirmed",
            "observed": True,
            "snapshot_at": (_NOW - timedelta(seconds=89)).isoformat(),
            "last_seen_data_at": (_NOW - timedelta(seconds=299)).isoformat(),
            "checked_at": _NOW.isoformat(),
            "snapshot_age_seconds": 89.0,
            "data_age_seconds": 299.0,
        }
    ]
    forbidden_keys = {"price", "rate", "last_error", "close", "bid", "ask"}
    assert forbidden_keys.isdisjoint(feeds[0])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("overrides", "expected_reason", "expected_sub_status", "expect_data_age"),
    [
        pytest.param(
            {
                "status": "confirmed",
                "snapshot_at": _NOW - timedelta(seconds=SNAPSHOT_STALE_THRESHOLD_SECONDS),
                "requested_at": _NOW - timedelta(seconds=120),
                "confirmed_at": _NOW - timedelta(seconds=110),
                "last_seen_data_at": _NOW - timedelta(seconds=100),
            },
            "snapshot_stale",
            "confirmed",
            True,
            id="confirmed-snapshot-at-threshold-with-data",
        ),
        pytest.param(
            {
                "status": "confirmed",
                "snapshot_at": _NOW - timedelta(seconds=SNAPSHOT_STALE_THRESHOLD_SECONDS),
                "requested_at": _NOW - timedelta(seconds=120),
                "confirmed_at": _NOW - timedelta(seconds=110),
                "last_seen_data_at": None,
            },
            "snapshot_stale",
            "confirmed",
            False,
            id="confirmed-snapshot-at-threshold-without-data",
        ),
        pytest.param(
            {
                "status": "confirmed",
                "snapshot_at": _NOW - timedelta(seconds=10),
                "requested_at": _NOW - timedelta(seconds=400),
                "confirmed_at": _NOW - timedelta(seconds=350),
                "last_seen_data_at": _NOW - timedelta(seconds=DATA_STALE_THRESHOLD_SECONDS),
            },
            "data_stale",
            "confirmed",
            True,
            id="confirmed-data-at-threshold",
        ),
        pytest.param(
            {
                "status": "confirmed",
                "snapshot_at": _NOW - timedelta(seconds=10),
                "requested_at": _NOW - timedelta(seconds=400),
                "confirmed_at": _NOW - timedelta(seconds=DATA_STALE_THRESHOLD_SECONDS),
                "last_seen_data_at": None,
            },
            "data_stale",
            "confirmed",
            False,
            id="confirmed-no-data-at-threshold",
        ),
        pytest.param(
            {
                "status": "pending",
                "snapshot_at": _NOW - timedelta(seconds=SNAPSHOT_STALE_THRESHOLD_SECONDS),
                "requested_at": _NOW - timedelta(seconds=120),
                "confirmed_at": None,
                "last_seen_data_at": None,
            },
            "snapshot_stale",
            "pending",
            False,
            id="pending-snapshot-at-threshold-without-data",
        ),
        pytest.param(
            {
                "status": "failed",
                "snapshot_at": _NOW - timedelta(seconds=SNAPSHOT_STALE_THRESHOLD_SECONDS),
                "requested_at": _NOW - timedelta(seconds=120),
                "confirmed_at": _NOW - timedelta(seconds=115),
                "last_seen_data_at": _NOW - timedelta(seconds=110),
                "last_error": "RAW_STALE_ERROR_MUST_NOT_LEAK",
            },
            "snapshot_stale",
            "failed",
            True,
            id="failed-snapshot-at-threshold-with-data",
        ),
    ],
)
async def test_stale_thresholds_retain_rows_and_never_mark_stale_healthy(
    monkeypatch: pytest.MonkeyPatch,
    overrides: dict[str, object],
    expected_reason: str,
    expected_sub_status: str,
    expect_data_age: bool,
) -> None:
    """Stale observations and silent feeds remain visible as stale and never healthy.

    Given: A persisted row crossing either the 90 s snapshot or 300 s data threshold.
    When: market_data_health evaluates the row.
    Then: The row is kept (never dropped), classified stale with the exact reason,
        and never relays raw error text.
    """
    _pin_clock(monkeypatch)
    repo = _mock_repo([_feed_row(overrides=overrides)])
    server = _build_server(repository=cast(Repository, repo))

    raw, raw_text, envelope = _decode(await call_raw_tool(server, "market_data_health", {}))

    assert raw.is_error is False
    assert "RAW_STALE_ERROR_MUST_NOT_LEAK" not in raw_text
    details = cast(JsonObject, envelope["details"])
    assert details["counts"] == {"healthy": 0, "stale": 1, "unknown": 0}
    feed = cast(list[JsonObject], details["feeds"])[0]
    assert feed["status"] == "stale"
    assert feed["reason"] == expected_reason
    assert feed["subscription_status"] == expected_sub_status
    assert (feed["data_age_seconds"] is not None) is expect_data_age


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("overrides", "expected_reason", "expected_sub_status"),
    [
        pytest.param(
            {"last_seen_data_at": _CONFIRMED_FRESH - timedelta(seconds=1)},
            "awaiting_current_data",
            "confirmed",
            id="prior-receipt-does-not-prove-reconfirmed-feed-is-live",
        ),
        pytest.param(
            {
                "status": "confirmed",
                "confirmed_at": _NOW - timedelta(seconds=20),
                "last_seen_data_at": None,
            },
            "no_data_observed",
            "confirmed",
            id="confirmed-awaiting-first-datum",
        ),
        pytest.param(
            {
                "status": "pending",
                "confirmed_at": None,
                "last_seen_data_at": None,
            },
            "subscription_pending",
            "pending",
            id="pending-without-prior-data",
        ),
        pytest.param(
            {
                "status": "pending",
                "requested_at": _NOW - timedelta(seconds=15),
                "confirmed_at": _NOW - timedelta(seconds=50),
                "last_seen_data_at": _NOW - timedelta(seconds=40),
            },
            "subscription_pending",
            "pending",
            id="pending-dark-recovery-with-prior-data",
        ),
        pytest.param(
            {
                "status": "failed",
                "confirmed_at": None,
                "last_seen_data_at": None,
                "last_error": "SECRET_API_KEY_LEAK traceback line 42",
                "retry_count": 3,
            },
            "subscription_failed",
            "failed",
            id="failed-without-data-redacts-error",
        ),
        pytest.param(
            {
                "status": "failed",
                "confirmed_at": _NOW - timedelta(seconds=40),
                "last_seen_data_at": _NOW - timedelta(seconds=20),
                "last_error": "SECRET_API_KEY_LEAK proxy auth",
                "retry_count": 1,
            },
            "subscription_failed",
            "failed",
            id="failed-with-recent-data-still-not-healthy",
        ),
    ],
)
async def test_unconfirmed_and_unsuccessful_subscriptions_are_unknown_and_redact_errors(
    monkeypatch: pytest.MonkeyPatch,
    overrides: dict[str, object],
    expected_reason: str,
    expected_sub_status: str,
) -> None:
    """Unsuccessful or un-fed subscriptions classify as unknown and hide raw errors.

    Given: A fresh snapshot row that is un-fed, pending, or failed with a raw last_error.
    When: market_data_health evaluates the row.
    Then: The feed is classified unknown with a stable reason and raw error text is absent.
    """
    _pin_clock(monkeypatch)
    repo = _mock_repo([_feed_row(overrides=overrides)])
    server = _build_server(repository=cast(Repository, repo))

    raw, raw_text, envelope = _decode(await call_raw_tool(server, "market_data_health", {}))

    assert raw.is_error is False
    assert "SECRET_API_KEY_LEAK" not in raw_text
    assert "traceback" not in raw_text
    details = cast(JsonObject, envelope["details"])
    assert details["counts"] == {"healthy": 0, "stale": 0, "unknown": 1}
    feed = cast(list[JsonObject], details["feeds"])[0]
    assert feed["status"] == "unknown"
    assert feed["reason"] == expected_reason
    assert feed["subscription_status"] == expected_sub_status
    assert feed["snapshot_age_seconds"] == 10.0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("overrides", "expected_reason", "expected_sub_status"),
    [
        pytest.param(
            {"status": "bogus_raw_state"},
            "unknown_subscription_status",
            None,
            id="unrecognized-status",
        ),
        pytest.param(
            {"snapshot_at": datetime(2026, 6, 3, 12, 0, 20)},
            "invalid_timestamp_evidence",
            "confirmed",
            id="naive-snapshot-at",
        ),
        pytest.param(
            {"requested_at": datetime(2026, 6, 3, 12, 0, 5)},
            "invalid_timestamp_evidence",
            "confirmed",
            id="naive-requested-at",
        ),
        pytest.param(
            {"confirmed_at": datetime(2026, 6, 3, 12, 0, 10)},
            "invalid_timestamp_evidence",
            "confirmed",
            id="naive-confirmed-at",
        ),
        pytest.param(
            {"last_seen_data_at": datetime(2026, 6, 3, 12, 0, 15)},
            "invalid_timestamp_evidence",
            "confirmed",
            id="naive-last-seen-data-at",
        ),
        pytest.param(
            {"snapshot_at": _NOW + timedelta(seconds=5)},
            "future_timestamp",
            "confirmed",
            id="future-snapshot-at",
        ),
        pytest.param(
            {"requested_at": _NOW + timedelta(seconds=5)},
            "future_timestamp",
            "confirmed",
            id="future-requested-at",
        ),
        pytest.param(
            {"confirmed_at": _NOW + timedelta(seconds=5)},
            "future_timestamp",
            "confirmed",
            id="future-confirmed-at",
        ),
        pytest.param(
            {"last_seen_data_at": _NOW + timedelta(seconds=5)},
            "future_timestamp",
            "confirmed",
            id="future-last-seen-data-at",
        ),
        pytest.param(
            {"retry_count": -1},
            "contradictory_evidence",
            "confirmed",
            id="negative-retry-count",
        ),
        pytest.param(
            {"requested_at": _SNAPSHOT_FRESH + timedelta(seconds=1)},
            "contradictory_evidence",
            "confirmed",
            id="requested-after-snapshot",
        ),
        pytest.param(
            {"confirmed_at": _SNAPSHOT_FRESH + timedelta(seconds=1)},
            "contradictory_evidence",
            "confirmed",
            id="confirmed-after-snapshot",
        ),
        pytest.param(
            {"last_seen_data_at": _SNAPSHOT_FRESH + timedelta(seconds=1)},
            "contradictory_evidence",
            "confirmed",
            id="data-after-snapshot",
        ),
        pytest.param(
            {"status": "confirmed", "confirmed_at": None},
            "contradictory_evidence",
            "confirmed",
            id="confirmed-without-confirmed-at",
        ),
        pytest.param(
            {
                "status": "confirmed",
                "requested_at": _NOW - timedelta(seconds=15),
                "confirmed_at": _NOW - timedelta(seconds=20),
            },
            "contradictory_evidence",
            "confirmed",
            id="confirmed-before-requested",
        ),
        pytest.param(
            {
                "status": "confirmed",
                "last_error": "RAW_INTERNAL_SECRET_ERROR",
            },
            "contradictory_evidence",
            "confirmed",
            id="confirmed-with-last-error",
        ),
    ],
)
async def test_guards_invalid_future_and_contradictory_evidence(
    monkeypatch: pytest.MonkeyPatch,
    overrides: dict[str, object],
    expected_reason: str,
    expected_sub_status: str | None,
) -> None:
    """Invalid, future, or contradictory evidence fails closed as unknown.

    Given: A persisted row with corrupted status, naive/future timestamps, or conflicting fields.
    When: market_data_health classifies the row.
    Then: The feed is marked unknown with null ages, and raw status/error text is never leaked.
    """
    _pin_clock(monkeypatch)
    repo = _mock_repo([_feed_row(overrides=overrides)])
    server = _build_server(repository=cast(Repository, repo))

    raw, raw_text, envelope = _decode(await call_raw_tool(server, "market_data_health", {}))

    assert raw.is_error is False
    assert "bogus_raw_state" not in raw_text
    assert "RAW_INTERNAL_SECRET_ERROR" not in raw_text
    details = cast(JsonObject, envelope["details"])
    assert details["counts"] == {"healthy": 0, "stale": 0, "unknown": 1}
    feed = cast(list[JsonObject], details["feeds"])[0]
    assert feed["status"] == "unknown"
    assert feed["reason"] == expected_reason
    assert feed["subscription_status"] == expected_sub_status
    assert feed["snapshot_age_seconds"] is None
    assert feed["data_age_seconds"] is None


@pytest.mark.asyncio
async def test_deterministic_ordering_filtering_sanitization_and_truncation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Broad queries are deterministically ordered, sanitized, clamped, and truncated.

    Given: Unordered multi-coordinator rows including healthy, stale, unknown, and hostile text.
    When: market_data_health runs with tight, broad, and exact filters.
    Then: Ordering follows (exchange, channel, symbol, coordinator), truncation reports
        full-match counts, oversized limits clamp to 200, and hostile strings are sanitized.
    """
    _pin_clock(monkeypatch)
    rows = [
        _feed_row(
            exchange="kraken_futures",
            channel="trade",
            symbol="PI_XBTUSD",
            overrides={
                "coordinator": "coord-1",
                "status": "failed",
                "last_error": "hidden",
            },
        ),
        _feed_row(
            exchange="kraken",
            channel="ticker",
            symbol="ETH/USD",
            overrides={
                "coordinator": "coord-0",
                "last_seen_data_at": _NOW - timedelta(seconds=400),
            },
        ),
        _feed_row(
            exchange="kraken",
            channel="ticker",
            symbol="BTC/USD",
            overrides={"coordinator": "coord-1"},
        ),
        _feed_row(
            exchange="kraken",
            channel="ticker",
            symbol="BTC/USD",
            overrides={"coordinator": "coord-0\x00<tag>"},
        ),
    ]
    repo = _mock_repo(rows)
    server = _build_server(repository=cast(Repository, repo))

    _, _, truncated_env = _decode(await call_raw_tool(server, "market_data_health", {"limit": 2}))
    truncated_details = cast(JsonObject, truncated_env["details"])
    assert truncated_details["truncated"] is True
    assert truncated_details["total_count"] == 4
    assert truncated_details["returned_count"] == 2
    assert truncated_details["limit"] == 2
    assert truncated_details["counts"] == {"healthy": 2, "stale": 1, "unknown": 1}
    assert "truncated" in str(truncated_env["message"])
    returned_feeds = cast(list[JsonObject], truncated_details["feeds"])
    assert [
        (f["exchange"], f["channel"], f["symbol"], f["coordinator"]) for f in returned_feeds
    ] == [
        ("kraken", "ticker", "BTC/USD", "coord-0&lt;tag&gt;"),
        ("kraken", "ticker", "BTC/USD", "coord-1"),
    ]

    _, _, clamped_env = _decode(
        await call_raw_tool(
            server,
            "market_data_health",
            {"channel": "ticker", "symbol": "ETH/USD", "limit": 500},
        )
    )
    clamped_details = cast(JsonObject, clamped_env["details"])
    assert clamped_details["limit"] == MAX_MARKET_DATA_HEALTH_LIMIT
    assert clamped_details["truncated"] is False
    assert clamped_details["total_count"] == 1
    assert clamped_details["returned_count"] == 1
    assert clamped_details["counts"] == {"healthy": 0, "stale": 1, "unknown": 0}


@pytest.mark.asyncio
async def test_real_sqlite_repository_end_to_end_read_only(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real SQLite feed-health rows classify accurately without mutating persistence.

    Given: A migrated SQLite repository seeded with healthy, stale, and failed feed rows.
    When: market_data_health is invoked through MCP dispatch.
    Then: All rows including stale snapshots are returned with expected verdicts, raw
        errors are redacted, and persisted rows remain untouched.
    """
    _pin_clock(monkeypatch)
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'feed-health.db').as_posix()}")
    await repo.create_all()
    try:
        upsert_rows: list[InstrumentFeedHealthUpsertRow] = [
            InstrumentFeedHealthUpsertRow(
                coordinator="coord-0",
                exchange="kraken",
                channel="ticker",
                symbol="BTC/USD",
                status="confirmed",
                requested_at=_REQUESTED_FRESH,
                confirmed_at=_CONFIRMED_FRESH,
                last_seen_data_at=_DATA_FRESH,
                last_error=None,
                retry_count=0,
                snapshot_at=_SNAPSHOT_FRESH,
            ),
            InstrumentFeedHealthUpsertRow(
                coordinator="coord-0",
                exchange="kraken",
                channel="ohlc:1m",
                symbol="ETH/USD",
                status="confirmed",
                requested_at=_NOW - timedelta(seconds=600),
                confirmed_at=_NOW - timedelta(seconds=590),
                last_seen_data_at=_NOW - timedelta(seconds=500),
                last_error=None,
                retry_count=0,
                snapshot_at=_NOW - timedelta(seconds=400),
            ),
            InstrumentFeedHealthUpsertRow(
                coordinator="coord-0",
                exchange="kraken",
                channel="trade",
                symbol="SOL/USD",
                status="failed",
                requested_at=_REQUESTED_FRESH,
                confirmed_at=None,
                last_seen_data_at=None,
                last_error="DO_NOT_LEAK_EXCHANGE_REASON",
                retry_count=3,
                snapshot_at=_SNAPSHOT_FRESH,
            ),
        ]
        await repo.upsert_instrument_feed_health(upsert_rows)
        before = await repo.list_instrument_feed_health()
        server = _build_server(repository=repo)

        raw, raw_text, envelope = _decode(
            await call_raw_tool(server, "market_data_health", {"exchange": "kraken"})
        )

        assert raw.is_error is False
        assert envelope["success"] is True
        assert "DO_NOT_LEAK_EXCHANGE_REASON" not in raw_text
        details = cast(JsonObject, envelope["details"])
        assert details["counts"] == {"healthy": 1, "stale": 1, "unknown": 1}
        feeds = cast(list[JsonObject], details["feeds"])
        assert [(f["channel"], f["symbol"], f["status"], f["reason"]) for f in feeds] == [
            ("ohlc:1m", "ETH/USD", "stale", "snapshot_stale"),
            ("ticker", "BTC/USD", "healthy", "fresh_confirmed_feed"),
            ("trade", "SOL/USD", "unknown", "subscription_failed"),
        ]
        assert await repo.list_instrument_feed_health() == before
    finally:
        await repo.engine.dispose()


def test_http_transport_enforces_bearer_auth_rate_limit_and_catalog_visibility(
    enabled_limiter: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mounted MCP HTTP transport applies bearer auth, catalog filtering, and rate limits.

    Given: build_mcp_app with a 1/minute billable limit, an active repository, and both
        permitted and narrowed bearer principals.
    When: tools/list and tools/call for market_data_health run over Streamable HTTP.
    Then: Unauthenticated calls receive 401, narrow tokens hide and refuse the tool,
        permitted tokens succeed, and a second billable call hits 429 rate_limit_exceeded.
    """
    _pin_clock(monkeypatch)
    monkeypatch.setattr(
        mcp_server_module,
        "PrincipalRateLimitMiddleware",
        _TightRateLimitMiddleware,
    )
    settings_svc = Mock(spec=SettingsService)
    settings_svc.ai_integration_enabled = AsyncMock(return_value=True)
    repo = _mock_repo([_feed_row()])
    app = build_mcp_app(
        settings_service_getter=lambda: settings_svc,
        repository_getter=lambda: cast(Repository, repo),
    )

    permitted_claims = _make_claims(
        role=UserRole.AI_DELEGATE,
        permissions=[Permission.READ_SYSTEM_STATUS.value],
    )
    narrow_claims = _make_claims(
        role=UserRole.AI_DELEGATE,
        permissions=[Permission.READ_MARKET_DATA.value],
    )

    with (
        patch("snapper.mcp.server.get_token_manager") as mock_get,
        TestClient(app) as client,
    ):
        unauth = client.post("/", headers={"Accept": _HTTP_ACCEPT}, json={})
        assert unauth.status_code == 401
        assert unauth.json()["error_code"] == "missing_bearer_token"

        token_manager = Mock()
        token_manager.verify_token_with_reason = AsyncMock(
            return_value=VerifyOutcome(claims=narrow_claims, rejection_reason=None)
        )
        mock_get.return_value = token_manager

        narrow_list = client.post(
            "/",
            headers={
                "Accept": _HTTP_ACCEPT,
                "Authorization": f"Bearer {_TEST_BEARER}",
            },
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
        )
        narrow_tools = cast(
            list[JsonObject],
            _parse_http_jsonrpc(narrow_list.text, narrow_list.headers["content-type"])["tools"],
        )
        assert "market_data_health" not in {str(item["name"]) for item in narrow_tools}

        narrow_call = client.post(
            "/",
            headers={
                "Accept": _HTTP_ACCEPT,
                "Authorization": f"Bearer {_TEST_BEARER}",
            },
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "market_data_health", "arguments": {}},
            },
        )
        narrow_result = _parse_http_jsonrpc(narrow_call.text, narrow_call.headers["content-type"])
        assert narrow_result["isError"] is True
        narrow_content = cast(list[JsonObject], narrow_result["content"])
        narrow_envelope = cast(JsonObject, json.loads(str(narrow_content[0]["text"])))
        assert narrow_envelope["error_code"] == "permission_denied"

        token_manager.verify_token_with_reason = AsyncMock(
            return_value=VerifyOutcome(claims=permitted_claims, rejection_reason=None)
        )
        permitted_list = client.post(
            "/",
            headers={
                "Accept": _HTTP_ACCEPT,
                "Authorization": f"Bearer {_TEST_BEARER}",
            },
            json={"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}},
        )
        permitted_tools = cast(
            list[JsonObject],
            _parse_http_jsonrpc(permitted_list.text, permitted_list.headers["content-type"])[
                "tools"
            ],
        )
        assert "market_data_health" in {str(item["name"]) for item in permitted_tools}

        first_call = client.post(
            "/",
            headers={
                "Accept": _HTTP_ACCEPT,
                "Authorization": f"Bearer {_TEST_BEARER}",
            },
            json={
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {"name": "market_data_health", "arguments": {"exchange": "kraken"}},
            },
        )
        assert first_call.status_code == 200
        first_result = _parse_http_jsonrpc(first_call.text, first_call.headers["content-type"])
        assert first_result.get("isError") is not True
        first_content = cast(list[JsonObject], first_result["content"])
        first_envelope = cast(JsonObject, json.loads(str(first_content[0]["text"])))
        assert first_envelope["success"] is True
        first_details = cast(JsonObject, first_envelope["details"])
        assert first_details["counts"] == {"healthy": 1, "stale": 0, "unknown": 0}

        throttled_call = client.post(
            "/",
            headers={
                "Accept": _HTTP_ACCEPT,
                "Authorization": f"Bearer {_TEST_BEARER}",
            },
            json={
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {"name": "market_data_health", "arguments": {"exchange": "kraken"}},
            },
        )
        assert throttled_call.status_code == 429
        assert throttled_call.json()["error_code"] == "rate_limit_exceeded"


@pytest.mark.asyncio
async def test_market_data_health_includes_filtered_candle_build_lag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The MCP envelope reports per-exchange trade-candle build lag snapshots.

    Given: Live feed-lag snapshots for kraken (behind) and walutomat (healthy).
    When: market_data_health is called unfiltered and with exchange="kraken" (both
        when feed rows match and when symbol filter has no match).
    Then: details["candle_build_lag"] exposes sorted per-exchange lag telemetry and
        honors the normalized exchange filter.
    """
    _pin_clock(monkeypatch)
    completed = _NOW - timedelta(seconds=245)
    snapshots = [
        FeedLagSnapshot(
            exchange="walutomat",
            status=FeedLagSnapshotStatus.HEALTHY,
            lag_seconds=20,
            completed_through=_NOW - timedelta(seconds=20),
            heartbeat_at=_NOW,
            threshold_seconds=180,
            duration_seconds=120,
        ),
        FeedLagSnapshot(
            exchange="kraken",
            status=FeedLagSnapshotStatus.BEHIND,
            lag_seconds=245,
            completed_through=completed,
            heartbeat_at=_NOW,
            threshold_seconds=180,
            duration_seconds=120,
        ),
    ]
    repo = _mock_repo([_feed_row(exchange="kraken", channel="trade", symbol="BTC/EUR")])
    server = PermissionAwareMCPServer("lag-health-test")
    claims = _make_claims()
    health_module.register_market_data_health_tools(
        server,
        repository_getter=lambda: cast(Repository, repo),
        claims_getter=lambda: claims,
        feed_lag_getter=lambda: snapshots,
    )

    _, _, all_env = _decode(await call_raw_tool(server, "market_data_health", {}))
    all_details = cast(JsonObject, all_env["details"])
    all_lag = cast(list[JsonObject], all_details["candle_build_lag"])
    assert [item["exchange"] for item in all_lag] == ["kraken", "walutomat"]
    assert all_lag[0] == {
        "exchange": "kraken",
        "status": "behind",
        "lag_seconds": 245,
        "completed_through": completed.isoformat(),
        "heartbeat_at": _NOW.isoformat(),
        "threshold_seconds": 180,
        "duration_seconds": 120,
    }

    _, _, filtered_env = _decode(
        await call_raw_tool(
            server,
            "market_data_health",
            {"exchange": "KRAKEN", "symbol": "NO_SUCH/PAIR"},
        )
    )
    filtered_details = cast(JsonObject, filtered_env["details"])
    filtered_lag = cast(list[JsonObject], filtered_details["candle_build_lag"])
    assert [item["exchange"] for item in filtered_lag] == ["kraken"]
