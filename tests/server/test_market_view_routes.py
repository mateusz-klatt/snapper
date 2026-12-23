"""REST contract tests for read-only AI market-view overview reads."""

from collections.abc import AsyncGenerator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import cast
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from snapper.auth.dependencies import require_authentication
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.data.repository import Repository
from snapper.data.repository_types import AiResearchRoundRow
from snapper.data.repository_types import MarketViewRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.app import create_app
from snapper.server.dependencies import get_repository_dependency

_NOW = datetime(2026, 12, 22, 12, 0, 0, tzinfo=UTC)


async def _noop_lifespan(_app: FastAPI) -> AsyncGenerator[None]:
    """Disable background services for focused route tests.

    Args:
        _app: FastAPI application supplied by the lifespan protocol.

    Yields:
        Control to the test client without starting external services.
    """
    yield


def _create_client(*, repo: Repository, principal: AuthPrincipal) -> TestClient:
    """Build a TestClient with overridden auth and repository dependencies.

    Args:
        repo: Repository mock injected into the route dependency.
        principal: Authenticated principal returned by the auth dependency.

    Returns:
        Configured FastAPI test client.
    """
    app = create_app()
    app.router.lifespan_context = _noop_lifespan
    app.state.rest_tracker = SequenceTracker()

    def _principal() -> AuthPrincipal:
        return principal

    app.dependency_overrides[require_authentication] = _principal
    app.dependency_overrides[get_repository_dependency] = lambda: repo
    return TestClient(app)


def _operator_principal() -> AuthPrincipal:
    """Return an operator principal permitted to read market views."""
    return AuthPrincipal(
        username="operator-1",
        role=UserRole.OPERATOR,
        user_public_id="op-user-1",
        operator_public_ids=["op-1"],
        primary_operator_public_id="op-1",
    )


def _no_market_view_principal() -> AuthPrincipal:
    """Return a principal stripped of ``READ_MARKET_VIEWS`` permission."""
    return AuthPrincipal(
        username="restricted-1",
        role=UserRole.VIEWER,
        user_public_id="restricted-user-1",
        operator_public_ids=["op-1"],
        primary_operator_public_id="op-1",
        permissions=[],
        permission_scope_version=2,
    )


def _market_view_row(
    *,
    public_id: str,
    as_of: datetime,
    submitted_at: datetime,
    valid_until: datetime,
) -> MarketViewRow:
    """Build a complete market-view row for route projection tests.

    Args:
        public_id: Market view public identifier.
        as_of: Authored effective timestamp.
        submitted_at: Server submission timestamp.
        valid_until: Expiry timestamp controlling ``is_active``.

    Returns:
        Typed :class:`MarketViewRow` fixture with one event and one source.
    """
    return {
        "public_id": public_id,
        "research_round_public_id": f"round-{public_id}",
        "trigger": "periodic",
        "status": "completed",
        "as_of": as_of,
        "submitted_at": submitted_at,
        "valid_until": valid_until,
        "regime": "risk_on",
        "bias": "longs_ok",
        "confidence": 0.78,
        "horizon_hours": 4,
        "key_risks": ["Macro event volatility"],
        "next_events": [
            {
                "when_utc": as_of + timedelta(hours=1),
                "name": "CPI print",
                "severity": "high",
            }
        ],
        "rationale": "Equities and crypto trend higher together.",
        "sources": [
            {
                "public_id": f"src-{public_id}",
                "market_view_public_id": public_id,
                "ordinal": 0,
                "url": "https://example.com/brief",
                "title": "Daily brief",
                "retrieved_at": as_of,
            }
        ],
    }


def _round_row(public_id: str, status: str) -> AiResearchRoundRow:
    """Build a research-round row for overview serialization tests.

    Args:
        public_id: Round public identifier.
        status: Round lifecycle status.

    Returns:
        Typed :class:`AiResearchRoundRow` fixture.
    """
    return {
        "public_id": public_id,
        "trigger": "periodic",
        "status": status,
        "created_at": _NOW,
        "updated_at": _NOW,
        "resolved_at": None if status == "pending" else _NOW,
    }


def test_list_market_views_overview_returns_active_expired_and_rounds() -> None:
    """Return active flag, sources, events, and rounds in one overview payload.

    Given: One active market view, one expired view, and two research rounds,
    When: An authorized operator requests ``GET /api/market-views?limit=5``,
    Then: The route returns 200 with ``is_active`` computed consistently for
        each view and forwards ``limit=5`` to the repository list calls.
    """
    active = _market_view_row(
        public_id="view-active",
        as_of=datetime.now(UTC) - timedelta(minutes=15),
        submitted_at=datetime.now(UTC) - timedelta(minutes=10),
        valid_until=datetime.now(UTC) + timedelta(hours=2),
    )
    expired = _market_view_row(
        public_id="view-expired",
        as_of=datetime.now(UTC) - timedelta(hours=5),
        submitted_at=datetime.now(UTC) - timedelta(hours=5),
        valid_until=datetime.now(UTC) - timedelta(hours=1),
    )
    repo = AsyncMock()
    repo.get_latest_market_view = AsyncMock(return_value=active)
    repo.list_market_views = AsyncMock(return_value=[active, expired])
    repo.list_ai_research_rounds = AsyncMock(
        return_value=[
            _round_row("round-1", "pending"),
            _round_row("round-2", "completed"),
        ]
    )
    client = _create_client(repo=cast(Repository, repo), principal=_operator_principal())

    response = client.get("/api/market-views?limit=5")

    assert response.status_code == 200
    body = response.json()
    assert body["active_view"]["public_id"] == "view-active"
    assert body["active_view"]["is_active"] is True
    assert [(item["public_id"], item["is_active"]) for item in body["views"]] == [
        ("view-active", True),
        ("view-expired", False),
    ]
    assert body["views"][0]["sources"][0]["title"] == "Daily brief"
    assert body["views"][0]["next_events"][0]["name"] == "CPI print"
    assert [row["status"] for row in body["recent_rounds"]] == ["pending", "completed"]
    assert repo.list_market_views.await_args.kwargs == {"limit": 5}
    assert repo.list_ai_research_rounds.await_args.kwargs == {"limit": 5}


def test_list_market_views_overview_empty() -> None:
    """Return an empty overview envelope when no research records exist.

    Given: No active view, historical views, or research rounds,
    When: An authorized operator requests ``GET /api/market-views``,
    Then: The route returns 200 with ``active_view=None`` and empty lists.
    """
    repo = AsyncMock()
    repo.get_latest_market_view = AsyncMock(return_value=None)
    repo.list_market_views = AsyncMock(return_value=[])
    repo.list_ai_research_rounds = AsyncMock(return_value=[])
    client = _create_client(repo=cast(Repository, repo), principal=_operator_principal())

    response = client.get("/api/market-views")

    assert response.status_code == 200
    assert response.json() == {"active_view": None, "views": [], "recent_rounds": []}


def test_list_market_views_overview_forbidden_without_permission() -> None:
    """Reject callers lacking ``READ_MARKET_VIEWS`` before querying the repository.

    Given: A principal without ``READ_MARKET_VIEWS`` permission,
    When: The principal requests ``GET /api/market-views``,
    Then: The route returns 403 and performs zero repository reads.
    """
    repo = AsyncMock()
    repo.get_latest_market_view = AsyncMock(return_value=None)
    repo.list_market_views = AsyncMock(return_value=[])
    repo.list_ai_research_rounds = AsyncMock(return_value=[])
    client = _create_client(repo=cast(Repository, repo), principal=_no_market_view_principal())

    response = client.get("/api/market-views")

    assert response.status_code == 403
    repo.get_latest_market_view.assert_not_awaited()
    repo.list_market_views.assert_not_awaited()
    repo.list_ai_research_rounds.assert_not_awaited()
