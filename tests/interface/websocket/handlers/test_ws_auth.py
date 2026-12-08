"""Tests for WebSocket authentication handlers."""

import asyncio
import contextlib
import json
from collections.abc import Callable
from collections.abc import Generator
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from fastapi import FastAPI
from fastapi import HTTPException
from fastapi import Response
from fastapi import WebSocket
from fastapi import WebSocketDisconnect
from fastapi.testclient import TestClient
from sqlalchemy import select as _select
from starlette.websockets import WebSocketDisconnected

import snapper.interface.websocket.handlers.auth as auth_handlers
import snapper.server.authenticated_websocket as auth_ws
from snapper.api.auth.errors.ws_token import WsTokenAlreadyUsedError
from snapper.api.auth.errors.ws_token import WsTokenError
from snapper.api.auth.schemas.ws_token import WS_AUTHORIZATION_CONTEXT_VERSION
from snapper.api.auth.schemas.ws_token import WsTokenPayload
from snapper.api.auth.services.ws_token_service import WsTokenService
from snapper.api.auth.services.ws_token_service import compute_sid_hash
from snapper.api.auth.services.ws_token_service import get_ws_token_service
from snapper.application.services.settings import SettingsService
from snapper.auth import routes
from snapper.auth.dependencies import require_authentication
from snapper.auth.dependencies import validate_csrf_token
from snapper.auth.domain.permissions import ROLE_PERMISSIONS
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.schemas.requests import AdminResetPasswordBody
from snapper.auth.schemas.requests import AdminResetPasswordRequest
from snapper.auth.schemas.requests import ChangePasswordBody
from snapper.auth.schemas.requests import ChangePasswordRequest
from snapper.auth.schemas.requests import CreateUserBody
from snapper.auth.schemas.requests import CreateUserRequest
from snapper.auth.schemas.requests import DeactivateUserBody
from snapper.auth.schemas.requests import DeactivateUserRequest
from snapper.auth.schemas.requests import LoginBody
from snapper.auth.schemas.requests import LoginRequest
from snapper.auth.schemas.requests import UpdateUserBody
from snapper.auth.schemas.requests import UpdateUserRequest
from snapper.auth.schemas.tokens import TokenClaims
from snapper.auth.schemas.tokens import TokenPair
from snapper.auth.schemas.user import UserDirectoryProfile
from snapper.auth.schemas.user import UserProfile
from snapper.auth.schemas.websocket import WebSocketAuthMessage
from snapper.auth.schemas.websocket import WebSocketAuthResponse
from snapper.auth.tokens import PERMISSION_SCOPE_VERSION
from snapper.auth.tokens import TOKEN_TYPE_ACCESS
from snapper.auth.tokens import TOKEN_TYPE_REFRESH
from snapper.auth.tokens import PermissionScopeError
from snapper.auth.tokens import get_token_manager
from snapper.auth.user_service import UserAuthorityConflictError
from snapper.auth.user_service import get_user_service
from snapper.auth.websocket_auth import AuthConnectionStats
from snapper.auth.websocket_auth import WebSocketAuthManager
from snapper.auth.websocket_auth import get_ws_auth_manager
from snapper.config.bootstrap import BootstrapSettingsLoader
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import User as _User
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import where_active_now
from snapper.data.repository_types import UserActiveTokenVerificationRow
from snapper.interface.websocket.bridge import ZmqWebSocketBridgeService
from snapper.interface.websocket.connection_manager import WebSocketConnectionManager
from snapper.interface.websocket.handlers.auth import AUTH_TIMEOUT_SECONDS
from snapper.interface.websocket.handlers.auth import REAUTH_GRACE_PERIOD
from snapper.interface.websocket.handlers.auth import REAUTH_WARN_OFFSET
from snapper.interface.websocket.handlers.auth import AuthResult
from snapper.interface.websocket.handlers.auth import _run_deadline_step
from snapper.interface.websocket.handlers.auth import authenticate_websocket
from snapper.interface.websocket.handlers.auth import create_deadline_tasks
from snapper.interface.websocket.handlers.auth import handle_reauth
from snapper.interface.websocket.handlers.ping import handle_ping
from snapper.interface.websocket.handlers.subscribe import handle_get_subscriptions
from snapper.interface.websocket.handlers.subscribe import handle_subscribe
from snapper.interface.websocket.handlers.subscribe import handle_unsubscribe
from snapper.interface.websocket.helpers import determine_topic_category
from snapper.interface.websocket.helpers import filter_topics
from snapper.interface.websocket.models import ConnectionStats
from snapper.interface.websocket.models import TopicMetricSnapshot
from snapper.interface.websocket.schemas import WSReauthRequest
from snapper.interface.websocket.schemas import WSSubscribeRequest
from snapper.interface.websocket.schemas import WSUnsubscribeRequest
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.app import create_api_router
from snapper.server.app import create_app
from snapper.server.authenticated_websocket import create_authenticated_websocket_router
from snapper.server.authenticated_websocket import get_allowed_topics_for_role
from snapper.server.dependencies import get_repository_dependency


def _make_rest_request() -> MagicMock:
    """Build a mock FastAPI Request with REST tracker on app.state."""
    mock = MagicMock()
    mock.app.state.rest_tracker = SequenceTracker()
    return mock


pytest = cast(Any, pytest)
create_app = cast(Any, create_app)
create_api_router = cast(Any, create_api_router)
create_authenticated_websocket_router = cast(Any, create_authenticated_websocket_router)


class _TestZmqBridge:
    """Minimal bridge implementation for websocket route integration tests."""

    def __init__(self) -> None:
        """Initialize in-memory subscription state."""
        bootstrap = BootstrapSettingsLoader()
        self.topic_subscriptions: dict[str, set[WebSocket]] = {}
        self.client_subscriptions: dict[WebSocket, set[str]] = {}
        self.subscriber_tasks: dict[str, asyncio.Task[None]] = {}
        self.context: None = None
        self.settings = SimpleNamespace(zmq_broker_xpub=bootstrap.zmq_broker_xpub)
        self.available_topics: dict[str, object] = {
            "market.": object(),
            "signals.": object(),
            "system.heartbeats.": object(),
            "orders.commands.": object(),
            "orders.events.": object(),
        }

    async def add_subscription(
        self,
        websocket: WebSocket,
        topics: list[str],
        expected_connection_generation: int | None = None,
        authority_is_current: Callable[[], bool] | None = None,
    ) -> list[str] | None:
        """Record subscriptions while honoring the production authority guard."""
        if expected_connection_generation is not None and expected_connection_generation < 1:
            return None
        if authority_is_current is not None and not authority_is_current():
            return None
        client_topics = self.client_subscriptions.setdefault(websocket, set())
        for topic in topics:
            client_topics.add(topic)
            self.topic_subscriptions.setdefault(topic, set()).add(websocket)
        return topics if authority_is_current is None or authority_is_current() else None

    async def remove_subscription(self, websocket: WebSocket, topics: list[str]) -> None:
        """Remove subscriptions from in-memory state."""
        client_topics = self.client_subscriptions.get(websocket)
        for topic in topics:
            if client_topics is not None:
                client_topics.discard(topic)
            subscribers = self.topic_subscriptions.get(topic)
            if subscribers is None:
                continue
            subscribers.discard(websocket)
            if not subscribers:
                del self.topic_subscriptions[topic]
        if client_topics is not None and not client_topics:
            del self.client_subscriptions[websocket]

    async def disconnect_client(self, websocket: WebSocket) -> None:
        """Remove all subscriptions for a disconnected websocket."""
        await self.remove_subscription(
            websocket,
            list(self.client_subscriptions.get(websocket, set())),
        )

    async def cleanup(self) -> None:
        """Clear in-memory bridge state."""
        self.topic_subscriptions.clear()
        self.client_subscriptions.clear()
        self.subscriber_tasks.clear()

    def get_connection_stats(self) -> ConnectionStats:
        """Return connection stats for the minimal bridge."""
        return ConnectionStats(
            subscriber_tasks=len(self.subscriber_tasks),
            active_topics=len(self.topic_subscriptions),
            active_clients=len(self.client_subscriptions),
        )

    def get_topic_stats(self) -> dict[str, TopicMetricSnapshot]:
        """Return empty topic metrics for tests that only assert shape."""
        return {}

    def get_available_topics(self) -> list[str]:
        """Return available topic names."""
        return list(self.available_topics)


@pytest.fixture
def test_client(mock_settings_for_tests: None) -> Generator[TestClient]:
    """Provide a TestClient with mocked authentication."""
    del mock_settings_for_tests
    db_url = BootstrapSettingsLoader().db_url
    manager = WebSocketConnectionManager()
    manager.zmq_bridge = cast(ZmqWebSocketBridgeService, _TestZmqBridge())
    app = FastAPI()
    app.state.manager = manager
    app.state.rest_tracker = SequenceTracker()
    app.state.settings = SimpleNamespace(
        db_url=db_url,
        session_secure=False,
        session_same_site="lax",
        session_domain="",
        ui_origin="",
        zmq_heartbeat_interval_ms=1000,
        instruments={
            "kraken": ["BTC-USD", "ETH-USD", "EUR-USD"],
            "walutomat": [],
            "polygon": [],
        },
    )

    def skip_csrf_validation() -> None:
        return None

    def skip_authentication() -> AuthPrincipal:
        return AuthPrincipal(username="test_user", role=UserRole.ADMIN)

    app.include_router(create_api_router(manager), prefix="/api")
    app.include_router(create_authenticated_websocket_router(manager), prefix="/api")
    app.dependency_overrides[validate_csrf_token] = skip_csrf_validation
    app.dependency_overrides[require_authentication] = skip_authentication
    ws_repo = SQLAlchemyRepository(db_url)
    with (
        patch("snapper.server.authenticated_websocket.get_repository", return_value=ws_repo),
        patch("snapper.interface.websocket.dispatcher.get_repository", return_value=ws_repo),
        patch(
            "snapper.interface.websocket.dispatcher._record_ws_control",
            new=AsyncMock(return_value=None),
        ),
        patch(
            "snapper.interface.websocket.dispatcher._record_ws_telemetry",
            new=AsyncMock(return_value=None),
        ),
        TestClient(app) as client,
    ):
        try:
            yield client
        finally:
            portal = client.portal
            assert portal is not None
            portal.call(ws_repo.engine.dispose)


WS_PATH = "/api/ws"
ADMIN_USERNAME = "admin"
ADMIN_PASSWORD = "change-me-after-first-login"
OPERATOR_USERNAME = "operator"
OPERATOR_PASSWORD = "change-me-after-first-login"
VIEWER_USERNAME = "viewer"
VIEWER_PASSWORD = "change-me-after-first-login"

_TEST_WS_USER_DATA: dict[str, tuple[str, UserRole, str]] = {
    ADMIN_USERNAME: (ADMIN_PASSWORD, UserRole.ADMIN, "00000000-0000-7000-8000-0000000000a1"),
    OPERATOR_USERNAME: (
        OPERATOR_PASSWORD,
        UserRole.OPERATOR,
        "00000000-0000-7000-8000-0000000000a2",
    ),
    VIEWER_USERNAME: (VIEWER_PASSWORD, UserRole.VIEWER, "00000000-0000-7000-8000-0000000000a3"),
}


def _receive_json(websocket: Any) -> dict[str, Any]:
    return cast(dict[str, Any], json.loads(websocket.receive_text()))


def _connect_with_cookie(test_client: Any, token: str) -> Any:
    test_client.cookies.set("access_token", token)
    return test_client.websocket_connect(WS_PATH)


def _issue_test_auth_tokens(test_client: Any, *, username: str, password: str) -> tuple[str, str]:
    """Issue persisted auth tokens through a short-lived repository."""
    db_url = str(test_client.app.state.settings.db_url)
    ws_token, access_token, refresh_token = asyncio.run(
        _issue_test_auth_tokens_async(username=username, password=password, db_url=db_url)
    )
    test_client.cookies.clear()
    test_client.cookies.set("access_token", access_token)
    test_client.cookies.set("refresh_token", refresh_token)
    test_client.cookies.set("csrf_token", f"csrf-{username}")
    return ws_token, access_token


async def _issue_test_auth_tokens_async(
    *, username: str, password: str, db_url: str
) -> tuple[str, str, str]:
    """Issue persisted auth tokens without crossing async repository event loops."""
    user_data = _TEST_WS_USER_DATA.get(username)
    assert user_data is not None, f"Unknown websocket test user: {username}"
    expected_password, role, _fallback_public_id = user_data
    assert password == expected_password
    repo = SQLAlchemyRepository(db_url)
    try:
        resolved_public_id = await _resolve_or_seed_user(username, role, _fallback_public_id, repo)
        session_id = f"ws-test-session-{username}"
        token_manager = get_token_manager()
        ws_token_service = get_ws_token_service()
        token_pair = token_manager.create_tokens(
            AuthPrincipal(
                username=username,
                role=role,
                email=f"{username}@example.test",
                is_active=True,
                user_public_id=resolved_public_id,
            ),
            session_id=session_id,
        )
        await token_manager.persist_tokens(token_pair, resolved_public_id, repo)
        ws_token = ws_token_service.generate(user_id=username, session_id=session_id).token
        return ws_token, token_pair.access_token, token_pair.refresh_token
    finally:
        await repo.engine.dispose()


async def _resolve_or_seed_user(
    username: str,
    role: UserRole,
    fallback_public_id: str,
    repo: Any,
) -> str:
    """Return the existing SCD2-active user's public_id, seeding if absent.

    Dev seed already creates admin/operator/viewer with auto-generated
    UUIDs. Returning the existing public_id avoids inserting a duplicate
    row (``authenticate_user`` raises MultipleResultsFound otherwise)
    while still supporting cold-start runs where the seed skipped.
    """
    async with repo.session() as s:
        existing = (
            await s.execute(
                _select(_User.public_id).where(_User.username == username, *where_active_now(_User))
            )
        ).scalar_one_or_none()
        if existing is not None:
            return str(existing)
        seed_time = datetime(2026, 1, 1, tzinfo=UTC)
        s.add(
            _User(
                public_id=fallback_public_id,
                session_id="ws-test-seed",
                sequence_id=1,
                timestamp=seed_time,
                known_to=KNOWN_TO_MAX,
                username=username,
                email=f"{username}@example.test",
                password_hash="$2b$12$" + "x" * 53,
                role=role.value,
                is_active=True,
                created_at=seed_time,
            )
        )
        await s.commit()
    return fallback_public_id


def _prepare_ws_token(test_client: Any, *, username: str, password: str) -> str:
    ws_token, _ = _issue_test_auth_tokens(test_client, username=username, password=password)
    return ws_token


def _complete_handshake(websocket: Any, ws_token: str) -> tuple[dict[str, Any], dict[str, Any]]:
    auth_required = _receive_json(websocket)
    assert auth_required["type"] == "auth_required"
    websocket.send_text(
        json.dumps(
            {
                "type": "authenticate",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test",
                "timestamp": "2024-01-01T00:00:00Z",
                "ws_token": ws_token,
            }
        )
    )
    auth_ok = _receive_json(websocket)
    assert auth_ok["type"] == "auth_ok"
    auth_complete = _receive_json(websocket)
    assert auth_complete["type"] == "auth_complete"
    return auth_ok, auth_complete


class TestSecureWebSocketIntegration:
    """Integration tests for secure WebSocket authentication."""

    def test_websocket_requires_authentication(self, test_client: Any) -> None:
        """WebSocket connection requires authentication.

        Given: A WebSocket connection without authentication,
        When: Connecting to the WebSocket endpoint,
        Then: Returns auth_failed and disconnects.
        """
        with test_client.websocket_connect(WS_PATH) as websocket:
            message = _receive_json(websocket)
            assert message["type"] == "auth_failed"
            with pytest.raises(WebSocketDisconnect):
                websocket.receive_text()

    def test_websocket_rejects_invalid_token(self, test_client: Any) -> None:
        """WebSocket rejects invalid authentication token.

        Given: A WebSocket connection with an invalid token cookie,
        When: Attempting to connect,
        Then: Returns auth_failed and disconnects.
        """
        with _connect_with_cookie(test_client, "invalid_token") as websocket:
            response = _receive_json(websocket)
            assert response["type"] == "auth_failed"
            with pytest.raises(WebSocketDisconnect):
                websocket.receive_text()

    def test_websocket_accepts_valid_token(self, test_client: Any) -> None:
        """WebSocket accepts valid authentication token.

        Given: A valid ws_token from an authenticated operator,
        When: Completing WebSocket handshake,
        Then: Returns auth_ok with expiration and available topics.
        """
        ws_token = _prepare_ws_token(
            test_client,
            username=OPERATOR_USERNAME,
            password=OPERATOR_PASSWORD,
        )
        with test_client.websocket_connect(WS_PATH) as websocket:
            auth_ok, auth_complete = _complete_handshake(websocket, ws_token)
            assert isinstance(auth_ok["exp"], str)
            topics = set(cast(list[str], auth_complete["available_topics"]))
            assert "market." in topics
            assert "signals." in topics
            assert "system.heartbeats." in topics
            assert auth_complete["user_role"] == "operator"

    def test_websocket_role_based_subscriptions(self, test_client: Any) -> None:
        """WebSocket enforces role-based subscription permissions.

        Given: An authenticated operator user,
        When: Subscribing to market, signals, and admin topics,
        Then: Grants market and signals but denies admin topics.
        """
        ws_token = _prepare_ws_token(
            test_client,
            username=OPERATOR_USERNAME,
            password=OPERATOR_PASSWORD,
        )
        with test_client.websocket_connect(WS_PATH) as websocket:
            _complete_handshake(websocket, ws_token)
            websocket.send_text(
                json.dumps(
                    {
                        "type": "subscribe",
                        "session_id": "",
                        "sequence_id": 0,
                        "public_id": "test",
                        "timestamp": "2024-01-01T00:00:00Z",
                        "topics": [
                            "market.kraken.BTC-USD.candles.1m",
                            "signals.kraken.BTC-USD.live",
                            "admin.users",
                        ],
                    }
                )
            )
            response = _receive_json(websocket)
            assert response["type"] == "subscription_success"
            assert "market.kraken.BTC-USD.candles.1m" in response["topics"]
            assert "signals.kraken.BTC-USD.live" in response["topics"]
            assert "admin.users" in response["denied_topics"]

    def test_websocket_ping_pong(self, test_client: Any) -> None:
        """WebSocket responds to ping with pong.

        Given: An authenticated WebSocket connection,
        When: Sending a ping message,
        Then: Receives pong response with timestamp.
        """
        ws_token = _prepare_ws_token(
            test_client,
            username=OPERATOR_USERNAME,
            password=OPERATOR_PASSWORD,
        )
        with test_client.websocket_connect(WS_PATH) as websocket:
            _complete_handshake(websocket, ws_token)
            websocket.send_text(
                json.dumps(
                    {
                        "type": "ping",
                        "session_id": "",
                        "sequence_id": 0,
                        "public_id": "test",
                        "timestamp": "2024-01-01T00:00:00Z",
                    }
                )
            )
            response = _receive_json(websocket)
            assert response["type"] == "pong"
            assert "timestamp" in response

    def test_websocket_malformed_json(self, test_client: Any) -> None:
        """WebSocket handles malformed JSON gracefully.

        Given: An authenticated WebSocket connection,
        When: Sending malformed JSON,
        Then: Returns error response.
        """
        ws_token = _prepare_ws_token(
            test_client,
            username=OPERATOR_USERNAME,
            password=OPERATOR_PASSWORD,
        )
        with test_client.websocket_connect(WS_PATH) as websocket:
            _complete_handshake(websocket, ws_token)
            websocket.send_text("invalid json {")
            response = _receive_json(websocket)
            assert response["type"] == "error"
            assert (
                "invalid" in response["message"].lower()
                or "json" in response["message"].lower()
                or "error" in response["message"].lower()
            )

    def test_websocket_unknown_message_type(self, test_client: Any) -> None:
        """WebSocket handles unknown message type.

        Given: An authenticated WebSocket connection,
        When: Sending unknown message type,
        Then: Returns error about invalid message format.
        """
        ws_token = _prepare_ws_token(
            test_client,
            username=OPERATOR_USERNAME,
            password=OPERATOR_PASSWORD,
        )
        with test_client.websocket_connect(WS_PATH) as websocket:
            _complete_handshake(websocket, ws_token)
            websocket.send_text(json.dumps({"type": "unknown_action"}))
            response = _receive_json(websocket)
            assert response["type"] == "error"
            assert (
                "Invalid message format" in response["message"]
                or "internal" in response["message"].lower()
            )


class TestSecureWebSocketViewer:
    """Tests for viewer role WebSocket access."""

    def test_viewer_limited_topics(self, test_client: Any) -> None:
        """Viewer role has read-only trading topic access.

        Given: An authenticated viewer user,
        When: Completing WebSocket handshake,
        Then: Market, heartbeat, signals, and order events are available while
            order commands remain unavailable.
        """
        ws_token = _prepare_ws_token(
            test_client,
            username=VIEWER_USERNAME,
            password=VIEWER_PASSWORD,
        )
        with test_client.websocket_connect(WS_PATH) as websocket:
            _, auth_response = _complete_handshake(websocket, ws_token)
            assert auth_response["user_role"] == "viewer"
            topics = set(cast(list[str], auth_response["available_topics"]))
            assert "market." in topics
            assert "system.heartbeats." in topics
            assert "signals." in topics
            assert "orders.events." in topics
            assert "orders.commands." not in topics

    def test_viewer_signal_subscription_access(self, test_client: Any) -> None:
        """Viewer subscriptions include market data and trading signals.

        Given: An authenticated viewer user,
        When: Subscribing to market and signals topics,
        Then: Both topics are granted with subscribed status and no denials.
        """
        ws_token = _prepare_ws_token(
            test_client,
            username=VIEWER_USERNAME,
            password=VIEWER_PASSWORD,
        )
        with test_client.websocket_connect(WS_PATH) as websocket:
            _complete_handshake(websocket, ws_token)
            websocket.send_text(
                json.dumps(
                    {
                        "type": "subscribe",
                        "session_id": "",
                        "sequence_id": 0,
                        "public_id": "test",
                        "timestamp": "2024-01-01T00:00:00Z",
                        "topics": [
                            "market.kraken.BTC-USD.candles.1m",
                            "signals.kraken.BTC-USD.live",
                        ],
                    }
                )
            )
            response = _receive_json(websocket)
            assert response["type"] == "subscription_success"
            assert response["status"] == "subscribed"
            assert response["topics"] == [
                "market.kraken.BTC-USD.candles.1m",
                "signals.kraken.BTC-USD.live",
            ]
            assert response["denied_topics"] == []


class TestSecureWebSocketAdmin:
    """Tests for admin role WebSocket access."""

    def test_admin_full_access(self, test_client: Any) -> None:
        """Admin role has full topic access.

        Given: An authenticated admin user,
        When: Completing WebSocket handshake,
        Then: All topic categories are available including orders and executions.
        """
        ws_token = _prepare_ws_token(
            test_client,
            username=ADMIN_USERNAME,
            password=ADMIN_PASSWORD,
        )
        with test_client.websocket_connect(WS_PATH) as websocket:
            _, auth_response = _complete_handshake(websocket, ws_token)
            assert auth_response["user_role"] == "admin"
            topics = set(cast(list[str], auth_response["available_topics"]))
            assert "market." in topics
            assert "signals." in topics
            assert "system.heartbeats." in topics
            assert "orders.commands." in topics
            assert "orders.events." in topics


def test_websocket_stats_endpoint(test_client: Any) -> None:
    """WebSocket stats endpoint returns connection statistics.

    Given: A running WebSocket server,
    When: Requesting stats endpoint,
    Then: Returns 200 with dictionary data.
    """
    response = test_client.get("/api/ws/stats")
    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, dict)


def _prepare_ws_token_v2(test_client: Any, *, username: str, password: str) -> tuple[str, str]:
    return _issue_test_auth_tokens(test_client, username=username, password=password)


def test_authentication_failure(test_client: Any) -> None:
    """WebSocket connection fails without authentication.

    Given: A WebSocket connection without credentials,
    When: Connecting to WebSocket endpoint,
    Then: Returns auth_failed and disconnects.
    """
    with test_client.websocket_connect(WS_PATH) as websocket:
        message = _receive_json(websocket)
        assert message["type"] == "auth_failed"
        with pytest.raises(WebSocketDisconnect):
            websocket.receive_text()


def test_successful_handshake_returns_topics(test_client: Any) -> None:
    """Successful handshake returns available topics.

    Given: A valid ws_token from authenticated operator,
    When: Completing handshake,
    Then: Returns signals, heartbeat topics and session expiration.
    """
    ws_token, _ = _prepare_ws_token_v2(
        test_client,
        username=OPERATOR_USERNAME,
        password=OPERATOR_PASSWORD,
    )
    with test_client.websocket_connect(WS_PATH) as websocket:
        _, auth_complete = _complete_handshake(websocket, ws_token)
        topics = set(cast(list[str], auth_complete["available_topics"]))
        assert "signals." in topics
        assert "system.heartbeats." in topics
        assert auth_complete["session_expires_at"] is not None


def test_get_subscriptions_initial_state(test_client: Any) -> None:
    """Get subscriptions returns empty list initially.

    Given: A freshly authenticated WebSocket connection,
    When: Requesting current subscriptions,
    Then: Returns empty list with positive total available.
    """
    ws_token, _ = _prepare_ws_token_v2(
        test_client,
        username=OPERATOR_USERNAME,
        password=OPERATOR_PASSWORD,
    )
    with test_client.websocket_connect(WS_PATH) as websocket:
        _complete_handshake(websocket, ws_token)
        websocket.send_text(
            json.dumps(
                {
                    "type": "get_subscriptions",
                    "session_id": "",
                    "sequence_id": 0,
                    "public_id": "test",
                    "timestamp": "2024-01-01T00:00:00Z",
                }
            )
        )
        response = _receive_json(websocket)
        assert response["type"] == "subscriptions_list"
        assert response["subscriptions"] == []
        assert response["total_available"] > 0


def test_viewer_subscribe_trading_topics(test_client: Any) -> None:
    """Viewer subscribe grants market data and trading signals.

    Given: An authenticated viewer,
    When: Subscribing to market and signals topics,
    Then: Both topics are granted with subscribed status and no denials.
    """
    ws_token, _ = _prepare_ws_token_v2(
        test_client,
        username=VIEWER_USERNAME,
        password=VIEWER_PASSWORD,
    )
    with test_client.websocket_connect(WS_PATH) as websocket:
        _complete_handshake(websocket, ws_token)
        websocket.send_text(
            json.dumps(
                {
                    "type": "subscribe",
                    "session_id": "",
                    "sequence_id": 0,
                    "public_id": "test",
                    "timestamp": "2024-01-01T00:00:00Z",
                    "topics": ["market.kraken.BTC-USD.candles.1m", "signals.kraken.BTC-USD.live"],
                }
            )
        )
        response = _receive_json(websocket)
        assert response["type"] == "subscription_success"
        assert response["status"] == "subscribed"
        assert response["topics"] == [
            "market.kraken.BTC-USD.candles.1m",
            "signals.kraken.BTC-USD.live",
        ]
        assert response["denied_topics"] == []


def test_order_permission_checks(test_client: Any) -> None:
    """Order message type requires valid format.

    Given: An authenticated viewer,
    When: Sending order message type,
    Then: Returns error about invalid message format.
    """
    ws_token, _ = _prepare_ws_token_v2(
        test_client,
        username=VIEWER_USERNAME,
        password=VIEWER_PASSWORD,
    )
    with test_client.websocket_connect(WS_PATH) as websocket:
        _complete_handshake(websocket, ws_token)
        websocket.send_text(
            json.dumps(
                {
                    "type": "order",
                    "symbol": "BTCUSD",
                    "side": "buy",
                    "quantity": 1.0,
                    "price": 50000,
                }
            )
        )
        response = _receive_json(websocket)
        assert response["type"] == "error"
        assert "Invalid message format" in response.get("message", "")


def test_unsubscribe_flow(test_client: Any) -> None:
    """Unsubscribe removes active subscription.

    Given: An operator subscribed to a market topic,
    When: Unsubscribing from that topic,
    Then: Returns success with unsubscribed status.
    """
    ws_token, _ = _prepare_ws_token_v2(
        test_client,
        username=OPERATOR_USERNAME,
        password=OPERATOR_PASSWORD,
    )
    with test_client.websocket_connect(WS_PATH) as websocket:
        _complete_handshake(websocket, ws_token)
        websocket.send_text(
            json.dumps(
                {
                    "type": "subscribe",
                    "session_id": "",
                    "sequence_id": 0,
                    "public_id": "test",
                    "timestamp": "2024-01-01T00:00:00Z",
                    "topics": ["market.kraken.BTC-USD.candles.1m"],
                }
            )
        )
        _receive_json(websocket)
        websocket.send_text(
            json.dumps(
                {
                    "type": "unsubscribe",
                    "session_id": "",
                    "sequence_id": 0,
                    "public_id": "test",
                    "timestamp": "2024-01-01T00:00:00Z",
                    "topics": ["market.kraken.BTC-USD.candles.1m"],
                }
            )
        )
        response = _receive_json(websocket)
        assert response["type"] == "subscription_success"
        assert response["status"] in {"unsubscribed", "partial"}
        assert "market.kraken.BTC-USD.candles.1m" in response.get("topics", [])


def test_ping_returns_pong(test_client: Any) -> None:
    """Ping message returns pong response.

    Given: An authenticated WebSocket connection,
    When: Sending ping message,
    Then: Receives pong with timestamp.
    """
    ws_token, _ = _prepare_ws_token_v2(
        test_client,
        username=OPERATOR_USERNAME,
        password=OPERATOR_PASSWORD,
    )
    with test_client.websocket_connect(WS_PATH) as websocket:
        _complete_handshake(websocket, ws_token)
        websocket.send_text(
            json.dumps(
                {
                    "type": "ping",
                    "session_id": "",
                    "sequence_id": 0,
                    "public_id": "test",
                    "timestamp": "2024-01-01T00:00:00Z",
                }
            )
        )
        response = _receive_json(websocket)
        assert response["type"] == "pong"
        assert "timestamp" in response


def test_ping_then_get_subscriptions_loop_continuation(test_client: Any) -> None:
    """Message loop continues after ping/pong exchange.

    Given: An authenticated WebSocket connection,
    When: Sending ping then get_subscriptions,
    Then: Both responses received correctly.
    """
    ws_token, _ = _prepare_ws_token_v2(
        test_client,
        username=OPERATOR_USERNAME,
        password=OPERATOR_PASSWORD,
    )
    with test_client.websocket_connect(WS_PATH) as websocket:
        _complete_handshake(websocket, ws_token)
        websocket.send_text(
            json.dumps(
                {
                    "type": "ping",
                    "session_id": "",
                    "sequence_id": 0,
                    "public_id": "test",
                    "timestamp": "2024-01-01T00:00:00Z",
                }
            )
        )
        pong_response = _receive_json(websocket)
        assert pong_response["type"] == "pong"
        websocket.send_text(
            json.dumps(
                {
                    "type": "get_subscriptions",
                    "session_id": "",
                    "sequence_id": 0,
                    "public_id": "test",
                    "timestamp": "2024-01-01T00:00:00Z",
                }
            )
        )
        subs_response = _receive_json(websocket)
        assert subs_response["type"] == "subscriptions_list"


def test_legacy_heartbeat_with_refresh_returns_error(test_client: Any) -> None:
    """Legacy heartbeat_with_refresh returns error.

    Given: An authenticated WebSocket connection,
    When: Sending legacy heartbeat_with_refresh message,
    Then: Returns invalid message format error.
    """
    ws_token, access_token = _prepare_ws_token_v2(
        test_client,
        username=OPERATOR_USERNAME,
        password=OPERATOR_PASSWORD,
    )
    with test_client.websocket_connect(WS_PATH) as websocket:
        _complete_handshake(websocket, ws_token)
        websocket.send_text(
            json.dumps(
                {
                    "type": "heartbeat_with_refresh",
                    "current_token": access_token,
                }
            )
        )
        response = _receive_json(websocket)
        assert response["type"] == "error"
        assert "Invalid message format" in response["message"]


def test_legacy_token_update_returns_error(test_client: Any) -> None:
    """Legacy token_update message returns error.

    Given: An authenticated WebSocket connection,
    When: Sending legacy token_update message,
    Then: Returns invalid message format error.
    """
    ws_token, access_token = _prepare_ws_token_v2(
        test_client,
        username=OPERATOR_USERNAME,
        password=OPERATOR_PASSWORD,
    )
    with test_client.websocket_connect(WS_PATH) as websocket:
        _complete_handshake(websocket, ws_token)
        websocket.send_text(
            json.dumps(
                {"type": "token_update", "session_id": "", "sequence_id": 0, "token": access_token}
            )
        )
        response = _receive_json(websocket)
        assert response["type"] == "error"
        assert "Invalid message format" in response["message"]


class WebSocketStub:
    """Stub WebSocket for testing authentication flows."""

    def __init__(
        self,
        *,
        headers: dict[str, str] | None = None,
        cookies: dict[str, str] | None = None,
        messages: list[Any] | None = None,
        settings: SimpleNamespace | None = None,
    ) -> None:
        """Initialize the instance."""
        self.headers = headers or {}
        self.cookies = cookies or {}
        self._messages = messages or []
        self.accepted = False
        self.sent: list[str] = []
        self.closed: list[tuple[int | None, str | None]] = []
        self.client = ("127.0.0.1", 8080)
        self.app = SimpleNamespace(
            state=SimpleNamespace(
                settings=settings or SimpleNamespace(ui_origin="", session_domain=""),
            )
        )

    async def accept(self) -> None:
        """Accept the WebSocket connection."""
        self.accepted = True

    async def send_text(self, payload: str) -> None:
        """Send text payload to client."""
        self.sent.append(payload)

    async def close(self, code: int | None = None, reason: str | None = None) -> None:
        """Close the WebSocket connection."""
        self.closed.append((code, reason))

    async def receive_text(self) -> str:
        """Receive text from client or raise disconnect."""
        if not self._messages:
            raise WebSocketDisconnect()
        item = self._messages.pop(0)
        if isinstance(item, Exception):
            raise item
        return str(item)


class ConnectionManagerStub:
    """Stub connection manager for testing."""

    def __init__(self, *, bridge: Any | None = None) -> None:
        """Initialize the instance."""
        self.zmq_bridge = bridge
        self.attached_bridge: Any | None = None
        self.connected: list[tuple[Any, bool]] = []
        self.disconnected: list[Any] = []
        self._tracker = SequenceTracker()

    @property
    def tracker(self) -> SequenceTracker:
        """Provide sequence tracker for provenance stamping."""
        return self._tracker

    def attach_bridge(self, bridge: Any) -> None:
        """Attach ZMQ bridge to manager."""
        self.attached_bridge = bridge

    async def connect(self, websocket: Any, accept: bool = True) -> None:
        """Record WebSocket connection."""
        self.connected.append((websocket, accept))

    async def disconnect(self, websocket: Any) -> None:
        """Record WebSocket disconnection."""
        self.disconnected.append(websocket)


@pytest.mark.asyncio
async def test_handshake_disallowed_origin() -> None:
    """Handshake rejects disallowed origin.

    Given: A WebSocket connection from evil.com origin,
    When: Attempting handshake,
    Then: Closes connection with origin_forbidden reason.
    """
    WebSocketAuthManager.clear_instance()
    manager = ConnectionManagerStub()
    router = create_authenticated_websocket_router(manager)
    websocket = WebSocketStub(
        headers={"origin": "https://evil.com"},
        cookies={},
    )
    endpoint = router.routes[0].endpoint
    await endpoint(websocket)
    assert websocket.accepted
    assert len(websocket.closed) == 1
    assert websocket.closed[0] == (4403, "Origin not allowed")
    sent_messages = [json.loads(msg) for msg in websocket.sent]
    assert any(
        msg.get("type") == "auth_failed" and msg.get("reason") == "origin_forbidden"
        for msg in sent_messages
    )
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_handshake_missing_cookie() -> None:
    """Handshake fails with missing authentication cookie.

    Given: A WebSocket connection from allowed origin without cookie,
    When: Attempting handshake,
    Then: Closes connection with missing_cookie reason.
    """
    WebSocketAuthManager.clear_instance()
    manager = ConnectionManagerStub()
    router = create_authenticated_websocket_router(manager)
    websocket = WebSocketStub(
        headers={"origin": "http://localhost:8000"},
        cookies={},
    )
    with patch("snapper.server.authenticated_websocket.get_ws_auth_manager") as mock_auth:
        mock_auth_manager = MagicMock()
        mock_auth_manager.verify_session_cookie = AsyncMock(return_value=None)
        mock_auth.return_value = mock_auth_manager
        endpoint = router.routes[0].endpoint
        await endpoint(websocket)
    assert websocket.accepted
    assert len(websocket.closed) == 1
    assert websocket.closed[0] == (4401, "Authentication cookie missing")
    sent_messages = [json.loads(msg) for msg in websocket.sent]
    assert any(
        msg.get("type") == "auth_failed" and msg.get("reason") == "missing_cookie"
        for msg in sent_messages
    )
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_handshake_timeout() -> None:
    """Handshake times out waiting for client response.

    Given: A WebSocket connection with valid cookie,
    When: Client does not respond within timeout,
    Then: Closes connection with timeout reason.
    """
    WebSocketAuthManager.clear_instance()
    token_data = TokenClaims(
        sub="user-1",
        username="alice",
        role=UserRole.OPERATOR,
        permissions=["read:orders"],
        exp=int(datetime.now(UTC).timestamp()) + 600,
        iat=int(datetime.now(UTC).timestamp()),
        jti="token-1",
        sid="session-123",
    )
    with patch("snapper.auth.websocket_auth.get_token_manager") as mock_get_token:
        mock_token_manager = MagicMock()
        mock_token_manager.verify_token_with_db = AsyncMock(return_value=token_data)
        mock_get_token.return_value = mock_token_manager
        manager = ConnectionManagerStub()
        router = create_authenticated_websocket_router(manager)
        websocket = WebSocketStub(
            headers={"origin": "http://localhost:8000"},
            cookies={"access_token": "valid_token"},
            messages=[TimeoutError()],
        )
        endpoint = router.routes[0].endpoint
        await endpoint(websocket)
    assert websocket.accepted
    assert len(websocket.closed) == 1
    assert websocket.closed[0] == (4408, "Authentication timeout")
    sent_messages = [json.loads(msg) for msg in websocket.sent]
    assert any(
        msg.get("type") == "auth_failed" and msg.get("reason") == "timeout" for msg in sent_messages
    )
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_handshake_invalid_json_payload() -> None:
    """Handshake fails with invalid JSON payload.

    Given: A WebSocket connection with valid cookie,
    When: Client sends non-JSON message,
    Then: Closes connection with invalid_json reason.
    """
    WebSocketAuthManager.clear_instance()
    token_data = TokenClaims(
        sub="user-1",
        username="alice",
        role=UserRole.OPERATOR,
        permissions=["read:orders"],
        exp=int(datetime.now(UTC).timestamp()) + 600,
        iat=int(datetime.now(UTC).timestamp()),
        jti="token-1",
        sid="session-123",
    )
    with patch("snapper.auth.websocket_auth.get_token_manager") as mock_get_token:
        mock_token_manager = MagicMock()
        mock_token_manager.verify_token_with_db = AsyncMock(return_value=token_data)
        mock_get_token.return_value = mock_token_manager
        manager = ConnectionManagerStub()
        router = create_authenticated_websocket_router(manager)
        websocket = WebSocketStub(
            headers={"origin": "http://localhost:8000"},
            cookies={"access_token": "valid_token"},
            messages=["not valid json"],
        )
        endpoint = router.routes[0].endpoint
        await endpoint(websocket)
    assert websocket.accepted
    assert len(websocket.closed) == 1
    assert websocket.closed[0] == (4401, "Invalid auth payload")
    sent_messages = [json.loads(msg) for msg in websocket.sent]
    assert any(
        msg.get("type") == "auth_failed" and msg.get("reason") == "invalid_json"
        for msg in sent_messages
    )
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_handshake_uses_static_allowed_origins_when_state_missing() -> None:
    """Handshake uses static origins when app state missing.

    Given: A WebSocket with app state missing,
    When: Validating origin,
    Then: Falls back to static allowed origins.
    """
    WebSocketAuthManager.clear_instance()
    manager = ConnectionManagerStub()
    router = create_authenticated_websocket_router(manager)
    websocket = WebSocketStub(
        headers={"origin": "http://localhost:8000"},
        cookies={},
    )
    websocket.app = SimpleNamespace()
    with patch("snapper.server.authenticated_websocket.validate_origin") as mock_validate:
        mock_validate.return_value = True
        endpoint = router.routes[0].endpoint
        await endpoint(websocket)
    assert websocket.accepted
    mock_validate.assert_awaited_once()
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_handshake_success_dispatches_and_sends_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Successful handshake dispatches messages and sends payload.

    Given: A WebSocket with valid authentication,
    When: Completing handshake successfully,
    Then: Sends auth_complete and dispatches message handler.
    """
    WebSocketAuthManager.clear_instance()
    manager = ConnectionManagerStub()
    router = create_authenticated_websocket_router(manager)
    websocket = WebSocketStub(
        headers={"origin": "http://localhost:8000"},
        cookies={"access_token": "token"},
    )
    user = SimpleNamespace(username="alice", delegate_public_id=None)
    auth_result = SimpleNamespace(success=True, user=user, ws_payload={"ok": True})

    async def fake_authenticate_websocket(*args: Any, **kwargs: Any) -> Any:
        return auth_result

    monkeypatch.setattr(
        "snapper.server.authenticated_websocket.authenticate_websocket",
        fake_authenticate_websocket,
    )
    send_calls: list[Any] = []
    dispatch_calls: list[Any] = []

    async def fake_send_auth_complete(
        websocket: Any,
        manager: Any,
        user: Any,
        ws_payload: Any,
        ws_auth_manager: Any,
        db_url: str | None = None,
    ) -> None:
        send_calls.append(ws_payload)

    async def fake_dispatch_messages(*args: Any, **kwargs: Any) -> None:
        dispatch_calls.append(True)

    monkeypatch.setattr(
        "snapper.server.authenticated_websocket.send_auth_complete", fake_send_auth_complete
    )
    monkeypatch.setattr(
        "snapper.server.authenticated_websocket.dispatch_messages", fake_dispatch_messages
    )

    async def allow_origin_async(*args: Any, **kwargs: Any) -> bool:
        return True

    monkeypatch.setattr(
        "snapper.server.authenticated_websocket.validate_origin", allow_origin_async
    )
    endpoint = router.routes[0].endpoint
    await endpoint(websocket)
    assert websocket.accepted
    assert manager.connected
    assert send_calls == [{"ok": True}]
    assert dispatch_calls == [True]
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_handshake_success_without_payload_dispatches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Successful handshake without payload still dispatches.

    Given: Auth result with no ws_payload,
    When: Completing handshake,
    Then: Dispatches messages without sending auth_complete.
    """
    WebSocketAuthManager.clear_instance()
    manager = ConnectionManagerStub()
    router = create_authenticated_websocket_router(manager)
    websocket = WebSocketStub(
        headers={"origin": "http://localhost:8000"},
        cookies={"access_token": "token"},
    )
    user = SimpleNamespace(username="alice", delegate_public_id=None)
    auth_result = SimpleNamespace(success=True, user=user, ws_payload=None)

    async def fake_authenticate(*args: Any, **kwargs: Any) -> Any:
        return auth_result

    monkeypatch.setattr(
        "snapper.server.authenticated_websocket.authenticate_websocket", fake_authenticate
    )
    send_calls: list[Any] = []
    dispatch_calls: list[Any] = []

    async def fake_send_auth_complete(*args: Any, **kwargs: Any) -> None:
        send_calls.append(True)

    async def fake_dispatch_messages(*args: Any, **kwargs: Any) -> None:
        dispatch_calls.append(True)

    monkeypatch.setattr(
        "snapper.server.authenticated_websocket.send_auth_complete", fake_send_auth_complete
    )
    monkeypatch.setattr(
        "snapper.server.authenticated_websocket.dispatch_messages", fake_dispatch_messages
    )

    async def allow_origin(*args: Any, **kwargs: Any) -> bool:
        return True

    monkeypatch.setattr("snapper.server.authenticated_websocket.validate_origin", allow_origin)
    endpoint = router.routes[0].endpoint
    await endpoint(websocket)
    assert websocket.accepted
    assert manager.connected == [(websocket, False)]
    assert manager.disconnected == [websocket]
    assert send_calls == []
    assert dispatch_calls == [True]
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_handshake_invalid_json_message() -> None:
    """Handshake fails with invalid JSON auth message.

    Given: A WebSocket with valid cookie,
    When: Client sends malformed JSON,
    Then: Closes connection with invalid_json reason.
    """
    WebSocketAuthManager.clear_instance()
    token_data = TokenClaims(
        sub="user-1",
        username="alice",
        role=UserRole.OPERATOR,
        permissions=["read:orders"],
        exp=int(datetime.now(UTC).timestamp()) + 600,
        iat=int(datetime.now(UTC).timestamp()),
        jti="token-1",
        sid="session-123",
    )
    with patch("snapper.auth.websocket_auth.get_token_manager") as mock_get_token:
        mock_token_manager = MagicMock()
        mock_token_manager.verify_token_with_db = AsyncMock(return_value=token_data)
        mock_get_token.return_value = mock_token_manager
        manager = ConnectionManagerStub()
        router = create_authenticated_websocket_router(manager)
        websocket = WebSocketStub(
            headers={"origin": "http://localhost:8000"},
            cookies={"access_token": "valid_token"},
            messages=["not valid json"],
        )
        endpoint = router.routes[0].endpoint
        await endpoint(websocket)
    assert websocket.accepted
    assert len(websocket.closed) == 1
    assert websocket.closed[0] == (4401, "Invalid auth payload")
    sent_messages = [json.loads(msg) for msg in websocket.sent]
    assert any(
        msg.get("type") == "auth_failed" and msg.get("reason") == "invalid_json"
        for msg in sent_messages
    )
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_handshake_missing_ws_token() -> None:
    """Handshake fails when ws_token missing from auth message.

    Given: A WebSocket with valid cookie,
    When: Client sends authenticate message without ws_token,
    Then: Closes connection with invalid auth payload reason.
    """
    WebSocketAuthManager.clear_instance()
    token_data = TokenClaims(
        sub="user-1",
        username="alice",
        role=UserRole.OPERATOR,
        permissions=["read:orders"],
        exp=int(datetime.now(UTC).timestamp()) + 600,
        iat=int(datetime.now(UTC).timestamp()),
        jti="token-1",
        sid="session-123",
    )
    with patch("snapper.auth.websocket_auth.get_token_manager") as mock_get_token:
        mock_token_manager = MagicMock()
        mock_token_manager.verify_token_with_db = AsyncMock(return_value=token_data)
        mock_get_token.return_value = mock_token_manager
        manager = ConnectionManagerStub()
        router = create_authenticated_websocket_router(manager)
        websocket = WebSocketStub(
            headers={"origin": "http://localhost:8000"},
            cookies={"access_token": "valid_token"},
            messages=[
                json.dumps(
                    {
                        "type": "authenticate",
                        "session_id": "",
                        "sequence_id": 0,
                        "public_id": "test",
                        "timestamp": "2024-01-01T00:00:00Z",
                    }
                )
            ],
        )
        endpoint = router.routes[0].endpoint
        await endpoint(websocket)
    assert websocket.accepted
    assert len(websocket.closed) == 1
    assert websocket.closed[0] == (4401, "Invalid auth payload")
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_handshake_invalid_ws_token() -> None:
    """Handshake fails with invalid ws_token.

    Given: A WebSocket with valid cookie,
    When: Client sends invalid ws_token,
    Then: Closes connection with Invalid ws_token reason.
    """
    WebSocketAuthManager.clear_instance()
    token_data = TokenClaims(
        sub="user-1",
        username="alice",
        role=UserRole.OPERATOR,
        permissions=["read:orders"],
        exp=int(datetime.now(UTC).timestamp()) + 600,
        iat=int(datetime.now(UTC).timestamp()),
        jti="token-1",
        sid="session-123",
    )
    with patch("snapper.auth.websocket_auth.get_token_manager") as mock_get_token:
        mock_token_manager = MagicMock()
        mock_token_manager.verify_token_with_db = AsyncMock(return_value=token_data)
        mock_get_token.return_value = mock_token_manager
        manager = ConnectionManagerStub()
        router = create_authenticated_websocket_router(manager)
        websocket = WebSocketStub(
            headers={"origin": "http://localhost:8000"},
            cookies={"access_token": "valid_token"},
            messages=[
                json.dumps(
                    {
                        "type": "authenticate",
                        "session_id": "",
                        "sequence_id": 0,
                        "public_id": "test",
                        "timestamp": "2024-01-01T00:00:00Z",
                        "ws_token": "invalid_token",
                    }
                )
            ],
        )
        with patch("snapper.server.authenticated_websocket.get_ws_token_service") as mock_token_svc:
            mock_token_service = MagicMock()
            mock_token_service.verify_and_consume.side_effect = WsTokenError("Invalid token")
            mock_token_svc.return_value = mock_token_service
            endpoint = router.routes[0].endpoint
            await endpoint(websocket)
    assert websocket.accepted
    assert len(websocket.closed) == 1
    assert websocket.closed[0] == (4401, "Invalid ws_token")
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_bridge_creation_when_manager_zmq_bridge_is_none() -> None:
    """ZMQ bridge is created when manager has none.

    Given: A connection manager with no zmq_bridge,
    When: Processing WebSocket authentication,
    Then: Creates and attaches ZmqWebSocketBridgeService.
    """
    WebSocketAuthManager.clear_instance()
    manager = ConnectionManagerStub(bridge=None)
    assert manager.zmq_bridge is None
    router = create_authenticated_websocket_router(manager)
    websocket = WebSocketStub(
        headers={"origin": "http://localhost:8000"},
        cookies={"access_token": "valid_token"},
        messages=[
            json.dumps(
                {
                    "type": "authenticate",
                    "session_id": "",
                    "sequence_id": 0,
                    "public_id": "test",
                    "timestamp": "2024-01-01T00:00:00Z",
                    "ws_token": "valid_token",
                }
            ),
            WebSocketDisconnect(),
        ],
    )
    token_data = TokenClaims(
        sub="user-1",
        username="alice",
        role=UserRole.OPERATOR,
        permissions=["read:orders"],
        exp=int(datetime.now(UTC).timestamp()) + 600,
        iat=int(datetime.now(UTC).timestamp()),
        jti="token-1",
        sid="session-123",
    )
    ws_payload = WsTokenPayload(
        purpose="ws_connect",
        sub="user-1",
        sid_hash="hash123",
        iat=int(datetime.now(UTC).timestamp()),
        exp=int(datetime.now(UTC).timestamp()) + 600,
        jti="ws-1",
    )
    with patch("snapper.server.authenticated_websocket.get_ws_auth_manager") as mock_auth:
        mock_auth_manager = MagicMock()
        user = AuthPrincipal(username="alice", role=UserRole.OPERATOR)
        mock_auth_manager.verify_session_cookie = AsyncMock(return_value=(user, token_data))
        mock_auth_manager.get_connection_expiration.return_value = datetime.now(UTC)
        mock_auth.return_value = mock_auth_manager
        with patch("snapper.server.authenticated_websocket.get_ws_token_service") as mock_token_svc:
            mock_token_service = MagicMock()
            mock_token_service.verify_and_consume.return_value = ws_payload
            mock_token_svc.return_value = mock_token_service
            with patch(
                "snapper.server.authenticated_websocket.get_allowed_topics_for_role"
            ) as mock_topics:
                mock_topics.return_value = []
                endpoint = router.routes[0].endpoint
                await endpoint(websocket)
    assert manager.attached_bridge is not None
    assert isinstance(manager.attached_bridge, ZmqWebSocketBridgeService)
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_websocket_endpoint_handles_unexpected_exception() -> None:
    """WebSocket endpoint handles unexpected exception gracefully.

    Given: A valid authentication setup,
    When: send_auth_complete raises RuntimeError,
    Then: Disconnects client cleanly.
    """
    WebSocketAuthManager.clear_instance()
    token_data = TokenClaims(
        sub="user-1",
        username="alice",
        role=UserRole.OPERATOR,
        permissions=["read:orders"],
        exp=int(datetime.now(UTC).timestamp()) + 600,
        iat=int(datetime.now(UTC).timestamp()),
        jti="token-1",
        sid="session-123",
    )
    ws_payload = WsTokenPayload(
        purpose="ws_connect",
        sub="user-1",
        sid_hash="hash123",
        iat=int(datetime.now(UTC).timestamp()),
        exp=int(datetime.now(UTC).timestamp()) + 600,
        jti="ws-1",
    )
    with patch("snapper.server.authenticated_websocket.get_ws_auth_manager") as mock_auth:
        mock_auth_manager = MagicMock()
        user = AuthPrincipal(username="alice", role=UserRole.OPERATOR)
        mock_auth_manager.verify_session_cookie = AsyncMock(return_value=(user, token_data))
        mock_auth_manager.get_connection_expiration.return_value = datetime.now(UTC)
        mock_auth.return_value = mock_auth_manager
        with patch("snapper.server.authenticated_websocket.get_ws_token_service") as mock_token_svc:
            mock_token_service = MagicMock()
            mock_token_service.verify_and_consume.return_value = ws_payload
            mock_token_svc.return_value = mock_token_service
            manager = ConnectionManagerStub()
            router = create_authenticated_websocket_router(manager)
            websocket = WebSocketStub(
                headers={"origin": "http://localhost:8000"},
                cookies={"access_token": "valid-token"},
                messages=[
                    json.dumps(
                        {
                            "type": "authenticate",
                            "session_id": "",
                            "sequence_id": 0,
                            "public_id": "test",
                            "timestamp": "2024-01-01T00:00:00Z",
                            "ws_token": "valid_token",
                        }
                    ),
                ],
            )
            with patch(
                "snapper.server.authenticated_websocket.get_allowed_topics_for_role"
            ) as mock_topics:
                mock_topics.return_value = []
                with patch(
                    "snapper.server.authenticated_websocket.send_auth_complete"
                ) as mock_send_auth:
                    mock_send_auth.side_effect = RuntimeError("Simulated internal error")
                    endpoint = router.routes[0].endpoint
                    await endpoint(websocket)
    assert len(manager.disconnected) == 1
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_websocket_endpoint_handles_disconnect_during_auth() -> None:
    """WebSocket endpoint catches WebSocketDisconnect during authentication.

    Given: A WebSocket connection from an allowed origin,
    When: The client disconnects during the authentication flow,
    Then: The except WebSocketDisconnect handler logs and completes cleanly.
    """
    WebSocketAuthManager.clear_instance()
    with patch("snapper.server.authenticated_websocket.get_ws_auth_manager") as mock_auth:
        mock_auth_manager = MagicMock()
        mock_auth.return_value = mock_auth_manager
        with patch("snapper.server.authenticated_websocket.get_ws_token_service") as mock_token_svc:
            mock_token_svc.return_value = MagicMock()
            manager = ConnectionManagerStub()
            router = create_authenticated_websocket_router(manager)
            websocket = WebSocketStub(
                headers={"origin": "http://localhost:8000"},
                cookies={"access_token": "valid_token"},
                messages=[],
            )
            with patch(
                "snapper.server.authenticated_websocket.authenticate_websocket",
                new_callable=AsyncMock,
            ) as mock_authenticate:
                mock_authenticate.side_effect = WebSocketDisconnect()
                endpoint = router.routes[0].endpoint
                await endpoint(websocket)
    assert websocket.accepted
    assert len(manager.disconnected) == 0
    mock_auth_manager.disconnect.assert_called_once_with(websocket)
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_websocket_endpoint_treats_send_after_close_as_disconnect() -> None:
    """WebSocket endpoint treats a send-after-close as an ordinary disconnect.

    Given: A WebSocket connection from an allowed origin,
    When: The flow raises Starlette's send-side ``WebSocketDisconnected``
        because the client already closed,
    Then: The endpoint logs at INFO, logs nothing at ERROR, and still cleans
        up the auth-manager entry.

    Regression for #525.
    """
    WebSocketAuthManager.clear_instance()
    with patch("snapper.server.authenticated_websocket.get_ws_auth_manager") as mock_auth:
        mock_auth_manager = MagicMock()
        mock_auth.return_value = mock_auth_manager
        with patch("snapper.server.authenticated_websocket.get_ws_token_service") as mock_token_svc:
            mock_token_svc.return_value = MagicMock()
            manager = ConnectionManagerStub()
            router = create_authenticated_websocket_router(manager)
            websocket = WebSocketStub(
                headers={"origin": "http://localhost:8000"},
                cookies={"access_token": "valid_token"},
                messages=[],
            )
            with (
                patch(
                    "snapper.server.authenticated_websocket.authenticate_websocket",
                    new_callable=AsyncMock,
                ) as mock_authenticate,
                patch("snapper.server.authenticated_websocket.logger") as mock_logger,
            ):
                mock_authenticate.side_effect = WebSocketDisconnected()
                endpoint = router.routes[0].endpoint
                await endpoint(websocket)
    mock_logger.exception.assert_not_called()
    mock_logger.info.assert_called_once_with("WebSocket disconnected for user unauthenticated")
    mock_auth_manager.disconnect.assert_called_once_with(websocket)
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raised", "level"),
    [(WebSocketDisconnected(), "info"), (WebSocketDisconnect(), "info"), (OSError("io"), "error")],
)
async def test_deadline_step_logs_a_departed_client_at_info(raised: Exception, level: str) -> None:
    """A deadline step whose client already left logs INFO; other failures ERROR.

    Given: A warning or expiry step that raises,
    When: The deadline wrapper runs it,
    Then: A client-gone error is logged at INFO and any other error at ERROR,
        and neither propagates.
    """

    async def step() -> None:
        raise raised

    with patch("snapper.interface.websocket.handlers.auth.logger") as mock_logger:
        await _run_deadline_step(step, "send reauth warning")
    assert getattr(mock_logger, level).call_count == 1
    other = "error" if level == "info" else "info"
    assert getattr(mock_logger, other).call_count == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("send_error", "close_error"),
    [
        (WebSocketDisconnected(), None),
        (WebSocketDisconnect(code=1006), None),
        (None, WebSocketDisconnected()),
        (None, WebSocketDisconnect(code=1006)),
    ],
    ids=["send-disconnected", "send-1006", "close-disconnected", "close-1006"],
)
async def test_websocket_endpoint_client_gone_during_origin_rejection_is_quiet(
    send_error: Exception | None, close_error: Exception | None
) -> None:
    """A client that leaves while its origin is rejected is not an ERROR.

    Given: A disallowed origin, and a client that is gone when the real
        ``validate_origin`` sends its ``auth_failed`` frame or closes the
        socket, surfacing as either client-gone type (Starlette turns a
        transport ``OSError`` into ``WebSocketDisconnect(1006)``),
    When: The endpoint runs,
    Then: It logs at INFO, logs nothing at ERROR, and returns without
        raising into the ASGI server.

    Regression for #525 (ordinary disconnects must not reach uvicorn's
    "Exception in ASGI application" ERROR log).
    """
    WebSocketAuthManager.clear_instance()
    with patch("snapper.server.authenticated_websocket.get_ws_auth_manager") as mock_auth:
        mock_auth.return_value = MagicMock()
        with patch("snapper.server.authenticated_websocket.get_ws_token_service") as mock_token_svc:
            mock_token_svc.return_value = MagicMock()
            manager = ConnectionManagerStub()
            router = create_authenticated_websocket_router(manager)
            websocket = WebSocketStub(
                headers={"origin": "https://not-allowed.example"},
                cookies={"access_token": "valid_token"},
                messages=[],
            )
            with (
                patch.object(
                    websocket, "send_text", AsyncMock(side_effect=send_error)
                ) as mock_send,
                patch.object(websocket, "close", AsyncMock(side_effect=close_error)) as mock_close,
                patch("snapper.server.authenticated_websocket.logger") as mock_logger,
            ):
                endpoint = router.routes[0].endpoint
                await endpoint(websocket)
    assert websocket.accepted is True
    mock_send.assert_awaited_once()
    assert mock_close.await_count == (0 if send_error else 1)
    mock_logger.exception.assert_not_called()
    mock_logger.info.assert_called_once_with(
        "WebSocket closed by the client during the origin check"
    )
    WebSocketAuthManager.clear_instance()


@pytest.mark.asyncio
async def test_websocket_endpoint_lets_accept_failures_propagate() -> None:
    """An ``accept`` failure is not treated as an ordinary disconnect.

    Starlette never raises the client-gone types from ``accept`` on a fresh
    socket, and uvicorn already handles a peer lost mid-accept. Swallowing
    an error there would leave the handshake incomplete, so it must reach
    the ASGI server.

    Given: An ``accept`` that raises,
    When: The endpoint runs,
    Then: The error propagates and the origin check never runs.
    """
    WebSocketAuthManager.clear_instance()
    with patch("snapper.server.authenticated_websocket.get_ws_auth_manager") as mock_auth:
        mock_auth.return_value = MagicMock()
        with patch("snapper.server.authenticated_websocket.get_ws_token_service") as mock_token_svc:
            mock_token_svc.return_value = MagicMock()
            router = create_authenticated_websocket_router(ConnectionManagerStub())
            websocket = WebSocketStub(headers={}, cookies={}, messages=[])
            with (
                patch.object(websocket, "accept", AsyncMock(side_effect=WebSocketDisconnected())),
                patch(
                    "snapper.server.authenticated_websocket.validate_origin", AsyncMock()
                ) as mock_validate,
                pytest.raises(WebSocketDisconnected),
            ):
                await router.routes[0].endpoint(websocket)
    mock_validate.assert_not_awaited()
    WebSocketAuthManager.clear_instance()


AUTH_WS_MODULE = cast(Any, auth_ws)
AUTH_HANDLERS_MODULE = cast(Any, auth_handlers)


class DummyTask:
    """Dummy asyncio task for testing."""

    def __init__(self, coro: Any) -> None:
        """Initialize the instance."""
        self._coro = coro
        close = getattr(coro, "close", None)
        if callable(close):
            close()

    def cancel(self) -> None:
        """Cancel the task (no-op for stub)."""
        pass


def datetime_from_timestamp(value: int | None) -> datetime:
    """Convert Unix timestamp to datetime, or return now if None."""
    if value is None:
        return cast(datetime, AUTH_HANDLERS_MODULE.datetime.now(UTC))
    return cast(datetime, AUTH_HANDLERS_MODULE.datetime.fromtimestamp(value, UTC))


class EndpointWebSocketStub:
    """WebSocket stub for endpoint testing."""

    def __init__(
        self,
        *,
        headers: dict[str, str] | None = None,
        cookies: dict[str, str] | None = None,
        messages: list[Any] | None = None,
        settings: SimpleNamespace | None = None,
    ) -> None:
        """Initialize the instance."""
        self.headers = headers or {}
        self.cookies = cookies or {}
        self._messages = messages or []
        self.accepted = False
        self.sent: list[str] = []
        self.closed: list[tuple[int | None, str | None]] = []
        self.client = ("127.0.0.1", 8080)
        self.app = SimpleNamespace(
            state=SimpleNamespace(
                settings=settings or SimpleNamespace(ui_origin="", session_domain=""),
            )
        )

    async def accept(self) -> None:
        """Accept the WebSocket connection."""
        self.accepted = True

    async def send_text(self, payload: str) -> None:
        """Send text payload to client."""
        self.sent.append(payload)

    async def close(self, code: int | None = None, reason: str | None = None) -> None:
        """Close the WebSocket connection."""
        self.closed.append((code, reason))

    async def receive_text(self) -> str:
        """Receive text from client or raise disconnect."""
        if not self._messages:
            raise WebSocketDisconnect()
        item = self._messages.pop(0)
        if isinstance(item, Exception):
            raise item
        return str(item)


class EndpointManagerStub:
    """Connection manager stub for endpoint testing."""

    def __init__(self, *, bridge: Any | None = None) -> None:
        """Initialize the instance."""
        self.zmq_bridge = bridge
        self.attached_bridge: Any | None = None
        self.connected: list[tuple[Any, bool]] = []
        self.disconnected: list[Any] = []
        self._tracker = SequenceTracker()

    @property
    def tracker(self) -> SequenceTracker:
        """Provide sequence tracker for provenance stamping."""
        return self._tracker

    def attach_bridge(self, bridge: Any) -> None:
        """Attach ZMQ bridge to manager."""
        self.attached_bridge = bridge
        self.zmq_bridge = bridge

    async def connect(self, websocket: Any, *, accept: bool = True) -> None:
        """Record WebSocket connection."""
        self.connected.append((websocket, accept))

    async def disconnect(self, websocket: Any) -> None:
        """Record WebSocket disconnection."""
        self.disconnected.append(websocket)


class AuthManagerStub:
    """Auth manager stub for testing."""

    def __init__(self) -> None:
        """Initialize the instance."""
        self.session_result: tuple[Any, Any] | None = None
        self.state = SimpleNamespace(session_id="session-1")
        self.registered: list[tuple[Any, Any, Any, Any]] = []
        self.updated: list[Any] = []
        self.disconnect_calls: list[Any] = []
        self.expiration = datetime_from_timestamp(None)

    async def verify_session_cookie(
        self, websocket: Any, repository: Any
    ) -> tuple[Any, Any] | None:
        """Verify session cookie and return result."""
        return self.session_result

    def register_connection(
        self,
        websocket: Any,
        user: Any,
        token_data: Any,
        ws_payload: Any,
        *,
        warn_task: Any,
        hard_task: Any,
    ) -> None:
        """Register a WebSocket connection."""
        self.registered.append((websocket, user, token_data, ws_payload))

    def get_authenticated_user(self, websocket: Any) -> Any:
        """Return the principal most recently registered for the connection.

        Mirrors the real manager, where ``register_connection`` writes into
        ``authenticated_connections`` and this is the read side. The dispatch
        loop resolves through here once per message instead of holding a
        principal captured when the connection opened.
        """
        for registered_ws, user, _token_data, _ws_payload in reversed(self.registered):
            if registered_ws is websocket:
                return user
        return None

    def get_connection_expiration(self, websocket: Any) -> Any:
        """Return connection expiration time."""
        return self.expiration

    def get_state(self, websocket: Any) -> Any:
        """Return connection state."""
        return self.state

    def update_ws_token_state(
        self,
        websocket: Any,
        new_payload: Any,
        *,
        warn_task: Any,
        hard_task: Any,
    ) -> None:
        """Update WebSocket token state."""
        self.updated.append(new_payload)

    def disconnect(self, websocket: Any) -> None:
        """Record WebSocket disconnection."""
        self.disconnect_calls.append(websocket)

    async def on_authenticate(self, websocket: Any, principal: Any) -> None:
        """No-op delegate-liveness hook matching the real manager."""

    async def on_disconnect(self, websocket: Any, principal: Any) -> None:
        """No-op delegate-liveness hook matching the real manager."""

    async def on_client_ping(self, principal: Any) -> None:
        """No-op ping-liveness hook matching the real manager."""


class TokenServiceStub:
    """Token service stub for testing."""

    def __init__(self) -> None:
        """Initialize the instance."""
        self.verify_handler: Any | None = None
        self.consumed: list[Any] = []
        self.marked: list[Any] = []

    def verify(self, token: str, *, expected_sub: str, expected_sid_hash: str) -> Any:
        """Verify token and return payload."""
        if callable(self.verify_handler):
            return self.verify_handler(token, expected_sub, expected_sid_hash)
        if isinstance(self.verify_handler, Exception):
            raise self.verify_handler
        return SimpleNamespace(exp=int(datetime.now(UTC).timestamp()))

    def verify_and_consume(self, token: str, *, expected_sub: str, expected_sid_hash: str) -> Any:
        """Verify and consume token and return payload."""
        payload = self.verify(
            token,
            expected_sub=expected_sub,
            expected_sid_hash=expected_sid_hash,
        )
        self.consumed.append(payload)
        return payload

    def mark_used(self, payload: Any) -> None:
        """Mark token payload as used."""
        self.marked.append(payload)


@pytest.fixture
def endpoint_factory(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Provide factory for creating WebSocket endpoints with stubs."""

    def _factory(
        manager: EndpointManagerStub,
        auth_stub: AuthManagerStub | None = None,
        token_stub: TokenServiceStub | None = None,
    ) -> tuple[Any, AuthManagerStub, TokenServiceStub]:
        auth_instance = auth_stub or AuthManagerStub()
        token_instance = token_stub or TokenServiceStub()
        settings_stub = SimpleNamespace(
            server_port=1234,
            ui_origin="",
            session_domain="",
            db_url=BootstrapSettingsLoader().db_url,
        )
        monkeypatch.setattr(auth_ws, "get_ws_auth_manager", lambda: auth_instance)
        monkeypatch.setattr(auth_ws, "get_ws_token_service", lambda: token_instance)
        monkeypatch.setattr(auth_ws, "get_settings", lambda: settings_stub)

        def fake_bridge_factory(_manager: Any) -> str:
            return "bridge"

        def fake_allowed_topics(_manager: Any, _role: UserRole) -> list[str]:
            return ["market.kraken.BTC-USD.candles.1m"]

        def fake_create_task(coro: Any) -> DummyTask:
            return DummyTask(coro)

        monkeypatch.setattr(auth_ws, "ZmqWebSocketBridgeService", fake_bridge_factory)
        monkeypatch.setattr(auth_ws, "get_allowed_topics_for_role", fake_allowed_topics)
        auth_handlers_asyncio = AUTH_HANDLERS_MODULE.asyncio
        monkeypatch.setattr(auth_handlers_asyncio, "create_task", fake_create_task)

        async def _noop_sleep(*_args: Any, **_kwargs: Any) -> None:
            return None

        monkeypatch.setattr(auth_handlers_asyncio, "sleep", _noop_sleep)
        router = create_authenticated_websocket_router(cast(Any, manager))
        endpoint = cast(Any, router.routes[0]).endpoint
        return endpoint, auth_instance, token_instance

    return _factory


@pytest.mark.asyncio
async def test_ws_endpoint_rejects_forbidden_origin(endpoint_factory: Any) -> None:
    """WebSocket endpoint rejects forbidden origin.

    Given: A WebSocket from malicious.example origin,
    When: Attempting connection,
    Then: Closes with origin_forbidden and 4403 code.
    """
    manager = EndpointManagerStub()
    endpoint, auth_stub, _ = endpoint_factory(manager)
    auth_stub.session_result = None
    websocket = EndpointWebSocketStub(headers={"origin": "https://malicious.example"})
    await endpoint(websocket)
    assert json.loads(websocket.sent[-1])["reason"] == "origin_forbidden"
    assert websocket.closed[-1][0] == 4403
    assert manager.attached_bridge is None


@pytest.mark.asyncio
async def test_ws_endpoint_attaches_bridge_and_handles_missing_cookie(
    endpoint_factory: Any,
) -> None:
    """Endpoint attaches bridge and handles missing cookie.

    Given: A WebSocket from localhost without session cookie,
    When: Attempting connection,
    Then: Attaches bridge and closes with missing_cookie reason.
    """
    manager = EndpointManagerStub()
    endpoint, auth_stub, _ = endpoint_factory(manager)
    auth_stub.session_result = None
    websocket = EndpointWebSocketStub(headers={"origin": "http://localhost:8000"})
    await endpoint(websocket)
    assert manager.attached_bridge == "bridge"
    assert json.loads(websocket.sent[-1])["reason"] == "missing_cookie"
    assert websocket.closed[-1][0] == 4401


@pytest.mark.asyncio
async def test_ws_endpoint_timeout_during_auth(
    endpoint_factory: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Endpoint handles authentication timeout.

    Given: A WebSocket with valid session,
    When: wait_for raises TimeoutError,
    Then: Closes with timeout reason and 4408 code.
    """
    manager = EndpointManagerStub(bridge="existing")
    endpoint, auth_stub, _ = endpoint_factory(manager)
    auth_stub.session_result = (
        SimpleNamespace(id="user-1", role=UserRole.VIEWER, username="u1"),
        SimpleNamespace(sid="sid-1"),
    )

    class _ImmediateTimeout:
        """Context manager that immediately raises TimeoutError."""

        def __init__(self, _delay: float | None) -> None:
            pass

        async def __aenter__(self) -> _ImmediateTimeout:
            raise TimeoutError()

        async def __aexit__(self, *_args: object) -> None:
            pass

    auth_handlers_asyncio = AUTH_HANDLERS_MODULE.asyncio
    monkeypatch.setattr(auth_handlers_asyncio, "timeout", cast(Any, _ImmediateTimeout))
    websocket = EndpointWebSocketStub(headers={"origin": "http://localhost:8000"})
    await endpoint(websocket)
    assert json.loads(websocket.sent[-1])["reason"] == "timeout"
    assert websocket.closed[-1][0] == 4408
    assert manager.connected == []


@pytest.mark.asyncio
async def test_ws_endpoint_rejects_invalid_json(
    endpoint_factory: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Endpoint rejects invalid JSON message.

    Given: A WebSocket with valid session,
    When: Client sends malformed JSON,
    Then: Closes with invalid_json reason and 4401 code.
    """
    manager = EndpointManagerStub(bridge="existing")
    endpoint, auth_stub, _ = endpoint_factory(manager)
    auth_stub.session_result = (
        SimpleNamespace(id="user-2", role=UserRole.VIEWER, username="u2"),
        SimpleNamespace(sid="sid-2"),
    )

    class _PassthroughTimeout:
        """Context manager that does not enforce any timeout."""

        def __init__(self, _delay: float | None) -> None:
            pass

        async def __aenter__(self) -> _PassthroughTimeout:
            return self

        async def __aexit__(self, *_args: object) -> None:
            pass

    auth_handlers_asyncio = AUTH_HANDLERS_MODULE.asyncio
    monkeypatch.setattr(auth_handlers_asyncio, "timeout", cast(Any, _PassthroughTimeout))
    websocket = EndpointWebSocketStub(
        headers={"origin": "http://localhost:8000"},
        messages=["{"],
    )
    await endpoint(websocket)
    assert json.loads(websocket.sent[-1])["reason"] == "invalid_json"
    assert websocket.closed[-1][0] == 4401


@pytest.mark.asyncio
async def test_ws_endpoint_rejects_invalid_message_type(
    endpoint_factory: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Endpoint rejects invalid message type.

    Given: A WebSocket with valid session,
    When: Client sends empty JSON object,
    Then: Closes with auth_failed type and 4401 code.
    """
    manager = EndpointManagerStub(bridge="existing")
    endpoint, auth_stub, _ = endpoint_factory(manager)
    auth_stub.session_result = (
        SimpleNamespace(id="user-3", role=UserRole.VIEWER, username="u3"),
        SimpleNamespace(sid="sid-3"),
    )

    class _PassthroughTimeout:
        """Context manager that does not enforce any timeout."""

        def __init__(self, _delay: float | None) -> None:
            pass

        async def __aenter__(self) -> _PassthroughTimeout:
            return self

        async def __aexit__(self, *_args: object) -> None:
            pass

    auth_handlers_asyncio = AUTH_HANDLERS_MODULE.asyncio
    monkeypatch.setattr(auth_handlers_asyncio, "timeout", cast(Any, _PassthroughTimeout))
    websocket = EndpointWebSocketStub(
        headers={"origin": "http://localhost:8000"},
        messages=["{}"],
    )
    await endpoint(websocket)
    assert websocket.closed[-1][0] == 4401
    assert json.loads(websocket.sent[-1])["type"] == "auth_failed"


@pytest.mark.asyncio
async def test_ws_endpoint_requires_ws_token(
    endpoint_factory: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Endpoint requires ws_token in authenticate message.

    Given: A WebSocket with valid session,
    When: Client sends authenticate without ws_token,
    Then: Closes with Invalid auth payload reason.
    """
    manager = EndpointManagerStub(bridge="existing")
    endpoint, auth_stub, _ = endpoint_factory(manager)
    auth_stub.session_result = (
        SimpleNamespace(id="user-4", role=UserRole.OPERATOR, username="u4"),
        SimpleNamespace(sid="sid-4"),
    )

    class _PassthroughTimeout:
        """Context manager that does not enforce any timeout."""

        def __init__(self, _delay: float | None) -> None:
            pass

        async def __aenter__(self) -> _PassthroughTimeout:
            return self

        async def __aexit__(self, *_args: object) -> None:
            pass

    auth_handlers_asyncio = AUTH_HANDLERS_MODULE.asyncio
    monkeypatch.setattr(auth_handlers_asyncio, "timeout", cast(Any, _PassthroughTimeout))
    websocket = EndpointWebSocketStub(
        headers={"origin": "http://localhost:8000"},
        messages=[
            '{"type": "authenticate", "session_id": "", "sequence_id": 0, "public_id": "test", "timestamp": "2024-01-01T00:00:00Z"}'
        ],
    )
    await endpoint(websocket)
    assert json.loads(websocket.sent[-1])["type"] == "auth_failed"
    assert websocket.closed[-1][1] == "Invalid auth payload"


@pytest.mark.asyncio
async def test_ws_endpoint_handles_token_replay(
    endpoint_factory: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Endpoint handles ws_token replay attack.

    Given: A WebSocket with valid session,
    When: Client sends already-used ws_token,
    Then: Closes with ws_token replay reason.
    """
    manager = EndpointManagerStub(bridge="existing")
    endpoint, auth_stub, token_stub = endpoint_factory(manager)
    auth_stub.session_result = (
        SimpleNamespace(id="user-5", role=UserRole.OPERATOR, username="u5"),
        SimpleNamespace(sid="sid-5"),
    )
    token_stub.verify_handler = WsTokenAlreadyUsedError()

    class _PassthroughTimeout:
        """Context manager that does not enforce any timeout."""

        def __init__(self, _delay: float | None) -> None:
            pass

        async def __aenter__(self) -> _PassthroughTimeout:
            return self

        async def __aexit__(self, *_args: object) -> None:
            pass

    auth_handlers_asyncio = AUTH_HANDLERS_MODULE.asyncio
    monkeypatch.setattr(auth_handlers_asyncio, "timeout", cast(Any, _PassthroughTimeout))
    websocket = EndpointWebSocketStub(
        headers={"origin": "http://localhost:8000"},
        messages=[
            '{"type": "authenticate", "session_id": "", "sequence_id": 0, "public_id": "test", "timestamp": "2024-01-01T00:00:00Z", "ws_token": "token"}'
        ],
    )
    await endpoint(websocket)
    assert json.loads(websocket.sent[-1])["type"] == "auth_failed"
    assert websocket.closed[-1][1] == "ws_token replay"


@pytest.mark.asyncio
async def test_ws_endpoint_handles_invalid_token(
    endpoint_factory: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Endpoint handles invalid ws_token.

    Given: A WebSocket with valid session,
    When: Client sends invalid ws_token,
    Then: Closes with Invalid ws_token reason.
    """
    manager = EndpointManagerStub(bridge="existing")
    endpoint, auth_stub, token_stub = endpoint_factory(manager)
    auth_stub.session_result = (
        SimpleNamespace(id="user-6", role=UserRole.OPERATOR, username="u6"),
        SimpleNamespace(sid="sid-6"),
    )
    token_stub.verify_handler = WsTokenError()

    class _PassthroughTimeout:
        """Context manager that does not enforce any timeout."""

        def __init__(self, _delay: float | None) -> None:
            pass

        async def __aenter__(self) -> _PassthroughTimeout:
            return self

        async def __aexit__(self, *_args: object) -> None:
            pass

    auth_handlers_asyncio = AUTH_HANDLERS_MODULE.asyncio
    monkeypatch.setattr(auth_handlers_asyncio, "timeout", cast(Any, _PassthroughTimeout))
    websocket = EndpointWebSocketStub(
        headers={"origin": "http://localhost:8000"},
        messages=[
            '{"type": "authenticate", "session_id": "", "sequence_id": 0, "public_id": "test", "timestamp": "2024-01-01T00:00:00Z", "ws_token": "token"}'
        ],
    )
    await endpoint(websocket)
    assert websocket.closed[-1][1] == "Invalid ws_token"


@pytest.mark.asyncio
async def test_ws_endpoint_success_and_reauth_flow(
    endpoint_factory: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Endpoint handles successful auth and reauth flow.

    Given: A WebSocket with valid credentials,
    When: Authenticating then re-authenticating,
    Then: Completes both auth and reauth successfully.
    """
    manager = EndpointManagerStub(bridge="existing")
    endpoint, auth_stub, token_stub = endpoint_factory(manager)
    now_exp = int(datetime.now(UTC).timestamp())
    auth_stub.session_result = (
        SimpleNamespace(
            id="user-7",
            role=UserRole.ADMIN,
            username="u7",
            permissions=None,
            permission_scope_version=None,
        ),
        SimpleNamespace(sid="sid-7"),
    )
    auth_stub.expiration = datetime_from_timestamp(now_exp)

    def verify_handler(token: str, _sub: str, _sid_hash: str) -> Any:
        if token == "valid-token":
            return SimpleNamespace(exp=now_exp)
        if token == "reauth-token":
            return SimpleNamespace(exp=now_exp + 120)
        raise AssertionError(f"Unexpected token {token}")

    token_stub.verify_handler = verify_handler

    class _PassthroughTimeout:
        """Context manager that does not enforce any timeout."""

        def __init__(self, _delay: float | None) -> None:
            pass

        async def __aenter__(self) -> _PassthroughTimeout:
            return self

        async def __aexit__(self, *_args: object) -> None:
            pass

    auth_handlers_asyncio = AUTH_HANDLERS_MODULE.asyncio
    monkeypatch.setattr(auth_handlers_asyncio, "timeout", cast(Any, _PassthroughTimeout))
    websocket = EndpointWebSocketStub(
        headers={"origin": "http://localhost:8000"},
        messages=[
            '{"type": "authenticate", "session_id": "", "sequence_id": 0, "public_id": "test", "timestamp": "2024-01-01T00:00:00Z", "ws_token": "valid-token"}',
            '{"type": "reauth", "session_id": "", "sequence_id": 0, "public_id": "test", "timestamp": "2024-01-01T00:00:00Z", "ws_token": "reauth-token"}',
            WebSocketDisconnect(),
        ],
        settings=SimpleNamespace(ui_origin="https://ui.example/", session_domain="example.com "),
    )
    await endpoint(websocket)
    assert manager.connected
    assert manager.disconnected
    assert any(msg for msg in websocket.sent if "auth_complete" in msg)
    assert any(msg for msg in websocket.sent if "reauth_ok" in msg)
    assert auth_stub.updated
    assert len(token_stub.consumed) == 2
    assert not token_stub.marked
    assert websocket.accepted
    assert auth_stub.disconnect_calls


FILTER_TOPICS: Any = filter_topics
DETERMINE_TOPIC_CATEGORY: Any = determine_topic_category
HANDLE_PING: Any = handle_ping
HANDLE_GET_SUBSCRIPTIONS: Any = handle_get_subscriptions
HANDLE_SUBSCRIBE: Any = handle_subscribe
HANDLE_UNSUBSCRIBE: Any = handle_unsubscribe


class WebSocketStubV2:
    """Simplified WebSocket stub for handler testing."""

    def __init__(self) -> None:
        """Initialize the instance."""
        self.sent: list[str] = []
        self.closed: list[tuple[int | None, str | None]] = []

    async def send_text(self, payload: str) -> None:
        """Send text payload to client."""
        self.sent.append(payload)

    async def close(self, code: int | None = None, reason: str | None = None) -> None:
        """Close the WebSocket connection."""
        self.closed.append((code, reason))


class BridgeStub:
    """ZMQ bridge stub for testing."""

    def __init__(self) -> None:
        """Initialize the instance."""
        self.added: list[tuple[object, list[str]]] = []
        self.removed: list[tuple[Any, list[str]]] = []

    async def add_subscription(self, websocket: object, topics: list[str]) -> list[str]:
        """Record subscription addition."""
        self.added.append((websocket, topics))
        return topics

    async def remove_subscription(self, websocket: Any, topics: list[str]) -> None:
        """Record subscription removal."""
        self.removed.append((websocket, topics))


class ManagerStub:
    """Connection manager stub for handler testing."""

    def __init__(self) -> None:
        """Initialize the instance."""
        self.active_connections: list[Any] = [object()]
        self._subscriptions: dict[Any, set[str]] = {}
        self.zmq_bridge = BridgeStub()
        self._tracker = SequenceTracker()

    @property
    def tracker(self) -> SequenceTracker:
        """Provide sequence tracker for provenance stamping."""
        return self._tracker

    def set_subscriptions(self, websocket: Any, topics: set[str]) -> None:
        """Set subscriptions for a WebSocket."""
        self._subscriptions[websocket] = topics

    def get_client_subscriptions(self, websocket: Any) -> set[str]:
        """Get subscriptions for a WebSocket."""
        return self._subscriptions.get(websocket, set())

    def subscribe_client(self, websocket: Any, topic: str) -> bool:
        """Subscribe client to a topic."""
        self._subscriptions.setdefault(websocket, set()).add(topic)
        return True

    def unsubscribe_client(self, websocket: Any, topic: str) -> None:
        """Unsubscribe client from a topic."""
        if websocket in self._subscriptions:
            self._subscriptions[websocket].discard(topic)


def test_filter_topics_respects_allowed_sets() -> None:
    """Filter topics respects allowed sets and categories.

    Given: Allowed topics and categories sets,
    When: Filtering mixed topic list,
    Then: Returns allowed and denied lists correctly.
    """
    allowed_topics = {"market.kraken.BTC-USD.candles.1m"}
    allowed_categories = {"signals"}
    topics = [
        "market.kraken.BTC-USD.candles.1m",
        "signals.kraken.BTC-USD.live",
        "orders.commands.kraken.BTC-USD.submit",
        "signals.kraken.BTC-USD.live",
    ]
    allowed, denied = FILTER_TOPICS(
        topics,
        allowed_topics,
        allowed_categories,
    )
    assert allowed == [
        "market.kraken.BTC-USD.candles.1m",
        "signals.kraken.BTC-USD.live",
    ]
    assert denied == ["orders.commands.kraken.BTC-USD.submit"]


def test_determine_topic_category_fallbacks() -> None:
    """Determine topic category maps prefixes correctly.

    Given: Various topic strings,
    When: Determining category,
    Then: Returns correct category or None for unknown.
    """
    assert DETERMINE_TOPIC_CATEGORY("market.kraken.BTC-USD.candles.1m") == "market"
    assert DETERMINE_TOPIC_CATEGORY("trade.kraken.BTC-USD.live") is None
    assert DETERMINE_TOPIC_CATEGORY("orders.commands.kraken.BTC-USD.submit") == "trade"
    assert DETERMINE_TOPIC_CATEGORY("orders.events.kraken.BTC-USD.executed") == "trade_events"
    assert DETERMINE_TOPIC_CATEGORY("unknown.topic") is None
    assert DETERMINE_TOPIC_CATEGORY("candle") == "market"
    assert DETERMINE_TOPIC_CATEGORY("tick") == "market"
    assert DETERMINE_TOPIC_CATEGORY("execution") == "trade_events"
    assert DETERMINE_TOPIC_CATEGORY("heartbeat") == "system"
    assert DETERMINE_TOPIC_CATEGORY("unknown") is None


def test_determine_topic_category_edge_cases() -> None:
    """Determine topic category handles edge cases correctly.

    Given: Edge case topic strings (single segment, empty-ish, two-level prefixes),
    When: Determining category,
    Then: Returns correct category with no regression.
    """
    assert DETERMINE_TOPIC_CATEGORY("market") == "market"
    assert DETERMINE_TOPIC_CATEGORY("market.") == "market"
    assert DETERMINE_TOPIC_CATEGORY("signals") == "signals"
    assert DETERMINE_TOPIC_CATEGORY("signals.macd") == "signals"
    assert DETERMINE_TOPIC_CATEGORY("signals.invalid") == "signals"
    assert DETERMINE_TOPIC_CATEGORY("strategy.invalid") == "strategy"
    assert DETERMINE_TOPIC_CATEGORY("system") == "system"
    assert DETERMINE_TOPIC_CATEGORY("system.metrics") == "system"
    assert DETERMINE_TOPIC_CATEGORY("system.heartbeats.executor.kraken") == "system"
    assert DETERMINE_TOPIC_CATEGORY("admin") == "admin"
    assert DETERMINE_TOPIC_CATEGORY("admin.users") == "admin"
    assert DETERMINE_TOPIC_CATEGORY("orders") is None
    assert DETERMINE_TOPIC_CATEGORY("orders.unknown.kraken") is None
    assert DETERMINE_TOPIC_CATEGORY("") is None


@pytest.mark.asyncio
async def test_handle_ping_reports_active_connections() -> None:
    """Handle ping reports active connection count.

    Given: A manager with one active connection,
    When: Handling ping message,
    Then: Returns pong with active_connections count.
    """
    websocket = WebSocketStub()
    manager = ManagerStub()
    await HANDLE_PING(cast(Any, websocket), manager)
    payload = json.loads(websocket.sent[-1])
    assert payload["type"] == "pong"
    assert payload["active_connections"] == 1


@pytest.mark.asyncio
async def test_handle_get_subscriptions_uses_helper() -> None:
    """Handle get_subscriptions returns current and available topics.

    Given: A WebSocket with active subscription,
    When: Handling get_subscriptions,
    Then: Returns current subscriptions and available topics.
    """
    websocket = WebSocketStub()
    manager = ManagerStub()
    manager.set_subscriptions(websocket, {"signals.kraken.BTC-USD.live"})
    with patch(
        "snapper.interface.websocket.handlers.subscribe.get_allowed_topics_for_role",
        return_value=["market.kraken.BTC-USD.candles.1m"],
    ):
        await HANDLE_GET_SUBSCRIPTIONS(cast(Any, websocket), manager, UserRole.OPERATOR)
    response = json.loads(websocket.sent[-1])
    assert response["type"] == "subscriptions_list"
    assert response["subscriptions"] == ["signals.kraken.BTC-USD.live"]
    assert response["available_topics"] == ["market.kraken.BTC-USD.candles.1m"]


@pytest.mark.asyncio
async def test_handle_subscribe_reports_invalid_topics() -> None:
    """Subscribe reports invalid topic format.

    Given: Invalid subscription pattern,
    When: Handling subscribe,
    Then: Returns error with invalid topic details.
    """
    websocket = WebSocketStub()
    manager = ManagerStub()
    with patch(
        "snapper.interface.websocket.handlers.subscribe.validate_subscription_pattern",
        return_value=(False, "bad"),
    ):
        await HANDLE_SUBSCRIBE(
            cast(Any, websocket),
            WSSubscribeRequest(
                session_id="",
                sequence_id=0,
                public_id="test",
                timestamp=datetime(2024, 1, 1, tzinfo=UTC),
                topics=["market.kraken.BTC-USD.candles.1m"],
            ),
            manager,
            AuthPrincipal(username="u", role=UserRole.OPERATOR),
        )
    response = json.loads(websocket.sent[-1])
    assert response["type"] == "error"
    assert "Invalid topic format" in response["message"]
    assert "bad" in response["message"]
    assert not manager.zmq_bridge.added


@pytest.mark.asyncio
async def test_handle_subscribe_success_for_viewer_signals() -> None:
    """Subscribe grants all requested viewer trading topics.

    Given: A viewer requesting market and signals topics,
    When: Handling subscribe,
    Then: Returns subscribed status with both topics allowed and no denials.
    """
    websocket = WebSocketStub()
    manager = ManagerStub()

    def fake_validate(topic: str) -> tuple[bool, str]:
        return True, ""

    with (
        patch(
            "snapper.interface.websocket.handlers.subscribe.validate_subscription_pattern",
            side_effect=fake_validate,
        ),
        patch(
            "snapper.interface.websocket.topic_authorization.get_allowed_topics_for_role",
            return_value=["market.kraken.BTC-USD.candles.1m"],
        ),
    ):
        await HANDLE_SUBSCRIBE(
            cast(Any, websocket),
            WSSubscribeRequest(
                session_id="",
                sequence_id=0,
                public_id="test",
                timestamp=datetime(2024, 1, 1, tzinfo=UTC),
                topics=["market.kraken.BTC-USD.candles.1m", "signals.kraken.BTC-USD.live"],
            ),
            manager,
            AuthPrincipal(username="u", role=UserRole.VIEWER),
        )
    response = json.loads(websocket.sent[-1])
    assert response["status"] == "subscribed"
    assert response["denied_topics"] == []
    assert manager.zmq_bridge.added
    _, topics_added = manager.zmq_bridge.added[-1]
    assert topics_added == [
        "market.kraken.BTC-USD.candles.1m",
        "signals.kraken.BTC-USD.live",
    ]


@pytest.mark.asyncio
async def test_handle_unsubscribe_handles_unknown() -> None:
    """Unsubscribe handles unknown topic gracefully.

    Given: A subscription to 'known.topic',
    When: Unsubscribing from 'unknown.topic',
    Then: Returns no_topics status.
    """
    websocket = WebSocketStub()
    manager = ManagerStub()
    manager.set_subscriptions(websocket, {"known.topic"})
    await HANDLE_UNSUBSCRIBE(
        cast(Any, websocket),
        WSUnsubscribeRequest(
            session_id="",
            sequence_id=0,
            public_id="test",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            topics=["unknown.topic"],
        ),
        manager,
    )
    response = json.loads(websocket.sent[-1])
    assert response["status"] == "no_topics"


@pytest.mark.asyncio
async def test_handle_unsubscribe_success() -> None:
    """Unsubscribe removes active subscription.

    Given: An active signals subscription,
    When: Unsubscribing from that topic,
    Then: Returns unsubscribed status and removes from bridge.
    """
    websocket = WebSocketStub()
    manager = ManagerStub()
    manager.set_subscriptions(websocket, {"signals.kraken.BTC-USD.live"})
    await HANDLE_UNSUBSCRIBE(
        cast(Any, websocket),
        WSUnsubscribeRequest(
            session_id="",
            sequence_id=0,
            public_id="test",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            topics=["signals.kraken.BTC-USD.live"],
        ),
        manager,
    )
    response = json.loads(websocket.sent[-1])
    assert response["status"] == "unsubscribed"
    assert manager.zmq_bridge.removed


@pytest.fixture
def mock_websocket() -> MagicMock:
    """Provide mock WebSocket with async methods."""
    ws = MagicMock()
    ws.send_text = AsyncMock()
    ws.receive_text = AsyncMock()
    ws.close = AsyncMock()
    return ws


@pytest.fixture
def mock_user() -> AuthPrincipal:
    """Provide mock admin auth principal."""
    return AuthPrincipal(
        username="testuser",
        email="test@example.com",
        role=UserRole.ADMIN,
    )


@pytest.fixture
def mock_token_data() -> MagicMock:
    """Provide mock token data with session ID."""
    token = MagicMock()
    token.sid = "session-id-123"
    return token


@pytest.fixture
def mock_ws_payload() -> WsTokenPayload:
    """Provide valid WebSocket token payload."""
    return WsTokenPayload(
        purpose="websocket",
        sub="user-123",
        sid_hash="hashed-sid",
        exp=int((datetime.now(UTC) + timedelta(hours=1)).timestamp()),
        iat=int(datetime.now(UTC).timestamp()),
        jti="token-jti-123",
    )


@pytest.fixture
def mock_ws_auth_manager() -> MagicMock:
    """Provide mock WebSocket authentication manager."""
    manager = MagicMock()
    manager.verify_session_cookie = MagicMock()
    manager.register_connection = MagicMock()
    manager.get_state = MagicMock()
    manager.update_ws_token_state = MagicMock()
    return manager


@pytest.fixture
def mock_ws_token_service() -> MagicMock:
    """Provide mock WebSocket token service."""
    service = MagicMock()
    service.verify_and_consume = MagicMock()
    service.verify = MagicMock()
    service.mark_used = MagicMock()
    return service


@pytest.fixture
def tracker() -> SequenceTracker:
    """Provide a SequenceTracker for provenance stamping."""
    return SequenceTracker()


class TestAuthResult:
    """Tests for AuthResult data class."""

    def test_auth_result_success(
        self, mock_user: AuthPrincipal, mock_ws_payload: WsTokenPayload
    ) -> None:
        """AuthResult holds success state with user and payload.

        Given: A successful authentication,
        When: Creating AuthResult with user and tasks,
        Then: All fields populated correctly.
        """
        warn_task = MagicMock()
        hard_task = MagicMock()
        result = AuthResult(
            success=True,
            user=mock_user,
            ws_payload=mock_ws_payload,
            warn_task=warn_task,
            hard_task=hard_task,
        )
        assert result.success is True
        assert result.user == mock_user
        assert result.ws_payload == mock_ws_payload
        assert result.warn_task == warn_task
        assert result.hard_task == hard_task

    def test_auth_result_failure(self) -> None:
        """AuthResult holds failure state with None fields.

        Given: A failed authentication,
        When: Creating AuthResult with success=False,
        Then: All optional fields are None.
        """
        result = AuthResult(success=False)
        assert result.success is False
        assert result.user is None
        assert result.ws_payload is None
        assert result.warn_task is None
        assert result.hard_task is None


class TestCreateDeadlineTasks:
    """Tests for deadline task creation."""

    @pytest.mark.asyncio
    async def test_creates_warning_and_deadline_tasks(
        self, mock_websocket: MagicMock, tracker: SequenceTracker
    ) -> None:
        """Create deadline tasks returns both warn and hard tasks.

        Given: A WebSocket and future expiration timestamp,
        When: Creating deadline tasks,
        Then: Returns both asyncio tasks that can be cancelled.
        """
        exp_timestamp = int((datetime.now(UTC) + timedelta(hours=1)).timestamp())
        warn_task, hard_task = create_deadline_tasks(mock_websocket, exp_timestamp, tracker)
        assert isinstance(warn_task, asyncio.Task)
        assert isinstance(hard_task, asyncio.Task)
        warn_task.cancel()
        hard_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await warn_task
        with pytest.raises(asyncio.CancelledError):
            await hard_task

    @pytest.mark.asyncio
    async def test_warning_task_sends_reauth_required(
        self, mock_websocket: MagicMock, tracker: SequenceTracker
    ) -> None:
        """Warning task sends reauth_required message.

        Given: An expiration timestamp in the past,
        When: Warning task runs,
        Then: Sends reauth_required message to WebSocket.
        """
        exp_timestamp = int((datetime.now(UTC) - timedelta(seconds=30)).timestamp())
        warn_task, hard_task = create_deadline_tasks(mock_websocket, exp_timestamp, tracker)
        await asyncio.sleep(0.05)
        assert mock_websocket.send_text.called
        sent_data = json.loads(mock_websocket.send_text.call_args_list[0][0][0])
        assert sent_data["type"] == "reauth_required"
        warn_task.cancel()
        hard_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await warn_task
        with contextlib.suppress(asyncio.CancelledError):
            await hard_task

    @pytest.mark.asyncio
    async def test_deadline_task_closes_connection(
        self, mock_websocket: MagicMock, tracker: SequenceTracker
    ) -> None:
        """Deadline task closes connection after grace period.

        Given: An expiration well past grace period,
        When: Deadline task runs,
        Then: Sends auth_expired and closes connection.
        """
        exp_timestamp = int(
            (datetime.now(UTC) - REAUTH_GRACE_PERIOD - timedelta(seconds=5)).timestamp()
        )
        warn_task, hard_task = create_deadline_tasks(mock_websocket, exp_timestamp, tracker)
        await asyncio.sleep(0.5)
        calls = [call[0][0] for call in mock_websocket.send_text.call_args_list]
        has_expired = any('"type":"auth_expired"' in call for call in calls)
        assert has_expired
        assert mock_websocket.close.called
        mock_websocket.close.assert_called_with(code=4401, reason="Authorization expired")
        warn_task.cancel()
        hard_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await warn_task
        with contextlib.suppress(asyncio.CancelledError):
            await hard_task


class TestAuthenticateWebsocket:
    """Tests for WebSocket authentication handler."""

    @pytest.mark.asyncio
    async def test_missing_session_cookie(
        self,
        mock_websocket: MagicMock,
        mock_ws_auth_manager: MagicMock,
        mock_ws_token_service: MagicMock,
        tracker: SequenceTracker,
    ) -> None:
        """Authenticate fails with missing session cookie.

        Given: No valid session cookie,
        When: Authenticating WebSocket,
        Then: Returns failure with missing_cookie reason.
        """
        mock_ws_auth_manager.verify_session_cookie = AsyncMock(return_value=None)
        result = await authenticate_websocket(
            mock_websocket, mock_ws_auth_manager, mock_ws_token_service, tracker, MagicMock()
        )
        assert result.success is False
        mock_websocket.send_text.assert_called()
        sent = json.loads(mock_websocket.send_text.call_args_list[0][0][0])
        assert sent["type"] == "auth_failed"
        assert sent["reason"] == "missing_cookie"
        mock_websocket.close.assert_called_with(code=4401, reason="Authentication cookie missing")

    @pytest.mark.asyncio
    async def test_authentication_timeout(
        self,
        mock_websocket: MagicMock,
        mock_ws_auth_manager: MagicMock,
        mock_ws_token_service: MagicMock,
        mock_user: AuthPrincipal,
        mock_token_data: MagicMock,
        tracker: SequenceTracker,
    ) -> None:
        """Authenticate fails on client timeout.

        Given: Valid session but client times out,
        When: Waiting for client response,
        Then: Returns failure with timeout reason.
        """
        mock_ws_auth_manager.verify_session_cookie = AsyncMock(
            return_value=(
                mock_user,
                mock_token_data,
            )
        )
        mock_websocket.receive_text.side_effect = TimeoutError()
        result = await authenticate_websocket(
            mock_websocket, mock_ws_auth_manager, mock_ws_token_service, tracker, MagicMock()
        )
        assert result.success is False
        calls = mock_websocket.send_text.call_args_list
        timeout_sent = any('"reason":"timeout"' in call[0][0] for call in calls)
        assert timeout_sent
        mock_websocket.close.assert_called_with(code=4408, reason="Authentication timeout")

    @pytest.mark.asyncio
    async def test_invalid_json_message(
        self,
        mock_websocket: MagicMock,
        mock_ws_auth_manager: MagicMock,
        mock_ws_token_service: MagicMock,
        mock_user: AuthPrincipal,
        mock_token_data: MagicMock,
        tracker: SequenceTracker,
    ) -> None:
        """Authenticate fails with invalid JSON message.

        Given: Valid session cookie,
        When: Client sends malformed JSON,
        Then: Returns failure with invalid_json reason.
        """
        mock_ws_auth_manager.verify_session_cookie = AsyncMock(
            return_value=(
                mock_user,
                mock_token_data,
            )
        )
        mock_websocket.receive_text.return_value = "not valid json{"
        result = await authenticate_websocket(
            mock_websocket, mock_ws_auth_manager, mock_ws_token_service, tracker, MagicMock()
        )
        assert result.success is False
        calls = mock_websocket.send_text.call_args_list
        invalid_json_sent = any('"reason":"invalid_json"' in call[0][0] for call in calls)
        assert invalid_json_sent
        mock_websocket.close.assert_called_with(code=4401, reason="Invalid auth payload")

    @pytest.mark.asyncio
    async def test_invalid_message_type(
        self,
        mock_websocket: MagicMock,
        mock_ws_auth_manager: MagicMock,
        mock_ws_token_service: MagicMock,
        mock_user: AuthPrincipal,
        mock_token_data: MagicMock,
        tracker: SequenceTracker,
    ) -> None:
        """Authenticate fails with invalid message type.

        Given: Valid session cookie,
        When: Client sends wrong message type,
        Then: Returns failure with Invalid auth payload reason.
        """
        mock_ws_auth_manager.verify_session_cookie = AsyncMock(
            return_value=(
                mock_user,
                mock_token_data,
            )
        )
        mock_websocket.receive_text.return_value = json.dumps(
            {
                "type": "subscribe",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test",
                "timestamp": "2024-01-01T00:00:00Z",
            }
        )
        result = await authenticate_websocket(
            mock_websocket, mock_ws_auth_manager, mock_ws_token_service, tracker, MagicMock()
        )
        assert result.success is False
        mock_websocket.close.assert_called_with(code=4401, reason="Invalid auth payload")

    @pytest.mark.asyncio
    async def test_missing_ws_token(
        self,
        mock_websocket: MagicMock,
        mock_ws_auth_manager: MagicMock,
        mock_ws_token_service: MagicMock,
        mock_user: AuthPrincipal,
        mock_token_data: MagicMock,
        tracker: SequenceTracker,
    ) -> None:
        """Authenticate fails when ws_token missing.

        Given: Valid session cookie,
        When: Client sends authenticate without ws_token,
        Then: Returns failure with Invalid auth payload reason.
        """
        mock_ws_auth_manager.verify_session_cookie = AsyncMock(
            return_value=(
                mock_user,
                mock_token_data,
            )
        )
        mock_websocket.receive_text.return_value = json.dumps(
            {
                "type": "authenticate",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test",
                "timestamp": "2024-01-01T00:00:00Z",
            }
        )
        result = await authenticate_websocket(
            mock_websocket, mock_ws_auth_manager, mock_ws_token_service, tracker, MagicMock()
        )
        assert result.success is False
        mock_websocket.close.assert_called_with(code=4401, reason="Invalid auth payload")

    @pytest.mark.asyncio
    async def test_ws_token_already_used(
        self,
        mock_websocket: MagicMock,
        mock_ws_auth_manager: MagicMock,
        mock_ws_token_service: MagicMock,
        mock_user: AuthPrincipal,
        mock_token_data: MagicMock,
        tracker: SequenceTracker,
    ) -> None:
        """Authenticate fails with already-used ws_token.

        Given: Valid session and previously used token,
        When: Verifying ws_token,
        Then: Returns failure with ws_token replay reason.
        """
        mock_ws_auth_manager.verify_session_cookie = AsyncMock(
            return_value=(
                mock_user,
                mock_token_data,
            )
        )
        mock_websocket.receive_text.return_value = json.dumps(
            {
                "type": "authenticate",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test",
                "timestamp": "2024-01-01T00:00:00Z",
                "ws_token": "already-used-token",
            }
        )
        mock_ws_token_service.verify_and_consume.side_effect = WsTokenAlreadyUsedError(
            "Token replay"
        )
        result = await authenticate_websocket(
            mock_websocket, mock_ws_auth_manager, mock_ws_token_service, tracker, MagicMock()
        )
        assert result.success is False
        mock_websocket.close.assert_called_with(code=4401, reason="ws_token replay")
        mock_ws_token_service.mark_used.assert_not_called()

    @pytest.mark.asyncio
    async def test_ws_token_invalid(
        self,
        mock_websocket: MagicMock,
        mock_ws_auth_manager: MagicMock,
        mock_ws_token_service: MagicMock,
        mock_user: AuthPrincipal,
        mock_token_data: MagicMock,
        tracker: SequenceTracker,
    ) -> None:
        """Authenticate fails with invalid ws_token.

        Given: Valid session and invalid token,
        When: Verifying ws_token,
        Then: Returns failure with Invalid ws_token reason.
        """
        mock_ws_auth_manager.verify_session_cookie = AsyncMock(
            return_value=(
                mock_user,
                mock_token_data,
            )
        )
        mock_websocket.receive_text.return_value = json.dumps(
            {
                "type": "authenticate",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test",
                "timestamp": "2024-01-01T00:00:00Z",
                "ws_token": "invalid-token",
            }
        )
        mock_ws_token_service.verify_and_consume.side_effect = WsTokenError("Invalid token")
        result = await authenticate_websocket(
            mock_websocket, mock_ws_auth_manager, mock_ws_token_service, tracker, MagicMock()
        )
        assert result.success is False
        mock_websocket.close.assert_called_with(code=4401, reason="Invalid ws_token")
        mock_ws_token_service.mark_used.assert_not_called()

    @pytest.mark.asyncio
    async def test_successful_authentication(
        self,
        mock_websocket: MagicMock,
        mock_ws_auth_manager: MagicMock,
        mock_ws_token_service: MagicMock,
        mock_user: AuthPrincipal,
        mock_token_data: MagicMock,
        mock_ws_payload: WsTokenPayload,
        tracker: SequenceTracker,
    ) -> None:
        """Authenticate succeeds with valid credentials.

        Given: Valid session and valid ws_token,
        When: Completing authentication,
        Then: Verifies and consumes atomically without calling mark_used separately.
        """
        mock_ws_auth_manager.verify_session_cookie = AsyncMock(
            return_value=(
                mock_user,
                mock_token_data,
            )
        )
        mock_websocket.receive_text.return_value = json.dumps(
            {
                "type": "authenticate",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test",
                "timestamp": "2024-01-01T00:00:00Z",
                "ws_token": "valid-token",
            }
        )
        mock_ws_token_service.verify_and_consume.return_value = mock_ws_payload
        result = await authenticate_websocket(
            mock_websocket, mock_ws_auth_manager, mock_ws_token_service, tracker, MagicMock()
        )
        assert result.success is True
        assert result.user == mock_user
        assert result.ws_payload == mock_ws_payload
        assert result.warn_task is not None
        assert result.hard_task is not None
        mock_ws_token_service.verify_and_consume.assert_called_once_with(
            "valid-token",
            expected_sub=mock_user.username,
            expected_sid_hash=compute_sid_hash(mock_token_data.sid),
        )
        mock_ws_token_service.verify.assert_not_called()
        mock_ws_token_service.mark_used.assert_not_called()
        mock_ws_auth_manager.register_connection.assert_called_once()
        result.warn_task.cancel()
        result.hard_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await result.warn_task
        with contextlib.suppress(asyncio.CancelledError):
            await result.hard_task

    @pytest.mark.asyncio
    async def test_real_service_replay_closes_with_4401(
        self,
        mock_websocket: MagicMock,
        mock_ws_auth_manager: MagicMock,
        mock_user: AuthPrincipal,
        tracker: SequenceTracker,
    ) -> None:
        """Authenticate consumes token on first use and closes replay with 4401.

        Given: A real WsTokenService and a newly generated ws_token,
        When: authenticate_websocket runs twice with the same ws_token,
        Then: First succeeds without mark_used and second closes with 4401 ws_token replay.
        """
        WsTokenService.clear_instance()
        real_service = WsTokenService()
        real_service.set_settings_service(MagicMock(spec=SettingsService))
        token_data = SimpleNamespace(sid="session-id-123")
        issued = real_service.generate(user_id=mock_user.username, session_id=token_data.sid)
        auth_payload = json.dumps(
            {
                "type": "authenticate",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test",
                "timestamp": "2024-01-01T00:00:00Z",
                "ws_token": issued.token,
            }
        )
        mock_ws_auth_manager.verify_session_cookie = AsyncMock(return_value=(mock_user, token_data))
        mock_websocket.receive_text.return_value = auth_payload

        with patch.object(real_service, "mark_used", wraps=real_service.mark_used) as mark_spy:
            first_result = await authenticate_websocket(
                mock_websocket, mock_ws_auth_manager, real_service, tracker, MagicMock()
            )
            assert first_result.success is True
            assert first_result.warn_task is not None
            assert first_result.hard_task is not None
            mark_spy.assert_not_called()
            first_result.warn_task.cancel()
            first_result.hard_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await first_result.warn_task
            with contextlib.suppress(asyncio.CancelledError):
                await first_result.hard_task

            second_result = await authenticate_websocket(
                mock_websocket, mock_ws_auth_manager, real_service, tracker, MagicMock()
            )
            assert second_result.success is False
            mock_websocket.close.assert_called_with(code=4401, reason="ws_token replay")
            mark_spy.assert_not_called()


class TestHandleReauth:
    """Tests for WebSocket re-authentication handler."""

    @pytest.mark.asyncio
    async def test_missing_session_state(
        self,
        mock_websocket: MagicMock,
        mock_user: AuthPrincipal,
        mock_ws_auth_manager: MagicMock,
        mock_ws_token_service: MagicMock,
        tracker: SequenceTracker,
    ) -> None:
        """Reauth fails with missing session state.

        Given: No session state in auth manager,
        When: Handling reauth request,
        Then: Closes connection with Missing session state reason.
        """
        message = WSReauthRequest(
            session_id="",
            sequence_id=0,
            public_id="test",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            ws_token="some-token",
        )
        mock_ws_auth_manager.get_state.return_value = None
        result = await handle_reauth(
            mock_websocket,
            message,
            mock_user,
            mock_ws_auth_manager,
            mock_ws_token_service,
            tracker,
        )
        assert result is False
        mock_websocket.close.assert_called_with(code=4401, reason="Missing session state")

    @pytest.mark.asyncio
    async def test_ws_token_replay_attack(
        self,
        mock_websocket: MagicMock,
        mock_user: AuthPrincipal,
        mock_ws_auth_manager: MagicMock,
        mock_ws_token_service: MagicMock,
        tracker: SequenceTracker,
    ) -> None:
        """Reauth fails on ws_token replay attack.

        Given: Session state and already-used token,
        When: Handling reauth request,
        Then: Closes connection with ws_token replay reason.
        """
        message = WSReauthRequest(
            session_id="",
            sequence_id=0,
            public_id="test",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            ws_token="reused-token",
        )
        state = MagicMock()
        state.session_id = "session-123"
        mock_ws_auth_manager.get_state.return_value = state
        mock_ws_token_service.verify_and_consume.side_effect = WsTokenAlreadyUsedError("Replay")
        result = await handle_reauth(
            mock_websocket,
            message,
            mock_user,
            mock_ws_auth_manager,
            mock_ws_token_service,
            tracker,
        )
        assert result is False
        mock_websocket.close.assert_called_with(code=4401, reason="ws_token replay")
        mock_ws_token_service.mark_used.assert_not_called()

    @pytest.mark.asyncio
    async def test_invalid_ws_token(
        self,
        mock_websocket: MagicMock,
        mock_user: AuthPrincipal,
        mock_ws_auth_manager: MagicMock,
        mock_ws_token_service: MagicMock,
        tracker: SequenceTracker,
    ) -> None:
        """Reauth fails with invalid ws_token.

        Given: Session state and invalid token,
        When: Handling reauth request,
        Then: Closes connection with Invalid ws_token reason.
        """
        message = WSReauthRequest(
            session_id="",
            sequence_id=0,
            public_id="test",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            ws_token="invalid-token",
        )
        state = MagicMock()
        state.session_id = "session-123"
        mock_ws_auth_manager.get_state.return_value = state
        mock_ws_token_service.verify_and_consume.side_effect = WsTokenError("Invalid")
        result = await handle_reauth(
            mock_websocket,
            message,
            mock_user,
            mock_ws_auth_manager,
            mock_ws_token_service,
            tracker,
        )
        assert result is False
        mock_websocket.close.assert_called_with(code=4401, reason="Invalid ws_token")
        mock_ws_token_service.mark_used.assert_not_called()

    @pytest.mark.asyncio
    async def test_successful_reauth(
        self,
        mock_websocket: MagicMock,
        mock_user: AuthPrincipal,
        mock_ws_auth_manager: MagicMock,
        mock_ws_token_service: MagicMock,
        mock_ws_payload: WsTokenPayload,
        tracker: SequenceTracker,
    ) -> None:
        """Reauth succeeds with valid new token.

        Given: Session state and valid new ws_token,
        When: Handling reauth request,
        Then: Verifies and consumes atomically without calling mark_used separately.
        """
        message = WSReauthRequest(
            session_id="",
            sequence_id=0,
            public_id="test",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            ws_token="new-valid-token",
        )
        state = MagicMock()
        state.session_id = "session-123"
        mock_ws_auth_manager.get_state.return_value = state
        mock_ws_token_service.verify_and_consume.return_value = mock_ws_payload
        result = await handle_reauth(
            mock_websocket,
            message,
            mock_user,
            mock_ws_auth_manager,
            mock_ws_token_service,
            tracker,
        )
        assert result is True
        mock_ws_token_service.verify_and_consume.assert_called_once_with(
            "new-valid-token",
            expected_sub=mock_user.username,
            expected_sid_hash=compute_sid_hash(state.session_id),
        )
        mock_ws_token_service.verify.assert_not_called()
        mock_ws_token_service.mark_used.assert_not_called()
        mock_ws_auth_manager.update_ws_token_state.assert_called_once()
        kwargs = mock_ws_auth_manager.update_ws_token_state.call_args.kwargs
        kwargs["warn_task"].cancel()
        kwargs["hard_task"].cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await kwargs["warn_task"]
        with contextlib.suppress(asyncio.CancelledError):
            await kwargs["hard_task"]
        calls = mock_websocket.send_text.call_args_list
        reauth_ok_sent = any('"type":"reauth_ok"' in call[0][0] for call in calls)
        assert reauth_ok_sent

    @pytest.mark.asyncio
    async def test_real_service_reauth_replay_closes_with_4401(
        self,
        mock_websocket: MagicMock,
        mock_user: AuthPrincipal,
        mock_ws_auth_manager: MagicMock,
        tracker: SequenceTracker,
    ) -> None:
        """Reauth consumes token on first use and closes replay with 4401.

        Given: A real WsTokenService, active session state, and a newly generated ws_token,
        When: handle_reauth runs twice with the same ws_token,
        Then: First succeeds without mark_used and second closes with 4401 ws_token replay.
        """
        WsTokenService.clear_instance()
        real_service = WsTokenService()
        real_service.set_settings_service(MagicMock(spec=SettingsService))
        state = MagicMock()
        state.session_id = "session-123"
        mock_ws_auth_manager.get_state.return_value = state
        issued = real_service.generate(user_id=mock_user.username, session_id=state.session_id)
        message = WSReauthRequest(
            session_id="",
            sequence_id=0,
            public_id="test",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            ws_token=issued.token,
        )

        with patch.object(real_service, "mark_used", wraps=real_service.mark_used) as mark_spy:
            first_result = await handle_reauth(
                mock_websocket,
                message,
                mock_user,
                mock_ws_auth_manager,
                real_service,
                tracker,
            )
            assert first_result is True
            mark_spy.assert_not_called()
            kwargs = mock_ws_auth_manager.update_ws_token_state.call_args.kwargs
            kwargs["warn_task"].cancel()
            kwargs["hard_task"].cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await kwargs["warn_task"]
            with contextlib.suppress(asyncio.CancelledError):
                await kwargs["hard_task"]

            second_result = await handle_reauth(
                mock_websocket,
                message,
                mock_user,
                mock_ws_auth_manager,
                real_service,
                tracker,
            )
            assert second_result is False
            mock_websocket.close.assert_called_with(code=4401, reason="ws_token replay")
            mark_spy.assert_not_called()


class TestAuthHandlerConstants:
    """Tests for auth handler module constants."""

    def test_auth_timeout_seconds(self) -> None:
        """AUTH_TIMEOUT_SECONDS constant is 10.

        Given: The auth handler module,
        When: Checking timeout constant,
        Then: Value is 10 seconds.
        """
        assert AUTH_TIMEOUT_SECONDS == 10

    def test_reauth_warn_offset(self) -> None:
        """REAUTH_WARN_OFFSET constant is 60 seconds.

        Given: The auth handler module,
        When: Checking warn offset constant,
        Then: Value is 60 seconds timedelta.
        """
        assert timedelta(seconds=60) == REAUTH_WARN_OFFSET

    def test_reauth_grace_period(self) -> None:
        """REAUTH_GRACE_PERIOD constant is 60 seconds.

        Given: The auth handler module,
        When: Checking grace period constant,
        Then: Value is 60 seconds timedelta.
        """
        assert timedelta(seconds=60) == REAUTH_GRACE_PERIOD


class TestDeadlineTasksErrorHandling:
    """Tests for deadline task error handling."""

    @pytest.mark.asyncio
    async def test_warning_task_handles_send_error(
        self, mock_websocket: MagicMock, tracker: SequenceTracker
    ) -> None:
        """Warning task handles send_text error gracefully.

        Given: A WebSocket that raises on send_text,
        When: Warning task tries to send reauth_required,
        Then: Task completes without exception.
        """
        exp_timestamp = int((datetime.now(UTC) - timedelta(seconds=30)).timestamp())
        mock_websocket.send_text = AsyncMock(side_effect=RuntimeError("Connection closed"))
        warn_task, hard_task = create_deadline_tasks(mock_websocket, exp_timestamp, tracker)
        await asyncio.sleep(0.05)
        assert warn_task.done()
        assert warn_task.exception() is None
        hard_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await hard_task

    @pytest.mark.asyncio
    async def test_deadline_task_handles_send_error(
        self, mock_websocket: MagicMock, tracker: SequenceTracker
    ) -> None:
        """Deadline task handles send_text error gracefully.

        Given: A WebSocket that raises on send_text,
        When: Deadline task tries to send auth_expired,
        Then: Task completes without exception.
        """
        exp_timestamp = int(
            (datetime.now(UTC) - REAUTH_GRACE_PERIOD - timedelta(seconds=5)).timestamp()
        )
        mock_websocket.send_text = AsyncMock(side_effect=RuntimeError("Connection closed"))
        warn_task, hard_task = create_deadline_tasks(mock_websocket, exp_timestamp, tracker)
        await asyncio.sleep(0.5)
        assert hard_task.done()
        assert hard_task.exception() is None
        warn_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await warn_task


pytest = cast(Any, pytest)
routes = cast(Any, routes)


@dataclass
class StubCSRFManager:
    """CSRF manager stub for testing."""

    token: str = "csrf-token"

    def generate_token(self) -> str:
        """Generate a CSRF token."""
        return self.token

    def invalidate_token(self, token: str) -> None:
        """Invalidate and replace token."""
        self.token = token


class StubTokenManager:
    """Token manager stub for testing."""

    def __init__(self) -> None:
        """Initialize the instance."""
        self.create_tokens_response = TokenPair(
            access_token="access-token",
            refresh_token="refresh-token",
            expires_in=900,
        )
        self.verify_response: TokenClaims | None = None
        self.invalidated_tokens: list[str] = []
        self.blacklisted: list[str] = []
        self.last_created_user: AuthPrincipal | None = None
        self.last_permissions: set[Permission | str] | None = None
        self.create_tokens_error: PermissionScopeError | None = None
        self.last_verified_token: str | None = None
        self.last_expected_token_type: str | None = None
        self.last_session_id: str | None = None
        self.persisted_pairs: list[tuple[TokenPair, str]] = []
        self.rotated_old_jtis: list[str] = []

    def create_tokens(
        self,
        user: AuthPrincipal,
        remember_me: bool = False,
        *,
        session_id: str | None = None,
        permissions: Iterable[Permission | str] | None = None,
    ) -> TokenPair:
        """Create access and refresh tokens."""
        if self.create_tokens_error is not None:
            raise self.create_tokens_error
        self.last_created_user = user
        self.last_session_id = session_id
        self.last_permissions = None if permissions is None else set(permissions)
        return self.create_tokens_response

    async def persist_tokens(
        self,
        pair: TokenPair,
        user_public_id: str,
        repository: object,
    ) -> None:
        """Record the call so the login route can complete."""
        self.persisted_pairs.append((pair, user_public_id))

    async def rotate_tokens(
        self,
        pair: TokenPair,
        user_public_id: str,
        old_refresh_jti: str,
        repository: object,
    ) -> TokenPair | None:
        """Record the rotation call; echoes the pair so the refresh route completes."""
        self.persisted_pairs.append((pair, user_public_id))
        self.rotated_old_jtis.append(old_refresh_jti)
        return pair

    def verify_token(self, token: str) -> TokenClaims | None:
        """Verify token and return claims (sync JWT+blacklist layer)."""
        self.last_verified_token = token
        return self.verify_response

    async def verify_token_with_db(
        self,
        token: str,
        repository: object,
        *,
        expected_token_type: str,
    ) -> TokenClaims | None:
        """DB-backed verify stub: records the demanded purpose, echoes the verdict."""
        self.last_verified_token = token
        self.last_expected_token_type = expected_token_type
        return self.verify_response

    def blacklist_token(self, jti: str) -> None:
        """Add token JTI to blacklist."""
        self.blacklisted.append(jti)

    def invalidate_token(self, token: str) -> None:
        """Invalidate token."""
        self.invalidated_tokens.append(token)


class StubUserService:
    """User service stub for testing."""

    def __init__(self) -> None:
        """Initialize the instance."""
        self.authenticated_user: UserProfile | None = None
        self.user_by_id: UserProfile | None = None
        self.all_users: list[UserDirectoryProfile] = []
        self.created_users: list[dict[str, Any]] = []
        self.create_user_result: UserProfile | None = None
        self.create_user_error: Exception | None = None
        self.updated_users: dict[str, UserProfile | None] = {}
        self.deleted_users: list[str] = []
        self.deactivated_users: list[tuple[str, str | None]] = []
        self.change_password_calls: list[tuple[str, str, str]] = []
        self.change_password_success: bool = True
        self.delete_user_success: bool = True
        self.deactivate_user_success: bool = True
        self.update_user_result: UserProfile | None = None

    async def authenticate_user(self, username: str, password: str) -> UserProfile | None:
        """Authenticate user by credentials."""
        return self.authenticated_user

    async def get_user_by_id(self, user_id: str) -> UserProfile | None:
        """Get user by ID."""
        return self.user_by_id

    async def get_user_with_operators(self, user_id: str) -> UserProfile | None:
        """Get user by ID with operator fields populated.

        Stub: the base ``user_by_id`` value is returned verbatim,
        because tests that exercise the enrichment behaviour set
        ``operator_public_ids`` / ``primary_operator_public_id``
        directly on the profile fixture. Tests that do not care about
        those fields get the defaults (empty list, empty string).
        """
        return self.user_by_id

    async def build_auth_principal(self, user: UserProfile) -> AuthPrincipal:
        """Build a stub principal preserving the user's role and identity.

        Stub: returns an AuthPrincipal mirroring the user's
        ``public_id`` so the login/refresh routes can populate token
        claims without hitting the multi-tenant repository methods.
        """
        return AuthPrincipal(
            username=user.username,
            role=user.role,
            email=user.email,
            is_active=user.is_active,
            user_public_id=user.public_id,
        )

    async def get_all_users(
        self,
        include_inactive: bool = False,
        as_of: datetime | None = None,
    ) -> list[UserDirectoryProfile]:
        """Get all users."""
        return self.all_users

    async def create_user(
        self,
        *,
        username: str,
        password: str,
        email: str | None,
        role: UserRole,
        is_active: bool,
    ) -> UserProfile:
        """Create a new user."""
        if self.create_user_error:
            raise self.create_user_error
        if self.create_user_result:
            return self.create_user_result
        user = UserProfile(
            session_id="test-sid",
            sequence_id=1,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            username=username,
            email=email,
            role=role,
            is_active=is_active,
            created_at=datetime.now(UTC),
        )
        self.created_users.append(
            {
                "username": username,
                "password": password,
                "email": email,
                "role": role,
                "is_active": is_active,
            }
        )
        return user

    async def update_user(
        self,
        *,
        user_id: str,
        email: str | None,
        role: UserRole,
        is_active: bool,
    ) -> UserProfile | None:
        """Update user details."""
        self.updated_users[user_id] = self.update_user_result
        return self.update_user_result

    async def delete_user(self, user_id: str) -> bool:
        """Delete user by ID."""
        self.deleted_users.append(user_id)
        return self.delete_user_success

    async def deactivate_user(self, user_public_id: str, reason: str | None) -> bool:
        """Deactivate user via the kill-switch flow."""
        self.deactivated_users.append((user_public_id, reason))
        return self.deactivate_user_success

    async def change_password(self, user_id: str, old_password: str, new_password: str) -> bool:
        """Change user password."""
        self.change_password_calls.append((user_id, old_password, new_password))
        return self.change_password_success

    async def admin_reset_password(self, user_id: str, new_password: str) -> None:
        """Reset user password via admin action."""
        self.change_password_calls.append((user_id, "admin_reset", new_password))


AuthAppFixture = tuple[Any, StubUserService, StubTokenManager, StubCSRFManager]


@pytest.fixture()
def auth_app(
    monkeypatch: Any,
) -> AuthAppFixture:
    """Provide FastAPI app with stubbed auth services."""
    user_service = StubUserService()
    token_manager = StubTokenManager()
    csrf_manager = StubCSRFManager()
    settings = SimpleNamespace(session_secure=False, session_same_site="lax")
    monkeypatch.setattr(routes, "get_user_service", lambda: user_service)
    monkeypatch.setattr(routes, "get_token_manager", lambda: token_manager)
    monkeypatch.setattr(routes, "get_csrf_manager", lambda: csrf_manager)
    app = FastAPI()
    app.state.settings = settings
    app.state.rest_tracker = SequenceTracker()
    app.include_router(routes.router)
    current_user = AuthPrincipal(username="alice", role=UserRole.ADMIN)
    app.dependency_overrides[validate_csrf_token] = lambda: None
    app.dependency_overrides[require_authentication] = lambda: current_user
    client = TestClient(app)
    return client, user_service, token_manager, csrf_manager


def test_login_success_sets_cookies(
    auth_app: AuthAppFixture,
) -> None:
    """Login success sets authentication cookies.

    Given: Valid user credentials,
    When: Logging in,
    Then: Sets access_token, refresh_token and csrf_token cookies.
    """
    client, user_service, token_manager, csrf_manager = auth_app
    user = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="bob",
        email="bob@example.com",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )
    user_service.authenticated_user = user
    csrf_manager.token = "csrf-new"
    token_manager.create_tokens_response = TokenPair(
        access_token="new-access",
        refresh_token="new-refresh",
        expires_in=600,
    )
    response = client.post(
        "/auth/login",
        json={
            "type": "login_request",
            "session_id": "",
            "sequence_id": 0,
            "public_id": "test-pid",
            "timestamp": "2024-01-01T00:00:00Z",
            "payload": {"username": "bob", "password": "secret"},
        },
    )
    assert response.status_code == 200
    body = response.json()
    assert body["payload"]["message"] == "Login successful"
    assert token_manager.last_created_user is not None
    assert token_manager.last_created_user.username == user.username
    assert token_manager.last_created_user.role == user.role
    assert response.cookies.get("access_token") == "new-access"
    assert response.cookies.get("refresh_token") == "new-refresh"
    assert response.cookies.get("csrf_token") == "csrf-new"
    assert len(token_manager.persisted_pairs) == 1
    persisted_pair, persisted_user_id = token_manager.persisted_pairs[0]
    assert persisted_pair.access_token == "new-access"
    assert persisted_pair.refresh_token == "new-refresh"
    assert persisted_user_id == user.public_id
    assert token_manager.rotated_old_jtis == []


def test_login_forwards_operator_selected_permission_scope(
    auth_app: AuthAppFixture,
) -> None:
    """Login exposes an optional permission selector for same-principal tokens.

    Given: A login request naming a permission scope within the caller's role,
    When: Minting the token pair,
    Then: The selected scope is forwarded onto the issued access token.
    """
    client, user_service, token_manager, _csrf_manager = auth_app
    user_service.authenticated_user = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="operator-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="operator",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )

    response = client.post(
        "/auth/login?return_tokens=true",
        json={
            "type": "login_request",
            "session_id": "",
            "sequence_id": 0,
            "public_id": "test-pid",
            "timestamp": "2024-01-01T00:00:00Z",
            "payload": {
                "username": "operator",
                "password": "secret",
                "permissions": [Permission.READ_MARKET_DATA.value],
            },
        },
    )

    assert response.status_code == 200
    assert token_manager.last_permissions == {Permission.READ_MARKET_DATA}


def test_login_rejects_permission_scope_outside_role(
    auth_app: AuthAppFixture,
) -> None:
    """The login mint surface maps a role-superset request to HTTP 422.

    Given: A login request naming a permission outside the caller's role ceiling,
    When: Minting the token pair,
    Then: The request is refused with HTTP 422 rather than silently narrowed.
    """
    client, user_service, token_manager, _csrf_manager = auth_app
    user_service.authenticated_user = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="operator-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="operator",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )
    token_manager.create_tokens_error = PermissionScopeError(
        "Permissions [manage:users] are not granted to role 'operator'."
    )

    response = client.post(
        "/auth/login",
        json={
            "type": "login_request",
            "session_id": "",
            "sequence_id": 0,
            "public_id": "test-pid",
            "timestamp": "2024-01-01T00:00:00Z",
            "payload": {
                "username": "operator",
                "password": "secret",
                "permissions": [Permission.MANAGE_USERS.value],
            },
        },
    )

    assert response.status_code == 422
    assert "manage:users" in response.json()["detail"]


def test_login_failure_returns_401(
    auth_app: AuthAppFixture,
) -> None:
    """Login failure returns 401 status.

    Given: Invalid credentials,
    When: Attempting login,
    Then: Returns 401 with error message.
    """
    client, user_service, _token_manager, _csrf_manager = auth_app
    user_service.authenticated_user = None
    response = client.post(
        "/auth/login",
        json={
            "type": "login_request",
            "session_id": "",
            "sequence_id": 0,
            "public_id": "test-pid",
            "timestamp": "2024-01-01T00:00:00Z",
            "payload": {"username": "bob", "password": "wrong"},
        },
    )
    assert response.status_code == 401
    assert response.json()["detail"] == "Invalid username or password"


def test_refresh_token_success(
    auth_app: AuthAppFixture,
) -> None:
    """Refresh token returns new tokens and ws_token.

    Given: Valid refresh token cookie carrying a previously-selected
        ``active_wallet_public_id``,
    When: Calling refresh endpoint,
    Then: Returns rotated tokens and ws_token, AND the principal handed
        to ``token_manager.create_tokens`` carries the same
        ``active_wallet_public_id`` value (round-trips through the
        refresh path so the user's wallet selection survives a refresh),
        AND the route demanded the refresh purpose — rotation is the
        only consumer entitled to redeem a refresh credential, and
        asking for ``access`` here would let a stolen bearer mint an
        endless succession of fresh pairs.
    """
    client, user_service, token_manager, csrf_manager = auth_app
    token_manager.verify_response = TokenClaims(
        sub="123",
        username="bob",
        role=UserRole.OPERATOR,
        permissions=["read"],
        exp=999999999,
        iat=123456,
        jti="refresh_jti",
        sid="session-123",
        active_wallet_public_id="wallet-from-old-token",
    )
    user = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="bob",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )
    user_service.user_by_id = user
    token_manager.create_tokens_response = TokenPair(
        access_token="rotated-access",
        refresh_token="rotated-refresh",
        expires_in=999,
    )
    csrf_manager.token = "csrf-rot"

    async def readable_wallets(
        user_public_id: str,
        operator_public_ids: list[str],
        now: datetime,
    ) -> list[dict[str, str]]:
        """Report the carried wallet as still readable by this caller."""
        return [{"public_id": "wallet-from-old-token"}]

    repo = SimpleNamespace(list_readable_wallets_for_user=readable_wallets)
    client.app.dependency_overrides[get_repository_dependency] = lambda: repo
    client.cookies.set("refresh_token", "existing-refresh")
    response = client.post("/auth/refresh")
    assert response.status_code == 200
    assert token_manager.last_verified_token == "existing-refresh"
    assert token_manager.last_expected_token_type == TOKEN_TYPE_REFRESH
    assert token_manager.blacklisted == ["refresh_jti"]
    assert response.cookies.get("access_token") == "rotated-access"
    assert response.cookies.get("refresh_token") == "rotated-refresh"
    assert response.cookies.get("csrf_token") == "csrf-rot"
    csrf_cookie_header = next(
        header
        for header in response.headers.get_list("set-cookie")
        if header.startswith("csrf_token=")
    )
    assert "HttpOnly" not in csrf_cookie_header
    assert "Path=/" in csrf_cookie_header
    assert "SameSite=lax" in csrf_cookie_header
    body = response.json()
    payload = body["payload"]
    assert payload["ws_token"]
    assert isinstance(payload["ws_token_exp"], str)
    assert payload["csrf_token"] == "csrf-rot"
    assert payload["user"]["username"] == "bob"
    assert payload["user"]["role"] == "operator"
    assert token_manager.last_created_user is not None
    assert token_manager.last_created_user.active_wallet_public_id == "wallet-from-old-token"
    assert token_manager.rotated_old_jtis == ["refresh_jti"]
    assert len(token_manager.persisted_pairs) == 1
    rotated_pair, rotated_user_id = token_manager.persisted_pairs[0]
    assert rotated_pair.access_token == "rotated-access"
    assert rotated_pair.refresh_token == "rotated-refresh"
    assert rotated_user_id == token_manager.last_created_user.user_public_id


def test_refresh_token_preserves_versioned_permission_scope(
    auth_app: AuthAppFixture,
) -> None:
    """Production refresh forwards the narrowed grant into its successor pair.

    Given: A refresh token carrying a previously narrowed permission scope,
    When: Refreshing the pair,
    Then: The successor tokens preserve that same versioned scope.
    """
    client, user_service, token_manager, _csrf_manager = auth_app
    token_manager.verify_response = TokenClaims(
        sub="123",
        username="bob",
        role=UserRole.OPERATOR,
        permissions=[Permission.READ_MARKET_DATA.value],
        permission_scope_version=1,
        exp=999999999,
        iat=123456,
        jti="refresh_scoped_jti",
        sid="session-scoped",
    )
    user_service.user_by_id = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="bob",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )
    client.cookies.set("refresh_token", "scoped-refresh")

    response = client.post("/auth/refresh")

    assert response.status_code == 200
    assert token_manager.last_permissions == {
        Permission.READ_MARKET_DATA,
        Permission.MANAGE_SELF_ACCOUNT,
        Permission.READ_SCOPE_GRANTS,
    }


def test_refresh_ws_ticket_carries_the_rotation_scope_not_the_principal(
    auth_app: AuthAppFixture,
) -> None:
    """The ws_token minted by /refresh carries the ROTATION's narrowed scope.

    Given: A refresh carrying a narrowed permission scope,
    When: The response's ws_token is decoded,
    Then: It carries that narrow scope, not None.

    The principal carries the raw legacy scope for wallet validation, while
    ``rotation.permission_values`` includes the historical authenticated-only
    capabilities. Minting from the principal would relabel that raw scope as
    current and remove those previously available capabilities.

    The sibling test above asserts the successor ACCESS token's scope and would
    pass with the WS ticket left empty or widened; this one decodes the ticket
    itself, which is the only thing that distinguishes the two sources.
    """
    client, user_service, token_manager, _csrf_manager = auth_app
    token_manager.verify_response = TokenClaims(
        sub="123",
        username="bob",
        role=UserRole.OPERATOR,
        permissions=[Permission.READ_MARKET_DATA.value],
        permission_scope_version=1,
        exp=999999999,
        iat=123456,
        jti="refresh_ticket_scope_jti",
        sid="session-ticket-scope",
    )
    user_service.user_by_id = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="bob",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )
    client.cookies.set("refresh_token", "scoped-refresh")

    response = client.post("/auth/refresh")

    assert response.status_code == 200
    ticket = WsTokenService.get_instance().verify(
        response.json()["payload"]["ws_token"],
        expected_sub="bob",
        expected_sid_hash=compute_sid_hash("session-ticket-scope"),
    )
    assert ticket.authorization_context_version == 1
    assert ticket.permissions is not None
    assert set(ticket.permissions) == {
        Permission.READ_MARKET_DATA.value,
        Permission.MANAGE_SELF_ACCOUNT.value,
        Permission.READ_SCOPE_GRANTS.value,
    }
    assert ticket.permission_scope_version == PERMISSION_SCOPE_VERSION


def test_refresh_ws_ticket_carries_the_migrated_v2_scope_not_the_raw_claim(
    auth_app: AuthAppFixture,
) -> None:
    """A version-2 scope reaches the ticket MIGRATED, not as the raw claim.

    Given: An ordinary (non-raced) refresh whose claims carry a narrowed
        operator grant at scope version 2,
    When: The response's ws_token is decoded,
    Then: It carries the full current capability set that grant migrates to, at the
        current version.

    A v2 operator holding MANAGE_PROCESSES retains the replacement process
    capabilities, READ_SIGNALS retains AI review visibility, and both
    authenticated-only capabilities are made explicit. Copying the raw pair
    would remove those grants from the current-version successor ticket.

    Asserted against a literal expected set rather than by calling
    ``get_effective_permissions`` again, because re-deriving the expectation
    from the function under test would agree with any migration the code
    happened to perform.
    """
    raw_scope = [Permission.MANAGE_PROCESSES.value, Permission.READ_SIGNALS.value]
    client, user_service, token_manager, _csrf_manager = auth_app
    token_manager.verify_response = TokenClaims(
        sub="123",
        username="bob",
        role=UserRole.OPERATOR,
        permissions=raw_scope,
        permission_scope_version=2,
        exp=999999999,
        iat=123456,
        jti="refresh_v2_scope_jti",
        sid="session-v2-scope",
    )
    user_service.user_by_id = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="bob",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )
    client.cookies.set("refresh_token", "v2-scoped-refresh")

    response = client.post("/auth/refresh")

    assert response.status_code == 200
    ticket = WsTokenService.get_instance().verify(
        response.json()["payload"]["ws_token"],
        expected_sub="bob",
        expected_sid_hash=compute_sid_hash("session-v2-scope"),
    )
    assert ticket.permissions is not None
    assert sorted(ticket.permissions) == sorted(
        [
            Permission.CONFIGURE_STRATEGIES.value,
            Permission.MANAGE_SELF_ACCOUNT.value,
            Permission.MANAGE_AI_INTEGRATION.value,
            Permission.MANAGE_PROCESSES.value,
            Permission.READ_AI_INTEGRATION.value,
            Permission.READ_AI_REVIEWS.value,
            Permission.READ_PROCESSES.value,
            Permission.READ_SIGNALS.value,
            Permission.READ_SCOPE_GRANTS.value,
            Permission.START_STRATEGIES.value,
            Permission.STOP_STRATEGIES.value,
        ]
    )
    assert sorted(ticket.permissions) != sorted(raw_scope)
    assert ticket.permission_scope_version == PERMISSION_SCOPE_VERSION


def test_refresh_ws_ticket_preserves_an_empty_permission_scope(
    auth_app: AuthAppFixture,
) -> None:
    """A refresh of a zero-permission session mints a zero-permission ticket.

    Given: A refresh token whose scope is an EMPTY permission list,
    When: The response's ws_token is decoded,
    Then: It carries `[]`, not None.

    The sibling test above uses a NON-empty scope, so `or None` inserted at
    this mint site is a no-op there and passes unnoticed. Only an empty scope
    distinguishes them — and it is the case that matters, because collapsing
    `[]` into None turns a session deliberately granted nothing into one
    holding the full role grant.

    The whole carried tuple is asserted, because a zero scope can be degraded
    by a field NEXT to the permissions without the permissions claim moving.
    Dropping the context version or the scope version for an empty scope both
    relabel an authoritative zero grant as a LEGACY ticket, and slice 3's legacy
    path rebuilds scope from the bearer — so the widening lands one slice later,
    nowhere near this test.
    """
    client, user_service, token_manager, _csrf_manager = auth_app
    token_manager.verify_response = TokenClaims(
        sub="123",
        username="bob",
        role=UserRole.OPERATOR,
        permissions=[],
        permission_scope_version=PERMISSION_SCOPE_VERSION,
        exp=999999999,
        iat=123456,
        jti="refresh_empty_scope_jti",
        sid="session-empty-scope",
    )
    user_service.user_by_id = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="bob",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )
    client.cookies.set("refresh_token", "empty-scope-refresh")

    response = client.post("/auth/refresh")

    assert response.status_code == 200
    ticket = WsTokenService.get_instance().verify(
        response.json()["payload"]["ws_token"],
        expected_sub="bob",
        expected_sid_hash=compute_sid_hash("session-empty-scope"),
    )
    assert ticket.permissions == []
    assert ticket.permissions is not None
    assert ticket.authorization_context_version == WS_AUTHORIZATION_CONTEXT_VERSION
    assert ticket.permission_scope_version == PERMISSION_SCOPE_VERSION


def test_refresh_ws_ticket_preserves_a_full_role_scope(
    auth_app: AuthAppFixture,
) -> None:
    """A full-role refresh mints a ticket carrying None, not `[]`.

    Given: A refresh whose scope is None — the full role grant,
    When: The response's ws_token is decoded,
    Then: Permissions are None.

    This kills `rotation.permission_values or []`, which the empty-scope test
    cannot see because its fixture is already `[]`. A distinction has two
    directions and defending one is not defending it: `[] -> None` widens a
    zero-scope session to everything, and `None -> []` narrows a full-role
    session to nothing. Both are silent.

    The ticket's wallet is asserted to be None here, and that is the CORRECT
    answer rather than a lost value: the refresh path revalidates the carried
    wallet against the read plane and drops it when the user can no longer read
    it, and this fixture's user has no readable wallets. The same drop-to-None
    resolver is what slice 3 will reuse at the WebSocket handshake.
    """
    client, user_service, token_manager, _csrf_manager = auth_app
    token_manager.verify_response = TokenClaims(
        sub="123",
        username="bob",
        role=UserRole.OPERATOR,
        permissions=None,
        permission_scope_version=None,
        exp=999999999,
        iat=123456,
        jti="refresh_full_role_jti",
        sid="session-full-role",
        active_wallet_public_id="019e873c-d062-720f-85df-fd4d7fce5bdf",
    )
    user_service.user_by_id = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="bob",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )
    client.cookies.set("refresh_token", "full-role-refresh")

    response = client.post("/auth/refresh")

    assert response.status_code == 200
    ticket = WsTokenService.get_instance().verify(
        response.json()["payload"]["ws_token"],
        expected_sub="bob",
        expected_sid_hash=compute_sid_hash("session-full-role"),
    )
    assert ticket.permissions is None
    assert ticket.active_wallet_public_id is None


@pytest.mark.parametrize(
    ("claim_permissions", "claim_version", "expected_permissions"),
    [
        (
            [Permission.READ_MARKET_DATA.value],
            PERMISSION_SCOPE_VERSION,
            [Permission.READ_MARKET_DATA.value],
        ),
        ([], PERMISSION_SCOPE_VERSION, []),
        (None, None, None),
    ],
    ids=["narrowed-scope", "zero-scope", "full-role"],
)
def test_refresh_ws_ticket_carries_a_still_readable_wallet(
    auth_app: AuthAppFixture,
    monkeypatch: pytest.MonkeyPatch,
    claim_permissions: list[str] | None,
    claim_version: int | None,
    expected_permissions: list[str] | None,
) -> None:
    """A wallet the user can still read reaches the ticket, whatever its scope.

    Given: A refresh carrying a wallet the read plane still admits,
    When: The response's ws_token is decoded,
    Then: The ticket carries that wallet, and the scope alongside it.

    The sibling tests cannot catch a dropped wallet assignment: their user has
    no readable wallets, so revalidation zeroes the wallet anyway and removing
    the assignment produces an identical ticket. Only a wallet that SURVIVES
    revalidation distinguishes "carried" from "silently discarded" — and the
    wallet has no other route into a rebuilt principal, because the database
    deliberately does not store it.

    **Parametrised across the SCOPE while holding the wallet readable**, which
    is a cross product the suite otherwise lacks entirely. Before this, every
    readable-wallet fixture carried a non-empty scope and every falsy-scope
    fixture had its wallet erased by an unreadable plane, so the two conditions
    never met. That leaves `carried_wallet if permissions else None` — a
    plausible-looking coupling of two independent fields — passing every test.
    Under it a full-role session with a selected, readable wallet loses that
    selection silently, and nothing can rebuild it.

    Both falsy scopes are covered because they are falsy for different reasons:
    `[]` is a deliberate zero grant and `None` is the legacy full-role grant.
    The wallet must survive both.

    The read plane itself is stubbed rather than seeded. This test asks whether
    the wallet reaches the ticket, not whether the read plane is correct; that
    boundary has its own coverage, and seeding a readable wallet here would
    couple this assertion to unrelated multi-tenant fixtures.
    """
    wallet = "019e873c-d062-720f-85df-fd4d7fce5bdf"

    async def _readable(_principal: AuthPrincipal, _repo: object) -> set[str]:
        """Admit exactly the carried wallet."""
        return {wallet}

    monkeypatch.setattr(routes, "_readable_wallet_ids", _readable)
    client, user_service, token_manager, _csrf_manager = auth_app
    token_manager.verify_response = TokenClaims(
        sub="123",
        username="bob",
        role=UserRole.OPERATOR,
        permissions=claim_permissions,
        permission_scope_version=claim_version,
        exp=999999999,
        iat=123456,
        jti="refresh_readable_wallet_jti",
        sid="session-readable-wallet",
        active_wallet_public_id=wallet,
    )
    user_service.user_by_id = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="bob",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )
    client.cookies.set("refresh_token", "readable-wallet-refresh")

    response = client.post("/auth/refresh")

    assert response.status_code == 200
    ticket = WsTokenService.get_instance().verify(
        response.json()["payload"]["ws_token"],
        expected_sub="bob",
        expected_sid_hash=compute_sid_hash("session-readable-wallet"),
    )
    assert ticket.active_wallet_public_id == wallet
    assert ticket.permissions == expected_permissions


def test_get_current_user_profile_returns_user(
    auth_app: AuthAppFixture,
) -> None:
    """Get current user returns authenticated user profile.

    Given: An authenticated session,
    When: Calling /me endpoint,
    Then: Returns current user profile.
    """
    client, user_service, _token_manager, _csrf_manager = auth_app
    user_service.user_by_id = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="alice",
        role=UserRole.ADMIN,
        created_at=datetime.now(UTC),
    )
    response = client.get("/auth/me")
    assert response.status_code == 200
    payload = response.json()
    assert payload["type"] == "user_response"
    assert payload["payload"]["username"] == "alice"
    assert payload["payload"]["role"] == "admin"
    user_service.user_by_id = None


def test_get_current_user_profile_exposes_operator_fields(
    auth_app: AuthAppFixture,
) -> None:
    """``/auth/me`` returns populated operator fields on the user payload.

    Given: A stub profile carrying ``operator_public_ids`` and
        ``primary_operator_public_id``,
    When: ``GET /auth/me`` is called,
    Then: The response payload echoes both multi-tenant fields so the
        frontend operator picker can render the accessible set without
        a second round trip.
    """
    client, user_service, _token_manager, _csrf_manager = auth_app
    user_service.user_by_id = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="alice",
        role=UserRole.ADMIN,
        created_at=datetime.now(UTC),
        operator_public_ids=["op-1", "op-2"],
        primary_operator_public_id="op-1",
    )
    response = client.get("/auth/me")
    assert response.status_code == 200
    payload = response.json()["payload"]
    assert payload["operator_public_ids"] == ["op-1", "op-2"]
    assert payload["primary_operator_public_id"] == "op-1"
    user_service.user_by_id = None


def test_refresh_token_missing_cookie_returns_401(
    auth_app: AuthAppFixture,
) -> None:
    """Refresh without cookie returns 401.

    Given: No refresh token cookie,
    When: Calling refresh endpoint,
    Then: Returns 401 with error message.
    """
    client, _user_service, token_manager, _csrf_manager = auth_app
    response = client.post("/auth/refresh")
    assert response.status_code == 401
    assert response.json()["detail"] == "Refresh token not found"
    assert token_manager.last_verified_token is None


def test_refresh_token_invalid_token_returns_401(
    auth_app: AuthAppFixture,
) -> None:
    """Refresh with invalid token returns 401.

    Given: Invalid refresh token cookie,
    When: Calling refresh endpoint,
    Then: Returns 401 with error message.
    """
    client, _user_service, token_manager, _csrf_manager = auth_app
    client.cookies.set("refresh_token", "invalid-refresh")
    token_manager.verify_response = None
    response = client.post("/auth/refresh")
    assert response.status_code == 401
    assert response.json()["detail"] == "Invalid refresh token"


def test_refresh_token_user_missing_returns_401(
    auth_app: AuthAppFixture,
) -> None:
    """Refresh fails when user not found.

    Given: Valid token but user missing from service,
    When: Calling refresh endpoint,
    Then: Returns 401 User not found.
    """
    client, user_service, token_manager, _csrf_manager = auth_app
    token_manager.verify_response = TokenClaims(
        sub="missing",
        username="ghost",
        role=UserRole.OPERATOR,
        permissions=["read"],
        exp=999999999,
        iat=123456,
        jti="refresh_missing-jti",
        sid="session-missing",
    )
    user_service.user_by_id = None
    client.cookies.set("refresh_token", "refresh-token")
    response = client.post("/auth/refresh")
    assert response.status_code == 401
    assert response.json()["detail"] == "User not found"


def test_refresh_token_replay_returns_401_no_mint(
    auth_app: AuthAppFixture,
    monkeypatch: Any,
) -> None:
    """Replayed refresh JWT (rotation rowcount 0) is rejected with 401.

    Given: Valid JWT signature but the refresh JTI is already revoked
        (rotate_user_active_token returns 0),
    When: Calling refresh endpoint,
    Then: 401 is returned, the old JTI is NOT re-blacklisted, and no
        new cookies are set. Protects against replay within the
        in-memory blacklist grace window (R1 REQUEST CHANGES fix
        for ).
    """

    class _ReplayTokenManager(StubTokenManager):
        """Stub where ``rotate_tokens`` reports a stale replay (None)."""

        async def rotate_tokens(
            self,
            pair: TokenPair,
            user_public_id: str,
            old_refresh_jti: str,
            repository: object,
        ) -> TokenPair | None:
            self.rotated_old_jtis.append(old_refresh_jti)
            return None

    client, user_service, _token_manager, _csrf_manager = auth_app
    replay_manager = _ReplayTokenManager()
    replay_manager.verify_response = TokenClaims(
        sub="123",
        username="bob",
        role=UserRole.OPERATOR,
        permissions=["read"],
        exp=999999999,
        iat=123456,
        jti="refresh_replayed-jti",
        sid="session-123",
    )
    monkeypatch.setattr(routes, "get_token_manager", lambda: replay_manager)
    user = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="bob",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )
    user_service.user_by_id = user
    replay_manager.create_tokens_response = TokenPair(
        access_token="should-not-leak",
        refresh_token="should-not-leak",
        expires_in=999,
    )
    client.cookies.set("refresh_token", "redeemed-refresh")
    response = client.post("/auth/refresh")
    assert response.status_code == 401
    assert response.json()["detail"] == "Refresh token already redeemed"
    assert replay_manager.rotated_old_jtis == ["refresh_replayed-jti"]
    assert replay_manager.blacklisted == []
    assert replay_manager.persisted_pairs == []
    assert response.cookies.get("access_token") is None
    assert response.cookies.get("refresh_token") is None


def test_refresh_token_concurrent_replay_reserves_winner_pair(
    auth_app: AuthAppFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A CAS-losing refresh inside the grace window re-serves the winner's pair.

    Given: ``rotate_tokens`` reports the JTI was concurrently redeemed and
        returns the WINNER'S successor pair (not the pair this request
        minted),
    When: Calling the refresh endpoint,
    Then: 200 with cookies carrying the winner's tokens, the loser's
        freshly-minted pair does not leak, and the old JTI is NOT
        re-blacklisted (only a fresh rotation arms the blacklist grace).
    """

    class _GraceReplayTokenManager(StubTokenManager):
        """Stub replaying a concurrent redeem: echoes a fixed winner pair.

        ``verify_token`` reports a DIFFERENT active wallet for the
        winner's access token so the test can prove the route rebuilds
        the response principal from the WINNER'S claims (the loser may
        have applied its own wallet hint before losing the race).
        """

        winner_pair = TokenPair(
            access_token="winner-access",
            refresh_token="winner-refresh",
            expires_in=999,
        )

        async def rotate_tokens(
            self,
            pair: TokenPair,
            user_public_id: str,
            old_refresh_jti: str,
            repository: object,
        ) -> TokenPair | None:
            self.rotated_old_jtis.append(old_refresh_jti)
            return self.winner_pair

        def verify_token(self, token: str) -> TokenClaims | None:
            if token == "winner-access":
                return TokenClaims(
                    sub="123",
                    username="bob",
                    role=UserRole.OPERATOR,
                    permissions=["read"],
                    exp=999999999,
                    iat=123456,
                    jti="access-winner",
                    sid="session-123",
                    active_wallet_public_id="winner-wallet",
                )
            return super().verify_token(token)

    client, user_service, _token_manager, csrf_manager = auth_app
    grace_manager = _GraceReplayTokenManager()
    grace_manager.verify_response = TokenClaims(
        sub="123",
        username="bob",
        role=UserRole.OPERATOR,
        permissions=["read"],
        exp=999999999,
        iat=123456,
        jti="refresh_raced-jti",
        sid="session-123",
    )
    monkeypatch.setattr(routes, "get_token_manager", lambda: grace_manager)

    async def _readable(principal: AuthPrincipal, repo: object) -> set[str]:
        """Keep the winner's wallet visible so the grace replay is allowed."""
        return {"winner-wallet"}

    monkeypatch.setattr(routes, "_readable_wallet_ids", _readable)
    user = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="bob",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )
    user_service.user_by_id = user
    grace_manager.create_tokens_response = TokenPair(
        access_token="loser-access-must-not-leak",
        refresh_token="loser-refresh-must-not-leak",
        expires_in=999,
    )
    csrf_manager.token = "csrf-grace"
    client.cookies.set("refresh_token", "raced-refresh")
    response = client.post("/auth/refresh")
    assert response.status_code == 200
    assert response.cookies.get("access_token") == "winner-access"
    assert response.cookies.get("refresh_token") == "winner-refresh"
    assert grace_manager.rotated_old_jtis == ["refresh_raced-jti"]
    assert grace_manager.blacklisted == []
    body = response.json()
    assert body["payload"]["ws_token"]
    assert body["payload"]["user"]["active_wallet_public_id"] == "winner-wallet"


@pytest.mark.parametrize(
    ("winner_permissions", "winner_version", "winner_wallet"),
    [
        ([Permission.READ_MARKET_DATA.value], 1, "winner-wallet-scoped"),
        ([], None, None),
    ],
    ids=["narrowed-and-stale", "zero-scope-and-unversioned"],
)
def test_refresh_grace_ws_ticket_carries_the_winner_scope_and_version(
    auth_app: AuthAppFixture,
    monkeypatch: pytest.MonkeyPatch,
    winner_permissions: list[str],
    winner_version: int | None,
    winner_wallet: str | None,
) -> None:
    """A CAS loser signs a ws_token from the WINNER's scope and version.

    Given: A concurrently redeemed refresh whose winner carries a scope and
        version DIFFERENT from this losing request's own claims,
    When: The response's ws_token is decoded,
    Then: It carries the winner's values.

    The CAS path is the only place the two sources diverge, so it is the only
    place several mutations are visible at all. Signing from this request's
    pre-rotation permissions, or stamping today's version constant, both look
    identical to the correct code under ordinary rotation.

    **Parametrised over a truthy and a FALSY winner on purpose.** The mutations
    that matter here are of the form ``rotation.X or fallback``, and those are
    invisible whenever ``rotation.X`` is truthy — which a hand-picked fixture
    almost always is. Three separate review rounds on this slice found three
    such holes, each time because the case chosen to demonstrate a rule used a
    non-empty list or a non-zero version. The axis is covered rather than a
    fourth example added, so the falsy side cannot be forgotten again:

    - ``narrowed-and-stale``: a non-empty scope at an old version, which pins
      "read the rotation" against "stamp today's constant".
    - ``zero-scope-and-unversioned``: a deliberate ``[]`` with no version and
      NO wallet, which pins the ``or``-fallback mutations. The loser here holds
      IMPERSONATE_OPERATOR, so falling back to it would widen the winner's zero
      grant to the broadest permission in the system.

    The wallet rides the same axis for a different reason. The CAS branch
    OVERWRITES the loser's wallet with the winner's, and the existing
    replay test only proves that when the winner's wallet is set. Give the
    loser a readable wallet of its own and let the winner carry none, and the
    overwrite becomes load-bearing: drop it and the socket silently keeps a
    wallet selection the winning session had abandoned. Nothing else in the
    suite pins that direction.
    """

    class _ScopedGraceTokenManager(StubTokenManager):
        """Replay a concurrent redeem whose winner carries the parametrised scope."""

        winner_pair = TokenPair(
            access_token="winner-access",
            refresh_token="winner-refresh",
            expires_in=999,
        )

        async def rotate_tokens(
            self,
            pair: TokenPair,
            user_public_id: str,
            old_refresh_jti: str,
            repository: object,
        ) -> TokenPair | None:
            """Report the JTI as already redeemed and serve the winner."""
            self.rotated_old_jtis.append(old_refresh_jti)
            return self.winner_pair

        def verify_token(self, token: str) -> TokenClaims | None:
            """Give the winner the parametrised scope, which the loser never shares."""
            if token == "winner-access":
                return TokenClaims(
                    sub="123",
                    username="bob",
                    role=UserRole.OPERATOR,
                    permissions=winner_permissions,
                    permission_scope_version=winner_version,
                    exp=999999999,
                    iat=123456,
                    jti="access-winner-scoped",
                    sid="session-scoped-race",
                    active_wallet_public_id=winner_wallet,
                )
            return super().verify_token(token)

    client, user_service, _token_manager, _csrf_manager = auth_app
    grace_manager = _ScopedGraceTokenManager()
    grace_manager.verify_response = TokenClaims(
        sub="123",
        username="bob",
        role=UserRole.OPERATOR,
        permissions=[Permission.IMPERSONATE_OPERATOR.value],
        permission_scope_version=PERMISSION_SCOPE_VERSION,
        exp=999999999,
        iat=123456,
        jti="refresh_scoped_race-jti",
        sid="session-scoped-race",
        active_wallet_public_id="loser-wallet-scoped",
    )
    monkeypatch.setattr(routes, "get_token_manager", lambda: grace_manager)

    async def _readable(principal: AuthPrincipal, repo: object) -> set[str]:
        """Keep the loser's own wallet readable so the hint cannot drop it.

        Without this the hint revalidates the loser's wallet away before the
        rotation runs, both sides of the overwrite become None, and the CAS
        branch's wallet assignment stops being observable at all.
        """
        return {"loser-wallet-scoped", "winner-wallet-scoped"}

    monkeypatch.setattr(routes, "_readable_wallet_ids", _readable)
    user_service.user_by_id = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="bob",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )
    client.cookies.set("refresh_token", "scoped-raced-refresh")

    response = client.post("/auth/refresh")

    assert response.status_code == 200
    ticket = WsTokenService.get_instance().verify(
        response.json()["payload"]["ws_token"],
        expected_sub="bob",
        expected_sid_hash=compute_sid_hash("session-scoped-race"),
    )
    assert ticket.permissions == winner_permissions
    assert ticket.permission_scope_version == winner_version
    assert ticket.active_wallet_public_id == winner_wallet


def test_refresh_grace_replay_with_unverifiable_winner_keeps_loser_principal(
    auth_app: AuthAppFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A grace replay whose winner pair fails local verification is refused.

    Given: ``rotate_tokens`` re-serves a winner pair whose access token
        does NOT verify (``verify_token`` returns None — e.g. expired,
        blacklisted by a logout, or a corrupted cache entry),
    When: Calling the refresh endpoint,
    Then: 401 asks for a fresh sign-in, and neither the winner's cookies
        nor a WS ticket signed under the loser's authority are issued.
    """

    class _UnverifiableWinnerTokenManager(StubTokenManager):
        """Stub whose replayed winner pair cannot be decoded locally."""

        winner_pair = TokenPair(
            access_token="undecodable-winner-access",
            refresh_token="undecodable-winner-refresh",
            expires_in=999,
        )

        async def rotate_tokens(
            self,
            pair: TokenPair,
            user_public_id: str,
            old_refresh_jti: str,
            repository: object,
        ) -> TokenPair | None:
            self.rotated_old_jtis.append(old_refresh_jti)
            return self.winner_pair

        def verify_token(self, token: str) -> TokenClaims | None:
            if token == "undecodable-winner-access":
                return None
            return super().verify_token(token)

    client, user_service, _token_manager, csrf_manager = auth_app
    grace_manager = _UnverifiableWinnerTokenManager()
    grace_manager.verify_response = TokenClaims(
        sub="123",
        username="bob",
        role=UserRole.OPERATOR,
        permissions=["read"],
        exp=999999999,
        iat=123456,
        jti="refresh_unverifiable-winner",
        sid="session-123",
    )
    monkeypatch.setattr(routes, "get_token_manager", lambda: grace_manager)
    user = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="bob",
        role=UserRole.OPERATOR,
        created_at=datetime.now(UTC),
    )
    user_service.user_by_id = user
    grace_manager.create_tokens_response = TokenPair(
        access_token="loser-access",
        refresh_token="loser-refresh",
        expires_in=999,
    )
    csrf_manager.token = "csrf-unverifiable"
    client.cookies.set("refresh_token", "raced-refresh-2")
    response = client.post("/auth/refresh")
    assert response.status_code == 401
    assert response.json()["detail"] == "Session authority changed; sign in again"
    assert "set-cookie" not in response.headers
    assert "ws_token" not in response.text
    assert grace_manager.blacklisted == []


def test_refresh_rejects_access_token_as_refresh_grant(
    auth_app: AuthAppFixture,
) -> None:
    """A verified token whose JTI is not ``refresh_``-prefixed cannot rotate.

    Given: A valid ACCESS token presented on the refresh endpoint (its
        JTI lacks the ``refresh_`` prefix that ``create_tokens`` stamps
        on refresh JWTs),
    When: Calling the refresh endpoint,
    Then: 401 BEFORE any rotation attempt — an access token must never
        be exchangeable for a fresh access+refresh pair, which would
        defeat the short access-token lifetime.
    """
    client, user_service, token_manager, _csrf_manager = auth_app
    token_manager.verify_response = TokenClaims(
        sub="123",
        username="bob",
        role=UserRole.OPERATOR,
        permissions=["read"],
        exp=999999999,
        iat=123456,
        jti="access-jti",
        sid="session-123",
    )
    client.cookies.set("refresh_token", "smuggled-access-token")
    response = client.post("/auth/refresh")
    assert response.status_code == 401
    assert response.json()["detail"] == "Invalid refresh token"
    assert token_manager.rotated_old_jtis == []
    assert token_manager.persisted_pairs == []


def test_logout_invalidates_tokens(
    auth_app: AuthAppFixture,
) -> None:
    """Logout invalidates tokens and clears cookies.

    Given: Active session with tokens,
    When: Calling logout endpoint,
    Then: Tokens invalidated and cookies cleared.
    """
    client, _user_service, token_manager, csrf_manager = auth_app
    client.cookies.set("refresh_token", "refresh-old")
    client.cookies.set("access_token", "access-old")
    client.cookies.set("csrf_token", "csrf-old")
    response = client.post("/auth/logout")
    assert response.status_code == 200
    assert "refresh-old" in token_manager.invalidated_tokens
    assert "access-old" in token_manager.invalidated_tokens
    assert csrf_manager.token == "csrf-old"
    assert not response.cookies.get("refresh_token")
    assert not response.cookies.get("access_token")
    assert not response.cookies.get("csrf_token")
    csrf_cookie_header = next(
        header
        for header in response.headers.get_list("set-cookie")
        if header.startswith('csrf_token=""')
    )
    assert "HttpOnly" in csrf_cookie_header
    assert "Max-Age=0" in csrf_cookie_header
    assert "Path=/" in csrf_cookie_header


def test_logout_without_tokens_returns_success(
    auth_app: AuthAppFixture,
) -> None:
    """Logout without tokens still returns success.

    Given: No active tokens,
    When: Calling logout endpoint,
    Then: Returns 200 success.
    """
    client, _user_service, token_manager, _csrf_manager = auth_app
    response = client.post("/auth/logout")
    assert response.status_code == 200
    assert token_manager.invalidated_tokens == []
    assert not response.cookies.get("refresh_token")
    assert not response.cookies.get("access_token")
    assert not response.cookies.get("csrf_token")


def test_get_current_user_info(
    auth_app: AuthAppFixture,
) -> None:
    """Get current user returns user info.

    Given: An authenticated session,
    When: Calling /me endpoint,
    Then: Returns username and role.
    """
    client, user_service, _, _ = auth_app
    user_service.user_by_id = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="alice",
        role=UserRole.ADMIN,
        created_at=datetime.now(UTC),
    )
    response = client.get("/auth/me")
    assert response.status_code == 200
    data: dict[str, Any] = response.json()
    assert data["type"] == "user_response"
    assert data["payload"]["username"] == "alice"
    assert data["payload"]["role"] == UserRole.ADMIN.value
    user_service.user_by_id = None


@pytest.mark.asyncio()
async def test_get_users_returns_response(monkeypatch: pytest.MonkeyPatch) -> None:
    """Get users returns list of all users.

    Given: A user service with two users,
    When: Calling get_users endpoint,
    Then: Returns user list with total count.
    """
    stub_service = StubUserService()
    stub_service.all_users = [
        UserDirectoryProfile(
            session_id="test-sid",
            sequence_id=1,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            username="alice",
            role=UserRole.ADMIN,
            created_at=datetime.now(UTC),
            has_active_delegate_registration=False,
        ),
        UserDirectoryProfile(
            session_id="test-sid",
            sequence_id=1,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            username="bob",
            role=UserRole.OPERATOR,
            created_at=datetime.now(UTC),
            has_active_delegate_registration=False,
        ),
    ]
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    result = await routes.get_users(
        request=_make_rest_request(),
        response=Response(),
        current_user=AuthPrincipal(username="alice", role=UserRole.ADMIN),
        include_inactive=False,
    )
    assert result.count == 2
    assert [user.username for user in result.payload] == ["alice", "bob"]


@pytest.mark.asyncio()
async def test_create_user_success(monkeypatch: Any) -> None:
    """Create user returns new user profile.

    Given: Valid user creation request,
    When: Calling create_user endpoint,
    Then: Returns created user profile.
    """
    stub_service = StubUserService()
    created_user = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="charlie",
        role=UserRole.VIEWER,
        created_at=datetime.now(UTC),
    )
    stub_service.create_user_result = created_user
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    request = CreateUserRequest(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        payload=CreateUserBody(
            username="charlie",
            password="pass-pass",
            email="c@example.com",
            role=UserRole.VIEWER,
            is_active=True,
        ),
    )
    result = await routes.create_user(
        request=_make_rest_request(),
        user_data=request,
        current_user=AuthPrincipal(username="admin", role=UserRole.ADMIN),
        _csrf=None,
    )
    assert result.payload.username == "charlie"


@pytest.mark.asyncio()
async def test_create_user_value_error(monkeypatch: Any) -> None:
    """Create user returns 400 on duplicate.

    Given: User service that raises ValueError,
    When: Creating duplicate user,
    Then: Raises HTTPException with 400 status.
    """
    stub_service = StubUserService()
    stub_service.create_user_error = ValueError("duplicate")
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    request = CreateUserRequest(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        payload=CreateUserBody(
            username="dup",
            password="pass-pass",
            email=None,
            role=UserRole.VIEWER,
            is_active=True,
        ),
    )
    with pytest.raises(HTTPException) as exc:
        await routes.create_user(
            request=_make_rest_request(),
            user_data=request,
            current_user=AuthPrincipal(username="admin", role=UserRole.ADMIN),
            _csrf=None,
        )
    assert exc.value.status_code == 400


@pytest.mark.asyncio()
async def test_update_user_not_found(monkeypatch: Any) -> None:
    """Update user returns 404 when not found.

    Given: User service returns None for update,
    When: Updating non-existent user,
    Then: Raises HTTPException with 404 status.
    """
    stub_service = StubUserService()
    stub_service.update_user_result = None
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    request = UpdateUserRequest(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        payload=UpdateUserBody(
            email=None,
            role=UserRole.VIEWER,
            is_active=False,
        ),
    )
    with pytest.raises(HTTPException) as exc:
        await routes.update_user(
            request=_make_rest_request(),
            user_id="missing",
            user_data=request,
            current_user=AuthPrincipal(username="admin", role=UserRole.ADMIN),
            _csrf=None,
        )
    assert exc.value.status_code == 404


@pytest.mark.asyncio()
async def test_update_user_success(monkeypatch: Any) -> None:
    """Update user returns updated profile.

    Given: Valid update request,
    When: Updating existing user,
    Then: Returns updated user profile.
    """
    stub_service = StubUserService()
    updated_user = UserProfile(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="dora",
        role=UserRole.OPERATOR,
        is_active=True,
        created_at=datetime.now(UTC),
    )
    stub_service.update_user_result = updated_user
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    request = UpdateUserRequest(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        payload=UpdateUserBody(
            email="dora@example.com",
            role=UserRole.OPERATOR,
            is_active=True,
        ),
    )
    result = await routes.update_user(
        request=_make_rest_request(),
        user_id="u4",
        user_data=request,
        current_user=AuthPrincipal(username="admin", role=UserRole.ADMIN),
        _csrf=None,
    )
    assert result.payload.username == "dora"
    assert stub_service.updated_users["u4"] == updated_user


@pytest.mark.asyncio()
@pytest.mark.parametrize("operation", ["update", "deactivate"])
async def test_admin_account_mutations_return_retryable_authority_conflict(
    monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    """Tell an admin to retry when account authority changes concurrently.

    Given: A concurrent change prevents UserService from locking current grant owners.
    When: An admin deactivates the target account through either route.
    Then: The route returns a 409 with the retry message.
    """
    service = MagicMock()
    service.update_user = AsyncMock(side_effect=UserAuthorityConflictError("Retry the request."))
    service.deactivate_user = AsyncMock(
        side_effect=UserAuthorityConflictError("Retry the request.")
    )
    service.get_user_by_id = AsyncMock(return_value=MagicMock(public_id="user-pid"))
    monkeypatch.setattr(routes, "get_user_service", lambda: service)
    admin = AuthPrincipal(username="admin", role=UserRole.ADMIN)
    with pytest.raises(HTTPException) as exc:
        if operation == "update":
            await routes.update_user(
                request=_make_rest_request(),
                user_id="user-2",
                user_data=UpdateUserRequest(
                    session_id="test-sid",
                    sequence_id=1,
                    public_id="test-pid",
                    timestamp=datetime(2024, 1, 1, tzinfo=UTC),
                    payload=UpdateUserBody(is_active=False),
                ),
                current_user=admin,
                _csrf=None,
            )
        else:
            await routes.deactivate_user(
                request=_make_rest_request(),
                user_id="user-2",
                body=DeactivateUserRequest(
                    session_id="test-sid",
                    sequence_id=1,
                    public_id="test-pid",
                    timestamp=datetime(2024, 1, 1, tzinfo=UTC),
                    payload=DeactivateUserBody(),
                ),
                current_user=admin,
                _csrf=None,
            )
    assert exc.value.status_code == 409
    assert exc.value.detail == "Retry the request."


@pytest.mark.asyncio()
async def test_deactivate_user_success(monkeypatch: Any) -> None:
    """Deactivate user returns success message.

    Given: Existing user to deactivate,
    When: Deactivating user,
    Then: Returns deactivation success message.
    """
    stub_service = StubUserService()
    stub_service.deactivate_user_success = True
    stub_service.user_by_id = UserProfile(
        session_id="t-sid",
        sequence_id=1,
        public_id="user-2-public-id",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        username="user-2",
        role=UserRole.VIEWER,
        is_active=True,
        created_at=datetime(2024, 1, 1, tzinfo=UTC),
    )
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    mock_request = MagicMock()
    mock_request.app.state.rest_tracker = SequenceTracker()
    body = DeactivateUserRequest(
        session_id="test-sid",
        sequence_id=0,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        payload=DeactivateUserBody(reason="audit"),
    )
    result = await routes.deactivate_user(
        request=mock_request,
        user_id="user-2",
        body=body,
        current_user=AuthPrincipal(username="admin", role=UserRole.ADMIN),
        _csrf=None,
    )
    assert result.payload == "User 'user-2' has been deactivated"
    assert stub_service.deactivated_users == [("user-2-public-id", "audit")]


@pytest.mark.asyncio()
async def test_deactivate_user_self_forbidden(monkeypatch: Any) -> None:
    """Deactivate user cannot deactivate self.

    Given: Admin trying to deactivate own account,
    When: Calling deactivate with own user_id,
    Then: Raises HTTPException with 400 status.
    """
    stub_service = StubUserService()
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    mock_request = MagicMock()
    mock_request.app.state.rest_tracker = SequenceTracker()
    body = DeactivateUserRequest(
        session_id="test-sid",
        sequence_id=0,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        payload=DeactivateUserBody(),
    )
    with pytest.raises(HTTPException) as exc:
        await routes.deactivate_user(
            request=mock_request,
            user_id="self",
            body=body,
            current_user=AuthPrincipal(username="self", role=UserRole.ADMIN),
            _csrf=None,
        )
    assert exc.value.status_code == 400


@pytest.mark.asyncio()
async def test_deactivate_user_not_found(monkeypatch: Any) -> None:
    """Deactivate user returns 404 when not found.

    Given: Non-existent user_id,
    When: Deactivating user,
    Then: Raises HTTPException with 404 status.
    """
    stub_service = StubUserService()
    stub_service.user_by_id = None
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    mock_request = MagicMock()
    mock_request.app.state.rest_tracker = SequenceTracker()
    body = DeactivateUserRequest(
        session_id="test-sid",
        sequence_id=0,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        payload=DeactivateUserBody(),
    )
    with pytest.raises(HTTPException) as exc:
        await routes.deactivate_user(
            request=mock_request,
            user_id="missing",
            body=body,
            current_user=AuthPrincipal(username="admin", role=UserRole.ADMIN),
            _csrf=None,
        )
    assert exc.value.status_code == 404
    assert stub_service.deactivated_users == []


@pytest.mark.asyncio()
async def test_change_user_password_success(monkeypatch: Any) -> None:
    """Change password returns success message.

    Given: Valid current and new password,
    When: Changing own password,
    Then: Returns success message.
    """
    stub_service = StubUserService()
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    pwd_request = ChangePasswordRequest(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        payload=ChangePasswordBody(
            current_password="old-pass",
            new_password="new-password",
        ),
    )
    result = await routes.change_user_password(
        request=_make_rest_request(),
        user_id="self",
        password_data=pwd_request,
        current_user=AuthPrincipal(username="self", role=UserRole.OPERATOR),
        _csrf=None,
    )
    assert result.payload == "Password changed successfully"
    assert stub_service.change_password_calls == [("self", "old-pass", "new-password")]


@pytest.mark.asyncio()
async def test_change_user_password_forbidden(monkeypatch: Any) -> None:
    """Change password forbidden for other user.

    Given: Viewer trying to change other user's password,
    When: Calling change password,
    Then: Raises HTTPException with 403 status.
    """
    stub_service = StubUserService()
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    pwd_request = ChangePasswordRequest(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        payload=ChangePasswordBody(
            current_password="old-pass",
            new_password="new-password",
        ),
    )
    with pytest.raises(HTTPException) as exc:
        await routes.change_user_password(
            request=_make_rest_request(),
            user_id="other",
            password_data=pwd_request,
            current_user=AuthPrincipal(username="self", role=UserRole.VIEWER),
            _csrf=None,
        )
    assert exc.value.status_code == 403


@pytest.mark.asyncio()
async def test_change_user_password_invalid_current(monkeypatch: Any) -> None:
    """Change password fails with invalid current password.

    Given: Wrong current password,
    When: Attempting password change,
    Then: Raises HTTPException with 400 status.
    """
    stub_service = StubUserService()
    stub_service.change_password_success = False
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    pwd_request = ChangePasswordRequest(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        payload=ChangePasswordBody(
            current_password="old-pass",
            new_password="new-password",
        ),
    )
    with pytest.raises(HTTPException) as exc:
        await routes.change_user_password(
            request=_make_rest_request(),
            user_id="self",
            password_data=pwd_request,
            current_user=AuthPrincipal(username="self", role=UserRole.OPERATOR),
            _csrf=None,
        )
    assert exc.value.status_code == 400


@pytest.mark.asyncio()
async def test_change_user_password_admin_for_other_user(monkeypatch: Any) -> None:
    """Admin can change other user's password.

    Given: Admin user,
    When: Changing another user's password,
    Then: Returns success message.
    """
    stub_service = StubUserService()
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    pwd_request = ChangePasswordRequest(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        payload=ChangePasswordBody(
            current_password="irrelevant",
            new_password="new-password",
        ),
    )
    result = await routes.change_user_password(
        request=_make_rest_request(),
        user_id="target",
        password_data=pwd_request,
        current_user=AuthPrincipal(username="admin", role=UserRole.ADMIN),
        _csrf=None,
    )
    assert result.payload == "Password changed successfully"
    assert stub_service.change_password_calls == [("target", "irrelevant", "new-password")]


@pytest.mark.asyncio()
async def test_change_user_password_downscoped_admin_cannot_change_other_user(
    monkeypatch: Any,
) -> None:
    """The direct cross-user password gate honors the presented token scope.

    Given: An admin whose presented token was downscoped below manage:users,
    When: Changing another user's password,
    Then: The gate refuses the change despite the underlying admin role.
    """
    stub_service = StubUserService()
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    pwd_request = ChangePasswordRequest(
        session_id="test-sid",
        sequence_id=1,
        public_id="test-pid",
        timestamp=datetime(2024, 1, 1, tzinfo=UTC),
        payload=ChangePasswordBody(
            current_password="irrelevant",
            new_password="new-password",
        ),
    )
    principal = AuthPrincipal(
        username="admin",
        role=UserRole.ADMIN,
        permissions=[Permission.READ_MARKET_DATA.value],
    )

    with pytest.raises(HTTPException) as exc:
        await routes.change_user_password(
            request=_make_rest_request(),
            user_id="target",
            password_data=pwd_request,
            current_user=principal,
            _csrf=None,
        )

    assert exc.value.status_code == 403
    assert stub_service.change_password_calls == []


def test_admin_reset_password_route_registered() -> None:
    """Admin reset password route is registered on the auth router.

    Given: The auth router,
    When: Inspecting registered routes,
    Then: The admin-reset-password endpoint exists.
    """
    admin_reset_routes = [
        r
        for r in routes.router.routes
        if hasattr(r, "path") and r.path == "/auth/users/{user_id}/admin-reset-password"
    ]
    assert len(admin_reset_routes) == 1


@pytest.mark.asyncio()
async def test_admin_reset_password_handles_repository_error(
    monkeypatch: Any,
) -> None:
    """Admin reset password handles repository error.

    Given: Service admin_reset_password raises RuntimeError,
    When: Resetting password,
    Then: Raises HTTPException with 500 status.
    """

    class BrokenUserService(StubUserService):
        async def admin_reset_password(self, user_id: str, new_password: str) -> None:
            raise RuntimeError("db down")

    stub_service = BrokenUserService()
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    with pytest.raises(HTTPException) as exc:
        await routes.admin_reset_user_password(
            request=_make_rest_request(),
            user_id="user-1",
            password_data=AdminResetPasswordRequest(
                session_id="test-sid",
                sequence_id=1,
                public_id="test-pid",
                timestamp=datetime(2024, 1, 1, tzinfo=UTC),
                payload=AdminResetPasswordBody(
                    new_password="super-secret",
                ),
            ),
            current_user=AuthPrincipal(username="admin", role=UserRole.ADMIN),
            _csrf=None,
        )
    assert exc.value.status_code == 500


@pytest.mark.asyncio()
async def test_admin_reset_password_success(monkeypatch: Any) -> None:
    """Admin reset password succeeds.

    Given: Valid admin and target user,
    When: Resetting password via service,
    Then: Delegates to admin_reset_password and returns success.
    """

    class ResetUserService(StubUserService):
        def __init__(self) -> None:
            super().__init__()
            self.reset_calls: list[tuple[str, str]] = []

        async def admin_reset_password(self, user_id: str, new_password: str) -> None:
            self.reset_calls.append((user_id, new_password))

    stub_service = ResetUserService()
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    result = await routes.admin_reset_user_password(
        request=_make_rest_request(),
        user_id="user-1",
        password_data=AdminResetPasswordRequest(
            session_id="test-sid",
            sequence_id=1,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            payload=AdminResetPasswordBody(
                new_password="super-secret",
            ),
        ),
        current_user=AuthPrincipal(username="admin", role=UserRole.ADMIN),
        _csrf=None,
    )
    assert result.payload == "Password reset successfully for user user-1"
    assert stub_service.reset_calls == [("user-1", "super-secret")]


@pytest.mark.asyncio()
async def test_admin_reset_password_user_not_found(monkeypatch: Any) -> None:
    """Admin reset password fails when user not found.

    Given: Service admin_reset_password raises ValueError,
    When: Resetting password,
    Then: Raises HTTPException with 404 status.
    """

    class NotFoundUserService(StubUserService):
        async def admin_reset_password(self, user_id: str, new_password: str) -> None:
            raise ValueError(f"User '{user_id}' not found")

    stub_service = NotFoundUserService()
    monkeypatch.setattr(routes, "get_user_service", lambda: stub_service)
    with pytest.raises(HTTPException) as exc:
        await routes.admin_reset_user_password(
            request=_make_rest_request(),
            user_id="missing",
            password_data=AdminResetPasswordRequest(
                session_id="test-sid",
                sequence_id=1,
                public_id="test-pid",
                timestamp=datetime(2024, 1, 1, tzinfo=UTC),
                payload=AdminResetPasswordBody(
                    new_password="super-secret",
                ),
            ),
            current_user=AuthPrincipal(username="admin", role=UserRole.ADMIN),
            _csrf=None,
        )
    assert exc.value.status_code == 404
    assert exc.value.detail == "User not found"


@pytest.fixture(name="auth_routes_app", scope="module")
def auth_routes_app_fixture() -> Generator[FastAPI]:
    """Provide module-scoped FastAPI app with mocked process launcher."""
    with (
        patch("snapper.server.app.ProcessLauncherService") as mock_factory_cls,
        patch("snapper.server.app.discover_processes", return_value=None),
    ):
        mock_factory = MagicMock()
        mock_factory.sync_registry_to_database = AsyncMock(return_value=None)
        mock_factory.start_all_processes = AsyncMock(return_value=None)
        mock_factory.spawn_per_wallet_executors = AsyncMock(return_value=0)
        mock_factory.stop_all_processes = AsyncMock(return_value=None)
        mock_factory.get_core_health = AsyncMock(return_value="healthy")
        mock_factory.started_processes = {}
        mock_factory_cls.return_value = mock_factory
        yield create_app()


@pytest.fixture(name="client", scope="module")
def client_fixture(auth_routes_app: FastAPI) -> Generator[TestClient]:
    """Provide module-scoped TestClient with mocked process launcher."""
    with TestClient(auth_routes_app) as client:
        yield client


class TestAuthRoutesCoverage:
    """Coverage tests for authentication routes."""

    @pytest.fixture(autouse=True)
    def _clear_cookies(self, client: TestClient) -> Generator[None]:
        client.cookies.clear()
        yield
        client.cookies.clear()

    def test_login_success_admin(self, client: TestClient) -> None:
        """Admin login sets cookies and returns profile.

        Given: Valid admin credentials,
        When: Logging in,
        Then: Returns admin profile and sets cookies.
        """
        response = client.post(
            "/api/auth/login",
            json={
                "type": "login_request",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test-pid",
                "timestamp": "2024-01-01T00:00:00Z",
                "payload": {"username": "admin", "password": "change-me-after-first-login"},
            },
        )
        assert response.status_code == 200
        data = response.json()["payload"]
        assert data["user"]["username"] == "admin"
        assert data["user"]["role"] == "admin"
        assert data["message"] == "Login successful"
        assert "expires_in" in data
        assert "access_token" in response.cookies
        assert "csrf_token" in response.cookies

    def test_login_success_operator(self, client: TestClient) -> None:
        """Operator login returns operator profile.

        Given: Valid operator credentials,
        When: Logging in,
        Then: Returns operator role in response.
        """
        response = client.post(
            "/api/auth/login",
            json={
                "type": "login_request",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test-pid",
                "timestamp": "2024-01-01T00:00:00Z",
                "payload": {"username": "operator", "password": "change-me-after-first-login"},
            },
        )
        assert response.status_code == 200
        data = response.json()["payload"]
        assert data["user"]["username"] == "operator"
        assert data["user"]["role"] == "operator"

    def test_login_success_viewer(self, client: TestClient) -> None:
        """Viewer login returns viewer profile.

        Given: Valid viewer credentials,
        When: Logging in,
        Then: Returns viewer role in response.
        """
        response = client.post(
            "/api/auth/login",
            json={
                "type": "login_request",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test-pid",
                "timestamp": "2024-01-01T00:00:00Z",
                "payload": {"username": "viewer", "password": "change-me-after-first-login"},
            },
        )
        assert response.status_code == 200
        data = response.json()["payload"]
        assert data["user"]["username"] == "viewer"
        assert data["user"]["role"] == "viewer"

    def test_login_invalid_username(self, client: TestClient) -> None:
        """Login with invalid username returns 401.

        Given: Non-existent username,
        When: Attempting login,
        Then: Returns 401 error.
        """
        response = client.post(
            "/api/auth/login",
            json={
                "type": "login_request",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test-pid",
                "timestamp": "2024-01-01T00:00:00Z",
                "payload": {"username": "nonexistent", "password": "change-me-after-first-login"},
            },
        )
        assert response.status_code == 401
        assert "Invalid username or password" in response.json()["detail"]

    def test_login_invalid_password(self, client: TestClient) -> None:
        """Login with wrong password returns 401.

        Given: Valid username but wrong password,
        When: Attempting login,
        Then: Returns 401 error.
        """
        response = client.post(
            "/api/auth/login",
            json={
                "type": "login_request",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test-pid",
                "timestamp": "2024-01-01T00:00:00Z",
                "payload": {"username": "admin", "password": "wrongpassword"},
            },
        )
        assert response.status_code == 401
        assert "Invalid username or password" in response.json()["detail"]

    def test_login_missing_fields(self, client: TestClient) -> None:
        """Login with missing fields returns 422.

        Given: Request missing password field,
        When: Attempting login,
        Then: Returns 422 validation error.
        """
        response = client.post(
            "/api/auth/login",
            json={
                "type": "login_request",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test-pid",
                "timestamp": "2024-01-01T00:00:00Z",
                "payload": {"username": "admin"},
            },
        )
        assert response.status_code == 422

    def test_refresh_token_missing(self, client: TestClient) -> None:
        """Refresh without token returns 401.

        Given: No refresh token cookie,
        When: Calling refresh,
        Then: Returns 401 error.
        """
        response = client.post("/api/auth/refresh")
        assert response.status_code == 401
        assert "Refresh token not found" in response.json()["detail"]

    def test_refresh_token_invalid(self, client: TestClient) -> None:
        """Refresh with invalid token returns 401.

        Given: Invalid refresh token cookie,
        When: Calling refresh,
        Then: Returns 401 error.
        """
        client.cookies = {"refresh_token": "invalid_refresh_token"}
        try:
            response = client.post("/api/auth/refresh")
            assert response.status_code == 401
            assert "Invalid refresh token" in response.json()["detail"]
        finally:
            client.cookies.clear()

    def test_refresh_token_success(self, client: TestClient) -> None:
        """Refresh with valid token returns new tokens.

        Given: Valid refresh token from login,
        When: Calling refresh,
        Then: Returns rotated tokens and ws_token.
        """
        login_response = client.post(
            "/api/auth/login",
            json={
                "type": "login_request",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test-pid",
                "timestamp": "2024-01-01T00:00:00Z",
                "payload": {"username": "admin", "password": "change-me-after-first-login"},
            },
        )
        assert login_response.status_code == 200
        refresh_token = login_response.cookies.get("refresh_token")
        assert refresh_token is not None, "Refresh token should be present in cookies"
        token_manager = get_token_manager()
        original_refresh_data = token_manager.verify_token(refresh_token)
        assert original_refresh_data is not None
        expected_sid_hash = compute_sid_hash(original_refresh_data.sid)
        client.cookies = {"refresh_token": refresh_token}
        try:
            response = client.post("/api/auth/refresh")
            assert response.status_code == 200
            data = response.json()["payload"]
            assert data["message"] == "session refreshed"
            assert "ws_token" in data
            assert "ws_token_exp" in data
            assert isinstance(data["ws_token"], str)
            assert isinstance(data["ws_token_exp"], str)
            ws_token_exp_dt = datetime.fromisoformat(data["ws_token_exp"].replace("Z", "+00:00"))
            assert ws_token_exp_dt > datetime.now(UTC)
            assert "refresh_token" in response.cookies
            ws_token_value = data["ws_token"]
            ws_token_service = get_ws_token_service()
            ws_payload = ws_token_service.verify(
                ws_token_value,
                expected_sub=original_refresh_data.sub,
                expected_sid_hash=expected_sid_hash,
            )
            assert ws_payload.sid_hash == expected_sid_hash
            assert ws_payload.sub == original_refresh_data.sub
            assert ws_payload.exp == int(ws_token_exp_dt.timestamp())
        finally:
            client.cookies.clear()

    def test_ws_token_replay_protection(self, client: TestClient) -> None:
        """WS token replay protection prevents reuse.

        Given: A ws_token that has been used,
        When: Attempting to verify again,
        Then: Raises WsTokenAlreadyUsedError.
        """
        login_response = client.post(
            "/api/auth/login",
            json={
                "type": "login_request",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test-pid",
                "timestamp": "2024-01-01T00:00:00Z",
                "payload": {"username": "admin", "password": "change-me-after-first-login"},
            },
        )
        assert login_response.status_code == 200
        refresh_token = login_response.cookies.get("refresh_token")
        assert refresh_token is not None
        token_manager = get_token_manager()
        original_refresh_data = token_manager.verify_token(refresh_token)
        assert original_refresh_data is not None
        expected_sid_hash = compute_sid_hash(original_refresh_data.sid)
        client.cookies = {"refresh_token": refresh_token}
        try:
            response = client.post("/api/auth/refresh")
            assert response.status_code == 200
            ws_token_value = response.json()["payload"]["ws_token"]
            ws_token_service = get_ws_token_service()
            ws_payload = ws_token_service.verify(
                ws_token_value,
                expected_sub=original_refresh_data.sub,
                expected_sid_hash=expected_sid_hash,
            )
            ws_token_service.mark_used(ws_payload)
            with pytest.raises(WsTokenAlreadyUsedError):
                ws_token_service.verify(
                    ws_token_value,
                    expected_sub=original_refresh_data.sub,
                    expected_sid_hash=expected_sid_hash,
                )
        finally:
            client.cookies.clear()

    def test_logout_success(self, client: TestClient) -> None:
        """Logout clears session and returns success.

        Given: Active login session,
        When: Calling logout with CSRF token,
        Then: Returns success message.
        """
        login_response = client.post(
            "/api/auth/login",
            json={
                "type": "login_request",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test-pid",
                "timestamp": "2024-01-01T00:00:00Z",
                "payload": {"username": "admin", "password": "change-me-after-first-login"},
            },
        )
        csrf_token = login_response.cookies.get("csrf_token")
        assert csrf_token is not None
        client.cookies.update(login_response.cookies)
        try:
            response = client.post("/api/auth/logout", headers={"X-CSRF-Token": csrf_token})
            assert response.status_code == 200
            assert "Logged out successfully" in response.json()["payload"]
        finally:
            client.cookies.clear()

    def test_logout_no_token(self, client: TestClient) -> None:
        """Logout without token still returns success.

        Given: No active session,
        When: Calling logout,
        Then: Returns success message.
        """
        response = client.post("/api/auth/logout")
        assert response.status_code == 200
        assert "Logged out successfully" in response.json()["payload"]

    def test_logout_invalid_token(self, client: TestClient) -> None:
        """Logout with invalid token still returns success.

        Given: Invalid bearer token,
        When: Calling logout,
        Then: Returns success message.
        """
        response = client.post(
            "/api/auth/logout", headers={"Authorization": "Bearer invalid_token"}
        )
        assert response.status_code == 200
        assert "Logged out successfully" in response.json()["payload"]

    def test_me_endpoint_success(self, client: TestClient) -> None:
        """Me endpoint returns authenticated user.

        Given: Valid login session,
        When: Calling /me endpoint,
        Then: Returns current user profile.
        """
        login_response = client.post(
            "/api/auth/login",
            json={
                "type": "login_request",
                "session_id": "",
                "sequence_id": 0,
                "public_id": "test-pid",
                "timestamp": "2024-01-01T00:00:00Z",
                "payload": {"username": "admin", "password": "change-me-after-first-login"},
            },
        )
        assert login_response.status_code == 200
        client.cookies.update(login_response.cookies)
        response = client.get("/api/auth/me")
        assert response.status_code == 200
        data = response.json()
        assert data["type"] == "user_response"
        assert data["payload"]["username"] == "admin"
        assert data["payload"]["role"] == "admin"

    def test_me_endpoint_no_token(self, client: TestClient) -> None:
        """Me endpoint returns 401 without token.

        Given: No authentication (the autouse ``_clear_cookies`` fixture
        guarantees a cookie-less client),
        When: Calling /me endpoint,
        Then: Returns 401 error.

        Reuses the module-scoped client on purpose: a fresh nested
        ``TestClient`` here spun a second anyio portal whose lifespan
        startup could hang under xdist+coverage scheduling, and
        pytest-timeout's thread method turns any such hang into a hard
        ``os._exit`` worker death (the long-standing "gw crash on
        test_ws_auth" flake).
        """
        response = client.get("/api/auth/me")
        assert response.status_code == 401

    def test_me_endpoint_invalid_token(self, client: TestClient) -> None:
        """Me endpoint returns 401 with invalid token.

        Given: Invalid access token cookie,
        When: Calling /me endpoint,
        Then: Returns 401 error.

        Reuses the module-scoped client — see ``test_me_endpoint_no_token``
        for why a fresh nested ``TestClient`` is forbidden here.
        """
        client.cookies.set("access_token", "invalid_token")
        response = client.get("/api/auth/me")
        assert response.status_code == 401


class TestTokenManager:
    """Tests for JWT token manager."""

    def test_token_creation_and_verification(self) -> None:
        """Token manager creates and verifies tokens.

        Given: A user profile,
        When: Creating and verifying tokens,
        Then: Returns valid token data with user info.
        """
        token_manager = get_token_manager()
        user = AuthPrincipal(
            username="testuser",
            email="test@example.com",
            role=UserRole.OPERATOR,
            is_active=True,
        )
        tokens = token_manager.create_tokens(user)
        assert tokens.access_token
        assert tokens.refresh_token
        assert tokens.token_type == "bearer"
        token_data = token_manager.verify_token(tokens.access_token)
        assert token_data is not None
        assert token_data.sub == user.username
        assert token_data.username == user.username
        assert token_data.role == user.role
        refresh_data = token_manager.verify_token(tokens.refresh_token)
        assert refresh_data is not None
        assert refresh_data.sub == user.username

    def test_token_creation_with_remember_me(self) -> None:
        """Token creation with remember_me flag.

        Given: A user profile,
        When: Creating tokens with remember_me=True,
        Then: Returns valid refresh token.
        """
        token_manager = get_token_manager()
        user = AuthPrincipal(
            username="testuser",
            role=UserRole.VIEWER,
            is_active=True,
        )
        tokens = token_manager.create_tokens(user, remember_me=True)
        assert tokens.access_token
        assert tokens.refresh_token
        refresh_data = token_manager.verify_token(tokens.refresh_token)
        assert refresh_data is not None

    def test_refresh_token_functionality(self) -> None:
        """Refresh tokens returns new token pair.

        Given: Valid initial tokens,
        When: Refreshing tokens,
        Then: Returns different access and refresh tokens.
        """
        token_manager = get_token_manager()
        user = AuthPrincipal(
            username="testuser",
            role=UserRole.ADMIN,
            is_active=True,
        )
        initial_tokens = token_manager.create_tokens(user)
        new_tokens = token_manager.refresh_tokens(initial_tokens.refresh_token)
        assert new_tokens is not None
        assert new_tokens.access_token != initial_tokens.access_token
        assert new_tokens.refresh_token != initial_tokens.refresh_token

    def test_invalid_token_verification(self) -> None:
        """Invalid token verification returns None.

        Given: Invalid or empty token strings,
        When: Verifying tokens,
        Then: Returns None.
        """
        token_manager = get_token_manager()
        result = token_manager.verify_token("invalid_token")
        assert result is None
        result = token_manager.verify_token("")
        assert result is None

    def test_blacklist_functionality(self) -> None:
        """Blacklisted token fails verification.

        Given: Valid token that gets blacklisted,
        When: Verifying after blacklist,
        Then: Returns None.
        """
        token_manager = get_token_manager()
        user = AuthPrincipal(
            username="testuser",
            role=UserRole.OPERATOR,
            is_active=True,
        )
        tokens = token_manager.create_tokens(user)
        token_data = token_manager.verify_token(tokens.access_token)
        assert token_data is not None
        token_data = token_manager.verify_token(tokens.access_token)
        assert token_data is not None
        jti = token_data.jti
        token_manager.blacklist_token_immediately(jti)
        token_data = token_manager.verify_token(tokens.access_token)
        assert token_data is None

    def test_token_expiration_handling(self) -> None:
        """Malformed token verification returns None.

        Given: Malformed token string,
        When: Verifying token,
        Then: Returns None.
        """
        token_manager = get_token_manager()
        result = token_manager.verify_token("malformed.token.here")
        assert result is None


class TestWebSocketAuthManager:
    """Tests for WebSocket authentication manager."""

    def test_ws_auth_manager_singleton(self) -> None:
        """WebSocketAuthManager is singleton.

        Given: Multiple calls to get_ws_auth_manager,
        When: Comparing instances,
        Then: Same instance returned.
        """
        manager1 = get_ws_auth_manager()
        manager2 = get_ws_auth_manager()
        assert manager1 is manager2

    @pytest.mark.asyncio
    async def test_verify_session_cookie_no_token(self) -> None:
        """Verify session cookie returns None without token.

        Given: WebSocket with no cookies,
        When: Verifying session cookie,
        Then: Returns None.
        """
        ws_auth_manager = get_ws_auth_manager()
        websocket = MagicMock(spec=WebSocket)
        websocket.cookies = {}
        repo = MagicMock()
        assert await ws_auth_manager.verify_session_cookie(websocket, repo) is None

    @pytest.mark.asyncio
    async def test_verify_session_cookie_invalid_token(self) -> None:
        """Verify session cookie returns None with invalid token.

        Given: WebSocket with invalid access_token cookie,
        When: Verifying session cookie,
        Then: Returns None.
        """
        ws_auth_manager = get_ws_auth_manager()
        websocket = MagicMock(spec=WebSocket)
        websocket.cookies = {"access_token": "invalid"}
        repo = MagicMock()
        assert await ws_auth_manager.verify_session_cookie(websocket, repo) is None

    @pytest.mark.asyncio
    async def test_verify_session_cookie_valid_token(self) -> None:
        """Verify session cookie returns user and token data.

        Given: WebSocket with valid access_token cookie,
        When: Verifying session cookie,
        Then: Returns user profile and token claims.
        """
        ws_auth_manager = get_ws_auth_manager()
        token_manager = get_token_manager()
        user = AuthPrincipal(
            username="testuser",
            role=UserRole.OPERATOR,
            is_active=True,
        )
        tokens = token_manager.create_tokens(user)
        websocket = MagicMock(spec=WebSocket)
        websocket.cookies = {"access_token": tokens.access_token}

        access_claims = token_manager.verify_token(tokens.access_token)
        assert access_claims is not None
        row = UserActiveTokenVerificationRow(
            user_public_id=user.user_public_id,
            revoked_at=None,
            expires_at=datetime.now(UTC) + timedelta(minutes=15),
            user_is_active=True,
            token_type=TOKEN_TYPE_ACCESS,
            jti=access_claims.jti,
        )
        repo = MagicMock()
        repo.get_active_token_by_hash = AsyncMock(return_value=row)
        result = await ws_auth_manager.verify_session_cookie(websocket, repo)
        assert result is not None
        authenticated_user, token_data = result
        assert authenticated_user.username == user.username
        assert token_data.sid

    def test_connection_tracking(self) -> None:
        """Connection tracking manages authenticated users.

        Given: A WebSocket and user,
        When: Tracking connection lifecycle,
        Then: Correctly reports authentication state and user identity.
        """
        ws_auth_manager = get_ws_auth_manager()
        websocket = MagicMock(spec=WebSocket)
        user = AuthPrincipal(
            username="testuser",
            role=UserRole.VIEWER,
            is_active=True,
        )
        assert not ws_auth_manager.is_authenticated(websocket)
        assert ws_auth_manager.get_authenticated_user(websocket) is None
        ws_auth_manager.authenticated_connections[websocket] = user
        assert ws_auth_manager.is_authenticated(websocket)
        assert ws_auth_manager.get_authenticated_user(websocket) == user
        ws_auth_manager.disconnect(websocket)
        assert not ws_auth_manager.is_authenticated(websocket)

    def test_connection_stats(self) -> None:
        """Connection stats returns role breakdown.

        Given: Multiple authenticated connections,
        When: Getting connection stats,
        Then: Returns total count and role breakdown.
        """
        ws_auth_manager = get_ws_auth_manager()
        ws_auth_manager.authenticated_connections.clear()
        ws1 = MagicMock(spec=WebSocket)
        ws2 = MagicMock(spec=WebSocket)
        ws3 = MagicMock(spec=WebSocket)
        user1 = AuthPrincipal(username="user1", role=UserRole.VIEWER, is_active=True)
        user2 = AuthPrincipal(username="user2", role=UserRole.OPERATOR, is_active=True)
        user3 = AuthPrincipal(username="user3", role=UserRole.ADMIN, is_active=True)
        ws_auth_manager.authenticated_connections[ws1] = user1
        ws_auth_manager.authenticated_connections[ws2] = user2
        ws_auth_manager.authenticated_connections[ws3] = user3
        stats = ws_auth_manager.get_connection_stats()
        assert isinstance(stats, AuthConnectionStats)
        assert stats.total_authenticated == 3
        assert stats.role_breakdown["viewer"] == 1
        assert stats.role_breakdown["operator"] == 1
        assert stats.role_breakdown["admin"] == 1


class TestSecureWebSocketUtilities:
    """Tests for WebSocket utility functions."""

    def test_topic_filtering_for_roles(self) -> None:
        """Topic filtering varies by role.

        Given: Different user roles,
        When: Getting allowed topics,
        Then: Returns appropriate topic lists per role.
        """
        viewer_topics = get_allowed_topics_for_role(UserRole.VIEWER)
        assert "market." in viewer_topics
        assert "system.heartbeats." in viewer_topics
        operator_topics = get_allowed_topics_for_role(UserRole.OPERATOR)
        assert "signals" in operator_topics or any(t.startswith("signals") for t in operator_topics)
        admin_topics = get_allowed_topics_for_role(UserRole.ADMIN)
        assert "signals" in admin_topics or any(t.startswith("signals") for t in admin_topics)
        assert "system.heartbeats." in admin_topics


class TestUserManagementCoverage:
    """Coverage tests for user management functionality."""

    def test_user_role_enum_values(self) -> None:
        """UserRole enum has correct string values.

        Given: UserRole enum,
        When: Accessing value property,
        Then: Returns lowercase role names.
        """
        assert UserRole.ADMIN.value == "admin"
        assert UserRole.OPERATOR.value == "operator"
        assert UserRole.VIEWER.value == "viewer"

    def test_role_permissions_mapping(self) -> None:
        """Role permissions mapping is complete.

        Given: ROLE_PERMISSIONS mapping,
        When: Checking permissions per role,
        Then: Each role has appropriate permissions.
        """
        assert UserRole.ADMIN in ROLE_PERMISSIONS
        assert UserRole.OPERATOR in ROLE_PERMISSIONS
        assert UserRole.VIEWER in ROLE_PERMISSIONS
        admin_perms = ROLE_PERMISSIONS[UserRole.ADMIN]
        assert Permission.MANAGE_USERS in admin_perms
        assert Permission.READ_MARKET_DATA in admin_perms
        assert Permission.CREATE_ORDERS in admin_perms
        operator_perms = ROLE_PERMISSIONS[UserRole.OPERATOR]
        assert Permission.CREATE_ORDERS in operator_perms
        assert Permission.READ_MARKET_DATA in operator_perms
        assert Permission.MANAGE_USERS not in operator_perms
        viewer_perms = ROLE_PERMISSIONS[UserRole.VIEWER]
        assert Permission.READ_MARKET_DATA in viewer_perms
        assert Permission.CREATE_ORDERS not in viewer_perms

    def test_user_role_comparison(self) -> None:
        """UserRole enum supports equality comparison.

        Given: UserRole enum values,
        When: Comparing with ==,
        Then: Same values are equal.
        """
        parsed_role = UserRole("admin")
        assert parsed_role == UserRole.ADMIN

    def test_user_role_string_representation(self) -> None:
        """UserRole enum has proper string representation.

        Given: UserRole enum values,
        When: Converting to string,
        Then: Returns lowercase value (StrEnum behavior).
        """
        assert str(UserRole.ADMIN) == "admin"
        assert str(UserRole.OPERATOR) == "operator"
        assert str(UserRole.VIEWER) == "viewer"

    def test_permission_inheritance(self) -> None:
        """Permissions are inherited hierarchically.

        Given: Role permissions,
        When: Comparing permission sets,
        Then: Lower roles are subsets of higher roles.
        """
        admin_perms = ROLE_PERMISSIONS[UserRole.ADMIN]
        operator_perms = ROLE_PERMISSIONS[UserRole.OPERATOR]
        viewer_perms = ROLE_PERMISSIONS[UserRole.VIEWER]
        assert operator_perms.issubset(admin_perms)
        assert viewer_perms.issubset(operator_perms)

    def test_user_service_import(self) -> None:
        """UserService is singleton.

        Given: Multiple calls to get_user_service,
        When: Comparing instances,
        Then: Same instance returned.
        """
        service = get_user_service()
        assert service is not None
        service2 = get_user_service()
        assert service is service2

    def test_auth_models_import(self) -> None:
        """Auth models can be instantiated.

        Given: CreateUserRequest model,
        When: Creating instance,
        Then: Fields populated correctly.
        """
        create_req = CreateUserRequest(
            session_id="test-sid",
            sequence_id=1,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            payload=CreateUserBody(
                username="testuser",
                password="password123",
                role=UserRole.VIEWER,
            ),
        )
        assert create_req.payload.username == "testuser"
        assert create_req.payload.role == UserRole.VIEWER

    def test_user_model_fields(self) -> None:
        """UserProfile model has all required fields.

        Given: UserProfile instantiation,
        When: Accessing fields,
        Then: All fields accessible and correct.
        """
        user = UserProfile(
            session_id="test-sid",
            sequence_id=1,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            username="testuser",
            email="test@example.com",
            role=UserRole.ADMIN,
            is_active=True,
            created_at=datetime.now(UTC),
        )
        assert user.username == "testuser"
        assert user.username == "testuser"
        assert user.email == "test@example.com"
        assert user.role == UserRole.ADMIN
        assert user.is_active is True

    def test_permission_enum_values(self) -> None:
        """Permission enum has correct string values.

        Given: Permission enum,
        When: Accessing value property,
        Then: Returns colon-separated permission strings.
        """
        assert Permission.READ_MARKET_DATA.value == "read:market_data"
        assert Permission.CREATE_ORDERS.value == "create:orders"
        assert Permission.MANAGE_USERS.value == "manage:users"
        assert Permission.READ_STRATEGIES.value == "read:strategies"

    def test_role_conversion_logic(self) -> None:
        """UserRole converts between string and enum.

        Given: Role as string or enum,
        When: Converting between formats,
        Then: Conversion is bidirectional.
        """
        role_str = "admin"
        role_enum = UserRole(role_str)
        assert role_enum == UserRole.ADMIN
        role_enum = UserRole.OPERATOR
        role_str = role_enum.value
        assert role_str == "operator"

    def test_password_validation_helpers(self) -> None:
        """Password validation requires length and digit.

        Given: Various password strings,
        When: Validating strength,
        Then: Only valid passwords pass.
        """

        def validate_password_strength(password: str) -> bool:
            return len(password) >= 8 and any(c.isdigit() for c in password)

        assert validate_password_strength("password123")
        assert not validate_password_strength("weak")
        assert not validate_password_strength("nodigits")

    def test_error_handling_scenarios(self) -> None:
        """Invalid role string raises ValueError.

        Given: Invalid role string,
        When: Creating UserRole,
        Then: Raises ValueError.
        """
        with pytest.raises(ValueError):
            UserRole("invalid_role")

    def test_token_data_model(self) -> None:
        """TokenClaims model holds all JWT fields.

        Given: TokenClaims instantiation,
        When: Accessing fields,
        Then: All fields accessible and correct.
        """
        token_data = TokenClaims(
            sub="user123",
            username="testuser",
            role=UserRole.ADMIN,
            permissions=["read:market_data", "create:orders"],
            exp=1234567890,
            iat=1234567800,
            jti="token_id_123",
            sid="session-coverage",
        )
        assert token_data.sub == "user123"
        assert token_data.username == "testuser"
        assert token_data.role == UserRole.ADMIN
        assert len(token_data.permissions) == 2

    def test_login_request_model(self) -> None:
        """LoginRequest model holds credentials.

        Given: LoginRequest instantiation,
        When: Accessing fields,
        Then: All fields accessible and correct.
        """
        login_req = LoginRequest(
            session_id="test-sid",
            sequence_id=1,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            payload=LoginBody(
                username="testuser",
                password="password123",
                remember_me=True,
            ),
        )
        assert login_req.payload.username == "testuser"
        assert login_req.payload.password == "password123"
        assert login_req.payload.remember_me is True

    def test_websocket_auth_models(self) -> None:
        """WebSocket auth models hold auth data.

        Given: Auth message and response models,
        When: Creating instances,
        Then: Fields populated correctly with correct types.
        """
        auth_msg = WebSocketAuthMessage(
            session_id="test-sid",
            sequence_id=1,
            public_id="test-pid",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            token="test_token",
        )
        assert auth_msg.type == "auth"
        assert auth_msg.token == "test_token"
        auth_resp = WebSocketAuthResponse(
            session_id="test-sid",
            sequence_id=1,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            success=True,
            user_id="user123",
            role=UserRole.ADMIN,
        )
        assert auth_resp.type == "auth_response"
        assert auth_resp.success is True
        assert auth_resp.user_id == "user123"
        assert auth_resp.role == UserRole.ADMIN
