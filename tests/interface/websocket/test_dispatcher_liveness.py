"""Tests for the ping-path delegate-liveness hook in the WS dispatcher.

Covers the dispatcher side of plan P1's GAP-2 fix: the ping branch of
the dispatch table routes through ``_handle_ping_with_liveness`` which
answers the pong first, then hands the principal to
:meth:`WebSocketAuthManager.on_client_ping` so a connected AI delegate
keeps refreshing ``ai_delegates.last_seen_at`` between connect and
disconnect.
"""

import json
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from fastapi import WebSocket
from fastapi import WebSocketDisconnect
from starlette.websockets import WebSocketDisconnected

from snapper.api.auth.services.ws_token_service import WsTokenService
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.auth.websocket_auth import WebSocketAuthManager
from snapper.interface.websocket.connection_manager import WebSocketConnectionManager
from snapper.interface.websocket.dispatcher import _handle_ping_with_liveness
from snapper.interface.websocket.dispatcher import dispatch_messages
from snapper.messaging.infrastructure.publisher import SequenceTracker


class RecordingWebSocket:
    """Fake WebSocket returning queued messages and recording sends."""

    def __init__(self, messages: list[str] | None = None) -> None:
        """Initialize the instance."""
        self._messages = messages or []
        self.sent: list[str] = []

    async def receive_text(self) -> str:
        """Return next queued message or raise disconnect."""
        if not self._messages:
            raise WebSocketDisconnect()
        return self._messages.pop(0)

    async def send_text(self, data: str) -> None:
        """Record sent message."""
        self.sent.append(data)


class StubConnectionManager:
    """Connection manager stub with a live tracker."""

    def __init__(self) -> None:
        """Initialize the instance."""
        self.active_connections: list[Any] = [object()]
        self._tracker = SequenceTracker()

    @property
    def tracker(self) -> SequenceTracker:
        """Provide sequence tracker for provenance stamping."""
        return self._tracker


def _delegate_principal() -> AuthPrincipal:
    """Build an AI_DELEGATE principal carrying ``delegate_public_id``."""
    return AuthPrincipal(
        username="delegate-x",
        role=UserRole.AI_DELEGATE,
        user_public_id="user-1",
        operator_public_ids=["op-1"],
        delegate_public_id="del-1",
    )


def _ping_payload() -> str:
    """Build a valid client ping frame."""
    return json.dumps(
        {
            "type": "ping",
            "session_id": "",
            "sequence_id": 0,
            "public_id": "test",
            "timestamp": "2026-07-03T00:00:00Z",
        }
    )


@pytest.mark.asyncio
async def test_dispatch_stops_when_the_principal_is_gone() -> None:
    """Verify the loop ends fail-closed once the registry no longer holds a principal.

    Given: A connection whose auth-manager entry has been removed, with a ping
        frame still queued,
    When: dispatch_messages receives that frame,
    Then: The frame is NOT dispatched and the loop ends.

    The dispatcher deliberately takes no principal argument, so a resolution of
    None is the only signal that authority is gone. Continuing would mean
    serving the message under whatever authority the previous message carried,
    which is the exact defect the per-message resolution exists to prevent.
    """
    websocket = RecordingWebSocket(messages=[_ping_payload()])
    manager = StubConnectionManager()
    ws_auth_manager = MagicMock(
        on_client_ping=AsyncMock(),
        get_authenticated_user=MagicMock(return_value=None),
    )
    await dispatch_messages(
        cast(WebSocket, websocket),
        cast(WebSocketConnectionManager, manager),
        cast(WebSocketAuthManager, ws_auth_manager),
        cast(WsTokenService, MagicMock()),
    )
    assert websocket.sent == []
    ws_auth_manager.on_client_ping.assert_not_awaited()


@pytest.mark.asyncio
async def test_ping_wrapper_answers_pong_then_bumps_liveness() -> None:
    """Verify pong is sent before the liveness hook runs.

    Given: A delegate principal and a recording auth manager,
    When: _handle_ping_with_liveness runs,
    Then: The pong frame is already sent when on_client_ping is awaited.
    """
    websocket = RecordingWebSocket()
    manager = StubConnectionManager()
    user = _delegate_principal()
    order: list[str] = []

    async def record_ping(principal: AuthPrincipal) -> None:
        order.append(f"bump:{len(websocket.sent)}")
        assert principal is user

    ws_auth_manager = MagicMock(on_client_ping=AsyncMock(side_effect=record_ping))
    await _handle_ping_with_liveness(
        cast(WebSocket, websocket),
        cast(WebSocketConnectionManager, manager),
        user,
        cast(WebSocketAuthManager, ws_auth_manager),
    )
    assert len(websocket.sent) == 1
    assert json.loads(websocket.sent[0])["type"] == "pong"
    assert order == ["bump:1"]


@pytest.mark.asyncio
async def test_dispatch_ping_routes_through_liveness_hook() -> None:
    """Verify a ping dispatched through the message loop bumps liveness.

    Given: A queued ping frame and a recording auth manager,
    When: dispatch_messages processes the frame,
    Then: A pong is sent and on_client_ping receives the principal.
    """
    websocket = RecordingWebSocket(messages=[_ping_payload()])
    manager = StubConnectionManager()
    user = _delegate_principal()
    ws_auth_manager = MagicMock(
        on_client_ping=AsyncMock(),
        get_authenticated_user=MagicMock(return_value=user),
    )
    await dispatch_messages(
        cast(WebSocket, websocket),
        cast(WebSocketConnectionManager, manager),
        cast(WebSocketAuthManager, ws_auth_manager),
        cast(WsTokenService, MagicMock()),
    )
    assert len(websocket.sent) == 1
    assert json.loads(websocket.sent[0])["type"] == "pong"
    ws_auth_manager.on_client_ping.assert_awaited_once_with(user)


class ClosedOnSendWebSocket(RecordingWebSocket):
    """Fake WebSocket whose client closed before the server could send."""

    def __init__(self, messages: list[str]) -> None:
        """Initialize the instance with queued client frames."""
        super().__init__(messages=messages)
        self.send_attempts = 0

    async def send_text(self, data: str) -> None:
        """Raise Starlette's send-after-close error, as a closed socket does."""
        self.send_attempts += 1
        raise WebSocketDisconnected()


@pytest.mark.asyncio
async def test_send_after_client_close_is_a_quiet_disconnect() -> None:
    """Verify a client closing mid-ping ends the loop without an ERROR or a reply.

    Given: A delegate whose client closed while a ping was in flight, so the
        pong send raises Starlette's ``WebSocketDisconnected``,
    When: dispatch_messages handles the ping,
    Then: The loop ends at INFO, nothing is logged at ERROR, and no error
        frame is sent to the closed socket.

    Regression for #525: the send-side exception fell into the generic
    handler, which logged ``WebSocket error`` and then tried to send an error
    reply to the same closed socket, raising a second time.
    """
    websocket = ClosedOnSendWebSocket(messages=[_ping_payload()])
    manager = StubConnectionManager()
    ws_auth_manager = MagicMock(
        on_client_ping=AsyncMock(),
        get_authenticated_user=MagicMock(return_value=_delegate_principal()),
    )
    with patch("snapper.interface.websocket.dispatcher.logger") as mock_logger:
        await dispatch_messages(
            cast(WebSocket, websocket),
            cast(WebSocketConnectionManager, manager),
            cast(WebSocketAuthManager, ws_auth_manager),
            cast(WsTokenService, MagicMock()),
        )
    assert websocket.send_attempts == 1
    mock_logger.exception.assert_not_called()
    mock_logger.info.assert_called_once_with("WebSocket disconnected for user delegate-x")


@pytest.mark.asyncio
async def test_error_frame_to_a_closed_client_still_records_the_control_row() -> None:
    """Verify a genuine error is still recorded when its error frame cannot be sent.

    Given: A message whose handling raises a real server error, and a client
        that closed before the error frame could be sent,
    When: dispatch_messages handles it,
    Then: The error is logged once at ERROR, the failed error-frame send is
        logged at INFO instead of raising, and the control row is recorded.
    """
    websocket = ClosedOnSendWebSocket(messages=[_ping_payload()])
    manager = StubConnectionManager()
    ws_auth_manager = MagicMock(
        get_authenticated_user=MagicMock(side_effect=RuntimeError("registry broken")),
    )
    with (
        patch("snapper.interface.websocket.dispatcher.logger") as mock_logger,
        patch(
            "snapper.interface.websocket.dispatcher._record_ws_control", AsyncMock()
        ) as mock_record,
    ):
        await dispatch_messages(
            cast(WebSocket, websocket),
            cast(WebSocketConnectionManager, manager),
            cast(WebSocketAuthManager, ws_auth_manager),
            cast(WsTokenService, MagicMock()),
        )
    assert websocket.send_attempts == 1
    mock_logger.exception.assert_called_once()
    mock_logger.info.assert_called_once()
    mock_record.assert_awaited_once()
