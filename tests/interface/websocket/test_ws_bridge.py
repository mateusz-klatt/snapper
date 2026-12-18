"""Tests for ZMQ-WebSocket bridge service."""

import asyncio
import contextlib
import json
import time
from collections.abc import Coroutine
from collections.abc import Generator
from datetime import UTC
from datetime import datetime
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import PropertyMock
from unittest.mock import call
from unittest.mock import patch

import pytest
import zmq
import zmq.asyncio
from fastapi import WebSocket
from starlette.websockets import WebSocketDisconnected

from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.config.app import AppSettings
from snapper.core.types import ExecutionModeEnum
from snapper.interface.websocket.bridge import MAX_PENDING_MESSAGES_MARKET
from snapper.interface.websocket.bridge import MAX_PENDING_MESSAGES_TRADE
from snapper.interface.websocket.bridge import ZmqWebSocketBridgeService
from snapper.interface.websocket.models import ConnectionStats
from snapper.interface.websocket.models import TopicConfigurationModel
from snapper.interface.websocket.models import TopicMetricsModel
from snapper.interface.websocket.models import TopicMetricSnapshot
from snapper.interface.websocket.models import TopicSubscriptionModel
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import AccountStateChangedEventData
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import SignalData


def _account_state_frame(
    wallet_public_id: str,
    *,
    kind: str = "snapshot",
    sequence_id: int = 1,
) -> str:
    """Build one complete typed account invalidation wire frame."""
    topic = f"portfolio.accounts.{wallet_public_id}"
    event = AccountStateChangedEventData.model_validate(
        {
            "type": "account_state_changed_event",
            "sequence_id": sequence_id,
            "public_id": f"account-event-{sequence_id}",
            "timestamp": datetime(2026, 7, 16, 9, 0, tzinfo=UTC),
            "session_id": "account-session-1",
            "wallet_public_id": wallet_public_id,
            "exchange": "kraken",
            "mode": "live",
            "kind": kind,
        }
    )
    return event.publish_to(topic).decode("utf-8")


@pytest.fixture
def bridge() -> ZmqWebSocketBridgeService:
    """Provide ZmqWebSocketBridgeService with mock settings."""
    mock_settings = MagicMock()
    mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
    mock_settings.db_url = ""
    mock_cm = MagicMock()
    type(mock_cm).tracker = PropertyMock(return_value=SequenceTracker())
    with patch("snapper.interface.websocket.bridge.get_settings", return_value=mock_settings):
        instance = ZmqWebSocketBridgeService(mock_cm)
    instance.context = MagicMock()
    instance.available_topics = {
        "market.": TopicConfigurationModel(
            endpoint="tcp://127.0.0.1:5555",
            pattern="market.",
            throttle_ms=100,
        ),
        "orders": TopicConfigurationModel(
            endpoint="tcp://127.0.0.1:5556",
            pattern="orders",
            throttle_ms=100,
        ),
    }
    return instance


@pytest.mark.asyncio
async def test_unsubscribe_updates_metrics_and_stops(bridge: ZmqWebSocketBridgeService) -> None:
    """Unsubscribe updates metrics and stops ZMQ subscription.

    Given: A client subscribed to a topic,
    When: The client unsubscribes from the topic,
    Then: Metrics are updated and ZMQ subscription is stopped.
    """
    websocket = MagicMock()
    with patch.object(bridge, "_start_zmq_subscription", new_callable=AsyncMock):
        await bridge.subscribe_client(websocket, ["market."])
    bridge.topic_metrics["market."].active_subscribers = len(bridge.topic_subscriptions["market."])
    with patch.object(bridge, "_stop_zmq_subscription", new_callable=AsyncMock) as stop_mock:
        await bridge.unsubscribe_client(websocket, ["market."])
    stop_mock.assert_awaited_once_with("market.")
    assert "market." not in bridge.topic_subscriptions


@pytest.mark.asyncio
async def test_unsubscribe_skips_metrics_when_missing(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Unsubscribe skips metrics update when metrics are missing.

    Given: A client subscribed to a topic without metrics tracking,
    When: The client unsubscribes from the topic,
    Then: Unsubscribe completes without error and subscription is cleaned up.
    """
    topic = "market."
    websocket = MagicMock()
    bridge.client_subscriptions[websocket] = {topic}
    bridge.topic_subscriptions[topic] = {websocket: TopicSubscriptionModel(websocket=websocket)}
    with patch.object(bridge, "_stop_zmq_subscription", new_callable=AsyncMock) as stop_mock:
        await bridge.unsubscribe_client(websocket, [topic])
    stop_mock.assert_awaited_once_with(topic)
    assert topic not in bridge.topic_metrics
    assert topic not in bridge.topic_subscriptions
    assert websocket not in bridge.client_subscriptions


@pytest.mark.asyncio
async def test_stop_zmq_subscription_self_task(bridge: ZmqWebSocketBridgeService) -> None:
    """Stop ZMQ subscription handles self-cancellation.

    Given: A running subscriber task for a topic,
    When: The task attempts to stop itself,
    Then: The task is cancelled and removed from tracking.
    """
    topic = "orders"
    running_task = asyncio.create_task(asyncio.sleep(0.1))
    bridge.subscriber_tasks[topic] = running_task
    bridge.zmq_subscribers[topic] = MagicMock()
    with patch("asyncio.current_task", return_value=running_task):
        await bridge._stop_zmq_subscription(topic)
    assert topic not in bridge.subscriber_tasks
    with contextlib.suppress(asyncio.CancelledError):
        await running_task
    assert running_task.cancelled()


@pytest.mark.asyncio
async def test_subscription_loop_invalid_format_continues(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Subscription loop continues after receiving invalid message format.

    Given: A ZMQ subscription loop receiving messages,
    When: An invalid message format is received,
    Then: The loop continues without incrementing received count.
    """
    topic = "market."
    bridge.topic_metrics[topic] = TopicMetricsModel()
    fake_socket = MagicMock()
    fake_socket.recv_multipart = AsyncMock(
        side_effect=[
            [topic.encode()],
            asyncio.CancelledError(),
        ]
    )
    with pytest.raises(asyncio.CancelledError):
        await bridge._zmq_subscription_loop(topic, fake_socket)
    assert bridge.topic_metrics[topic].received_count == 0


@pytest.mark.asyncio
async def test_subscription_loop_fatal_error_path(bridge: ZmqWebSocketBridgeService) -> None:
    """Subscription loop logs fatal error when sleep fails.

    Given: A ZMQ subscription loop encountering an error,
    When: Error recovery sleep also fails,
    Then: The fatal error is logged.
    """
    topic = "market."
    fake_socket = MagicMock()
    fake_socket.recv_multipart = AsyncMock(side_effect=zmq.ZMQError(zmq.EAGAIN))
    with (
        patch(
            "snapper.interface.websocket.bridge.asyncio.sleep",
            AsyncMock(side_effect=RuntimeError("sleep fail")),
        ),
        patch("snapper.interface.websocket.bridge.logger") as mock_logger,
    ):
        await bridge._zmq_subscription_loop(topic, fake_socket)
    mock_logger.exception.assert_any_call(
        f"Fatal error in subscription loop for {topic}: sleep fail"
    )


def _make_candle_json() -> str:
    return json.dumps(
        {
            "type": "candle",
            "instrument": "BTCUSD",
            "exchange": "kraken",
            "timestamp": datetime.now(tz=UTC).isoformat(),
            "open": 1.0,
            "high": 2.0,
            "low": 0.5,
            "close": 1.5,
            "volume": 10.0,
            "timeframe": "1m",
        }
    )


def _make_order_json() -> str:
    return json.dumps(
        {
            "type": "order_request",
            "public_id": "1",
            "instrument": "BTCUSD",
            "exchange": "kraken",
            "side": "buy",
            "size": 1.0,
            "price": 10.0,
            "status": "filled",
            "created_at": datetime.now(tz=UTC).isoformat(),
            "order_type": "limit",
        }
    )


@pytest.mark.asyncio
async def test_forward_to_clients_trade_backpressure(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Forward to clients disconnects on trade backpressure.

    Given: A trade topic subscription with max pending messages,
    When: Another message is forwarded,
    Then: The client is disconnected and message is dropped.
    """
    topic = "orders.commands."
    subscription = TopicSubscriptionModel(
        websocket=AsyncMock(),
        throttle_ms=0,
        last_sent=0.0,
        client_id="trade",
        pending_count=MAX_PENDING_MESSAGES_TRADE,
    )
    bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
    bridge.topic_metrics[topic] = TopicMetricsModel()
    with patch.object(bridge, "disconnect_client", new_callable=AsyncMock) as disconnect_mock:
        await bridge._forward_to_clients(topic, topic, _make_order_json())
    disconnect_mock.assert_awaited_once()
    assert bridge.topic_metrics[topic].dropped_count == 1
    assert subscription.pending_count == MAX_PENDING_MESSAGES_TRADE


@pytest.mark.asyncio
async def test_forward_to_clients_trade_backpressure_without_metrics(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Forward to clients handles backpressure without metrics.

    Given: A trade topic subscription with max pending but no metrics,
    When: Another message is forwarded,
    Then: The client is disconnected without metrics update.
    """
    topic = "orders.commands."
    subscription = TopicSubscriptionModel(
        websocket=AsyncMock(),
        throttle_ms=0,
        last_sent=0.0,
        client_id="trade-nometrics",
        pending_count=MAX_PENDING_MESSAGES_TRADE,
    )
    bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
    with patch.object(bridge, "disconnect_client", new_callable=AsyncMock) as disconnect_mock:
        await bridge._forward_to_clients(topic, topic, _make_order_json())
    disconnect_mock.assert_awaited_once()
    cast(AsyncMock, subscription.websocket.send_text).assert_not_awaited()
    assert topic not in bridge.topic_metrics


@pytest.mark.asyncio
async def test_forward_to_clients_market_backpressure(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Forward to clients drops market messages on backpressure.

    Given: A market topic subscription with max pending messages,
    When: Another message is forwarded,
    Then: The message is dropped and dropped count is incremented.
    """
    topic = "market."
    websocket = AsyncMock()
    subscription = TopicSubscriptionModel(
        websocket=websocket,
        throttle_ms=0,
        last_sent=0.0,
        client_id="market",
        pending_count=MAX_PENDING_MESSAGES_MARKET,
    )
    bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
    bridge.topic_metrics[topic] = TopicMetricsModel()
    await bridge._forward_to_clients(topic, topic, _make_candle_json())
    assert bridge.topic_metrics[topic].dropped_count == 1
    send_mock = cast(AsyncMock, subscription.websocket.send_text)
    send_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_forward_to_clients_timeout_disconnects(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Forward to clients disconnects on timeout.

    Given: A subscription with a slow websocket,
    When: Send times out,
    Then: The client is disconnected and timeout count is incremented.
    """
    topic = "market."
    websocket = AsyncMock()
    websocket.send_text.side_effect = TimeoutError()
    subscription = TopicSubscriptionModel(
        websocket=websocket,
        throttle_ms=0,
        last_sent=0.0,
        client_id="slow",
    )
    bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
    bridge.topic_metrics[topic] = TopicMetricsModel()
    with patch.object(bridge, "disconnect_client", new_callable=AsyncMock) as disconnect_mock:
        await bridge._forward_to_clients(topic, topic, _make_candle_json())
    disconnect_mock.assert_awaited_once_with(websocket)
    assert bridge.topic_metrics[topic].timeout_count == 1
    assert subscription.pending_count == 0


@pytest.mark.asyncio
async def test_forward_to_clients_timeout_without_metrics(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Forward to clients handles timeout without metrics.

    Given: A subscription without metrics tracking,
    When: Send times out,
    Then: The client is disconnected without metrics error.
    """
    topic = "market."
    websocket = AsyncMock()
    websocket.send_text.side_effect = TimeoutError()
    subscription = TopicSubscriptionModel(
        websocket=websocket,
        throttle_ms=0,
        last_sent=0.0,
        client_id="slow-nometrics",
    )
    bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
    with patch.object(bridge, "disconnect_client", new_callable=AsyncMock) as disconnect_mock:
        await bridge._forward_to_clients(topic, topic, _make_candle_json())
    disconnect_mock.assert_awaited_once_with(websocket)
    assert topic not in bridge.topic_metrics
    assert subscription.pending_count == 0


@pytest.mark.asyncio
async def test_forward_to_clients_throttled_increments_metrics(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Forward to clients increments throttled count.

    Given: A subscription with active throttling,
    When: A message is forwarded within throttle window,
    Then: The message is throttled and count is incremented.
    """
    topic = "market."
    websocket = AsyncMock()
    now = 123.0
    subscription = TopicSubscriptionModel(
        websocket=websocket,
        throttle_ms=200,
        last_sent=now,
        client_id="throttled",
    )
    bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
    bridge.topic_metrics[topic] = TopicMetricsModel()
    with patch("snapper.interface.websocket.bridge.time.time", return_value=now):
        await bridge._forward_to_clients(topic, f"{topic}BTCUSD", _make_candle_json())
    assert bridge.topic_metrics[topic].throttled_count == 1
    send_mock = cast(AsyncMock, subscription.websocket.send_text)
    send_mock.assert_not_awaited()


@pytest.mark.asyncio
async def test_forward_to_clients_throttled_without_metrics(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Forward to clients handles throttling without metrics.

    Given: A subscription with throttling but no metrics,
    When: A message is forwarded within throttle window,
    Then: The message is not sent.
    """
    topic = "market."
    websocket = AsyncMock()
    now = 123.0
    subscription = TopicSubscriptionModel(
        websocket=websocket,
        throttle_ms=200,
        last_sent=now,
        client_id="throttled-nometrics",
    )
    bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
    with patch("snapper.interface.websocket.bridge.time.time", return_value=now):
        await bridge._forward_to_clients(topic, f"{topic}BTCUSD", _make_candle_json())
    websocket.send_text.assert_not_awaited()


@pytest.mark.asyncio
async def test_forward_to_clients_trade_sends_when_no_backpressure(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Forward to clients sends trade messages when no backpressure.

    Given: A trade topic subscription with no pending messages,
    When: A message is forwarded,
    Then: The message is sent and forwarded count is incremented.
    """
    topic = "orders"
    websocket = AsyncMock()
    subscription = TopicSubscriptionModel(
        websocket=websocket,
        throttle_ms=0,
        last_sent=0.0,
        client_id="trade-ok",
        pending_count=0,
    )
    bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
    bridge.topic_metrics[topic] = TopicMetricsModel()
    await bridge._forward_to_clients(topic, topic, _make_order_json())
    websocket.send_text.assert_awaited_once()
    assert bridge.topic_metrics[topic].forwarded_count == 1


@pytest.mark.asyncio
async def test_start_zmq_subscriber_unknown_topic(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Start ZMQ subscriber does nothing for unknown topic.

    Given: An empty available_topics registry,
    When: Starting a subscriber for an unknown topic,
    Then: No socket or task is created.
    """
    bridge.available_topics = {}
    bridge.context = MagicMock()
    await bridge.start_zmq_subscriber("missing")
    assert "missing" not in bridge.zmq_subscribers
    assert "missing" not in bridge.subscriber_tasks


@pytest.mark.asyncio
async def test_start_zmq_subscriber_without_context_is_fail_closed(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Start ZMQ subscriber fails closed before bridge startup.

    Given: A configured topic but no initialized ZMQ context,
    When: Starting a subscriber,
    Then: The failure is logged and no socket or task is tracked.
    """
    topic = "market."
    bridge.context = None
    with patch("snapper.interface.websocket.bridge.logger") as mock_logger:
        await bridge.start_zmq_subscriber(topic)
    assert topic not in bridge.zmq_subscribers
    assert topic not in bridge.subscriber_tasks
    mock_logger.exception.assert_called_once_with(
        f"Failed to start ZMQ subscriber for {topic}: ZMQ context must be initialized in start()"
    )


@pytest.mark.asyncio
async def test_start_zmq_subscription_missing_pattern(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Start ZMQ subscription handles missing pattern.

    Given: Available topics not containing requested topic,
    When: Starting a subscription for unknown topic,
    Then: No subscriber is created.
    """
    bridge.available_topics = {"market.": bridge.available_topics["market."]}
    bridge.context = MagicMock()
    await bridge._start_zmq_subscription("strategy.signals")
    assert "strategy.signals" not in bridge.zmq_subscribers
    assert "strategy.signals" not in bridge.subscriber_tasks


@pytest.mark.asyncio
async def test_start_zmq_subscription_already_active(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Start ZMQ subscription skips when already active.

    Given: An active subscriber task for a topic,
    When: Starting a subscription for the same topic,
    Then: The existing task is preserved.
    """
    topic = "market."
    bridge.context = MagicMock()
    running = asyncio.create_task(asyncio.sleep(0.01))
    bridge.subscriber_tasks[topic] = running
    try:
        await bridge._start_zmq_subscription(topic)
    finally:
        running.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await running
    assert bridge.subscriber_tasks.get(topic) is running
    assert topic not in bridge.zmq_subscribers


@pytest.mark.asyncio
async def test_start_zmq_subscriber_success_creates_task(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Start ZMQ subscriber creates socket and task.

    Given: A configured topic with endpoint,
    When: Starting a subscriber for the topic,
    Then: A socket is created and task is started.
    """
    topic = "market."
    mock_socket = MagicMock()
    mock_context = cast(MagicMock, bridge.context)
    mock_context.socket.return_value = mock_socket
    tasks: list[asyncio.Task[None]] = []
    real_create_task = asyncio.create_task

    async def handler(*args: object, **kwargs: object) -> None:
        return None

    def create_task_stub(coro: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        task: asyncio.Task[None] = real_create_task(coro)
        tasks.append(task)
        return task

    with (
        patch.object(bridge, "_handle_zmq_messages", new=handler),
        patch(
            "snapper.interface.websocket.bridge.asyncio.create_task", side_effect=create_task_stub
        ),
    ):
        await bridge.start_zmq_subscriber(topic)
    await asyncio.gather(*tasks)
    mock_context.socket.assert_called_once()
    assert mock_socket.setsockopt.call_count == 2
    mock_socket.setsockopt.assert_any_call(zmq.RCVHWM, 20000)
    assert len(tasks) == 1
    assert topic in bridge.subscriber_tasks
    assert topic in bridge.zmq_subscribers


@pytest.mark.asyncio
async def test_forward_to_clients_send_error_disconnects(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Forward to clients disconnects on send error.

    Given: A subscription with a failing websocket,
    When: Send raises an exception,
    Then: The client is disconnected.
    """
    topic = "market."
    websocket = AsyncMock()
    websocket.send_text.side_effect = RuntimeError("boom")
    subscription = TopicSubscriptionModel(
        websocket=websocket,
        throttle_ms=0,
        last_sent=0.0,
        client_id="err",
    )
    bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
    bridge.topic_metrics[topic] = TopicMetricsModel()
    with patch.object(bridge, "disconnect_client", new_callable=AsyncMock) as disconnect_mock:
        await bridge._forward_to_clients(topic, topic, _make_candle_json())
    disconnect_mock.assert_awaited_once_with(websocket)


@pytest.mark.asyncio
async def test_unsubscribe_retains_topic_when_other_clients_present(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Unsubscribe retains topic when other clients are subscribed.

    Given: Multiple clients subscribed to the same topic,
    When: One client unsubscribes,
    Then: The topic subscription remains for other clients.
    """
    topic = "market."
    ws1 = MagicMock()
    ws2 = MagicMock()
    with patch.object(bridge, "_start_zmq_subscription", new_callable=AsyncMock):
        await bridge.subscribe_client(ws1, [topic])
        await bridge.subscribe_client(ws2, [topic])
    with patch.object(bridge, "_stop_zmq_subscription", new_callable=AsyncMock) as stop_mock:
        await bridge.unsubscribe_client(ws1, [topic])
    assert topic in bridge.topic_subscriptions
    stop_mock.assert_not_called()
    assert bridge.client_subscriptions[ws2] == {topic}


@pytest.mark.asyncio
async def test_forward_to_clients_throttled_skip(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Forward to clients skips throttled messages.

    Given: A subscription with active throttle window,
    When: A message is forwarded,
    Then: The message is skipped without sending.
    """
    topic = "market."
    websocket = AsyncMock()
    subscription = TopicSubscriptionModel(
        websocket=websocket,
        throttle_ms=500,
        last_sent=123.0,
        client_id="ws-throttle",
    )
    bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
    bridge.topic_metrics[topic] = TopicMetricsModel(active_subscribers=1)
    with patch("snapper.interface.websocket.bridge.time.time", return_value=123.0):
        await bridge._forward_to_clients(topic, topic, _make_candle_json())
    websocket.send_text.assert_not_awaited()
    assert bridge.topic_metrics[topic].active_subscribers == 1


@pytest.mark.asyncio
async def test_handle_zmq_messages_forwards_raw_json(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Handle ZMQ messages forwards raw JSON payload.

    Given: A ZMQ socket receiving messages,
    When: A valid JSON message is received,
    Then: The raw JSON is forwarded to websockets.
    """
    topic = "market."
    config = bridge.available_topics[topic]
    mock_socket = MagicMock()
    raw_json = '{"type":"candle","instrument":"BTCUSD","exchange":"kraken"}'
    mock_socket.recv_multipart = AsyncMock(
        side_effect=[
            [topic.encode(), raw_json.encode()],
            asyncio.CancelledError(),
        ]
    )
    process_calls: list[tuple[tuple[object, ...], dict[str, object]]] = []

    async def process_stub(*args: object, **kwargs: object) -> None:
        process_calls.append((args, kwargs))

    with (
        patch.object(bridge, "_process_zmq_message", new=process_stub),
        pytest.raises(asyncio.CancelledError),
    ):
        await bridge._handle_zmq_messages(topic, mock_socket, config)
    assert len(process_calls) == 1
    args = process_calls[0][0]
    assert args[0] == topic
    assert args[1] == [topic.encode(), raw_json.encode()]


@pytest.mark.asyncio
async def test_forward_to_clients_timeout_disconnects_inline(
    bridge: ZmqWebSocketBridgeService,
) -> None:
    """Forward to clients disconnects on timeout inline.

    Given: A subscription with a slow websocket,
    When: Send times out,
    Then: The client is disconnected and timeout metric is incremented.
    """
    topic = "market."
    websocket = AsyncMock()
    websocket.send_text.side_effect = TimeoutError()
    subscription = TopicSubscriptionModel(
        websocket=websocket,
        throttle_ms=0,
        last_sent=0.0,
        client_id="ws1",
    )
    bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
    bridge.topic_metrics[topic] = TopicMetricsModel(active_subscribers=1)
    with patch.object(bridge, "disconnect_client", new_callable=AsyncMock) as disconnect_mock:
        await bridge._forward_to_clients(topic, topic, _make_candle_json())
    disconnect_mock.assert_awaited_once_with(websocket)
    assert bridge.topic_metrics[topic].timeout_count == 1


class TestZMQBridgeRemainingCoverage:
    """Additional coverage tests for ZmqWebSocketBridgeService."""

    @pytest.fixture
    def connection_manager(self) -> MagicMock:
        """Provide mock connection manager."""
        mgr = MagicMock()
        type(mgr).tracker = PropertyMock(return_value=SequenceTracker())
        return mgr

    @pytest.fixture
    def bridge(self, connection_manager: MagicMock) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge instance."""
        return ZmqWebSocketBridgeService(connection_manager)

    @pytest.fixture
    def mock_websocket(self) -> MagicMock:
        """Provide mock WebSocket."""
        return MagicMock(spec=WebSocket)

    @pytest.mark.asyncio
    async def test_handle_zmq_messages_success(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: MagicMock
    ) -> None:
        """Verify ZMQ messages are handled and forwarded.

        Given: A bridge with ZMQ socket receiving messages,
        When: Handling ZMQ messages,
        Then: Messages are forwarded to websockets.
        """
        mock_socket = MagicMock(spec=zmq.asyncio.Socket)
        config = TopicConfigurationModel(
            endpoint="tcp://localhost:5555",
            pattern="test.topic",
            throttle_ms=100,
        )
        topic_bytes = b"test.topic"
        data_dict: dict[str, Any] = {
            "type": "candle",
            "instrument": "EUR-USD",
            "exchange": "kraken",
            "open": 1.1000,
            "high": 1.2,
            "low": 1.0,
            "close": 1.15,
            "volume": 100.0,
            "timestamp": "2024-01-01T00:00:00+00:00",
        }
        data_str = json.dumps(data_dict)
        data_bytes = data_str.encode()
        with patch.object(bridge, "_process_zmq_message", new_callable=AsyncMock) as mock_process:
            call_count = 0

            async def mock_recv_side_effect() -> list[bytes]:
                nonlocal call_count
                call_count += 1
                if call_count == 1:
                    return [topic_bytes, data_bytes]
                else:
                    raise asyncio.CancelledError()

            mock_socket.recv_multipart = AsyncMock(side_effect=mock_recv_side_effect)
            handle_messages = bridge._handle_zmq_messages
            with contextlib.suppress(asyncio.CancelledError):
                await handle_messages("test.topic", mock_socket, config)
            mock_process.assert_called_once()
            args = mock_process.call_args[0]
            assert args[0] == "test.topic"
            assert args[1] == [topic_bytes, data_bytes]

    @pytest.mark.asyncio
    async def test_handle_zmq_messages_general_exception(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify socket exceptions are handled gracefully.

        Given: A ZMQ socket that raises exception,
        When: Handling messages,
        Then: Exception is caught and method returns.
        """
        mock_socket = MagicMock(spec=zmq.asyncio.Socket)
        config = TopicConfigurationModel(
            endpoint="tcp://localhost:5555",
            pattern="test.topic",
            throttle_ms=100,
        )
        mock_socket.recv_multipart = AsyncMock(side_effect=Exception("Socket error"))
        handle_messages = bridge._handle_zmq_messages
        await handle_messages("test.topic", mock_socket, config)

    @pytest.mark.asyncio
    async def test_forward_to_clients_no_subscriptions(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify forwarding handles missing subscriptions.

        Given: A bridge with no topic subscriptions,
        When: Forwarding a message,
        Then: Method returns without error.
        """
        test_data_str = '{"type": "test", "data": "value"}'
        await bridge._forward_to_clients("nonexistent", "test.topic", test_data_str)

    @pytest.mark.asyncio
    async def test_forward_to_clients_with_throttling(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: MagicMock
    ) -> None:
        """Verify throttling prevents rapid message sending.

        Given: A subscription with recent send timestamp,
        When: Forwarding within throttle window,
        Then: Message is not sent.
        """
        topic = "market.kraken.BTC-USD.candles"
        subscription = TopicSubscriptionModel(
            websocket=mock_websocket,
            throttle_ms=1000,
            last_sent=1000.0,
        )
        bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
        with patch("time.time", return_value=1000.5):
            mock_websocket.send_text = AsyncMock()
            test_data_str = json.dumps(
                {
                    "type": "candle",
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "timeframe": "1m",
                    "open": 50000.0,
                    "high": 51000.0,
                    "low": 49000.0,
                    "close": 50500.0,
                    "volume": 100.0,
                    "timestamp": "2024-01-01T00:00:00+00:00",
                }
            )
            await bridge._forward_to_clients(topic, topic, test_data_str)
            mock_websocket.send_text.assert_not_called()

    @pytest.mark.asyncio
    async def test_forward_to_clients_send_success(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: MagicMock
    ) -> None:
        """Verify successful message forwarding.

        Given: A subscription with zero last_sent,
        When: Forwarding a message,
        Then: Message is sent to WebSocket.
        """
        topic = "market.kraken.BTC-USD.candles"
        subscription = TopicSubscriptionModel(
            websocket=mock_websocket, throttle_ms=100, last_sent=0.0
        )
        bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
        mock_websocket.send_text = AsyncMock()
        test_data_str = json.dumps(
            {
                "type": "candle",
                "instrument": "BTC-USD",
                "exchange": "kraken",
                "timeframe": "1m",
                "open": 50000.0,
                "high": 51000.0,
                "low": 49000.0,
                "close": 50500.0,
                "volume": 100.0,
                "timestamp": "2024-01-01T00:00:00+00:00",
            }
        )
        await bridge._forward_to_clients(topic, topic, test_data_str)
        mock_websocket.send_text.assert_called_once_with(test_data_str)

    @pytest.mark.asyncio
    async def test_forward_to_clients_send_failure_disconnects(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: MagicMock
    ) -> None:
        """Verify send failure disconnects client.

        Given: A subscription with failing WebSocket,
        When: Forwarding a message,
        Then: Client is disconnected via disconnect_client.
        """
        topic = "market.kraken.BTC-USD.candles"
        subscription = TopicSubscriptionModel(
            websocket=mock_websocket, throttle_ms=100, last_sent=0.0
        )
        bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
        mock_websocket.send_text = AsyncMock(side_effect=Exception("Send failed"))
        bridge.disconnect_client = AsyncMock()
        test_data_str = json.dumps(
            {
                "type": "candle",
                "instrument": "BTC-USD",
                "exchange": "kraken",
                "timeframe": "1m",
                "open": 50000.0,
                "high": 51000.0,
                "low": 49000.0,
                "close": 50500.0,
                "volume": 100.0,
                "timestamp": "2024-01-01T00:00:00+00:00",
            }
        )
        await bridge._forward_to_clients(topic, topic, test_data_str)
        bridge.disconnect_client.assert_awaited_once_with(mock_websocket)

    @pytest.mark.asyncio
    async def test_forward_to_clients_send_timeout_disconnects(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: MagicMock
    ) -> None:
        """Verify timeout handling disconnects client.

        Given: A subscription with WebSocket that times out,
        When: Forwarding a message,
        Then: Client is disconnected and timeout count updated.
        """
        topic = "market.kraken.BTC-USD.candles"
        subscription = TopicSubscriptionModel(
            websocket=mock_websocket, throttle_ms=100, last_sent=0.0, client_id="slow_client"
        )
        bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
        bridge.topic_metrics[topic] = TopicMetricsModel()
        mock_websocket.send_text = AsyncMock(side_effect=TimeoutError())
        bridge.disconnect_client = AsyncMock()
        test_data_str = json.dumps(
            {
                "type": "candle",
                "instrument": "BTC-USD",
                "exchange": "kraken",
                "timeframe": "1m",
                "open": 50000.0,
                "high": 51000.0,
                "low": 49000.0,
                "close": 50500.0,
                "volume": 100.0,
                "timestamp": "2024-01-01T00:00:00+00:00",
            }
        )
        await bridge._forward_to_clients(topic, topic, test_data_str)
        bridge.disconnect_client.assert_awaited_once_with(mock_websocket)
        assert bridge.topic_metrics[topic].timeout_count == 1


class TestSubscribeWebsocket:
    """Tests for WebSocket subscription to ZMQ topics."""

    @pytest.fixture
    def connection_manager(self) -> MagicMock:
        """Provide mock connection manager."""
        mgr = MagicMock()
        type(mgr).tracker = PropertyMock(return_value=SequenceTracker())
        return mgr

    @pytest.fixture
    def bridge(self, connection_manager: MagicMock) -> Generator[ZmqWebSocketBridgeService]:
        """Provide a configured bridge with telemetry I/O isolated."""
        bridge = ZmqWebSocketBridgeService(connection_manager)
        bridge.available_topics = {
            "market.kraken.BTC-USD.candles.1m": TopicConfigurationModel(
                pattern="market.*.*.candles.*",
                endpoint="tcp://localhost:5555",
                throttle_ms=100,
            ),
            "market.kraken.ETH-USD.ticks": TopicConfigurationModel(
                pattern="market.*.*.ticks",
                endpoint="tcp://localhost:5556",
                throttle_ms=50,
            ),
        }
        with patch.object(bridge, "_record_bridge_control", new=AsyncMock()):
            yield bridge

    @pytest.fixture
    def mock_websocket(self) -> AsyncMock:
        """Provide mock WebSocket with send_json capability."""
        ws = AsyncMock(spec=WebSocket)
        ws.send_json = AsyncMock()
        return ws

    @pytest.mark.asyncio
    async def test_add_subscription_delegates_each_topic(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify add_subscription delegates every topic.

        Given: A bridge and two requested topics,
        When: Adding subscriptions through the compatibility wrapper,
        Then: Each topic is passed to subscribe_websocket.
        """
        topics = [
            "market.kraken.BTC-USD.candles.1m",
            "market.kraken.ETH-USD.ticks",
        ]
        with patch.object(bridge, "subscribe_websocket", new=AsyncMock()) as mock_subscribe:
            await bridge.add_subscription(mock_websocket, topics)
        assert mock_subscribe.await_count == 2
        assert mock_subscribe.await_args_list[0].args == (mock_websocket, topics[0])
        assert mock_subscribe.await_args_list[1].args == (mock_websocket, topics[1])

    @pytest.mark.asyncio
    async def test_subscribe_websocket_success(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify successful subscription to valid topic.

        Given: A bridge with available topics,
        When: Subscribing to a valid topic,
        Then: Subscription is created and ZMQ subscriber started.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()) as mock_start:
            result = await bridge.subscribe_websocket(mock_websocket, topic)
        assert result is True
        assert topic in bridge.topic_subscriptions
        assert len(bridge.topic_subscriptions[topic]) == 1
        assert mock_websocket in bridge.topic_subscriptions[topic]
        assert mock_websocket in bridge.client_subscriptions
        assert topic in bridge.client_subscriptions[mock_websocket]
        assert topic in bridge.topic_metrics
        assert bridge.topic_metrics[topic].active_subscribers == 1
        mock_start.assert_called_once_with(topic)

    @pytest.mark.asyncio
    async def test_subscribe_websocket_invalid_topic(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify invalid topic returns error.

        Given: A bridge with specific available topics,
        When: Subscribing to invalid topic,
        Then: Error is sent to client and returns False.
        """
        topic = "invalid.unknown.topic"
        result = await bridge.subscribe_websocket(mock_websocket, topic)
        assert result is False
        assert topic not in bridge.topic_subscriptions
        mock_websocket.send_text.assert_called_once()
        sent_json = json.loads(mock_websocket.send_text.call_args[0][0])
        assert sent_json["type"] == "error"
        assert topic in sent_json["message"]

    @pytest.mark.asyncio
    async def test_subscribe_websocket_invalid_topic_send_error_fails(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify error sending failure is handled.

        Given: A WebSocket that fails to send,
        When: Subscribing to invalid topic,
        Then: Returns False without raising exception.
        """
        topic = "invalid.unknown.topic"
        mock_websocket.send_text = AsyncMock(side_effect=Exception("Connection closed"))
        result = await bridge.subscribe_websocket(mock_websocket, topic)
        assert result is False

    @pytest.mark.asyncio
    async def test_subscribe_websocket_invalid_topic_to_closed_client_is_quiet(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify a closed client's invalid-topic error is not logged at ERROR.

        Given: A WebSocket already closed by its client, so the error frame
            send raises ``WebSocketDisconnected``,
        When: It subscribes to an invalid topic,
        Then: Returns False, logs at INFO, not ERROR, and still records the
            invalid-topic control row.
        """
        mock_websocket.send_text = AsyncMock(side_effect=WebSocketDisconnected())
        with (
            patch("snapper.interface.websocket.bridge.logger") as mock_logger,
            patch.object(bridge, "_record_bridge_control", AsyncMock()) as mock_record,
        ):
            result = await bridge.subscribe_websocket(mock_websocket, "invalid.unknown.topic")
        assert result is False
        mock_logger.exception.assert_not_called()
        mock_logger.info.assert_called_with("WebSocket closed before the invalid-topic error")
        mock_record.assert_awaited_once_with(
            "zmq_subscribe", "error", detail="Invalid topic: invalid.unknown.topic"
        )

    @pytest.mark.asyncio
    async def test_subscribe_websocket_already_subscribed(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify duplicate subscription is idempotent.

        Given: A WebSocket already subscribed to a topic,
        When: Subscribing again to the same topic,
        Then: Returns True but doesn't duplicate subscription.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            result1 = await bridge.subscribe_websocket(mock_websocket, topic)
            result2 = await bridge.subscribe_websocket(mock_websocket, topic)
        assert result1 is True
        assert result2 is True
        assert len(bridge.topic_subscriptions[topic]) == 1

    @pytest.mark.asyncio
    async def test_subscribe_websocket_custom_throttle(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify custom throttle is applied.

        Given: A valid subscription request,
        When: Subscribing with custom throttle,
        Then: Subscription uses custom throttle value.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        custom_throttle = 500
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            result = await bridge.subscribe_websocket(
                mock_websocket, topic, throttle_ms=custom_throttle
            )
        assert result is True
        assert bridge.topic_subscriptions[topic][mock_websocket].throttle_ms == custom_throttle

    @pytest.mark.asyncio
    async def test_subscribe_websocket_multiple_clients(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify multiple clients can subscribe to same topic.

        Given: Multiple WebSocket clients,
        When: Both subscribe to the same topic,
        Then: Both subscriptions are tracked independently.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        ws1 = AsyncMock(spec=WebSocket)
        ws2 = AsyncMock(spec=WebSocket)
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            await bridge.subscribe_websocket(ws1, topic)
            await bridge.subscribe_websocket(ws2, topic)
        assert len(bridge.topic_subscriptions[topic]) == 2
        assert bridge.topic_metrics[topic].active_subscribers == 2

    def test_get_prefix_subscription_error(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Verify prefix validation helper returns expected error details."""
        assert bridge._get_prefix_subscription_error("market.") is None
        assert (
            bridge._get_prefix_subscription_error("signals.kraken.BTC-USD.")
            == "Intermediate prefix rejected: signals.kraken.BTC-USD."
        )
        error_detail = bridge._get_prefix_subscription_error("backtest.not-a-uuid.")
        assert error_detail is not None
        assert "Malformed backtest prefix rejected" in error_detail

    def test_register_topic_subscription_tracks_first_subscriber(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify registration helper initializes and increments tracked state."""
        topic = "market.kraken.BTC-USD.candles.1m"
        ws1 = AsyncMock(spec=WebSocket)
        ws2 = AsyncMock(spec=WebSocket)

        first = bridge._register_topic_subscription(ws1, topic, 50, "client-1")
        second = bridge._register_topic_subscription(ws2, topic, 50, "client-2")

        assert first is True
        assert second is False
        assert bridge.client_subscriptions[ws1] == {topic}
        assert bridge.client_subscriptions[ws2] == {topic}
        assert len(bridge.topic_subscriptions[topic]) == 2
        assert bridge.topic_metrics[topic].active_subscribers == 2


class TestUnsubscribeWebsocket:
    """Tests for WebSocket unsubscription from ZMQ topics."""

    @pytest.fixture
    def connection_manager(self) -> MagicMock:
        """Provide mock connection manager."""
        mgr = MagicMock()
        type(mgr).tracker = PropertyMock(return_value=SequenceTracker())
        return mgr

    @pytest.fixture
    def bridge(self, connection_manager: MagicMock) -> ZmqWebSocketBridgeService:
        """Provide bridge with available topics configured."""
        bridge = ZmqWebSocketBridgeService(connection_manager)
        bridge.available_topics = {
            "market.kraken.BTC-USD.candles.1m": TopicConfigurationModel(
                pattern="market.*.*.candles.*",
                endpoint="tcp://localhost:5555",
                throttle_ms=100,
            ),
        }
        return bridge

    @pytest.fixture
    def mock_websocket(self) -> AsyncMock:
        """Provide mock WebSocket."""
        return AsyncMock(spec=WebSocket)

    @pytest.mark.asyncio
    async def test_unsubscribe_websocket_success(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify successful unsubscription removes client.

        Given: A WebSocket subscribed to a topic,
        When: Unsubscribing from the topic,
        Then: Subscription is removed and ZMQ subscriber stopped.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            await bridge.subscribe_websocket(mock_websocket, topic)
        with patch.object(bridge, "stop_zmq_subscriber", new=AsyncMock()) as mock_stop:
            result = await bridge.unsubscribe_websocket(mock_websocket, topic)
        assert result is True
        assert topic not in bridge.topic_subscriptions
        mock_stop.assert_called_once_with(topic)

    @pytest.mark.asyncio
    async def test_unsubscribe_websocket_topic_not_found(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify unsubscribing from nonexistent topic returns False.

        Given: A bridge with no subscriptions,
        When: Unsubscribing from nonexistent topic,
        Then: Returns False.
        """
        result = await bridge.unsubscribe_websocket(mock_websocket, "nonexistent.topic")
        assert result is False

    @pytest.mark.asyncio
    async def test_unsubscribe_websocket_client_not_subscribed(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify unsubscribing non-subscribed client returns False.

        Given: A topic with another client subscribed,
        When: Unsubscribing a different client,
        Then: Returns False and keeps other subscription.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        other_ws = AsyncMock(spec=WebSocket)
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            await bridge.subscribe_websocket(other_ws, topic)
        result = await bridge.unsubscribe_websocket(mock_websocket, topic)
        assert result is False
        assert len(bridge.topic_subscriptions[topic]) == 1

    @pytest.mark.asyncio
    async def test_unsubscribe_websocket_updates_metrics(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify unsubscription updates topic metrics.

        Given: A WebSocket subscribed to a topic,
        When: Unsubscribing from the topic,
        Then: Active subscribers count is decremented.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            await bridge.subscribe_websocket(mock_websocket, topic)
        assert bridge.topic_metrics[topic].active_subscribers == 1
        with patch.object(bridge, "stop_zmq_subscriber", new=AsyncMock()):
            await bridge.unsubscribe_websocket(mock_websocket, topic)
        if topic in bridge.topic_metrics:
            assert bridge.topic_metrics[topic].active_subscribers == 0

    @pytest.mark.asyncio
    async def test_unsubscribe_websocket_removes_client_tracking(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify client is removed from tracking after unsubscribing.

        Given: A WebSocket subscribed to a topic,
        When: Unsubscribing from all topics,
        Then: Client is removed from client_subscriptions.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            await bridge.subscribe_websocket(mock_websocket, topic)
        assert mock_websocket in bridge.client_subscriptions
        with patch.object(bridge, "stop_zmq_subscriber", new=AsyncMock()):
            await bridge.unsubscribe_websocket(mock_websocket, topic)
        assert mock_websocket not in bridge.client_subscriptions

    @pytest.mark.asyncio
    async def test_unsubscribe_websocket_keeps_other_subscribers(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify unsubscribing one client keeps others.

        Given: Two clients subscribed to same topic,
        When: One client unsubscribes,
        Then: Other client remains subscribed.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        ws1 = AsyncMock(spec=WebSocket)
        ws2 = AsyncMock(spec=WebSocket)
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            await bridge.subscribe_websocket(ws1, topic)
            await bridge.subscribe_websocket(ws2, topic)
        result = await bridge.unsubscribe_websocket(ws1, topic)
        assert result is True
        assert len(bridge.topic_subscriptions[topic]) == 1
        assert ws2 in bridge.topic_subscriptions[topic]


class TestUnsubscribeWebsocketAll:
    """Tests for bulk unsubscription of WebSocket from all topics."""

    @pytest.fixture
    def connection_manager(self) -> MagicMock:
        """Provide mock connection manager."""
        mgr = MagicMock()
        type(mgr).tracker = PropertyMock(return_value=SequenceTracker())
        return mgr

    @pytest.fixture
    def bridge(self, connection_manager: MagicMock) -> ZmqWebSocketBridgeService:
        """Provide bridge with multiple available topics."""
        bridge = ZmqWebSocketBridgeService(connection_manager)
        bridge.available_topics = {
            "market.kraken.BTC-USD.candles.1m": TopicConfigurationModel(
                pattern="market.*.*.candles.*",
                endpoint="tcp://localhost:5555",
                throttle_ms=100,
            ),
            "market.kraken.ETH-USD.ticks": TopicConfigurationModel(
                pattern="market.*.*.ticks",
                endpoint="tcp://localhost:5556",
                throttle_ms=50,
            ),
            "signals.strategy.rsi": TopicConfigurationModel(
                pattern="signals.*.*",
                endpoint="tcp://localhost:5557",
                throttle_ms=200,
            ),
        }
        return bridge

    @pytest.fixture
    def mock_websocket(self) -> AsyncMock:
        """Provide mock WebSocket."""
        return AsyncMock(spec=WebSocket)

    @pytest.mark.asyncio
    async def test_unsubscribe_websocket_all_multiple_topics(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify unsubscribing from all topics at once.

        Given: A WebSocket subscribed to multiple topics,
        When: Calling unsubscribe_websocket_all,
        Then: All subscriptions are removed.
        """
        topics = [
            "market.kraken.BTC-USD.candles.1m",
            "market.kraken.ETH-USD.ticks",
            "signals.strategy.rsi",
        ]
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            for topic in topics:
                await bridge.subscribe_websocket(mock_websocket, topic)
        with patch.object(bridge, "stop_zmq_subscriber", new=AsyncMock()):
            count = await bridge.unsubscribe_websocket_all(mock_websocket)
        assert count == 3
        assert mock_websocket not in bridge.client_subscriptions
        for topic in topics:
            assert topic not in bridge.topic_subscriptions

    @pytest.mark.asyncio
    async def test_unsubscribe_websocket_all_no_subscriptions(
        self, bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify unsubscribe_all with no subscriptions returns zero.

        Given: A WebSocket with no subscriptions,
        When: Calling unsubscribe_websocket_all,
        Then: Returns 0.
        """
        count = await bridge.unsubscribe_websocket_all(mock_websocket)
        assert count == 0

    @pytest.mark.asyncio
    async def test_unsubscribe_websocket_all_preserves_other_clients(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify unsubscribe_all preserves other clients.

        Given: Two clients subscribed to same topic,
        When: One client unsubscribes from all,
        Then: Other client remains subscribed.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        ws1 = AsyncMock(spec=WebSocket)
        ws2 = AsyncMock(spec=WebSocket)
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            await bridge.subscribe_websocket(ws1, topic)
            await bridge.subscribe_websocket(ws2, topic)
        with patch.object(bridge, "stop_zmq_subscriber", new=AsyncMock()):
            count = await bridge.unsubscribe_websocket_all(ws1)
        assert count == 1
        assert len(bridge.topic_subscriptions[topic]) == 1
        assert ws2 in bridge.topic_subscriptions[topic]


class TestGetSubscriptionStats:
    """Tests for ZmqWebSocketBridgeService.get_subscription_stats method."""

    @pytest.fixture
    def connection_manager(self) -> MagicMock:
        """Provide mock connection manager."""
        mgr = MagicMock()
        type(mgr).tracker = PropertyMock(return_value=SequenceTracker())
        return mgr

    @pytest.fixture
    def bridge(self, connection_manager: MagicMock) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge with topic configurations."""
        bridge = ZmqWebSocketBridgeService(connection_manager)
        bridge.available_topics = {
            "market.kraken.BTC-USD.candles.1m": TopicConfigurationModel(
                pattern="market.*.*.candles.*",
                endpoint="tcp://localhost:5555",
                throttle_ms=100,
            ),
            "market.kraken.ETH-USD.ticks": TopicConfigurationModel(
                pattern="market.*.*.ticks",
                endpoint="tcp://localhost:5556",
                throttle_ms=50,
            ),
        }
        return bridge

    def test_get_subscription_stats_empty(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Verify subscription stats returns empty data when no subscriptions.

        Given: A bridge with available topics but no active subscriptions,
        When: Getting subscription stats,
        Then: Returns stats with zero active topics and subscribers.
        """
        stats = bridge.get_subscription_stats()
        assert stats.total_topics == 2
        assert stats.active_topics == 0
        assert stats.total_subscribers == 0
        assert stats.topics == {}

    @pytest.mark.asyncio
    async def test_get_subscription_stats_with_subscriptions(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify subscription stats reflects active subscriptions.

        Given: A bridge with available topics,
        When: Multiple clients subscribe to a topic,
        Then: Stats show correct subscriber count and topic details.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        ws1 = AsyncMock(spec=WebSocket)
        ws2 = AsyncMock(spec=WebSocket)
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            await bridge.subscribe_websocket(ws1, topic)
            await bridge.subscribe_websocket(ws2, topic)
        stats = bridge.get_subscription_stats()
        assert stats.total_topics == 2
        assert stats.active_topics == 1
        assert stats.total_subscribers == 2
        assert topic in stats.topics
        assert stats.topics[topic].subscribers == 2
        assert stats.topics[topic].endpoint == "tcp://localhost:5555"
        assert stats.topics[topic].throttle_ms == 100


class TestGetAvailableTopics:
    """Tests for ZmqWebSocketBridgeService.get_available_topics method."""

    @pytest.fixture
    def connection_manager(self) -> MagicMock:
        """Provide mock connection manager."""
        mgr = MagicMock()
        type(mgr).tracker = PropertyMock(return_value=SequenceTracker())
        return mgr

    @pytest.fixture
    def bridge(self, connection_manager: MagicMock) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge with topic configurations."""
        bridge = ZmqWebSocketBridgeService(connection_manager)
        bridge.available_topics = {
            "topic.one": TopicConfigurationModel(
                pattern="topic.*", endpoint="tcp://localhost:5555", throttle_ms=100
            ),
            "topic.two": TopicConfigurationModel(
                pattern="topic.*", endpoint="tcp://localhost:5556", throttle_ms=100
            ),
        }
        return bridge

    def test_get_available_topics(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Verify get_available_topics returns all configured topics.

        Given: A bridge with two configured topics,
        When: Getting available topics,
        Then: Returns list containing both topic names.
        """
        topics = bridge.get_available_topics()
        assert len(topics) == 2
        assert "topic.one" in topics
        assert "topic.two" in topics

    def test_get_available_topics_empty(self, connection_manager: MagicMock) -> None:
        """Verify get_available_topics returns empty list when no topics.

        Given: A bridge with no configured topics,
        When: Getting available topics,
        Then: Returns empty list.
        """
        bridge = ZmqWebSocketBridgeService(connection_manager)
        bridge.available_topics = {}
        topics = bridge.get_available_topics()
        assert topics == []


class TestGetTopicStats:
    """Tests for ZmqWebSocketBridgeService.get_topic_stats method."""

    @pytest.fixture
    def connection_manager(self) -> MagicMock:
        """Provide mock connection manager."""
        mgr = MagicMock()
        type(mgr).tracker = PropertyMock(return_value=SequenceTracker())
        return mgr

    @pytest.fixture
    def bridge(self, connection_manager: MagicMock) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge with topic configurations."""
        bridge = ZmqWebSocketBridgeService(connection_manager)
        bridge.available_topics = {
            "market.kraken.BTC-USD.candles.1m": TopicConfigurationModel(
                pattern="market.*.*.candles.*",
                endpoint="tcp://localhost:5555",
                throttle_ms=100,
            ),
        }
        return bridge

    @pytest.mark.asyncio
    async def test_get_topic_stats_with_metrics(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Verify topic stats returns correct metrics.

        Given: A bridge with a subscribed topic and tracked metrics,
        When: Getting topic stats,
        Then: Returns all metric counts for the topic.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        ws = AsyncMock(spec=WebSocket)
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            await bridge.subscribe_websocket(ws, topic)
        bridge.topic_metrics[topic].received_count = 100
        bridge.topic_metrics[topic].forwarded_count = 95
        bridge.topic_metrics[topic].throttled_count = 5
        bridge.topic_metrics[topic].dropped_count = 2
        bridge.topic_metrics[topic].timeout_count = 1
        bridge.topic_metrics[topic].error_count = 0
        bridge.topic_metrics[topic].invalid_messages = 3
        stats = bridge.get_topic_stats()
        assert topic in stats
        assert isinstance(stats[topic], TopicMetricSnapshot)
        assert stats[topic].received == 100
        assert stats[topic].forwarded == 95
        assert stats[topic].throttled == 5
        assert stats[topic].dropped == 2
        assert stats[topic].timeout == 1
        assert stats[topic].errors == 0
        assert stats[topic].invalid_messages == 3
        assert stats[topic].active_subscribers == 1

    def test_get_topic_stats_empty(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Verify topic stats returns empty dict when no metrics.

        Given: A bridge with no tracked topic metrics,
        When: Getting topic stats,
        Then: Returns empty dictionary.
        """
        stats = bridge.get_topic_stats()
        assert stats == {}


class TestGetConnectionStats:
    """Tests for ZmqWebSocketBridgeService.get_connection_stats method."""

    @pytest.fixture
    def connection_manager(self) -> MagicMock:
        """Provide mock connection manager."""
        mgr = MagicMock()
        type(mgr).tracker = PropertyMock(return_value=SequenceTracker())
        return mgr

    @pytest.fixture
    def bridge(self, connection_manager: MagicMock) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge with topic configurations."""
        bridge = ZmqWebSocketBridgeService(connection_manager)
        bridge.available_topics = {
            "market.kraken.BTC-USD.candles.1m": TopicConfigurationModel(
                pattern="market.*.*.candles.*",
                endpoint="tcp://localhost:5555",
                throttle_ms=100,
            ),
        }
        return bridge

    @pytest.mark.asyncio
    async def test_get_connection_stats(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Verify connection stats reflects active clients and topics.

        Given: A bridge with multiple clients subscribed to a topic,
        When: Getting connection stats,
        Then: Returns correct active clients and topics count.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        ws1 = AsyncMock(spec=WebSocket)
        ws2 = AsyncMock(spec=WebSocket)
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            await bridge.subscribe_websocket(ws1, topic)
            await bridge.subscribe_websocket(ws2, topic)
        stats = bridge.get_connection_stats()
        assert isinstance(stats, ConnectionStats)
        assert stats.active_clients == 2
        assert stats.active_topics == 1


class TestZMQSubscriptionLoop:
    """Tests for ZMQ subscription loop behavior."""

    @pytest.fixture
    def bridge(self) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge with topic configurations."""
        mock_connection_manager = MagicMock()
        bridge = ZmqWebSocketBridgeService(mock_connection_manager)
        bridge.available_topics = {
            "market.prices": TopicConfigurationModel(
                endpoint="tcp://localhost:5555",
                pattern="market.prices",
                throttle_ms=100,
            ),
            "signals.kraken.BTC-USD.live": TopicConfigurationModel(
                endpoint="tcp://localhost:5556",
                pattern="signals.kraken.BTC-USD.live",
                throttle_ms=100,
            ),
        }
        return bridge

    @pytest.mark.asyncio
    async def test_zmq_subscription_loop_invalid_message_format(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify subscription loop handles invalid message formats.

        Given: A ZMQ socket returning messages with wrong part count,
        When: Processing messages in subscription loop,
        Then: Logs warnings for invalid formats and continues processing.
        """
        topic = "market.prices"
        mock_socket = AsyncMock()
        mock_socket.recv_multipart.side_effect = [
            [b"single_part"],
            [b"topic", b"payload", b"extra"],
            asyncio.CancelledError(),
        ]
        bridge.topic_metrics[topic] = MagicMock()
        bridge.topic_metrics[topic].received_count = 0
        bridge.topic_metrics[topic].error_count = 0
        with (
            patch("snapper.interface.websocket.bridge.logger") as mock_logger,
            pytest.raises(asyncio.CancelledError),
        ):
            await bridge._zmq_subscription_loop(topic, mock_socket)
        warning_calls = list(mock_logger.warning.call_args_list)
        assert len(warning_calls) == 2
        assert "expected 2 parts, got 1" in warning_calls[0][0][0]
        assert "expected 2 parts, got 3" in warning_calls[1][0][0]

    @pytest.mark.asyncio
    async def test_zmq_subscription_loop_json_parse_error(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify subscription loop drops invalid JSON in strict mode.

        Given: A ZMQ socket returning message with invalid JSON payload,
        When: Processing message in subscription loop,
        Then: Message is dropped, received_count not incremented, invalid_messages incremented.
        """
        topic = "market.prices"
        mock_socket = AsyncMock()
        mock_socket.recv_multipart.side_effect = [
            [b"market.prices", b"invalid_json{"],
            asyncio.CancelledError(),
        ]
        bridge.topic_metrics[topic] = MagicMock()
        bridge.topic_metrics[topic].received_count = 0
        bridge.topic_metrics[topic].error_count = 0
        bridge.topic_metrics[topic].last_message_ts = 0
        bridge.topic_metrics[topic].invalid_messages = 0
        forwarded_messages: list[tuple[str, str, str]] = []

        async def mock_forward(topic_name: str, received_topic: str, payload_str: str) -> None:
            forwarded_messages.append((topic_name, received_topic, payload_str))

        bridge._forward_to_clients = mock_forward
        with pytest.raises(asyncio.CancelledError):
            await bridge._zmq_subscription_loop(topic, mock_socket)
        assert len(forwarded_messages) == 0
        assert bridge.topic_metrics[topic].received_count == 0
        assert bridge.topic_metrics[topic].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_zmq_subscription_loop_zmq_error_recovery(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify subscription loop recovers from ZMQ errors.

        Given: A ZMQ socket that throws ZMQError then returns valid data,
        When: Processing messages in subscription loop,
        Then: Logs error, sleeps for backoff, and continues processing.
        """
        topic = "market.prices"
        mock_socket = AsyncMock()
        mock_socket.recv_multipart.side_effect = [
            zmq.ZMQError(),
            [b"market.prices", b'{"price": 100, "session_id": "test-session", "sequence_id": 1}'],
            asyncio.CancelledError(),
        ]
        bridge.topic_metrics[topic] = MagicMock()
        bridge.topic_metrics[topic].received_count = 0
        bridge.topic_metrics[topic].error_count = 0
        bridge.topic_metrics[topic].last_message_ts = 0
        bridge._forward_to_clients = AsyncMock()
        with (
            patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep,
            patch("snapper.interface.websocket.bridge.logger") as mock_logger,
            pytest.raises(asyncio.CancelledError),
        ):
            await bridge._zmq_subscription_loop(topic, mock_socket)
        error_calls = list(mock_logger.exception.call_args_list)
        assert any("ZMQ error in subscription loop" in str(call) for call in error_calls)
        mock_sleep.assert_called_with(1)
        assert bridge.topic_metrics[topic].received_count == 1
        bridge._forward_to_clients.assert_called_once()

    @pytest.mark.asyncio
    async def test_start_zmq_subscription_success(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Verify ZMQ subscription starts successfully.

        Given: A bridge with ZMQ context and available topic configuration,
        When: Starting ZMQ subscription for a topic,
        Then: Creates socket, connects, subscribes, and starts loop task.
        """
        topic = "market.prices"
        config = bridge.available_topics[topic]
        mock_socket = MagicMock()
        bridge.context = MagicMock()
        bridge.context.socket.return_value = mock_socket
        mock_task = MagicMock()

        def mock_create_task(coro: Any) -> MagicMock:
            if hasattr(coro, "close"):
                coro.close()
            return mock_task

        with (
            patch("asyncio.create_task", side_effect=mock_create_task) as mock_create_task_func,
            patch("snapper.interface.websocket.bridge.logger") as mock_logger,
        ):
            await bridge._start_zmq_subscription(topic)
        bridge.context.socket.assert_called_once_with(zmq.SUB)
        mock_socket.connect.assert_called_once_with(config.endpoint)
        assert mock_socket.setsockopt.call_count == 2
        mock_socket.setsockopt.assert_any_call(zmq.RCVHWM, 20000)
        mock_socket.setsockopt.assert_any_call(zmq.SUBSCRIBE, config.pattern.encode("utf-8"))
        assert bridge.zmq_subscribers[topic] == mock_socket
        assert bridge.subscriber_tasks[topic] == mock_task
        mock_create_task_func.assert_called_once()
        info_calls = list(mock_logger.info.call_args_list)
        assert any("Starting ZMQ subscription for topic" in str(call) for call in info_calls)
        assert any("ZMQ subscription started for" in str(call) for call in info_calls)

    @pytest.mark.asyncio
    async def test_start_zmq_subscription_already_active(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify ZMQ subscription skips already active topics.

        Given: A bridge with an already active subscription task for a topic,
        When: Attempting to start subscription for same topic,
        Then: Logs warning and does not create duplicate socket.
        """
        topic = "market.prices"
        bridge.subscriber_tasks[topic] = MagicMock()
        bridge.context = MagicMock()
        with patch("snapper.interface.websocket.bridge.logger") as mock_logger:
            await bridge._start_zmq_subscription(topic)
        warning_calls = list(mock_logger.warning.call_args_list)
        assert any("already active" in str(call) for call in warning_calls)
        bridge.context.socket.assert_not_called()

    @pytest.mark.asyncio
    async def test_start_zmq_subscription_unknown_topic(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify ZMQ subscription handles unknown topics.

        Given: A bridge without configuration for a topic,
        When: Attempting to start subscription for unknown topic,
        Then: Logs error and does not create socket.
        """
        topic = "unknown.topic"
        with patch("snapper.interface.websocket.bridge.logger") as mock_logger:
            await bridge._start_zmq_subscription(topic)
        error_calls = list(mock_logger.error.call_args_list)
        assert any("No configuration found for topic" in str(call) for call in error_calls)

    @pytest.mark.asyncio
    async def test_start_zmq_subscription_socket_error(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify ZMQ subscription handles socket creation errors.

        Given: A bridge with context that fails on socket creation,
        When: Attempting to start subscription,
        Then: Logs error and does not add to subscriber tasks.
        """
        topic = "market.prices"
        bridge.context = MagicMock()
        bridge.context.socket.side_effect = Exception("Socket creation failed")
        with patch("snapper.interface.websocket.bridge.logger") as mock_logger:
            await bridge._start_zmq_subscription(topic)
        error_calls = list(mock_logger.exception.call_args_list)
        assert any("Failed to start ZMQ subscription" in str(call) for call in error_calls)
        assert topic not in bridge.subscriber_tasks
        assert topic not in bridge.zmq_subscribers


class TestZMQSubscriptionLoops:
    """Tests for ZMQ subscription loop management and message processing."""

    @pytest.fixture
    def mock_connection_manager(self) -> MagicMock:
        """Provide mock connection manager."""
        return MagicMock()

    @pytest.fixture
    def mock_settings(self) -> MagicMock:
        """Provide mock settings with ZMQ configuration."""
        settings = MagicMock()
        settings.zmq_enable_broker = False
        settings.zmq_market_url = "tcp://127.0.0.1:5555"
        settings.zmq_trade_url = "tcp://127.0.0.1:5556"
        settings.zmq_strategy_url = "tcp://127.0.0.1:5557"
        settings.zmq_heartbeat_url = "tcp://127.0.0.1:5558"
        settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        settings.zmq_heartbeat_interval_ms = 1000
        settings.db_url = ""
        return settings

    @pytest.fixture
    def zmq_bridge(
        self, mock_connection_manager: MagicMock, mock_settings: MagicMock
    ) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge with mocked context and settings."""
        with (
            patch("snapper.interface.websocket.bridge.get_settings", return_value=mock_settings),
            patch("zmq.asyncio.Context") as mock_context_class,
        ):
            mock_context = MagicMock()
            mock_context_class.return_value = mock_context
            bridge = ZmqWebSocketBridgeService(mock_connection_manager)
            bridge.context = mock_context
            return bridge

    @pytest.mark.asyncio
    async def test_start_zmq_subscription_success(
        self, zmq_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify ZMQ subscription succeeds with proper setup.

        Given: A bridge with available topic configuration,
        When: Subscribing a client to the topic,
        Then: Client subscription is tracked successfully.
        """
        topic = "market.candles"
        config = TopicConfigurationModel(
            endpoint="tcp://127.0.0.1:5555",
            pattern="market.candles",
            throttle_ms=100,
        )
        zmq_bridge.available_topics[topic] = config
        mock_socket = MagicMock()
        mock_context = MagicMock()
        mock_context.socket.return_value = mock_socket
        zmq_bridge.context = mock_context
        mock_websocket = MagicMock()
        await zmq_bridge.subscribe_client(mock_websocket, [topic])
        assert topic in zmq_bridge.client_subscriptions[mock_websocket]

    @pytest.mark.asyncio
    async def test_subscription_with_socket_error(
        self, zmq_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify client subscription handles socket errors gracefully.

        Given: A bridge with context that fails on socket creation,
        When: Subscribing a client to a topic,
        Then: Client subscription is still tracked despite socket error.
        """
        topic = "market.candles"
        config = TopicConfigurationModel(
            endpoint="tcp://127.0.0.1:5555",
            pattern="market.candles",
            throttle_ms=100,
        )
        zmq_bridge.available_topics[topic] = config
        mock_context = MagicMock()
        mock_context.socket.side_effect = Exception("Socket creation failed")
        zmq_bridge.context = mock_context
        mock_websocket = MagicMock()
        await zmq_bridge.subscribe_client(mock_websocket, [topic])
        assert mock_websocket in zmq_bridge.client_subscriptions

    @pytest.mark.asyncio
    async def test_zmq_message_processing_mocked(
        self, zmq_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify ZMQ message forwarding to subscribed clients.

        Given: A bridge with a client subscribed to a topic,
        When: Forwarding a message to clients,
        Then: Message is sent to the subscribed WebSocket.
        """
        topic = "market.kraken.BTC-USD.candles"
        mock_websocket = MagicMock()
        mock_websocket.send_text = AsyncMock()
        subscription = TopicSubscriptionModel(
            websocket=mock_websocket, throttle_ms=100, last_sent=0.0, client_id="test_client"
        )
        zmq_bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
        zmq_bridge.topic_metrics[topic] = TopicMetricsModel()
        test_payload = {
            "instrument": "BTC-USD",
            "exchange": "kraken",
            "timeframe": "1m",
            "open": 50000.0,
            "high": 51000.0,
            "low": 49000.0,
            "close": 50500.0,
            "volume": 100.0,
            "timestamp": "2024-01-01T00:00:00+00:00",
        }
        await zmq_bridge._forward_to_clients(topic, topic, test_payload)
        mock_websocket.send_text.assert_called_once()

    @pytest.mark.asyncio
    async def test_zmq_message_throttling(self, zmq_bridge: ZmqWebSocketBridgeService) -> None:
        """Verify message throttling based on throttle_ms setting.

        Given: A subscription with high throttle_ms recently sent,
        When: Attempting to forward another message immediately,
        Then: Message is not sent due to throttling.
        """
        topic = "market.kraken.BTC-USD.candles"
        mock_websocket = MagicMock()
        mock_websocket.send_text = AsyncMock()
        current_time = time.time()
        subscription = TopicSubscriptionModel(
            websocket=mock_websocket,
            throttle_ms=1000,
            last_sent=current_time,
            client_id="test_client",
        )
        zmq_bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
        with patch("time.time", return_value=current_time):
            test_payload = {
                "instrument": "BTC-USD",
                "exchange": "kraken",
                "timeframe": "1m",
                "open": 50000.0,
                "high": 51000.0,
                "low": 49000.0,
                "close": 50500.0,
                "volume": 100.0,
                "timestamp": "2024-01-01T00:00:00+00:00",
            }
            await zmq_bridge._forward_to_clients(topic, topic, test_payload)
            mock_websocket.send_text.assert_not_called()

    @pytest.mark.asyncio
    async def test_topic_metrics_tracking(self, zmq_bridge: ZmqWebSocketBridgeService) -> None:
        """Verify topic metrics tracking works correctly.

        Given: A bridge with topic metrics for a topic,
        When: Setting various metric counts,
        Then: Metrics are stored and retrievable correctly.
        """
        topic = "market.candles"
        zmq_bridge.topic_metrics[topic] = TopicMetricsModel()
        metrics = zmq_bridge.topic_metrics[topic]
        metrics.received_count = 10
        metrics.forwarded_count = 8
        metrics.throttled_count = 2
        metrics.error_count = 0
        assert metrics.received_count == 10
        assert metrics.forwarded_count == 8
        assert metrics.throttled_count == 2
        assert metrics.error_count == 0

    @pytest.mark.asyncio
    async def test_websocket_disconnection_cleanup(
        self, zmq_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify client unsubscription cleans up subscriptions.

        Given: A client subscribed to a topic,
        When: Client unsubscribes from the topic,
        Then: Subscription data is cleaned up properly.
        """
        topic = "market.candles"
        mock_websocket = MagicMock()
        await zmq_bridge.subscribe_client(mock_websocket, [topic])
        assert mock_websocket in zmq_bridge.client_subscriptions
        assert topic in zmq_bridge.topic_subscriptions
        await zmq_bridge.unsubscribe_client(mock_websocket, [topic])
        if mock_websocket in zmq_bridge.client_subscriptions:
            assert len(zmq_bridge.client_subscriptions[mock_websocket]) == 0
        if topic in zmq_bridge.topic_subscriptions:
            assert len(zmq_bridge.topic_subscriptions[topic]) == 0


TEST_TIMEOUT = 5.0


@pytest.fixture
def mock_connection_manager() -> MagicMock:
    """Provide mock connection manager."""
    return MagicMock()


@pytest.fixture
def mock_websocket() -> MagicMock:
    """Provide mock WebSocket with async send."""
    ws = MagicMock(spec=WebSocket)
    ws.send_text = AsyncMock()
    return ws


@pytest.fixture
def mock_settings() -> AppSettings:
    """Provide mock AppSettings with ZMQ configuration."""
    settings = MagicMock(spec=AppSettings)
    settings.zmq_enable_broker = False
    settings.zmq_market_url = "tcp://localhost:5555"
    settings.zmq_trade_url = "tcp://localhost:5556"
    settings.zmq_strategy_url = "tcp://localhost:5557"
    settings.zmq_heartbeat_url = "tcp://localhost:5558"
    settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
    settings.db_url = ""
    return settings


@pytest.fixture
def zmq_bridge(
    mock_connection_manager: MagicMock, mock_settings: AppSettings
) -> ZmqWebSocketBridgeService:
    """Provide ZMQ bridge with mocked context."""
    with (
        patch("snapper.interface.websocket.bridge.get_settings", return_value=mock_settings),
        patch("zmq.asyncio.Context") as mock_context_class,
    ):
        mock_context = MagicMock()
        mock_context_class.return_value = mock_context
        bridge = ZmqWebSocketBridgeService(mock_connection_manager)
        bridge.context = mock_context
        return bridge


class TestZMQWebSocketBridge:
    """Tests for ZmqWebSocketBridgeService core functionality."""

    @pytest.mark.asyncio
    async def test_subscribe_client(
        self, zmq_bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify client subscription to multiple topics.

        Given: A bridge and WebSocket client,
        When: Subscribing client to multiple topics,
        Then: Client subscriptions and metrics are tracked correctly.
        """
        topics = ["market.candles", "signals.kraken.BTC-USD.live"]
        start_calls: list[str] = []

        async def start_stub(topic: str) -> None:
            start_calls.append(topic)

        with patch.object(zmq_bridge, "_start_zmq_subscription", new=start_stub):
            await zmq_bridge.subscribe_client(mock_websocket, topics)
        assert mock_websocket in zmq_bridge.client_subscriptions
        assert zmq_bridge.client_subscriptions[mock_websocket] == set(topics)
        for topic in topics:
            assert topic in zmq_bridge.topic_subscriptions
            assert len(zmq_bridge.topic_subscriptions[topic]) == 1
        for topic in topics:
            assert topic in zmq_bridge.topic_metrics
            assert zmq_bridge.topic_metrics[topic].active_subscribers == 1
        assert start_calls == topics

    @pytest.mark.asyncio
    async def test_unsubscribe_client(
        self, zmq_bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify client unsubscription from topic.

        Given: A client subscribed to multiple topics,
        When: Unsubscribing from one topic,
        Then: Only unsubscribed topic is removed, others remain.
        """
        await zmq_bridge.subscribe_client(
            mock_websocket, ["market.candles", "signals.kraken.BTC-USD.live"]
        )
        stop_calls: list[str] = []

        async def stop_stub(topic: str) -> None:
            stop_calls.append(topic)

        with patch.object(zmq_bridge, "_stop_zmq_subscription", new=stop_stub):
            await zmq_bridge.unsubscribe_client(mock_websocket, ["market.candles"])
        assert zmq_bridge.client_subscriptions[mock_websocket] == {"signals.kraken.BTC-USD.live"}
        assert "market.candles" not in zmq_bridge.topic_subscriptions
        assert stop_calls == ["market.candles"]

    @pytest.mark.asyncio
    async def test_disconnect_client(
        self, zmq_bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify client disconnection removes all subscriptions.

        Given: A client subscribed to multiple topics,
        When: Disconnecting the client,
        Then: Client is removed from all subscriptions.
        """
        mock_websocket.close = AsyncMock()
        topics = ["market.candles", "signals.kraken.BTC-USD.live"]
        start_calls: list[str] = []
        stop_calls: list[str] = []

        async def start_stub(topic: str) -> None:
            start_calls.append(topic)

        async def stop_stub(topic: str) -> None:
            stop_calls.append(topic)

        with (
            patch.object(zmq_bridge, "_start_zmq_subscription", new=start_stub),
            patch.object(zmq_bridge, "_stop_zmq_subscription", new=stop_stub),
        ):
            await zmq_bridge.subscribe_client(mock_websocket, topics)
            await zmq_bridge.disconnect_client(mock_websocket)
        assert mock_websocket not in zmq_bridge.client_subscriptions
        assert start_calls == topics
        assert set(stop_calls) == set(topics)


class TestZMQBridgeIntegration:
    """Integration tests for ZMQ bridge subscription flows."""

    @pytest.mark.asyncio
    async def test_full_subscription_flow(
        self, zmq_bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify complete subscribe/unsubscribe flow.

        Given: A bridge and WebSocket client,
        When: Subscribing and then unsubscribing from topics,
        Then: Client and topic state is managed correctly throughout.
        """
        topics = ["market.candles"]
        start_calls: list[str] = []
        stop_calls: list[str] = []

        async def start_stub(topic: str) -> None:
            start_calls.append(topic)

        async def stop_stub(topic: str) -> None:
            stop_calls.append(topic)

        with (
            patch.object(zmq_bridge, "_start_zmq_subscription", new=start_stub),
            patch.object(zmq_bridge, "_stop_zmq_subscription", new=stop_stub),
        ):
            await zmq_bridge.subscribe_client(mock_websocket, topics)
            assert mock_websocket in zmq_bridge.client_subscriptions
            await zmq_bridge.unsubscribe_client(mock_websocket, topics)
            assert mock_websocket not in zmq_bridge.client_subscriptions
            assert start_calls == topics
            assert stop_calls == topics

    @pytest.mark.asyncio
    async def test_subscription_error_handling(
        self, zmq_bridge: ZmqWebSocketBridgeService, mock_websocket: AsyncMock
    ) -> None:
        """Verify subscription handles ZMQ errors.

        Given: A bridge with failing ZMQ subscription,
        When: Attempting to subscribe a client,
        Then: Error is raised but client subscription is tracked.
        """
        topics = ["market.candles"]

        async def start_fail(topic: str) -> None:
            raise RuntimeError("ZMQ Error")

        with (
            patch.object(zmq_bridge, "_start_zmq_subscription", new=start_fail),
            pytest.raises(RuntimeError, match="ZMQ Error"),
        ):
            await zmq_bridge.subscribe_client(mock_websocket, topics)
        assert mock_websocket in zmq_bridge.client_subscriptions

    @pytest.mark.asyncio
    async def test_throttling_configuration(self, zmq_bridge: ZmqWebSocketBridgeService) -> None:
        """Verify all topics have throttling configuration.

        Given: A bridge with available topics,
        When: Checking topic configurations,
        Then: All configs have throttle_ms attribute >= 0.
        """
        for config in zmq_bridge.available_topics.values():
            assert hasattr(config, "throttle_ms")
            assert config.throttle_ms >= 0

    @pytest.mark.asyncio
    async def test_websocket_error_handling(self, zmq_bridge: ZmqWebSocketBridgeService) -> None:
        """Verify WebSocket send errors disconnect broken clients.

        Given: A subscribed client that raises exception on send,
        When: Forwarding a message to the client,
        Then: Client is disconnected via disconnect_client.
        """
        mock_websocket = AsyncMock(spec=WebSocket)
        topic = "market.candles"
        await zmq_bridge.subscribe_client(mock_websocket, [topic])
        mock_websocket.send_text.side_effect = Exception("Connection closed")
        subscription = TopicSubscriptionModel(websocket=mock_websocket, throttle_ms=100)
        zmq_bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
        valid_candle_payload = json.dumps(
            {
                "type": "candle",
                "instrument": "BTC-USD",
                "exchange": "kraken",
                "timeframe": "1m",
                "open": 50000.0,
                "high": 50100.0,
                "low": 49900.0,
                "close": 50050.0,
                "volume": 100.0,
                "timestamp": "2024-01-01T00:00:00+00:00",
            }
        )
        zmq_bridge.disconnect_client = AsyncMock()
        await zmq_bridge._forward_to_clients(topic, topic, valid_candle_payload)
        zmq_bridge.disconnect_client.assert_awaited_once_with(mock_websocket)


class TestZMQBridgeHelperMethods:
    """Tests for ZMQ bridge helper methods."""

    def test_topic_configuration_categories(
        self, mock_connection_manager: MagicMock, mock_settings: AppSettings
    ) -> None:
        """Verify topic configurations are categorized correctly.

        Given: A topic registry with various topic categories,
        When: Creating a ZMQ bridge,
        Then: Topics are registered in available_topics by category.
        """
        with (
            patch("snapper.interface.websocket.bridge.get_settings", return_value=mock_settings),
            patch("snapper.interface.websocket.bridge.TOPIC_REGISTRY") as mock_registry,
        ):
            mock_registry.__iter__ = MagicMock(
                return_value=iter(
                    [
                        MagicMock(pattern="market.", category="market", throttle_ms=100),
                        MagicMock(pattern="signals.", category="trade", throttle_ms=200),
                        MagicMock(pattern="strategy.", category="strategy", throttle_ms=300),
                        MagicMock(pattern="system.heartbeats.", category="system", throttle_ms=400),
                        MagicMock(pattern="unknown.", category="unknown", throttle_ms=500),
                    ]
                )
            )
            bridge = ZmqWebSocketBridgeService(mock_connection_manager)
            assert "market." in bridge.available_topics
            assert "signals." in bridge.available_topics
            assert "strategy." in bridge.available_topics
            assert "system.heartbeats." in bridge.available_topics


class TestZMQBridgePublicInterface:
    """Tests for ZMQ bridge public interface methods."""

    @pytest.mark.asyncio
    async def test_concurrent_subscriptions(self, zmq_bridge: ZmqWebSocketBridgeService) -> None:
        """Verify concurrent subscriptions are handled correctly.

        Given: Multiple WebSocket clients,
        When: Subscribing all clients to same topic concurrently,
        Then: All subscriptions are tracked with correct subscriber count.
        """
        clients = [AsyncMock(spec=WebSocket) for _ in range(5)]
        topic = "market.candles"
        tasks = [zmq_bridge.subscribe_client(client, [topic]) for client in clients]
        await asyncio.gather(*tasks)
        assert len(zmq_bridge.topic_subscriptions[topic]) == 5
        assert zmq_bridge.topic_metrics[topic].active_subscribers == 5

    @pytest.mark.asyncio
    async def test_subscription_state_consistency(
        self, zmq_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify subscription state consistency after partial unsubscribe.

        Given: A client subscribed to multiple topics,
        When: Unsubscribing from one topic,
        Then: State remains consistent for remaining subscriptions.
        """
        client = AsyncMock(spec=WebSocket)
        topics = ["market.candles", "signals.kraken.BTC-USD.live", "strategy.signals"]
        await zmq_bridge.subscribe_client(client, topics)
        assert client in zmq_bridge.client_subscriptions
        assert zmq_bridge.client_subscriptions[client] == set(topics)
        for topic in topics:
            assert topic in zmq_bridge.topic_subscriptions
            assert topic in zmq_bridge.topic_metrics
            assert zmq_bridge.topic_metrics[topic].active_subscribers == 1
        await zmq_bridge.unsubscribe_client(client, ["market.candles"])
        remaining = {"signals.kraken.BTC-USD.live", "strategy.signals"}
        assert zmq_bridge.client_subscriptions[client] == remaining
        assert "market.candles" not in zmq_bridge.topic_subscriptions

    @pytest.mark.asyncio
    async def test_edge_case_operations(self, zmq_bridge: ZmqWebSocketBridgeService) -> None:
        """Verify bridge handles edge case operations gracefully.

        Given: A bridge with no active subscriptions,
        When: Attempting unsubscribe/disconnect on untracked client,
        Then: Operations complete without errors.
        """
        client = AsyncMock(spec=WebSocket)
        await zmq_bridge.unsubscribe_client(client, ["market.candles"])
        assert client not in zmq_bridge.client_subscriptions
        await zmq_bridge.disconnect_client(client)
        assert client not in zmq_bridge.client_subscriptions
        await zmq_bridge.subscribe_client(client, [])

    @pytest.mark.asyncio
    async def test_topic_subscription_cleanup(self, zmq_bridge: ZmqWebSocketBridgeService) -> None:
        """Verify ZMQ subscription is stopped when last subscriber leaves.

        Given: A single client subscribed to a topic,
        When: Client unsubscribes from the topic,
        Then: ZMQ subscription is stopped for that topic.
        """
        client = AsyncMock(spec=WebSocket)
        topic = "market.candles"
        await zmq_bridge.subscribe_client(client, [topic])
        assert topic in zmq_bridge.topic_subscriptions
        stop_calls: list[str] = []

        async def stop_stub(stop_topic: str) -> None:
            stop_calls.append(stop_topic)

        with patch.object(zmq_bridge, "_stop_zmq_subscription", new=stop_stub):
            await zmq_bridge.unsubscribe_client(client, [topic])
            assert stop_calls == [topic]
        assert topic not in zmq_bridge.topic_subscriptions


def make_tick_payload_json() -> str:
    """Create JSON tick payload for testing."""
    return json.dumps(
        {
            "type": "tick",
            "instrument": "BTC-USD",
            "exchange": "kraken",
            "bid": 50000.0,
            "ask": 50001.0,
            "last": 50000.5,
            "volume": 1234.5,
            "timestamp": datetime.now(tz=UTC).isoformat(),
        }
    )


class TestZMQForwardToClients:
    """Tests for ZMQ bridge _forward_to_clients method."""

    @pytest.fixture
    def bridge(self) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge with empty subscriptions."""
        mock_connection_manager = MagicMock()
        bridge = ZmqWebSocketBridgeService(mock_connection_manager)
        bridge.topic_subscriptions = {}
        bridge.topic_metrics = {}
        return bridge

    @pytest.mark.asyncio
    async def test_forward_to_clients_no_subscriptions(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify forwarding to empty subscriptions is no-op.

        Given: A bridge with no subscriptions for a topic,
        When: Forwarding a message to clients,
        Then: No errors occur and method completes.
        """
        topic = "market.kraken.BTC-USD.ticks"
        received_topic = "market.kraken.BTC-USD.ticks"
        payload_json = make_tick_payload_json()
        assert topic not in bridge.topic_subscriptions
        await bridge._forward_to_clients(topic, received_topic, payload_json)

    @pytest.mark.asyncio
    async def test_forward_to_clients_with_throttling(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify throttling applies correctly to subscriptions.

        Given: Two subscriptions with different throttle timings,
        When: Forwarding a message,
        Then: Throttled subscription skips, non-throttled receives message.
        """
        topic = "market.kraken.BTC-USD.ticks"
        received_topic = "market.kraken.BTC-USD.ticks"
        payload_json = make_tick_payload_json()
        mock_ws1 = AsyncMock()
        mock_ws2 = AsyncMock()
        current_time = time.time()
        subscription1 = TopicSubscriptionModel(
            websocket=mock_ws1,
            throttle_ms=1000,
            last_sent=current_time - 0.5,
            client_id="client1",
        )
        subscription2 = TopicSubscriptionModel(
            websocket=mock_ws2,
            throttle_ms=500,
            last_sent=current_time - 1.0,
            client_id="client2",
        )
        bridge.topic_subscriptions[topic] = {
            subscription1.websocket: subscription1,
            subscription2.websocket: subscription2,
        }
        bridge.topic_metrics[topic] = MagicMock()
        bridge.topic_metrics[topic].throttled_count = 0
        bridge.topic_metrics[topic].forwarded_count = 0
        await bridge._forward_to_clients(topic, received_topic, payload_json)
        assert mock_ws1.send_text.call_count == 0
        assert mock_ws2.send_text.call_count == 1
        assert bridge.topic_metrics[topic].throttled_count == 1
        assert bridge.topic_metrics[topic].forwarded_count == 1
        sent_message = mock_ws2.send_text.call_args[0][0]
        assert sent_message == payload_json
        assert subscription2.last_sent >= current_time

    @pytest.mark.asyncio
    async def test_forward_to_clients_websocket_error(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify WebSocket errors trigger client disconnection.

        Given: A subscription with WebSocket that throws on send,
        When: Forwarding a message to the client,
        Then: Client is disconnected and warning is logged.
        """
        topic = "market.kraken.BTC-USD.ticks"
        received_topic = "market.kraken.BTC-USD.ticks"
        payload_json = make_tick_payload_json()
        mock_ws = AsyncMock()
        mock_ws.send_text.side_effect = Exception("WebSocket closed")
        subscription = TopicSubscriptionModel(
            websocket=mock_ws,
            throttle_ms=0,
            last_sent=0,
            client_id="client1",
        )
        bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
        bridge.topic_metrics[topic] = MagicMock()
        bridge.topic_metrics[topic].throttled_count = 0
        bridge.topic_metrics[topic].forwarded_count = 0
        with (
            patch.object(bridge, "disconnect_client", new_callable=AsyncMock) as mock_disconnect,
            patch("snapper.interface.websocket.bridge.logger") as mock_logger,
        ):
            await bridge._forward_to_clients(topic, received_topic, payload_json)
        mock_logger.warning.assert_called_once()
        assert "Failed to send message to client client1" in mock_logger.warning.call_args[0][0]
        mock_disconnect.assert_called_once_with(mock_ws)
        assert bridge.topic_metrics[topic].forwarded_count == 0

    @pytest.mark.asyncio
    async def test_forward_to_clients_no_metrics(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Verify forwarding works without metrics tracking.

        Given: A subscription without topic metrics initialized,
        When: Forwarding a message,
        Then: Message is sent successfully.
        """
        topic = "market.kraken.BTC-USD.ticks"
        received_topic = "market.kraken.BTC-USD.ticks"
        payload_json = make_tick_payload_json()
        mock_ws = AsyncMock()
        subscription = TopicSubscriptionModel(
            websocket=mock_ws,
            throttle_ms=0,
            last_sent=0,
            client_id="client1",
        )
        bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
        await bridge._forward_to_clients(topic, received_topic, payload_json)
        mock_ws.send_text.assert_called_once()
        sent_message = mock_ws.send_text.call_args[0][0]
        assert sent_message == payload_json

    @pytest.mark.asyncio
    async def test_forward_to_clients_multiple_clients(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify message forwarded to all subscribed clients.

        Given: Multiple clients subscribed to a topic,
        When: Forwarding a message,
        Then: All clients receive the message and metrics updated.
        """
        topic = "market.kraken.BTC-USD.ticks"
        received_topic = "market.kraken.BTC-USD.ticks"
        payload_json = make_tick_payload_json()
        mock_ws1 = AsyncMock()
        mock_ws2 = AsyncMock()
        mock_ws3 = AsyncMock()
        subscriptions = [
            TopicSubscriptionModel(
                websocket=mock_ws1, throttle_ms=0, last_sent=0, client_id="client1"
            ),
            TopicSubscriptionModel(
                websocket=mock_ws2, throttle_ms=0, last_sent=0, client_id="client2"
            ),
            TopicSubscriptionModel(
                websocket=mock_ws3, throttle_ms=0, last_sent=0, client_id="client3"
            ),
        ]
        bridge.topic_subscriptions[topic] = {sub.websocket: sub for sub in subscriptions}
        bridge.topic_metrics[topic] = MagicMock()
        bridge.topic_metrics[topic].throttled_count = 0
        bridge.topic_metrics[topic].forwarded_count = 0
        await bridge._forward_to_clients(topic, received_topic, payload_json)
        mock_ws1.send_text.assert_called_once()
        mock_ws2.send_text.assert_called_once()
        mock_ws3.send_text.assert_called_once()
        assert bridge.topic_metrics[topic].throttled_count == 0
        assert bridge.topic_metrics[topic].forwarded_count == 3
        for subscription in subscriptions:
            assert subscription.last_sent > 0


@pytest.fixture
def mock_connection_manager_v2() -> MagicMock:
    """Provide mock connection manager (v2)."""
    return MagicMock()


@pytest.fixture
def mock_websocket_v2() -> MagicMock:
    """Provide mock WebSocket (v2)."""
    ws = MagicMock(spec=WebSocket)
    ws.send_text = AsyncMock()
    return ws


@pytest.fixture
def mock_settings_v2() -> AppSettings:
    """Provide mock AppSettings with extended ZMQ config (v2)."""
    settings = MagicMock(spec=AppSettings)
    settings.zmq_enable_broker = False
    settings.zmq_market_url = "tcp://127.0.0.1:5555"
    settings.zmq_trade_url = "tcp://127.0.0.1:5556"
    settings.zmq_strategy_url = "tcp://127.0.0.1:5557"
    settings.zmq_heartbeat_url = "tcp://127.0.0.1:5558"
    settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
    settings.zmq_heartbeat_interval_ms = 1000
    return settings


@pytest.fixture
def zmq_bridge_v2(
    mock_connection_manager: MagicMock, mock_settings: AppSettings
) -> Generator[ZmqWebSocketBridgeService]:
    """Provide ZMQ bridge generator (v2)."""
    with (
        patch("snapper.interface.websocket.bridge.get_settings", return_value=mock_settings),
        patch("zmq.asyncio.Context") as mock_context_class,
    ):
        mock_context = MagicMock()
        mock_context_class.return_value = mock_context
        bridge = ZmqWebSocketBridgeService(mock_connection_manager)
        bridge.context = mock_context
        yield bridge


class TestZMQWebSocketBridgeCore:
    """Core tests for ZmqWebSocketBridgeService subscription management."""

    @pytest.mark.asyncio
    async def test_subscribe_client_new_topic(
        self, zmq_bridge: ZmqWebSocketBridgeService, mock_websocket: MagicMock
    ) -> None:
        """Verify subscribing client to new topics.

        Given: A bridge and WebSocket client,
        When: Subscribing client to new topics,
        Then: Subscriptions are created and ZMQ subscriptions started.
        """
        topics = ["market.", "signals.kraken.BTC-USD.live"]
        with patch.object(zmq_bridge, "_start_zmq_subscription") as mock_start:
            await zmq_bridge.subscribe_client(mock_websocket, topics)
        assert mock_websocket in zmq_bridge.client_subscriptions
        assert zmq_bridge.client_subscriptions[mock_websocket] == set(topics)
        for topic in topics:
            assert topic in zmq_bridge.topic_subscriptions
            assert len(zmq_bridge.topic_subscriptions[topic]) == 1
            assert mock_websocket in zmq_bridge.topic_subscriptions[topic]
        for topic in topics:
            assert topic in zmq_bridge.topic_metrics
            assert zmq_bridge.topic_metrics[topic].active_subscribers == 1
        assert mock_start.call_count == 2

    @pytest.mark.asyncio
    async def test_subscribe_client_existing_client(
        self, zmq_bridge: ZmqWebSocketBridgeService, mock_websocket: MagicMock
    ) -> None:
        """Verify adding subscription to existing client.

        Given: A client already subscribed to one topic,
        When: Subscribing same client to additional topic,
        Then: Both topics are in client's subscriptions.
        """
        await zmq_bridge.subscribe_client(mock_websocket, ["market."])
        with patch.object(zmq_bridge, "_start_zmq_subscription") as mock_start:
            await zmq_bridge.subscribe_client(mock_websocket, ["signals.kraken.BTC-USD.live"])
        assert zmq_bridge.client_subscriptions[mock_websocket] == {
            "market.",
            "signals.kraken.BTC-USD.live",
        }
        mock_start.assert_called_once_with("signals.kraken.BTC-USD.live")

    @pytest.mark.asyncio
    async def test_subscribe_client_existing_topic(
        self, zmq_bridge: ZmqWebSocketBridgeService, mock_websocket: MagicMock
    ) -> None:
        """Verify second client subscribing to existing topic.

        Given: A topic with one subscriber,
        When: Second client subscribes to same topic,
        Then: Both clients tracked, no new ZMQ subscription started.
        """
        mock_websocket2 = MagicMock(spec=WebSocket)
        await zmq_bridge.subscribe_client(mock_websocket, ["market."])
        with patch.object(zmq_bridge, "_start_zmq_subscription") as mock_start:
            await zmq_bridge.subscribe_client(mock_websocket2, ["market."])
        assert len(zmq_bridge.topic_subscriptions["market."]) == 2
        assert zmq_bridge.topic_metrics["market."].active_subscribers == 2
        mock_start.assert_not_called()

    @pytest.mark.asyncio
    async def test_unsubscribe_client(
        self, zmq_bridge: ZmqWebSocketBridgeService, mock_websocket: MagicMock
    ) -> None:
        """Verify client unsubscription removes from topic.

        Given: A client subscribed to multiple topics,
        When: Unsubscribing from one topic,
        Then: Topic subscription stopped, other topic remains.
        """
        await zmq_bridge.subscribe_client(
            mock_websocket, ["market.", "signals.kraken.BTC-USD.live"]
        )
        with patch.object(zmq_bridge, "_stop_zmq_subscription") as mock_stop:
            await zmq_bridge.unsubscribe_client(mock_websocket, ["market."])
        assert zmq_bridge.client_subscriptions[mock_websocket] == {"signals.kraken.BTC-USD.live"}
        assert "market." not in zmq_bridge.topic_subscriptions
        mock_stop.assert_called_once_with("market.")

    @pytest.mark.asyncio
    async def test_unsubscribe_client_with_other_subscribers(
        self, zmq_bridge: ZmqWebSocketBridgeService, mock_websocket: MagicMock
    ) -> None:
        """Verify unsubscribe keeps topic alive if others subscribed.

        Given: Two clients subscribed to same topic,
        When: One client unsubscribes,
        Then: Topic remains with one subscriber, ZMQ not stopped.
        """
        mock_websocket2 = MagicMock(spec=WebSocket)
        await zmq_bridge.subscribe_client(mock_websocket, ["market."])
        await zmq_bridge.subscribe_client(mock_websocket2, ["market."])
        with patch.object(zmq_bridge, "_stop_zmq_subscription") as mock_stop:
            await zmq_bridge.unsubscribe_client(mock_websocket, ["market."])
        assert len(zmq_bridge.topic_subscriptions["market."]) == 1
        assert zmq_bridge.topic_metrics["market."].active_subscribers == 1
        mock_stop.assert_not_called()

    @pytest.mark.asyncio
    async def test_unsubscribe_client_not_subscribed(
        self, zmq_bridge: ZmqWebSocketBridgeService, mock_websocket: MagicMock
    ) -> None:
        """Verify unsubscribe handles untracked client gracefully.

        Given: A client not tracked in subscriptions,
        When: Attempting to unsubscribe,
        Then: No error occurs, client remains not tracked.
        """
        await zmq_bridge.unsubscribe_client(mock_websocket, ["market."])
        assert mock_websocket not in zmq_bridge.client_subscriptions

    @pytest.mark.asyncio
    async def test_disconnect_client(
        self, zmq_bridge: ZmqWebSocketBridgeService, mock_websocket: MagicMock
    ) -> None:
        """Verify disconnect removes client from all topics.

        Given: A client subscribed to multiple topics,
        When: Disconnecting the client,
        Then: Unsubscribe called with all client's topics.
        """
        await zmq_bridge.subscribe_client(
            mock_websocket, ["market.", "signals.kraken.BTC-USD.live"]
        )
        mock_unsub = AsyncMock()
        with patch.object(zmq_bridge, "unsubscribe_client", new=mock_unsub):
            await zmq_bridge.disconnect_client(mock_websocket)
        mock_unsub.assert_called_once()
        call_args = mock_unsub.call_args[0]
        assert call_args[0] == mock_websocket
        assert set(call_args[1]) == {"market.", "signals.kraken.BTC-USD.live"}

    @pytest.mark.asyncio
    async def test_disconnect_client_not_tracked(
        self, zmq_bridge: ZmqWebSocketBridgeService, mock_websocket: MagicMock
    ) -> None:
        """Verify disconnect handles untracked client gracefully.

        Given: A client not tracked in subscriptions,
        When: Attempting to disconnect,
        Then: No error occurs, client remains not tracked.
        """
        await zmq_bridge.disconnect_client(mock_websocket)
        assert mock_websocket not in zmq_bridge.client_subscriptions


TEST_TIMEOUT = 5.0


@pytest.fixture
def mock_settings_v2_v2() -> AppSettings:
    """Provide mock AppSettings with collection config."""
    settings = MagicMock(spec=AppSettings)
    settings.ZMQ_COLLECT_PORT = 5555
    settings.ZMQ_HOST = "127.0.0.1"
    settings.ZMQ_TIMEOUT_MS = 1000
    settings.enable_collection = True
    settings.zmq_enable_broker = False
    settings.zmq_market_url = "tcp://127.0.0.1:5555"
    settings.zmq_trade_url = "tcp://127.0.0.1:5556"
    settings.zmq_strategy_url = "tcp://127.0.0.1:5557"
    settings.zmq_heartbeat_url = "tcp://127.0.0.1:5558"
    settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
    settings.zmq_heartbeat_interval_ms = 1000
    return settings


@pytest.fixture
def mock_connection_manager_v2_v2() -> MagicMock:
    """Provide mock connection manager (v2_v2)."""
    return MagicMock()


@pytest.fixture
def zmq_bridge_v2_v2(
    mock_connection_manager: MagicMock, mock_settings: AppSettings
) -> Generator[ZmqWebSocketBridgeService]:
    """Provide ZMQ bridge generator (v2_v2)."""
    with (
        patch("snapper.interface.websocket.bridge.get_settings", return_value=mock_settings),
        patch("zmq.asyncio.Context") as mock_context_class,
    ):
        mock_context = MagicMock()
        mock_context_class.return_value = mock_context
        bridge = ZmqWebSocketBridgeService(mock_connection_manager)
        bridge.context = mock_context
        yield bridge


@pytest.fixture
def mock_websocket_v2_v2() -> AsyncMock:
    """Provide async mock WebSocket (v2_v2)."""
    websocket = AsyncMock(spec=WebSocket)
    websocket.send_text = AsyncMock()
    websocket.receive_text = AsyncMock()
    websocket.close = AsyncMock()
    return websocket


class TestZMQBridgeAdditionalCoverage:
    """Additional coverage tests for ZmqWebSocketBridgeService."""

    @pytest.mark.asyncio
    async def test_subscribe_client_new_topic(self, zmq_bridge: ZmqWebSocketBridgeService) -> None:
        """Verify subscribing to a completely new topic.

        Given: A bridge without any subscriptions,
        When: Subscribing a client to a new topic,
        Then: Topic subscription and client tracking are created.
        """
        mock_websocket = AsyncMock(spec=WebSocket)
        topic = "test.new.topic"
        with patch.object(zmq_bridge, "_start_zmq_subscription") as mock_start:
            await zmq_bridge.subscribe_client(mock_websocket, [topic])
        assert topic in zmq_bridge.topic_subscriptions
        assert len(zmq_bridge.topic_subscriptions[topic]) == 1
        assert mock_websocket in zmq_bridge.topic_subscriptions[topic]
        assert mock_websocket in zmq_bridge.client_subscriptions
        assert topic in zmq_bridge.client_subscriptions[mock_websocket]
        mock_start.assert_called_once_with(topic)

    @pytest.mark.asyncio
    async def test_unsubscribe_client_existing_topic(
        self, zmq_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify unsubscribing removes topic when last subscriber.

        Given: A client as sole subscriber to a topic,
        When: Unsubscribing from the topic,
        Then: Topic is removed and ZMQ subscription stopped.
        """
        mock_websocket = AsyncMock(spec=WebSocket)
        topic = "market.candles"
        await zmq_bridge.subscribe_client(mock_websocket, [topic])
        with patch.object(zmq_bridge, "_stop_zmq_subscription") as mock_stop:
            await zmq_bridge.unsubscribe_client(mock_websocket, [topic])
        assert topic not in zmq_bridge.topic_subscriptions
        if mock_websocket in zmq_bridge.client_subscriptions:
            assert len(zmq_bridge.client_subscriptions[mock_websocket]) == 0
        mock_stop.assert_called_once_with(topic)

    @pytest.mark.asyncio
    async def test_start_blocks_until_stop(self, zmq_bridge: ZmqWebSocketBridgeService) -> None:
        """Verify bridge start blocks until stop is called.

        Given: A bridge with no context,
        When: Starting the bridge and calling stop,
        Then: Start task completes after stop is called.
        """
        zmq_bridge.context = None
        start_task = asyncio.create_task(zmq_bridge.start())
        await asyncio.sleep(0)
        assert not start_task.done()
        await zmq_bridge.stop()
        await asyncio.wait_for(start_task, timeout=0.1)

    @pytest.mark.asyncio
    async def test_disconnect_client_with_subscriptions(
        self, zmq_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify disconnect unsubscribes from all client topics.

        Given: A client subscribed to multiple topics,
        When: Disconnecting the client,
        Then: Unsubscribe is called with all subscribed topics.
        """
        mock_websocket = AsyncMock(spec=WebSocket)
        topics = ["market.candles", "signals.kraken.BTC-USD.live"]
        await zmq_bridge.subscribe_client(mock_websocket, topics)
        with patch.object(zmq_bridge, "unsubscribe_client") as mock_unsub:
            await zmq_bridge.disconnect_client(mock_websocket)
        mock_unsub.assert_called_once()
        call_args = mock_unsub.call_args[0]
        assert call_args[0] == mock_websocket
        assert set(call_args[1]) == set(topics)

    @pytest.mark.asyncio
    async def test_start_zmq_subscription_creates_socket(
        self, zmq_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify ZMQ subscription creates socket and task.

        Given: A bridge with ZMQ context,
        When: Starting ZMQ subscription for a topic,
        Then: Socket is created and subscription task started.
        """
        topic = "market.candles"
        mock_socket = MagicMock()
        mock_zmq_loop = MagicMock(return_value=None)
        with (
            patch.object(
                zmq_bridge.context, "socket", return_value=mock_socket
            ) as mock_socket_method,
            patch.object(zmq_bridge, "_zmq_subscription_loop", new=mock_zmq_loop),
        ):
            mock_task = MagicMock()
            mock_task.done.return_value = False
            with patch("asyncio.create_task", return_value=mock_task):
                await zmq_bridge._start_zmq_subscription(topic)
        mock_socket_method.assert_called_once()
        assert topic in zmq_bridge.zmq_subscribers
        assert topic in zmq_bridge.subscriber_tasks

    @pytest.mark.asyncio
    async def test_stop_zmq_subscription_cleanup(
        self, zmq_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify stopping ZMQ subscription cleans up resources.

        Given: A bridge with active ZMQ subscription,
        When: Stopping the subscription,
        Then: Socket is closed, task cancelled, and removed from tracking.
        """
        topic = "market"
        mock_socket = MagicMock()

        async def dummy_task() -> None:
            await asyncio.sleep(10)

        mock_task = asyncio.create_task(dummy_task())
        zmq_bridge.zmq_subscribers[topic] = mock_socket
        zmq_bridge.subscriber_tasks[topic] = mock_task
        await zmq_bridge._stop_zmq_subscription(topic)
        assert topic not in zmq_bridge.zmq_subscribers
        assert topic not in zmq_bridge.subscriber_tasks
        assert mock_task.cancelled()
        mock_socket.close.assert_called_once()

    @pytest.mark.asyncio
    async def test_forward_to_clients_success(self, zmq_bridge: ZmqWebSocketBridgeService) -> None:
        """Verify message forwarded to all subscribed WebSockets.

        Given: Multiple WebSockets subscribed to a topic,
        When: Forwarding a message,
        Then: All WebSockets receive the message.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        zmq_topic = "market.kraken.BTC-USD.candles.1m"
        message_str = '{"type":"tick","instrument":"BTC-USD","exchange":"kraken","timestamp":"2024-01-01T00:00:00+00:00"}'
        mock_ws1 = AsyncMock(spec=WebSocket)
        mock_ws2 = AsyncMock(spec=WebSocket)
        zmq_bridge.topic_subscriptions[topic] = {
            mock_ws1: TopicSubscriptionModel(websocket=mock_ws1),
            mock_ws2: TopicSubscriptionModel(websocket=mock_ws2),
        }
        await zmq_bridge._forward_to_clients(topic, zmq_topic, message_str)
        for ws in [mock_ws1, mock_ws2]:
            ws.send_text.assert_called_once_with(message_str)

    @pytest.mark.asyncio
    async def test_forward_to_clients_throttled(
        self, zmq_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify throttled subscriptions skip message.

        Given: A subscription that was recently sent to,
        When: Forwarding another message within throttle window,
        Then: Message is not sent to throttled WebSocket.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        zmq_topic = "market.kraken.BTC-USD.candles.1m"
        message_str = '{"type":"tick","instrument":"BTC-USD"}'
        throttle_ms = 1000
        mock_websocket = AsyncMock(spec=WebSocket)
        subscription = TopicSubscriptionModel(websocket=mock_websocket, throttle_ms=throttle_ms)
        subscription.last_sent = time.time()
        zmq_bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
        await zmq_bridge._forward_to_clients(topic, zmq_topic, message_str)
        mock_websocket.send_text.assert_not_called()

    @pytest.mark.asyncio
    async def test_forward_to_clients_error_handling_disconnects(
        self, zmq_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify error handling disconnects failed client.

        Given: A subscription with WebSocket that fails on send,
        When: Forwarding a message,
        Then: Client is disconnected via disconnect_client.
        """
        topic = "market.kraken.BTC-USD.candles.1m"
        zmq_topic = "market.kraken.BTC-USD.candles.1m"
        message_str = '{"type":"tick","instrument":"BTC-USD"}'
        throttle_ms = 100
        mock_websocket = AsyncMock(spec=WebSocket)
        subscription = TopicSubscriptionModel(websocket=mock_websocket, throttle_ms=throttle_ms)
        zmq_bridge.topic_subscriptions[topic] = {subscription.websocket: subscription}
        mock_websocket.send_text.side_effect = Exception("Send failed")
        zmq_bridge.disconnect_client = AsyncMock()
        await zmq_bridge._forward_to_clients(topic, zmq_topic, message_str)
        zmq_bridge.disconnect_client.assert_awaited_once_with(mock_websocket)

    @pytest.mark.asyncio
    async def test_client_subscription_edge_cases(
        self, zmq_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify subscription edge cases are handled.

        Given: A client subscribed to a topic,
        When: Subscribing again or unsubscribing from unknown topic,
        Then: Operations complete without errors and the dict-of-dict
        subscription model deduplicates by websocket (same client
        cannot be registered twice on the same topic).
        """
        mock_websocket = AsyncMock(spec=WebSocket)
        topic = "signals.kraken.BTC-USD.live"
        await zmq_bridge.subscribe_client(mock_websocket, [topic])
        initial_count = len(zmq_bridge.topic_subscriptions[topic])
        await zmq_bridge.subscribe_client(mock_websocket, [topic])
        assert len(zmq_bridge.topic_subscriptions[topic]) == initial_count
        assert len(zmq_bridge.client_subscriptions[mock_websocket]) == 1
        await zmq_bridge.unsubscribe_client(mock_websocket, ["strategy.signals"])
        assert topic in zmq_bridge.topic_subscriptions
        assert topic in zmq_bridge.client_subscriptions[mock_websocket]

    @pytest.mark.asyncio
    async def test_metrics_tracking(self, zmq_bridge: ZmqWebSocketBridgeService) -> None:
        """Verify metrics are tracked through subscription lifecycle.

        Given: A bridge with topic subscriptions,
        When: Subscribing and unsubscribing a client,
        Then: Topic subscriptions are tracked correctly.
        """
        topic = "market.candles"
        mock_websocket = AsyncMock(spec=WebSocket)
        await zmq_bridge.subscribe_client(mock_websocket, [topic])
        assert topic in zmq_bridge.topic_subscriptions
        assert len(zmq_bridge.topic_subscriptions[topic]) == 1
        await zmq_bridge.unsubscribe_client(mock_websocket, [topic])
        assert topic not in zmq_bridge.topic_subscriptions


class TestZmqWsBridgeE2ESmoke:
    """End-to-end smoke tests for ZMQ WebSocket bridge."""

    @pytest.fixture
    def bridge_with_context(self) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge with mocked context."""
        with patch("snapper.interface.websocket.bridge.get_settings") as mock_settings:
            mock_settings.return_value.zmq_broker_xpub = "tcp://localhost:5556"
            mock_settings.return_value.zmq_publisher = "tcp://localhost:5555"
            bridge = ZmqWebSocketBridgeService(connection_manager=MagicMock())
            bridge.context = MagicMock(spec=zmq.asyncio.Context)
            return bridge

    @pytest.fixture
    def admin_auth_patch(self) -> Generator[MagicMock]:
        """Patch WebSocketAuthManager so the scope filter sees an ADMIN principal.

        The bypass keeps these passthrough/backpressure tests focused on
        transport behavior rather than RBAC for ``orders.events.*`` frames.
        """
        admin_principal = AuthPrincipal(
            username="test-admin",
            role=UserRole.ADMIN,
            user_public_id="user-admin-1",
            operator_public_ids=[],
        )
        manager_stub = MagicMock()
        manager_stub.get_authenticated_user.return_value = admin_principal
        with patch("snapper.interface.websocket.bridge.WebSocketAuthManager") as mock_manager_cls:
            mock_manager_cls.get_instance.return_value = manager_stub
            yield manager_stub

    @pytest.mark.asyncio
    async def test_raw_json_passthrough_for_fills(
        self,
        bridge_with_context: ZmqWebSocketBridgeService,
        admin_auth_patch: MagicMock,
    ) -> None:
        """Verify execution data JSON is passed through unchanged.

        Given: A subscription for executions topic,
        When: Forwarding an ExecutionData as JSON,
        Then: Raw JSON is sent to WebSocket without modification.
        """
        mock_ws = AsyncMock()
        mock_ws.send_text = AsyncMock()
        topic = "orders.events."
        bridge_with_context.topic_subscriptions[topic] = {
            mock_ws: TopicSubscriptionModel(
                websocket=mock_ws,
                throttle_ms=0,
                client_id="test-client",
            )
        }
        bridge_with_context.topic_metrics[topic] = MagicMock()
        bridge_with_context.topic_metrics[topic].forwarded_count = 0
        fill = ExecutionData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            trade_id="trade-1",
            exchange_order_id="exec-1",
            client_order_id="order-123",
            exchange="kraken",
            instrument="BTC-USD",
            side="buy",
            size=0.5,
            price=50000.0,
            last_size=0.5,
            last_price=50000.0,
            fee=5.0,
            fee_asset="USD",
            status="filled",
            executed_at=datetime(2024, 1, 1, tzinfo=UTC),
            wallet_public_id="wallet-test-1",
        )
        raw_json = fill.model_dump_json()
        await bridge_with_context._forward_to_clients(
            topic, "orders.events.kraken.BTC-USD.executed", raw_json
        )
        mock_ws.send_text.assert_called_once_with(raw_json)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("mode", ["live", "paper"])
    async def test_raw_json_passthrough_for_orders(
        self,
        bridge_with_context: ZmqWebSocketBridgeService,
        admin_auth_patch: MagicMock,
        mode: str,
    ) -> None:
        """Check order fan-out during a rolling web upgrade.

        Given: A legacy tab and a new tab sharing the same order subscription.
        When: The bridge forwards a live default or a simulated order status.
        Then: Only the first tab gets the legacy field set and the second gets
            the original frame byte for byte, regardless of earlier projections.
        """
        legacy = AsyncMock()
        legacy.query_params = {}
        mock_ws = AsyncMock()
        mock_ws.query_params = {"order_terms": "1"}
        mock_ws.send_text = AsyncMock()
        topic = "orders.events."
        bridge_with_context.topic_subscriptions[topic] = {
            legacy: TopicSubscriptionModel(
                websocket=legacy,
                throttle_ms=0,
                client_id="legacy",
            ),
            mock_ws: TopicSubscriptionModel(
                websocket=mock_ws,
                throttle_ms=0,
                client_id="test-client",
            ),
        }
        bridge_with_context.topic_metrics[topic] = MagicMock()
        bridge_with_context.topic_metrics[topic].forwarded_count = 0
        order = OrderData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange_order_id=None,
            client_order_id="order-789",
            instrument="BTC-USD",
            exchange="kraken",
            mode=ExecutionModeEnum.PAPER if mode == "paper" else ExecutionModeEnum.LIVE,
            post_only=mode == "paper",
            side="sell",
            size=1.0,
            price=51000.0,
            order_type="limit",
            status="accepted",
            filled_size=0.0,
            created_at=datetime(2024, 1, 1, tzinfo=UTC),
            wallet_public_id="wallet-test-1",
        )
        raw_json = order.model_dump_json()
        await bridge_with_context._forward_to_clients(
            topic, "orders.events.kraken.BTC-USD.accepted", raw_json
        )
        legacy.send_text.assert_awaited_once()
        assert json.loads(legacy.send_text.call_args.args[0]) == order.model_dump(
            mode="json", exclude={"post_only", "inert_flags"}
        )
        mock_ws.send_text.assert_called_once_with(raw_json)


class TestPatternMatching:
    """Tests for ZMQ topic pattern matching functionality."""

    @pytest.fixture
    def bridge(self) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge with default patterns."""
        with patch("snapper.interface.websocket.bridge.get_settings") as mock_settings:
            mock_settings.return_value.zmq_broker_xpub = "tcp://localhost:5556"
            mock_settings.return_value.zmq_publisher = "tcp://localhost:5555"
            return ZmqWebSocketBridgeService(connection_manager=MagicMock())

    def test_executions_pattern_matches_fill_topics(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify orders.events pattern matches fill topics.

        Given: A bridge with orders.events pattern configured,
        When: Finding matching pattern for fill topic,
        Then: Returns config with orders.events pattern.
        """
        config = bridge._find_matching_pattern("orders.events.kraken.BTC-USD.executed")
        assert config is not None
        assert config.pattern == "orders.events."

    def test_orders_pattern_matches_status_topics(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Verify orders.events pattern matches status topics.

        Given: A bridge with orders.events pattern configured,
        When: Finding matching pattern for status topic,
        Then: Returns config with orders.events pattern.
        """
        config = bridge._find_matching_pattern("orders.events.kraken.BTC-USD.accepted")
        assert config is not None
        assert config.pattern == "orders.events."

    def test_orders_pattern_matches_new_topics(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Verify orders.commands pattern matches submit command topics.

        Given: A bridge with orders.commands pattern configured,
        When: Finding matching pattern for submit command topic,
        Then: Returns config with orders.commands pattern.
        """
        config = bridge._find_matching_pattern("orders.commands.kraken.ETH-USD.submit")
        assert config is not None
        assert config.pattern == "orders.commands."


class TestBackpressure:
    """Tests for ZMQ bridge backpressure handling."""

    @pytest.fixture
    def bridge(self) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge for backpressure tests."""
        with patch("snapper.interface.websocket.bridge.get_settings") as mock_settings:
            mock_settings.return_value.zmq_broker_xpub = "tcp://localhost:5556"
            mock_settings.return_value.zmq_publisher = "tcp://localhost:5555"
            return ZmqWebSocketBridgeService(connection_manager=MagicMock())

    @pytest.mark.asyncio
    async def test_backpressure_disconnects_trade_clients(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify trade clients disconnected when pending messages exceed limit.

        Given: A trade subscription at max pending message limit,
        When: Forwarding another message,
        Then: Client is disconnected due to backpressure.
        """
        mock_ws = AsyncMock()
        bridge.disconnect_client = AsyncMock()
        topic = "orders.commands."
        sub = TopicSubscriptionModel(
            websocket=mock_ws,
            throttle_ms=0,
            client_id="slow-client",
            pending_count=MAX_PENDING_MESSAGES_TRADE,
        )
        bridge.topic_subscriptions[topic] = {sub.websocket: sub}
        bridge.topic_metrics[topic] = TopicMetricsModel()
        raw_json = '{"type": "order_request", "public_id": "123"}'
        await bridge._forward_to_clients(topic, "orders.commands.kraken.BTC-USD.submit", raw_json)
        bridge.disconnect_client.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_backpressure_drops_market_messages(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Verify market messages dropped when pending messages exceed limit.

        Given: A market subscription at max pending message limit,
        When: Forwarding another message,
        Then: Message is dropped and dropped_count incremented.
        """
        mock_ws = AsyncMock()
        topic = "market."
        sub = TopicSubscriptionModel(
            websocket=mock_ws,
            throttle_ms=0,
            client_id="slow-client",
            pending_count=MAX_PENDING_MESSAGES_MARKET,
        )
        bridge.topic_subscriptions[topic] = {sub.websocket: sub}
        bridge.topic_metrics[topic] = TopicMetricsModel()
        raw_json = '{"type": "candle", "instrument": "BTC-USD"}'
        await bridge._forward_to_clients(topic, "market.BTC-USD.1m", raw_json)
        mock_ws.send_text.assert_not_awaited()
        assert bridge.topic_metrics[topic].dropped_count == 1


class TestDataSerialization:
    """Tests for data model JSON serialization."""

    def test_fill_envelope_serialization_matches_expected_format(self) -> None:
        """Verify ExecutionData serializes to expected JSON format.

        Given: An ExecutionData with all required fields,
        When: Serializing to JSON,
        Then: JSON contains all fields with correct values.
        """
        fill = ExecutionData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            trade_id="trade-123",
            exchange_order_id="exchange-fill-123",
            client_order_id="order-123",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            size=0.5,
            price=50000.0,
            last_size=0.5,
            last_price=50000.0,
            fee=5.0,
            fee_asset="USD",
            status="filled",
            executed_at=datetime(2024, 1, 1, tzinfo=UTC),
        )
        json_data = fill.model_dump_json()
        parsed = json.loads(json_data)
        assert parsed["type"] == "execution"
        assert parsed["exchange_order_id"] == "exchange-fill-123"
        assert parsed["client_order_id"] == "order-123"
        assert parsed["exchange"] == "kraken"
        assert parsed["side"] == "buy"
        assert parsed["size"] == pytest.approx(0.5)

    def test_order_status_envelope_serialization_matches_expected_format(self) -> None:
        """Verify OrderData serializes to expected JSON format.

        Given: An OrderData with all required fields,
        When: Serializing to JSON,
        Then: JSON contains all fields with correct values.
        """
        order = OrderData(
            session_id="",
            sequence_id=0,
            public_id="test-public-id",
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            exchange_order_id="exchange-789",
            client_order_id="order-789",
            instrument="BTC-USD",
            exchange="kraken",
            side="sell",
            size=1.0,
            price=51000.0,
            order_type="limit",
            status="submitted",
            filled_size=0.0,
            created_at=datetime(2024, 1, 1, tzinfo=UTC),
        )
        json_data = order.model_dump_json()
        parsed = json.loads(json_data)
        assert parsed["type"] == "order"
        assert parsed["client_order_id"] == "order-789"
        assert parsed["exchange"] == "kraken"
        assert parsed["status"] == "submitted"


class TestBridgeControlRecording:
    """Tests for _record_bridge_control in ZmqWebSocketBridgeService."""

    @pytest.fixture
    def recording_bridge(self) -> ZmqWebSocketBridgeService:
        """Provide bridge with db_url configured for control recording."""
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.db_url = "sqlite+aiosqlite:///:memory:"
        mock_cm = MagicMock()
        type(mock_cm).tracker = PropertyMock(return_value=SequenceTracker())
        with patch("snapper.interface.websocket.bridge.get_settings", return_value=mock_settings):
            instance = ZmqWebSocketBridgeService(mock_cm)
        instance.context = MagicMock()
        instance.available_topics = {
            "market.": TopicConfigurationModel(
                endpoint="tcp://127.0.0.1:5555",
                pattern="market.",
                throttle_ms=100,
            ),
        }
        return instance

    @pytest.mark.asyncio
    async def test_record_bridge_control_writes_row(
        self, recording_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Bridge control row is persisted with correct fields."""
        mock_session = AsyncMock(add=MagicMock())
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_repo = MagicMock()
        mock_repo.session.return_value = mock_ctx

        with patch(
            "snapper.interface.websocket.bridge.get_repository",
            return_value=mock_repo,
        ):
            await recording_bridge._record_bridge_control(
                "zmq_subscribe", "error", detail="Invalid topic: foo"
            )

        mock_session.add.assert_called_once()
        row = mock_session.add.call_args[0][0]
        assert row.transport == "zmq"
        assert row.direction == "inbound"
        assert row.message_type == "zmq_subscribe"
        assert row.outcome == "error"
        assert row.detail == "Invalid topic: foo"
        mock_session.commit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_record_bridge_control_non_blocking(
        self, recording_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Bridge control DB failure is swallowed without raising."""
        mock_session = AsyncMock(add=MagicMock())
        mock_session.commit = AsyncMock(side_effect=RuntimeError("db down"))
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_repo = MagicMock()
        mock_repo.session.return_value = mock_ctx

        with patch(
            "snapper.interface.websocket.bridge.get_repository",
            return_value=mock_repo,
        ):
            await recording_bridge._record_bridge_control("zmq_disconnect", "ok")

    @pytest.mark.asyncio
    async def test_record_bridge_control_skips_empty_db_url(self) -> None:
        """No DB call when db_url is empty."""
        mock_settings = MagicMock()
        mock_settings.zmq_broker_xpub = "tcp://127.0.0.1:7501"
        mock_settings.db_url = ""
        mock_cm = MagicMock()
        type(mock_cm).tracker = PropertyMock(return_value=SequenceTracker())
        with patch("snapper.interface.websocket.bridge.get_settings", return_value=mock_settings):
            instance = ZmqWebSocketBridgeService(mock_cm)

        with patch(
            "snapper.interface.websocket.bridge.get_repository",
        ) as mock_get_repo:
            await instance._record_bridge_control("zmq_subscribe", "ok")
        mock_get_repo.assert_not_called()

    @pytest.mark.asyncio
    async def test_subscribe_websocket_invalid_topic_records_control(
        self, recording_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Invalid topic subscription records control with error outcome."""
        mock_ws = AsyncMock()
        mock_session = AsyncMock(add=MagicMock())
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_repo = MagicMock()
        mock_repo.session.return_value = mock_ctx

        with patch(
            "snapper.interface.websocket.bridge.get_repository",
            return_value=mock_repo,
        ):
            result = await recording_bridge.subscribe_websocket(mock_ws, "invalid.topic")

        assert result is False
        mock_session.add.assert_called_once()
        row = mock_session.add.call_args[0][0]
        assert row.message_type == "zmq_subscribe"
        assert row.outcome == "error"
        assert "invalid.topic" in row.detail

    @pytest.mark.asyncio
    async def test_disconnect_client_records_control(
        self, recording_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Client disconnect records control with ok outcome."""
        mock_ws = MagicMock()
        mock_ws.close = AsyncMock()
        mock_session = AsyncMock(add=MagicMock())
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_repo = MagicMock()
        mock_repo.session.return_value = mock_ctx

        with patch(
            "snapper.interface.websocket.bridge.get_repository",
            return_value=mock_repo,
        ):
            await recording_bridge.disconnect_client(mock_ws)

        mock_session.add.assert_called_once()
        row = mock_session.add.call_args[0][0]
        assert row.message_type == "zmq_disconnect"
        assert row.outcome == "ok"

    @pytest.mark.asyncio
    async def test_disconnect_client_with_subscriptions_records_control(
        self, recording_bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Client disconnect with active subscriptions records control."""
        mock_ws = MagicMock()
        mock_ws.close = AsyncMock()
        recording_bridge.client_subscriptions[mock_ws] = {"market."}
        recording_bridge.topic_subscriptions["market."] = {
            mock_ws: TopicSubscriptionModel(websocket=mock_ws, throttle_ms=100)
        }

        mock_session = AsyncMock(add=MagicMock())
        mock_ctx = AsyncMock()
        mock_ctx.__aenter__ = AsyncMock(return_value=mock_session)
        mock_ctx.__aexit__ = AsyncMock(return_value=False)
        mock_repo = MagicMock()
        mock_repo.session.return_value = mock_ctx

        with (
            patch(
                "snapper.interface.websocket.bridge.get_repository",
                return_value=mock_repo,
            ),
            patch.object(recording_bridge, "_stop_zmq_subscription", new_callable=AsyncMock),
        ):
            await recording_bridge.disconnect_client(mock_ws)

        mock_session.add.assert_called_once()
        row = mock_session.add.call_args[0][0]
        assert row.message_type == "zmq_disconnect"
        assert row.outcome == "ok"
        assert "1 topics" in row.detail


class TestOrdersEventsFailClosedParsing:
    """Bridge fail-closed parsing for ``orders.events.*`` frames.

    Four guards in :meth:`_maybe_parse_orders_events_payload` must drop
    the frame BEFORE :func:`enforce_orders_events_scope` is invoked, so
    the filter never sees malformed input. Each guard increments the
    bridge's ``invalid_messages`` topic metric and emits a warning.
    """

    @pytest.fixture
    def bridge(self) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge with mocked context."""
        with patch("snapper.interface.websocket.bridge.get_settings") as mock_settings:
            mock_settings.return_value.zmq_broker_xpub = "tcp://localhost:5556"
            mock_settings.return_value.zmq_publisher = "tcp://localhost:5555"
            return ZmqWebSocketBridgeService(connection_manager=MagicMock())

    def _seed_orders_events_subscription(
        self, bridge: ZmqWebSocketBridgeService
    ) -> tuple[AsyncMock, str]:
        """Wire one ``orders.events.`` subscriber + return the mock ws."""
        topic = "orders.events."
        mock_ws = AsyncMock()
        sub = TopicSubscriptionModel(websocket=mock_ws, throttle_ms=0, client_id="viewer-1")
        bridge.topic_subscriptions[topic] = {sub.websocket: sub}
        bridge.topic_metrics[topic] = TopicMetricsModel()
        return mock_ws, topic

    @pytest.mark.asyncio
    async def test_drops_malformed_json_payload(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Non-parsable JSON drops without forwarding."""
        mock_ws, topic = self._seed_orders_events_subscription(bridge)
        await bridge._forward_to_clients(
            topic, "orders.events.kraken.BTC-USD.executed", "{not-json"
        )
        mock_ws.send_text.assert_not_awaited()
        assert bridge.topic_metrics[topic].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_drops_non_dict_payload(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Top-level non-dict (list / string / number) drops."""
        mock_ws, topic = self._seed_orders_events_subscription(bridge)
        await bridge._forward_to_clients(
            topic, "orders.events.kraken.BTC-USD.executed", "[1, 2, 3]"
        )
        mock_ws.send_text.assert_not_awaited()
        assert bridge.topic_metrics[topic].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_drops_payload_missing_wallet_public_id(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Missing ``wallet_public_id`` key drops (cannot authorize)."""
        mock_ws, topic = self._seed_orders_events_subscription(bridge)
        await bridge._forward_to_clients(
            topic,
            "orders.events.kraken.BTC-USD.executed",
            '{"type": "execution", "client_order_id": "o-1"}',
        )
        mock_ws.send_text.assert_not_awaited()
        assert bridge.topic_metrics[topic].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_drops_payload_with_non_string_wallet_public_id(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Non-string ``wallet_public_id`` (int / null / dict) drops."""
        mock_ws, topic = self._seed_orders_events_subscription(bridge)
        await bridge._forward_to_clients(
            topic,
            "orders.events.kraken.BTC-USD.executed",
            '{"type": "execution", "wallet_public_id": null}',
        )
        mock_ws.send_text.assert_not_awaited()
        assert bridge.topic_metrics[topic].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_drops_malformed_frame_without_topic_metrics_entry(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Malformed frame on a topic missing from topic_metrics still drops cleanly.

        Given: A subscription on ``orders.events.`` with no ``topic_metrics`` entry,
        When: A malformed ``orders.events.*`` frame arrives,
        Then: The frame is dropped without raising; no metric is updated.
        """
        topic = "orders.events."
        mock_ws = AsyncMock()
        sub = TopicSubscriptionModel(websocket=mock_ws, throttle_ms=0, client_id="viewer-1")
        bridge.topic_subscriptions[topic] = {sub.websocket: sub}
        await bridge._forward_to_clients(
            topic, "orders.events.kraken.BTC-USD.executed", "{not-json"
        )
        mock_ws.send_text.assert_not_awaited()
        assert topic not in bridge.topic_metrics


class TestOrdersEventsTwoPrincipalLeakGuard:
    """Two-principal cross-tenant leak guard test.

    Single ZMQ frame for wallet-A; only the principal whose accessible
    wallet set contains wallet-A receives the forward. The other
    principal (different operators / scope grants) does not.
    """

    @pytest.fixture
    def bridge(self) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge with mocked context."""
        with patch("snapper.interface.websocket.bridge.get_settings") as mock_settings:
            mock_settings.return_value.zmq_broker_xpub = "tcp://localhost:5556"
            mock_settings.return_value.zmq_publisher = "tcp://localhost:5555"
            return ZmqWebSocketBridgeService(connection_manager=MagicMock())

    @pytest.mark.asyncio
    async def test_orders_events_frame_isolates_wallets_across_principals(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """``orders.events.*`` frame for wallet-A reaches VIEWER-A but not VIEWER-B.

        VIEWER-B has no scope grant on wallet-A, so the per-frame filter
        must drop the frame for that socket while delivering it to VIEWER-A.
        """
        topic = "orders.events."
        ws_a = AsyncMock()
        ws_b = AsyncMock()
        bridge.topic_subscriptions[topic] = {
            ws_a: TopicSubscriptionModel(websocket=ws_a, throttle_ms=0, client_id="viewer-A"),
            ws_b: TopicSubscriptionModel(websocket=ws_b, throttle_ms=0, client_id="viewer-B"),
        }
        bridge.topic_metrics[topic] = TopicMetricsModel()

        principal_a = AuthPrincipal(
            username="viewer-a",
            role=UserRole.VIEWER,
            user_public_id="user-A",
            operator_public_ids=["op-A"],
        )
        principal_b = AuthPrincipal(
            username="viewer-b",
            role=UserRole.VIEWER,
            user_public_id="user-B",
            operator_public_ids=["op-B"],
        )

        accessible_by_user: dict[str, set[str]] = {
            "user-A": {"wallet-A"},
            "user-B": {"wallet-B"},
        }

        async def _list_accessible(*, principal: AuthPrincipal, as_of: Any) -> set[str]:
            return accessible_by_user[principal.user_public_id]

        mock_service = MagicMock()
        mock_service.list_accessible_wallet_public_ids = AsyncMock(side_effect=_list_accessible)
        manager_stub = MagicMock()
        manager_stub.get_authenticated_user.side_effect = lambda ws: {
            ws_a: principal_a,
            ws_b: principal_b,
        }[ws]

        with (
            patch("snapper.interface.websocket.bridge.WebSocketAuthManager") as mock_manager_cls,
            patch(
                "snapper.interface.websocket.bridge.get_scope_grant_service",
                return_value=mock_service,
            ),
        ):
            mock_manager_cls.get_instance.return_value = manager_stub
            payload = json.dumps(
                {
                    "type": "execution",
                    "wallet_public_id": "wallet-A",
                    "client_order_id": "o-1",
                }
            )
            await bridge._forward_to_clients(
                topic, "orders.events.kraken.BTC-USD.executed", payload
            )

        ws_a.send_text.assert_awaited_once_with(payload)
        ws_b.send_text.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_orders_events_reuses_wallet_access_query_for_same_principal(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Repeated same-principal subscriptions share one frame-local scope lookup."""
        topic = "orders.events."
        ws_primary = AsyncMock()
        ws_secondary = AsyncMock()
        bridge.topic_subscriptions[topic] = {
            ws_primary: TopicSubscriptionModel(
                websocket=ws_primary, throttle_ms=0, client_id="viewer-1"
            ),
            ws_secondary: TopicSubscriptionModel(
                websocket=ws_secondary, throttle_ms=0, client_id="viewer-2"
            ),
        }
        bridge.topic_metrics[topic] = TopicMetricsModel()

        principal_primary = AuthPrincipal(
            username="viewer-a",
            role=UserRole.VIEWER,
            user_public_id="user-A",
            operator_public_ids=["op-A"],
        )
        principal_secondary = AuthPrincipal(
            username="viewer-a",
            role=UserRole.VIEWER,
            user_public_id="user-A",
            operator_public_ids=["op-A"],
        )

        mock_service = MagicMock()
        mock_service.list_accessible_wallet_public_ids = AsyncMock(return_value={"wallet-A"})
        manager_stub = MagicMock()
        manager_stub.get_authenticated_user.side_effect = lambda ws: {
            ws_primary: principal_primary,
            ws_secondary: principal_secondary,
        }[ws]

        with (
            patch("snapper.interface.websocket.bridge.WebSocketAuthManager") as mock_manager_cls,
            patch(
                "snapper.interface.websocket.bridge.get_scope_grant_service",
                return_value=mock_service,
            ),
        ):
            mock_manager_cls.get_instance.return_value = manager_stub
            payload = json.dumps(
                {
                    "type": "execution",
                    "wallet_public_id": "wallet-A",
                    "client_order_id": "o-1",
                }
            )
            await bridge._forward_to_clients(
                topic, "orders.events.kraken.BTC-USD.executed", payload
            )

        ws_primary.send_text.assert_awaited_once_with(payload)
        ws_secondary.send_text.assert_awaited_once_with(payload)
        mock_service.list_accessible_wallet_public_ids.assert_awaited_once()


class TestAccountStateScopeBridge:
    """Bridge wiring for wallet-scoped account invalidation frames."""

    @pytest.fixture
    def bridge(self) -> ZmqWebSocketBridgeService:
        """Provide an account-topic bridge with mocked settings."""
        with patch("snapper.interface.websocket.bridge.get_settings") as mock_settings:
            mock_settings.return_value.zmq_broker_xpub = "tcp://localhost:5556"
            mock_settings.return_value.zmq_publisher = "tcp://localhost:5555"
            return ZmqWebSocketBridgeService(connection_manager=MagicMock())

    def _seed_subscription(self, bridge: ZmqWebSocketBridgeService) -> tuple[AsyncMock, str]:
        """Attach one account-root subscriber with metrics."""
        topic = "portfolio.accounts."
        websocket = AsyncMock()
        subscription = TopicSubscriptionModel(
            websocket=websocket,
            throttle_ms=0,
            client_id="viewer-1",
        )
        bridge.topic_subscriptions[topic] = {websocket: subscription}
        bridge.topic_metrics[topic] = TopicMetricsModel()
        return websocket, topic

    @pytest.mark.parametrize(
        "payload",
        [
            "{not-json",
            "[1, 2, 3]",
            '{"type": "account_state_changed_event"}',
            '{"type": "account_state_changed_event", "wallet_public_id": null}',
        ],
    )
    @pytest.mark.asyncio
    async def test_malformed_account_frame_fails_closed(
        self,
        bridge: ZmqWebSocketBridgeService,
        payload: str,
    ) -> None:
        """Malformed JSON shapes and wallet keys are dropped before scope checks.

        Given: An account-root subscriber and an unusable event envelope.
        When: The bridge fans out the frame.
        Then: Nothing is sent and the invalid-frame metric increments.
        """
        websocket, topic = self._seed_subscription(bridge)

        await bridge._forward_to_clients(
            topic,
            "portfolio.accounts.00000000-0000-7000-8000-000000000001",
            payload,
        )

        websocket.send_text.assert_not_awaited()
        assert bridge.topic_metrics[topic].invalid_messages == 1

    @pytest.mark.parametrize(
        "mutation",
        ["missing_type", "missing_session_id", "extra_field"],
    )
    @pytest.mark.asyncio
    async def test_incomplete_or_extra_account_schema_fails_closed(
        self,
        bridge: ZmqWebSocketBridgeService,
        mutation: str,
    ) -> None:
        """Strict account parsing rejects defaulted, incomplete, and extra shapes."""
        websocket, root = self._seed_subscription(bridge)
        wallet = "00000000-0000-7000-8000-000000000001"
        raw = json.loads(_account_state_frame(wallet))
        if mutation == "missing_type":
            raw.pop("type")
        elif mutation == "missing_session_id":
            raw.pop("session_id")
        else:
            raw["signal_reason"] = "must not cross categories"
        payload = json.dumps(raw)

        await bridge._forward_to_clients(
            root,
            f"portfolio.accounts.{wallet}",
            payload,
        )

        websocket.send_text.assert_not_awaited()
        assert bridge.topic_metrics[root].invalid_messages == 1

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("exchange", "unknown_exchange"),
            ("mode", "sandbox"),
            ("kind", "classification"),
        ],
    )
    @pytest.mark.asyncio
    async def test_invalid_account_enum_fails_closed(
        self,
        bridge: ZmqWebSocketBridgeService,
        field: str,
        value: str,
    ) -> None:
        """Every account-event enum is validated before fan-out."""
        websocket, root = self._seed_subscription(bridge)
        wallet = "00000000-0000-7000-8000-000000000001"
        raw = json.loads(_account_state_frame(wallet))
        raw[field] = value

        await bridge._forward_to_clients(
            root,
            f"portfolio.accounts.{wallet}",
            json.dumps(raw),
        )

        websocket.send_text.assert_not_awaited()
        assert bridge.topic_metrics[root].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_invalid_account_topic_uuid_fails_closed(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """A structurally complete event cannot authorize a non-UUID wallet topic."""
        websocket, root = self._seed_subscription(bridge)
        wallet = "00000000-0000-7000-8000-000000000001"

        await bridge._forward_to_clients(
            root,
            "portfolio.accounts.not-a-uuid",
            _account_state_frame(wallet),
        )

        websocket.send_text.assert_not_awaited()
        assert bridge.topic_metrics[root].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_wrong_known_type_on_account_topic_fails_closed(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """A valid signal frame cannot borrow the account topic's read permission."""
        websocket, root = self._seed_subscription(bridge)
        wallet = "00000000-0000-7000-8000-000000000001"
        received_topic = f"portfolio.accounts.{wallet}"
        signal = SignalData(
            sequence_id=1,
            public_id="signal-event-1",
            timestamp=datetime(2026, 7, 16, 9, 0, tzinfo=UTC),
            session_id="signal-session-1",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            strength=0.8,
            reason="known but unauthorized category",
            fired_at=datetime(2026, 7, 16, 9, 0, tzinfo=UTC),
            wallet_public_id=wallet,
        )
        viewer = AuthPrincipal(
            username="account-viewer",
            role=UserRole.VIEWER,
            user_public_id="viewer-user",
            operator_public_ids=["viewer-operator"],
        )
        auth_manager = MagicMock()
        auth_manager.get_authenticated_user.return_value = viewer

        with patch("snapper.interface.websocket.bridge.WebSocketAuthManager") as manager_class:
            manager_class.get_instance.return_value = auth_manager
            await bridge._forward_to_clients(
                root,
                received_topic,
                signal.publish_to(received_topic).decode("utf-8"),
            )

        websocket.send_text.assert_not_awaited()
        manager_class.get_instance.assert_not_called()
        assert bridge.topic_metrics[root].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_malformed_account_frame_drops_before_admin_bypass(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """ADMIN bypasses wallet lookup only, never strict frame validation."""
        websocket, root = self._seed_subscription(bridge)
        wallet = "00000000-0000-7000-8000-000000000001"
        raw = json.loads(_account_state_frame(wallet))
        raw["extra_signal_payload"] = True
        auth_manager = MagicMock()
        auth_manager.get_authenticated_user.return_value = AuthPrincipal(
            username="admin",
            role=UserRole.ADMIN,
            user_public_id="admin-user",
            operator_public_ids=[],
        )

        with patch("snapper.interface.websocket.bridge.WebSocketAuthManager") as manager_class:
            manager_class.get_instance.return_value = auth_manager
            await bridge._forward_to_clients(
                root,
                f"portfolio.accounts.{wallet}",
                json.dumps(raw),
            )

        websocket.send_text.assert_not_awaited()
        manager_class.get_instance.assert_not_called()
        assert bridge.topic_metrics[root].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_topic_wallet_mismatch_fails_closed_before_scope_filter(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """The received topic wallet must equal the payload wallet.

        Given: A wallet-A topic carrying a wallet-B account invalidation.
        When: The bridge validates the frame before per-client fan-out.
        Then: It drops and counts the frame without invoking wallet scope.
        """
        websocket, root = self._seed_subscription(bridge)
        wallet_a = "00000000-0000-7000-8000-000000000001"
        wallet_b = "00000000-0000-7000-8000-000000000002"
        payload = _account_state_frame(wallet_b)

        with patch.object(
            bridge,
            "_enforce_account_state_scope",
            new=AsyncMock(),
        ) as scope_filter:
            await bridge._forward_to_clients(
                root,
                f"portfolio.accounts.{wallet_a}",
                payload,
            )

        websocket.send_text.assert_not_awaited()
        scope_filter.assert_not_awaited()
        assert bridge.topic_metrics[root].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_account_frame_isolates_wallets_across_principals(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """Only principals with wallet access receive an invalidation.

        Given: Two VIEWER sockets with disjoint accessible-wallet sets.
        When: A wallet-A account change reaches the bridge.
        Then: Only the wallet-A principal receives the frame.
        """
        root = "portfolio.accounts."
        wallet_a = "00000000-0000-7000-8000-000000000001"
        wallet_b = "00000000-0000-7000-8000-000000000002"
        websocket_a = AsyncMock()
        websocket_b = AsyncMock()
        bridge.topic_subscriptions[root] = {
            websocket_a: TopicSubscriptionModel(
                websocket=websocket_a,
                throttle_ms=0,
                client_id="viewer-A",
            ),
            websocket_b: TopicSubscriptionModel(
                websocket=websocket_b,
                throttle_ms=0,
                client_id="viewer-B",
            ),
        }
        bridge.topic_metrics[root] = TopicMetricsModel()
        principal_a = AuthPrincipal(
            username="viewer-a",
            role=UserRole.VIEWER,
            user_public_id="user-A",
            operator_public_ids=["op-A"],
        )
        principal_b = AuthPrincipal(
            username="viewer-b",
            role=UserRole.VIEWER,
            user_public_id="user-B",
            operator_public_ids=["op-B"],
        )
        accessible_by_user = {
            "user-A": {wallet_a},
            "user-B": {wallet_b},
        }

        async def _list_accessible(*, principal: AuthPrincipal, as_of: datetime | None) -> set[str]:
            """Return the test principal's current wallet set."""
            assert as_of is None
            return accessible_by_user[principal.user_public_id]

        def _principal_for(websocket: object) -> AuthPrincipal:
            """Resolve the principal attached to a destination socket."""
            principals: dict[object, AuthPrincipal] = {
                websocket_a: principal_a,
                websocket_b: principal_b,
            }
            return principals[websocket]

        scope_service = MagicMock()
        scope_service.list_accessible_wallet_public_ids = AsyncMock(side_effect=_list_accessible)
        auth_manager = MagicMock()
        auth_manager.get_authenticated_user.side_effect = _principal_for
        payload = _account_state_frame(wallet_a)

        with (
            patch("snapper.interface.websocket.bridge.WebSocketAuthManager") as manager_class,
            patch(
                "snapper.interface.websocket.bridge.get_scope_grant_service",
                return_value=scope_service,
            ),
        ):
            manager_class.get_instance.return_value = auth_manager
            await bridge._forward_to_clients(
                root,
                f"portfolio.accounts.{wallet_a}",
                payload,
            )

        websocket_a.send_text.assert_awaited_once_with(payload)
        websocket_b.send_text.assert_not_awaited()
        assert scope_service.list_accessible_wallet_public_ids.await_count == 2

    @pytest.mark.asyncio
    async def test_account_frame_cache_is_reused_only_within_each_frame(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """Equivalent principals share one lookup per frame, never across frames.

        Given: Two sockets with the same authorization identity.
        When: Two account invalidation frames are delivered.
        Then: Each frame performs one wallet query and both sockets receive both.
        """
        root = "portfolio.accounts."
        wallet = "00000000-0000-7000-8000-000000000001"
        primary = AsyncMock()
        secondary = AsyncMock()
        bridge.topic_subscriptions[root] = {
            primary: TopicSubscriptionModel(
                websocket=primary,
                throttle_ms=0,
                client_id="viewer-primary",
            ),
            secondary: TopicSubscriptionModel(
                websocket=secondary,
                throttle_ms=0,
                client_id="viewer-secondary",
            ),
        }
        bridge.topic_metrics[root] = TopicMetricsModel()
        principal = AuthPrincipal(
            username="viewer-a",
            role=UserRole.VIEWER,
            user_public_id="user-A",
            operator_public_ids=["op-A"],
        )
        scope_service = MagicMock()
        scope_service.list_accessible_wallet_public_ids = AsyncMock(return_value={wallet})
        auth_manager = MagicMock()
        auth_manager.get_authenticated_user.return_value = principal
        payload = _account_state_frame(wallet, kind="reconciliation")

        with (
            patch("snapper.interface.websocket.bridge.WebSocketAuthManager") as manager_class,
            patch(
                "snapper.interface.websocket.bridge.get_scope_grant_service",
                return_value=scope_service,
            ),
        ):
            manager_class.get_instance.return_value = auth_manager
            await bridge._forward_to_clients(root, f"portfolio.accounts.{wallet}", payload)
            await bridge._forward_to_clients(root, f"portfolio.accounts.{wallet}", payload)

        assert scope_service.list_accessible_wallet_public_ids.await_count == 2
        assert primary.send_text.await_count == 2
        assert secondary.send_text.await_count == 2

    @pytest.mark.asyncio
    async def test_account_frame_validation_is_constant_for_1000_subscribers(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """One strict parse is reused across a thousand destination checks.

        Given: One valid account frame and one thousand ADMIN subscribers.
        When: The bridge validates and fans out the frame.
        Then: Every subscriber receives it after exactly one schema validation.
        """
        root = "portfolio.accounts."
        wallet = "00000000-0000-7000-8000-000000000001"
        received_topic = f"portfolio.accounts.{wallet}"
        payload = _account_state_frame(wallet)
        websockets = [AsyncMock() for _ in range(1000)]
        bridge.topic_subscriptions[root] = {
            websocket: TopicSubscriptionModel(
                websocket=websocket,
                throttle_ms=0,
                client_id=f"admin-{index}",
            )
            for index, websocket in enumerate(websockets)
        }
        bridge.topic_metrics[root] = TopicMetricsModel()
        admin = AuthPrincipal(
            username="admin",
            role=UserRole.ADMIN,
            user_public_id="admin-user",
            operator_public_ids=[],
        )
        auth_manager = MagicMock()
        auth_manager.get_authenticated_user.return_value = admin
        scope_service = MagicMock()
        scope_service.list_accessible_wallet_public_ids = AsyncMock()
        validate_json = AccountStateChangedEventData.model_validate_json

        with (
            patch.object(
                AccountStateChangedEventData,
                "model_validate_json",
                side_effect=validate_json,
            ) as validator,
            patch("snapper.interface.websocket.bridge.WebSocketAuthManager") as manager_class,
            patch(
                "snapper.interface.websocket.bridge.get_scope_grant_service",
                return_value=scope_service,
            ),
        ):
            manager_class.get_instance.return_value = auth_manager
            await bridge._forward_to_clients(root, received_topic, payload)

        assert validator.call_count == 1
        assert all(websocket.send_text.await_count == 1 for websocket in websockets)
        scope_service.list_accessible_wallet_public_ids.assert_not_awaited()

    async def _subscribe_account_root(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> tuple[AsyncMock, TopicSubscriptionModel]:
        """Subscribe through the production path and return its registry state."""
        websocket = AsyncMock()
        with patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()):
            await bridge.add_subscription(websocket, ["portfolio.accounts."])
        return websocket, bridge.topic_subscriptions["portfolio.accounts."][websocket]

    @pytest.mark.asyncio
    async def test_live_subscription_uses_account_registry_throttle(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """The handler-facing subscription path installs the registry's 500 ms value."""
        _, subscription = await self._subscribe_account_root(bridge)

        assert subscription.throttle_ms == 500
        assert subscription.throttle_per_topic is True

    @pytest.mark.asyncio
    async def test_snapshot_reconciliation_burst_delivers_trailing_frame(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """A suppressed reconciliation becomes the wallet window's final frame."""
        websocket, _ = await self._subscribe_account_root(bridge)
        wallet = "00000000-0000-7000-8000-000000000001"
        received_topic = f"portfolio.accounts.{wallet}"
        snapshot = _account_state_frame(wallet, sequence_id=1)
        reconciliation = _account_state_frame(
            wallet,
            kind="reconciliation",
            sequence_id=2,
        )
        newest_reconciliation = _account_state_frame(
            wallet,
            kind="reconciliation",
            sequence_id=3,
        )
        sleeper_started = asyncio.Event()
        release_sleeper = asyncio.Event()
        requested_delays: list[float] = []

        async def controlled_sleep(delay: float) -> None:
            """Hold the trailing worker at the measured window boundary."""
            requested_delays.append(delay)
            sleeper_started.set()
            await release_sleeper.wait()

        with (
            patch.object(
                bridge,
                "_enforce_account_state_scope",
                new=AsyncMock(return_value=True),
            ),
            patch(
                "snapper.interface.websocket.bridge.time.time",
                side_effect=[100.0, 100.1, 100.2, 100.5],
            ),
            patch(
                "snapper.interface.websocket.bridge.asyncio.sleep",
                side_effect=controlled_sleep,
            ),
        ):
            await bridge._forward_to_clients("portfolio.accounts.", received_topic, snapshot)
            await bridge._forward_to_clients("portfolio.accounts.", received_topic, reconciliation)
            await sleeper_started.wait()
            await bridge._forward_to_clients(
                "portfolio.accounts.",
                received_topic,
                newest_reconciliation,
            )

            websocket.send_text.assert_awaited_once_with(snapshot)
            assert requested_delays == pytest.approx([0.4])
            trailing_tasks = tuple(bridge._account_trailing_tasks.values())
            assert len(trailing_tasks) == 1

            release_sleeper.set()
            await asyncio.gather(*trailing_tasks)

        assert websocket.send_text.await_args_list == [
            call(snapshot),
            call(newest_reconciliation),
        ]
        assert bridge._account_trailing_tasks == {}

    @pytest.mark.asyncio
    async def test_cross_wallet_bursts_coalesce_independently(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """One account root maintains separate leading and trailing wallet windows."""
        websocket, _ = await self._subscribe_account_root(bridge)
        wallet_a = "00000000-0000-7000-8000-000000000001"
        wallet_b = "00000000-0000-7000-8000-000000000002"
        topic_a = f"portfolio.accounts.{wallet_a}"
        topic_b = f"portfolio.accounts.{wallet_b}"
        snapshot_a = _account_state_frame(wallet_a, sequence_id=1)
        snapshot_b = _account_state_frame(wallet_b, sequence_id=2)
        reconciliation_a = _account_state_frame(
            wallet_a,
            kind="reconciliation",
            sequence_id=3,
        )
        reconciliation_b = _account_state_frame(
            wallet_b,
            kind="reconciliation",
            sequence_id=4,
        )
        both_sleeping = asyncio.Event()
        release_sleepers = asyncio.Event()
        requested_delays: list[float] = []

        async def controlled_sleep(delay: float) -> None:
            """Gate both wallet workers until their shared test boundary."""
            requested_delays.append(delay)
            if len(requested_delays) == 2:
                both_sleeping.set()
            await release_sleepers.wait()

        with (
            patch.object(
                bridge,
                "_enforce_account_state_scope",
                new=AsyncMock(return_value=True),
            ),
            patch(
                "snapper.interface.websocket.bridge.time.time",
                side_effect=[100.0, 100.0, 100.1, 100.1, 100.5, 100.5],
            ),
            patch(
                "snapper.interface.websocket.bridge.asyncio.sleep",
                side_effect=controlled_sleep,
            ),
        ):
            await bridge._forward_to_clients("portfolio.accounts.", topic_a, snapshot_a)
            await bridge._forward_to_clients("portfolio.accounts.", topic_b, snapshot_b)
            await bridge._forward_to_clients("portfolio.accounts.", topic_a, reconciliation_a)
            await bridge._forward_to_clients("portfolio.accounts.", topic_b, reconciliation_b)
            await both_sleeping.wait()

            assert websocket.send_text.await_args_list == [
                call(snapshot_a),
                call(snapshot_b),
            ]
            assert requested_delays == pytest.approx([0.4, 0.4])
            trailing_tasks = tuple(bridge._account_trailing_tasks.values())
            assert len(trailing_tasks) == 2

            release_sleepers.set()
            await asyncio.gather(*trailing_tasks)

        delivered = [call.args[0] for call in websocket.send_text.await_args_list]
        assert delivered[:2] == [snapshot_a, snapshot_b]
        assert delivered.count(reconciliation_a) == 1
        assert delivered.count(reconciliation_b) == 1

    @pytest.mark.asyncio
    async def test_frame_arriving_during_trailing_send_uses_next_window(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """A frame racing a trailing send is retained for the following edge."""
        websocket, _ = await self._subscribe_account_root(bridge)
        wallet = "00000000-0000-7000-8000-000000000001"
        received_topic = f"portfolio.accounts.{wallet}"
        snapshot = _account_state_frame(wallet, sequence_id=1)
        first_reconciliation = _account_state_frame(
            wallet,
            kind="reconciliation",
            sequence_id=2,
        )
        final_reconciliation = _account_state_frame(
            wallet,
            kind="reconciliation",
            sequence_id=3,
        )
        first_sleeping = asyncio.Event()
        release_first_sleep = asyncio.Event()
        trailing_scope_started = asyncio.Event()
        release_trailing_scope = asyncio.Event()
        second_sleeping = asyncio.Event()
        release_second_sleep = asyncio.Event()
        delays: list[float] = []
        scope_calls = 0

        async def controlled_sleep(delay: float) -> None:
            """Expose both consecutive throttle-window waits."""
            delays.append(delay)
            if len(delays) == 1:
                first_sleeping.set()
                await release_first_sleep.wait()
            else:
                second_sleeping.set()
                await release_second_sleep.wait()

        async def controlled_scope(**_kwargs: object) -> bool:
            """Pause only the first trailing frame's fresh authorization."""
            nonlocal scope_calls
            scope_calls += 1
            if scope_calls == 2:
                trailing_scope_started.set()
                await release_trailing_scope.wait()
            return True

        with (
            patch.object(
                bridge,
                "_enforce_account_state_scope",
                side_effect=controlled_scope,
            ),
            patch(
                "snapper.interface.websocket.bridge.time.time",
                side_effect=[100.0, 100.1, 100.5, 100.55, 101.0],
            ),
            patch(
                "snapper.interface.websocket.bridge.asyncio.sleep",
                side_effect=controlled_sleep,
            ),
        ):
            await bridge._forward_to_clients("portfolio.accounts.", received_topic, snapshot)
            await bridge._forward_to_clients(
                "portfolio.accounts.",
                received_topic,
                first_reconciliation,
            )
            await first_sleeping.wait()
            trailing_tasks = tuple(bridge._account_trailing_tasks.values())
            release_first_sleep.set()
            await trailing_scope_started.wait()

            await bridge._forward_to_clients(
                "portfolio.accounts.",
                received_topic,
                final_reconciliation,
            )
            release_trailing_scope.set()
            await second_sleeping.wait()

            assert websocket.send_text.await_args_list == [
                call(snapshot),
                call(first_reconciliation),
            ]
            assert delays == pytest.approx([0.4, 0.5])

            release_second_sleep.set()
            await asyncio.gather(*trailing_tasks)

        assert websocket.send_text.await_args_list == [
            call(snapshot),
            call(first_reconciliation),
            call(final_reconciliation),
        ]

    @pytest.mark.asyncio
    async def test_replaced_subscription_survives_authorization_error(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """A stale authorization failure cannot disconnect a replacement.

        Given: An account dispatch paused in authorization for a subscription.
        When: The socket unsubscribes, resubscribes, and the stale check raises.
        Then: The replacement stays fully tracked and the socket remains open.
        """
        websocket, stale_subscription = await self._subscribe_account_root(bridge)
        root = "portfolio.accounts."
        wallet = "00000000-0000-7000-8000-000000000001"
        received_topic = f"portfolio.accounts.{wallet}"
        authorization_started = asyncio.Event()
        release_authorization = asyncio.Event()

        async def raising_scope(
            *,
            subscription: TopicSubscriptionModel,
            **_kwargs: object,
        ) -> bool:
            """Raise only after the stale subscription has been replaced."""
            assert subscription is stale_subscription
            authorization_started.set()
            await release_authorization.wait()
            raise RuntimeError("scope authorization failed")

        fanout: asyncio.Task[None] | None = None
        try:
            with (
                patch.object(
                    bridge,
                    "_enforce_account_state_scope",
                    side_effect=raising_scope,
                ),
                patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()),
                patch.object(bridge, "stop_zmq_subscriber", new=AsyncMock()),
                patch.object(bridge, "_stop_zmq_subscription", new=AsyncMock()),
                patch.object(bridge, "_record_bridge_control", new=AsyncMock()),
                patch("snapper.interface.websocket.bridge.logger") as bridge_logger,
            ):
                fanout = asyncio.create_task(
                    bridge._forward_to_clients(
                        root,
                        received_topic,
                        _account_state_frame(wallet),
                    )
                )
                await asyncio.wait_for(authorization_started.wait(), timeout=1.0)

                assert await bridge.unsubscribe_websocket(websocket, root) is True
                assert await bridge.subscribe_websocket(websocket, root) is True
                replacement = bridge.topic_subscriptions[root][websocket]
                assert replacement is not stale_subscription

                release_authorization.set()
                await asyncio.wait_for(fanout, timeout=1.0)

            assert bridge.topic_subscriptions[root][websocket] is replacement
            assert bridge.client_subscriptions[websocket] == {root}
            assert bridge.topic_metrics[root] == TopicMetricsModel(active_subscribers=1)
            websocket.send_text.assert_not_awaited()
            websocket.close.assert_not_awaited()
            bridge_logger.warning.assert_not_called()
        finally:
            release_authorization.set()
            if fanout is not None and not fanout.done():
                fanout.cancel()
                await asyncio.gather(fanout, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_resubscribed_burst_delivers_newest_frame_to_replacement(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """A stale fan-out snapshot cannot claim a replacement's trailing frame.

        Given: A fan-out paused on its first subscriber while its second
            subscription is removed and replaced for the same WebSocket.
        When: The replacement receives a leading frame and a two-frame burst.
        Then: Stale subscription instances consume nothing and the replacement
            receives exactly the newest coalesced frame.
        """
        blocker, _ = await self._subscribe_account_root(bridge)
        websocket, stale_subscription = await self._subscribe_account_root(bridge)
        root = "portfolio.accounts."
        wallet = "00000000-0000-7000-8000-000000000001"
        received_topic = f"portfolio.accounts.{wallet}"
        stale_subscription.last_sent_by_topic[received_topic] = 100.0
        stale_frame = _account_state_frame(wallet, sequence_id=1)
        leading_frame = _account_state_frame(wallet, sequence_id=2)
        older_burst_frame = _account_state_frame(wallet, sequence_id=3)
        newest_burst_frame = _account_state_frame(wallet, sequence_id=4)
        authorization_started = asyncio.Event()
        release_authorization = asyncio.Event()
        trailing_sleeping = asyncio.Event()
        release_trailing = asyncio.Event()

        async def controlled_scope(
            *,
            subscription: TopicSubscriptionModel,
            **_kwargs: object,
        ) -> bool:
            """Pause the first stale destination after the fan-out snapshot."""
            if subscription.websocket is blocker and not release_authorization.is_set():
                authorization_started.set()
                await release_authorization.wait()
            return True

        async def controlled_sleep(_delay: float) -> None:
            """Hold the shared trailing worker until the newest frame is queued."""
            trailing_sleeping.set()
            await release_trailing.wait()

        stale_fanout: asyncio.Task[None] | None = None
        try:
            with (
                patch.object(
                    bridge,
                    "_enforce_account_state_scope",
                    side_effect=controlled_scope,
                ),
                patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()),
                patch.object(bridge, "stop_zmq_subscriber", new=AsyncMock()),
                patch(
                    "snapper.interface.websocket.bridge.time.time",
                    side_effect=[100.1, 100.2, 100.3, 100.4, 100.7],
                ),
                patch(
                    "snapper.interface.websocket.bridge.asyncio.sleep",
                    side_effect=controlled_sleep,
                ),
            ):
                stale_fanout = asyncio.create_task(
                    bridge._forward_to_clients(root, received_topic, stale_frame)
                )
                await asyncio.wait_for(authorization_started.wait(), timeout=1.0)

                assert await bridge.unsubscribe_websocket(blocker, root) is True
                assert await bridge.unsubscribe_websocket(websocket, root) is True
                await bridge.add_subscription(websocket, [root])
                replacement = bridge.topic_subscriptions[root][websocket]
                assert replacement is not stale_subscription

                release_authorization.set()
                await asyncio.wait_for(stale_fanout, timeout=1.0)
                blocker.send_text.assert_not_awaited()

                await bridge._forward_to_clients(root, received_topic, leading_frame)
                websocket.send_text.assert_awaited_once_with(leading_frame)
                websocket.send_text.reset_mock()

                await bridge._forward_to_clients(root, received_topic, older_burst_frame)
                await asyncio.wait_for(trailing_sleeping.wait(), timeout=1.0)
                await bridge._forward_to_clients(root, received_topic, newest_burst_frame)
                trailing_tasks = tuple(bridge._account_trailing_tasks.values())
                assert len(trailing_tasks) == 1

                release_trailing.set()
                await asyncio.wait_for(
                    asyncio.gather(*trailing_tasks),
                    timeout=1.0,
                )

            assert websocket.send_text.await_args_list == [call(newest_burst_frame)]
            assert bridge._account_trailing_tasks == {}
            assert bridge._account_trailing_frames == {}
        finally:
            release_authorization.set()
            release_trailing.set()
            if stale_fanout is not None and not stale_fanout.done():
                stale_fanout.cancel()
                await asyncio.gather(stale_fanout, return_exceptions=True)
            await bridge._cancel_all_account_trailing()

    @pytest.mark.asyncio
    async def test_trailing_worker_drops_replaced_subscription(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """A worker never delivers into a replacement subscription instance."""
        websocket, subscription = await self._subscribe_account_root(bridge)
        wallet = "00000000-0000-7000-8000-000000000001"
        received_topic = f"portfolio.accounts.{wallet}"
        worker_sleeping = asyncio.Event()
        release_worker = asyncio.Event()

        async def controlled_sleep(_delay: float) -> None:
            """Hold the worker while its registration identity changes."""
            worker_sleeping.set()
            await release_worker.wait()

        with (
            patch.object(
                bridge,
                "_enforce_account_state_scope",
                new=AsyncMock(return_value=True),
            ),
            patch(
                "snapper.interface.websocket.bridge.time.time",
                side_effect=[100.0, 100.1],
            ),
            patch(
                "snapper.interface.websocket.bridge.asyncio.sleep",
                side_effect=controlled_sleep,
            ),
        ):
            await bridge._forward_to_clients(
                "portfolio.accounts.", received_topic, _account_state_frame(wallet)
            )
            await bridge._forward_to_clients(
                "portfolio.accounts.",
                received_topic,
                _account_state_frame(wallet, kind="reconciliation", sequence_id=2),
            )
            await worker_sleeping.wait()
            trailing_tasks = tuple(bridge._account_trailing_tasks.values())
            bridge.topic_subscriptions["portfolio.accounts."][websocket] = TopicSubscriptionModel(
                websocket=websocket,
                throttle_ms=subscription.throttle_ms,
                throttle_per_topic=True,
            )

            release_worker.set()
            await asyncio.gather(*trailing_tasks)

        assert websocket.send_text.await_count == 1
        assert bridge._account_trailing_tasks == {}

    @pytest.mark.asyncio
    async def test_trailing_task_retirement_never_self_awaits(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """A worker may remove its own ownership entry without cancelling itself."""
        websocket = AsyncMock()
        wallet = "00000000-0000-7000-8000-000000000001"
        received_topic = f"portfolio.accounts.{wallet}"
        key = (websocket, "portfolio.accounts.", received_topic)
        event = AccountStateChangedEventData.model_validate_json(_account_state_frame(wallet))

        async def retire_current_task() -> None:
            """Register this coroutine as the worker it retires."""
            current = asyncio.current_task()
            assert current is not None
            bridge._account_trailing_tasks[key] = cast(asyncio.Task[None], current)
            bridge._account_trailing_frames[key] = (_account_state_frame(wallet), event)
            await bridge._cancel_account_trailing_keys((key,))

        await asyncio.create_task(retire_current_task())

        assert bridge._account_trailing_tasks == {}
        assert bridge._account_trailing_frames == {}

    @pytest.mark.asyncio
    async def test_retired_trailing_worker_leaves_ownership_map_untouched(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """A worker finishing after retirement does not remove another owner."""
        websocket = AsyncMock()
        wallet = "00000000-0000-7000-8000-000000000001"
        received_topic = f"portfolio.accounts.{wallet}"
        root = "portfolio.accounts."
        key = (websocket, root, received_topic)
        message = _account_state_frame(wallet)
        event = AccountStateChangedEventData.model_validate_json(message)
        subscription = TopicSubscriptionModel(
            websocket=websocket,
            throttle_ms=500,
            throttle_per_topic=True,
        )
        replacement_owner = asyncio.create_task(asyncio.sleep(0))
        await replacement_owner
        bridge.topic_subscriptions[root] = {websocket: subscription}
        bridge._account_trailing_frames[key] = (message, event)
        bridge._account_trailing_tasks[key] = replacement_owner

        with patch.object(
            bridge,
            "_enforce_account_state_scope",
            new=AsyncMock(return_value=True),
        ):
            await bridge._deliver_account_trailing(key, subscription, 0)

        websocket.send_text.assert_awaited_once_with(message)
        assert bridge._account_trailing_tasks[key] is replacement_owner
        assert bridge._account_trailing_frames == {}
        bridge._account_trailing_tasks.pop(key)

    @pytest.mark.asyncio
    async def test_unsubscribe_cancels_blocked_account_trailing_worker(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """Removing a subscription drains its pending trailing delivery."""
        websocket, _ = await self._subscribe_account_root(bridge)
        wallet = "00000000-0000-7000-8000-000000000001"
        received_topic = f"portfolio.accounts.{wallet}"
        worker_sleeping = asyncio.Event()
        worker_cancelled = asyncio.Event()

        async def blocked_sleep(delay: float) -> None:
            """Block positive throttle sleeps and expose cancellation."""
            if delay == 0:
                return
            worker_sleeping.set()
            try:
                await asyncio.Event().wait()
            finally:
                worker_cancelled.set()

        with (
            patch.object(
                bridge,
                "_enforce_account_state_scope",
                new=AsyncMock(return_value=True),
            ),
            patch("snapper.interface.websocket.bridge.time.time", side_effect=[100.0, 100.1]),
            patch("snapper.interface.websocket.bridge.asyncio.sleep", side_effect=blocked_sleep),
            patch.object(bridge, "stop_zmq_subscriber", new=AsyncMock()),
        ):
            await bridge._forward_to_clients(
                "portfolio.accounts.", received_topic, _account_state_frame(wallet)
            )
            await bridge._forward_to_clients(
                "portfolio.accounts.",
                received_topic,
                _account_state_frame(wallet, kind="reconciliation", sequence_id=2),
            )
            await worker_sleeping.wait()

            assert await bridge.unsubscribe_websocket(websocket, "portfolio.accounts.") is True

        assert worker_cancelled.is_set()
        assert bridge._account_trailing_tasks == {}
        assert bridge._account_trailing_frames == {}

    @pytest.mark.asyncio
    async def test_resubscribe_during_unsubscribe_drain_preserves_tracking(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """A resubscribe during trailing cancellation cannot become a ghost.

        Given: Unsubscribe is draining a cancelled account trailing worker.
        When: The same socket resubscribes to the same topic during that await.
        Then: Its replacement remains registered, tracked, and counted.
        """
        websocket, removed = await self._subscribe_account_root(bridge)
        root = "portfolio.accounts."
        wallet = "00000000-0000-7000-8000-000000000001"
        received_topic = f"portfolio.accounts.{wallet}"
        message = _account_state_frame(wallet)
        event = AccountStateChangedEventData.model_validate_json(message)
        key = (websocket, root, received_topic)
        worker_started = asyncio.Event()
        cancellation_started = asyncio.Event()
        release_cancellation = asyncio.Event()

        async def blocked_trailing_worker() -> None:
            """Hold cancellation open while the replacement is registered."""
            worker_started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancellation_started.set()
                await release_cancellation.wait()
                raise

        worker = asyncio.create_task(blocked_trailing_worker())
        bridge._account_trailing_tasks[key] = worker
        bridge._account_trailing_frames[key] = (message, event)
        await asyncio.wait_for(worker_started.wait(), timeout=1.0)
        unsubscribe: asyncio.Task[bool] | None = None

        with (
            patch.object(bridge, "start_zmq_subscriber", new=AsyncMock()),
            patch.object(bridge, "stop_zmq_subscriber", new=AsyncMock()) as stop_subscriber,
        ):
            try:
                unsubscribe = asyncio.create_task(bridge.unsubscribe_websocket(websocket, root))
                await asyncio.wait_for(cancellation_started.wait(), timeout=1.0)

                assert websocket not in bridge.topic_subscriptions[root]
                assert await bridge.subscribe_websocket(websocket, root) is True
                replacement = bridge.topic_subscriptions[root][websocket]
                assert replacement is not removed

                release_cancellation.set()
                assert await asyncio.wait_for(unsubscribe, timeout=1.0) is True

                assert bridge.topic_subscriptions[root][websocket] is replacement
                assert bridge.client_subscriptions[websocket] == {root}
                assert bridge.topic_metrics[root].active_subscribers == len(
                    bridge.topic_subscriptions[root]
                )
                assert bridge.topic_metrics[root].active_subscribers == 1
                stop_subscriber.assert_not_awaited()
                assert bridge._account_trailing_tasks == {}
                assert bridge._account_trailing_frames == {}
            finally:
                release_cancellation.set()
                if unsubscribe is not None and not unsubscribe.done():
                    await asyncio.gather(unsubscribe, return_exceptions=True)
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_cleanup_cancels_all_blocked_account_trailing_workers(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """Bridge cleanup drains every wallet's pending trailing delivery."""
        _, _ = await self._subscribe_account_root(bridge)
        wallet = "00000000-0000-7000-8000-000000000001"
        received_topic = f"portfolio.accounts.{wallet}"
        worker_sleeping = asyncio.Event()

        async def blocked_sleep(delay: float) -> None:
            """Block only the trailing wait while letting cleanup yield."""
            if delay == 0:
                return
            worker_sleeping.set()
            await asyncio.Event().wait()

        with (
            patch.object(
                bridge,
                "_enforce_account_state_scope",
                new=AsyncMock(return_value=True),
            ),
            patch("snapper.interface.websocket.bridge.time.time", side_effect=[100.0, 100.1]),
            patch("snapper.interface.websocket.bridge.asyncio.sleep", side_effect=blocked_sleep),
        ):
            await bridge._forward_to_clients(
                "portfolio.accounts.", received_topic, _account_state_frame(wallet)
            )
            await bridge._forward_to_clients(
                "portfolio.accounts.",
                received_topic,
                _account_state_frame(wallet, kind="reconciliation", sequence_id=2),
            )
            await worker_sleeping.wait()

            await bridge.cleanup()

        assert bridge._account_trailing_tasks == {}
        assert bridge._account_trailing_frames == {}

    @pytest.mark.asyncio
    async def test_cleanup_stops_subscribers_before_trailing_worker_drain(
        self,
        bridge: ZmqWebSocketBridgeService,
    ) -> None:
        """Verify cleanup closes the subscriber-to-trailing-worker race.

        Given: A subscriber poised to coalesce a frame during worker drainage.
        When: Bridge cleanup begins.
        Then: The subscriber is stopped before it can create another worker.
        """
        websocket, subscription = await self._subscribe_account_root(bridge)
        root = "portfolio.accounts."
        wallet = "00000000-0000-7000-8000-000000000001"
        received_topic = f"portfolio.accounts.{wallet}"
        message = _account_state_frame(wallet, kind="reconciliation")
        event = AccountStateChangedEventData.model_validate_json(message)
        key = (websocket, root, received_topic)
        worker_started = asyncio.Event()
        worker_draining = asyncio.Event()
        subscriber_started = asyncio.Event()
        subscriber_cancelled = asyncio.Event()

        async def blocked_worker() -> None:
            """Expose cancellation while cleanup drains the existing worker."""
            worker_started.set()
            try:
                await asyncio.Event().wait()
            finally:
                worker_draining.set()
                await asyncio.sleep(0)

        async def racing_subscriber() -> None:
            """Attempt to install a replacement worker during the old race."""
            subscriber_started.set()
            try:
                await worker_draining.wait()
            except asyncio.CancelledError:
                subscriber_cancelled.set()
                raise
            subscription.last_sent_by_topic[received_topic] = 100.0
            assert bridge._coalesce_account_frame(
                subscription=subscription,
                topic=root,
                received_topic=received_topic,
                message_str=message,
                payload=event,
                current_time=100.1,
            )

        existing_worker = asyncio.create_task(blocked_worker())
        subscriber = asyncio.create_task(racing_subscriber())
        bridge._account_trailing_tasks[key] = existing_worker
        bridge._account_trailing_frames[key] = (message, event)
        bridge.subscriber_tasks[root] = subscriber
        await worker_started.wait()
        await subscriber_started.wait()

        try:
            await bridge.cleanup()

            assert subscriber_cancelled.is_set()
            assert bridge._account_trailing_tasks == {}
            assert bridge._account_trailing_frames == {}
        finally:
            await bridge._cancel_all_account_trailing()
            subscriber.cancel()
            await asyncio.gather(subscriber, return_exceptions=True)


class TestAlertsFailClosedParsing:
    """Bridge fail-closed parsing for ``alerts.*`` frames.

    Four guards in :meth:`_maybe_parse_alerts_payload` must drop the
    frame BEFORE :func:`enforce_alerts_scope` is invoked, so the filter
    never sees malformed input. Each guard increments the bridge's
    ``invalid_messages`` topic metric and emits a warning. Mirrors the
    orders.events. fail-closed contract for the web (WebSocket) live-refresh path.
    """

    @pytest.fixture
    def bridge(self) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge with mocked context."""
        with patch("snapper.interface.websocket.bridge.get_settings") as mock_settings:
            mock_settings.return_value.zmq_broker_xpub = "tcp://localhost:5556"
            mock_settings.return_value.zmq_publisher = "tcp://localhost:5555"
            return ZmqWebSocketBridgeService(connection_manager=MagicMock())

    def _seed_alerts_subscription(self, bridge: ZmqWebSocketBridgeService) -> tuple[AsyncMock, str]:
        """Wire one ``alerts.`` subscriber + return the mock ws."""
        topic = "alerts."
        mock_ws = AsyncMock()
        sub = TopicSubscriptionModel(websocket=mock_ws, throttle_ms=0, client_id="viewer-1")
        bridge.topic_subscriptions[topic] = {sub.websocket: sub}
        bridge.topic_metrics[topic] = TopicMetricsModel()
        return mock_ws, topic

    @pytest.mark.asyncio
    async def test_drops_malformed_json_payload(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Non-parsable JSON drops without forwarding."""
        mock_ws, topic = self._seed_alerts_subscription(bridge)
        await bridge._forward_to_clients(topic, "alerts.user-X.order_fill_full", "{not-json")
        mock_ws.send_text.assert_not_awaited()
        assert bridge.topic_metrics[topic].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_drops_non_dict_payload(self, bridge: ZmqWebSocketBridgeService) -> None:
        """Top-level non-dict (list / string / number) drops."""
        mock_ws, topic = self._seed_alerts_subscription(bridge)
        await bridge._forward_to_clients(topic, "alerts.user-X.order_fill_full", "[1, 2, 3]")
        mock_ws.send_text.assert_not_awaited()
        assert bridge.topic_metrics[topic].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_drops_payload_missing_user_public_id(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Missing ``user_public_id`` key drops (cannot authorize)."""
        mock_ws, topic = self._seed_alerts_subscription(bridge)
        await bridge._forward_to_clients(
            topic,
            "alerts.user-X.order_fill_full",
            '{"type": "alert_event", "title": "X"}',
        )
        mock_ws.send_text.assert_not_awaited()
        assert bridge.topic_metrics[topic].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_drops_payload_with_non_string_user_public_id(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Non-string ``user_public_id`` (int / null / dict) drops."""
        mock_ws, topic = self._seed_alerts_subscription(bridge)
        await bridge._forward_to_clients(
            topic,
            "alerts.user-X.order_fill_full",
            '{"type": "alert_event", "user_public_id": null}',
        )
        mock_ws.send_text.assert_not_awaited()
        assert bridge.topic_metrics[topic].invalid_messages == 1

    @pytest.mark.asyncio
    async def test_drops_malformed_frame_without_topic_metrics_entry(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Malformed frame on a topic missing from topic_metrics still drops cleanly.

        Given: A subscription on ``alerts.`` with no ``topic_metrics`` entry,
        When: A malformed ``alerts.*`` frame arrives,
        Then: The frame is dropped without raising; no metric is updated.
        """
        topic = "alerts."
        mock_ws = AsyncMock()
        sub = TopicSubscriptionModel(websocket=mock_ws, throttle_ms=0, client_id="viewer-1")
        bridge.topic_subscriptions[topic] = {sub.websocket: sub}
        await bridge._forward_to_clients(topic, "alerts.user-X.order_fill_full", "{not-json")
        mock_ws.send_text.assert_not_awaited()


class TestAlertsScopeEnforcementOnBridge:
    """End-to-end ``alerts.*`` scope check through the bridge.

    Three cases: (a) matching user receives the frame; (b) mismatched
    user is dropped; (c) ADMIN bypass forwards regardless of payload
    user. Each case stubs :class:`WebSocketAuthManager` so the bridge
    resolves the principal for the destination socket.
    """

    @pytest.fixture
    def bridge(self) -> ZmqWebSocketBridgeService:
        """Provide ZMQ bridge with mocked context."""
        with patch("snapper.interface.websocket.bridge.get_settings") as mock_settings:
            mock_settings.return_value.zmq_broker_xpub = "tcp://localhost:5556"
            mock_settings.return_value.zmq_publisher = "tcp://localhost:5555"
            return ZmqWebSocketBridgeService(connection_manager=MagicMock())

    def _seed_alerts_subscription(
        self, bridge: ZmqWebSocketBridgeService, client_id: str
    ) -> tuple[AsyncMock, str]:
        """Wire one ``alerts.`` subscriber + return the mock ws + topic."""
        topic = "alerts."
        mock_ws = AsyncMock()
        sub = TopicSubscriptionModel(websocket=mock_ws, throttle_ms=0, client_id=client_id)
        bridge.topic_subscriptions[topic] = {sub.websocket: sub}
        bridge.topic_metrics[topic] = TopicMetricsModel()
        return mock_ws, topic

    def _viewer(self, user_public_id: str) -> AuthPrincipal:
        """VIEWER principal carrying the given ``user_public_id``."""
        return AuthPrincipal(
            username=f"viewer-{user_public_id}",
            role=UserRole.VIEWER,
            user_public_id=user_public_id,
            operator_public_ids=["op-1"],
            primary_operator_public_id="op-1",
        )

    @pytest.mark.asyncio
    async def test_forwards_when_user_public_id_matches(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Matching ``user_public_id`` forwards the alert frame to the subscriber."""
        mock_ws, topic = self._seed_alerts_subscription(bridge, "viewer-X")
        principal = self._viewer("user-X")
        manager_stub = MagicMock()
        manager_stub.get_authenticated_user.return_value = principal
        with patch("snapper.interface.websocket.bridge.WebSocketAuthManager") as mock_manager_cls:
            mock_manager_cls.get_instance.return_value = manager_stub
            payload = json.dumps(
                {
                    "type": "alert_event",
                    "user_public_id": "user-X",
                    "alert_type": "order_fill_full",
                    "title": "Filled",
                    "body": "BTC 1.0",
                }
            )
            await bridge._forward_to_clients(topic, "alerts.user-X.order_fill_full", payload)
        mock_ws.send_text.assert_awaited_once_with(payload)

    @pytest.mark.asyncio
    async def test_drops_when_user_public_id_mismatches(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """Mismatched ``user_public_id`` drops the frame — no cross-user leak."""
        mock_ws, topic = self._seed_alerts_subscription(bridge, "viewer-Y")
        principal = self._viewer("user-Y")
        manager_stub = MagicMock()
        manager_stub.get_authenticated_user.return_value = principal
        with patch("snapper.interface.websocket.bridge.WebSocketAuthManager") as mock_manager_cls:
            mock_manager_cls.get_instance.return_value = manager_stub
            payload = json.dumps(
                {
                    "type": "alert_event",
                    "user_public_id": "user-X",
                    "alert_type": "order_fill_full",
                    "title": "Filled",
                    "body": "BTC 1.0",
                }
            )
            await bridge._forward_to_clients(topic, "alerts.user-X.order_fill_full", payload)
        mock_ws.send_text.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_admin_bypass_forwards_regardless_of_user_match(
        self, bridge: ZmqWebSocketBridgeService
    ) -> None:
        """ADMIN sees every user's alerts — bypass forwards even on mismatch."""
        mock_ws, topic = self._seed_alerts_subscription(bridge, "admin-1")
        admin = AuthPrincipal(
            username="admin-1",
            role=UserRole.ADMIN,
            user_public_id="user-admin",
            operator_public_ids=["op-1"],
            primary_operator_public_id="op-1",
        )
        manager_stub = MagicMock()
        manager_stub.get_authenticated_user.return_value = admin
        with patch("snapper.interface.websocket.bridge.WebSocketAuthManager") as mock_manager_cls:
            mock_manager_cls.get_instance.return_value = manager_stub
            payload = json.dumps(
                {
                    "type": "alert_event",
                    "user_public_id": "user-X",
                    "alert_type": "order_fill_full",
                    "title": "Filled",
                    "body": "BTC 1.0",
                }
            )
            await bridge._forward_to_clients(topic, "alerts.user-X.order_fill_full", payload)
        mock_ws.send_text.assert_awaited_once_with(payload)
