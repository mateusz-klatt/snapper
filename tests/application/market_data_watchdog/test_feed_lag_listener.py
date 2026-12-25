"""Tests for :mod:`snapper.application.market_data_watchdog.feed_lag_listener`."""

import asyncio
import contextlib
from collections.abc import Generator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
import zmq
import zmq.asyncio

from snapper.application.market_data_watchdog import feed_lag_listener as listener_module
from snapper.application.market_data_watchdog.feed_lag import FeedLagStatus
from snapper.application.market_data_watchdog.feed_lag import FeedLagTracker
from snapper.application.market_data_watchdog.feed_lag_listener import FeedLagListener
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.schemas.data import HeartbeatData

_TOPIC = "system.heartbeats.feed.kraken"


def _heartbeat(at: datetime) -> bytes:
    """Build a heartbeat of a feed that is ten minutes behind."""
    through = at - timedelta(minutes=10)
    frame = HeartbeatData(
        public_id=str(uuid7()),
        timestamp=at,
        session_id="feed-1",
        sequence_id=1,
        component="feed.kraken",
        sequence=1,
        status="healthy",
        lag_ms=0,
        meta={"venue": {"trade_candles": {"completed_through": through.isoformat()}}},
    )
    return frame.publish_to(_TOPIC)


@pytest.fixture
def broker() -> Generator[zmq.Socket[bytes]]:
    """Return a publishing socket on a free local port."""
    context = zmq.Context()
    socket = context.socket(zmq.PUB)
    socket.setsockopt(zmq.LINGER, 0)
    socket.bind("tcp://127.0.0.1:*")
    yield socket
    socket.close()
    context.term()


def _endpoint(broker: zmq.Socket[bytes]) -> str:
    """Return the address the broker socket got."""
    return cast(bytes, broker.getsockopt(zmq.LAST_ENDPOINT)).rstrip(b"\x00").decode()


@pytest.mark.asyncio
async def test_heartbeats_reach_the_tracker(broker: zmq.Socket[bytes]) -> None:
    """The listener subscribes to the topic the feeds really publish on.

    Given: A listener on a real socket.
    When: Heartbeats of a late feed are published over two minutes of feed time.
    Then: The feed is behind, and stopping closes the socket.
    """
    listener = FeedLagListener(
        _endpoint(broker), tracker=FeedLagTracker(threshold_seconds=180, duration_seconds=120)
    )
    await listener.start()
    at = datetime(2026, 12, 23, 13, 50, tzinfo=UTC)
    with contextlib.suppress(TimeoutError):
        async with asyncio.timeout(20):
            while not listener.verdicts():
                at += timedelta(seconds=30)
                broker.send_multipart([_TOPIC.encode(), _heartbeat(at)])
                await asyncio.sleep(0.02)
    assert [(lag.exchange, lag.status, lag.lag_seconds) for lag in listener.verdicts()] == [
        ("kraken", FeedLagStatus.BEHIND, 600)
    ]
    await listener.stop()
    assert (listener._listen_task, listener._subscriber, listener._context) == (None, None, None)


@pytest.mark.asyncio
async def test_start_keeps_a_running_listener_and_replaces_a_dead_one(
    broker: zmq.Socket[bytes],
) -> None:
    """Calling start on every tick supervises the listener.

    Given: A running listener.
    When: Start is called again, and once more after its task has died.
    Then: The first call changes nothing, and the second one starts a new task.
    """
    listener = FeedLagListener(_endpoint(broker))
    await listener.start()
    first = listener._listen_task
    assert first is not None
    await listener.start()
    assert listener._listen_task is first
    first.cancel()
    await asyncio.wait({first})
    await listener.start()
    assert listener._listen_task is not None
    assert listener._listen_task is not first
    await listener.stop()


@pytest.mark.asyncio
async def test_a_broken_address_leaves_nothing_open() -> None:
    """A failed start can be tried again on the next tick.

    Given: A listener with an address that isn't one.
    When: It is started.
    Then: The error is raised, and no socket, context or task is left.
    """
    listener = FeedLagListener("nowhere")
    with pytest.raises(zmq.ZMQError):
        await listener.start()
    assert (listener._listen_task, listener._subscriber, listener._context) == (None, None, None)


@pytest.mark.asyncio
async def test_a_failed_receive_does_not_end_the_listener(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One bad receive costs a pause, not the listener.

    Given: A subscriber that fails once and then delivers a heartbeat.
    When: The listener runs until it is cancelled.
    Then: It pauses once and still passes the heartbeat on.
    """
    pause = AsyncMock()
    monkeypatch.setattr(listener_module.asyncio, "sleep", pause)
    tracker = MagicMock()
    listener = FeedLagListener("tcp://127.0.0.1:1", tracker=tracker)
    subscriber = MagicMock()
    subscriber.recv_multipart = AsyncMock(
        side_effect=[ValueError("three parts"), (_TOPIC, b"{}"), asyncio.CancelledError]
    )
    with pytest.raises(asyncio.CancelledError):
        await listener._listen(cast(ValidatedSubscriber, subscriber))
    pause.assert_awaited_once_with(1.0)
    tracker.record.assert_called_once_with(_TOPIC, b"{}")


@pytest.mark.asyncio
async def test_stop_without_start_does_nothing() -> None:
    """A disabled watchdog never starts its listener.

    Given: A listener that was never started.
    When: It is stopped.
    Then: Nothing happens, and it has no verdict.
    """
    listener = FeedLagListener("tcp://127.0.0.1:1")
    await listener.stop()
    assert listener.verdicts() == []
    assert listener.snapshots() == []
