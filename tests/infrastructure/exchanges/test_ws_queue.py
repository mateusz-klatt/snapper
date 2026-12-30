"""Unit tests for event-driven exchange WebSocket queue helpers."""

import asyncio
from datetime import UTC
from datetime import datetime
from types import SimpleNamespace

import pytest

from snapper.infrastructure.exchanges._trade_candle_builder import QueuedCandleStream
from snapper.infrastructure.exchanges._ws_queue import attach_connector_wake_hooks
from snapper.infrastructure.exchanges._ws_queue import iter_ws_queue
from snapper.infrastructure.exchanges._ws_queue import wake_ws_queue
from snapper.infrastructure.exchanges.contracts import CandleUpdate


@pytest.mark.asyncio
async def test_wake_ws_queue_enqueues_once_and_iter_skips_sentinel() -> None:
    """Wake sentinels unblock waiting queue consumers and skip non-empty or full queues.

    Given: Bounded empty, populated, and full queues.
    When: ``wake_ws_queue`` and ``iter_ws_queue`` operate across empty, fast-path,
        and sentinel wake transitions before ``should_stop`` becomes True.
    Then: Real items yield in order via both ``get_nowait`` and ``await get``,
        sentinels never yield, and full queues do not raise ``QueueFull``.
    """
    queue: asyncio.Queue[int] = asyncio.Queue(maxsize=1)
    stopped = False
    delivered: list[int] = []

    async def reader() -> None:
        async for value in iter_ws_queue(queue, lambda: stopped):
            delivered.append(value)

    task = asyncio.create_task(reader())
    await asyncio.sleep(0)

    wake_ws_queue(queue)
    await asyncio.sleep(0)
    assert delivered == []

    queue.put_nowait(42)
    wake_ws_queue(queue)
    await asyncio.sleep(0)
    assert delivered == [42]

    queue.put_nowait(7)
    queue._queue.append(99)
    stopped = False
    await asyncio.sleep(0)
    assert delivered == [42, 7, 99]

    stopped = True
    wake_ws_queue(queue)
    await task

    full_queue: asyncio.Queue[int] = asyncio.Queue(maxsize=1)
    full_queue.put_nowait(1)
    wake_ws_queue(full_queue)
    assert full_queue.get_nowait() == 1
    assert full_queue.empty()


@pytest.mark.asyncio
async def test_attach_connector_wake_hooks_fires_when_connector_tasks_finish() -> None:
    """Connector run task done callbacks invoke the registered wake callback.

    Given: A client exposing both ``_conn`` and ``_private_conn`` run tasks.
    When: Connector tasks complete or a client omits connectors.
    Then: Each finished connector task invokes the wake callback cleanly.
    """
    wakes = 0

    def on_wake() -> None:
        nonlocal wakes
        wakes += 1

    async def noop() -> None:
        return None

    client = SimpleNamespace(
        _conn=SimpleNamespace(task=asyncio.create_task(noop())),
        _private_conn=SimpleNamespace(task=asyncio.create_task(noop())),
    )
    attach_connector_wake_hooks(client, on_wake)
    await asyncio.gather(client._conn.task, client._private_conn.task)
    assert wakes == 2

    empty_client = SimpleNamespace(_conn=None)
    attach_connector_wake_hooks(empty_client, on_wake)
    assert wakes == 2


class _DummyQueuedStream(QueuedCandleStream):
    """Minimal concrete QueuedCandleStream subclass for ownership branch testing."""

    _candle_venue = "TestVenue"

    def __init__(self) -> None:
        """Initialize minimal queue and task state."""
        self._candle_queue: asyncio.Queue[CandleUpdate] = asyncio.Queue()
        self._candle_aggregator_task: asyncio.Task[None] | None = None
        self._candle_stream_owner: object | None = None

    async def _candle_aggregator(self) -> None:
        """Sleep indefinitely until cancelled."""
        await asyncio.Event().wait()


@pytest.mark.asyncio
async def test_queued_candle_stream_stale_owner_close_preserves_new_owner() -> None:
    """Closing a superseded candle iterator leaves the replacement owner untouched.

    Given: A first candle iterator waiting on an empty queue and a second
        iterator that takes ownership of ``_candle_stream_owner``,
    When: The superseded first iterator closes via ``aclose()``,
    Then: The active owner and aggregator task remain intact until the current
        owner closes.
    """
    stream = _DummyQueuedStream()
    candle = CandleUpdate(
        symbol="BTC-USD",
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        vwap=100.2,
        trades=3,
        volume=1.5,
        interval_begin=datetime(2026, 10, 28, 21, 0, tzinfo=UTC),
        interval=60,
    )
    stream._candle_queue.put_nowait(candle)
    first = stream._subscribe_candles_impl(["BTC-USD"], "1m")
    assert await anext(first) is candle
    first_owner = stream._candle_stream_owner
    aggregator_task = stream._candle_aggregator_task
    assert first_owner is not None
    assert aggregator_task is not None

    second = stream._subscribe_candles_impl(["BTC-USD"], "1m")
    pending_second = asyncio.ensure_future(anext(second))
    await asyncio.sleep(0)
    second_owner = stream._candle_stream_owner
    assert second_owner is not first_owner

    with pytest.raises(StopAsyncIteration):
        await anext(first)
    await first.aclose()
    assert stream._candle_stream_owner is second_owner
    assert stream._candle_aggregator_task is aggregator_task

    pending_second.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending_second
    await second.aclose()
    assert stream._candle_stream_owner is None
