"""Unit tests for event-driven exchange WebSocket queue helpers."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from types import SimpleNamespace

import pytest

from snapper.infrastructure.exchanges._trade_candle_builder import QueuedCandleStream
from snapper.infrastructure.exchanges._ws_queue import WS_QUEUE_WAKE
from snapper.infrastructure.exchanges._ws_queue import attach_connector_wake_hooks
from snapper.infrastructure.exchanges._ws_queue import handoff_ws_queue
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
        _pub_conn=SimpleNamespace(task=asyncio.create_task(noop())),
        _priv_conn=SimpleNamespace(task=asyncio.create_task(noop())),
    )
    attach_connector_wake_hooks(client, on_wake)
    await asyncio.gather(
        client._conn.task,
        client._private_conn.task,
        client._pub_conn.task,
        client._priv_conn.task,
    )
    assert wakes == 4

    empty_client = SimpleNamespace(_conn=None)
    attach_connector_wake_hooks(empty_client, on_wake)
    assert wakes == 4


@pytest.mark.asyncio
async def test_handoff_ws_queue_preserves_real_items_and_drops_stale_wake() -> None:
    """Queue handoff moves real items to the new queue while skipping wake sentinels.

    Given: A bounded queue holding a stale wake sentinel and two real queued items,
    When: ``handoff_ws_queue`` creates a replacement queue and wakes the old one,
    Then: The new queue retains both real items in order while the old queue holds only
        a wake sentinel.
    """
    old_queue: asyncio.Queue[int] = asyncio.Queue(maxsize=4)
    old_queue.put_nowait(WS_QUEUE_WAKE)
    old_queue.put_nowait(11)
    old_queue.put_nowait(22)

    new_queue = handoff_ws_queue(old_queue)
    assert new_queue.maxsize == 4
    assert [new_queue.get_nowait(), new_queue.get_nowait()] == [11, 22]
    assert new_queue.empty()
    assert old_queue.get_nowait() is WS_QUEUE_WAKE
    assert old_queue.empty()


@pytest.mark.asyncio
async def test_queued_candle_stream_handoff_isolates_blocked_old_waiter_from_live_candles() -> None:
    """Blocked stale candle waiters never steal wakes or real candles on handoff.

    Given: A first candle iterator blocked in ``queue.get()`` on an empty queue,
    When: A replacement iterator takes ownership and a live candle is queued immediately,
    Then: The stale iterator terminates with ``StopAsyncIteration`` without touching the new
        candle, and the replacement iterator yields the live candle.
    """

    async def _pull_candle(stream_iter: AsyncIterator[CandleUpdate]) -> CandleUpdate:
        """Await one item from the candle stream iterator."""
        return await anext(stream_iter)

    stream = _DummyQueuedStream()
    old_queue = stream._candle_queue
    first = stream._subscribe_candles_impl(["BTC-USD"], "1m")
    pending_first: asyncio.Task[CandleUpdate] = asyncio.create_task(_pull_candle(first))
    await asyncio.sleep(0)
    old_owner = stream._candle_stream_owner

    second = stream._subscribe_candles_impl(["BTC-USD"], "1m")
    pending_second: asyncio.Task[CandleUpdate] = asyncio.create_task(_pull_candle(second))
    await asyncio.sleep(0)
    assert stream._candle_stream_owner is not old_owner
    assert stream._candle_queue is not old_queue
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

    with pytest.raises(StopAsyncIteration):
        await asyncio.wait_for(pending_first, timeout=1.0)
    assert await asyncio.wait_for(pending_second, timeout=1.0) is candle

    await first.aclose()
    await second.aclose()
    assert stream._candle_stream_owner is None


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


@pytest.mark.asyncio
async def test_iter_ws_queue_yields_cooperatively_during_full_queue_drain() -> None:
    """Draining a saturated queue yields to sibling tasks at the cooperative burst limit.

    Given: A queue pre-filled with 150 ready items and a runnable sibling task.
    When: ``iter_ws_queue`` drains the queue via its non-empty fast path.
    Then: Sibling work executes mid-drain rather than starving until all 150 items complete.
    """
    queue: asyncio.Queue[int] = asyncio.Queue(maxsize=200)
    for idx in range(150):
        queue.put_nowait(idx)

    seen: list[int] = []
    peer_ran_at: int | None = None
    peer_task: asyncio.Task[None] | None = None

    async def _peer() -> None:
        nonlocal peer_ran_at
        peer_ran_at = len(seen)

    async for value in iter_ws_queue(queue, lambda: len(seen) >= 150):
        seen.append(value)
        if peer_task is None:
            peer_task = asyncio.create_task(_peer())

    assert peer_task is not None
    await peer_task
    assert seen == list(range(150))
    assert peer_ran_at is not None
    assert 1 < peer_ran_at < 150
