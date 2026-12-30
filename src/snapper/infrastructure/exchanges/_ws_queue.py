"""Event-driven queue iteration and close-wake helpers for exchange feeds."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Callable
from typing import Any
from typing import Final
from typing import cast

WS_QUEUE_WAKE: Final[Any] = object()
_CONNECTOR_ATTRS: Final = ("_conn", "_private_conn", "_pub_conn", "_priv_conn")
_QUEUE_DRAIN_COOPERATIVE_YIELD_EVERY: Final[int] = 64


def wake_ws_queue(queue: asyncio.Queue[Any]) -> None:
    """Wake a blocked queue consumer without evicting queued items.

    Args:
        queue: Queue whose awaiting getter should re-evaluate liveness.
    """
    if queue.empty() and not queue.full():
        queue.put_nowait(WS_QUEUE_WAKE)


def handoff_ws_queue[T](previous_queue: asyncio.Queue[T]) -> asyncio.Queue[T]:
    """Transfer real queued items into a fresh queue and wake superseded waiters.

    Giving each consumer generation its own ``asyncio.Queue`` instance ensures
    an incoming iterator cannot pop ``WS_QUEUE_WAKE`` ahead of a blocked older
    getter and leave the stale getter able to dequeue a subsequent live item.

    Args:
        previous_queue: Queue instance still awaited by superseded readers.

    Returns:
        A new bounded queue containing any unconsumed non-sentinel items.
    """
    next_queue: asyncio.Queue[T] = asyncio.Queue(maxsize=previous_queue.maxsize)
    while not previous_queue.empty():
        queued: Any = previous_queue.get_nowait()
        if queued is not WS_QUEUE_WAKE:
            next_queue.put_nowait(cast(T, queued))
    wake_ws_queue(previous_queue)
    return next_queue


def attach_connector_wake_hooks(client: object, on_done: Callable[[], None]) -> None:
    """Invoke ``on_done`` when any SDK connector run task on ``client`` finishes.

    Supports both Futures (``_conn``, ``_private_conn``) and Spot (``_pub_conn``,
    ``_priv_conn``) SDK WebSocket connector attributes.

    Args:
        client: Spot or Futures SDK client holding connector run tasks.
        on_done: Callback waking waiting queue consumers so terminal flags surface.
    """
    for attr in _CONNECTOR_ATTRS:
        connector = getattr(client, attr, None)
        task = None if connector is None else getattr(connector, "task", None)
        if isinstance(task, asyncio.Task):
            task.add_done_callback(lambda _task: on_done())


async def dequeue_ws_queue(queue: asyncio.Queue[Any], ready_burst: int) -> tuple[Any, int]:
    """Pop one queued item or sentinel, yielding cooperatively on long drains.

    Args:
        queue: Source asyncio queue of exchange updates or ``WS_QUEUE_WAKE``.
        ready_burst: Count of consecutive ready items drained without awaiting.

    Returns:
        Tuple of the dequeued item or wake sentinel and updated ``ready_burst``.
    """
    if not queue.empty():
        if ready_burst >= _QUEUE_DRAIN_COOPERATIVE_YIELD_EVERY:
            await asyncio.sleep(0)
            return WS_QUEUE_WAKE, 0
        return queue.get_nowait(), ready_burst + 1
    return await queue.get(), 0


async def iter_ws_queue[T](
    queue: asyncio.Queue[T],
    should_stop: Callable[[], bool],
) -> AsyncIterator[T]:
    """Drain queued items with zero-allocation fast path and silent empty awaits.

    Reads populated queues via ``get_nowait()`` and awaits ``queue.get()`` directly
    when empty, avoiding per-message ``asyncio.wait_for`` timers and polling sleeps
    while yielding cooperatively on long bursts and honoring ``WS_QUEUE_WAKE``.

    Args:
        queue: Source asyncio queue of exchange updates.
        should_stop: Predicate returning True when the consumer should exit or raise.

    Yields:
        Non-sentinel items from ``queue`` while ``should_stop()`` remains False.
    """
    ready_burst = 0
    while not should_stop():
        item, ready_burst = await dequeue_ws_queue(queue, ready_burst)
        if item is WS_QUEUE_WAKE:
            continue
        yield cast(T, item)
