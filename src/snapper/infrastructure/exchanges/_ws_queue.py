"""Event-driven queue iteration and close-wake helpers for exchange feeds."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Callable
from typing import Any
from typing import Final
from typing import cast

WS_QUEUE_WAKE: Final[Any] = object()


def wake_ws_queue(queue: asyncio.Queue[Any]) -> None:
    """Wake a blocked queue consumer without evicting queued items.

    Args:
        queue: Queue whose awaiting getter should re-evaluate liveness.
    """
    if queue.empty() and not queue.full():
        queue.put_nowait(WS_QUEUE_WAKE)


def attach_connector_wake_hooks(client: Any, on_done: Callable[[], None]) -> None:
    """Invoke ``on_done`` when any SDK connector run task on ``client`` finishes.

    Args:
        client: Spot or Futures SDK client holding ``_conn`` or ``_private_conn``.
        on_done: Callback waking waiting queue consumers so terminal flags surface.
    """
    for attr in ("_conn", "_private_conn"):
        connector = getattr(client, attr, None)
        task = None if connector is None else getattr(connector, "task", None)
        if isinstance(task, asyncio.Task):
            task.add_done_callback(lambda _task: on_done())


async def iter_ws_queue[T](
    queue: asyncio.Queue[T],
    should_stop: Callable[[], bool],
) -> AsyncIterator[T]:
    """Drain queued items with zero-allocation fast path and silent empty awaits.

    Reads populated queues via ``get_nowait()`` and awaits ``queue.get()`` directly
    when empty, avoiding per-message ``asyncio.wait_for`` timers and polling sleeps
    while honoring ``WS_QUEUE_WAKE`` wakeups to re-check ``should_stop``.

    Args:
        queue: Source asyncio queue of exchange updates.
        should_stop: Predicate returning True when the consumer should exit or raise.

    Yields:
        Non-sentinel items from ``queue`` while ``should_stop()`` remains False.
    """
    while not should_stop():
        item: Any = queue.get_nowait() if not queue.empty() else await queue.get()
        if item is WS_QUEUE_WAKE:
            continue
        yield cast(T, item)
