"""Listener that brings the feed heartbeats to the market-data watchdog.

It is a module of its own because :mod:`snapper.config.env_contract` imports the
watchdog's settings, and the message sockets import the configuration.
"""

import asyncio
import contextlib
import logging
from typing import Final

import zmq
import zmq.asyncio

from snapper.application.market_data_watchdog.feed_lag import FEED_HEARTBEAT_PREFIX
from snapper.application.market_data_watchdog.feed_lag import FeedLag
from snapper.application.market_data_watchdog.feed_lag import FeedLagSnapshot
from snapper.application.market_data_watchdog.feed_lag import FeedLagTracker
from snapper.messaging.infrastructure.validated_socket import HWM_AUDIT
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.infrastructure.validated_socket import apply_hwm
from snapper.messaging.infrastructure.validated_socket import apply_subscriber_keepalive

logger = logging.getLogger(__name__)

_RECV_BACKOFF_SECONDS: Final = 1.0


class FeedLagListener:
    """Listens to the feed heartbeats on the message broker.

    The watchdog owns it and calls :meth:`start` on every tick. That does
    nothing while the listener runs, and starts it again if it has stopped.
    """

    def __init__(self, zmq_broker_xpub: str, *, tracker: FeedLagTracker | None = None) -> None:
        """Remember the broker without connecting to it.

        Args:
            zmq_broker_xpub: Broker XPUB endpoint to subscribe on.
            tracker: Tracker that takes the readings; ``None`` builds one from
                the environment.
        """
        self._zmq_broker_xpub = zmq_broker_xpub
        self._tracker = tracker if tracker is not None else FeedLagTracker()
        self._context: zmq.asyncio.Context | None = None
        self._subscriber: ValidatedSubscriber | None = None
        self._listen_task: asyncio.Task[None] | None = None

    def verdicts(self) -> list[FeedLag]:
        """Return every feed whose recent readings allow a verdict.

        Returns:
            The result of :meth:`FeedLagTracker.verdicts`.
        """
        return self._tracker.verdicts()

    def snapshots(self) -> list[FeedLagSnapshot]:
        """Return the newest candle-build delay reading for every fresh feed.

        Returns:
            The result of :meth:`FeedLagTracker.snapshots`.
        """
        return self._tracker.snapshots()

    async def start(self) -> None:
        """Subscribe to the feed heartbeats unless the listener already runs.

        Raises:
            Exception: When the socket can't be opened. Nothing is left open.
        """
        if self._listen_task is not None and not self._listen_task.done():
            return
        await self.stop()
        try:
            self._context = zmq.asyncio.Context()
            raw_socket = self._context.socket(zmq.SUB)
            subscriber = ValidatedSubscriber(raw_socket)
            self._subscriber = subscriber
            apply_hwm(raw_socket, rcvhwm=HWM_AUDIT)
            apply_subscriber_keepalive(raw_socket)
            raw_socket.connect(self._zmq_broker_xpub)
            subscriber.subscribe(FEED_HEARTBEAT_PREFIX)
        except Exception:
            await self.stop()
            raise
        self._listen_task = asyncio.create_task(self._listen(subscriber))
        logger.info("Feed lag listener: listening for %s*", FEED_HEARTBEAT_PREFIX)

    async def stop(self) -> None:
        """Stop the listener and close its socket; safe when it never ran."""
        task, subscriber, context = self._listen_task, self._subscriber, self._context
        self._listen_task = self._subscriber = self._context = None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        if subscriber is not None:
            subscriber.close()
        if context is not None:
            context.term()

    async def _listen(self, subscriber: ValidatedSubscriber) -> None:
        """Pass every received heartbeat to the tracker until cancelled.

        Args:
            subscriber: Subscribed socket.
        """
        while True:
            try:
                topic, payload = await subscriber.recv_multipart()
            except Exception:
                logger.exception("Feed lag listener: receiving a heartbeat failed; continuing")
                await asyncio.sleep(_RECV_BACKOFF_SECONDS)
                continue
            self._tracker.record(topic, payload)
