"""Validated ZMQ socket wrappers with topic validation.

This module provides wrapper classes around ZMQ PUB and SUB sockets that
validate topic strings before sending or subscribing. This prevents
invalid topic hierarchies from entering the messaging system.

Validation ensures topics follow the structured hierarchy:
- market.{exchange}.{instrument}.{type}
- orders.commands.{exchange}.{instrument}.{cmd}
- orders.events.{exchange}.{instrument}.{event}
- signals.{exchange}.{instrument}.live
- system.{type}[.{component}[.{name}]]
- admin.{resource}

Classes
-------
ValidatedPublisher
    PUB socket wrapper validating topics before send.
ValidatedSubscriber
    SUB socket wrapper validating patterns before subscribe.

Exceptions
----------
TopicValidationError
    Raised when a topic string fails validation.

Example:
-------
Publishing with validation::

    ctx = zmq.asyncio.Context()
    raw_socket = ctx.socket(zmq.PUB)
    raw_socket.connect("tcp://localhost:5555")

    publisher = ValidatedPublisher(raw_socket)
    await publisher.send_multipart("market.kraken.BTC-USD.ticks", payload)

    # This raises TopicValidationError:
    await publisher.send_multipart("invalid-topic", payload)

Subscribing with validation::

    raw_socket = ctx.socket(zmq.SUB)
    raw_socket.connect("tcp://localhost:5556")

    subscriber = ValidatedSubscriber(raw_socket)
    subscriber.subscribe("market.kraken.")  # Prefix pattern OK
    topic, payload = await subscriber.recv_multipart()
"""

import contextlib
from time import perf_counter_ns
from typing import Final

import zmq
import zmq.asyncio
from loguru import logger

from snapper.messaging.infrastructure.tick_probe import get_probe
from snapper.messaging.topics.validation import TopicValidationError
from snapper.messaging.topics.validation import validate_subscription_pattern
from snapper.messaging.topics.validation import validate_topic

__all__ = [
    "HWM_AUDIT",
    "HWM_BROKER",
    "HWM_MARKET_DATA",
    "HWM_ORDER_FLOW",
    "SUBSCRIBER_TCP_KEEPALIVE_CNT",
    "SUBSCRIBER_TCP_KEEPALIVE_IDLE_S",
    "SUBSCRIBER_TCP_KEEPALIVE_INTVL_S",
    "ValidatedPublisher",
    "ValidatedSubscriber",
    "apply_hwm",
    "apply_subscriber_keepalive",
]

HWM_ORDER_FLOW = 0

HWM_BROKER = 50_000

HWM_MARKET_DATA = 20_000

HWM_AUDIT = 10_000

SUBSCRIBER_TCP_KEEPALIVE_IDLE_S: Final[int] = 60
SUBSCRIBER_TCP_KEEPALIVE_INTVL_S: Final[int] = 15
SUBSCRIBER_TCP_KEEPALIVE_CNT: Final[int] = 4


def apply_hwm(
    socket: zmq.asyncio.Socket | zmq.Socket[bytes],
    *,
    sndhwm: int | None = None,
    rcvhwm: int | None = None,
) -> None:
    """Set send and/or receive high water marks on a ZMQ socket.

    Must be called before ``connect()`` or ``bind()`` for the limits
    to apply to all subsequent messages.

    Args:
        socket: Raw ZMQ socket (async or sync).
        sndhwm: Send high water mark (outgoing queue depth).
            0 means unlimited.  ``None`` leaves the libzmq default (1000).
        rcvhwm: Receive high water mark (incoming queue depth).
            0 means unlimited.  ``None`` leaves the libzmq default (1000).
    """
    if sndhwm is not None:
        socket.setsockopt(zmq.SNDHWM, sndhwm)
    if rcvhwm is not None:
        socket.setsockopt(zmq.RCVHWM, rcvhwm)


def apply_subscriber_keepalive(socket: zmq.asyncio.Socket | zmq.Socket[bytes]) -> None:
    """Enable bounded OS-level TCP keepalive on a ZMQ subscriber socket.

    Must be called before ``connect()`` so the kernel detects dead or
    half-open TCP connections to the broker within roughly two minutes
    (60s idle plus 4 probes at 15s intervals) instead of the 2-hour kernel
    default. ZMTP heartbeats (``HEARTBEAT_IVL``/``TIMEOUT``/``TTL``) are
    intentionally omitted on ``SUB`` sockets because under ``RCVHWM``
    backpressure libzmq 4.3.5 stops reading TCP, lets heartbeat replies time
    out, and can abort the process with ``Assertion failed: _input_stopped``
    once draining resumes.

    Args:
        socket: Raw ZMQ SUB socket (async or sync).
    """
    socket.setsockopt(zmq.TCP_KEEPALIVE, 1)
    socket.setsockopt(zmq.TCP_KEEPALIVE_IDLE, SUBSCRIBER_TCP_KEEPALIVE_IDLE_S)
    socket.setsockopt(zmq.TCP_KEEPALIVE_INTVL, SUBSCRIBER_TCP_KEEPALIVE_INTVL_S)
    socket.setsockopt(zmq.TCP_KEEPALIVE_CNT, SUBSCRIBER_TCP_KEEPALIVE_CNT)


class ValidatedPublisher:
    """Topic-validated wrapper around a ZMQ PUB socket.

    Validates topic strings before sending messages, ensuring they conform
    to the messaging system's topic hierarchy. Invalid topics raise
    TopicValidationError.

    Attributes:
        _socket: Underlying async ZMQ PUB socket.

    Example:
            raw_socket = context.socket(zmq.PUB)
            raw_socket.connect("tcp://localhost:5555")
            publisher = ValidatedPublisher(raw_socket)
            await publisher.send_multipart(
                "market.kraken.BTC-USD.ticks"
                tick_data.encode()
    """

    def __init__(self, socket: zmq.asyncio.Socket):
        """Initialize the validated publisher.

        Args:
            socket: An async ZMQ PUB socket to wrap.
        """
        self._socket = socket

    async def send_multipart(
        self,
        topic: str,
        payload: bytes,
        *,
        flags: int = 0,
    ) -> None:
        """Send a message with topic validation.

        Validates the topic against messaging hierarchy rules before sending.
        The message is sent as two frames: [topic, payload].

        The tick probe (enabled by ``SNAPPER_TICK_PROBE``) records
        ``validate_topic`` and ``socket_send`` separately so an operator
        can attribute publisher hot-path latency between the regex
        validation and the awaited ZMQ socket send (which can stall
        under broker / HWM backpressure).

        Args:
            topic: Topic string (e.g., "market.kraken.BTC-USD.ticks").
            payload: Message payload as bytes.
            flags: Optional ZMQ send flags.

        Raises:
            TopicValidationError: If topic fails validation.
        """
        probe = get_probe()
        t0 = perf_counter_ns()
        is_valid, error_msg = validate_topic(topic)
        t1 = perf_counter_ns()
        probe.record("validate_topic", t1 - t0)
        if not is_valid:
            raise TopicValidationError(f"Invalid topic '{topic}': {error_msg}")
        logger.debug(f"ZMQ PUB: {topic} ({len(payload)} bytes)")
        await self._socket.send_multipart(
            [topic.encode("utf-8"), payload],
            flags=flags,
        )
        probe.record("socket_send", perf_counter_ns() - t1)

    def close(self) -> None:
        """Close the underlying socket."""
        with contextlib.suppress(Exception):
            self._socket.setsockopt(zmq.LINGER, 0)
        self._socket.close()

    def __del__(self) -> None:
        """Attempt to close the underlying socket during garbage collection."""
        try:
            self.close()
        except Exception:
            return

    def setsockopt(self, option: int, value: int) -> None:
        """Set a socket option.

        Args:
            option: ZMQ option constant (e.g., zmq.LINGER).
            value: Option value.
        """
        self._socket.setsockopt(option, value)


class ValidatedSubscriber:
    """Pattern-validated wrapper around a ZMQ SUB socket.

    Validates subscription patterns before subscribing, ensuring they
    conform to the messaging system's topic hierarchy. Invalid patterns
    raise TopicValidationError.

    Supports both full topic subscriptions and prefix patterns
    (ending with '.').

    Attributes:
        _socket: Underlying async ZMQ SUB socket.

    Example:
        ::

            raw_socket = context.socket(zmq.SUB)
            raw_socket.connect("tcp://localhost:5556")
            subscriber = ValidatedSubscriber(raw_socket)

            subscriber.subscribe("market.kraken.")  # All Kraken market data
            topic, payload = await subscriber.recv_multipart()
    """

    def __init__(self, socket: zmq.asyncio.Socket):
        """Initialize the validated subscriber.

        Args:
            socket: An async ZMQ SUB socket to wrap.
        """
        self._socket = socket

    def subscribe(
        self,
        pattern: str,
    ) -> None:
        """Subscribe to a topic pattern with validation.

        Validates the pattern against messaging hierarchy rules. Patterns
        can be full topics or prefixes (ending with '.').

        Args:
            pattern: Topic or prefix pattern to subscribe to.

        Raises:
            TopicValidationError: If pattern fails validation.
        """
        is_valid, error_msg = validate_subscription_pattern(pattern)
        if not is_valid:
            raise TopicValidationError(f"Invalid subscription pattern '{pattern}': {error_msg}")
        logger.info(f"ZMQ SUB: Subscribing to pattern: {pattern}")
        self._socket.setsockopt_string(zmq.SUBSCRIBE, pattern)

    def unsubscribe(self, pattern: str) -> None:
        """Unsubscribe from a topic pattern.

        Args:
            pattern: Topic or prefix pattern to unsubscribe from.
        """
        logger.info(f"ZMQ SUB: Unsubscribing from pattern: {pattern}")
        self._socket.setsockopt_string(zmq.UNSUBSCRIBE, pattern)

    async def recv_multipart(self, flags: int = 0) -> tuple[str, bytes]:
        """Receive a multipart message.

        Expects a 2-part message: [topic, payload].

        Args:
            flags: Optional ZMQ receive flags.

        Returns:
            Tuple of (topic string, payload bytes).

        Raises:
            ValueError: If message doesn't have exactly 2 parts.
        """
        parts = await self._socket.recv_multipart(flags=flags)
        if len(parts) != 2:
            raise ValueError(f"Expected 2-part message, got {len(parts)} parts")
        topic = parts[0].decode("utf-8")
        payload = parts[1]
        logger.debug(f"ZMQ SUB: Received {topic} ({len(payload)} bytes)")
        return topic, payload

    def has_pending(self) -> bool:
        """Report whether a received message is still waiting to be read.

        Reads the events through the asyncio socket's own ``get``. The
        inherited ``getsockopt`` consumes the wake-up without rescheduling it,
        which can stall a receive that is waiting in another task.

        Returns:
            True while the reader is behind its own receive queue.
        """
        return bool(int(self._socket.get(zmq.EVENTS)) & zmq.POLLIN)

    def close(self) -> None:
        """Close the underlying socket."""
        with contextlib.suppress(Exception):
            self._socket.setsockopt(zmq.LINGER, 0)
        self._socket.close()

    def __del__(self) -> None:
        """Attempt to close the underlying socket during garbage collection."""
        try:
            self.close()
        except Exception:
            return

    def setsockopt(self, option: int, value: int) -> None:
        """Set a socket option.

        Args:
            option: ZMQ option constant (e.g., zmq.LINGER).
            value: Option value.
        """
        self._socket.setsockopt(option, value)
