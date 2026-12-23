"""Strategy health monitoring and heartbeat emission.

Provides health status classification, feed health aggregation,
and periodic heartbeat publishing for trading strategies.
"""

import asyncio
import logging
import time
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Any
from uuid import uuid7

from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_MISSING_CLOSED_CANDLE
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.degraded_codes import DEGRADED_SIGNAL_WRITE_HUNG
from snapper.core.json_types import JsonObject
from snapper.core.types import ExchangeEnum
from snapper.core.types import HealthStatusEnum
from snapper.core.types import MarketDataTypeEnum
from snapper.interface.websocket.schemas import HealthStatus
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.publishers.native_candle_finalizer import window_seconds
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.topics.builders import ParsedMarketTopic
from snapper.messaging.topics.builders import heartbeat_topic_from_component
from snapper.messaging.topics.builders import parse_market_topic
from snapper.strategies.missing_candles import MissingCandle
from snapper.strategies.missing_candles import MissingCandleTracker

logger = logging.getLogger(__name__)


def _apply_missing_candle(
    status: HealthStatus, meta: JsonObject, missing: MissingCandle | None
) -> HealthStatus:
    """Flag overdue candles on a healthy heartbeat with no degradation metadata."""
    if missing is None or status != HealthStatusEnum.HEALTHY:
        return status
    if DEGRADED_CODE_META_KEY in meta or DEGRADED_REASON_META_KEY in meta:
        return status
    meta[DEGRADED_CODE_META_KEY] = DEGRADED_MISSING_CLOSED_CANDLE
    meta[DEGRADED_REASON_META_KEY] = missing.reason
    return HealthStatusEnum.WARNING


class StrategyHealthMonitor:
    """Monitors strategy health and emits periodic heartbeats.

    Reads strategy state to classify health, build feed health
    summaries, and publish heartbeat envelopes via ZMQ.

    Attributes:
        strategy: Reference to the owning strategy instance.
    """

    def __init__(self, strategy: Any) -> None:
        """Initialize the health monitor.

        Args:
            strategy: The BaseStrategy instance to monitor.
        """
        self.strategy = strategy
        self.feed_heartbeat_topics: dict[str, str] = {}
        self._candle_inputs: dict[str, tuple[ParsedMarketTopic, timedelta]] = {}
        self._latest_candle_closes: dict[str, datetime] = {}
        for topic in strategy.inputs:
            parsed = parse_market_topic(topic)
            if parsed is None:
                continue
            feed = parsed.exchange
            if parsed.exchange == ExchangeEnum.PAPER and parsed.source_exchange:
                feed = f"{feed}.{parsed.source_exchange}"
            heartbeat_topic = heartbeat_topic_from_component(f"feed.{feed}")
            self.feed_heartbeat_topics[heartbeat_topic] = feed
            if (
                parsed.exchange != ExchangeEnum.PAPER
                and parsed.data_type == MarketDataTypeEnum.CANDLES
            ):
                self._candle_inputs[topic] = (
                    parsed,
                    timedelta(seconds=window_seconds(parsed.timeframe or "")),
                )

    def reset_observations(self) -> None:
        """Clear observations when starting a new strategy run."""
        self.strategy._feed_heartbeats.clear()
        self._latest_candle_closes.clear()

    def record_closed_candle(self, topic: str, candle: CandleData) -> None:
        """Record the latest closed live candle matching an exact input.

        Args:
            topic: Topic received on the bus.
            candle: Validated candle frame.
        """
        configured = self._candle_inputs.get(topic)
        if configured is None or candle.origin != "live" or not candle.complete:
            return
        parsed, width = configured
        if not width or (candle.exchange, candle.instrument, candle.timeframe) != (
            parsed.exchange,
            parsed.instrument,
            parsed.timeframe,
        ):
            return
        opened = candle.open_at
        if opened.utcoffset() is None or opened > datetime.now(UTC) - width:
            return
        closed = opened + width
        previous = self._latest_candle_closes.get(topic)
        if previous is None or closed > previous:
            self._latest_candle_closes[topic] = closed

    def _closed_candle_ages(self, now: datetime) -> JsonObject:
        """Return the elapsed milliseconds since each observed input candle closed."""
        ages: JsonObject = {}
        for topic in self._candle_inputs:
            closed = self._latest_candle_closes.get(topic)
            ages[topic] = (
                int((now - closed).total_seconds() * 1000)
                if closed is not None and closed <= now
                else None
            )
        return ages

    @staticmethod
    def classify_health_status(lag_ms: int) -> HealthStatus:
        """Classify health status based on data lag.

        Args:
            lag_ms: Milliseconds since the last subscriber frame.

        Returns:
            Health status string.
        """
        if lag_ms < 2000:
            return HealthStatusEnum.HEALTHY
        if lag_ms < 10000:
            return HealthStatusEnum.WARNING
        return HealthStatusEnum.ERROR

    def build_feed_health(self) -> JsonObject | None:
        """Build feed health summary from cached heartbeats.

        Returns:
            Feed health dict or None if no heartbeats collected.
        """
        if not self.strategy._feed_heartbeats:
            return None
        current_time = time.time()
        feed_health: JsonObject = {}
        for feed_key, heartbeat in self.strategy._feed_heartbeats.items():
            age_ms = int((current_time - heartbeat["timestamp"]) * 1000)
            entry: JsonObject = {
                "status": heartbeat["status"],
                "lag_ms": heartbeat["lag_ms"],
                "heartbeat_age_ms": age_ms,
                "healthy": age_ms < 5000,
            }
            feed_health[feed_key] = entry
        return feed_health

    def _degradation(self) -> tuple[str, str | None] | None:
        """Combine the strategy's own problem with a signal write that has hung.

        The own problem can concern an open position, so it keeps its code and
        the hung write is only added to its reason.

        Returns:
            The reason and its code, or ``None`` when there is no problem.
        """
        hung: str | None = self.strategy._signal_writes.hung_reason
        reason = self.strategy.degraded_reason
        if isinstance(reason, str):
            return (f"{reason}; {hung}" if hung else reason), self.strategy.degraded_code
        return (hung, DEGRADED_SIGNAL_WRITE_HUNG) if hung else None

    def build_heartbeat_envelope(self, lag_ms: int, topic: str) -> HeartbeatData:
        """Build a heartbeat envelope with current strategy state.

        Args:
            lag_ms: Milliseconds since the last subscriber frame.
            topic: Heartbeat ZMQ topic for provenance allocation.

        Returns:
            Complete heartbeat data with provenance set.
        """
        tracker = self.strategy.msg_publisher.tracker if self.strategy.msg_publisher else None
        now = datetime.now(UTC)
        status = self.classify_health_status(lag_ms)
        meta: JsonObject = {
            "inputs": self.strategy.inputs,
            "outputs": self.strategy.outputs,
            "output_topics": self.strategy.output_topics,
            "running": self.strategy._running,
            "feed_health": self.build_feed_health(),
            "expected_feeds": [*self.feed_heartbeat_topics.values()],
            "closed_candle_age_ms": self._closed_candle_ages(now),
        }
        degradation = self._degradation()
        if degradation is not None:
            meta[DEGRADED_REASON_META_KEY], meta[DEGRADED_CODE_META_KEY] = degradation
            if status == HealthStatusEnum.HEALTHY:
                status = HealthStatusEnum.WARNING
        candles: MissingCandleTracker | None = self.strategy._missing_candles
        missing = candles.overdue(now) if candles is not None and self.strategy._running else None
        status = _apply_missing_candle(status, meta, missing)
        return HeartbeatData(
            public_id=str(uuid7()),
            timestamp=now,
            session_id=tracker.session_id if tracker else "",
            sequence_id=tracker.next_sequence(topic) if tracker else 0,
            component=f"strategy.{self.strategy.name}",
            sequence=self.strategy.heartbeat_seq,
            status=status,
            lag_ms=lag_ms,
            meta=meta,
        )

    async def _publish_heartbeat(self, topic: str, lag_ms: int) -> None:
        """Credit all active gaps after successfully publishing the missing-candle code."""
        message = self.build_heartbeat_envelope(lag_ms, topic)
        publisher: MessagePublisher | None = self.strategy.msg_publisher
        if publisher is None:
            return
        candles: MissingCandleTracker | None = self.strategy._missing_candles
        await publisher.send(topic, message)
        code = message.meta.get(DEGRADED_CODE_META_KEY)
        if candles is not None and code == DEGRADED_MISSING_CLOSED_CANDLE:
            candles.mark_reported()

    async def heartbeat_loop(self) -> None:
        """Background loop for emitting strategy heartbeats."""
        await asyncio.sleep(1.0)
        try:
            while self.strategy._running:
                await asyncio.sleep(2.0)
                try:
                    self.strategy.heartbeat_seq += 1
                    lag_ms = int((time.time() - self.strategy.last_data_timestamp) * 1000)
                    component = f"strategy.{self.strategy.name}"
                    hb_topic = heartbeat_topic_from_component(component)
                    await self._publish_heartbeat(hb_topic, lag_ms)
                except Exception as e:
                    logger.exception(f"Strategy {self.strategy.name}: Heartbeat error: {e}")
        except asyncio.CancelledError:
            logger.info(f"Strategy {self.strategy.name}: Heartbeat loop cancelled")
            raise
