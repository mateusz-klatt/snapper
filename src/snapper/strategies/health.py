"""Strategy health monitoring and heartbeat emission.

Provides health status classification, feed health aggregation,
and periodic heartbeat publishing for trading strategies.
"""

import asyncio
import logging
import time
from datetime import UTC
from datetime import datetime
from typing import Any
from uuid import uuid7

from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_MISSING_CLOSED_CANDLE
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.json_types import JsonObject
from snapper.core.types import HealthStatusEnum
from snapper.interface.websocket.schemas import HealthStatus
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.topics.builders import heartbeat_topic_from_component
from snapper.strategies.missing_candles import MissingCandle
from snapper.strategies.missing_candles import MissingCandleTracker

logger = logging.getLogger(__name__)


def _apply_missing_candle(
    status: HealthStatus, meta: JsonObject, missing: MissingCandle | None
) -> HealthStatus:
    """Raise heartbeat severity and preserve any existing degradation metadata."""
    if missing is None:
        return status
    if not (meta.get(DEGRADED_CODE_META_KEY) or meta.get(DEGRADED_REASON_META_KEY)):
        meta[DEGRADED_CODE_META_KEY] = DEGRADED_MISSING_CLOSED_CANDLE
        meta[DEGRADED_REASON_META_KEY] = missing.reason
    return HealthStatusEnum.WARNING if status == HealthStatusEnum.HEALTHY else status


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

    @staticmethod
    def classify_health_status(lag_ms: int) -> HealthStatus:
        """Classify health status based on data lag.

        Args:
            lag_ms: Milliseconds since last data received.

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

    def build_heartbeat_envelope(self, lag_ms: int, topic: str) -> HeartbeatData:
        """Build a heartbeat envelope with current strategy state.

        Args:
            lag_ms: Milliseconds since last data received.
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
        }
        reason = self.strategy.degraded_reason
        if isinstance(reason, str):
            meta[DEGRADED_REASON_META_KEY] = reason
            meta[DEGRADED_CODE_META_KEY] = self.strategy.degraded_code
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
