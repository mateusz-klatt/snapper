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
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.json_types import JsonObject
from snapper.core.types import HealthStatusEnum
from snapper.data.strategy_inventory import StrategyInventoryScope
from snapper.interface.websocket.schemas import HealthStatus
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.topics.builders import heartbeat_topic_from_component

logger = logging.getLogger(__name__)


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
        status = self.classify_health_status(lag_ms)
        meta: JsonObject = {
            "inputs": self.strategy.inputs,
            "outputs": self.strategy.outputs,
            "output_topics": self.strategy.output_topics,
            "running": self.strategy._running,
            "feed_health": self.build_feed_health(),
        }
        if self.strategy.EXITS_IN_PROCESS is True:
            meta["exit_guard"] = StrategyInventoryScope(
                self.strategy.consult_strategy_public_id,
                self.strategy.config.wallet_public_id,
                self.strategy.exchange,
                self.strategy.outputs[0],
            ).heartbeat_key
        reason = self.strategy.degraded_reason
        if isinstance(reason, str):
            meta[DEGRADED_REASON_META_KEY] = reason
            meta[DEGRADED_CODE_META_KEY] = self.strategy.degraded_code
            if status == HealthStatusEnum.HEALTHY:
                status = HealthStatusEnum.WARNING
        return HeartbeatData(
            public_id=str(uuid7()),
            timestamp=datetime.now(UTC),
            session_id=tracker.session_id if tracker else "",
            sequence_id=tracker.next_sequence(topic) if tracker else 0,
            component=f"strategy.{self.strategy.name}",
            sequence=self.strategy.heartbeat_seq,
            status=status,
            lag_ms=lag_ms,
            meta=meta,
        )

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
                    hb_msg = self.build_heartbeat_envelope(lag_ms, hb_topic)
                    if self.strategy.msg_publisher:
                        await self.strategy.msg_publisher.send(hb_topic, hb_msg)
                except Exception as e:
                    logger.exception(f"Strategy {self.strategy.name}: Heartbeat error: {e}")
        except asyncio.CancelledError:
            logger.info(f"Strategy {self.strategy.name}: Heartbeat loop cancelled")
            raise
