"""Track the earliest outstanding closed candle on each live subscription."""

from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

from snapper.core.types import ExchangeEnum
from snapper.core.types import MarketDataTypeEnum
from snapper.messaging.publishers.native_candle_finalizer import window_seconds
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.topics.builders import parse_market_topic

MISSING_CANDLE_GRACE: Final = timedelta(minutes=20)
"""Allow five minutes beyond the publisher's 15-minute recovery limit."""

_REPORTS_BEFORE_ADVANCING: Final = 3
"""Number of published heartbeats needed by the system degradation rule."""

_OPTION: Final = "missing_candle_alert"
_UTC_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)


def missing_candle_alert_enabled(params: Mapping[str, object] | None) -> bool:
    """Read the strategy opt-in.

    Args:
        params: Existing per-strategy parameters.

    Returns:
        The configured boolean, defaulting to False.

    Raises:
        ValueError: The option was supplied with a non-boolean value.
    """
    value = (params or {}).get(_OPTION, False)
    if not isinstance(value, bool):
        raise ValueError(f"{_OPTION} must be a boolean")
    return value


def _topic_width(topic: str) -> timedelta:
    """Return the publisher's window width for a full Kraken candle topic."""
    parsed = parse_market_topic(topic)
    if (
        parsed is None
        or parsed.exchange != ExchangeEnum.KRAKEN
        or parsed.data_type != MarketDataTypeEnum.CANDLES
    ):
        return timedelta()
    return timedelta(seconds=window_seconds(parsed.timeframe or ""))


@dataclass(frozen=True)
class MissingCandle:
    """One overdue window identified by subscription and UTC close."""

    topic: str
    close: datetime

    @property
    def reason(self) -> str:
        """Describe the exact missing window for operators.

        Returns:
            The topic and its missed close in UTC.
        """
        return f"Missing closed candle on {self.topic} at {self.close:%Y-%m-%d %H:%M:%S} UTC"


@dataclass
class _TopicWindows:
    """Retain the first gap and a grace period of receipts beyond it."""

    width: timedelta
    next_open: datetime
    received: set[datetime] = field(default_factory=set)
    reports: int = 0
    compacted_through: datetime = datetime.min.replace(tzinfo=UTC)

    def _advance(self, first_open: datetime) -> None:
        """Find the next outstanding window from the retained receipts."""
        self.next_open = first_open
        while self.next_open in self.received:
            self.next_open += self.width
        self.received = {opened for opened in self.received if opened > self.next_open}
        self.reports = 0

    def receive(self, opened: datetime, now: datetime) -> None:
        """Apply one aligned receipt while keeping later storage bounded."""
        if (opened - _UTC_EPOCH) % self.width:
            return

        latest = max(self.received, default=self.next_open)
        retained_from = latest - (MISSING_CANDLE_GRACE // self.width) * self.width
        if opened == self.next_open:
            self._advance(max(opened, self.compacted_through) + self.width)
        elif opened >= retained_from and opened not in self.received:
            self.received.add(opened)
            if opened > latest:
                self._accept_newer(opened, now)

    def _accept_newer(self, opened: datetime, now: datetime) -> None:
        """Coalesce old windows after the gap was reported and flow resumed."""
        retained_from = opened - (MISSING_CANDLE_GRACE // self.width) * self.width
        expired = {receipt for receipt in self.received if receipt < retained_from}
        self.compacted_through = max(expired, default=self.compacted_through)
        self.received.difference_update(expired)
        horizon = now - MISSING_CANDLE_GRACE
        if self.reports >= _REPORTS_BEFORE_ADVANCING and opened + 2 * self.width > horizon:
            first_unexpired = horizon - (horizon - _UTC_EPOCH) % self.width
            self._advance(max(self.next_open + self.width, first_unexpired, retained_from))


class MissingCandleTracker:
    """Observe closed candle receipts and evaluate their deadlines on a UTC clock."""

    def __init__(self, topics: list[str], ready_at: datetime) -> None:
        """Start monitoring at the first full window after readiness."""
        self._topics: dict[str, _TopicWindows] = {}
        elapsed = ready_at - _UTC_EPOCH
        for topic in topics:
            if width := _topic_width(topic):
                first_open = _UTC_EPOCH - (-elapsed // width) * width
                self._topics[topic] = _TopicWindows(width, first_open)

    def __bool__(self) -> bool:
        """Return whether there are eligible subscriptions."""
        return bool(self._topics)

    def record(self, topic: str, candle: CandleData, now: datetime) -> None:
        """Record a closed candle by its opening time and exact bus topic.

        Args:
            topic: Topic received on the bus.
            candle: Decoded candle frame.
            now: Time when the strategy received the frame.
        """
        windows = self._topics.get(topic)
        opened = candle.open_at
        if windows is not None and candle.complete and opened.utcoffset() is not None:
            if windows.next_open <= opened <= now:
                windows.receive(opened.astimezone(UTC), now)

    def overdue(self, now: datetime) -> MissingCandle | None:
        """Find the earliest overdue close across the subscriptions.

        Args:
            now: Time when evaluating the deadlines.

        Returns:
            The earliest overdue window, or None when every topic is current.
        """
        earliest: MissingCandle | None = None
        for topic, windows in self._topics.items():
            closed = windows.next_open + windows.width
            if now >= closed + MISSING_CANDLE_GRACE and (
                earliest is None or closed < earliest.close
            ):
                earliest = MissingCandle(topic, closed)
        return earliest

    def mark_reported(self, now: datetime, reason: str) -> None:
        """Credit a sent heartbeat if it still names the outstanding window.

        Args:
            now: Timestamp of the heartbeat.
            reason: Missing candle reason in the published heartbeat.
        """
        missing = self.overdue(now)
        if missing is not None and missing.reason == reason:
            windows = self._topics[missing.topic]
            windows.reports = min(windows.reports + 1, _REPORTS_BEFORE_ADVANCING)
