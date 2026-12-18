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
from snapper.infrastructure.symbols.mapper import SymbolMapperService
from snapper.messaging.publishers.candle_aggregator import SUPPORTED_SYNTHESIS_TIMEFRAMES
from snapper.messaging.publishers.native_candle_finalizer import window_seconds
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.topics.builders import parse_market_topic

MISSING_CANDLE_GRACE: Final = timedelta(minutes=20)
"""Allow five minutes beyond the publisher's 15-minute recovery limit."""

_REPORTS_BEFORE_ADVANCING: Final = 4
"""Allow one dropped heartbeat before the notification rule's three-beat gate."""

_RECEIPT_WINDOWS: Final = 64
"""Number of aligned windows retained per topic, including any gaps."""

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


def _is_tokenized_equity(instrument: str) -> bool:
    """Identify Kraken equities by catalog class or a WebSocket-only xStock or SPV base."""
    mapper = SymbolMapperService.get_instance()
    if mapper.kraken_asset_classes.get(instrument) == "tokenized_asset":
        return True
    base = mapper.native_to_kraken_ws.get(instrument, "").partition("/")[0]
    return (len(base) > 1 and base.endswith("x")) or (len(base) > 3 and base.endswith("SPV"))


def _topic_width(topic: str) -> timedelta:
    """Return the window width for an eligible synthesized Kraken candle topic."""
    parsed = parse_market_topic(topic)
    if (
        parsed is None
        or parsed.exchange != ExchangeEnum.KRAKEN
        or parsed.data_type != MarketDataTypeEnum.CANDLES
    ):
        return timedelta()
    timeframe = parsed.timeframe or ""
    if timeframe not in SUPPORTED_SYNTHESIS_TIMEFRAMES or _is_tokenized_equity(parsed.instrument):
        return timedelta()
    return timedelta(seconds=window_seconds(timeframe))


@dataclass(frozen=True)
class MissingCandle:
    """One overdue window identified by subscription and UTC close."""

    topic: str
    close: datetime
    other_topics: int = 0

    @property
    def reason(self) -> str:
        """Describe the exact missing window for operators.

        Returns:
            The topic, missed close in UTC, and any additional affected topics.
        """
        detail = f"Missing closed candle on {self.topic} at {self.close:%Y-%m-%d %H:%M:%S} UTC"
        if self.other_topics:
            return f"{detail} (other affected topics: {self.other_topics})"
        return detail


@dataclass
class _TopicWindows:
    """Keep recent receipts and one active gap on the topic's UTC grid."""

    width: timedelta
    settled_through: datetime
    received: set[datetime] = field(default_factory=set)
    first_missed: datetime | None = None
    reports: int = 0

    def receive(self, opened: datetime) -> None:
        """Retain the receipt if its open belongs to the UTC grid."""
        if (opened - _UTC_EPOCH) % self.width:
            return
        self.received.add(opened)
        floor = self._history_start(max(self.received))
        self.received = {receipt for receipt in self.received if receipt >= floor}

    def _history_start(self, latest: datetime) -> datetime:
        """Return the oldest opening in the fixed-size lookback."""
        return latest - (_RECEIPT_WINDOWS - 1) * self.width

    def _find_missing(self, due: datetime) -> datetime | None:
        """Look for a skipped opening even when the most recent due bar arrived."""
        latest = max(due, max(self.received, default=due))
        opened = max(self.settled_through + self.width, self._history_start(latest))
        while opened <= due:
            if opened not in self.received:
                return opened
            opened += self.width
        return None

    def _has_receipts(self, first: datetime, last: datetime) -> bool:
        """Check every aligned opening in an inclusive range."""
        received_count = sum(first <= opened <= last for opened in self.received)
        return received_count == (last - first) // self.width + 1

    def _can_settle(self, first_missed: datetime, due: datetime) -> bool:
        """Require continuous delivery after the due window before clearing the gap."""
        latest = max(self.received, default=self.settled_through)
        if due < first_missed or latest < due:
            return False
        return self._has_receipts(due + self.width, latest) and (
            self.reports >= _REPORTS_BEFORE_ADVANCING or self._has_receipts(first_missed, due)
        )

    def evaluate(self, now: datetime) -> datetime | None:
        """Reconcile the current deadline and return the active gap's opening."""
        cutoff = now - MISSING_CANDLE_GRACE - self.width
        due = cutoff - (cutoff - _UTC_EPOCH) % self.width
        if self.first_missed is None and due > self.settled_through:
            self.first_missed = self._find_missing(due)
            if self.first_missed is None:
                self.settled_through = due
        elif self.first_missed is not None and self._can_settle(self.first_missed, due):
            self.settled_through = due
            self.first_missed = None
            self.reports = 0
        return self.first_missed


class MissingCandleTracker:
    """Observe closed candle receipts and evaluate their deadlines on a UTC clock."""

    def __init__(self, topics: list[str], ready_at: datetime) -> None:
        """Start monitoring at the first full window after readiness."""
        self._topics: dict[str, _TopicWindows] = {}
        elapsed = ready_at - _UTC_EPOCH
        for topic in topics:
            if width := _topic_width(topic):
                first_open = _UTC_EPOCH - (-elapsed // width) * width
                self._topics[topic] = _TopicWindows(width, first_open - width)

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
            if windows.settled_through < opened <= now:
                windows.receive(opened.astimezone(UTC))

    def overdue(self, now: datetime) -> MissingCandle | None:
        """Find the earliest overdue close across the subscriptions.

        Args:
            now: Time when evaluating the deadlines.

        Returns:
            The earliest overdue window, or None when every topic is current.
        """
        gaps: list[tuple[datetime, str]] = []
        for topic, windows in self._topics.items():
            opened = windows.evaluate(now)
            if opened is not None:
                gaps.append((opened + windows.width, topic))
        if not gaps:
            return None
        closed, topic = min(gaps, key=lambda gap: gap[0])
        return MissingCandle(topic, closed, len(gaps) - 1)

    def mark_reported(self) -> None:
        """Credit a successfully published missing-candle beat to every active topic."""
        for windows in self._topics.values():
            if windows.first_missed is not None:
                windows.reports = min(windows.reports + 1, _REPORTS_BEFORE_ADVANCING)
