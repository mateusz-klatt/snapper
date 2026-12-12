"""Verify missing candle tracking, strategy heartbeats, and operator paging."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from datetime import tzinfo
from typing import ClassVar
from typing import Self
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest
from pydantic import ValidationError

from snapper.application.notify.rules.critical_system_error import CriticalSystemErrorRule
from snapper.application.notify.rules.critical_system_error import _degraded_label
from snapper.application.process_manager.process_parameters import StrategyProcessParameters
from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_MISSING_CLOSED_CANDLE
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import ExchangeEnum
from snapper.core.types import HealthStatusEnum
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.i18n.catalog import resolve_alert_strings
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.schemas.data import HeartbeatData
from snapper.strategies import base
from snapper.strategies import health
from snapper.strategies.base import BaseStrategy
from snapper.strategies.health import _apply_missing_candle
from snapper.strategies.missing_candles import MissingCandle
from snapper.strategies.missing_candles import MissingCandleTracker
from snapper.strategies.models import StrategyConfig
from snapper.strategies.oneshot_roundtrip import OneShotRoundtrip

HOUR = timedelta(hours=1)
MINUTE = timedelta(minutes=1)
START = datetime(2026, 12, 12, 10, tzinfo=UTC)
TOPIC = "market.kraken.BTC-USD.candles.1h"
MINUTE_TOPIC = "market.kraken.BTC-USD.candles.1m"
HEARTBEAT_TOPIC = "system.heartbeats.strategy.candle_test"
CODE = DEGRADED_MISSING_CLOSED_CANDLE


class _Clock(datetime):
    """Provide deterministic UTC time to the strategy and heartbeat."""

    current: ClassVar[datetime] = START

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> Self:
        """Return the instant set by the test."""
        return cls.fromtimestamp(cls.current.timestamp(), tz)


class _FailingStrategy(BaseStrategy):
    """Fail in the callback after the framework has received a candle."""

    async def on_candle(self, instrument: str, candle: CandleData) -> None:
        """Simulate a strategy-local error."""
        raise RuntimeError("callback failed")

    async def reset(self) -> None:
        """Supply the reset hook for the test strategy."""


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> type[_Clock]:
    """Freeze time at the beginning of each strategy test."""
    monkeypatch.setattr(_Clock, "current", START)
    monkeypatch.setattr(base, "datetime", _Clock)
    monkeypatch.setattr(health, "datetime", _Clock)
    return _Clock


def _strategy(topics: list[str], params: JsonObject) -> _FailingStrategy:
    """Create a paper strategy reading the given topics."""
    return _FailingStrategy(
        StrategyConfig("candle_test", "test", topics, ["BTC-USD"], params=params)
    )


def _bar(opened: datetime, *, complete: bool = True) -> CandleData:
    """Build a candle whose publication timestamp differs from its opening."""
    return CandleData(
        public_id="019dbb34-f439-77bd-afa8-ee5321d60307",
        timestamp=START + 7 * HOUR,
        session_id="test",
        sequence_id=1,
        instrument="BTC-USD",
        exchange=ExchangeEnum.KRAKEN,
        timeframe="1h",
        open_at=opened,
        open=100.0,
        high=100.0,
        low=100.0,
        close=100.0,
        volume=1.0,
        complete=complete,
    )


def _report_gap(tracker: MissingCandleTracker, now: datetime) -> MissingCandle:
    """Credit three beats naming the current missed window."""
    missing = tracker.overdue(now)
    assert missing is not None
    for _ in range(3):
        tracker.mark_reported(now, missing.reason)
    return missing


def test_first_full_window_and_grace_limit() -> None:
    """Monitoring starts with a full window.

    Given: mid-window readiness.
    When: grace expires.
    Then: flag the first full close.
    """
    tracker = MissingCandleTracker([TOPIC], START + MINUTE)
    close = START + 2 * HOUR
    deadline = close + 20 * MINUTE
    assert tracker.overdue(deadline - timedelta(microseconds=1)) is None
    assert tracker.overdue(deadline) == MissingCandle(TOPIC, close)


def test_closed_receipts_use_exact_topic_and_aligned_open() -> None:
    """Receipt identity includes the exact topic and aligned opening.

    Given: mixed frames.
    When: the deadline passes.
    Then: only its aligned close counts.
    """
    tracker = MissingCandleTracker([TOPIC], START)
    close = START + HOUR
    deadline = close + 20 * MINUTE
    tracker.record(TOPIC + "0", _bar(START), close)
    tracker.record(TOPIC, _bar(START, complete=False), close)
    tracker.record(TOPIC, _bar(START.replace(tzinfo=None)), close)
    tracker.record(TOPIC, _bar(START + MINUTE), close)
    tracker.record(TOPIC, _bar(START), START - MINUTE)
    assert tracker.overdue(deadline) == MissingCandle(TOPIC, close)

    tracker.record(TOPIC, _bar(START.astimezone(timezone(2 * HOUR))), deadline)
    tracker.mark_reported(deadline, MissingCandle(TOPIC, close).reason)
    assert tracker.overdue(deadline) is None


def test_older_and_duplicate_bars_cannot_cover_next_window() -> None:
    """Repeated frames leave later windows outstanding.

    Given: on-time and recovered bars.
    When: they repeat.
    Then: the next gap remains owed.
    """
    tracker = MissingCandleTracker([TOPIC], START)
    tracker.record(TOPIC, _bar(START), START + HOUR)
    close = START + 2 * HOUR
    tracker.record(TOPIC, _bar(START + HOUR), close + 15 * MINUTE)
    assert tracker.overdue(close + 20 * MINUTE) is None
    tracker.record(TOPIC, _bar(START + HOUR), close + 21 * MINUTE)
    tracker.record(TOPIC, _bar(START), close + 22 * MINUTE)
    assert tracker.overdue(close + HOUR + 20 * MINUTE) == MissingCandle(TOPIC, close + HOUR)


def test_skip_requires_three_reports_and_new_progress() -> None:
    """Later candles preserve an unreported gap.

    Given: a skipped minute.
    When: later bars arrive.
    Then: keep it until three beats and progress.
    """
    tracker = MissingCandleTracker([MINUTE_TOPIC], START)
    deadline = START + 21 * MINUTE
    newer = _bar(START + 19 * MINUTE)
    tracker.record(MINUTE_TOPIC, newer, deadline)
    missing = MissingCandle(MINUTE_TOPIC, START + MINUTE)
    tracker.mark_reported(deadline, missing.reason)
    tracker.mark_reported(deadline, missing.reason)
    tracker.record(MINUTE_TOPIC, _bar(START + 20 * MINUTE), deadline)
    assert tracker.overdue(deadline) == missing

    tracker.mark_reported(deadline, missing.reason)
    tracker.record(MINUTE_TOPIC, newer, deadline + MINUTE)
    assert tracker.overdue(deadline + MINUTE) == missing
    tracker.record(MINUTE_TOPIC, _bar(START + 21 * MINUTE), deadline + MINUTE)
    assert tracker.overdue(deadline + MINUTE) is None
    assert tracker.overdue(deadline + 2 * MINUTE) == MissingCandle(MINUTE_TOPIC, START + 3 * MINUTE)


def test_outage_and_partial_backfill_keep_the_same_missing_window() -> None:
    """A prolonged outage keeps its original close.

    Given: a prolonged outage.
    When: stale backfill arrives.
    Then: hold the first gap until flow resumes.
    """
    tracker = MissingCandleTracker([MINUTE_TOPIC], START)
    resumed = START + 30 * HOUR
    missing = _report_gap(tracker, resumed)
    tracker.mark_reported(resumed, missing.reason)
    tracker.record(MINUTE_TOPIC, _bar(START + MINUTE), resumed)
    assert tracker.overdue(resumed) == missing
    tracker.record(MINUTE_TOPIC, _bar(resumed - MINUTE), resumed)
    assert tracker.overdue(resumed) is None


def test_out_of_order_receipts_preserve_recent_windows_with_bounded_storage() -> None:
    """Receipt history stays bounded during a prolonged gap.

    Given: many later receipts.
    When: the first gap fills.
    Then: preserve the next recent gap.
    """
    tracker = MissingCandleTracker([MINUTE_TOPIC], START)
    resumed = START + 120 * MINUTE
    for index in range(1, 120):
        if index not in (105, 110):
            tracker.record(MINUTE_TOPIC, _bar(START + index * MINUTE), resumed)
    tracker.record(MINUTE_TOPIC, _bar(START + 110 * MINUTE), resumed)
    tracker.record(MINUTE_TOPIC, _bar(START + MINUTE), resumed)
    assert len(tracker._topics[MINUTE_TOPIC].received) <= 21
    assert tracker.overdue(resumed) == MissingCandle(MINUTE_TOPIC, START + MINUTE)

    tracker.record(MINUTE_TOPIC, _bar(START), resumed)
    next_close = START + 106 * MINUTE
    assert tracker.overdue(next_close + 20 * MINUTE) == MissingCandle(MINUTE_TOPIC, next_close)


def test_topics_are_independent_and_daily_close_is_midnight_utc() -> None:
    """Topics retain independent UTC schedules.

    Given: daily and hourly subscriptions.
    When: both are late.
    Then: report each exact gap.
    """
    daily = "market.kraken.ETH-USD.candles.1d"
    daily_open = datetime(2026, 12, 13, tzinfo=UTC)
    daily_close = daily_open + timedelta(days=1)
    tracker = MissingCandleTracker([daily, TOPIC], START + MINUTE)
    instant = daily_close + 20 * MINUTE
    assert tracker.overdue(instant) == MissingCandle(TOPIC, START + 2 * HOUR)

    _report_gap(tracker, instant)
    tracker.record(TOPIC, _bar(daily_close - HOUR), instant)
    assert tracker.overdue(instant) == MissingCandle(daily, daily_close)
    tracker.record(daily, _bar(daily_open), instant)
    assert tracker.overdue(instant) is None


@pytest.mark.parametrize("value", [None, "true", 1])
def test_config_requires_a_boolean(value: JsonValue) -> None:
    """Both configuration boundaries require a real boolean.

    Given: a non-boolean opt-in.
    When: validating strategy params.
    Then: reject it.
    """
    with pytest.raises(ValidationError, match="missing_candle_alert must be a boolean"):
        StrategyProcessParameters(
            name="candle_test",
            inputs=[TOPIC],
            outputs=["BTC-USD"],
            params={"missing_candle_alert": value},
        )
    with pytest.raises(ValueError, match="missing_candle_alert must be a boolean"):
        _strategy([TOPIC], {"missing_candle_alert": value})


@pytest.mark.parametrize("params", [{}, {"missing_candle_alert": False}])
async def test_disabled_has_no_tracker_or_heartbeat_code(
    params: JsonObject, clock: type[_Clock]
) -> None:
    """Tracking is opt-in.

    Given: an absent or false option.
    When: time advances.
    Then: publish no candle degradation.
    """
    strategy = _strategy([TOPIC], params)
    strategy._running = True
    strategy._start_missing_candle_alert()
    clock.current += 2 * HOUR
    heartbeat = strategy._health_monitor.build_heartbeat_envelope(0, HEARTBEAT_TOPIC)
    await strategy._health_monitor._publish_heartbeat(HEARTBEAT_TOPIC, 0)
    assert heartbeat.status == HealthStatusEnum.HEALTHY
    assert DEGRADED_CODE_META_KEY not in heartbeat.meta


@pytest.mark.parametrize(
    "topics",
    [
        [
            "market.kraken.",
            "market.kraken.BTC-USD.candles.",
            "market.kraken.BTC-USD.ticks",
            "market.kraken.BTC-USD.trades",
            "market.kraken.BTC-USD.candles.2h",
            "market.kraken_futures.BTC-USD.candles.1h",
        ],
        ["market.paper.kraken.BTC-USD.candles.1h"],
    ],
)
def test_ineligible_subscriptions_warn_once(
    topics: list[str], caplog: pytest.LogCaptureFixture
) -> None:
    """A configuration with zero eligible topics logs a warning.

    Given: only ineligible inputs.
    When: enabling the option.
    Then: emit one clear warning.
    """
    strategy = _strategy(topics, {"missing_candle_alert": True})
    strategy._start_missing_candle_alert()
    assert strategy._missing_candles is None
    assert (
        caplog.messages.count(
            "Strategy candle_test: missing_candle_alert enabled without an exact Kraken candle topic "
            "with a supported timeframe"
        )
        == 1
    )


def test_one_shot_cannot_start_missing_candle_tracking() -> None:
    """One-shot strategies skip tracking.

    Given: an opted-in one-shot.
    When: initializing alerts.
    Then: do not track candles.
    """
    config = StrategyConfig(
        "one_shot",
        "OneShotRoundtrip",
        ["market.kraken.BTC-USD.ticks"],
        ["BTC-USD"],
        exchange=ExchangeEnum.KRAKEN,
        params={"missing_candle_alert": True, "quantity": 0.0001},
        max_order_base_qty=0.0001,
    )
    strategy = OneShotRoundtrip(config)
    strategy._start_missing_candle_alert()
    assert strategy._missing_candles is None


async def test_live_start_arms_after_warmup_and_records_before_callback(
    clock: type[_Clock], monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Framework receipt tracking precedes the strategy callback.

    Given: paper trading on Kraken.
    When: the callback fails.
    Then: its bar still counts.
    """
    strategy = _strategy([TOPIC], {"missing_candle_alert": True})

    async def finish_warmup() -> None:
        """Complete warmup partway into a window."""
        assert strategy._missing_candles is None
        clock.current += MINUTE

    monkeypatch.setattr(strategy, "_warmup_candle_buffer", finish_warmup)
    monkeypatch.setattr(strategy, "_connect_subscriber_socket", Mock())
    monkeypatch.setattr(strategy, "_setup_publisher", AsyncMock())
    monkeypatch.setattr(strategy, "_listen_loop", AsyncMock())
    monkeypatch.setattr(strategy, "_heartbeat_loop", AsyncMock())
    await strategy.start()
    try:
        assert strategy._missing_candles is not None
        clock.current = START + HOUR + 20 * MINUTE
        assert strategy._missing_candles.overdue(clock.current) is None

        clock.current = START + 2 * HOUR
        await strategy._handle_bus_frame(TOPIC, _bar(START + HOUR).to_json())
        assert "callback failed" in caplog.text
        clock.current += 20 * MINUTE
        assert strategy._missing_candles.overdue(clock.current) is None

        strategy._running = False
        clock.current += 2 * HOUR
        heartbeat = strategy._health_monitor.build_heartbeat_envelope(0, HEARTBEAT_TOPIC)
        assert DEGRADED_CODE_META_KEY not in heartbeat.meta
    finally:
        await strategy.stop()
    assert strategy._missing_candles is None


@pytest.mark.parametrize(
    "meta", [{DEGRADED_CODE_META_KEY: "existing"}, {DEGRADED_REASON_META_KEY: "existing reason"}]
)
def test_existing_degradation_wins_and_error_is_preserved(meta: JsonObject) -> None:
    """Heartbeat metadata retains the original degradation.

    Given: an ERROR and existing diagnostics.
    When: a candle is late.
    Then: preserve both.
    """
    original = meta.copy()
    missing = MissingCandle(TOPIC, START + HOUR)
    assert _apply_missing_candle(HealthStatusEnum.ERROR, meta, missing) == HealthStatusEnum.ERROR
    assert meta == original


def test_missing_candle_metadata_is_added_to_an_error_heartbeat(clock: type[_Clock]) -> None:
    """A missing candle supplies details for an otherwise uncoded ERROR.

    Given: A running strategy with an overdue candle and high data lag.
    When: The strategy builds its heartbeat envelope.
    Then: The envelope keeps ERROR and carries the missed candle code and reason.
    """
    strategy = _strategy([TOPIC], {"missing_candle_alert": True})
    strategy._running = True
    strategy._start_missing_candle_alert()
    clock.current += HOUR + 20 * MINUTE
    heartbeat = strategy._health_monitor.build_heartbeat_envelope(10000, HEARTBEAT_TOPIC)
    assert heartbeat.status == HealthStatusEnum.ERROR
    assert heartbeat.meta[DEGRADED_CODE_META_KEY] == CODE
    assert heartbeat.meta[DEGRADED_REASON_META_KEY] == MissingCandle(TOPIC, START + HOUR).reason


@pytest.mark.parametrize("reason", [None, "", 42])
def test_rule_label_keeps_code_without_a_displayable_reason(reason: JsonValue) -> None:
    """The alert handles a missing or invalid reason.

    Given: a missing-candle code alone.
    When: forming alert text.
    Then: retain the code.
    """
    assert _degraded_label("test", CODE, reason) == f"test ({CODE})"


async def _next_alerts(
    rule: CriticalSystemErrorRule, repo: Repository, sent: AsyncMock, strategy: BaseStrategy
) -> list[AlertEventInsertRow]:
    """Publish a strategy heartbeat and evaluate the exact message in the real rule."""
    await strategy._health_monitor._publish_heartbeat(HEARTBEAT_TOPIC, 0)
    message: HeartbeatData = sent.call_args.args[1]
    return await rule.evaluate(HEARTBEAT_TOPIC, message.to_json().encode(), repo, message.timestamp)


async def test_real_rule_pages_once_and_closes_after_recovery(
    clock: type[_Clock], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The existing notification rule owns the full alert episode.

    Given: a live gap.
    When: three beats reach notify and flow returns.
    Then: page once and close.
    """
    strategy = _strategy([TOPIC], {"missing_candle_alert": True})
    strategy._running = True
    strategy._start_missing_candle_alert()
    sent = AsyncMock()
    publisher = Mock(spec=MessagePublisher, tracker=SequenceTracker(), send=sent)
    monkeypatch.setattr(strategy, "msg_publisher", publisher)
    repo = cast(
        Repository,
        Mock(
            spec=Repository,
            list_users_with_permission=AsyncMock(return_value=["operator"]),
            list_alert_events_with_dedup_key=AsyncMock(return_value=[]),
        ),
    )
    rule = CriticalSystemErrorRule()
    episode = ("strategy", "candle_test", CODE)

    clock.current += HOUR + 20 * MINUTE
    for _ in range(2):
        assert await _next_alerts(rule, repo, sent, strategy) == []
        clock.current += timedelta(seconds=2)
    rows = await _next_alerts(rule, repo, sent, strategy)
    assert len(rows) == 1
    row = rows[0]
    assert row["dedup_key"] == "sys_error#strategy.candle_test.missing_closed_candle"
    assert row["is_safety_critical"] is False
    assert row["payload"] is not None
    reason = f"Missing closed candle on {TOPIC} at 2026-12-12 11:00:00 UTC"
    assert row["payload"][DEGRADED_REASON_META_KEY] == reason
    assert reason in row["body"]
    _, localized_body = resolve_alert_strings(
        payload=row["payload"], fallback_title=row["title"], fallback_body="", user_language="de"
    )
    assert CODE in localized_body and reason in localized_body

    clock.current = START + 2 * HOUR
    assert await _next_alerts(rule, repo, sent, strategy) == []
    await strategy._handle_bus_frame(TOPIC, _bar(START + HOUR).to_json())
    for _ in range(2):
        clock.current += timedelta(seconds=2)
        assert await _next_alerts(rule, repo, sent, strategy) == []
        assert episode not in rule._episode_closed_at
    clock.current += timedelta(seconds=2)
    assert await _next_alerts(rule, repo, sent, strategy) == []
    assert rule._episode_closed_at[episode] == clock.current
