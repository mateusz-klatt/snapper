"""What an operator is told about a slow feed, from the heartbeat to the message.

The real tracker, watchdog and alert rule run on a simulated clock: one
heartbeat per second for every feed and one watchdog tick per minute. The feeds
work through their candles with a chosen delay, so the reported delay rises for
a minute and then drops, as it does in production.
"""

import asyncio
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import cast
from unittest.mock import MagicMock

import pytest

from snapper.application.market_data_watchdog.feed_lag import FeedLag
from snapper.application.market_data_watchdog.feed_lag import FeedLagTracker
from snapper.application.market_data_watchdog.watchdog import MarketDataWatchdog
from snapper.application.notify.rules.critical_system_error import CriticalSystemErrorRule
from snapper.core.json_types import JsonObject
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import MarketDataFreshnessRow
from snapper.messaging.schemas.data import HeartbeatData

_START = datetime(2026, 12, 23, 13, 0, tzinfo=UTC)
_HEALTHY = 5
"""Seconds a healthy feed needs to finish a minute."""

_LATE = 300
"""Seconds behind during an incident."""

_DEGRADED = "System degraded: marketdata"
_RECOVERED = "System recovered: marketdata"


class _Production:
    """Feeds, API process and notify sidecar of one simulated deployment."""

    def __init__(self, *exchanges: str) -> None:
        """Start with healthy feeds and no message.

        Args:
            exchanges: Feeds that build candles from trades.
        """
        self.now = _START
        self.delay: dict[str, int | None] = dict.fromkeys(exchanges, _HEALTHY)
        self.sending = True
        self.session_id = "feed-1"
        self.feed_clock_offset = timedelta(0)
        self.silent_seconds = 0
        self.messages: list[AlertEventInsertRow] = []
        self.rule = CriticalSystemErrorRule()
        self.tracker = MagicMock(session_id="api")
        self.tracker.next_sequence.return_value = 1
        self.repo = MagicMock()
        self.repo.get_latest_candle_open_at_by_exchange = self._newest_candles
        self.repo.list_users_with_permission = self._operators
        self.repo.list_alert_events_with_dedup_key = self._stored
        self.start_api()

    def start_api(self) -> None:
        """Start the API process, which knows nothing about an earlier one."""
        self.readings = FeedLagTracker(
            threshold_seconds=180, duration_seconds=120, clock=lambda: self.now.timestamp()
        )
        self.watchdog = MarketDataWatchdog(
            repo=cast(Repository, self.repo),
            msg_publisher=self,
            default_threshold_seconds=600,
            exchange_thresholds={},
        )
        self.watchdog.watch_feed_lag(self)

    async def start(self) -> None:
        """Satisfy the source protocol; the simulation delivers the heartbeats."""

    async def stop(self) -> None:
        """Satisfy the source protocol."""

    def verdicts(self) -> list[FeedLag]:
        """Return the verdicts of the running API process."""
        return self.readings.verdicts()

    async def send(self, stream_key: str, data: HeartbeatData) -> None:
        """Deliver one watchdog heartbeat to the rule and store its messages."""
        rows = await self.rule.evaluate(
            stream_key, data.publish_to(stream_key), self.repo, self.now
        )
        for row in rows:
            row["timestamp"] = self.now
            self.messages.append(row)

    async def _operators(self, permission: str) -> list[str]:
        """Return the only user who may read the system status."""
        return ["operator"]

    async def _stored(
        self, user_public_id: str, dedup_key: str, since: datetime
    ) -> list[AlertEventInsertRow]:
        """Return stored messages like the ``alert_events`` lookup."""
        return [
            row
            for row in self.messages
            if row["dedup_key"] == dedup_key and row["timestamp"] >= since
        ]

    async def _newest_candles(
        self, *, exchanges: tuple[str, ...], now: datetime
    ) -> list[MarketDataFreshnessRow]:
        """Return candles that stopped ``silent_seconds`` ago for every feed."""
        newest = now - timedelta(seconds=self.silent_seconds + 60)
        return [MarketDataFreshnessRow(exchange=name, latest_open_at=newest) for name in self.delay]

    def _beat(self, exchange: str, delay: int | None) -> None:
        """Send the heartbeat of one feed.

        Args:
            exchange: Exchange of the feed.
            delay: Seconds behind, or ``None`` before the first finished minute.
        """
        at = self.now + self.feed_clock_offset
        candles: JsonObject = {"state": "waiting", "completed_through": None}
        if delay is not None:
            through = (at - timedelta(seconds=delay)).replace(second=0, microsecond=0)
            candles = {"state": "progress", "completed_through": through.isoformat()}
        topic = f"system.heartbeats.feed.{exchange}"
        frame = HeartbeatData(
            public_id="019dbb34-f439-77bd-afa8-ee5321d60307",
            timestamp=at,
            session_id=self.session_id,
            sequence_id=1,
            component=f"feed.{exchange}",
            sequence=1,
            status="healthy",
            lag_ms=0,
            meta={"venue": {"trade_candles": candles}},
        )
        self.readings.record(topic, frame.publish_to(topic))

    async def run(self, seconds: int, **delays: int | None) -> list[str]:
        """Let time pass and return the titles of the messages sent meanwhile.

        Args:
            seconds: How long to run.
            delays: New delay per exchange, kept until it is changed again.

        Returns:
            Titles in the order they were sent.
        """
        self.delay.update(delays)
        sent = len(self.messages)
        for _ in range(seconds):
            self.now += timedelta(seconds=1)
            for exchange, delay in self.delay.items():
                if self.sending:
                    self._beat(exchange, delay)
            if self.now.second == 0:
                await self.watchdog._guarded_tick()
        return [row["title"] for row in self.messages[sent:]]


@pytest.fixture
def production(monkeypatch: pytest.MonkeyPatch) -> _Production:
    """Return a deployment with one healthy Kraken feed, ten minutes after its start."""

    async def no_sleep(delay: float) -> None:
        """Send the frames of a burst without a pause."""

    monkeypatch.setattr(asyncio, "sleep", no_sleep)
    return _Production("kraken")


@pytest.mark.asyncio
async def test_a_delay_under_two_minutes_is_not_reported(production: _Production) -> None:
    """A short delay stays without any message, also without "caught up".

    Given: A healthy feed.
    When: It falls five minutes behind and catches up within two minutes.
    Then: Nobody is told anything.
    """
    assert await production.run(600) == []
    assert await production.run(119, kraken=_LATE) == []
    assert await production.run(1800, kraken=_HEALTHY) == []


@pytest.mark.asyncio
async def test_a_healthy_feed_and_one_two_minutes_behind_stay_silent(
    production: _Production,
) -> None:
    """The top of the sawtooth alone never alerts.

    Given: A feed whose delay touches three minutes once per minute.
    When: That lasts for an hour.
    Then: Nobody is told anything.
    """
    assert await production.run(3600, kraken=130) == []


@pytest.mark.asyncio
async def test_ten_minutes_behind_is_one_alert_and_one_recovery(production: _Production) -> None:
    """The operator learns about the beginning and the end, once each.

    Given: A healthy feed.
    When: It is five minutes behind for ten minutes and then healthy for an hour.
    Then: One alert comes in the third or fourth minute with the delay, and one
        message within two and a half minutes after the feed has caught up.
    """
    await production.run(600)
    late_from = production.now
    assert await production.run(600, kraken=_LATE) == [_DEGRADED]
    alert = production.messages[0]
    waited = (alert["timestamp"] - late_from).total_seconds()
    assert 120 <= waited <= 180
    assert alert["alert_type"] == "critical_system_error"
    assert alert["dedup_key"] == "sys_error#marketdata.kraken.candles_behind"
    assert "marketdata/kraken (candles_behind: 300 s behind)" in alert["body"]
    healthy_from = production.now
    assert await production.run(3600, kraken=_HEALTHY) == [_RECOVERED]
    recovery = production.messages[1]
    assert 60 <= (recovery["timestamp"] - healthy_from).total_seconds() <= 150
    assert recovery["alert_type"] == "critical_system_error"
    assert "marketdata/kraken has recovered: candles have caught up" in recovery["body"]


@pytest.mark.asyncio
async def test_a_feed_that_stays_behind_is_not_reported_again(production: _Production) -> None:
    """The cooldown of the alert rule holds while the delay lasts.

    Given: A feed that is behind.
    When: It stays behind for three hours.
    Then: There is one alert and no second one.
    """
    assert await production.run(10800, kraken=_LATE) == [_DEGRADED]


@pytest.mark.asyncio
async def test_a_second_delay_waits_for_the_hourly_floor(production: _Production) -> None:
    """A new delay is a new alert, but not within an hour of the last one.

    Given: A delay that was reported and is over.
    When: The feed falls behind again, once within the hour and once after it.
    Then: The first is not reported at all, and the second like a new one.
    """
    assert await production.run(600, kraken=_LATE) == [_DEGRADED]
    assert await production.run(600, kraken=_HEALTHY) == [_RECOVERED]
    assert await production.run(600, kraken=_LATE) == []
    assert await production.run(2400, kraken=_HEALTHY) == []
    assert await production.run(600, kraken=_LATE) == [_DEGRADED]
    assert await production.run(600, kraken=_HEALTHY) == [_RECOVERED]


@pytest.mark.asyncio
async def test_a_restart_in_the_middle_is_not_a_delay(production: _Production) -> None:
    """The time before and after a restart doesn't add up.

    Given: A feed that has been late for less than two minutes.
    When: It restarts, finishes no minute for a while, and is late again for less
        than two minutes.
    Then: Nobody is told anything.
    """
    assert await production.run(110, kraken=_LATE) == []
    production.session_id = "feed-2"
    assert await production.run(70, kraken=None) == []
    assert await production.run(110, kraken=_LATE) == []
    assert await production.run(1800, kraken=_HEALTHY) == []


@pytest.mark.asyncio
async def test_a_restart_during_a_reported_delay_ends_it_once(production: _Production) -> None:
    """A restart alone is no recovery, but the feed's first healthy minutes are.

    Given: A delay that was reported.
    When: The feed restarts and finishes no minute for five minutes, then works.
    Then: The recovery is sent once, and only after it works.
    """
    assert await production.run(600, kraken=_LATE) == [_DEGRADED]
    production.session_id = "feed-2"
    assert await production.run(300, kraken=None) == []
    assert await production.run(1800, kraken=_HEALTHY) == [_RECOVERED]


@pytest.mark.asyncio
@pytest.mark.parametrize(("late_for", "reported"), [(110, []), (600, [_DEGRADED])])
async def test_heartbeats_that_stop_leave_it_to_the_silence_alert(
    production: _Production, late_for: int, reported: list[str]
) -> None:
    """A feed that goes silent while it is late has not caught up.

    Given: A feed that is late, not yet reported or already reported.
    When: Its heartbeats and its candles stop for an hour, and it then returns.
    Then: The silence is reported as before under its own key, nobody is told
        that the feed has caught up while it is silent, and afterwards only
        somebody who was told about the delay.
    """
    assert await production.run(late_for, kraken=_LATE) == reported
    production.sending = False
    production.silent_seconds = 660
    assert await production.run(3600) == [_DEGRADED]
    assert production.messages[-1]["dedup_key"] == "sys_error.marketdata.kraken"
    production.sending = True
    production.silent_seconds = 0
    assert await production.run(1800, kraken=_HEALTHY) == [_RECOVERED] * len(reported)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fresh_for", "reported"),
    [
        pytest.param(120, [], id="two minutes of candles in between don't end an outage"),
        pytest.param(1800, [], id="again within the hour"),
        pytest.param(3600, [_DEGRADED], id="again after the hour"),
    ],
)
async def test_a_second_silence_on_the_same_day_is_a_new_alert(
    monkeypatch: pytest.MonkeyPatch,
    production: _Production,
    fresh_for: int,
    reported: list[str],
) -> None:
    """An outage that is over doesn't hide the next one for 24 hours.

    Given: An exchange whose heartbeats say nothing about its candles, and a
        silence of it that was reported.
    When: Its candles come back for a while and then stop again.
    Then: The second silence is reported, but at the earliest an hour after the
        first report, and nobody gets a message that the first one is over.
    """
    monkeypatch.setattr(production, "delay", {"walutomat": None})
    assert await production.run(600) == []
    production.silent_seconds = 660
    assert await production.run(600) == [_DEGRADED]
    production.silent_seconds = 0
    assert await production.run(fresh_for) == []
    production.silent_seconds = 660
    assert await production.run(600) == reported


@pytest.mark.asyncio
async def test_no_recovery_while_the_exchange_is_silent(production: _Production) -> None:
    """Finished minutes without any candle are no good news.

    Given: A delay that was reported.
    When: The feed is on time again, but no candle arrives, and then they do.
    Then: The recovery waits for the candles.
    """
    assert await production.run(600, kraken=_LATE) == [_DEGRADED]
    production.silent_seconds = 660
    assert await production.run(600, kraken=_HEALTHY) == [_DEGRADED]
    production.silent_seconds = 0
    assert await production.run(600) == [_RECOVERED]


@pytest.mark.asyncio
async def test_two_feeds_in_different_states(production: _Production) -> None:
    """Every feed is reported on its own.

    Given: Two feeds that build candles from trades.
    When: One falls behind, then the other, and they catch up one after the other.
    Then: Each has its own alert and its own recovery.
    """
    production.delay["kraken_futures"] = _HEALTHY
    await production.run(600, kraken=_LATE)
    await production.run(600, kraken_futures=_LATE)
    await production.run(600, kraken=_HEALTHY)
    await production.run(600, kraken_futures=_HEALTHY)
    assert [row["dedup_key"] for row in production.messages] == [
        "sys_error#marketdata.kraken.candles_behind",
        "sys_error#marketdata.kraken_futures.candles_behind",
        "sys_recovered#marketdata.kraken.candles_behind",
        "sys_recovered#marketdata.kraken_futures.candles_behind",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("offset", [timedelta(hours=1), timedelta(hours=-1)])
async def test_the_clocks_of_feed_and_api_may_differ(
    production: _Production, offset: timedelta
) -> None:
    """Only the clock of the feed measures the delay.

    Given: A feed whose clock is an hour ahead of the API process, or behind it.
    When: It is healthy, then late, then healthy.
    Then: The messages are the same as with equal clocks.
    """
    production.feed_clock_offset = offset
    assert await production.run(1200) == []
    assert await production.run(600, kraken=_LATE) == [_DEGRADED]
    assert await production.run(600, kraken=_HEALTHY) == [_RECOVERED]


@pytest.mark.asyncio
async def test_restarts_neither_lose_nor_repeat_a_message(production: _Production) -> None:
    """A deployment during a delay doesn't change what the operator is told.

    Given: A delay that was reported.
    When: The API process and the sidecar restart while it lasts, after its
        recovery, and before a new delay two hours later.
    Then: The first delay is not reported twice, its recovery is sent once, and
        the new delay is reported.
    """
    assert await production.run(600, kraken=_LATE) == [_DEGRADED]
    production.start_api()
    production.rule = CriticalSystemErrorRule()
    assert await production.run(600) == []
    assert await production.run(600, kraken=_HEALTHY) == [_RECOVERED]
    production.start_api()
    production.rule = CriticalSystemErrorRule()
    assert await production.run(6600) == []
    production.rule = CriticalSystemErrorRule()
    assert await production.run(600, kraken=_LATE) == [_DEGRADED]
