"""Tests for :mod:`snapper.application.market_data_watchdog.feed_lag`.

Every reading is one feed heartbeat. The helper :class:`_Feed` sends them with a
chosen delay, so the tests can say how late a feed is and for how long.
"""

from datetime import UTC
from datetime import datetime
from datetime import timedelta

import pytest

from snapper.application.market_data_watchdog.feed_lag import DEFAULT_LAG_DURATION_SECONDS
from snapper.application.market_data_watchdog.feed_lag import DEFAULT_LAG_THRESHOLD_SECONDS
from snapper.application.market_data_watchdog.feed_lag import MIN_LAG_DURATION_SECONDS
from snapper.application.market_data_watchdog.feed_lag import MIN_LAG_THRESHOLD_SECONDS
from snapper.application.market_data_watchdog.feed_lag import FeedLag
from snapper.application.market_data_watchdog.feed_lag import FeedLagSnapshot
from snapper.application.market_data_watchdog.feed_lag import FeedLagSnapshotStatus
from snapper.application.market_data_watchdog.feed_lag import FeedLagStatus
from snapper.application.market_data_watchdog.feed_lag import FeedLagTracker
from snapper.application.market_data_watchdog.feed_lag import clear_active_feed_lag_snapshots
from snapper.application.market_data_watchdog.feed_lag import get_active_feed_lag_snapshots
from snapper.application.market_data_watchdog.feed_lag import set_active_feed_lag_snapshots
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.messaging.schemas.data import HeartbeatData

_START = datetime(2026, 12, 23, 13, 50, tzinfo=UTC)


def _heartbeat(at: datetime, meta: JsonObject, session_id: str = "feed-1") -> bytes:
    """Build one raw feed heartbeat."""
    frame = HeartbeatData(
        public_id="019dbb34-f439-77bd-afa8-ee5321d60307",
        timestamp=at,
        session_id=session_id,
        sequence_id=1,
        component="feed.kraken",
        sequence=1,
        status="healthy",
        lag_ms=0,
        meta=meta,
    )
    return frame.to_json().encode()


def _candles(completed_through: JsonValue) -> JsonObject:
    """Build the metadata of a feed that builds candles from trades."""
    return {"venue": {"trade_candles": {"completed_through": completed_through}}}


class _Feed:
    """One feed whose heartbeats go straight into a tracker."""

    def __init__(self, exchange: str = "kraken", tracker: FeedLagTracker | None = None) -> None:
        """Start at :data:`_START` with a tracker of 180 seconds for 120 seconds.

        Args:
            exchange: Exchange in the heartbeat topic.
            tracker: Tracker shared with another feed.
        """
        self.at = _START
        self.local = 0.0
        self.topic = f"system.heartbeats.feed.{exchange}"
        self.tracker = tracker or FeedLagTracker(
            threshold_seconds=180, duration_seconds=120, clock=lambda: self.local
        )

    def send(self, lag: float, *, after: float = 1.0, session_id: str = "feed-1") -> None:
        """Send one heartbeat.

        Args:
            lag: Seconds between the newest finished minute and the heartbeat.
            after: Seconds since the previous heartbeat.
            session_id: Identity of the feed process.
        """
        self.at += timedelta(seconds=after)
        self.local += after
        through = self.at - timedelta(seconds=lag)
        self.tracker.record(
            self.topic, _heartbeat(self.at, _candles(through.isoformat()), session_id)
        )

    def keep(self, lag: float, seconds: int) -> None:
        """Send a heartbeat every second with the same delay.

        Args:
            lag: Seconds the feed is behind.
            seconds: Number of heartbeats.
        """
        for _ in range(seconds):
            self.send(lag)

    @property
    def status(self) -> FeedLagStatus | None:
        """Return the tracker's verdict on the only feed it knows."""
        verdicts = self.tracker.verdicts()
        return verdicts[0].status if verdicts else None


class TestBehind:
    """When a feed counts as behind, and when it has caught up."""

    def test_late_for_the_whole_duration(self) -> None:
        """Both the threshold and the duration have to be reached.

        Given: A feed that is 181 seconds behind, with a threshold of 180.
        When: It stays late for 119 seconds, and then for one second more.
        Then: Only then it is behind, with the delay and the minute it finished.
        """
        feed = _Feed()
        feed.keep(181, 120)
        assert feed.status is None
        feed.send(181)
        assert feed.tracker.verdicts() == [
            FeedLag("kraken", FeedLagStatus.BEHIND, 181, feed.at - timedelta(seconds=181))
        ]

    def test_exactly_at_the_threshold_is_not_late(self) -> None:
        """Only more than the threshold counts.

        Given: A feed that is exactly 180 seconds behind.
        When: That lasts for ten minutes.
        Then: It is never behind.
        """
        feed = _Feed()
        feed.keep(180, 600)
        assert feed.status is None

    def test_one_reading_below_the_threshold_starts_again(self) -> None:
        """The two minutes have to be in a row.

        Given: A feed that was late for almost two minutes.
        When: One reading is below the threshold, and it is late again as long.
        Then: It is not behind.
        """
        feed = _Feed()
        feed.keep(300, 119)
        feed.send(150)
        feed.keep(300, 119)
        assert feed.status is None

    def test_single_slow_reading_changes_nothing(self) -> None:
        """One outlier in a healthy feed is not a delay.

        Given: A healthy feed.
        When: One heartbeat reports ten minutes.
        Then: The feed is never behind, and has caught up again after a minute.
        """
        feed = _Feed()
        feed.keep(30, 100)
        feed.send(600)
        assert feed.status is None
        feed.keep(30, 60)
        assert feed.status is None
        feed.send(30)
        assert feed.status is FeedLagStatus.CAUGHT_UP

    def test_stays_behind_until_it_has_caught_up(self) -> None:
        """A delay around the threshold neither ends nor repeats the report.

        Given: A feed that is behind.
        When: Its delay falls to 121 seconds for ten minutes, then to 120.
        Then: It is behind until 120 seconds or less have lasted for a minute.
        """
        feed = _Feed()
        feed.keep(300, 121)
        feed.keep(121, 600)
        assert feed.status is FeedLagStatus.BEHIND
        feed.keep(120, 60)
        assert feed.status is FeedLagStatus.BEHIND
        feed.send(120)
        assert feed.status is FeedLagStatus.CAUGHT_UP
        feed.keep(150, 600)
        assert feed.status is None


class TestInterruptedObservation:
    """What ends an observation without any verdict."""

    @pytest.mark.parametrize(
        "meta",
        [
            {},
            {"venue": None},
            {"venue": {"minute_completion": {}}},
            {"venue": {"trade_candles": ["2026-12-23T13:50:00+00:00"]}},
            {"venue": {"trade_candles": {"state": "waiting"}}},
            _candles(None),
            _candles(1766497800),
            _candles("soon"),
            _candles("2026-12-23T13:50:00"),
            _candles("2026-12-23T23:50:00+00:00"),
        ],
    )
    def test_unusable_value_starts_again(self, meta: JsonObject) -> None:
        """A missing or malformed value never counts as late.

        Given: A feed that was late for almost two minutes.
        When: One heartbeat has no usable value, and the delay then goes on.
        Then: The two minutes start again.
        """
        feed = _Feed()
        feed.keep(300, 120)
        feed.at += timedelta(seconds=1)
        feed.tracker.record(feed.topic, _heartbeat(feed.at, meta))
        assert feed.status is None
        feed.keep(300, 120)
        assert feed.status is None
        feed.send(300)
        assert feed.status is FeedLagStatus.BEHIND

    @pytest.mark.parametrize("payload", [b"", b"\xff", b"{}", b"not json"])
    def test_broken_frame_starts_again(self, payload: bytes) -> None:
        """A frame that isn't a heartbeat ends the observation too.

        Given: A feed that is behind.
        When: A broken frame arrives on its topic.
        Then: There is no verdict any more.
        """
        feed = _Feed()
        feed.keep(300, 121)
        feed.tracker.record(feed.topic, payload)
        assert feed.status is None

    def test_heartbeat_without_a_time_zone_is_unusable(self) -> None:
        """A naive time can't be compared with the finished minute.

        Given: A feed that is behind.
        When: A heartbeat without a time zone arrives.
        Then: There is no verdict and no error.
        """
        feed = _Feed()
        feed.keep(300, 121)
        naive = feed.at.replace(tzinfo=None)
        feed.tracker.record(feed.topic, _heartbeat(naive, _candles(_START.isoformat())))
        assert feed.status is None

    def test_restart_of_the_feed_starts_again(self) -> None:
        """Two processes never add up to one delay.

        Given: A feed that was late for almost two minutes.
        When: Another process continues with the same delay.
        Then: The two minutes start again with the new process.
        """
        feed = _Feed()
        feed.keep(300, 120)
        for _ in range(120):
            feed.send(300, session_id="feed-2")
        assert feed.status is None
        feed.send(300, session_id="feed-2")
        assert feed.status is FeedLagStatus.BEHIND

    @pytest.mark.parametrize(("pause", "status"), [(60, FeedLagStatus.BEHIND), (61, None)])
    def test_gap_between_heartbeats(self, pause: int, status: FeedLagStatus | None) -> None:
        """An overloaded feed may pause, but not for more than a minute.

        Given: A feed that is late.
        When: It sends nothing for a while and then goes on as late as before.
        Then: The time counts up to a pause of one minute, and starts again after
            a longer one.
        """
        feed = _Feed()
        feed.keep(300, 61)
        feed.send(300, after=pause)
        assert feed.status is status

    def test_clock_that_goes_backwards_starts_again(self) -> None:
        """A feed clock that is set back gives no duration.

        Given: A feed that was late for almost two minutes.
        When: Its clock is set back by a second.
        Then: The two minutes start again.
        """
        feed = _Feed()
        feed.keep(300, 120)
        feed.send(300, after=-1)
        feed.keep(300, 119)
        assert feed.status is None

    @pytest.mark.parametrize("lag", [300, 30])
    def test_old_reading_gives_no_verdict(self, lag: int) -> None:
        """Without heartbeats a feed is neither behind nor caught up.

        Given: A feed that is behind, or one that has caught up.
        When: No heartbeat arrives for one minute, and then for a second more.
        Then: The verdict holds for the minute and is gone after it.
        """
        feed = _Feed()
        feed.keep(lag, 121)
        feed.local += 60
        assert feed.status is not None
        feed.local += 1
        assert feed.status is None


class TestSources:
    """Which heartbeats count, and whose clock."""

    @pytest.mark.parametrize(
        "topic",
        [
            "system.heartbeats.feed.paper.kraken",
            "system.heartbeats.feed.",
            "system.heartbeats.marketdata.kraken",
            "system.heartbeats.executor.kraken",
            "kraken",
        ],
    )
    def test_only_live_feeds_count(self, topic: str) -> None:
        """A paper replay and other components are ignored.

        Given: Heartbeats with a large delay on the topic of something else.
        When: They arrive for ten minutes.
        Then: There is no verdict.
        """
        feed = _Feed()
        feed.topic = topic
        feed.keep(300, 600)
        assert feed.tracker.verdicts() == []

    def test_two_feeds_are_judged_separately(self) -> None:
        """The delay of one feed says nothing about another one.

        Given: Two feeds that share a tracker, one healthy and one late.
        When: Their heartbeats arrive in turn for two minutes.
        Then: One has caught up and the other is behind.
        """
        late = _Feed("kraken_futures")
        healthy = _Feed("kraken", late.tracker)
        for _ in range(121):
            late.send(300)
            healthy.send(30)
        assert [(lag.exchange, lag.status) for lag in late.tracker.verdicts()] == [
            ("kraken", FeedLagStatus.CAUGHT_UP),
            ("kraken_futures", FeedLagStatus.BEHIND),
        ]

    def test_delay_is_read_from_the_clock_of_the_feed(self) -> None:
        """The time of the API process never enters the delay.

        Given: A healthy feed and a late one, in a year that is long over for the
            API process, and whose heartbeats all arrive at the same moment.
        When: Two minutes of heartbeats are read.
        Then: The delays and durations are those of the feeds.
        """
        tracker = FeedLagTracker(threshold_seconds=180, duration_seconds=120, clock=lambda: 5.0)
        for exchange, lag in (("kraken", 30), ("walutomat", 300)):
            feed = _Feed(exchange, tracker)
            feed.at = datetime(2020, 1, 1, tzinfo=UTC)
            feed.keep(lag, 121)
        assert [(lag.exchange, lag.status, lag.lag_seconds) for lag in tracker.verdicts()] == [
            ("kraken", FeedLagStatus.CAUGHT_UP, 30),
            ("walutomat", FeedLagStatus.BEHIND, 300),
        ]


class TestConfiguration:
    """Thresholds from the environment with defaults and floors."""

    @pytest.mark.parametrize(
        ("value", "threshold", "duration"),
        [
            (None, DEFAULT_LAG_THRESHOLD_SECONDS, DEFAULT_LAG_DURATION_SECONDS),
            ("", DEFAULT_LAG_THRESHOLD_SECONDS, DEFAULT_LAG_DURATION_SECONDS),
            ("soon", DEFAULT_LAG_THRESHOLD_SECONDS, DEFAULT_LAG_DURATION_SECONDS),
            ("0", DEFAULT_LAG_THRESHOLD_SECONDS, DEFAULT_LAG_DURATION_SECONDS),
            ("-5", DEFAULT_LAG_THRESHOLD_SECONDS, DEFAULT_LAG_DURATION_SECONDS),
            ("1", MIN_LAG_THRESHOLD_SECONDS, MIN_LAG_DURATION_SECONDS),
            ("400", 400, 400),
        ],
    )
    def test_environment(
        self,
        monkeypatch: pytest.MonkeyPatch,
        value: str | None,
        threshold: int,
        duration: int,
    ) -> None:
        """Bad values mean the default, and small ones the floor.

        Given: The same raw value in both variables.
        When: A tracker is built without arguments.
        Then: It uses the value, its default or its floor.
        """
        for name in ("THRESHOLD", "DURATION"):
            variable = f"MARKET_DATA_WATCHDOG_LAG_{name}_SECONDS"
            if value is None:
                monkeypatch.delenv(variable, raising=False)
            else:
                monkeypatch.setenv(variable, value)
        tracker = FeedLagTracker()
        assert tracker.threshold_seconds == threshold
        assert tracker.duration_seconds == duration

    def test_defaults_are_three_minutes_for_two_minutes(self) -> None:
        """The shipped values are the ones the alert is documented with.

        Given: The module's constants.
        When: They are read.
        Then: They are 180 and 120 seconds.
        """
        assert (DEFAULT_LAG_THRESHOLD_SECONDS, DEFAULT_LAG_DURATION_SECONDS) == (180, 120)


class TestSnapshots:
    """Immediate per-exchange candle-build delay snapshots for health diagnostics."""

    def test_snapshots_track_healthy_elevated_behind_and_stale_expiry(self) -> None:
        """Snapshots expose fresh readings immediately and drop expired observations.

        Given: A tracker watching kraken and walutomat heartbeats.
        When: Readings transition from healthy to elevated to behind, waver below
            threshold while still behind, and then go silent past the reading gap.
        Then: snapshots() reports healthy, elevated, and behind states in sorted
            exchange order and omits feeds whose heartbeat aged past 60 seconds.
        """
        clock = 10.0
        tracker = FeedLagTracker(
            threshold_seconds=180,
            duration_seconds=120,
            clock=lambda: clock,
        )
        at = _START
        tracker.record(
            "system.heartbeats.feed.walutomat",
            _heartbeat(at, _candles((at - timedelta(seconds=25)).isoformat())),
        )
        tracker.record(
            "system.heartbeats.feed.kraken",
            _heartbeat(at, _candles((at - timedelta(seconds=210)).isoformat())),
        )
        assert tracker.snapshots() == [
            FeedLagSnapshot(
                exchange="kraken",
                status=FeedLagSnapshotStatus.ELEVATED,
                lag_seconds=210,
                completed_through=at - timedelta(seconds=210),
                heartbeat_at=at,
                threshold_seconds=180,
                duration_seconds=120,
            ),
            FeedLagSnapshot(
                exchange="walutomat",
                status=FeedLagSnapshotStatus.HEALTHY,
                lag_seconds=25,
                completed_through=at - timedelta(seconds=25),
                heartbeat_at=at,
                threshold_seconds=180,
                duration_seconds=120,
            ),
        ]

        for _ in range(120):
            at += timedelta(seconds=1)
            clock += 1.0
            tracker.record(
                "system.heartbeats.feed.kraken",
                _heartbeat(at, _candles((at - timedelta(seconds=210)).isoformat())),
            )
        assert [(item.exchange, item.status, item.lag_seconds) for item in tracker.snapshots()] == [
            ("kraken", FeedLagSnapshotStatus.BEHIND, 210),
        ]

        at += timedelta(seconds=1)
        clock += 1.0
        tracker.record(
            "system.heartbeats.feed.kraken",
            _heartbeat(at, _candles((at - timedelta(seconds=150)).isoformat())),
        )
        assert tracker.snapshots()[0].status is FeedLagSnapshotStatus.BEHIND

        clock += 61.0
        assert tracker.snapshots() == []

    def test_active_snapshot_source_registry_checks_ownership(self) -> None:
        """Clearing an older source does not detach a newer active source.

        Given: Two trackers registered in sequence.
        When: The first tracker clears its registration and then the second clears its own.
        Then: The active source stays attached until its own owner clears it.
        """
        first = _Feed("kraken")
        first.send(30)
        second = _Feed("walutomat")
        second.send(45)
        try:
            set_active_feed_lag_snapshots(first.tracker)
            assert [item.exchange for item in get_active_feed_lag_snapshots()] == ["kraken"]
            set_active_feed_lag_snapshots(second.tracker)
            clear_active_feed_lag_snapshots(first.tracker)
            assert [item.exchange for item in get_active_feed_lag_snapshots()] == ["walutomat"]
            clear_active_feed_lag_snapshots(second.tracker)
            assert get_active_feed_lag_snapshots() == []
        finally:
            set_active_feed_lag_snapshots(None)
