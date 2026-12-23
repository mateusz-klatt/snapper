"""Tests for the incremental trade-integrity watchdog."""

import asyncio
import logging
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import call

import pytest
from asyncpg.exceptions import QueryCanceledError
from asyncpg.exceptions import UniqueViolationError
from sqlalchemy.exc import DBAPIError

from snapper.application.data_quality import trade_integrity as monitor_module
from snapper.application.data_quality.trade_integrity import DEFAULT_INTERVAL_SECONDS
from snapper.application.data_quality.trade_integrity import DEFAULT_MONITOR_TIMEOUT_SECONDS
from snapper.application.data_quality.trade_integrity import DEFAULT_STARTUP_GRACE_SECONDS
from snapper.application.data_quality.trade_integrity import DEFAULT_SWEEP_LIMIT
from snapper.application.data_quality.trade_integrity import DEFAULT_WORKLOG_LIMIT
from snapper.application.data_quality.trade_integrity import ENV_VARS
from snapper.application.data_quality.trade_integrity import MAX_INTERVAL_SECONDS
from snapper.application.data_quality.trade_integrity import MIN_INTERVAL_SECONDS
from snapper.application.data_quality.trade_integrity import MIN_SWEEP_LIMIT
from snapper.application.data_quality.trade_integrity import MIN_WORKLOG_LIMIT
from snapper.application.data_quality.trade_integrity import PAGE_GROWTH_SUCCESS_COUNT
from snapper.application.data_quality.trade_integrity import TradeIntegrityMonitorConfig
from snapper.application.data_quality.trade_integrity import TradeIntegrityRepository
from snapper.application.data_quality.trade_integrity import TradeIntegrityWatchdog
from snapper.application.data_quality.trade_integrity import _resolve_interval
from snapper.application.notify.rules.critical_system_error import CriticalSystemErrorRule
from snapper.core.types import HealthStatusEnum
from snapper.data.repository_types import TradeIntegrityFinding
from snapper.data.repository_types import TradeIntegrityMonitor
from snapper.data.repository_types import TradeIntegrityRunResult
from snapper.messaging.schemas.data import HeartbeatData

_NOW = datetime(2026, 7, 29, 12, 0, tzinfo=UTC)


class _TrackerStub:
    """Minimal sequence tracker satisfying the publisher protocol."""

    def __init__(self) -> None:
        """Start transport sequences at zero."""
        self.session_id = "session-trade-integrity"
        self.streams: list[str] = []
        self._sequence = 0

    def next_sequence(self, stream: str) -> int:
        """Return the next transport sequence for a topic.

        Args:
            stream: Topic being published.

        Returns:
            Next transport sequence.
        """
        self.streams.append(stream)
        self._sequence += 1
        return self._sequence


def _make_publisher() -> MagicMock:
    """Build a publisher with synchronous tracking and async sending."""
    publisher = MagicMock()
    publisher.tracker = _TrackerStub()
    publisher.send = AsyncMock()
    return publisher


def _result(
    monitor: TradeIntegrityMonitor,
    *,
    findings: tuple[TradeIntegrityFinding, ...] = (),
    lagged: bool = False,
    lag_seconds: int = 0,
) -> TradeIntegrityRunResult:
    """Build one deterministic repository result.

    Args:
        monitor: Monitor identifier.
        findings: Latched findings returned by the repository.
        lagged: Whether completed coverage breached its lag budget.
        lag_seconds: Completed-coverage lag.

    Returns:
        Complete bounded monitor result.
    """
    return TradeIntegrityRunResult(
        monitor=monitor,
        findings=findings,
        sweep_rows=17 if monitor == "m1" else 19,
        worklog_rows=3 if monitor == "m1" else 5,
        cursor_timestamp=_NOW - timedelta(minutes=2),
        cursor_id=41 if monitor == "m1" else 43,
        covered_through=_NOW - timedelta(minutes=1),
        lag_seconds=lag_seconds,
        lagged=lagged,
        pass_completed=True,
    )


def _finding(monitor: TradeIntegrityMonitor) -> TradeIntegrityFinding:
    """Build one finding for the selected invariant."""
    return TradeIntegrityFinding(
        monitor=monitor,
        public_id="public-1" if monitor == "m2" else None,
        instrument_public_id="instrument-1" if monitor == "m1" else None,
        trade_id="trade-1" if monitor == "m1" else None,
        expected_executed_at=_NOW if monitor == "m1" else None,
        conflicting_executed_at=_NOW - timedelta(seconds=1) if monitor == "m1" else None,
        active_count=2 if monitor == "m2" else None,
    )


def _make_repo(
    m1_result: TradeIntegrityRunResult,
    m2_result: TradeIntegrityRunResult,
) -> MagicMock:
    """Build a repository returning one result per monitor in order."""
    repo = MagicMock()
    repo.run_trade_integrity_monitor = AsyncMock(side_effect=[m1_result, m2_result])
    return repo


def _make_watchdog(
    repo: MagicMock,
    publisher: MagicMock | None,
    *,
    interval_seconds: float = DEFAULT_INTERVAL_SECONDS,
    startup_grace_seconds: float = DEFAULT_STARTUP_GRACE_SECONDS,
    monitor_timeout_seconds: float = DEFAULT_MONITOR_TIMEOUT_SECONDS,
) -> TradeIntegrityWatchdog:
    """Build a watchdog with explicit bounded configuration."""
    config = TradeIntegrityMonitorConfig(
        interval_seconds=interval_seconds,
        startup_grace_seconds=startup_grace_seconds,
        sweep_limit=DEFAULT_SWEEP_LIMIT,
        worklog_limit=DEFAULT_WORKLOG_LIMIT,
        monitor_timeout_seconds=monitor_timeout_seconds,
    )
    return TradeIntegrityWatchdog(
        repo=cast(TradeIntegrityRepository, repo),
        msg_publisher=publisher,
        config=config,
    )


@pytest.mark.parametrize(
    ("env_value", "expected"),
    [
        (None, DEFAULT_INTERVAL_SECONDS),
        ("invalid", DEFAULT_INTERVAL_SECONDS),
        ("nan", DEFAULT_INTERVAL_SECONDS),
        ("inf", DEFAULT_INTERVAL_SECONDS),
        ("-inf", DEFAULT_INTERVAL_SECONDS),
        ("-1", DEFAULT_INTERVAL_SECONDS),
        ("0", DEFAULT_INTERVAL_SECONDS),
        ("1", MIN_INTERVAL_SECONDS),
        ("30", MIN_INTERVAL_SECONDS),
        ("60", MAX_INTERVAL_SECONDS),
        ("300", MAX_INTERVAL_SECONDS),
        ("600.5", MAX_INTERVAL_SECONDS),
    ],
)
def test_resolve_interval_has_safe_default_and_floor(
    env_value: str | None,
    expected: float,
) -> None:
    """Clamp configured monitor cadence to finite safe bounds.

    Given a missing, malformed, non-finite, non-positive, or out-of-range value,
    When the interval resolver parses that configured value,
    Then it returns the safe default or clamps the cadence to permitted bounds.
    """
    assert _resolve_interval(env_value) == expected


def test_default_config_reads_only_interval_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Build default configuration from the sole runtime cadence setting.

    Given the interval environment variable is set to 45 seconds,
    When a watchdog is constructed without an explicit configuration,
    Then only that variable is allowlisted and every other limit keeps its default.
    """
    monkeypatch.setenv("TRADE_INTEGRITY_MONITOR_INTERVAL_SECONDS", "45")
    watchdog = TradeIntegrityWatchdog(
        repo=cast(
            TradeIntegrityRepository,
            _make_repo(_result("m1"), _result("m2")),
        )
    )

    assert frozenset({"TRADE_INTEGRITY_MONITOR_INTERVAL_SECONDS"}) == ENV_VARS
    assert watchdog.config == TradeIntegrityMonitorConfig(
        interval_seconds=45.0,
        startup_grace_seconds=DEFAULT_STARTUP_GRACE_SECONDS,
        sweep_limit=DEFAULT_SWEEP_LIMIT,
        worklog_limit=DEFAULT_WORKLOG_LIMIT,
        monitor_timeout_seconds=DEFAULT_MONITOR_TIMEOUT_SECONDS,
    )


def test_default_budget_fits_one_windowed_page_in_45_seconds() -> None:
    """Pin the default page and time budget chosen for windowed probes.

    Given the module defaults,
    When a watchdog configuration is built without arguments,
    Then the sweep page is 25,000 rows and the monitor timeout is 45 seconds.
    """
    config = TradeIntegrityMonitorConfig()

    assert (DEFAULT_SWEEP_LIMIT, DEFAULT_MONITOR_TIMEOUT_SECONDS) == (25_000, 45.0)
    assert (config.sweep_limit, config.monitor_timeout_seconds) == (25_000, 45.0)


def test_m2_finding_details_retain_active_identity_evidence() -> None:
    """Preserve active-identity evidence in serialized M2 findings.

    Given an M2 finding identifies public-1 with two active rows,
    When the watchdog converts its finding into alert details,
    Then the details retain monitor M2, public-1, and an active count of two.
    """
    watchdog = _make_watchdog(
        _make_repo(_result("m1"), _result("m2")),
        None,
    )

    details = watchdog._finding_details(
        _result("m2", findings=(_finding("m2"),)),
    )

    assert details == [
        {
            "monitor": "m2",
            "public_id": "public-1",
            "active_count": 2,
        }
    ]


@pytest.mark.asyncio
async def test_clean_tick_publishes_one_healthy_frame_per_monitor() -> None:
    """Publish complete healthy heartbeats for a clean monitor pass.

    Given the repository returns clean M1 and M2 results with cursor metadata,
    When the watchdog executes one tick at the shared evaluation time,
    Then it checks M1 then M2 and publishes healthy topics with cursor and limit metadata.
    """
    repo = _make_repo(_result("m1"), _result("m2"))
    publisher = _make_publisher()
    watchdog = _make_watchdog(repo, publisher)

    await watchdog._tick(now=_NOW)

    assert repo.run_trade_integrity_monitor.await_args_list == [
        call(
            monitor="m1",
            now=_NOW,
            sweep_limit=DEFAULT_SWEEP_LIMIT,
            worklog_limit=DEFAULT_WORKLOG_LIMIT,
            statement_timeout_seconds=43.0,
        ),
        call(
            monitor="m2",
            now=_NOW,
            sweep_limit=DEFAULT_SWEEP_LIMIT,
            worklog_limit=DEFAULT_WORKLOG_LIMIT,
            statement_timeout_seconds=43.0,
        ),
    ]
    assert publisher.send.await_count == 2
    first_topic, first_frame = publisher.send.await_args_list[0].args
    second_topic, second_frame = publisher.send.await_args_list[1].args
    assert first_topic == "system.heartbeats.trade_integrity.m1"
    assert second_topic == "system.heartbeats.trade_integrity.m2"
    assert isinstance(first_frame, HeartbeatData)
    assert isinstance(second_frame, HeartbeatData)
    assert first_frame.status == HealthStatusEnum.HEALTHY
    assert second_frame.status == HealthStatusEnum.HEALTHY
    assert first_frame.meta["reason"] == "healthy"
    assert "degraded_code" not in first_frame.meta
    assert "degraded_reason" not in first_frame.meta
    assert first_frame.meta["finding_count"] == 0
    assert first_frame.meta["sweep_rows"] == 17
    assert first_frame.meta["worklog_rows"] == 3
    assert first_frame.meta["cursor_timestamp"] == (_NOW - timedelta(minutes=2)).isoformat()
    assert first_frame.meta["cursor_id"] == 41
    assert first_frame.meta["covered_through"] == (_NOW - timedelta(minutes=1)).isoformat()
    assert first_frame.meta["lag_seconds"] == 0
    assert first_frame.meta["sweep_limit"] == DEFAULT_SWEEP_LIMIT
    assert first_frame.meta["worklog_limit"] == DEFAULT_WORKLOG_LIMIT
    assert first_frame.meta["configured_sweep_limit"] == DEFAULT_SWEEP_LIMIT
    assert first_frame.meta["configured_worklog_limit"] == DEFAULT_WORKLOG_LIMIT
    assert first_frame.meta["monitor_timeout_seconds"] == DEFAULT_MONITOR_TIMEOUT_SECONDS
    assert first_frame.meta["probe_window_days"] == 7
    assert second_frame.meta["probe_window_days"] == 7


@pytest.mark.asyncio
async def test_findings_and_lag_publish_exact_warning_bursts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Publish the exact warning bursts for findings and cursor lag.

    Given M1 returns one divergence and M2 reports 901 seconds of lag,
    When one watchdog tick publishes those two monitor results,
    Then it emits three M1 finding frames and three M2 lag frames with four two-second waits.
    """
    repo = _make_repo(
        _result("m1", findings=(_finding("m1"),)),
        _result("m2", lagged=True, lag_seconds=901),
    )
    publisher = _make_publisher()
    watchdog = _make_watchdog(repo, publisher)
    sleeps: list[float] = []

    async def record_sleep(delay: float) -> None:
        """Record warning-frame spacing.

        Args:
            delay: Requested delay.
        """
        sleeps.append(delay)

    monkeypatch.setattr(monitor_module.asyncio, "sleep", record_sleep)

    await watchdog._tick(now=_NOW)

    assert publisher.send.await_count == 6
    assert sleeps == [2.0, 2.0, 2.0, 2.0]
    topics = [await_call.args[0] for await_call in publisher.send.await_args_list]
    assert topics == [
        "system.heartbeats.trade_integrity.m1",
        "system.heartbeats.trade_integrity.m1",
        "system.heartbeats.trade_integrity.m1",
        "system.heartbeats.trade_integrity.m2",
        "system.heartbeats.trade_integrity.m2",
        "system.heartbeats.trade_integrity.m2",
    ]
    m1_frame = publisher.send.await_args_list[2].args[1]
    m2_frame = publisher.send.await_args_list[5].args[1]
    assert m1_frame.status == HealthStatusEnum.WARNING
    assert m1_frame.meta["reason"] == "integrity_findings"
    assert m1_frame.meta["degraded_code"] == "integrity_findings"
    assert m1_frame.meta["degraded_reason"] == "integrity_findings"
    assert m1_frame.meta["finding_count"] == 1
    assert m1_frame.meta["findings"] == [
        {
            "monitor": "m1",
            "instrument_public_id": "instrument-1",
            "trade_id": "trade-1",
            "expected_executed_at": _NOW.isoformat(),
            "conflicting_executed_at": (_NOW - timedelta(seconds=1)).isoformat(),
        }
    ]
    assert m2_frame.status == HealthStatusEnum.WARNING
    assert m2_frame.lag_ms == 901_000
    assert m2_frame.meta["reason"] == "monitor_lagged"
    assert m2_frame.meta["degraded_code"] == "monitor_lagged"
    assert m2_frame.meta["degraded_reason"] == "monitor_lagged"
    assert m2_frame.meta["lagged"] is True


@pytest.mark.asyncio
async def test_combined_finding_and_lag_has_one_stable_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Use one stable reason when a result is both divergent and lagged.

    Given M1 reports one finding and 902 seconds of lag while M2 is clean,
    When the watchdog executes one tick without warning delays,
    Then M1 emits three warnings whose final frame carries the combined reason.
    """
    repo = _make_repo(
        _result(
            "m1",
            findings=(_finding("m1"),),
            lagged=True,
            lag_seconds=902,
        ),
        _result("m2"),
    )
    publisher = _make_publisher()
    watchdog = _make_watchdog(repo, publisher)

    async def no_sleep(delay: float) -> None:
        """Skip warning spacing in this status-selection test.

        Args:
            delay: Ignored requested delay.
        """

    monkeypatch.setattr(monitor_module.asyncio, "sleep", no_sleep)

    await watchdog._tick(now=_NOW)

    assert publisher.send.await_count == 4
    frame = publisher.send.await_args_list[2].args[1]
    assert frame.meta["reason"] == "integrity_findings_and_monitor_lagged"
    assert frame.meta["degraded_code"] == "integrity_findings"
    assert frame.meta["degraded_reason"] == "integrity_findings_and_monitor_lagged"


@pytest.mark.asyncio
async def test_finding_pages_although_a_lag_page_is_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A page about lag never hides trades that contradict each other.

    Given the alert rule paged because the M1 check was behind,
    When the check stays behind and one hour later also finds a contradiction,
    Then only the contradiction pages again, once, and each page names its cause.
    """

    async def no_sleep(delay: float) -> None:
        """Skip warning spacing between the frames of one burst.

        Args:
            delay: Ignored requested delay.
        """

    monkeypatch.setattr(monitor_module.asyncio, "sleep", no_sleep)
    rule = CriticalSystemErrorRule()
    alert_repo = MagicMock()
    alert_repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
    alert_repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])

    async def pages_after(result: TradeIntegrityRunResult, minutes: int) -> list[str]:
        """Run one tick and return the text of every page it causes.

        Args:
            result: Outcome of the M1 check; M2 is clean.
            minutes: Time of the tick after the first one.

        Returns:
            Alert bodies in publication order.
        """
        now = _NOW + timedelta(minutes=minutes)
        publisher = _make_publisher()
        await _make_watchdog(_make_repo(result, _result("m2")), publisher)._tick(now=now)
        bodies: list[str] = []
        for sent in publisher.send.await_args_list:
            topic, frame = sent.args
            rows = await rule.evaluate(topic, frame.to_json().encode(), alert_repo, now)
            bodies.extend(row["body"] for row in rows)
        return bodies

    behind = _result("m1", lagged=True, lag_seconds=901)
    behind_and_wrong = _result("m1", findings=(_finding("m1"),), lagged=True, lag_seconds=4_501)
    suffix = "reported warning for 3 consecutive heartbeats"

    assert await pages_after(behind, 0) == [f"trade_integrity/m1 (monitor_lagged) {suffix}"]
    assert await pages_after(behind, 59) == []
    assert await pages_after(behind_and_wrong, 60) == [
        f"trade_integrity/m1 (integrity_findings) {suffix}"
    ]
    assert await pages_after(behind_and_wrong, 61) == []
    assert await pages_after(behind, 62) == []


@pytest.mark.asyncio
async def test_warning_publication_contains_each_frame_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Attempt every warning frame when the publisher repeatedly fails.

    Given each publisher send raises a broker-unavailable error,
    When an M1 finding is expanded into its warning burst,
    Then all three frame sends are still attempted.
    """
    publisher = _make_publisher()
    publisher.send = AsyncMock(side_effect=RuntimeError("broker unavailable"))
    watchdog = _make_watchdog(
        _make_repo(_result("m1"), _result("m2")),
        publisher,
    )

    async def no_sleep(delay: float) -> None:
        """Skip warning spacing while retaining the three attempts.

        Args:
            delay: Ignored requested delay.
        """

    monkeypatch.setattr(monitor_module.asyncio, "sleep", no_sleep)

    await watchdog._publish_result(
        _result("m1", findings=(_finding("m1"),)),
        _NOW,
    )

    assert publisher.send.await_count == 3


@pytest.mark.asyncio
async def test_m1_failure_does_not_prevent_m2_check() -> None:
    """Continue with M2 after the M1 repository call fails.

    Given the M1 repository call raises and the following M2 result is clean,
    When the watchdog executes its fixed-order tick,
    Then both monitors run and only M2 publishes a healthy heartbeat.
    """
    repo = MagicMock()
    repo.run_trade_integrity_monitor = AsyncMock(
        side_effect=[RuntimeError("m1 unavailable"), _result("m2")]
    )
    publisher = _make_publisher()
    watchdog = _make_watchdog(repo, publisher)

    await watchdog._tick(now=_NOW)

    assert repo.run_trade_integrity_monitor.await_count == 2
    assert [
        await_call.kwargs["monitor"]
        for await_call in repo.run_trade_integrity_monitor.await_args_list
    ] == [
        "m1",
        "m2",
    ]
    publisher.send.assert_awaited_once()
    topic, frame = publisher.send.await_args.args
    assert topic == "system.heartbeats.trade_integrity.m2"
    assert frame.status == HealthStatusEnum.HEALTHY


@pytest.mark.asyncio
async def test_monitor_timeout_does_not_prevent_next_monitor() -> None:
    """Continue with M2 after M1 exceeds its execution timeout.

    Given M1 blocks indefinitely while M2 can return a clean result,
    When a watchdog tick applies a one-millisecond per-monitor timeout,
    Then both calls occur and M2 still publishes its healthy heartbeat.
    """
    never = asyncio.Event()

    async def run_monitor(
        *,
        monitor: TradeIntegrityMonitor,
        now: datetime,
        sweep_limit: int,
        worklog_limit: int,
        statement_timeout_seconds: float,
    ) -> TradeIntegrityRunResult:
        """Block M1 and return M2.

        Args:
            monitor: Selected invariant.
            now: Shared evaluation time.
            sweep_limit: Bounded cursor page size.
            worklog_limit: Bounded durable worklog page size.
            statement_timeout_seconds: PostgreSQL statement execution budget.

        Returns:
            Clean M2 result.
        """
        if monitor == "m1":
            await never.wait()
        return _result(monitor)

    repo = MagicMock()
    repo.run_trade_integrity_monitor = AsyncMock(side_effect=run_monitor)
    publisher = _make_publisher()
    watchdog = _make_watchdog(repo, publisher, monitor_timeout_seconds=0.001)

    await watchdog._tick(now=_NOW)

    assert repo.run_trade_integrity_monitor.await_count == 2
    assert repo.run_trade_integrity_monitor.await_args.kwargs["statement_timeout_seconds"] == 1.0
    publisher.send.assert_awaited_once()
    assert publisher.send.await_args.args[0] == "system.heartbeats.trade_integrity.m2"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        TimeoutError(),
        DBAPIError("SELECT", None, QueryCanceledError("statement timeout")),
    ],
)
async def test_timeout_retries_smaller_page_and_publishes_effective_limits(
    failure: Exception,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Retry timed-out work with smaller pages independently for each monitor.

    Given: M1 exceeds either its client or PostgreSQL time budget while M2 succeeds.
    When: A subsequent tick successfully retries M1.
    Then: Only M1 halves its requested pages and publishes the effective limits,
        and timeout logging has warning severity without a traceback.
    """
    repo = MagicMock()
    repo.run_trade_integrity_monitor = AsyncMock(
        side_effect=[failure, _result("m2"), _result("m1"), _result("m2")]
    )
    publisher = _make_publisher()
    watchdog = _make_watchdog(repo, publisher)

    await watchdog._tick(now=_NOW)
    await watchdog._tick(now=_NOW)

    requests = repo.run_trade_integrity_monitor.await_args_list
    assert [request.kwargs["sweep_limit"] for request in requests] == [
        DEFAULT_SWEEP_LIMIT,
        DEFAULT_SWEEP_LIMIT,
        DEFAULT_SWEEP_LIMIT // 2,
        DEFAULT_SWEEP_LIMIT,
    ]
    assert requests[2].kwargs["worklog_limit"] == DEFAULT_WORKLOG_LIMIT // 2
    assert requests[3].kwargs["worklog_limit"] == DEFAULT_WORKLOG_LIMIT
    frame = publisher.send.await_args_list[1].args[1]
    assert frame.meta["sweep_limit"] == DEFAULT_SWEEP_LIMIT // 2
    assert frame.meta["worklog_limit"] == DEFAULT_WORKLOG_LIMIT // 2
    assert frame.meta["configured_sweep_limit"] == DEFAULT_SWEEP_LIMIT
    assert frame.meta["configured_worklog_limit"] == DEFAULT_WORKLOG_LIMIT
    assert len(caplog.records) == 1
    assert caplog.records[0].levelno == logging.WARNING
    assert caplog.records[0].exc_info is None
    assert "timed out" in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("monitor", ["m1", "m2"])
async def test_repeated_timeouts_reach_floors_then_allow_progress(
    monitor: TradeIntegrityMonitor,
) -> None:
    """Keep retrying the same obligations at bounded minimum page sizes.

    Given: One monitor repeatedly times out while its configured limits are large.
    When: It retries ten times and then returns a committed result.
    Then: Requests stop shrinking at the floors and the successful result survives.
    """
    repo = MagicMock()
    repo.run_trade_integrity_monitor = AsyncMock(side_effect=TimeoutError())
    watchdog = _make_watchdog(repo, None)
    expected_sweep = DEFAULT_SWEEP_LIMIT
    expected_worklog = DEFAULT_WORKLOG_LIMIT

    for _attempt in range(10):
        assert await watchdog._run_monitor(monitor, _NOW) is None
        request = repo.run_trade_integrity_monitor.await_args.kwargs
        assert request["sweep_limit"] == expected_sweep
        assert request["worklog_limit"] == expected_worklog
        expected_sweep = max(MIN_SWEEP_LIMIT, expected_sweep // 2)
        expected_worklog = max(MIN_WORKLOG_LIMIT, expected_worklog // 2)

    result = _result(monitor)
    repo.run_trade_integrity_monitor.side_effect = None
    repo.run_trade_integrity_monitor.return_value = result
    assert await watchdog._run_monitor(monitor, _NOW) is result
    assert repo.run_trade_integrity_monitor.await_args.kwargs["sweep_limit"] == MIN_SWEEP_LIMIT
    assert repo.run_trade_integrity_monitor.await_args.kwargs["worklog_limit"] == MIN_WORKLOG_LIMIT


@pytest.mark.asyncio
async def test_adaptation_respects_configured_limits_below_floors() -> None:
    """Honor explicitly smaller configured page caps through timeout and recovery.

    Given: Configured page caps are lower than the adaptive floors.
    When: A pass times out and three subsequent passes succeed.
    Then: Every request retains those smaller configured caps.
    """
    repo = MagicMock()
    repo.run_trade_integrity_monitor = AsyncMock(
        side_effect=[TimeoutError(), *[_result("m1")] * PAGE_GROWTH_SUCCESS_COUNT]
    )
    watchdog = TradeIntegrityWatchdog(
        repo=cast(TradeIntegrityRepository, repo),
        config=TradeIntegrityMonitorConfig(sweep_limit=123, worklog_limit=45),
    )

    for _attempt in range(PAGE_GROWTH_SUCCESS_COUNT + 1):
        await watchdog._run_monitor("m1", _NOW)

    for request in repo.run_trade_integrity_monitor.await_args_list:
        assert request.kwargs["sweep_limit"] == 123
        assert request.kwargs["worklog_limit"] == 45


@pytest.mark.asyncio
async def test_success_streak_doubles_pages_and_caps_recovery(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Recover page capacity after each complete streak without exceeding caps.

    Given: A timeout shrank odd configured limits to the adaptive floors.
    When: Three consecutive passes succeed for each recovery step.
    Then: Limits double, clip to configured caps, and stop growing at those caps.
    """
    repo = MagicMock()
    repo.run_trade_integrity_monitor = AsyncMock(side_effect=TimeoutError())
    watchdog = TradeIntegrityWatchdog(
        repo=cast(TradeIntegrityRepository, repo),
        config=TradeIntegrityMonitorConfig(sweep_limit=1001, worklog_limit=201),
    )
    await watchdog._run_monitor("m1", _NOW)
    repo.run_trade_integrity_monitor.side_effect = None
    repo.run_trade_integrity_monitor.return_value = _result("m1")

    with caplog.at_level(logging.INFO):
        for sweep_limit, worklog_limit in [(500, 100), (1000, 200), (1001, 201)]:
            for _success in range(PAGE_GROWTH_SUCCESS_COUNT):
                await watchdog._run_monitor("m1", _NOW)
                request = repo.run_trade_integrity_monitor.await_args.kwargs
                assert request["sweep_limit"] == sweep_limit
                assert request["worklog_limit"] == worklog_limit

    growth_records = [
        record
        for record in caplog.records
        if record.levelno == logging.INFO and "recovered" in record.message
    ]
    assert len(growth_records) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        TimeoutError(),
        RuntimeError("repository unavailable"),
        DBAPIError("SELECT", None, RuntimeError("connection lost")),
        DBAPIError("SELECT", None, UniqueViolationError("constraint failure")),
    ],
)
async def test_failures_reset_consecutive_successes(
    failure: Exception,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Require a fresh success streak after every failed pass.

    Given: A reduced monitor has two successful passes followed by another failure.
    When: It completes two more successful passes and then a third.
    Then: Growth waits for the third success and unexpected failures keep tracebacks.
    """
    repo = MagicMock()
    repo.run_trade_integrity_monitor = AsyncMock(
        side_effect=[TimeoutError(), _result("m1"), _result("m1"), failure]
    )
    watchdog = _make_watchdog(repo, None)
    for _attempt in range(4):
        await watchdog._run_monitor("m1", _NOW)
    page = watchdog._pages["m1"]
    reduced_limits = (page.sweep_limit, page.worklog_limit)
    repo.run_trade_integrity_monitor.side_effect = None
    repo.run_trade_integrity_monitor.return_value = _result("m1")

    for _success in range(PAGE_GROWTH_SUCCESS_COUNT - 1):
        await watchdog._run_monitor("m1", _NOW)
        assert (page.sweep_limit, page.worklog_limit) == reduced_limits
    await watchdog._run_monitor("m1", _NOW)

    assert page.sweep_limit == reduced_limits[0] * 2
    assert page.worklog_limit == reduced_limits[1] * 2
    if isinstance(failure, TimeoutError):
        assert caplog.records[-1].levelno == logging.WARNING
        assert caplog.records[-1].exc_info is None
    else:
        assert caplog.records[-1].levelno == logging.ERROR
        assert caplog.records[-1].exc_info is not None


@pytest.mark.asyncio
async def test_guarded_tick_contains_unexpected_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contain an unexpected tick failure inside the loop guard.

    Given the watchdog tick raises an unexpected runtime error,
    When the guarded tick wrapper invokes it,
    Then the error does not escape and the tick is awaited exactly once.
    """
    watchdog = _make_watchdog(
        _make_repo(_result("m1"), _result("m2")),
        None,
    )
    tick = AsyncMock(side_effect=RuntimeError("unexpected"))
    monkeypatch.setattr(watchdog, "_tick", tick)

    await watchdog._guarded_tick()

    tick.assert_awaited_once()


@pytest.mark.asyncio
async def test_loop_skips_tick_when_stopped_during_sleep(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Skip the next database pass when shutdown arrives during sleep.

    Given the loop sleep sets the watchdog stopping event,
    When the watchdog loop resumes after that sleep,
    Then neither integrity monitor repository call is awaited.
    """
    repo = _make_repo(_result("m1"), _result("m2"))
    watchdog = _make_watchdog(repo, None)

    async def stop_during_sleep(delay: float) -> None:
        """Signal shutdown while the loop is sleeping.

        Args:
            delay: Ignored requested delay.
        """
        watchdog._stopping.set()

    monkeypatch.setattr(monitor_module.asyncio, "sleep", stop_during_sleep)

    await watchdog._loop()

    repo.run_trade_integrity_monitor.assert_not_awaited()


@pytest.mark.asyncio
async def test_loop_ticks_then_stops_on_the_next_interval(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Continue with a guarded tick when an interval completes normally.

    Given: A watchdog that remains active through its first interval.
    When: The second interval sleep signals shutdown.
    Then: Exactly one guarded tick runs before the loop returns.
    """
    watchdog = _make_watchdog(
        _make_repo(_result("m1"), _result("m2")),
        None,
    )
    guarded_tick = AsyncMock()
    sleep_count = 0

    async def stop_after_one_interval(delay: float) -> None:
        """Keep one interval active and stop during the next.

        Args:
            delay: Ignored requested interval.
        """
        nonlocal sleep_count
        sleep_count += 1
        if sleep_count == 2:
            watchdog._stopping.set()

    monkeypatch.setattr(monitor_module.asyncio, "sleep", stop_after_one_interval)
    monkeypatch.setattr(watchdog, "_guarded_tick", guarded_tick)

    await watchdog._loop()

    guarded_tick.assert_awaited_once_with()


@pytest.mark.asyncio
async def test_loop_returns_immediately_when_already_stopped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Avoid scheduling work when shutdown preceded loop entry.

    Given: A watchdog whose stopping event is already set.
    When: Its recurring loop begins.
    Then: It returns without sleeping or invoking a guarded tick.
    """
    watchdog = _make_watchdog(
        _make_repo(_result("m1"), _result("m2")),
        None,
    )
    sleep = AsyncMock()
    guarded_tick = AsyncMock()
    watchdog._stopping.set()
    monkeypatch.setattr(monitor_module.asyncio, "sleep", sleep)
    monkeypatch.setattr(watchdog, "_guarded_tick", guarded_tick)

    await watchdog._loop()

    sleep.assert_not_awaited()
    guarded_tick.assert_not_awaited()


@pytest.mark.asyncio
async def test_startup_grace_delays_initial_pass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Delay both initial monitor reads until startup grace expires.

    Given a 12-second startup grace is held by a controllable sleep,
    When the watchdog starts and that grace is later released,
    Then no monitor runs before release and both monitors run afterward.
    """
    repo = _make_repo(_result("m1"), _result("m2"))
    watchdog = _make_watchdog(
        repo,
        None,
        interval_seconds=3600.0,
        startup_grace_seconds=12.0,
    )
    grace_started = asyncio.Event()
    release_grace = asyncio.Event()
    real_sleep = asyncio.sleep

    async def controlled_sleep(delay: float) -> None:
        """Hold the startup grace and retain normal loop sleeping.

        Args:
            delay: Requested delay.
        """
        if delay == 12.0 and not grace_started.is_set():
            grace_started.set()
            await release_grace.wait()
            return
        await real_sleep(delay)

    monkeypatch.setattr(monitor_module.asyncio, "sleep", controlled_sleep)

    watchdog.start()
    await asyncio.wait_for(grace_started.wait(), timeout=1.0)
    repo.run_trade_integrity_monitor.assert_not_awaited()
    release_grace.set()
    for _index in range(5):
        if repo.run_trade_integrity_monitor.await_count == 2:
            break
        await real_sleep(0)

    assert repo.run_trade_integrity_monitor.await_count == 2
    await watchdog.stop()


@pytest.mark.asyncio
async def test_start_runs_immediately_and_stop_cancels_owned_task() -> None:
    """Start an eager pass and clear the owned loop task on shutdown.

    Given a stopped watchdog has zero startup grace and an hour-long interval,
    When it starts, completes the eager pass, and is stopped again,
    Then both monitors run and the loop task changes from owned to cleared.
    """
    repo = _make_repo(_result("m1"), _result("m2"))
    watchdog = _make_watchdog(repo, None, interval_seconds=3600.0)

    await watchdog.stop()
    assert watchdog._loop_task is None
    watchdog.start()
    for _index in range(5):
        if repo.run_trade_integrity_monitor.await_count == 2:
            break
        await asyncio.sleep(0)

    assert repo.run_trade_integrity_monitor.await_count == 2
    assert watchdog._loop_task is not None
    await watchdog.stop()
    assert watchdog._loop_task is None


@pytest.mark.asyncio
async def test_loop_uses_start_to_start_cadence_without_overlap_and_honours_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sleep only remaining interval time, run immediately after overrun, and never overlap.

    Given: A watchdog with a 60-second interval, a fake monotonic clock, and
        a fake sleep, where tick one takes 20 seconds and tick two takes 70 seconds.
    When: The recurring loop executes two ticks and shutdown is signalled on the
        third interval sleep.
    Then: Sleeps are 60s, 40s, and 0s, ticks run sequentially without overlap,
        and stop prevents a third tick.
    """
    watchdog = _make_watchdog(
        _make_repo(_result("m1"), _result("m2")),
        None,
        interval_seconds=60.0,
    )
    clock = [100.0]
    sleeps: list[float] = []
    events: list[str] = []
    active_ticks = 0
    max_concurrent = 0
    durations = iter((20.0, 70.0))
    real_sleep = asyncio.sleep

    async def fake_sleep(delay: float) -> None:
        """Record requested sleep delay and stop after the overrun tick's sleep."""
        sleeps.append(delay)
        clock[0] += delay
        if len(sleeps) == 3:
            watchdog._stopping.set()

    async def fake_tick() -> None:
        """Advance fake clock and assert sequential non-overlapping ticks."""
        nonlocal active_ticks, max_concurrent
        assert active_ticks == 0
        active_ticks += 1
        max_concurrent = max(max_concurrent, active_ticks)
        events.append("start")
        await real_sleep(0)
        clock[0] += next(durations)
        events.append("end")
        active_ticks -= 1

    monkeypatch.setattr(monitor_module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(monitor_module.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(watchdog, "_guarded_tick", fake_tick)

    await watchdog._loop()

    assert sleeps == [60.0, 40.0, 0.0]
    assert events == ["start", "end", "start", "end"]
    assert max_concurrent == 1


@pytest.mark.asyncio
async def test_run_accounts_for_initial_tick_elapsed_and_stops_after_inflight_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Subtract the eager tick's duration from the first recurring sleep.

    Given: A watchdog with zero startup grace and a 60-second interval, where
        the initial eager tick takes 20 seconds and the next tick sets stop.
    When: The lifecycle runner starts and completes that second tick.
    Then: Only 40 seconds are slept before the second tick, and no further sleep
        or tick runs once stop is set.
    """
    watchdog = _make_watchdog(
        _make_repo(_result("m1"), _result("m2")),
        None,
        interval_seconds=60.0,
        startup_grace_seconds=0.0,
    )
    clock = [500.0]
    sleeps: list[float] = []
    tick_count = 0

    async def fake_sleep(delay: float) -> None:
        """Record recurring sleep delays."""
        sleeps.append(delay)
        clock[0] += delay

    async def fake_tick() -> None:
        """Simulate tick durations and stop during the second tick."""
        nonlocal tick_count
        tick_count += 1
        clock[0] += 20.0 if tick_count == 1 else 25.0
        if tick_count == 2:
            watchdog._stopping.set()

    monkeypatch.setattr(monitor_module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(monitor_module.asyncio, "sleep", fake_sleep)
    monkeypatch.setattr(watchdog, "_guarded_tick", fake_tick)

    await watchdog._run()

    assert sleeps == [40.0]
    assert tick_count == 2


@pytest.mark.asyncio
async def test_run_monitor_logs_pass_duration_sweep_rows_and_effective_limit(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Log repository pass duration, sweep_rows, and effective sweep_limit at INFO.

    Given: An M1 pass whose sweep_limit was halved to 7,500 and is on its
        third consecutive success, with a fake clock advancing by 2.345 seconds.
    When: The watchdog runs that monitor pass at INFO log level.
    Then: The emitted INFO log reports m1, elapsed seconds, sweep_rows, and
        the pre-recovery effective sweep_limit used for that pass.
    """
    repo = MagicMock()
    repo.run_trade_integrity_monitor = AsyncMock(
        side_effect=[TimeoutError(), _result("m1"), _result("m1"), _result("m1")]
    )
    watchdog = _make_watchdog(repo, None)
    await watchdog._run_monitor("m1", _NOW)
    await watchdog._run_monitor("m1", _NOW)
    await watchdog._run_monitor("m1", _NOW)

    ticks = iter((10.0, 12.345))
    monkeypatch.setattr(monitor_module, "monotonic", lambda: next(ticks))

    with caplog.at_level(logging.INFO):
        result = await watchdog._run_monitor("m1", _NOW)

    assert result is not None
    duration_logs = [
        record.message
        for record in caplog.records
        if record.levelno == logging.INFO and "pass completed" in record.message
    ]
    assert len(duration_logs) == 1
    message = duration_logs[0]
    assert "m1" in message
    assert "2.345s" in message
    assert "sweep_rows=17" in message
    assert f"sweep_limit={DEFAULT_SWEEP_LIMIT // 2}" in message
    assert f"budget={DEFAULT_MONITOR_TIMEOUT_SECONDS:.1f}s" in message
    assert watchdog._pages["m1"].sweep_limit == DEFAULT_SWEEP_LIMIT
