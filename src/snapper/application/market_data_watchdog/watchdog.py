"""Silent-exchange market-data watchdog.

Polls the database for the newest candle per live feed exchange and,
when whole-exchange silence exceeds a per-exchange threshold,
publishes a synthetic WARNING heartbeat burst on
``system.heartbeats.marketdata.{exchange}`` so the existing
``critical_system_error`` rule (3-consecutive gate, rolling hourly
cooldown, hour-bucket dedup, admin fan-out, i18n, APNs) pages
operators — no new AlertType, topic family, or wire-contract member,
the same ventriloquism precedent as the launcher's park heartbeats.

Placement rationale — the feed process cannot self-report this
condition:

  * its own heartbeat status only degrades on DB flush errors, so a
    venue whose matching engine is down behind a healthy WebSocket
    (kraken_futures 2026-07-02, close code 1013 for 25 minutes)
    publishes HEALTHY forever;
  * its in-memory freshness clocks reset on every respawn and
    ``FeedDarkTooLongError`` exits at 1 500 s, so a respawn loop hides
    any longer outage;
  * a fully hung publisher emits nothing at all (kraken + walutomat
    2026-06-30, 115 minutes of shared silence).

The API-lifespan watchdog reads the shared database instead, so it
observes the product truth — candles — regardless of which upstream
component died: venue matching engine, WebSocket, publisher process,
or writer. In ``SERVER_API_ONLY`` split deployments the API container
still reads the shared DB, so coverage holds.

Refilled candles hide a stop: when live candles are built from trades,
a history catch-up keeps inserting venue candles while the live stream
stands still (snapper #771, up to an hour without an alert). For the
exchanges named through :meth:`MarketDataWatchdog.require_live_candles`
the watchdog therefore also checks the newest candle built from live
trades, and reports ``live_candles_stopped`` with the newest received
trade, so an operator can tell a stopped stream from late trades.

A slow feed that still moves passes both checks. The third one listens to the
feed heartbeats through :meth:`MarketDataWatchdog.watch_feed_lag` and reports
``candles_behind`` while the candles of a feed are finished minutes too late;
see :mod:`snapper.application.market_data_watchdog.feed_lag`.

Known limitation: candle write recency is an end-to-end signal — a
``MarketPersistPolicy`` that legitimately skipped ALL candle writes
for an exchange would read as silence. In practice every live
exchange persists 1m candles continuously (7-day production baseline:
every real gap over 10 minutes was a genuine incident, and scheduled
CME closures are suppressed via the shared calendar), which is
exactly the invariant this watchdog exists to defend.

Alert cadence: the check is level-triggered — a silent exchange gets
one 3-frame WARNING burst per tick — and the critical-system-error rule
turns an outage into one page, repeated every 24 hours while it lasts.
Every tick on which an exchange has fresh candles sends one HEALTHY frame.
Three in a row end the outage for the rule, so the next one pages again,
at the earliest an hour after the last page. Without them a second outage
within 24 hours would look like the first one and page nobody. Nobody gets
a message that data has resumed.
A feed that was behind is different, because an operator can't see that it
has caught up. Every tick on which it has sends one HEALTHY frame that names
the code, and the rule turns the first one after an alert into one message.
Kraken Spot with trade-built candles gets its HEALTHY frames only from this
check, because refilled candles look fresh while its live stream stands still.

Configuration (env, infra-tier):

  * ``MARKET_DATA_WATCHDOG_DISABLED`` — truthy string
    (``1``/``true``/``yes``) parks the watchdog entirely.
  * ``MARKET_DATA_WATCHDOG_INTERVAL_SECONDS`` — poll cadence, default
    60, floor 5.
  * ``MARKET_DATA_WATCHDOG_THRESHOLD_SECONDS`` — default silence
    threshold, default 600, floor 120 (candle write lag alone runs up
    to ~90 s, so lower values would page on healthy pipelines).
  * ``MARKET_DATA_WATCHDOG_EXCHANGE_THRESHOLDS`` — per-exchange
    overrides as ``exchange=seconds`` CSV, e.g.
    ``walutomat=1200,kraken_equities=900``; ``0`` disables monitoring
    for that exchange; malformed entries are ignored.
  * ``MARKET_DATA_WATCHDOG_LAG_THRESHOLD_SECONDS`` and
    ``MARKET_DATA_WATCHDOG_LAG_DURATION_SECONDS`` — see
    :mod:`snapper.application.market_data_watchdog.feed_lag`.
"""

import asyncio
import contextlib
import logging
import os
from collections.abc import Callable
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final
from typing import Protocol
from typing import get_args
from uuid import uuid7

from snapper.application.market_data_watchdog.feed_lag import ENV_VARS as FEED_LAG_ENV_VARS
from snapper.application.market_data_watchdog.feed_lag import FeedLag
from snapper.application.market_data_watchdog.feed_lag import FeedLagSnapshot
from snapper.application.market_data_watchdog.feed_lag import FeedLagSnapshotSource
from snapper.application.market_data_watchdog.feed_lag import FeedLagSource
from snapper.application.market_data_watchdog.feed_lag import FeedLagStatus
from snapper.application.market_data_watchdog.feed_lag import clear_active_feed_lag_snapshots
from snapper.application.market_data_watchdog.feed_lag import set_active_feed_lag_snapshots
from snapper.core.degraded_codes import DEGRADED_CANDLES_BEHIND
from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.degraded_codes import RECOVERED_CODE_META_KEY
from snapper.core.degraded_codes import RECOVERED_REASON_META_KEY
from snapper.core.json_types import JsonObject
from snapper.core.market_hours import is_cme_closed
from snapper.core.market_hours import last_cme_reopen
from snapper.core.types import ExchangeEnum
from snapper.core.types import HealthStatusEnum
from snapper.core.types import MarketSubscribeExchange
from snapper.data.repository import Repository
from snapper.data.repository_types import MarketDataFreshnessRow
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.topics.builders import heartbeat_topic

logger = logging.getLogger(__name__)

DEFAULT_INTERVAL_SECONDS: Final = 60.0
MIN_INTERVAL_SECONDS: Final = 5.0
DEFAULT_THRESHOLD_SECONDS: Final = 600
MIN_THRESHOLD_SECONDS: Final = 120
"""Threshold floor: candle write lag alone runs up to ~90 s on a
healthy pipeline (a candle for minute M lands around M+1m plus flush
lag), so thresholds under two minutes would page on normal operation."""

LIVE_CANDLE_THRESHOLD_SECONDS: Final = 300
"""Upper limit of the threshold for candles built from live trades. A
strategy on 5m bars refuses a bar older than five minutes, so after that
time without live candles it can neither buy nor sell."""

_CANDLE_MINUTE_SECONDS: Final = 60
"""A candle's ``open_at`` marks its minute START; the exchange was
provably alive until ``open_at + 60 s``, so silence is measured from
the minute end."""

_BURST_FRAME_COUNT: Final = 3
"""The critical-system-error rule gates on 3 consecutive non-HEALTHY
heartbeats per ``(component, name)``."""

_BURST_FRAME_SPACING_S: Final = 2.0
"""Must exceed the WS bridge's 1 s heartbeat throttle or frames 2-3
of the burst are dropped and the rule's gate never trips (same
spacing as the launcher's park-heartbeat burst)."""

WATCHDOG_HEARTBEAT_COMPONENT: Final = "marketdata"
"""Distinct from ``feed`` on purpose: the live feed publishes HEALTHY
frames on ``system.heartbeats.feed.{exchange}`` every second, so
WARNING frames interleaved there could never form 3 consecutive
non-HEALTHY beats."""

_DISABLED_ENV_VAR: Final = "MARKET_DATA_WATCHDOG_DISABLED"
_INTERVAL_ENV_VAR: Final = "MARKET_DATA_WATCHDOG_INTERVAL_SECONDS"
_THRESHOLD_ENV_VAR: Final = "MARKET_DATA_WATCHDOG_THRESHOLD_SECONDS"
_EXCHANGE_THRESHOLDS_ENV_VAR: Final = "MARKET_DATA_WATCHDOG_EXCHANGE_THRESHOLDS"

ENV_VARS: Final[frozenset[str]] = FEED_LAG_ENV_VARS | {
    _DISABLED_ENV_VAR,
    _INTERVAL_ENV_VAR,
    _THRESHOLD_ENV_VAR,
    _EXCHANGE_THRESHOLDS_ENV_VAR,
}
"""Public allowlist of env vars the watchdog reads via ``os.environ``.

Consumed by :mod:`snapper.config.env_contract` to validate ``.env``
keys against the union of every subsystem's contract.
"""

_TRUTHY_ENV_VALUES: Final = frozenset({"1", "true", "yes"})


@dataclass(frozen=True, slots=True)
class _Silence:
    """One exchange's silence beyond its threshold.

    Attributes:
        exchange: Silent exchange identifier.
        silent_seconds: Whole seconds since the newest counted candle minute
            ended, since the last CME reopen, or since the first check.
        threshold_seconds: Effective threshold that was reached.
        latest_open_at: ``open_at`` of the exchange's newest candle.
        reason: ``exchange_silent`` or ``live_candles_stopped``.
        details: Extra heartbeat ``meta`` entries of this reason.
    """

    exchange: str
    silent_seconds: int
    threshold_seconds: int
    latest_open_at: datetime
    reason: str = "exchange_silent"
    details: JsonObject = field(default_factory=dict)


def _no_exchanges() -> frozenset[str]:
    """Name no exchange whose live candles need their own check."""
    return frozenset()


class _HeartbeatSequenceTracker(Protocol):
    """Subset of ``SequenceTracker`` needed for heartbeat provenance."""

    @property
    def session_id(self) -> str:
        """Return the publisher session id."""

    def next_sequence(self, stream: str) -> int:
        """Return the next transport sequence for a topic."""


class _HeartbeatPublisher(Protocol):
    """Subset of ``MessagePublisher`` needed by the watchdog."""

    @property
    def tracker(self) -> _HeartbeatSequenceTracker:
        """Return the publisher's shared sequence tracker."""

    async def send(self, stream_key: str, data: HeartbeatData) -> None:
        """Send one complete heartbeat frame."""


def _resolve_disabled(env_value: str | None) -> bool:
    """Parse ``MARKET_DATA_WATCHDOG_DISABLED`` as a boolean.

    Args:
        env_value: Raw env-var value, or ``None`` when unset.

    Returns:
        ``True`` iff the value is a truthy string
        (``1``/``true``/``yes``, case-insensitive).
    """
    if env_value is None:
        return False
    return env_value.strip().lower() in _TRUTHY_ENV_VALUES


def _resolve_interval(env_value: str | None) -> float:
    """Parse the poll interval, falling back to the default on bad input.

    Args:
        env_value: Raw env-var value, or ``None`` when unset.

    Returns:
        Interval in seconds — the parsed value clamped to
        :data:`MIN_INTERVAL_SECONDS`, or
        :data:`DEFAULT_INTERVAL_SECONDS` when unset, unparseable, or
        non-positive.
    """
    if env_value is None:
        return DEFAULT_INTERVAL_SECONDS
    try:
        parsed = float(env_value)
    except ValueError:
        return DEFAULT_INTERVAL_SECONDS
    if parsed <= 0:
        return DEFAULT_INTERVAL_SECONDS
    return max(parsed, MIN_INTERVAL_SECONDS)


def _resolve_threshold(env_value: str | None) -> int:
    """Parse the default silence threshold, falling back on bad input.

    Args:
        env_value: Raw env-var value, or ``None`` when unset.

    Returns:
        Threshold in seconds — the parsed value clamped to
        :data:`MIN_THRESHOLD_SECONDS`, or
        :data:`DEFAULT_THRESHOLD_SECONDS` when unset, unparseable, or
        non-positive.
    """
    if env_value is None:
        return DEFAULT_THRESHOLD_SECONDS
    try:
        parsed = int(env_value)
    except ValueError:
        return DEFAULT_THRESHOLD_SECONDS
    if parsed <= 0:
        return DEFAULT_THRESHOLD_SECONDS
    return max(parsed, MIN_THRESHOLD_SECONDS)


def _resolve_exchange_thresholds(env_value: str | None) -> dict[str, int]:
    """Parse per-exchange threshold overrides from ``exchange=seconds`` CSV.

    ``0`` (or any negative value) disables monitoring for that
    exchange; positive values are clamped to
    :data:`MIN_THRESHOLD_SECONDS`. Malformed entries are skipped so a
    typo can never take the whole watchdog down.

    Args:
        env_value: Raw env-var value, or ``None`` when unset.

    Returns:
        Mapping of exchange identifier to threshold seconds.
    """
    overrides: dict[str, int] = {}
    if env_value is None:
        return overrides
    for entry in env_value.split(","):
        key, separator, raw_value = entry.partition("=")
        exchange = key.strip().lower()
        if not separator or not exchange:
            continue
        try:
            parsed = int(raw_value.strip())
        except ValueError:
            continue
        if parsed <= 0:
            overrides[exchange] = 0
        else:
            overrides[exchange] = max(parsed, MIN_THRESHOLD_SECONDS)
    return overrides


class MarketDataWatchdog:
    """Detects whole-exchange market-data silence via DB candle freshness.

    Lifecycle mirrors the other API-lifespan monitors
    (:class:`RetentionScheduler`, ``SystemMetricsSnapshotter``):
    :meth:`start` takes one eager tick then spawns the poll loop;
    :meth:`stop` signals the loop and cancels + awaits its task. Every
    tick is wrapped defensively — one bad tick (DB hiccup, publisher
    error) logs and the next tick still runs, because the watchdog
    dying silently would recreate the exact blind spot it exists to
    close.
    """

    def __init__(
        self,
        *,
        repo: Repository,
        msg_publisher: _HeartbeatPublisher | None = None,
        interval_seconds: float | None = None,
        default_threshold_seconds: int | None = None,
        exchange_thresholds: dict[str, int] | None = None,
        disabled: bool | None = None,
    ) -> None:
        """Wire dependencies and resolve configuration.

        Args:
            repo: Repository used for the per-exchange freshness query.
            msg_publisher: Shared ZMQ publisher for the synthetic
                heartbeat bursts. ``None`` degrades to detection +
                logging only (no alert path), matching the snapshotter's
                metrics-only startup mode.
            interval_seconds: Poll cadence override; ``None`` reads
                ``MARKET_DATA_WATCHDOG_INTERVAL_SECONDS``.
            default_threshold_seconds: Default silence threshold
                override; ``None`` reads
                ``MARKET_DATA_WATCHDOG_THRESHOLD_SECONDS``.
            exchange_thresholds: Per-exchange overrides; ``None`` reads
                ``MARKET_DATA_WATCHDOG_EXCHANGE_THRESHOLDS``.
            disabled: Disable flag override; ``None`` reads
                ``MARKET_DATA_WATCHDOG_DISABLED``.
        """
        if disabled is None:
            disabled = _resolve_disabled(os.environ.get(_DISABLED_ENV_VAR))
        if interval_seconds is None:
            interval_seconds = _resolve_interval(os.environ.get(_INTERVAL_ENV_VAR))
        if default_threshold_seconds is None:
            default_threshold_seconds = _resolve_threshold(os.environ.get(_THRESHOLD_ENV_VAR))
        if exchange_thresholds is None:
            exchange_thresholds = _resolve_exchange_thresholds(
                os.environ.get(_EXCHANGE_THRESHOLDS_ENV_VAR)
            )
        self._repo = repo
        self._msg_publisher = msg_publisher
        self._disabled = disabled
        self._interval_seconds = interval_seconds
        self._default_threshold_seconds = default_threshold_seconds
        self._exchange_thresholds = dict(exchange_thresholds)
        self._watched: tuple[str, ...] = tuple(str(e) for e in get_args(MarketSubscribeExchange))
        self._sequences: dict[str, int] = {}
        self._live_candle_exchanges: Callable[[], frozenset[str]] = _no_exchanges
        self._live_candle_seen: dict[str, datetime] = {}
        self._feed_lag: FeedLagSource | None = None
        self._silent: frozenset[str] = frozenset()
        self._stopping = asyncio.Event()
        self._loop_task: asyncio.Task[None] | None = None

    @property
    def disabled(self) -> bool:
        """Return whether the watchdog is parked.

        Returns:
            ``True`` iff ``MARKET_DATA_WATCHDOG_DISABLED`` (or the
            constructor override) was truthy — no eager tick, no loop.
        """
        return self._disabled

    @property
    def interval_seconds(self) -> float:
        """Return the configured poll cadence in seconds.

        Returns:
            Seconds the loop sleeps between ticks.
        """
        return self._interval_seconds

    def threshold_for(self, exchange: str) -> int:
        """Return the effective silence threshold for one exchange.

        Args:
            exchange: Exchange identifier (lowercase).

        Returns:
            Threshold in seconds; ``0`` means monitoring is disabled
            for the exchange.
        """
        return self._exchange_thresholds.get(exchange, self._default_threshold_seconds)

    def require_live_candles(self, exchanges: Callable[[], frozenset[str]]) -> None:
        """Also check that these exchanges still build candles from live trades.

        Args:
            exchanges: Read on every tick, so that a change of the candle
                source takes effect without a restart.
        """
        self._live_candle_exchanges = exchanges

    def watch_feed_lag(self, source: FeedLagSource) -> None:
        """Also report the feeds whose candles are finished too late.

        Args:
            source: Listener for the feed heartbeats. The watchdog starts it,
                keeps it running and stops it.
        """
        self._feed_lag = source

    def feed_lag_snapshots(self) -> list[FeedLagSnapshot]:
        """Return current candle-build delay readings when supported by the source.

        Returns:
            Snapshots sorted by exchange, or an empty list when no snapshot
            source is attached.
        """
        if isinstance(self._feed_lag, FeedLagSnapshotSource):
            return self._feed_lag.snapshots()
        return []

    async def start(self) -> None:
        """Take one eager (defensive) tick then spawn the poll loop.

        When :attr:`disabled` is true, returns immediately — the
        watchdog is parked. The eager tick is wrapped like loop ticks:
        a transient DB error at boot must not park the watchdog for
        the process lifetime.
        """
        if self._disabled:
            logger.info("MarketDataWatchdog: disabled (%s=true); skipping start", _DISABLED_ENV_VAR)
            return
        if isinstance(self._feed_lag, FeedLagSnapshotSource):
            set_active_feed_lag_snapshots(self._feed_lag)
        await self._guarded_tick()
        self._stopping.clear()
        self._loop_task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        """Signal the loop to exit and cancel + await its task.

        Tolerates the parked state where :meth:`start` never spawned
        the loop.
        """
        self._stopping.set()
        task = self._loop_task
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._loop_task = None
        if self._feed_lag is not None:
            clear_active_feed_lag_snapshots(self._feed_lag)
            await self._feed_lag.stop()

    async def _loop(self) -> None:
        """Sleep the interval then tick; repeat until stopped."""
        while not self._stopping.is_set():
            await asyncio.sleep(self._interval_seconds)
            if self._stopping.is_set():
                return
            await self._guarded_tick()

    async def _guarded_tick(self) -> None:
        """Run one tick, logging instead of raising on any failure.

        The delay of the feeds is checked on its own, so that a failed read of
        the database doesn't hide it, and a broken listener doesn't hide a
        silent exchange.
        """
        try:
            await self._tick()
        except Exception:
            logger.exception("MarketDataWatchdog tick failed; continuing on next tick")
        if self._feed_lag is None:
            return
        try:
            await self._check_feed_lag(self._feed_lag)
        except Exception:
            logger.exception("MarketDataWatchdog: feed lag check failed; continuing on next tick")

    async def _tick(self, now: datetime | None = None) -> None:
        """Evaluate every watched exchange once and burst for silent ones.

        An exchange whose active instruments have no candle rows at all
        (``latest_open_at is None``) is deliberately skipped: it has no
        silence baseline yet, and alerting there would page on every
        fresh database or newly-enabled exchange before its feed first
        connects. Monitoring begins with the first persisted candle.

        Args:
            now: Reference instant override for deterministic tests;
                ``None`` uses ``datetime.now(UTC)``.
        """
        reference_now = now if now is not None else datetime.now(UTC)
        rows = await self._repo.get_latest_candle_open_at_by_exchange(
            exchanges=self._watched, now=reference_now
        )
        live_exchanges = self._live_candle_exchanges()
        silent: set[str] = set()
        for row in rows:
            silence = self._exchange_silence(row, reference_now)
            if silence is None and row["exchange"] in live_exchanges:
                silence = await self._guarded_live_candle_silence(row, reference_now)
            if silence is None:
                if row["exchange"] not in live_exchanges:
                    await self._report_fresh(row, reference_now)
                continue
            logger.warning(
                "MarketDataWatchdog: exchange %s silent for %ds (threshold %ds, "
                "latest candle open_at %s, reason %s)",
                silence.exchange,
                silence.silent_seconds,
                silence.threshold_seconds,
                silence.latest_open_at.isoformat(),
                silence.reason,
            )
            silent.add(silence.exchange)
            await self._publish_silence_burst(silence)
        self._silent = frozenset(silent)

    async def _report_fresh(self, row: MarketDataFreshnessRow, now: datetime) -> None:
        """Send one HEALTHY frame for an exchange that receives candles.

        An unmonitored exchange gets none, nor does one whose market is closed
        for longer than the threshold: its silence may only be on hold.

        Args:
            row: Newest candle of an exchange that is not silent.
            now: Reference instant of the tick.
        """
        exchange = row["exchange"]
        latest_open_at = row["latest_open_at"]
        if latest_open_at is None:
            return
        age_seconds = max(int((now - latest_open_at).total_seconds()) - _CANDLE_MINUTE_SECONDS, 0)
        if age_seconds >= self.threshold_for(exchange):
            return
        meta: JsonObject = {
            "reason": "candles_fresh",
            "latest_candle_open_at": latest_open_at.isoformat(),
        }
        await self._publish_frames(exchange, HealthStatusEnum.HEALTHY, age_seconds, meta)

    async def _check_feed_lag(self, source: FeedLagSource) -> None:
        """Report every feed that is behind or has caught up.

        Args:
            source: Listener for the feed heartbeats, started when it isn't
                running.
        """
        await source.start()
        for lag in source.verdicts():
            if self.threshold_for(lag.exchange) > 0:
                await self._report_feed_lag(lag)

    async def _report_feed_lag(self, lag: FeedLag) -> None:
        """Send the heartbeats for one feed's delay.

        A feed that is behind gets the same burst as a silent exchange, with a
        code that makes it an episode of its own. A feed that has caught up gets
        one HEALTHY frame per tick, but never while the exchange is silent: its
        candles have stopped then, whatever the delay says.

        Args:
            lag: Verdict on the feed.
        """
        meta: JsonObject = {
            "lag_seconds": lag.lag_seconds,
            "completed_through": lag.completed_through.isoformat(),
        }
        if lag.status is FeedLagStatus.BEHIND:
            logger.warning(
                "MarketDataWatchdog: candles of %s are %ds behind (finished through %s)",
                lag.exchange,
                lag.lag_seconds,
                lag.completed_through.isoformat(),
            )
            meta["reason"] = DEGRADED_CANDLES_BEHIND
            meta[DEGRADED_CODE_META_KEY] = DEGRADED_CANDLES_BEHIND
            meta[DEGRADED_REASON_META_KEY] = f"{lag.lag_seconds} s behind"
            await self._publish_frames(
                lag.exchange, HealthStatusEnum.WARNING, lag.lag_seconds, meta
            )
        elif lag.exchange not in self._silent:
            meta["reason"] = "candles_caught_up"
            meta[RECOVERED_CODE_META_KEY] = DEGRADED_CANDLES_BEHIND
            meta[RECOVERED_REASON_META_KEY] = (
                f"candles have caught up, now {lag.lag_seconds} s behind"
            )
            await self._publish_frames(
                lag.exchange, HealthStatusEnum.HEALTHY, lag.lag_seconds, meta
            )

    def _exchange_silence(self, row: MarketDataFreshnessRow, now: datetime) -> _Silence | None:
        """Return the silence of an exchange that receives no candles of any kind.

        Args:
            row: Newest candle of the exchange.
            now: Reference instant of the tick.

        Returns:
            The silence, or ``None`` while the exchange is fresh, closed,
            unmonitored or without any candle yet.
        """
        exchange = row["exchange"]
        latest_open_at = row["latest_open_at"]
        threshold_seconds = self.threshold_for(exchange)
        if threshold_seconds <= 0 or latest_open_at is None:
            return None
        silence_start = latest_open_at + timedelta(seconds=_CANDLE_MINUTE_SECONDS)
        if exchange == ExchangeEnum.KRAKEN_EQUITIES:
            if is_cme_closed(now):
                return None
            silence_start = max(silence_start, last_cme_reopen(now))
        silent_seconds = (now - silence_start).total_seconds()
        if silent_seconds < threshold_seconds:
            return None
        return _Silence(exchange, int(silent_seconds), threshold_seconds, latest_open_at)

    async def _guarded_live_candle_silence(
        self, row: MarketDataFreshnessRow, now: datetime
    ) -> _Silence | None:
        """Check the live candles so that a failed read can't skip other exchanges.

        Args:
            row: Newest candle of any kind of an exchange that is not silent.
            now: Reference instant of the tick.

        Returns:
            The silence, or ``None`` when there is none or the read failed.
        """
        try:
            return await self._live_candle_silence(row, now)
        except Exception:
            logger.exception(
                "MarketDataWatchdog: live candle check for %s failed; continuing", row["exchange"]
            )
            return None

    async def _live_candle_silence(
        self, row: MarketDataFreshnessRow, now: datetime
    ) -> _Silence | None:
        """Return the silence of an exchange whose candles are only refilled.

        The search is bounded to the threshold, so the newest live candle is
        remembered between ticks. Without one, for example right after a
        start, the clock begins at the first check.

        Args:
            row: Newest candle of any kind of an exchange that is not silent.
            now: Reference instant of the tick.

        Returns:
            The silence, or ``None`` while candles are built from live trades,
            before the threshold, or when the exchange is unmonitored.
        """
        exchange = row["exchange"]
        latest_open_at = row["latest_open_at"]
        threshold_seconds = min(self.threshold_for(exchange), LIVE_CANDLE_THRESHOLD_SECONDS)
        if threshold_seconds <= 0 or latest_open_at is None:
            return None
        minute = timedelta(seconds=_CANDLE_MINUTE_SECONDS)
        evidence = await self._repo.get_live_candle_evidence(
            exchange=exchange, since=now - timedelta(seconds=threshold_seconds) - minute, now=now
        )
        live_open_at = evidence["latest_open_at"]
        if live_open_at is not None:
            self._live_candle_seen[exchange] = live_open_at
            return None
        seen = self._live_candle_seen.setdefault(exchange, now - minute)
        silent_seconds = (now - seen - minute).total_seconds()
        if silent_seconds < threshold_seconds:
            return None
        received_at = evidence["trade_received_at"]
        executed_at = evidence["trade_executed_at"]
        details: JsonObject = {"last_trade_age_seconds": None, "last_trade_late_seconds": None}
        if received_at is not None and executed_at is not None:
            details["last_trade_age_seconds"] = round((now - received_at).total_seconds())
            details["last_trade_late_seconds"] = round((received_at - executed_at).total_seconds())
        return _Silence(
            exchange,
            int(silent_seconds),
            threshold_seconds,
            latest_open_at,
            reason="live_candles_stopped",
            details=details,
        )

    async def _publish_silence_burst(self, silence: _Silence) -> None:
        """Publish one WARNING heartbeat burst for a silent exchange.

        Args:
            silence: The silence to report.
        """
        meta: JsonObject = {
            "reason": silence.reason,
            "silent_seconds": silence.silent_seconds,
            "threshold_seconds": silence.threshold_seconds,
            "latest_candle_open_at": silence.latest_open_at.isoformat(),
            **silence.details,
        }
        await self._publish_frames(
            silence.exchange, HealthStatusEnum.WARNING, silence.silent_seconds, meta
        )

    async def _publish_frames(
        self, exchange: str, status: HealthStatusEnum, lag_seconds: int, details: JsonObject
    ) -> None:
        """Publish the synthetic heartbeats of one exchange.

        A WARNING mirrors the launcher's park-heartbeat mechanics: 3 frames
        because the critical-system-error rule gates on 3 consecutive
        non-HEALTHY beats, spaced 2 s apart to clear the bridge's 1 s
        heartbeat throttle. A HEALTHY status needs one frame. Send failures
        are swallowed per frame — the detection path must never raise; the
        next tick sends again (level-triggered).

        Args:
            exchange: Exchange to report on.
            status: Status of the heartbeats.
            lag_seconds: Reported delay or silence.
            details: Entries of ``meta`` that depend on the report.
        """
        publisher = self._msg_publisher
        if publisher is None:
            return
        topic = heartbeat_topic(WATCHDOG_HEARTBEAT_COMPONENT, exchange)
        for frame_index in range(1 if status == HealthStatusEnum.HEALTHY else _BURST_FRAME_COUNT):
            if frame_index:
                await asyncio.sleep(_BURST_FRAME_SPACING_S)
            try:
                tracker = publisher.tracker
                sequence = self._sequences.get(exchange, 0) + 1
                self._sequences[exchange] = sequence
                meta: JsonObject = {
                    "synthetic": True,
                    "origin": "market_data_watchdog",
                    "exchange": exchange,
                    **details,
                }
                frame = HeartbeatData(
                    public_id=str(uuid7()),
                    timestamp=datetime.now(UTC),
                    session_id=tracker.session_id,
                    sequence_id=tracker.next_sequence(topic),
                    component=f"{WATCHDOG_HEARTBEAT_COMPONENT}.{exchange}",
                    sequence=sequence,
                    status=status,
                    lag_ms=lag_seconds * 1000,
                    meta=meta,
                )
                await publisher.send(topic, frame)
            except Exception:
                logger.exception("MarketDataWatchdog: heartbeat for %s failed", exchange)
