"""Tests for tick-writer queue telemetry, loss containment, and gap signalling (#675)."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from loguru import logger

from snapper.application.notify.rules.critical_system_error import CriticalSystemErrorRule
from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.degraded_codes import DEGRADED_TICK_PERSISTENCE_LOSS
from snapper.core.degraded_codes import UNPROTECTED_POSITION_CODES
from snapper.core.types import ExchangeEnum
from snapper.core.types import HealthStatusEnum
from snapper.data.repository_types import TickUpsertRow
from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.infrastructure.exchanges.contracts import TickerUpdate
from snapper.messaging.publishers import base as pub_base
from snapper.messaging.publishers import tick_writer_telemetry as tw_mod
from snapper.messaging.publishers.base import MarketDataPublisherService
from snapper.messaging.publishers.base import _enqueue_or_drop_oldest_tick_write
from snapper.messaging.publishers.base import _tick_writer_drop_counters
from snapper.messaging.publishers.tick_writer_telemetry import TickWriterTelemetry
from snapper.messaging.publishers.tick_writer_telemetry import _format_top_instruments
from snapper.messaging.schemas.data import HeartbeatData
from snapper.strategies.system_events import SystemMessageRouter

_BASE_TIME = datetime(2026, 12, 17, 9, 0, tzinfo=UTC)


class _FakeClock:
    """Deterministic monotonic + UTC clock for unit tests."""

    def __init__(self, start_mono: float = 100.0) -> None:
        """Initialize the monotonic and wall clocks."""
        self.mono = start_mono
        self.wall = _BASE_TIME

    def advance(self, seconds: float) -> None:
        """Advance both monotonic and UTC wall clocks by ``seconds``."""
        self.mono += seconds
        self.wall += timedelta(seconds=seconds)

    def now_mono(self) -> float:
        """Return current synthetic monotonic seconds."""
        return self.mono

    def now_utc(self) -> datetime:
        """Return current synthetic UTC datetime."""
        return self.wall


def _tick_row(
    seq: int,
    *,
    instrument_public_id: str = "inst-btc",
    offset_s: int = 0,
) -> TickUpsertRow:
    """Build a synthetic :class:`TickUpsertRow`."""
    return {
        "instrument_public_id": instrument_public_id,
        "timestamp": _BASE_TIME + timedelta(seconds=offset_s),
        "bid": 100.0 + seq,
        "ask": 100.5 + seq,
        "last": 100.25 + seq,
        "volume": 1.0,
        "public_id": f"00000000-0000-7000-8000-{seq:012d}",
        "session_id": "sess-675",
        "sequence_id": seq,
    }


def _ticker_update(symbol: str, seq: int) -> TickerUpdate:
    """Build a synthetic :class:`TickerUpdate` with distinct prices per sequence."""
    return TickerUpdate(
        symbol=symbol,
        bid=100.0 + seq * 0.01,
        bid_qty=1.0,
        ask=100.5 + seq * 0.01,
        ask_qty=1.0,
        last=100.25 + seq * 0.01,
        volume=10.0 + seq,
        vwap=100.2 + seq * 0.01,
        low=99.0,
        high=102.0,
        change=0.25,
        change_pct=0.25,
        venue_timestamp=_BASE_TIME + timedelta(seconds=seq),
    )


class _DummyTickPublisher(MarketDataPublisherService[ExchangeClientBase]):
    """Minimal publisher subclass exposing the base tick pipeline for tests."""

    def _validate_symbols(self, symbols: list[str]) -> list[str]:
        """Accept all supplied symbols unchanged."""
        return list(symbols)

    def _get_exchange_name(self) -> ExchangeEnum:
        """Return ``ExchangeEnum.KRAKEN``."""
        return ExchangeEnum.KRAKEN

    def _get_data_exchange(self) -> ExchangeEnum:
        """Return ``ExchangeEnum.KRAKEN``."""
        return ExchangeEnum.KRAKEN

    async def _create_exchange_client(self) -> ExchangeClientBase:
        """Return a placeholder client stub."""
        return MagicMock(spec=ExchangeClientBase)


class _FakeSqlError(Exception):
    """Exception carrying a driver SQLSTATE for flush-error classification tests."""

    def __init__(self, message: str, sqlstate: str) -> None:
        """Initialize the fake SQL error with a structured SQLSTATE."""
        super().__init__(message)
        self.sqlstate = sqlstate


class _FakeSession:
    """Minimal async session stub supporting commit and rollback."""

    def __init__(self) -> None:
        """Initialize commit and rollback async mocks."""
        self.commit = AsyncMock()
        self.rollback = AsyncMock()


class _SingleSessionContext:
    """Async context manager yielding one fake session."""

    def __init__(self, session: _FakeSession) -> None:
        """Store the session yielded on entry."""
        self._session = session

    async def __aenter__(self) -> _FakeSession:
        """Return the held session."""
        return self._session

    async def __aexit__(self, *_exc: object) -> None:
        """Exit without suppressing exceptions."""
        return None


class _BurstExchangeClient:
    """Exchange client yielding a pre-built burst of ticker updates."""

    def __init__(self, updates: list[TickerUpdate]) -> None:
        """Store the updates to yield."""
        self._updates = updates

    async def subscribe_ticks(self, _symbols: list[str]) -> AsyncIterator[TickerUpdate]:
        """Yield each configured ticker update without blocking."""
        for update in self._updates:
            yield update


class TestTickWriterTelemetryUnit:
    """Unit tests covering every state transition and branch of TickWriterTelemetry."""

    def test_format_top_instruments_empty_and_ranked(self) -> None:
        """Format empty and populated instrument count maps deterministically.

        Given: An empty mapping and a mapping with tied and unequal counts,
        When: ``_format_top_instruments`` formats both,
        Then: Empty returns ``"none"`` and populated sorts by ``(-count, name)``.
        """
        assert _format_top_instruments({}, limit=5) == "none"
        formatted = _format_top_instruments({"ETH-USD": 3, "BTC-USD": 3, "SOL-USD": 5}, limit=2)
        assert formatted == "SOL-USD=5, BTC-USD=3"

    def test_degraded_code_is_not_an_unprotected_position_code(self) -> None:
        """Ensure tick persistence loss does not bypass quiet hours.

        Given: ``DEGRADED_TICK_PERSISTENCE_LOSS``,
        When: Checked against ``UNPROTECTED_POSITION_CODES``,
        Then: It is absent because quote loss does not leave a live position unguarded.
        """
        assert DEGRADED_TICK_PERSISTENCE_LOSS == "tick_persistence_loss"
        assert DEGRADED_TICK_PERSISTENCE_LOSS not in UNPROTECTED_POSITION_CODES

    def test_bounded_instrument_tracking_routes_overflow_to_other_bucket(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Bound memory when more distinct instruments are affected than the cap.

        Given: ``_MAX_TRACKED_INSTRUMENTS`` lowered to 2,
        When: Evictions occur across four distinct instruments with repeats,
        Then: The first two are tracked individually and overflow instruments
            aggregate into ``__other__``.
        """
        monkeypatch.setattr(tw_mod, "_MAX_TRACKED_INSTRUMENTS", 2)
        clock = _FakeClock()
        telemetry = TickWriterTelemetry(
            "kraken", capacity=4, clock=clock.now_mono, utc_now=clock.now_utc
        )
        for seq, sym in enumerate(("BTC-USD", "ETH-USD", "BTC-USD", "SOL-USD", "ADA-USD"), start=1):
            telemetry.record_eviction(_tick_row(seq, offset_s=seq), sym, queue_depth=4)
        snap = telemetry.snapshot(queue_depth=4, in_flight_rows=0)
        assert snap["evicted_rows_total"] == 5
        assert snap["affected_instrument_count"] == 3
        assert snap["top_affected_instruments"] == {
            "BTC-USD": 2,
            "__other__": 2,
            "ETH-USD": 1,
        }

    def test_delayed_high_water_backlog_distinguished_from_loss_and_recovers(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Distinguish high-water delay from permanent loss with bounded logging.

        Given: A queue of capacity 10 crossing the 80% high-water threshold,
        When: Enqueues hit depth 8..9 without eviction and later drain to depth 2,
        Then: State enters ``delayed`` with zero lost rows, logs at most once per
            30s window, and logs one ``INFO`` recovery summary upon draining.
        """
        clock = _FakeClock()
        telemetry = TickWriterTelemetry(
            "kraken", capacity=10, clock=clock.now_mono, utc_now=clock.now_utc
        )
        sink_id = logger.add(caplog.handler, format="{level}:{message}", level="INFO")
        try:
            for depth in range(1, 10):
                clock.advance(1.0)
                telemetry.record_enqueue(depth)
            clock.advance(31.0)
            telemetry.record_enqueue(10)
            assert telemetry.is_loss_active is False
            assert telemetry.degraded_reason() is None
            mid = telemetry.snapshot(queue_depth=10, in_flight_rows=0)
            assert mid["state"] == "delayed"
            assert mid["quote_history_complete"] is True
            assert mid["lost_rows_total"] == 0
            assert mid["peak_queue_depth"] == 10
            assert float(mid["queue_age_s"]) > 0.0

            telemetry.record_flush_success(3, 12.5, queue_depth=7, flush_error_count=0)
            assert telemetry.snapshot(queue_depth=7, in_flight_rows=0)["state"] == "delayed"

            telemetry.record_flush_success(5, 4.2, queue_depth=2, flush_error_count=0)
            recovered = telemetry.snapshot(queue_depth=2, in_flight_rows=0)
            assert recovered["state"] == "healthy"
            assert recovered["recovery_count"] == 1
            assert recovered["last_recovery_at"] is not None
            assert recovered["last_flush_latency_ms"] == 4.2
            assert recovered["max_flush_latency_ms"] == 12.5
        finally:
            logger.remove(sink_id)

        delay_logs = [
            rec for rec in caplog.records if "backlog delayed (no rows lost)" in rec.message
        ]
        recovery_logs = [
            rec for rec in caplog.records if "backlog recovered (no rows lost)" in rec.message
        ]
        assert len(delay_logs) == 2
        assert len(recovery_logs) == 1

    def test_eviction_episode_tracks_bounds_rate_limits_logs_and_recovers(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Track eviction bounds, rate-limit warnings, and emit recovery after loss.

        Given: Repeated queue-full evictions across advancing and out-of-order
            timestamps over more than 30 seconds,
        When: Subsequent flushes drain the queue below the low-water mark,
        Then: Eviction warnings are rate-limited, earliest/latest event bounds
            are exact, recovery logs once at WARNING, and ``quote_history_complete``
            remains ``False`` after recovery.
        """
        clock = _FakeClock()
        telemetry = TickWriterTelemetry(
            "kraken", capacity=4, clock=clock.now_mono, utc_now=clock.now_utc
        )
        sink_id = logger.add(caplog.handler, format="{level}:{message}", level="WARNING")
        try:
            telemetry.record_enqueue(1)
            telemetry.record_eviction(_tick_row(1, offset_s=20), "ETH-USD", queue_depth=4)
            clock.advance(5.0)
            telemetry.record_eviction(_tick_row(2, offset_s=5), "BTC-USD", queue_depth=4)
            clock.advance(31.0)
            telemetry.record_eviction(_tick_row(3, offset_s=45), "BTC-USD", queue_depth=4)
            telemetry.record_retry_delay(2, queue_depth=4)

            assert telemetry.is_loss_active is True
            reason = telemetry.degraded_reason()
            assert reason is not None
            assert "3 rows lost" in reason
            during = telemetry.snapshot(queue_depth=4, in_flight_rows=2)
            assert during["state"] == "loss"
            assert during["quote_history_complete"] is False
            assert during["gap_episodes"] == 1
            assert during["delayed_batches_total"] == 1
            assert (
                during["oldest_affected_event_at"]
                == (_BASE_TIME + timedelta(seconds=5)).isoformat()
            )
            assert (
                during["latest_affected_event_at"]
                == (_BASE_TIME + timedelta(seconds=45)).isoformat()
            )

            telemetry.record_flush_success(2, 8.0, queue_depth=2, flush_error_count=0)
            assert telemetry.snapshot(queue_depth=2, in_flight_rows=0)["state"] == "loss"

            telemetry.record_flush_success(1, 3.0, queue_depth=1, flush_error_count=1)
            assert telemetry.snapshot(queue_depth=1, in_flight_rows=0)["state"] == "loss"

            telemetry.record_flush_success(1, 2.5, queue_depth=0, flush_error_count=0)
            after = telemetry.snapshot(queue_depth=0, in_flight_rows=0)
            assert after["state"] == "healthy"
            assert after["quote_history_complete"] is False
            assert after["recovery_count"] == 1
            assert after["queue_age_s"] == 0.0
            assert telemetry.degraded_reason() is None
        finally:
            logger.remove(sink_id)

        evict_logs = [
            rec for rec in caplog.records if "permanent quote persistence loss" in rec.message
        ]
        recov_logs = [
            rec for rec in caplog.records if "recovered after quote persistence loss" in rec.message
        ]
        assert len(evict_logs) == 2
        assert len(recov_logs) == 1

    def test_empty_drop_guards_sync_bounds_and_untracked_eviction(self) -> None:
        """Handle empty batch guards, dynamic capacity sync, and direct queue puts.

        Given: A fresh telemetry instance with no prior ``record_enqueue`` calls,
        When: Empty flush/shutdown drops are passed, capacity is synced, and an
            eviction arrives without prior enqueue timestamps,
        Then: Empty guards are no-ops, bounds update cleanly, and eviction succeeds.
        """
        clock = _FakeClock()
        telemetry = TickWriterTelemetry(
            "kraken", capacity=20, clock=clock.now_mono, utc_now=clock.now_utc
        )
        telemetry.sync_bounds("kraken", 20)
        telemetry.sync_bounds("kraken", 8)
        assert telemetry.capacity == 8

        telemetry.record_flush_drop([], lambda pid: pid, sqlstate="23514", queue_depth=0)
        telemetry.record_shutdown_abandonment([], lambda pid: pid, "dead tick writer")
        assert telemetry.lost_rows_total == 0

        telemetry.record_eviction(_tick_row(1, offset_s=1), "BTC-USD", queue_depth=8)
        assert telemetry.lost_rows_total == 1
        snap = telemetry.snapshot(queue_depth=0, in_flight_rows=0)
        assert snap["queue_age_s"] == 0.0


class TestTickWriterPublisherIntegration:
    """Isolated publisher workload tests reproducing #675 bursts and failures."""

    @staticmethod
    def _build_gated_burst_publisher(
        symbols: list[str],
        *,
        queue_maxsize: int,
        batch_max_rows: int,
        updates: list[TickerUpdate],
    ) -> tuple[_DummyTickPublisher, asyncio.Event, list[TickUpsertRow]]:
        """Create a burst publisher with a gated DB writer for workload tests."""
        pub = _DummyTickPublisher(symbols=symbols)
        pub._tick_write_queue = asyncio.Queue(maxsize=queue_maxsize)
        pub._tick_batch_max_rows = batch_max_rows
        pub._batch_max_age_s = 0.01
        pub.running = True
        pub._publish_message = AsyncMock()
        pub._ensure_instrument = AsyncMock(side_effect=lambda sym: f"pid-{sym}")
        unblock_db = asyncio.Event()
        persisted: list[TickUpsertRow] = []
        session = _FakeSession()

        async def _gated_upsert(rows: list[TickUpsertRow], **_kwargs: object) -> int:
            await unblock_db.wait()
            persisted.extend(rows)
            return len(rows)

        pub.repository = SimpleNamespace(
            session=lambda: _SingleSessionContext(session),
            upsert_ticks=AsyncMock(side_effect=_gated_upsert),
        )
        pub._exchange_client = _BurstExchangeClient(updates)
        return pub, unblock_db, persisted

    @pytest.mark.asyncio
    async def test_isolated_burst_delayed_only_keeps_ingestion_responsive_and_loses_zero_rows(
        self,
    ) -> None:
        """Reproduce a delayed-only burst without eviction and verify full recovery.

        Given: A publisher with queue capacity 64 and a gated slow DB writer,
        When: A burst of 55 ticks arrives across three symbols,
        Then: Ingestion finishes immediately without blocking on DB, telemetry
            reports ``delayed`` with zero permanent loss, heartbeat stays
            ``HEALTHY``, and unblocking the writer drains all 55 rows cleanly.
        """
        symbols = ["BTC-USD", "ETH-USD", "SOL-USD"]
        updates = [_ticker_update(symbols[i % 3], i + 1) for i in range(55)]
        pub, unblock_db, persisted = self._build_gated_burst_publisher(
            symbols, queue_maxsize=64, batch_max_rows=20, updates=updates
        )
        writer_task = asyncio.create_task(pub._tick_writer_loop())
        pub._tick_writer_task = writer_task
        try:
            await asyncio.wait_for(pub._tick_loop(pub.symbols), timeout=1.0)
            assert pub._publish_message.await_count == 55
            snap = pub._tick_writer_snapshot()
            assert (snap["state"], snap["lost_rows_total"], snap["quote_history_complete"]) == (
                "delayed",
                0,
                True,
            )
            assert pub._candle_rows_lost == 0

            heartbeats: list[HeartbeatData] = []
            pub._publish_heartbeat = AsyncMock(side_effect=lambda _t, msg: heartbeats.append(msg))
            await pub._heartbeat_tick("feed.kraken")
            assert heartbeats[0].status == HealthStatusEnum.HEALTHY
            assert DEGRADED_CODE_META_KEY not in heartbeats[0].meta

            unblock_db.set()
            pub.running = False
            await asyncio.wait_for(pub._stop_tick_pipeline(), timeout=2.0)

            assert len(persisted) == 55
            final_snap = pub.get_status()["tick_writer"]
            assert final_snap["state"] == "healthy"
            assert final_snap["quote_history_complete"] is True
            assert final_snap["persisted_rows_total"] == 55
            assert final_snap["recovery_count"] == 1
            assert final_snap["last_flush_latency_ms"] is not None
            assert final_snap["max_flush_latency_ms"] is not None
        finally:
            unblock_db.set()
            pub.running = False
            if not writer_task.done():
                writer_task.cancel()
                await pub._await_shutdown_task(writer_task)

    @pytest.mark.asyncio
    async def test_isolated_burst_overflow_bounds_logs_signals_consumers_and_recovers(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Reproduce queue-full quote eviction under load with bounded logs and recovery.

        Given: A publisher with queue capacity 8 and a blocked tick writer,
        When: 120 ticks burst across four instruments,
        Then: All 120 ticks publish to ZMQ without blocking, queue evictions are
            logged with bounded volume, heartbeat escalates to ``WARNING`` with
            ``tick_persistence_loss`` while ``candle_rows_lost`` stays 0, and
            unblocking the writer recovers to ``HEALTHY`` while keeping
            ``quote_history_complete=False``.
        """
        symbols = ["BTC-USD", "ETH-USD", "SOL-USD", "ADA-USD"]
        updates = [_ticker_update(symbols[i % 4], i + 1) for i in range(120)]
        pub, unblock_db, _ = self._build_gated_burst_publisher(
            symbols, queue_maxsize=8, batch_max_rows=4, updates=updates
        )
        sink_id = logger.add(caplog.handler, format="{level}:{message}", level="WARNING")
        writer_task = asyncio.create_task(pub._tick_writer_loop())
        pub._tick_writer_task = writer_task
        try:
            await asyncio.wait_for(pub._tick_loop(pub.symbols), timeout=1.0)
            assert pub._publish_message.await_count == 120
            heartbeats: list[HeartbeatData] = []
            pub._publish_heartbeat = AsyncMock(side_effect=lambda _t, msg: heartbeats.append(msg))
            await pub._heartbeat_tick("feed.kraken")

            hb_loss = heartbeats[-1]
            assert hb_loss.status == HealthStatusEnum.WARNING
            assert hb_loss.meta[DEGRADED_CODE_META_KEY] == DEGRADED_TICK_PERSISTENCE_LOSS
            assert DEGRADED_REASON_META_KEY in hb_loss.meta
            assert hb_loss.meta["candle_rows_lost"] == 0
            tw_during = hb_loss.meta["tick_writer"]
            assert isinstance(tw_during, dict)
            assert (tw_during["state"], tw_during["quote_history_complete"]) == ("loss", False)
            assert int(tw_during["evicted_rows_total"]) >= 100
            assert int(tw_during["affected_instrument_count"]) == 4
            assert (
                pub.get_status()["tick_writer"]["lost_rows_total"] == tw_during["lost_rows_total"]
            )

            unblock_db.set()
            pub.running = False
            await asyncio.wait_for(pub._stop_tick_pipeline(), timeout=2.0)
            await pub._heartbeat_tick("feed.kraken")

            hb_after = heartbeats[-1]
            assert hb_after.status == HealthStatusEnum.HEALTHY
            assert DEGRADED_CODE_META_KEY not in hb_after.meta
            tw_after = hb_after.meta["tick_writer"]
            assert isinstance(tw_after, dict)
            assert (tw_after["state"], tw_after["quote_history_complete"]) == ("healthy", False)
            assert int(tw_after["recovery_count"]) == 1
            assert (
                int(tw_after["persisted_rows_total"]) + int(tw_after["evicted_rows_total"]) == 120
            )
        finally:
            logger.remove(sink_id)
            unblock_db.set()
            pub.running = False
            if not writer_task.done():
                writer_task.cancel()
                await pub._await_shutdown_task(writer_task)

        assert sum("permanent quote persistence loss" in r.message for r in caplog.records) == 1
        assert (
            sum("recovered after quote persistence loss" in r.message for r in caplog.records) == 1
        )

    @pytest.mark.asyncio
    async def test_disconnect_retry_delays_without_loss_and_resets_backoff(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Retry a disconnected tick batch without counting permanent loss.

        Given: A tick writer whose first flush fails with a disconnect error
            and whose second flush succeeds,
        When: ``_tick_writer_loop`` drains the queue,
        Then: ``delayed_batches_total`` increments, ``lost_rows_total`` stays 0,
            all rows persist, and reconnect backoff resets to the initial value.
        """
        pub = _DummyTickPublisher(symbols=["BTC-USD"])
        pub._tick_batch_max_rows = 2
        pub._batch_max_age_s = 0.01
        session = _FakeSession()
        attempts = 0
        persisted: list[TickUpsertRow] = []

        async def _flaky_upsert(rows: list[TickUpsertRow], **_kwargs: object) -> int:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise _FakeSqlError("connection closed", "08006")
            persisted.extend(rows)
            return len(rows)

        pub.repository = SimpleNamespace(
            session=lambda: _SingleSessionContext(session),
            upsert_ticks=AsyncMock(side_effect=_flaky_upsert),
        )
        monkeypatch.setattr(
            pub_base, "_is_disconnect_error", lambda exc: isinstance(exc, _FakeSqlError)
        )
        monkeypatch.setattr(pub_base.asyncio, "sleep", AsyncMock())

        pub._enqueue_tick_write(_tick_row(1), "BTC-USD", "kraken")
        pub._enqueue_tick_write(_tick_row(2), "BTC-USD", "kraken")
        pub.running = False
        await asyncio.wait_for(pub._tick_writer_loop(), timeout=2.0)

        assert len(persisted) == 2
        assert pub._tick_writer_backoff_s == pub_base._WRITER_RECONNECT_INITIAL_BACKOFF_S
        snap = pub._tick_writer_snapshot()
        assert snap["delayed_batches_total"] == 1
        assert snap["lost_rows_total"] == 0
        assert snap["quote_history_complete"] is True
        assert snap["recovery_count"] == 1

    @pytest.mark.asyncio
    async def test_non_retryable_flush_error_records_permanent_loss_and_balances_queue(
        self,
    ) -> None:
        """Record permanent flush loss on non-disconnect errors without deadlock.

        Given: A non-disconnect DB error (SQLSTATE 23514) during tick flush,
        When: The writer processes a 2-row batch,
        Then: Both rows are counted under ``flush_dropped_rows_total``,
            ``quote_history_complete`` flips ``False``, and ``queue.join()``
            completes cleanly.
        """
        pub = _DummyTickPublisher(symbols=["BTC-USD"])
        pub._tick_batch_max_rows = 2
        pub._batch_max_age_s = 0.01
        session = _FakeSession()
        pub.repository = SimpleNamespace(
            session=lambda: _SingleSessionContext(session),
            upsert_ticks=AsyncMock(side_effect=_FakeSqlError("check failed", "23514")),
        )
        pub._enqueue_tick_write(_tick_row(1, offset_s=10), "BTC-USD", "kraken")
        pub._enqueue_tick_write(_tick_row(2, offset_s=20), "BTC-USD", "kraken")
        pub.running = False

        await asyncio.wait_for(pub._tick_writer_loop(), timeout=2.0)
        await asyncio.wait_for(pub._tick_write_queue.join(), timeout=0.5)

        snap = pub._tick_writer_snapshot()
        assert snap["flush_dropped_rows_total"] == 2
        assert snap["lost_rows_total"] == 2
        assert snap["quote_history_complete"] is False
        assert snap["top_affected_instruments"] == {"BTC-USD": 2}

    @pytest.mark.asyncio
    async def test_dead_tick_writer_shutdown_does_not_deadlock_and_counts_abandoned_rows(
        self,
    ) -> None:
        """Ensure shutdown never deadlocks behind a dead or crashing tick writer.

        Given: Queued rows when the tick writer is already finished OR exits
            before ``queue.join()`` resolves,
        When: ``_stop_tick_pipeline`` runs,
        Then: Shutdown returns promptly and counts abandoned rows under
            ``shutdown_dropped_rows_total``.
        """
        pub_dead = _DummyTickPublisher(symbols=["BTC-USD"])
        pub_dead._enqueue_tick_write(_tick_row(1, offset_s=1), "BTC-USD", "kraken")
        pub_dead._enqueue_tick_write(_tick_row(2, offset_s=2), "BTC-USD", "kraken")
        pub_dead._tick_writer_task = None
        await asyncio.wait_for(pub_dead._stop_tick_pipeline(), timeout=1.0)
        assert pub_dead._tick_write_queue.empty()
        assert pub_dead._tick_writer_snapshot()["shutdown_dropped_rows_total"] == 2

        pub_empty = _DummyTickPublisher(symbols=["BTC-USD"])
        pub_empty._tick_writer_task = None
        await asyncio.wait_for(pub_empty._stop_tick_pipeline(), timeout=1.0)
        assert pub_empty._tick_writer_snapshot()["shutdown_dropped_rows_total"] == 0

        pub_exit = _DummyTickPublisher(symbols=["BTC-USD"])
        pub_exit._enqueue_tick_write(_tick_row(3, offset_s=3), "BTC-USD", "kraken")

        async def _exit_early() -> None:
            await asyncio.sleep(0.01)

        pub_exit._tick_writer_task = asyncio.create_task(_exit_early())
        await asyncio.wait_for(pub_exit._stop_tick_pipeline(), timeout=1.0)
        assert pub_exit._tick_write_queue.empty()
        assert pub_exit._tick_writer_snapshot()["shutdown_dropped_rows_total"] == 1

    def test_enqueue_standalone_helper_elapsed_window_and_silent_mode(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Verify standalone drop helper logs elapsed window and honours ``emit_log=False``.

        Given: A full 1-slot queue and an expired prior drop timestamp,
        When: ``_enqueue_or_drop_oldest_tick_write`` runs with ``emit_log=True``
            and with ``emit_log=False``,
        Then: The elapsed warning logs once and ``emit_log=False`` emits no log
            while returning the evicted row.
        """
        queue: asyncio.Queue[TickUpsertRow] = asyncio.Queue(maxsize=1)
        queue.put_nowait(_tick_row(1))
        _tick_writer_drop_counters.clear()
        _tick_writer_drop_counters["kraken"] = [2.0, 1.0]
        sink_id = logger.add(caplog.handler, format="{message}", level="WARNING")
        try:
            evicted_logged = _enqueue_or_drop_oldest_tick_write(queue, _tick_row(2), "kraken")
            evicted_silent = _enqueue_or_drop_oldest_tick_write(
                queue, _tick_row(3), "kraken", emit_log=False
            )
        finally:
            logger.remove(sink_id)
            _tick_writer_drop_counters.clear()

        assert evicted_logged is not None and evicted_logged["sequence_id"] == 1
        assert evicted_silent is not None and evicted_silent["sequence_id"] == 2
        warnings = [rec for rec in caplog.records if "tick-writer queue full" in rec.message]
        assert len(warnings) == 1
        assert "dropped 3 rows" in warnings[0].message

    @pytest.mark.asyncio
    async def test_system_message_router_forwards_tick_writer_and_alert_rule_tracks_episode(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify consumers receive ``tick_writer`` metadata and alert episodes open/close.

        Given: Feed heartbeats with and without ``meta.tick_writer`` plus a
            ``CriticalSystemErrorRule`` subscribed to heartbeats,
        When: Three ``WARNING`` loss heartbeats are followed by three ``HEALTHY``
            recovery heartbeats,
        Then: ``SystemMessageRouter`` caches ``tick_writer`` when present and
            ``CriticalSystemErrorRule`` triggers once on loss and closes the
            episode after three healthy beats.
        """
        strategy = SimpleNamespace(
            name="quote-consumer",
            _health_monitor=SimpleNamespace(
                feed_heartbeat_topics={"system.heartbeats.feed.kraken": "kraken"}
            ),
            _feed_heartbeats={},
        )
        router = SystemMessageRouter(strategy)

        plain_hb = HeartbeatData(
            public_id="00000000-0000-7000-8000-000000000001",
            timestamp=_BASE_TIME,
            session_id="sess-675",
            sequence_id=1,
            component="feed.kraken",
            sequence=1,
            status=HealthStatusEnum.HEALTHY,
            lag_ms=5,
            meta={"symbol_count": 2},
        )
        router.handle_system_heartbeat("system.heartbeats.feed.kraken", plain_hb.to_json())
        assert "tick_writer" not in strategy._feed_heartbeats["kraken"]

        rule = CriticalSystemErrorRule()
        fake_repo = MagicMock()
        fake_repo.list_users_with_permission = AsyncMock(return_value=["admin-1"])
        monkeypatch.setattr(
            "snapper.application.notify.rules.critical_system_error.check_dedup_since",
            AsyncMock(return_value=False),
        )
        degraded_meta = {
            "symbol_count": 2,
            DEGRADED_CODE_META_KEY: DEGRADED_TICK_PERSISTENCE_LOSS,
            DEGRADED_REASON_META_KEY: "tick persistence loss: 5 rows lost",
            "tick_writer": {
                "state": "loss",
                "quote_history_complete": False,
                "lost_rows_total": 5,
            },
        }
        triggered: list[object] = []
        for idx in range(3):
            ts = _BASE_TIME + timedelta(seconds=10 * idx)
            hb = HeartbeatData(
                public_id=f"00000000-0000-7000-8000-00000000001{idx}",
                timestamp=ts,
                session_id="sess-675",
                sequence_id=idx + 2,
                component="feed.kraken",
                sequence=idx + 2,
                status=HealthStatusEnum.WARNING,
                lag_ms=5,
                meta=degraded_meta,
            )
            router.handle_system_heartbeat("system.heartbeats.feed.kraken", hb.to_json())
            rows = await rule.evaluate(
                "system.heartbeats.feed.kraken",
                hb.to_json().encode("utf-8"),
                fake_repo,
                ts,
            )
            triggered.extend(rows)

        assert strategy._feed_heartbeats["kraken"]["tick_writer"]["quote_history_complete"] is False
        assert len(triggered) == 1
        episode_key = ("feed", "kraken", DEGRADED_TICK_PERSISTENCE_LOSS)
        assert not rule._episode_closed(episode_key)

        for idx in range(3):
            ts = _BASE_TIME + timedelta(seconds=60 + 10 * idx)
            hb_ok = HeartbeatData(
                public_id=f"00000000-0000-7000-8000-00000000002{idx}",
                timestamp=ts,
                session_id="sess-675",
                sequence_id=idx + 10,
                component="feed.kraken",
                sequence=idx + 10,
                status=HealthStatusEnum.HEALTHY,
                lag_ms=5,
                meta={
                    "symbol_count": 2,
                    "tick_writer": {
                        "state": "healthy",
                        "quote_history_complete": False,
                        "lost_rows_total": 5,
                    },
                },
            )
            await rule.evaluate(
                "system.heartbeats.feed.kraken",
                hb_ok.to_json().encode("utf-8"),
                fake_repo,
                ts,
            )

        assert rule._episode_closed(episode_key)
