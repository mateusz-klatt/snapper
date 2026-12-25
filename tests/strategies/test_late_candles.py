"""Tests for the live-mode late-candle entry guard and alert reporting."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.notify.rules.critical_system_error import CriticalSystemErrorRule
from snapper.application.services.signals.service import signal_service
from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_EXIT_UNSETTLED
from snapper.core.degraded_codes import DEGRADED_LATE_CANDLE_ENTRY_SKIPPED
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.types import ExchangeEnum
from snapper.core.types import FrameOrigin
from snapper.core.types import HealthStatusEnum
from snapper.core.types import OrderExchange
from snapper.core.types import PairedExecutionPolicyEnum
from snapper.core.types import TradeSideEnum
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.schemas.data import HeartbeatData
from snapper.strategies import base as base_module
from snapper.strategies import late_candles
from snapper.strategies.base import BaseStrategy
from snapper.strategies.heartbeat_consult_live import ENTRY_BAR_MAX_AGE
from snapper.strategies.heartbeat_consult_live import HeartbeatConsultLive
from snapper.strategies.late_candles import DEFAULT_LIVE_ENTRY_CANDLE_MAX_AGE
from snapper.strategies.late_candles import LATE_ENTRY_REPORT_SECONDS
from snapper.strategies.late_candles import LateCandleEntryGuard
from snapper.strategies.late_candles import candle_close_age
from snapper.strategies.late_candles import resolve_live_entry_candle_max_age
from snapper.strategies.models import StrategyConfig
from snapper.strategies.models import StrategySignal
from snapper.strategies.models import StrategySignalResult


class _ScriptedLiveStrategy(BaseStrategy):
    """Test strategy returning scripted signals and optional target re-assertion."""

    PAIRED_EXECUTION_POLICY = PairedExecutionPolicyEnum.SIMULTANEOUS

    def __init__(
        self,
        config: StrategyConfig,
        results: list[StrategySignalResult],
        *,
        reassert: bool = False,
        own_degraded: tuple[str, str] | None = None,
    ) -> None:
        """Bind scripted callback results and optional health flags."""
        super().__init__(config)
        self._results = list(results)
        self._reassert = reassert
        self._own_degraded = own_degraded

    def reasserts_targets(self) -> bool:
        """Return whether bar-driven target re-assertion is enabled."""
        return self._reassert

    @property
    def degraded_reason(self) -> str | None:
        """Return an optional higher-priority strategy degradation reason."""
        return self._own_degraded[1] if self._own_degraded is not None else None

    @property
    def degraded_code(self) -> str | None:
        """Return an optional higher-priority strategy degradation code."""
        return self._own_degraded[0] if self._own_degraded is not None else None

    async def on_candle(self, instrument: str, candle: CandleData) -> StrategySignalResult:
        """Pop the next scripted signal result."""
        del instrument, candle
        return self._results.pop(0) if self._results else None

    async def reset(self) -> None:
        """Clear scripted results on reset."""
        self._results.clear()


def _config(
    *,
    exchange: OrderExchange = ExchangeEnum.KRAKEN,
    inputs: list[str] | None = None,
    outputs: list[str] | None = None,
    params: dict[str, object] | None = None,
) -> StrategyConfig:
    """Build a strategy config for live or paper late-candle tests."""
    return StrategyConfig(
        name="late_guard_test",
        strategy_class="_ScriptedLiveStrategy",
        inputs=inputs or ["market.kraken.BTC-USD.candles.1m"],
        outputs=outputs or ["BTC-USD"],
        exchange=exchange,
        max_order_base_qty=1.0,
        order_base_qty=0.1,
        params=params or {},
    )


def _candle(
    open_at: datetime,
    *,
    instrument: str = "BTC-USD",
    timeframe: str = "1m",
    origin: FrameOrigin = "live",
    seq: int = 1,
) -> CandleData:
    """Build a completed candle frame at ``open_at``."""
    ts = open_at if open_at.utcoffset() is not None else datetime(2026, 12, 25, tzinfo=UTC)
    return CandleData(
        public_id=f"c-{seq}",
        timestamp=ts,
        session_id="feed-s1",
        sequence_id=seq,
        instrument=instrument,
        exchange=ExchangeEnum.KRAKEN,
        timeframe=timeframe,
        open_at=open_at,
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.0,
        volume=1.0,
        origin=origin,
    )


def _entry(instrument: str = "BTC-USD", side: TradeSideEnum = TradeSideEnum.BUY) -> StrategySignal:
    """Build a non-flat opening target signal."""
    return StrategySignal(
        instrument=instrument,
        side=side,
        strength=0.5,
        reason="open target",
        price=100.0,
    )


def _flat(instrument: str = "BTC-USD") -> StrategySignal:
    """Build a flat closing target signal."""
    return StrategySignal(
        instrument=instrument,
        side=TradeSideEnum.BUY,
        strength=0.0,
        reason="close target",
        price=100.0,
    )


@pytest.fixture(autouse=True)
def _stub_signal_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stub signal persistence so live emits succeed synchronously in unit tests."""

    async def _store(*_args: object, public_id: str, **_kwargs: object) -> str:
        return public_id

    monkeypatch.setattr(signal_service, "store_signal", _store)


class TestConfigAndAgeHelpers:
    """Parameter parsing and candle window-close age helpers."""

    def test_resolve_max_age_defaults_and_custom_values(self) -> None:
        """Default and configured positive numbers resolve to timedeltas.

        Given: None, empty params, or a positive int/float override,
        When: resolve_live_entry_candle_max_age is called,
        Then: The matching timedelta is returned.
        """
        assert resolve_live_entry_candle_max_age(None) == DEFAULT_LIVE_ENTRY_CANDLE_MAX_AGE
        assert resolve_live_entry_candle_max_age({}) == timedelta(minutes=5)
        assert resolve_live_entry_candle_max_age(
            {"max_live_entry_candle_age_seconds": 180}
        ) == timedelta(seconds=180)
        assert resolve_live_entry_candle_max_age(
            {"max_live_entry_candle_age_seconds": 45.5}
        ) == timedelta(seconds=45.5)

    @pytest.mark.parametrize("bad_value", [True, False, 0, -10, float("nan"), float("inf"), "180"])
    def test_resolve_max_age_rejects_invalid_values(self, bad_value: object) -> None:
        """Invalid max-age overrides fail closed with ValueError.

        Given: A non-numeric, boolean, non-positive, or non-finite parameter value,
        When: A strategy or resolver parses the parameter,
        Then: ValueError is raised.
        """
        with pytest.raises(
            ValueError, match="max_live_entry_candle_age_seconds must be a positive finite number"
        ):
            _ScriptedLiveStrategy(
                _config(params={"max_live_entry_candle_age_seconds": bad_value}), []
            )

    def test_candle_close_age_handles_supported_unknown_and_naive_bars(self) -> None:
        """Close age measures time past open_at + timeframe width and ignores invalid bars.

        Given: A valid 5m UTC bar, an unknown timeframe bar, and a naive open_at bar,
        When: candle_close_age is evaluated at a known UTC instant,
        Then: The valid bar returns exact elapsed age and invalid bars return None.
        """
        now = datetime(2026, 12, 25, 12, 10, 0, tzinfo=UTC)
        valid = _candle(datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC), timeframe="5m")
        assert candle_close_age(valid, now) == timedelta(minutes=5)

        unknown_tf = _candle(datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC), timeframe="2m")
        assert candle_close_age(unknown_tf, now) is None

        naive_bar = valid.model_copy(update={"open_at": datetime(2026, 12, 25, 12, 0, 0)})
        assert candle_close_age(naive_bar, now) is None


class TestLiveLateCandleGuard:
    """Live entries are skipped on late candles while exits, paper, and replay proceed."""

    @pytest.mark.asyncio
    async def test_live_entry_skipped_on_late_candle_with_log_and_no_standing_target(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A live non-flat entry on a late candle is suppressed and logged.

        Given: A live Kraken strategy receiving a 1m candle that closed 361 s ago,
        When: _handle_candle_data runs on_candle returning a BUY entry,
        Then: The returned signal list is empty, _target stays empty, a warning is logged,
            and the guard exposes an active degradation reason.
        """
        now = datetime.now(UTC)
        late_open = now - timedelta(minutes=7, seconds=1)
        strategy = _ScriptedLiveStrategy(_config(), [_entry()])

        signals = await strategy._handle_candle_data("BTC-USD", _candle(late_open).to_json())

        assert signals == []
        assert strategy._target == {}
        assert "skipped live entry for BTC-USD on BTC-USD 1m bar" in caplog.text
        assert strategy._late_candles.active_reason is not None

    @pytest.mark.asyncio
    async def test_live_flat_close_always_goes_through_on_late_candle(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A live flat exit on a late candle passes through without warning or alert.

        Given: A live Kraken strategy receiving a 1m candle that closed 10 minutes ago,
        When: _handle_candle_data runs on_candle returning a flat (strength=0.0) close,
        Then: The flat signal is returned unchanged and no late-entry degradation is recorded.
        """
        now = datetime.now(UTC)
        late_open = now - timedelta(minutes=11)
        strategy = _ScriptedLiveStrategy(_config(), [_flat()])

        signals = await strategy._handle_candle_data("BTC-USD", _candle(late_open).to_json())

        assert len(signals) == 1
        assert signals[0].strength == 0.0
        assert strategy._late_candles.active_reason is None
        assert "skipped live entry" not in caplog.text

    @pytest.mark.asyncio
    async def test_mixed_group_keeps_flat_close_and_drops_new_entry_on_late_candle(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """In a multi-leg group on a late live candle, flat closes emit while entries drop.

        Given: A two-instrument live strategy returning [flat BTC-USD, buy ETH-USD] on a late bar,
        When: _handle_candle_data filters the normalized group,
        Then: Only the flat BTC-USD close remains and the skipped ETH-USD entry is recorded.
        """
        monkeypatch.setattr(base_module._bootstrap_settings, "paired_execution_guard_enabled", True)
        now = datetime.now(UTC)
        late_open = now - timedelta(minutes=8)
        cfg = _config(outputs=["BTC-USD", "ETH-USD"])
        strategy = _ScriptedLiveStrategy(cfg, [[_flat("BTC-USD"), _entry("ETH-USD")]])

        signals = await strategy._handle_candle_data("BTC-USD", _candle(late_open).to_json())

        assert [s.instrument for s in signals] == ["BTC-USD"]
        assert signals[0].strength == 0.0
        reason = strategy._late_candles.active_reason
        assert reason is not None
        assert "for ETH-USD" in reason

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("exchange", "inputs", "origin"),
        [
            (ExchangeEnum.PAPER, ["market.kraken.BTC-USD.candles.1m"], "live"),
            (ExchangeEnum.PAPER, ["market.paper.kraken.BTC-USD.candles.1m"], "live"),
            (ExchangeEnum.KRAKEN, ["market.kraken.BTC-USD.candles.1m"], "replay"),
        ],
    )
    async def test_paper_and_replay_modes_never_skip_late_candles(
        self,
        exchange: OrderExchange,
        inputs: list[str],
        origin: FrameOrigin,
    ) -> None:
        """Paper strategies, paper inputs, and replay candles remain completely unguarded.

        Given: A paper exchange, paper input topic, or replay-origin candle dated days ago,
        When: _handle_candle_data processes an opening BUY signal,
        Then: The entry signal passes through untouched with no degradation.
        """
        old_open = datetime.now(UTC) - timedelta(days=3)
        strategy = _ScriptedLiveStrategy(_config(exchange=exchange, inputs=inputs), [_entry()])
        bar = _candle(old_open, origin=origin)

        signals = await strategy._handle_candle_data("BTC-USD", bar.to_json())

        assert len(signals) == 1
        assert signals[0].strength == pytest.approx(0.5)
        assert strategy._late_candles.active_reason is None

    @pytest.mark.asyncio
    async def test_on_time_live_candle_and_unknown_timeframe_admit_entries(self) -> None:
        """Live candles within max_age (or unrecognized timeframe width) admit entries.

        Given: A live strategy receiving a fresh 1m candle (30 s after close) and an unknown-tf bar,
        When: _handle_candle_data runs,
        Then: Both opening signals pass through with no degradation.
        """
        now = datetime.now(UTC)
        fresh_open = now - timedelta(seconds=90)
        strategy = _ScriptedLiveStrategy(_config(), [_entry(), _entry()])

        fresh_signals = await strategy._handle_candle_data(
            "BTC-USD", _candle(fresh_open, seq=1).to_json()
        )
        unknown_tf_signals = await strategy._handle_candle_data(
            "BTC-USD",
            _candle(now - timedelta(hours=2), timeframe="2m", seq=2).to_json(),
        )

        assert len(fresh_signals) == 1
        assert len(unknown_tf_signals) == 1
        assert strategy._late_candles.active_reason is None

    @pytest.mark.asyncio
    async def test_reassertion_skips_standing_entry_on_late_bar_but_emits_standing_flat_exit(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Standing non-flat re-assertions skip on late live bars while flat exits still re-assert.

        Given: A live re-asserting strategy that first establishes a BUY on a fresh bar and later a flat exit,
        When: Subsequent idle late bars arrive,
        Then: The idle late bar does NOT re-assert the BUY (recording a skip), whereas the standing
            flat exit DOES re-assert on an idle late bar.
        """
        published: list[StrategySignal] = []
        strategy = _ScriptedLiveStrategy(
            _config(),
            [_entry(), None, _flat(), None],
            reassert=True,
        )
        monkeypatch.setattr(
            strategy,
            "emit_signal",
            AsyncMock(side_effect=lambda sig, **_kw: published.append(sig)),
        )
        now = datetime.now(UTC)

        first = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(seconds=80), seq=1).to_json()
        )
        await strategy._emit_signal_group(first)
        assert len(published) == 1

        second = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(minutes=8), seq=2).to_json()
        )
        await strategy._emit_signal_group(second)
        assert len(published) == 1
        assert strategy._late_candles.active_reason is not None

        strategy._late_candles.clear()
        third = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(minutes=7), seq=3).to_json()
        )
        await strategy._emit_signal_group(third)
        assert len(published) == 2
        assert published[-1].strength == 0.0

        fourth = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(minutes=9), seq=4).to_json()
        )
        await strategy._emit_signal_group(fourth)
        assert len(published) == 3
        assert published[-1].strength == 0.0
        assert strategy._late_candles.active_reason is None


class TestHeartbeatAndAlertPipeline:
    """Skipped live entries surface through strategy heartbeats into CriticalSystemErrorRule."""

    @pytest.mark.asyncio
    async def test_skipped_entry_pages_critical_system_error_and_clears_after_four_heartbeats(
        self,
    ) -> None:
        """Four published WARNING beats trigger the system alert and then restore HEALTHY.

        Given: A live strategy that skipped an entry on a late candle,
        When: StrategyHealthMonitor publishes 4 heartbeats into CriticalSystemErrorRule,
        Then: Beat 3 emits an AlertEventInsertRow with code late_candle_entry_skipped and the
            skip reason in the label, and beat 5 returns to HEALTHY.
        """
        sent_frames: list[tuple[str, HeartbeatData]] = []

        async def _send(topic: str, message: HeartbeatData) -> None:
            sent_frames.append((topic, message))

        strategy = _ScriptedLiveStrategy(_config(), [_entry()])
        strategy.msg_publisher = MagicMock(send=_send, tracker=SequenceTracker())
        now = datetime.now(UTC)
        late_open = now - timedelta(minutes=8)

        assert await strategy._handle_candle_data("BTC-USD", _candle(late_open).to_json()) == []

        hb_topic = "system.heartbeats.strategy.late_guard_test"
        rule = CriticalSystemErrorRule()
        repo = AsyncMock()
        repo.list_users_with_permission = AsyncMock(return_value=["user-admin-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])

        alerts_by_beat: list[int] = []
        for step in range(4):
            strategy.last_data_timestamp = now.timestamp()
            await strategy._health_monitor._publish_heartbeat(hb_topic, 0)
            _, frame = sent_frames[-1]
            assert frame.status == HealthStatusEnum.WARNING
            assert frame.meta is not None
            assert frame.meta[DEGRADED_CODE_META_KEY] == DEGRADED_LATE_CANDLE_ENTRY_SKIPPED
            rows = await rule.evaluate(
                hb_topic,
                frame.publish_to(hb_topic),
                repo,
                now + timedelta(seconds=step * 2),
            )
            alerts_by_beat.append(len(rows))
            if rows:
                payload = rows[0]["payload"]
                assert payload is not None
                assert payload["degraded_code"] == DEGRADED_LATE_CANDLE_ENTRY_SKIPPED
                assert "late_candle_entry_skipped: skipped live entry" in rows[0]["body"]

        assert alerts_by_beat == [0, 0, 1, 0]

        await strategy._health_monitor._publish_heartbeat(hb_topic, 0)
        _, recovered_frame = sent_frames[-1]
        assert recovered_frame.status == HealthStatusEnum.HEALTHY
        assert recovered_frame.meta is not None
        assert DEGRADED_CODE_META_KEY not in recovered_frame.meta

    def test_monotonic_expiry_and_priority_ordering_and_reset(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Guard expires after LATE_ENTRY_REPORT_SECONDS, respects own-problem priority, and resets.

        Given: A strategy with both an own unprotected-position code and a skipped late entry,
        When: Heartbeats are built before and after monotonic expiry and reset_observations,
        Then: The own code stays primary while both reasons join, mark_reported on an empty
            guard is a no-op, and expiry clears the degradation without heartbeats.
        """
        clock = 10_000.0
        monkeypatch.setattr(late_candles, "time", MagicMock(monotonic=lambda: clock))

        guard = LateCandleEntryGuard("solo", timedelta(minutes=5))
        guard.mark_reported()
        assert guard.active_reason is None

        bar = _candle(datetime(2026, 12, 25, 12, 0, tzinfo=UTC))
        guard.record_skip(bar, timedelta(minutes=6))
        assert guard.active_reason is not None
        clock += LATE_ENTRY_REPORT_SECONDS
        assert guard.active_reason is None

        strategy = _ScriptedLiveStrategy(
            _config(),
            [],
            own_degraded=(DEGRADED_EXIT_UNSETTLED, "exit still open"),
        )
        strategy._late_candles.record_skip(bar, timedelta(minutes=6), instruments=("BTC-USD",))
        hb = strategy._health_monitor.build_heartbeat_envelope(
            0, "system.heartbeats.strategy.late_guard_test"
        )
        assert hb.status == HealthStatusEnum.WARNING
        assert hb.meta is not None
        assert hb.meta[DEGRADED_CODE_META_KEY] == DEGRADED_EXIT_UNSETTLED
        assert "exit still open" in str(hb.meta[DEGRADED_REASON_META_KEY])
        assert "skipped live entry for BTC-USD" in str(hb.meta[DEGRADED_REASON_META_KEY])

        strategy._health_monitor.reset_observations()
        assert strategy._late_candles.active_reason is None

    def test_heartbeat_consult_live_records_late_candle_degradation(self) -> None:
        """HeartbeatConsultLive._is_late also records DEGRADED_LATE_CANDLE_ENTRY_SKIPPED.

        Given: A HeartbeatConsultLive instance and a candle older than ENTRY_BAR_MAX_AGE,
        When: _is_late evaluates the candle,
        Then: It returns True and the strategy's next heartbeat reports late_candle_entry_skipped,
            while an on-time candle returns False with a HEALTHY heartbeat.
        """
        cfg = StrategyConfig(
            name="hb_live_late_test",
            strategy_class="HeartbeatConsultLive",
            inputs=["market.kraken.BTC-EUR.candles.1h"],
            outputs=["BTC-EUR"],
            exchange=ExchangeEnum.KRAKEN,
            wallet_public_id="01950000-0000-7000-8000-000000000001",
            operator_public_id="01950000-0000-7000-8000-000000000002",
            max_order_base_qty=0.001,
            order_base_qty=0.0004,
            params={
                "ai_review_user_public_id": "01950000-0000-7000-8000-000000000003",
                "ai_review_strategy_public_id": "01950000-0000-7000-8000-000000000004",
                "ai_review_deadline_seconds": 30,
            },
        )
        strategy = HeartbeatConsultLive(cfg)
        now = datetime.now(UTC)

        fresh_bar = _candle(
            now - timedelta(hours=1, seconds=30), instrument="BTC-EUR", timeframe="1h"
        )
        assert strategy._is_late(fresh_bar) is False
        assert (
            strategy._health_monitor.build_heartbeat_envelope(
                0, "system.heartbeats.strategy.hb_live_late_test"
            ).status
            == HealthStatusEnum.HEALTHY
        )

        late_bar = _candle(
            now - timedelta(hours=1) - ENTRY_BAR_MAX_AGE - timedelta(seconds=15),
            instrument="BTC-EUR",
            timeframe="1h",
        )
        assert strategy._is_late(late_bar) is True
        hb = strategy._health_monitor.build_heartbeat_envelope(
            0, "system.heartbeats.strategy.hb_live_late_test"
        )
        assert hb.status == HealthStatusEnum.WARNING
        assert hb.meta is not None
        assert hb.meta[DEGRADED_CODE_META_KEY] == DEGRADED_LATE_CANDLE_ENTRY_SKIPPED
