"""Tests for the live-mode late-candle entry guard and direct alert rule."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.notify.rules import late_candle_entry_skipped as rule_module
from snapper.application.notify.rules.late_candle_entry_skipped import (
    LATE_CANDLE_ENTRY_SKIPPED_TOPIC,
)
from snapper.application.notify.rules.late_candle_entry_skipped import LateCandleEntrySkippedPage
from snapper.application.notify.rules.late_candle_entry_skipped import LateCandleEntrySkippedRule
from snapper.application.services.signals.service import signal_service
from snapper.core.types import ExchangeEnum
from snapper.core.types import FrameOrigin
from snapper.core.types import OrderExchange
from snapper.core.types import PairedExecutionPolicyEnum
from snapper.core.types import TradeSideEnum
from snapper.data.repository import Repository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import CandleData
from snapper.strategies import base as base_module
from snapper.strategies.base import BaseStrategy
from snapper.strategies.heartbeat_consult_live import ENTRY_BAR_MAX_AGE
from snapper.strategies.heartbeat_consult_live import HeartbeatConsultLive
from snapper.strategies.heartbeat_consult_live import WalletInventory
from snapper.strategies.late_candles import DEFAULT_LIVE_ENTRY_CANDLE_MAX_AGE
from snapper.strategies.late_candles import LateCandleContext
from snapper.strategies.late_candles import LateCandleEntryGuard
from snapper.strategies.late_candles import candle_close_age
from snapper.strategies.late_candles import format_late_entry_reason
from snapper.strategies.late_candles import resolve_live_entry_candle_max_age
from snapper.strategies.late_candles import signed_signal_target
from snapper.strategies.models import StrategyConfig
from snapper.strategies.models import StrategySignal
from snapper.strategies.models import StrategySignalResult


class _ScriptedLiveStrategy(BaseStrategy):
    """Test strategy returning scripted signals with optional callback delay."""

    PAIRED_EXECUTION_POLICY = PairedExecutionPolicyEnum.SIMULTANEOUS

    def __init__(
        self,
        config: StrategyConfig,
        results: list[StrategySignalResult],
        *,
        reassert: bool = False,
        on_candle_hook: MagicMock | None = None,
    ) -> None:
        """Bind scripted callback results and optional re-assertion flag."""
        super().__init__(config)
        self._results = list(results)
        self._reassert = reassert
        self._on_candle_hook = on_candle_hook

    def reasserts_targets(self) -> bool:
        """Return whether bar-driven target re-assertion is enabled."""
        return self._reassert

    async def on_candle(self, instrument: str, candle: CandleData) -> StrategySignalResult:
        """Run optional hook and pop the next scripted signal result."""
        del instrument, candle
        if self._on_candle_hook is not None:
            self._on_candle_hook()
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
    wallet_public_id: str = "",
) -> StrategyConfig:
    """Build a strategy config for live or paper late-candle tests."""
    return StrategyConfig(
        name="late_guard_test",
        strategy_class="_ScriptedLiveStrategy",
        inputs=inputs or ["market.kraken.BTC-USD.candles.1m"],
        outputs=outputs or ["BTC-USD"],
        exchange=exchange,
        wallet_public_id=wallet_public_id,
        max_order_base_qty=5.0,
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


def _signal(
    instrument: str = "BTC-USD",
    side: TradeSideEnum = TradeSideEnum.BUY,
    strength: float = 0.5,
) -> StrategySignal:
    """Build a target signal with custom side and strength."""
    return StrategySignal(
        instrument=instrument,
        side=side,
        strength=strength,
        reason="target",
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


def _attach_bus_capture(
    strategy: BaseStrategy,
) -> list[tuple[str, LateCandleEntrySkippedPage]]:
    """Attach a mock MessagePublisher capturing published skipped-entry notices."""
    captured: list[tuple[str, LateCandleEntrySkippedPage]] = []

    async def _send(topic: str, message: object, **_kwargs: object) -> None:
        if isinstance(message, LateCandleEntrySkippedPage):
            captured.append((topic, message))

    strategy.msg_publisher = MagicMock(send=_send, tracker=SequenceTracker())
    return captured


@pytest.fixture(autouse=True)
def _stub_signal_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stub signal persistence so live emits succeed synchronously in unit tests."""

    async def _store(*_args: object, public_id: str, **_kwargs: object) -> str:
        return public_id

    monkeypatch.setattr(signal_service, "store_signal", _store)


class TestConfigAndAgeHelpers:
    """Parameter parsing, signed target helpers, and candle window-close age."""

    def test_resolve_max_age_and_signed_target_and_reason_formatting(self) -> None:
        """Parameter resolution, signed target conversion, and reason formatting handle all shapes.

        Given: Default/custom max-age options, BUY/SELL/flat signals, and known/unverified ages,
        When: The helper functions evaluate them,
        Then: Exact timedeltas, signed target floats, and human-readable strings are returned.
        """
        assert resolve_live_entry_candle_max_age(None) == DEFAULT_LIVE_ENTRY_CANDLE_MAX_AGE
        assert resolve_live_entry_candle_max_age({}) == timedelta(minutes=5)
        assert resolve_live_entry_candle_max_age(
            {"max_live_entry_candle_age_seconds": 180}
        ) == timedelta(seconds=180)
        assert resolve_live_entry_candle_max_age(
            {"max_live_entry_candle_age_seconds": 45.5}
        ) == timedelta(seconds=45.5)

        assert signed_signal_target(_flat()) == 0.0
        assert signed_signal_target(_signal(side=TradeSideEnum.BUY, strength=2.0)) == 2.0
        assert signed_signal_target(_signal(side=TradeSideEnum.SELL, strength=1.5)) == -1.5

        bar = _candle(datetime(2026, 12, 25, 12, 0, tzinfo=UTC))
        assert "unverified close age" in format_late_entry_reason(
            bar, None, timedelta(minutes=5), ()
        )
        assert "closed 540 s ago" in format_late_entry_reason(
            bar, timedelta(seconds=540), timedelta(minutes=5), ("BTC-USD",)
        )

        guard = LateCandleEntryGuard("test", timedelta(minutes=5))
        fresh_ctx = LateCandleContext(
            candle=bar,
            now=datetime(2026, 12, 25, 12, 2, tzinfo=UTC),
            is_live_mode=True,
            present_positions={},
            standing_targets={},
        )
        assert guard.evaluate([], fresh_ctx).skipped_instruments == ()
        assert len(guard.evaluate([_signal()], fresh_ctx).signals) == 1

    @pytest.mark.parametrize("bad_value", [True, False, 0, -10, float("nan"), float("inf"), "180"])
    def test_resolve_max_age_rejects_invalid_values(self, bad_value: object) -> None:
        """Invalid max-age overrides fail closed with ValueError.

        Given: A non-numeric, boolean, non-positive, or non-finite parameter value,
        When: A strategy parses the parameter,
        Then: ValueError is raised.
        """
        with pytest.raises(
            ValueError, match="max_live_entry_candle_age_seconds must be a positive finite number"
        ):
            _ScriptedLiveStrategy(
                _config(params={"max_live_entry_candle_age_seconds": bad_value}), []
            )

    def test_candle_close_age_handles_supported_unknown_and_naive_bars(self) -> None:
        """Close age measures time past open_at + timeframe width and flags invalid bars as None.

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
    """Flips flatten, reductions pass, repeats stay silent, and entries block on late bars."""

    @pytest.mark.asyncio
    async def test_live_entry_from_flat_skipped_with_log_and_bus_notice(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A live entry from flat on a late candle is dropped, logged, and published to notify.

        Given: A live Kraken strategy receiving a 1m candle that closed over 5 minutes ago,
        When: _handle_candle_data runs on_candle returning a BUY entry,
        Then: No signal is returned, a warning is logged, and one LateCandleEntrySkippedPage
            is published on bus.strategy_late_candle_entry.
        """
        now = datetime.now(UTC)
        late_open = now - timedelta(minutes=7, seconds=1)
        strategy = _ScriptedLiveStrategy(_config(), [_signal()])
        notices = _attach_bus_capture(strategy)

        signals = await strategy._handle_candle_data("BTC-USD", _candle(late_open).to_json())

        assert signals == []
        assert strategy._target == {}
        assert "skipped live entry for BTC-USD on BTC-USD 1m bar" in caplog.text
        assert len(notices) == 1
        assert notices[0][0] == LATE_CANDLE_ENTRY_SKIPPED_TOPIC
        assert notices[0][1].instruments == ("BTC-USD",)
        assert notices[0][1].age_seconds is not None

    @pytest.mark.asyncio
    async def test_known_positions_allow_reductions_flatten_flips_ignore_repeats_and_block_increases(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """With known wallet positions, reductions pass, flips flatten, repeats stay silent, increases block.

        Given: A wallet holding +2.0 BTC-USD (and later -2.0 BTC-USD),
        When: Late live candles produce reduction (+1.0), repeat (+2.0), increase (+3.0),
            flip (-1.0), short reduction (-1.0), short repeat (-2.0), short increase (-3.0),
            and short->long flip (+1.0),
        Then: Reductions pass unchanged without alerts, repeats drop without alerts, increases
            drop with alerts, and flips emit flat (0.0) closes while alerting the blocked entry.
        """
        current_qty = 2.0
        fake_repo = MagicMock()
        fake_repo.get_positions = AsyncMock(
            side_effect=lambda *_a, **_kw: [
                {"exchange": "kraken", "instrument": "BTC-USD", "quantity": current_qty},
                {"exchange": "kraken", "instrument": "OTHER-USD", "quantity": 9.0},
            ]
        )
        monkeypatch.setattr(base_module, "get_repository", lambda _url: fake_repo)

        wallet_id = "01975a8b-3c7d-7000-8000-000000000001"
        strategy = _ScriptedLiveStrategy(
            _config(wallet_public_id=wallet_id),
            [
                _signal(side=TradeSideEnum.BUY, strength=1.0),
                _signal(side=TradeSideEnum.BUY, strength=2.0),
                _signal(side=TradeSideEnum.BUY, strength=3.0),
                _signal(side=TradeSideEnum.SELL, strength=1.0),
                _signal(side=TradeSideEnum.SELL, strength=1.0),
                _signal(side=TradeSideEnum.SELL, strength=2.0),
                _signal(side=TradeSideEnum.SELL, strength=3.0),
                _signal(side=TradeSideEnum.BUY, strength=1.0),
                _signal(side=TradeSideEnum.BUY, strength=1.0),
            ],
        )
        notices = _attach_bus_capture(strategy)
        late_open = datetime.now(UTC) - timedelta(minutes=8)

        reduced = await strategy._handle_candle_data("BTC-USD", _candle(late_open, seq=1).to_json())
        assert len(reduced) == 1 and reduced[0].strength == 1.0
        assert len(notices) == 0

        repeated = await strategy._handle_candle_data(
            "BTC-USD", _candle(late_open, seq=2).to_json()
        )
        assert repeated == []
        assert len(notices) == 0

        increased = await strategy._handle_candle_data(
            "BTC-USD", _candle(late_open, seq=3).to_json()
        )
        assert increased == []
        assert len(notices) == 1

        flipped_to_short = await strategy._handle_candle_data(
            "BTC-USD", _candle(late_open, seq=4).to_json()
        )
        assert len(flipped_to_short) == 1
        assert flipped_to_short[0].strength == 0.0
        assert "late-candle flip flattened" in flipped_to_short[0].reason
        assert len(notices) == 2

        current_qty = -2.0
        short_reduced = await strategy._handle_candle_data(
            "BTC-USD", _candle(late_open, seq=5).to_json()
        )
        assert len(short_reduced) == 1 and short_reduced[0].side == TradeSideEnum.SELL
        assert short_reduced[0].strength == 1.0
        assert len(notices) == 2

        short_repeated = await strategy._handle_candle_data(
            "BTC-USD", _candle(late_open, seq=6).to_json()
        )
        assert short_repeated == []
        assert len(notices) == 2

        short_increased = await strategy._handle_candle_data(
            "BTC-USD", _candle(late_open, seq=7).to_json()
        )
        assert short_increased == []
        assert len(notices) == 3

        flipped_to_long = await strategy._handle_candle_data(
            "BTC-USD", _candle(late_open, seq=8).to_json()
        )
        assert len(flipped_to_long) == 1 and flipped_to_long[0].strength == 0.0
        assert len(notices) == 4

        current_qty = 0.0
        from_flat = await strategy._handle_candle_data(
            "BTC-USD", _candle(late_open, seq=9).to_json()
        )
        assert from_flat == []
        assert len(notices) == 5

    @pytest.mark.asyncio
    async def test_unknown_position_flattens_against_standing_target_and_ignores_standing_repeat(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """When DB positions fail, opposite signals flatten to 0.0 and standing repeats stay silent.

        Given: A strategy whose wallet position read fails, after establishing a BUY 1.0 target,
        When: Late bars emit a repeated BUY 1.0 and then an opposite SELL 1.0,
        Then: The repeat emits nothing and no alert, while the opposite SELL flattens to 0.0
            so any open position closes and alerts the skipped short entry.
        """
        fake_repo = MagicMock()
        fake_repo.get_positions = AsyncMock(side_effect=RuntimeError("db offline"))
        monkeypatch.setattr(base_module, "get_repository", lambda _url: fake_repo)

        now = datetime.now(UTC)
        strategy = _ScriptedLiveStrategy(
            _config(wallet_public_id="01975a8b-3c7d-7000-8000-000000000001"),
            [
                _signal(side=TradeSideEnum.BUY, strength=1.0),
                _signal(side=TradeSideEnum.BUY, strength=1.0),
                _signal(side=TradeSideEnum.SELL, strength=1.0),
            ],
        )
        notices = _attach_bus_capture(strategy)

        opened = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(seconds=70), seq=1).to_json()
        )
        await strategy._emit_signal_group(opened)
        assert len(opened) == 1 and strategy._target["BTC-USD"].strength == 1.0

        repeated = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(minutes=8), seq=2).to_json()
        )
        assert repeated == []
        assert len(notices) == 0

        flipped = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(minutes=9), seq=3).to_json()
        )
        await strategy._emit_signal_group(flipped)
        assert len(flipped) == 1
        assert flipped[0].strength == 0.0
        assert strategy._target["BTC-USD"].strength == 0.0
        assert len(notices) == 1

    @pytest.mark.asyncio
    async def test_arrival_time_before_slow_callback_and_unknown_timeframe_fail_closed(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Arrival time is captured before on_candle, and unknown timeframes fail closed on live bars.

        Given: An on-time live candle whose on_candle callback takes 10 virtual minutes, followed
            by a live candle with an unrecognized '2m' timeframe,
        When: _handle_candle_data evaluates both bars,
        Then: The on-time bar's entry is admitted despite the slow callback, whereas the '2m'
            live bar fails closed and publishes an unverified-age skipped-entry notice.
        """
        base_clock = datetime(2026, 12, 25, 12, 2, 0, tzinfo=UTC)
        current_now = base_clock

        class _FakeDatetime:
            @staticmethod
            def now(tz: object = None) -> datetime:
                del tz
                return current_now

        def _advance_during_callback() -> None:
            nonlocal current_now
            current_now = base_clock + timedelta(minutes=10)

        monkeypatch.setattr(base_module, "datetime", _FakeDatetime)
        strategy = _ScriptedLiveStrategy(
            _config(),
            [_signal(), _signal(), None],
            on_candle_hook=MagicMock(side_effect=_advance_during_callback),
        )
        notices = _attach_bus_capture(strategy)

        on_time_bar = _candle(datetime(2026, 12, 25, 12, 0, 0, tzinfo=UTC), seq=1)
        admitted = await strategy._handle_candle_data("BTC-USD", on_time_bar.to_json())
        assert len(admitted) == 1
        assert len(notices) == 0

        unknown_tf_bar = _candle(
            datetime(2026, 12, 25, 12, 11, 0, tzinfo=UTC), timeframe="2m", seq=2
        )
        blocked = await strategy._handle_candle_data("BTC-USD", unknown_tf_bar.to_json())
        assert blocked == []
        assert len(notices) == 1
        assert notices[0][1].age_seconds is None

        idle = await strategy._handle_candle_data("BTC-USD", unknown_tf_bar.to_json())
        assert idle == []
        assert len(notices) == 1

    @pytest.mark.asyncio
    async def test_multi_leg_partial_skip_holds_non_flat_partner_leg_and_keeps_flat_closes(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A paired rebalance where one leg increases drops the non-flat partner leg; flat closes stay.

        Given: A two-leg live strategy holding +2.0 BTC-USD and -1.0 ETH-USD,
        When: A late bar requests [+1.0 BTC-USD (reduction), -2.0 ETH-USD (increase)] and next
            [flat BTC-USD, +1.0 ETH-USD (flip)],
        Then: The first bar drops both non-flat legs so the pair is not unhedged, and the second
            bar emits both flat closes [flat BTC-USD, flat ETH-USD].
        """
        monkeypatch.setattr(base_module._bootstrap_settings, "paired_execution_guard_enabled", True)
        fake_repo = MagicMock()
        fake_repo.get_positions = AsyncMock(
            return_value=[
                {"exchange": "kraken", "instrument": "BTC-USD", "quantity": 2.0},
                {"exchange": "kraken", "instrument": "ETH-USD", "quantity": -1.0},
            ]
        )
        monkeypatch.setattr(base_module, "get_repository", lambda _url: fake_repo)

        cfg = _config(
            outputs=["BTC-USD", "ETH-USD"],
            wallet_public_id="01975a8b-3c7d-7000-8000-000000000001",
        )
        strategy = _ScriptedLiveStrategy(
            cfg,
            [
                [
                    _signal("BTC-USD", TradeSideEnum.BUY, 1.0),
                    _signal("ETH-USD", TradeSideEnum.SELL, 2.0),
                ],
                [
                    _flat("BTC-USD"),
                    _signal("ETH-USD", TradeSideEnum.BUY, 1.0),
                ],
            ],
        )
        late_open = datetime.now(UTC) - timedelta(minutes=8)

        first = await strategy._handle_candle_data("BTC-USD", _candle(late_open, seq=1).to_json())
        assert first == []

        second = await strategy._handle_candle_data("BTC-USD", _candle(late_open, seq=2).to_json())
        assert [s.instrument for s in second] == ["BTC-USD", "ETH-USD"]
        assert all(s.strength == 0.0 for s in second)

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
        """Paper strategies and replay candles remain completely unguarded.

        Given: A paper exchange or replay-origin candle dated days ago,
        When: _handle_candle_data processes an opening BUY signal,
        Then: The entry signal passes through untouched with zero notices.
        """
        old_open = datetime.now(UTC) - timedelta(days=3)
        strategy = _ScriptedLiveStrategy(_config(exchange=exchange, inputs=inputs), [_signal()])
        notices = _attach_bus_capture(strategy)

        signals = await strategy._handle_candle_data(
            "BTC-USD", _candle(old_open, origin=origin).to_json()
        )

        assert len(signals) == 1
        assert signals[0].strength == pytest.approx(0.5)
        assert notices == []

    @pytest.mark.asyncio
    async def test_reassertion_stays_silent_on_idle_late_bars_while_flat_exits_reassert(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Idle late bars suppress non-flat re-assertions without false alerts and keep flat exits.

        Given: A re-asserting live strategy that opens on a fresh bar, sees an idle late bar,
            sees an idle on-time bar, then flattens and sees an idle late bar,
        When: _handle_candle_data and _emit_signal_group run across all five bars,
        Then: Idle late bar #2 emits neither a stale re-assertion nor a false alert, on-time
            idle bar #3 re-asserts normally, and flat exit bar #4 re-asserts on late bar #5.
        """
        published: list[StrategySignal] = []
        strategy = _ScriptedLiveStrategy(
            _config(),
            [_signal(), None, None, _flat(), None],
            reassert=True,
        )
        notices = _attach_bus_capture(strategy)
        monkeypatch.setattr(
            strategy,
            "emit_signal",
            AsyncMock(side_effect=lambda sig, **_kw: published.append(sig)),
        )
        now = datetime.now(UTC)

        bar1 = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(seconds=80), seq=1).to_json()
        )
        await strategy._emit_signal_group(bar1)
        assert len(published) == 1

        bar2 = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(minutes=8), seq=2).to_json()
        )
        await strategy._emit_signal_group(bar2)
        assert len(published) == 1
        assert notices == []

        bar3 = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(seconds=70), seq=3).to_json()
        )
        await strategy._emit_signal_group(bar3)
        assert len(published) == 2

        bar4 = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(minutes=7), seq=4).to_json()
        )
        await strategy._emit_signal_group(bar4)
        assert len(published) == 3 and published[-1].strength == 0.0

        bar5 = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(minutes=9), seq=5).to_json()
        )
        await strategy._emit_signal_group(bar5)
        assert len(published) == 4 and published[-1].strength == 0.0
        assert notices == []

        await strategy._emit_reassertions(_candle(now - timedelta(seconds=70), seq=6), set())
        assert len(published) == 5

    @pytest.mark.asyncio
    async def test_publisher_send_failure_is_logged_and_does_not_abort_candle_handling(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A ZMQ send error while publishing the late-candle notice logs a warning and continues.

        Given: A live strategy whose msg_publisher.send raises RuntimeError,
        When: A late live candle triggers a skipped entry,
        Then: _handle_candle_data returns [] cleanly and logs the send failure class name.
        """
        strategy = _ScriptedLiveStrategy(_config(), [_signal()])
        strategy.msg_publisher = MagicMock(
            send=AsyncMock(side_effect=RuntimeError("zmq full")),
            tracker=SequenceTracker(),
        )
        late_open = datetime.now(UTC) - timedelta(minutes=8)

        assert await strategy._handle_candle_data("BTC-USD", _candle(late_open).to_json()) == []
        assert "could not publish late-candle alert (RuntimeError)" in caplog.text


class TestLateCandleEntrySkippedRuleAndConsultLive:
    """Direct alert rule pages consecutive late bars without an hourly floor, plus consult live."""

    @pytest.mark.asyncio
    async def test_rule_pages_back_to_back_late_windows_and_deduplicates_identical_window(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Two distinct late candle windows page within seconds while duplicate frames deduplicate.

        Given: Wallet owners and system observers receiving notices for two consecutive 1m bars,
        When: LateCandleEntrySkippedRule evaluates bar 1 twice, bar 2 once, an empty-recipient
            frame, and a malformed frame,
        Then: Bar 1 pages once, its duplicate is suppressed, bar 2 pages immediately despite
            arriving 60 s later, and malformed or recipient-less frames return [].
        """
        monkeypatch.setattr(
            rule_module,
            "resolve_portfolio_drift_recipient_operators",
            AsyncMock(return_value={"owner-1": "op-1"}),
        )
        seen_keys: set[tuple[str, str]] = set()

        async def _list_dedup(
            *, user_public_id: str, dedup_key: str, since: datetime
        ) -> list[dict[str, object]]:
            del since
            return [{"id": 1}] if (user_public_id, dedup_key) in seen_keys else []

        repo = MagicMock(spec=Repository)
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1", "owner-1"])
        repo.list_alert_events_with_dedup_key = AsyncMock(side_effect=_list_dedup)

        rule = LateCandleEntrySkippedRule()
        now = datetime(2026, 12, 25, 12, 10, tzinfo=UTC)

        assert await rule.evaluate(LATE_CANDLE_ENTRY_SKIPPED_TOPIC, b"not-json", repo, now) == []

        long_name = "s" * 210
        page1 = LateCandleEntrySkippedPage(
            public_id="p-1",
            timestamp=now,
            session_id="sess-1",
            sequence_id=1,
            strategy_name=long_name,
            wallet_public_id="01975a8b-3c7d-7000-8000-000000000001",
            exchange="kraken",
            instruments=("BTC-USD",),
            timeframe="1m",
            candle_open_at=datetime(2026, 12, 25, 12, 0, tzinfo=UTC),
            age_seconds=540.0,
            max_age_seconds=300.0,
        )
        rows1 = await rule.evaluate(
            LATE_CANDLE_ENTRY_SKIPPED_TOPIC,
            page1.publish_to(LATE_CANDLE_ENTRY_SKIPPED_TOPIC),
            repo,
            now,
        )
        assert len(rows1) == 2
        assert all(len(str(row["dedup_key"])) <= 200 for row in rows1)
        by_user = {row["user_public_id"]: row for row in rows1}
        assert by_user["owner-1"]["operator_public_id"] == "op-1"
        assert by_user["admin-1"]["operator_public_id"] is None
        assert "closed 540 s ago, limit 300 s" in rows1[0]["body"]
        for row in rows1:
            seen_keys.add((row["user_public_id"], str(row["dedup_key"])))

        dup_rows = await rule.evaluate(
            LATE_CANDLE_ENTRY_SKIPPED_TOPIC,
            page1.publish_to(LATE_CANDLE_ENTRY_SKIPPED_TOPIC),
            repo,
            now + timedelta(seconds=5),
        )
        assert dup_rows == []

        page2 = LateCandleEntrySkippedPage(
            public_id="p-2",
            timestamp=now + timedelta(seconds=60),
            session_id="sess-1",
            sequence_id=2,
            strategy_name="short_name",
            wallet_public_id="",
            exchange="kraken",
            instruments=(),
            timeframe="2m",
            candle_open_at=datetime(2026, 12, 25, 12, 1, tzinfo=UTC),
            age_seconds=None,
            max_age_seconds=300.0,
        )
        rows2 = await rule.evaluate(
            LATE_CANDLE_ENTRY_SKIPPED_TOPIC,
            page2.publish_to(LATE_CANDLE_ENTRY_SKIPPED_TOPIC),
            repo,
            now + timedelta(seconds=60),
        )
        assert len(rows2) == 2
        assert "unverified candle close age" in rows2[0]["body"]
        assert rows2[0]["wallet_public_id"] is None

        repo.list_users_with_permission = AsyncMock(return_value=[])
        assert (
            await rule.evaluate(
                LATE_CANDLE_ENTRY_SKIPPED_TOPIC,
                page2.publish_to(LATE_CANDLE_ENTRY_SKIPPED_TOPIC),
                repo,
                now + timedelta(seconds=90),
            )
            == []
        )

    @pytest.mark.asyncio
    async def test_heartbeat_consult_live_uses_arrival_time_and_publishes_late_skip_notice(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """HeartbeatConsultLive checks arrival age and publishes a late-candle skip notice.

        Given: A HeartbeatConsultLive instance with an empty wallet inventory,
        When: An on-time candle and a late candle are evaluated through on_candle and _is_late,
        Then: _is_late is False on the fresh bar, and the late bar publishes one notice with
            ENTRY_BAR_MAX_AGE and skips super().on_candle.
        """
        cfg = StrategyConfig(
            name="hb_consult_live_test",
            strategy_class="HeartbeatConsultLive",
            inputs=["market.kraken.BTC-EUR.candles.1h"],
            outputs=["BTC-EUR"],
            exchange=ExchangeEnum.KRAKEN,
            wallet_public_id="01975a8b-3c7d-7000-8000-000000000001",
            operator_public_id="01975a8b-3c7d-7000-8000-000000000002",
            max_order_base_qty=0.01,
            order_base_qty=0.001,
            params={
                "ai_review_user_public_id": "01975a8b-3c7d-7000-8000-000000000004",
                "ai_review_strategy_public_id": "01975a8b-3c7d-7000-8000-000000000003",
                "ai_review_deadline_seconds": 30,
            },
        )
        strategy = HeartbeatConsultLive(cfg)
        notices = _attach_bus_capture(strategy)
        empty_inv = WalletInventory(
            quantity=strategy.lot * 0,
            average_price=None,
            working=False,
            foreign=(),
            owned=strategy.lot * 0,
        )
        monkeypatch.setattr(strategy, "_check_wallet", AsyncMock(return_value=empty_inv))

        now = datetime.now(UTC)
        fresh_bar = _candle(
            now - timedelta(hours=1, seconds=30),
            instrument="BTC-EUR",
            timeframe="1h",
            seq=1,
        )
        assert strategy._is_late(fresh_bar) is False

        late_bar = _candle(
            now - timedelta(hours=1) - ENTRY_BAR_MAX_AGE - timedelta(seconds=30),
            instrument="BTC-EUR",
            timeframe="1h",
            seq=2,
        )
        assert await strategy.on_candle("BTC-EUR", late_bar) is None
        assert len(notices) == 1
        assert notices[0][1].instruments == ("BTC-EUR",)
        assert notices[0][1].max_age_seconds == ENTRY_BAR_MAX_AGE.total_seconds()

    @pytest.mark.asyncio
    async def test_post_flat_reentry_blocked_even_with_stale_known_position(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """After emitting a flat exit, non-flat signals on later late bars are blocked as re-entries.

        Given: A live wallet whose DB position still shows +2.0 BTC-USD,
        When: Late bar #1 emits a flat exit (setting standing target to 0.0), late bar #2 emits
            a smaller BUY 1.0, and late bar #3 emits a same-size BUY 2.0,
        Then: Both post-flat signals are dropped and alert as skipped entries rather than
            passing as a reduction or staying silently suppressed.
        """
        fake_repo = MagicMock()
        fake_repo.get_positions = AsyncMock(
            return_value=[{"exchange": "kraken", "instrument": "BTC-USD", "quantity": 2.0}]
        )
        monkeypatch.setattr(base_module, "get_repository", lambda _url: fake_repo)

        strategy = _ScriptedLiveStrategy(
            _config(wallet_public_id="01975a8b-3c7d-7000-8000-000000000001"),
            [
                _flat(),
                _signal(side=TradeSideEnum.BUY, strength=1.0),
                _signal(side=TradeSideEnum.BUY, strength=2.0),
            ],
        )
        notices = _attach_bus_capture(strategy)
        late_open = datetime.now(UTC) - timedelta(minutes=8)

        exit_signals = await strategy._handle_candle_data(
            "BTC-USD", _candle(late_open, seq=1).to_json()
        )
        await strategy._emit_signal_group(exit_signals)
        assert len(exit_signals) == 1 and strategy._target["BTC-USD"].strength == 0.0

        smaller_reentry = await strategy._handle_candle_data(
            "BTC-USD", _candle(late_open + timedelta(minutes=1), seq=2).to_json()
        )
        same_size_reentry = await strategy._handle_candle_data(
            "BTC-USD", _candle(late_open + timedelta(minutes=2), seq=3).to_json()
        )
        assert smaller_reentry == []
        assert same_size_reentry == []
        assert len(notices) == 2

    @pytest.mark.asyncio
    async def test_unknown_position_allows_partial_exit_against_standing_target(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """When DB positions fail, a smaller same-side target passes as a partial exit.

        Given: A strategy whose DB position read fails after establishing a BUY 2.0 target
            (and later a SELL 2.0 target),
        When: Late bars emit BUY 1.0 (smaller same-side), BUY 3.0 (larger same-side), and
            then without any standing target after restart emit SELL 1.0,
        Then: BUY 1.0 passes without an alert, BUY 3.0 is dropped with an alert, and the
            no-standing-target bar fails closed with an alert.
        """
        fake_repo = MagicMock()
        fake_repo.get_positions = AsyncMock(side_effect=RuntimeError("db offline"))
        monkeypatch.setattr(base_module, "get_repository", lambda _url: fake_repo)

        now = datetime.now(UTC)
        strategy = _ScriptedLiveStrategy(
            _config(wallet_public_id="01975a8b-3c7d-7000-8000-000000000001"),
            [
                _signal(side=TradeSideEnum.BUY, strength=2.0),
                _signal(side=TradeSideEnum.BUY, strength=1.0),
                _signal(side=TradeSideEnum.BUY, strength=3.0),
                _signal(side=TradeSideEnum.SELL, strength=1.0),
            ],
        )
        notices = _attach_bus_capture(strategy)

        opened = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(seconds=70), seq=1).to_json()
        )
        await strategy._emit_signal_group(opened)

        partial = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(minutes=8), seq=2).to_json()
        )
        assert len(partial) == 1 and partial[0].strength == 1.0
        assert len(notices) == 0

        larger = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(minutes=9), seq=3).to_json()
        )
        assert larger == []
        assert len(notices) == 1

        strategy._target.clear()
        without_standing = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(minutes=10), seq=4).to_json()
        )
        assert without_standing == []
        assert len(notices) == 2

    @pytest.mark.asyncio
    async def test_suppressed_non_flat_reassertion_logs_info(
        self,
        caplog: pytest.LogCaptureFixture,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Dropping a non-flat re-assertion on a late live bar emits an INFO log line.

        Given: A re-asserting live strategy holding a standing BUY 0.5 target,
        When: A late live bar and an unknown-timeframe live bar trigger _emit_reassertions,
        Then: Both bars suppress emission and log the close age and unverified-age details.
        """
        strategy = _ScriptedLiveStrategy(_config(), [_signal()], reassert=True)
        monkeypatch.setattr(strategy, "emit_signal", AsyncMock())
        now = datetime.now(UTC)

        bar1 = await strategy._handle_candle_data(
            "BTC-USD", _candle(now - timedelta(seconds=70), seq=1).to_json()
        )
        await strategy._emit_signal_group(bar1)

        with caplog.at_level("INFO"):
            await strategy._emit_reassertions(_candle(now - timedelta(minutes=8), seq=2), set())
            await strategy._emit_reassertions(
                _candle(now - timedelta(minutes=8), timeframe="2m", seq=3), set()
            )

        assert "suppressed non-flat re-assertion for BTC-USD" in caplog.text
        assert "unverified close age" in caplog.text
