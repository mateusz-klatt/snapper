"""End-to-end parity: DirectDbEngine vs ZmqReplayEngine produce identical artifacts.

Uses a mock repository serving canned candle rows and a deterministic stub
strategy registered against ``StrategyFactory.STRATEGY_CLASSES``. The
intent is to verify the ZmqReplayEngine wiring delivers candles into the
same ``process_time_batch`` semantics as DirectDbEngine — DB plumbing is
exercised by separate integration tests.
"""

import asyncio
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.application.backtest.cancel import CancelProbe
from snapper.application.backtest.config import BacktestConfig
from snapper.application.backtest.direct_engine import DirectDbEngine
from snapper.application.backtest.drain import BacktestDrainTimeoutError
from snapper.application.backtest.drain import DrainCoordinator
from snapper.application.backtest.result_collector import ResultCollector
from snapper.application.backtest.zmq_engine import ZmqReplayEngine
from snapper.core.types import BacktestRunStatusEnum
from snapper.messaging.publishers import replay_publisher
from snapper.messaging.schemas.data import CandleData
from snapper.strategies.base import BaseStrategy
from snapper.strategies.models import StrategyConfig
from snapper.strategies.models import StrategySignal

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def _candle_row(open_at: datetime, close: float, instrument: str = "BTC-USD") -> dict[str, Any]:
    """Build a CandleRow dict with deterministic values."""
    return {
        "open_at": open_at,
        "timeframe": "1h",
        "open": close - 1,
        "high": close + 1,
        "low": close - 2,
        "close": close,
        "volume": 1000.0,
        "vwap": None,
        "trades": None,
        "public_id": f"{instrument}-{open_at.isoformat()}",
        "timestamp": open_at,
        "session_id": "s1",
        "sequence_id": 1,
    }


class _DeterministicStrategy(BaseStrategy):
    """Buy at candle 5 and 10 (post-warmup); never emit otherwise."""

    candle_count: dict[str, int]

    def __init__(self, config: StrategyConfig) -> None:
        super().__init__(config)
        self.candle_count = {}

    async def reset(self) -> None:
        """Clear per-instrument counters."""
        self.candle_count = {}

    async def _handle_candle_data(self, instrument: str, payload: str) -> list[StrategySignal]:
        """Emit a buy on the 5th and 10th candle for the given instrument."""
        self.candle_count[instrument] = self.candle_count.get(instrument, 0) + 1
        idx = self.candle_count[instrument]
        if idx in (5, 10):
            return [
                StrategySignal(
                    instrument=instrument,
                    side="buy",
                    strength=1.0,
                    reason="parity-test",
                    price=100.0 + idx,
                )
            ]
        return []


def _make_config(exchange: str = "kraken") -> BacktestConfig:
    """Build a BacktestConfig MagicMock matching what both engines inspect."""
    config = MagicMock(spec=BacktestConfig)
    config.instruments = {exchange: ["BTC-USD"]}
    config.timeframe = "1h"
    config.start_date = NOW
    config.end_date = NOW + timedelta(hours=20)
    config.initial_balance = 10000.0
    config.slippage_bps = 0.0
    config.commission_bps = 0.0
    config.strategy_params = {}
    config.strategy_class = "parity_stub"
    config.target_execution_exchange = None
    return config


def _make_repo(num_candles: int = 12) -> AsyncMock:
    """Build a repository AsyncMock returning ``num_candles`` BTC candles."""
    rows = [_candle_row(NOW + timedelta(hours=i), 100.0 + i) for i in range(num_candles)]
    repo = AsyncMock()
    repo.get_underlying_for_instrument.return_value = {"asset_class": "crypto"}
    repo.get_instrument_spec.return_value = None
    repo.get_candles = AsyncMock(return_value=rows)
    return repo


def _summarise(collector: ResultCollector) -> dict[str, Any]:
    """Project a collector's artifacts down to the fields parity checks compare."""
    return {
        "signals": [
            (s["signal_time"], s["signal_type"], s["instrument"], s["price"])
            for s in collector.signals
        ],
        "trades": [
            (t["executed_at"], t["side"], t["quantity"], t["price"], t["position_after"])
            for t in collector.trades
        ],
        "equity_points": [(p["point_time"], p["equity"]) for p in collector.equity_points],
        "signal_trade_link": [
            (s["public_id"], t["signal_public_id"])
            for s, t in zip(collector.signals, collector.trades, strict=False)
        ],
    }


@pytest.fixture
def replay_window_full(monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    """Expose the first full replay window and enforce the cap on every send."""
    full = asyncio.Event()
    limit = 2
    on_publish = DrainCoordinator.on_publish
    monkeypatch.setattr(replay_publisher, "MAX_IN_FLIGHT_CANDLES", limit)

    def publish(drain: DrainCoordinator) -> None:
        on_publish(drain)
        backlog = drain.published_count - drain.processed_count
        assert backlog <= limit
        if backlog == limit:
            full.set()

    monkeypatch.setattr(DrainCoordinator, "on_publish", publish)
    return full


class _StalledStrategy(_DeterministicStrategy):
    """Stop processing at the first strategy candle."""

    entered: asyncio.Event

    async def _handle_candle_data(self, instrument: str, payload: str) -> list[StrategySignal]:
        self.entered.set()
        await asyncio.Event().wait()
        return []


@pytest.mark.timeout(8)
@pytest.mark.asyncio
async def test_slow_strategy_completes_with_bounded_replay(
    replay_window_full: asyncio.Event,
) -> None:
    """Finish with a slower strategy and a limited replay window.

    Given: The strategy waits for the publisher to fill the window.
    When: The publisher reaches capacity and strategy processing continues.
    Then: Every candle is evaluated without exceeding the window.

    Args:
        replay_window_full: Event signalled when the backlog reaches capacity.
    """

    class SlowStrategy(_DeterministicStrategy):
        async def _handle_candle_data(self, instrument: str, payload: str) -> list[StrategySignal]:
            await replay_window_full.wait()
            return await super()._handle_candle_data(instrument, payload)

    repo = AsyncMock()
    repo.get_run.return_value = None
    engine = ZmqReplayEngine(_make_repo(), NOW, cancel_probe=CancelProbe(repo, "run-slow"))
    collector = ResultCollector()
    with patch.dict(
        "snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES", {"parity_stub": SlowStrategy}
    ):
        await engine.run("run-slow", _make_config(), collector)
    assert replay_window_full.is_set()
    assert len(collector.equity_points) == 12
    assert len(collector.signals) == len(collector.trades) == 2


@pytest.mark.timeout(8)
@pytest.mark.asyncio
@pytest.mark.parametrize("num_candles", [1, 12])
async def test_stalled_strategy_fails_during_publish_or_final_flush(
    replay_window_full: asyncio.Event, monkeypatch: pytest.MonkeyPatch, num_candles: int
) -> None:
    """Bound a stalled strategy call during publishing and at end of stream.

    Given: A strategy awaiting a candle operation that never returns.
    When: Replay exceeds the injected inactivity limit.
    Then: The engine raises a drain error and leaves no result artifacts.

    Args:
        replay_window_full: Event signalled when the backlog reaches capacity.
        monkeypatch: Fixture for installing the stalled strategy and idle limit.
        num_candles: One candle exercises the final flush. More candles fill the backlog.
    """
    entered = asyncio.Event()
    monkeypatch.setattr(_StalledStrategy, "entered", entered, raising=False)
    monkeypatch.setattr(replay_publisher, "DRAIN_TIMEOUT_S", 0.25)
    engine = ZmqReplayEngine(_make_repo(num_candles), NOW)
    collector = ResultCollector()
    with (
        patch.dict(
            "snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES",
            {"parity_stub": _StalledStrategy},
        ),
        pytest.raises(BacktestDrainTimeoutError, match="after 0.25s without strategy progress"),
    ):
        await engine.run("run-stalled", _make_config(), collector)
    assert entered.is_set()
    assert replay_window_full.is_set() == (num_candles > 1)
    assert not collector.equity_points


@pytest.mark.timeout(8)
@pytest.mark.asyncio
async def test_stored_cancel_interrupts_full_replay_window(
    replay_window_full: asyncio.Event, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Observe a stored cancellation while backpressure suspends publishing.

    Given: A full window and a strategy stalled in a candle operation.
    When: A cancel request becomes visible to the run's probe.
    Then: The engine propagates cancellation before the inactivity timeout.

    Args:
        replay_window_full: Event signalled when the backlog reaches capacity.
        monkeypatch: Fixture for exposing when the strategy starts waiting.
    """
    entered = asyncio.Event()
    monkeypatch.setattr(_StalledStrategy, "entered", entered, raising=False)
    repo = AsyncMock()

    async def get_run(_run_id: str, *, as_of: datetime) -> dict[str, BacktestRunStatusEnum] | None:
        if entered.is_set() and replay_window_full.is_set():
            return {"status": BacktestRunStatusEnum.CANCEL_REQUESTED}
        return None

    repo.get_run.side_effect = get_run
    probe = CancelProbe(repo, "run-cancel", cancel_poll_ms=5)
    engine = ZmqReplayEngine(_make_repo(), NOW, cancel_probe=probe)
    with (
        patch.dict(
            "snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES",
            {"parity_stub": _StalledStrategy},
        ),
        pytest.raises(asyncio.CancelledError),
    ):
        await engine.run("run-cancel", _make_config(), ResultCollector())
    assert entered.is_set()
    assert replay_window_full.is_set()


@pytest.mark.timeout(8)
@pytest.mark.asyncio
async def test_strategy_can_end_while_publisher_is_waiting(
    replay_window_full: asyncio.Event,
) -> None:
    """Keep normal early completion when the publisher is backpressured.

    Given: A strategy that exits after its first candle operation.
    When: The replay window fills before that operation finishes.
    Then: The engine flushes the buffered candle and returns promptly.

    Args:
        replay_window_full: Event signalled when the backlog reaches capacity.
    """

    class EarlyStopStrategy(_DeterministicStrategy):
        async def _handle_candle_data(self, instrument: str, payload: str) -> list[StrategySignal]:
            await replay_window_full.wait()
            self._running = False
            return []

    engine = ZmqReplayEngine(_make_repo(), NOW)
    collector = ResultCollector()
    with patch.dict(
        "snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES",
        {"parity_stub": EarlyStopStrategy},
    ):
        await engine.run("run-early", _make_config(), collector)
    assert replay_window_full.is_set()
    assert len(collector.equity_points) == 2


@pytest.mark.asyncio
class TestEnginesParity:
    """Both engines produce field-for-field identical artifacts."""

    @pytest.mark.timeout(30)
    @pytest.mark.parametrize(("num_candles", "unfilled"), [(12, 0), (10, 1)])
    @pytest.mark.parametrize("exchange", ["kraken", "polygon"])
    async def test_direct_db_and_zmq_replay_match(
        self, num_candles: int, unfilled: int, exchange: str
    ) -> None:
        """Compare artifacts and orders left at the end of replay.

        Given: A live-capable or historical feed with or without a bar after the last signal.
        When: Direct-DB and ZMQ replay execute the same strategy.
        Then: The artifacts match and both engines count the same terminal orders.
        """
        with patch.dict(
            "snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES",
            {"parity_stub": _DeterministicStrategy},
        ):
            direct_collector = ResultCollector()
            direct_repo = _make_repo(num_candles)
            direct_engine = DirectDbEngine(direct_repo, NOW)
            await asyncio.wait_for(
                direct_engine.run("run-direct", _make_config(exchange), direct_collector),
                timeout=10.0,
            )

            zmq_collector = ResultCollector()
            zmq_repo = _make_repo(num_candles)
            zmq_engine = ZmqReplayEngine(zmq_repo, NOW)
            await asyncio.wait_for(
                zmq_engine.run("run-zmq", _make_config(exchange), zmq_collector),
                timeout=20.0,
            )

        assert direct_collector.unfilled_orders_at_end == unfilled
        assert zmq_collector.unfilled_orders_at_end == unfilled
        direct = _summarise(direct_collector)
        zmq = _summarise(zmq_collector)
        assert direct["signals"] == zmq["signals"]
        assert direct["trades"] == zmq["trades"]
        assert direct["equity_points"] == zmq["equity_points"]
        for d_pid, d_link in direct["signal_trade_link"]:
            assert d_pid == d_link
        for z_pid, z_link in zmq["signal_trade_link"]:
            assert z_pid == z_link

    @pytest.mark.timeout(30)
    @pytest.mark.parametrize("has_history", [True, False])
    async def test_declared_warmup_at_non_aligned_start(self, has_history: bool) -> None:
        """Use a complete pre-start bar without exposing a candle that spans the start.

        Given: A noon start inside a daily bar, with or without a preceding closed bar.
        When: Each engine reads from a repository that honors its range and limit.
        Then: The first active signal fills when the requested history is available.
        """
        observed: list[datetime] = []

        class OneBarWarmup(_DeterministicStrategy):
            """Buy once after seeing one eligible history bar."""

            def required_candle_history(self) -> int:
                """Request exactly one bar per instrument."""
                return 1

            async def _handle_candle_data(
                self, instrument: str, payload: str
            ) -> list[StrategySignal]:
                """Record each observed bar and buy on the second one."""
                candle = CandleData.model_validate_json(payload)
                observed.append(candle.open_at)
                if len(observed) != 2:
                    return []
                return [
                    StrategySignal(
                        instrument=instrument,
                        side="buy",
                        strength=1.0,
                        reason="bounded-warmup",
                        price=candle.close,
                    )
                ]

        rows = [
            {**_candle_row(NOW + timedelta(days=day), close), "timeframe": "1d"}
            for day, close in enumerate((100.0, 110.0, 120.0, 151.0))
            if has_history or day > 0
        ]

        async def stored_candles(
            *,
            start: datetime | None,
            end: datetime | None,
            order: str,
            limit: int | None = None,
            **_scope: object,
        ) -> list[dict[str, Any]]:
            """Use the production repository's exact inclusive range and SQL LIMIT order."""
            ordered = reversed(rows) if order == "desc" else iter(rows)
            selected = [
                row
                for row in ordered
                if (start is None or start <= row["open_at"])
                and (end is None or row["open_at"] <= end)
            ]
            return selected[:limit]

        signal_at, fill_at = (NOW + timedelta(days=day) for day in (2, 3))
        config = _make_config()
        config.timeframe = "1d"
        config.start_date = NOW + timedelta(days=1, hours=12)
        config.end_date = fill_at + timedelta(days=1)
        with patch.dict(
            "snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES",
            {"parity_stub": OneBarWarmup},
        ):
            for engine_class in (DirectDbEngine, ZmqReplayEngine):
                observed.clear()
                repo = _make_repo()
                repo.get_candles.side_effect = stored_candles
                collector = ResultCollector()
                await engine_class(repo, config.end_date).run("warmup", config, collector)
                assert observed == ([NOW] if has_history else []) + [signal_at, fill_at]
                (signal,) = collector.signals
                assert signal["signal_time"] == (signal_at if has_history else fill_at)
                fills = [(trade["executed_at"], trade["price"]) for trade in collector.trades]
                assert fills == ([(fill_at, 150.0)] if has_history else [])
                assert all(
                    trade["signal_public_id"] == signal["public_id"] for trade in collector.trades
                )
                assert collector.unfilled_orders_at_end == int(not has_history)

    @pytest.mark.timeout(30)
    async def test_polygon_and_kraken_share_a_replay_broker(self) -> None:
        """Check parity when historical and live-capable sources are replayed together.

        Given: Polygon and Kraken instruments with overlapping hourly candles.
        When: Both engines process one mixed-source backtest.
        Then: The replay subscribes to both sources and preserves the per-instrument fills.
        """
        config = _make_config()
        config.instruments = {"kraken": ["BTC-USD"], "polygon": ["ETH-USD"]}
        direct, replay = ResultCollector(), ResultCollector()
        with patch.dict(
            "snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES",
            {"parity_stub": _DeterministicStrategy},
        ):
            await DirectDbEngine(_make_repo(), NOW).run("mixed-direct", config, direct)
            await ZmqReplayEngine(_make_repo(), NOW).run("mixed-replay", config, replay)
        assert {t["instrument"] for t in replay.trades} == {"BTC-USD", "ETH-USD"}
        for field in ("signals", "trades", "equity_points"):
            assert _summarise(replay)[field] == _summarise(direct)[field]

    @pytest.mark.timeout(15)
    @pytest.mark.parametrize("warmup", [False, True])
    async def test_zmq_replay_rejects_empty_candles(self, warmup: bool) -> None:
        """Report missing data after a real broker drain.

        Given: A repository with no candles or only warmup candles.
        When: The publisher drains the empty stream.
        Then: The engine raises promptly and leaves no artifacts.
        """
        with patch.dict(
            "snapper.strategies.factory.StrategyFactory.STRATEGY_CLASSES",
            {"parity_stub": _DeterministicStrategy},
        ):
            collector = ResultCollector()
            repo = _make_repo(num_candles=1 if warmup else 0)
            config = _make_config()
            config.start_date = NOW + timedelta(hours=1)
            engine = ZmqReplayEngine(repo, NOW)
            with pytest.raises(ValueError, match="No candles in the requested backtest period"):
                await asyncio.wait_for(
                    engine.run("run-empty", config, collector),
                    timeout=10.0,
                )
        assert collector.signals == []
        assert collector.trades == []
        assert collector.equity_points == []
