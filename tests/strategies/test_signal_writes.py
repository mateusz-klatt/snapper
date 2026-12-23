"""Verify that a hanging signal write can't stop a strategy."""

import asyncio
import contextlib
import gc
import threading
from collections.abc import AsyncIterator
from collections.abc import Coroutine
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.services.signals.service import signal_service
from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_EXIT_UNSETTLED
from snapper.core.degraded_codes import DEGRADED_REASON_META_KEY
from snapper.core.degraded_codes import DEGRADED_SIGNAL_WRITE_HUNG
from snapper.core.types import ExchangeEnum
from snapper.core.types import HealthStatusEnum
from snapper.core.types import OrderExchange
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import CandleData
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.data import SignalData
from snapper.strategies import signal_writes
from snapper.strategies.base import BaseStrategy
from snapper.strategies.models import StrategyConfig
from snapper.strategies.models import StrategySignal

TOPIC = "market.kraken.BTC-USD.candles.1h"
START = datetime(2026, 12, 23, 10, tzinfo=UTC)
PATIENCE = 5.0
"""Seconds after which a test gives up on a strategy that should have gone on."""


class _Strategy(BaseStrategy):
    """Turn every candle into a buy target that it asserts again on idle bars."""

    async def on_candle(self, instrument: str, candle: CandleData) -> StrategySignal:
        """Return a buy target for the candle."""
        return _signal(0.5, price=candle.close)

    async def reset(self) -> None:
        """Supply the reset hook for the test strategy."""

    def reasserts_targets(self) -> bool:
        """Opt in to repeated targets, as the strategies used in backtests do."""
        return True


class _Store:
    """Stand in for the signal table of a database that can stop answering.

    A write that hangs ignores its cancellation until the database is back, like
    a session whose rollback waits on a dead connection.
    """

    def __init__(self) -> None:
        """Start with a database that answers."""
        self.hanging = 0
        self.failing = 0
        self.started: list[str] = []
        self.stored: list[str] = []
        self.late_error: Exception | None = None
        self.recovered = asyncio.Event()

    async def write(self, *_args: object, public_id: str, **_kwargs: object) -> str:
        """Store a signal, fail, or hang."""
        self.started.append(public_id)
        if self.failing:
            self.failing -= 1
            return ""
        if self.hanging:
            self.hanging -= 1
            await self._hang()
        self.stored.append(public_id)
        return public_id

    async def _hang(self) -> None:
        """Wait for the database, first in the write and then in its cleanup."""
        try:
            await self.recovered.wait()
        finally:
            while not self.recovered.is_set():
                with contextlib.suppress(asyncio.CancelledError):
                    await self.recovered.wait()
            if self.late_error is not None:
                raise self.late_error


@pytest.fixture
async def store(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Store]:
    """Replace the signal table and let every write end after the test."""
    table = _Store()
    monkeypatch.setattr(signal_service, "store_signal", table.write)
    monkeypatch.setattr(signal_writes, "WRITE_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(signal_writes, "STOP_GRACE_SECONDS", 0.05)
    yield table
    await _recover(table)


async def _recover(table: _Store) -> None:
    """Bring the database back and wait until no write is left behind."""
    table.recovered.set()
    async with asyncio.timeout(PATIENCE):
        while signal_writes._left_behind:
            await asyncio.sleep(0)


def _signal(strength: float, *, price: float = 100.0) -> StrategySignal:
    """Build a target for the traded instrument."""
    return StrategySignal(
        instrument="BTC-USD", side="buy", strength=strength, reason="test", price=price
    )


def _bar(hour: int) -> CandleData:
    """Build one closed hourly candle."""
    return CandleData(
        public_id="019dbb34-f439-77bd-afa8-ee5321d60307",
        timestamp=START + timedelta(hours=hour + 1),
        session_id="test",
        sequence_id=hour + 1,
        instrument="BTC-USD",
        exchange=ExchangeEnum.KRAKEN,
        timeframe="1h",
        open_at=START + timedelta(hours=hour),
        open=100.0,
        high=100.0,
        low=100.0,
        close=100.0,
        volume=1.0,
    )


def _strategy(
    exchange: OrderExchange = ExchangeEnum.PAPER, *, bars: int = 0
) -> tuple[_Strategy, list[SignalData]]:
    """Build a strategy with bars on its bus.

    Args:
        exchange: Venue of its signals.
        bars: Number of candles on the bus. A silent bus follows them.

    Returns:
        The strategy and the signals that it has published so far.
    """
    strategy = _Strategy(
        StrategyConfig(
            name="write_test",
            strategy_class="test",
            inputs=[TOPIC],
            outputs=["BTC-USD"],
            exchange=exchange,
            max_order_base_qty=1.0,
        )
    )
    published: list[SignalData] = []
    frames = [(TOPIC, _bar(hour).to_json().encode()) for hour in range(bars)]

    async def send(_topic: str, envelope: SignalData) -> None:
        published.append(envelope)

    async def receive() -> tuple[str, bytes]:
        if not frames:
            await asyncio.Event().wait()
        return frames.pop(0)

    strategy.msg_publisher = MagicMock(send=send, tracker=SequenceTracker())
    strategy.subscriber = MagicMock(recv_multipart=receive, close=AsyncMock())
    strategy._running = True
    return strategy, published


def _heartbeat(strategy: BaseStrategy) -> HeartbeatData:
    """Build the heartbeat that the strategy would send now."""
    return strategy._health_monitor.build_heartbeat_envelope(
        0, "system.heartbeats.strategy.write_test"
    )


async def _until(steps: list[SignalData] | list[str], count: int) -> None:
    """Wait until a list has grown to the given length."""
    async with asyncio.timeout(PATIENCE):
        while len(steps) < count:
            await asyncio.sleep(0.001)


async def _finish[T](task: asyncio.Task[T]) -> T:
    """Return the result of a task that must not wait for the hanging write."""
    done, _ = await asyncio.wait({task}, timeout=PATIENCE)
    assert done, "still waiting for the hanging write"
    return task.result()


def _run_apart[T](program: Coroutine[object, object, T]) -> T:
    """Run a program on an event loop of its own, which has to close in time.

    A loop that can't close would hang the test run, so it gets a daemon thread.
    The garbage collector skips the objects of earlier tests meanwhile. Late in a full
    run there are so many that one collection takes longer than the time limit.
    """
    results: list[T] = []
    process = threading.Thread(target=lambda: results.append(asyncio.run(program)), daemon=True)
    gc.freeze()
    try:
        process.start()
        process.join(PATIENCE)
    finally:
        gc.unfreeze()
    assert results, "the event loop could not close"
    return results[0]


async def test_bus_loop_goes_on_while_a_cancelled_write_never_ends(store: _Store) -> None:
    """The next bar doesn't wait for the database.

    Given: Two bars, and a first write whose cleanup hangs after its cancellation.
    When: The bus loop runs.
    Then: The second bar is published and stored while the first write still hangs.
    """
    strategy, published = _strategy(bars=2)
    store.hanging = 1
    strategy._listen_task = asyncio.create_task(strategy._listen_loop())
    await _until(store.stored, 1)
    assert store.stored == [published[1].public_id]
    assert store.started == [signal.public_id for signal in published]
    assert len(signal_writes._left_behind) == 1
    await _finish(asyncio.create_task(strategy.stop()))


@pytest.mark.parametrize(
    ("exchange", "strength"), [(ExchangeEnum.PAPER, 0.5), (ExchangeEnum.KRAKEN, 0.0)]
)
async def test_signal_that_is_already_out_only_logs_a_hung_write(
    store: _Store, caplog: pytest.LogCaptureFixture, exchange: OrderExchange, strength: float
) -> None:
    """Paper signals and live exits don't fail with their write.

    Given: A paper target or a live flat target, and a write that hangs.
    When: The signal is emitted.
    Then: It is published, and the log names the signal that wasn't stored in time.
    """
    strategy, published = _strategy(exchange)
    store.hanging = 1
    await _finish(asyncio.create_task(strategy.emit_signal(_signal(strength))))
    assert [signal.public_id for signal in published] == store.started
    assert f"signal {store.started[0]} was not stored within" in caplog.text


async def test_live_entry_is_refused_when_its_write_hangs(store: _Store) -> None:
    """A live position needs its stored proof in time.

    Given: A live target other than flat and a write that hangs.
    When: The signal is emitted.
    Then: It raises and nothing is published.
    """
    strategy, published = _strategy(ExchangeEnum.KRAKEN)
    store.hanging = 1
    with pytest.raises(RuntimeError, match="was not stored, so it is not published"):
        await _finish(asyncio.create_task(strategy.emit_signal(_signal(0.5))))
    assert len(store.started) == 1
    assert published == []


async def test_heartbeat_reports_a_hung_write_until_one_succeeds(store: _Store) -> None:
    """Operators see the hung write for as long as nothing is stored.

    Given: A healthy strategy.
    When: Two writes hang, one fails at once, and the next one succeeds.
    Then: The heartbeat warns with the time of the first one until the success.
    """
    strategy, _ = _strategy()
    assert _heartbeat(strategy).status == HealthStatusEnum.HEALTHY
    store.hanging = 2
    await strategy.emit_signal(_signal(0.5))
    first = _heartbeat(strategy)
    assert first.status == HealthStatusEnum.WARNING
    assert first.meta[DEGRADED_CODE_META_KEY] == DEGRADED_SIGNAL_WRITE_HUNG
    assert "signal write hung at" in str(first.meta[DEGRADED_REASON_META_KEY])

    strategy._signal_writes._hung_reason = "the first one"
    await strategy.emit_signal(_signal(0.5))
    store.failing = 1
    await strategy.emit_signal(_signal(0.5))
    assert _heartbeat(strategy).meta[DEGRADED_REASON_META_KEY] == "the first one"

    await strategy.emit_signal(_signal(0.5))
    recovered = _heartbeat(strategy)
    assert recovered.status == HealthStatusEnum.HEALTHY
    assert DEGRADED_CODE_META_KEY not in recovered.meta
    assert DEGRADED_REASON_META_KEY not in recovered.meta


async def test_hung_write_is_not_reported_forever(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A strategy that rarely signals becomes healthy again after a slow write.

    Given: A strategy whose write hung.
    When: Another one hangs just before two hours are over, and then nothing is
        written for two hours.
    Then: The first time stays until then, and the heartbeat is healthy again. A
        later hung write is reported with its own time.
    """
    clock = 1_000_000.0
    monkeypatch.setattr(signal_writes, "time", MagicMock(monotonic=lambda: clock))
    strategy, _ = _strategy()
    store.hanging = 3
    await strategy.emit_signal(_signal(0.5))
    strategy._signal_writes._hung_reason = "the first one"
    clock += signal_writes.HUNG_REPORT_SECONDS - 1
    assert _heartbeat(strategy).meta[DEGRADED_REASON_META_KEY] == "the first one"

    await strategy.emit_signal(_signal(0.5))
    clock += signal_writes.HUNG_REPORT_SECONDS - 1
    assert _heartbeat(strategy).meta[DEGRADED_REASON_META_KEY] == "the first one"
    clock += 1
    healthy = _heartbeat(strategy)
    assert healthy.status == HealthStatusEnum.HEALTHY
    assert DEGRADED_CODE_META_KEY not in healthy.meta

    await strategy.emit_signal(_signal(0.5))
    assert "signal write hung at" in str(_heartbeat(strategy).meta[DEGRADED_REASON_META_KEY])


async def test_own_problem_keeps_its_code_beside_a_hung_write(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A hung write never hides an unprotected position.

    Given: A strategy that reports an unsettled exit itself.
    When: A write hangs too.
    Then: The heartbeat keeps the code of the exit and names both problems.
    """
    strategy, _ = _strategy()
    monkeypatch.setattr(_Strategy, "degraded_reason", "exit not settled")
    monkeypatch.setattr(_Strategy, "degraded_code", DEGRADED_EXIT_UNSETTLED)
    store.hanging = 1
    await strategy.emit_signal(_signal(0.5))
    meta = _heartbeat(strategy).meta
    assert meta[DEGRADED_CODE_META_KEY] == DEGRADED_EXIT_UNSETTLED
    assert str(meta[DEGRADED_REASON_META_KEY]).startswith("exit not settled; signal write hung")


async def test_stop_does_not_wait_for_a_hung_write(store: _Store) -> None:
    """A dead database connection can't hold up the shutdown.

    Given: A bus loop inside a write that hangs, before its time limit.
    When: The strategy stops.
    Then: It has stopped although the write still hangs, and reports no hung write.
    """
    strategy, _ = _strategy(bars=1)
    store.hanging = 1
    strategy._listen_task = asyncio.create_task(strategy._listen_loop())
    await _until(store.started, 1)
    await _finish(asyncio.create_task(strategy.stop()))
    assert strategy._listen_task.done()
    assert len(signal_writes._left_behind) == 1
    assert strategy._signal_writes.hung_reason is None


async def test_stop_waits_for_a_healthy_cleanup(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stop still lets a cancelled write return its connection.

    Given: A write that needs a few steps for its cleanup.
    When: The strategy stops during the write.
    Then: The cleanup is complete when the stop returns.
    """
    strategy, _ = _strategy(bars=1)
    steps: list[str] = []

    async def write(*_args: object, **_kwargs: object) -> str:
        steps.append("write")
        try:
            await asyncio.Event().wait()
        finally:
            for _ in range(5):
                await asyncio.sleep(0)
            steps.append("clean")
        return ""

    monkeypatch.setattr(signal_service, "store_signal", write)
    monkeypatch.setattr(signal_writes, "STOP_GRACE_SECONDS", PATIENCE)
    strategy._listen_task = asyncio.create_task(strategy._listen_loop())
    await _until(steps, 1)
    await _finish(asyncio.create_task(strategy.stop()))
    assert steps == ["write", "clean"]


@pytest.mark.parametrize("late_error", [None, ConnectionResetError("server closed")])
async def test_outcome_of_a_late_write_is_consumed(
    store: _Store, caplog: pytest.LogCaptureFixture, late_error: Exception | None
) -> None:
    """The event loop never reports a write that was left behind.

    Given: A write that ran out of time.
    When: The database comes back and the write ends, with or without an error.
    Then: An error is logged once, and no unretrieved exception is reported.
    """
    reported: list[str] = []
    asyncio.get_running_loop().set_exception_handler(
        lambda _loop, context: reported.append(str(context["message"]))
    )
    strategy, _ = _strategy()
    store.hanging = 1
    store.late_error = late_error
    await strategy.emit_signal(_signal(0.5))
    caplog.clear()
    await _recover(store)
    gc.collect()
    assert reported == []
    expected = 0 if late_error is None else 1
    assert caplog.text.count("cancelled signal write ended with ConnectionResetError") == expected


def test_write_left_behind_outlives_its_strategy(monkeypatch: pytest.MonkeyPatch) -> None:
    """The garbage collector can't destroy a write that nobody else refers to.

    Given: A write whose cleanup waits for something that only it knows.
    When: Its strategy is gone and the garbage collector runs.
    Then: The write is still there, and the event loop reports no destroyed task.
    """
    reported: list[str] = []
    steps: list[str] = []

    async def write(*_args: object, **_kwargs: object) -> str:
        try:
            await asyncio.Event().wait()
        finally:
            steps.append("clean")
            await asyncio.Event().wait()
        return ""

    async def program() -> int:
        asyncio.get_running_loop().set_exception_handler(
            lambda _loop, context: reported.append(str(context["message"]))
        )
        strategy, _ = _strategy()
        await strategy.emit_signal(_signal(0.5))
        await _until(steps, 1)
        del strategy
        gc.collect()
        return len(signal_writes._left_behind)

    monkeypatch.setattr(signal_service, "store_signal", write)
    monkeypatch.setattr(signal_writes, "WRITE_TIMEOUT_SECONDS", 0.05)
    assert _run_apart(program()) == 1
    assert reported == []


def test_event_loop_can_close_while_a_write_hangs(monkeypatch: pytest.MonkeyPatch) -> None:
    """The process can end although a write never cleaned up.

    Given: A write that cleans up in a task of its own and waits for it whatever
        happens, as SQLAlchemy's sessions do, on a connection that is dead.
    When: The strategy stops and the program ends.
    Then: The event loop closes, because the cleanup had already begun and so gets
        the last cancellation too.
    """

    async def write(*_args: object, **_kwargs: object) -> str:
        try:
            await asyncio.Event().wait()
        finally:
            cleanup = asyncio.create_task(asyncio.Event().wait())
            while not cleanup.done():
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.shield(cleanup)
        return ""

    async def program() -> int:
        strategy, published = _strategy(bars=1)
        strategy._listen_task = asyncio.create_task(strategy._listen_loop())
        await _until(published, 1)
        await strategy.stop()
        return len(signal_writes._left_behind)

    monkeypatch.setattr(signal_service, "store_signal", write)
    monkeypatch.setattr(signal_writes, "STOP_GRACE_SECONDS", 0.05)
    assert _run_apart(program()) == 1
    assert signal_writes._left_behind == {}


async def test_backtest_candles_store_nothing_and_start_no_task(store: _Store) -> None:
    """Backtests don't pay for the time limit.

    Given: A strategy that repeats its targets, on the entry point of the backtests.
    When: It handles several candles and stops.
    Then: It returns its signals without a write and without a task.
    """
    strategy, published = _strategy()
    tasks = asyncio.all_tasks()
    for hour in range(3):
        assert len(await strategy._handle_candle_data("BTC-USD", _bar(hour).to_json())) == 1
    await strategy.stop()
    assert store.started == []
    assert published == []
    assert asyncio.all_tasks() == tasks
