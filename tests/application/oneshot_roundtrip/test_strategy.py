"""Strategy construction, price gates, and publication."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import select

from snapper.application.oneshot_roundtrip.records import AdvanceResult
from snapper.application.oneshot_roundtrip.records import PublishedSignal
from snapper.application.oneshot_roundtrip.records import RoundtripStoreError
from snapper.application.process_manager.registry import get_registered_processes
from snapper.cli.app import _REGISTERED_STRATEGIES
from snapper.core.types import ExchangeEnum
from snapper.data.models import VenueAccountState
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import SignalData
from snapper.messaging.schemas.data import TickData
from snapper.messaging.schemas.data import TradeData
from snapper.strategies.base import BaseStrategy
from snapper.strategies.factory import StrategyFactory
from snapper.strategies.models import StrategyConfig
from snapper.strategies.oneshot_roundtrip import OneShotRoundtrip
from snapper.strategies.oneshot_roundtrip import _live_market_input
from snapper.strategies.oneshot_roundtrip import _mid
from snapper.strategies.oneshot_roundtrip import _poll_interval
from snapper.strategies.oneshot_roundtrip import _positive_price
from snapper.strategies.oneshot_roundtrip import configured_quantity
from snapper.strategies.rsi import RSIReversion
from tests.application.oneshot_roundtrip.support import INSTRUMENT
from tests.application.oneshot_roundtrip.support import NAME
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import OPERATOR
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import journal


def _always_tradeable(symbol: str, exchange: str) -> bool:
    """Treat every fixture instrument as tradeable."""
    del symbol, exchange
    return True


def _config() -> StrategyConfig:
    """Return a valid Kraken configuration for the fixture scope."""
    return StrategyConfig(
        name=NAME,
        strategy_class="OneShotRoundtrip",
        inputs=[f"market.kraken.{INSTRUMENT}.ticks", f"market.kraken.{INSTRUMENT}.trades"],
        outputs=[INSTRUMENT],
        exchange=ExchangeEnum.KRAKEN,
        params={"quantity": float(QUANTITY)},
        wallet_public_id=WALLET,
        operator_public_id=OPERATOR,
        max_order_base_qty=float(QUANTITY),
    )


def _strategy(monkeypatch: pytest.MonkeyPatch) -> OneShotRoundtrip:
    """Build the strategy with tradeable instruments and quiet sockets."""
    monkeypatch.setattr("snapper.strategies.models.is_tradeable", _always_tradeable)

    async def start(self: BaseStrategy) -> None:
        self._running = True

    async def stop(self: BaseStrategy) -> None:
        self._running = False

    monkeypatch.setattr(BaseStrategy, "start", start)
    monkeypatch.setattr(BaseStrategy, "stop", stop)
    return OneShotRoundtrip(_config())


def _bind(monkeypatch: pytest.MonkeyPatch, repo: SQLAlchemyRepository) -> None:
    """Point the strategy at the fixture repository."""
    monkeypatch.setattr("snapper.strategies.oneshot_roundtrip.get_repository", lambda url: repo)


async def _arm(strategy: OneShotRoundtrip) -> PublishedSignal:
    """Remember a fresh tick and return an envelope for that price."""
    fresh = datetime.now(UTC)
    strategy._clock = lambda: fresh + timedelta(seconds=2)
    await strategy.on_tick(INSTRUMENT, _tick(fresh))
    return _committed(fresh)


def _committed(when: datetime) -> PublishedSignal:
    """Return one committed envelope for the fixture scope."""
    return PublishedSignal(
        str(uuid7()),
        "session",
        3,
        "buy",
        float(QUANTITY),
        "oneshot-buy",
        100.0,
        when,
        "kraken",
        INSTRUMENT,
        WALLET,
        OPERATOR,
        when,
    )


def _tick(
    when: datetime,
    last: float | None = 100.0,
    bid: float | None = None,
    ask: float | None = 100.0,
) -> TickData:
    """Return one live tick."""
    return TickData(
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=when,
        session_id="ticks",
        instrument=INSTRUMENT,
        exchange="kraken",
        volume=1.0,
        last=last,
        bid=bid,
        ask=ask,
        source_at=when,
    )


def test_quantity_interval_and_input_parsers_reject_bad_values() -> None:
    """Parsers accept only finite live inputs and a positive bounded quantity.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Parsers accept only finite live inputs and a positive bounded quantity.
    """
    assert configured_quantity(1) == Decimal(1)
    assert configured_quantity(float(QUANTITY)) == QUANTITY
    with pytest.raises(ValueError, match="number"):
        configured_quantity(True)
    with pytest.raises(ValueError, match="number"):
        configured_quantity("0.00006")
    with pytest.raises(ValueError, match="finite"):
        configured_quantity(float("nan"))
    with pytest.raises(ValueError, match="greater than zero"):
        configured_quantity(0)
    with pytest.raises(ValueError, match="at most one"):
        configured_quantity(2)
    assert _poll_interval(None) == 1.0
    assert _poll_interval(0.25) == 0.25
    with pytest.raises(ValueError, match="number"):
        _poll_interval(True)
    with pytest.raises(ValueError, match="positive"):
        _poll_interval(0)
    with pytest.raises(ValueError, match="positive"):
        _poll_interval(float("nan"))
    assert _live_market_input(f"market.kraken.{INSTRUMENT}.ticks", INSTRUMENT, "kraken") is True
    assert _live_market_input(f"market.kraken.{INSTRUMENT}.trades", INSTRUMENT, "kraken") is True
    assert _live_market_input(f"market.replay.kraken.{INSTRUMENT}.ticks", INSTRUMENT, "kraken") is (
        False
    )
    assert _live_market_input("market.kraken.ETH-EUR.ticks", INSTRUMENT, "kraken") is False
    assert _live_market_input(f"market.paper.kraken.{INSTRUMENT}.ticks", INSTRUMENT, "kraken") is (
        False
    )
    assert _positive_price(None) is None
    assert _positive_price(float("nan")) is None
    assert _positive_price(0) is None
    assert _positive_price(100.0) == 100.0
    assert _mid(None, 1.0) is None
    assert _mid(1.0, 3.0) == 2.0


def test_constructor_rejects_a_scope_that_cannot_trade(monkeypatch: pytest.MonkeyPatch) -> None:
    """The strategy requires one Kraken output, a numeric cap, and live inputs.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: The strategy requires one Kraken output, a numeric cap, and live inputs.
    """
    monkeypatch.setattr("snapper.strategies.models.is_tradeable", _always_tradeable)
    paper = _config()
    paper.exchange = ExchangeEnum.PAPER
    with pytest.raises(ValueError, match="one Kraken instrument"):
        OneShotRoundtrip(paper)
    two = _config()
    two.outputs = [INSTRUMENT, "ETH-EUR"]
    with pytest.raises(ValueError, match="one Kraken instrument"):
        OneShotRoundtrip(two)
    wrong = _config()
    wrong.inputs = ["market.kraken.ETH-EUR.ticks"]
    with pytest.raises(ValueError, match="live ticks or trades"):
        OneShotRoundtrip(wrong)
    small = _config()
    small.max_order_base_qty = 0.00001
    with pytest.raises(ValueError, match="at least the configured quantity"):
        OneShotRoundtrip(small)
    huge = _config()
    huge.max_order_base_qty = 10**80
    with pytest.raises(ValueError, match="does not fit"):
        OneShotRoundtrip(huge)
    flagged = _config()
    flagged.max_order_base_qty = True
    with pytest.raises(ValueError, match="must be a number"):
        OneShotRoundtrip(flagged)
    text = _config()
    text.max_order_base_qty = "0.00006"
    with pytest.raises(ValueError, match="must be a number"):
        OneShotRoundtrip(text)
    fast = _config()
    fast.params = {"quantity": float(QUANTITY), "poll_interval_seconds": 0.5}
    assert OneShotRoundtrip(fast)._poll_interval == 0.5
    broken = _config()
    broken.params = {"quantity": float("nan")}
    with pytest.raises(ValueError, match="finite"):
        OneShotRoundtrip(broken)


def test_registry_excludes_the_strategy_from_backtests() -> None:
    """The class is registered, disabled, and unavailable to backtests.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: The class is registered, disabled, and unavailable to backtests.
    """
    entry = get_registered_processes()["oneshot_roundtrip"]
    assert entry.enabled is False
    assert "oneshotroundtrip" in entry.tags
    assert OneShotRoundtrip in _REGISTERED_STRATEGIES
    assert RSIReversion.__name__ in StrategyFactory.backtest_names()
    assert "OneShotRoundtrip" not in StrategyFactory.backtest_names()
    assert StrategyFactory.require_backtest_class("RSIReversion") == "RSIReversion"
    with pytest.raises(ValueError, match="not available for backtests"):
        StrategyFactory.require_backtest_class("OneShotRoundtrip")
    with pytest.raises(ValueError, match="Unknown strategy class 'missing'"):
        StrategyFactory.require_backtest_class("missing")
    saved = dict(StrategyFactory.STRATEGY_CLASSES)
    StrategyFactory.STRATEGY_CLASSES.clear()
    try:
        assert StrategyFactory.backtest_names() == []
        with pytest.raises(ValueError, match="none registered"):
            StrategyFactory.require_backtest_class("missing")
    finally:
        StrategyFactory.STRATEGY_CLASSES.clear()
        StrategyFactory.STRATEGY_CLASSES.update(saved)


async def test_callbacks_keep_only_a_fresh_output_price(monkeypatch: pytest.MonkeyPatch) -> None:
    """Ticks and trades update the snapshot, and only a fresh live price is used.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Ticks and trades update the snapshot, and only a fresh live price is used.
    """
    strategy = _strategy(monkeypatch)
    started = datetime.now(UTC)
    strategy._clock = lambda: started + timedelta(seconds=2)
    await strategy.on_tick("ETH-EUR", _tick(started))
    assert strategy._price is None
    await strategy.on_tick(INSTRUMENT, _tick(started, last=None))
    assert strategy._price is None
    await strategy.on_tick(INSTRUMENT, _tick(started, last=None, bid=99.0, ask=101.0))
    assert strategy._request().price == 100.0
    await strategy.on_trade(
        INSTRUMENT,
        TradeData(
            sequence_id=1,
            public_id=str(uuid7()),
            timestamp=started,
            session_id="trades",
            instrument=INSTRUMENT,
            exchange="kraken",
            price=0.0,
            volume=1.0,
        ),
    )
    assert strategy._request().price == 100.0
    await strategy.on_trade(
        INSTRUMENT,
        TradeData(
            sequence_id=2,
            public_id=str(uuid7()),
            timestamp=started,
            session_id="trades",
            instrument=INSTRUMENT,
            exchange="kraken",
            price=105.0,
            volume=1.0,
            executed_at=started,
        ),
    )
    assert strategy._request().price == 105.0
    delayed = _tick(started)
    delayed.is_delayed = True
    await strategy.on_tick(INSTRUMENT, delayed)
    assert strategy._price is not None and strategy._request().price is None
    replay = _tick(started)
    replay.replay_window_start = started
    await strategy.on_tick(INSTRUMENT, replay)
    assert strategy._request().price is None
    await strategy.on_tick(INSTRUMENT, _tick(started + timedelta(seconds=5)))
    assert strategy._request().price is None
    await strategy.on_tick(INSTRUMENT, _tick(started - timedelta(seconds=20)))
    assert strategy._request().price is None
    await strategy.reset()
    assert strategy._price is None
    assert strategy.reasserts_targets() is False
    assert strategy.required_candle_history() == 0
    strategy.msg_publisher = None
    assert strategy._request().allow_publish is False
    assert strategy._signal_ids().session_id


async def test_start_requires_identity_repository_and_spec(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Start refuses a missing wallet, a foreign repository, and a missing spec.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Start refuses a missing wallet, a foreign repository, and a missing spec.
    """
    monkeypatch.setattr("snapper.strategies.models.is_tradeable", _always_tradeable)
    bare = _config()
    bare.wallet_public_id = ""
    with pytest.raises(ValueError, match="wallet and an operator"):
        await OneShotRoundtrip(bare).start()
    quiet = _config()
    quiet.operator_public_id = ""
    with pytest.raises(ValueError, match="wallet and an operator"):
        await OneShotRoundtrip(quiet).start()
    strategy = _strategy(monkeypatch)
    monkeypatch.setattr("snapper.strategies.oneshot_roundtrip.get_repository", lambda url: object())
    with pytest.raises(ValueError, match="SQL repository"):
        await strategy.start()
    _bind(monkeypatch, repo)

    async def missing(session: object, request: object) -> None:
        del session, request
        return None

    monkeypatch.setattr("snapper.strategies.oneshot_roundtrip.active_spec", missing)
    with pytest.raises(ValueError, match="spot minimum and increment"):
        await strategy.start()


async def test_start_supervises_and_stop_joins_the_poll(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Start creates the poll, and stop joins it before returning.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Start creates the poll, and stop joins it before returning.
    """
    strategy = _strategy(monkeypatch)
    _bind(monkeypatch, repo)
    await strategy.start()
    task = strategy._poll_task
    assert task is not None and not task.done()
    await strategy.stop()
    assert task.done()
    await strategy.stop()
    idle = _strategy(monkeypatch)
    await idle.stop()


async def test_missing_venue_time_and_price_are_not_fresh(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A tick without venue time and a missing snapshot do not publish.

    Given: A strategy that already holds one fresh price.
    When: A tick arrives without venue time and the stored snapshot is cleared.
    Then: The fresh price remains, and the cleared snapshot is not fresh.
    """
    strategy = _strategy(monkeypatch)
    fresh = datetime.now(UTC)
    strategy._clock = lambda: fresh + timedelta(seconds=2)
    await strategy.on_tick(INSTRUMENT, _tick(fresh))
    silent = _tick(fresh)
    silent.source_at = None
    await strategy.on_tick(INSTRUMENT, silent)
    assert strategy._request().price == 100.0
    envelope = _committed(fresh)
    strategy._price = None
    assert strategy._price_is_fresh(envelope) is False


async def test_poll_refuses_a_non_order_venue(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A committed envelope for a venue that cannot take orders is not published.

    Given: A fresh Kraken price and an envelope whose exchange cannot place an order.
    When: The poll returns that envelope.
    Then: Nothing is sent.
    """
    strategy = _strategy(monkeypatch)
    _bind(monkeypatch, repo)
    refused = replace(await _arm(strategy), exchange="polygon")
    sent: list[SignalData] = []

    async def claimed(repository: object, request: object) -> AdvanceResult:
        del repository, request
        return AdvanceResult(refused, "buy_sent", None)

    async def send(topic: str, payload: SignalData) -> None:
        del topic
        sent.append(payload)

    publisher = type("Publisher", (), {"tracker": SequenceTracker()})()
    publisher.send = send
    strategy.msg_publisher = publisher
    monkeypatch.setattr("snapper.strategies.oneshot_roundtrip.advance_oneshot", claimed)
    await strategy._poll_once()
    assert sent == []


async def test_poll_publishes_only_the_committed_envelope(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A committed envelope is published once, and a lost publish is not retried.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A committed envelope is published once, and a lost publish is not retried.
    """
    strategy = _strategy(monkeypatch)
    _bind(monkeypatch, repo)

    async def done(repository: object, request: object) -> AdvanceResult:
        del repository, request
        return AdvanceResult(None, "done", "success")

    monkeypatch.setattr("snapper.strategies.oneshot_roundtrip.advance_oneshot", done)
    await strategy._poll_once()
    await strategy._poll_once()
    assert strategy._logged_done is True
    envelope = await _arm(strategy)
    sent: list[SignalData] = []

    async def claimed(repository: object, request: object) -> AdvanceResult:
        del repository, request
        return AdvanceResult(envelope, "buy_sent", None)

    async def send(topic: str, payload: SignalData) -> None:
        del topic
        sent.append(payload)

    tracker = SequenceTracker()
    publisher = type("Publisher", (), {"tracker": tracker})()
    publisher.send = send
    strategy.msg_publisher = publisher
    monkeypatch.setattr("snapper.strategies.oneshot_roundtrip.advance_oneshot", claimed)
    await strategy._poll_once()
    assert [item.public_id for item in sent] == [envelope.public_id]
    strategy.msg_publisher = None
    await strategy._poll_once()

    async def broken(topic: str, payload: SignalData) -> None:
        del topic, payload
        raise RuntimeError("bus down")

    broken_publisher = type("Publisher", (), {"tracker": tracker})()
    broken_publisher.send = broken
    strategy.msg_publisher = broken_publisher
    await strategy._poll_once()

    async def failed(repository: object, request: object) -> AdvanceResult:
        del repository, request
        raise RoundtripStoreError("store")

    monkeypatch.setattr("snapper.strategies.oneshot_roundtrip.advance_oneshot", failed)
    with pytest.raises(RoundtripStoreError):
        await strategy._poll_once()
    calls = 0

    async def once() -> None:
        nonlocal calls
        calls += 1
        strategy._running = False

    strategy._poll_once = once
    strategy._poll_interval = 0
    strategy._running = True
    await strategy._poll_loop()
    assert calls == 1


async def test_live_tick_ask_propagates_and_blocks_underfunded_claim(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Preserve live TickData ask so an executable ask above reference blocks claim.

    Given: Free EUR sufficient for an 80,000 EUR ask, a last trade at that price,
        and a live tick with an 82,000 EUR ask.
    When: OneShotRoundtrip receives the tick, a newer trade, and polls.
    Then: The request retains the tick ask and refuses to claim or publish.
    """
    async with repo.session() as session:
        account = await session.scalar(select(VenueAccountState))
        assert account is not None
        account.balances_json = '[{"currency":"EUR","total":4.867392,"free":4.867392,"free_decimal":"4.867392","used":0}]'
        await session.commit()
    strategy = _strategy(monkeypatch)
    _bind(monkeypatch, repo)
    monkeypatch.setattr(
        "snapper.strategies.oneshot_roundtrip.datetime",
        SimpleNamespace(now=lambda _tz: NOW),
    )
    strategy._clock = lambda: NOW + timedelta(seconds=2)
    sent: list[SignalData] = []
    strategy.msg_publisher = SimpleNamespace(
        tracker=SequenceTracker(),
        send=AsyncMock(side_effect=lambda _topic, message: sent.append(message)),
    )
    await strategy.on_tick(INSTRUMENT, _tick(NOW, last=80_000.0, bid=79_999.0, ask=82_000.0))
    await strategy.on_tick(
        INSTRUMENT, _tick(NOW - timedelta(seconds=1), last=80_000.0, ask=80_000.0)
    )
    trade_at = NOW + timedelta(seconds=1)
    await strategy.on_trade(
        INSTRUMENT,
        TradeData(
            sequence_id=1,
            public_id=str(uuid7()),
            timestamp=trade_at,
            executed_at=trade_at,
            session_id="trades",
            instrument=INSTRUMENT,
            exchange="kraken",
            price=80_000.0,
            volume=1.0,
        ),
    )
    built = strategy._request()
    assert built is not None and built.ask_price == 82_000.0
    assert built.ask_source_at == NOW and built.price_source_at == trade_at
    await strategy._poll_once()
    assert sent == []
    assert await journal(repo) is None
    strategy._clock = lambda: NOW + timedelta(seconds=16)
    assert strategy._request().ask_price is None
