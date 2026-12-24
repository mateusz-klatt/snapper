"""A late clean-up of a replaced candle stream must not stop the stream that replaced it.

A candle consumer that fails is restarted with a new stream. The raised error can
keep the failed consumer's stream alive until a garbage collection, so its clean-up
may run long after the new stream started. Before streams owned their producer,
that clean-up stopped the new one and no live candle was built again.
"""

import asyncio
import gc
from collections.abc import AsyncGenerator
from datetime import UTC
from datetime import datetime
from functools import partial
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.config.app import AppSettings
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.contracts import TradeUpdate
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken_equities import (
    KrakenEquitiesExchangeClient,
)
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreak
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreakReason
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleItem
from snapper.messaging.publishers import base as publisher_base
from snapper.messaging.publishers.kraken import KrakenMarketDataPublisher

_MINUTE = datetime(2026, 12, 18, 10, 45, tzinfo=UTC)


def _candle() -> CandleUpdate:
    """Build one completed candle to put on a stream.

    Returns:
        A one-minute candle.
    """
    return CandleUpdate(
        symbol="BTC-USD",
        open=1.0,
        high=1.0,
        low=1.0,
        close=1.0,
        vwap=1.0,
        trades=1,
        volume=1.0,
        interval_begin=_MINUTE,
        interval=60,
    )


def _trade() -> TradeUpdate:
    """Build one live trade.

    Returns:
        A trade inside the test minute.
    """
    return TradeUpdate(
        symbol="BTC-USD",
        side="buy",
        price=1.0,
        quantity=1.0,
        ord_type="market",
        trade_id="1",
        timestamp=_MINUTE,
    )


def _settings() -> AppSettings:
    """Return the settings a trade-built Spot stream reads.

    Returns:
        Settings with the trade-built candle source.
    """
    settings = MagicMock(spec=AppSettings)
    settings.spot_candle_source = "trade_built"
    settings.trade_built_finalize_grace_seconds = 12
    return cast(AppSettings, settings)


def _spot_client() -> KrakenExchangeClient:
    """Return a Spot client that never connects.

    Returns:
        A client with the trade-built settings.
    """
    client = KrakenExchangeClient()
    client.settings = _settings()
    return client


def _spot_stream(client: KrakenExchangeClient) -> AsyncGenerator[TradeCandleItem]:
    """Open one trade-built stream.

    Args:
        client: Spot client that owns the producer.

    Returns:
        The stream, not started yet.
    """
    return cast(AsyncGenerator[TradeCandleItem], client.subscribe_trade_built_stream(["BTC-USD"]))


@pytest.mark.asyncio
async def test_closing_a_replaced_spot_stream_keeps_the_new_one_running() -> None:
    """Only the newest Spot stream may switch trade folding off.

    Given: A Spot stream that was replaced by a second one.
    When: The first is closed late, and then the second is closed.
    Then: The first leaves the flag and the producer alone, and the second stops both.
    """
    client = _spot_client()
    first = _spot_stream(client)
    client._trade_built_candle_queue.put_nowait(_candle())
    await anext(first)
    second = _spot_stream(client)
    client._trade_built_candle_queue.put_nowait(_candle())
    await anext(second)

    await first.aclose()

    assert client._trade_built_candles_enabled is True
    assert client.trade_candle_producer_alive() is True

    await second.aclose()

    assert client._trade_built_candles_enabled is False
    assert client.trade_candle_producer_alive() is False


@pytest.mark.asyncio
async def test_a_spot_stream_opened_after_a_stop_reports_the_lost_trades() -> None:
    """Minutes whose trades were not folded are never published as complete.

    Given: A Spot stream that folded a trade and was then closed.
    When: A new stream is opened.
    Then: It first yields a reset break, and the builder holds nothing from before.
    """
    client = _spot_client()
    first = _spot_stream(client)
    client._trade_built_candle_queue.put_nowait(_candle())
    await anext(first)
    client._fold_observed_trade_candle(_trade())
    await first.aclose()

    second = _spot_stream(client)
    item = await anext(second)
    await second.aclose()

    assert isinstance(item, TradeCandleBreak)
    assert item.reason is TradeCandleBreakReason.RESET
    assert client._trade_built_candle_builder.update_count == 0


@pytest.mark.asyncio
async def test_a_failed_consumer_collected_late_does_not_stop_live_candles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The supervised candle consumer survives a failure whose error is freed late.

    Given: A consumer whose first item fails, with the error still referenced.
    When: The consumer has restarted, and then the error is freed and collected.
    Then: Trades are still folded, the producer runs, and the next item is consumed.
    """
    monkeypatch.setattr(publisher_base, "_CONSUMER_RESTART_BACKOFF_S", 0.0)
    publisher = KrakenMarketDataPublisher(symbols=["BTC-USD"])
    publisher.settings = _settings()
    client = _spot_client()
    publisher._exchange_client = client
    publisher.running = True
    held: list[RuntimeError] = []
    consumed = asyncio.Queue[int]()
    count = 0

    async def _handle(*_args: object) -> bool:
        """Fail on the first item and accept every later one.

        Args:
            _args: Stream item and its labels.

        Returns:
            True, so the consumer goes on.

        Raises:
            RuntimeError: On the first item.
        """
        nonlocal count
        count += 1
        consumed.put_nowait(count)
        if count == 1:
            held.append(RuntimeError("identity read failed"))
            raise held[0]
        return True

    monkeypatch.setattr(publisher, "_handle_candle_stream_item", _handle)
    monkeypatch.setattr(publisher, "_sweep_completed_minute", AsyncMock())
    consumer = asyncio.create_task(
        publisher._supervise_consumer(
            "candle:1m", partial(publisher._candle_loop, ["BTC-USD"], "1m")
        )
    )
    async with asyncio.timeout(10):
        client._trade_built_candle_queue.put_nowait(_candle())
        assert await consumed.get() == 1
        client._trade_built_candle_queue.put_nowait(_candle())
        assert await consumed.get() >= 2

        held.clear()
        gc.collect()
        await asyncio.sleep(0.05)

        assert client._trade_built_candles_enabled is True
        assert client.trade_candle_producer_alive() is True
        seen = count
        client._trade_built_candle_queue.put_nowait(_candle())
        while count <= seen:
            await consumed.get()

    publisher.running = False
    consumer.cancel()
    await asyncio.gather(consumer, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("client_type", [KrakenFuturesExchangeClient, KrakenEquitiesExchangeClient])
async def test_closing_a_replaced_derivatives_stream_keeps_the_aggregator(
    client_type: type[KrakenFuturesExchangeClient | KrakenEquitiesExchangeClient],
) -> None:
    """The Futures and Equities aggregators follow the same rule.

    Given: A candle stream that was replaced by a second one.
    When: The first is closed late, and then the second is closed.
    Then: The aggregator survives the first and stops with the second.

    Args:
        client_type: Exchange client under test.
    """
    client = client_type()
    first = cast(AsyncGenerator[CandleUpdate], client.subscribe_candles(["X"], "1m"))
    client._candle_queue.put_nowait(_candle())
    await anext(first)
    second = cast(AsyncGenerator[CandleUpdate], client.subscribe_candles(["X"], "1m"))
    client._candle_queue.put_nowait(_candle())
    await anext(second)
    task = client._candle_aggregator_task
    assert task is not None

    await first.aclose()

    assert client._candle_aggregator_task is task
    assert not task.done()

    await second.aclose()

    assert client._candle_aggregator_task is None
    assert task.cancelled()


@pytest.mark.asyncio
async def test_minutes_count_as_complete_only_with_an_answer_newer_than_the_builder() -> None:
    """A builder that wasn't fed yet, or was replaced, can't vouch for an older answer.

    Given: A client whose trade stream Kraken confirmed at 21:00:30.
    When: The candle stream is opened before the answer, opened again by a second
        consumer, and the builder is replaced.
    Then: Nothing is complete before the first opening, the second consumer changes
        nothing, and after the replacement only a new answer proves a minute.
    """
    client = _spot_client()
    answered_at = datetime(2026, 12, 23, 21, 0, 30, tzinfo=UTC)

    def answer(sent_at: datetime) -> None:
        """Let Kraken confirm the trade stream."""
        client._health_tracker.mark_confirmed("trade", "BTC/USD", venue_time=sent_at)

    answer(answered_at)
    starts = [client._trade_minutes_complete_from("BTC/USD")]
    first = _spot_stream(client)
    client._trade_built_candle_queue.put_nowait(_candle())
    await anext(first)
    starts.append(client._trade_minutes_complete_from("BTC/USD"))
    answer(answered_at)
    starts.append(client._trade_minutes_complete_from("BTC/USD"))
    second = _spot_stream(client)
    client._trade_built_candle_queue.put_nowait(_candle())
    await anext(second)
    starts.append(client._trade_minutes_complete_from("BTC/USD"))
    client.reset_trade_candle_epoch()
    starts.append(client._trade_minutes_complete_from("BTC/USD"))
    answer(answered_at.replace(minute=8))
    starts.append(client._trade_minutes_complete_from("BTC/USD"))
    await first.aclose()
    await second.aclose()

    one = datetime(2026, 12, 23, 21, 1, tzinfo=UTC)
    assert starts == [None, None, one, one, None, one.replace(minute=9)]
