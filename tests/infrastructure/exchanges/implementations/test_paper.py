"""Tests for paper trading exchange client."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from types import SimpleNamespace
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from snapper.config.bootstrap import BootstrapSettingsLoader
from snapper.config.settings import get_bootstrap_settings
from snapper.core.types import ExchangeEnum
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import ActiveCandlePriceRow
from snapper.infrastructure.exchanges.contracts import AccountBalance
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import NativeBalanceEntry
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.contracts import TickerUpdate
from snapper.infrastructure.exchanges.implementations.paper import PaperExchangeClient
from snapper.infrastructure.exchanges.paper_fees import PaperFeeTerms
from tests.helpers.paper_fees import seed_paper_contract


async def _fake_resolve(symbols: list[str], exchange: str) -> list[str]:
    """Return deterministic instrument_public_ids for testing."""
    return [f"inst-{s.lower().replace('/', '-')}" for s in symbols]


class DummyRepo(SimpleNamespace):
    """Stub repository for paper exchange tests."""

    async def ensure_instrument(
        self,
        symbol_public_id: str,
        exchange: str,
        session_id: str,
        sequence_id: int,
        timestamp: datetime = datetime(2024, 1, 1, tzinfo=UTC),
    ) -> tuple[int, str]:
        """Insert or update instrument record."""
        return (1, "inst-pub-1")

    async def upsert_candles(self, rows: list[Any]) -> int:
        """Insert or update candle records."""
        return len(rows)

    async def get_market_snapshots(self, *args: Any, **kwargs: Any) -> list[Any]:
        """Retrieve market snapshots."""
        return []

    async def get_candles(self, *args: Any, **kwargs: Any) -> list[Any]:
        """Retrieve candle records."""
        return []


@pytest.mark.asyncio
async def test_connect_twice_warns(caplog: pytest.LogCaptureFixture) -> None:
    """Verify warning when connecting twice.

    Given: A paper exchange client,
    When: connect() is called twice,
    Then: Client remains running without error.
    """
    client = PaperExchangeClient()
    await client.connect()
    await client.connect()
    assert client._running


@pytest.mark.asyncio
async def test_disconnect_without_connect_is_noop() -> None:
    """Verify disconnect without prior connect is safe.

    Given: A paper exchange client not connected,
    When: disconnect() is called,
    Then: No error occurs.
    """
    client = PaperExchangeClient()
    await client.disconnect()


@pytest.mark.asyncio
async def test_create_order_requires_running() -> None:
    """Verify create_order requires client running.

    Given: A paper exchange client not connected,
    When: create_order() is called,
    Then: RuntimeError is raised.
    """
    client = PaperExchangeClient()
    market_buy_request = ExchangeOrderRequest(
        symbol="BTC/USD",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.MARKET,
        amount=1.0,
        client_order_id="coid-create-order-requires-running",
        price=None,
    )
    with pytest.raises(RuntimeError):
        await client.create_order(market_buy_request)


@pytest.mark.asyncio
async def test_simulate_fill_returns_when_not_running() -> None:
    """Verify simulate fill exits when client not running.

    Given: A paper exchange client not running,
    When: _simulate_fill() is called,
    Then: Method returns without error.
    """
    client = PaperExchangeClient()
    order = SimpleNamespace(id="o1")
    await client._simulate_fill(order)


def test_parse_interval_to_minutes_invalid() -> None:
    """Verify invalid interval parsing raises error.

    Given: A paper exchange client,
    When: _parse_interval_to_minutes() called with invalid format,
    Then: ValueError is raised.
    """
    client = PaperExchangeClient()
    with pytest.raises(ValueError):
        client._parse_interval_to_minutes("10x")


@pytest.mark.asyncio
async def test_subscribe_executions_requires_connection() -> None:
    """Verify subscribe_executions requires connection.

    Given: A paper exchange client not connected,
    When: subscribe_executions() is called,
    Then: RuntimeError is raised.
    """
    client = PaperExchangeClient()
    with pytest.raises(RuntimeError):
        async for _ in client.subscribe_executions():
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_get_balance_requires_connection() -> None:
    """Verify get_balance requires connection.

    Given: A paper exchange client not connected,
    When: get_balance() is called,
    Then: RuntimeError is raised.
    """
    client = PaperExchangeClient()
    with pytest.raises(RuntimeError):
        await client.get_balance()


@pytest.mark.asyncio
async def test_subscribe_ticker_requires_repository() -> None:
    """Verify subscribe_ticker requires repository.

    Given: A paper exchange client running without repository,
    When: subscribe_ticker() is called,
    Then: RuntimeError is raised.
    """
    client = PaperExchangeClient()
    client._running = True
    client.start_time = 0
    client.end_time = 1
    with pytest.raises(RuntimeError):
        async for _ in client.subscribe_ticker(["BTC/USD"]):
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_subscribe_ticker_requires_running_and_timerange() -> None:
    """Verify subscribe_ticker requires time range.

    Given: A paper client running without time range,
    When: subscribe_ticker() is called,
    Then: ValueError is raised.
    """
    client: Any = PaperExchangeClient(repository=DummyRepo())
    client.start_time = None
    client.end_time = None
    client._running = True
    with pytest.raises(ValueError):
        async for _ in client.subscribe_ticker(["BTC/USD"]):
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_disconnect_cancels_fill_task() -> None:
    """Verify disconnect cancels fill simulator task.

    Given: A running client with fill simulator task,
    When: disconnect() is called,
    Then: Fill simulator task is cancelled and cleared.
    """
    client = PaperExchangeClient()
    client._running = True
    task_a = asyncio.create_task(asyncio.sleep(0.5))
    task_b = asyncio.create_task(asyncio.sleep(0.5))
    client._fill_simulator_tasks.update({task_a, task_b})
    await client.disconnect()
    assert client._fill_simulator_tasks == set()
    assert task_a.cancelled()
    assert task_b.cancelled()


@pytest.mark.asyncio
async def test_simulate_fill_handles_queue_error() -> None:
    """Verify simulate fill handles queue errors gracefully.

    Given: A running client with an order and failing queue,
    When: _simulate_fill() encounters queue error,
    Then: Error is handled without crashing.
    """
    client = PaperExchangeClient(fill_delay=0)
    client._running = True
    order = ExchangeOrderSnapshot(
        id="order-1",
        client_order_id=None,
        symbol="BTC/USD",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.MARKET,
        amount=1.0,
        price=10.0,
        status=ExchangeOrderStatusEnum.OPEN,
        filled=0.0,
        remaining=1.0,
        timestamp=0.0,
        fee=None,
    )
    client._orders[order.id] = order
    client._execution_queue.put = AsyncMock(side_effect=RuntimeError("boom"))
    await client._simulate_fill(order)


def _market_order(price: float | None = None) -> ExchangeOrderSnapshot:
    """Build an OPEN market-order snapshot for fill-simulator tests."""
    return ExchangeOrderSnapshot(
        id="order-mkt-1",
        client_order_id=None,
        symbol="BTC-USD",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.MARKET,
        amount=0.01,
        price=price,
        status=ExchangeOrderStatusEnum.OPEN,
        filled=0.0,
        remaining=0.01,
        timestamp=0.0,
        fee=None,
    )


def _fill_candle(close: float, *, age: int = 0) -> ActiveCandlePriceRow:
    """Build a source candle whose age is relative to the simulator clock."""
    return {
        "candle_public_id": "source-candle",
        "instrument_public_id": "inst-btc-usd",
        "close": close,
        "open_at": datetime.now(UTC) - timedelta(seconds=age),
        "timestamp": datetime.now(UTC),
    }


@pytest.mark.parametrize("name", ["PAPER_FEE_BPS", "PAPER_FUTURES_FEE_BPS"])
@pytest.mark.parametrize("value", ["-1", "nan", "inf"])
def test_invalid_paper_fee(name: str, value: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Reject negative and non-finite paper fee settings.

    Given: An invalid rate in the environment,
    When: Bootstrap settings load,
    Then: Validation fails before any orders are accepted.
    """
    monkeypatch.setenv(name, value)
    with pytest.raises(ValidationError, match=name):
        BootstrapSettingsLoader(_env_file=None)


@pytest.mark.parametrize(
    ("venue", "rate"),
    [("kraken_futures", 0.0005), ("kraken", 0.008), ("walutomat", 0.008), (None, 0.008)],
)
def test_default_paper_fee_depends_on_the_venue(
    venue: str | None, rate: float, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Futures cost 5 basis points by default and everything else 80.

    Given: No paper fee in the environment,
    When: A venue's rate is read,
    Then: Only Kraken Futures gets the lower one, and an unknown venue the higher one.
    """
    for name in ("PAPER_FEE_BPS", "PAPER_FUTURES_FEE_BPS"):
        monkeypatch.delenv(name, raising=False)
    settings = BootstrapSettingsLoader(_env_file=None)
    assert settings.paper_fee_rate(venue) == pytest.approx(rate)


@pytest.mark.asyncio
@pytest.mark.parametrize("rate", ["0", "12.5"])
async def test_paper_fee_override(rate: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Honor fractional basis points and the fee-free setting.

    Given: A configured rate and a 1,000 EUR sell,
    When: The simulator fills the limit order,
    Then: The execution and snapshot agree and zero preserves the old fields.
    """
    monkeypatch.setenv("PAPER_FEE_BPS", rate)
    settings = BootstrapSettingsLoader(_env_file=None)
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", settings.paper_fee_bps)
    async with PaperExchangeClient(fill_delay=0) as client:
        order = await client.create_order(
            ExchangeOrderRequest(
                symbol="ETH/EUR",
                side=OrderSideEnum.SELL,
                type=ExchangeOrderTypeEnum.LIMIT,
                amount=0.5,
                price=2000.0,
                client_order_id="paper-fee-limit",
            )
        )
        fill = await anext(client.subscribe_executions())
        if rate == "0":
            assert fill.fees is None
            assert fill.fee_usd_equiv == 0.0
            assert order.fee is None
            assert order.fee_currency is None
        else:
            assert fill.fees == [ExecutionFeeBreakdown(asset="EUR", quantity=1.25)]
            assert fill.fee_usd_equiv is None
            assert order.fee == 1.25
            assert order.fee_currency == "EUR"


async def _priced_fill(client: PaperExchangeClient, symbol: str) -> ExecutionUpdate:
    """Submit a priced order and verify that it reaches a full fill."""
    order = await client.create_order(
        ExchangeOrderRequest(
            symbol=symbol,
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.MARKET,
            amount=2.0,
            price=500.0,
            client_order_id=f"fee-{len(client._orders)}",
        )
    )
    assert order.status == ExchangeOrderStatusEnum.OPEN
    execution = await anext(client.subscribe_executions())
    assert execution.order_id == order.id
    assert execution.exec_type == "trade"
    assert order.status == ExchangeOrderStatusEnum.CLOSED
    assert order.filled == 2.0
    return execution


@pytest.mark.asyncio
async def test_unknown_fee_currency_warns_once_per_symbol(monkeypatch: pytest.MonkeyPatch) -> None:
    """Accept non-pair orders even without metadata.

    Given: Bare tickers, wire names, venue suffixes and unrecognized pairs,
    When: Two orders for each symbol fill without a catalog,
    Then: Each symbol logs one warning and all fills keep the old fee fields.
    """
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 80.0)
    symbols = ["AAPL", "PF_XBTUSD", "MNQH7-CME", "CLM6-NYMEX", "BTC-USD-PERP", "X-XYZ", "-USD"]
    async with PaperExchangeClient(fill_delay=0) as client:
        with patch("snapper.infrastructure.exchanges.implementations.paper.logger.warning") as warn:
            for symbol in symbols:
                for _ in range(2):
                    fill = await _priced_fill(client, symbol)
                    assert fill.fees is None
                    assert fill.fee_usd_equiv == 0.0
            assert [call.args[1] for call in warn.call_args_list] == symbols


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("symbol", "quote"),
    [
        ("EUR-PLN", "PLN"),
        ("GBP/CHF", "CHF"),
        ("USD-ILS", "ILS"),
        ("SOL-USD1", "USD1"),
        ("ETH-EURC", "EURC"),
        ("ETH-BTC", "BTC"),
        ("btc-usdt", "USDT"),
    ],
)
async def test_paper_fee_known_pair_fallback(
    symbol: str, quote: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep charging FX, crypto crosses and stablecoin pairs on a failed lookup.

    Given: A pair with a known quote and a catalog outage,
    When: A priced order fills,
    Then: The fee uses the pair quote without claiming a USD equivalent.
    """
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 80.0)
    repo = MagicMock(spec=Repository)
    repo.session.side_effect = RuntimeError("offline")
    async with PaperExchangeClient(repository=repo, fill_delay=0) as client:
        fill = await _priced_fill(client, symbol)
        assert fill.fees == [ExecutionFeeBreakdown(asset=quote, quantity=8.0)]
        assert fill.fee_usd_equiv is None


@pytest.mark.asyncio
async def test_simulate_fill_market_order_uses_source_venue_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a market order fills at the freshest source-venue 1m close.

    Given: a running client whose paper instrument maps to a live source,
    When: _simulate_fill() runs for a priceless MARKET order,
    Then: The trade execution carries the candle close as both average
        and last price and charges the default fee on the resolved notional.
    """
    monkeypatch.delenv("PAPER_FEE_BPS", raising=False)
    settings = BootstrapSettingsLoader(_env_file=None)
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", settings.paper_fee_bps)
    repo = MagicMock(spec=Repository)
    repo.session.side_effect = RuntimeError("catalog offline")
    repo.resolve_source_instrument_public_id = AsyncMock(
        return_value={"valuation_public_id": "source-id", "is_paper": True, "mapped": True}
    )
    repo.get_active_latest_1m_candle_price = AsyncMock(return_value=_fill_candle(64000.0))
    client = PaperExchangeClient(repository=cast(Repository, repo), fill_delay=0)
    client._resolve_instrument_public_ids = AsyncMock(wraps=_fake_resolve)
    client._running = True
    order = _market_order()
    client._orders[order.id] = order
    await client._simulate_fill(order)
    execution = client._execution_queue.get_nowait()
    assert execution.exec_type == "trade"
    assert execution.average_price == 64000.0
    assert execution.last_price == 64000.0
    assert execution.fees == [ExecutionFeeBreakdown(asset="USD", quantity=5.12)]
    assert execution.fee_usd_equiv == 5.12
    assert order.price == 64000.0
    assert order.fee == 5.12
    assert order.fee_currency == "USD"
    assert order.status == ExchangeOrderStatusEnum.CLOSED
    assert order.filled == 0.01
    assert repo.get_active_latest_1m_candle_price.await_args is not None
    client._resolve_instrument_public_ids.assert_awaited_once_with(
        [order.symbol], ExchangeEnum.PAPER
    )
    repo.resolve_source_instrument_public_id.assert_awaited_once_with("inst-btc-usd")
    repo.get_active_latest_1m_candle_price.assert_awaited_once_with("source-id")


@pytest.mark.asyncio
@pytest.mark.parametrize("age", [None, 361])
async def test_simulate_fill_market_order_cancels_without_reference_price(age: int | None) -> None:
    """Verify an unpriceable market order is CANCELED, never zero-filled.

    Given: a running client with a missing or stale candle on the configured source,
    When: _simulate_fill() runs for a priceless MARKET order,
    Then: A canceled execution is queued, the order is CANCELED with
        its full amount remaining, and no 0.0-price fill exists.
    """
    repo = AsyncMock()
    repo.get_active_latest_1m_candle_price = AsyncMock(
        return_value=None if age is None else _fill_candle(64000.0, age=age)
    )
    client = PaperExchangeClient(
        repository=cast(Repository, repo), fill_delay=0, source_exchange=ExchangeEnum.KRAKEN
    )
    client._resolve_instrument_public_ids = AsyncMock(wraps=_fake_resolve)
    client._running = True
    order = _market_order()
    client._orders[order.id] = order
    await client._simulate_fill(order)
    execution = client._execution_queue.get_nowait()
    assert execution.exec_type == "canceled"
    assert execution.fees is None
    assert execution.order_status == ExchangeOrderStatusEnum.CANCELED
    assert execution.cum_qty == 0.0
    assert order.status == ExchangeOrderStatusEnum.CANCELED
    assert order.remaining == 0.01


@pytest.mark.asyncio
async def test_simulate_fill_market_order_cancels_without_repository() -> None:
    """Verify a repository-less client cancels priceless market orders.

    Given: A running client constructed without a repository,
    When: _simulate_fill() runs for a priceless MARKET order,
    Then: The order is CANCELED (no reference price is inventable).
    """
    client = PaperExchangeClient(fill_delay=0)
    client._running = True
    order = _market_order()
    client._orders[order.id] = order
    await client._simulate_fill(order)
    assert order.status == ExchangeOrderStatusEnum.CANCELED


@pytest.mark.asyncio
async def test_simulate_fill_priced_order_fills_at_own_price() -> None:
    """Verify a priced order still fills at its own price without lookups.

    Given: A running client with NO repository and a priced order,
    When: _simulate_fill() runs,
    Then: The fill uses the order's own price (no reference lookup).
    """
    client = PaperExchangeClient(fill_delay=0)
    client._running = True
    order = _market_order(price=123.45)
    client._orders[order.id] = order
    await client._simulate_fill(order)
    execution = client._execution_queue.get_nowait()
    assert execution.exec_type == "trade"
    assert execution.average_price == 123.45
    assert order.status == ExchangeOrderStatusEnum.CLOSED


@pytest.mark.asyncio
async def test_resolve_market_fill_price_prefers_source_exchange() -> None:
    """Verify pricing uses an explicitly configured source venue.

    Given: A client constructed with source_exchange=kraken_futures,
    When: _resolve_market_fill_price() runs,
    Then: Only that venue is queried.
    """
    repo = AsyncMock()
    repo.get_active_latest_1m_candle_price = AsyncMock(return_value=_fill_candle(50.5))
    client = PaperExchangeClient(
        repository=cast(Repository, repo), source_exchange=ExchangeEnum.KRAKEN_FUTURES
    )
    client._resolve_instrument_public_ids = AsyncMock(wraps=_fake_resolve)
    price = await client._resolve_market_fill_price("BTC-USD-PERP")
    assert price == 50.5
    repo.get_active_latest_1m_candle_price.assert_awaited_once()
    assert repo.get_active_latest_1m_candle_price.await_args is not None
    client._resolve_instrument_public_ids.assert_awaited_once_with(
        ["BTC-USD-PERP"], ExchangeEnum.KRAKEN_FUTURES
    )


@pytest.mark.asyncio
async def test_resolve_market_fill_price_rejects_stale_close() -> None:
    """Verify a stale close is rejected (halted-venue policy).

    Given: The only venue serving a candle older than the max-age cap,
    When: _resolve_market_fill_price() runs,
    Then: None is returned — a halted/closed venue must not price fills.
    """
    repo = AsyncMock()
    repo.get_active_latest_1m_candle_price = AsyncMock(return_value=_fill_candle(100.0, age=10800))
    client = PaperExchangeClient(
        repository=cast(Repository, repo), source_exchange=ExchangeEnum.KRAKEN
    )
    client._resolve_instrument_public_ids = AsyncMock(wraps=_fake_resolve)
    assert await client._resolve_market_fill_price("BTC-USD") is None


@pytest.fixture
async def future_catalog_repo() -> AsyncIterator[SQLAlchemyRepository]:
    """Provide active catalog versions written ahead of the reader clock."""
    repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    try:
        await repo.create_all()
        future = datetime.now(UTC) + timedelta(hours=1)
        async with repo.session() as session:
            session.add(
                Symbol(
                    public_id="symbol-btc",
                    native_symbol="BTC-USD",
                    base="BTC",
                    quote="USD",
                    asset_type="crypto",
                    created_at=future,
                    timestamp=future,
                    session_id="test",
                    sequence_id=1,
                )
            )
            for exchange in ("paper", "polygon", "kraken"):
                session.add(
                    Instrument(
                        public_id=f"{exchange}-btc",
                        symbol_public_id="symbol-btc",
                        exchange=exchange,
                        source_exchange="polygon" if exchange == "paper" else None,
                        timestamp=future,
                        session_id="test",
                        sequence_id=1,
                    )
                )
            session.add(
                Instrument(
                    public_id="retired-walutomat-btc",
                    symbol_public_id="symbol-btc",
                    exchange="walutomat",
                    timestamp=future - timedelta(hours=2),
                    known_to=future,
                    session_id="test",
                    sequence_id=1,
                )
            )
            await session.commit()
        yield repo
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("age,close,expected", [(0, 88.0, 88.0), (361, 88.0, None), (0, 0.0, None)])
async def test_resolve_market_fill_price_uses_only_mapped_polygon(
    future_catalog_repo: SQLAlchemyRepository, age: int, close: float, expected: float | None
) -> None:
    """Price a paper mirror from its mapped source using clock-free lookup.

    Given: active catalog versions with bus-time lag, a Polygon mapping and a Kraken peer,
    When: the simulator prices the paper instrument without a configured venue,
    Then: the mapped source alone supplies or refuses the price.
    """
    candle = AsyncMock(return_value=_fill_candle(close, age=age))
    with patch.object(future_catalog_repo, "get_active_latest_1m_candle_price", candle):
        client = PaperExchangeClient(repository=future_catalog_repo)
        assert await client._resolve_market_fill_price("BTC-USD") == expected
    candle.assert_awaited_once_with("polygon-btc")


@pytest.mark.asyncio
async def test_resolve_market_fill_price_refuses_unmapped_paper() -> None:
    """Require an authoritative source mapping for a paper instrument.

    Given: a paper symbol without an active source mapping,
    When: the simulator tries to price it,
    Then: pricing fails without reading any venue candle.
    """
    repo = AsyncMock()
    repo.resolve_source_instrument_public_id.return_value = {
        "valuation_public_id": "inst-btc-usd",
        "is_paper": True,
        "mapped": False,
    }
    client = PaperExchangeClient(repository=cast(Repository, repo))
    client._resolve_instrument_public_ids = AsyncMock(wraps=_fake_resolve)
    assert await client._resolve_market_fill_price("BTC-USD") is None
    repo.get_active_latest_1m_candle_price.assert_not_awaited()


@pytest.mark.asyncio
async def test_simulate_fill_loses_race_to_cancel_during_lookup() -> None:
    """Verify a cancel racing the price lookup wins — no late fill.

    Given: A market order whose price lookup cancels the order before
        returning a valid price,
    When: _simulate_fill() resumes after the lookup,
    Then: No execution is queued and the order stays CANCELED.
    """
    repo = AsyncMock()
    client = PaperExchangeClient(
        repository=cast(Repository, repo), fill_delay=0, source_exchange=ExchangeEnum.KRAKEN
    )
    client._resolve_instrument_public_ids = AsyncMock(wraps=_fake_resolve)
    client._running = True
    order = _market_order()
    client._orders[order.id] = order

    async def _cancel_then_price(instrument_public_id: str) -> ActiveCandlePriceRow:
        await client.cancel_order(order.id)
        return {**_fill_candle(64000.0), "instrument_public_id": instrument_public_id}

    repo.get_active_latest_1m_candle_price = AsyncMock(side_effect=_cancel_then_price)
    await client._simulate_fill(order)
    assert order.status == ExchangeOrderStatusEnum.CANCELED
    assert client._execution_queue.empty()


@pytest.mark.asyncio
async def test_resolve_market_fill_price_rejects_future_dated_close() -> None:
    """Verify a future-dated bar is rejected (corrupt-data guard).

    Given: The only venue serving a candle whose open_at lies in the
        future (negative age),
    When: _resolve_market_fill_price() runs,
    Then: None is returned — age must be within [0, cap].
    """
    repo = AsyncMock()
    repo.get_active_latest_1m_candle_price = AsyncMock(
        return_value=_fill_candle(100.0, age=-259200)
    )
    client = PaperExchangeClient(
        repository=cast(Repository, repo), source_exchange=ExchangeEnum.KRAKEN
    )
    client._resolve_instrument_public_ids = AsyncMock(wraps=_fake_resolve)
    assert await client._resolve_market_fill_price("BTC-USD") is None


@pytest.mark.asyncio
async def test_resolve_market_fill_price_refused_in_replay_mode() -> None:
    """Verify replay-mode clients never wall-clock-price market fills.

    Given: A client constructed with a historical replay window,
    When: _resolve_market_fill_price() runs,
    Then: None is returned without any candle lookup — replay flows
        must submit priced orders (wall-clock pricing is temporally
        wrong for historical execution).
    """
    repo = AsyncMock()
    repo.get_active_latest_1m_candle_price = AsyncMock(return_value=_fill_candle(100.0))
    client = PaperExchangeClient(repository=cast(Repository, repo), start_time=0.0, end_time=1.0)
    client._resolve_instrument_public_ids = AsyncMock(wraps=_fake_resolve)
    assert await client._resolve_market_fill_price("BTC-USD") is None
    repo.get_active_latest_1m_candle_price.assert_not_awaited()


@pytest.mark.asyncio
async def test_disconnect_terminalizes_open_orders() -> None:
    """Verify disconnect cancels every still-OPEN tracked order.

    Given: A connected client with an OPEN order whose fill task has
        not yet been scheduled (the create/disconnect race window),
    When: disconnect() runs, then the client reconnects,
    Then: The order is CANCELED and stays CANCELED — it can never fill
        in a later session.
    """
    client = PaperExchangeClient()
    await client.connect()
    order = _market_order(price=10.0)
    client._orders[order.id] = order
    await client.disconnect()
    assert order.status == ExchangeOrderStatusEnum.CANCELED
    assert order.remaining == order.amount
    await client.connect()
    await client._simulate_fill(order)
    assert order.status == ExchangeOrderStatusEnum.CANCELED
    assert client._execution_queue.empty()


@pytest.mark.asyncio
async def test_create_order_cancels_when_disconnected_during_db_logging() -> None:
    """Verify a disconnect racing create_order's DB await cancels the order.

    Given: A client whose order-logging await disconnects the client,
    When: create_order() resumes after the await,
    Then: RuntimeError routes the submit into the executor's failure
        path, the tracked order is CANCELED, and no fill task exists.
    """
    client = PaperExchangeClient(fill_delay=0)
    await client.connect()

    async def _disconnect_during_log(*args: object, **kwargs: object) -> None:
        await client.disconnect()
        return None

    racing_order_request = ExchangeOrderRequest(
        symbol="BTC-USD",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.MARKET,
        amount=0.01,
        client_order_id="coid-create-order-cancels-when-disconnected-during-db-logging",
    )
    with (
        patch.object(
            PaperExchangeClient, "_log_order_to_db", AsyncMock(side_effect=_disconnect_during_log)
        ),
        pytest.raises(RuntimeError, match="session ended"),
    ):
        await client.create_order(racing_order_request)
    tracked = next(iter(client._orders.values()))
    assert tracked.status == ExchangeOrderStatusEnum.CANCELED
    assert client._fill_simulator_tasks == set()


@pytest.mark.asyncio
async def test_cancel_order_refuses_to_rewrite_closed_order() -> None:
    """Verify a late cancel cannot turn a CLOSED fill into CANCELED.

    Given: A tracked order already CLOSED by the fill simulator,
    When: cancel_order() is called,
    Then: The snapshot is returned as-is, still CLOSED.
    """
    client = PaperExchangeClient()
    client._running = True
    order = _market_order(price=10.0)
    order.status = ExchangeOrderStatusEnum.CLOSED
    client._orders[order.id] = order
    snapshot = await client.cancel_order(order.id)
    assert snapshot.status == ExchangeOrderStatusEnum.CLOSED


@pytest.mark.asyncio
async def test_resolve_market_fill_price_refuses_after_source_lookup_failure() -> None:
    """Reject a failed candle lookup on the authoritative source.

    Given: a configured source whose candle lookup raises,
    When: the simulator tries to resolve a fill price,
    Then: it refuses after one lookup.
    """
    repo = AsyncMock()
    repo.get_active_latest_1m_candle_price = AsyncMock(side_effect=RuntimeError("venue down"))
    client = PaperExchangeClient(
        repository=cast(Repository, repo), source_exchange=ExchangeEnum.KRAKEN
    )
    client._resolve_instrument_public_ids = AsyncMock(wraps=_fake_resolve)
    assert await client._resolve_market_fill_price("BTC-USD") is None
    repo.get_active_latest_1m_candle_price.assert_awaited_once()


@pytest.mark.asyncio
async def test_cancel_order_sets_canceled_status() -> None:
    """Verify cancel_order sets CANCELED status without DB calls.

    Given: A running client with an open order,
    When: cancel_order() is called,
    Then: Order status is set to CANCELED (DB persistence handled by executor base).
    """
    client = PaperExchangeClient()
    client._running = True
    order = ExchangeOrderSnapshot(
        id="order-2",
        client_order_id=None,
        symbol="BTC/USD",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=1.0,
        price=10.0,
        status=ExchangeOrderStatusEnum.OPEN,
        filled=0.0,
        remaining=1.0,
        timestamp=0.0,
        fee=None,
    )
    client._orders[order.id] = order
    result = await client.cancel_order(order.id, symbol=order.symbol)
    assert result.status == ExchangeOrderStatusEnum.CANCELED


@pytest.mark.asyncio
async def test_get_order_requires_connection() -> None:
    """Verify get_order requires connection.

    Given: A paper exchange client not connected,
    When: get_order() is called,
    Then: RuntimeError is raised.
    """
    client = PaperExchangeClient()
    with pytest.raises(RuntimeError, match="not connected"):
        await client.get_order("order-3")


@pytest.mark.asyncio
async def test_get_orders_requires_connection() -> None:
    """Verify get_orders requires connection.

    Given: A paper exchange client not connected,
    When: get_orders() is called,
    Then: RuntimeError is raised.
    """
    client = PaperExchangeClient()
    with pytest.raises(RuntimeError, match="not connected"):
        await client.get_orders()


@pytest.mark.asyncio
async def test_subscribe_executions_timeout_exits(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify subscribe_executions exits on timeout.

    Given: A connected client with mocked timeout,
    When: subscribe_executions() times out,
    Then: Generator exits gracefully.
    """
    client = PaperExchangeClient()
    await client.connect()

    async def immediate_timeout(*args: Any, **kwargs: Any) -> None:
        coro = args[0]
        if hasattr(coro, "close"):
            coro.close()
        client._running = False
        raise TimeoutError

    sleep_mock = AsyncMock()
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.paper.asyncio.wait_for",
        immediate_timeout,
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.paper.asyncio.sleep",
        sleep_mock,
    )
    async for _ in client.subscribe_executions():
        """Consumed by iteration to trigger exception."""
        pass


@pytest.mark.asyncio
async def test_subscribe_executions_handles_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify subscribe_executions handles errors gracefully.

    Given: A connected client with mocked error,
    When: subscribe_executions() encounters error,
    Then: Generator exits without raising.
    """
    client = PaperExchangeClient()
    await client.connect()

    async def boom(*args: Any, **kwargs: Any) -> None:
        coro = args[0]
        if hasattr(coro, "close"):
            coro.close()
        raise RuntimeError("boom")

    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.paper.asyncio.wait_for", boom
    )
    async for _ in client.subscribe_executions():
        """Consumed by iteration to trigger exception."""
        pass


@pytest.mark.asyncio
async def test_subscribe_ticker_requires_running() -> None:
    """Verify subscribe_ticker requires client running.

    Given: A paper client with repository but not running,
    When: subscribe_ticker() is called,
    Then: RuntimeError is raised.
    """
    client = PaperExchangeClient(repository=DummyRepo())
    client.start_time = 0
    client.end_time = 1
    with pytest.raises(RuntimeError, match="Not connected"):
        async for _ in client.subscribe_ticker(["BTC/USD"]):
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_subscribe_candles_requires_repository() -> None:
    """Verify subscribe_candles requires repository.

    Given: A running paper client without repository,
    When: subscribe_candles() is called,
    Then: RuntimeError is raised.
    """
    client = PaperExchangeClient()
    client._running = True
    client.start_time = 0
    client.end_time = 1
    with pytest.raises(RuntimeError, match="Repository required"):
        async for _ in client.subscribe_candles(["BTC/USD"]):
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_subscribe_candles_requires_running() -> None:
    """Verify subscribe_candles requires client running.

    Given: A paper client with repository but not running,
    When: subscribe_candles() is called,
    Then: RuntimeError is raised.
    """
    client = PaperExchangeClient(repository=DummyRepo())
    client.start_time = 0
    client.end_time = 1
    with pytest.raises(RuntimeError, match="Not connected"):
        async for _ in client.subscribe_candles(["BTC/USD"]):
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_subscribe_candles_requires_time_range() -> None:
    """Verify subscribe_candles requires time range.

    Given: A running paper client without time range,
    When: subscribe_candles() is called,
    Then: ValueError is raised.
    """
    client = PaperExchangeClient(repository=DummyRepo())
    client._running = True
    with pytest.raises(ValueError, match="Time range"):
        async for _ in client.subscribe_candles(["BTC/USD"]):
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_subscribe_trades_requires_repository() -> None:
    """Verify subscribe_trades requires repository.

    Given: A running paper client without repository,
    When: subscribe_trades() is called,
    Then: RuntimeError is raised.
    """
    client = PaperExchangeClient()
    client._running = True
    client.start_time = 0
    client.end_time = 1
    with pytest.raises(RuntimeError, match="Repository required"):
        async for _ in client.subscribe_trades(["BTC/USD"]):
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_subscribe_trades_requires_running() -> None:
    """Verify subscribe_trades requires client running.

    Given: A paper client with repository but not running,
    When: subscribe_trades() is called,
    Then: RuntimeError is raised.
    """
    client = PaperExchangeClient(repository=DummyRepo())
    client.start_time = 0
    client.end_time = 1
    with pytest.raises(RuntimeError, match="Not connected"):
        async for _ in client.subscribe_trades(["BTC/USD"]):
            """Consumed by iteration to trigger exception."""
            pass


@pytest.mark.asyncio
async def test_subscribe_trades_requires_time_range() -> None:
    """Verify subscribe_trades requires time range.

    Given: A running paper client without time range,
    When: subscribe_trades() is called,
    Then: ValueError is raised.
    """
    client = PaperExchangeClient(repository=DummyRepo())
    client._running = True
    with pytest.raises(ValueError, match="Time range"):
        async for _item in client.subscribe_trades(["BTC/USD"]):
            """Consumed by iteration to trigger exception."""


@pytest.mark.asyncio
async def test_subscribe_instruments_noop() -> None:
    """Verify subscribe_instruments returns empty generator.

    Given: A paper exchange client,
    When: subscribe_instruments() is called,
    Then: Empty list is yielded.
    """
    client = PaperExchangeClient()
    instruments: list[Any] = []
    async for item in client.subscribe_instruments():
        instruments.append(item)
    assert instruments == []


@pytest.fixture
def paper_client() -> PaperExchangeClient:
    """Provide a configured PaperExchangeClient instance for testing."""
    return PaperExchangeClient(
        repository=None,
        fill_delay=0.01,
        initial_balance=10000.0,
    )


class TestPaperConnectionHandling:
    """Tests for paper exchange connection handling."""

    @pytest.mark.asyncio
    async def test_connect_twice_logs_warning(self, paper_client: PaperExchangeClient) -> None:
        """Verify double connect keeps client running.

        Given: A paper exchange client,
        When: connect() is called twice,
        Then: Client remains running.
        """
        await paper_client.connect()
        await paper_client.connect()
        assert paper_client._running is True


class TestPaperOrderValidation:
    """Tests for paper exchange order validation."""

    @pytest.mark.asyncio
    async def test_create_order_requires_connection(
        self, paper_client: PaperExchangeClient
    ) -> None:
        """Verify create_order requires connection.

        Given: A paper exchange client not connected,
        When: create_order() is called,
        Then: RuntimeError is raised.
        """
        request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=0.1,
            client_order_id="coid-create-order-requires-connection",
            price=50000.0,
        )
        with pytest.raises(RuntimeError, match="not connected"):
            await paper_client.create_order(request)


class TestPaperCancelOrder:
    """Tests for paper exchange order cancellation."""

    @pytest.mark.asyncio
    async def test_cancel_order_requires_connection(
        self, paper_client: PaperExchangeClient
    ) -> None:
        """Verify cancel_order requires connection.

        Given: A paper exchange client not connected,
        When: cancel_order() is called,
        Then: RuntimeError is raised.
        """
        with pytest.raises(RuntimeError, match="not connected"):
            await paper_client.cancel_order("ORDER123", symbol="BTC-USD")

    @pytest.mark.asyncio
    async def test_cancel_nonexistent_order_returns_placeholder(
        self, paper_client: PaperExchangeClient
    ) -> None:
        """Verify canceling nonexistent order returns placeholder.

        Given: A connected paper exchange client,
        When: cancel_order() is called for unknown order,
        Then: Placeholder order with CANCELED status is returned.
        """
        await paper_client.connect()
        result = await paper_client.cancel_order("UNKNOWN123", symbol="BTC-USD")
        assert result.id == "UNKNOWN123"
        assert result.symbol == "BTC-USD"
        assert result.status == ExchangeOrderStatusEnum.CANCELED

    @pytest.mark.asyncio
    async def test_cancel_existing_order_updates_status(
        self, paper_client: PaperExchangeClient
    ) -> None:
        """Verify canceling existing order updates status.

        Given: A connected client with an open order,
        When: cancel_order() is called,
        Then: Order status changes to CANCELED.
        """
        await paper_client.connect()
        request = ExchangeOrderRequest(
            symbol="BTC-USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=0.1,
            client_order_id="coid-cancel-existing-order-updates-status",
            price=50000.0,
        )
        order = await paper_client.create_order(request)
        canceled = await paper_client.cancel_order(order.id, symbol="BTC-USD")
        assert canceled.status == ExchangeOrderStatusEnum.CANCELED
        assert canceled.id == order.id


class TestPaperBalanceManagement:
    """Tests for paper exchange balance management."""

    @pytest.mark.asyncio
    async def test_get_balance_requires_connection(self, paper_client: PaperExchangeClient) -> None:
        """Verify get_balance requires connection.

        Given: A paper exchange client not connected,
        When: get_balance() is called,
        Then: RuntimeError is raised.
        """
        with pytest.raises(RuntimeError, match="not connected"):
            await paper_client.get_balance()

    @pytest.mark.asyncio
    async def test_get_balance_returns_all_currencies(
        self, paper_client: PaperExchangeClient
    ) -> None:
        """Verify get_balance returns all configured currencies.

        Given: A connected paper exchange client,
        When: get_balance() is called,
        Then: All currencies with initial balance are returned.
        """
        await paper_client.connect()
        balances = await paper_client.get_balance()
        assert len(balances) == 5
        assert "USD" in balances
        assert "BTC" in balances
        assert balances["USD"].total == pytest.approx(10000.0)

    def test_capability_flags_are_simulated_and_not_applicable(
        self, paper_client: PaperExchangeClient
    ) -> None:
        """Verify the paper client advertises simulated balance capability.

        Given: A paper exchange client,
        When: Its capability class attributes are inspected,
        Then: balance_capability is SIMULATED while both independent position
            declarations are NOT_APPLICABLE, so the account observer records
            balances as simulated and never probes for positions. This catches
            a separation mutation that starts probing the paper venue.
        """
        assert paper_client.balance_capability is CapabilityStatus.SIMULATED
        assert paper_client.position_observation_capability is CapabilityStatus.NOT_APPLICABLE
        assert paper_client.position_capability is CapabilityStatus.NOT_APPLICABLE

    @pytest.mark.asyncio
    async def test_read_native_balances_returns_simulated_entries(
        self, paper_client: PaperExchangeClient
    ) -> None:
        """Verify read_native_balances converts seeded balances to entries.

        Given: A connected paper exchange client with seeded balances,
        When: read_native_balances() is called,
        Then: One NativeBalanceEntry per currency is returned, each with
            the faithful free/used split from its AccountBalance.
        """
        await paper_client.connect()
        entries = await paper_client.read_native_balances()
        assert len(entries) == 5
        by_currency = {entry.currency: entry for entry in entries}
        assert set(by_currency) == {"USD", "EUR", "PLN", "BTC", "ETH"}
        usd = by_currency["USD"]
        assert isinstance(usd, NativeBalanceEntry)
        assert usd.total == pytest.approx(10000.0)
        assert usd.free == pytest.approx(10000.0)
        assert usd.used == pytest.approx(0.0)

    @pytest.mark.asyncio
    async def test_read_native_balances_empty_before_connect(
        self, paper_client: PaperExchangeClient
    ) -> None:
        """Verify read_native_balances returns [] with no seeded balances.

        Given: A paper exchange client that has not connected,
        When: read_native_balances() is called,
        Then: An empty list is returned.
        """
        entries = await paper_client.read_native_balances()
        assert entries == []

    @pytest.mark.asyncio
    async def test_read_native_balances_rejects_non_finite(
        self, paper_client: PaperExchangeClient
    ) -> None:
        """Verify read_native_balances rejects a non-finite balance.

        Given: A connected client whose USD balance was corrupted to NaN,
        When: read_native_balances() is called,
        Then: ValueError is raised rather than recording a poisoned value.
        """
        await paper_client.connect()
        paper_client._balances["USD"] = AccountBalance(
            currency="USD",
            free=float("nan"),
            used=0.0,
            total=10000.0,
        )
        with pytest.raises(ValueError, match="non-finite"):
            await paper_client.read_native_balances()


class TestPaperDisconnection:
    """Tests for paper exchange disconnection."""

    @pytest.mark.asyncio
    async def test_disconnect_without_connection(self, paper_client: PaperExchangeClient) -> None:
        """Verify disconnect without connection is safe.

        Given: A paper exchange client not connected,
        When: disconnect() is called,
        Then: Client remains not running.
        """
        await paper_client.disconnect()
        assert not paper_client._running

    @pytest.mark.asyncio
    async def test_disconnect_cancels_fill_simulator(
        self, paper_client: PaperExchangeClient
    ) -> None:
        """Verify disconnect cancels fill simulator task.

        Given: A connected client with running fill simulator,
        When: disconnect() is called,
        Then: Fill simulator task is cancelled and cleared.
        """
        await paper_client.connect()
        lingering = asyncio.create_task(asyncio.sleep(10))
        paper_client._fill_simulator_tasks.add(lingering)
        await paper_client.disconnect()
        assert paper_client._fill_simulator_tasks == set()
        assert lingering.cancelled()
        assert not paper_client._running


class _ReplayRepo:
    """Test repository for paper trading replay data."""

    def __init__(self) -> None:
        now = datetime.now(tz=UTC)
        self.latest_candle: ActiveCandlePriceRow | None = {
            "candle_public_id": "candle-btc-usd",
            "instrument_public_id": "inst-btc-usd",
            "close": 10.5,
            "open_at": now - timedelta(minutes=1),
            "timestamp": now,
        }
        self.candles = [
            {
                "open_at": now,
                "open": 1.0,
                "high": 2.0,
                "low": 0.5,
                "close": 1.5,
                "volume": 100.0,
                "vwap": 1.2,
                "trades": 10,
            }
        ]
        self.trades = [
            {
                "side": "buy",
                "size": 1.0,
                "price": 100.0,
                "timestamp": now,
                "executed_at": now,
                "trade_id": "42",
            }
        ]

    async def get_active_latest_1m_candle_price(
        self, instrument_public_id: str
    ) -> ActiveCandlePriceRow | None:
        """Return the fixture close for the resolved source instrument."""
        assert instrument_public_id == "inst-btc-usd"
        return self.latest_candle

    async def get_candles(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        return self.candles

    async def iter_trades(self, *args: Any, **kwargs: Any) -> AsyncIterator[dict[str, Any]]:
        """Async-generator companion mirroring the production streaming path."""
        for trade in self.trades:
            yield trade


@pytest.mark.asyncio
async def test_create_order_logs_and_executes_with_db_updates() -> None:
    """Verify create_order logs to database and executes.

    Given: A connected client with mocked DB logging,
    When: create_order() is called with limit order,
    Then: Order is created with db_order_id and execution queued
        (status update and execution persistence handled by executor base).
    """
    client = PaperExchangeClient(repository=cast(Repository, _ReplayRepo()), fill_delay=0)
    with patch.object(client, "_log_order_to_db", AsyncMock(return_value=(123, "order-pub-abc"))):
        await client.connect()
        request = ExchangeOrderRequest(
            symbol="BTC/USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1.0,
            client_order_id="coid-create-order-logs-and-executes-with-db-updates",
            price=10.0,
        )
        order = await client.create_order(request)
        execution = await asyncio.wait_for(client._execution_queue.get(), timeout=0.5)
    assert order.db_order_id == 123
    assert order.db_order_public_id == "order-pub-abc"
    assert execution.order_status == ExchangeOrderStatusEnum.CLOSED


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("start", "end", "accepted", "filled"),
    [(None, None, 200.0, 210.0), (50.0, None, 100.0, 100.0), (None, 160.0, 100.0, 100.0)],
)
async def test_paper_execution_clock(
    start: float | None, end: float | None, accepted: float, filled: float
) -> None:
    """Keep simulated venue events inside the instrument's lifetime.

    Given: a signal at 100 and a newly created paper instrument at 150,
    When: the exchange accepts at 200 and fills at 210,
    Then: only historical replay uses the signal clock and recovery agrees with the fill.
    """
    client = PaperExchangeClient(fill_delay=0, start_time=start, end_time=end)
    signal_time = datetime.fromtimestamp(100, UTC)
    request = ExchangeOrderRequest(
        symbol="BTC-USD",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=0.0001,
        price=50000.0,
        client_order_id="paper-first-fill-clock",
        signaled_at=signal_time,
    )
    await client.connect()
    try:
        with patch("snapper.infrastructure.exchanges.implementations.paper.time") as clock:
            clock.time.return_value = 200.0
            order = await client.create_order(request)
            assert order.timestamp == accepted
            clock.time.return_value = 210.0
            event = await asyncio.wait_for(client._execution_queue.get(), timeout=1)
            snapshot = await client.get_order(order.id, order.symbol)
        assert request.signaled_at == signal_time
        assert event.timestamp == datetime.fromtimestamp(filled, UTC)
        assert snapshot.status is ExchangeOrderStatusEnum.CLOSED
        assert snapshot.timestamp == event.timestamp.timestamp()
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_get_order_known_and_unknown() -> None:
    """Verify get_order returns the live order or a CANCELED placeholder.

    Given: A connected client with one created order,
    When: get_order() is called with known and unknown IDs,
    Then: The known order is returned, and an unknown (post-restart) id gets a
        CANCELED terminal placeholder so recovery never resurrects it as a
        zombie pending.
    """
    client = PaperExchangeClient()
    await client.connect()
    order = await client.create_order(
        ExchangeOrderRequest(
            symbol="BTC/USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1,
            client_order_id="coid-get-order-known-and-unknown",
            price=10,
        )
    )
    assert (await client.get_order(order.id)).id == order.id
    placeholder = await client.get_order("missing", symbol="ETH/USD")
    assert placeholder.status == ExchangeOrderStatusEnum.CANCELED
    assert placeholder.symbol == "ETH/USD"


@pytest.mark.asyncio
async def test_get_orders_filters_and_limit() -> None:
    """Verify get_orders applies filters and limit.

    Given: A connected client with multiple orders,
    When: get_orders() is called with filters,
    Then: Filtered orders are returned respecting limit.
    """
    client = PaperExchangeClient()
    await client.connect()
    order1 = await client.create_order(
        ExchangeOrderRequest(
            symbol="BTC/USD",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=1,
            client_order_id="coid-get-orders-filters-and-limit",
            price=10,
        )
    )
    order2 = await client.create_order(
        ExchangeOrderRequest(
            symbol="ETH/USD",
            side=OrderSideEnum.SELL,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=2,
            client_order_id="coid-get-orders-filters-and-limit-2",
            price=20,
        )
    )
    await client.cancel_order(order2.id, symbol="ETH/USD")
    by_symbol = await client.get_orders(symbol="BTC/USD")
    assert by_symbol == [order1]
    canceled = await client.get_orders(status=ExchangeOrderStatusEnum.CANCELED)
    assert canceled == [order2]
    limited = await client.get_orders(limit=1)
    assert len(limited) == 1


@pytest.mark.asyncio
async def test_get_balance_unknown_currency_zero() -> None:
    """Verify get_balance returns zero for unknown currency.

    Given: A connected client,
    When: get_balance() is called for unknown currency,
    Then: Zero balance is returned.
    """
    client = PaperExchangeClient()
    await client.connect()
    balances = await client.get_balance("CHF")
    assert balances["CHF"] == AccountBalance(currency="CHF", free=0.0, used=0.0, total=0.0)


@pytest.mark.asyncio
async def test_subscribe_executions_yields_queue_items() -> None:
    """Verify subscribe_executions yields from queue.

    Given: A connected client with execution in queue,
    When: subscribe_executions() is iterated,
    Then: ExecutionUpdate is yielded.
    """
    client = PaperExchangeClient()
    await client.connect()
    update = ExecutionUpdate(
        order_id="oid",
        exec_type="trade",
        symbol="BTC/USD",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.MARKET,
        order_status=ExchangeOrderStatusEnum.CLOSED,
        timestamp=datetime.now(tz=UTC),
        order_qty=1.0,
        cum_qty=1.0,
        last_qty=1.0,
        average_price=10.0,
        last_price=10.0,
        fee_usd_equiv=0.0,
    )
    await client._execution_queue.put(update)
    async for item in client.subscribe_executions():
        assert item.order_id == "oid"
        client._running = False
        break


@pytest.mark.asyncio
async def test_get_ticker_success_and_empty() -> None:
    """Verify get_ticker returns snapshot or raises ValueError.

    Given: A connected client with repository,
    When: get_ticker() is called with a current or absent candle,
    Then: Returns snapshot or raises ValueError.
    """
    repo = _ReplayRepo()
    client = PaperExchangeClient(repository=cast(Repository, repo), source_exchange="kraken")
    client._resolve_instrument_public_ids = _fake_resolve
    await client.connect()
    snapshot = await client.get_ticker("BTC/USD")
    assert snapshot.last == pytest.approx(10.5)
    assert snapshot.bid == snapshot.ask == 0.0
    repo.latest_candle = None
    with pytest.raises(ValueError, match="No ticker data"):
        await client.get_ticker("BTC/USD")


@pytest.mark.asyncio
@pytest.mark.parametrize("age", [361, -60, None])
async def test_get_ticker_refuses_unusable_candle_time(age: int | None) -> None:
    """Refuse old or invalid ticker evidence.

    Given: a latest candle that is stale, future-dated, or timezone-naive,
    When: the paper client requests a fresh ticker,
    Then: the lookup fails closed with no fresh ticker.
    """
    repo = _ReplayRepo()
    candle = repo.latest_candle
    assert candle is not None
    now = datetime.now(UTC)
    candle["open_at"] = now.replace(tzinfo=None) if age is None else now - timedelta(seconds=age)
    client = PaperExchangeClient(repository=cast(Repository, repo), source_exchange="kraken")
    client._resolve_instrument_public_ids = _fake_resolve
    with pytest.raises(ValueError, match="No fresh ticker data"):
        await client.get_ticker("BTC/USD")


@pytest.mark.asyncio
async def test_get_ticker_no_source_exchange_raises() -> None:
    """Verify get_ticker raises without source_exchange.

    Given: A connected client without source_exchange,
    When: get_ticker() is called,
    Then: ValueError is raised.
    """
    repo = _ReplayRepo()
    client = PaperExchangeClient(repository=cast(Repository, repo))
    await client.connect()
    with pytest.raises(ValueError, match="source_exchange required"):
        await client.get_ticker("BTC/USD")


@pytest.mark.asyncio
async def test_get_ticker_no_instrument_resolution_raises() -> None:
    """Verify get_ticker raises when instrument resolution returns empty.

    Given: A connected client with repository but resolution returns empty,
    When: get_ticker() is called,
    Then: ValueError is raised.
    """

    async def _empty_resolve(symbols: list[str], exchange: str) -> list[str]:
        return []

    repo = _ReplayRepo()
    client = PaperExchangeClient(repository=cast(Repository, repo), source_exchange="kraken")
    client._resolve_instrument_public_ids = _empty_resolve
    await client.connect()
    with pytest.raises(ValueError, match="No ticker data"):
        await client.get_ticker("UNKNOWN/USD")


@pytest.mark.asyncio
async def test_resolve_instrument_public_ids_no_repo() -> None:
    """Verify _resolve_instrument_public_ids returns empty when no repository.

    Given: A paper client with repository=None,
    When: _resolve_instrument_public_ids is called,
    Then: Returns empty list.
    """
    client = PaperExchangeClient(repository=None)
    result = await client._resolve_instrument_public_ids(["BTC/USD"], "kraken")
    assert result == []


@pytest.mark.asyncio
async def test_resolve_instrument_public_ids_uses_active_catalog(
    future_catalog_repo: SQLAlchemyRepository,
) -> None:
    """Resolve the active venue instrument even when its bus time leads the reader clock.

    Given: a future-written active symbol and Kraken instrument, an unknown symbol,
        and a closed Walutomat instrument for the active symbol,
    When: the paper client resolves the native symbols on each venue,
    Then: it returns only the active instrument and skips the missing symbol and venue.
    """
    client = PaperExchangeClient(repository=future_catalog_repo)
    symbols = ["BTC-USD", "NOPE"]
    assert await client._resolve_instrument_public_ids(symbols, "kraken") == ["kraken-btc"]
    assert await client._resolve_instrument_public_ids(["BTC-USD"], "walutomat") == []


@pytest.mark.asyncio
async def test_get_ohlcv_no_source_exchange_raises() -> None:
    """Verify get_ohlcv raises without source_exchange.

    Given: A connected client without source_exchange,
    When: get_ohlcv() is called,
    Then: ValueError is raised.
    """
    repo = _ReplayRepo()
    client = PaperExchangeClient(repository=cast(Repository, repo))
    await client.connect()
    with pytest.raises(ValueError, match="source_exchange required"):
        await client.get_ohlcv("BTC/USD", timeframe="1m")


@pytest.mark.asyncio
async def test_get_ohlcv_limits_results() -> None:
    """Verify get_ohlcv respects limit parameter.

    Given: A connected client with repository having candles,
    When: get_ohlcv() is called with limit,
    Then: Correct number of candles returned.
    """
    repo = _ReplayRepo()
    now = datetime.now(tz=UTC)
    repo.candles = [
        {"open_at": now, "open": 1, "high": 2, "low": 0.5, "close": 1.5, "volume": 100},
        {"open_at": now, "open": 2, "high": 3, "low": 1.5, "close": 2.5, "volume": 200},
        {"open_at": now, "open": 3, "high": 4, "low": 2.5, "close": 3.5, "volume": 300},
    ]
    client = PaperExchangeClient(repository=cast(Repository, repo), source_exchange="kraken")
    await client.connect()
    candles = await client.get_ohlcv("BTC/USD", timeframe="1m", limit=2)
    assert len(candles) == 2
    assert candles[-1].close == pytest.approx(3.5)


@pytest.mark.asyncio
async def test_subscribe_ticker_replays_trades() -> None:
    """Verify subscribe_ticker replays repository trades.

    Given: A running client with repository trades,
    When: subscribe_ticker() is iterated,
    Then: TickerUpdate from repository is yielded.
    """
    client = PaperExchangeClient(
        repository=cast(Repository, _ReplayRepo()), source_exchange="kraken"
    )
    client._resolve_instrument_public_ids = _fake_resolve
    client._running = True
    client.start_time = 0
    client.end_time = 1
    updates: list[TickerUpdate] = []
    async for tick in client.subscribe_ticker(["BTC/USD"]):
        updates.append(tick)
    assert len(updates) == 1
    assert updates[0].last == pytest.approx(100.0)
    assert updates[0].bid == updates[0].ask == 0.0


@pytest.mark.asyncio
async def test_subscribe_candles_and_trades_replay() -> None:
    """Verify subscribe_candles and subscribe_trades replay data.

    Given: A running client with repository data,
    When: Subscriptions are iterated,
    Then: CandleUpdate and TradeUpdate are yielded.
    """
    repo = _ReplayRepo()
    client = PaperExchangeClient(repository=cast(Repository, repo), source_exchange="kraken")
    client._running = True
    client.start_time = 0
    client.end_time = 1
    candles = []
    async for candle in client.subscribe_candles(["BTC/USD"], timeframe="1h"):
        candles.append(candle)
        break
    trades = []
    async for trade in client.subscribe_trades(["BTC/USD"]):
        trades.append(trade)
        break
    assert candles
    assert isinstance(candles[0], CandleUpdate)
    assert trades
    assert trades[0].trade_id == "42"


@pytest.mark.asyncio
async def test_subscribe_candles_returns_on_empty_symbols() -> None:
    """Verify subscribe_candles returns empty for no symbols.

    Given: A running client with empty symbols list,
    When: subscribe_candles() is called,
    Then: Empty list is returned.
    """
    client = PaperExchangeClient(
        repository=cast(Repository, _ReplayRepo()), source_exchange="kraken"
    )
    client._running = True
    client.start_time = 0
    client.end_time = 1
    candles: list[Any] = []
    async for c in client.subscribe_candles([]):
        candles.append(c)
    assert candles == []


@pytest.mark.asyncio
async def test_subscribe_candles_no_source_exchange_raises() -> None:
    """Verify subscribe_candles raises without source_exchange.

    Given: A running client without source_exchange set,
    When: subscribe_candles() is called,
    Then: ValueError is raised requiring source_exchange.
    """
    client = PaperExchangeClient(repository=cast(Repository, _ReplayRepo()))
    client._running = True
    client.start_time = 0
    client.end_time = 1
    with pytest.raises(ValueError, match="source_exchange required"):
        async for _ in client.subscribe_candles(["BTC/USD"]):
            pass


@pytest.mark.asyncio
async def test_subscribe_trades_no_source_exchange_raises() -> None:
    """Verify subscribe_trades raises without source_exchange.

    Given: A running client without source_exchange set,
    When: subscribe_trades() is called,
    Then: ValueError is raised requiring source_exchange.
    """
    client = PaperExchangeClient(repository=cast(Repository, _ReplayRepo()))
    client._running = True
    client.start_time = 0
    client.end_time = 1
    with pytest.raises(ValueError, match="source_exchange required"):
        async for _ in client.subscribe_trades(["BTC/USD"]):
            pass


@pytest.mark.asyncio
async def test_get_ohlcv_default_range_uses_last_24h() -> None:
    """Verify get_ohlcv uses 24h default range.

    Given: A connected client without time range specified,
    When: get_ohlcv() is called,
    Then: Default 24h range is used.
    """

    class _RangeRepo(_ReplayRepo):
        def __init__(self) -> None:
            super().__init__()
            self.range: tuple[datetime, datetime] | None = None

        async def get_candles(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            self.range = (args[2], args[3])
            return []

    repo = _RangeRepo()
    client = PaperExchangeClient(repository=cast(Repository, repo), source_exchange="kraken")
    await client.connect()
    candles = await client.get_ohlcv("BTC/USD", timeframe="1m")
    assert candles == []
    assert repo.range is not None
    start_dt, end_dt = repo.range
    assert abs((end_dt - start_dt) - timedelta(hours=24)) < timedelta(minutes=1)


@pytest.mark.asyncio
async def test_subscribe_ticker_empty_trades() -> None:
    """Verify subscribe_ticker returns empty for no snapshots.

    Given: A running client with empty repository trades,
    When: subscribe_ticker() is iterated,
    Then: Empty list is returned.
    """
    repo = _ReplayRepo()
    repo.trades = []
    client = PaperExchangeClient(repository=cast(Repository, repo), source_exchange="kraken")
    client._resolve_instrument_public_ids = _fake_resolve
    client._running = True
    client.start_time = 0
    client.end_time = 1
    ticks: list[Any] = []
    async for tick in client.subscribe_ticker(["BTC/USD"]):
        ticks.append(tick)
    assert ticks == []


@pytest.mark.asyncio
async def test_subscribe_candles_empty_repo() -> None:
    """Verify subscribe_candles returns empty for no candles.

    Given: A running client with empty repository candles,
    When: subscribe_candles() is iterated,
    Then: Empty list is returned.
    """
    repo = _ReplayRepo()
    repo.candles = []
    client = PaperExchangeClient(repository=cast(Repository, repo), source_exchange="kraken")
    client._running = True
    client.start_time = 0
    client.end_time = 1
    candles: list[Any] = []
    async for candle in client.subscribe_candles(["BTC/USD"]):
        candles.append(candle)
    assert candles == []


@pytest.mark.asyncio
async def test_subscribe_trades_empty_symbols() -> None:
    """Verify subscribe_trades returns empty for no symbols.

    Given: A running client with empty symbols list,
    When: subscribe_trades() is iterated,
    Then: Empty list is returned.
    """
    client = PaperExchangeClient(
        repository=cast(Repository, _ReplayRepo()), source_exchange="kraken"
    )
    client._running = True
    client.start_time = 0
    client.end_time = 1
    trades: list[Any] = []
    async for trade in client.subscribe_trades([]):
        trades.append(trade)
    assert trades == []


@pytest.mark.asyncio
async def test_subscribe_trades_with_empty_result_for_symbol() -> None:
    """Verify subscribe_trades handles mixed symbol results.

    Given: A running client with trades for one symbol only,
    When: subscribe_trades() is called for multiple symbols,
    Then: Only trades for symbol with data are returned.
    """

    class _EmptyTradesRepo(_ReplayRepo):
        async def _trades_for_symbol(self, symbol: str) -> list[dict[str, Any]]:
            if symbol == "BTC/USD":
                occurred_at = datetime.fromtimestamp(0, tz=UTC)
                return [
                    {
                        "side": "buy",
                        "size": 1.0,
                        "price": 50000.0,
                        "timestamp": occurred_at,
                        "executed_at": occurred_at,
                        "trade_id": 1,
                    }
                ]
            return []

        async def iter_trades(
            self, symbol: str, *args: Any, **kwargs: Any
        ) -> AsyncIterator[dict[str, Any]]:
            for trade in await self._trades_for_symbol(symbol):
                yield trade

    client = PaperExchangeClient(
        repository=cast(Repository, _EmptyTradesRepo()), source_exchange="kraken"
    )
    client._running = True
    client.start_time = 0
    client.end_time = 1
    trades: list[Any] = []
    async for trade in client.subscribe_trades(["BTC/USD", "ETH/USD"]):
        trades.append(trade)
    assert len(trades) == 1
    assert trades[0].symbol == "BTC/USD"


@pytest.mark.asyncio
async def test_subscribe_ticks_alias_replays_trades() -> None:
    """Verify subscribe_ticks is alias for subscribe_ticker.

    Given: A running client with repository trades,
    When: subscribe_ticks() is called,
    Then: TickerUpdate is yielded (same as subscribe_ticker).
    """
    client = PaperExchangeClient(
        repository=cast(Repository, _ReplayRepo()), source_exchange="kraken"
    )
    client._resolve_instrument_public_ids = _fake_resolve
    client._running = True
    client.start_time = 0
    client.end_time = 1
    updates: list[Any] = []
    async for tick in client.subscribe_ticks(["BTC/USD"]):
        updates.append(tick)
    assert updates
    assert isinstance(updates[0], TickerUpdate)


@pytest.mark.asyncio
async def test_create_order_rejects_stop_types_before_storing() -> None:
    """Paper trading honestly refuses stop orders pre-send (#156).

    Given: a connected paper client and a stop-typed request,
    When: create_order is called,
    Then: a ValueError surfaces BEFORE the order is stored or a fill is
        scheduled — the fill simulator has no trigger logic, so accepting
        the order would fill a protective stop immediately.
    """
    client = PaperExchangeClient()
    await client.connect()
    try:
        for order_type in (
            ExchangeOrderTypeEnum.STOP_LOSS,
            ExchangeOrderTypeEnum.STOP_LOSS_LIMIT,
        ):
            request = ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.SELL,
                type=order_type,
                amount=0.5,
                price=47900.0,
                stop_price=48000.0,
                client_order_id=f"cid-paper-{order_type.value}",
            )
            with pytest.raises(ValueError, match="does not support stop orders"):
                await client.create_order(request)
        assert client._orders == {}
        assert client._fill_simulator_tasks == set()
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_create_order_accepts_priceless_market_order() -> None:
    """A priceless market order is ACCEPTED for fill-time price resolution.

    Given: a connected paper client and a market request with price=None,
    When: create_order is called,
    Then: the order is accepted OPEN with a None snapshot price and a fill
        simulator task is scheduled — the reference price is resolved at
        FILL time from source-venue candles, and the simulator CANCELS the
        order when none is resolvable (it never fills at 0.0).
    """
    client = PaperExchangeClient(fill_delay=30.0)
    await client.connect()
    try:
        order = await client.create_order(
            ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.MARKET,
                amount=0.5,
                price=None,
                client_order_id="cid-paper-priceless",
            )
        )
        assert order.status is ExchangeOrderStatusEnum.OPEN
        assert order.price is None
        assert order.id in client._orders
        assert len(client._fill_simulator_tasks) == 1
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_create_order_rejects_zero_and_non_finite_price() -> None:
    """Paper trading rejects a PRESENT price that is zero or non-finite.

    Given: a connected paper client and market requests carrying price=0.0
        and price=NaN,
    When: create_order is called for each,
    Then: a ValueError with the poisoned-fill message surfaces for both —
        a present price must be POSITIVE and FINITE (priceless orders are
        accepted and priced at fill time instead), so a zero or NaN
        reference can never reach the fill simulator.
    """
    client = PaperExchangeClient()
    await client.connect()
    try:
        for bad_price in (0.0, float("nan")):
            request = ExchangeOrderRequest(
                symbol="BTC-USD",
                side=OrderSideEnum.BUY,
                type=ExchangeOrderTypeEnum.MARKET,
                amount=0.5,
                price=bad_price,
                client_order_id=f"cid-paper-bad-{bad_price!r}",
            )
            with pytest.raises(ValueError, match="positive finite reference"):
                await client.create_order(request)
        assert client._orders == {}
        assert client._fill_simulator_tasks == set()
    finally:
        await client.disconnect()


@pytest.mark.asyncio
async def test_paper_fees_use_registry_quotes(
    future_catalog_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Charge the registered currency even when the last symbol component is misleading.

    Given: Equity, ETF, index, FCM, tokenized, relay and FX registry entries,
    When: Priced orders reach paper trading,
    Then: The registry wins over ticker spelling and absent quotes remain fee-free.
    """
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 80.0)
    cases = [
        ("AAPL", "equity", "USD"),
        ("BRK.B", "equity", "USD"),
        ("SPY", "equity", "USD"),
        ("SPX", "index", None),
        ("MNQH7-CME", "index", "USD"),
        ("CLM6-NYMEX", "commodity", "USD"),
        ("GCM7-COMEX", "commodity", "USD"),
        ("ZNH7-CBOT", "yield", "USD"),
        ("AAPLx-EUR", "equity", "EUR"),
        ("BTC-USD-BTNL", "crypto", "USD"),
        ("BTC-USD-RR", "index", "USD"),
        ("BTC-USD-IDX", "index", "USD"),
        ("EUR-PLN", "forex", "PLN"),
        ("MISLEADING-USD", "equity", "CAD"),
    ]
    now = datetime.now(UTC)
    async with future_catalog_repo.session() as session:
        for index, (symbol, kind, quote) in enumerate(cases, start=1):
            session.add(
                Symbol(
                    public_id=f"symbol-{index}",
                    native_symbol=symbol,
                    base=symbol.split("-")[0],
                    quote=quote,
                    asset_type=kind,
                    created_at=now,
                    timestamp=now,
                    session_id="test",
                    sequence_id=index,
                )
            )
        await session.commit()
    async with PaperExchangeClient(repository=future_catalog_repo, fill_delay=0) as client:
        for symbol, _, quote in cases:
            fill = await _priced_fill(client, symbol)
            if quote is None:
                assert fill.fees is None
            else:
                assert fill.fees == [ExecutionFeeBreakdown(asset=quote, quantity=8.0)]
                assert fill.fee_usd_equiv == (8.0 if quote == "USD" else None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        ("BTC-USD-PERP", "PF_XBTUSD", "linear", "perpetual"),
        ("BTC-USD-PERP-INV", "PI_XBTUSD", "inverse", "perpetual"),
        ("BTC-USD-270326", "FF_XBTUSD_270326", "linear", "future"),
        ("BTC-USD-270326-INV", "FI_XBTUSD_270326", "inverse", "future"),
    ],
)
async def test_paper_contract_fees(
    future_catalog_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    case: tuple[str, str, str, str],
) -> None:
    """Charge the futures rate on paper cash value for mirrors and registered wire names.

    Given: A mapped linear or inverse contract with explicit venue terms,
    When: Two contracts fill at 500 through each naming convention,
    Then: Both pay 5 basis points on the same 1,000 USD as the paper portfolio.
    """
    symbol, alias, model, kind = case
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 80.0)
    monkeypatch.setattr(get_bootstrap_settings(), "paper_futures_fee_bps", 5.0)
    await seed_paper_contract(future_catalog_repo, symbol, alias, model, kind)
    for source in (None, ExchangeEnum.KRAKEN_FUTURES):
        async with PaperExchangeClient(
            repository=future_catalog_repo, fill_delay=0, source_exchange=source
        ) as client:
            for name in (symbol, alias):
                fill = await _priced_fill(client, name)
                assert fill.fees == [ExecutionFeeBreakdown(asset="USD", quantity=0.5)]
                assert fill.fee_usd_equiv == 0.5


@pytest.mark.asyncio
async def test_paper_fee_valuation_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Never let an unusable fee calculation suppress a priced fill.

    Given: An overflowing trade value,
    When: The simulator fills a priced order,
    Then: The client skips the unusable fee and publishes the trade.
    """
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 1e308)
    repo = MagicMock(spec=Repository)
    async with PaperExchangeClient(repository=repo, fill_delay=0) as client:
        order = _market_order(price=1e20)
        client._orders[order.id] = order
        repo.session.side_effect = RuntimeError("offline")
        await client._simulate_fill(order)
        assert order.status == ExchangeOrderStatusEnum.CLOSED
        assert client._execution_queue.get_nowait().fees is None


@pytest.mark.asyncio
async def test_paper_fee_uses_one_catalog_session(
    future_catalog_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Skip source instrument and spec reads for mapped paper fills.

    Given: A mapped paper instrument,
    When: The simulator charges a priced order,
    Then: The fee requires only the quote lookup session.
    """
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 80.0)
    async with PaperExchangeClient(repository=future_catalog_repo, fill_delay=0) as client:
        with patch.object(
            future_catalog_repo, "session", wraps=future_catalog_repo.session
        ) as read:
            fill = await _priced_fill(client, "BTC-USD")
        assert fill.fee_usd_equiv == 8.0
        read.assert_called_once_with()


async def _seed_shared_alias(repo: SQLAlchemyRepository, alias: str, second: str) -> None:
    """Register two active venues with the same wire name."""
    now = datetime.now(UTC)
    async with repo.session() as session:
        for index, symbol in enumerate(sorted({"EUR-PLN", second})):
            base, quote = symbol.split("-")
            session.add(
                Symbol(
                    public_id=symbol,
                    native_symbol=symbol,
                    base=base,
                    quote=quote,
                    asset_type="forex",
                    created_at=now,
                    timestamp=now,
                    session_id="test",
                    sequence_id=index,
                )
            )
        for index, (venue, symbol) in enumerate((("kraken", "EUR-PLN"), ("walutomat", second))):
            session.add(
                Instrument(
                    public_id=f"{venue}-{symbol}",
                    symbol_public_id=symbol,
                    exchange=venue,
                    timestamp=now,
                    session_id="test",
                    sequence_id=index,
                )
            )
            session.add(
                SymbolAlias(
                    symbol_public_id=symbol,
                    exchange=venue,
                    channel="rest",
                    exchange_symbol=alias,
                    created_at=now,
                    timestamp=now,
                    session_id="test",
                    sequence_id=index,
                )
            )
        await session.commit()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("native_quote", "expected"), [(None, "PLN"), ("", "PLN"), ("  ", "PLN"), ("CHF", "CHF")]
)
async def test_paper_fee_prefers_usable_native_quote_then_alias(
    future_catalog_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    native_quote: str | None,
    expected: str,
) -> None:
    """Resolve the fee from catalog quotes before parsing the pair.

    Given: A native EUR-USD row and an alias quoted in PLN,
    When: A priced order fills,
    Then: A usable native quote wins and a missing or blank quote yields to the alias.
    """
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 80.0)
    await _seed_shared_alias(future_catalog_repo, "EUR-USD", "EUR-PLN")
    now = datetime.now(UTC)
    async with future_catalog_repo.session() as session:
        session.add(
            Symbol(
                public_id="native",
                native_symbol="EUR-USD",
                base="EUR",
                quote=native_quote,
                asset_type="index",
                created_at=now,
                timestamp=now,
                session_id="test",
                sequence_id=1,
            )
        )
        await session.commit()
    async with PaperExchangeClient(repository=future_catalog_repo, fill_delay=0) as client:
        fill = await _priced_fill(client, "EUR-USD")
        assert fill.fees == [ExecutionFeeBreakdown(asset=expected, quantity=8.0)]


@pytest.mark.asyncio
async def test_paper_fee_warns_once_per_catalog_outage(
    future_catalog_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Report each catalog outage even when pair fallback keeps charging fees.

    Given: A working catalog and pairs with recognized quotes,
    When: Two lookups fail, one succeeds and another fails,
    Then: Only the first failure of each outage warns and the repeat logs at debug.
    """
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 80.0)
    async with PaperExchangeClient(repository=future_catalog_repo, fill_delay=0) as client:
        await _priced_fill(client, "BTC-USD")
        with patch("snapper.infrastructure.exchanges.paper_fees.logger") as log:
            with patch.object(future_catalog_repo, "session", side_effect=RuntimeError("offline")):
                await _priced_fill(client, "BTC-USD")
                await _priced_fill(client, "EUR-PLN")
            log.warning.assert_called_once()
            assert log.warning.call_args.args[1] == "BTC-USD"
            log.debug.assert_called_once()
            assert log.debug.call_args.args[1] == "EUR-PLN"
            await _priced_fill(client, "BTC-USD")
            with patch.object(future_catalog_repo, "session", side_effect=RuntimeError("offline")):
                await _priced_fill(client, "GBP-CHF")
            assert log.warning.call_count == 2
            assert log.warning.call_args.args[1] == "GBP-CHF"
            log.debug.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("second", ["EUR-PLN", "USD-PLN"])
async def test_paper_fee_shared_alias_recovers_after_outage(
    future_catalog_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, second: str
) -> None:
    """Retry a shared alias even after a fee-free fill.

    Given: Two venues that agree on the quote for EURPLN,
    When: The catalog fails on one fill and recovers for the next,
    Then: Only the first fill is fee-free and the second pays in PLN.
    """
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 80.0)
    await _seed_shared_alias(future_catalog_repo, "EURPLN", second)
    async with PaperExchangeClient(repository=future_catalog_repo, fill_delay=0) as client:
        with patch("snapper.infrastructure.exchanges.implementations.paper.logger") as log:
            with patch.object(future_catalog_repo, "session", side_effect=RuntimeError("offline")):
                assert (await _priced_fill(client, "EURPLN")).fees is None
            fill = await _priced_fill(client, "EURPLN")
            assert fill.fees == [ExecutionFeeBreakdown(asset="PLN", quantity=8.0)]
            assert fill.fee_usd_equiv is None
            log.warning.assert_called_once()


@pytest.mark.asyncio
async def test_paper_fee_conflicting_alias_skips_pair_fallback(
    future_catalog_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Honor catalog conflicts even for names that look like currency pairs.

    Given: Two venues with conflicting quotes for the same wire name,
    When: The client fills twice without a venue and once with a specific venue,
    Then: Only the venue-specific order pays a fee and the conflict warns once.
    """
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 80.0)
    await _seed_shared_alias(future_catalog_repo, "EUR/PLN", "EUR-USD")
    async with PaperExchangeClient(repository=future_catalog_repo, fill_delay=0) as client:
        with patch("snapper.infrastructure.exchanges.implementations.paper.logger.warning") as warn:
            for _ in range(2):
                assert (await _priced_fill(client, "EUR/PLN")).fees is None
            warn.assert_called_once()
    async with PaperExchangeClient(
        repository=future_catalog_repo, fill_delay=0, source_exchange=ExchangeEnum.WALUTOMAT
    ) as client:
        assert (await _priced_fill(client, "EUR/PLN")).fee_usd_equiv == 8.0


@pytest.mark.asyncio
@pytest.mark.parametrize("disconnect", [False, True])
async def test_cancel_during_fee_lookup(monkeypatch: pytest.MonkeyPatch, disconnect: bool) -> None:
    """A cancellation racing a fee lookup prevents both the charge and the fill.

    Given: An open priced order,
    When: It is canceled or the client disconnects during the catalog read,
    Then: No fill is published and the order carries no fee.
    """
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 80.0)
    started = asyncio.Event()
    resume = asyncio.Event()

    async def delayed_terms(*args: object) -> PaperFeeTerms:
        """Hold the simulator at the fee lookup until cancellation."""
        started.set()
        await resume.wait()
        return PaperFeeTerms(quotes=frozenset({"USD"}))

    async with PaperExchangeClient(fill_delay=0) as client:
        with patch(
            "snapper.infrastructure.exchanges.implementations.paper.paper_fee_terms", delayed_terms
        ):
            order = await client.create_order(
                ExchangeOrderRequest(
                    symbol="BTC-USD",
                    side=OrderSideEnum.BUY,
                    type=ExchangeOrderTypeEnum.MARKET,
                    amount=2.0,
                    price=500.0,
                    client_order_id="cancel-fee",
                )
            )
            await asyncio.wait_for(started.wait(), timeout=2)
            if disconnect:
                await client.disconnect()
            else:
                await client.cancel_order(order.id)
                resume.set()
                await asyncio.gather(*client._fill_simulator_tasks)
        assert order.status == ExchangeOrderStatusEnum.CANCELED
        assert order.fee is None
        assert client._execution_queue.empty()


@pytest.mark.asyncio
async def test_fee_free_market_fill_keeps_resolved_price(monkeypatch: pytest.MonkeyPatch) -> None:
    """A fee-free priceless market fill still records its fill price for corrective fills.

    Given: A priceless market order and a zero paper fee rate,
    When: The simulator fills it at a resolved source price,
    Then: The snapshot carries that price and no fee, so a missed stream
        frame can still be reconciled at the original price.
    """
    monkeypatch.setattr(get_bootstrap_settings(), "paper_fee_bps", 0.0)
    async with PaperExchangeClient(fill_delay=0) as client:
        order = _market_order(price=None)
        client._orders[order.id] = order
        with patch.object(client, "_resolve_market_fill_price", AsyncMock(return_value=432.5)):
            await client._simulate_fill(order)
        assert order.status == ExchangeOrderStatusEnum.CLOSED
        assert order.price == 432.5
        assert order.fee is None
