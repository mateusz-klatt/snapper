"""Verify bounded quote and funding capture on already received venue ticks."""

import asyncio
import math
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from types import ModuleType
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import Mock
from unittest.mock import patch

import pytest
from sqlalchemy import event
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.config.app import AppSettings
from snapper.core.types import ExchangeEnum
from snapper.data.market_quote_funding_samples import QuoteFundingSample
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import TickerUpdate
from snapper.messaging.publishers import kraken
from snapper.messaging.publishers import kraken_futures
from snapper.messaging.publishers import quote_funding_capture
from snapper.messaging.publishers.kraken import KrakenMarketDataPublisher
from snapper.messaging.publishers.kraken_futures import KrakenFuturesMarketDataPublisher
from snapper.messaging.publishers.quote_funding_capture import KrakenQuoteFundingCapture
from snapper.messaging.publishers.quote_funding_capture import _capture_repository

_MINUTE = datetime(2026, 12, 30, 2, 20, tzinfo=UTC)
_CUTOFF = _MINUTE + timedelta(minutes=1)
_SETTLEMENT = _MINUTE + timedelta(hours=1)


def _ticker(symbol: str) -> TickerUpdate:
    """Return one normalized book with sizes."""
    return TickerUpdate(
        symbol=symbol,
        bid=100,
        bid_qty=0.25,
        ask=101,
        ask_qty=0.5,
        last=100,
        volume=20,
        vwap=100,
        low=90,
        high=110,
        change=1,
        change_pct=1,
        quote_bid_size=0.25,
        quote_ask_size=0.5,
    )


def _samples(write: AsyncMock) -> list[QuoteFundingSample]:
    """Return the samples that reached the most recent writer call."""
    call = write.await_args
    assert call is not None
    return cast(list[QuoteFundingSample], call.args[1])


@pytest.fixture
def writer(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    """Observe writer calls without opening a database connection."""
    write = AsyncMock()
    monkeypatch.setattr(quote_funding_capture, "write_quote_funding_samples", write)
    return write


async def test_capture_writes_only_the_previous_minute(writer: AsyncMock) -> None:
    """Keep the freshest receiver clock and never borrow from adjacent minutes.

    Given: Eligible and ineligible frames span several receipt minutes.
    When: The writer flushes at successive minute cutoffs.
    Then: Each write contains only the latest eligible frame from its own minute.
    """
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=False)
    earlier = _MINUTE - timedelta(minutes=2)
    recent = _MINUTE + timedelta(seconds=50)
    capture.observe(_ticker("ETH-USD"), earlier)
    capture.observe(_ticker("BTC-USD"), _MINUTE)
    capture.observe(replace(_ticker("BTC-USD"), bid=101, ask=102, venue_timestamp=recent), recent)
    capture.observe(_ticker("BTC-USD"), _MINUTE + timedelta(seconds=20))
    capture.observe(_ticker("ETH-USD"), _CUTOFF)
    capture.observe(_ticker("BTC-EUR"), recent)
    capture.observe(replace(_ticker("ETH-USD"), is_delayed=True), recent)
    await capture._write_previous_minute(_CUTOFF + timedelta(seconds=1))
    first = _samples(writer)
    assert len(first) == 1
    assert first[0].asset == "BTC"
    assert first[0].minute_at == _MINUTE
    assert first[0].received_at == first[0].venue_at == recent
    assert first[0].bid == 101

    capture.observe(_ticker("BTC-USD"), recent)
    await capture._write_previous_minute(_CUTOFF)
    assert writer.await_count == 1

    await capture._write_previous_minute(_CUTOFF + timedelta(minutes=1))
    assert _samples(writer)[0].asset == "ETH"
    assert _samples(writer)[0].minute_at == _CUTOFF

    await capture._write_previous_minute(_CUTOFF + timedelta(minutes=2))
    assert writer.await_count == 2


async def test_missed_minute_is_discarded_without_backfill(writer: AsyncMock) -> None:
    """A scheduling gap never writes an older bucket as a new observation.

    Given: A pending quote from before a missed minute boundary.
    When: The writer next flushes after another minute has elapsed.
    Then: The old quote is discarded.
    """
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=False)
    capture.observe(_ticker("BTC-USD"), _MINUTE)
    await capture._write_previous_minute(_CUTOFF + timedelta(minutes=1))
    writer.assert_not_awaited()
    assert not capture._buckets


async def test_forecast_only_update_keeps_the_book_and_its_clock(writer: AsyncMock) -> None:
    """A later forecast updates only funding, including a signed zero.

    Given: A book update followed by a forecast-only update in the same minute.
    When: The sampler flushes the minute.
    Then: The book keeps its original clocks and the forecast retains its signed zero.
    """
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=True)
    ticker = _ticker("BTC-USD-PERP")
    book_receipt = _MINUTE + timedelta(seconds=10)
    book_time = _MINUTE + timedelta(seconds=9)
    funding_receipt = _MINUTE + timedelta(seconds=30)
    funding_time = _MINUTE + timedelta(seconds=29)
    capture.observe(
        replace(ticker, quote_venue_timestamp=book_time, quote_book_present=True),
        book_receipt,
    )
    capture.observe(
        replace(
            ticker,
            bid=0,
            ask=0,
            quote_venue_timestamp=funding_time,
            quote_book_present=False,
            predicted_relative_funding=-0.0,
            next_funding_at=_SETTLEMENT,
        ),
        funding_receipt,
    )
    await capture._write_previous_minute(_CUTOFF)

    sample = _samples(writer)[0]
    assert sample.is_perpetual
    assert (sample.bid, sample.bid_size, sample.ask, sample.ask_size) == (100, 0.25, 101, 0.5)
    assert (sample.received_at, sample.venue_at) == (book_receipt, book_time)
    assert (sample.funding_received_at, sample.funding_venue_at) == (funding_receipt, funding_time)
    assert sample.next_funding_at == _SETTLEMENT
    assert sample.predicted_relative_funding == 0
    assert math.copysign(1, sample.predicted_relative_funding) == -1


async def test_native_time_selects_book_and_forecast_independently(writer: AsyncMock) -> None:
    """Prefer newer native evidence even when callbacks drain out of order.

    Given: One book and one forecast with native times, plus older and undated later arrivals.
    When: Both observation groups are written at the minute cutoff.
    Then: Each group retains its latest native time and undated observations use receipt order.
    """
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=True)
    ticker = _ticker("BTC-USD-PERP")
    book_at = _MINUTE + timedelta(seconds=5)
    funding_at = _MINUTE + timedelta(seconds=10)
    book = replace(ticker, quote_venue_timestamp=book_at, quote_book_present=True)
    forecast = replace(
        ticker,
        quote_venue_timestamp=funding_at,
        quote_book_present=False,
        predicted_relative_funding=0.001,
        next_funding_at=_SETTLEMENT,
    )
    capture.observe(book, book_at)
    capture.observe(forecast, funding_at)
    capture.observe(
        replace(forecast, quote_venue_timestamp=_MINUTE, predicted_relative_funding=0.003),
        funding_at + timedelta(seconds=1),
    )
    capture.observe(replace(book, quote_venue_timestamp=_MINUTE, bid=98), funding_at)
    capture.observe(replace(book, quote_venue_timestamp=None, bid=99), funding_at)
    capture.observe(replace(book, bid=100.5), funding_at)
    capture.observe(
        replace(forecast, quote_venue_timestamp=None), funding_at + timedelta(seconds=2)
    )
    undated = _ticker("ETH-USD-PERP")
    capture.observe(undated, book_at)
    capture.observe(replace(undated, bid=100.25), funding_at)
    await capture._write_previous_minute(_CUTOFF)
    btc, eth = _samples(writer)
    assert (btc.bid, btc.venue_at, btc.received_at) == (100.5, book_at, funding_at)
    assert btc.funding_venue_at == btc.funding_received_at == funding_at
    assert btc.predicted_relative_funding == 0.001
    assert (eth.bid, eth.venue_at, eth.received_at) == (100.25, None, funding_at)


@pytest.mark.parametrize(
    ("rate", "settlement", "venue_at", "retained"),
    [
        (0.001, _SETTLEMENT, None, True),
        (0.001, _SETTLEMENT, _MINUTE, True),
        (0.001, _CUTOFF, None, True),
        (0.001, _CUTOFF - timedelta(milliseconds=1), None, False),
        (0.001, None, None, False),
        (None, _SETTLEMENT, None, False),
        (math.inf, _SETTLEMENT, None, False),
        (0.001, _SETTLEMENT, _CUTOFF, False),
        (0.001, _SETTLEMENT, _CUTOFF + timedelta(seconds=1), False),
        (0.001, _SETTLEMENT, _MINUTE - timedelta(seconds=1), False),
    ],
)
async def test_forecast_only_capture_checks_the_original_cutoff(
    rate: float | None,
    settlement: datetime | None,
    venue_at: datetime | None,
    retained: bool,
    writer: AsyncMock,
) -> None:
    """Keep missing book columns and reject expired, malformed, and future readings.

    Given: Forecast-only updates with different source clocks and settlement times.
    When: The sampler flushes the minute.
    Then: Only eligible forecasts are stored, with absent book fields preserved.
    """
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=True)
    capture.observe(
        replace(
            _ticker("ETH-USD-PERP"),
            quote_venue_timestamp=venue_at,
            quote_book_present=False,
            predicted_relative_funding=rate,
            next_funding_at=settlement,
        ),
        _MINUTE,
    )
    await capture._write_previous_minute(_CUTOFF)
    if not retained:
        writer.assert_not_awaited()
        return
    sample = _samples(writer)[0]
    assert sample.received_at is None
    assert sample.venue_at is None
    assert (sample.bid, sample.bid_size, sample.ask, sample.ask_size) == (None,) * 4
    assert sample.funding_received_at == _MINUTE
    assert sample.funding_venue_at == venue_at
    assert sample.predicted_relative_funding == rate


@pytest.mark.parametrize(
    ("book", "expected"),
    [
        ((102, 1, 101, 1), (None, None, None, None)),
        ((math.nan, 0.25, 101, -1), (None, None, 101, None)),
        ((100, math.inf, -1, 0.25), (100, None, None, None)),
    ],
)
async def test_capture_keeps_invalid_book_fields_absent(
    book: tuple[float, float, float, float],
    expected: tuple[float | None, float | None, float | None, float | None],
    writer: AsyncMock,
) -> None:
    """Represent invalid or crossed book fields as nulls, never numeric sentinels.

    Given: A book with crossed prices or invalid prices and sizes.
    When: The sampler flushes the minute.
    Then: Invalid quote fields are persisted as null.
    """
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=False)
    ticker = replace(
        _ticker("BTC-USD"), bid=book[0], quote_bid_size=book[1], ask=book[2], quote_ask_size=book[3]
    )
    capture.observe(ticker, _MINUTE)
    await capture._write_previous_minute(_CUTOFF)
    sample = _samples(writer)[0]
    assert (sample.bid, sample.bid_size, sample.ask, sample.ask_size) == expected
    assert sample.received_at == _MINUTE
    assert sample.funding_received_at is None


@pytest.mark.parametrize(
    ("is_perpetual", "symbol"),
    [(False, "BTC-USD"), (True, "BTC-USD-PERP")],
)
async def test_capture_preserves_zero_size_in_both_venues(
    is_perpetual: bool, symbol: str, writer: AsyncMock
) -> None:
    """Preserve native size zero and an absent size as distinct observations.

    Given: A valid bid and ask, with a reported bid size of zero and an absent ask size.
    When: Either supported venue writes the sample.
    Then: The stored sizes preserve the explicit zero and null.
    """
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=is_perpetual)
    capture.observe(replace(_ticker(symbol), quote_bid_size=0, quote_ask_size=None), _MINUTE)
    await capture._write_previous_minute(_CUTOFF)
    sample = _samples(writer)[0]
    assert (sample.bid, sample.bid_size, sample.ask, sample.ask_size) == (100, 0, 101, None)


async def test_invalid_supplied_clocks_have_rate_limited_diagnostics(
    monkeypatch: pytest.MonkeyPatch, writer: AsyncMock
) -> None:
    """Count malformed clocks and leave the ticker observation path silent.

    Given: Explicit invalid native clocks and an invalid funding time on an otherwise valid book.
    When: The sampler observes them and reports diagnostics at controlled intervals.
    Then: No invalid times enter storage and warnings include cumulative separate counts.
    """
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=True)
    log = Mock()
    monotonic = Mock(side_effect=[0.0, 59.0, 60.0])
    monkeypatch.setattr(quote_funding_capture, "logger", log)
    monkeypatch.setattr(quote_funding_capture, "monotonic", monotonic)
    ticker = _ticker("BTC-USD-PERP")
    malformed_source = replace(ticker, quote_invalid_venue_time=True, bid=95)
    capture.observe(malformed_source, _MINUTE)
    capture.observe(
        replace(
            ticker,
            quote_invalid_funding_time=True,
            predicted_relative_funding=0.005,
            next_funding_at=_SETTLEMENT,
        ),
        _MINUTE,
    )
    log.warning.assert_not_called()
    await capture._write_previous_minute(_CUTOFF)
    sample = _samples(writer)[0]
    assert sample.bid == 100
    assert sample.funding_received_at is None
    capture._report_diagnostics()
    assert log.warning.call_count == 1
    capture.observe(malformed_source, _CUTOFF)
    capture._report_diagnostics()
    assert log.warning.call_count == 1
    capture._report_diagnostics()
    assert log.warning.call_count == 2
    assert log.warning.call_args.args[-1] == {"invalid_venue_times": 2, "invalid_funding_times": 1}


async def test_reconnect_discards_old_samples_and_queued_messages(writer: AsyncMock) -> None:
    """Only frames received on or after the reset are eligible again.

    Given: Pending observations and a feed reset.
    When: The sampler receives a queued pre-reset tick and a fresh tick.
    Then: Only the fresh tick reaches storage.
    """
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=False)
    reset_at = _MINUTE + timedelta(seconds=30)
    capture.observe(_ticker("BTC-USD"), _MINUTE)
    capture.reset(reset_at)
    capture.observe(_ticker("BTC-USD"), _MINUTE + timedelta(seconds=29))
    capture.observe(_ticker("ETH-USD"), reset_at)
    await capture._write_previous_minute(_CUTOFF)
    assert [sample.asset for sample in _samples(writer)] == ["ETH"]


@pytest.mark.parametrize("slow", [False, True])
async def test_capture_drops_failed_or_slow_database_writes(
    slow: bool, writer: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Failure drops the current bucket and leaves subsequent minutes available.

    Given: A database write that fails or exceeds the deadline.
    When: The sampler flushes the failing minute and the following minute.
    Then: Only the following minute's observations remain available to write.
    """
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=False)
    if slow:
        writer.side_effect = _wait_forever
        monkeypatch.setattr(quote_funding_capture, "_WRITE_TIMEOUT_SECONDS", 0)
    else:
        writer.side_effect = OSError("database unavailable")
    capture.observe(_ticker("BTC-USD"), _MINUTE)
    await capture._write_previous_minute(_CUTOFF)

    writer.side_effect = None
    capture.observe(_ticker("ETH-USD"), _CUTOFF)
    await capture._write_previous_minute(_CUTOFF + timedelta(minutes=1))
    assert writer.await_count == 2
    assert [sample.asset for sample in _samples(writer)] == ["ETH"]
    assert capture.dropped_writes == capture.dropped_rows == 1
    assert capture.write_timeouts == int(slow)


async def _wait_forever(_repository: Repository, _samples: list[QuoteFundingSample]) -> None:
    """Suspend a simulated DB write until the capture deadline cancels it."""
    await asyncio.Event().wait()


async def test_capture_propagates_external_cancellation(writer: AsyncMock) -> None:
    """An explicitly cancelled writer is not interpreted as a retryable failure.

    Given: A writer cancelled while persisting a pending bucket.
    When: The sampler attempts to flush that bucket.
    Then: Cancellation propagates and the bucket is consumed.
    """
    writer.side_effect = asyncio.CancelledError
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=False)
    capture.observe(_ticker("BTC-USD"), _MINUTE)
    with pytest.raises(asyncio.CancelledError):
        await capture._write_previous_minute(_CUTOFF)
    await capture._write_previous_minute(_CUTOFF)
    assert writer.await_count == 1


async def test_capture_keeps_the_existing_sqlite_repository() -> None:
    """Preserve access to SQLite databases scoped to one engine.

    Given: The publisher uses an in-memory SQLite repository.
    When: The quote recorder selects its repository.
    Then: The recorder can access the same engine and its in-memory tables.
    """
    repository = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:", caller_disposes=True)
    try:
        async with _capture_repository(repository) as capture_repository:
            assert capture_repository is repository
    finally:
        await repository.engine.dispose()


@pytest.mark.parametrize("outcome", ["normal", "error", "cancelled"])
async def test_postgresql_capture_owns_and_disposes_its_engine(
    outcome: str, writer: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Use a dedicated PostgreSQL repository for the full recorder task lifetime.

    Given: A live repository with a lazy PostgreSQL engine and no database server.
    When: The recorder writes a bucket and then returns, fails, or is cancelled.
    Then: The recorder uses the same URL with its own application name and pool,
        and only its engine is disposed when the task ends.
    """
    url = "postgresql+asyncpg://recorder@127.0.0.1/snapper_test"
    live = SQLAlchemyRepository(url, application_name="snapper-live", caller_disposes=True)
    live_disposed = Mock()
    dedicated_disposed = Mock()
    live_session = Mock(side_effect=AssertionError("recorder used the live session"))
    event.listen(live.engine.sync_engine, "engine_disposed", live_disposed)
    monkeypatch.setattr(live, "session", live_session)
    capture = KrakenQuoteFundingCapture(live, is_perpetual=False)
    waiting_for_cancel = asyncio.Event()
    capture.observe(_ticker("BTC-USD"), _MINUTE)

    async def record_then_exit() -> None:
        """Flush a real recorder bucket before taking the requested exit path."""
        dedicated = capture._repository
        assert isinstance(dedicated, SQLAlchemyRepository)
        assert dedicated.engine.pool is not live.engine.pool
        event.listen(dedicated.engine.sync_engine, "engine_disposed", dedicated_disposed)
        await capture._write_previous_minute(_CUTOFF)
        dedicated_disposed.assert_not_called()
        if outcome == "error":
            raise RuntimeError("recorder loop failed")
        if outcome == "cancelled":
            waiting_for_cancel.set()
            await asyncio.Future[None]()

    monkeypatch.setattr(capture, "_run", record_then_exit)
    try:
        with patch(
            "snapper.data.repository.create_async_engine", wraps=create_async_engine
        ) as factory:
            if outcome == "cancelled":
                async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
                    task = tasks.create_task(capture.run())
                    await waiting_for_cancel.wait()
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
            else:
                await capture.run()

        factory.assert_called_once()
        assert factory.call_args.args == (url,)
        assert factory.call_args.kwargs["connect_args"]["server_settings"] == {
            "timezone": "UTC",
            "application_name": "snapper-quote-funding",
        }
        writer.assert_awaited_once()
        assert writer.await_args is not None
        dedicated = writer.await_args.args[0]
        assert dedicated is not live
        dedicated_disposed.assert_called_once_with(dedicated.engine.sync_engine)
        live_session.assert_not_called()
        live_disposed.assert_not_called()
        assert capture._repository is live
    finally:
        await live.engine.dispose()


async def test_capture_task_contains_unexpected_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    """A recorder loop error stays inside its task.

    Given: The recorder loop raises an unexpected exception.
    When: The background task runs.
    Then: It logs the failure and completes without raising into the publisher.
    """
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=False)
    failing_loop = AsyncMock(side_effect=RuntimeError("clock failed"))
    warning = Mock()
    monkeypatch.setattr(capture, "_run", failing_loop)
    monkeypatch.setattr(quote_funding_capture.logger, "warning", warning)

    await capture.run()

    failing_loop.assert_awaited_once()
    warning.assert_called_once_with(
        "Kraken {} quote snapshot task stopped: {}", "spot", "RuntimeError"
    )


async def test_sampler_waits_two_seconds_and_keeps_each_original_cutoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The grace window changes when the writer runs and leaves the cutoff unchanged.

    Given: A clock that wakes during grace, then misses a later cutoff entirely.
    When: The sampler runs until it is cancelled.
    Then: Only the eligible cutoffs flush at their scheduled offset.
    """
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=False)
    current = _MINUTE + timedelta(seconds=45)
    resumed = _CUTOFF + timedelta(minutes=3)
    releases = iter(
        [
            _CUTOFF + timedelta(seconds=1),
            _CUTOFF + timedelta(seconds=2),
            resumed - timedelta(seconds=55),
            resumed + timedelta(seconds=2),
        ]
    )
    clock = Mock(now=lambda _tz: current)

    async def advance(_delay: float) -> None:
        """Move the mock wall clock through early wake, grace, and a long delay."""
        nonlocal current
        try:
            current = next(releases)
        except StopIteration:
            raise asyncio.CancelledError from None

    sleep = AsyncMock(side_effect=advance)
    write = AsyncMock()
    monkeypatch.setattr(quote_funding_capture, "datetime", clock)
    monkeypatch.setattr(quote_funding_capture.asyncio, "sleep", sleep)
    monkeypatch.setattr(capture, "_write_previous_minute", write)

    with pytest.raises(asyncio.CancelledError):
        await capture.run()

    assert [call.args[0] for call in sleep.await_args_list] == [17, 1, 60, 57, 60]
    assert [call.args[0] for call in write.await_args_list] == [_CUTOFF, resumed]


@pytest.mark.parametrize("is_perpetual", [False, True])
async def test_retention_slot_runs_once_daily_only_in_spot(
    is_perpetual: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bound retention to the Spot publisher's off-hour slot.

    Given: Spot and perpetual samplers passing ordinary and retention cutoffs.
    When: The same eligible cutoff is seen twice, followed by the next day's slot.
    Then: Only Spot prunes, once per date at the scheduled UTC minute.
    """
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=is_perpetual)
    prune = AsyncMock()
    monkeypatch.setattr(capture, "_prune", prune)
    slot = _MINUTE.replace(hour=3, minute=17)
    tomorrow = slot + timedelta(days=1)
    for cutoff in (slot - timedelta(minutes=1), slot, slot, slot + timedelta(minutes=1), tomorrow):
        await capture._prune_if_due(cutoff)
    assert [call.args[0] for call in prune.await_args_list] == (
        [] if is_perpetual else [slot, tomorrow]
    )


async def test_retention_uses_90_day_cutoff_and_drops_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retention failure does not propagate into the feed or change the cutoff.

    Given: A retention query whose database call fails.
    When: The sampler prunes expired observations.
    Then: The failure is contained and the query uses the 90-day cutoff.
    """
    repository = Mock(spec=Repository)
    capture = KrakenQuoteFundingCapture(repository, is_perpetual=False)
    prune = AsyncMock(side_effect=OSError("database unavailable"))
    monkeypatch.setattr(quote_funding_capture, "prune_quote_funding_samples", prune)
    await capture._prune(_CUTOFF)
    prune.assert_awaited_once_with(repository, _CUTOFF - timedelta(days=90))


@pytest.mark.parametrize(
    ("publisher_class", "module", "client_class"),
    [
        (KrakenMarketDataPublisher, kraken, "KrakenExchangeClient"),
        (KrakenFuturesMarketDataPublisher, kraken_futures, "KrakenFuturesExchangeClient"),
    ],
)
@pytest.mark.parametrize("enabled", [False, True])
async def test_venue_capture_uses_only_the_existing_client_and_optional_task(
    publisher_class: type[KrakenMarketDataPublisher] | type[KrakenFuturesMarketDataPublisher],
    module: ModuleType,
    client_class: str,
    enabled: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only opting in enables metadata and starts one cancellable task.

    Given: A Kraken publisher with capture explicitly enabled or disabled.
    When: The publisher creates its exchange client and starts optional tasks.
    Then: The enabled case uses one existing client and one cancellable sampling task.
    """
    factory = Mock()
    monkeypatch.setattr(module, client_class, factory)
    publisher = publisher_class(symbols=[])
    publisher.settings = Mock(spec=AppSettings, kraken_quote_funding_capture_enabled=enabled)
    publisher.repository = Mock(spec=Repository)

    client = publisher._create_exchange_client()
    publisher._start_quote_funding_capture(publisher._extra_background_tasks)

    factory.assert_called_once_with()
    assert client is factory.return_value
    assert factory.return_value.enable_quote_funding_capture.call_count == int(enabled)
    assert len(publisher._extra_background_tasks) == int(enabled)
    assert (publisher._quote_funding_capture is not None) is enabled
    await publisher._stop_extra_background_tasks()
    assert publisher._quote_funding_capture is None


def test_non_kraken_publishers_never_start_capture(monkeypatch: pytest.MonkeyPatch) -> None:
    """Scope the capture to the exact Spot and Futures publisher identities.

    Given: Capture enabled on a publisher outside the supported Kraken venues.
    When: The publisher starts its optional tasks.
    Then: No capture task is created.
    """
    publisher = KrakenMarketDataPublisher(symbols=[])
    publisher.settings = Mock(spec=AppSettings, kraken_quote_funding_capture_enabled=True)
    monkeypatch.setattr(publisher, "_get_exchange_name", lambda: ExchangeEnum.KRAKEN_EQUITIES)
    publisher._start_quote_funding_capture(publisher._extra_background_tasks)
    assert not publisher._extra_background_tasks


async def test_funding_capture_sees_native_ticks_before_bus_dedup_and_resets(
    monkeypatch: pytest.MonkeyPatch,
    writer: AsyncMock,
) -> None:
    """Funding-only changes reach the sampler without changing ordinary tick delivery.

    Given: A native book tick and a second tick with matching book values and a forecast.
    When: Both ticks pass through the publisher and the sampler flushes before a reset.
    Then: The bus publishes once, the sampler retains the forecast, and reset clears pending data.
    """
    publisher = KrakenFuturesMarketDataPublisher(symbols=[])
    publish = AsyncMock()
    monkeypatch.setattr(publisher, "_publish_message", publish)
    monkeypatch.setattr(publisher, "_ensure_instrument", AsyncMock(return_value=None))
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=True)
    publisher._quote_funding_capture = capture
    first = replace(_ticker("BTC-USD-PERP"), quote_received_at=_MINUTE, quote_book_present=True)
    later = replace(
        first,
        quote_received_at=_MINUTE + timedelta(seconds=20),
        quote_book_present=False,
        predicted_relative_funding=0.001,
        next_funding_at=_SETTLEMENT,
    )
    await publisher._process_tick(first, ExchangeEnum.KRAKEN_FUTURES)
    await publisher._process_tick(later, ExchangeEnum.KRAKEN_FUTURES)
    publish.assert_awaited_once()
    await capture._write_previous_minute(_CUTOFF)
    sample = _samples(writer)[0]
    assert sample.received_at == _MINUTE
    assert sample.funding_received_at == later.quote_received_at

    await publisher._process_tick(
        replace(first, quote_received_at=_CUTOFF), ExchangeEnum.KRAKEN_FUTURES
    )
    publisher._mark_minute_feed_break()
    await capture._write_previous_minute(_CUTOFF + timedelta(minutes=1))
    assert writer.await_count == 1


async def test_bad_capture_clock_keeps_ordinary_tick_delivery(
    monkeypatch: pytest.MonkeyPatch, writer: AsyncMock
) -> None:
    """A malformed recorder clock leaves ordinary price delivery live.

    Given: A price tick with a naive datetime in the recorder-only venue clock.
    When: The publisher processes the tick and the recorder flushes.
    Then: The price publishes and the recorder drops the bad observation.
    """
    publisher = KrakenFuturesMarketDataPublisher(symbols=[])
    publish = AsyncMock()
    monkeypatch.setattr(publisher, "_publish_message", publish)
    monkeypatch.setattr(publisher, "_ensure_instrument", AsyncMock(return_value=None))
    capture = KrakenQuoteFundingCapture(Mock(spec=Repository), is_perpetual=True)
    publisher._quote_funding_capture = capture
    tick = replace(
        _ticker("BTC-USD-PERP"),
        quote_received_at=_MINUTE,
        quote_venue_timestamp=_MINUTE.replace(tzinfo=None),
    )

    await publisher._process_tick(tick, ExchangeEnum.KRAKEN_FUTURES)
    await capture._write_previous_minute(_CUTOFF)

    publish.assert_awaited_once()
    writer.assert_not_awaited()
    assert capture._diagnostic_counts["observation_failures"] == 1
