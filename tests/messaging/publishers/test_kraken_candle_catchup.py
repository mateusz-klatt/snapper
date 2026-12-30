"""Bounded startup/outage reconciliation preserves data and live-event boundaries."""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Container
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from time import monotonic
from types import SimpleNamespace
from typing import Literal
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from freezegun import freeze_time
from freezegun.api import FrozenDateTimeFactory
from loguru import logger
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError

from snapper.config.app import AppSettings
from snapper.core.candle_identity import deterministic_candle_public_id
from snapper.core.json_types import JsonObject
from snapper.core.types import ExchangeEnum
from snapper.core.types import MarketDataExchange
from snapper.core.types import ProcessLifecycleEnum
from snapper.core.types import ProcessRoleEnum
from snapper.core.types import ProcessRunStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import ProcessRun
from snapper.data.models import where_current_revision
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import repair_source_versions
from snapper.data.repository_types import CandleRow
from snapper.data.repository_types import CandleUpsertRow
from snapper.data.repository_types import RepairSourceVersion
from snapper.infrastructure.exchanges._subscription_health import SubscriptionHealthTracker
from snapper.infrastructure.exchanges._trade_candle_builder import TradeCandleBuilder
from snapper.infrastructure.exchanges.contracts import CandleUpdate
from snapper.infrastructure.exchanges.contracts import TradeUpdate
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreak
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleBreakReason
from snapper.infrastructure.exchanges.trade_candle_stream import TradeCandleMark
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.publishers.base import _CANDLE_REPAIR_DEBOUNCE_S
from snapper.messaging.publishers.base import _CANDLE_REPAIR_MAX_CONCURRENCY
from snapper.messaging.publishers.base import MarketDataPublisherService
from snapper.messaging.publishers.base import _CandleRepairEntry
from snapper.messaging.publishers.base import _CandleRepairGroup
from snapper.messaging.publishers.base import _CandleRepairKey
from snapper.messaging.publishers.base import _LateCandleDropKey
from snapper.messaging.publishers.base import _PendingCandleRepair
from snapper.messaging.publishers.base import _PendingLateCandleDrop
from snapper.messaging.publishers.base import _window_minutes
from snapper.messaging.publishers.candle_aggregator import CandleAggregator
from snapper.messaging.publishers.kraken import KrakenMarketDataPublisher
from snapper.messaging.publishers.kraken import _KrakenStrategySymbols
from snapper.messaging.publishers.kraken_candle_catchup import CatchupCallbacks
from snapper.messaging.publishers.kraken_candle_catchup import CatchupDeferredError
from snapper.messaging.publishers.kraken_candle_catchup import CatchupPolicy
from snapper.messaging.publishers.kraken_candle_catchup import KrakenCandleCatchup
from snapper.messaging.publishers.kraken_candle_catchup import _failure_label
from snapper.messaging.publishers.kraken_candle_catchup import complete_repair_windows
from snapper.messaging.publishers.kraken_candle_catchup import repair_read_start
from snapper.messaging.publishers.native_candle_finalizer import NativeCandleFinalizer
from snapper.messaging.publishers.native_candle_finalizer import is_complete_historical_minute
from tests.helpers.candle_repair import BTC
from tests.helpers.candle_repair import ETH
from tests.helpers.candle_repair import seed_instrument
from tests.helpers.frozen_time import freeze_time_around_running_loop

INSTRUMENT_ID = "00000000-0000-4000-8000-0000000c0001"
OTHER_INSTRUMENT_ID = "00000000-0000-4000-8000-0000000c0002"
NOW = datetime(2026, 10, 28, 21, 35, 30, tzinfo=UTC)
START = NOW.replace(minute=25, second=0)


def _candle(symbol: str = "BTC-USD", minute: int = 25) -> CandleUpdate:
    """Build a full-field native candle inside the frozen historical window."""
    return CandleUpdate(
        symbol, 10.0, 12.0, 9.0, 11.0, 10.5, 7, 3.25, START.replace(minute=minute), 60
    )


def _row(minute: int) -> CandleRow:
    """Build one committed source minute with every native business field."""
    return {
        "open_at": START.replace(minute=minute),
        "timeframe": "1m",
        "open": 10.0,
        "high": 12.0,
        "low": 9.0,
        "close": 11.0,
        "volume": 3.25,
        "vwap": 10.5,
        "trades": 7,
        "source": "native",
        "complete": True,
        "public_id": f"minute-{minute}",
        "timestamp": NOW,
        "session_id": "fixture",
        "sequence_id": minute,
    }


def _sourced(derive: AsyncMock) -> AsyncMock:
    """Wrap a candle-only derivation mock so it also reports no source versions."""

    async def _with_sources(
        *args: object,
    ) -> tuple[CandleUpdate | None, frozenset[RepairSourceVersion]]:
        """Forward to the candle mock and pair its result with empty sources."""
        return await derive(*args), frozenset()

    return AsyncMock(side_effect=_with_sources)


def _committing(write: Callable[[list[CandleUpsertRow]], Awaitable[int]]) -> AsyncMock:
    """Adapt a row-list write double to the source-checked single-row commit."""

    async def _commit(row: CandleUpsertRow, _sources: frozenset[RepairSourceVersion]) -> bool:
        """Run the write double on the one row and report unchanged sources."""
        await write([row])
        return True

    return AsyncMock(side_effect=_commit)


class _Fixture:
    """Controllable external boundaries around the actual bounded coordinator."""

    def __init__(self) -> None:
        """Keep durable rows separate from committed repair notifications."""
        self.running = True
        self.symbols = ["BTC-USD"]
        self.resolve = AsyncMock(return_value=INSTRUMENT_ID)
        self.client = MagicMock(spec=KrakenExchangeClient)
        self.client.get_closed_1m_candles = AsyncMock(return_value=[_candle()])
        self.repository = MagicMock(spec=Repository)
        self.repository.filter_missing_candles = AsyncMock(side_effect=lambda rows: list(rows))
        self.repository.insert_missing_candles = AsyncMock(return_value=[])
        self.repository.correct_false_zero_candles = AsyncMock(return_value=[])
        self.committed = AsyncMock()
        self.tracker = SequenceTracker()

    def worker(self, policy: CatchupPolicy = CatchupPolicy()) -> KrakenCandleCatchup:
        """Bind actual reconciliation to deterministic clocks and finite boundaries."""
        return KrakenCandleCatchup(
            self.repository,
            self.client,
            CatchupCallbacks(
                lambda: self.symbols,
                self.resolve,
                self.committed,
                lambda: self.running,
                self.tracker,
                lambda: NOW,
            ),
            policy,
        )


@pytest.mark.parametrize(
    "field,value",
    [
        ("history_minutes", 0),
        ("history_minutes", 720),
        ("priority_history_minutes", 119),
        ("priority_history_minutes", 720),
        ("priority_history_minutes", float("inf")),
        ("symbols_per_pass", -1),
        ("symbols_per_pass", 1),
        ("attempt_seconds", float("inf")),
        ("pass_seconds", float("nan")),
        ("minimum_spacing_seconds", 61.0),
        ("sweep_spacing_seconds", 0.0),
    ],
)
def test_policy_rejects_unbounded_or_unpaced_workers(field: str, value: float) -> None:
    """Every resource boundary remains finite and meaningful.

    Given: A nonpositive, infinite or incompatible policy bound.
    When: The bounded worker policy is constructed.
    Then: Configuration is refused before any acquisition.
    """
    with pytest.raises(ValueError):
        replace(CatchupPolicy(), **{field: value})


@pytest.mark.asyncio
async def test_startup_preserves_native_fields_author_and_committed_repair_order() -> None:
    """Startup preserves historical values and actual knowledge time.

    Given: One native candle learned after its business minute closed.
    When: The initial bounded reconciliation commits it.
    Then: All native fields and genuine provenance precede repair notification.
    """
    fixture = _Fixture()
    observations: list[str] = []

    async def insert(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        observations.append("committed")
        return rows

    async def repair(
        symbol: str, start: datetime, end: datetime, changed: frozenset[datetime]
    ) -> None:
        assert observations == ["committed"]
        observations.append("repair")

    fixture.repository.insert_missing_candles.side_effect = insert
    fixture.committed.side_effect = repair
    await fixture.worker().run_pass()
    rows = fixture.repository.insert_missing_candles.call_args.args[0]
    row = rows[0]
    assert (row["open"], row["high"], row["low"], row["close"]) == (10.0, 12.0, 9.0, 11.0)
    assert (row["vwap"], row["volume"], row["trades"]) == (10.5, 3.25, 7)
    assert row["timestamp"] == NOW > row["open_at"]
    assert (row["source"], row["complete"]) == ("native", True)
    assert row["session_id"] == fixture.tracker.session_id
    assert row["sequence_id"] == 1
    fixture.client.get_closed_1m_candles.assert_awaited_once_with(
        "BTC-USD", NOW.replace(second=0) - timedelta(minutes=719), NOW.replace(second=0)
    )
    assert observations == ["committed", "repair"]
    fixture.committed.assert_awaited_once_with(
        "BTC-USD",
        NOW.replace(second=0) - timedelta(minutes=719),
        NOW.replace(second=0),
        frozenset({START}),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("publisher_callback", [False, True])
@pytest.mark.parametrize("insert_count", [0, 1])
async def test_repairs_require_newly_inserted_rows(
    publisher_callback: bool, insert_count: int
) -> None:
    """Both insertion paths gate repairs on actual inserts rather than acquired rows.

    Given: Two acquired minutes with either no insert or one newly inserted row.
    When: Reconciliation uses the publisher callback or the repository fallback.
    Then: Only a nonempty insertion schedules one repair over the original window.

    Args:
        publisher_callback: Whether to use the publisher's identity-aware insertion callback.
        insert_count: Number of acquired rows the repository actually inserts.
    """
    fixture = _Fixture()
    fixture.client.get_closed_1m_candles.return_value = [_candle(), _candle(minute=26)]

    async def insert(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        assert len(rows) == 2
        return rows[:insert_count]

    fixture.repository.insert_missing_candles.side_effect = insert
    worker = fixture.worker()
    if publisher_callback:
        publisher = _publisher()
        publisher.repository = fixture.repository
        worker._callbacks = replace(
            worker._callbacks, insert_missing=publisher._insert_catchup_candle_rows
        )
    await worker._reconcile_symbol("BTC-USD", START, NOW)
    fixture.repository.insert_missing_candles.assert_awaited_once()
    if insert_count:
        fixture.committed.assert_awaited_once_with(
            "BTC-USD", START, NOW, frozenset({START.replace(minute=26)})
        )
    else:
        fixture.committed.assert_not_awaited()


@pytest.mark.asyncio
async def test_empty_roster_and_stopped_worker_never_request_history() -> None:
    """No resolved persistence roster means no exchange acquisition.

    Given: An empty roster or a stopped publisher.
    When: A reconciliation pass is requested.
    Then: The exchange is never called.
    """
    fixture = _Fixture()
    fixture.symbols = []
    worker = fixture.worker()
    await worker.run_pass()
    fixture.symbols = ["BTC-USD"]
    fixture.running = False
    await worker.run_pass()
    fixture.client.get_closed_1m_candles.assert_not_awaited()


@pytest.mark.asyncio
async def test_symbol_budget_is_round_robin_and_survives_one_failed_symbol() -> None:
    """A bad symbol cannot starve the remaining persisted roster.

    Given: Four symbols, a two-symbol budget and one acquisition failure.
    When: Two bounded passes complete.
    Then: Every symbol is visited once and empty responses schedule no repairs.
    """
    fixture = _Fixture()
    fixture.symbols = ["D", "C", "B", "A", "A"]
    fixture.client.get_closed_1m_candles.side_effect = [RuntimeError("unavailable"), [], [], []]
    worker = fixture.worker(CatchupPolicy(symbols_per_pass=2))
    await worker.run_pass()
    await worker.run_pass()
    assert [call.args[0] for call in fixture.client.get_closed_1m_candles.call_args_list] == [
        "A",
        "B",
        "C",
        "D",
    ]
    fixture.repository.insert_missing_candles.assert_not_awaited()
    assert fixture.repository.filter_missing_candles.await_count == 3
    fixture.committed.assert_not_awaited()


@pytest.mark.asyncio
async def test_unresolved_identity_never_fetches_or_writes() -> None:
    """An unmapped instrument stays an explicit unresolved hole.

    Given: A persisted symbol without a canonical instrument identity.
    When: Its bounded reconciliation runs.
    Then: Neither acquisition nor insertion is attempted.
    """
    fixture = _Fixture()
    fixture.resolve.return_value = None
    await fixture.worker().run_pass()
    fixture.client.get_closed_1m_candles.assert_not_awaited()
    fixture.repository.insert_missing_candles.assert_not_awaited()


@pytest.mark.asyncio
async def test_attempt_timeout_does_not_retry_the_same_symbol_inline() -> None:
    """A stalled request is cancelled by its finite attempt budget.

    Given: A request that never produces a response.
    When: Its finite attempt deadline expires.
    Then: The symbol remains unresolved without an inline retry.
    """
    fixture = _Fixture()

    async def stall(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        await asyncio.Event().wait()
        return []

    fixture.client.get_closed_1m_candles.side_effect = stall
    await fixture.worker(CatchupPolicy(attempt_seconds=0.001)).run_pass()
    assert fixture.client.get_closed_1m_candles.await_count == 1
    fixture.committed.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["fetch", "read"])
async def test_a_timed_out_attempt_names_the_phase_it_stalled_in(phase: str) -> None:
    """A timeout says whether it stalled fetching history or reading under the database.

    Given: An attempt that stalls either in the REST fetch or in the missing-candle read.
    When: Its attempt deadline expires.
    Then: The unresolved warning names that phase and how long it had run.
    """
    fixture = _Fixture()

    async def stall(*_args: object) -> list[CandleUpdate]:
        await asyncio.Event().wait()
        return []

    if phase == "fetch":
        fixture.client.get_closed_1m_candles.side_effect = stall
    else:
        fixture.client.get_closed_1m_candles.return_value = []
        fixture.repository.filter_missing_candles = AsyncMock(side_effect=stall)
    messages: list[str] = []
    sink = logger.add(lambda message: messages.append(str(message)), level="WARNING")
    try:
        await fixture.worker(CatchupPolicy(attempt_seconds=0.001)).run_pass()
    finally:
        logger.remove(sink)
    unresolved = [m for m in messages if "catchup symbol unresolved" in m]
    assert len(unresolved) == 1
    assert f"error=TimeoutError phase={phase} phase_s=" in unresolved[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["deferred", "timeout", "transport", "shutdown"])
async def test_regular_pass_retries_strategy_after_ordinary_slots(failure: str) -> None:
    """Reserve regular work before giving a strategy failure one paced retry.

    Given: One strategy pair and two other pairs, including a configured priority pair.
    When: All primary requests fail and the worker may stop during retry pacing.
    Then: The deferred or timed-out strategy pair gets one paced retry while active.
    """
    fixture = _Fixture()
    fixture.symbols = ["BTC-USD", "EUR-USD", "ZZZ-USD"]
    worker = fixture.worker(CatchupPolicy(attempt_seconds=0.005))
    worker._callbacks = replace(
        worker._callbacks, strategy_priority=lambda _symbols, _configured: ["BTC-USD"]
    )
    visited: list[str] = []

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        visited.append(symbol)
        if symbol != "BTC-USD" or failure in {"deferred", "shutdown"}:
            raise CatchupDeferredError("live writer busy")
        if failure == "timeout":
            await asyncio.Event().wait()
        raise ConnectionError("venue unavailable")

    async def pause(seconds: float) -> None:
        assert seconds == worker._policy.sweep_spacing_seconds
        visited.append("pause")
        if failure == "shutdown":
            fixture.running = False

    fixture.client.get_closed_1m_candles.side_effect = acquire
    with patch("asyncio.sleep", side_effect=pause):
        await worker.run_pass()
    expected = ["BTC-USD", "EUR-USD", "ZZZ-USD"]
    if failure != "transport":
        expected.append("pause")
    if failure in {"deferred", "timeout"}:
        expected.append("BTC-USD")
    assert visited == expected


@pytest.mark.asyncio
async def test_regular_pass_deadline_includes_strategy_retry_pacing() -> None:
    """The pass deadline bounds the pause before a strategy retry.

    Given: A strategy request that defers and a pacing delay beyond the pass deadline.
    When: One regular pass runs.
    Then: The pass expires during pacing after its first strategy attempt.
    """
    fixture = _Fixture()
    worker = fixture.worker(CatchupPolicy(pass_seconds=0.01))
    worker._callbacks = replace(
        worker._callbacks, strategy_priority=lambda _symbols, _configured: ["BTC-USD"]
    )
    fixture.client.get_closed_1m_candles.side_effect = CatchupDeferredError("live writer busy")

    async def stall(_seconds: float) -> None:
        await asyncio.Event().wait()

    with patch("asyncio.sleep", side_effect=stall) as pause:
        with pytest.raises(TimeoutError):
            await worker.run_pass()
        pause.assert_awaited_once_with(worker._policy.sweep_spacing_seconds)
    fixture.client.get_closed_1m_candles.assert_awaited_once()


@pytest.mark.asyncio
async def test_pass_deadline_propagates_without_exceeding_selected_budget() -> None:
    """The entire pass remains bounded when an individual request is slow.

    Given: A stalled request and a shorter whole-pass deadline.
    When: The bounded pass runs.
    Then: The whole-pass timeout propagates promptly.
    """
    fixture = _Fixture()

    async def stall(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        await asyncio.Event().wait()
        return []

    fixture.client.get_closed_1m_candles.side_effect = stall
    with pytest.raises(TimeoutError):
        await fixture.worker(CatchupPolicy(pass_seconds=0.001)).run_pass()


@pytest.mark.asyncio
async def test_unknown_commit_ack_reconciles_existing_rows_on_the_next_pass() -> None:
    """An empty replay after an uncertain commit schedules no repairs.

    Given: Durable insertion succeeded but its acknowledgement was lost.
    When: The next independent pass finds the existing key.
    Then: No row is rewritten and no repair notification is sent.
    """
    fixture = _Fixture()
    durable: list[CandleUpsertRow] = []

    async def insert(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        if not durable:
            durable.extend(rows)
            raise ConnectionError("commit acknowledgement unavailable")
        return []

    fixture.repository.insert_missing_candles.side_effect = insert
    worker = fixture.worker()
    await worker.run_pass()
    fixture.committed.assert_not_awaited()
    await worker.run_pass()
    assert len(durable) == 1
    fixture.committed.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("work", ["run_pass", "run_sweep"])
async def test_supervisor_coalesces_requests_and_survives_a_failed_pass(work: str) -> None:
    """Reconnect requests stay paced and failures do not kill catchup.

    Given: Repeated reconnect notifications and one failed pass or full sweep.
    When: The supervisor runs until the publisher stops.
    Then: Requests coalesce and the following pass or sweep still executes.

    Args:
        work: The supervised operation that fails once.
    """
    fixture = _Fixture()
    worker = fixture.worker(
        CatchupPolicy(
            interval_seconds=0.003, minimum_spacing_seconds=0.001, sweep_spacing_seconds=0.001
        )
    )
    calls = 0

    async def run_pass() -> None:
        nonlocal calls
        calls += 1
        worker.request()
        worker.request()
        if calls == 1:
            raise RuntimeError("temporary bounded pass failure")
        fixture.running = False

    with patch.object(worker, work, side_effect=run_pass):
        await worker.run()
    assert calls == 2


@pytest.mark.asyncio
async def test_shutdown_cancellation_propagates_through_a_running_acquisition() -> None:
    """Publisher shutdown propagates actual worker cancellation.

    Given: Catchup is awaiting a real asynchronous acquisition boundary.
    When: Shutdown cancels its owned task.
    Then: CancelledError propagates without scheduling a repair.
    """
    fixture = _Fixture()
    entered = asyncio.Event()

    async def stall(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        entered.set()
        await asyncio.Event().wait()
        return []

    fixture.client.get_closed_1m_candles.side_effect = stall
    task = asyncio.create_task(fixture.worker().run())
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    fixture.committed.assert_not_awaited()


def test_repair_windows_require_exact_complete_contiguous_input() -> None:
    """Sparse, duplicate and unfinished source minutes never become repaired bars.

    Given: A closed five-minute window and variations in its source grid.
    When: Complete-window proofs are requested.
    Then: Only the exact complete contiguous grid is accepted.
    """
    rows = [_row(i) for i in range(25, 30)]
    end = START.replace(minute=30)
    windows = complete_repair_windows(rows, START, end, ["5m"])
    assert len(windows) == 1
    assert windows[0].begin == START
    assert windows[0].minutes == frozenset(row["open_at"] for row in rows)
    assert complete_repair_windows(rows[:-1], START, end, ["5m"]) == []
    assert complete_repair_windows([*rows, rows[0]], START, end, ["5m"]) == []
    assert complete_repair_windows(rows, START, end - timedelta(seconds=1), ["5m"]) == []


@pytest.mark.parametrize(
    "field,value",
    [
        ("complete", False),
        ("timeframe", "5m"),
        ("vwap", None),
        ("vwap", -1.0),
        ("vwap", True),
        ("volume", -1.0),
        ("volume", True),
        ("open", True),
        ("complete", 1),
        ("low", 0.0),
        ("open", 1.0),
        ("high", 1.0),
        ("trades", None),
        ("trades", -1),
        ("trades", True),
        ("close", float("nan")),
        ("open_at", START + timedelta(seconds=1)),
    ],
)
def test_invalid_committed_minute_refuses_the_entire_repair_window(
    field: str, value: object
) -> None:
    """Malformed durable minutes cannot bypass complete-window validation.

    Given: One invalid field in an otherwise complete five-minute source grid.
    When: The committed grid is checked for repair eligibility.
    Then: The whole window is withheld.
    """
    rows = [_row(i) for i in range(25, 30)]
    changed: dict[str, object] = dict(rows[0])
    changed[field] = value
    rows[0] = cast(CandleRow, changed)
    assert complete_repair_windows(rows, START, START.replace(minute=30), ["5m"]) == []


def test_repair_read_includes_full_enclosing_windows_and_empty_selection() -> None:
    """Higher-timeframe proofs include their enclosing source prefix.

    Given: A mid-hour recovery bound and selected higher timeframes.
    When: The durable read lower bound is resolved.
    Then: It includes the whole enclosing hour and preserves empty selections.
    """
    assert repair_read_start(START, []) == START
    assert repair_read_start(START, ["5m", "1h"]) == START.replace(minute=0)


@pytest.mark.parametrize(
    "field,value",
    [
        ("volume", 10**400),
        ("open", "10.0"),
        ("open_at", START.replace(tzinfo=None)),
        ("open_at", START.replace(second=1)),
        ("open_at", START.replace(microsecond=1)),
        ("open_at", NOW.replace(minute=36, second=0)),
    ],
)
def test_historical_minute_validator_refuses_invalid_number_and_closed_boundary(
    field: str, value: object
) -> None:
    """The shared first and second proof reject malformed numbers and open intervals.

    Given: One otherwise valid complete minute with a malformed numeric or temporal field.
    When: Historical eligibility is checked at the actual observation horizon.
    Then: Neither a non-number, overflow, naive clock nor unclosed minute is eligible.
    """
    changed: dict[str, object] = dict(_row(25))
    changed[field] = value
    assert not is_complete_historical_minute(cast(CandleRow, changed), NOW)


def test_historical_minute_validator_requires_aware_horizon_and_preserves_zero_vwap() -> None:
    """Strict evidence checks preserve the existing nonnegative native VWAP convention.

    Given: A canonical completed source minute with explicit zero VWAP and volume.
    When: An aware closed horizon and a naive horizon are compared.
    Then: Only the aware read is eligible and original zero values remain valid.
    """
    row = _row(25)
    row.update({"vwap": 0.0, "volume": 0.0})
    assert is_complete_historical_minute(row, START + timedelta(minutes=1))
    assert not is_complete_historical_minute(row, NOW.replace(tzinfo=None))


def _publisher() -> KrakenMarketDataPublisher:
    """Create a stopped publisher with deterministic settings and source boundaries."""
    publisher = KrakenMarketDataPublisher(["BTC-USD"])
    settings = MagicMock(spec=AppSettings)
    settings.timeframes = ["1m", "5m"]
    settings.spot_candle_source = "trade_built"
    settings.candle_minute_completion = False
    settings.trade_built_finalize_grace_seconds = 12
    settings.candle_identity_window_snapshot = False
    settings.candle_identity_deterministic_from = None
    publisher.settings = settings
    return publisher


@pytest.fixture(autouse=True)
def _every_symbol_has_a_rest_name() -> Iterator[MagicMock]:
    """Keep roster tests independent of the symbol catalog unless they override it."""
    with patch(
        "snapper.messaging.publishers.kraken.has_kraken_candle_history_identity",
        return_value=True,
    ) as identity:
        yield identity


@pytest.fixture(autouse=True)
def _valuation_symbols_read() -> Iterator[AsyncMock]:
    """Hold nothing unless a test names the pairs that value its holdings."""
    with patch(
        "snapper.messaging.publishers.kraken.list_valuation_symbols",
        new=AsyncMock(return_value=()),
    ) as read:
        yield read


def test_catchup_roster_leaves_out_products_without_a_rest_name() -> None:
    """History cannot be requested for a product known only by its WebSocket alias.

    Given: A roster where one product has no REST pair name, with and without a policy.
    When: Catchup resolves its roster.
    Then: That product is left out and the others remain.
    """
    publisher = _publisher()
    named = "snapper.messaging.publishers.kraken.has_kraken_candle_history_identity"
    with patch(named, side_effect=lambda symbol: symbol != "AAPLX-USD"):
        assert publisher._catchup_symbols(["AAPLX-USD", "BTC-USD"]) == ["BTC-USD"]
        policy = MagicMock()
        policy.iter_persisted_instruments.return_value = [
            (ExchangeEnum.KRAKEN, "AAPLX-USD"),
            (ExchangeEnum.KRAKEN, "BTC-USD"),
        ]
        policy.should_persist.return_value = True
        publisher.set_persist_policy(policy)
        assert publisher._catchup_symbols(["*"]) == ["BTC-USD"]


def test_failure_label_explains_validation_refusals_only() -> None:
    """A validation refusal is logged with its reason; other failures by class alone.

    Given: A validation refusal and a transport failure carrying remote text.
    When: Each is named for the unresolved log line.
    Then: Only the validation refusal includes its message.
    """
    assert _failure_label(ValueError("no REST identity")) == "ValueError: no REST identity"
    assert _failure_label(TimeoutError("remote text")) == "TimeoutError"


def test_catchup_roster_without_policy_matches_live_persistence() -> None:
    """Catchup covers what live writes persist when no policy was injected.

    Given: A subprocess-mode publisher without an injected persistence policy.
    When: Catchup resolves its roster for wildcard and explicit subscriptions.
    Then: It returns every available or subscribed symbol, deduplicated and sorted.
    """
    publisher = _publisher()
    with patch(
        "snapper.messaging.publishers.kraken.get_available_kraken_symbols",
        return_value=["ETH-USD", "BTC-USD"],
    ):
        assert publisher._catchup_symbols(["*"]) == ["BTC-USD", "ETH-USD"]
    assert publisher._catchup_symbols(["SOL-USD", "BTC-USD", "SOL-USD"]) == ["BTC-USD", "SOL-USD"]


def test_catchup_roster_is_persisted_subscribed_and_excludes_policy_denials() -> None:
    """Catchup cannot expand an injected or excluded persistence policy.

    Given: Wildcard persistence, an excluded pair and an explicit subscription.
    When: Catchup resolves its permitted roster.
    Then: Only subscribed persisted Spot instruments are returned.
    """
    publisher = _publisher()
    policy = MagicMock()
    policy.iter_persisted_instruments.return_value = [
        (ExchangeEnum.KRAKEN, "*"),
        (ExchangeEnum.KRAKEN_FUTURES, "OTHER"),
    ]
    policy.should_persist.side_effect = lambda exchange, kind, symbol: symbol != "EXCLUDED"
    publisher.set_persist_policy(policy)
    with patch(
        "snapper.messaging.publishers.kraken.get_available_kraken_symbols",
        return_value=["BTC-USD", "ETH-USD", "EXCLUDED"],
    ):
        assert publisher._catchup_symbols(["BTC-USD"]) == ["BTC-USD"]
        assert publisher._catchup_symbols(["*"]) == ["BTC-USD", "ETH-USD"]
    policy.iter_persisted_instruments.return_value = [(ExchangeEnum.KRAKEN, "BTC-USD")]
    assert publisher._catchup_symbols(["*"]) == ["BTC-USD"]


@pytest.mark.asyncio
async def test_startup_background_task_never_blocks_live_consumers() -> None:
    """Bounded catchup is scheduled independently of live consumer startup.

    Given: A configured trade-built publisher with an existing client.
    When: Extra background tasks start and a feed break follows.
    Then: A supervised worker starts and the client observation epoch resets.
    """
    publisher = _publisher()
    publisher.repository = MagicMock(spec=Repository)
    publisher._exchange_client = MagicMock(spec=KrakenExchangeClient)
    with patch.object(KrakenCandleCatchup, "run", new_callable=AsyncMock) as run:
        tasks = await publisher._start_extra_background_tasks(["BTC-USD"])
        assert len(tasks) == 1
        await asyncio.gather(*tasks)
        run.assert_awaited_once()
    catchup = publisher._candle_catchup
    assert catchup is not None
    assert catchup._callbacks.insert_missing == publisher._insert_catchup_candle_rows
    assert catchup._callbacks.correct_zero == publisher._correct_catchup_candle_rows
    assert catchup._callbacks.strategy_priority == publisher._catchup_strategy_priority
    assert catchup._callbacks.refresh_strategy == publisher._refresh_catchup_strategy_symbols
    publisher._suspend_candle_synthesis_across_break()
    publisher._exchange_client.reset_trade_candle_epoch.assert_called_once()


@pytest.mark.asyncio
async def test_committed_reconciliation_schedules_historical_only_full_grid() -> None:
    """Only committed complete contiguous source sets schedule historical repair.

    Given: A complete durable five-minute grid after missing-key reconciliation.
    When: Higher-timeframe repair dependencies are reconciled.
    Then: The pending repair requires every minute and suppresses live publication.
    """
    publisher = _publisher()
    await publisher._reconcile_catchup_repairs(
        "BTC-USD", START, START.replace(minute=30), frozenset()
    )
    publisher._candle_aggregator = CandleAggregator(["5m"])
    repository = MagicMock(spec=Repository)
    repository.get_candles = AsyncMock(return_value=[_row(i) for i in range(25, 30)])
    publisher.repository = repository
    await publisher._reconcile_catchup_repairs(
        "BTC-USD", START, START.replace(minute=30), frozenset()
    )
    key = _CandleRepairKey("BTC-USD", "5m", START)
    assert publisher._pending_candle_repairs[key].historical_only is True
    assert publisher._pending_candle_repairs[key].expected_source_minutes == frozenset(
        START.replace(minute=i) for i in range(25, 30)
    )
    publisher.settings.timeframes = ["1m"]
    repository.get_candles.reset_mock()
    await publisher._reconcile_catchup_repairs(
        "BTC-USD", START, START.replace(minute=30), frozenset()
    )
    repository.get_candles.assert_not_awaited()


@pytest.mark.asyncio
async def test_only_windows_holding_a_changed_minute_start_a_new_repair_generation() -> None:
    """A catchup change revises the pending repairs of its own windows only.

    Given: Pending historical repairs for two complete five-minute windows.
    When: Catchup reports one changed minute in the second window.
    Then: The second window gets a new pending object; the first keeps its own.
    """
    publisher = _publisher()
    publisher._candle_aggregator = CandleAggregator(["5m"])
    repository = MagicMock(spec=Repository)
    repository.get_candles = AsyncMock(return_value=[_row(i) for i in range(25, 35)])
    publisher.repository = repository
    end = START.replace(minute=35)
    await publisher._reconcile_catchup_repairs("BTC-USD", START, end, frozenset())
    first = _CandleRepairKey("BTC-USD", "5m", START)
    second = _CandleRepairKey("BTC-USD", "5m", START.replace(minute=30))
    before = {key: publisher._pending_candle_repairs[key] for key in (first, second)}
    before[second].attempts = 2
    await publisher._reconcile_catchup_repairs(
        "BTC-USD", START, end, frozenset({START.replace(minute=32)})
    )
    assert publisher._pending_candle_repairs[first] is before[first]
    revised = publisher._pending_candle_repairs[second]
    assert revised is not before[second]
    assert revised.attempts == 0
    assert revised.expected_source_minutes == before[second].expected_source_minutes
    assert revised.historical_only is True


@pytest.mark.asyncio
@pytest.mark.parametrize("lock_delay", [False, True])
async def test_complete_committed_grid_wakes_recovery_without_overriding_lock_backoff(
    lock_delay: bool,
) -> None:
    """The catchup commit releases a source-grid retry as soon as the grid is proved.

    Given: A settled voided window whose incomplete grid delayed its next attempt.
    When: Catchup commits the missing minute and rereads the complete window.
    Then: The repair can run immediately unless its separate lock deadline is still pending.
    """
    publisher = _publisher()
    publisher._candle_aggregator = CandleAggregator(["5m"])
    repository = MagicMock(spec=Repository)
    repository.get_candles = AsyncMock(return_value=[_row(i) for i in range(25, 30)])
    publisher.repository = repository
    end = START + timedelta(minutes=5)
    key = _CandleRepairKey("BTC-USD", "5m", START)
    with freeze_time(end + timedelta(minutes=1)):
        publisher._schedule_voided_candle_recoveries([key])
        assert not publisher._record_failed_candle_repair_attempt(key, None)
        if lock_delay:
            publisher._pending_candle_repairs[key].retry_at = monotonic() + 2
        assert not publisher._due_candle_repair_groups()
        publisher._candle_repair_event.clear()
        await publisher._reconcile_catchup_repairs(key.symbol, START, end, frozenset({START}))
        assert publisher._candle_repair_event.is_set()
        assert bool(publisher._due_candle_repair_groups()) is not lock_delay


@pytest.mark.asyncio
@pytest.mark.parametrize("revised", [False, True])
async def test_attempt_that_read_a_corrected_minute_cannot_clear_its_revised_repair(
    revised: bool,
) -> None:
    """A correction during a running repair keeps the repair pending for another run.

    Given: A historical repair whose transaction is in flight with an aggregate
        derived before a source minute was corrected.
    When: Catchup schedules the same window again, with or without the revision.
    Then: Without the revision the old attempt clears the request; with it the
        request stays pending as a new object, ready to derive again.
    """
    publisher = _publisher()
    publisher._ensure_instrument = AsyncMock(return_value=INSTRUMENT_ID)
    publisher._publish_message = AsyncMock()
    publisher._candle_aggregator = CandleAggregator(["5m"])
    key = _CandleRepairKey("BTC-USD", "5m", START)
    minutes = frozenset(START.replace(minute=i) for i in range(25, 30))
    publisher._schedule_seeded_incomplete_candle_repair_key(key, minutes, historical_only=True)
    publisher._derive_repair_with_sources = _sourced(AsyncMock(return_value=_candle()))
    repository = MagicMock(spec=Repository)
    original = publisher._pending_candle_repairs[key]

    async def commit(rows: list[CandleUpsertRow]) -> int:
        publisher._schedule_seeded_incomplete_candle_repair_key(
            key, minutes, historical_only=True, revised=revised
        )
        return len(rows)

    repository.commit_repaired_synthesized_candle = _committing(commit)
    publisher.repository = repository
    await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    if revised:
        assert publisher._pending_candle_repairs[key] is not original
        assert publisher._candle_repair_event.is_set()
    else:
        assert key not in publisher._pending_candle_repairs
    publisher._publish_message.assert_not_awaited()


@pytest.mark.asyncio
async def test_historical_repair_commits_without_publishing_and_waits_for_ack() -> None:
    """Historical corrections await guarded commits without fresh market events.

    Given: A historical-only repair with a proved complete source grid.
    When: Its guarded historical transaction waits for COMMIT acknowledgement.
    Then: Pending work survives until ACK and no live message or queue row appears.
    """
    publisher = _publisher()
    publisher._ensure_instrument = AsyncMock(return_value=INSTRUMENT_ID)
    publisher._publish_message = AsyncMock()
    publisher._candle_aggregator = CandleAggregator(["5m"])
    key = _CandleRepairKey("BTC-USD", "5m", START)
    minutes = frozenset(START.replace(minute=i) for i in range(25, 30))
    publisher._schedule_seeded_incomplete_candle_repair_key(key, minutes, historical_only=True)
    publisher._schedule_seeded_incomplete_candle_repair_key(key, minutes)
    publisher._derive_repair_with_sources = _sourced(AsyncMock(return_value=_candle()))
    repository = MagicMock(spec=Repository)
    entered, acknowledged = asyncio.Event(), asyncio.Event()

    async def commit(rows: list[CandleUpsertRow]) -> int:
        entered.set()
        await acknowledged.wait()
        return len(rows)

    repository.commit_repaired_synthesized_candle = _committing(commit)
    publisher.repository = repository
    task = asyncio.create_task(publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN))
    await entered.wait()
    publisher._publish_message.assert_not_awaited()
    assert key in publisher._pending_candle_repairs
    assert publisher._pending_candle_repairs[key].output_sequence is None
    assert publisher._candle_write_queue.empty()
    acknowledged.set()
    await task
    assert key not in publisher._pending_candle_repairs
    row = repository.commit_repaired_synthesized_candle.call_args.args[0]
    assert row["source"] == "synthesized"
    assert row["complete"] is True
    assert row["session_id"] == publisher._tracker.session_id
    assert row["open_at"] == START


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["cancel", "unknown", "new_generation", "replacement"])
async def test_historical_commit_keeps_pending_on_uncertainty_or_new_generation(fault: str) -> None:
    """A transaction return cannot clear uncertain or newly dependent repair work.

    Given: Historical work whose commit is cancelled, unknown or superseded.
    When: The real repair lifecycle awaits the guarded repository operation.
    Then: Its pending dependency remains and no live market event is sent.
    """
    publisher = _publisher()
    publisher._ensure_instrument = AsyncMock(return_value=INSTRUMENT_ID)
    publisher._publish_message = AsyncMock()
    publisher._candle_aggregator = CandleAggregator(["5m"])
    key = _CandleRepairKey("BTC-USD", "5m", START)
    minutes = frozenset(START.replace(minute=i) for i in range(25, 30))
    publisher._schedule_seeded_incomplete_candle_repair_key(key, minutes, historical_only=True)
    publisher._derive_repair_with_sources = _sourced(AsyncMock(return_value=_candle()))
    repository = MagicMock(spec=Repository)

    async def commit(rows: list[CandleUpsertRow]) -> int:
        if fault == "cancel":
            raise asyncio.CancelledError
        if fault == "unknown":
            raise ConnectionError("commit acknowledgement unavailable")
        if fault == "replacement":
            publisher._set_pending_candle_repair(
                key, _PendingCandleRepair(expected_source_minutes=minutes, historical_only=True)
            )
        else:
            publisher._replace_candle_write_sequence_reference(None, 123)
            publisher._pending_candle_repairs[key].required_sequence = 123
        return 0

    repository.commit_repaired_synthesized_candle = _committing(commit)
    publisher.repository = repository
    if fault == "cancel":
        with pytest.raises(asyncio.CancelledError):
            await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    else:
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert key in publisher._pending_candle_repairs
    publisher._publish_message.assert_not_awaited()
    assert publisher._candle_write_queue.empty()


@pytest.mark.asyncio
@pytest.mark.parametrize("policy_allowed", [False, True])
async def test_historical_commit_refuses_excluded_or_unresolved_identity(
    policy_allowed: bool,
) -> None:
    """Historical persistence cannot bypass publisher identity or persistence policy.

    Given: An excluded instrument or an unresolved canonical instrument identity.
    When: A guarded historical repair commit is requested.
    Then: It returns unresolved without calling the repository.
    """
    publisher = _publisher()
    publisher._ensure_instrument = AsyncMock(return_value=None)
    publisher.repository = MagicMock(spec=Repository)
    with patch.object(publisher, "_should_persist_row", return_value=policy_allowed):
        assert not await publisher._commit_historical_candle_repair(
            _candle(), ExchangeEnum.KRAKEN, "5m", frozenset()
        )
    publisher.repository.commit_repaired_synthesized_candle.assert_not_called()


def test_default_acquisition_clock_is_actual_aware_utc() -> None:
    """Production provenance uses an actual aware clock by default.

    Given: Callbacks constructed without a test clock override.
    When: The provenance clock is read.
    Then: It returns a current aware UTC acquisition instant.
    """
    fixture = _Fixture()
    callbacks = CatchupCallbacks(
        lambda: [], fixture.resolve, fixture.committed, lambda: False, fixture.tracker
    )
    before = datetime.now(UTC)
    stamp = callbacks.clock()
    assert before <= stamp <= datetime.now(UTC)
    assert stamp.utcoffset() == timedelta(0)


def test_priority_policy_rejects_blank_names() -> None:
    """An explicit priority roster cannot silently contain a blank identity.

    Given: A typed policy with an empty priority symbol.
    When: The policy is constructed.
    Then: The malformed configuration is refused.
    """
    with pytest.raises(ValueError, match="canonical"):
        CatchupPolicy(priority_symbols=(" ",))


@pytest.mark.asyncio
async def test_wildcard_defaults_are_immediate_and_fair_pool_keeps_rotating() -> None:
    """A large wildcard universe cannot hide the default priority symbols.

    Given: Fifteen hundred other persisted symbols and the five default priority symbols.
    When: Three fixed-budget passes run.
    Then: The P&L valuation pairs run first, the rest of the priority pool follows,
        and independent fair work advances every later pass.
    """
    fixture = _Fixture()
    fixture.symbols = [f"ALT{i:04}-USD" for i in range(1500)] + [
        "BTC-USD",
        "ETH-USD",
        "EUR-USD",
        "BTC-EUR",
        "XRP-EUR",
    ]
    fixture.client.get_closed_1m_candles.return_value = []
    worker = fixture.worker()
    await worker.run_pass()
    await worker.run_pass()
    await worker.run_pass()
    visited = [call.args[0] for call in fixture.client.get_closed_1m_candles.call_args_list]
    assert visited == [
        "XRP-EUR",
        "EUR-USD",
        "BTC-EUR",
        "ALT0000-USD",
        "BTC-USD",
        "ETH-USD",
        "ALT0001-USD",
        "XRP-EUR",
        "EUR-USD",
    ]
    assert len(visited) == 3 * 3


@pytest.mark.asyncio
async def test_catchup_prioritizes_cached_exact_inputs_and_bounds_broad_subscriptions() -> None:
    """The same strategy inputs move late symbols forward in both catchup schedules.

    Given: A broad subscription, a late-alphabet exact strategy symbol and the configured pairs.
    When: The worker runs a paced sweep and several regular passes.
    Then: The exact symbol obtains deep history early, configured pairs stay in rotation,
        and broad subscriptions leave symbols in the fair pool.
    """
    fixture = _Fixture()
    publisher = _publisher()
    fixture.client.get_closed_1m_candles.return_value = []
    static = CatchupPolicy().priority_symbols
    ordinary = [f"ALT{i:02}-USD" for i in range(12)]
    strategy = "ZZZ-USD"
    fixture.symbols = [*static, *ordinary, strategy]
    publisher._strategy_symbols = _KrakenStrategySymbols(frozenset({strategy}), ("market.kraken.",))
    with patch.object(publisher, "_request_strategy_symbol_refresh"):
        worker = fixture.worker()
        worker._callbacks = replace(
            worker._callbacks, strategy_priority=publisher._catchup_strategy_priority
        )
        with patch("asyncio.sleep", new=AsyncMock()) as sleep:
            await worker.run_sweep()
        sweep = fixture.client.get_closed_1m_candles.await_args_list
        assert [call.args[0] for call in sweep[:5]] == [
            strategy,
            *ordinary[:2],
            strategy,
            ordinary[0],
        ]
        assert (sweep[0].args[2] - sweep[0].args[1]).total_seconds() == 719 * 60
        assert len(sweep) == len(fixture.symbols) + 3
        assert sleep.await_count == len(fixture.symbols) + 1
        assert publisher._catchup_strategy_priority(fixture.symbols, static) == [
            strategy,
            *ordinary[:5],
        ]
        assert publisher._catchup_strategy_priority(ordinary[:2], static) == ordinary[:1]
        fixture.client.get_closed_1m_candles.reset_mock()
        for _ in range(9):
            await worker.run_pass()
    regular = fixture.client.get_closed_1m_candles.await_args_list
    visited = [call.args[0] for call in regular]
    assert set(static).issubset(visited)
    assert visited[::3] == [*ordinary[5:], *ordinary[5:7]]
    assert (regular[0].args[2] - regular[0].args[1]).total_seconds() == 120 * 60


@pytest.mark.asyncio
async def test_budget_exhaustion_advances_only_attempted_pool_and_cannot_starve_fair_work() -> None:
    """Cancelled priority and fair requests cannot skip unattempted roster entries.

    Given: A first-pass priority stall followed by a fair-slot stall.
    When: Two pass deadlines expire and subsequent bounded passes resume.
    Then: The fair cursor advances once per attempt and remaining priorities retain order.
    """
    fixture = _Fixture()
    fixture.symbols = ["BTC-USD", "ETH-USD", "EUR-USD", "A", "B", "C"]
    calls = 0

    async def fetch(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        nonlocal calls
        calls += 1
        if calls <= 2:
            await asyncio.Event().wait()
        return []

    fixture.client.get_closed_1m_candles.side_effect = fetch
    worker = fixture.worker(CatchupPolicy(pass_seconds=0.003))
    for _ in range(2):
        with pytest.raises(TimeoutError):
            await worker.run_pass()
    await worker.run_pass()
    await worker.run_pass()
    visited = [call.args[0] for call in fixture.client.get_closed_1m_candles.call_args_list]
    assert visited == ["EUR-USD", "A", "B", "BTC-USD", "ETH-USD", "C", "EUR-USD", "BTC-USD"]


@pytest.mark.asyncio
@pytest.mark.parametrize("symbols", [["BTC-USD", "ETH-USD", "EUR-USD"], ["BTC-USD", "A", "B"]])
async def test_priority_worker_reuses_spare_slots_without_exceeding_total_budget(
    symbols: list[str],
) -> None:
    """A small priority or fair pool cannot waste the remaining bounded capacity.

    Given: A three-symbol roster with one of its scheduling pools small or empty.
    When: Initial and ordinary passes run.
    Then: Every pass still visits exactly the three available symbols.
    """
    fixture = _Fixture()
    fixture.symbols = symbols
    fixture.client.get_closed_1m_candles.return_value = []
    worker = fixture.worker()
    await worker.run_pass()
    await worker.run_pass()
    visited = [call.args[0] for call in fixture.client.get_closed_1m_candles.call_args_list]
    assert set(visited[:3]) == set(symbols) == set(visited[3:])


@pytest.mark.asyncio
async def test_removed_persistence_permission_refuses_a_response_learned_in_flight() -> None:
    """A persistence policy update takes effect before the acquired rows are written.

    Given: A permitted symbol removed from the roster during acquisition.
    When: Its native response returns.
    Then: No insertion or historical repair follows that response.
    """
    fixture = _Fixture()

    async def fetch(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        fixture.symbols.clear()
        return [_candle()]

    fixture.client.get_closed_1m_candles.side_effect = fetch
    await fixture.worker().run_pass()
    fixture.repository.insert_missing_candles.assert_not_awaited()
    fixture.committed.assert_not_awaited()


@pytest.mark.parametrize("timeframe,width", [("1h", 60), ("1d", 1440)])
def test_settled_historical_windows_are_ready_without_a_live_frontier(
    timeframe: str, width: int
) -> None:
    """A complete historical hour or day does not wait for a new live rollover.

    Given: A settled full source grid and an empty live aggregator frontier.
    When: Historical-only readiness is evaluated.
    Then: Repair is eligible while the ordinary live repair stays gated.
    """
    publisher = _publisher()
    aggregator = CandleAggregator([timeframe])
    begin = NOW.replace(hour=0, minute=0, second=0) - timedelta(days=1)
    key = _CandleRepairKey("BTC-USD", timeframe, begin)
    minutes = frozenset(begin + timedelta(minutes=i) for i in range(width))
    pending = _PendingCandleRepair(expected_source_minutes=minutes)
    assert not publisher._candle_repair_window_ready(key, pending, aggregator)
    pending.historical_only = True
    with patch("snapper.messaging.publishers.base.datetime") as clock:
        clock.now.return_value = NOW
        assert publisher._candle_repair_window_ready(key, pending, aggregator)
        publisher._candle_aggregator = aggregator
        publisher._set_pending_candle_repair(key, pending)
        assert ("BTC-USD", begin) in publisher._due_candle_repair_groups()


def test_historical_readiness_requires_canonical_full_grid_and_elapsed_grace() -> None:
    """Historical-only status cannot bypass window closure or full-grid proof.

    Given: A just-ended five-minute window and variants of its source grid.
    When: Its canonical readiness is checked before and after settle grace.
    Then: Only the full aligned grid after the grace boundary is eligible.
    """
    publisher = _publisher()
    aggregator = CandleAggregator(["5m"])
    begin = START.replace(minute=30)
    key = _CandleRepairKey("BTC-USD", "5m", begin)
    minutes = frozenset(begin + timedelta(minutes=i) for i in range(5))
    pending = _PendingCandleRepair(expected_source_minutes=minutes, historical_only=True)
    with patch("snapper.messaging.publishers.base.datetime") as clock:
        clock.now.return_value = NOW.replace(second=2)
        assert not publisher._candle_repair_window_ready(key, pending, aggregator)
        clock.now.return_value = NOW.replace(second=5)
        assert publisher._candle_repair_window_ready(key, pending, aggregator)
        pending.expected_source_minutes = minutes - {begin}
        assert not publisher._candle_repair_window_ready(key, pending, aggregator)
        pending.expected_source_minutes = None
        assert not publisher._candle_repair_window_ready(key, pending, aggregator)
        unaligned = _CandleRepairKey("BTC-USD", "5m", begin + timedelta(minutes=1))
        assert not publisher._candle_repair_window_ready(unaligned, pending, aggregator)


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["none_expected", "duplicate", "wrong_minute", "incomplete"])
async def test_historical_derivation_rechecks_actual_committed_source_grid(fault: str) -> None:
    """The actual repair read independently refuses changed or duplicated inputs.

    Given: A scheduled historical repair and a malformed later durable read.
    When: The real repair derivation re-reads its source window.
    Then: No synthesized candle is returned from the incomplete evidence.
    """
    publisher = _publisher()
    publisher._candle_aggregator = CandleAggregator(["5m"])
    key = _CandleRepairKey("BTC-USD", "5m", START)
    minutes = frozenset(START.replace(minute=i) for i in range(25, 30))
    publisher._set_pending_candle_repair(
        key, _PendingCandleRepair(expected_source_minutes=minutes, historical_only=True)
    )
    rows = [_row(i) for i in range(25, 30)]
    expected: frozenset[datetime] | None = minutes
    if fault == "none_expected":
        expected = None
    elif fault == "duplicate":
        rows.append(rows[0])
    elif fault == "wrong_minute":
        rows[0] = _row(24)
    else:
        rows[0]["complete"] = False
    repository = MagicMock(spec=Repository)
    repository.get_candles = AsyncMock(return_value=rows)
    publisher.repository = repository
    assert await publisher._derive_repaired_synthesized_candle(key, expected) is None


async def _publish_and_commit_live_candle(
    publisher: KrakenMarketDataPublisher, repository: SQLAlchemyRepository, candle: CandleUpdate
) -> CandleUpsertRow:
    """Drive real publication and its queued durable write without a running writer."""
    await publisher._publish_synthesized_candle(candle, ExchangeEnum.KRAKEN, "5m")
    row = publisher._candle_write_queue.get_nowait()
    await repository.upsert_candles([row])
    publisher._candle_write_queue.task_done()
    return row


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", [0, 1, "failed"])
async def test_historical_commit_does_not_consume_live_topic_sequences(
    outcome: int | str,
) -> None:
    """Historical attempt provenance stays independent even for no-ops and failures.

    Given: An already numbered live candle stream and quiet historical work.
    When: The historical repository operation changes, skips or refuses its row.
    Then: The next real live event receives the immediately following sequence.
    """
    publisher = _publisher()
    publisher._ensure_instrument = AsyncMock(return_value=INSTRUMENT_ID)
    repository = MagicMock(spec=Repository)
    publisher.repository = repository
    topic = publisher._build_data_topic("BTC-USD", "candles", timeframe="5m")
    assert publisher._tracker.next_sequence(topic) == 1
    if outcome == "failed":
        repository.commit_repaired_synthesized_candle = AsyncMock(
            side_effect=ConnectionError("historical transaction failed")
        )
        with pytest.raises(ConnectionError):
            await publisher._commit_historical_candle_repair(
                _candle(), ExchangeEnum.KRAKEN, "5m", frozenset()
            )
    else:
        repository.commit_repaired_synthesized_candle = AsyncMock(return_value=bool(outcome))
        assert await publisher._commit_historical_candle_repair(
            _candle(), ExchangeEnum.KRAKEN, "5m", frozenset()
        ) is bool(outcome)
    assert publisher._tracker.next_sequence(topic) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", ["noop", "changed", "failed"])
async def test_historical_commit_preserves_live_identity_and_event_sequence(
    tmp_path: Path, outcome: str
) -> None:
    """Quiet historical persistence cannot rewrite live identity or consume event numbers.

    Given: A real committed live candle and a historical no-op, write or failure.
    When: Historical work runs between two ordinary live candle publications.
    Then: The live logical ID still equals storage and its sequence remains contiguous.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'publisher-history.db'}")
    await repository.create_all()
    publisher = _publisher()
    publisher.repository = repository
    publisher._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-000000000501")
    publisher._publish_message = AsyncMock()
    live = replace(_candle(), interval_begin=START + timedelta(minutes=10), interval=300)
    try:
        first = await _publish_and_commit_live_candle(publisher, repository, live)
        if outcome == "noop":
            native = dict(first)
            native.update({"open_at": START, "source": "native"})
            native.pop("public_id")
            await repository.upsert_candles([cast(CandleUpsertRow, native)])
        cache_before = dict(publisher._candle_id_cache)
        guarded = repository.commit_repaired_synthesized_candle
        with patch.object(repository, "commit_repaired_synthesized_candle", wraps=guarded) as write:
            if outcome == "failed":
                write.side_effect = ConnectionError("historical transaction failed")
                with pytest.raises(ConnectionError):
                    await publisher._commit_historical_candle_repair(
                        _candle(), ExchangeEnum.KRAKEN, "5m", frozenset()
                    )
            else:
                assert await publisher._commit_historical_candle_repair(
                    _candle(), ExchangeEnum.KRAKEN, "5m", frozenset()
                )
            historical_row = write.call_args.args[0]
        assert publisher._candle_id_cache == cache_before
        assert "public_id" not in historical_row
        assert historical_row["session_id"] == publisher._tracker.session_id
        assert historical_row["sequence_id"] == 1
        assert publisher._tracker._counters["candles.historical_repair"] == 1
        second = await _publish_and_commit_live_candle(
            publisher, repository, replace(live, close=11.5)
        )
        assert second["public_id"] == first["public_id"]
        assert [
            call.args[1].sequence_id for call in publisher._publish_message.await_args_list
        ] == [1, 2]
        async with repository.session() as session:
            stored = (
                await session.execute(
                    select(Candle.public_id).where(
                        Candle.open_at == live.interval_begin,
                        where_current_revision(Candle.known_to),
                    )
                )
            ).scalar_one()
        assert second["public_id"] == stored
    finally:
        await repository.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field,value",
    [
        ("vwap", None),
        ("trades", None),
        ("trades", True),
        ("volume", True),
        ("open", True),
        ("complete", 1),
        ("vwap", float("inf")),
        ("close", float("nan")),
        ("timeframe", "5m"),
        ("open_at", START + timedelta(seconds=1)),
    ],
)
async def test_historical_reread_refuses_changed_business_fields_and_keeps_pending(
    field: str, value: object
) -> None:
    """A later durable read must re-prove original fields rather than invent defaults.

    Given: A source grid accepted by the initial complete-window proof.
    When: One field changes before the historical derivation re-reads storage.
    Then: No historical write or live output occurs and pending work remains.
    """
    publisher = _publisher()
    publisher._candle_aggregator = CandleAggregator(["5m"])
    rows = [_row(i) for i in range(25, 30)]
    publisher._ensure_instrument = AsyncMock(return_value=INSTRUMENT_ID)
    assert len(complete_repair_windows(rows, START, START.replace(minute=30), ["5m"])) == 1
    key = _CandleRepairKey("BTC-USD", "5m", START)
    minutes = frozenset(row["open_at"] for row in rows)
    publisher._schedule_seeded_incomplete_candle_repair_key(key, minutes, historical_only=True)
    changed: dict[str, object] = dict(rows[0])
    changed[field] = value
    rows[0] = cast(CandleRow, changed)
    repository = MagicMock(spec=Repository)
    repository.get_candles = AsyncMock(return_value=rows)
    publisher.repository = repository
    publisher._publish_message = AsyncMock()
    await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert key in publisher._pending_candle_repairs
    repository.commit_repaired_synthesized_candle.assert_not_awaited()
    publisher._publish_message.assert_not_awaited()
    assert publisher._candle_write_queue.empty()


def _trusted_closed_trade_minute(minute_number: int = 34, clock: datetime = NOW) -> CandleUpdate:
    """Complete a real builder minute after its independent live cold-start fence."""
    builder = TradeCandleBuilder()
    minute = NOW.replace(minute=minute_number, second=0)
    for offset in (-1, 0):
        observed = minute + timedelta(minutes=offset, seconds=1)
        builder.update(
            TradeUpdate("BTC-USD", "buy", 3.0, 10.0, "market", observed),
            observed_at=observed,
        )
    completed = builder.pop_completed(clock)
    assert len(completed) == 1
    assert completed[0].interval_begin == minute
    return completed[0]


async def _enqueue_trusted_live_minute(
    publisher: KrakenMarketDataPublisher, candle: CandleUpdate, author: datetime
) -> CandleUpsertRow:
    """Use the actual publisher and finalizer before the independently scheduled writer."""
    with patch("snapper.messaging.publishers.base.datetime") as clock:
        clock.now.return_value = author
        assert await publisher._handle_candle_stream_item(
            candle, ExchangeEnum.KRAKEN, "kraken", "1m"
        )
    finalizer = publisher._native_finalizer
    assert finalizer is not None
    publisher._enqueue_finalized_candles(finalizer.flush(author), ExchangeEnum.KRAKEN, "kraken")
    return publisher._candle_write_queue.get_nowait()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ordering", ["live_then_catchup", "catchup_then_live", "live_advanced_then_catchup"]
)
async def test_native_catchup_and_trusted_live_share_the_stored_minute_identity(
    tmp_path: Path, ordering: str
) -> None:
    """A legitimate live minute must retain one ID across native missing-only insertion.

    Given: A fully trusted builder minute and independently scheduled native catchup.
    When: Catchup either commits first or defers until the queued live writer acknowledges.
    Then: The published minute identity equals the actual committed logical identity.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'native-live-id.db'}")
    await repository.create_all()
    publisher = _publisher()
    publisher.repository = repository
    publisher._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-000000000501")
    publisher._publish_message = AsyncMock()
    publisher._native_finalizer = NativeCandleFinalizer(
        persist_intermediate=False, flush_grace_seconds=12
    )
    candle = _trusted_closed_trade_minute()
    advanced = ordering == "live_advanced_then_catchup"
    catchup_at = NOW + timedelta(minutes=1) if advanced else NOW
    client = MagicMock(spec=KrakenExchangeClient)
    client.get_closed_1m_candles = AsyncMock(return_value=[candle])
    worker = KrakenCandleCatchup(
        repository,
        client,
        CatchupCallbacks(
            lambda: ["BTC-USD"],
            publisher._ensure_instrument,
            AsyncMock(),
            lambda: True,
            publisher._tracker,
            lambda: catchup_at,
            insert_missing=publisher._insert_catchup_candle_rows,
        ),
    )
    try:
        if ordering != "catchup_then_live":
            queued = await _enqueue_trusted_live_minute(
                publisher, candle, NOW - timedelta(seconds=1)
            )
            if advanced:
                advanced_row = await _enqueue_trusted_live_minute(
                    publisher,
                    _trusted_closed_trade_minute(35, catchup_at),
                    catchup_at - timedelta(seconds=1),
                )
                publisher._candle_write_queue.task_done()
            with pytest.raises(CatchupDeferredError, match="outstanding="):
                await worker._reconcile_symbol("BTC-USD", candle.interval_begin, NOW)
            assert await repository.upsert_candles([queued]) == 1
            publisher._mark_candle_writes_committed([queued])
            if advanced:
                assert await repository.upsert_candles([advanced_row]) == 1
                publisher._mark_candle_writes_committed([advanced_row])
            await worker._reconcile_symbol("BTC-USD", candle.interval_begin, NOW)
        else:
            await worker._reconcile_symbol("BTC-USD", candle.interval_begin, NOW)
            queued = await _enqueue_trusted_live_minute(
                publisher, candle, NOW + timedelta(seconds=1)
            )
        changed = await repository.upsert_candles([queued])
        publisher._candle_write_queue.task_done()
        assert changed == (1 if ordering == "catchup_then_live" else 0)
        async with repository.session() as session:
            stored_id = (
                await session.execute(
                    select(Candle.public_id).where(
                        Candle.open_at == candle.interval_begin,
                        where_current_revision(Candle.known_to),
                    )
                )
            ).scalar_one()
        assert publisher._publish_message.await_count == (2 if advanced else 1)
        published = publisher._publish_message.await_args_list[0].args[1]
        assert published.public_id == stored_id
        if advanced:
            assert publisher._candle_id_cache[(queued["instrument_public_id"], "1m")][0] == (
                candle.interval_begin + timedelta(minutes=1)
            )
    finally:
        await repository.engine.dispose()


def _identity_publisher() -> tuple[KrakenMarketDataPublisher, MagicMock]:
    """Provide explicit canonical absence without substituting a mock object for an ID."""
    publisher = _publisher()
    repository = MagicMock(spec=Repository)
    repository.filter_missing_candles = AsyncMock(side_effect=lambda rows: list(rows))
    repository.get_canonical_candle_public_id = AsyncMock(return_value=None)
    repository.insert_missing_candles = AsyncMock(return_value=[])
    repository.correct_false_zero_candles = AsyncMock(return_value=[])
    publisher.repository = repository
    return publisher, repository


async def _resolve_test_identity(publisher: KrakenMarketDataPublisher, offset: int = 0) -> str:
    """Exercise the actual gated resolver on one fixed test-only natural key."""
    return await publisher._resolve_live_candle_public_id(
        INSTRUMENT_ID, "1m", START + timedelta(minutes=offset), "BTC-USD"
    )


def _native_identity_row(publisher: KrakenMarketDataPublisher) -> CandleUpsertRow:
    """Build a real native candidate without assigning any logical identity."""
    fixture = _Fixture()
    callbacks = CatchupCallbacks(
        lambda: ["BTC-USD"],
        fixture.resolve,
        fixture.committed,
        lambda: True,
        publisher._tracker,
        lambda: NOW,
    )
    worker = KrakenCandleCatchup(fixture.repository, fixture.client, callbacks)
    return worker._row(_candle(), INSTRUMENT_ID, NOW)


@pytest.mark.asyncio
async def test_identity_selection_serializes_native_commit_but_not_rest_acquisition() -> None:
    """REST acquisition remains independent while ID selection owns the commit gate.

    Given: A live canonical lookup paused before its first UUID selection.
    When: Native acquisition completes and requests its quiet commit.
    Then: REST completes, commit waits, and the selected live UUID is reused.
    """
    publisher, repository = _identity_publisher()
    entered, released, fetched = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def canonical(*args: object) -> None:
        entered.set()
        await released.wait()

    repository.get_canonical_candle_public_id.side_effect = canonical
    client = MagicMock(spec=KrakenExchangeClient)

    async def fetch(*args: object) -> list[CandleUpdate]:
        fetched.set()
        return [_candle()]

    client.get_closed_1m_candles = AsyncMock(side_effect=fetch)
    callbacks = CatchupCallbacks(
        lambda: ["BTC-USD"],
        AsyncMock(return_value=INSTRUMENT_ID),
        AsyncMock(),
        lambda: True,
        publisher._tracker,
        lambda: NOW,
        publisher._insert_catchup_candle_rows,
    )
    worker = KrakenCandleCatchup(repository, client, callbacks)
    live = asyncio.create_task(_resolve_test_identity(publisher))
    await entered.wait()
    native = asyncio.create_task(worker._reconcile_symbol("BTC-USD", START, NOW))
    await fetched.wait()
    repository.insert_missing_candles.assert_not_awaited()
    released.set()
    public_id = await live
    await native
    assert repository.insert_missing_candles.await_args.args[0][0]["public_id"] == public_id
    assert not publisher._candle_identity_gate.locked()


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["noop", "failed", "cancelled", "unknown"])
async def test_quiet_commit_fate_preserves_unresolved_identity_and_releases_local_gate(
    fault: str,
) -> None:
    """Uncertain outcomes neither lose a published UUID nor leave the local gate locked.

    Given: An unresolved live UUID followed by a quiet native operation.
    When: The operation skips, fails, is cancelled or loses its commit acknowledgement.
    Then: The reservation survives cache advancement and the gate is released safely.
    """
    publisher, repository = _identity_publisher()
    public_id = await _resolve_test_identity(publisher)
    await _resolve_test_identity(publisher, 1)
    entered = asyncio.Event()

    async def insert(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        entered.set()
        if fault == "cancelled":
            await asyncio.Event().wait()
        if fault != "noop":
            raise ConnectionError("quiet commit outcome unavailable")
        return []

    repository.insert_missing_candles.side_effect = insert
    task = asyncio.create_task(
        publisher._insert_catchup_candle_rows([_native_identity_row(publisher)])
    )
    await entered.wait()
    if fault == "cancelled":
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    elif fault == "noop":
        await task
    else:
        with pytest.raises(ConnectionError):
            await task
    assert not publisher._candle_identity_gate.locked()
    assert await _resolve_test_identity(publisher) == public_id


@pytest.mark.asyncio
async def test_unknown_native_commit_requires_fenced_lookup_before_any_new_identity() -> None:
    """A released local gate cannot justify guessing an unknown database outcome.

    Given: A native commit with an unknown acknowledgement and no local live reservation.
    When: The database participation fence refuses its canonical identity lookup.
    Then: No UUID, latest cache entry or live event is created.
    """
    publisher, repository = _identity_publisher()
    repository.insert_missing_candles.side_effect = ConnectionError("unknown commit")
    with pytest.raises(ConnectionError):
        await publisher._insert_catchup_candle_rows([_native_identity_row(publisher)])
    repository.get_canonical_candle_public_id.side_effect = TimeoutError("writer fence busy")
    with pytest.raises(TimeoutError):
        await _resolve_test_identity(publisher)
    assert publisher._pending_candle_identities == {}
    assert publisher._candle_id_cache == {}
    assert not publisher._candle_identity_gate.locked()


@pytest.mark.asyncio
async def test_reservations_follow_writer_capacity_and_never_evict_unacknowledged_keys() -> None:
    """Writer-derived capacity refuses new identities while retaining unresolved ones.

    Given: A one-row queue and one-row in-flight batch with two unresolved UUIDs.
    When: A third key arrives, and later an exact writer commit is acknowledged.
    Then: It is first refused without eviction and admitted only after the real ACK.
    """
    publisher, _repository = _identity_publisher()
    publisher._candle_write_queue = asyncio.Queue(maxsize=1)
    publisher._candle_batch_max_rows = 1
    first = await _resolve_test_identity(publisher)
    second = await _resolve_test_identity(publisher, 1)
    with pytest.raises(RuntimeError, match="bounded writer capacity"):
        await _resolve_test_identity(publisher, 2)
    assert len(publisher._pending_candle_identities) == 2
    assert await _resolve_test_identity(publisher) == first
    row = _native_identity_row(publisher)
    row["public_id"] = first
    publisher._mark_candle_writes_committed([row])
    assert await _resolve_test_identity(publisher, 2) not in {first, second}
    assert len(publisher._pending_candle_identities) == 2


@pytest.mark.asyncio
async def test_nonpersisted_live_events_require_no_durable_identity_reservation() -> None:
    """Read-only streamed symbols do not fill reservations that can never receive an ACK.

    Given: A symbol whose candle events are excluded by the persistence policy.
    When: Its ordinary live identity is selected.
    Then: Cache reuse works without database reads or unresolved durable reservations.
    """
    publisher, repository = _identity_publisher()
    with patch.object(publisher, "_should_persist_row", return_value=False):
        first = await _resolve_test_identity(publisher)
        assert await _resolve_test_identity(publisher) == first
    repository.get_canonical_candle_public_id.assert_not_awaited()
    assert publisher._pending_candle_identities == {}


@pytest.mark.asyncio
async def test_acknowledged_and_older_canonical_ids_preserve_the_latest_cache_boundary() -> None:
    """Committed historical IDs remain usable without rewinding the latest live window.

    Given: An acknowledged first window followed by an unresolved newer live window.
    When: A quiet candidate reuses the first ID and a later old-window read adopts it.
    Then: Both use the stored ID while the latest-window cache remains on the newer bar.
    """
    publisher, repository = _identity_publisher()
    first = await _resolve_test_identity(publisher)
    original = _native_identity_row(publisher)
    original["public_id"] = first
    publisher._mark_candle_writes_committed([original])
    assert await _resolve_test_identity(publisher) == first
    source = _native_identity_row(publisher)
    prepared = publisher._bind_pending_candle_identities([source])
    assert prepared[0]["public_id"] == first
    assert "public_id" not in source
    second = await _resolve_test_identity(publisher, 1)
    repository.get_canonical_candle_public_id.return_value = first
    assert await _resolve_test_identity(publisher) == first
    assert publisher._candle_id_cache[(INSTRUMENT_ID, "1m")] == (
        START + timedelta(minutes=1),
        second,
    )


@pytest.mark.asyncio
async def test_nonpositive_identity_capacity_refuses_before_any_event_allocation() -> None:
    """A malformed writer capacity never turns reservation storage into an unbounded map.

    Given: No positive queue or in-flight writer capacity.
    When: A new unresolved natural key requires an event identity.
    Then: Selection fails closed with no reservation or latest cache entry.
    """
    publisher, _repository = _identity_publisher()
    publisher._candle_write_queue = asyncio.Queue(maxsize=0)
    publisher._candle_batch_max_rows = 0
    with pytest.raises(RuntimeError, match="bounded writer capacity"):
        await _resolve_test_identity(publisher)
    assert publisher._pending_candle_identities == {}
    assert publisher._candle_id_cache == {}


class _MonotonicClock:
    """Settable stand-in for the publisher module's monotonic clock."""

    def __init__(self, now: float = 100.0) -> None:
        """Start the clock at a fixed reading.

        Args:
            now: Initial monotonic reading in seconds.
        """
        self.now = now

    def __call__(self) -> float:
        """Return the current reading.

        Returns:
            The settable monotonic reading.
        """
        return self.now


@pytest.fixture
def monotonic_clock(monkeypatch: pytest.MonkeyPatch) -> _MonotonicClock:
    """Freeze the publisher module's monotonic clock under test control."""
    clock = _MonotonicClock()
    monkeypatch.setattr("snapper.messaging.publishers.kraken.monotonic", clock)
    return clock


def _snapshot_publisher(
    identities: dict[str, str] | None = None,
) -> tuple[KrakenMarketDataPublisher, MagicMock]:
    """Provide a resolver with window snapshots on and a known two-instrument roster.

    Args:
        identities: Stored identities the window read reports.

    Returns:
        The publisher and its repository double.
    """
    publisher, repository = _identity_publisher()
    publisher.settings.candle_identity_window_snapshot = True
    publisher._instrument_cache = {"BTC-USD": INSTRUMENT_ID, "ETH-USD": OTHER_INSTRUMENT_ID}
    repository.get_canonical_candle_public_ids = AsyncMock(return_value=dict(identities or {}))
    return publisher, repository


async def _resolve_other_identity(publisher: KrakenMarketDataPublisher) -> str:
    """Resolve the second roster instrument at the shared test opening."""
    return await publisher._resolve_live_candle_public_id(
        OTHER_INSTRUMENT_ID, "1m", START, "ETH-USD"
    )


def _acknowledge_and_advance(publisher: KrakenMarketDataPublisher) -> None:
    """Forget local identity state as after a commit acknowledgement and a newer minute."""
    publisher._pending_candle_identities.clear()
    publisher._candle_id_cache.clear()
    publisher._unacknowledged_live_identities.clear()


def _committed_row(publisher: KrakenMarketDataPublisher, public_id: str) -> CandleUpsertRow:
    """Build the acknowledged writer row of the shared test key."""
    row = _native_identity_row(publisher)
    row["public_id"] = public_id
    return row


@pytest.mark.asyncio
async def test_window_snapshot_answers_a_whole_window_with_one_read(
    monotonic_clock: _MonotonicClock,
) -> None:
    """One fenced window read replaces one fenced lookup per key.

    Given: A two-instrument roster, one of which has a stored identity.
    When: Both keys of one window are resolved.
    Then: One batch read answers both, the stored ID is adopted, the other key
        reserves a new ID, and no per-key lookup runs.
    """
    publisher, repository = _snapshot_publisher({OTHER_INSTRUMENT_ID: "stored-id"})
    reserved = await _resolve_test_identity(publisher)
    assert await _resolve_other_identity(publisher) == "stored-id"
    repository.get_canonical_candle_public_ids.assert_awaited_once_with(
        [INSTRUMENT_ID, OTHER_INSTRUMENT_ID], "1m", START
    )
    repository.get_canonical_candle_public_id.assert_not_awaited()
    assert publisher._identity_snapshots[("1m", START)].identities[INSTRUMENT_ID] == reserved
    assert publisher._identity_counters == {"snapshot_answers": 2, "snapshot_reads": 1}


@pytest.mark.asyncio
async def test_a_snapshot_reservation_is_returned_again_within_the_bound(
    monotonic_clock: _MonotonicClock,
) -> None:
    """A key reserved from the snapshot keeps its ID after the local state moved on.

    Given: A key reserved from a window snapshot.
    When: Its pending reservation and the newest-key cache are gone and it
        is resolved again one second later.
    Then: The snapshot returns the same ID without a second read.
    """
    publisher, repository = _snapshot_publisher()
    reserved = await _resolve_test_identity(publisher)
    _acknowledge_and_advance(publisher)
    monotonic_clock.now += 1.0
    assert await _resolve_test_identity(publisher) == reserved
    repository.get_canonical_candle_public_ids.assert_awaited_once()
    repository.get_canonical_candle_public_id.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_expired_snapshot_is_read_again(monotonic_clock: _MonotonicClock) -> None:
    """No answer is used more than two monotonic seconds after its read returned.

    Given: A window snapshot and a key whose write was since acknowledged.
    When: The key is resolved again two and a half seconds later.
    Then: A fresh read answers it with the committed identity.
    """
    publisher, repository = _snapshot_publisher()
    await _resolve_test_identity(publisher)
    _acknowledge_and_advance(publisher)
    repository.get_canonical_candle_public_ids.return_value = {INSTRUMENT_ID: "committed-id"}
    monotonic_clock.now += 2.5
    assert await _resolve_test_identity(publisher) == "committed-id"
    assert repository.get_canonical_candle_public_ids.await_count == 2


@pytest.mark.asyncio
async def test_a_slow_read_answers_every_key_that_waited_for_it(
    monotonic_clock: _MonotonicClock,
) -> None:
    """A read slower than the lifetime is used, so the next key does not repeat it.

    Given: A window read that takes three monotonic seconds.
    When: Two keys of that window are resolved one after the other.
    Then: The one read answers both, no per-key lookup runs, and an absent key
        gets the deterministic ID that every other writer would give it.
    """
    publisher, repository = _snapshot_publisher({OTHER_INSTRUMENT_ID: "stored-id"})

    async def _slow_read(*_args: object) -> dict[str, str]:
        """Return the stored window after advancing the clock past the bound."""
        monotonic_clock.now += 3.0
        return {OTHER_INSTRUMENT_ID: "stored-id"}

    repository.get_canonical_candle_public_ids.side_effect = _slow_read
    reserved = await _resolve_test_identity(publisher)
    assert await _resolve_other_identity(publisher) == "stored-id"
    assert reserved == deterministic_candle_public_id(INSTRUMENT_ID, "1m", START)
    repository.get_canonical_candle_public_ids.assert_awaited_once()
    repository.get_canonical_candle_public_id.assert_not_awaited()
    assert publisher._identity_last_read_ms == 3000.0
    assert publisher._identity_counters == {
        "snapshot_answers": 2,
        "snapshot_reads": 1,
        "snapshot_reads_slow": 1,
    }


@pytest.mark.asyncio
async def test_a_slow_failed_read_is_not_repeated_by_the_next_key(
    monotonic_clock: _MonotonicClock,
) -> None:
    """The pause after a failed read counts from the failure, not from the read's start.

    Given: A window read that fails after three monotonic seconds.
    When: Two keys of that window are resolved one after the other.
    Then: The read runs once and both keys take the per-key lookup.
    """
    publisher, repository = _snapshot_publisher()

    async def _failing_read(*_args: object) -> dict[str, str]:
        """Fail after advancing the clock past the bound."""
        monotonic_clock.now += 3.0
        raise TimeoutError

    repository.get_canonical_candle_public_ids.side_effect = _failing_read
    await _resolve_test_identity(publisher)
    await _resolve_other_identity(publisher)
    repository.get_canonical_candle_public_ids.assert_awaited_once()
    assert repository.get_canonical_candle_public_id.await_count == 2
    assert publisher._identity_counters["per_key_lookups.read_failed"] == 2


@pytest.mark.asyncio
async def test_a_key_pending_at_the_read_is_excluded_from_its_snapshot(
    monotonic_clock: _MonotonicClock,
) -> None:
    """A key whose own live write could land during the read never trusts that read.

    Given: A pending reservation for one key when its window is read.
    When: The reservation is released, as by its writer's acknowledgement,
        and the key is resolved again within the bound.
    Then: The snapshot excludes it and the per-key lookup adopts the commit.
    """
    publisher, repository = _snapshot_publisher()
    key = (INSTRUMENT_ID, "1m", START)
    publisher._pending_candle_identities[key] = "pending-id"
    await _resolve_other_identity(publisher)
    assert publisher._identity_snapshots[("1m", START)].excluded == frozenset({INSTRUMENT_ID})
    assert await _resolve_test_identity(publisher) == "pending-id"
    _acknowledge_and_advance(publisher)
    repository.get_canonical_candle_public_id.return_value = "pending-id"
    assert await _resolve_test_identity(publisher) == "pending-id"
    repository.get_canonical_candle_public_id.assert_awaited_once_with(*key)
    assert publisher._identity_counters["per_key_lookups.excluded_unacknowledged"] == 1


@pytest.mark.asyncio
async def test_a_cached_identity_without_reservation_is_excluded_until_acknowledged(
    monotonic_clock: _MonotonicClock,
) -> None:
    """A first live write that carries no reservation still keeps its key out of reads.

    Given: An identity chosen from the newest-key cache with no reservation,
        as after persistence was switched on for its instrument.
    When: Another instrument's resolution reads the window, the series cache
        moves on, and the key is resolved again before its write is acknowledged.
    Then: The snapshot excludes the key, the per-key lookup adopts the
        committed identity, and an acknowledgement re-admits it to later reads.
    """
    publisher, repository = _snapshot_publisher()
    publisher._candle_id_cache[(INSTRUMENT_ID, "1m")] = (START, "cached-id")
    assert await _resolve_test_identity(publisher) == "cached-id"
    await _resolve_other_identity(publisher)
    assert publisher._identity_snapshots[("1m", START)].excluded == frozenset({INSTRUMENT_ID})
    publisher._candle_id_cache.clear()
    repository.get_canonical_candle_public_id.return_value = "cached-id"
    assert await _resolve_test_identity(publisher) == "cached-id"
    repository.get_canonical_candle_public_id.assert_awaited_once_with(INSTRUMENT_ID, "1m", START)
    publisher._mark_candle_writes_committed([_committed_row(publisher, "cached-id")])
    assert publisher._unacknowledged_live_identities == {
        ("1m", START): {OTHER_INSTRUMENT_ID: monotonic_clock.now}
    }


def _queued_row(
    publisher: KrakenMarketDataPublisher, instrument: str, public_id: str
) -> CandleUpsertRow:
    """Build a live writer row of the shared test window for one instrument."""
    row = _native_identity_row(publisher)
    row["instrument_public_id"] = instrument
    row["public_id"] = public_id
    return row


@pytest.mark.asyncio
async def test_a_row_queued_before_the_read_is_excluded_from_its_snapshot(
    monotonic_clock: _MonotonicClock,
) -> None:
    """A queued live row keeps its instrument out of the read, whatever chose its ID.

    Given: A live row of the window on the writer queue whose identity came from
        the non-persisted branch, so no reservation or persisted resolution exists.
    When: Another instrument's resolution reads the window.
    Then: The queued row's instrument is excluded and resolves by the per-key
        lookup, while a queued row of another window excludes nothing here.
    """
    publisher, repository = _snapshot_publisher()
    publisher._assign_candle_write_sequence(_queued_row(publisher, INSTRUMENT_ID, "queued-id"))
    later = _queued_row(publisher, OTHER_INSTRUMENT_ID, "later-id")
    later["open_at"] = START + timedelta(minutes=1)
    publisher._assign_candle_write_sequence(later)
    await _resolve_other_identity(publisher)
    assert publisher._identity_snapshots[("1m", START)].excluded == frozenset({INSTRUMENT_ID})
    repository.get_canonical_candle_public_id.return_value = "queued-id"
    assert await _resolve_test_identity(publisher) == "queued-id"
    assert publisher._identity_counters["per_key_lookups.excluded_unacknowledged"] == 1


@pytest.mark.asyncio
async def test_a_row_queued_during_the_read_joins_its_exclusions(
    monotonic_clock: _MonotonicClock,
) -> None:
    """A row queued while its window is read is excluded from that read.

    Given: A window read during which a live row of the window is queued.
    When: The read installs its snapshot.
    Then: The queued instrument is excluded and no build stays behind.
    """
    publisher, repository = _snapshot_publisher()

    async def _read_while_queueing(*_args: object) -> dict[str, str]:
        """Queue a live row for the window while the read is in flight."""
        publisher._assign_candle_write_sequence(_queued_row(publisher, INSTRUMENT_ID, "queued-id"))
        return {}

    repository.get_canonical_candle_public_ids.side_effect = _read_while_queueing
    await _resolve_other_identity(publisher)
    assert publisher._identity_snapshots[("1m", START)].excluded == frozenset({INSTRUMENT_ID})
    assert publisher._identity_snapshot_builds == {}


@pytest.mark.asyncio
async def test_a_row_queued_after_installation_excludes_unless_it_carries_the_snapshot_id(
    monotonic_clock: _MonotonicClock,
) -> None:
    """A row queued after the snapshot excludes its instrument unless the IDs agree.

    Given: An installed snapshot holding a stored identity for one instrument.
    When: Rows are queued for an absent instrument, for the stored identity, and
        for a different identity of the stored instrument.
    Then: Only the rows whose identity differs from the snapshot's exclude.
    """
    publisher, _repository = _snapshot_publisher({OTHER_INSTRUMENT_ID: "stored-id"})
    await _resolve_other_identity(publisher)
    snapshot = publisher._identity_snapshots[("1m", START)]
    publisher._assign_candle_write_sequence(
        _queued_row(publisher, OTHER_INSTRUMENT_ID, "stored-id")
    )
    assert snapshot.excluded == frozenset()
    publisher._assign_candle_write_sequence(_queued_row(publisher, INSTRUMENT_ID, "queued-id"))
    assert snapshot.excluded == frozenset({INSTRUMENT_ID})
    publisher._assign_candle_write_sequence(
        _queued_row(publisher, OTHER_INSTRUMENT_ID, "different-id")
    )
    assert snapshot.excluded == frozenset({INSTRUMENT_ID, OTHER_INSTRUMENT_ID})


@pytest.mark.asyncio
async def test_a_commit_after_installation_never_yields_a_second_identity(
    monotonic_clock: _MonotonicClock,
) -> None:
    """Sol's sequence: an installed absence cannot answer after this process commits.

    Given: A snapshot installed by another instrument that reports this key absent,
        and an identity for the key taken from the cache without a reservation.
    When: That row is queued and acknowledged, the cache moves past the window,
        and the key is resolved again within the snapshot's lifetime.
    Then: The queued row excluded the key from the installed snapshot, so the
        per-key lookup adopts the committed identity and no second one is minted.
    """
    publisher, repository = _snapshot_publisher()
    await _resolve_other_identity(publisher)
    publisher._candle_id_cache[(INSTRUMENT_ID, "1m")] = (START, "cached-id")
    assert await _resolve_test_identity(publisher) == "cached-id"
    row = _queued_row(publisher, INSTRUMENT_ID, "cached-id")
    publisher._assign_candle_write_sequence(row)
    publisher._mark_candle_writes_committed([row])
    publisher._candle_id_cache.clear()
    repository.get_canonical_candle_public_id.return_value = "cached-id"
    assert await _resolve_test_identity(publisher) == "cached-id"
    assert (INSTRUMENT_ID, "1m", START) not in publisher._pending_candle_identities
    repository.get_canonical_candle_public_id.assert_awaited_once_with(INSTRUMENT_ID, "1m", START)


@pytest.mark.asyncio
async def test_a_row_admitted_after_a_policy_flip_is_excluded(
    monotonic_clock: _MonotonicClock,
) -> None:
    """An identity chosen while persistence was off cannot be contradicted later.

    Given: A key resolved while its instrument was not persisted, so its identity
        lives only in the series cache, and an installed snapshot of its window.
    When: Persistence is switched on and the row is admitted to the writer queue.
    Then: The admission excludes the instrument from the installed snapshot.
    """
    publisher, _repository = _snapshot_publisher()
    publisher._should_persist_row = MagicMock(return_value=False)
    unpersisted = await _resolve_test_identity(publisher)
    publisher._should_persist_row = MagicMock(return_value=True)
    await _resolve_other_identity(publisher)
    snapshot = publisher._identity_snapshots[("1m", START)]
    assert INSTRUMENT_ID not in snapshot.excluded
    publisher._assign_candle_write_sequence(_queued_row(publisher, INSTRUMENT_ID, unpersisted))
    assert INSTRUMENT_ID in snapshot.excluded


@pytest.mark.asyncio
async def test_switching_the_setting_off_discards_installed_snapshots(
    monotonic_clock: _MonotonicClock,
) -> None:
    """A setting cycled off and on never reuses a snapshot from before the cycle.

    Given: An installed snapshot.
    When: The setting is switched off for one resolution and then on again.
    Then: The off resolution discards the snapshot, and the next one reads anew.
    """
    publisher, repository = _snapshot_publisher()
    await _resolve_test_identity(publisher)
    publisher.settings.candle_identity_window_snapshot = False
    await _resolve_other_identity(publisher)
    assert publisher._identity_snapshots == {}
    publisher.settings.candle_identity_window_snapshot = True
    _acknowledge_and_advance(publisher)
    await _resolve_test_identity(publisher)
    assert repository.get_canonical_candle_public_ids.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["disabled", "failing"])
async def test_identity_state_is_pruned_without_a_successful_read(
    monotonic_clock: _MonotonicClock, mode: str
) -> None:
    """The cleanup bound holds while snapshots are off or every read fails.

    Given: Snapshots switched off, or a window read that always fails.
    When: Keys are resolved, then more than thirty minutes pass and another key
        is resolved.
    Then: Stale unacknowledged entries and failure records are gone, and only
        the newest resolution remains recorded.
    """
    publisher, repository = _snapshot_publisher()
    if mode == "disabled":
        publisher.settings.candle_identity_window_snapshot = False
    else:
        repository.get_canonical_candle_public_ids.side_effect = RuntimeError("failing")
    await _resolve_test_identity(publisher)
    await _resolve_other_identity(publisher)
    monotonic_clock.now += 1801.0
    await _resolve_test_identity(publisher, 1)
    assert publisher._unacknowledged_live_identities == {
        ("1m", START + timedelta(minutes=1)): {INSTRUMENT_ID: monotonic_clock.now}
    }
    assert set(publisher._identity_read_failures) <= {("1m", START + timedelta(minutes=1))}


@pytest.mark.asyncio
async def test_cleanup_runs_while_reservations_are_refused(
    monotonic_clock: _MonotonicClock,
) -> None:
    """The cleanup bound holds while the writer's reservation capacity is exhausted.

    Given: No reservation capacity, so every snapshot answer that must reserve raises.
    When: Keys of four new windows are resolved one second apart.
    Then: Each attempt raises, and the oldest snapshot is pruned before the last read.
    """
    publisher, _repository = _snapshot_publisher()
    publisher._candle_write_queue = asyncio.Queue(maxsize=0)
    publisher._candle_batch_max_rows = 0
    for offset in range(4):
        with pytest.raises(RuntimeError, match="bounded writer capacity"):
            await _resolve_test_identity(publisher, offset)
        monotonic_clock.now += 1.0
    assert ("1m", START) not in publisher._identity_snapshots
    assert len(publisher._identity_snapshots) == 3
    assert publisher._unacknowledged_live_identities == {}


@pytest.mark.asyncio
async def test_cleanup_runs_while_the_read_and_its_fallback_both_fail(
    monotonic_clock: _MonotonicClock,
) -> None:
    """Failure records stay bounded when every resolution fails.

    Given: A window read and a per-key lookup that both raise.
    When: Keys of four new windows are resolved one second apart.
    Then: Each resolution raises, and the oldest failure record is pruned.
    """
    publisher, repository = _snapshot_publisher()
    repository.get_canonical_candle_public_ids.side_effect = RuntimeError("read")
    repository.get_canonical_candle_public_id.side_effect = TimeoutError("fence")
    for offset in range(4):
        with pytest.raises(TimeoutError):
            await _resolve_test_identity(publisher, offset)
        monotonic_clock.now += 1.0
    assert ("1m", START) not in publisher._identity_read_failures
    assert len(publisher._identity_read_failures) == 3
    assert publisher._unacknowledged_live_identities == {}


@pytest.mark.asyncio
async def test_a_cycle_served_only_by_fast_paths_keeps_the_snapshot_safely(
    monotonic_clock: _MonotonicClock,
) -> None:
    """A short off-to-on cycle answered only by a reservation reuses a live snapshot.

    Given: A snapshot installed while reserving one key.
    When: The setting goes off, that key is resolved again from its pending
        reservation, and the setting comes back on within the lifetime.
    Then: The snapshot stays installed, and a new key of the window is answered
        from it without a second read or any per-key lookup.
    """
    publisher, repository = _snapshot_publisher()
    reserved = await _resolve_test_identity(publisher)
    publisher.settings.candle_identity_window_snapshot = False
    assert await _resolve_test_identity(publisher) == reserved
    assert ("1m", START) in publisher._identity_snapshots
    publisher.settings.candle_identity_window_snapshot = True
    monotonic_clock.now += 0.5
    await _resolve_other_identity(publisher)
    repository.get_canonical_candle_public_ids.assert_awaited_once()
    repository.get_canonical_candle_public_id.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_unacknowledged_key_is_released_after_its_age_bound(
    monotonic_clock: _MonotonicClock,
) -> None:
    """A resolved key whose write never commits stops excluding itself after the bound.

    Given: A key resolved for persistence whose write is never acknowledged.
    When: More than thirty minutes later another window is read.
    Then: The stale entry is dropped and only fresh entries remain.
    """
    publisher, _repository = _snapshot_publisher()
    await _resolve_test_identity(publisher)
    monotonic_clock.now += 1801.0
    await _resolve_test_identity(publisher, 1)
    assert publisher._unacknowledged_live_identities == {
        ("1m", START + timedelta(minutes=1)): {INSTRUMENT_ID: monotonic_clock.now}
    }


@pytest.mark.asyncio
async def test_a_long_burst_reads_once_per_occupied_lifetime(
    monotonic_clock: _MonotonicClock,
) -> None:
    """Reads follow the occupied lifetimes of a burst, not the number of keys.

    Given: Six instruments of one window resolved half a second apart.
    When: The burst lasts three seconds.
    Then: Two reads answer all six keys, and no per-key lookup runs.
    """
    publisher, repository = _snapshot_publisher()
    publisher._instrument_cache = {
        f"S{index}-USD": f"00000000-0000-4000-8000-0000000c01{index:02d}" for index in range(6)
    }
    for index in range(6):
        await publisher._resolve_live_candle_public_id(
            f"00000000-0000-4000-8000-0000000c01{index:02d}", "1m", START, f"S{index}-USD"
        )
        monotonic_clock.now += 0.5
    assert repository.get_canonical_candle_public_ids.await_count == 2
    repository.get_canonical_candle_public_id.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("writer", ["insert", "correct", "historical"])
@pytest.mark.parametrize("outcome", ["commit", "failure"])
async def test_reconciliation_writes_drop_their_window_snapshot_first(
    monotonic_clock: _MonotonicClock, writer: str, outcome: str
) -> None:
    """A reconciliation write never leaves a read taken before it able to answer.

    Given: A live window snapshot and a reconciliation write into that window.
    When: The write commits or raises after starting, as on a lost acknowledgement.
    Then: The snapshot is gone before the write began, and the next resolution
        reads the window again.
    """
    publisher, repository = _snapshot_publisher()
    await _resolve_test_identity(publisher)
    _acknowledge_and_advance(publisher)
    row = _native_identity_row(publisher)
    seen: list[bool] = []

    async def _write(*_args: object, **_kwargs: object) -> list[CandleUpsertRow]:
        """Record whether the snapshot was already dropped, then commit or fail."""
        seen.append(("1m", START) in publisher._identity_snapshots)
        if outcome == "failure":
            raise ConnectionError("lost acknowledgement")
        return []

    async def _correct(rows: list[CandleUpsertRow], dry_run: bool = False) -> list[CandleUpsertRow]:
        """Report the row as correctable on the preflight, then write it."""
        if dry_run:
            return [rows[0]]
        return await _write()

    repository.insert_missing_candles = AsyncMock(side_effect=_write)
    repository.correct_false_zero_candles = AsyncMock(side_effect=_correct)
    repository.upsert_historical_synthesized_candles = AsyncMock(side_effect=_write)
    repository.get_canonical_candle_public_id = AsyncMock(return_value=None)
    call: Callable[[list[CandleUpsertRow]], Awaitable[object]] = {
        "insert": publisher._insert_catchup_candle_rows,
        "correct": publisher._correct_catchup_candle_rows,
        "historical": publisher._persist_historical_candle_rows,
    }[writer]
    if outcome == "failure":
        with pytest.raises(ConnectionError):
            await call([row])
    else:
        await call([row])
    assert seen == [False]
    assert ("1m", START) not in publisher._identity_snapshots
    assert publisher._identity_counters["snapshot_drops_by_reconciliation"] == 1
    await _resolve_test_identity(publisher)
    assert repository.get_canonical_candle_public_ids.await_count == 2


@pytest.mark.asyncio
async def test_a_failed_read_falls_back_and_is_not_retried_within_the_bound(
    monotonic_clock: _MonotonicClock,
) -> None:
    """A window read that fails installs nothing and costs at most one read per bound.

    Given: A window read that raises, as on conflicting identities of one instrument.
    When: Two keys of the window are resolved, then another after the bound.
    Then: Each key takes the per-key lookup, the read is retried only after the bound.
    """
    publisher, repository = _snapshot_publisher()
    repository.get_canonical_candle_public_ids.side_effect = RuntimeError("conflicting")
    await _resolve_test_identity(publisher)
    await _resolve_other_identity(publisher)
    assert repository.get_canonical_candle_public_ids.await_count == 1
    assert repository.get_canonical_candle_public_id.await_count == 2
    assert publisher._identity_snapshots == {}
    assert publisher._identity_counters["per_key_lookups.read_failed"] == 2
    assert publisher._identity_counters["snapshot_read_failures"] == 1
    monotonic_clock.now += 2.5
    await _resolve_test_identity(publisher, 1)
    assert repository.get_canonical_candle_public_ids.await_count == 2


@pytest.mark.asyncio
async def test_a_cancelled_read_propagates_and_installs_nothing(
    monotonic_clock: _MonotonicClock,
) -> None:
    """Cancellation is not a read failure: it propagates and leaves no state behind.

    Given: A window read that is cancelled.
    When: A key of that window is resolved.
    Then: The cancellation propagates, nothing is installed or remembered,
        no identity is reserved and the identity gate is released.
    """
    publisher, repository = _snapshot_publisher()
    repository.get_canonical_candle_public_ids.side_effect = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await _resolve_test_identity(publisher)
    assert publisher._identity_snapshots == {}
    assert publisher._identity_read_failures == {}
    assert publisher._pending_candle_identities == {}
    assert publisher._unacknowledged_live_identities == {}
    assert publisher._identity_snapshot_builds == {}
    repository.get_canonical_candle_public_id.assert_not_awaited()
    assert not publisher._candle_identity_gate.locked()


@pytest.mark.asyncio
async def test_keys_outside_the_snapshot_take_the_per_key_lookup(
    monotonic_clock: _MonotonicClock,
) -> None:
    """An instrument the read did not cover, or no known roster at all, looks itself up.

    Given: A roster that does not hold one instrument, and a publisher with no roster.
    When: Keys of those instruments are resolved.
    Then: Each takes the per-key lookup as not covered, and the empty roster
        makes no window read at all.
    """
    publisher, repository = _snapshot_publisher()
    await publisher._resolve_live_candle_public_id(
        "00000000-0000-4000-8000-0000000c0003", "1m", START, "SOL-USD"
    )
    assert publisher._identity_counters["per_key_lookups.not_covered"] == 1
    empty, empty_repository = _snapshot_publisher()
    empty._instrument_cache = {}
    await _resolve_test_identity(empty)
    empty_repository.get_canonical_candle_public_ids.assert_not_awaited()
    assert empty._identity_counters == {"per_key_lookups.not_covered": 1}
    assert repository.get_canonical_candle_public_id.await_count == 1


@pytest.mark.asyncio
async def test_the_disabled_setting_restores_the_per_key_lookup(
    monotonic_clock: _MonotonicClock,
) -> None:
    """With the setting off every unsettled key takes today's fenced per-key lookup.

    Given: Window snapshots switched off.
    When: Two keys of one window are resolved.
    Then: No window read runs and each key is looked up on its own.
    """
    publisher, repository = _snapshot_publisher()
    publisher.settings.candle_identity_window_snapshot = False
    await _resolve_test_identity(publisher)
    await _resolve_other_identity(publisher)
    repository.get_canonical_candle_public_ids.assert_not_awaited()
    assert repository.get_canonical_candle_public_id.await_count == 2
    assert publisher._identity_counters == {"per_key_lookups.disabled": 2}


@pytest.mark.asyncio
async def test_old_snapshots_and_failures_are_pruned_when_a_new_read_installs(
    monotonic_clock: _MonotonicClock,
) -> None:
    """Expired snapshots and remembered failures never accumulate.

    Given: Snapshots and read failures of different ages.
    When: New windows are read one second and three and a half seconds later.
    Then: Only snapshots and failures still within the bound remain.
    """
    publisher, _repository = _snapshot_publisher()
    publisher._identity_read_failures[("5m", START)] = monotonic_clock.now
    await _resolve_test_identity(publisher)
    monotonic_clock.now += 1.0
    await _resolve_test_identity(publisher, 2)
    assert set(publisher._identity_snapshots) == {
        ("1m", START),
        ("1m", START + timedelta(minutes=2)),
    }
    monotonic_clock.now += 2.5
    publisher._identity_read_failures[("15m", START)] = monotonic_clock.now - 0.5
    await _resolve_test_identity(publisher, 1)
    assert set(publisher._identity_snapshots) == {("1m", START + timedelta(minutes=1))}
    assert publisher._identity_read_failures == {("15m", START): monotonic_clock.now - 0.5}


@pytest.mark.asyncio
async def test_the_heartbeat_carries_the_identity_ledger_and_reserved_sample(
    monotonic_clock: _MonotonicClock,
) -> None:
    """Counters, read latency and the newest snapshot reservations reach the heartbeat.

    Given: One key reserved from a window snapshot.
    When: The venue feed health is read.
    Then: The candle identity ledger carries its counters, the read latency,
        the live snapshot, the unacknowledged key and the reserved identity.
    """
    publisher, _repository = _snapshot_publisher()
    reserved = await _resolve_test_identity(publisher)
    ledger = publisher._venue_feed_health().meta["candle_identity"]
    assert ledger == {
        "deterministic_from": None,
        "counters": {"snapshot_answers": 1, "snapshot_reads": 1},
        "last_read_ms": 0.0,
        "snapshots": 1,
        "unacknowledged_keys": 1,
        "reserved_sample": [
            {
                "instrument_public_id": INSTRUMENT_ID,
                "timeframe": "1m",
                "open_at": START.isoformat(),
                "public_id": reserved,
            }
        ],
    }


@pytest.mark.asyncio
async def test_default_historical_boundary_uses_guarded_repository_without_events() -> None:
    """The generic historical hook keeps its direct guarded persistence contract.

    Given: A full historical candidate owned by a publisher without custom coordination.
    When: The base implementation persists that candidate.
    Then: It delegates to the guarded historical repository and emits no market event.
    """
    publisher, repository = _identity_publisher()
    row = _native_identity_row(publisher)
    await MarketDataPublisherService._persist_historical_candle_rows(publisher, [row])
    repository.upsert_historical_synthesized_candles.assert_awaited_once_with([row])


@pytest.mark.asyncio
@pytest.mark.parametrize("already_stored", [False, True])
async def test_acknowledged_historical_write_retires_dropped_live_identity(
    tmp_path: Path, already_stored: bool
) -> None:
    """A real quiet commit or replay resolves an emitted row whose writer dropped it.

    Given: An emitted higher candle whose queued durable row is subsequently dropped.
    When: Guarded historical synthesis acknowledges the matching stored UUID.
    Then: Both a real insert and a no-op replay retire that exact reservation.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'quiet-historical-id.db'}")
    await repository.create_all()
    publisher = _publisher()
    publisher.repository = repository
    instrument = "00000000-0000-4000-8000-000000000501"
    publisher._ensure_instrument = AsyncMock(return_value=instrument)
    publisher._publish_message = AsyncMock()
    try:
        await publisher._publish_synthesized_candle(_candle(), ExchangeEnum.KRAKEN, "5m")
        dropped = publisher._candle_write_queue.get_nowait()
        publisher._forget_candle_write_sequence(dropped)
        publisher._candle_write_queue.task_done()
        key = (instrument, "5m", START)
        assert publisher._pending_candle_identities[key] == dropped["public_id"]
        if already_stored:
            assert await repository.upsert_historical_synthesized_candles([dropped]) == 1
        await publisher._persist_historical_candle_rows([dropped])
        assert await repository.get_canonical_candle_public_id(*key) == dropped["public_id"]
        assert key not in publisher._pending_candle_identities
        assert publisher._publish_message.await_count == 1
    finally:
        await repository.engine.dispose()


@pytest.mark.asyncio
async def test_native_replay_after_real_commit_and_lost_ack_retires_live_identity(
    tmp_path: Path,
) -> None:
    """An empty native replay still confirms the identity committed before ACK loss.

    Given: A live event and a native insert that commits before losing its acknowledgement.
    When: Native reconciliation retries and returns an empty inserted-row list.
    Then: Fenced canonical readback retires the matching live reservation.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'native-replay-id.db'}")
    await repository.create_all()
    publisher = _publisher()
    publisher.repository = repository
    instrument = "00000000-0000-4000-8000-000000000501"
    publisher._ensure_instrument = AsyncMock(return_value=instrument)
    publisher._publish_message = AsyncMock()
    publisher._native_finalizer = NativeCandleFinalizer(
        persist_intermediate=False, flush_grace_seconds=12
    )
    try:
        candle = _trusted_closed_trade_minute()
        dropped = await _enqueue_trusted_live_minute(publisher, candle, NOW)
        publisher._forget_candle_write_sequence(dropped)
        publisher._candle_write_queue.task_done()
        row = _native_identity_row(publisher)
        row.update({"instrument_public_id": instrument, "open_at": candle.interval_begin})
        key = (instrument, "1m", candle.interval_begin)
        public_id = publisher._pending_candle_identities[key]
        original = repository.insert_missing_candles

        async def committed_without_ack(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
            assert len(await original(rows)) == 1
            raise ConnectionError("acknowledgement lost after real commit")

        with (
            patch.object(repository, "insert_missing_candles", new=committed_without_ack),
            pytest.raises(ConnectionError),
        ):
            await publisher._insert_catchup_candle_rows([row])
        assert publisher._pending_candle_identities[key] == public_id

        async def replay(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
            result = await original(rows)
            assert result == []
            return result

        with patch.object(repository, "insert_missing_candles", new=replay):
            assert await publisher._insert_catchup_candle_rows([row]) == []
        assert await repository.get_canonical_candle_public_id(*key) == public_id
        assert key not in publisher._pending_candle_identities
    finally:
        await repository.engine.dispose()


@pytest.mark.asyncio
async def test_small_identity_capacity_survives_repeated_acknowledged_quiet_cycles(
    tmp_path: Path,
) -> None:
    """Durable quiet repair cycles cannot consume the finite publication budget forever.

    Given: Capacity for only one queued and one in-flight unresolved live identity.
    When: Five emitted rows are dropped and subsequently committed by quiet synthesis.
    Then: Every matching durable UUID retires and later publications remain admitted.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'quiet-id-cycles.db'}")
    await repository.create_all()
    publisher = _publisher()
    publisher.repository = repository
    publisher._candle_write_queue = asyncio.Queue(maxsize=1)
    publisher._candle_batch_max_rows = 1
    publisher._ensure_instrument = AsyncMock(return_value="00000000-0000-4000-8000-000000000501")
    publisher._publish_message = AsyncMock()
    try:
        for offset in range(5):
            candle = replace(_candle(), interval_begin=START + timedelta(minutes=5 * offset))
            await publisher._publish_synthesized_candle(candle, ExchangeEnum.KRAKEN, "5m")
            dropped = publisher._candle_write_queue.get_nowait()
            publisher._forget_candle_write_sequence(dropped)
            publisher._candle_write_queue.task_done()
            await publisher._persist_historical_candle_rows([dropped])
            assert publisher._pending_candle_identities == {}
        assert publisher._publish_message.await_count == 5
    finally:
        await repository.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["native", "historical"])
@pytest.mark.parametrize(
    "outcome", ["absent", "different", "error", "ambiguous", "cancelled", "replacement"]
)
async def test_acknowledged_quiet_write_keeps_unproven_or_replaced_reservation(
    kind: str, outcome: str
) -> None:
    """An acknowledged operation cannot retire an unresolved or newly replaced UUID.

    Given: One affected live reservation and a successful quiet write or replay.
    When: Canonical readback is absent, different, failed, cancelled or superseded.
    Then: The exact unresolved current reservation remains and the local gate releases.
    """
    publisher, repository = _identity_publisher()
    row = _native_identity_row(publisher)
    if kind == "historical":
        row.update({"timeframe": "5m", "source": "synthesized"})
    key = (row["instrument_public_id"], row["timeframe"], row["open_at"])
    public_id = await publisher._resolve_live_candle_public_id(*key, "BTC-USD")
    repository.get_canonical_candle_public_id.reset_mock()

    async def canonical(*args: object) -> str | None:
        if outcome == "error":
            raise ConnectionError("canonical outcome unavailable")
        if outcome == "ambiguous":
            raise RuntimeError("conflicting canonical identities")
        if outcome == "cancelled":
            raise asyncio.CancelledError
        if outcome == "replacement":
            publisher._pending_candle_identities[key] = "replacement-identity"
            return public_id
        return "different-canonical-identity" if outcome == "different" else None

    repository.get_canonical_candle_public_id.side_effect = canonical
    operation = (
        publisher._insert_catchup_candle_rows
        if kind == "native"
        else publisher._persist_historical_candle_rows
    )
    if outcome in {"error", "ambiguous", "cancelled"}:
        error = {
            "error": ConnectionError,
            "ambiguous": RuntimeError,
            "cancelled": asyncio.CancelledError,
        }[outcome]
        with pytest.raises(error):
            await operation([row])
    else:
        await operation([row])
    assert publisher._pending_candle_identities[key] == (
        "replacement-identity" if outcome == "replacement" else public_id
    )
    repository.get_canonical_candle_public_id.assert_awaited_once_with(*key)
    assert not publisher._candle_identity_gate.locked()


@pytest.mark.asyncio
async def test_quiet_retirement_deduplicates_only_affected_pending_keys_and_rechecks_them() -> None:
    """Only affected reservations are read, once, and a concurrently acknowledged key is skipped.

    Given: Two affected pending keys, repeated candidates and one unaffected reservation.
    When: The first canonical lookup independently resolves both affected reservations.
    Then: The second key is rechecked and no unrelated identity or duplicate is queried.
    """
    publisher, repository = _identity_publisher()
    for offset in range(3):
        await _resolve_test_identity(publisher, offset)
    first = _native_identity_row(publisher)
    second = dict(first)
    second["open_at"] = START + timedelta(minutes=1)
    rows = [first, first, cast(CandleUpsertRow, second)]

    async def canonical(*args: object) -> str:
        key = cast(tuple[str, str, datetime], args)
        expected = publisher._pending_candle_identities[key]
        affected = {
            (INSTRUMENT_ID, "1m", START),
            (INSTRUMENT_ID, "1m", START + timedelta(minutes=1)),
        }
        for other in affected - {key}:
            publisher._pending_candle_identities.pop(other)
        return expected

    repository.get_canonical_candle_public_id.reset_mock()
    repository.get_canonical_candle_public_id.side_effect = canonical
    async with publisher._candle_identity_gate:
        await publisher._retire_acknowledged_candle_identities(rows)
    assert repository.get_canonical_candle_public_id.await_count == 1
    assert set(publisher._pending_candle_identities) == {
        (INSTRUMENT_ID, "1m", START + timedelta(minutes=2))
    }


@pytest.mark.asyncio
async def test_sweep_visits_every_symbol_and_recovers_one_failure_after_the_roster() -> None:
    """A restart sweep reaches the whole roster, not a fair slice of it.

    Given: Four permitted symbols, one of whose acquisitions fails once.
    When: One sweep runs.
    Then: Every symbol is requested over the longest history window, the failed
        one is requested again after the others and committed last, and spacing
        follows the initial regular pass and each attempt.
    """
    fixture = _Fixture()
    fixture.symbols = ["TRX-USD", "ADA-USD", "DOT-USD", "LTC-USD"]
    failures = [RuntimeError("temporary venue failure")]

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        if symbol == "DOT-USD" and failures:
            raise failures.pop()
        return [_candle(symbol)]

    fixture.client.get_closed_1m_candles.side_effect = acquire

    async def insert(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        return rows

    fixture.repository.insert_missing_candles.side_effect = insert
    worker = fixture.worker(CatchupPolicy(symbols_per_pass=2, sweep_spacing_seconds=0.001))
    with (
        patch("asyncio.sleep", new=AsyncMock()) as sleep,
        patch.object(worker, "run_pass", new=AsyncMock()),
    ):
        await worker.run_sweep()
    requested = [call.args[0] for call in fixture.client.get_closed_1m_candles.await_args_list]
    assert requested == ["ADA-USD", "DOT-USD", "LTC-USD", "TRX-USD", "DOT-USD"]
    end = NOW.replace(second=0)
    assert {call.args[1:] for call in fixture.client.get_closed_1m_candles.await_args_list} == {
        (end - timedelta(minutes=719), end)
    }
    assert [call.args[0] for call in fixture.committed.await_args_list] == [
        "ADA-USD",
        "LTC-USD",
        "TRX-USD",
        "DOT-USD",
    ]
    assert [call.args[0] for call in sleep.await_args_list if call.args[0]] == [0.001] * 6


@pytest.mark.asyncio
async def test_sweep_stops_when_the_publisher_stops() -> None:
    """Shutdown after the initial regular pass prevents any sweep acquisition.

    Given: Two permitted symbols and a publisher that stops during the first pause.
    When: One sweep runs.
    Then: No alphabetical request follows shutdown.
    """
    fixture = _Fixture()
    fixture.symbols = ["BTC-USD", "ETH-USD"]

    async def stop(_: float) -> None:
        fixture.running = False

    worker = fixture.worker(CatchupPolicy(sweep_spacing_seconds=0.001))
    with (
        patch("asyncio.sleep", new=AsyncMock(side_effect=stop)),
        patch.object(worker, "run_pass", new=AsyncMock()),
    ):
        await worker.run_sweep()
    fixture.client.get_closed_1m_candles.assert_not_awaited()


class _SweepClock:
    """Advance the scheduling and business clocks only at paced yields."""

    def __init__(self) -> None:
        """Start at the frozen business time with zero elapsed seconds."""
        self.elapsed = 0.0

    def monotonic(self) -> float:
        """Return elapsed seconds for the sweep's regular pass deadline."""
        return self.elapsed

    def now(self) -> datetime:
        """Return the business instant used for the attempt's closed-minute horizon."""
        return NOW + timedelta(seconds=self.elapsed)

    def fast_now(self) -> datetime:
        """Close a business minute at every default paced step."""
        return NOW + timedelta(seconds=self.elapsed * 20)

    async def pause(self, seconds: float) -> None:
        """Advance time without sleeping."""
        self.elapsed += seconds


@pytest.mark.asyncio
async def test_long_sweeps_request_the_lost_minutes_for_their_last_symbol() -> None:
    """A sweep longer than the ordinary look-back keeps the lost minutes in reach.

    Given: 130 symbols and a pace of one closed minute per symbol, so that every
        sweep takes more than two hours.
    When: The sweep after a start runs, a reconnect arrives half way and the
        follow-up sweep runs.
    Then: The first sweep requests a minute lost before the start and the second
        one the interrupted minute, for every symbol up to the last.
    """
    fixture = _Fixture()
    fixture.symbols = [f"ALT{i:03}-USD" for i in range(130)]
    worker = fixture.worker()
    clock = _SweepClock()
    worker._callbacks = replace(worker._callbacks, clock=clock.fast_now)
    lost = [NOW.replace(second=0) - timedelta(minutes=10)]
    windows: list[tuple[datetime, datetime]] = []

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        windows.append((start, end))
        if len(windows) == 65:
            lost.append(end)
            worker.request()
        return []

    fixture.client.get_closed_1m_candles.side_effect = acquire
    with (
        patch.object(worker, "run_pass", new=AsyncMock()),
        patch("asyncio.sleep", side_effect=clock.pause),
        patch("snapper.messaging.publishers.kraken_candle_catchup.monotonic", clock.monotonic),
    ):
        await worker.run_sweep()
        await worker.run_sweep()
    visited = [call.args[0] for call in fixture.client.get_closed_1m_candles.await_args_list]
    assert visited == fixture.symbols * 2
    for minute, sweep in zip(lost, (windows[:130], windows[130:]), strict=True):
        assert all(start <= minute < end for start, end in sweep)
        assert sweep[-1][1] - minute > timedelta(minutes=worker._policy.history_minutes)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "retried"),
    [
        (CatchupDeferredError, True),
        (TimeoutError, True),
        (ConnectionError, True),
        (ValueError, False),
    ],
)
async def test_sweep_visits_a_failing_symbol_twice_at_most(
    failure: type[Exception], retried: bool
) -> None:
    """A passing failure earns one more visit after the roster, a refusal earns none.

    Given: A strategy symbol and an ordinary symbol whose every attempt fails.
    When: One sweep runs.
    Then: Both are visited again only after the other symbols had their turn,
        once each and only for a passing failure, at the usual pace.
    """
    fixture = _Fixture()
    fixture.symbols = ["A", "B", "C", "Z"]
    worker = fixture.worker()
    clock = _SweepClock()
    worker._callbacks = replace(
        worker._callbacks, strategy_priority=lambda _symbols, _configured: ["Z"]
    )
    visited: list[str] = []

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        visited.append(symbol)
        if symbol in ("A", "Z"):
            raise failure("attempt failed")
        return []

    fixture.client.get_closed_1m_candles.side_effect = acquire
    with (
        patch.object(worker, "run_pass", new=AsyncMock()),
        patch("asyncio.sleep", side_effect=clock.pause),
        patch("snapper.messaging.publishers.kraken_candle_catchup.monotonic", clock.monotonic),
    ):
        await worker.run_sweep()
    assert visited == ["Z", "A", "B", "C", *(["Z", "A"] if retried else [])]
    assert clock.elapsed == (len(visited) + 1) * 3


@pytest.mark.asyncio
async def test_strategy_replay_takes_over_the_retry_of_a_failed_symbol() -> None:
    """A reconnect replay already visits a failed strategy symbol again.

    Given: A strategy symbol whose first attempt fails during the roster.
    When: A reconnect replays it before its retry after the roster is due.
    Then: The replay is its second visit and the sweep ends without a third one.
    """
    fixture = _Fixture()
    fixture.symbols = ["A", "B", "Z"]
    worker = fixture.worker()
    clock = _SweepClock()
    worker._callbacks = replace(
        worker._callbacks,
        strategy_priority=lambda _symbols, _configured: ["Z"],
        clock=clock.fast_now,
    )
    visited: list[str] = []

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        visited.append(symbol)
        if visited == ["Z"]:
            raise ConnectionError("attempt failed")
        if visited == ["Z", "A"]:
            worker.request()
        return []

    fixture.client.get_closed_1m_candles.side_effect = acquire
    with (
        patch.object(worker, "run_pass", new=AsyncMock()),
        patch("asyncio.sleep", side_effect=clock.pause),
        patch("snapper.messaging.publishers.kraken_candle_catchup.monotonic", clock.monotonic),
    ):
        await worker.run_sweep()
    assert visited == ["Z", "A", "Z", "B"]


@pytest.mark.asyncio
async def test_break_refetches_ten_strategy_symbols_and_runs_a_followup_sweep() -> None:
    """A reconnect refetches strategy history without rewinding the active roster.

    Given: The sweep has already visited all ten strategy symbols and starts ordinary work.
    When: A reconnect requests a sweep while the first ordinary request is in flight.
    Then: All strategy refetches include the interrupted minute at 21:36, and
        the next full sweep revisits the ordinary symbols too.
    """
    fixture = _Fixture()
    strategy = [f"STR{i:02}-USD" for i in range(10)]
    ordinary = [f"ALT{i:02}-USD" for i in range(3)]
    fixture.symbols = [*strategy, *ordinary]
    worker = fixture.worker()
    clock = _SweepClock()
    worker._callbacks = replace(
        worker._callbacks, strategy_priority=lambda _symbols, _configured: strategy, clock=clock.now
    )
    visited: list[str] = []
    times: list[float] = []
    ends: list[datetime] = []
    sweep_ends: list[int] = []

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        visited.append(symbol)
        times.append(clock.elapsed)
        ends.append(end)
        if len(visited) == 14:
            worker.request()
        return []

    async def pause(seconds: float) -> None:
        await clock.pause(seconds)
        if seconds == worker._policy.minimum_spacing_seconds:
            sweep_ends.append(len(visited))
            if not worker._sweep_requested:
                fixture.running = False
                worker._requested.set()

    fixture.client.get_closed_1m_candles.side_effect = acquire
    with (
        patch("asyncio.sleep", side_effect=pause),
        patch("snapper.messaging.publishers.kraken_candle_catchup.monotonic", clock.monotonic),
    ):
        await worker.run()
    replay_ends = dict(zip(visited[14 : sweep_ends[0]], ends[14 : sweep_ends[0]], strict=True))
    assert [replay_ends[symbol] for symbol in strategy] == [NOW.replace(minute=37, second=0)] * 10
    assert visited[:14] == [*strategy[:3], *strategy, ordinary[0]]
    assert visited[14:19] == [*ordinary[1:], ordinary[0], *strategy[3:5]]
    assert visited[19:29] == strategy
    assert times[19:29] == list(range(90, 120, 3))
    assert visited[29:] == [ordinary[1], *strategy[5:7], *strategy, *ordinary]


@pytest.mark.asyncio
async def test_replay_waits_for_pending_strategy_refresh_after_minute_close() -> None:
    """The roster keeps moving while the reconnect refresh delivers a new strategy pair.

    Given: A stale strategy cache and a refresh that is still in flight at minute close.
    When: The next roster request allows the refresh to complete.
    Then: The replay includes both strategy pairs and leaves the remaining roster work in order.
    """
    fixture = _Fixture()
    fixture.symbols = ["A", "B", "C", "Y", "Z"]
    worker = fixture.worker()
    clock = _SweepClock()
    strategy = ["Y"]
    release = asyncio.Event()
    visited: list[str] = []

    async def refresh() -> None:
        await release.wait()
        strategy.append("Z")

    refresh_task = asyncio.create_task(refresh())
    worker._callbacks = replace(
        worker._callbacks,
        strategy_priority=lambda _symbols, _configured: strategy,
        refresh_strategy=lambda: refresh_task,
        clock=clock.fast_now,
    )

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        visited.append(symbol)
        if symbol == "A":
            worker.request()
        if symbol == "B":
            release.set()
            await refresh_task
        return []

    fixture.client.get_closed_1m_candles.side_effect = acquire
    try:
        with (
            patch.object(worker, "run_pass", new=AsyncMock()),
            patch("asyncio.sleep", side_effect=clock.pause),
            patch("snapper.messaging.publishers.kraken_candle_catchup.monotonic", clock.monotonic),
        ):
            await worker.run_sweep()
    finally:
        release.set()
        await refresh_task
    assert visited == ["Y", "A", "B", "Y", "Z", "C"]


@pytest.mark.asyncio
@pytest.mark.parametrize("empty_roster", [False, True])
async def test_later_break_refreshes_after_empty_strategy_sweep(empty_roster: bool) -> None:
    """A replay with no eligible symbols leaves the next break free to refresh.

    Given: A break with an empty strategy cache and a roster that may also be empty.
    When: The sweep ends, a strategy starts, and a second break arrives.
    Then: The second break refreshes the cache and replays the newly learned symbol.
    """
    fixture = _Fixture()
    fixture.symbols = [] if empty_roster else ["A"]
    worker = fixture.worker()
    clock = _SweepClock()
    subscribed: list[str] = []
    cached: list[str] = []
    refresh = MagicMock(side_effect=lambda: cached.extend(subscribed))
    worker._callbacks = replace(
        worker._callbacks,
        strategy_priority=lambda _symbols, _configured: cached,
        refresh_strategy=refresh,
        clock=clock.fast_now,
    )
    fixture.client.get_closed_1m_candles.return_value = []
    with (
        patch.object(worker, "run_pass", new=AsyncMock()),
        patch("asyncio.sleep", side_effect=clock.pause),
        patch("snapper.messaging.publishers.kraken_candle_catchup.monotonic", clock.monotonic),
    ):
        worker.request()
        await worker.run_sweep()
        refresh.assert_called_once_with()
        fixture.client.get_closed_1m_candles.reset_mock()
        fixture.symbols = ["A", "Z"]
        subscribed.append("Z")
        worker.request()
        await worker.run_sweep()
    assert refresh.call_count == 2
    assert [call.args[0] for call in fixture.client.get_closed_1m_candles.await_args_list] == [
        "Z",
        "Z",
        "A",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("during_pass", [False, True])
async def test_break_while_waiting_at_end_of_roster_allows_followup_sweep(
    during_pass: bool,
) -> None:
    """A later break hands a pending replay to the follow-up sweep.

    Given: The sweep has exhausted the roster and is waiting for the interrupted minute to close.
    When: Another break interrupts the following minute during pacing or a regular pass.
    Then: The follow-up sweep advances its roster promptly and replays after the later minute closes.
    """
    fixture = _Fixture()
    fixture.symbols = ["A", "Z"]
    worker = fixture.worker(CatchupPolicy(interval_seconds=30))
    clock = _SweepClock()
    worker._callbacks = replace(
        worker._callbacks, strategy_priority=lambda _symbols, _configured: ["Z"], clock=clock.now
    )
    visited: list[tuple[str, datetime]] = []

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        visited.append((symbol, end))
        if len(visited) == 2:
            worker.request()
        return []

    async def pause(seconds: float) -> None:
        await clock.pause(seconds)
        if not during_pass and clock.elapsed == 30:
            worker.request()

    async def run_pass() -> None:
        if during_pass and clock.elapsed == 30:
            worker.request()

    fixture.client.get_closed_1m_candles.side_effect = acquire
    with (
        patch.object(worker, "run_pass", side_effect=run_pass),
        patch("asyncio.sleep", side_effect=pause),
        patch("snapper.messaging.publishers.kraken_candle_catchup.monotonic", clock.monotonic),
    ):
        await worker.run_sweep()
        assert clock.elapsed == (33 if during_pass else 30)
        assert [symbol for symbol, _ in visited] == ["Z", "A"]
        await worker.run_sweep()
    assert [symbol for symbol, _ in visited] == ["Z", "A", "Z", "A", "Z"]
    assert visited[-1][1] == NOW.replace(minute=37, second=0)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "retried"),
    [(CatchupDeferredError, True), (ConnectionError, True), (ValueError, False)],
)
async def test_strategy_replay_bounds_retries_with_default_priority_symbols(
    failure: type[Exception], retried: bool
) -> None:
    """A strategy replay gives transient failures at most one extra paced attempt.

    Given: The default priority symbols include a strategy input, alongside another strategy input.
    When: A break interrupts the roster and the configured strategy input fails on each replay.
    Then: Both strategy inputs are attempted, a retryable failure gets one extra
        attempt, and the sweep visits the other configured symbols in roster order.
    """
    fixture = _Fixture()
    worker = fixture.worker()
    configured = worker._policy.priority_symbols
    first, second = configured[0], "ZZZ-USD"
    fixture.symbols = [*configured, "A", "B", second]
    clock = _SweepClock()
    worker._callbacks = replace(
        worker._callbacks,
        strategy_priority=lambda _symbols, _configured: [first, second],
        clock=clock.fast_now,
    )
    visited: list[str] = []

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        visited.append(symbol)
        if symbol == "A":
            worker.request()
        if symbol == first and len(visited) > 3:
            raise failure("replay attempt failed")
        return []

    fixture.client.get_closed_1m_candles.side_effect = acquire
    with (
        patch.object(worker, "run_pass", new=AsyncMock()),
        patch("asyncio.sleep", side_effect=clock.pause),
        patch("snapper.messaging.publishers.kraken_candle_catchup.monotonic", clock.monotonic),
    ):
        await worker.run_sweep()
    retries = [first] if retried else []
    assert visited == [first, second, "A", first, second, *retries, "B", *sorted(configured[1:])]
    assert clock.elapsed == (len(visited) + 1) * 3


@pytest.mark.asyncio
@pytest.mark.parametrize("shutdown", [False, True])
async def test_repeated_sweep_breaks_coalesce_without_stalling_the_roster(shutdown: bool) -> None:
    """Reconnects during a replay leave the replay's position intact.

    Given: Two strategy symbols and an ordinary roster with a break at its first symbol.
    When: More breaks arrive during each strategy refetch, and the worker may stop there.
    Then: The replay finishes in order and the roster advances between batches while active.
    """
    fixture = _Fixture()
    strategy = ["Y", "Z"]
    fixture.symbols = ["A", "B", "C", "D", *strategy]
    worker = fixture.worker()
    clock = _SweepClock()
    worker._callbacks = replace(
        worker._callbacks,
        strategy_priority=lambda _symbols, _configured: strategy,
        clock=clock.fast_now,
    )
    visited: list[str] = []

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        visited.append(symbol)
        if len(visited) > 2:
            worker.request()
            worker.request()
        if shutdown and len(visited) == 4:
            fixture.running = False
        return []

    fixture.client.get_closed_1m_candles.side_effect = acquire
    with (
        patch.object(worker, "run_pass", new=AsyncMock()),
        patch("asyncio.sleep", side_effect=clock.pause),
        patch("snapper.messaging.publishers.kraken_candle_catchup.monotonic", clock.monotonic),
    ):
        await worker.run_sweep()
    expected = ["Y", "Z", "A", "Y", "Z", "B", "Y", "Z", "C", "Y", "Z", "D", "Y", "Z"]
    assert visited == (expected[:4] if shutdown else expected)
    assert clock.elapsed == (len(visited) + 1) * 3


@pytest.mark.asyncio
@pytest.mark.parametrize(("reconnect", "learned"), [(False, True), (True, True), (True, False)])
async def test_sweep_promotes_strategy_symbols_learned_mid_sweep(
    reconnect: bool, learned: bool
) -> None:
    """A sweep uses new cache results as soon as they become available.

    Given: An unresolved strategy lookup during a sweep, with or without a reconnect.
    When: The cache may learn one visited and one unvisited strategy symbol.
    Then: The unvisited symbol moves up and a reconnect also refetches the visited one.
    """
    fixture = _Fixture()
    fixture.symbols = ["A", "B", "C", "Z"]
    worker = fixture.worker()
    clock = _SweepClock()
    strategy: list[str] = []
    worker._callbacks = replace(
        worker._callbacks,
        strategy_priority=lambda _symbols, _configured: strategy,
        clock=clock.fast_now,
    )

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        if symbol == "A" and reconnect and not strategy:
            worker.request()
        if symbol == "B" and learned:
            strategy.extend(("A", "Z"))
        return []

    fixture.client.get_closed_1m_candles.side_effect = acquire
    with (
        patch.object(worker, "run_pass", new=AsyncMock()),
        patch("asyncio.sleep", side_effect=clock.pause),
        patch("snapper.messaging.publishers.kraken_candle_catchup.monotonic", clock.monotonic),
    ):
        await worker.run_sweep()
    calls = fixture.client.get_closed_1m_candles.await_args_list
    if not learned:
        assert [call.args[0] for call in calls] == fixture.symbols
        return
    expected = ["A", "B", "A", "Z", "C"] if reconnect else ["A", "B", "Z", "C"]
    assert [call.args[0] for call in calls] == expected
    assert calls[-2].args[2] - calls[-2].args[1] == timedelta(minutes=719)


@pytest.mark.asyncio
@pytest.mark.parametrize("evidence", ["trades", "no_trades", "unavailable"])
async def test_publisher_catchup_corrects_zero_only_with_trades_and_replays_quietly(
    tmp_path: Path, evidence: str
) -> None:
    """Native acquisition and the identity-gated write respect the false-zero boundary.

    Given: A durable synthesized zero and native trades, no trades or unavailable history.
    When: Two actual catchup passes use the publisher reconciliation callback.
    Then: Only trade evidence creates one correction and one repair, with no live event.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'catchup-zero.db'}")
    await repository.create_all()
    publisher = _publisher()
    publisher.repository = repository
    publisher._publish_message = AsyncMock()
    fixture = _Fixture()
    instrument = "00000000-0000-4000-8000-000000000501"
    fixture.resolve.return_value = instrument
    worker = KrakenCandleCatchup(
        repository,
        fixture.client,
        CatchupCallbacks(
            lambda: fixture.symbols,
            fixture.resolve,
            fixture.committed,
            lambda: True,
            publisher._tracker,
            lambda: NOW,
            publisher._insert_catchup_candle_rows,
            publisher._correct_catchup_candle_rows,
        ),
    )
    zero = worker._row(_candle(), instrument, NOW - timedelta(hours=1))
    zero.update(
        {
            "source": "synthesized",
            "high": 10.0,
            "low": 10.0,
            "close": 10.0,
            "volume": 0.0,
            "vwap": 10.0,
            "trades": 0,
        }
    )
    if evidence == "unavailable":
        fixture.client.get_closed_1m_candles.side_effect = ConnectionError("unavailable")
    elif evidence == "no_trades":
        fixture.client.get_closed_1m_candles.return_value = [replace(_candle(), trades=0)]
    try:
        await repository.upsert_candles([zero])
        await worker.run_pass()
        await worker.run_pass()
        async with repository.session() as session:
            versions = (
                (await session.execute(select(Candle).order_by(Candle.timestamp))).scalars().all()
            )
        assert versions[0].trades == 0 and versions[0].source == "synthesized"
        assert len(versions) == (2 if evidence == "trades" else 1)
        if evidence == "trades":
            assert versions[0].known_to == versions[1].timestamp == NOW
            assert versions[1].public_id == versions[0].public_id
            assert versions[1].trades == 7 and versions[1].source == "native"
        else:
            async with repository.session() as session:
                current = await session.scalar(
                    select(Candle.id).where(where_current_revision(Candle.known_to))
                )
            assert current == versions[0].id
        assert fixture.committed.await_count == (1 if evidence == "trades" else 0)
        publisher._publish_message.assert_not_awaited()
        assert publisher._candle_write_queue.empty()
    finally:
        await repository.engine.dispose()


@pytest.mark.asyncio
async def test_committed_correction_still_repairs_when_the_following_insert_fails() -> None:
    """An acknowledged correction schedules repairs even if the chunk's insert step fails.

    Given: A chunk whose false zeros are corrected and whose insertion then defers.
    When: The symbol is reconciled.
    Then: The deferral propagates, and the committed correction still schedules repairs.
    """
    fixture = _Fixture()
    zero = fixture.worker()._row(_candle(), INSTRUMENT_ID, NOW)
    fixture.repository.correct_false_zero_candles.side_effect = [[zero], [zero]]
    fixture.repository.insert_missing_candles.side_effect = CatchupDeferredError(
        "live writer outstanding=1"
    )
    with pytest.raises(CatchupDeferredError):
        await fixture.worker()._reconcile_symbol("BTC-USD", START, NOW)
    fixture.committed.assert_awaited_once_with("BTC-USD", START, NOW, frozenset({START}))


@pytest.mark.asyncio
async def test_default_reconciliation_corrects_before_inserting_and_repairs_a_correction() -> None:
    """Without a publisher callback the worker still corrects first, then inserts.

    Given: A repository that inserts nothing and corrects every row of the chunk.
    When: One symbol is reconciled through the worker's own repository boundary.
    Then: Correction precedes insertion and the correction alone schedules repairs.
    """
    fixture = _Fixture()
    order: list[str] = []

    async def insert(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        order.append("insert")
        return []

    async def correct(
        rows: list[CandleUpsertRow], *, dry_run: bool = False
    ) -> list[CandleUpsertRow]:
        if not dry_run:
            order.append("correct")
        return list(rows)

    fixture.repository.insert_missing_candles.side_effect = insert
    fixture.repository.correct_false_zero_candles.side_effect = correct
    await fixture.worker()._reconcile_symbol("BTC-USD", START, NOW)
    assert order == ["correct", "insert"]
    fixture.committed.assert_awaited_once_with("BTC-USD", START, NOW, frozenset({START}))


@pytest.mark.asyncio
async def test_startup_priority_failure_retries_during_a_paced_large_sweep() -> None:
    """A failed valuation pair is retried before the long alphabetical sweep completes.

    Given: A large roster and the first EUR-USD acquisition failing.
    When: The startup sweep runs with its paced regular passes.
    Then: EUR-USD runs first and is retried by a regular pass during the sweep.
    """
    fixture = _Fixture()
    fixture.symbols = [f"ALT{i:03}-USD" for i in range(45)] + ["EUR-USD", "BTC-USD", "ETH-USD"]
    elapsed = 0.0
    observations: list[tuple[str, float]] = []
    pauses: list[float] = []
    euro_attempts = 0

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        nonlocal euro_attempts
        observations.append((symbol, elapsed))
        if symbol == "EUR-USD":
            euro_attempts += 1
            if euro_attempts == 1:
                raise TimeoutError("native history temporarily unavailable")
        return []

    async def pause(seconds: float) -> None:
        nonlocal elapsed
        pauses.append(seconds)
        elapsed += seconds
        if fixture.client.get_closed_1m_candles.await_count >= len(fixture.symbols) + 9:
            fixture.running = False

    fixture.client.get_closed_1m_candles.side_effect = acquire
    worker = fixture.worker()
    with (
        patch("asyncio.sleep", new=AsyncMock(side_effect=pause)),
        patch(
            "snapper.messaging.publishers.kraken_candle_catchup.monotonic",
            side_effect=lambda: elapsed,
        ),
    ):
        await worker.run_sweep()
    visited = [symbol for symbol, _ in observations]
    assert visited[:3] == ["EUR-USD", "BTC-USD", "ETH-USD"]
    retry = next(i for i in range(1, len(visited)) if visited[i] == "EUR-USD")
    assert retry < visited.index("ALT044-USD")
    assert 60 <= observations[retry][1] <= 63
    assert set(pauses) == {worker._policy.sweep_spacing_seconds}
    assert len(visited) <= len(fixture.symbols) + 3 * (1 + int(elapsed // 60))


@pytest.mark.asyncio
async def test_sweep_survives_a_failed_pass_and_stops_during_an_interleaved_pass() -> None:
    """A whole-pass failure cannot cancel the sweep or allow work after shutdown.

    Given: One pass timeout and a later pass that stops the publisher.
    When: A sweep reaches its next regular pass boundary.
    Then: Alphabetical acquisition resumes after the failure and ends after shutdown.
    """
    fixture = _Fixture()
    fixture.symbols = ["A", "B", "C"]
    worker = fixture.worker()
    calls = 0

    async def bounded_pass() -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TimeoutError("whole pass deadline")
        fixture.running = False

    with (
        patch.object(worker, "run_pass", new=AsyncMock(side_effect=bounded_pass)),
        patch("asyncio.sleep", new=AsyncMock()),
        patch(
            "snapper.messaging.publishers.kraken_candle_catchup.monotonic",
            side_effect=[0.0, 1.0, 61.0, 61.0],
        ),
    ):
        await worker.run_sweep()
    assert calls == 2
    assert [call.args[0] for call in fixture.client.get_closed_1m_candles.await_args_list] == ["A"]


@pytest.mark.asyncio
async def test_priority_restart_recovers_a_missed_minute_older_than_the_ordinary_window() -> None:
    """Restarting does not discard a priority gap after the ordinary lookback expires.

    Given: A failed valuation-pair request followed by a restart four hours later.
    When: The new worker requests bounded native history.
    Then: The old minute is recovered while ordinary pairs keep a two-hour bound.
    """
    fixture = _Fixture()
    fixture.symbols = ["EUR-USD", "ALT-USD"]
    fixture.client.get_closed_1m_candles.side_effect = ConnectionError("unavailable")
    await fixture.worker().run_pass()
    recovered: list[CandleUpsertRow] = []
    restarted_at = NOW + timedelta(hours=4)
    missed = _candle("EUR-USD")

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        if symbol == "EUR-USD" and start <= missed.interval_begin < end:
            return [missed]
        return []

    async def commit(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        recovered.extend(rows)
        return rows

    fixture.client.get_closed_1m_candles.reset_mock()
    fixture.client.get_closed_1m_candles.side_effect = acquire
    fixture.repository.insert_missing_candles.side_effect = commit
    restarted = fixture.worker()
    restarted._callbacks = replace(restarted._callbacks, clock=lambda: restarted_at)
    await restarted.run_pass()
    assert [row["open_at"] for row in recovered] == [missed.interval_begin]
    assert recovered[0]["timestamp"] == restarted_at
    requested = fixture.client.get_closed_1m_candles.await_args_list
    assert {
        call.args[0]: (call.args[2] - call.args[1]).total_seconds() / 60 for call in requested
    } == {
        "EUR-USD": 719,
        "ALT-USD": 120,
    }


@pytest.mark.asyncio
async def test_supervisor_sweeps_at_start_and_after_each_feed_break() -> None:
    """Startup and every reconnect run a full sweep; other wakeups run fair passes.

    Given: A supervisor whose second unit of work receives a reconnect request.
    When: It runs four units of work.
    Then: The order is sweep, pass, sweep, pass.
    """
    fixture = _Fixture()
    worker = fixture.worker(
        CatchupPolicy(
            interval_seconds=0.003, minimum_spacing_seconds=0.001, sweep_spacing_seconds=0.001
        )
    )
    order: list[str] = []

    async def record(kind: str) -> None:
        order.append(kind)
        if len(order) == 2:
            worker.request()
        if len(order) == 4:
            fixture.running = False

    async def sweep() -> None:
        await record("sweep")

    async def fair_pass() -> None:
        await record("pass")

    with (
        patch.object(worker, "run_sweep", side_effect=sweep),
        patch.object(worker, "run_pass", side_effect=fair_pass),
    ):
        await worker.run()
    assert order == ["sweep", "pass", "sweep", "pass"]


def test_default_sweep_fits_the_history_window_for_the_spot_roster() -> None:
    """A full default sweep still reaches every restart gap inside the window.

    Given: The default policy and the 1,853-symbol Kraken spot roster.
    When: The paced sweep duration is compared with the history window.
    Then: It leaves at least fifteen minutes for feed startup and the gap itself.
    """
    policy = CatchupPolicy()
    sweep_minutes = 1853 * (policy.sweep_spacing_seconds + 0.1) / 60
    assert sweep_minutes + 15 <= policy.history_minutes


@pytest.mark.asyncio
async def test_native_worker_chunks_commits_and_repairs_after_a_later_failure() -> None:
    """An acknowledged first chunk still schedules grid-verified repair after a later failure.

    Given: A response with 201 minutes and a second-transaction failure.
    When: The worker acknowledges its first chunk.
    Then: Each transaction stays bounded and committed inputs still trigger repair.
    """
    fixture = _Fixture()
    candles = [
        replace(_candle(), interval_begin=START - timedelta(minutes=offset))
        for offset in range(201)
    ]
    fixture.client.get_closed_1m_candles.return_value = candles
    calls: list[int] = []

    async def insert(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        """Acknowledge the first independent transaction and fail the second."""
        calls.append(len(rows))
        if len(calls) == 2:
            raise ConnectionError("second transaction unavailable")
        return rows

    fixture.repository.insert_missing_candles.side_effect = insert
    worker = fixture.worker()
    with pytest.raises(ConnectionError, match="second transaction"):
        await worker._reconcile_symbol("BTC-USD", START, NOW)

    assert calls == [100, 100]
    assert len(fixture.repository.filter_missing_candles.await_args.args[0]) == 201
    fixture.committed.assert_awaited_once_with(
        "BTC-USD",
        START,
        NOW,
        frozenset(candle.interval_begin for candle in candles[:100]),
    )


@pytest.mark.asyncio
async def test_native_worker_validates_full_response_before_first_chunk() -> None:
    """A malformed suffix prevents every partial write rather than failing after one commit.

    Given: Whole-response validation refuses a malformed input.
    When: Reconciliation attempts to process that response.
    Then: No insertion or repair acknowledgement occurs.
    """
    fixture = _Fixture()
    fixture.repository.filter_missing_candles.side_effect = ValueError("invalid response suffix")
    with pytest.raises(ValueError, match="invalid response suffix"):
        await fixture.worker()._reconcile_symbol("BTC-USD", START, NOW)
    fixture.repository.insert_missing_candles.assert_not_awaited()
    fixture.committed.assert_not_awaited()


async def _reconcile_identity_minute(publisher: KrakenMarketDataPublisher) -> None:
    """Run the worker preflight and the publisher's gated writes for one minute."""
    fixture = _Fixture()
    worker = KrakenCandleCatchup(
        publisher._require_repository(),
        fixture.client,
        replace(
            fixture.worker()._callbacks,
            insert_missing=publisher._insert_catchup_candle_rows,
            correct_zero=publisher._correct_catchup_candle_rows,
            pending_identity=publisher._catchup_pending_identity,
        ),
    )
    await worker._reconcile_symbol("BTC-USD", START, NOW)


@pytest.mark.asyncio
async def test_present_native_replay_avoids_local_identity_gate() -> None:
    """A fully present replay with no reservation completes while live identity owns its gate.

    Given: All native keys already exist and the local identity gate is held.
    When: Read-only preflight confirms their presence.
    Then: Replay completes without waiting for that gate or entering writer participation.
    """
    publisher, repository = _identity_publisher()
    repository.filter_missing_candles.return_value = []
    repository.filter_missing_candles.side_effect = None
    async with publisher._candle_identity_gate:
        async with asyncio.timeout(1):
            await _reconcile_identity_minute(publisher)
    repository.insert_missing_candles.assert_not_awaited()
    repository.get_canonical_candle_public_id.assert_not_awaited()


@pytest.mark.asyncio
async def test_native_preflight_runs_outside_identity_gate() -> None:
    """Presence reads do not hold the gate needed to choose and acknowledge live identities.

    Given: Missing candidates require a presence read before native insertion.
    When: The repository preflight is awaited.
    Then: The local identity gate remains available to live publication.
    """
    publisher, repository = _identity_publisher()

    async def preflight(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        """Inspect the actual gate while the awaited repository boundary runs."""
        assert not publisher._candle_identity_gate.locked()
        return rows

    repository.filter_missing_candles.side_effect = preflight
    await _reconcile_identity_minute(publisher)
    repository.filter_missing_candles.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("backlog", ["queued", "inflight", "errors", "backoff"])
async def test_native_catchup_explicitly_defers_until_live_writer_recovers(backlog: str) -> None:
    """Queued and retained in-flight live writes take priority without reporting false success.

    Given: A queued, in-flight or recovering live writer.
    When: Native reconciliation requests admission before and after recovery.
    Then: The first attempt explicitly defers and the healthy retry enters insertion.
    """
    publisher, repository = _identity_publisher()
    row = _native_identity_row(publisher)
    if backlog == "queued":
        publisher._candle_write_queue.put_nowait(row)
    elif backlog == "inflight":
        publisher._assign_candle_write_sequence(row)
    elif backlog == "errors":
        publisher._flush_errors["candle"] = 1
    else:
        publisher._candle_writer_backoff_s = 2.0
    with pytest.raises(CatchupDeferredError, match="live writer"):
        await publisher._insert_catchup_candle_rows([row])
    repository.insert_missing_candles.assert_not_awaited()
    assert not publisher._candle_identity_gate.locked()
    if backlog == "queued":
        publisher._candle_write_queue.get_nowait()
        publisher._candle_write_queue.task_done()
    elif backlog == "inflight":
        publisher._forget_candle_write_sequence(row)
    publisher._flush_errors["candle"] = 0
    publisher._candle_writer_backoff_s = 1.0
    await publisher._insert_catchup_candle_rows([row])
    repository.insert_missing_candles.assert_awaited_once()


@pytest.mark.asyncio
async def test_nothing_to_correct_skips_the_identity_gate_and_the_write() -> None:
    """A chunk without a correctable zero never waits for the local gate.

    Given: A preflight that finds no correctable zero while live identity holds the gate.
    When: The publisher correction step runs.
    Then: It returns at once, without a write call.
    """
    publisher, repository = _identity_publisher()
    repository.filter_missing_candles = AsyncMock(return_value=[])
    async with publisher._candle_identity_gate, asyncio.timeout(1):
        await _reconcile_identity_minute(publisher)
    repository.correct_false_zero_candles.assert_awaited_once()
    assert repository.correct_false_zero_candles.await_args.kwargs == {"dry_run": True}


@pytest.mark.asyncio
async def test_correction_takes_the_gate_and_releases_the_corrected_identity() -> None:
    """A correction keeps the zero's ID and settles a reservation that carried it.

    Given: A correctable zero whose public ID is still a pending live reservation.
    When: The publisher correction step runs.
    Then: The repository corrects under the gate and the reservation is released, so
        the insert step after it has no stored identity to look up.
    """
    publisher, repository = _identity_publisher()
    row = _native_identity_row(publisher)
    key = (row["instrument_public_id"], row["timeframe"], row["open_at"])
    publisher._pending_candle_identities[key] = "zero-id"
    corrected = [row | {"public_id": "zero-id"}]

    async def correct(
        rows: list[CandleUpsertRow], *, dry_run: bool = False
    ) -> list[CandleUpsertRow]:
        """Report the zero in preflight and correct it only under the gate."""
        if dry_run:
            assert not publisher._candle_identity_gate.locked()
            return list(rows)
        assert publisher._candle_identity_gate.locked()
        return corrected

    repository.correct_false_zero_candles.side_effect = correct
    repository.filter_missing_candles = AsyncMock(return_value=[])
    await _reconcile_identity_minute(publisher)
    repository.get_canonical_candle_public_id.assert_not_awaited()
    assert repository.correct_false_zero_candles.await_count == 2
    assert key not in publisher._pending_candle_identities
    assert not publisher._candle_identity_gate.locked()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["before_gate", "inside_gate"])
async def test_correction_defers_to_live_writes_before_and_inside_the_gate(phase: str) -> None:
    """A correction yields to queued live writes, also when they appear while it waits.

    Given: A correctable zero and a live write that is queued either before the
        correction asks for the gate or while it waits for the gate.
    When: The publisher correction step runs.
    Then: It defers without a write call and leaves the gate free.
    """
    publisher, repository = _identity_publisher()
    row = _native_identity_row(publisher)
    preflight_done = asyncio.Event()

    def correctable(rows: list[CandleUpsertRow], dry_run: bool = False) -> list[CandleUpsertRow]:
        """Report the zero as correctable and tell the test the preflight returned."""
        preflight_done.set()
        return list(rows)

    repository.filter_missing_candles = AsyncMock(return_value=[])
    repository.correct_false_zero_candles.side_effect = correctable
    if phase == "before_gate":
        publisher._candle_write_queue.put_nowait(row)
        with pytest.raises(CatchupDeferredError, match="live writer"):
            await _reconcile_identity_minute(publisher)
    else:
        async with publisher._candle_identity_gate:
            task = asyncio.create_task(_reconcile_identity_minute(publisher))
            await preflight_done.wait()
            publisher._candle_write_queue.put_nowait(row)
        with pytest.raises(CatchupDeferredError, match="live writer"):
            await task
    assert repository.correct_false_zero_candles.await_count == 1
    assert not publisher._candle_identity_gate.locked()


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["pass", "sweep"])
async def test_native_scheduler_records_live_deferral_without_repair_success(phase: str) -> None:
    """An admission hold remains an explicit retryable deferral in either scheduling phase.

    Given: Native insertion yields to a busy live writer.
    When: A periodic pass or startup sweep visits that symbol.
    Then: No repair or successful insertion is reported and the work finishes
        after one visit of the pass or two of the sweep.
    """
    fixture = _Fixture()
    worker = fixture.worker(CatchupPolicy(sweep_spacing_seconds=0.001))
    insert = AsyncMock(side_effect=CatchupDeferredError("live writer outstanding=1"))
    worker._callbacks = replace(worker._callbacks, insert_missing=insert)
    with patch("snapper.messaging.publishers.kraken_candle_catchup.logger.info") as logged:
        if phase == "sweep":
            with patch.object(worker, "run_pass", new=AsyncMock()):
                await worker.run_sweep()
        else:
            await worker.run_pass()
    assert insert.await_count == (2 if phase == "sweep" else 1)
    fixture.committed.assert_not_awaited()
    assert "deferred" in logged.call_args.args[0]


@pytest.mark.asyncio
async def test_native_worker_acknowledges_all_bounded_chunks_once() -> None:
    """A complete response preserves every minute across independent bounded commits.

    Given: A response contains 201 valid minute observations.
    When: All independent native transactions acknowledge successfully.
    Then: Three bounded chunks preserve input order and trigger one grid-verified repair.
    """
    fixture = _Fixture()
    fixture.client.get_closed_1m_candles.return_value = [
        replace(_candle(), interval_begin=START - timedelta(minutes=offset))
        for offset in range(201)
    ]
    fixture.repository.insert_missing_candles.side_effect = lambda rows: rows
    await fixture.worker()._reconcile_symbol("BTC-USD", START, NOW)
    batches = [call.args[0] for call in fixture.repository.insert_missing_candles.await_args_list]
    assert list(map(len, batches)) == [100, 100, 1]
    minutes = [
        candle.interval_begin for candle in fixture.client.get_closed_1m_candles.return_value
    ]
    assert [row["open_at"] for batch in batches for row in batch] == minutes
    fixture.committed.assert_awaited_once_with("BTC-USD", START, NOW, frozenset(minutes))


@pytest.mark.asyncio
async def test_native_worker_commits_the_newest_chunk_first() -> None:
    """A deadline or a deferral leaves the oldest minutes, never the newest ones.

    Given: An oldest-first response of 201 minutes and a deferral on the second chunk.
    When: The worker reconciles the symbol.
    Then: The first commit holds the newest 100 minutes, newest first, and only
        those minutes reach the repair callback.
    """
    fixture = _Fixture()
    candles = [
        replace(_candle(), interval_begin=START - timedelta(minutes=offset))
        for offset in reversed(range(201))
    ]
    fixture.client.get_closed_1m_candles.return_value = candles
    batches: list[list[datetime]] = []

    async def insert(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        """Acknowledge the first chunk and defer the second."""
        batches.append([row["open_at"] for row in rows])
        if len(batches) == 2:
            raise CatchupDeferredError("live writer outstanding=1")
        return rows

    fixture.repository.insert_missing_candles.side_effect = insert
    with pytest.raises(CatchupDeferredError):
        await fixture.worker()._reconcile_symbol("BTC-USD", START, NOW)
    newest = sorted((candle.interval_begin for candle in candles), reverse=True)
    assert batches[0] == newest[:100]
    assert batches[1] == newest[100:200]
    fixture.committed.assert_awaited_once_with("BTC-USD", START, NOW, frozenset(newest[:100]))


def _lock_timeout() -> DBAPIError:
    """Build the driver error PostgreSQL raises when the candle fence lock times out."""
    return DBAPIError("LOCK TABLE public.candles", {}, SimpleNamespace(sqlstate="55P03"))


@pytest.mark.asyncio
@pytest.mark.parametrize("step", ["insert", "correct"])
async def test_fence_lock_timeout_defers_the_catchup_write(step: str) -> None:
    """A catchup write that cannot take the candle fence in time yields like a deferral.

    Given: A missing minute, or a correctable zero, whose write hits the lock timeout.
    When: The publisher runs the insert or the correction step.
    Then: The step raises a deferral chained to the database error and frees the gate.
    """
    publisher, repository = _identity_publisher()
    row = _native_identity_row(publisher)
    if step == "insert":
        repository.insert_missing_candles.side_effect = _lock_timeout()
        operation = publisher._insert_catchup_candle_rows
    else:

        async def correct(
            rows: list[CandleUpsertRow], *, dry_run: bool = False
        ) -> list[CandleUpsertRow]:
            """Report the zero in preflight and time out on the fenced write."""
            if dry_run:
                return list(rows)
            raise _lock_timeout()

        repository.correct_false_zero_candles.side_effect = correct
        operation = publisher._correct_catchup_candle_rows
    with pytest.raises(CatchupDeferredError, match="lock timeout") as deferred:
        await operation([row])
    assert isinstance(deferred.value.__cause__, DBAPIError)
    assert not publisher._candle_identity_gate.locked()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["other_sqlstate", "after_commit"])
async def test_other_database_errors_and_post_commit_lock_timeouts_stay_errors(
    failure: str,
) -> None:
    """Only a lock timeout of the write itself is a deferral.

    Given: A write failing with another SQLSTATE, or a completed insert that
        leaves a pending identity whose lookup afterwards hits the lock timeout.
    When: The publisher runs the insert step.
    Then: The original database error propagates unchanged.
    """
    publisher, repository = _identity_publisher()
    row = _native_identity_row(publisher)
    if failure == "other_sqlstate":
        repository.insert_missing_candles.side_effect = DBAPIError(
            "INSERT", {}, SimpleNamespace(sqlstate="40001")
        )
    else:
        key = (row["instrument_public_id"], row["timeframe"], row["open_at"])
        publisher._pending_candle_identities[key] = "pending-id"
        repository.insert_missing_candles.return_value = []
        repository.get_canonical_candle_public_id.side_effect = _lock_timeout()
    with pytest.raises(DBAPIError):
        await publisher._insert_catchup_candle_rows([row])
    assert not publisher._candle_identity_gate.locked()


@pytest.mark.asyncio
async def test_keys_at_or_after_the_cutover_are_answered_without_any_read() -> None:
    """From the cutover on, a key's deterministic id is computed, not looked up.

    Given: A cutover at the test opening, a repository that fails on any call, and the
        identity gate held by another task.
    When: A persisted key and a key outside the persistence policy at the cutover are
        resolved.
    Then: Both get their deterministic ids at once without the gate, only the persisted
        key counts as a deterministic answer, and no reservation, unacknowledged key,
        snapshot or lookup appears.
    """
    publisher, repository = _identity_publisher()
    publisher.settings.candle_identity_deterministic_from = START
    repository.get_canonical_candle_public_id = AsyncMock(side_effect=AssertionError("read"))
    repository.get_canonical_candle_public_ids = AsyncMock(side_effect=AssertionError("read"))
    persisted = deterministic_candle_public_id(INSTRUMENT_ID, "1m", START)
    unpersisted = deterministic_candle_public_id(OTHER_INSTRUMENT_ID, "5m", START)

    async with publisher._candle_identity_gate:
        with patch.object(publisher, "_should_persist_row", return_value=False):
            other = await asyncio.wait_for(
                publisher._resolve_live_candle_public_id(
                    OTHER_INSTRUMENT_ID, "5m", START, "ETH-USD"
                ),
                timeout=1.0,
            )
        resolved = await asyncio.wait_for(_resolve_test_identity(publisher), timeout=1.0)

    assert (resolved, other) == (persisted, unpersisted)
    assert publisher._identity_counters == {"deterministic_answers": 1}
    assert publisher._pending_candle_identities == {}
    assert publisher._unacknowledged_live_identities == {}
    assert publisher._identity_snapshots == {}


@pytest.mark.asyncio
async def test_keys_before_the_cutover_keep_todays_resolution() -> None:
    """A key opening before the cutover is resolved exactly as before.

    Given: A cutover one minute after the test opening and no stored identity.
    When: The key at the test opening is resolved.
    Then: The per-key lookup runs, the key reserves its deterministic id, and no
        deterministic answer is counted.
    """
    publisher, repository = _identity_publisher()
    publisher.settings.candle_identity_deterministic_from = START + timedelta(minutes=1)

    resolved = await _resolve_test_identity(publisher)

    repository.get_canonical_candle_public_id.assert_awaited_once_with(INSTRUMENT_ID, "1m", START)
    assert resolved == deterministic_candle_public_id(INSTRUMENT_ID, "1m", START)
    assert publisher._pending_candle_identities == {(INSTRUMENT_ID, "1m", START): resolved}
    assert "deterministic_answers" not in publisher._identity_counters


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("timeframe", "opening"),
    [
        ("1h", START.replace(minute=0)),
        ("1m", START - timedelta(hours=3)),
    ],
    ids=["window-open-across-the-cutover", "old-frame-after-a-reconnect"],
)
async def test_keys_opening_before_the_cutover_still_take_a_lookup(
    timeframe: str, opening: datetime
) -> None:
    """A key that opened before the cutover is looked up even after the cutover.

    Given: A cutover at the test opening, a one-hour window that opened before it,
        and an old one-minute frame such as a reconnect can deliver.
    When: Each key is resolved after the cutover.
    Then: The per-key lookup answers it and no deterministic answer is counted.
    """
    publisher, repository = _identity_publisher()
    publisher.settings.candle_identity_deterministic_from = START

    await publisher._resolve_live_candle_public_id(INSTRUMENT_ID, timeframe, opening, "BTC-USD")

    repository.get_canonical_candle_public_id.assert_awaited_once_with(
        INSTRUMENT_ID, timeframe, opening
    )
    assert "deterministic_answers" not in publisher._identity_counters


@pytest.mark.asyncio
async def test_the_heartbeat_reports_the_cutover_the_resolver_used() -> None:
    """Each publisher shows the cutover its resolver actually read.

    Given: A publisher whose settings name a cutover, before and after one persisted
        resolution.
    When: The venue feed health is read each time.
    Then: The ledger reports no cutover before the resolution and the cutover in ISO
        form after it.
    """
    publisher, _repository = _identity_publisher()
    publisher.settings.candle_identity_deterministic_from = START
    before = publisher._venue_feed_health().meta["candle_identity"]

    await _resolve_test_identity(publisher)
    after = publisher._venue_feed_health().meta["candle_identity"]

    assert isinstance(before, dict)
    assert isinstance(after, dict)
    assert before["deterministic_from"] is None
    assert after["deterministic_from"] == START.isoformat()


@pytest.mark.asyncio
async def test_two_publishers_publish_the_id_that_storage_keeps_after_the_cutover(
    tmp_path: Path,
) -> None:
    """Two processes agree with storage on a post-cutover key without reading each other.

    Given: Two publishers sharing one real SQLite database, with a cutover at the test
        opening.
    When: Both resolve the same key, the first writes it through the writer's upsert,
        and the second writes a revised version of it.
    Then: Both published the key's deterministic id, and the stored active version
        carries exactly that id.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'shared.db'}")
    await repository.create_all()
    try:
        first, second = _publisher(), _publisher()
        for publisher in (first, second):
            publisher.repository = repository
            publisher.settings.candle_identity_deterministic_from = START
        published = [
            await publisher._resolve_live_candle_public_id(INSTRUMENT_ID, "1m", START, "BTC-USD")
            for publisher in (first, second)
        ]
        row: CandleUpsertRow = {
            "instrument_public_id": INSTRUMENT_ID,
            "open_at": START,
            "timestamp": START + timedelta(minutes=1, seconds=12),
            "timeframe": "1m",
            "open": 10.0,
            "high": 12.0,
            "low": 9.0,
            "close": 11.0,
            "volume": 3.0,
            "vwap": 10.75,
            "trades": 7,
            "source": "calculated",
            "complete": True,
            "session_id": "00000000-0000-4000-8000-0000000c0009",
            "sequence_id": 1,
            "public_id": published[0],
        }
        await repository.upsert_candles([row])
        revised = row | {
            "close": 11.5,
            "timestamp": START + timedelta(minutes=1, seconds=20),
            "sequence_id": 2,
            "public_id": published[1],
        }
        await repository.upsert_candles([revised])

        stored = await repository.get_canonical_candle_public_id(INSTRUMENT_ID, "1m", START)
    finally:
        await repository.engine.dispose()

    assert published == [deterministic_candle_public_id(INSTRUMENT_ID, "1m", START)] * 2
    assert stored == published[0]


HOUR = datetime(2026, 12, 8, 8, tzinfo=UTC)


def _hour_minute(index: int) -> CandleUpdate:
    """Build one distinct closed minute of the hour under test."""
    return CandleUpdate(
        "BTC-USD",
        100.0 + index,
        101.0 + index,
        99.0 + index,
        100.5 + index,
        100.0 + index,
        3,
        1.0,
        HOUR + timedelta(minutes=index),
        60,
    )


def _hour_row(index: int) -> CandleRow:
    """Build the committed row of one minute of the hour under test."""
    minute = _hour_minute(index)
    row = _row(0)
    row.update(
        {
            "open_at": minute.interval_begin,
            "open": minute.open,
            "high": minute.high,
            "low": minute.low,
            "close": minute.close,
            "vwap": minute.vwap,
            "volume": minute.volume,
            "trades": minute.trades,
            "public_id": f"hour-minute-{index}",
        }
    )
    return row


HOUR_KEY = _CandleRepairKey("BTC-USD", "1h", HOUR)
HOUR_END = HOUR + timedelta(hours=1)


def _stored_hour() -> CandleRow:
    """Build the committed hourly row, distinguishable from the repair's candidate."""
    row = _hour_row(0)
    row.update({"timeframe": "1h", "close": 159.25, "vwap": None, "public_id": "stored-hour"})
    return row


def _live_hour_publisher(
    stored: set[datetime] | None = None,
) -> tuple[KrakenMarketDataPublisher, AsyncMock]:
    """Build a live trade-built publisher with stored minutes, and its bus send."""
    publisher = _publisher()
    publisher.settings.spot_candle_source = "trade_built"
    publisher._persist_policy = None
    publisher._ensure_instrument = AsyncMock(return_value=INSTRUMENT_ID)
    publisher._candle_aggregator = CandleAggregator(["1h"], live_epoch=HOUR, forward_fill=True)
    send = AsyncMock()
    publisher.msg_publisher = MagicMock(send=send)
    publisher.running = True

    async def read(_symbol: str, timeframe: str, *_args: object, **_kw: object) -> list[CandleRow]:
        if timeframe == "1h":
            return [_stored_hour()]
        return [
            _hour_row(i)
            for i in range(60)
            if stored is None or HOUR + timedelta(minutes=i) in stored
        ]

    repository = MagicMock(spec=Repository)
    repository.commit_repaired_synthesized_candle = AsyncMock(return_value=True)
    repository.get_candles = AsyncMock(side_effect=read)
    publisher.repository = repository
    return publisher, send


def _settled() -> datetime:
    """Return an instant safely after the hour's settled close."""
    return HOUR_END + timedelta(seconds=60)


def test_only_interrupted_strategy_hours_receive_priority_until_expiry() -> None:
    """Use the publication deadline even across two breaks in adjacent hours.

    Given: A strategy and another symbol both lost their hourly candle.
    When: A second hour is interrupted while the previous one is still news.
    Then: The closed hour goes first until exactly fifteen minutes after close.
    """
    publisher, _ = _live_hour_publisher()
    publisher._strategy_symbols = _KrakenStrategySymbols(frozenset({"BTC-USD"}))

    def priority(symbol: str, now: datetime) -> datetime | None:
        return publisher._interrupted_strategy_hour(symbol, now, {HOUR, HOUR_END})

    publisher._voided_candle_windows.update({HOUR_KEY, replace(HOUR_KEY, symbol="ETH-USD")})
    assert priority("ETH-USD", _settled()) is None
    assert priority("BTC-USD", HOUR + timedelta(minutes=43)) == HOUR
    assert priority("BTC-USD", HOUR_END) == HOUR
    expiry = HOUR_END + timedelta(minutes=15)
    assert priority("BTC-USD", expiry) is None
    publisher._voided_candle_windows.add(replace(HOUR_KEY, window_begin=HOUR_END))
    assert priority("BTC-USD", expiry - timedelta(microseconds=1)) == HOUR
    assert priority("BTC-USD", expiry) == HOUR_END


async def _hour_catchup(publisher: KrakenMarketDataPublisher) -> KrakenCandleCatchup:
    """Wire the real publisher callbacks without starting the background sweep."""
    publisher.settings.timeframes = ["1m", "1h"]
    publisher._strategy_symbols = _KrakenStrategySymbols(frozenset({"BTC-USD"}))
    publisher._strategy_symbol_refresh_at = float("inf")
    publisher._exchange_client = MagicMock(spec=KrakenExchangeClient)
    with patch.object(KrakenCandleCatchup, "run", new_callable=AsyncMock):
        await asyncio.gather(*await publisher._start_extra_background_tasks(["BTC-USD"]))
    worker = publisher._candle_catchup
    assert worker is not None
    client = cast(MagicMock, worker._client)
    client.get_closed_1m_candles = AsyncMock(
        return_value=[
            replace(_candle(), interval_begin=_settled() - timedelta(minutes=i))
            for i in range(719, 0, -1)
        ]
    )
    return worker


def _mock_mixed_hour(publisher: KrakenMarketDataPublisher, failure: str) -> None:
    """Expose the committed grid between independent writes and defer one write once."""
    repository = cast(MagicMock, publisher.repository)
    grid = {i: _hour_row(i) for i in range(1, 60)}
    grid[59].update(
        {
            "high": 159.0,
            "low": 159.0,
            "close": 159.0,
            "volume": 0.0,
            "trades": 0,
            "source": "synthesized",
        }
    )

    async def read(_symbol: str, timeframe: str, *_args: object, **_kw: object) -> list[CandleRow]:
        if timeframe == "1m":
            return [grid[i] for i in sorted(grid)]
        written = repository.commit_repaired_synthesized_candle.await_args.args[0]
        hour = _stored_hour()
        hour.update({"close": written["close"], "trades": written["trades"]})
        return [hour]

    async def insert(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        nonlocal failure
        if failure == "insert":
            failure = ""
            raise CatchupDeferredError("busy gate")
        grid[0] = _hour_row(0)
        return rows

    async def correct(
        rows: list[CandleUpsertRow], *, dry_run: bool = False
    ) -> list[CandleUpsertRow]:
        nonlocal failure
        if dry_run:
            return [rows[59]] if grid[59]["trades"] == 0 else []
        if failure == "correct":
            failure = ""
            raise CatchupDeferredError("busy gate")
        grid[59] = _hour_row(59)
        return rows

    repository.get_candles = AsyncMock(side_effect=read)
    repository.filter_missing_candles = AsyncMock(
        side_effect=lambda rows: [] if 0 in grid else rows[:1]
    )
    repository.insert_missing_candles = AsyncMock(side_effect=insert)
    repository.correct_false_zero_candles = AsyncMock(side_effect=correct)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["correct", "insert"])
@pytest.mark.parametrize("strategies", [frozenset({"BTC-USD"}), frozenset()], ids=["used", "idle"])
async def test_mixed_hour_never_announces_a_false_zero_after_deferral(
    strategies: frozenset[str], failure: str
) -> None:
    """Keep the minute grid incomplete until its known false zero is corrected.

    Given: The first minute is absent and the last is a synthesized false zero, for a
        symbol that a strategy uses and for one that none uses.
    When: One write defers and the independent repair worker runs before the retry.
    Then: The only announcement includes the corrected close and all trades.
    """
    publisher, send = _live_hour_publisher()
    worker = await _hour_catchup(publisher)
    publisher._strategy_symbols = _KrakenStrategySymbols(strategies)
    client = cast(MagicMock, worker._client)
    client.get_closed_1m_candles.return_value = [_hour_minute(i) for i in range(60)]
    _mock_mixed_hour(publisher, failure)
    committed = AsyncMock(wraps=worker._callbacks.committed)
    worker._callbacks = replace(worker._callbacks, committed=committed)
    with freeze_time(_settled()):
        publisher._recover_voided_candle_windows([HOUR_KEY])
        with pytest.raises(CatchupDeferredError):
            await worker._reconcile_symbol("BTC-USD", HOUR, HOUR_END)
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        send.assert_not_awaited()
        if failure == "insert":
            committed.assert_awaited_once_with(
                "BTC-USD", HOUR, HOUR_END, frozenset({HOUR + timedelta(minutes=59)})
            )
        else:
            committed.assert_not_awaited()
        await worker._reconcile_symbol("BTC-USD", HOUR, HOUR_END)
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        await worker.run_pass()
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    send.assert_awaited_once()
    assert send.await_args is not None
    message = send.await_args.args[1]
    assert (message.open_at, message.close, message.trades) == (HOUR, 159.5, 180)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["missing", "zero"])
async def test_unchanged_closed_hour_cannot_mask_an_interrupted_open_hour(change: str) -> None:
    """Select the first interrupted hour with actual work.

    Given: Adjacent voided hours, a complete previous hour and hundreds of older gaps.
    When: Only the open hour needs a new minute or a correction among the two.
    Then: The attempt writes that minute alone and leaves older gaps for later.
    """
    publisher, _ = _live_hour_publisher()
    worker = await _hour_catchup(publisher)
    repository = cast(MagicMock, publisher.repository)
    written: list[datetime] = []

    async def insert(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        written.extend(row["open_at"] for row in rows)
        return rows

    async def correct(
        rows: list[CandleUpsertRow], *, dry_run: bool = False
    ) -> list[CandleUpsertRow]:
        if dry_run:
            return rows[-1:] if change == "zero" else []
        written.extend(row["open_at"] for row in rows)
        return rows

    repository.filter_missing_candles = AsyncMock(
        side_effect=lambda rows: rows[:600] + (rows[-1:] if change == "missing" else [])
    )
    repository.insert_missing_candles = AsyncMock(side_effect=insert)
    repository.correct_false_zero_candles = AsyncMock(side_effect=correct)
    with freeze_time(_settled()):
        publisher._recover_voided_candle_windows(
            [HOUR_KEY, replace(HOUR_KEY, window_begin=HOUR_END)]
        )
        await worker.run_pass()
    assert written == [HOUR_END]


@pytest.mark.asyncio
async def test_busy_gate_leaves_time_to_publish_the_interrupted_hour_first() -> None:
    """A slow gate must not spend the remaining attempt on unrelated minutes.

    Given: A voided strategy hour in a 719-minute response and 1.5 seconds of contention.
    When: A write costs 36 ms per row, so 100 rows would exceed the five-second budget.
    Then: The stored hour is announced before expiry and later passes finish quietly.
    """
    stored: set[datetime] = set()
    publisher, send = _live_hour_publisher(stored)
    worker = await _hour_catchup(publisher)
    repository = cast(MagicMock, publisher.repository)
    end = _settled()
    start = end - timedelta(minutes=719)
    hour = {HOUR + timedelta(minutes=i) for i in range(60)}

    async def insert(rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        """Simulate transaction cost under the gate until the busy attempt ends."""
        assert publisher._candle_identity_gate.locked()
        if busy:
            clock.tick(timedelta(milliseconds=36 * len(rows)))
            await asyncio.sleep(0)
            await asyncio.sleep(0)
        stored.update(row["open_at"] for row in rows)
        return rows

    repository.filter_missing_candles = AsyncMock(
        side_effect=lambda rows: [row for row in rows if row["open_at"] not in stored]
    )
    repository.insert_missing_candles = AsyncMock(side_effect=insert)
    repository.correct_false_zero_candles = AsyncMock(return_value=[])
    with freeze_time(HOUR + timedelta(minutes=43)) as clock:
        publisher._recover_voided_candle_windows([HOUR_KEY])
        clock.move_to(end)
        publisher._candle_repair_event.clear()
        busy = True
        async with publisher._candle_identity_gate:
            attempt = asyncio.create_task(worker._pass_symbol("BTC-USD", start, end))
            await asyncio.sleep(0)
            clock.tick(timedelta(seconds=1.5))
        timed_out = await attempt
        assert stored == hour
        assert not timed_out
        assert publisher._candle_repair_event.is_set()
        wake = asyncio.create_task(publisher._wait_for_candle_repair())
        await asyncio.sleep(0)
        clock.tick(timedelta(seconds=_CANDLE_REPAIR_DEBOUNCE_S, milliseconds=10))
        await wake
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        send.assert_awaited_once()
        assert send.await_args is not None
        topic, message = send.await_args.args
        assert topic == "market.kraken.BTC-USD.candles.1h"
        assert message.open_at == HOUR and message.timestamp < end + timedelta(seconds=5)
        busy = False
        await worker.run_pass()
        assert stored == {start + timedelta(minutes=i) for i in range(719)}
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        await worker.run_pass()
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        send.assert_awaited_once()


@pytest.mark.asyncio
async def test_pending_identity_alone_cannot_hold_back_older_gaps() -> None:
    """A complete interrupted hour must not starve older minutes.

    Given: One unresolved identity in the hour and one older missing minute.
    When: Catchup finds no change to make inside the interrupted hour.
    Then: The same pass checks the identity and writes the older minute.
    """
    publisher, _ = _live_hour_publisher()
    worker = await _hour_catchup(publisher)
    repository = cast(MagicMock, publisher.repository)
    key = (INSTRUMENT_ID, "1m", HOUR)
    publisher._pending_candle_identities[key] = "reserved"
    repository.filter_missing_candles = AsyncMock(side_effect=lambda rows: rows[:1])
    repository.correct_false_zero_candles = AsyncMock(return_value=[])
    repository.insert_missing_candles = AsyncMock(side_effect=lambda rows: rows[1:])
    repository.get_canonical_candle_public_id = AsyncMock(return_value="reserved")
    with freeze_time(_settled()):
        publisher._recover_voided_candle_windows([HOUR_KEY])
        await worker.run_pass()
    repository.get_canonical_candle_public_id.assert_awaited_once_with(*key)
    assert key not in publisher._pending_candle_identities
    repository.insert_missing_candles.assert_awaited_once()
    written = repository.insert_missing_candles.await_args.args[0]
    assert [row["open_at"] for row in written] == [HOUR, _settled() - timedelta(minutes=719)]


@pytest.mark.asyncio
async def test_unchanged_full_window_preflights_once_per_operation() -> None:
    """A quiet replay needs only two reads even over the full priority lookback.

    Given: All 719 minutes are already stored without false zeros or reservations.
    When: The local gate is busy during a replay of a voided hour.
    Then: Neither operation repeats its preflight or enters the gate or schedules repairs.
    """
    publisher, send = _live_hour_publisher()
    worker = await _hour_catchup(publisher)
    repository = cast(MagicMock, publisher.repository)
    repository.filter_missing_candles = AsyncMock(return_value=[])
    repository.correct_false_zero_candles = AsyncMock(return_value=[])
    with freeze_time_around_running_loop(_settled()):
        publisher._recover_voided_candle_windows([HOUR_KEY])
        async with publisher._candle_identity_gate, asyncio.timeout(1):
            await worker.run_pass()
    repository.filter_missing_candles.assert_awaited_once()
    rows = repository.filter_missing_candles.await_args.args[0]
    assert len(rows) == 719
    repository.correct_false_zero_candles.assert_awaited_once_with(rows, dry_run=True)
    repository.insert_missing_candles.assert_not_awaited()
    repository.get_candles.assert_not_awaited()
    send.assert_not_awaited()


def _process_run(
    parameters: JsonObject | None,
    *,
    role: ProcessRoleEnum = ProcessRoleEnum.STRATEGY,
    status: ProcessRunStatusEnum = ProcessRunStatusEnum.RUNNING,
    known_to: datetime = KNOWN_TO_MAX,
) -> ProcessRun:
    """Create one version of a process run using the launcher's persisted shape."""
    public_id = str(uuid7())
    return ProcessRun(
        public_id=public_id,
        process_name=public_id,
        role=role,
        lifecycle=ProcessLifecycleEnum.LONG_RUNNING,
        status=status,
        parameters=parameters,
        started_at=HOUR,
        timestamp=HOUR,
        known_to=known_to,
        session_id="strategies",
        sequence_id=1,
    )


async def _seed_strategy_runs(repository: SQLAlchemyRepository) -> None:
    """Store an active paper pair alongside live, irrelevant and stale records."""
    pair: JsonObject = {
        "mode": "thread",
        "parameters": {
            "exchange": "paper",
            "inputs": [
                "market.paper.kraken.ZZZ-USD.candles.1h",
                "market.paper.kraken.BBB-USD.candles.1h",
            ],
            "outputs": ["ZZZ-USD", "BBB-USD"],
        },
    }
    other_subscriptions: JsonObject = {
        "parameters": {
            "exchange": "paper",
            "inputs": [
                "market.kraken.BRK.B.candles.1h",
                "market.kraken.LIVE-PREFIX.",
                "market.paper.kraken.PAPER-PREFIX.candles.",
                "market.paper.polygon.AAA-USD.candles.1h",
                "market.kraken_futures.AAA-USD.candles.1h",
                "system.heartbeats.feed.kraken",
            ],
            "outputs": ["TRADE-USD"],
        },
    }
    unrelated: JsonObject = {"parameters": {"inputs": ["market.kraken.AAA-USD.candles.1h"]}}
    async with repository.session() as session:
        session.add_all(
            [
                _process_run(pair),
                _process_run(other_subscriptions),
                _process_run(unrelated, role=ProcessRoleEnum.CORE),
                _process_run(unrelated, status=ProcessRunStatusEnum.CANCELLED),
                _process_run(unrelated, known_to=HOUR + timedelta(minutes=10)),
                _process_run(None),
                _process_run({"parameters": {"inputs": "invalid"}}),
                _process_run({"parameters": {"inputs": [17]}}),
            ]
        )
        await session.commit()


@pytest.mark.asyncio
async def test_running_strategy_leg_is_repaired_and_announced_before_other_symbols(
    tmp_path: Path,
) -> None:
    """The live retry order follows the persisted strategy's market-data legs.

    Given: A running paper pair, stopped and non-strategy runs, and two voided hours.
    When: The hours settle after the strategy subscriptions load from the test DB.
    Then: The stored hour for the late-alphabet Kraken leg commits and is sent first.
    """
    publisher, send = _live_hour_publisher()
    candles = publisher.repository
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'strategy-runs.db'}")
    await repository.create_all()
    try:
        await _seed_strategy_runs(repository)
        publisher.repository = repository
        early = _CandleRepairKey("AAA-USD", "1h", HOUR)
        late = _CandleRepairKey("ZZZ-USD", "1h", HOUR)
        with freeze_time_around_running_loop(HOUR_END - timedelta(seconds=5)) as clock:
            publisher._recover_voided_candle_windows([early, late])
            await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
            refresh = publisher._strategy_symbol_refresh_task
            assert refresh is not None
            await refresh
            cached = publisher._strategy_symbols
            assert cached.symbols == {"BBB-USD", "BRK.B", late.symbol}
            assert cached.prefixes == (
                "market.kraken.LIVE-PREFIX.",
                "market.paper.kraken.PAPER-PREFIX.candles.",
            )
            assert "LIVE-PREFIX" in cached
            assert "PAPER-PREFIX" in cached
            assert "AAA-USD" not in cached
            assert 17 not in cached
            publisher.repository = candles
            clock.move_to(HOUR_END + timedelta(seconds=20))
            await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
            assert list(publisher._pending_candle_repairs) == [early]
            assert send.await_count == 1
            await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert [call.args[0] for call in send.await_args_list] == [
            "market.kraken.ZZZ-USD.candles.1h",
            "market.kraken.AAA-USD.candles.1h",
        ]
    finally:
        await repository.engine.dispose()


@pytest.mark.asyncio
async def test_newly_due_strategy_symbol_runs_after_only_the_current_batch() -> None:
    """The live loop recomputes priorities after each bounded batch.

    Given: A long backlog and a known strategy hour with a later eligibility deadline.
    When: The strategy hour becomes due while the first batch is in progress.
    Then: The strategy hour starts next and the remaining work drains promptly.
    """
    publisher, _ = _live_hour_publisher()
    limit = _CANDLE_REPAIR_MAX_CONCURRENCY
    backlog = [_CandleRepairKey(f"AAA{i}-USD", "1h", HOUR) for i in range(2 * limit + 1)]
    strategy = _CandleRepairKey("ZZZ-USD", "1h", HOUR)
    batch_started, finish_batch = asyncio.Event(), asyncio.Event()
    started: list[_CandleRepairKey] = []

    async def repair(
        key: _CandleRepairKey, _exchange: MarketDataExchange, _minutes: frozenset[datetime] | None
    ) -> bool:
        """Hold the first batch until the strategy repair becomes due."""
        started.append(key)
        if key == backlog[limit - 1]:
            batch_started.set()
        if key == backlog[0]:
            await finish_batch.wait()
        if key == backlog[-1]:
            publisher.running = False
        return True

    publisher._repair_candle_key = AsyncMock(side_effect=repair)
    with (
        freeze_time_around_running_loop(_settled()) as clock,
        patch(
            "snapper.messaging.publishers.kraken.list_running_strategy_inputs",
            AsyncMock(return_value={"market.kraken.ZZZ-USD.candles.1h"}),
        ),
    ):
        publisher._recover_voided_candle_windows([*backlog, strategy])
        publisher._pending_candle_repairs[strategy].retry_at = monotonic() + 2
        loop = asyncio.create_task(publisher._candle_repair_loop(ExchangeEnum.KRAKEN))
        try:
            await asyncio.wait_for(batch_started.wait(), timeout=5)
            assert started == backlog[:limit]
            clock.tick(timedelta(seconds=2))
            finish_batch.set()
            await asyncio.wait_for(loop, timeout=5)
        finally:
            loop.cancel()
            await asyncio.gather(loop, return_exceptions=True)
    assert started == [*backlog[:limit], strategy, *backlog[limit:]]
    assert not publisher._pending_candle_repairs


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_first", [False, True])
async def test_ready_repair_backlog_skips_writer_debounce_but_paces_retries(
    fail_first: bool,
) -> None:
    """A writer commit can wake the loop without delaying ready backlog work.

    Given: Three batches of ready repairs and a writer acknowledgement during each batch.
    When: The loop drains the backlog, optionally with a failure in the first batch.
    Then: The loop yields between batches and waits a full debounce before retrying.
    """
    publisher, _ = _live_hour_publisher()
    limit = _CANDLE_REPAIR_MAX_CONCURRENCY
    keys = [_CandleRepairKey(f"SYMBOL-{index}", "1h", HOUR) for index in range(2 * limit + 1)]
    minutes = frozenset(HOUR + timedelta(minutes=index) for index in range(60))
    clock = _MonotonicClock()
    sleep = asyncio.sleep
    waits: list[float] = []
    attempted: list[tuple[_CandleRepairKey, float]] = []
    first = keys[0]
    last = first if fail_first else keys[-1]
    failures_left = 2 if fail_first else 0

    async def record_wait(seconds: float) -> None:
        """Record the scheduler's pauses while yielding to other tasks."""
        waits.append(seconds)
        clock.now += seconds
        await sleep(0)

    async def repair(
        key: _CandleRepairKey, _exchange: MarketDataExchange, _minutes: frozenset[datetime] | None
    ) -> bool:
        """Acknowledge every successful attempt through the writer's commit path."""
        nonlocal failures_left
        attempted.append((key, clock.now))
        if key == first and failures_left:
            failures_left -= 1
            return False
        row = _native_identity_row(publisher)
        publisher._assign_candle_write_sequence(row)
        publisher._mark_candle_writes_committed([row])
        if key == last:
            publisher.running = False
        return True

    publisher._repair_candle_key = AsyncMock(side_effect=repair)
    with (
        freeze_time_around_running_loop(_settled()),
        patch("snapper.messaging.publishers.base.monotonic", clock),
        patch("snapper.messaging.publishers.base.asyncio.sleep", record_wait),
    ):
        for key in keys:
            publisher._schedule_seeded_incomplete_candle_repair_key(
                key, minutes, historical_only=True
            )
        await asyncio.wait_for(publisher._candle_repair_loop(ExchangeEnum.KRAKEN), timeout=5)

    debounce = _CANDLE_REPAIR_DEBOUNCE_S
    expected = [(key, 100.0 + debounce) for key in keys]
    retries = [(first, 100.0 + count * debounce) for count in (2, 3)] if fail_first else []
    assert attempted == expected + retries
    assert waits == [debounce, 0, 0] + [debounce] * len(retries)
    assert not publisher._pending_candle_repairs


@pytest.mark.asyncio
@pytest.mark.parametrize("with_strategy_tier", [False, True])
async def test_recoveries_try_all_ready_windows_before_recycling_failed_ones(
    with_strategy_tier: bool,
) -> None:
    """Equal expiries cannot keep later recoveries or ordinary repairs from running.

    Given: 180 equal-expiry recoveries, 150 with holes, and a 1:10 retry interval.
    When: Each attempt advances the clock by 50 ms and early failures become due again.
    Then: Every ready candle is repaired before retries repeat, including lower tiers.
    """
    publisher, send = _live_hour_publisher()
    keys = [_CandleRepairKey(f"SYM{i:03}-USD", "1h", HOUR) for i in range(180)]
    holes = set(keys[:150])
    ordinary = _CandleRepairKey("ORDINARY-USD", "1h", HOUR)
    if with_strategy_tier:
        publisher._strategy_symbols = _KrakenStrategySymbols(
            frozenset(key.symbol for key in [*keys[:75], keys[-1]])
        )
    attempts: list[_CandleRepairKey] = []
    seen: set[_CandleRepairKey] = set()
    with (
        freeze_time_around_running_loop(_settled()) as clock,
        patch("snapper.messaging.publishers.base._RECOVERED_CANDLE_RETRY_S", 1.5),
        patch("snapper.messaging.publishers.base._CANDLE_REPAIR_DEBOUNCE_S", 0),
        patch.object(publisher, "_request_strategy_symbol_refresh"),
    ):

        async def derive(
            key: _CandleRepairKey, _minutes: frozenset[datetime] | None
        ) -> CandleUpdate:
            """Model a serialized bottleneck and stop once the next round starts."""
            if key in seen:
                publisher.running = False
            seen.add(key)
            attempts.append(key)
            clock.tick(timedelta(milliseconds=50))
            return replace(_hour_minute(0), symbol=key.symbol, interval=3600)

        hole_symbols = {key.symbol for key in holes}

        async def commit(row: CandleUpdate, _exchange: object, _tf: str, _sources: object) -> bool:
            """Fail persistence for hole symbols while succeeding for ready windows."""
            return row.symbol not in hole_symbols

        publisher._derive_repair_with_sources = _sourced(AsyncMock(side_effect=derive))
        publisher._commit_historical_candle_repair = AsyncMock(side_effect=commit)
        publisher._schedule_voided_candle_recoveries(keys)
        publisher._schedule_seeded_incomplete_candle_repair_key(
            ordinary,
            frozenset(HOUR + timedelta(minutes=i) for i in range(60)),
            historical_only=True,
        )
        await asyncio.wait_for(publisher._candle_repair_loop(ExchangeEnum.KRAKEN), timeout=5)

    order = [*keys[:75], keys[-1], *keys[75:-1]] if with_strategy_tier else keys
    assert attempts[:181] == [*order, ordinary]
    assert attempts[181:] == keys[:4]
    assert send.await_count == 30
    assert set(publisher._pending_candle_repairs) == holes


@pytest.mark.asyncio
@pytest.mark.parametrize("drain", [False, True])
async def test_recent_recoveries_use_expiry_then_keep_other_repairs_in_queue_order(
    drain: bool,
) -> None:
    """Expiry sorts recent windows independently of closure time and alphabetical order.

    Given: Recent windows with different or tied deadlines, an ordinary repair and expired history.
    When: The publisher runs successive batches in the live loop or its shutdown drain.
    Then: Earlier expiry wins, ties are stable, and the ordinary remainder retains its order.
    """
    publisher, _ = _live_hour_publisher()
    publisher.running = False
    publisher._candle_aggregator = CandleAggregator(["5m", "15m", "1h"])
    later = HOUR_KEY
    tied = _CandleRepairKey("AAA-USD", "15m", HOUR_END - timedelta(minutes=15))
    soon = _CandleRepairKey("ZZZ-USD", "5m", HOUR_END)
    expired = _CandleRepairKey("CCC-USD", "5m", HOUR_END - timedelta(minutes=10))
    ordinary = _CandleRepairKey(later.symbol, "5m", later.window_begin)
    repair = AsyncMock(return_value=True)
    publisher._repair_candle_key = repair
    with freeze_time(HOUR_END + timedelta(minutes=6)):
        publisher._schedule_seeded_incomplete_candle_repair_key(
            ordinary, frozenset(HOUR + timedelta(minutes=i) for i in range(5)), historical_only=True
        )
        publisher._recover_voided_candle_windows([later, expired, tied, soon])
        if drain:
            await publisher._drain_candle_repairs_on_shutdown(ExchangeEnum.KRAKEN)
        else:
            await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
            assert [call.args[0] for call in repair.await_args_list] == [soon, later, tied]
            await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert [call.args[0] for call in repair.await_args_list] == [
        soon,
        later,
        tied,
        ordinary,
        expired,
    ]


@pytest.mark.asyncio
async def test_strategy_symbol_cache_refresh_is_nonblocking_and_retains_last_success() -> None:
    """A slow or failed roster read leaves the current strategy priorities available.

    Given: A strategy roster read, an expired cache, and a DB refresh that stalls and fails.
    When: Repairs consult the cache before, during, and after the failed refresh.
    Then: The last roster stays usable, the error is logged once, and the next refresh can clear it.
    """
    publisher, _ = _live_hour_publisher()
    publisher._voided_candle_windows.add(HOUR_KEY)
    publisher._set_pending_candle_repair(HOUR_KEY, _PendingCandleRepair())
    release = asyncio.Event()
    clock = MagicMock(return_value=100.0)
    calls = 0

    async def read(_repository: Repository) -> set[str]:
        """Return the initial roster, fail the second read and then recover."""
        nonlocal calls
        calls += 1
        if calls == 1:
            return {"market.kraken.BTC-USD.candles.1h"}
        if calls == 2:
            await release.wait()
            raise OSError("database unavailable")
        return set()

    with (
        patch("snapper.messaging.publishers.kraken.monotonic", clock),
        patch("snapper.messaging.publishers.kraken.list_running_strategy_inputs", read),
        patch("snapper.messaging.publishers.kraken.logger.warning") as warning,
    ):
        initial = publisher._candle_repair_priority_symbols()
        assert initial is not None and "BTC-USD" not in initial
        first = publisher._strategy_symbol_refresh_task
        assert first is not None
        await first
        cached = publisher._candle_repair_priority_symbols()
        assert cached is not None and "BTC-USD" in cached
        assert publisher._strategy_symbol_refresh_task is first
        clock.return_value = 160.0
        assert publisher._candle_repair_priority_symbols() is cached
        failed = publisher._strategy_symbol_refresh_task
        assert failed is not None and failed is not first
        clock.return_value = 220.0
        assert publisher._candle_repair_priority_symbols() is cached
        assert publisher._strategy_symbol_refresh_task is failed
        clock.return_value = 219.0
        release.set()
        await failed
        assert publisher._candle_repair_priority_symbols() is cached
        warning.assert_called_once()
        clock.return_value = 228.0
        publisher._candle_repair_priority_symbols()
        assert publisher._strategy_symbol_refresh_task is failed
        clock.return_value = 229.0
        publisher._candle_repair_priority_symbols()
        recovered = publisher._strategy_symbol_refresh_task
        assert recovered is not None and recovered is not failed
        await recovered
        assert publisher._strategy_symbols.symbols == frozenset()
        assert calls == 3
        publisher.settings.spot_candle_source = "native"
        assert publisher._candle_repair_priority_symbols() is None


@pytest.mark.asyncio
async def test_initial_strategy_lookup_failure_wakes_a_short_retry_without_voided_windows() -> None:
    """The first catchup read can recover before the next regular catchup pass.

    Given: A failed first strategy read from catchup and an empty pending repair queue.
    When: The repair scheduler receives the cache failure signal.
    Then: The scheduler wakes at the short retry deadline and the new roster is usable.
    """
    publisher, _ = _live_hour_publisher()
    clock = _MonotonicClock()
    failure = OSError("database unavailable")
    read = AsyncMock(side_effect=[failure, failure, {"market.kraken.ZZZ-USD.ticks"}])
    with (
        patch("snapper.messaging.publishers.kraken.monotonic", clock),
        patch("snapper.messaging.publishers.kraken.list_running_strategy_inputs", read),
        patch("snapper.messaging.publishers.kraken.logger.warning") as warning,
    ):
        assert publisher._catchup_strategy_priority(["ZZZ-USD"], ()) == []
        failed = publisher._strategy_symbol_refresh_task
        assert failed is not None
        await failed
        assert publisher._candle_repair_event.is_set()
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert publisher._next_candle_repair_at == 110.0
        assert read.await_count == 1
        clock.now = 110.0
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        failed_again = publisher._strategy_symbol_refresh_task
        assert failed_again is not None and failed_again is not failed
        await failed_again
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert publisher._next_candle_repair_at == 120.0
        assert read.await_count == 2
        warning.assert_called_once()
        clock.now = 120.0
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        recovered = publisher._strategy_symbol_refresh_task
        assert recovered is not None and recovered is not failed_again
        await recovered
        assert publisher._catchup_strategy_priority(["ZZZ-USD"], ()) == ["ZZZ-USD"]
        assert read.await_count == 3


@pytest.mark.asyncio
async def test_hour_voided_by_reconnects_is_announced_once_after_it_settles() -> None:
    """Reconnects inside the hour must not hide that hour from live strategies.

    Given: Two breaks inside one hour whose gaps history fills before the close.
    When: The live roll-up stays silent, the hour settles, and a catchup repeats.
    Then: Nothing is sent early, the stored hour is sent once, and repeats are silent.
    """
    publisher, send = _live_hour_publisher()
    aggregator = cast(CandleAggregator, publisher._candle_aggregator)
    live: list[tuple[str, CandleUpdate]] = []
    with freeze_time(HOUR) as clock:
        for index in range(60):
            clock.move_to(HOUR + timedelta(minutes=index + 1))
            live += aggregator.fold(_hour_minute(index))
            if index in (30, 31):
                publisher._suspend_candle_synthesis_across_break()
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        send.assert_not_awaited()
        assert publisher._next_candle_repair_at < float("inf")
        clock.move_to(_settled())
        live += aggregator.flush(_settled())
        assert live == []
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert HOUR_KEY not in publisher._pending_candle_repairs
        publisher._schedule_seeded_incomplete_candle_repair_key(
            HOUR_KEY,
            frozenset(HOUR + timedelta(minutes=index) for index in range(60)),
            historical_only=True,
        )
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert HOUR_KEY not in publisher._pending_candle_repairs
    send.assert_awaited_once()
    assert send.await_args is not None
    topic, message = send.await_args.args
    assert topic == "market.kraken.BTC-USD.candles.1h"
    assert (message.open_at, message.timeframe, message.complete) == (HOUR, "1h", True)
    assert (message.public_id, message.close, message.timestamp) == (
        "stored-hour",
        159.25,
        _settled(),
    )
    assert (message.vwap, message.trades) == (None, 3)
    repository = cast(MagicMock, publisher.repository)
    written = repository.commit_repaired_synthesized_candle.await_args_list[0].args[0]
    assert (written["open"], written["high"], written["low"]) == (100.0, 160.0, 99.0)
    assert (written["close"], written["volume"], written["trades"]) == (159.5, 60.0, 180)
    assert publisher._candle_write_queue.empty()


@pytest.mark.asyncio
async def test_failed_send_keeps_the_recovery_pending_until_it_succeeds() -> None:
    """A bus failure swallowed by the send wrapper still owes the announcement.

    Given: A voided hour whose first send raises beneath the real wrapper.
    When: The repair loop runs again before and after the retry pause.
    Then: The repair stays pending without spending attempts and is sent once more.
    """
    publisher, send = _live_hour_publisher()
    send.side_effect = [ConnectionError("bus down"), None]
    with freeze_time(HOUR + timedelta(minutes=31)) as clock:
        publisher._schedule_voided_candle_recoveries([HOUR_KEY])
        clock.move_to(_settled())
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert publisher._pending_candle_repairs[HOUR_KEY].attempts == 0
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert send.await_count == 1
        clock.move_to(_settled() + timedelta(seconds=16))
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert send.await_count == 2
    assert HOUR_KEY not in publisher._pending_candle_repairs
    assert HOUR_KEY not in publisher._voided_candle_windows


@pytest.mark.asyncio
async def test_repair_built_from_a_superseded_grid_rederives_before_it_is_announced() -> None:
    """A commit that finds a changed source minute writes nothing and announces nothing.

    Given: A voided hour whose repair derives from its 60 stored minutes.
    When: The last minute is revised before the first commit, so the commit
        reports changed sources, and the next round runs.
    Then: The first round sends nothing and keeps the repair pending; the next
        round derives from the revised grid, commits once and announces once.
    """
    publisher, send = _live_hour_publisher()
    repository = cast(MagicMock, publisher.repository)
    grid = [_hour_row(i) for i in range(60)]
    revised = dict(grid[59]) | {"close": 158.0, "timestamp": NOW + timedelta(minutes=1)}
    original_sources = repair_source_versions(grid)

    async def read(_symbol: str, timeframe: str, *_args: object, **_kw: object) -> list[CandleRow]:
        """Serve the current grid, or the hour as last committed."""
        if timeframe == "1m":
            return list(grid)
        hour = _stored_hour()
        hour["close"] = repository.commit_repaired_synthesized_candle.await_args.args[0]["close"]
        return [hour]

    async def commit(row: CandleUpsertRow, sources: frozenset[RepairSourceVersion]) -> bool:
        """Report a change once, when the grid moves under the first attempt."""
        if sources == original_sources:
            grid[59] = cast(CandleRow, revised)
            return False
        return True

    repository.get_candles = AsyncMock(side_effect=read)
    repository.commit_repaired_synthesized_candle = AsyncMock(side_effect=commit)
    with freeze_time(HOUR + timedelta(minutes=31)) as clock:
        publisher._schedule_voided_candle_recoveries([HOUR_KEY])
        clock.move_to(_settled())
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        send.assert_not_awaited()
        assert HOUR_KEY in publisher._pending_candle_repairs
        assert HOUR_KEY in publisher._voided_candle_windows
        assert publisher._pending_candle_repairs[HOUR_KEY].attempts == 0
        clock.move_to(_settled() + timedelta(seconds=16))
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    first, second = repository.commit_repaired_synthesized_candle.await_args_list
    assert first.args[1] == original_sources
    assert second.args[1] == repair_source_versions(grid) != original_sources
    assert (first.args[0]["close"], second.args[0]["close"]) == (159.5, 158.0)
    send.assert_awaited_once()
    assert send.await_args is not None
    assert send.await_args.args[1].close == 158.0
    assert HOUR_KEY not in publisher._pending_candle_repairs
    assert publisher._candle_write_queue.empty()


@pytest.mark.parametrize(
    "timeframe,age_s,voided,current",
    [
        ("1h", -1, True, False),
        ("1h", 0, True, True),
        ("1h", 899, True, True),
        ("1h", 900, True, False),
        ("5m", 299, True, True),
        ("5m", 300, True, False),
        ("1h", 60, False, False),
    ],
)
def test_only_a_recent_voided_window_is_news(
    timeframe: str, age_s: int, voided: bool, current: bool
) -> None:
    """Settled history stays silent and the bus never steps backwards.

    Given: A window at one boundary of the announcement rule.
    When: The publisher decides whether live consumers still need it.
    Then: Only a voided window younger than its width and the age limit qualifies.
    """
    publisher, _send = _live_hour_publisher()
    key = _CandleRepairKey("BTC-USD", timeframe, HOUR)
    if voided:
        publisher._voided_candle_windows.add(key)
    width = timedelta(minutes=5) if timeframe == "5m" else timedelta(hours=1)
    with freeze_time(HOUR + width + timedelta(seconds=age_s)):
        assert publisher._voided_candle_window_is_current(key) is current


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault,settled",
    [("unreadable", False), ("superseded", True), ("corrected", True), ("expired", True)],
)
async def test_announcement_rechecks_after_reading_the_stored_row(
    fault: str, settled: bool
) -> None:
    """A repair that lost its claim during the read sends nothing.

    Given: A current voided hour whose stored row is being read.
    When: The row is missing, a corrected minute supersedes the repair, or time runs out.
    Then: Nothing is sent, and only the missing row asks for another attempt.
    """
    publisher, send = _live_hour_publisher()
    with freeze_time(HOUR + timedelta(minutes=31)) as clock:
        publisher._schedule_voided_candle_recoveries([HOUR_KEY])
        pending = publisher._pending_candle_repairs[HOUR_KEY]
        clock.move_to(_settled())

        async def read(*_args: object, **_kw: object) -> list[CandleRow]:
            if fault == "unreadable":
                return []
            if fault == "superseded":
                publisher._pending_candle_repairs[HOUR_KEY] = replace(pending)
            elif fault == "corrected":
                pending.required_sequence = 7
            else:
                clock.move_to(HOUR_END + timedelta(seconds=900))
            return [_stored_hour()]

        cast(MagicMock, publisher.repository).get_candles = AsyncMock(side_effect=read)
        result = await publisher._announce_recovered_candle(
            HOUR_KEY, pending, None, ExchangeEnum.KRAKEN
        )
    assert result is settled
    send.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("sent", [True, False])
async def test_live_publication_ends_the_recovery_only_when_it_was_sent(sent: bool) -> None:
    """A window the live path really sent is not announced again by its repair.

    Given: A voided hour that a late correction publishes through the live path.
    When: That send succeeds or fails.
    Then: The recovery claim is released only after a successful send.
    """
    publisher, send = _live_hour_publisher()
    publisher._resolve_live_candle_public_id = AsyncMock(return_value=OTHER_INSTRUMENT_ID)
    publisher._voided_candle_windows.add(HOUR_KEY)
    send.side_effect = None if sent else ConnectionError("bus down")
    await publisher._publish_synthesized_candle(
        replace(_hour_minute(0), interval=3600), ExchangeEnum.KRAKEN, "1h"
    )
    assert (HOUR_KEY in publisher._voided_candle_windows) is not sent


@pytest.mark.parametrize(
    "source,persisted,queued",
    [("trade_built", True, True), ("trade_built", False, False), ("native", True, False)],
)
def test_only_persisted_trade_built_windows_are_recovered(
    source: Literal["native", "trade_built"], persisted: bool, queued: bool
) -> None:
    """Recovery is queued only where native history repairs stored minutes.

    Given: A lost hour under one candle source and persistence policy.
    When: The break hands the lost window over.
    Then: Only a persisted symbol in trade-built mode gets a pending repair.
    """
    publisher, _send = _live_hour_publisher()
    publisher.settings.spot_candle_source = source
    publisher._persist_policy = MagicMock(should_persist=MagicMock(return_value=persisted))
    publisher._recover_voided_candle_windows([HOUR_KEY])
    assert (HOUR_KEY in publisher._pending_candle_repairs) is queued
    assert (HOUR_KEY in publisher._voided_candle_windows) is queued


@pytest.mark.asyncio
async def test_reconnect_in_the_opening_minute_never_publishes_a_truncated_hour() -> None:
    """The minute a reconnect interrupts is lost, so its hour must be recovered.

    Given: A reconnect 25 seconds into an hour, after which the opening minute is absent.
    When: The remaining minutes arrive live and the hour settles.
    Then: The live path emits no truncated bar and the stored full hour is sent once.
    """
    publisher, send = _live_hour_publisher()
    aggregator = cast(CandleAggregator, publisher._candle_aggregator)
    with freeze_time(HOUR) as clock:
        aggregator.fold(replace(_hour_minute(0), interval_begin=HOUR - timedelta(minutes=2)))
        aggregator.fold(replace(_hour_minute(0), interval_begin=HOUR - timedelta(minutes=1)))
        clock.move_to(HOUR + timedelta(seconds=25))
        publisher._suspend_candle_synthesis_across_break()
        assert HOUR_KEY in publisher._voided_candle_windows
        live: list[tuple[str, CandleUpdate]] = []
        for index in range(1, 60):
            live += aggregator.fold(_hour_minute(index))
        clock.move_to(_settled())
        live += aggregator.flush(_settled())
        assert HOUR not in [bar.interval_begin for _label, bar in live]
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    sent = [call.args[1].open_at for call in send.await_args_list]
    assert sent.count(HOUR) == 1


@pytest.mark.parametrize("builder_kept", [True, False])
def test_stream_break_voids_the_opening_window_only_without_its_builder(
    builder_kept: bool,
) -> None:
    """A discard loses queued bars, while a rebuilt builder also loses the open minute.

    Given: An hour that opened 25 seconds ago.
    When: The stream reports a break that kept or rebuilt the trade builder.
    Then: The new hour stays with the live path only when the builder was kept.
    """
    publisher, _send = _live_hour_publisher()
    aggregator = cast(CandleAggregator, publisher._candle_aggregator)
    brk = TradeCandleBreak(
        reason=next(iter(TradeCandleBreakReason)),
        generation=1,
        lost_bars=0,
        lost_from=None,
        lost_through=None,
        builder_kept=builder_kept,
        arm_after=None,
    )
    with freeze_time(HOUR + timedelta(seconds=25)):
        aggregator.fold(replace(_hour_minute(0), interval_begin=HOUR - timedelta(minutes=1)))
        publisher._handle_trade_candle_break(brk)
    assert (HOUR_KEY in publisher._voided_candle_windows) is not builder_kept


@pytest.mark.asyncio
@pytest.mark.parametrize("dropped", [False, True])
async def test_repair_is_skipped_when_it_changed_while_queued(dropped: bool) -> None:
    """A repair waiting for a slot must not run on a request that no longer stands.

    Given: A due repair selected before a late correction changed or dropped it.
    When: The repair finally gets its worker slot.
    Then: It reads nothing and sends nothing.
    """
    publisher, send = _live_hour_publisher()
    with freeze_time(HOUR + timedelta(minutes=31)) as clock:
        publisher._schedule_voided_candle_recoveries([HOUR_KEY])
        clock.move_to(_settled())
        entries = publisher._due_candle_repair_groups()[("BTC-USD", HOUR)]
        if dropped:
            publisher._drop_pending_candle_repair(HOUR_KEY)
        else:
            publisher._pending_candle_repairs[HOUR_KEY].required_sequence = 7
        results = await publisher._repair_candle_group(
            entries, ExchangeEnum.KRAKEN, asyncio.Semaphore(1)
        )
    assert results == []
    assert (HOUR_KEY in publisher._pending_candle_repairs) is not dropped
    cast(MagicMock, publisher.repository).get_candles.assert_not_awaited()
    send.assert_not_awaited()


def test_native_mode_resumes_at_the_break_itself() -> None:
    """Only the trade builder discards the interrupted minute.

    Given: A publisher in native candle mode.
    When: A feed break asks when live minutes are whole again.
    Then: The answer is the current instant.
    """
    publisher, _send = _live_hour_publisher()
    publisher.settings.spot_candle_source = "native"
    with freeze_time(HOUR):
        assert publisher._feed_break_resume_at() == HOUR


def test_recovery_deadlines_survive_reregistration_and_a_longer_grace() -> None:
    """A second break keeps a later backoff, and a longer settle still has a timer.

    Given: A pending recovery with a retry deadline later than its settled close.
    When: Another break registers it again, then the settle grace grows past the deadline.
    Then: The backoff is kept, and the unready window arms another wake-up.
    """
    publisher, _send = _live_hour_publisher()
    with freeze_time(HOUR + timedelta(minutes=31)) as clock:
        publisher._schedule_voided_candle_recoveries([HOUR_KEY])
        pending = publisher._pending_candle_repairs[HOUR_KEY]
        pending.retry_at += 5.0
        deadline = pending.retry_at
        publisher._schedule_voided_candle_recoveries([HOUR_KEY])
        assert publisher._pending_candle_repairs[HOUR_KEY].retry_at == deadline
        clock.move_to(_settled())
        with patch.object(publisher, "_candle_flush_grace_seconds", return_value=120.0):
            assert publisher._due_candle_repair_groups() == {}
        assert publisher._next_candle_repair_at < float("inf")


def test_expired_recovery_claims_are_forgotten() -> None:
    """Claims of windows that are no longer news do not accumulate.

    Given: A claim for an hour that closed long ago.
    When: A later break claims another hour.
    Then: Only the later claim remains.
    """
    publisher, _send = _live_hour_publisher()
    later = _CandleRepairKey("BTC-USD", "1h", HOUR + timedelta(hours=2))
    with freeze_time(HOUR + timedelta(minutes=31)) as clock:
        publisher._schedule_voided_candle_recoveries([HOUR_KEY])
        clock.move_to(HOUR + timedelta(hours=2, minutes=5))
        publisher._schedule_voided_candle_recoveries([later])
    assert publisher._voided_candle_windows == {later}


@pytest.mark.asyncio
@pytest.mark.parametrize("break_s", [20, 70])
async def test_hour_published_live_is_not_repeated_after_a_reconnect_and_repair(
    break_s: int,
) -> None:
    """A reconnect just after the close never doubles an hour that was sent live.

    Given: An hour the live roll-up sealed and sent on the bus.
    When: A reconnect follows within or after the next hour's first minute, and a
        catchup repair of the finished hour then commits.
    Then: The repair writes its row but the bus carries exactly one frame.
    """
    publisher, send = _live_hour_publisher()
    publisher._resolve_live_candle_public_id = AsyncMock(return_value=OTHER_INSTRUMENT_ID)
    aggregator = cast(CandleAggregator, publisher._candle_aggregator)
    with freeze_time(HOUR) as clock:
        for index in range(60):
            assert aggregator.fold(_hour_minute(index)) == []
        clock.move_to(HOUR_END + timedelta(seconds=12))
        sealed = aggregator.flush(HOUR_END + timedelta(seconds=12))
        assert [(label, bar.interval_begin) for label, bar in sealed] == [("1h", HOUR)]
        await publisher._publish_synthesized_candle(sealed[0][1], ExchangeEnum.KRAKEN, "1h")
        send.assert_awaited_once()
        clock.move_to(HOUR_END + timedelta(seconds=break_s))
        publisher._suspend_candle_synthesis_across_break()
        assert HOUR_KEY not in publisher._voided_candle_windows
        clock.move_to(HOUR_END + timedelta(seconds=300))
        publisher._schedule_seeded_incomplete_candle_repair_key(
            HOUR_KEY,
            frozenset(HOUR + timedelta(minutes=index) for index in range(60)),
            historical_only=True,
        )
        await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
    assert HOUR_KEY not in publisher._pending_candle_repairs
    repository = cast(MagicMock, publisher.repository)
    repository.commit_repaired_synthesized_candle.assert_awaited_once()
    send.assert_awaited_once()


@pytest.mark.parametrize(
    "symbol,strategy,protected",
    [
        ("BTC-EUR", frozenset(), True),
        ("SOL-EUR", frozenset({"SOL-EUR"}), True),
        ("FWOG-EUR", frozenset(), False),
    ],
)
def test_kraken_protects_strategy_and_priority_repair_keys(
    symbol: str, strategy: frozenset[str], protected: bool
) -> None:
    """A full repair queue keeps the windows of strategy and catchup priority symbols.

    Given: A strategy roster and the catchup's priority symbols.
    When: A repair key's protection is read.
    Then: Strategy and priority symbols are protected, others are not.
    """
    publisher, _send = _live_hour_publisher()
    publisher._strategy_symbols = _KrakenStrategySymbols(symbols=strategy)
    key = _CandleRepairKey(symbol, "1h", HOUR)
    assert publisher._candle_repair_key_protected(key) is protected


@pytest.mark.asyncio
async def test_roster_refresh_protects_windows_queued_before_the_strategy_started() -> None:
    """A roster refresh reclassifies queued repairs, and an unchanged roster leaves the index alone.

    Given: A voided window of a symbol no strategy reads yet, queued as unprotected.
    When: The roster refresh finds a strategy reading that symbol, then finds it again.
    Then: The window leaves the unprotected index, and the repeat refresh keeps the same index.
    """
    publisher, _send = _live_hour_publisher()
    key = _CandleRepairKey("ZZZ-USD", "1h", HOUR)
    publisher._recover_voided_candle_windows([key])
    assert key in publisher._unprotected_candle_repairs
    read = AsyncMock(return_value={"market.kraken.ZZZ-USD.candles.1h"})
    with patch("snapper.messaging.publishers.kraken.list_running_strategy_inputs", read):
        await publisher._refresh_strategy_symbols()
        index = publisher._unprotected_candle_repairs
        await publisher._refresh_strategy_symbols()
    assert key in publisher._pending_candle_repairs
    assert key not in index
    assert publisher._unprotected_candle_repairs is index


@pytest.mark.parametrize(
    ("subscription", "first"),
    [
        ({"channel": "trade", "symbol": ["BTC/EUR"]}, True),
        ({"channel": "trade", "symbol": ["FWOG/EUR", "SOL/EUR"]}, True),
        ({"channel": "trade", "symbol": ["FWOG/EUR"]}, False),
        ({"channel": "trade", "symbol": ["NOPE/EUR"]}, False),
        ({"channel": "trade", "symbol": "BTC/EUR"}, False),
        ({"channel": "heartbeat"}, False),
    ],
)
def test_kraken_replays_priority_and_strategy_streams_first(
    subscription: dict[str, object], first: bool
) -> None:
    """Priority and strategy streams lead a reconnect replay; others and unknowns do not.

    Given: A publisher whose strategies read SOL-EUR and a broad Kraken prefix.
    When: The replay asks whether a cached subscription goes first.
    Then: BTC-EUR and SOL-EUR streams do; thin, unknown and malformed entries do not.
    """
    publisher, _send = _live_hour_publisher()
    publisher._strategy_symbols = _KrakenStrategySymbols(
        frozenset({"SOL-EUR"}), ("market.kraken.",)
    )
    known = {"BTC/EUR": "BTC-EUR", "FWOG/EUR": "FWOG-EUR", "SOL/EUR": "SOL-EUR"}

    def to_native(wire: str) -> str:
        """Map the test's wire symbols and reject any other."""
        if wire not in known:
            raise ValueError(wire)
        return known[wire]

    with patch("snapper.messaging.publishers.kraken.kraken_websocket_to_native", to_native):
        assert publisher._replay_subscription_first(subscription) is first


def test_kraken_withdraws_only_the_broken_connections_trade_streams() -> None:
    """Only the trade symbols of the broken connection are handed to the client.

    Given: A publisher whose broken connection carried trade, ticker and malformed entries.
    When: The replay names that connection's subscriptions.
    Then: The client is asked to await exactly the listed trade symbols.
    """
    publisher, _send = _live_hour_publisher()
    client = MagicMock(spec=["await_trade_replay"])
    client.await_trade_replay.return_value = 2
    publisher._exchange_client = client
    publisher._await_subscription_replay(
        [
            {"channel": "trade", "symbol": ["ETH/EUR", "SOL/EUR"]},
            {"channel": "ticker", "symbol": ["BTC/EUR"]},
            {"channel": "trade", "symbol": "XRP/EUR"},
        ]
    )
    client.await_trade_replay.assert_called_once_with(["ETH/EUR", "SOL/EUR"])


def test_kraken_await_replay_without_a_client_is_a_no_op() -> None:
    """A publisher whose client is gone does nothing.

    Given: A publisher without an exchange client.
    When: The replay names a broken connection's subscriptions.
    Then: Nothing raises.
    """
    publisher, _send = _live_hour_publisher()
    publisher._exchange_client = None
    publisher._await_subscription_replay([{"channel": "trade", "symbol": ["ETH/EUR"]}])


@pytest.mark.parametrize(("source", "required"), [("trade_built", True), ("native", False)])
def test_kraken_requires_a_full_grid_only_for_trade_built_spot(source: str, required: bool) -> None:
    """Higher-timeframe bars need a full minute grid only where the 1m plane states quiet minutes.

    Given: A publisher in trade-built or native candle mode.
    When: Its aggregator is configured.
    Then: Full-grid mode is required only in trade-built mode.
    """
    publisher, _send = _live_hour_publisher()
    publisher.settings.spot_candle_source = source
    aggregator = MagicMock(spec=["require_full_grid"])
    publisher._configure_candle_grid(aggregator)
    assert aggregator.require_full_grid.called is required


def test_kraken_counts_a_minute_only_inside_the_live_stretch() -> None:
    """A minute counts only from the first whole minute after the stream became live.

    Given: ETH-EUR live since 10:20:45, an unknown pair and a missing client.
    When: Minutes are checked.
    Then: 10:20 does not count, 10:21 does, and the other cases never do.
    """
    publisher, _send = _live_hour_publisher()
    publisher._exchange_client = None
    assert not publisher._trade_minute_is_live("ETH-EUR", int(HOUR.timestamp()))
    client = MagicMock(spec=["trade_live_since"])
    since = HOUR.replace(minute=20, second=45).timestamp()
    client.trade_live_since.side_effect = lambda wire: since if wire == "ETH/EUR" else None
    publisher._exchange_client = client
    ten_twenty = int(HOUR.replace(minute=20).timestamp())
    known = {"ETH-EUR": "ETH/EUR", "SOL-EUR": "SOL/EUR"}

    def to_wire(symbol: str) -> str:
        """Map the test's native symbols and reject any other."""
        if symbol not in known:
            raise ValueError(symbol)
        return known[symbol]

    with patch("snapper.messaging.publishers.kraken.native_to_kraken_websocket", to_wire):
        assert not publisher._trade_minute_is_live("ETH-EUR", ten_twenty)
        assert publisher._trade_minute_is_live("ETH-EUR", ten_twenty + 60)
        assert not publisher._trade_minute_is_live("SOL-EUR", ten_twenty + 60)
        assert not publisher._trade_minute_is_live("NOPE-EUR", ten_twenty + 60)


def test_kraken_routes_grid_voids_to_voided_recovery() -> None:
    """A live window that closed without a full grid is queued for repair.

    Given: A full-grid aggregator whose 10:00 hour misses one minute.
    When: The aggregator's repair signals are drained.
    Then: The hour is handed to voided-window recovery.
    """
    publisher, _send = _live_hour_publisher()
    aggregator = CandleAggregator(["1h"], live_epoch=HOUR)
    aggregator.require_full_grid(lambda _symbol, _minute: True, lambda: True)
    publisher._candle_aggregator = aggregator
    for minute in [*range(37), *range(38, 60)]:
        aggregator.fold(_minute_bar(HOUR + timedelta(minutes=minute)))
    aggregator.fold(_minute_bar(HOUR + timedelta(minutes=60)))
    aggregator.fold(_minute_bar(HOUR + timedelta(minutes=61)))
    recover = MagicMock()
    publisher._recover_voided_candle_windows = recover
    publisher._drain_aggregator_repair_signals()
    recover.assert_called_once_with([_CandleRepairKey("BTC-EUR", "1h", HOUR)])


def _minute_bar(begin: datetime) -> CandleUpdate:
    """Build one complete BTC-EUR 1m bar starting at ``begin``."""
    return CandleUpdate("BTC-EUR", 10.0, 12.0, 9.0, 11.0, 10.5, 7, 3.25, begin, 60)


def test_kraken_queues_grid_voids_by_history_eligibility_not_priority() -> None:
    """A withheld window is queued when its minutes can be fetched, priority or not.

    Given: A trade_built publisher and grid voids for an ordinary pair with
        history and for a product without a REST history identity.
    When: Voided-window recovery admits them.
    Then: Only the pair with history reaches the repair schedule.
    """
    publisher, _send = _live_hour_publisher()
    schedule = MagicMock()
    publisher._schedule_voided_candle_recoveries = schedule
    keys = [
        _CandleRepairKey("ADA-EUR", "1h", HOUR),
        _CandleRepairKey("NOHIST-EUR", "1h", HOUR),
    ]
    with patch(
        "snapper.messaging.publishers.kraken.has_kraken_candle_history_identity",
        lambda symbol: symbol != "NOHIST-EUR",
    ):
        publisher._recover_voided_candle_windows(keys)
    schedule.assert_called_once_with([keys[0]])


def test_kraken_dark_resubscribe_without_a_reconnect_withholds_only_the_dark_windows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The 11:48 case end to end: a dark re-subscribe on a live socket.

    Given: ETH-EUR live and trading every minute from 11:40 on a real tracker,
        claimed for dark recovery at 11:48:10 and ACKed again at 11:52:30.
    When: Its minutes are folded into a full-grid 5m aggregator through the publisher.
    Then: 11:40 closes complete, 11:45 and 11:50 are withheld for repair, and
        11:55 closes complete again; nothing else is published.
    """
    clock = {"wall": 0.0}
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges._subscription_health.time.time", lambda: clock["wall"]
    )
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges._subscription_health.time.monotonic",
        lambda: clock["wall"],
    )
    publisher, _send = _live_hour_publisher()
    client = KrakenExchangeClient(api_key="k", api_secret="s")
    client._health_tracker = SubscriptionHealthTracker(
        data_stale_threshold_s=60.0,
        dark_recovery_threshold_multiplier=1.0,
        dark_recovery_channels=frozenset({"trade"}),
    )
    tracker = client._health_tracker
    publisher._exchange_client = client
    start = HOUR.replace(hour=11, minute=40)
    clock["wall"] = start.timestamp() - 30.0
    tracker.mark_confirmed("trade", "ETH/EUR")
    aggregator = CandleAggregator(["5m"], live_epoch=HOUR)
    aggregator.require_full_grid(publisher._trade_minute_is_live, lambda: True)
    published: list[str] = []

    def fold(minute: int) -> None:
        """Fold one ETH-EUR minute at its own wall time."""
        begin = start + timedelta(minutes=minute)
        clock["wall"] = begin.timestamp() + 5.0
        if minute <= 7 or minute >= 13:
            tracker.mark_data_seen("trade", "ETH/EUR")
        bar = replace(_minute_bar(begin), symbol="ETH-EUR")
        for label, closed in aggregator.fold(bar):
            published.append(f"{label} {closed.interval_begin:%H:%M}")

    with patch(
        "snapper.messaging.publishers.kraken.native_to_kraken_websocket",
        lambda symbol: symbol.replace("-", "/"),
    ):
        for minute in range(8):
            fold(minute)
        clock["wall"] = (start + timedelta(minutes=8, seconds=10)).timestamp()
        entry = next(e for e in tracker.list_due_dark_recovery() if e.symbol == "ETH/EUR")
        assert tracker.mark_dark_recovery("trade", "ETH/EUR", expected=entry)
        clock["wall"] = (start + timedelta(minutes=12, seconds=30)).timestamp()
        tracker.mark_confirmed("trade", "ETH/EUR")
        for minute in range(13, 22):
            fold(minute)
    voids = [f"{tf} {begin:%H:%M}" for _symbol, tf, begin in aggregator.pop_grid_voids()]
    assert published == ["5m 11:40", "5m 11:55"]
    assert voids == ["5m 11:45", "5m 11:50"]


def test_kraken_grid_needs_a_running_flat_emitter() -> None:
    """Switching minute completion on after startup does not turn on an unfillable grid.

    Given: A trade_built publisher with minute completion switched on.
    When: The grid predicate is read without an emitter, then with one.
    Then: It is off without the emitter and on with it.
    """
    publisher, _send = _live_hour_publisher()
    publisher._minute_completion_active = lambda: True
    publisher._minute_emitter = None
    assert not publisher._minute_grid_active()
    publisher._minute_emitter = MagicMock()
    assert publisher._minute_grid_active()


DARK_HOUR = datetime(2026, 12, 16, 11, 0, tzinfo=UTC)
DARK_SYMBOLS = {"ETH-EUR": ETH, "BTC-EUR": BTC}


def _dark_minute(minute: int, second: int = 0) -> datetime:
    """Return 11:00 plus the given minutes and seconds on the dark-subscription day."""
    return DARK_HOUR + timedelta(minutes=minute, seconds=second)


def _dark_price(symbol: str, begin: datetime) -> float:
    """Return the one trade price of a symbol's minute, shared by live and native history."""
    return (3000.0 if symbol == "ETH-EUR" else 90000.0) + begin.minute


def _dark_native(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
    """Serve the venue's closed minutes of one symbol: one trade in every minute."""
    begin = max(start, _dark_minute(40))
    bars: list[CandleUpdate] = []
    while begin < end:
        price = _dark_price(symbol, begin)
        bars.append(CandleUpdate(symbol, price, price, price, price, price, 1, 0.5, begin, 60))
        begin += timedelta(minutes=1)
    return bars


class _DarkFeed:
    """Drive real trade frames, the real builder, the writer path and the real catchup."""

    def __init__(
        self,
        publisher: KrakenMarketDataPublisher,
        client: KrakenExchangeClient,
        clock: FrozenDateTimeFactory,
    ) -> None:
        """Bind the feed to its publisher, exchange client and frozen clock."""
        self.publisher = publisher
        self.client = client
        self.clock = clock
        self.trade_id = 0
        self.callbacks: list[tuple[str, datetime, datetime, frozenset[datetime]]] = []
        native = MagicMock(spec=KrakenExchangeClient)
        native.get_closed_1m_candles = AsyncMock(side_effect=_dark_native)
        self.worker = KrakenCandleCatchup(
            cast(SQLAlchemyRepository, publisher.repository),
            native,
            CatchupCallbacks(
                symbols=lambda: list(DARK_SYMBOLS),
                resolve=publisher._ensure_instrument,
                committed=self.committed,
                active=lambda: True,
                tracker=publisher._tracker,
                insert_missing=publisher._insert_catchup_candle_rows,
                correct_zero=publisher._correct_catchup_candle_rows,
            ),
        )

    async def committed(
        self, symbol: str, start: datetime, end: datetime, changed: frozenset[datetime]
    ) -> None:
        """Record each successful catchup callback and hand it to the publisher."""
        self.callbacks.append((symbol, start, end, changed))
        await self.publisher._reconcile_catchup_repairs(symbol, start, end, changed)

    async def replay_callbacks(self) -> None:
        """Deliver every recorded catchup callback again, then run due repairs twice."""
        for symbol, start, end, changed in list(self.callbacks):
            await self.publisher._reconcile_catchup_repairs(symbol, start, end, changed)
        await self.publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        await self.publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)

    def trade(self, symbol: str, at: datetime) -> None:
        """Deliver one raw trade frame of a symbol through the real adapter at its time."""
        self.clock.move_to(at)
        self.trade_id += 1
        frame = {
            "symbol": symbol.replace("-", "/"),
            "side": "buy",
            "price": _dark_price(symbol, at.replace(second=0)),
            "qty": 0.5,
            "ord_type": "market",
            "trade_id": self.trade_id,
            "timestamp": at.strftime("%Y-%m-%dT%H:%M:%S.000000Z"),
        }
        self.client._handle_trade_data([frame])

    async def minute(self, minute: int, symbols: tuple[str, ...]) -> None:
        """Trade the given symbols at 20 s past a minute, publish what closed and the mark, store it.

        The completion mark certifying every earlier minute follows the bars, as
        the trade-built stream delivers it when minute completion is on.
        """
        now = _dark_minute(minute, 20)
        for symbol in symbols:
            self.trade(symbol, now)
        items: list[CandleUpdate | TradeCandleMark] = [
            *self.client._trade_built_candle_builder.pop_completed(now),
            TradeCandleMark(through=_dark_minute(minute), generation=0, produced_at=now),
        ]
        for item in items:
            await self.publisher._handle_candle_stream_item(
                item, ExchangeEnum.KRAKEN, "kraken", "1m"
            )
        batch: list[CandleUpsertRow] = []
        queue = self.publisher._candle_write_queue
        while not queue.empty():
            batch.append(queue.get_nowait())
        await self.publisher._flush_candle_writer_batch(batch)

    async def catch_up(self, minute: int) -> None:
        """Commit native history at 30 s past a minute, then run due repairs twice."""
        self.clock.move_to(_dark_minute(minute, 30))
        await self.worker.run_pass()
        self.clock.move_to(_dark_minute(minute, 50))
        await self.publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        await self.publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)

    async def go_dark_and_return(self) -> None:
        """Claim ETH/EUR dark at 11:48:30, re-ACK it at 11:52:30 and trade at 11:52:40."""
        tracker = self.client._health_tracker
        self.clock.move_to(_dark_minute(48, 30))
        await self.client._recover_dark_subscriptions(tracker)
        for minute in (49, 50, 51, 52):
            await self.minute(minute, ("BTC-EUR",))
        self.clock.move_to(_dark_minute(52, 30))
        tracker.mark_confirmed("trade", "ETH/EUR")
        self.trade("ETH-EUR", _dark_minute(52, 40))


async def _stored(
    repository: SQLAlchemyRepository, symbol: str, timeframe: str
) -> list[tuple[str, datetime, int, bool]]:
    """Return every stored version of a symbol's timeframe as (label, open, trades, current).

    A version counts as current only while it is the open revision and stored complete.
    """
    async with repository.session() as session:
        rows = (
            await session.execute(
                select(Candle)
                .where(Candle.instrument_public_id == DARK_SYMBOLS[symbol])
                .where(Candle.timeframe == timeframe)
                .order_by(Candle.open_at, Candle.timestamp)
            )
        ).scalars()
        return [
            (
                f"{row.open_at:%H:%M}",
                row.open_at,
                int(row.trades or 0),
                row.known_to == KNOWN_TO_MAX and bool(row.complete),
            )
            for row in rows
        ]


async def _stored_ids(repository: SQLAlchemyRepository, symbol: str) -> dict[str, str]:
    """Return the public ID of each current complete 5m bar of a symbol, by window label."""
    async with repository.session() as session:
        rows = (
            await session.execute(
                select(Candle)
                .where(Candle.instrument_public_id == DARK_SYMBOLS[symbol])
                .where(Candle.timeframe == "5m")
                .where(Candle.known_to == KNOWN_TO_MAX)
                .where(Candle.complete.is_(True))
            )
        ).scalars()
        return {f"{row.open_at:%H:%M}": str(row.public_id) for row in rows}


def _dark_wire_to_native(symbol: str) -> str:
    """Map a test wire symbol to its native form without the symbol catalog."""
    return symbol.replace("/", "-")


def _dark_publisher(
    repository: SQLAlchemyRepository,
    announced: list[str],
    frames: dict[str, tuple[bool, str]],
    monkeypatch: pytest.MonkeyPatch,
) -> KrakenMarketDataPublisher:
    """Build a full-grid trade-built publisher on real storage that records its 5m frames."""
    publisher, _send = _live_hour_publisher()
    publisher.repository = repository
    publisher._ensure_instrument = AsyncMock(side_effect=DARK_SYMBOLS.get)
    original = publisher._publish_message

    async def spy(topic: str, message: object) -> object:
        """Record each 5m frame and forward it to the real publish path."""
        if topic.endswith(".candles.5m"):
            begin = cast(datetime, getattr(message, "open_at"))
            label = f"{topic.split('.')[2]} {begin:%H:%M}"
            announced.append(label)
            frames[label] = (bool(getattr(message, "complete")), str(getattr(message, "public_id")))
        return await original(topic, message)

    monkeypatch.setattr(publisher, "_publish_message", spy)
    client = KrakenExchangeClient(api_key="k", api_secret="s")
    client._trade_built_candles_enabled = True
    client._health_tracker = SubscriptionHealthTracker(
        data_stale_threshold_s=60.0,
        dark_recovery_threshold_multiplier=1.0,
        retry_subscribe_spacing_s=0.0,
        dark_recovery_channels=frozenset({"trade"}),
    )
    for wire in ("ETH/EUR", "BTC/EUR"):
        client._health_tracker.mark_confirmed("trade", wire)
    monkeypatch.setattr(client, "_rate_limited_retry_subscribe", AsyncMock())
    publisher._exchange_client = client
    aggregator = CandleAggregator(["5m"], live_epoch=_dark_minute(35))
    aggregator.require_full_grid(publisher._trade_minute_is_live, lambda: True)
    publisher._candle_aggregator = aggregator
    monkeypatch.setattr(publisher, "_completion_follows_consumer", lambda: True)
    monkeypatch.setattr(publisher, "_current_trade_candle_generation", lambda: 0)
    monkeypatch.setattr(publisher, "_max_consumer_lag_seconds", lambda: 0.0)
    return publisher


@pytest.mark.asyncio
async def test_dark_resubscribe_repairs_each_withheld_window_once_in_real_storage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A dark re-subscribe without a reconnect ends in one repaired bar per window.

    Given: ETH-EUR and BTC-EUR trading every minute through the real adapter,
        builder, publisher, writer and a real SQLite store; ETH-EUR is claimed
        dark at 11:48:30, re-ACKed at 11:52:30 and trades at 11:52:40.
    When: The live path runs to 12:02 while the real catchup commits history at
        11:54:30, 11:56:30 and 11:57:30, each followed by two repair rounds, and
        every successful catchup callback is then delivered again.
    Then: ETH-EUR 11:48 to 11:52 never reach storage live; BTC-EUR's windows are
        stored and announced live before any catchup; every 5m window of both
        symbols is stored once, complete, from all five minutes, and announced
        exactly once, the repaired ETH-EUR bars as complete with their stored ID;
        the replayed callbacks announce nothing.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'dark.db'}")
    await repository.create_all()
    for symbol, instrument in DARK_SYMBOLS.items():
        await seed_instrument(repository, instrument, symbol, None)
    announced: list[str] = []
    frames: dict[str, tuple[bool, str]] = {}
    with (
        freeze_time_around_running_loop(_dark_minute(39, 30)) as clock,
        patch(
            "snapper.messaging.publishers.kraken.native_to_kraken_websocket",
            lambda symbol: symbol.replace("-", "/"),
        ),
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken.kraken_websocket_to_native",
            _dark_wire_to_native,
        ),
        patch(
            "snapper.infrastructure.exchanges.adapters.kraken.kraken_websocket_to_native",
            _dark_wire_to_native,
        ),
    ):
        publisher = _dark_publisher(repository, announced, frames, monkeypatch)
        feed = _DarkFeed(publisher, cast(KrakenExchangeClient, publisher._exchange_client), clock)
        for minute in range(39, 48):
            await feed.minute(minute, tuple(DARK_SYMBOLS))
        await feed.minute(48, ("BTC-EUR",))
        await feed.go_dark_and_return()
        for minute in range(53, 63):
            await feed.minute(minute, tuple(DARK_SYMBOLS))
            if minute == 53:
                withheld_live = [row[0] for row in await _stored(repository, "ETH-EUR", "1m")]
            if minute == 54:
                btc_45_live = (
                    [row[0] for row in await _stored(repository, "BTC-EUR", "5m")],
                    "BTC-EUR 11:45" in announced,
                )
            if minute == 56:
                btc_50_live = (
                    [row[0] for row in await _stored(repository, "BTC-EUR", "5m")],
                    "BTC-EUR 11:50" in announced,
                )
            if minute in (54, 56, 57):
                await feed.catch_up(minute)
        before_replay = list(announced)
        await feed.replay_callbacks()
        eth = await _stored(repository, "ETH-EUR", "5m")
        btc = await _stored(repository, "BTC-EUR", "5m")
        eth_ids = await _stored_ids(repository, "ETH-EUR")
    await repository.engine.dispose()
    assert feed.callbacks
    assert announced == before_replay
    assert btc_45_live == (["11:40", "11:45"], True)
    assert btc_50_live == (["11:40", "11:45", "11:50"], True)
    for window in ("11:45", "11:50"):
        assert frames[f"ETH-EUR {window}"] == (True, eth_ids[window])
    assert withheld_live == [f"11:{minute}" for minute in range(40, 48)]
    expected = [(label, 5, True) for label in ("11:40", "11:45", "11:50", "11:55")]
    assert [(label, trades, current) for label, _, trades, current in eth] == expected
    assert [(label, trades, current) for label, _, trades, current in btc] == expected
    assert sorted(announced) == sorted(
        f"{symbol} 11:{minute}" for symbol in DARK_SYMBOLS for minute in (40, 45, 50, 55)
    )


@pytest.mark.asyncio
async def test_kraken_recovers_priority_and_exact_strategy_trade_streams_early() -> None:
    """A roster refresh lists the priority and exact strategy symbols for early recovery.

    Given: A publisher with a client and a roster read naming SOL-EUR and a broad prefix.
    When: The roster is refreshed.
    Then: The client gets the priority symbols plus SOL-EUR, and nothing from the prefix.
    """
    publisher, _send = _live_hour_publisher()
    client = MagicMock()
    publisher._exchange_client = client
    read = AsyncMock(return_value={"market.kraken.SOL-EUR.candles.1h", "market.kraken."})
    with patch("snapper.messaging.publishers.kraken.list_running_strategy_inputs", read):
        await publisher._refresh_strategy_symbols()
    client.set_fast_trade_dark_recovery.assert_called_once_with(
        frozenset(CatchupPolicy.priority_symbols) | {"SOL-EUR"}
    )


def test_kraken_early_recovery_waits_for_a_client() -> None:
    """Without a client there is nothing to configure yet.

    Given: A publisher before its client exists.
    When: Early recovery is applied.
    Then: Nothing fails.
    """
    publisher, _send = _live_hour_publisher()
    publisher._exchange_client = None
    publisher._apply_fast_dark_recovery()


@pytest.mark.asyncio
async def test_eth_eur_heals_over_five_hour_gap_without_running_strategy() -> None:
    """Include ETH-EUR in default priority catchup so >5h gaps heal without a running strategy.

    Given: A 1,500-symbol wildcard roster containing ETH-EUR with no running strategy
        and a missing ETH-EUR minute 5 hours 5 minutes before the closed horizon.
    When: Three default regular passes run.
    Then: ETH-EUR is visited within three passes using the 719-minute priority lookback,
        commits the >5h-old candle, and notifies repair.
    """
    fixture = _Fixture()
    fixture.symbols = [f"ALT{i:04}-USD" for i in range(1500)] + list(CatchupPolicy.priority_symbols)
    horizon = NOW.replace(second=0)
    stale_open = horizon - timedelta(minutes=305)
    stale_candle = replace(_candle(symbol="ETH-EUR"), interval_begin=stale_open)

    async def fetch(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        """Return a >5h-old ETH-EUR candle only when requested inside the window."""
        if symbol == "ETH-EUR" and start <= stale_open < end:
            return [stale_candle]
        return []

    fixture.client.get_closed_1m_candles.side_effect = fetch
    fixture.repository.insert_missing_candles.side_effect = lambda rows: list(rows)
    worker = fixture.worker()
    for _ in range(3):
        await worker.run_pass()
    eth_calls = [
        call
        for call in fixture.client.get_closed_1m_candles.call_args_list
        if call.args[0] == "ETH-EUR"
    ]
    assert len(eth_calls) == 1
    assert eth_calls[0].args == ("ETH-EUR", horizon - timedelta(minutes=719), horizon)
    fixture.repository.insert_missing_candles.assert_awaited_once()
    assert fixture.repository.insert_missing_candles.call_args.args[0][0]["open_at"] == stale_open
    fixture.committed.assert_awaited_once_with(
        "ETH-EUR", horizon - timedelta(minutes=719), horizon, frozenset({stale_open})
    )


@pytest.mark.asyncio
async def test_valuation_pairs_are_served_within_six_passes_on_a_wildcard_roster() -> None:
    """Pairs late in the alphabet do not wait for the roster sweep to heal.

    Given: A 1,500-symbol wildcard roster with every default priority pair and no strategy.
    When: Six default regular passes run.
    Then: Each priority pair, the stablecoin pairs, XRP-USD and SOL-USD included, is
        requested with the 719-minute lookback before the first one comes round again.
    """
    fixture = _Fixture()
    pairs = CatchupPolicy.priority_symbols
    assert {"USDC-EUR", "USDC-USD", "USDT-EUR", "USDT-USD", "XRP-USD", "SOL-USD"} <= set(pairs)
    fixture.symbols = [f"ALT{i:04}-USD" for i in range(1500)] + list(pairs)
    fixture.client.get_closed_1m_candles.return_value = []
    worker = fixture.worker()
    for _ in range(6):
        await worker.run_pass()
    horizon = NOW.replace(second=0)
    served = [
        call.args
        for call in fixture.client.get_closed_1m_candles.call_args_list
        if call.args[0] in pairs
    ]
    assert served == [
        (pair, horizon - timedelta(minutes=719), horizon) for pair in (*pairs, pairs[0])
    ]


def test_eth_eur_receives_priority_reconnect_replay_dark_recovery_and_repair_protection() -> None:
    """Protect ETH-EUR across reconnect replay, fast dark recovery, and repair eviction.

    Given: A Kraken publisher with no running strategies cached.
    When: Reconnect replay ordering, fast dark recovery, and repair protection are checked.
    Then: ETH-EUR is included through the default catchup priority pool.
    """
    publisher, _send = _live_hour_publisher()
    client = MagicMock()
    publisher._exchange_client = client
    publisher._apply_fast_dark_recovery()
    assert "ETH-EUR" in CatchupPolicy.priority_symbols
    assert "ETH-EUR" in client.set_fast_trade_dark_recovery.call_args.args[0]
    assert publisher._candle_repair_key_protected(_CandleRepairKey("ETH-EUR", "1h", START))
    with patch(
        "snapper.messaging.publishers.kraken.kraken_websocket_to_native",
        lambda wire: wire.replace("/", "-"),
    ):
        assert publisher._replay_subscription_first({"channel": "trade", "symbol": ["ETH/EUR"]})


@pytest.mark.asyncio
async def test_held_pairs_join_every_priority_path(
    _valuation_symbols_read: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A pair that values a holding is treated like the fixed valuation pairs.

    Given: A queued repair for a pair that is not on the fixed list.
    When: The lookup says that this pair values a holding.
    Then: Its repair is protected, and its stream recovers early and is replayed first.
    """
    publisher, _send = _live_hour_publisher()
    publisher.symbols = ["ADA-USD", "BTC-USD"]
    monkeypatch.setattr(
        "snapper.messaging.publishers.kraken.kraken_websocket_to_native",
        lambda wire: wire.replace("/", "-"),
    )
    client = MagicMock()
    publisher._exchange_client = client
    key = _CandleRepairKey("ADA-USD", "1h", START)
    publisher._set_pending_candle_repair(key, _PendingCandleRepair())
    assert key in publisher._unprotected_candle_repairs
    subscription: dict[str, object] = {"channel": "trade", "symbol": ["ADA/USD"]}
    assert not publisher._replay_subscription_first(subscription)
    _valuation_symbols_read.return_value = ("ADA-USD", "USD-ADA", "BTC-USD")
    await publisher._refresh_valuation_symbols()
    await publisher._refresh_valuation_symbols()
    assert publisher._derived_valuation_symbols == ("ADA-USD",)
    assert key not in publisher._unprotected_candle_repairs
    assert publisher._replay_subscription_first(subscription)
    client.set_fast_trade_dark_recovery.assert_called_once_with(
        frozenset(CatchupPolicy.priority_symbols) | {"ADA-USD"}
    )


@pytest.mark.asyncio
async def test_failed_valuation_lookup_keeps_the_last_pairs(
    _valuation_symbols_read: AsyncMock,
) -> None:
    """A database fault neither drops known pairs nor repeats its warning.

    Given: A cached pair, followed by two failed lookups and one that finds nothing.
    When: Each lookup finishes.
    Then: The pair stays through the failures, one warning is logged, and success clears it.
    """
    publisher, _send = _live_hour_publisher()
    publisher.symbols = ["ADA-USD"]
    _valuation_symbols_read.side_effect = [("ADA-USD",), OSError(), OSError(), ()]
    with patch("snapper.messaging.publishers.kraken.logger.warning") as warning:
        for _ in range(3):
            await publisher._refresh_valuation_symbols()
            assert publisher._derived_valuation_symbols == ("ADA-USD",)
        await publisher._refresh_valuation_symbols()
    assert publisher._derived_valuation_symbols == ()
    warning.assert_called_once()


@pytest.mark.asyncio
async def test_held_pairs_are_limited_without_naming_them(
    _valuation_symbols_read: AsyncMock,
) -> None:
    """Many holdings cannot stretch the rotation, and the log does not reveal them.

    Given: Ten holdings that each need a pair of their own.
    When: The lookup runs twice.
    Then: The first eight pairs are kept, and one warning names no pair.
    """
    publisher, _send = _live_hour_publisher()
    held = [f"ALT{i}-USD" for i in range(10)]
    publisher.symbols = held
    _valuation_symbols_read.return_value = tuple(held)
    with patch("snapper.messaging.publishers.kraken.logger.warning") as warning:
        await publisher._refresh_valuation_symbols()
        await publisher._refresh_valuation_symbols()
    assert publisher._derived_valuation_symbols == tuple(held[:8])
    warning.assert_called_once()
    assert "ALT" not in str(warning.call_args)


@pytest.mark.asyncio
async def test_held_pairs_are_served_within_ten_passes_on_a_wildcard_roster() -> None:
    """The full set of fixed and held pairs rotates inside the P&L repair window.

    Given: A 1,500-symbol roster, the fixed pairs, eight held pairs and no strategy.
    When: Ten default regular passes run.
    Then: Every fixed and held pair is requested with the 719-minute lookback.
    """
    fixture = _Fixture()
    held = tuple(f"HELD{i}-USD" for i in range(8))
    pairs = (*CatchupPolicy.priority_symbols, *held)
    fixture.symbols = [f"ALT{i:04}-USD" for i in range(1500)] + list(pairs)
    fixture.client.get_closed_1m_candles.return_value = []
    worker = fixture.worker()
    worker._callbacks = replace(worker._callbacks, valuation_priority=lambda: held)
    for _ in range(10):
        await worker.run_pass()
    horizon = NOW.replace(second=0)
    served = [
        call.args
        for call in fixture.client.get_closed_1m_candles.call_args_list
        if call.args[0] in pairs
    ]
    start = horizon - timedelta(minutes=719)
    assert served == [(pair, start, horizon) for pair in (*pairs, pairs[0])]


@pytest.mark.asyncio
async def test_worker_reads_the_current_held_pairs(_valuation_symbols_read: AsyncMock) -> None:
    """The running worker sees a pair that was found after it started.

    Given: A publisher whose refill worker was created before any lookup.
    When: The shared refresh finds a held pair.
    Then: The worker names it after the fixed pairs.
    """
    publisher, _send = _live_hour_publisher()
    publisher.symbols = ["ADA-USD"]
    publisher._exchange_client = MagicMock()
    with patch("snapper.messaging.publishers.kraken.KrakenCandleCatchup.run", new=AsyncMock()):
        await asyncio.gather(*await publisher._start_extra_background_tasks(["ADA-USD"]))
    worker = publisher._candle_catchup
    assert worker is not None
    assert worker._valuation_priority() == CatchupPolicy.priority_symbols
    _valuation_symbols_read.return_value = ("ADA-USD",)
    with patch(
        "snapper.messaging.publishers.kraken.list_running_strategy_inputs",
        new=AsyncMock(return_value=set()),
    ):
        await publisher._refresh_priority_symbols()
    assert worker._valuation_priority() == (*CatchupPolicy.priority_symbols, "ADA-USD")


@pytest.mark.asyncio
async def test_catchup_skips_matching_and_repairs_stale_higher_tf_windows() -> None:
    """Only matching or native persisted HTF rows are skipped; stale synthesized rows heal.

    Given: Five complete five-minute 1m windows covering an incomplete 5m row,
        a matching synthesized 5m row, a stale synthesized 5m row, a native complete
        5m row, and a matching synthesized 5m row with a changed source minute.
    When: Catchup reconciles higher-timeframe repairs.
    Then: The matching synthesized and native unchanged windows are skipped while the
        incomplete, stale synthesized, and revised windows are queued.
    """
    publisher = _publisher()
    publisher._candle_aggregator = CandleAggregator(["5m"])
    w0 = START - timedelta(minutes=10)
    w1 = START - timedelta(minutes=5)
    w2 = START
    w3 = START + timedelta(minutes=5)
    w4 = START + timedelta(minutes=10)
    end = START + timedelta(minutes=15)
    one_m_rows = [_row(i) for i in range(15, 40)]
    matching_synth: CandleRow = {
        **_row(20),
        "timeframe": "5m",
        "open_at": w1,
        "volume": 16.25,
        "trades": 35,
        "source": "synthesized",
        "complete": True,
    }
    stale_synth: CandleRow = {
        **matching_synth,
        "open_at": w2,
        "close": 99.0,
    }
    native_complete: CandleRow = {
        **_row(30),
        "timeframe": "5m",
        "open_at": w3,
        "source": "native",
        "complete": True,
    }
    revised_synth: CandleRow = {
        **matching_synth,
        "open_at": w4,
    }
    persisted_5m: list[CandleRow] = [
        {**matching_synth, "open_at": w0, "complete": False},
        matching_synth,
        stale_synth,
        native_complete,
        revised_synth,
    ]

    async def read_candles(
        _symbol: str, timeframe: str, *_args: object, **_kwargs: object
    ) -> list[CandleRow]:
        """Return 1m source rows or persisted 5m rows depending on timeframe."""
        return one_m_rows if timeframe == "1m" else persisted_5m

    repository = MagicMock(spec=Repository)
    repository.get_candles = AsyncMock(side_effect=read_candles)
    publisher.repository = repository
    await publisher._reconcile_catchup_repairs(
        "BTC-USD", w0, end, frozenset({w4 + timedelta(minutes=2)})
    )
    assert set(publisher._pending_candle_repairs) == {
        _CandleRepairKey("BTC-USD", "5m", w0),
        _CandleRepairKey("BTC-USD", "5m", w2),
        _CandleRepairKey("BTC-USD", "5m", w4),
    }
    assert publisher._pending_candle_repairs[_CandleRepairKey("BTC-USD", "5m", w4)].revised is True
    assert publisher._pending_candle_repairs[_CandleRepairKey("BTC-USD", "5m", w2)].revised is False
    htf_calls = [call for call in repository.get_candles.await_args_list if call.args[1] == "5m"]
    assert len(htf_calls) == 1
    assert htf_calls[0].args[5] is None
    first_pass = complete_repair_windows(one_m_rows, w0, end, ["5m"])
    second_pass = complete_repair_windows(one_m_rows, w0, end, ["5m"])
    assert first_pass[0].minutes is second_pass[0].minutes


@pytest.mark.asyncio
async def test_catchup_queues_revised_windows_before_optional_htf_lookup_timeout() -> None:
    """A timeout on optional unchanged-window lookups cannot drop a revised window.

    Given: Two complete 5m windows where the first contains a changed 1m minute
        and the 5m repository lookup raises TimeoutError.
    When: Catchup reconciles higher-timeframe repairs.
    Then: TimeoutError propagates and the revised first window is already queued.
    """
    publisher = _publisher()
    publisher._candle_aggregator = CandleAggregator(["5m"])
    first_begin = START
    end = START + timedelta(minutes=10)
    one_m_rows = [_row(i) for i in range(25, 35)]

    async def read_candles(
        _symbol: str, timeframe: str, *_args: object, **_kwargs: object
    ) -> list[CandleRow]:
        """Return 1m source rows and time out on the optional 5m read."""
        if timeframe == "1m":
            return one_m_rows
        raise TimeoutError("htf lookup timed out")

    repository = MagicMock(spec=Repository)
    repository.get_candles = AsyncMock(side_effect=read_candles)
    publisher.repository = repository
    with pytest.raises(TimeoutError, match="htf lookup timed out"):
        await publisher._reconcile_catchup_repairs(
            "BTC-USD", first_begin, end, frozenset({first_begin + timedelta(minutes=2)})
        )
    assert set(publisher._pending_candle_repairs) == {
        _CandleRepairKey("BTC-USD", "5m", first_begin),
    }
    assert (
        publisher._pending_candle_repairs[_CandleRepairKey("BTC-USD", "5m", first_begin)].revised
        is True
    )


@pytest.mark.asyncio
async def test_prioritized_repair_drains_cached_round_without_rescanning_every_batch() -> None:
    """Draining a multi-batch backlog scans the pending dict once per round, not per batch.

    Given: Forty settled historical repairs queued on a Kraken trade-built publisher.
    When: Ten consecutive repair batches run to completion.
    Then: _due_candle_repair_groups is called once for the round and _window_minutes is not
        recomputed for already-validated keys.
    """
    publisher, _send = _live_hour_publisher()
    minutes = _window_minutes(HOUR, 3600)
    keys = [_CandleRepairKey(f"BULK{i:03}-USD", "1h", HOUR) for i in range(40)]
    publisher._repair_candle_key = AsyncMock(return_value=True)
    with freeze_time(_settled()):
        for key in keys:
            publisher._schedule_seeded_incomplete_candle_repair_key(
                key, minutes, historical_only=True
            )
        with patch.object(
            publisher, "_due_candle_repair_groups", wraps=publisher._due_candle_repair_groups
        ) as scan:
            for _ in range(10):
                await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
        assert scan.call_count == 1
    assert not publisher._pending_candle_repairs


def test_evicting_or_dropping_voided_repair_clears_voided_window_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Evicting a full-queue repair also discards its voided-window claim.

    Given: A repair queue capped at one entry containing an unprotected voided window.
    When: A second window forces eviction of the first key.
    Then: The evicted key is removed from both _pending_candle_repairs and _voided_candle_windows.
    """
    monkeypatch.setattr("snapper.messaging.publishers.base._CANDLE_REPAIR_PENDING_MAX", 1)
    publisher, _send = _live_hour_publisher()
    first = _CandleRepairKey("AAA-USD", "1h", HOUR)
    second = _CandleRepairKey("BBB-USD", "1h", HOUR)
    with freeze_time(HOUR + timedelta(minutes=31)):
        publisher._schedule_voided_candle_recoveries([first])
        assert first in publisher._voided_candle_windows
        publisher._schedule_voided_candle_recoveries([second])
    assert first not in publisher._pending_candle_repairs
    assert first not in publisher._voided_candle_windows
    assert second in publisher._pending_candle_repairs
    assert second in publisher._voided_candle_windows


@pytest.mark.asyncio
async def test_historical_short_limit_applies_only_to_unrevised_missing_sources() -> None:
    """Short 3-attempt cap applies only to unrevised historical repairs with missing 1m rows.

    Given: Three settled historical-only repairs: an unrevised key with missing 1m rows,
        an unrevised key hitting ConnectionError, and a revised key with missing 1m rows.
    When: Each repair runs through _repair_candle_group and _apply_candle_repair_results.
    Then: The unrevised missing-source key abandons after 3 attempts while DB outages
        and revised keys retain the 60-attempt budget.
    """
    publisher, _send = _live_hour_publisher()
    missing_key = _CandleRepairKey("ZOMBIE-USD", "1h", HOUR)
    mixed_key = _CandleRepairKey("MIXED-USD", "1h", HOUR)
    outage_key = _CandleRepairKey("OUTAGE-USD", "1h", HOUR)
    revised_key = _CandleRepairKey("REVISED-USD", "1h", HOUR)
    minutes = _window_minutes(HOUR, 3600)
    semaphore = asyncio.Semaphore(4)
    mixed_calls = 0

    async def derive(
        key: _CandleRepairKey, _expected: frozenset[datetime] | None
    ) -> tuple[CandleUpdate | None, frozenset[RepairSourceVersion]]:
        """Simulate missing 1m rows, mixed DB+missing reads, or a database outage per key."""
        nonlocal mixed_calls
        if key == outage_key:
            raise ConnectionError("db unavailable")
        if key == mixed_key:
            mixed_calls += 1
            if mixed_calls <= 2:
                raise ConnectionError("transient db error")
        return None, frozenset()

    publisher._derive_repair_with_sources = AsyncMock(side_effect=derive)
    with freeze_time(HOUR_END + timedelta(hours=2)):
        publisher._schedule_seeded_incomplete_candle_repair_key(
            missing_key, minutes, historical_only=True, revised=False
        )
        publisher._schedule_seeded_incomplete_candle_repair_key(
            mixed_key, minutes, historical_only=True, revised=False
        )
        publisher._schedule_seeded_incomplete_candle_repair_key(
            outage_key, minutes, historical_only=True, revised=False
        )
        publisher._schedule_seeded_incomplete_candle_repair_key(
            revised_key, minutes, historical_only=True, revised=True
        )
        for _ in range(4):
            entries = [
                (key, None, minutes)
                for key in (missing_key, mixed_key, outage_key, revised_key)
                if key in publisher._pending_candle_repairs
            ]
            generations = {key: publisher._pending_candle_repairs.get(key) for key, _, _ in entries}
            results = await publisher._repair_candle_group(entries, ExchangeEnum.KRAKEN, semaphore)
            publisher._apply_candle_repair_results([results], generations)
        assert missing_key not in publisher._pending_candle_repairs
        assert publisher._pending_candle_repairs[mixed_key].attempts == 4
        assert publisher._pending_candle_repairs[mixed_key].missing_source_attempts == 2
        assert publisher._pending_candle_repairs[outage_key].attempts == 4
        assert publisher._pending_candle_repairs[revised_key].attempts == 4

        final_entries = [(mixed_key, None, minutes)]
        final_gen = {mixed_key: publisher._pending_candle_repairs.get(mixed_key)}
        final_results = await publisher._repair_candle_group(
            final_entries, ExchangeEnum.KRAKEN, semaphore
        )
        publisher._apply_candle_repair_results([final_results], final_gen)
    assert mixed_key not in publisher._pending_candle_repairs

    publisher.repository = None
    assert await publisher._repair_candle_key(outage_key, ExchangeEnum.KRAKEN, minutes) is False


@pytest.mark.asyncio
async def test_cached_repair_plan_tracks_arrivals_and_commits() -> None:
    """Cached round plan tracks dynamic arrivals and invalidates on dependent commits.

    Given: An active clean round plan with one ordinary historical repair.
    When: Ready ordinary, future-retry ordinary, sequence-gated, and voided keys arrive,
        and the dependent candle write commits.
    Then: Ready ordinary appends in order, future-retry updates the deadline, dependent commits
        and voided arrivals invalidate the cached plan.
    """
    publisher, _send = _live_hour_publisher()
    minutes = _window_minutes(HOUR, 3600)
    base_key = _CandleRepairKey("ORD0-USD", "1h", HOUR)
    extra_ready = _CandleRepairKey("ORD1-USD", "1h", HOUR)
    extra_future = _CandleRepairKey("ORD2-USD", "1h", HOUR)
    seq_key = _CandleRepairKey("SEQ-USD", "1h", HOUR)
    voided_key = _CandleRepairKey("VOID-USD", "1h", HOUR)
    with freeze_time(_settled()):
        publisher._schedule_seeded_incomplete_candle_repair_key(
            base_key, minutes, historical_only=True
        )
        publisher._rebuild_candle_repair_plan(publisher._strategy_symbols, float("inf"))
        assert not publisher._repair_round_dirty

        publisher._schedule_seeded_incomplete_candle_repair_key(
            extra_ready, minutes, historical_only=True
        )
        assert any(group[0][0] == extra_ready for group in publisher._repair_round_ordinary)

        future_deadline = monotonic() + 5.0
        publisher._set_pending_candle_repair(
            extra_future,
            _PendingCandleRepair(
                expected_source_minutes=minutes,
                historical_only=True,
                retry_at=future_deadline,
            ),
        )
        assert publisher._repair_round_next_ready_at <= future_deadline

        row = _native_identity_row(publisher)
        seq = publisher._assign_candle_write_sequence(row)
        publisher._set_pending_candle_repair(seq_key, _PendingCandleRepair(required_sequence=seq))
        assert not publisher._repair_round_dirty
        publisher._repair_round_ordinary.append([(seq_key, seq, None)])
        assert publisher._pop_cached_repair_batch()
        publisher._mark_candle_writes_committed([row])
        assert not publisher._repair_round_dirty
        assert any(group[0][0] == seq_key for group in publisher._repair_round_ordinary)

        publisher._rebuild_candle_repair_plan(publisher._strategy_symbols, float("inf"))
        publisher._voided_candle_windows.add(voided_key)
        publisher._set_pending_candle_repair(
            voided_key,
            _PendingCandleRepair(expected_source_minutes=minutes, historical_only=True),
        )
        assert not publisher._repair_round_dirty
        assert any(item[2][0][0] == voided_key for item in publisher._repair_round_recent)


@pytest.mark.asyncio
async def test_cached_repair_plan_demotes_expired_and_skips_stale_entries() -> None:
    """Expired prioritized entries demote cleanly and stale cached entries trigger rebuild.

    Given: A clean round plan holding a voided entry whose announcement window expires,
        followed by stale cached entries and a missing aggregator.
    When: Cached batches are popped and prioritized batch selection runs.
    Then: Expired voided entries demote to ordinary, stale entries trigger fallback rebuild,
        and empty/no-aggregator states return no work.
    """
    publisher, _send = _live_hour_publisher()
    minutes = _window_minutes(HOUR, 3600)
    extra_ready = _CandleRepairKey("ORD1-USD", "1h", HOUR)
    voided_key = _CandleRepairKey("VOID-USD", "1h", HOUR)
    stale_key = _CandleRepairKey("STALE-USD", "1h", HOUR)
    with freeze_time(_settled()) as clock:
        publisher._voided_candle_windows.add(voided_key)
        publisher._set_pending_candle_repair(
            voided_key,
            _PendingCandleRepair(expected_source_minutes=minutes, historical_only=True),
        )
        publisher._rebuild_candle_repair_plan(publisher._strategy_symbols, float("inf"))
        assert any(item[2][0][0] == voided_key for item in publisher._repair_round_recent)
        clock.move_to(HOUR_END + timedelta(hours=2))
        batch = publisher._pop_cached_repair_batch()
        assert any(group[0][0] == voided_key for group in batch)

        publisher._pending_candle_repairs.clear()
        publisher._set_pending_candle_repair(
            extra_ready,
            _PendingCandleRepair(expected_source_minutes=minutes, historical_only=True),
        )
        publisher._repair_round_dirty = False
        publisher._repair_round_recent.clear()
        publisher._repair_round_strategy.clear()
        publisher._repair_round_ordinary.clear()
        publisher._repair_round_ordinary.append([(stale_key, None, None)])
        rebuilt = publisher._next_prioritized_candle_repair_batch(
            publisher._strategy_symbols, float("inf")
        )
        assert [group[0][0] for group in rebuilt] == [extra_ready]

        publisher._pending_candle_repairs.clear()
        publisher._repair_round_ordinary.append([(stale_key, None, None)])
        assert publisher._pop_cached_repair_batch() == []

        publisher._candle_aggregator = None
        assert publisher._pop_cached_repair_batch() == []


def test_voided_recovery_shares_single_settle_deadline_and_skips_double_scan() -> None:
    """Voided windows share one settle deadline and unready queues scan once.

    Given: Three symbols voided for the same open hour while monotonic ticks on each call.
    When: Recoveries are scheduled and batch selection runs before settle.
    Then: Every symbol receives the identical retry_at and _due_candle_repair_groups runs once.
    """
    publisher, _send = _live_hour_publisher()
    keys = [_CandleRepairKey(f"SYM{i}-USD", "1h", HOUR) for i in range(3)]
    ticks = iter([100.0, 100.001, 100.002, 100.003, 100.004])
    with (
        freeze_time(HOUR + timedelta(minutes=30)),
        patch("snapper.messaging.publishers.base.monotonic", side_effect=lambda: next(ticks)),
    ):
        publisher._schedule_voided_candle_recoveries(keys)
    deadlines = {publisher._pending_candle_repairs[key].retry_at for key in keys}
    assert len(deadlines) == 1
    with (
        freeze_time(HOUR + timedelta(minutes=30)),
        patch("snapper.messaging.publishers.base.monotonic", return_value=100.5),
        patch.object(
            publisher, "_due_candle_repair_groups", wraps=publisher._due_candle_repair_groups
        ) as scan,
    ):
        assert (
            publisher._next_prioritized_candle_repair_batch(
                publisher._strategy_symbols, float("inf")
            )
            == []
        )
        assert scan.call_count == 1


def test_in_place_repair_updates_notify_cached_plan_and_committed_sequence() -> None:
    """In-place repair mutations and committed sequence updates keep the cached plan fresh.

    Given: A clean cached round plan holding existing pending repairs.
    When: An ordinary repair flips historical_only/minutes in place, a late repair advances to
        an already-committed sequence, and a voided repair merges new minutes in place.
    Then: Ordinary updates append to the cached deque and voided updates invalidate the plan.
    """
    publisher, _send = _live_hour_publisher()
    minutes = _window_minutes(HOUR, 3600)
    ord_key = _CandleRepairKey("INPLACE-USD", "1h", HOUR)
    seq_key = _CandleRepairKey("COMMITTED-USD", "1h", HOUR)
    voided_key = _CandleRepairKey("VOIDMERGE-USD", "1h", HOUR)
    with freeze_time(_settled()):
        publisher._set_pending_candle_repair(
            ord_key, _PendingCandleRepair(expected_source_minutes=None, historical_only=False)
        )
        publisher._set_pending_candle_repair(seq_key, _PendingCandleRepair(required_sequence=1))
        publisher._set_pending_candle_repair(
            voided_key,
            _PendingCandleRepair(expected_source_minutes=frozenset({HOUR}), historical_only=True),
        )
        publisher._rebuild_candle_repair_plan(publisher._strategy_symbols, float("inf"))
        assert not publisher._repair_round_dirty

        publisher._schedule_seeded_incomplete_candle_repair_key(
            ord_key, minutes, historical_only=True, revised=False
        )
        assert any(group[0][0] == ord_key for group in publisher._repair_round_ordinary)

        publisher._committed_candle_write_sequences.add(2)
        publisher._schedule_candle_repair_key(seq_key, 2, _LateCandleDropKey("COMMITTED-USD", HOUR))
        assert any(
            group[0][0] == seq_key and group[0][1] == 2
            for group in publisher._repair_round_ordinary
        )

        publisher._voided_candle_windows.add(voided_key)
        publisher._schedule_seeded_incomplete_candle_repair_key(
            voided_key, minutes, historical_only=True, revised=False
        )
        assert not publisher._repair_round_dirty
        assert any(item[2][0][0] == voided_key for item in publisher._repair_round_recent)


@pytest.mark.asyncio
async def test_revised_equal_grid_deduplicates_key_and_preserves_retry_wakeup() -> None:
    """Duplicate cached entries cannot run twice in one batch and ready retries keep wakeup.

    Given: Six settled 1h repairs where S4 is re-queued with revised=True on an identical
        minute grid after the first batch, plus a separate scenario with one tried retry
        and one fresh repair ready together.
    When: Consecutive prioritized batches are selected.
    Then: S4 runs at most once in its batch alongside S5, and draining fresh work keeps
        _candle_repair_backlog True so the ready retry runs immediately on the next round.
    """
    publisher, _send = _live_hour_publisher()
    minutes = _window_minutes(HOUR, 3600)
    keys = [_CandleRepairKey(f"DUP{i}-USD", "1h", HOUR) for i in range(6)]
    with freeze_time(_settled()):
        for key in keys:
            publisher._schedule_seeded_incomplete_candle_repair_key(
                key, minutes, historical_only=True
            )
        first_batch = publisher._next_prioritized_candle_repair_batch(
            publisher._strategy_symbols, float("inf")
        )
        assert [group[0][0] for group in first_batch] == keys[:4]

        publisher._schedule_seeded_incomplete_candle_repair_key(
            keys[4], minutes, historical_only=True, revised=True
        )
        second_batch = publisher._next_prioritized_candle_repair_batch(
            publisher._strategy_symbols, float("inf")
        )
        assert [group[0][0] for group in second_batch] == [keys[4], keys[5]]

        publisher._pending_candle_repairs.clear()
        publisher._invalidate_candle_repair_plan()
        retry_key = _CandleRepairKey("RETRY-USD", "1h", HOUR)
        fresh_key = _CandleRepairKey("FRESH-USD", "1h", HOUR)
        publisher._set_pending_candle_repair(
            retry_key,
            _PendingCandleRepair(
                expected_source_minutes=minutes,
                historical_only=True,
                last_repair_round=publisher._candle_repair_round,
            ),
        )
        publisher._set_pending_candle_repair(
            fresh_key,
            _PendingCandleRepair(expected_source_minutes=minutes, historical_only=True),
        )
        fresh_batch = publisher._next_prioritized_candle_repair_batch(
            publisher._strategy_symbols, float("inf")
        )
        assert [group[0][0] for group in fresh_batch] == [fresh_key]
        assert publisher._candle_repair_backlog is True
        publisher._drop_pending_candle_repair(fresh_key)
        retry_batch = publisher._next_prioritized_candle_repair_batch(
            publisher._strategy_symbols, float("inf")
        )
        assert [group[0][0] for group in retry_batch] == [retry_key]


@pytest.mark.asyncio
async def test_sequence_unblock_avoids_full_rescan_and_shares_late_drop_refcount() -> None:
    """Committing dependent sequences updates O(1) without rescanning and preserves late-drop refs.

    Given: Forty settled repairs plus four sequence-gated repairs committed one per batch,
        followed by a repair and a late drop sharing one committed write sequence in both
        release orders, plus a populated pending dict with an empty voided set.
    When: Batches run across sequence commits, shared dependents release in both orders,
        and _candle_repair_priority_symbols checks voided membership.
    Then: _due_candle_repair_groups runs once total, shared sequences stay committed until
        both dependents release, and _pending_candle_repairs is not iterated.
    """
    publisher, _send = _live_hour_publisher()
    minutes = _window_minutes(HOUR, 3600)
    publisher._repair_candle_key = AsyncMock(return_value=True)
    seq_rows: list[CandleUpsertRow] = []
    with freeze_time(_settled()):
        for i in range(40):
            publisher._schedule_seeded_incomplete_candle_repair_key(
                _CandleRepairKey(f"ORD{i:02}-USD", "1h", HOUR), minutes, historical_only=True
            )
        for i in range(4):
            row = _native_identity_row(publisher)
            seq = publisher._assign_candle_write_sequence(row)
            seq_rows.append(row)
            publisher._set_pending_candle_repair(
                _CandleRepairKey(f"SEQ{i}-USD", "1h", HOUR),
                _PendingCandleRepair(required_sequence=seq),
            )
        with patch.object(
            publisher, "_due_candle_repair_groups", wraps=publisher._due_candle_repair_groups
        ) as scan:
            for row in seq_rows:
                await publisher._run_due_candle_repairs(ExchangeEnum.KRAKEN)
                publisher._mark_candle_writes_committed([row])
        assert scan.call_count == 1

    for release_repair_first in (True, False):
        shared_row = _native_identity_row(publisher)
        shared_seq = publisher._assign_candle_write_sequence(shared_row)
        shared_key = _CandleRepairKey(f"SHARE-{release_repair_first}-USD", "1h", HOUR)
        late_key = _LateCandleDropKey(shared_key.symbol, HOUR)
        publisher._set_pending_late_candle_drop(
            late_key, _PendingLateCandleDrop(write_sequence=shared_seq)
        )
        publisher._set_pending_candle_repair(
            shared_key, _PendingCandleRepair(required_sequence=shared_seq)
        )
        publisher._mark_candle_writes_committed([shared_row])
        assert shared_seq in publisher._committed_candle_write_sequences
        if release_repair_first:
            publisher._drop_pending_candle_repair(shared_key)
            assert shared_seq in publisher._committed_candle_write_sequences
            publisher._pop_pending_late_candle_drop(late_key)
        else:
            publisher._pop_pending_late_candle_drop(late_key)
            assert shared_seq in publisher._committed_candle_write_sequences
            publisher._drop_pending_candle_repair(shared_key)
        assert shared_seq not in publisher._committed_candle_write_sequences

    class _CountingDict(dict[_CandleRepairKey, _PendingCandleRepair]):
        """Track full-dict iteration to verify O(voided) disjointness checks."""

        iter_calls: int = 0

        def __iter__(self) -> Iterator[_CandleRepairKey]:
            """Count any full iteration over pending repair keys."""
            self.iter_calls += 1
            return super().__iter__()

    counted = _CountingDict(publisher._pending_candle_repairs)
    publisher._pending_candle_repairs = counted
    publisher._voided_candle_windows.clear()
    publisher.running = True
    publisher._candle_repair_priority_symbols()
    assert counted.iter_calls == 0


@pytest.mark.asyncio
async def test_in_round_sequence_unblock_and_voided_commit_preserve_wakeup_without_rescan() -> None:
    """In-round sequence advancement, tried-key unblock, and voided ack keep O(1) wakeup.

    Given: A clean round plan with already-tried keys unblocked by a newer sequence or
        an in-round commit alongside a final untried key, plus a voided key waiting on a
        committed sequence.
    When: Sequences advance and commit while batches drain.
    Then: Sequence advancement resets last_repair_round, in-round tried-key unblocks keep
        _candle_repair_backlog True, and voided sequence unblocks route into the priority
        deque with zero full-queue rescans.
    """
    publisher, _send = _live_hour_publisher()
    minutes = _window_minutes(HOUR, 3600)
    with freeze_time(_settled()):
        adv_key = _CandleRepairKey("ADV-USD", "1h", HOUR)
        tried_key = _CandleRepairKey("TRIED-USD", "1h", HOUR)
        last_key = _CandleRepairKey("LAST-USD", "1h", HOUR)
        row1 = _native_identity_row(publisher)
        seq1 = publisher._assign_candle_write_sequence(row1)
        row2 = _native_identity_row(publisher)
        seq2 = publisher._assign_candle_write_sequence(row2)
        row3 = _native_identity_row(publisher)
        seq3 = publisher._assign_candle_write_sequence(row3)
        publisher._set_pending_candle_repair(
            adv_key,
            _PendingCandleRepair(required_sequence=seq1, last_repair_round=0),
        )
        publisher._set_pending_candle_repair(
            tried_key,
            _PendingCandleRepair(
                required_sequence=seq2,
                expected_source_minutes=minutes,
                historical_only=True,
                last_repair_round=0,
            ),
        )
        publisher._set_pending_candle_repair(
            last_key,
            _PendingCandleRepair(expected_source_minutes=minutes, historical_only=True),
        )
        voided_later = _CandleRepairKey("VOIDLATER-USD", "1h", HOUR)
        voided_earlier = _CandleRepairKey("VOIDSOON-USD", "5m", HOUR_END - timedelta(minutes=5))
        row4 = _native_identity_row(publisher)
        seq4 = publisher._assign_candle_write_sequence(row4)
        publisher._voided_candle_windows.update({voided_later, voided_earlier})
        publisher._set_pending_candle_repair(
            voided_later,
            _PendingCandleRepair(required_sequence=seq3),
        )
        publisher._set_pending_candle_repair(
            voided_earlier,
            _PendingCandleRepair(required_sequence=seq4),
        )
        publisher._rebuild_candle_repair_plan(publisher._strategy_symbols, float("inf"))
        assert not publisher._repair_round_dirty

        publisher._mark_candle_writes_committed([row1, row2, row3, row4])
        assert not publisher._repair_round_dirty
        assert [item[2][0][0] for item in sorted(publisher._repair_round_recent)] == [
            voided_earlier,
            voided_later,
        ]
        assert publisher._repair_round_has_deferred_retries is True

        publisher._schedule_candle_repair_key(
            adv_key, seq2, _LateCandleDropKey(adv_key.symbol, HOUR)
        )
        assert publisher._pending_candle_repairs[adv_key].last_repair_round == -1
        assert any(group[0][0] == adv_key for group in publisher._repair_round_ordinary)

        publisher._repair_round_recent.clear()
        publisher._drop_pending_candle_repair(voided_later)
        publisher._drop_pending_candle_repair(voided_earlier)
        publisher._drop_pending_candle_repair(adv_key)
        final_batch = publisher._next_prioritized_candle_repair_batch(
            publisher._strategy_symbols, float("inf")
        )
        assert [group[0][0] for group in final_batch] == [last_key]
        assert publisher._candle_repair_backlog is True
        publisher._drop_pending_candle_repair(last_key)
        with patch.object(
            publisher, "_due_candle_repair_groups", wraps=publisher._due_candle_repair_groups
        ) as scan:
            retry_batch = publisher._next_prioritized_candle_repair_batch(
                publisher._strategy_symbols, float("inf")
            )
            assert [group[0][0] for group in retry_batch] == [tried_key]
            assert scan.call_count == 1


@pytest.mark.asyncio
async def test_voided_burst_commit_and_bulk_schedule_avoid_quadratic_expiry_work() -> None:
    """Voided bursts stay linear in expiry checks with stable earliest-expiry ordering.

    Given: A warm repair plan receiving 250 voided sequence unblocks with mixed 5m/1h
        expiries and equal-expiry ties, plus a bulk _schedule_voided_candle_recoveries
        burst of 128 windows on a warm plan.
    When: The batched commit unblocks all 250 voided keys, batches drain, and the bulk
        reconnect recovery runs.
    Then: Expiry calculation runs once per unblocked key (<= 250, never quadratic),
        batches drain earliest-expiry 5m keys before 1h keys in arrival tie order without
        rescanning, and bulk scheduling does 0 expiry checks before invalidating.
    """
    publisher, _send = _live_hour_publisher()
    publisher._candle_aggregator = CandleAggregator(["5m", "1h"])
    five_m_begin = HOUR_END - timedelta(minutes=5)
    with freeze_time(_settled()):
        publisher._set_pending_candle_repair(
            _CandleRepairKey("ANCHOR-USD", "1h", HOUR),
            _PendingCandleRepair(
                expected_source_minutes=_window_minutes(HOUR, 3600), historical_only=True
            ),
        )
        publisher._rebuild_candle_repair_plan(publisher._strategy_symbols, float("inf"))
        assert not publisher._repair_round_dirty

        rows: list[CandleUpsertRow] = []
        expected_5m: list[_CandleRepairKey] = []
        expected_1h: list[_CandleRepairKey] = []
        for i in range(250):
            row = _native_identity_row(publisher)
            seq = publisher._assign_candle_write_sequence(row)
            rows.append(row)
            if i % 2 == 0:
                key = _CandleRepairKey(f"V1H{i:03}-USD", "1h", HOUR)
                expected_1h.append(key)
            else:
                key = _CandleRepairKey(f"V5M{i:03}-USD", "5m", five_m_begin)
                expected_5m.append(key)
            publisher._voided_candle_windows.add(key)
            publisher._set_pending_candle_repair(
                key,
                _PendingCandleRepair(
                    required_sequence=seq,
                    expected_source_minutes=_window_minutes(
                        key.window_begin, 300 if key.timeframe == "5m" else 3600
                    ),
                    historical_only=True,
                ),
            )

        with patch.object(
            publisher,
            "_voided_candle_announcement_expiry",
            wraps=publisher._voided_candle_announcement_expiry,
        ) as expiry_spy:
            publisher._mark_candle_writes_committed(rows)
            assert expiry_spy.call_count == 250
        assert not publisher._repair_round_dirty

        drained: list[_CandleRepairKey] = []
        while publisher._repair_round_recent:
            batch = publisher._pop_cached_repair_batch()
            drained.extend(group[0][0] for group in batch)
        assert drained == expected_5m + expected_1h

        publisher._rebuild_candle_repair_plan(publisher._strategy_symbols, float("inf"))
        assert not publisher._repair_round_dirty
        bulk_keys = [_CandleRepairKey(f"BULKV{i:03}-USD", "1h", HOUR) for i in range(128)]
        with patch.object(
            publisher,
            "_voided_candle_announcement_expiry",
            wraps=publisher._voided_candle_announcement_expiry,
        ) as bulk_expiry_spy:
            publisher._schedule_voided_candle_recoveries(bulk_keys)
            assert bulk_expiry_spy.call_count == 0
        assert publisher._repair_round_dirty


def test_voided_key_crossing_expiry_between_rebuild_and_pop_demotes_cleanly() -> None:
    """A voided key classified just before expiry is packed and demoted on pop, never dropped.

    Given: A voided 1h repair alongside an ordinary repair at expiry minus 1 microsecond,
        with the clock advancing past expiry immediately after classification.
    When: _next_prioritized_candle_repair_batch rebuilds the plan and pops the batch.
    Then: Both the ordinary key and the demoted voided key are dispatched in the batch
        instead of silently dropping the voided key at the expiry boundary.
    """
    publisher, _send = _live_hour_publisher()
    minutes = _window_minutes(HOUR, 3600)
    voided_key = _CandleRepairKey("EDGE-USD", "1h", HOUR)
    ordinary_key = _CandleRepairKey("ORDEDGE-USD", "1h", HOUR)
    publisher._voided_candle_windows.add(voided_key)
    expiry = publisher._voided_candle_announcement_expiry(voided_key, _settled())
    assert expiry is not None
    before_expiry = expiry - timedelta(microseconds=1)
    after_expiry = expiry + timedelta(microseconds=1)
    publisher._set_pending_candle_repair(
        voided_key, _PendingCandleRepair(expected_source_minutes=minutes, historical_only=True)
    )
    publisher._set_pending_candle_repair(
        ordinary_key, _PendingCandleRepair(expected_source_minutes=minutes, historical_only=True)
    )
    with freeze_time(before_expiry) as clock:
        real_partition = publisher._partition_candle_repair_groups

        def partition_then_advance(
            groups: list[_CandleRepairGroup], strategy_symbols: Container[str]
        ) -> tuple[
            list[tuple[datetime, _CandleRepairEntry]],
            list[tuple[datetime, _CandleRepairEntry]],
            list[_CandleRepairGroup],
        ]:
            """Advance the UTC clock past expiry immediately after classification."""
            result = real_partition(groups, strategy_symbols)
            clock.move_to(after_expiry)
            return result

        with patch.object(
            publisher, "_partition_candle_repair_groups", side_effect=partition_then_advance
        ):
            batch = publisher._next_prioritized_candle_repair_batch(
                publisher._strategy_symbols, float("inf")
            )
    assert {group[0][0] for group in batch} == {ordinary_key, voided_key}


def test_expired_voided_key_enqueued_into_cached_plan_routes_to_ordinary() -> None:
    """An already-expired voided key scheduled into a warm cached plan joins ordinary work.

    Given: A warm cached repair plan and a voided 1h key whose announcement expiry has passed.
    When: _schedule_candle_repair adds that expired voided key while the plan is warm.
    Then: The cached plan stays warm and queues the key in the ordinary tier rather than a heap.
    """
    publisher, _send = _live_hour_publisher()
    minutes = _window_minutes(HOUR, 3600)
    seed_key = _CandleRepairKey("SEED-USD", "1h", HOUR)
    expired_key = _CandleRepairKey("EXPIRED-USD", "1h", HOUR)
    publisher._voided_candle_windows.add(expired_key)
    expiry = publisher._voided_candle_announcement_expiry(expired_key, _settled())
    assert expiry is not None
    after_expiry = expiry + timedelta(seconds=1)
    publisher._set_pending_candle_repair(
        seed_key, _PendingCandleRepair(expected_source_minutes=minutes, historical_only=True)
    )
    with freeze_time(after_expiry):
        publisher._rebuild_candle_repair_plan(publisher._strategy_symbols, float("inf"))
        assert not publisher._repair_round_dirty
        publisher._set_pending_candle_repair(
            expired_key,
            _PendingCandleRepair(expected_source_minutes=minutes, historical_only=True),
        )
    assert not publisher._repair_round_dirty
    assert not publisher._repair_round_strategy
    assert not publisher._repair_round_recent
    assert any(group[0][0] == expired_key for group in publisher._repair_round_ordinary)


def test_misaligned_historical_repair_window_caches_not_ready() -> None:
    """A historical repair whose window_begin is misaligned with its timeframe stays unready.

    Given: A historical_only 1h repair whose window_begin is offset by 1 minute from the hour grid.
    When: _candle_repair_window_ready evaluates the pending repair.
    Then: It returns False and caches historical_grid_ready=False.
    """
    publisher, _send = _live_hour_publisher()
    assert publisher._candle_aggregator is not None
    misaligned = HOUR + timedelta(minutes=1)
    key = _CandleRepairKey("MISALIGNED-USD", "1h", misaligned)
    pending = _PendingCandleRepair(
        expected_source_minutes=_window_minutes(misaligned, 3600),
        historical_only=True,
    )
    assert not publisher._candle_repair_window_ready(
        key, pending, publisher._candle_aggregator, settled_cutoff=_settled()
    )
    assert pending.historical_grid_ready is False


def test_commit_unblocking_repair_with_inflight_output_waits_for_output_settle() -> None:
    """Committing a new input sequence does not enqueue a repair whose output is still in flight.

    Given: A warm cached repair plan and a pending repair waiting on an input sequence while
        an earlier output_sequence is still uncommitted.
    When: _mark_candle_writes_committed acknowledges only the input sequence row.
    Then: The repair is not pushed into the cached plan while output_sequence remains set.
    """
    publisher, _send = _live_hour_publisher()
    minutes = _window_minutes(HOUR, 3600)
    key = _CandleRepairKey("INFLIGHT-USD", "1h", HOUR)
    publisher._rebuild_candle_repair_plan(publisher._strategy_symbols, float("inf"))
    row = _native_identity_row(publisher)
    input_seq = publisher._assign_candle_write_sequence(row)
    pending = _PendingCandleRepair(
        expected_source_minutes=minutes,
        required_sequence=input_seq,
        output_sequence=input_seq + 99,
        historical_only=True,
    )
    publisher._set_pending_candle_repair(key, pending)
    publisher._mark_candle_writes_committed([row])
    assert not publisher._repair_round_strategy
    assert not publisher._repair_round_recent
    assert not publisher._repair_round_ordinary


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["fetch", "read"])
async def test_sweep_timeout_names_the_phase_it_stalled_in(phase: str) -> None:
    """A timed-out sweep attempt logs the reconciliation phase it stalled in.

    Given: Sweep attempts that stall either during REST fetch or DB read.
    When: The finite deadlines of the visit and its retry expire inside ``run_sweep``.
    Then: Both sweep unresolved warnings name that phase and its elapsed duration.
    """
    fixture = _Fixture()

    async def stall(*_args: object) -> list[CandleUpdate]:
        await asyncio.Event().wait()
        return []

    if phase == "fetch":
        fixture.client.get_closed_1m_candles.side_effect = stall
    else:
        fixture.client.get_closed_1m_candles.return_value = []
        fixture.repository.filter_missing_candles = AsyncMock(side_effect=stall)
    worker = fixture.worker(CatchupPolicy(attempt_seconds=0.001))
    messages: list[str] = []
    sink = logger.add(lambda message: messages.append(str(message)), level="WARNING")
    try:
        with (
            patch.object(worker, "run_pass", new=AsyncMock()),
            patch("asyncio.sleep", new=AsyncMock()),
        ):
            await worker.run_sweep()
    finally:
        logger.remove(sink)
    unresolved = [m for m in messages if "catchup sweep unresolved" in m]
    assert len(unresolved) == 2
    assert all(f"error=TimeoutError phase={phase} phase_s=" in m for m in unresolved)


@pytest.mark.asyncio
async def test_disconnected_strategy_recovers_inside_sla_after_three_sweep_timeouts() -> None:
    """An active strategy symbol recovers inside 120 s after repeated sweep timeouts.

    Given: All twelve default priority pairs plus ordinary pairs, with BTC-EUR and
        ETH-EUR active for a strategy when a disconnect interrupts minute 00:36Z.
    When: BTC-EUR times out three consecutive times during the sweep and replay,
        then succeeds on the fourth attempt.
    Then: The next regular pass prioritizes BTC-EUR ahead of the remaining priority
        rotation, persists the 00:36Z candle within 120 seconds of minute close,
        and clears the unresolved strategy queue without skipping the priority cursor.
    """
    break_start = datetime(2026, 12, 26, 0, 36, 33, tzinfo=UTC)
    interrupted_minute = datetime(2026, 12, 26, 0, 36, 0, tzinfo=UTC)
    close_time = datetime(2026, 12, 26, 0, 37, 0, tzinfo=UTC)
    fixture = _Fixture()
    worker = fixture.worker()
    configured = worker._policy.priority_symbols
    strategy = ["BTC-EUR", "ETH-EUR"]
    fixture.symbols = [*configured, *[f"ALT{i:02}-USD" for i in range(25)]]
    elapsed = 0.0
    btc_sweep_failures = 0
    btc_recovered_at: datetime | None = None
    in_initial_pass = True

    def now() -> datetime:
        return break_start + timedelta(seconds=elapsed)

    async def pause(seconds: float) -> None:
        nonlocal elapsed
        elapsed += seconds

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        nonlocal elapsed, btc_sweep_failures, btc_recovered_at, in_initial_pass
        if symbol != "BTC-EUR":
            if symbol == configured[0]:
                in_initial_pass = False
            return []
        if in_initial_pass:
            return []
        if btc_sweep_failures < 3:
            btc_sweep_failures += 1
            elapsed += worker._policy.attempt_seconds
            raise TimeoutError("simulated 5s catchup timeout")
        btc_recovered_at = now()
        fixture.running = False
        return [
            CandleUpdate("BTC-EUR", 10.0, 12.0, 9.0, 11.0, 10.5, 7, 3.25, interrupted_minute, 60)
        ]

    worker._callbacks = replace(
        worker._callbacks,
        strategy_priority=lambda _symbols, _configured: strategy,
        clock=now,
    )
    fixture.client.get_closed_1m_candles.side_effect = acquire
    worker.request()
    with (
        patch("asyncio.sleep", side_effect=pause),
        patch(
            "snapper.messaging.publishers.kraken_candle_catchup.monotonic",
            side_effect=lambda: elapsed,
        ),
    ):
        await worker.run_sweep()
    assert btc_sweep_failures == 3
    assert btc_recovered_at is not None
    assert (btc_recovered_at - close_time).total_seconds() < 120.0
    assert not worker._unresolved_strategy
    inserted = fixture.repository.insert_missing_candles.await_args_list
    assert len(inserted) == 1
    assert [row["open_at"] for row in inserted[0].args[0]] == [interrupted_minute]


@pytest.mark.asyncio
async def test_unresolved_strategy_prunes_inactive_and_rotates_multiple_failures() -> None:
    """Unresolved strategy symbols rotate ahead of routine priority and prune cleanly.

    Given: Twelve default priority pairs, ordinary pairs, and two active strategy
        pairs whose first regular pass succeeds before both fail on the next pass.
    When: Subsequent regular passes run while one strategy pair fails permanently
        with ValueError and the second leaves the active strategy list.
    Then: Failed strategy pairs jump ahead of routine priority rotation without
        starving fair work, ValueError clears permanent failures, inactive strategy
        pairs are pruned, and the routine priority cursor resumes without skipping.
    """
    fixture = _Fixture()
    worker = fixture.worker()
    configured = worker._policy.priority_symbols
    active_strategy = ["BTC-EUR", "ETH-EUR"]
    fixture.symbols = [*configured, "ALT0-USD", "ALT1-USD", "ALT2-USD", "ALT3-USD"]
    worker._callbacks = replace(
        worker._callbacks,
        strategy_priority=lambda _symbols, _configured: list(active_strategy),
    )

    fixture.client.get_closed_1m_candles.return_value = []
    with patch("asyncio.sleep", new=AsyncMock()):
        await worker.run_pass()
    cursor_after_init = worker._priority_cursor

    worker._unresolved_strategy["BTC-EUR"] = None
    worker._unresolved_strategy["ETH-EUR"] = None
    seen_pass2: list[str] = []

    async def fail_pass2(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        seen_pass2.append(symbol)
        if symbol == "BTC-EUR":
            raise ConnectionError("transient transport error")
        if symbol == "ETH-EUR":
            raise CatchupDeferredError("live writer busy")
        return []

    fixture.client.get_closed_1m_candles.side_effect = fail_pass2
    with patch("asyncio.sleep", new=AsyncMock()):
        await worker.run_pass()
    assert seen_pass2 == ["ALT0-USD", "BTC-EUR", "ETH-EUR", "ETH-EUR"]
    assert worker._priority_cursor == cursor_after_init
    assert list(worker._unresolved_strategy) == ["BTC-EUR", "ETH-EUR"]

    seen_pass3: list[str] = []

    async def resolve_pass3(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        seen_pass3.append(symbol)
        if symbol == "BTC-EUR":
            raise ValueError("unmapped pair")
        if symbol == "ETH-EUR":
            raise TimeoutError("still stalling")
        return []

    fixture.client.get_closed_1m_candles.side_effect = resolve_pass3
    with patch("asyncio.sleep", new=AsyncMock()):
        await worker.run_pass()
    assert seen_pass3 == ["ALT1-USD", "BTC-EUR", "ETH-EUR", "ETH-EUR"]
    assert worker._priority_cursor == cursor_after_init
    assert list(worker._unresolved_strategy) == ["ETH-EUR"]

    active_strategy = ["BTC-EUR"]
    seen_pass4: list[str] = []

    async def succeed_pass4(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        seen_pass4.append(symbol)
        return []

    fixture.client.get_closed_1m_candles.side_effect = succeed_pass4
    with patch("asyncio.sleep", new=AsyncMock()):
        await worker.run_pass()
    assert not worker._unresolved_strategy
    assert seen_pass4[0] == "ALT2-USD"
    assert worker._priority_cursor == (cursor_after_init + 2) % worker._priority_size


@pytest.mark.asyncio
async def test_urgent_strategy_skipping_cursor_advances_routine_cursor_past_attempted_pair() -> (
    None
):
    """Skipping an urgent pair at the cursor advances routine rotation past the pair actually run.

    Given: Priority pairs A, B, C, D with the routine priority cursor pointing at A
        while A is queued as an unresolved strategy pair and two priority slots are available.
    When: One pass visits [fair, urgent A, routine B] and A succeeds, followed by another pass.
    Then: The routine cursor advances past B to C so the next pass starts at C without repeating B.
    """
    fixture = _Fixture()
    policy = CatchupPolicy(
        priority_symbols=("A-USD", "B-USD", "C-USD", "D-USD"), symbols_per_pass=3
    )
    worker = fixture.worker(policy)
    fixture.symbols = ["A-USD", "B-USD", "C-USD", "D-USD", "FAIR0-USD", "FAIR1-USD"]
    worker._callbacks = replace(
        worker._callbacks,
        strategy_priority=lambda _symbols, _configured: ["A-USD"],
    )
    worker._initial = False
    worker._priority_cursor = 0
    worker._unresolved_strategy["A-USD"] = None
    visited: list[str] = []

    async def acquire(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        visited.append(symbol)
        return []

    fixture.client.get_closed_1m_candles.side_effect = acquire
    with patch("asyncio.sleep", new=AsyncMock()):
        await worker.run_pass()
        assert visited == ["FAIR0-USD", "A-USD", "B-USD"]
        assert not worker._unresolved_strategy
        assert worker._priority_cursor == 2
        visited.clear()
        await worker.run_pass()
    assert visited == ["FAIR1-USD", "C-USD", "D-USD"]
    assert worker._priority_cursor == 0


@pytest.mark.asyncio
async def test_pass_deadline_timeout_tracks_inflight_strategy_symbol() -> None:
    """An outer pass deadline timeout queues the interrupted strategy pair for the next pass.

    Given: An active strategy pair whose fetch stalls longer than pass_seconds while
        attempt_seconds exceeds pass_seconds.
    When: run_pass hits its outer pass_seconds deadline mid-request.
    Then: TimeoutError propagates and the interrupted strategy pair is retained in the
        unresolved strategy queue so the next pass prioritizes it first.
    """
    fixture = _Fixture()
    policy = CatchupPolicy(
        priority_symbols=("BTC-EUR", "ETH-EUR", "XRP-EUR", "EUR-USD"),
        attempt_seconds=5.0,
        pass_seconds=0.01,
        symbols_per_pass=3,
    )
    worker = fixture.worker(policy)
    fixture.symbols = ["BTC-EUR", "ETH-EUR", "XRP-EUR", "EUR-USD", "ALT0-USD"]
    worker._callbacks = replace(
        worker._callbacks,
        strategy_priority=lambda _symbols, _configured: ["BTC-EUR"],
    )
    worker._initial = False
    worker._priority_cursor = 0

    async def stall_btc(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        if symbol == "BTC-EUR":
            await asyncio.Event().wait()
        return []

    fixture.client.get_closed_1m_candles.side_effect = stall_btc
    with pytest.raises(TimeoutError):
        await worker.run_pass()
    assert list(worker._unresolved_strategy) == ["BTC-EUR"]


@pytest.mark.asyncio
async def test_external_cancel_during_pass_does_not_pollute_unresolved_strategy() -> None:
    """External task cancellation propagates without queueing the cancelled strategy pair.

    Given: An active strategy pair mid-request inside run_pass when the worker is cancelled.
    When: An external cancellation interrupts the in-flight strategy fetch.
    Then: CancelledError propagates cleanly and the unresolved strategy queue stays empty.
    """
    fixture = _Fixture()
    worker = fixture.worker()
    fixture.symbols = ["BTC-EUR", "ETH-EUR", "ALT0-USD"]
    worker._callbacks = replace(
        worker._callbacks,
        strategy_priority=lambda _symbols, _configured: ["BTC-EUR"],
    )
    entered = asyncio.Event()

    async def stall_btc(symbol: str, start: datetime, end: datetime) -> list[CandleUpdate]:
        if symbol == "BTC-EUR":
            entered.set()
            await asyncio.Event().wait()
        return []

    fixture.client.get_closed_1m_candles.side_effect = stall_btc
    task = asyncio.create_task(worker.run_pass())
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not worker._unresolved_strategy


@pytest.mark.asyncio
async def test_spot_catchup_insert_and_correct_wake_parked_repair_on_missing_minute() -> None:
    """Spot catchup inserts and corrections immediately wake parked missing-source repairs.

    Given: A Kraken Spot publisher holding a parked repair for a missing minute inside 5m.
    When: Catchup inserts the missing 1m row or corrects a false zero row.
    Then: Each committed 1m row clears ``waiting_for_source`` and signals the repair loop.
    """
    publisher = _publisher()
    publisher._candle_aggregator = CandleAggregator(["5m"])
    publisher._instrument_id_to_symbol["inst-btc"] = "BTC-USD"
    minute = START + timedelta(minutes=2)
    key = _CandleRepairKey("BTC-USD", "5m", START)
    expected = frozenset(START + timedelta(minutes=i) for i in range(5))
    publisher._schedule_seeded_incomplete_candle_repair_key(key, expected, historical_only=True)
    pending = publisher._pending_candle_repairs[key]
    publisher._park_candle_repair_for_source(key, pending)
    publisher._candle_repair_event.clear()

    one_m_row = {**_row(27), "instrument_public_id": "inst-btc", "open_at": minute}
    repo = MagicMock(spec=Repository)
    repo.insert_missing_candles = AsyncMock(return_value=[one_m_row])
    repo.correct_false_zero_candles = AsyncMock(return_value=[one_m_row])
    publisher.repository = repo

    await publisher._insert_catchup_candle_rows([cast(CandleUpsertRow, one_m_row)])
    assert pending.waiting_for_source is False
    assert publisher._candle_repair_event.is_set()

    publisher._park_candle_repair_for_source(key, pending)
    publisher._candle_repair_event.clear()
    await publisher._correct_catchup_candle_rows([cast(CandleUpsertRow, one_m_row)])
    assert pending.waiting_for_source is False
    assert publisher._candle_repair_event.is_set()
