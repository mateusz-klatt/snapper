"""Focused witness tests for executor fill recovery and unresolved-frame retention."""

import asyncio
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from typing import cast
from unittest.mock import ANY
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import ccxt
import pytest

from snapper.application.trade.trade_service import TradeService
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import OrderEventEnum
from snapper.core.types import OrderExchange
from snapper.core.types import OrderTypeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import VenueEventInsertRow
from snapper.data.repository_types import VenueEventRow
from snapper.infrastructure.exchanges.adapters.kraken_futures import parse_kraken_futures_fill
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.implementations.kraken_futures import KrakenFuturesOrderFill
from snapper.messaging.executors import base as base_module
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderRequestData


class _WitnessExecutor(ExchangeExecutorService[KrakenExchangeClient]):
    """Concrete Kraken executor stub for fill-lock replacement witnesses."""

    def _create_exchange_client(self) -> KrakenExchangeClient:
        """Return an unconfigured Kraken client stub.

        Returns:
            A Kraken exchange client instance.
        """
        return KrakenExchangeClient()

    def _get_exchange_name(self) -> OrderExchange:
        """Return the Kraken exchange identifier.

        Returns:
            The Kraken exchange enum value.
        """
        return ExchangeEnum.KRAKEN


class _FuturesWitnessExecutor(ExchangeExecutorService[KrakenFuturesExchangeClient]):
    """Concrete Kraken Futures executor stub for Futures fill-provenance witnesses."""

    def _create_exchange_client(self) -> KrakenFuturesExchangeClient:
        """Return an unconfigured Kraken Futures client stub.

        Returns:
            A Kraken Futures exchange client instance.
        """
        return KrakenFuturesExchangeClient()

    def _get_exchange_name(self) -> OrderExchange:
        """Return the Kraken Futures exchange identifier.

        Returns:
            The Kraken Futures exchange enum value.
        """
        return ExchangeEnum.KRAKEN_FUTURES


def _setup_durable_futures_witness_executor() -> tuple[
    _FuturesWitnessExecutor,
    OrderRequestData,
    PendingOrderState,
    list[VenueEventInsertRow],
    list[ExecutionData],
]:
    """Create a Kraken Futures executor wired to mock SQL venue events and a publish ledger.

    Returns:
        Tuple of (executor, order, pending, inserted_rows, published_ledger).
    """
    order = OrderRequestData(
        public_id="req-fut-1",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=1,
        strategy_id="strat-1",
        instrument="BTC-USD-PERP",
        mode=ExecutionModeEnum.LIVE,
        side=TradeSideEnum.BUY,
        order_type=OrderTypeEnum.LIMIT,
        quantity=2.0,
        price=100.0,
        client_order_id="c1",
        exchange=ExchangeEnum.KRAKEN_FUTURES,
    )
    with patch.object(
        base_module, "get_settings", return_value=MagicMock(db_url="sqlite:///:memory:")
    ):
        executor = _FuturesWitnessExecutor()
    repo = AsyncMock(spec=SQLAlchemyRepository)
    inserted_rows: list[VenueEventInsertRow] = []

    async def insert_venue_event(row: VenueEventInsertRow) -> int:
        """Record each venue-event row into the witness list."""
        inserted_rows.append(row)
        return len(inserted_rows)

    repo.insert_venue_event = AsyncMock(side_effect=insert_venue_event)
    repo.insert_execution = AsyncMock(return_value=1)
    repo.get_fill_venue_events_for_order_identity = AsyncMock(return_value=[])
    repo.get_executions_for_order = AsyncMock(return_value=[])
    repo.get_order_identity_for_client_order_id = AsyncMock(return_value=None)
    executor.repository = repo
    executor.exchange_client = AsyncMock(spec=KrakenFuturesExchangeClient)
    executor.exchange_client.repository = repo
    executor.exchange_client._tracker = MagicMock()
    executor.exchange_client._log_order_update_to_db = AsyncMock(return_value=1)
    executor.exchange_client._log_execution_to_db = AsyncMock(return_value=1)
    executor.exchange_client.get_order_fill_summary = AsyncMock(return_value=None)
    executor.exchange_client.supports_fill_summary = False
    ledger: list[ExecutionData] = []

    async def publish(_topic: str, fill: ExecutionData) -> bool:
        """Record published fills into the test ledger."""
        ledger.append(fill)
        return True

    executor._publish_execution = AsyncMock(side_effect=publish)
    pending = PendingOrderState(
        request=order,
        db_order_id=1,
        exchange_order_id="ex-1",
        order_public_id="pub-c1",
        oneshot=False,
    )
    executor.pending_orders[order.client_order_id] = pending
    executor.client_by_exchange["ex-1"] = order.client_order_id
    return executor, order, pending, inserted_rows, ledger


def _build_witness_order() -> OrderRequestData:
    """Create a live Kraken order request for fill-lock witness testing.

    Returns:
        A live Kraken buy order request.
    """
    return OrderRequestData(
        public_id="req-1",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=1,
        strategy_id="strat-1",
        instrument="BTC-EUR",
        mode=ExecutionModeEnum.LIVE,
        side=TradeSideEnum.BUY,
        order_type=OrderTypeEnum.LIMIT,
        quantity=2.0,
        price=100.0,
        client_order_id="c1",
        exchange=ExchangeEnum.KRAKEN,
    )


@pytest.mark.asyncio
async def test_fill_waiting_on_replaced_holder_recorrelates_to_new_holder() -> None:
    """Re-correlate a frame whose pending holder was replaced while it waited on the fill lock.

    Given: A tracked Kraken order whose pending holder holds its fill lock while F1 waits,
    When: The pending entry is replaced by a fresh PendingOrderState before the old lock releases,
    Then: The executor logs the holder change, retries correlation against the new holder,
        and books F1 once onto the replacement holder.
    """
    order = _build_witness_order()
    with patch.object(
        base_module, "get_settings", return_value=MagicMock(db_url="sqlite:///:memory:")
    ):
        executor = _WitnessExecutor()
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.insert_venue_event = AsyncMock(return_value=1)
    repo.insert_execution = AsyncMock(return_value=1)
    executor.repository = repo
    executor.exchange_client = AsyncMock(spec=KrakenExchangeClient)
    executor.exchange_client.repository = repo
    executor.exchange_client._tracker = MagicMock()
    executor.exchange_client._log_order_to_db = AsyncMock(return_value=(1, "pub-c1"))
    executor.exchange_client._log_order_update_to_db = AsyncMock(return_value=1)
    executor.exchange_client._log_execution_to_db = AsyncMock(return_value=1)
    executor.exchange_client.get_order_fill_summary = AsyncMock(return_value=None)
    executor.exchange_client.supports_fill_summary = False
    ledger: list[ExecutionData] = []

    async def publish(_topic: str, fill: ExecutionData) -> bool:
        """Record published fills into the test ledger."""
        ledger.append(fill)
        return True

    executor._publish_execution = AsyncMock(side_effect=publish)
    executor._record_venue_event = AsyncMock(return_value=True)
    old_holder = PendingOrderState(
        request=order, exchange_order_id="ex-1", order_public_id="pub-c1", oneshot=False
    )
    replacement = PendingOrderState(
        request=order, exchange_order_id="ex-1", order_public_id="pub-c1", oneshot=False
    )
    executor.pending_orders[order.client_order_id] = old_holder
    executor.client_by_exchange["ex-1"] = order.client_order_id
    frame = ExecutionUpdate(
        order_id="ex-1",
        exec_type="trade",
        exec_id="F1",
        symbol="BTC-EUR",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.OPEN,
        timestamp=datetime.now(UTC),
        last_qty=0.4,
        cum_qty=0.4,
        last_price=100.0,
        fees=[ExecutionFeeBreakdown(asset="EUR", quantity=0.04)],
    )

    await old_holder.fill_lock.acquire()
    waiting = asyncio.create_task(executor._process_execution(frame))
    await asyncio.sleep(0)
    executor.pending_orders[order.client_order_id] = replacement
    with patch.object(base_module.logger, "warning") as warning:
        old_holder.fill_lock.release()
        await waiting

    assert any(
        "waited on the fill lock while tracking changed" in c.args[0]
        for c in warning.call_args_list
    )
    assert [fill.trade_id for fill in ledger] == ["F1"]
    assert replacement.last_seen_cum_qty == pytest.approx(0.4)
    assert old_holder.last_seen_cum_qty == pytest.approx(0.0)


def _setup_durable_witness_executor(
    *,
    publish_ok: list[bool] | None = None,
    insert_failures: int = 0,
) -> tuple[
    _WitnessExecutor,
    OrderRequestData,
    PendingOrderState,
    list[VenueEventInsertRow],
    list[ExecutionData],
]:
    """Create a Kraken executor wired to mock SQL venue-event inserts and a publish ledger.

    Args:
        publish_ok: Optional sequence of publish outcomes (defaults to always True).
        insert_failures: Number of initial ``insert_venue_event`` calls that raise.

    Returns:
        Tuple of (executor, order, pending, inserted_rows, published_ledger).
    """
    order = _build_witness_order()
    with patch.object(
        base_module, "get_settings", return_value=MagicMock(db_url="sqlite:///:memory:")
    ):
        executor = _WitnessExecutor()
    repo = AsyncMock(spec=SQLAlchemyRepository)
    inserted_rows: list[VenueEventInsertRow] = []
    remaining_failures = insert_failures

    async def insert_venue_event(row: VenueEventInsertRow) -> int:
        """Fail the first ``insert_failures`` calls, then record each venue-event row."""
        nonlocal remaining_failures
        if remaining_failures > 0:
            remaining_failures -= 1
            raise RuntimeError("transient venue_events insert failure")
        inserted_rows.append(row)
        return len(inserted_rows)

    repo.insert_venue_event = AsyncMock(side_effect=insert_venue_event)
    repo.insert_execution = AsyncMock(return_value=1)
    repo.get_fill_venue_events_for_order_identity = AsyncMock(return_value=[])
    repo.get_executions_for_order = AsyncMock(return_value=[])
    repo.get_order_identity_for_client_order_id = AsyncMock(return_value=None)
    executor.repository = repo
    executor.exchange_client = AsyncMock(spec=KrakenExchangeClient)
    executor.exchange_client.repository = repo
    executor.exchange_client._tracker = MagicMock()
    executor.exchange_client._log_order_to_db = AsyncMock(return_value=(1, "pub-c1"))
    executor.exchange_client._log_order_update_to_db = AsyncMock(return_value=1)
    executor.exchange_client._log_execution_to_db = AsyncMock(return_value=1)
    executor.exchange_client.get_order_fill_summary = AsyncMock(return_value=None)
    executor.exchange_client.supports_fill_summary = False
    ledger: list[ExecutionData] = []
    outcomes = list(publish_ok) if publish_ok is not None else []

    async def publish(_topic: str, fill: ExecutionData) -> bool:
        """Publish according to ``outcomes`` (defaulting to True) and record successes."""
        if outcomes and not outcomes.pop(0):
            return False
        ledger.append(fill)
        return True

    executor._publish_execution = AsyncMock(side_effect=publish)
    pending = PendingOrderState(
        request=order,
        db_order_id=1,
        exchange_order_id="ex-1",
        order_public_id="pub-c1",
        oneshot=False,
    )
    executor.pending_orders[order.client_order_id] = pending
    executor.client_by_exchange["ex-1"] = order.client_order_id
    return executor, order, pending, inserted_rows, ledger


def _witness_fill(
    exec_id: str | None,
    last_qty: float,
    cum_qty: float | None,
    fee: float = 0.12,
    order_id: str = "ex-1",
) -> ExecutionUpdate:
    """Build a Kraken trade ExecutionUpdate for witness tests."""
    return ExecutionUpdate(
        order_id=order_id,
        exec_type="trade",
        exec_id=exec_id,
        symbol="BTC-EUR",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.OPEN,
        timestamp=datetime.now(UTC),
        last_qty=last_qty,
        cum_qty=cum_qty,
        last_price=100.0,
        fees=[ExecutionFeeBreakdown(asset="EUR", quantity=fee)],
    )


def _witness_snapshot(
    order: OrderRequestData,
    filled: float,
    status: ExchangeOrderStatusEnum = ExchangeOrderStatusEnum.OPEN,
) -> ExchangeOrderSnapshot:
    """Build a venue order snapshot for witness tests."""
    return ExchangeOrderSnapshot(
        id="ex-1",
        client_order_id=order.client_order_id,
        symbol=order.instrument,
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        status=status,
        price=100.0,
        amount=float(order.quantity),
        filled=filled,
        remaining=max(0.0, float(order.quantity) - filled),
        timestamp=datetime.now(UTC).timestamp(),
    )


@pytest.mark.asyncio
async def test_unresolved_fill_survives_first_insert_failure_and_replays_exact_id_and_fee() -> None:
    """Keep a retained unresolved fill on durable insert failure so exact ID and fee survive.

    Given: A tracked Kraken order with retained frame T-orig (0.4, fee 0.12 EUR) and a first
        insert_venue_event call that raises,
    When: Reconciliation retries once while DB writes fail, then retries once DB heals,
    Then: First cycle defers with no recon corrective and keeps T-orig retained; second cycle
        writes and publishes exact exec_id T-orig with fee 0.12 EUR and empties retained frames.
    """
    executor, order, pending, inserted, ledger = _setup_durable_witness_executor(insert_failures=1)
    frame = _witness_fill("T-orig", 0.4, 0.4, fee=0.12)
    executor._unresolved_fill_frames["ex-1"] = [frame]
    snapshot = _witness_snapshot(order, 0.4)

    first = await executor._reconcile_fill_gap(ExchangeEnum.KRAKEN, "ex-1", pending, snapshot)

    assert first == "deferred"
    assert executor._unresolved_fill_frames == {"ex-1": [frame]}
    assert inserted == []
    assert ledger == []

    second = await executor._reconcile_fill_gap(ExchangeEnum.KRAKEN, "ex-1", pending, snapshot)

    assert second == "emitted"
    assert executor._unresolved_fill_frames == {}
    assert [row["exec_id"] for row in inserted] == ["T-orig"]
    assert inserted[0]["fee"] == pytest.approx(0.12)
    assert inserted[0]["fee_asset"] == "EUR"
    assert [fill.trade_id for fill in ledger] == ["T-orig"]
    assert ledger[0].fee == pytest.approx(0.12)
    assert ledger[0].fee_asset == "EUR"
    assert pending.last_seen_cum_qty == pytest.approx(0.4)


@pytest.mark.asyncio
async def test_unresolved_fill_insert_failure_stops_later_frame_from_overtaking() -> None:
    """Stop replaying later retained frames when an earlier frame fails its durable insert.

    Given: Two retained cumulative frames T1 (0.4, fee 0.10) and T2 (1.0, fee 0.15) where the
        first durable insert raises,
    When: _retry_unresolved_fill_frames_for_order runs once failing and once succeeding,
    Then: Both frames remain retained in order after the failure, then both persist and publish
        in order with their own IDs and fees once inserts succeed.
    """
    executor, _, pending, inserted, ledger = _setup_durable_witness_executor(insert_failures=1)
    f1 = _witness_fill("T1", 0.4, 0.4, fee=0.10)
    f2 = _witness_fill("T2", 0.6, 1.0, fee=0.15)
    executor._unresolved_fill_frames["ex-1"] = [f1, f2]

    await executor._retry_unresolved_fill_frames_for_order("ex-1")

    assert executor._unresolved_fill_frames == {"ex-1": [f1, f2]}
    assert inserted == []
    assert ledger == []

    await executor._retry_unresolved_fill_frames_for_order("ex-1")

    assert executor._unresolved_fill_frames == {}
    assert [row["exec_id"] for row in inserted] == ["T1", "T2"]
    assert [row["fill_size"] for row in inserted] == [pytest.approx(0.4), pytest.approx(0.6)]
    assert [row["fee"] for row in inserted] == [pytest.approx(0.10), pytest.approx(0.15)]
    assert [fill.trade_id for fill in ledger] == ["T1", "T2"]
    assert pending.last_seen_cum_qty == pytest.approx(1.0)


@pytest.mark.asyncio
async def test_idless_cumulative_unresolved_fill_stays_retained_until_publish_succeeds() -> None:
    """Keep an id-less cumulative unresolved fill retained across a transient publish failure.

    Given: An id-less cumulative frame (0.4, fee 0.04 EUR) retained in _unresolved_fill_frames
        whose first publish attempt returns False and second returns True,
    When: _retry_unresolved_fill_frames_for_order runs twice,
    Then: The durable row is written once, the frame stays retained after the failed publish,
        and the second attempt publishes 0.4 with fee 0.04 EUR without duplicating the DB row.
    """
    executor, _, pending, inserted, ledger = _setup_durable_witness_executor(
        publish_ok=[False, True]
    )
    frame = _witness_fill(None, 0.4, 0.4, fee=0.04)
    executor._unresolved_fill_frames["ex-1"] = [frame]

    await executor._retry_unresolved_fill_frames_for_order("ex-1")

    assert len(inserted) == 1
    assert ledger == []
    assert executor._unresolved_fill_frames == {"ex-1": [frame]}

    await executor._retry_unresolved_fill_frames_for_order("ex-1")

    assert len(inserted) == 1
    assert len(ledger) == 1
    assert ledger[0].last_size == pytest.approx(0.4)
    assert ledger[0].fee == pytest.approx(0.04)
    assert pending.last_seen_cum_qty == pytest.approx(0.4)
    assert executor._unresolved_fill_frames == {}


@pytest.mark.asyncio
async def test_live_idless_fill_sets_has_idless_recorded_fills_on_watermark_advance() -> None:
    """Mark has_idless_recorded_fills when a live id-less fill advances the durable watermark.

    Given: A tracked Kraken order with has_idless_recorded_fills initially False,
    When: A live id-less fill (0.4) is booked and the order later becomes recovery-blocked and
        receives a delta-only fill,
    Then: has_idless_recorded_fills is True after the live fill, so the blocked delta-only fill
        is retained as unresolved rather than recorded with an additive cumulative.
    """
    executor, _, pending, inserted, _ = _setup_durable_witness_executor()
    assert pending.has_idless_recorded_fills is False

    await executor._process_execution(_witness_fill(None, 0.4, 0.4, fee=0.04))

    assert pending.has_idless_recorded_fills is True
    assert len(inserted) == 1

    pending.recovery_blocked = "executions unreadable"
    delta_only = _witness_fill("F2", 0.3, None, fee=0.03)
    with patch.object(base_module.logger, "critical"):
        await executor._process_execution(delta_only)

    assert len(inserted) == 1
    assert executor._unresolved_fill_frames == {"ex-1": [delta_only]}


@pytest.mark.asyncio
async def test_unresolved_fill_defers_corrective_and_holds_cancel_and_disappeared_terminals() -> (
    None
):
    """Hold correctives, REST cancels, stream cancels, and disappeared terminals on unresolved frames.

    Given: An unblocked tracked order carrying a retained delta-only frame in _unresolved_fill_frames,
    When: Fill-gap recon, REST cancel finalization, stream cancel, and disappeared-order recon run,
    Then: No synthetic corrective or order_terminal is recorded, no cancel event publishes, and
        tracking correlation stays intact so the retained frame is never orphaned.
    """
    executor, order, pending, inserted, ledger = _setup_durable_witness_executor()
    retained = _witness_fill("D1", 0.4, None, fee=0.04)
    executor._unresolved_fill_frames["ex-1"] = [retained]
    record_terminal = AsyncMock(return_value="BTC-EUR")
    publish_cancel = AsyncMock()
    publish_stream_terminal = AsyncMock(return_value=True)
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_cancel_event = publish_cancel
    executor._publish_stream_terminal_event = publish_stream_terminal
    open_snapshot = _witness_snapshot(order, 0.4, ExchangeOrderStatusEnum.OPEN)

    gap_result = await executor._reconcile_fill_gap(
        ExchangeEnum.KRAKEN, "ex-1", pending, open_snapshot
    )
    assert gap_result == "deferred"
    assert inserted == []
    assert ledger == []

    cancel = OrderCancelData(
        public_id="cancel-1",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=2,
        exchange=ExchangeEnum.KRAKEN,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    assert await executor._finalize_successful_cancel(cancel, ExchangeEnum.KRAKEN, 0.0) is False
    assert pending.cancel_event_held is True
    assert order.client_order_id in executor.pending_orders
    assert executor.client_by_exchange.get("ex-1") == order.client_order_id

    stream_cancel = ExecutionUpdate(
        order_id="ex-1",
        exec_type="canceled",
        symbol=order.instrument,
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.CANCELED,
        timestamp=datetime.now(UTC),
    )
    assert (
        await executor._handle_cancellation(
            stream_cancel, "ex-1", order.client_order_id, ExchangeEnum.KRAKEN
        )
        is True
    )
    assert pending.stream_terminal_pending is stream_cancel
    assert order.client_order_id in executor.pending_orders

    canceled_snapshot = _witness_snapshot(order, 0.0, ExchangeOrderStatusEnum.CANCELED)
    cast(AsyncMock, executor.exchange_client).get_order = AsyncMock(return_value=canceled_snapshot)
    emit_terminal = AsyncMock()
    executor._emit_disappeared_terminal = emit_terminal

    await executor._reconcile_disappeared_order(ExchangeEnum.KRAKEN, "ex-1", pending)

    emit_terminal.assert_not_awaited()
    record_terminal.assert_not_awaited()
    publish_cancel.assert_not_awaited()
    publish_stream_terminal.assert_not_awaited()
    assert order.client_order_id in executor.pending_orders
    assert executor.client_by_exchange.get("ex-1") == order.client_order_id
    assert executor._unresolved_fill_frames == {"ex-1": [retained]}


@pytest.mark.asyncio
async def test_retain_unresolved_fill_uses_explicit_exchange_order_id_fallback() -> None:
    """Bucket retained frames under the correlated exchange_order_id when execution.order_id is empty.

    Given: A blocked order and a former tracked order both correlated to exchange_order_id ex-1,
    When: _record_blocked_fill and _settle_fill_after_tracking_ended retain frames with order_id='',
    Then: Both frames are stored under key 'ex-1' with order_id='ex-1' so replay correlates them.
    """
    executor, order, pending, _, ledger = _setup_durable_witness_executor()
    pending.recovery_blocked = "the venue_events read failed"
    pending.recorded_plane_unread = True
    empty_oid_fill = _witness_fill("F1", 0.4, 0.4, fee=0.04, order_id="")

    with patch.object(base_module.logger, "critical"):
        await executor._record_blocked_fill(
            empty_oid_fill, pending, "ex-1", order, ExchangeEnum.KRAKEN
        )

    assert "" not in executor._unresolved_fill_frames
    assert list(executor._unresolved_fill_frames) == ["ex-1"]
    assert executor._unresolved_fill_frames["ex-1"][0].order_id == "ex-1"

    pending.recovery_blocked = None
    pending.recorded_plane_unread = False
    await executor._retry_unresolved_fill_frames_for_order("ex-1")
    assert [fill.trade_id for fill in ledger] == ["F1"]
    assert executor._unresolved_fill_frames == {}

    second_empty_oid = _witness_fill("F2", 0.3, 0.7, fee=0.03, order_id="")
    with patch.object(base_module.logger, "critical"):
        executor._settle_fill_after_tracking_ended(second_empty_oid, pending, ExchangeEnum.KRAKEN)

    assert "" not in executor._unresolved_fill_frames
    assert list(executor._unresolved_fill_frames) == ["ex-1"]
    assert executor._unresolved_fill_frames["ex-1"][0].order_id == "ex-1"


@pytest.mark.asyncio
async def test_blocked_idless_live_fills_are_not_recorded_or_silently_dropped_on_unblock() -> None:
    """Retain id-less live fills while blocked so redelivery cannot inflate and unblock publishes them.

    Given: A recovery-blocked order receiving (a) redelivered id-less delta-only fills and
        (b) an id-less cumulative fill (0.4, fee 0.04 EUR),
    When: The fills arrive while blocked and _retry_blocked_recovery later unblocks in-process,
    Then: Neither fill writes a record_only venue_event while blocked, redelivery does not inflate
        cumulatives, and the cumulative id-less fill publishes 0.4 with fee 0.04 EUR on unblock.
    """
    executor, order, pending, inserted, ledger = _setup_durable_witness_executor()
    pending.recovery_blocked = "executions unreadable"
    delta_idless = _witness_fill(None, 0.3, None, fee=0.03)

    with patch.object(base_module.logger, "critical"):
        await executor._process_execution(delta_idless)
        await executor._process_execution(delta_idless)

    assert inserted == []
    assert executor._unresolved_fill_frames == {"ex-1": [delta_idless]}

    executor2, order2, pending2, inserted2, ledger2 = _setup_durable_witness_executor()
    pending2.recovery_blocked = "executions unreadable"
    cum_idless = _witness_fill(None, 0.4, 0.4, fee=0.04)

    with patch.object(base_module.logger, "critical"):
        await executor2._process_execution(cum_idless)

    assert inserted2 == []
    assert executor2._unresolved_fill_frames == {"ex-1": [cum_idless]}

    snapshot = _witness_snapshot(order2, 0.4)
    gap_result = await executor2._reconcile_fill_gap(
        ExchangeEnum.KRAKEN, "ex-1", pending2, snapshot
    )

    assert gap_result == "no_gap"
    assert pending2.recovery_blocked is None
    assert executor2._unresolved_fill_frames == {}
    assert len(inserted2) == 1
    assert len(ledger2) == 1
    assert ledger2[0].last_size == pytest.approx(0.4)
    assert ledger2[0].fee == pytest.approx(0.04)
    assert pending2.last_seen_cum_qty == pytest.approx(0.4)


@pytest.mark.asyncio
async def test_finish_recovered_order_holds_terminal_when_unpublished_or_unresolved_fills_remain() -> (
    None
):
    """Hold startup recovery terminals when unpublished or unresolved fills remain on a lagging snapshot.

    Given: Two recovered orders facing lagging terminal snapshots (filled=0.0): one with a queued
        unpublished fill whose publish still fails, and one with a retained delta-only unresolved frame,
    When: _finish_recovered_order runs with classification='terminal',
    Then: Both return True (held), neither emits a disappeared terminal, and both stay tracked.
    """
    executor1, order1, pending1, _, _ = _setup_durable_witness_executor(publish_ok=[False])
    f1 = _witness_fill("F1", 0.4, 0.4, fee=0.04)
    pending1.unpublished_fills["F1"] = f1
    pending1.unpublished_fees["F1"] = (0.04, "EUR")
    emit1 = AsyncMock()
    executor1._emit_disappeared_terminal = emit1
    lagging_closed = _witness_snapshot(order1, 0.0, ExchangeOrderStatusEnum.CLOSED)

    held1 = await executor1._finish_recovered_order(
        order1.client_order_id, "ex-1", lagging_closed, "terminal", ExchangeEnum.KRAKEN
    )

    assert held1 is True
    emit1.assert_not_awaited()
    assert order1.client_order_id in executor1.pending_orders

    executor2, order2, _, _, _ = _setup_durable_witness_executor()
    executor2._unresolved_fill_frames["ex-1"] = [_witness_fill("D1", 0.4, None, fee=0.04)]
    emit2 = AsyncMock()
    executor2._emit_disappeared_terminal = emit2
    lagging_canceled = _witness_snapshot(order2, 0.0, ExchangeOrderStatusEnum.CANCELED)

    held2 = await executor2._finish_recovered_order(
        order2.client_order_id, "ex-1", lagging_canceled, "terminal", ExchangeEnum.KRAKEN
    )

    assert held2 is True
    emit2.assert_not_awaited()
    assert order2.client_order_id in executor2.pending_orders


@pytest.mark.asyncio
async def test_unblock_defers_when_replayed_unresolved_frame_publish_fails() -> None:
    """Defer fill-gap reconciliation when an unblocked retained frame records durably but fails publish.

    Given: A blocked order with retained cumulative frame F1 (0.4, fee 0.04 EUR) where durable
        insert succeeds on unblock but ZMQ publish returns False,
    When: _reconcile_fill_gap unblocks the order against a snapshot filled=0.4,
    Then: _reconcile_fill_gap returns 'deferred', moves F1 into unpublished_fills, empties
        _unresolved_fill_frames, and emits no synthetic recon corrective.
    """
    executor, order, pending, inserted, ledger = _setup_durable_witness_executor(publish_ok=[False])
    pending.recovery_blocked = "the venue_events read failed"
    pending.recorded_plane_unread = True
    f1 = _witness_fill("F1", 0.4, 0.4, fee=0.04)
    executor._unresolved_fill_frames["ex-1"] = [f1]

    result = await executor._reconcile_fill_gap(
        ExchangeEnum.KRAKEN, "ex-1", pending, _witness_snapshot(order, 0.4)
    )

    assert result == "deferred"
    assert pending.recovery_blocked is None
    assert executor._unresolved_fill_frames == {}
    assert list(pending.unpublished_fills) == ["F1"]
    assert [row["exec_id"] for row in inserted] == ["F1"]
    assert ledger == []


@pytest.mark.asyncio
async def test_failed_unblock_replay_does_not_let_live_fill_absorb_retained_fees() -> None:
    """Drain retained frames ahead of a live fill after a failed unblock replay (Claude B2a).

    Given: A blocked order retaining F1 (0.2, fee 0.2) and F2 (0.3, fee 0.3), whose venue_events
        heal with F0 (0.2, fee 0.2) while the first unblock publish of F0 returns False,
    When: Publish heals and a live F3 (0.3, cum 1.0, fee 0.3) arrives before reconciliation,
    Then: F0, F1, F2, and F3 all book in exact order with total qty 1.0 and total fee 1.0 EUR.
    """
    executor, order, pending, _, ledger = _setup_durable_witness_executor(publish_ok=[False])
    pending.recovery_blocked = "the venue_events read failed"
    pending.recorded_plane_unread = True
    f1 = _witness_fill("F1", 0.2, 0.4, fee=0.2)
    f2 = _witness_fill("F2", 0.3, 0.7, fee=0.3)
    with patch.object(base_module.logger, "critical"):
        await executor._process_execution(f1)
        await executor._process_execution(f2)
    assert len(executor._unresolved_fill_frames["ex-1"]) == 2

    repo = cast(AsyncMock, executor.repository)
    repo.get_fill_venue_events_for_order_identity.return_value = [
        {
            "id": 1,
            "event_type": "fill_observed",
            "exec_id": "F0",
            "fill_size": 0.2,
            "cum_fill_size": 0.2,
            "fill_price": 100.0,
            "fee": 0.2,
            "fee_asset": "EUR",
            "side": "buy",
            "status": "open",
            "payload_json": None,
            "venue_timestamp": datetime.now(UTC),
            "timestamp": datetime.now(UTC),
            "liquidity_role": "taker",
        }
    ]

    result = await executor._reconcile_fill_gap(
        ExchangeEnum.KRAKEN, "ex-1", pending, _witness_snapshot(order, 0.7)
    )
    assert result == "deferred"
    assert pending.recovery_blocked is None

    await executor._process_execution(_witness_fill("F3", 0.3, 1.0, fee=0.3))
    await executor._retry_pending_reconciliation_work()

    assert [fill.trade_id for fill in ledger] == ["F0", "F1", "F2", "F3"]
    assert sum(fill.last_size for fill in ledger) == pytest.approx(1.0)
    assert sum(fill.fee for fill in ledger) == pytest.approx(1.0)
    assert executor._unresolved_fill_frames == {}


@pytest.mark.asyncio
async def test_live_fill_waiting_on_unblock_lock_cannot_overtake_retained_frames() -> None:
    """Drain retained frames under the fill lock during unblock so waiting F3 keeps all fees (B2b).

    Given: A blocked order retaining F1 (0.2, fee 0.2) and F2 (0.3, fee 0.3),
    When: A live F3 (0.3, cum 1.0, fee 0.3) starts waiting on pending.fill_lock during the locked
        re-check of _retry_blocked_recovery,
    Then: F1 and F2 drain before the lock releases, then F3 books with total fee 0.8 EUR.
    """
    executor, order, pending, _, ledger = _setup_durable_witness_executor()
    pending.recovery_blocked = "the venue_events read failed"
    pending.recorded_plane_unread = True
    with patch.object(base_module.logger, "critical"):
        await executor._process_execution(_witness_fill("F1", 0.2, 0.4, fee=0.2))
        await executor._process_execution(_witness_fill("F2", 0.3, 0.7, fee=0.3))

    reads: list[bool] = []
    live_tasks: list[asyncio.Task[None]] = []

    async def heal(
        _order_public_id: str, _as_of: datetime, *, clock_free: bool = False
    ) -> list[dict[str, object]]:
        """Spawn live F3 during the locked proof re-check."""
        _ = clock_free
        reads.append(pending.fill_lock.locked())
        if len(reads) == 2:
            live_tasks.append(
                asyncio.create_task(
                    executor._process_execution(_witness_fill("F3", 0.3, 1.0, fee=0.3))
                )
            )
            await asyncio.sleep(0)
        return []

    repo = cast(AsyncMock, executor.repository)
    repo.get_executions_for_order.side_effect = heal

    result = await executor._reconcile_fill_gap(
        ExchangeEnum.KRAKEN, "ex-1", pending, _witness_snapshot(order, 1.0)
    )
    assert result == "emitted"
    await live_tasks[0]

    assert reads == [False, True]
    assert [fill.trade_id for fill in ledger] == ["F1", "F2", "F3"]
    assert sum(fill.last_size for fill in ledger) == pytest.approx(1.0)
    assert sum(fill.fee for fill in ledger) == pytest.approx(0.8)
    assert executor._unresolved_fill_frames == {}


@pytest.mark.asyncio
async def test_live_fill_behind_blocking_unresolved_frame_retains_and_ignores_synthetic_frames() -> (
    None
):
    """Retain live fills behind blocking unresolved frames while ignoring recon and status-only frames.

    Given: An unblocked tracked order holding a retained delta-only frame D1 in _unresolved_fill_frames,
    When: A live fill F2, a recon corrective, and a status-only filled frame arrive,
    Then: F2 is retained behind D1 without overtaking it, while recon and status-only frames are
        neither booked nor stored as unresolved fills.
    """
    executor, order, pending, inserted, ledger = _setup_durable_witness_executor()
    d1 = _witness_fill("D1", 0.4, None, fee=0.04)
    executor._unresolved_fill_frames["ex-1"] = [d1]
    f2 = _witness_fill("F2", 0.3, 0.7, fee=0.03)
    recon = _witness_fill("recon-ex-1-c0.7", 0.7, 0.7, fee=0.0)
    status_only = ExecutionUpdate(
        order_id="ex-1",
        exec_type="filled",
        symbol=order.instrument,
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.CLOSED,
        timestamp=datetime.now(UTC),
    )

    with patch.object(base_module.logger, "critical"):
        await executor._process_execution(f2)
        await executor._process_execution(recon)
        await executor._process_execution(status_only)

    assert inserted == []
    assert ledger == []
    assert order.client_order_id in executor.pending_orders
    assert executor._unresolved_fill_frames == {"ex-1": [d1, f2]}
    assert pending.last_seen_cum_qty == pytest.approx(0.0)


@pytest.mark.asyncio
async def test_unresolved_batch_completion_settles_duplicate_and_retains_unbooked_excess() -> None:
    """Retire duplicates and keep unbooked excess when an earlier retained frame completes the order.

    Given: A tracked order of quantity 0.4 holding [F1 (0.4), F2_dup (0.4), F3_excess (0.6)],
    When: _retry_unresolved_fill_frames_for_order drains the batch,
    Then: F1 completes and pops the order, F2_dup is retired without orphan-buffering, and
        F3_excess stays in _unresolved_fill_frames rather than entering the TTL orphan buffer.
    """
    executor, order, pending, _, ledger = _setup_durable_witness_executor()
    order.quantity = 0.4
    f1 = _witness_fill("F1", 0.4, 0.4, fee=0.04)
    f2_dup = _witness_fill("F2", 0.4, 0.4, fee=0.04)
    f3_excess = _witness_fill("F3", 0.2, 0.6, fee=0.02)
    executor._unresolved_fill_frames["ex-1"] = [f1, f2_dup, f3_excess]

    await executor._retry_unresolved_fill_frames_for_order("ex-1")

    assert [fill.trade_id for fill in ledger] == ["F1"]
    assert order.client_order_id not in executor.pending_orders
    assert executor._unresolved_fill_frames == {"ex-1": [f3_excess]}
    assert executor.orphaned_executions == {}
    assert pending.last_seen_cum_qty == pytest.approx(0.4)


@pytest.mark.asyncio
async def test_live_fill_settles_after_retained_frame_completes_order_under_lock() -> None:
    """Settle an incoming live fill when draining retained frames completes the order under lock.

    Given: A tracked order of quantity 0.4 holding retained completing frame F1 (0.4),
    When: Live duplicate F1_dup (cum 0.4) arrives via _process_execution,
    Then: F1 books and completes the order, and F1_dup settles cleanly without double-booking.
    """
    executor, order, _, _, ledger = _setup_durable_witness_executor()
    order.quantity = 0.4
    executor._unresolved_fill_frames["ex-1"] = [_witness_fill("F1", 0.4, 0.4, fee=0.04)]

    await executor._process_execution(_witness_fill("F1-dup", 0.4, 0.4, fee=0.04))

    assert [fill.trade_id for fill in ledger] == ["F1"]
    assert order.client_order_id not in executor.pending_orders
    assert executor._unresolved_fill_frames == {}


@pytest.mark.asyncio
async def test_retry_unresolved_frames_noops_when_empty_or_holder_changed_under_lock() -> None:
    """Skip retry cleanly when no frames exist or the holder changes while waiting on fill_lock.

    Given: An empty retry target and a tracked order whose holder is popped while retry waits
        for pending.fill_lock,
    When: _retry_unresolved_fill_frames_for_order runs for both,
    Then: Neither books anything and the retained frame stays untouched for the popped holder.
    """
    executor, order, pending, _, ledger = _setup_durable_witness_executor()
    await executor._retry_unresolved_fill_frames_for_order("unknown-oid")

    frame = _witness_fill("F1", 0.4, 0.4, fee=0.04)
    executor._unresolved_fill_frames["ex-1"] = [frame]
    pending.recovery_blocked = "executions unreadable"
    await executor._retry_unresolved_fill_frames_for_order("ex-1")
    assert ledger == []
    assert executor._unresolved_fill_frames == {"ex-1": [frame]}
    pending.recovery_blocked = None

    await pending.fill_lock.acquire()
    task = asyncio.create_task(executor._retry_unresolved_fill_frames_for_order("ex-1"))
    await asyncio.sleep(0)
    executor.pending_orders.pop(order.client_order_id)
    pending.fill_lock.release()
    await task

    assert ledger == []
    assert executor._unresolved_fill_frames == {"ex-1": [frame]}
    assert await executor._replay_before_correction(pending, "ex-1") is True
    executor._unresolved_fill_frames.clear()
    async with pending.fill_lock:
        assert (
            await executor._drain_unresolved_fill_frames_locked(
                pending, "ex-1", ExchangeEnum.KRAKEN
            )
            is True
        )


@pytest.mark.asyncio
async def test_reconcile_fill_gap_defers_when_unblocked_retained_frame_moves_to_unpublished() -> (
    None
):
    """Defer fill-gap reconciliation when draining an unblocked retained frame fails publish.

    Given: An unblocked tracked order holding retained cumulative frame F1 (0.4, fee 0.04) where
        durable insert succeeds and ZMQ publish returns False,
    When: _reconcile_fill_gap runs against a venue snapshot filled=0.4,
    Then: F1 moves to unpublished_fills and _reconcile_fill_gap returns 'deferred'.
    """
    executor, order, pending, inserted, ledger = _setup_durable_witness_executor(publish_ok=[False])
    executor._unresolved_fill_frames["ex-1"] = [_witness_fill("F1", 0.4, 0.4, fee=0.04)]

    result = await executor._reconcile_fill_gap(
        ExchangeEnum.KRAKEN, "ex-1", pending, _witness_snapshot(order, 0.4)
    )

    assert result == "deferred"
    assert executor._unresolved_fill_frames == {}
    assert list(pending.unpublished_fills) == ["F1"]
    assert [row["exec_id"] for row in inserted] == ["F1"]
    assert ledger == []


@pytest.mark.asyncio
async def test_held_cancel_records_cum_fill_size_after_recon_corrective_books_gap() -> None:
    """Stamp booked cum_fill_size on order_terminal after recon corrective clears a held cancel.

    Given: A confirmed REST cancel reporting 0.4 filled when nothing is booked yet,
    When: _finalize_successful_cancel holds the cancel, reconciliation emits the corrective for 0.4,
        and _finalize_successful_cancel retries,
    Then: order_terminal records cum_fill_size=0.4 and CANCELLED may publish cleanly.
    """
    executor, order, pending, inserted, ledger = _setup_durable_witness_executor()
    cancel = OrderCancelData(
        public_id="cancel-2",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=3,
        exchange=ExchangeEnum.KRAKEN,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    record_terminal = AsyncMock(return_value="BTC-EUR")
    executor._record_or_hold_order_terminal = record_terminal

    assert (
        await executor._finalize_successful_cancel(
            cancel, ExchangeEnum.KRAKEN, 0.4, proven_filled=0.4
        )
        is False
    )
    assert pending.cancel_event_held is True
    record_terminal.assert_not_awaited()

    canceled_snapshot = _witness_snapshot(order, 0.4, ExchangeOrderStatusEnum.CANCELED)
    gap_result = await executor._reconcile_fill_gap(
        ExchangeEnum.KRAKEN, "ex-1", pending, canceled_snapshot
    )
    assert gap_result == "emitted"
    assert len(ledger) == 1
    assert len(inserted) == 1

    assert await executor._finalize_successful_cancel(cancel, ExchangeEnum.KRAKEN) is True
    assert record_terminal.await_args is not None
    params = record_terminal.await_args.args[1]
    assert params["cum_fill_size"] == pytest.approx(0.4)
    assert pending.cancel_event_held is False
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
async def test_delta_only_fifo_head_with_published_exec_id_retires_and_drains_next_frame() -> None:
    """Retire a delta-only FIFO head whose exec_id is proven published and drain trailing frames.

    Given: A tracked order with exec_id F1 already in published_exec_ids (last_seen=0.4) and
        [D1(exec_id=F1, cum_qty=None), F2(exec_id=F2, cum_qty=0.7, fee=0.05)] retained,
    When: _drain_unresolved_fill_frames_locked runs under pending.fill_lock,
    Then: D1 retires without rebooking, F2 books 0.3 with fee 0.05 EUR, and the bucket empties.
    """
    executor, _, pending, inserted, ledger = _setup_durable_witness_executor()
    pending.published_exec_ids.add("F1")
    pending.last_seen_cum_qty = 0.4
    pending.last_recorded_cum_qty = 0.4
    d1 = _witness_fill("F1", 0.4, None, fee=0.10)
    f2 = _witness_fill("F2", 0.3, 0.7, fee=0.05)
    executor._unresolved_fill_frames["ex-1"] = [d1, f2]

    async with pending.fill_lock:
        drained = await executor._drain_unresolved_fill_frames_locked(
            pending, "ex-1", ExchangeEnum.KRAKEN
        )

    assert drained is True
    assert executor._unresolved_fill_frames == {}
    assert [row["exec_id"] for row in inserted] == ["F2"]
    assert [fill.trade_id for fill in ledger] == ["F2"]
    assert ledger[0].last_size == pytest.approx(0.3)
    assert ledger[0].fee == pytest.approx(0.05)
    assert pending.last_seen_cum_qty == pytest.approx(0.7)


@pytest.mark.asyncio
async def test_unblock_retires_retained_delta_duplicate_after_durable_queue_commits() -> None:
    """Retire a retained delta-only duplicate after unblock publishes the same exec_id from DB.

    Given: A blocked order (venue_events unreadable) retaining delta-only D1 (exec_id=F1, 0.4)
        and cumulative F2 (exec_id=F2, cum 0.7, fee 0.05),
    When: venue_events heals containing durable row F1 (0.4, fee 0.10) and _reconcile_fill_gap runs,
    Then: F1 publishes once from the durable queue, D1 retires without rebooking, and F2 books 0.3
        with fee 0.05 EUR (total qty 0.7, total fee 0.15 EUR, unresolved bucket empty).
    """
    executor, order, pending, _, ledger = _setup_durable_witness_executor()
    pending.recovery_blocked = "the venue_events read failed"
    pending.recorded_plane_unread = True
    d1 = _witness_fill("F1", 0.4, None, fee=0.10)
    f2 = _witness_fill("F2", 0.3, 0.7, fee=0.05)
    with patch.object(base_module.logger, "critical"):
        await executor._process_execution(d1)
        await executor._process_execution(f2)
    assert executor._unresolved_fill_frames == {"ex-1": [d1, f2]}

    repo = cast(AsyncMock, executor.repository)
    repo.get_fill_venue_events_for_order_identity.return_value = [
        {
            "id": 1,
            "event_type": "fill_observed",
            "exec_id": "F1",
            "fill_size": 0.4,
            "cum_fill_size": 0.4,
            "fill_price": 100.0,
            "fee": 0.10,
            "fee_asset": "EUR",
            "side": "buy",
            "status": "open",
            "payload_json": None,
            "venue_timestamp": datetime.now(UTC),
            "timestamp": datetime.now(UTC),
            "liquidity_role": "taker",
        }
    ]

    result = await executor._reconcile_fill_gap(
        ExchangeEnum.KRAKEN, "ex-1", pending, _witness_snapshot(order, 0.7)
    )

    assert result == "no_gap"
    assert pending.recovery_blocked is None
    assert executor._unresolved_fill_frames == {}
    assert [fill.trade_id for fill in ledger] == ["F1", "F2"]
    assert sum(fill.last_size for fill in ledger) == pytest.approx(0.7)
    assert sum(fill.fee for fill in ledger) == pytest.approx(0.15)


@pytest.mark.asyncio
async def test_delta_head_waits_for_unpublished_queue_and_keeps_unproven_heads_fail_closed() -> (
    None
):
    """Keep ordering behind an unpublished queue entry and hold truly unproven delta-only heads.

    Given: An order with [D1(exec_id=F1, cum=None), F2(cum=0.7)] where F1 sits in unpublished_fills
        and fails its first publish before succeeding, plus separate unproven id-less and unseen-id
        delta-only heads,
    When: _drain_unresolved_fill_frames_locked runs across failed and healed publishes and on
        unproven heads,
    Then: D1 and F2 stay held while F1 remains unpublished, drain in order once F1 publishes, and
        id-less or unseen-id delta-only heads remain fail-closed.
    """
    executor, _, pending, _, ledger = _setup_durable_witness_executor(
        publish_ok=[False, True, True]
    )
    f1_queued = _witness_fill("F1", 0.4, 0.4, fee=0.10)
    pending.recorded_exec_ids.add("F1")
    pending.last_recorded_cum_qty = 0.4
    pending.unpublished_fills["F1"] = f1_queued
    pending.unpublished_fees["F1"] = (0.10, "EUR")
    d1 = _witness_fill("F1", 0.4, None, fee=0.10)
    f2 = _witness_fill("F2", 0.3, 0.7, fee=0.05)
    executor._unresolved_fill_frames["ex-1"] = [d1, f2]

    async with pending.fill_lock:
        first = await executor._drain_unresolved_fill_frames_locked(
            pending, "ex-1", ExchangeEnum.KRAKEN
        )

    assert first is False
    assert executor._unresolved_fill_frames == {"ex-1": [d1, f2]}
    assert list(pending.unpublished_fills) == ["F1"]
    assert ledger == []

    async with pending.fill_lock:
        second = await executor._drain_unresolved_fill_frames_locked(
            pending, "ex-1", ExchangeEnum.KRAKEN
        )

    assert second is True
    assert executor._unresolved_fill_frames == {}
    assert pending.unpublished_fills == {}
    assert [fill.trade_id for fill in ledger] == ["F1", "F2"]
    assert sum(fill.fee for fill in ledger) == pytest.approx(0.15)

    for unproven in (
        _witness_fill(None, 0.2, None, fee=0.02),
        _witness_fill("F-unseen", 0.2, None, fee=0.02),
    ):
        executor._unresolved_fill_frames["ex-1"] = [unproven]
        async with pending.fill_lock:
            assert (
                await executor._drain_unresolved_fill_frames_locked(
                    pending, "ex-1", ExchangeEnum.KRAKEN
                )
                is False
            )
        assert executor._unresolved_fill_frames == {"ex-1": [unproven]}


@pytest.mark.asyncio
async def test_quantityless_status_frame_while_blocked_does_not_wedge_order() -> None:
    """Ignore quantity-less status frames while recovery is blocked instead of retaining them.

    Given: A recovery-blocked Kraken order after F0 (0.4),
    When: A quantity-less exec_type='filled' status frame (exec_id=None, last_qty=None,
        cum_qty=None) arrives while blocked, and recovery later lifts with venue filled=1.0,
    Then: The status frame is NOT retained in _unresolved_fill_frames, the recon corrective
        books the remaining 0.6 gap cleanly, and heartbeat unresolved count stays 0.
    """
    executor, order, pending, inserted, ledger = _setup_durable_witness_executor()
    pending.recovery_blocked = "executions unreadable"
    pending.last_seen_cum_qty = 0.4
    pending.last_recorded_cum_qty = 0.4
    pending.published_exec_ids.add("F0")
    pending.recorded_exec_ids.add("F0")
    repo = cast(AsyncMock, executor.repository)
    repo.get_fill_venue_events_for_order_identity.return_value = [
        {
            "id": 1,
            "event_type": "fill_observed",
            "exec_id": "F0",
            "fill_size": 0.4,
            "cum_fill_size": 0.4,
            "fill_price": 100.0,
            "fee": 0.04,
            "fee_asset": "EUR",
            "side": "buy",
            "status": "open",
            "payload_json": None,
            "venue_timestamp": datetime.now(UTC),
            "timestamp": datetime.now(UTC),
            "liquidity_role": "taker",
        }
    ]
    repo.get_executions_for_order.return_value = [
        {"exec_id": "F0", "size": 0.4, "fee": 0.04, "fee_asset": "EUR"}
    ]
    status_only = ExecutionUpdate(
        order_id="ex-1",
        exec_type="filled",
        symbol=order.instrument,
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.CLOSED,
        timestamp=datetime.now(UTC),
    )

    with patch.object(base_module.logger, "critical") as critical:
        await executor._process_execution(status_only)

    critical.assert_not_called()
    assert executor._unresolved_fill_frames == {}
    assert inserted == []

    gap_result = await executor._reconcile_fill_gap(
        ExchangeEnum.KRAKEN, "ex-1", pending, _witness_snapshot(order, 1.0)
    )

    assert gap_result == "emitted"
    assert pending.recovery_blocked is None
    assert executor._unresolved_fill_frames == {}
    assert len(ledger) == 1
    assert ledger[0].last_size == pytest.approx(0.6)
    assert pending.last_seen_cum_qty == pytest.approx(1.0)


@pytest.mark.asyncio
async def test_replay_before_correction_publishes_queued_fill_without_copying_into_unresolved() -> (
    None
):
    """Publish durable unpublished_fills ahead of blocked unresolved frames without copying them.

    Given: An unblocked order with durable F0 (0.4, fee 0.04) queued in pending.unpublished_fills
        and a retained cumulative K1 (0.7, fee 0.03) in _unresolved_fill_frames whose first
        durable insert fails before healing,
    When: _reconcile_fill_gap runs while K1's insert fails, then runs again after DB heals,
    Then: F0 publishes on pass 1 without being copied into _unresolved_fill_frames or logging a
        CRITICAL alert, K1 stays alone in _unresolved_fill_frames until DB heals, and pass 2
        books K1 once with exact ID and fee.
    """
    executor, order, pending, inserted, ledger = _setup_durable_witness_executor(insert_failures=1)
    f0 = _witness_fill("F0", 0.4, 0.4, fee=0.04)
    pending.recorded_exec_ids.add("F0")
    pending.last_recorded_cum_qty = 0.4
    pending.unpublished_fills["F0"] = f0
    pending.unpublished_fees["F0"] = (0.04, "EUR")
    k1 = _witness_fill("K1", 0.3, 0.7, fee=0.03)
    executor._unresolved_fill_frames["ex-1"] = [k1]
    snapshot = _witness_snapshot(order, 0.7)

    with patch.object(base_module.logger, "critical") as critical:
        first = await executor._reconcile_fill_gap(ExchangeEnum.KRAKEN, "ex-1", pending, snapshot)

    critical.assert_not_called()
    assert first == "deferred"
    assert pending.unpublished_fills == {}
    assert executor._unresolved_fill_frames == {"ex-1": [k1]}
    assert [fill.trade_id for fill in ledger] == ["F0"]
    assert ledger[0].fee == pytest.approx(0.04)

    second = await executor._reconcile_fill_gap(ExchangeEnum.KRAKEN, "ex-1", pending, snapshot)

    assert second == "emitted"
    assert executor._unresolved_fill_frames == {}
    assert [row["exec_id"] for row in inserted] == ["K1"]
    assert [fill.trade_id for fill in ledger] == ["F0", "K1"]
    assert sum(fill.last_size for fill in ledger) == pytest.approx(0.7)
    assert sum(fill.fee for fill in ledger) == pytest.approx(0.07)


@pytest.mark.asyncio
async def test_retiring_delta_head_publishes_only_prefix_and_blocks_live_resend_behind_retained_frame() -> (
    None
):
    """Publish only up to X when retiring H(X) and keep queued Y behind retained R2.

    Given: An order with unresolved [H(exec_id=X, cum=None), R2(exec_id=None, cum=None)] and
        queued unpublished_fills [W(0.1), X(0.3), Y(0.8)],
    When: _reconcile_fill_gap drains, then a live resend of Y arrives while R2 still blocks,
        then R2 is manually cleared and reconciliation runs again,
    Then: Only prefix [W, X] publishes to retire H; Y stays queued behind R2 on both recon and
        live resend without copying Y into _unresolved_fill_frames or logging CRITICAL; Y
        publishes only after R2 is resolved.
    """
    executor, order, pending, _, ledger = _setup_durable_witness_executor()
    w_fill = _witness_fill("W", 0.1, 0.1, fee=0.01)
    x_fill = _witness_fill("X", 0.2, 0.3, fee=0.02)
    y_fill = _witness_fill("Y", 0.5, 0.8, fee=0.05)
    for fill in (w_fill, x_fill, y_fill):
        assert fill.exec_id is not None
        pending.recorded_exec_ids.add(fill.exec_id)
        pending.unpublished_fills[fill.exec_id] = fill
    pending.unpublished_fees["W"] = (0.01, "EUR")
    pending.unpublished_fees["X"] = (0.02, "EUR")
    pending.unpublished_fees["Y"] = (0.05, "EUR")
    pending.last_recorded_cum_qty = 0.8
    head_x = _witness_fill("X", 0.2, None, fee=0.02)
    r2 = _witness_fill(None, 0.2, None, fee=0.02)
    executor._unresolved_fill_frames["ex-1"] = [head_x, r2]
    snapshot = _witness_snapshot(order, 0.8)

    first = await executor._reconcile_fill_gap(ExchangeEnum.KRAKEN, "ex-1", pending, snapshot)

    assert first == "deferred"
    assert [fill.trade_id for fill in ledger] == ["W", "X"]
    assert list(pending.unpublished_fills) == ["Y"]
    assert executor._unresolved_fill_frames == {"ex-1": [r2]}

    with patch.object(base_module.logger, "critical") as critical:
        await executor._process_execution(y_fill)

    critical.assert_not_called()
    assert [fill.trade_id for fill in ledger] == ["W", "X"]
    assert list(pending.unpublished_fills) == ["Y"]
    assert executor._unresolved_fill_frames == {"ex-1": [r2]}

    executor._unresolved_fill_frames.clear()
    second = await executor._reconcile_fill_gap(ExchangeEnum.KRAKEN, "ex-1", pending, snapshot)

    assert second == "emitted"
    assert [fill.trade_id for fill in ledger] == ["W", "X", "Y"]
    assert pending.unpublished_fills == {}
    assert executor._unresolved_fill_frames == {}
    assert sum(fill.last_size for fill in ledger) == pytest.approx(0.8)
    assert sum(fill.fee for fill in ledger) == pytest.approx(0.08)


def _as_venue_event_row(row: VenueEventInsertRow, event_id: int) -> VenueEventRow:
    """Project an inserted venue-event row into a typed VenueEventRow for restart replay."""
    now = datetime.now(UTC)
    return {
        "id": event_id,
        "public_id": f"ve-{event_id}",
        "timestamp": now,
        "session_id": "s1",
        "sequence_id": event_id,
        "event_type": row.get("event_type", "fill_observed"),
        "shard_key": row.get("shard_key", "strat-1:BTC-EUR"),
        "command_public_id": None,
        "exchange": str(row.get("exchange", ExchangeEnum.KRAKEN)),
        "instrument": row.get("instrument", "BTC-EUR"),
        "mode": row.get("mode", "live"),
        "exchange_order_id": row.get("exchange_order_id"),
        "client_order_id": row.get("client_order_id"),
        "venue_client_id": None,
        "side": row.get("side"),
        "status": row.get("status"),
        "fill_price": row.get("fill_price"),
        "fill_size": row.get("fill_size"),
        "cum_fill_size": row.get("cum_fill_size"),
        "fee": row.get("fee"),
        "fee_asset": row.get("fee_asset"),
        "exec_id": row.get("exec_id"),
        "trade_id": row.get("trade_id"),
        "error": None,
        "venue_timestamp": row.get("venue_timestamp") or now,
        "received_at": now,
    }


@pytest.mark.asyncio
async def test_blocked_cumulative_fill_behind_retained_frame_keeps_durable_live_and_restart_aligned() -> (
    None
):
    """Retain blocked cumulative fills behind an unresolved frame so durable, live, and restart agree.

    Given: A recovery-blocked Kraken order where durable X (0.3 @ 100, fee 0.03) already recorded,
        and id-less R2 (0.2 @ 110, cum 0.5, fee 0.02) arrives while blocked,
    When: Cumulative Y (0.3 @ 150, cum 0.8, fee 0.05) arrives while still blocked, recovery heals,
        and a restarted TradeService replays the resulting durable venue_events,
    Then: Y is retained behind R2 instead of recording a 0.5 gap at 150; after unblock all three
        rows persist with exact size/price/fee, live bus and durable rows match (qty 0.8,
        notional 97.0, fee 0.10), and TradeService restart projection matches identically.
    """
    executor, order, pending, inserted, ledger = _setup_durable_witness_executor()
    pending.recovery_blocked = "executions unreadable"
    x_fill = replace(_witness_fill("X", 0.3, 0.3, fee=0.03), last_price=100.0)
    r2 = replace(_witness_fill(None, 0.2, 0.5, fee=0.02), last_price=110.0)
    y_fill = replace(_witness_fill("Y", 0.3, 0.8, fee=0.05), last_price=150.0)

    await executor._process_execution(x_fill)
    assert [row["exec_id"] for row in inserted] == ["X"]

    with patch.object(base_module.logger, "critical") as critical:
        await executor._process_execution(r2)
        await executor._process_execution(y_fill)

    assert critical.call_count == 2
    assert [row["exec_id"] for row in inserted] == ["X"]
    assert executor._unresolved_fill_frames == {"ex-1": [r2, y_fill]}
    assert ledger == []

    repo = cast(AsyncMock, executor.repository)
    repo.get_fill_venue_events_for_order_identity.return_value = [
        _as_venue_event_row(inserted[0], 1)
    ]
    result = await executor._reconcile_fill_gap(
        ExchangeEnum.KRAKEN, "ex-1", pending, _witness_snapshot(order, 0.8)
    )

    assert result == "no_gap"
    assert pending.recovery_blocked is None
    assert executor._unresolved_fill_frames == {}
    assert pending.unpublished_fills == {}
    expected = [
        ("X", pytest.approx(0.3), pytest.approx(100.0), pytest.approx(0.03)),
        (None, pytest.approx(0.2), pytest.approx(110.0), pytest.approx(0.02)),
        ("Y", pytest.approx(0.3), pytest.approx(150.0), pytest.approx(0.05)),
    ]
    assert [
        (row["exec_id"], row["fill_size"], row["fill_price"], row["fee"]) for row in inserted
    ] == expected
    assert [(fill.trade_id, fill.last_size, fill.last_price, fill.fee) for fill in ledger] == (
        expected
    )
    durable_events = [_as_venue_event_row(row, idx) for idx, row in enumerate(inserted, start=1)]
    projection = TradeService(initial_cash=1000.0).project_fill_state_from_events(durable_events)
    live_notional = sum(fill.last_size * fill.last_price for fill in ledger)
    live_fee = sum(fill.fee for fill in ledger)
    assert live_notional == pytest.approx(97.0)
    assert live_fee == pytest.approx(0.10)
    assert projection["position_qty"] == pytest.approx(0.8)
    assert projection["turnover"] == pytest.approx(live_notional)
    assert projection["entry_price"] == pytest.approx(live_notional / 0.8)
    assert projection["cash"] == pytest.approx(1000.0 - live_notional - live_fee)


@pytest.mark.asyncio
async def test_preexisting_durable_fills_and_delayed_retained_frame_keep_planes_aligned() -> None:
    """Drain already-durable fills before a covered delayed frame so live and durable planes match.

    Given: A blocked order whose durable venue_events already committed X (0.3 @ 100, fee 0.03)
        and Y (0.5 @ 150, cum 0.8, fee 0.05) before restart, while a delayed id-less R2 (0.2 @ 110,
        cum 0.5, fee 0.02) arrived during an unreadable-plane window,
    When: venue_events heals and _reconcile_fill_gap unblocks and drains the order,
    Then: Live bus publishes only X and Y, R2 retires as durably covered without diverging live
        economics, and live bus matches the TradeService restart projection (notional 105, fee 0.08).
    """
    executor, order, pending, inserted, ledger = _setup_durable_witness_executor()
    pending.recovery_blocked = "the venue_events read failed"
    pending.recorded_plane_unread = True
    r2 = replace(_witness_fill(None, 0.2, 0.5, fee=0.02), last_price=110.0)
    with patch.object(base_module.logger, "critical"):
        await executor._process_execution(r2)
    durable_events: list[VenueEventRow] = [
        _as_venue_event_row(
            {
                "event_type": "fill_observed",
                "exchange": ExchangeEnum.KRAKEN,
                "instrument": "BTC-EUR",
                "exchange_order_id": "ex-1",
                "client_order_id": "c1",
                "side": "buy",
                "status": "open",
                "fill_price": 100.0,
                "fill_size": 0.3,
                "cum_fill_size": 0.3,
                "fee": 0.03,
                "fee_asset": "EUR",
                "exec_id": "X",
                "trade_id": None,
                "payload_json": None,
                "venue_timestamp": datetime.now(UTC),
                "liquidity_role": "taker",
            },
            1,
        ),
        _as_venue_event_row(
            {
                "event_type": "fill_observed",
                "exchange": ExchangeEnum.KRAKEN,
                "instrument": "BTC-EUR",
                "exchange_order_id": "ex-1",
                "client_order_id": "c1",
                "side": "buy",
                "status": "open",
                "fill_price": 150.0,
                "fill_size": 0.5,
                "cum_fill_size": 0.8,
                "fee": 0.05,
                "fee_asset": "EUR",
                "exec_id": "Y",
                "trade_id": None,
                "payload_json": None,
                "venue_timestamp": datetime.now(UTC),
                "liquidity_role": "taker",
            },
            2,
        ),
    ]
    repo = cast(AsyncMock, executor.repository)
    repo.get_fill_venue_events_for_order_identity.return_value = durable_events

    result = await executor._reconcile_fill_gap(
        ExchangeEnum.KRAKEN, "ex-1", pending, _witness_snapshot(order, 0.8)
    )

    assert result == "no_gap"
    assert inserted == []
    assert executor._unresolved_fill_frames == {}
    assert pending.unpublished_fills == {}
    assert [(fill.trade_id, fill.last_size, fill.last_price, fill.fee) for fill in ledger] == [
        ("X", pytest.approx(0.3), pytest.approx(100.0), pytest.approx(0.03)),
        ("Y", pytest.approx(0.5), pytest.approx(150.0), pytest.approx(0.05)),
    ]
    projection = TradeService(initial_cash=1000.0).project_fill_state_from_events(durable_events)
    live_notional = sum(fill.last_size * fill.last_price for fill in ledger)
    live_fee = sum(fill.fee for fill in ledger)
    assert live_notional == pytest.approx(105.0)
    assert live_fee == pytest.approx(0.08)
    assert projection["position_qty"] == pytest.approx(0.8)
    assert projection["turnover"] == pytest.approx(live_notional)
    assert projection["entry_price"] == pytest.approx(live_notional / 0.8)
    assert projection["cash"] == pytest.approx(1000.0 - live_notional - live_fee)


@pytest.mark.asyncio
async def test_blocked_delta_fill_behind_unresolved_frame_retains_instead_of_recording() -> None:
    """Retain both delta-only and cumulative blocked fills once an unresolved frame waits.

    Given: A recovery-blocked order with readable venue_events and a retained id-less frame R2
        already in _unresolved_fill_frames,
    When: A delta-only fill D1 (cum_qty=None) and a cumulative fill Y1 (cum_qty=0.8) arrive while
        blocked,
    Then: Both D1 and Y1 are retained behind R2 instead of recording ahead of R2.
    """
    executor, _, pending, inserted, ledger = _setup_durable_witness_executor()
    pending.recovery_blocked = "executions unreadable"
    r2 = _witness_fill(None, 0.2, None, fee=0.02)
    executor._unresolved_fill_frames["ex-1"] = [r2]
    d1 = _witness_fill("D1", 0.2, None, fee=0.02)
    y1 = _witness_fill("Y1", 0.3, 0.8, fee=0.05)

    with patch.object(base_module.logger, "critical") as critical:
        await executor._process_execution(d1)
        await executor._process_execution(y1)

    assert critical.call_count == 2
    assert inserted == []
    assert pending.unpublished_fills == {}
    assert ledger == []
    assert executor._unresolved_fill_frames == {"ex-1": [r2, d1, y1]}


@pytest.mark.asyncio
async def test_queued_prefix_completing_order_retires_covered_retained_frame() -> None:
    """Skip booking a covered retained frame after its queued prefix already completed the order.

    Given: A tracked order of quantity 2.0 with queued X (cum=2.0) in unpublished_fills and a
        covered retained frame R2 (cum=2.0) in _unresolved_fill_frames,
    When: _reconcile_fill_gap drains the order,
    Then: X publishes and completes tracking, R2 is retired without a duplicate booking, and both
        queues empty.
    """
    executor, order, pending, _, ledger = _setup_durable_witness_executor()
    x_fill = _witness_fill("X", 2.0, 2.0, fee=0.05)
    pending.recorded_exec_ids.add("X")
    pending.unpublished_fills["X"] = x_fill
    pending.unpublished_fees["X"] = (0.05, "EUR")
    pending.last_recorded_cum_qty = 2.0
    r2 = _witness_fill("R2", 2.0, 2.0, fee=0.05)
    executor._unresolved_fill_frames["ex-1"] = [r2]

    result = await executor._reconcile_fill_gap(
        ExchangeEnum.KRAKEN, "ex-1", pending, _witness_snapshot(order, 2.0)
    )

    assert result == "emitted"
    assert order.client_order_id not in executor.pending_orders
    assert [fill.trade_id for fill in ledger] == ["X"]
    assert executor._unresolved_fill_frames == {}
    assert pending.unpublished_fills == {}


@pytest.mark.asyncio
async def test_placeholder_cancel_reply_leaves_order_terminal_cum_fill_size_unknown() -> None:
    """Keep order_terminal cum_fill_size None when a tracked cancel reply lacks quantities.

    Given: A tracked Kraken order with nothing booked yet,
    When: _handle_cancel_result receives a quantity-less placeholder cancel reply (amount=0.0),
    Then: order_terminal leaves cum_fill_size None so live-halt proof does not assume zero fill.
    """
    executor, order, _, _, _ = _setup_durable_witness_executor()
    cancel = OrderCancelData(
        public_id="cancel-placeholder",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=3,
        exchange=ExchangeEnum.KRAKEN,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    record_terminal = AsyncMock(return_value="BTC-EUR")
    publish_cancel = AsyncMock()
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_cancel_event = publish_cancel
    placeholder = replace(
        _witness_snapshot(order, 0.0, ExchangeOrderStatusEnum.CANCELED),
        amount=0.0,
        remaining=0.0,
    )

    await executor._handle_cancel_result(cancel, placeholder, ExchangeEnum.KRAKEN)

    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] is None
    publish_cancel.assert_awaited_once_with(
        cancel, OrderEventEnum.CANCELLED, cumulative_filled_quantity=None, holder=ANY
    )
    assert executor.pending_orders[order.client_order_id].awaiting_terminal_review()


@pytest.mark.asyncio
async def test_held_proven_cancel_preserves_proven_total_across_repeated_and_retry_calls() -> None:
    """Keep the venue-proven cancel total across repeated confirms and recon retry.

    Given: A tracked Kraken order of quantity 2.0 with nothing booked,
    When: Two proven cancel snapshots report 0.4 filled (remaining 1.6), recon books 0.4, and
        _finalize_successful_cancel retries without re-passing proven_filled,
    Then: Both initial cancels hold with cancel_proven_filled=0.4 and the retry records 0.4.
    """
    executor, order, pending, _, _ = _setup_durable_witness_executor()
    cancel = OrderCancelData(
        public_id="cancel-proven-repeat",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=4,
        exchange=ExchangeEnum.KRAKEN,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    record_terminal = AsyncMock(return_value="BTC-EUR")
    publish_cancel = AsyncMock()
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_cancel_event = publish_cancel
    proven = replace(
        _witness_snapshot(order, 0.4, ExchangeOrderStatusEnum.CANCELED),
        remaining=1.6,
    )

    await executor._handle_cancel_result(cancel, proven, ExchangeEnum.KRAKEN)
    await executor._handle_cancel_result(cancel, proven, ExchangeEnum.KRAKEN)

    assert pending.cancel_event_held is True
    assert pending.cancel_proven_filled == pytest.approx(0.4)
    record_terminal.assert_not_awaited()
    publish_cancel.assert_not_awaited()

    assert (
        await executor._reconcile_fill_gap(ExchangeEnum.KRAKEN, "ex-1", pending, proven)
        == "emitted"
    )
    assert await executor._finalize_successful_cancel(cancel, ExchangeEnum.KRAKEN) is True
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(0.4)


@pytest.mark.asyncio
async def test_kraken_stream_cancel_with_proven_cum_qty_records_cum_fill_size() -> None:
    """Record cum_fill_size on order_terminal when a Kraken stream cancel states cum_qty.

    Given: A tracked Kraken order with 0.4 already booked,
    When: A stream canceled execution arrives carrying cum_qty=0.4,
    Then: order_terminal records cum_fill_size=0.4.
    """
    executor, order, pending, _, _ = _setup_durable_witness_executor()
    await executor._process_execution(_witness_fill("F1", 0.4, 0.4, fee=0.02))
    assert pending.last_seen_cum_qty == pytest.approx(0.4)
    record_terminal = AsyncMock(return_value="BTC-EUR")
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)
    stream_cancel = ExecutionUpdate(
        exec_id="cancel-1",
        order_id="ex-1",
        symbol=order.instrument,
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.CANCELED,
        exec_type="canceled",
        cum_qty=0.4,
        timestamp=datetime.now(UTC),
    )

    assert (
        await executor._handle_cancellation(
            stream_cancel, "ex-1", order.client_order_id, ExchangeEnum.KRAKEN
        )
        is True
    )
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(0.4)


@pytest.mark.asyncio
@pytest.mark.parametrize("recon_has_amount", [True, False], ids=["proven-recon", "held-only"])
async def test_spot_held_rest_cancel_reconcile_preserves_proven_terminal_total(
    recon_has_amount: bool,
) -> None:
    """Carry the venue-proven total through Spot disappeared-order recon after a held REST cancel.

    Given: A tracked Kraken Spot order whose REST cancel returns a proven 0.4 fill (amount=2.0,
        remaining=1.6) while nothing is booked yet, so _handle_cancel_result holds the terminal,
    When: Spot reconciliation runs _reconcile_disappeared_order, books the 0.4 fill gap, and
        emits the synthetic terminal through _emit_disappeared_terminal -> _handle_cancellation,
    Then: The recorded order_terminal persists cum_fill_size=0.4 whether or not the recon
        get_order snapshot repeats the order amount, and tracking cleans up.
    """
    executor, order, pending, inserted, ledger = _setup_durable_witness_executor()
    cancel = OrderCancelData(
        public_id="cancel-spot-recon",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=5,
        exchange=ExchangeEnum.KRAKEN,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    record_terminal = AsyncMock(return_value="BTC-EUR")
    publish_cancel = AsyncMock()
    publish_stream_terminal = AsyncMock(return_value=True)
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_cancel_event = publish_cancel
    executor._publish_stream_terminal_event = publish_stream_terminal
    proven_cancel = replace(
        _witness_snapshot(order, 0.4, ExchangeOrderStatusEnum.CANCELED),
        remaining=1.6,
    )

    await executor._handle_cancel_result(cancel, proven_cancel, ExchangeEnum.KRAKEN)

    assert pending.cancel_event_held is True
    assert pending.cancel_proven_filled == pytest.approx(0.4)
    record_terminal.assert_not_awaited()
    publish_cancel.assert_not_awaited()

    recon_snapshot = (
        proven_cancel if recon_has_amount else replace(proven_cancel, amount=0.0, remaining=0.0)
    )
    assert executor.exchange_client is not None
    executor.exchange_client.get_order = AsyncMock(return_value=recon_snapshot)

    await executor._reconcile_disappeared_order(ExchangeEnum.KRAKEN, "ex-1", pending)

    assert len(ledger) == 1
    assert len(inserted) == 1
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(0.4)
    publish_stream_terminal.assert_awaited_once()
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
async def test_spot_held_placeholder_cancel_reconcile_keeps_terminal_total_none() -> None:
    """Keep order_terminal cum_fill_size None when neither REST cancel nor Spot recon proved it.

    Given: A tracked Kraken Spot order with a queued unpublished fill (0.4) and a quantity-less
        placeholder REST cancel reply (amount=0.0, filled=0.0, remaining=0.0) that holds behind
        the queued fill,
    When: Spot _reconcile_disappeared_order drains the queued fill and emits a terminal from a
        quantity-less canceled snapshot,
    Then: The recorded order_terminal keeps cum_fill_size=None (never forging zero or a total).
    """
    executor, order, pending, _, ledger = _setup_durable_witness_executor()
    queued_fill = _witness_fill("Q1", 0.4, 0.4, fee=0.02)
    pending.recorded_exec_ids.add("Q1")
    pending.unpublished_fills["Q1"] = queued_fill
    pending.unpublished_fees["Q1"] = (0.02, "EUR")
    pending.last_recorded_cum_qty = 0.4
    cancel = OrderCancelData(
        public_id="cancel-spot-placeholder",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=6,
        exchange=ExchangeEnum.KRAKEN,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    record_terminal = AsyncMock(return_value="BTC-EUR")
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_cancel_event = AsyncMock()
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)
    executor._publish_execution = AsyncMock(return_value=False)
    placeholder = replace(
        _witness_snapshot(order, 0.0, ExchangeOrderStatusEnum.CANCELED),
        amount=0.0,
        remaining=0.0,
    )

    await executor._handle_cancel_result(cancel, placeholder, ExchangeEnum.KRAKEN)

    assert pending.cancel_event_held is True
    assert pending.cancel_proven_filled is None
    record_terminal.assert_not_awaited()

    async def publish_ok(_topic: str, fill: ExecutionData) -> bool:
        """Accept the replayed fill into the test ledger."""
        ledger.append(fill)
        return True

    executor._publish_execution = AsyncMock(side_effect=publish_ok)
    assert executor.exchange_client is not None
    executor.exchange_client.get_order = AsyncMock(return_value=placeholder)

    await executor._reconcile_disappeared_order(ExchangeEnum.KRAKEN, "ex-1", pending)

    assert [fill.trade_id for fill in ledger] == ["Q1"]
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] is None
    assert order.client_order_id not in executor.pending_orders


_ABSENT = object()


def _native_kraken_converter() -> KrakenExchangeClient:
    """Use a local spot catalog for native fill-provenance witnesses."""
    client = KrakenExchangeClient()
    client._ccxt_client = MagicMock(
        markets={
            "BTC/EUR": {"altname": "XBTEUR", "base": "BTC", "quote": "EUR", "spot": True},
            "SHIB/EUR": {"altname": "SHIBEUR", "base": "SHIB", "quote": "EUR", "spot": True},
        }
    )
    return client


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "raw_vol_exec",
    [_ABSENT, None, "", "   ", "nan", "inf", "-inf", "-0.5", "bad", True],
    ids=[
        "absent",
        "none",
        "empty",
        "blank",
        "nan",
        "inf",
        "neg-inf",
        "negative",
        "unparseable",
        "bool",
    ],
)
@pytest.mark.parametrize("path", ["cancel", "reconcile-canceled", "reconcile-expired"])
async def test_native_kraken_incomplete_vol_exec_leaves_terminal_total_none(
    raw_vol_exec: object, path: str
) -> None:
    """Reject absent, blank, or invalid native vol_exec as unproven on cancel and recon.

    Given: A native Kraken order payload with positive vol="2" and an absent, blank, non-finite,
        negative, or invalid vol_exec converted through KrakenExchangeClient._convert_kraken_user_order,
    When: The snapshot enters either REST cancel finalization or Spot disappeared-order
        reconciliation (canceled or expired) with no held proof,
    Then: filled_reported is False and the recorded order_terminal keeps cum_fill_size=None.
    """
    executor, order, pending, _, _ = _setup_durable_witness_executor()
    status_wire = "expired" if path == "reconcile-expired" else "canceled"
    payload: dict[str, object] = {
        "status": status_wire,
        "vol": "2",
        "price": "100.0",
        "opentm": 1700000000.0,
        "descr": {"pair": "XBTEUR", "type": "buy", "ordertype": "limit", "price": "100.0"},
    }
    if raw_vol_exec is not _ABSENT:
        payload["vol_exec"] = raw_vol_exec
    converter_client = _native_kraken_converter()
    snapshot = converter_client._convert_kraken_user_order("ex-1", payload, order.instrument)
    assert snapshot.amount == pytest.approx(2.0)
    assert snapshot.filled == 0.0
    assert snapshot.filled_reported is False

    record_terminal = AsyncMock(return_value="BTC-EUR")
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_cancel_event = AsyncMock()
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)
    if path == "cancel":
        cancel = OrderCancelData(
            public_id="cancel-native-missing-exec",
            timestamp=datetime.now(UTC),
            session_id="s1",
            sequence_id=7,
            exchange=ExchangeEnum.KRAKEN,
            instrument=order.instrument,
            client_order_id=order.client_order_id,
            exchange_order_id="ex-1",
        )
        await executor._handle_cancel_result(cancel, snapshot, ExchangeEnum.KRAKEN)
    else:
        assert executor.exchange_client is not None
        executor.exchange_client.get_order = AsyncMock(return_value=snapshot)
        await executor._reconcile_disappeared_order(ExchangeEnum.KRAKEN, "ex-1", pending)

    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] is None
    retained = executor.pending_orders.get(order.client_order_id)
    assert (retained is pending and pending.awaiting_terminal_review()) == path.startswith("cancel")


@pytest.mark.asyncio
async def test_native_explicit_zero_and_ccxt_missing_filled_provenance() -> None:
    """Admit explicit native zero vol_exec while rejecting missing CCXT filled and invalid floats.

    Given: Native Kraken orders with explicit vol_exec="0", a CCXT order with filled=None and
        remaining=amount, and direct snapshots with non-finite, negative, or mismatched quantities,
    When: Converted through the real Kraken converters and evaluated by _proven_cancelled_fill,
    Then: Only explicit finite reported quantities summing to amount prove a terminal fill total.
    """
    executor, order, pending, _, _ = _setup_durable_witness_executor()
    converter_client = _native_kraken_converter()
    explicit_zero = converter_client._convert_kraken_user_order(
        "ex-1",
        {
            "status": "canceled",
            "vol": "2",
            "vol_exec": "0",
            "price": "100.0",
            "opentm": 1700000000.0,
            "descr": {"pair": "XBTEUR", "type": "buy", "ordertype": "limit", "price": "100.0"},
        },
        order.instrument,
    )
    assert explicit_zero.filled_reported is True
    assert base_module._proven_cancelled_fill(explicit_zero) == 0.0

    record_terminal = AsyncMock(return_value="BTC-EUR")
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)
    assert executor.exchange_client is not None
    executor.exchange_client.get_order = AsyncMock(return_value=explicit_zero)
    await executor._reconcile_disappeared_order(ExchangeEnum.KRAKEN, "ex-1", pending)
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == 0.0

    ccxt_missing_filled = converter_client._convert_ccxt_order(
        {
            "id": "ex-ccxt",
            "symbol": "BTC/EUR",
            "side": "buy",
            "type": "limit",
            "status": "canceled",
            "amount": 2.0,
            "filled": None,
            "remaining": 2.0,
            "timestamp": 1700000000000,
        }
    )
    assert ccxt_missing_filled.filled_reported is False
    assert base_module._proven_cancelled_fill(ccxt_missing_filled) is None

    base_snap = _witness_snapshot(order, 0.4, ExchangeOrderStatusEnum.CANCELED)
    assert base_module._proven_cancelled_fill(replace(base_snap, filled=float("nan"))) is None
    assert base_module._proven_cancelled_fill(replace(base_snap, remaining=float("inf"))) is None
    assert base_module._proven_cancelled_fill(replace(base_snap, remaining=-0.1)) is None
    assert base_module._proven_cancelled_fill(replace(base_snap, remaining=0.5)) is None


def _parse_ccxt_kraken_order(raw_payload: dict[str, object]) -> dict[str, object]:
    """Parse a raw Kraken Spot QueryOrders entry through the pinned CCXT parser offline."""
    ccxt_client = ccxt.kraken()
    ccxt_client.set_markets(
        [
            {
                "id": "XBTEUR",
                "symbol": "BTC/EUR",
                "base": "BTC",
                "quote": "EUR",
                "spot": True,
                "active": True,
            }
        ]
    )
    return cast(dict[str, object], ccxt_client.parse_order(raw_payload))


@pytest.mark.asyncio
@pytest.mark.parametrize("raw_vol_exec", [_ABSENT, None, ""], ids=["absent", "none", "empty"])
@pytest.mark.parametrize("trades", [[], ["T1"]], ids=["no-trades", "with-trades"])
@pytest.mark.parametrize("path", ["cancel", "reconcile-canceled", "reconcile-expired"])
async def test_ccxt_kraken_missing_vol_exec_leaves_terminal_total_none(
    raw_vol_exec: object, trades: list[str], path: str
) -> None:
    """Reject missing or blank raw info.vol_exec through the real CCXT Kraken parser.

    Given: A raw Kraken Spot QueryOrders payload with positive vol="2", optional trade IDs, and
        absent, null, or empty vol_exec parsed by the pinned CCXT Kraken parser,
    When: Converted via KrakenExchangeClient._convert_ccxt_order and handled by either REST
        cancel read-back or Spot disappeared-order reconciliation (canceled or expired),
    Then: Even when CCXT synthesizes filled=0.0 alongside trade IDs, filled_reported is False
        and order_terminal records cum_fill_size=None.
    """
    executor, order, pending, _, _ = _setup_durable_witness_executor()
    status_wire = "expired" if path == "reconcile-expired" else "canceled"
    raw_payload: dict[str, object] = {
        "id": "ex-1",
        "status": status_wire,
        "vol": "2",
        "opentm": 1700000000.0,
        "descr": {"pair": "XBTEUR", "type": "buy", "ordertype": "limit", "price": "100.0"},
    }
    if trades:
        raw_payload["trades"] = trades
    if raw_vol_exec is not _ABSENT:
        raw_payload["vol_exec"] = raw_vol_exec

    parsed = _parse_ccxt_kraken_order(raw_payload)
    if trades:
        assert parsed["filled"] == 0.0
        assert parsed["remaining"] == pytest.approx(2.0)

    converter_client = KrakenExchangeClient()
    snapshot = converter_client._convert_ccxt_order(parsed)
    assert snapshot.amount == pytest.approx(2.0)
    assert snapshot.filled == 0.0
    assert snapshot.filled_reported is False
    assert base_module._proven_cancelled_fill(snapshot) is None

    record_terminal = AsyncMock(return_value="BTC-EUR")
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_cancel_event = AsyncMock()
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)
    if path == "cancel":
        cancel = OrderCancelData(
            public_id="cancel-ccxt-missing-exec",
            timestamp=datetime.now(UTC),
            session_id="s1",
            sequence_id=8,
            exchange=ExchangeEnum.KRAKEN,
            instrument=order.instrument,
            client_order_id=order.client_order_id,
            exchange_order_id="ex-1",
        )
        await executor._handle_cancel_result(cancel, snapshot, ExchangeEnum.KRAKEN)
    else:
        assert executor.exchange_client is not None
        executor.exchange_client.get_order = AsyncMock(return_value=snapshot)
        await executor._reconcile_disappeared_order(ExchangeEnum.KRAKEN, "ex-1", pending)

    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] is None
    retained = executor.pending_orders.get(order.client_order_id)
    assert (retained is pending and pending.awaiting_terminal_review()) == path.startswith("cancel")


@pytest.mark.asyncio
@pytest.mark.parametrize("trades", [[], ["T1"]], ids=["no-trades", "with-trades"])
@pytest.mark.parametrize(
    ("raw_vol_exec", "expected_fill"),
    [("0", 0.0), ("0.5", 0.5)],
    ids=["explicit-zero", "partial-half"],
)
@pytest.mark.parametrize("path", ["cancel", "reconcile-canceled"])
async def test_ccxt_kraken_explicit_vol_exec_proves_terminal_total(
    trades: list[str], raw_vol_exec: str, expected_fill: float, path: str
) -> None:
    """Admit explicit raw info.vol and info.vol_exec through the real CCXT Kraken parser.

    Given: A raw Kraken Spot QueryOrders payload with vol="2" and explicit vol_exec="0" or "0.5"
        (with or without trade IDs) parsed by the pinned CCXT Kraken parser,
    When: Converted via KrakenExchangeClient._convert_ccxt_order and finalized via REST cancel
        read-back or disappeared-order reconciliation with matching booked fills,
    Then: filled_reported is True and order_terminal records the exact venue-reported cum_fill_size.
    """
    executor, order, pending, _, _ = _setup_durable_witness_executor()
    pending.last_seen_cum_qty = expected_fill
    pending.last_recorded_cum_qty = expected_fill
    raw_payload: dict[str, object] = {
        "id": "ex-1",
        "status": "canceled",
        "vol": "2",
        "vol_exec": raw_vol_exec,
        "opentm": 1700000000.0,
        "descr": {"pair": "XBTEUR", "type": "buy", "ordertype": "limit", "price": "100.0"},
    }
    if trades:
        raw_payload["trades"] = trades

    parsed = _parse_ccxt_kraken_order(raw_payload)
    converter_client = KrakenExchangeClient()
    snapshot = converter_client._convert_ccxt_order(parsed)
    assert snapshot.filled_reported is True
    assert base_module._proven_cancelled_fill(snapshot) == pytest.approx(expected_fill)

    record_terminal = AsyncMock(return_value="BTC-EUR")
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_cancel_event = AsyncMock()
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)
    if path == "cancel":
        cancel = OrderCancelData(
            public_id="cancel-ccxt-explicit-exec",
            timestamp=datetime.now(UTC),
            session_id="s1",
            sequence_id=9,
            exchange=ExchangeEnum.KRAKEN,
            instrument=order.instrument,
            client_order_id=order.client_order_id,
            exchange_order_id="ex-1",
        )
        await executor._handle_cancel_result(cancel, snapshot, ExchangeEnum.KRAKEN)
    else:
        assert executor.exchange_client is not None
        executor.exchange_client.get_order = AsyncMock(return_value=snapshot)
        await executor._reconcile_disappeared_order(ExchangeEnum.KRAKEN, "ex-1", pending)

    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(expected_fill)


@pytest.mark.parametrize(
    "overrides",
    [
        pytest.param({}, id="missing-info"),
        pytest.param({"info": "not-a-dict"}, id="non-dict-info"),
        pytest.param({"info": {"vol_exec": "0"}}, id="missing-info-vol"),
        pytest.param({"info": {"vol": "2", "vol_exec": "   "}}, id="blank-info-vol-exec"),
        pytest.param({"info": {"vol": "2", "vol_exec": "nan"}}, id="nan-info-vol-exec"),
        pytest.param({"info": {"vol": "2", "vol_exec": "-0.5"}}, id="negative-info-vol-exec"),
        pytest.param({"info": {"vol": "2", "vol_exec": True}}, id="bool-info-vol-exec"),
        pytest.param({"info": {"vol": "3", "vol_exec": "0"}}, id="amount-mismatch"),
        pytest.param({"info": {"vol": "2", "vol_exec": "0.5"}}, id="filled-mismatch"),
        pytest.param(
            {"filled": 0.5, "remaining": 1.0, "info": {"vol": "2", "vol_exec": "0.5"}},
            id="normalized-sum-mismatch",
        ),
    ],
)
def test_ccxt_order_missing_info_or_mismatched_raw_quantities_rejected(
    overrides: dict[str, object],
) -> None:
    """Reject CCXT orders lacking raw info provenance or disagreeing with normalized totals.

    Given: A normalized CCXT order dict missing info, carrying invalid info.vol/vol_exec, or
        disagreeing between raw info and normalized amount/filled/remaining,
    When: Converted through KrakenExchangeClient._convert_ccxt_order,
    Then: filled_reported is False and _proven_cancelled_fill returns None.
    """
    ccxt_order: dict[str, object] = {
        "id": "ex-ccxt-guard",
        "symbol": "BTC/EUR",
        "side": "buy",
        "type": "limit",
        "status": "canceled",
        "amount": 2.0,
        "filled": 0.0,
        "remaining": 2.0,
        "timestamp": 1700000000000,
    }
    ccxt_order.update(overrides)
    snapshot = KrakenExchangeClient()._convert_ccxt_order(ccxt_order)
    assert snapshot.filled_reported is False
    assert base_module._proven_cancelled_fill(snapshot) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "size_fields",
    [
        pytest.param({"size": 2}, id="size"),
        pytest.param({"quantity": 2}, id="quantity"),
        pytest.param({"unfilledSize": 1}, id="unfilledSize"),
        pytest.param({"qty": 2}, id="qty"),
    ],
)
@pytest.mark.parametrize(
    "raw_fill",
    [_ABSENT, None, "", "   ", True, "nan", "inf", -0.5],
    ids=["absent", "none", "empty", "blank", "bool", "nan", "inf", "negative"],
)
@pytest.mark.parametrize(
    "path", ["cancel-event", "cancel-readback", "reconcile-nested", "reconcile-inline"]
)
async def test_kraken_futures_incomplete_fill_leaves_terminal_total_none(
    size_fields: dict[str, object], raw_fill: object, path: str
) -> None:
    """Reject absent or invalid Kraken Futures fills across cancel, read-back, and reconciliation.

    Given: A Kraken Futures SDK order payload carrying a positive size/remaining field and an
        absent, null, blank, boolean, non-finite, or negative fill field,
    When: Normalized via real KrakenFuturesExchangeClient.cancel_order or get_order and routed
        into executor REST cancel finalization or disappeared-order reconciliation,
    Then: filled_reported is False, _proven_cancelled_fill returns None, order_terminal
        records cum_fill_size=None, and the order stays tracked for the review of its fills.
    """
    executor, order, pending, _, _ = _setup_durable_futures_witness_executor()
    futures_client = KrakenFuturesExchangeClient(api_key="k", api_secret="s")
    futures_client._trade_client = MagicMock()
    order_payload: dict[str, object] = {
        "orderId": "ex-1",
        "symbol": "PF_XBTUSD",
        "side": "buy",
        "type": "limit",
        **size_fields,
    }
    if raw_fill is not _ABSENT:
        order_payload["filledSize"] = raw_fill

    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        if path == "cancel-event":
            futures_client._trade_client.cancel_order = MagicMock(
                return_value={
                    "cancelStatus": {
                        "status": "cancelled",
                        "orderEvents": [{"type": "CANCEL", "order": dict(order_payload)}],
                    }
                }
            )
            snapshot = await futures_client.cancel_order("ex-1", symbol="BTC-USD-PERP")
        elif path == "cancel-readback":
            futures_client._trade_client.cancel_order = MagicMock(
                return_value={"cancelStatus": {"status": "notFound"}}
            )
            futures_client._trade_client.get_orders_status = MagicMock(
                return_value={"orders": [{"order": dict(order_payload), "status": "CANCELLED"}]}
            )
            snapshot = await futures_client.cancel_order(
                "ex-1", symbol="BTC-USD-PERP", expected_amount=float(order.quantity)
            )
        elif path == "reconcile-nested":
            futures_client._trade_client.get_orders_status = MagicMock(
                return_value={"orders": [{"order": dict(order_payload), "status": "CANCELLED"}]}
            )
            snapshot = await futures_client.get_order(
                "ex-1", symbol="BTC-USD-PERP", expected_amount=float(order.quantity)
            )
        else:
            futures_client._trade_client.get_orders_status = MagicMock(
                return_value={"orders": [{**order_payload, "status": "CANCELLED"}]}
            )
            snapshot = await futures_client.get_order(
                "ex-1", symbol="BTC-USD-PERP", expected_amount=float(order.quantity)
            )

    assert snapshot.status == ExchangeOrderStatusEnum.CANCELED
    assert snapshot.filled_reported is False
    assert base_module._proven_cancelled_fill(snapshot) is None

    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_cancel_event = AsyncMock()
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)
    if path in ("cancel-event", "cancel-readback"):
        cancel = OrderCancelData(
            public_id="cancel-fut-missing-fill",
            timestamp=datetime.now(UTC),
            session_id="s1",
            sequence_id=11,
            exchange=ExchangeEnum.KRAKEN_FUTURES,
            instrument=order.instrument,
            client_order_id=order.client_order_id,
            exchange_order_id="ex-1",
        )
        await executor._handle_cancel_result(cancel, snapshot, ExchangeEnum.KRAKEN_FUTURES)
    else:
        assert executor.exchange_client is not None
        executor.exchange_client.get_order = AsyncMock(return_value=snapshot)
        await executor._reconcile_disappeared_order(ExchangeEnum.KRAKEN_FUTURES, "ex-1", pending)

    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] is None
    retained = executor.pending_orders.get(order.client_order_id)
    assert retained is pending
    assert pending.awaiting_terminal_review()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("raw_fill", "expected_fill"),
    [(0, 0.0), (0.5, 0.5)],
    ids=["explicit-zero", "partial-half"],
)
@pytest.mark.parametrize(
    "path",
    ["cancel-event", "cancel-readback", "reconcile-nested", "reconcile-inline"],
)
async def test_kraken_futures_explicit_fill_proves_cancel_and_reconcile_terminal_total(
    raw_fill: float, expected_fill: float, path: str
) -> None:
    """Admit explicit Kraken Futures filled quantities through real Futures executor identity.

    Given: A Kraken Futures cancel event or get_orders_status reply with documented CANCELLED
        status reporting order size quantity=2.0 and explicit filled=0 or 0.5,
    When: Normalized via KrakenFuturesExchangeClient and finalized through a real
        KRAKEN_FUTURES executor on either REST cancel or disappeared-order reconciliation,
    Then: filled_reported is True and order_terminal records the exact venue-proven cum_fill_size.
    """
    executor, order, pending, _, _ = _setup_durable_futures_witness_executor()
    pending.last_seen_cum_qty = expected_fill
    pending.last_recorded_cum_qty = expected_fill
    futures_client = KrakenFuturesExchangeClient(api_key="k", api_secret="s")
    futures_client._trade_client = MagicMock()
    order_payload: dict[str, object] = {
        "orderId": "ex-1",
        "symbol": "PF_XBTUSD",
        "side": "buy",
        "type": "limit",
        "quantity": 2.0,
        "filled": raw_fill,
    }
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        if path == "cancel-event":
            futures_client._trade_client.cancel_order = MagicMock(
                return_value={
                    "cancelStatus": {
                        "status": "cancelled",
                        "orderEvents": [{"type": "CANCEL", "order": dict(order_payload)}],
                    }
                }
            )
            snapshot = await futures_client.cancel_order("ex-1", symbol="BTC-USD-PERP")
        elif path == "cancel-readback":
            futures_client._trade_client.cancel_order = MagicMock(
                return_value={"cancelStatus": {"status": "notFound"}}
            )
            futures_client._trade_client.get_orders_status = MagicMock(
                return_value={"orders": [{"order": dict(order_payload), "status": "CANCELLED"}]}
            )
            snapshot = await futures_client.cancel_order(
                "ex-1", symbol="BTC-USD-PERP", expected_amount=float(order.quantity)
            )
        elif path == "reconcile-nested":
            futures_client._trade_client.get_orders_status = MagicMock(
                return_value={"orders": [{"order": dict(order_payload), "status": "CANCELLED"}]}
            )
            snapshot = await futures_client.get_order(
                "ex-1", symbol="BTC-USD-PERP", expected_amount=float(order.quantity)
            )
        else:
            futures_client._trade_client.get_orders_status = MagicMock(
                return_value={"orders": [{**order_payload, "status": "CANCELLED"}]}
            )
            snapshot = await futures_client.get_order(
                "ex-1", symbol="BTC-USD-PERP", expected_amount=float(order.quantity)
            )

    assert snapshot.status == ExchangeOrderStatusEnum.CANCELED
    assert snapshot.filled_reported is True
    assert base_module._proven_cancelled_fill(snapshot) == pytest.approx(expected_fill)

    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_cancel_event = AsyncMock()
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)
    if path in ("cancel-event", "cancel-readback"):
        cancel = OrderCancelData(
            public_id="cancel-fut-explicit-fill",
            timestamp=datetime.now(UTC),
            session_id="s1",
            sequence_id=12,
            exchange=ExchangeEnum.KRAKEN_FUTURES,
            instrument=order.instrument,
            client_order_id=order.client_order_id,
            exchange_order_id="ex-1",
        )
        await executor._handle_cancel_result(cancel, snapshot, ExchangeEnum.KRAKEN_FUTURES)
    else:
        assert executor.exchange_client is not None
        executor.exchange_client.get_order = AsyncMock(return_value=snapshot)
        await executor._reconcile_disappeared_order(ExchangeEnum.KRAKEN_FUTURES, "ex-1", pending)

    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(expected_fill)
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("order_fields", "expected_observed"),
    [
        pytest.param(
            {"size": 2, "filledSize": 0.5, "filled": 0},
            0.5,
            id="conflicting-positive-and-zero-fill",
        ),
        pytest.param(
            {"quantity": 1, "filled": 3},
            3.0,
            id="overfill-exceeding-quantity",
        ),
    ],
)
@pytest.mark.parametrize("path", ["cancel-event", "reconcile-nested"])
async def test_kraken_futures_conflicting_positive_fill_stays_held_for_readback(
    order_fields: dict[str, object], expected_observed: float, path: str
) -> None:
    """Keep conflicting or overfilled positive Futures cancels held for venue read-back.

    Given: A tracked KRAKEN_FUTURES order with zero booked fills receiving a conflicting
        (filledSize=0.5, filled=0) or overfilled (quantity=1, filled=3) cancelled payload,
    When: Normalized by KrakenFuturesExchangeClient and processed by a real KRAKEN_FUTURES
        executor on REST cancel or disappeared-order reconciliation,
    Then: filled_reported is False, the positive fill observation is preserved, no terminal is
        written, no bogus corrective fill is booked, and tracking remains in pending_orders.
    """
    executor, order, pending, _, ledger = _setup_durable_futures_witness_executor()
    futures_client = KrakenFuturesExchangeClient(api_key="k", api_secret="s")
    futures_client._trade_client = MagicMock()
    order_payload: dict[str, object] = {
        "orderId": "ex-1",
        "symbol": "PF_XBTUSD",
        "side": "buy",
        "type": "limit",
        "limitPrice": 100.0,
        **order_fields,
    }
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        if path == "cancel-event":
            futures_client._trade_client.cancel_order = MagicMock(
                return_value={
                    "cancelStatus": {
                        "status": "cancelled",
                        "orderEvents": [{"type": "CANCEL", "order": dict(order_payload)}],
                    }
                }
            )
            snapshot = await futures_client.cancel_order("ex-1", symbol="BTC-USD-PERP")
        else:
            futures_client._trade_client.get_orders_status = MagicMock(
                return_value={"orders": [{"order": dict(order_payload), "status": "CANCELLED"}]}
            )
            snapshot = await futures_client.get_order("ex-1", symbol="BTC-USD-PERP")

    assert snapshot.status == ExchangeOrderStatusEnum.CANCELED
    assert snapshot.filled_reported is False
    assert snapshot.filled == pytest.approx(expected_observed)
    assert base_module._proven_cancelled_fill(snapshot) is None

    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    publish_cancel = AsyncMock()
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_cancel_event = publish_cancel
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)
    if path == "cancel-event":
        cancel = OrderCancelData(
            public_id="cancel-fut-conflict",
            timestamp=datetime.now(UTC),
            session_id="s1",
            sequence_id=13,
            exchange=ExchangeEnum.KRAKEN_FUTURES,
            instrument=order.instrument,
            client_order_id=order.client_order_id,
            exchange_order_id="ex-1",
        )
        await executor._handle_cancel_result(cancel, snapshot, ExchangeEnum.KRAKEN_FUTURES)
        assert pending.cancel_event_held is True
        assert publish_cancel.await_count == 0
    else:
        assert executor.exchange_client is not None
        executor.exchange_client.get_order = AsyncMock(return_value=snapshot)
        await executor._reconcile_disappeared_order(ExchangeEnum.KRAKEN_FUTURES, "ex-1", pending)

    recorded = [call.args[1]["cum_fill_size"] for call in record_terminal.await_args_list]
    assert recorded == ([] if path == "cancel-event" else [None])
    assert pending.cancel_reported_filled == pytest.approx(expected_observed)
    assert pending.cancel_proven_filled is None
    assert ledger == []
    assert order.client_order_id in executor.pending_orders


def _setup_native_futures_reconcile_executor(
    *,
    quantity: float = 2.0,
) -> tuple[
    _FuturesWitnessExecutor,
    KrakenFuturesExchangeClient,
    OrderRequestData,
    PendingOrderState,
    list[ExecutionData],
]:
    """Build a real KrakenFuturesExchangeClient executor for _reconcile_with_exchange tests.

    Stubs only the SDK transport methods on ``_trade_client`` and persistence/inventory
    boundaries so ``_process_cancel`` and ``_reconcile_with_exchange`` traverse the real
    native Kraken Futures runtime path.

    Args:
        quantity: Original ordered quantity on the tracked order.

    Returns:
        Tuple of ``(executor, futures_client, order, pending, published_ledger)``.
    """
    executor, order, pending, _, ledger = _setup_durable_futures_witness_executor()
    order = order.model_copy(update={"quantity": quantity})
    pending.request = order
    futures_client = KrakenFuturesExchangeClient(api_key="k", api_secret="s")
    futures_client._trade_client = MagicMock()
    futures_client.repository = executor.repository
    futures_client._tracker = MagicMock()
    futures_client._log_order_update_to_db = AsyncMock(return_value=1)
    futures_client._log_execution_to_db = AsyncMock(return_value=1)
    executor.exchange_client = futures_client
    executor._enforce_live_halt_at_venue = AsyncMock()
    executor._recover_native_inventory_orders = AsyncMock(return_value=True)
    executor._publish_cancel_event = AsyncMock()
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)
    executor._publish_order_status = AsyncMock(return_value=True)
    return executor, futures_client, order, pending, ledger


@pytest.mark.asyncio
async def test_kraken_futures_conflicting_higher_fill_superseded_by_authoritative_readback_via_native_reconcile() -> (
    None
):
    """Supersede a higher conflicting cancel fill via native _reconcile_with_exchange.

    Given: A size-2 KRAKEN_FUTURES order with 0 booked fills whose REST cancel returns
        conflicting filledSize=0.9 and filled=0.5 (holding the cancel at 0.9),
    When: Native _reconcile_with_exchange runs with get_orders_status returning a clean
        CANCELLED status (quantity=1.5 remaining, filled=0.5) and get_fills returning the
        0.5 fill at price 100.0 with fee 0.05 USD,
    Then: The authoritative 0.5 read-back supersedes the unproven 0.9 hold, the missed
        0.5 fill is booked from get_fills, order_terminal records cum_fill_size=0.5,
        CANCELLED publishes once, and tracking is removed.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=2.0
    )
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "size": 2.0,
                            "filledSize": 0.9,
                            "filled": 0.5,
                            "limitPrice": 100.0,
                        },
                    }
                ],
            }
        }
    )
    futures_client._trade_client.get_orders_status = MagicMock(
        return_value={
            "orders": [
                {
                    "order": {
                        "orderId": "ex-1",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "limit",
                        "quantity": 1.5,
                        "filled": 0.5,
                        "limitPrice": 100.0,
                    },
                    "status": "CANCELLED",
                }
            ]
        }
    )
    futures_client._trade_client.get_fills = MagicMock(
        return_value={
            "fills": [
                {
                    "fill_id": "fill-fut-1",
                    "order_id": "ex-1",
                    "price": 100.0,
                    "size": 0.5,
                    "fee_paid": 0.05,
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:00Z",
                }
            ]
        }
    )
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal
    cancel = OrderCancelData(
        public_id="cancel-fut-supersede",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=14,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        assert pending.cancel_event_held is True
        assert pending.cancel_unproven_filled == pytest.approx(0.9)
        assert pending.cancel_proven_filled is None
        assert pending.cancel_reported_filled == pytest.approx(0.9)
        assert record_terminal.await_count == 0
        assert order.client_order_id in executor.pending_orders

        await executor._reconcile_with_exchange()

    assert len(ledger) == 1
    assert ledger[0].size == pytest.approx(0.5)
    assert ledger[0].price == pytest.approx(100.0)
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(0.5)
    cast(AsyncMock, executor._publish_cancel_event).assert_awaited_once_with(
        cancel,
        OrderEventEnum.CANCELLED,
        cumulative_filled_quantity=pytest.approx(0.5),
        holder=ANY,
    )
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
async def test_kraken_futures_missed_ws_fill_recovers_after_status_window_expires() -> None:
    """Recover a missed WS fill via get_fills even after get_orders_status expires (>5s).

    Given: A size-1 KRAKEN_FUTURES order with 0 booked fills whose REST cancel proves
        0.75 filled (quantity=1.0, filled=0.75), followed by get_orders_status returning
        empty (past the 5-second venue terminal window) while get_fills retains the 0.75 fill,
    When: Native _reconcile_with_exchange runs,
    Then: Reconciliation books the 0.75 fill from get_fills without needing get_orders_status,
        records order_terminal with cum_fill_size=0.75, publishes CANCELLED, and clears tracking.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=1.0
    )
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 1.0,
                            "filled": 0.75,
                            "limitPrice": 100.0,
                        },
                    }
                ],
            }
        }
    )
    futures_client._trade_client.get_orders_status = MagicMock(return_value={"orders": []})
    futures_client._trade_client.get_fills = MagicMock(
        return_value={
            "fills": [
                {
                    "fill_id": "fill-fut-window",
                    "order_id": "ex-1",
                    "price": 101.0,
                    "size": 0.75,
                    "fee_paid": 0.08,
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:00Z",
                }
            ]
        }
    )
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal
    cancel = OrderCancelData(
        public_id="cancel-fut-5s-expired",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=14,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        assert pending.cancel_event_held is True
        assert pending.cancel_proven_filled == pytest.approx(0.75)
        assert record_terminal.await_count == 0

        await executor._reconcile_with_exchange()

    futures_client._trade_client.get_orders_status.assert_not_called()
    assert len(ledger) == 1
    assert ledger[0].size == pytest.approx(0.75)
    assert ledger[0].price == pytest.approx(101.0)
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(0.75)
    cast(AsyncMock, executor._publish_cancel_event).assert_awaited_once_with(
        cancel,
        OrderEventEnum.CANCELLED,
        cumulative_filled_quantity=pytest.approx(0.75),
        holder=ANY,
    )
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
async def test_kraken_futures_positive_remaining_more_than_half_filled_recovers_via_native_reconcile() -> (
    None
):
    """Corroborate cached status with quantity=0.25 remaining and filled=0.75 for size-1 order.

    Given: A size-1 KRAKEN_FUTURES order held after a conflicting cancel (filledSize=0.9,
        filled=0.75) with 0.75 already booked locally,
    When: Native _reconcile_with_exchange reads back get_orders_status carrying quantity=0.25
        and filled=0.75 with status CANCELLED,
    Then: expected_amount=1.0 corroborates quantity as remaining (0.75+0.25==1.0), supersedes
        the unproven 0.9 hold, writes order_terminal(cum_fill_size=0.75) without duplicate fills,
        and clears tracking.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=1.0
    )
    pending.last_seen_cum_qty = 0.75
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "size": 1.0,
                            "filledSize": 0.9,
                            "filled": 0.75,
                        },
                    }
                ],
            }
        }
    )
    futures_client._trade_client.get_orders_status = MagicMock(
        return_value={
            "orders": [
                {
                    "order": {
                        "orderId": "ex-1",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "limit",
                        "quantity": 0.25,
                        "filled": 0.75,
                    },
                    "status": "CANCELLED",
                }
            ]
        }
    )
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal
    cancel = OrderCancelData(
        public_id="cancel-fut-gt-half",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=14,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        assert pending.cancel_event_held is True
        assert pending.cancel_unproven_filled == pytest.approx(0.9)
        assert pending.cancel_proven_filled is None

        await executor._reconcile_with_exchange()

    assert ledger == []
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(0.75)
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
async def test_kraken_futures_unproven_conflict_stays_held_when_status_expired_or_unproven() -> (
    None
):
    """Keep conflicting cancel held fail-closed when status expired or returns unproven data.

    Given: A size-2 KRAKEN_FUTURES order held after a conflicting cancel (0.9 vs 0.5),
    When: Native _reconcile_with_exchange sees get_orders_status return empty (expired >5s),
        then return an open or unproven status,
    Then: Tracking stays held, cancel_proven_filled remains None, zero terminals are written,
        and native escalation logs once.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=2.0
    )
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "size": 2.0,
                            "filledSize": 0.9,
                            "filled": 0.5,
                        },
                    }
                ],
            }
        }
    )
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal
    cancel = OrderCancelData(
        public_id="cancel-fut-expired",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=14,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with (
        patch(
            "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
            return_value="BTC-USD-PERP",
        ),
        patch.object(base_module.logger, "critical") as critical,
    ):
        await executor._process_cancel(cancel)

        futures_client._trade_client.get_orders_status = MagicMock(return_value={"orders": []})
        await executor._reconcile_with_exchange()

        futures_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 1.0,
                            "filled": 0.5,
                        },
                        "status": "ENTERED_BOOK",
                    }
                ]
            }
        )
        await executor._reconcile_with_exchange()

        futures_client._trade_client.get_orders_status = MagicMock(
            return_value={
                "orders": [
                    {
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "size": 2.0,
                            "filledSize": 0.9,
                            "filled": 0.5,
                        },
                        "status": "CANCELLED",
                    }
                ]
            }
        )
        await executor._reconcile_with_exchange()

    assert critical.call_count == 1
    assert pending.cancel_proven_filled is None
    assert pending.cancel_unproven_filled == pytest.approx(0.9)
    assert record_terminal.await_count == 0
    assert ledger == []
    assert order.client_order_id in executor.pending_orders


@pytest.mark.asyncio
async def test_kraken_futures_stream_terminal_and_proven_floor_invariants() -> None:
    """Exercise stream-cancel native fill recovery and proven-vs-unproven floor precedence.

    Given: A KRAKEN_FUTURES order with a stream cancel frame ahead of a missed WS fill,
        plus direct floor updates mixing proven and higher unproven observations,
    When: Native _reconcile_with_exchange runs with get_fills covering the stream total,
    Then: The stream cancel recovers the fill via get_fills, writes order_terminal, and
        later unproven observations never override an already proven cancel floor.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=1.0
    )
    assert futures_client._trade_client is not None
    futures_client._trade_client.get_fills = MagicMock(
        return_value={
            "fills": [
                {
                    "fill_id": "fill-stream-1",
                    "order_id": "ex-1",
                    "price": 102.0,
                    "size": 0.6,
                    "fee_paid": 0.06,
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:00Z",
                }
            ]
        }
    )
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal

    stream_cancel = ExecutionUpdate(
        order_id="ex-1",
        exec_type="canceled",
        symbol="BTC-USD-PERP",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.CANCELED,
        cum_qty=0.6,
        timestamp=datetime.now(UTC),
    )
    await executor._process_execution(stream_cancel)
    assert pending.stream_terminal_pending is stream_cancel
    assert pending.cancel_proven_filled == pytest.approx(0.6)

    base_module.ExchangeExecutorService._update_cancel_fill_floor(
        pending, reported_filled=0.9, proven_filled=None
    )
    assert pending.cancel_reported_filled == pytest.approx(0.6)
    assert pending.cancel_unproven_filled == pytest.approx(0.0)

    await executor._reconcile_with_exchange()

    assert len(ledger) == 1
    assert ledger[0].size == pytest.approx(0.6)
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(0.6)
    assert order.client_order_id not in executor.pending_orders

    orphan_pending = PendingOrderState(request=order, exchange_order_id=None)
    assert (
        base_module.ExchangeExecutorService._held_cancel_exchange_order_id(orphan_pending) is None
    )
    await executor._recover_native_held_cancel_fills(orphan_pending, ExchangeEnum.KRAKEN_FUTURES)
    assert executor._expected_amount_for_exchange_order("missing-oid") is None


@pytest.mark.asyncio
async def test_kraken_futures_refused_durable_cancel_corroborates_status_readback() -> None:
    """Corroborate status read-back with tracked order size on a refused durable cancel.

    Given: A tracked size-1.0 KRAKEN_FUTURES order with 0.75 already booked where REST cancel
        raises an error and get_orders_status reports remaining quantity=0.25 with filled=0.75,
    When: _process_cancel handles the refused durable cancel (command_public_id set),
    Then: _read_back_cancel_target forwards expected_amount=1.0 from the tracked order, proves
        cum_fill_size=0.75, records order_terminal, and clears pending tracking.
    """
    executor, futures_client, order, pending, _ = _setup_native_futures_reconcile_executor(
        quantity=1.0
    )
    pending.last_seen_cum_qty = 0.75
    pending.last_recorded_cum_qty = 0.75
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        side_effect=RuntimeError("order already closed")
    )
    futures_client._trade_client.get_orders_status = MagicMock(
        return_value={
            "orders": [
                {
                    "order": {
                        "orderId": "ex-1",
                        "symbol": "PF_XBTUSD",
                        "side": "buy",
                        "type": "limit",
                        "quantity": 0.25,
                        "filled": 0.75,
                    },
                    "status": "CANCELLED",
                }
            ]
        }
    )
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal

    cancel = OrderCancelData(
        public_id="cancel-fut-refused-durable",
        command_public_id="cmd-fut-refused-1",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=18,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)

    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(0.75)
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["cancel-event", "reconcile-nested"])
async def test_kraken_futures_conflicting_remaining_and_quantity_never_proves_zero(
    path: str,
) -> None:
    """Refuse to prove zero fill when mutually present Futures quantity fields conflict.

    Given: A cancelled Futures payload carrying size=2, unfilledSize=2, quantity=1, filledSize=0,
    When: Normalized via KrakenFuturesExchangeClient and processed by a real KRAKEN_FUTURES
        executor,
    Then: filled_reported is False, order_terminal records cum_fill_size=None, and the order
        stays tracked for the review of its fills.
    """
    executor, order, pending, _, _ = _setup_durable_futures_witness_executor()
    futures_client = KrakenFuturesExchangeClient(api_key="k", api_secret="s")
    futures_client._trade_client = MagicMock()
    order_payload: dict[str, object] = {
        "orderId": "ex-1",
        "symbol": "PF_XBTUSD",
        "side": "buy",
        "type": "limit",
        "size": 2,
        "unfilledSize": 2,
        "quantity": 1,
        "filledSize": 0,
    }
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        if path == "cancel-event":
            futures_client._trade_client.cancel_order = MagicMock(
                return_value={
                    "cancelStatus": {
                        "status": "cancelled",
                        "orderEvents": [{"type": "CANCEL", "order": dict(order_payload)}],
                    }
                }
            )
            snapshot = await futures_client.cancel_order("ex-1", symbol="BTC-USD-PERP")
        else:
            futures_client._trade_client.get_orders_status = MagicMock(
                return_value={"orders": [{"order": dict(order_payload), "status": "CANCELLED"}]}
            )
            snapshot = await futures_client.get_order("ex-1", symbol="BTC-USD-PERP")

    assert snapshot.status == ExchangeOrderStatusEnum.CANCELED
    assert snapshot.filled_reported is False
    assert base_module._proven_cancelled_fill(snapshot) is None

    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_cancel_event = AsyncMock()
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)
    if path == "cancel-event":
        cancel = OrderCancelData(
            public_id="cancel-fut-conflict-zero",
            timestamp=datetime.now(UTC),
            session_id="s1",
            sequence_id=15,
            exchange=ExchangeEnum.KRAKEN_FUTURES,
            instrument=order.instrument,
            client_order_id=order.client_order_id,
            exchange_order_id="ex-1",
        )
        await executor._handle_cancel_result(cancel, snapshot, ExchangeEnum.KRAKEN_FUTURES)
    else:
        assert executor.exchange_client is not None
        executor.exchange_client.get_order = AsyncMock(return_value=snapshot)
        await executor._reconcile_disappeared_order(ExchangeEnum.KRAKEN_FUTURES, "ex-1", pending)

    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] is None
    retained = executor.pending_orders.get(order.client_order_id)
    assert retained is pending
    assert pending.awaiting_terminal_review()


@pytest.mark.asyncio
async def test_kraken_futures_rest_and_ws_same_fill_id_never_double_books() -> None:
    """Deduplicate a concurrent WS fill against REST native recovery via shared venue fill_id.

    Given: A KRAKEN_FUTURES order with a proven 0.75 held cancel where REST get_fills returns
        fill-shared (0.75 @ 100.0, fee=0.08 USD),
    When: Native _reconcile_with_exchange books fill-shared and a real parse_kraken_futures_fill
        WebSocket frame for fill-shared arrives while _publish_execution holds pending.fill_lock,
    Then: fill-shared is booked exactly once (cum=0.75, fee=0.08), order_terminal records
        cum_fill_size=0.75, tracking clears, and no unresolved frames remain.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=1.0
    )
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 1.0,
                            "filled": 0.75,
                        },
                    }
                ],
            }
        }
    )
    futures_client._trade_client.get_fills = MagicMock(
        return_value={
            "fills": [
                {
                    "fill_id": "fill-shared",
                    "order_id": "ex-1",
                    "price": 100.0,
                    "size": 0.75,
                    "fee_paid": 0.08,
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:00Z",
                }
            ]
        }
    )
    ws_frame = parse_kraken_futures_fill(
        {
            "instrument": "PF_XBTUSD",
            "time": 1797440400000,
            "price": 100.0,
            "qty": 0.75,
            "order_id": "ex-1",
            "cli_ord_id": order.client_order_id,
            "fill_id": "fill-shared",
            "buy": True,
            "fee_paid": 0.08,
            "fee_currency": "USD",
        },
        lambda _: "BTC-USD-PERP",
    )
    ws_task_holder: list[asyncio.Task[None]] = []
    orig_publish = executor._publish_execution

    async def _publish_with_ws_race(
        topic: str,
        exec_data: ExecutionData,
    ) -> bool:
        if not ws_task_holder:
            ws_task_holder.append(asyncio.create_task(executor._process_execution(ws_frame)))
            await asyncio.sleep(0)
        return await orig_publish(topic, exec_data)

    executor._publish_execution = _publish_with_ws_race
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal

    cancel = OrderCancelData(
        public_id="cancel-fut-ws-rest-race",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=19,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        await executor._reconcile_with_exchange()

    assert len(ws_task_holder) == 1
    await ws_task_holder[0]
    assert len(ledger) == 1
    assert ledger[0].trade_id == "fill-shared"
    assert ledger[0].size == pytest.approx(0.75)
    assert ledger[0].last_size == pytest.approx(0.75)
    assert ledger[0].fee == pytest.approx(0.08)
    assert ledger[0].fee_asset == "USD"
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(0.75)
    assert order.client_order_id not in executor.pending_orders
    assert not executor._has_unresolved_fill_frames("ex-1")


@pytest.mark.asyncio
async def test_kraken_futures_partial_booked_mixed_price_uses_exact_missing_fill_price() -> None:
    """Book only the unmatched mixed-price fill at its real execution price, not order VWAP.

    Given: A size-1.0 KRAKEN_FUTURES order with WS fill-1 (0.5 @ 100.0, fee=0.05 USD) already
        booked and fill-2 (0.5 @ 200.0, fee=0.10 USD) missed before a proven filled=1.0 cancel,
    When: Native _reconcile_with_exchange queries REST get_fills returning both fill-1 and fill-2,
    Then: fill-1 is skipped by venue fill_id and fill-2 is booked at exact price 200.0 (not 150.0
        VWAP), yielding venue-true total notional 150.0, total fee 0.15 USD, and cum_fill_size=1.0.
    """
    executor, futures_client, order, _, ledger = _setup_native_futures_reconcile_executor(
        quantity=2.0
    )
    ws_fill_1 = parse_kraken_futures_fill(
        {
            "instrument": "PF_XBTUSD",
            "time": 1797440400000,
            "price": 100.0,
            "qty": 0.5,
            "order_id": "ex-1",
            "cli_ord_id": order.client_order_id,
            "fill_id": "fill-1",
            "buy": True,
            "fee_paid": 0.05,
            "fee_currency": "USD",
        },
        lambda _: "BTC-USD-PERP",
    )
    await executor._process_execution(ws_fill_1)
    assert len(ledger) == 1
    assert ledger[0].last_price == pytest.approx(100.0)

    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 2.0,
                            "filled": 1.0,
                        },
                    }
                ],
            }
        }
    )
    futures_client._trade_client.get_fills = MagicMock(
        return_value={
            "fills": [
                {
                    "fill_id": "fill-1",
                    "order_id": "ex-1",
                    "price": 100.0,
                    "size": 0.5,
                    "fee_paid": 0.05,
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:00Z",
                },
                {
                    "fill_id": "fill-2",
                    "order_id": "ex-1",
                    "price": 200.0,
                    "size": 0.5,
                    "fee_paid": 0.10,
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:01Z",
                },
            ]
        }
    )
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal

    cancel = OrderCancelData(
        public_id="cancel-fut-mixed-price",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=20,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        await executor._reconcile_with_exchange()

    assert len(ledger) == 2
    assert ledger[1].trade_id == "fill-2"
    assert ledger[1].last_size == pytest.approx(0.5)
    assert ledger[1].last_price == pytest.approx(200.0)
    assert ledger[1].fee == pytest.approx(0.10)
    booked_notional = sum(item.last_size * item.last_price for item in ledger)
    assert booked_notional == pytest.approx(150.0)
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(1.0)
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
async def test_kraken_futures_normal_cancel_notfound_corroborates_inline_before_status_expiry() -> (
    None
):
    """Forward tracked expected_amount on normal _process_cancel notFound read-back.

    Given: A tracked size-1.0 KRAKEN_FUTURES order where normal _process_cancel receives
        notFound followed immediately by CANCELLED (quantity=0.25 remaining, filled=0.75),
        and get_orders_status subsequently expires before _reconcile_with_exchange runs,
    When: _process_cancel and then _reconcile_with_exchange execute with get_fills retaining
        a non-USD-fee maker fill for 0.75,
    Then: Inline corroboration proves cancel_proven_filled=0.75 before status expiry, and
        native reconciliation recovers the exact fill from get_fills without re-querying status.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=1.0
    )
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={"cancelStatus": {"status": "notFound"}}
    )
    futures_client._trade_client.get_orders_status = MagicMock(
        side_effect=[
            {
                "orders": [
                    {
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 0.25,
                            "filled": 0.75,
                        },
                        "status": "CANCELLED",
                    }
                ]
            },
            {"orders": []},
        ]
    )
    futures_client._trade_client.get_fills = MagicMock(
        return_value={
            "fills": [
                {
                    "fill_id": "fill-nf-maker",
                    "order_id": "ex-1",
                    "price": 104.0,
                    "size": 0.75,
                    "fee_paid": 0.001,
                    "fee_currency": "BTC",
                    "fillType": "maker",
                    "fillTime": "2026-12-16T17:00:00Z",
                }
            ]
        }
    )
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal

    cancel = OrderCancelData(
        public_id="cancel-fut-nf-inline",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=21,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        assert pending.cancel_proven_filled == pytest.approx(0.75)
        assert pending.cancel_event_held is True
        await executor._reconcile_with_exchange()

    assert futures_client._trade_client.get_orders_status.call_count == 1
    assert len(ledger) == 1
    assert ledger[0].trade_id == "fill-nf-maker"
    assert ledger[0].fee == pytest.approx(0.001)
    assert ledger[0].fee_asset == "BTC"
    assert ledger[0].liquidity_role == "maker"
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(0.75)
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
async def test_kraken_futures_feeless_rest_fill_defers_then_books_without_guessing_fee() -> None:
    """Preserve the no-guessed-fee deferral policy for fee-less Kraken Futures REST fills.

    Given: A held proven 0.5 fill on KRAKEN_FUTURES whose REST get_fills entry omits fee_paid
        and fee_currency,
    When: Native _reconcile_with_exchange runs across _GAP_FEE_DEFERRAL_MAX + 1 cycles,
    Then: The first three cycles defer booking without fabricating a fee, and the fourth cycle
        books the fill fee-less (fee=0.0, fee_asset='') and finalizes cum_fill_size=0.5.
    """
    executor, futures_client, order, _, ledger = _setup_native_futures_reconcile_executor(
        quantity=1.0
    )
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 1.0,
                            "filled": 0.5,
                        },
                    }
                ],
            }
        }
    )
    futures_client._trade_client.get_fills = MagicMock(
        return_value={
            "fills": [
                {
                    "fill_id": "fill-feeless-1",
                    "order_id": "ex-1",
                    "price": 100.0,
                    "size": 0.5,
                    "fillTime": "2026-12-16T17:00:00Z",
                }
            ]
        }
    )
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal

    cancel = OrderCancelData(
        public_id="cancel-fut-feeless",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=22,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        for _ in range(base_module._GAP_FEE_DEFERRAL_MAX):
            await executor._reconcile_with_exchange()
            assert ledger == []
            assert order.client_order_id in executor.pending_orders
        await executor._reconcile_with_exchange()

    assert len(ledger) == 1
    assert ledger[0].trade_id == "fill-feeless-1"
    assert ledger[0].fee == pytest.approx(0.0)
    assert ledger[0].fee_asset == ""
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(0.5)
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
async def test_kraken_futures_native_fill_recovery_fail_closed_guards() -> None:
    """Exercise every fail-closed guard on native Kraken Futures per-fill recovery.

    Given: A held proven KRAKEN_FUTURES cancel under blocked recovery, queued unpublished fills,
        failed get_fills lookup, partial fills page, and unmatched-gap mismatch (synthetic prior
        booking),
    When: _recover_native_held_cancel_fills and _cancel_order_for_expected_amount run,
    Then: Every ambiguous or partial condition refuses replay and keeps the cancel safely held.
    """
    executor, futures_client, _, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=1.0
    )
    pending.cancel_proven_filled = 1.0
    pending.cancel_reported_filled = 1.0

    pending.recovery_blocked = "durable_prefix_unproven"
    await executor._recover_native_held_cancel_fills(pending, ExchangeEnum.KRAKEN_FUTURES)
    assert ledger == []
    pending.recovery_blocked = None

    pending.unpublished_fills["queued-1"] = ExecutionUpdate(
        order_id="ex-1",
        exec_type="trade",
        symbol="BTC-USD-PERP",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.OPEN,
        timestamp=datetime.now(UTC),
        last_qty=1.0,
        last_price=100.0,
        exec_id="queued-1",
    )
    with patch.object(executor, "_replay_before_correction", AsyncMock(return_value=False)):
        await executor._recover_native_held_cancel_fills(pending, ExchangeEnum.KRAKEN_FUTURES)
    assert ledger == []

    async def _drain_completes(_pending: PendingOrderState, _oid: str) -> bool:
        _pending.unpublished_fills.clear()
        _pending.last_seen_cum_qty = 1.0
        return True

    with patch.object(executor, "_replay_before_correction", side_effect=_drain_completes):
        await executor._recover_native_held_cancel_fills(pending, ExchangeEnum.KRAKEN_FUTURES)
    pending.last_seen_cum_qty = 0.0

    assert futures_client._trade_client is not None
    futures_client._trade_client.get_fills = MagicMock(side_effect=RuntimeError("fills down"))
    await executor._recover_native_held_cancel_fills(pending, ExchangeEnum.KRAKEN_FUTURES)
    assert ledger == []

    futures_client._trade_client.get_fills = MagicMock(return_value={"fills": []})
    await executor._recover_native_held_cancel_fills(pending, ExchangeEnum.KRAKEN_FUTURES)
    assert ledger == []

    futures_client._trade_client.get_fills = MagicMock(
        return_value={
            "fills": [
                {
                    "fill_id": "fill-partial-only",
                    "order_id": "ex-1",
                    "price": 100.0,
                    "size": 0.4,
                    "fee_paid": 0.04,
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:00Z",
                }
            ]
        }
    )
    await executor._recover_native_held_cancel_fills(pending, ExchangeEnum.KRAKEN_FUTURES)
    assert ledger == []

    pending.last_seen_cum_qty = 0.5
    futures_client._trade_client.get_fills = MagicMock(
        return_value={
            "fills": [
                {
                    "fill_id": "fill-unmatched-a",
                    "order_id": "ex-1",
                    "price": 100.0,
                    "size": 0.5,
                    "fee_paid": 0.05,
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:00Z",
                },
                {
                    "fill_id": "fill-unmatched-b",
                    "order_id": "ex-1",
                    "price": 200.0,
                    "size": 0.5,
                    "fee_paid": 0.10,
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:01Z",
                },
            ]
        }
    )
    await executor._recover_native_held_cancel_fills(pending, ExchangeEnum.KRAKEN_FUTURES)
    assert ledger == []

    futures_client.cancel_order = AsyncMock(
        return_value=ExchangeOrderSnapshot(
            id="ex-untracked",
            client_order_id=None,
            symbol="BTC-USD-PERP",
            side=OrderSideEnum.BUY,
            type=ExchangeOrderTypeEnum.LIMIT,
            amount=0.0,
            price=None,
            status=ExchangeOrderStatusEnum.CANCELED,
            filled=0.0,
            remaining=0.0,
            timestamp=datetime.now(UTC).timestamp(),
            filled_reported=False,
        )
    )
    await executor._cancel_order_for_expected_amount("ex-untracked", "BTC-USD-PERP", None)
    futures_client.cancel_order.assert_awaited_once_with("ex-untracked", "BTC-USD-PERP")


@pytest.mark.asyncio
@pytest.mark.parametrize("reversed_order", [False, True], ids=["usd-then-btc", "btc-then-usd"])
async def test_kraken_futures_conflicting_duplicate_fill_id_holds_in_both_orders(
    reversed_order: bool,
) -> None:
    """Fail closed when two REST rows share one fill_id with conflicting economics.

    Given: A size-1.0 KRAKEN_FUTURES order with a proven 0.5 held cancel where REST get_fills
        returns two same-size copies of fill-dup with conflicting price, fee, and currency,
    When: Native _reconcile_with_exchange runs in either input order,
    Then: Zero executions are booked, no cancel terminal is persisted, and tracking stays held.
    """
    executor, futures_client, order, _, ledger = _setup_native_futures_reconcile_executor(
        quantity=1.0
    )
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 1.0,
                            "filled": 0.5,
                        },
                    }
                ],
            }
        }
    )
    row_a = {
        "fill_id": "fill-dup",
        "order_id": "ex-1",
        "price": 100.0,
        "size": 0.5,
        "fee_paid": 0.1,
        "fee_currency": "USD",
        "fillTime": "2026-12-16T17:00:00Z",
    }
    row_b = {
        "fill_id": "fill-dup",
        "order_id": "ex-1",
        "price": 200.0,
        "size": 0.5,
        "fee_paid": 0.001,
        "fee_currency": "BTC",
        "fillTime": "2026-12-16T17:00:00Z",
    }
    rows = [row_b, row_a] if reversed_order else [row_a, row_b]
    futures_client._trade_client.get_fills = MagicMock(return_value={"fills": rows})
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal

    cancel = OrderCancelData(
        public_id="cancel-fut-dup-conflict",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=23,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        await executor._reconcile_with_exchange()

    assert ledger == []
    assert record_terminal.await_count == 0
    assert order.client_order_id in executor.pending_orders


@pytest.mark.asyncio
async def test_kraken_futures_near_full_multi_fill_cancel_books_all_fills_without_orphaning() -> (
    None
):
    """Keep held cancel tracking alive across near-full multi-fill recovery until terminal.

    Given: A size-2,000,000 KRAKEN_FUTURES order with proven cancelled cumulative 1,999,999
        and two REST fills (1,999,998 then 1) where the first fill sits within the ordinary
        1e-6 fill-completion tolerance of the full order quantity,
    When: Native _reconcile_with_exchange recovers both fills and finalizes the held cancel,
    Then: Both fill IDs are booked before the terminal, no fill is orphaned, order_terminal
        records cum_fill_size=1,999,999, CANCELLED publishes once, and tracking clears.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=2_000_000.0
    )
    pending.db_order_id = 7
    futures_client.repository = executor.repository
    futures_client._tracker = executor._tracker
    futures_client._log_order_update_to_db = AsyncMock(return_value=8)
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 2_000_000.0,
                            "filled": 1_999_999.0,
                        },
                    }
                ],
            }
        }
    )
    futures_client._trade_client.get_fills = MagicMock(
        return_value={
            "fills": [
                {
                    "fill_id": "fill-large",
                    "order_id": "ex-1",
                    "price": 100.0,
                    "size": 1_999_998.0,
                    "fee_paid": 10.0,
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:00Z",
                },
                {
                    "fill_id": "fill-tail",
                    "order_id": "ex-1",
                    "price": 101.0,
                    "size": 1.0,
                    "fee_paid": 0.01,
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:01Z",
                },
            ]
        }
    )
    booked_before_terminal: list[str] = []

    async def _record_terminal(
        client_id: str,
        payload: dict[str, object],
        *args: object,
        **kwargs: object,
    ) -> str:
        booked_before_terminal.extend(item.trade_id or "" for item in ledger)
        return "BTC-USD-PERP"

    record_terminal = AsyncMock(side_effect=_record_terminal)
    executor._record_or_hold_order_terminal = record_terminal

    cancel = OrderCancelData(
        public_id="cancel-fut-near-full",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=24,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        await executor._reconcile_with_exchange()

    assert [item.trade_id for item in ledger] == ["fill-large", "fill-tail"]
    assert booked_before_terminal == ["fill-large", "fill-tail"]
    assert ledger[0].last_size == pytest.approx(1_999_998.0)
    assert ledger[1].last_size == pytest.approx(1.0)
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(1_999_999.0)
    cast(AsyncMock, executor._publish_cancel_event).assert_awaited_once_with(
        cancel,
        OrderEventEnum.CANCELLED,
        cumulative_filled_quantity=pytest.approx(1_999_999.0),
        holder=ANY,
    )
    assert order.client_order_id not in executor.pending_orders
    assert executor.orphaned_executions == {}
    assert not executor._has_unresolved_fill_frames("ex-1")


@pytest.mark.asyncio
@pytest.mark.parametrize("reversed_order", [False, True], ids=["low-then-high", "high-then-low"])
async def test_kraken_futures_duplicate_fill_id_float_alias_fee_holds_in_both_orders(
    reversed_order: bool,
) -> None:
    """Reject same-ID rows whose exact fee strings alias to the same float.

    Given: A size-1.0 KRAKEN_FUTURES order with a proven 0.5 held cancel where REST get_fills
        returns two copies of fill-alias with fees '0.100000000000000001' and
        '0.100000000000000002' (both float 0.1),
    When: Native _reconcile_with_exchange runs in either row order with real execution logging,
    Then: Zero executions are persisted or published, no terminal is written, and tracking stays
        held.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=1.0
    )
    pending.order_public_id = "ord-pub-alias"
    del futures_client._log_execution_to_db
    futures_client.repository = executor.repository
    futures_client._tracker = executor._tracker
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 1.0,
                            "filled": 0.5,
                        },
                    }
                ],
            }
        }
    )
    row_a = {
        "fill_id": "fill-alias",
        "order_id": "ex-1",
        "price": "100.0",
        "size": "0.5",
        "fee_paid": "0.100000000000000001",
        "fee_currency": "USD",
        "fillTime": "2026-12-16T17:00:00Z",
    }
    row_b = {
        "fill_id": "fill-alias",
        "order_id": "ex-1",
        "price": "100.0",
        "size": "0.5",
        "fee_paid": "0.100000000000000002",
        "fee_currency": "USD",
        "fillTime": "2026-12-16T17:00:00Z",
    }
    rows = [row_b, row_a] if reversed_order else [row_a, row_b]
    futures_client._trade_client.get_fills = MagicMock(return_value={"fills": rows})
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal

    cancel = OrderCancelData(
        public_id="cancel-fut-alias-fee",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=25,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        await executor._reconcile_with_exchange()

    assert ledger == []
    assert executor.repository is not None
    cast(AsyncMock, executor.repository.insert_execution).assert_not_awaited()
    assert record_terminal.await_count == 0
    assert order.client_order_id in executor.pending_orders


@pytest.mark.asyncio
@pytest.mark.parametrize("reversed_order", [False, True], ids=["forward", "reversed"])
async def test_kraken_futures_duplicate_fill_id_equivalent_decimal_and_tz_finalizes_identically(
    reversed_order: bool,
) -> None:
    """Deduplicate equivalent decimal strings, compatible exact evidence, and UTC timestamps.

    Given: A size-1.0 KRAKEN_FUTURES order with a proven 0.5 held cancel where REST get_fills
        returns two copies of fill-equiv using '0.10' vs '0.1' fee strings, float vs exact price,
        and equivalent UTC vs +01:00 fillTime values,
    When: Native _reconcile_with_exchange runs in either row order through real execution logging,
    Then: Both row orders persist identical venue_raw exact decimals and executed_at timestamp and
        finalize the cancel with cum_fill_size=0.5.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=1.0
    )
    pending.order_public_id = "ord-pub-equiv"
    del futures_client._log_execution_to_db
    futures_client.repository = executor.repository
    futures_client._tracker = executor._tracker
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 1.0,
                            "filled": 0.5,
                        },
                    }
                ],
            }
        }
    )
    row_a = {
        "fill_id": "fill-equiv",
        "order_id": "ex-1",
        "price": 100.0,
        "size": "0.5",
        "fee_paid": "0.10",
        "fee_currency": "USD",
        "fillTime": "2026-12-16T17:01:00Z",
    }
    row_b = {
        "fill_id": "fill-equiv",
        "order_id": "ex-1",
        "price": "100.0",
        "size": "0.50",
        "fee_paid": "0.1",
        "fee_currency": "USD",
        "fillTime": "2026-12-16T18:01:00+01:00",
    }
    rows = [row_b, row_a] if reversed_order else [row_a, row_b]
    futures_client._trade_client.get_fills = MagicMock(return_value={"fills": rows})
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal

    cancel = OrderCancelData(
        public_id="cancel-fut-equiv",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=26,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        await executor._reconcile_with_exchange()

    assert len(ledger) == 1
    expected_ts = datetime(2026, 12, 16, 17, 1, 0, tzinfo=UTC)
    assert ledger[0].executed_at == expected_ts
    assert executor.repository is not None
    insert_exec = cast(AsyncMock, executor.repository.insert_execution)
    insert_exec.assert_awaited_once()
    assert insert_exec.await_args is not None
    kwargs = insert_exec.await_args.kwargs
    assert kwargs["executed_at"] == expected_ts
    assert kwargs["price_decimal"] == "100.0"
    assert kwargs["size_decimal"] == "0.5"
    assert kwargs["fee_decimal"] == "0.1"
    assert kwargs["numeric_provenance"] == "venue_raw"
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(0.5)
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    ["conflict-ab", "conflict-ba", "missing", "malformed", "naive"],
)
async def test_kraken_futures_conflicting_or_unproven_fill_time_holds(case: str) -> None:
    """Keep cancel held when REST fillTime conflicts across duplicates or is unproven.

    Given: A size-1.0 KRAKEN_FUTURES order with a proven 0.5 held cancel whose REST fills carry
        conflicting fillTime values (in either row order) or missing, malformed, or naive fillTime,
    When: Native _reconcile_with_exchange runs,
    Then: Zero executions are persisted or published, no terminal is written, and tracking stays
        held.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=1.0
    )
    pending.order_public_id = "ord-pub-time"
    del futures_client._log_execution_to_db
    futures_client.repository = executor.repository
    futures_client._tracker = executor._tracker
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 1.0,
                            "filled": 0.5,
                        },
                    }
                ],
            }
        }
    )
    base_row: dict[str, object] = {
        "fill_id": "fill-time-case",
        "order_id": "ex-1",
        "price": "100.0",
        "size": "0.5",
        "fee_paid": "0.1",
        "fee_currency": "USD",
    }
    if case == "conflict-ab":
        rows = [
            {**base_row, "fillTime": "2026-12-16T17:01:00Z"},
            {**base_row, "fillTime": "2026-12-16T17:01:01Z"},
        ]
    elif case == "conflict-ba":
        rows = [
            {**base_row, "fillTime": "2026-12-16T17:01:01Z"},
            {**base_row, "fillTime": "2026-12-16T17:01:00Z"},
        ]
    elif case == "missing":
        rows = [base_row]
    elif case == "malformed":
        rows = [{**base_row, "fillTime": "not-an-iso-timestamp"}]
    else:
        rows = [{**base_row, "fillTime": "2026-12-16T17:01:00"}]
    futures_client._trade_client.get_fills = MagicMock(return_value={"fills": rows})
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal

    cancel = OrderCancelData(
        public_id=f"cancel-fut-time-{case}",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=27,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        await executor._reconcile_with_exchange()

    assert ledger == []
    assert executor.repository is not None
    cast(AsyncMock, executor.repository.insert_execution).assert_not_awaited()
    assert record_terminal.await_count == 0
    assert order.client_order_id in executor.pending_orders


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("sizes", "should_finalize"),
    [
        ((1_999_998.0, 2.0), False),
        (("1999998", "2"), False),
        (("1999998", "1"), True),
    ],
    ids=["float-over-by-one", "decimal-over-by-one", "decimal-exact-match"],
)
async def test_kraken_futures_mismatched_coverage_by_one_unit_holds_ledger_and_terminal(
    sizes: tuple[float | str, float | str],
    should_finalize: bool,
) -> None:
    """Reject a 1-unit coverage mismatch on large orders while accepting exact matches.

    Given: A size-2,000,001 KRAKEN_FUTURES order with a proven cancelled total of 1,999,999
        and two REST fills summing to either 2,000,000 (1 unit over proof, as float or Decimal
        strings) or exact 1,999,999,
    When: Native _reconcile_with_exchange runs with real execution logging,
    Then: The 2,000,000 cases book zero executions, write no terminal, and stay held; the exact
        1,999,999 case books both executions and records cum_fill_size=1,999,999.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=2_000_001.0
    )
    pending.order_public_id = "ord-pub-cov"
    pending.db_order_id = 7
    del futures_client._log_execution_to_db
    futures_client.repository = executor.repository
    futures_client._tracker = executor._tracker
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 2_000_001.0,
                            "filled": 1_999_999.0,
                        },
                    }
                ],
            }
        }
    )
    futures_client._trade_client.get_fills = MagicMock(
        return_value={
            "fills": [
                {
                    "fill_id": "fill-big",
                    "order_id": "ex-1",
                    "price": "100.0",
                    "size": sizes[0],
                    "fee_paid": "10.0",
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:00Z",
                },
                {
                    "fill_id": "fill-extra",
                    "order_id": "ex-1",
                    "price": "101.0",
                    "size": sizes[1],
                    "fee_paid": "0.02",
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:01Z",
                },
            ]
        }
    )
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal

    cancel = OrderCancelData(
        public_id="cancel-fut-cov-unit",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=28,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        await executor._reconcile_with_exchange()

    assert executor.repository is not None
    insert_exec = cast(AsyncMock, executor.repository.insert_execution)
    if should_finalize:
        assert [item.trade_id for item in ledger] == ["fill-big", "fill-extra"]
        assert insert_exec.await_count == 2
        assert record_terminal.await_count == 1
        assert record_terminal.await_args is not None
        assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(1_999_999.0)
        assert order.client_order_id not in executor.pending_orders
    else:
        assert ledger == []
        insert_exec.assert_not_awaited()
        assert record_terminal.await_count == 0
        assert order.client_order_id in executor.pending_orders


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "terminal_mode",
    ["rest-cancel", "stream-cancel", "ws-prebooked-rest-cancel"],
)
async def test_kraken_futures_three_fill_binary64_drift_finalizes_both_terminal_paths(
    terminal_mode: str,
) -> None:
    """Finalize held cancels cleanly when exact fills drift in binary64 serial addition.

    Given: A size-17,000 KRAKEN_FUTURES order with proven cancelled total 16666.6303 and three
        exact venue fills (3333.3, 10000.0003, 3333.33) whose serial binary64 sum is
        16666.630299999997 (> 1e-12 below 16666.6303),
    When: Either REST cancel + native recon, stream cancel + native recon, or pre-booked WS fills
        followed by REST cancel runs,
    Then: The pre-booked cancel closes at once, since the fills cover it up to float roundoff.
        In every mode all three fills are booked exactly once, one terminal is recorded at cum_fill_size
        16666.6303, CANCELLED publishes once, and tracking clears.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=17_000.0
    )
    pending.order_public_id = f"ord-pub-drift-{terminal_mode}"
    pending.db_order_id = 7
    del futures_client._log_execution_to_db
    futures_client.repository = executor.repository
    futures_client._tracker = executor._tracker
    assert futures_client._trade_client is not None
    raw_fills = [
        {
            "fill_id": "fill-d1",
            "order_id": "ex-1",
            "price": "100.0",
            "size": "3333.3",
            "fee_paid": "1.0",
            "fee_currency": "USD",
            "fillTime": "2026-12-16T17:00:00Z",
        },
        {
            "fill_id": "fill-d2",
            "order_id": "ex-1",
            "price": "100.0",
            "size": "10000.0003",
            "fee_paid": "2.0",
            "fee_currency": "USD",
            "fillTime": "2026-12-16T17:00:01Z",
        },
        {
            "fill_id": "fill-d3",
            "order_id": "ex-1",
            "price": "100.0",
            "size": "3333.33",
            "fee_paid": "1.0",
            "fee_currency": "USD",
            "fillTime": "2026-12-16T17:00:02Z",
        },
    ]
    futures_client._trade_client.get_fills = MagicMock(return_value={"fills": raw_fills})
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 17_000.0,
                            "filled": 16666.6303,
                        },
                    }
                ],
            }
        }
    )
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal

    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        if terminal_mode == "ws-prebooked-rest-cancel":
            for idx, item in enumerate(raw_fills):
                await executor._process_execution(
                    ExecutionUpdate(
                        order_id="ex-1",
                        exec_type="trade",
                        symbol="BTC-USD-PERP",
                        side=OrderSideEnum.BUY,
                        order_type=ExchangeOrderTypeEnum.LIMIT,
                        order_status=ExchangeOrderStatusEnum.OPEN,
                        timestamp=datetime(2026, 12, 16, 17, 0, idx, tzinfo=UTC),
                        last_qty=float(item["size"]),
                        last_price=100.0,
                        exec_id=item["fill_id"],
                        cl_ord_id=order.client_order_id,
                        fee_usd_equiv=float(item["fee_paid"]),
                        last_qty_decimal=item["size"],
                        last_price_decimal="100.0",
                        fee_usd_equiv_decimal=item["fee_paid"],
                    )
                )
            assert pending.last_seen_cum_qty < 16666.6303 - 1e-12
            cancel = OrderCancelData(
                public_id="cancel-fut-drift-ws",
                timestamp=datetime.now(UTC),
                session_id="s1",
                sequence_id=29,
                exchange=ExchangeEnum.KRAKEN_FUTURES,
                instrument=order.instrument,
                client_order_id=order.client_order_id,
                exchange_order_id="ex-1",
            )
            await executor._process_cancel(cancel)
            assert record_terminal.await_count == 1
            assert order.client_order_id not in executor.pending_orders
            await executor._reconcile_with_exchange()
            cast(AsyncMock, executor._publish_cancel_event).assert_awaited_once_with(
                cancel,
                OrderEventEnum.CANCELLED,
                cumulative_filled_quantity=16666.6303,
                holder=ANY,
            )
        elif terminal_mode == "rest-cancel":
            cancel = OrderCancelData(
                public_id="cancel-fut-drift-rest",
                timestamp=datetime.now(UTC),
                session_id="s1",
                sequence_id=30,
                exchange=ExchangeEnum.KRAKEN_FUTURES,
                instrument=order.instrument,
                client_order_id=order.client_order_id,
                exchange_order_id="ex-1",
            )
            await executor._process_cancel(cancel)
            await executor._reconcile_with_exchange()
            cast(AsyncMock, executor._publish_cancel_event).assert_awaited_once_with(
                cancel,
                OrderEventEnum.CANCELLED,
                cumulative_filled_quantity=16666.6303,
                holder=ANY,
            )
        else:
            stream_cancel = ExecutionUpdate(
                order_id="ex-1",
                exec_type="canceled",
                symbol="BTC-USD-PERP",
                side=OrderSideEnum.BUY,
                order_type=ExchangeOrderTypeEnum.LIMIT,
                order_status=ExchangeOrderStatusEnum.CANCELED,
                cum_qty=16666.6303,
                timestamp=datetime(2026, 12, 16, 17, 0, 5, tzinfo=UTC),
            )
            await executor._process_execution(stream_cancel)
            await executor._reconcile_with_exchange()
            cast(AsyncMock, executor._publish_stream_terminal_event).assert_awaited_once()

    assert [item.trade_id for item in ledger] == ["fill-d1", "fill-d2", "fill-d3"]
    assert executor.repository is not None
    assert cast(AsyncMock, executor.repository.insert_execution).await_count == 3
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(16666.6303)
    assert order.client_order_id not in executor.pending_orders


@pytest.mark.asyncio
async def test_kraken_futures_proof_carry_holds_when_fill_publish_fails_or_shortfall_genuine() -> (
    None
):
    """Refuse proof carry on unpublished fills, stale holders, or genuine shortfalls.

    Given: A size-17,000 KRAKEN_FUTURES order with proven cancel total 16666.6303 whose
        recovered fill fails publication, plus an empty-unmatched genuine-shortfall check
        and a replaced-holder proof-commit check,
    When: Native _reconcile_with_exchange, _select_native_unmatched_fills, and
        _commit_native_recovered_fill_proof run,
    Then: The cancel remains held until the unpublished fill drains, an empty unmatched
        list with a genuine 0.0001 shortfall is rejected, and a detached holder never
        mutates cumulative counters.
    """
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=17_000.0
    )
    assert futures_client._trade_client is not None
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 17_000.0,
                            "filled": 16666.6303,
                        },
                    }
                ],
            }
        }
    )
    futures_client._trade_client.get_fills = MagicMock(
        return_value={
            "fills": [
                {
                    "fill_id": "fill-p1",
                    "order_id": "ex-1",
                    "price": "100.0",
                    "size": "16666.6303",
                    "fee_paid": "1.0",
                    "fee_currency": "USD",
                    "fillTime": "2026-12-16T17:00:00Z",
                }
            ]
        }
    )
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_execution = AsyncMock(return_value=False)

    cancel = OrderCancelData(
        public_id="cancel-fut-pub-fail",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=31,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        await executor._process_cancel(cancel)
        await executor._reconcile_with_exchange()

    assert ledger == []
    assert pending.last_seen_cum_qty == pytest.approx(0.0)
    assert "fill-p1" in pending.unpublished_fills
    assert record_terminal.await_count == 0
    assert order.client_order_id in executor.pending_orders

    probe_fill = KrakenFuturesOrderFill(
        fill_id="fill-p1",
        order_id="ex-1",
        size=16666.6303,
        size_decimal="16666.6303",
        price=100.0,
        price_decimal="100.0",
        fee_paid=1.0,
        fee_decimal="1.0",
        fee_currency="USD",
        liquidity_ind="t",
        timestamp=datetime(2026, 12, 16, 17, 0, tzinfo=UTC),
    )
    pending.unpublished_fills.clear()
    pending.published_exec_ids.add("fill-p1")
    pending.last_seen_cum_qty = 16666.6302
    assert (
        executor._select_native_unmatched_fills(
            ExchangeEnum.KRAKEN_FUTURES, "ex-1", pending, [probe_fill], 16666.6303
        )
        is None
    )
    pending.last_seen_cum_qty = 16666.630299999997
    executor.pending_orders.pop(order.client_order_id)
    await executor._commit_native_recovered_fill_proof(pending, "ex-1", [probe_fill], 16666.6303)
    assert pending.last_seen_cum_qty == pytest.approx(16666.630299999997, rel=0, abs=1e-15)


@pytest.mark.asyncio
@pytest.mark.parametrize("terminal_path", ["rest-cancel", "stream-cancel"])
@pytest.mark.parametrize("case", ["shortfall", "exact-control"])
async def test_kraken_spot_shib_eur_small_unbooked_gap_holds_while_exact_control_finalizes(
    terminal_path: str,
    case: str,
) -> None:
    """Keep ordinary Spot cancel guards strict at 1e-12 for large-quantity SHIB-EUR fills.

    Given: A Kraken Spot SHIB-EUR order of 20,000,000 units with 10,000,000.0 booked in
        the execution ledger and a venue cancel reporting either 10,000,000.00000001
        (real 1e-8 shortfall) or exact 10,000,000.0 through the native Spot converter
        or stream cancel frame,
    When: Either REST cancel finalization or stream cancel handling runs,
    Then: The 1e-8 shortfall keeps tracking and withholds terminal write/publish on both
        paths while the exact-matching control finalizes and clears tracking.
    """
    executor, order, pending, _, _ = _setup_durable_witness_executor()
    order.instrument = "SHIB-EUR"
    order.quantity = 20_000_000.0
    booked_exec = ExecutionUpdate(
        order_id="ex-1",
        exec_type="trade",
        symbol="SHIB-EUR",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.OPEN,
        timestamp=datetime(2026, 12, 16, 17, 0, tzinfo=UTC),
        last_qty=10_000_000.0,
        last_price=0.00001,
        cum_qty=10_000_000.0,
        exec_id="spot-shib-1",
        cl_ord_id=order.client_order_id,
    )
    await executor._process_execution(booked_exec)
    assert pending.last_seen_cum_qty == pytest.approx(10_000_000.0, rel=0, abs=1e-15)

    vol_exec = "10000000.00000001" if case == "shortfall" else "10000000"
    record_terminal = AsyncMock(return_value="SHIB-EUR")
    executor._record_or_hold_order_terminal = record_terminal
    executor._publish_cancel_event = AsyncMock()
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)

    if terminal_path == "rest-cancel":
        snapshot = _native_kraken_converter()._convert_kraken_user_order(
            "ex-1",
            {
                "status": "canceled",
                "vol": "20000000",
                "vol_exec": vol_exec,
                "price": "0.00001",
                "opentm": 1797440400.0,
                "descr": {
                    "pair": "SHIBEUR",
                    "type": "buy",
                    "ordertype": "limit",
                    "price": "0.00001",
                },
            },
            "SHIB-EUR",
        )
        cancel = OrderCancelData(
            public_id=f"cancel-spot-shib-{case}",
            timestamp=datetime.now(UTC),
            session_id="s1",
            sequence_id=32,
            exchange=ExchangeEnum.KRAKEN,
            instrument="SHIB-EUR",
            client_order_id=order.client_order_id,
            exchange_order_id="ex-1",
        )
        await executor._handle_cancel_result(cancel, snapshot, ExchangeEnum.KRAKEN)
    else:
        stream_cancel = ExecutionUpdate(
            order_id="ex-1",
            exec_type="canceled",
            symbol="SHIB-EUR",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.CANCELED,
            cum_qty=float(vol_exec),
            timestamp=datetime(2026, 12, 16, 17, 0, 5, tzinfo=UTC),
        )
        await executor._process_execution(stream_cancel)

    if case == "shortfall":
        assert record_terminal.await_count == 0
        executor._publish_cancel_event.assert_not_awaited()
        executor._publish_stream_terminal_event.assert_not_awaited()
        assert order.client_order_id in executor.pending_orders
        assert pending.last_seen_cum_qty == pytest.approx(10_000_000.0, rel=0, abs=1e-15)
    else:
        assert record_terminal.await_count == 1
        assert record_terminal.await_args is not None
        assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(10_000_000.0)
        assert order.client_order_id not in executor.pending_orders


def _build_futures_49_fill_payloads(
    client_order_id: str,
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    """Build 49 matching REST and WS Kraken Futures fill rows summing to 514.4."""
    sizes = ["512", *(["0.05"] * 48)]
    rest_rows: list[dict[str, object]] = []
    ws_rows: list[dict[str, object]] = []
    base_ms = 1797440400000
    for idx, size_str in enumerate(sizes):
        fill_id = f"fill-49-{idx:02d}"
        rest_rows.append(
            {
                "fill_id": fill_id,
                "order_id": "ex-1",
                "price": "100.0",
                "size": size_str,
                "fee_paid": "0.01",
                "fee_currency": "USD",
                "fillTime": f"2026-12-16T17:00:{idx:02d}Z",
            }
        )
        ws_rows.append(
            {
                "fill_id": fill_id,
                "order_id": "ex-1",
                "cli_ord_id": client_order_id,
                "instrument": "PF_XBTUSD",
                "buy": True,
                "order_type": "lmt",
                "qty": float(size_str),
                "price": 100.0,
                "fee_paid": 0.01,
                "fee_currency": "USD",
                "time": base_ms + idx * 1000,
            }
        )
    return rest_rows, ws_rows


def _setup_futures_49_fill_executor(
    scenario: str,
) -> tuple[
    ExchangeExecutorService[KrakenFuturesExchangeClient],
    OrderRequestData,
    PendingOrderState,
    list[ExecutionData],
    list[dict[str, object]],
    AsyncMock,
    OrderCancelData,
]:
    """Configure a size-520 Kraken Futures executor with 49 fills summing to 514.4."""
    executor, futures_client, order, pending, ledger = _setup_native_futures_reconcile_executor(
        quantity=520.0
    )
    pending.order_public_id = f"ord-pub-49-{scenario}"
    pending.db_order_id = 9
    del futures_client._log_execution_to_db
    futures_client.repository = executor.repository
    futures_client._tracker = executor._tracker
    assert futures_client._trade_client is not None
    rest_rows, ws_rows = _build_futures_49_fill_payloads(order.client_order_id)
    futures_client._trade_client.get_fills = MagicMock(return_value={"fills": rest_rows})
    futures_client._trade_client.cancel_order = MagicMock(
        return_value={
            "cancelStatus": {
                "status": "cancelled",
                "orderEvents": [
                    {
                        "type": "CANCEL",
                        "order": {
                            "orderId": "ex-1",
                            "symbol": "PF_XBTUSD",
                            "side": "buy",
                            "type": "limit",
                            "quantity": 520.0,
                            "filled": 514.4,
                        },
                    }
                ],
            }
        }
    )
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal
    cancel = OrderCancelData(
        public_id=f"cancel-fut-49-{scenario}",
        timestamp=datetime.now(UTC),
        session_id="s1",
        sequence_id=33,
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument=order.instrument,
        client_order_id=order.client_order_id,
        exchange_order_id="ex-1",
    )
    return executor, order, pending, ledger, ws_rows, record_terminal, cancel


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario",
    ["ws-prebooked-rest-cancel", "ws-prebooked-stream-cancel", "rest-publish-fail-then-drain"],
)
async def test_kraken_futures_49_fill_empty_unmatched_page_carries_proof_without_rebooking(
    scenario: str,
) -> None:
    """Apply validated empty-unmatched Futures page proof without rebooking any fill.

    Given: A size-520 KRAKEN_FUTURES order with proven cancelled total 514.4 and 49 exact
        fills (512 + 48 x 0.05) whose serial binary64 sum is 514.3999999999978 (> 1e-12
        and > 16 ulp below 514.4), either all 49 parsed through parse_kraken_futures_fill
        or REST-replayed with the 49th publish failing on cycle 1 and draining on cycle 2,
    When: Native reconciliation validates the complete fills page with zero unmatched IDs,
    Then: Proof carry updates the live holder under fill_lock with zero rebooked fills,
        records one terminal at cum_fill_size 514.4, publishes once, and clears tracking.
    """
    executor, order, pending, ledger, ws_rows, record_terminal, cancel = (
        _setup_futures_49_fill_executor(scenario)
    )

    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        if scenario.startswith("ws-prebooked"):
            for raw_ws in ws_rows:
                parsed = parse_kraken_futures_fill(raw_ws, lambda _sym: "BTC-USD-PERP")
                await executor._process_execution(parsed)
            assert pending.last_seen_cum_qty < 514.4 - 1e-12
            if scenario == "ws-prebooked-rest-cancel":
                await executor._process_cancel(cancel)
            else:
                await executor._process_execution(
                    ExecutionUpdate(
                        order_id="ex-1",
                        exec_type="canceled",
                        symbol="BTC-USD-PERP",
                        side=OrderSideEnum.BUY,
                        order_type=ExchangeOrderTypeEnum.LIMIT,
                        order_status=ExchangeOrderStatusEnum.CANCELED,
                        cum_qty=514.4,
                        timestamp=datetime(2026, 12, 16, 17, 1, tzinfo=UTC),
                    )
                )
            assert record_terminal.await_count == 0
            assert order.client_order_id in executor.pending_orders
            await executor._reconcile_with_exchange()
        else:
            fail_49th = True

            async def _fail_49th_publish(_topic: str, execution: ExecutionData) -> bool:
                if fail_49th and execution.trade_id == "fill-49-48":
                    return False
                ledger.append(execution)
                return True

            executor._publish_execution = AsyncMock(side_effect=_fail_49th_publish)
            await executor._process_cancel(cancel)
            await executor._reconcile_with_exchange()
            assert record_terminal.await_count == 0
            assert "fill-49-48" in pending.unpublished_fills
            assert order.client_order_id in executor.pending_orders
            fail_49th = False
            await executor._reconcile_with_exchange()

    assert len(ledger) == 49
    assert executor.repository is not None
    assert cast(AsyncMock, executor.repository.insert_execution).await_count == 49
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    assert record_terminal.await_args.args[1]["cum_fill_size"] == pytest.approx(514.4)
    assert order.client_order_id not in executor.pending_orders
    if scenario == "ws-prebooked-stream-cancel":
        cast(AsyncMock, executor._publish_stream_terminal_event).assert_awaited_once()
    else:
        cast(AsyncMock, executor._publish_cancel_event).assert_awaited_once_with(
            cancel,
            OrderEventEnum.CANCELLED,
            cumulative_filled_quantity=pytest.approx(514.4),
            holder=ANY,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("held_cum", "stream_cum", "expected_cum"),
    [
        pytest.param(0.6, 0.4, 0.6, id="held-exceeds-stream"),
        pytest.param(0.4, 0.6, 0.6, id="stream-exceeds-held"),
        pytest.param(None, 0.125, 0.125, id="no-holder-stream-cum"),
        pytest.param(None, None, None, id="no-holder-none-control"),
    ],
)
async def test_stream_cancellation_records_highest_proven_cum_fill(
    held_cum: float | None,
    stream_cum: float | None,
    expected_cum: float | None,
) -> None:
    """Persist the highest venue-proven cumulative fill across held REST and stream cancels.

    Given: A KRAKEN_FUTURES cancellation arriving either while a held REST cancel retains
        cancel_proven_filled (with all fills already booked) or after tracking was removed,
    When: _handle_cancellation processes the canceled execution update,
    Then: The durable order_terminal records max(stream_cum, held_cum) when both exist,
        stream_cum when no holder remains, and leaves cum_fill_size as None when neither
        proves a total.
    """
    executor, _, order, pending, _ = _setup_native_futures_reconcile_executor(quantity=1.0)
    record_terminal = AsyncMock(return_value="BTC-USD-PERP")
    executor._record_or_hold_order_terminal = record_terminal
    executor._project_terminal_order_row = AsyncMock(return_value=True)
    executor._publish_stream_terminal_event = AsyncMock(return_value=True)

    if held_cum is None:
        executor.pending_orders.clear()
    else:
        pending.cancel_proven_filled = held_cum
        pending.cancel_reported_filled = held_cum
        pending.last_seen_cum_qty = max(held_cum, stream_cum or 0.0)

    execution = ExecutionUpdate(
        order_id="ex-1",
        exec_type="canceled",
        symbol="BTC-USD-PERP",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.CANCELED,
        cum_qty=stream_cum,
        timestamp=datetime(2026, 12, 16, 19, 45, tzinfo=UTC),
    )

    handled = await executor._handle_cancellation(
        execution,
        "ex-1",
        order.client_order_id,
        ExchangeEnum.KRAKEN_FUTURES,
    )

    assert handled is True
    assert record_terminal.await_count == 1
    assert record_terminal.await_args is not None
    payload = record_terminal.await_args.args[1]
    if expected_cum is None:
        assert payload["cum_fill_size"] is None
    else:
        assert payload["cum_fill_size"] == pytest.approx(expected_cum)
