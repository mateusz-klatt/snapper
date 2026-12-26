"""Tests for missing-orders-row recovery and checkpoint fill gating (#907)."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import patch

import pytest

from snapper.core.types import ExchangeEnum
from snapper.core.types import FillStatusEnum
from snapper.data.missing_order_rows import CheckpointFillWatermark
from snapper.data.missing_order_rows import MissingOrderCommand
from snapper.data.repository import OrderIdentityScope
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.messaging.executors import base as base_module
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.executors.base import _execution_update_from_venue_event
from snapper.messaging.executors.base import _order_row_status_from_snapshot
from snapper.messaging.executors.base import _synthetic_order_snapshot
from snapper.messaging.schemas.data import ExecutionData
from tests.messaging.executors.test_executor_base import make_order
from tests.messaging.executors.test_executor_reconciliation import _make_cmd_row
from tests.messaging.executors.test_executor_reconciliation import _make_order_snapshot
from tests.messaging.executors.test_executor_reconciliation import _make_sweep_executor

_NOW = datetime(2026, 12, 25, 9, 0, 0, tzinfo=UTC)


def _fill_event(
    *,
    event_id: int = 10,
    exec_id: str | None = "exec-1",
    **overrides: Any,
) -> dict[str, Any]:
    """Build a fill_observed VenueEventRow-shaped dict."""
    row: dict[str, Any] = {
        "id": event_id,
        "public_id": f"ev-{event_id}",
        "timestamp": _NOW,
        "session_id": "s1",
        "sequence_id": event_id,
        "event_type": "fill_observed",
        "shard_key": "kraken.BTC-USD.live",
        "command_public_id": "cmd-1",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "exchange_order_id": "ex-1",
        "client_order_id": "cid-1",
        "venue_client_id": "cid-1",
        "side": "buy",
        "status": "partial",
        "fill_price": 100.0,
        "fill_size": 0.25,
        "cum_fill_size": 0.25,
        "fee": 0.1,
        "fee_asset": "USD",
        "exec_id": exec_id,
        "trade_id": exec_id,
        "error": None,
        "venue_timestamp": _NOW,
        "received_at": _NOW,
    }
    row.update(overrides)
    return row


def _execution_update(
    *,
    exec_id: str | None = "exec-2",
    last_qty: float = 0.75,
    cum_qty: float = 1.0,
    price: float = 101.0,
) -> ExecutionUpdate:
    """Build a trade ExecutionUpdate for persistence tests."""
    return ExecutionUpdate(
        order_id="ex-1",
        exec_type="trade",
        symbol="BTC-USD",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.CLOSED,
        timestamp=_NOW,
        cum_qty=cum_qty,
        exec_id=exec_id,
        last_qty=last_qty,
        last_price=price,
        average_price=100.75,
        fee_usd_equiv=0.2,
    )


def _fill_data(
    *,
    trade_id: str | None = "exec-2",
    last_size: float = 0.75,
    size: float = 1.0,
    status: FillStatusEnum = FillStatusEnum.FILLED,
) -> ExecutionData:
    """Build an ExecutionData frame matching _execution_update."""
    return ExecutionData(
        sequence_id=1,
        public_id="exec-pub-2",
        timestamp=_NOW,
        session_id="s1",
        trade_id=trade_id,
        exchange_order_id="ex-1",
        client_order_id="cid-1",
        instrument="BTC-USD",
        exchange=ExchangeEnum.KRAKEN,
        side="buy",
        size=size,
        price=100.75,
        last_size=last_size,
        last_price=101.0,
        fee=0.2,
        fee_asset="USD",
        status=status,
        executed_at=_NOW,
        wallet_public_id="wallet-1",
    )


def _scope() -> OrderIdentityScope:
    """Build an OrderIdentityScope for LIVE recovery watermark tests."""
    return OrderIdentityScope(
        exchange="kraken",
        instrument="BTC-USD",
        mode="live",
        wallet_public_id="wallet-1",
        exchange_order_id="ex-1",
        instrument_public_id="inst-1",
        order_public_id="ord-pub-1",
    )


def test_synthetic_order_snapshot_handles_missing_id_and_invalid_enums() -> None:
    """Synthetic snapshot requires a venue ID and valid side and order type.

    Given: Pending orders without a venue ID, with invalid enums, and with valid fields.
    When: A synthetic fallback snapshot is built for each.
    Then: Invalid states return None and valid state yields an OPEN snapshot with clamped fill.
    """
    no_id = PendingOrderState(request=make_order(client_order_id="cid-1"))
    assert _synthetic_order_snapshot(no_id) is None

    bad_side = PendingOrderState(
        request=make_order(client_order_id="cid-1").model_copy(update={"side": "invalid"}),
        exchange_order_id="ex-1",
    )
    assert _synthetic_order_snapshot(bad_side) is None

    valid = PendingOrderState(
        request=make_order(client_order_id="cid-1", quantity=1.0),
        exchange_order_id="ex-1",
        last_seen_cum_qty=0.4,
    )
    snap = _synthetic_order_snapshot(valid)
    assert snap is not None
    assert snap.id == "ex-1"
    assert snap.status == ExchangeOrderStatusEnum.OPEN
    assert snap.filled == pytest.approx(0.4)
    assert snap.remaining == pytest.approx(0.6)


def test_execution_update_from_venue_event_validates_fields() -> None:
    """ExecutionUpdate conversion rejects invalid sizes, prices, and enums.

    Given: Fill events with non-positive size, NaN price, bad side, and valid fields.
    When: Converted into ExecutionUpdate instances for backfill.
    Then: Invalid events return None and valid events preserve venue fields and fallback time.
    """
    order = make_order(client_order_id="cid-1")
    assert _execution_update_from_venue_event(_fill_event(fill_size=0.0), order, "ex-1") is None
    assert (
        _execution_update_from_venue_event(_fill_event(fill_price=float("nan")), order, "ex-1")
        is None
    )
    assert _execution_update_from_venue_event(_fill_event(side="hold"), order, "ex-1") is None

    update = _execution_update_from_venue_event(
        _fill_event(venue_timestamp=None, side=None), order, "ex-1"
    )
    assert update is not None
    assert update.order_id == "ex-1"
    assert update.exec_id == "exec-1"
    assert update.last_qty == pytest.approx(0.25)
    assert update.last_price == pytest.approx(100.0)
    assert update.timestamp == _NOW


@pytest.mark.parametrize(
    ("status", "filled", "expected"),
    [
        (ExchangeOrderStatusEnum.CANCELED, 0.0, ExchangeOrderStatusEnum.CANCELED),
        (ExchangeOrderStatusEnum.EXPIRED, 0.0, ExchangeOrderStatusEnum.EXPIRED),
        (ExchangeOrderStatusEnum.CLOSED, 1.0, ExchangeOrderStatusEnum.CLOSED),
        (ExchangeOrderStatusEnum.OPEN, 0.2, ExchangeOrderStatusEnum.OPEN),
    ],
)
def test_order_row_status_from_snapshot_maps_venue_states(
    status: ExchangeOrderStatusEnum,
    filled: float,
    expected: ExchangeOrderStatusEnum,
) -> None:
    """Snapshot status mapping preserves cancel/expire and terminal closes.

    Given: Venue order snapshots across canceled, expired, closed, and open statuses.
    When: Mapped to the persisted orders-row status.
    Then: Each status maps to the matching ExchangeOrderStatusEnum value.
    """
    snap = _make_order_snapshot(status=status, filled=filled)
    assert _order_row_status_from_snapshot(snap) == expected


@pytest.mark.asyncio
async def test_persist_correlated_fill_repairs_row_and_backfills_prior_fills() -> None:
    """Fill persistence repairs a missing order row and backfills earlier fills first.

    Given: A pending order missing DB IDs, an earlier durable fill_observed event,
        and the current fill arriving for persistence.
    When: _persist_correlated_fill runs.
    Then: The order row is repaired, only the earlier fill is backfilled (current exec_id
        excluded), the current fill is logged, and the order row is updated to CLOSED.
    """
    ex = _make_sweep_executor()
    order = make_order(client_order_id="cid-1", instrument="BTC-USD", quantity=1.0)
    pending = PendingOrderState(request=order, exchange_order_id="ex-1")
    ex.pending_orders["cid-1"] = pending
    ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(
        return_value=[
            _fill_event(event_id=1, exec_id="exec-1", fill_size=0.25, fill_price=100.0),
            _fill_event(event_id=2, exec_id="exec-2", fill_size=0.75, fill_price=101.0),
            _fill_event(event_id=3, exec_id="exec-bad", fill_size=0.0, fill_price=100.0),
            _fill_event(event_id=4, exec_id=None, fill_size=0.1, fill_price=100.0),
        ]
    )
    ex.repository.get_executions_for_order = AsyncMock(return_value=[{"exec_id": "exec-existing"}])
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=8)

    async def repair(_req: Any, _snap: ExchangeOrderSnapshot, target: PendingOrderState) -> bool:
        """Assign durable IDs to the repaired pending order."""
        target.db_order_id = 7
        target.order_public_id = "ord-pub-1"
        return True

    ex._repair_adopted_order_row = AsyncMock(side_effect=repair)
    terminal = await ex._persist_correlated_fill(
        _execution_update(), _fill_data(), "cid-1", "wallet-1"
    )
    assert terminal is True
    assert pending.db_order_id == 8
    logged_exec_ids = [
        call.kwargs["execution"].exec_id
        for call in ex.exchange_client._log_execution_to_db.await_args_list
    ]
    assert logged_exec_ids == ["exec-1", None, "exec-2"]
    ex.exchange_client._log_order_update_to_db.assert_awaited_once()


@pytest.mark.asyncio
async def test_persist_correlated_fill_keeps_tracking_when_repair_fails() -> None:
    """Failed order-row repair returns False so tracking remains active for retry.

    Given: A pending order without DB IDs whose repair attempt fails.
    When: _persist_correlated_fill runs for a terminal fill.
    Then: No execution row is written and False is returned so the caller keeps tracking.
    """
    ex = _make_sweep_executor()
    pending = PendingOrderState(
        request=make_order(client_order_id="cid-1", instrument="BTC-USD"),
        exchange_order_id="ex-1",
    )
    ex.pending_orders["cid-1"] = pending
    ex._repair_adopted_order_row = AsyncMock(return_value=False)

    result = await ex._persist_correlated_fill(
        _execution_update(), _fill_data(), "cid-1", "wallet-1"
    )
    assert result is False
    ex.exchange_client._log_execution_to_db.assert_not_awaited()
    ex.exchange_client._log_order_update_to_db.assert_not_awaited()


@pytest.mark.asyncio
async def test_reconcile_tracked_orders_repairs_missing_row_and_backfills() -> None:
    """Tracked reconciliation repairs missing DB IDs and backfills durable fills.

    Given: An open tracked order missing db_order_id and present on the venue snapshot.
    When: _reconcile_tracked_orders runs.
    Then: The order row is repaired with the venue snapshot and durable fills are backfilled.
    """
    ex = _make_sweep_executor()
    pending = PendingOrderState(
        request=make_order(client_order_id="cid-1", instrument="BTC-USD"),
        exchange_order_id="ex-1",
    )
    ex.pending_orders["cid-1"] = pending
    ex._ensure_order_row = AsyncMock(return_value=True)
    ex._backfill_missing_executions = AsyncMock(return_value=True)
    snap = _make_order_snapshot(order_id="ex-1", filled=0.0, status=ExchangeOrderStatusEnum.OPEN)

    await ex._reconcile_tracked_orders("kraken", {"ex-1": snap})
    ex._ensure_order_row.assert_awaited_once_with(pending, "kraken", snapshot=snap)
    ex._backfill_missing_executions.assert_awaited_once_with(pending, "kraken")

    ex._ensure_order_row = AsyncMock(return_value=False)
    ex._backfill_missing_executions.reset_mock()
    await ex._reconcile_tracked_orders("kraken", {"ex-1": snap})
    ex._backfill_missing_executions.assert_not_awaited()


@pytest.mark.asyncio
async def test_recover_orders_missing_db_row_recovers_and_skips_tracked_or_adopted() -> None:
    """Reconciliation recovers missing-row commands using venue lookup and skips active ones.

    Given: Three missing-row commands (tracked, adopted, and detached needing recovery),
        plus a venue where get_order returns None and client-ID lookup succeeds.
    When: _recover_orders_missing_db_row runs.
    Then: Tracked and adopted commands are skipped; the detached command gets its orders
        row recreated, durable fills backfilled, and status/fill updated to CLOSED.
    """
    ex = _make_sweep_executor()
    ex.pending_orders["cid-tracked"] = PendingOrderState(
        request=make_order(client_order_id="cid-tracked"), exchange_order_id="ex-t"
    )
    entries = [
        MissingOrderCommand(command=_make_cmd_row("cid-tracked"), exchange_order_id="ex-t"),
        MissingOrderCommand(command=_make_cmd_row("cid-adopted"), exchange_order_id="ex-a"),
        MissingOrderCommand(command=_make_cmd_row("cid-recover"), exchange_order_id="ex-r"),
    ]
    snap = _make_order_snapshot(
        order_id="ex-r",
        client_order_id="cid-recover",
        filled=1.0,
        status=ExchangeOrderStatusEnum.CLOSED,
    )
    ex.exchange_client.get_order = AsyncMock(return_value=None)
    ex.exchange_client.find_order_by_client_id = AsyncMock(return_value=snap)
    ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(
        return_value=[_fill_event(exec_id="exec-r1", fill_size=1.0, cum_fill_size=1.0)]
    )
    ex.repository.get_executions_for_order = AsyncMock(
        side_effect=[
            [],
            [{"exec_id": "exec-zero", "size": 0.0}, {"exec_id": "exec-r1", "size": 1.0}],
        ]
    )
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=12)

    async def repair(_req: Any, _snap: ExchangeOrderSnapshot, target: PendingOrderState) -> bool:
        """Assign durable IDs to the recovered pending order."""
        target.db_order_id = 11
        target.order_public_id = "ord-rec-1"
        return True

    ex._repair_adopted_order_row = AsyncMock(side_effect=repair)
    with patch.object(
        base_module, "get_commands_missing_order_row", new=AsyncMock(return_value=entries)
    ):
        await ex._recover_orders_missing_db_row("kraken", {"cid-adopted"})

    ex.exchange_client.get_order.assert_awaited_once_with("ex-r", "BTC-USD")
    ex.exchange_client.find_order_by_client_id.assert_awaited_once_with("cid-recover", "BTC-USD")
    ex.exchange_client._log_execution_to_db.assert_awaited_once()
    ex.exchange_client._log_order_update_to_db.assert_awaited_once_with(
        db_order_id=11,
        status=ExchangeOrderStatusEnum.CLOSED,
        filled_size=1.0,
        average_price=snap.average_price,
    )


@pytest.mark.asyncio
async def test_recover_orders_missing_db_row_handles_errors_and_missing_prerequisites() -> None:
    """Missing-row recovery degrades cleanly on missing clients, query errors, and misses.

    Given: Executors without a client, with a failing query, or with failed lookups
        and unreconstructible commands.
    When: _recover_orders_missing_db_row and _recover_one_missing_order_row run.
    Then: No exception escapes and no order row is written.
    """
    ex = _make_sweep_executor()
    ex.exchange_client = None
    await ex._recover_orders_missing_db_row("kraken", set())

    ex = _make_sweep_executor()
    with patch.object(
        base_module,
        "get_commands_missing_order_row",
        new=AsyncMock(side_effect=RuntimeError("db down")),
    ):
        await ex._recover_orders_missing_db_row("kraken", set())

    entry = MissingOrderCommand(command=_make_cmd_row("cid-1"), exchange_order_id="ex-1")
    with patch.object(ex, "_reconstruct_dispatched_order", return_value=None):
        await ex._recover_one_missing_order_row(entry, "kraken")

    ex = _make_sweep_executor()
    ex.exchange_client.get_order = AsyncMock(side_effect=RuntimeError("timeout"))
    ex.exchange_client.find_order_by_client_id = AsyncMock(side_effect=RuntimeError("boom"))
    assert await ex._fetch_missing_order_snapshot(entry, "cid-1", "kraken") is None
    await ex._recover_one_missing_order_row(entry, "kraken")

    snap = _make_order_snapshot(order_id="ex-1")
    ex.exchange_client.get_order = AsyncMock(return_value=snap)
    ex._ensure_order_row = AsyncMock(return_value=False)
    await ex._recover_one_missing_order_row(entry, "kraken")
    ex.exchange_client._log_order_update_to_db.assert_not_awaited()

    async def broken_repair(
        _req: Any, _snap: ExchangeOrderSnapshot, target: PendingOrderState
    ) -> bool:
        """Return True while leaving db_order_id unset."""
        target.order_public_id = "ord-pub-1"
        return True

    ex = _make_sweep_executor()
    ex.exchange_client.get_order = AsyncMock(return_value=snap)
    ex._repair_adopted_order_row = AsyncMock(side_effect=broken_repair)
    await ex._recover_one_missing_order_row(entry, "kraken")
    ex.exchange_client._log_order_update_to_db.assert_not_awaited()

    ex = _make_sweep_executor()
    filled_snap = _make_order_snapshot(
        order_id="ex-1", filled=0.5, status=ExchangeOrderStatusEnum.CLOSED
    )
    ex.exchange_client.get_order = AsyncMock(return_value=filled_snap)

    async def repair_ok(_req: Any, _snap: ExchangeOrderSnapshot, target: PendingOrderState) -> bool:
        """Assign durable IDs while execution backfill fails."""
        target.db_order_id = 9
        target.order_public_id = "ord-pub-9"
        return True

    ex._repair_adopted_order_row = AsyncMock(side_effect=repair_ok)
    ex._backfill_missing_executions = AsyncMock(return_value=False)
    await ex._recover_one_missing_order_row(entry, "kraken")
    ex.exchange_client._log_order_update_to_db.assert_not_awaited()


@pytest.mark.asyncio
async def test_ensure_and_backfill_edge_guards() -> None:
    """Ensure and backfill helpers return expected booleans across guard branches.

    Given: Pending orders already backed by DB IDs, lacking a client, lacking a venue ID,
        or hitting a backfill query failure.
    When: _ensure_order_row and _backfill_missing_executions run.
    Then: Guarded branches exit cleanly without raising or writing bogus rows.
    """
    ex = _make_sweep_executor()
    backed = PendingOrderState(
        request=make_order(client_order_id="cid-1"),
        db_order_id=1,
        order_public_id="ord-1",
    )
    assert await ex._ensure_order_row(backed, "kraken") is True

    no_id = PendingOrderState(request=make_order(client_order_id="cid-1"))
    assert await ex._ensure_order_row(no_id, "kraken") is False

    ex_no_client = _make_sweep_executor()
    ex_no_client.exchange_client = None
    assert await ex_no_client._ensure_order_row(no_id, "kraken") is False
    assert await ex_no_client._backfill_missing_executions(backed, "kraken") is True

    ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(
        side_effect=RuntimeError("read failed")
    )
    assert await ex._backfill_missing_executions(backed, "kraken") is False

    ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(
        return_value=[
            _fill_event(event_id=1, exec_id="dup-1"),
            _fill_event(event_id=2, exec_id="dup-1"),
        ]
    )
    ex.repository.get_executions_for_order = AsyncMock(return_value=[])
    assert await ex._backfill_missing_executions(backed, "kraken") is True
    assert ex.exchange_client._log_execution_to_db.await_count == 1


@pytest.mark.asyncio
async def test_persist_correlated_fill_with_idless_exec_skips_idless_backfill() -> None:
    """An id-less fill skips id-less backfill rows so the current fill is logged once.

    Given: A pending order missing DB IDs, one durable id-bearing earlier fill,
        and one id-less fill_observed row matching the current id-less fill.
    When: _persist_correlated_fill runs with execution.exec_id=None.
    Then: Backfill inserts only the earlier id-bearing fill and the current
        id-less fill is logged exactly once.
    """
    ex = _make_sweep_executor()
    pending = PendingOrderState(
        request=make_order(client_order_id="cid-1", instrument="BTC-USD", quantity=1.0),
        exchange_order_id="ex-1",
    )
    ex.pending_orders["cid-1"] = pending
    ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(
        return_value=[
            _fill_event(event_id=1, exec_id="exec-prior", fill_size=0.25, fill_price=100.0),
            _fill_event(event_id=2, exec_id=None, fill_size=0.75, fill_price=101.0),
        ]
    )
    ex.repository.get_executions_for_order = AsyncMock(return_value=[])
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=8)

    async def repair(_req: Any, _snap: ExchangeOrderSnapshot, target: PendingOrderState) -> bool:
        """Assign durable IDs to the repaired pending order."""
        target.db_order_id = 7
        target.order_public_id = "ord-pub-1"
        return True

    ex._repair_adopted_order_row = AsyncMock(side_effect=repair)
    terminal = await ex._persist_correlated_fill(
        _execution_update(exec_id=None), _fill_data(trade_id=None), "cid-1", "wallet-1"
    )
    assert terminal is True
    logged_exec_ids = [
        call.kwargs["execution"].exec_id
        for call in ex.exchange_client._log_execution_to_db.await_args_list
    ]
    assert logged_exec_ids == ["exec-prior", None]


@pytest.mark.asyncio
async def test_read_recovery_watermarks_consults_booked_fills_for_unpersisted_live_fills() -> None:
    """LIVE recovery counts only unpersisted fills matched by exact order_booked_fills keys.

    Given: A LIVE order with one booked fill and one unbooked earlier fill both
        absent from executions.
    When: _read_recovery_watermarks runs (and once when loading booked keys fails).
    Then: Only the exact booked fill is counted in published_exec_ids and
        published_fees; the unbooked fill stays replayable; load failures leave
        both uncounted.
    """
    ex = _make_sweep_executor()
    ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(
        return_value=[
            _fill_event(
                event_id=5,
                exec_id="exec-booked",
                fill_size=0.4,
                cum_fill_size=0.4,
                fee=0.5,
                fee_asset="USD",
            ),
            _fill_event(
                event_id=4,
                exec_id="exec-unbooked",
                fill_size=0.2,
                cum_fill_size=0.6,
                fee=0.1,
                fee_asset="USD",
            ),
        ]
    )
    ex.repository.get_executions_for_order = AsyncMock(return_value=[])
    watermark = CheckpointFillWatermark(booked_exec_keys=frozenset({"exec-booked"}))

    with patch.object(
        base_module,
        "get_checkpoint_fill_watermark",
        new=AsyncMock(return_value=watermark),
    ):
        seeds = await ex._read_recovery_watermarks("cid-1", "ord-pub-1", _scope())

    assert seeds is not None
    assert seeds.published_exec_ids == frozenset({"exec-booked"})
    assert seeds.published_fees == {"USD": pytest.approx(0.5)}
    assert seeds.last_seen_cum_qty == pytest.approx(0.4)

    with patch.object(
        base_module,
        "get_checkpoint_fill_watermark",
        new=AsyncMock(side_effect=RuntimeError("checkpoint boom")),
    ):
        fallback_seeds = await ex._read_recovery_watermarks("cid-1", "ord-pub-1", _scope())

    assert fallback_seeds is not None
    assert fallback_seeds.published_exec_ids == frozenset()
    assert fallback_seeds.last_seen_cum_qty == 0.0


@pytest.mark.asyncio
async def test_fetch_missing_order_snapshot_falls_back_to_client_id_without_venue_id() -> None:
    """Missing-row snapshot lookup skips get_order when exchange_order_id is absent.

    Given: A missing-row command whose exchange_order_id is None and a venue client
        that resolves the order by client_order_id.
    When: _fetch_missing_order_snapshot runs.
    Then: get_order is not called and find_order_by_client_id returns the snapshot.
    """
    ex = _make_sweep_executor()
    snap = _make_order_snapshot(order_id="ex-from-cid", client_order_id="cid-no-ex")
    ex.exchange_client.get_order = AsyncMock()
    ex.exchange_client.find_order_by_client_id = AsyncMock(return_value=snap)
    entry = MissingOrderCommand(command=_make_cmd_row("cid-no-ex"), exchange_order_id=None)

    found = await ex._fetch_missing_order_snapshot(entry, "cid-no-ex", "kraken")
    assert found is snap
    ex.exchange_client.get_order.assert_not_awaited()
    ex.exchange_client.find_order_by_client_id.assert_awaited_once_with("cid-no-ex", "BTC-USD")


@pytest.mark.asyncio
async def test_book_fill_under_lock_stops_when_drain_clears_pending_order() -> None:
    """Draining an unpublished fill exits early if that fill removes the pending order.

    Given: A tracked pending order with a queued unpublished fill whose booking removes
        the order from pending_orders.
    When: _book_fill_under_lock runs for a later fill on the same client_order_id.
    Then: Only the drained unpublished fill is booked and the method returns immediately.
    """
    ex = _make_sweep_executor()
    order = make_order(client_order_id="cid-1", instrument="BTC-USD", quantity=1.0)
    queued = _execution_update(exec_id="exec-prior", last_qty=0.5, cum_qty=0.5)
    later = _execution_update(exec_id="exec-2", last_qty=0.5, cum_qty=1.0)
    pending = PendingOrderState(
        request=order,
        exchange_order_id="ex-1",
        unpublished_fills={"exec-prior": queued},
    )
    ex.pending_orders["cid-1"] = pending

    async def clear_pending(*_args: Any, **_kwargs: Any) -> None:
        """Simulate a drained fill completing and untracking the pending order."""
        ex.pending_orders.pop("cid-1", None)

    ex._book_single_fill = AsyncMock(side_effect=clear_pending)
    await ex._book_fill_under_lock(later, "ex-1", "cid-1", order, "kraken")

    ex._book_single_fill.assert_awaited_once_with(queued, "ex-1", order, "kraken")


@pytest.mark.asyncio
async def test_recover_one_missing_order_row_refuses_unaddressable_snapshot() -> None:
    """Missing-row recovery refuses cross-symbol or invalid venue snapshots before writing.

    Given: A missing-row command for BTC-USD whose venue lookup returns an ETH-USD snapshot.
    When: _recover_one_missing_order_row runs.
    Then: _ensure_order_row and _log_order_update_to_db are not called.
    """
    ex = _make_sweep_executor()
    entry = MissingOrderCommand(command=_make_cmd_row("cid-bad"), exchange_order_id="ex-bad")
    wrong_symbol = replace(
        _make_order_snapshot(
            order_id="ex-bad",
            client_order_id="cid-bad",
            filled=1.0,
            status=ExchangeOrderStatusEnum.CLOSED,
        ),
        symbol="ETH-USD",
    )
    ex.exchange_client.get_order = AsyncMock(return_value=wrong_symbol)
    ex._ensure_order_row = AsyncMock()

    await ex._recover_one_missing_order_row(entry, "kraken")
    ex._ensure_order_row.assert_not_awaited()
    ex.exchange_client._log_order_update_to_db.assert_not_awaited()


@pytest.mark.asyncio
async def test_recover_one_missing_order_row_adopts_when_durable_executions_do_not_cover_fill() -> (
    None
):
    """Double-fault missing-row recovery adopts instead of marking CLOSED without fill rows.

    Given: A terminal CLOSED venue snapshot with filled=1.0 whose initial orders write failed
        and whose durable venue_events/executions do not yet cover snapshot.filled (or fail
        to read, or omit filled_reported), plus a live OPEN snapshot case.
    When: _recover_one_missing_order_row runs.
    Then: The recreated orders row is never directly updated to CLOSED; instead, watermark
        seeding and _adopt_found_order route the order through live tracking and fill-gap
        reconciliation (or retry on the next cycle if watermark seeding defers).
    """
    ex = _make_sweep_executor()
    entry = MissingOrderCommand(command=_make_cmd_row("cid-uncovered"), exchange_order_id="ex-u")
    closed_snap = _make_order_snapshot(
        order_id="ex-u",
        client_order_id="cid-uncovered",
        filled=1.0,
        status=ExchangeOrderStatusEnum.CLOSED,
    )
    ex.exchange_client.get_order = AsyncMock(return_value=closed_snap)
    ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(return_value=[])
    ex.repository.get_executions_for_order = AsyncMock(return_value=[])
    ex._adopt_found_order = AsyncMock(return_value=True)

    async def repair(_req: object, _snap: ExchangeOrderSnapshot, target: PendingOrderState) -> bool:
        """Assign durable IDs to the recreated open orders row."""
        target.db_order_id = 21
        target.order_public_id = "ord-pub-21"
        return True

    ex._repair_adopted_order_row = AsyncMock(side_effect=repair)
    ex._seed_adoption_watermarks = AsyncMock(return_value=False)

    await ex._recover_one_missing_order_row(entry, "kraken")
    assert "cid-uncovered" in ex._incomplete_missing_row_entries
    assert "cid-uncovered" not in ex.pending_orders
    ex._adopt_found_order.assert_not_awaited()
    ex.exchange_client._log_order_update_to_db.assert_not_awaited()

    ex._seed_adoption_watermarks = AsyncMock(return_value=True)
    with patch.object(
        base_module, "get_commands_missing_order_row", new=AsyncMock(return_value=[])
    ):
        await ex._recover_orders_missing_db_row("kraken", set())

    assert "cid-uncovered" not in ex._incomplete_missing_row_entries
    assert "cid-uncovered" in ex.pending_orders
    ex._adopt_found_order.assert_awaited_once()
    ex.exchange_client._log_order_update_to_db.assert_not_awaited()

    assert (
        await ex._durable_executions_cover_snapshot(
            "ord-pub-21",
            replace(closed_snap, filled_reported=False),
            "cid-uncovered",
            "kraken",
        )
        is False
    )
    canceled_zero = _make_order_snapshot(
        order_id="ex-c0",
        client_order_id="cid-c0",
        filled=0.0,
        status=ExchangeOrderStatusEnum.CANCELED,
    )
    assert (
        await ex._durable_executions_cover_snapshot("ord-pub-21", canceled_zero, "cid-c0", "kraken")
        is True
    )
    ex.repository.get_executions_for_order = AsyncMock(side_effect=RuntimeError("exec read down"))
    assert (
        await ex._durable_executions_cover_snapshot(
            "ord-pub-21", closed_snap, "cid-uncovered", "kraken"
        )
        is False
    )


@pytest.mark.asyncio
async def test_backfill_and_finalize_failures_retry_until_completed_or_adopted() -> None:
    """Swallowed execution-insert failures and status-update failures retry on later cycles.

    Given: A missing-row command whose first execution insert returns False, whose second
        cycle hits a transient status-update None return, whose third cycle succeeds, plus
        a queued entry later adopted elsewhere.
    When: _backfill_missing_executions and _recover_orders_missing_db_row run across cycles.
    Then: Failed execution writes return False without terminalizing; queued incomplete
        entries retry even when get_commands_missing_order_row returns empty; once status
        persists or the cid enters adopted/pending_orders, the retry queue clears cleanly.
    """
    ex = _make_sweep_executor()
    entry = MissingOrderCommand(command=_make_cmd_row("cid-retry"), exchange_order_id="ex-rt")
    snap = _make_order_snapshot(
        order_id="ex-rt",
        client_order_id="cid-retry",
        filled=0.25,
        status=ExchangeOrderStatusEnum.CLOSED,
    )
    ex.exchange_client.get_order = AsyncMock(return_value=snap)
    ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(
        return_value=[_fill_event(exec_id="exec-rt1", fill_size=0.25, cum_fill_size=0.25)]
    )
    ex.repository.get_executions_for_order = AsyncMock(
        return_value=[{"exec_id": "exec-rt1", "size": 0.25}]
    )

    async def repair(_req: object, _snap: ExchangeOrderSnapshot, target: PendingOrderState) -> bool:
        """Bind durable order IDs for retry cycles."""
        target.db_order_id = 31
        target.order_public_id = "ord-pub-31"
        return True

    ex._repair_adopted_order_row = AsyncMock(side_effect=repair)
    ex.repository.get_executions_for_order = AsyncMock(return_value=[])
    ex.exchange_client._log_execution_to_db = AsyncMock(return_value=False)

    with patch.object(
        base_module, "get_commands_missing_order_row", new=AsyncMock(return_value=[entry])
    ):
        await ex._recover_orders_missing_db_row("kraken", set())

    assert "cid-retry" in ex._incomplete_missing_row_entries
    ex.exchange_client._log_order_update_to_db.assert_not_awaited()

    ex.exchange_client._log_execution_to_db = AsyncMock(return_value=True)
    ex.repository.get_executions_for_order = AsyncMock(
        side_effect=[[], [{"exec_id": "exec-rt1", "size": 0.25}]]
    )
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=None)
    with patch.object(
        base_module, "get_commands_missing_order_row", new=AsyncMock(return_value=[])
    ):
        await ex._recover_orders_missing_db_row("kraken", set())

    assert "cid-retry" in ex._incomplete_missing_row_entries

    ex.repository.get_executions_for_order = AsyncMock(
        return_value=[{"exec_id": "exec-rt1", "size": 0.25}]
    )
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=32)
    with patch.object(
        base_module, "get_commands_missing_order_row", new=AsyncMock(return_value=[])
    ):
        await ex._recover_orders_missing_db_row("kraken", set())

    assert "cid-retry" not in ex._incomplete_missing_row_entries

    stale_entry = MissingOrderCommand(
        command=_make_cmd_row("cid-adopted-later"), exchange_order_id="ex-al"
    )
    ex._incomplete_missing_row_entries["cid-adopted-later"] = stale_entry
    with patch.object(
        base_module, "get_commands_missing_order_row", new=AsyncMock(return_value=[])
    ):
        await ex._recover_orders_missing_db_row("kraken", {"cid-adopted-later"})
    assert "cid-adopted-later" not in ex._incomplete_missing_row_entries


@pytest.mark.asyncio
async def test_tracked_and_correlated_fill_retry_pending_execution_backfill() -> None:
    """Tracked orders and correlated fills hold OPEN status while execution backfill is pending.

    Given: A pending order whose durable execution insert returns False during
        _persist_correlated_fill, followed by a tracked reconciliation pass.
    When: _persist_correlated_fill and _reconcile_tracked_orders run.
    Then: Failed execution persistence sets execution_backfill_pending=True and keeps the
        orders row OPEN (returning False so tracking continues), and the next tracked
        reconciliation pass retries _backfill_missing_executions and clears the flag.
    """
    ex = _make_sweep_executor()
    order = make_order(client_order_id="cid-bf", instrument="BTC-USD", quantity=1.0)
    pending = PendingOrderState(
        request=order,
        exchange_order_id="ex-bf",
        db_order_id=41,
        order_public_id="ord-pub-41",
    )
    ex.pending_orders["cid-bf"] = pending
    ex.exchange_client._log_execution_to_db = AsyncMock(return_value=False)
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=42)

    terminal = await ex._persist_correlated_fill(
        _execution_update(exec_id="exec-bf1", last_qty=1.0, cum_qty=1.0),
        _fill_data(trade_id="exec-bf1", last_size=1.0, size=1.0),
        "cid-bf",
        "wallet-1",
    )
    assert terminal is False
    assert pending.execution_backfill_pending is True
    assert ex.exchange_client._log_order_update_to_db.await_args_list[0].kwargs["status"] == (
        ExchangeOrderStatusEnum.OPEN
    )

    ex._backfill_missing_executions = AsyncMock(return_value=True)
    snap = _make_order_snapshot(order_id="ex-bf", filled=1.0, status=ExchangeOrderStatusEnum.OPEN)
    await ex._reconcile_tracked_orders("kraken", {"ex-bf": snap})
    ex._backfill_missing_executions.assert_awaited_once_with(pending, "kraken")
    assert pending.execution_backfill_pending is False

    pending.execution_backfill_pending = True
    ex.exchange_client._log_execution_to_db = AsyncMock(return_value=True)
    terminal_after = await ex._persist_correlated_fill(
        _execution_update(exec_id="exec-bf2", last_qty=1.0, cum_qty=1.0),
        _fill_data(trade_id="exec-bf2", last_size=1.0, size=1.0),
        "cid-bf",
        "wallet-1",
    )
    assert terminal_after is True
    assert pending.execution_backfill_pending is False
