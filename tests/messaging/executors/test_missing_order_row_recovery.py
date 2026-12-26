"""Tests for missing-orders-row recovery and checkpoint fill gating (#907)."""

import asyncio
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import patch

import pytest

from snapper.application.oneshot_roundtrip.evidence import _order_verdict
from snapper.application.oneshot_roundtrip.evidence import fills_are_exact
from snapper.application.oneshot_roundtrip.evidence import native_fees_are_quote
from snapper.core.types import ExchangeEnum
from snapper.core.types import FillStatusEnum
from snapper.data.missing_order_rows import CheckpointFillWatermark
from snapper.data.missing_order_rows import MissingOrderCommand
from snapper.data.models import Execution
from snapper.data.models import Order
from snapper.data.models import VenueEvent
from snapper.data.repository import OrderIdentityScope
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.contracts import VenueOrderFill
from snapper.messaging.executors import base as base_module
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.executors.base import _execution_update_from_venue_event
from snapper.messaging.executors.base import _idless_execution_key
from snapper.messaging.executors.base import _optional_trade_id_int
from snapper.messaging.executors.base import _order_row_status_from_snapshot
from snapper.messaging.executors.base import _parse_fee_breakdown_payload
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
    ex._register_seen_exec_id("exec-1")
    ex.repository.session_factory = object()
    booked = CheckpointFillWatermark(
        booked_exec_keys=frozenset({"exec-1", "fallback-cid-1-0.1-100.0"})
    )
    with patch.object(
        base_module,
        "get_checkpoint_fill_watermark",
        new=AsyncMock(return_value=booked),
    ):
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
    ex.repository.session_factory = object()
    with (
        patch.object(
            base_module, "get_commands_missing_order_row", new=AsyncMock(return_value=entries)
        ),
        patch.object(
            base_module,
            "get_checkpoint_fill_watermark",
            new=AsyncMock(
                return_value=CheckpointFillWatermark(booked_exec_keys=frozenset({"exec-r1"}))
            ),
        ),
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
    ex._register_seen_exec_id("dup-1")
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
    ex._register_seen_exec_id("exec-prior")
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
    assert (
        await ex._load_checkpoint_watermark_safe(
            ex.repository,
            wallet_public_id="wallet-1",
            exchange="kraken",
            client_order_id="cid-1",
        )
        is None
    )
    ex.repository.session_factory = object()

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
    ex._load_checkpoint_watermark_safe = AsyncMock(
        return_value=CheckpointFillWatermark(booked_exec_keys=frozenset({"exec-rt1"}))
    )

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
    ex.repository.get_executions_for_order = AsyncMock(return_value=[])
    ex.exchange_client._log_execution_to_db = AsyncMock(return_value=False)
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=42)

    terminal = await ex._persist_correlated_fill(
        _execution_update(exec_id="exec-bf1", last_qty=0.4, cum_qty=0.4),
        _fill_data(
            trade_id="exec-bf1",
            last_size=0.4,
            size=0.4,
            status=FillStatusEnum.PARTIAL,
        ),
        "cid-bf",
        "wallet-1",
    )
    assert terminal is False
    assert pending.execution_backfill_pending is True
    first_update = ex.exchange_client._log_order_update_to_db.await_args_list[0].kwargs
    assert first_update["status"] == ExchangeOrderStatusEnum.OPEN
    assert first_update["filled_size"] == pytest.approx(0.0)
    assert (
        _order_verdict(Order(status="open", filled_size=first_update["filled_size"]), Decimal("1"))
        == "waiting"
    )

    ex.repository.get_executions_for_order = AsyncMock(
        return_value=[{"exec_id": "exec-bf1", "size": 0.4}]
    )
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=43)
    ex._backfill_missing_executions = AsyncMock(return_value=True)
    partial_snap = _make_order_snapshot(
        order_id="ex-bf", filled=0.4, status=ExchangeOrderStatusEnum.OPEN
    )
    await ex._reconcile_tracked_orders("kraken", {"ex-bf": partial_snap})
    ex._backfill_missing_executions.assert_awaited_once_with(pending, "kraken")
    assert pending.execution_backfill_pending is False
    partial_sync = ex.exchange_client._log_order_update_to_db.await_args.kwargs
    assert partial_sync["status"] == ExchangeOrderStatusEnum.OPEN
    assert partial_sync["filled_size"] == pytest.approx(0.4)
    assert (
        _order_verdict(Order(status="open", filled_size=partial_sync["filled_size"]), Decimal("1"))
        == "waiting"
    )

    pending.execution_backfill_pending = True
    ex.repository.get_executions_for_order = AsyncMock(
        return_value=[
            {"exec_id": "exec-bf1", "size": 0.4},
            {"exec_id": "exec-bf2", "size": 0.6},
        ]
    )
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=44)
    full_snap = _make_order_snapshot(
        order_id="ex-bf", filled=1.0, status=ExchangeOrderStatusEnum.OPEN
    )
    await ex._reconcile_tracked_orders("kraken", {"ex-bf": full_snap})
    assert pending.execution_backfill_pending is False
    ex.exchange_client._log_order_update_to_db.assert_not_awaited()
    assert (
        _order_verdict(Order(status="open", filled_size=partial_sync["filled_size"]), Decimal("1"))
        == "waiting"
    )

    pending.execution_backfill_pending = True
    ex._load_checkpoint_watermark_safe = AsyncMock(
        return_value=CheckpointFillWatermark(frozenset())
    )
    ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(return_value=[])
    ex.exchange_client._log_execution_to_db = AsyncMock(return_value=True)
    terminal_after = await ex._persist_correlated_fill(
        _execution_update(exec_id="exec-bf3", last_qty=0.6, cum_qty=1.0),
        _fill_data(trade_id="exec-bf3", last_size=0.6, size=1.0),
        "cid-bf",
        "wallet-1",
    )
    assert terminal_after is True
    assert pending.execution_backfill_pending is False
    closed_update = ex.exchange_client._log_order_update_to_db.await_args.kwargs
    assert closed_update["status"] == ExchangeOrderStatusEnum.CLOSED
    assert closed_update["filled_size"] == pytest.approx(1.0)
    assert (
        _order_verdict(
            Order(status="closed", filled_size=closed_update["filled_size"]), Decimal("1")
        )
        == "ready"
    )


def test_fee_breakdown_and_idless_key_helpers_cover_edge_cases() -> None:
    """Fee-breakdown JSON parser, trade-ID parser, and id-less key builder reject bad payloads.

    Given: Null, blank, malformed JSON, non-list, bad-item, non-decimal, NaN, and valid inputs.
    When: _parse_fee_breakdown_payload, _optional_trade_id_int, and _idless_execution_key run.
    Then: Invalid inputs fail closed to None and valid inputs return typed values.
    """
    assert _optional_trade_id_int(None) is None
    assert _optional_trade_id_int(True) is None
    assert _optional_trade_id_int(42) == 42
    assert _optional_trade_id_int(" 99 ") == 99
    assert _optional_trade_id_int("not-an-int") is None

    assert _parse_fee_breakdown_payload(None) is None
    assert _parse_fee_breakdown_payload("   ") is None
    assert _parse_fee_breakdown_payload("{bad") is None
    assert _parse_fee_breakdown_payload('{"asset": "EUR"}') is None
    assert _parse_fee_breakdown_payload('["not-a-dict"]') is None
    assert _parse_fee_breakdown_payload('[{"asset": "", "quantity": "0.01"}]') is None
    assert _parse_fee_breakdown_payload('[{"asset": "EUR", "quantity": "abc"}]') is None
    assert _parse_fee_breakdown_payload('[{"asset": "EUR", "quantity": "NaN"}]') is None
    parsed = _parse_fee_breakdown_payload('[{"asset": "EUR", "quantity": "0.0400"}]')
    assert parsed == [ExecutionFeeBreakdown(asset="EUR", quantity=0.04, quantity_decimal="0.0400")]

    assert _idless_execution_key(0.0, 100.0) is None
    assert _idless_execution_key(0.5, None) is None
    assert _idless_execution_key(0.5, 100.0) == (0.5, 100.0)


@pytest.mark.asyncio
async def test_unproven_zero_closed_snapshot_holds_terminal_on_recon_and_startup() -> None:
    """An unproven zero (filled_reported=False) on CLOSED/FILLED never emits a terminal close.

    Given: A tracked or startup-recovered order whose venue snapshot reports CLOSED with
        filled=0.0 and filled_reported=False, or whose execution_backfill_pending is True.
    When: _reconcile_disappeared_order and _finish_recovered_order run.
    Then: No synthetic terminal is emitted and tracking remains active until proven.
    """
    ex = _make_sweep_executor()
    order = make_order(client_order_id="cid-uz", instrument="BTC-USD", quantity=1.0)
    pending = PendingOrderState(
        request=order,
        exchange_order_id="ex-uz",
        db_order_id=50,
        order_public_id="ord-uz",
    )
    ex.pending_orders["cid-uz"] = pending
    unproven_closed = replace(
        _make_order_snapshot(
            order_id="ex-uz",
            client_order_id="cid-uz",
            filled=0.0,
            status=ExchangeOrderStatusEnum.CLOSED,
        ),
        filled_reported=False,
    )
    ex.exchange_client.get_order = AsyncMock(return_value=unproven_closed)
    ex._emit_disappeared_terminal = AsyncMock()

    assert await ex._reconcile_disappeared_order("kraken", "ex-uz", pending) is False
    ex._emit_disappeared_terminal.assert_not_awaited()
    assert "cid-uz" in ex.pending_orders

    assert (
        await ex._finish_recovered_order("cid-uz", "ex-uz", unproven_closed, "terminal", "kraken")
        is True
    )
    ex._emit_disappeared_terminal.assert_not_awaited()

    proven_closed = replace(unproven_closed, filled=0.0, filled_reported=True)
    ex.exchange_client.get_order = AsyncMock(return_value=proven_closed)
    pending.execution_backfill_pending = True
    assert await ex._reconcile_disappeared_order("kraken", "ex-uz", pending) is False
    assert (
        await ex._finish_recovered_order("cid-uz", "ex-uz", proven_closed, "terminal", "kraken")
        is True
    )
    ex._emit_disappeared_terminal.assert_not_awaited()


@pytest.mark.asyncio
async def test_native_spot_fill_recovery_satisfies_oneshot_quote_fee_gate() -> None:
    """Native Spot per-fill recovery preserves original IDs and quote fees for the sell gate.

    Given: A Kraken Spot buy missing WS fills whose client supplies VenueOrderFill records
        with native exec_id, trade_id, exact decimals, and EUR ExecutionFeeBreakdown.
    When: _reconcile_fill_gap replays the native fills (and once with float-only sizes).
    Then: The recorded VenueEvent and Execution pass both native_fees_are_quote and
        fills_are_exact in oneshot_roundtrip.evidence.
    """
    ex = _make_sweep_executor()
    ex.exchange_client.supports_native_order_fills = True
    order = make_order(client_order_id="cid-spot", instrument="BTC-EUR", quantity=0.00006)
    pending = PendingOrderState(
        request=order,
        exchange_order_id="O-SPOT-1",
        db_order_id=61,
        order_public_id="ord-spot-1",
        oneshot=True,
    )
    ex.pending_orders["cid-spot"] = pending
    ex.client_by_exchange["O-SPOT-1"] = "cid-spot"
    ex._publish_execution = AsyncMock(return_value=True)
    recorded_events: list[dict[str, object]] = []
    ex._record_venue_event = AsyncMock(side_effect=lambda payload: recorded_events.append(payload))
    ex.exchange_client._log_execution_to_db = AsyncMock(return_value=True)
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=62)

    native_fills = [
        VenueOrderFill(
            exec_id="T-SPOT-1",
            order_id="O-SPOT-1",
            price=50000.0,
            size=0.00002,
            timestamp=_NOW,
            trade_id=801,
            fees=(ExecutionFeeBreakdown(asset="EUR", quantity=0.01, quantity_decimal="0.0100"),),
            liquidity_ind="m",
            price_decimal="50000.0",
            size_decimal="0.00002000",
            counter_amount_decimal="1.0000",
        ),
        VenueOrderFill(
            exec_id="T-SPOT-2",
            order_id="O-SPOT-1",
            price=50000.0,
            size=0.00004,
            timestamp=_NOW,
            trade_id=802,
            fees=(ExecutionFeeBreakdown(asset="EUR", quantity=0.03, quantity_decimal="0.0300"),),
            liquidity_ind="t",
            price_decimal="50000.0",
            size_decimal="0.00004000",
            counter_amount_decimal="2.0000",
        ),
    ]
    ex.exchange_client.get_native_order_fills = AsyncMock(return_value=native_fills)
    snap = replace(
        _make_order_snapshot(
            order_id="O-SPOT-1",
            client_order_id="cid-spot",
            filled=0.00006,
            status=ExchangeOrderStatusEnum.CLOSED,
        ),
        symbol="BTC-EUR",
    )

    outcome = await ex._reconcile_fill_gap("kraken", "O-SPOT-1", pending, snap)
    assert outcome == "emitted"
    assert len(recorded_events) == 2

    orm_events = [
        VenueEvent(
            client_order_id="cid-spot",
            exchange_order_id="O-SPOT-1",
            exec_id=str(item["exec_id"]),
            trade_id=str(item["trade_id"]),
            fill_size=float(str(item["fill_size"])),
            fee=float(str(item["fee"])),
            fee_asset=str(item["fee_asset"]),
            payload_json=str(item["payload_json"]),
        )
        for item in recorded_events
    ]
    orm_execs = [
        Execution(
            side="buy",
            exec_id="T-SPOT-1",
            trade_id="801",
            size=0.00002,
            size_decimal=Decimal("0.00002000"),
            fee=0.01,
            fee_asset="EUR",
        ),
        Execution(
            side="buy",
            exec_id="T-SPOT-2",
            trade_id="802",
            size=0.00004,
            size_decimal=Decimal("0.00004000"),
            fee=0.03,
            fee_asset="EUR",
        ),
    ]
    assert native_fees_are_quote(orm_events, "BTC-EUR") == "ready"
    assert fills_are_exact(orm_execs, Decimal("0.00006"), "EUR", "buy", orm_events) == "ready"


@pytest.mark.asyncio
async def test_native_fill_recovery_defers_journaled_and_handles_float_or_failed_publish() -> None:
    """Native fill recovery defers journaled gaps, handles float-only sizes, and publish failures.

    Given: A client supporting native order fills across lookup errors, partial coverage,
        unmatched-sum mismatch, float-only sizes, and failed ZMQ publication.
    When: _reconcile_native_order_fills runs for journaled and non-journaled orders.
    Then: Journaled orders always defer instead of falling back to synthetic recon fills;
        non-journaled orders defer up to the cap then return None; failed publishes defer.
    """
    ex = _make_sweep_executor()
    ex.exchange_client.supports_native_order_fills = True
    order = make_order(client_order_id="cid-nf", instrument="BTC-EUR", quantity=1.0)
    pending = PendingOrderState(
        request=order,
        exchange_order_id="O-NF-1",
        db_order_id=70,
        order_public_id="ord-nf-1",
        oneshot=True,
    )
    ex.pending_orders["cid-nf"] = pending
    ex.client_by_exchange["O-NF-1"] = "cid-nf"
    snap = replace(
        _make_order_snapshot(
            order_id="O-NF-1",
            client_order_id="cid-nf",
            filled=1.0,
            status=ExchangeOrderStatusEnum.OPEN,
        ),
        symbol="BTC-EUR",
    )

    ex.exchange_client.get_native_order_fills = AsyncMock(side_effect=RuntimeError("books lag"))
    assert await ex._reconcile_native_order_fills("kraken", "O-NF-1", pending, snap) == "deferred"

    pending.oneshot = False
    ex._gap_fee_deferrals["O-NF-1"] = base_module._GAP_FEE_DEFERRAL_MAX
    ex.exchange_client.get_native_order_fills = AsyncMock(
        return_value=[
            VenueOrderFill(
                exec_id="T-SHORT",
                order_id="O-NF-1",
                price=100.0,
                size=0.4,
                timestamp=_NOW,
            )
        ]
    )
    assert await ex._reconcile_native_order_fills("kraken", "O-NF-1", pending, snap) is None

    ex._register_seen_exec_id("T-SEEN")
    pending.last_seen_cum_qty = 0.2
    ex.exchange_client.get_native_order_fills = AsyncMock(
        return_value=[
            VenueOrderFill(
                exec_id="T-SEEN",
                order_id="O-NF-1",
                price=100.0,
                size=0.5,
                timestamp=_NOW,
            ),
            VenueOrderFill(
                exec_id="T-REM",
                order_id="O-NF-1",
                price=100.0,
                size=0.5,
                timestamp=_NOW,
            ),
        ]
    )
    assert await ex._reconcile_native_order_fills("kraken", "O-NF-1", pending, snap) == "deferred"

    pending.last_seen_cum_qty = 0.5
    ex._publish_execution = AsyncMock(return_value=False)
    ex._record_venue_event = AsyncMock()
    assert await ex._reconcile_native_order_fills("kraken", "O-NF-1", pending, snap) == "deferred"

    pending2 = PendingOrderState(
        request=make_order(client_order_id="cid-nf2", instrument="BTC-EUR", quantity=1.0),
        exchange_order_id="O-NF-2",
        db_order_id=71,
        order_public_id="ord-nf-2",
    )
    ex.pending_orders["cid-nf2"] = pending2
    ex.client_by_exchange["O-NF-2"] = "cid-nf2"
    snap2 = replace(snap, id="O-NF-2", client_order_id="cid-nf2")
    ex._publish_execution = AsyncMock(return_value=False)
    recorded: list[dict[str, object]] = []
    ex._record_venue_event = AsyncMock(side_effect=lambda payload: recorded.append(payload))
    ex.exchange_client.get_native_order_fills = AsyncMock(
        return_value=[
            VenueOrderFill(
                exec_id="T-FAIL-1",
                order_id="O-NF-2",
                price=100.0,
                size=0.4,
                timestamp=_NOW,
                size_decimal="0.4",
            ),
            VenueOrderFill(
                exec_id="T-SKIP-2",
                order_id="O-NF-2",
                price=100.0,
                size=0.6,
                timestamp=_NOW,
                size_decimal="0.6",
            ),
        ]
    )
    assert await ex._reconcile_native_order_fills("kraken", "O-NF-2", pending2, snap2) == "deferred"
    assert ex._publish_execution.await_count == 1
    assert [row["exec_id"] for row in recorded] == ["T-FAIL-1"]
    assert pending2.last_seen_cum_qty == pytest.approx(0.0)


@pytest.mark.asyncio
async def test_unpublished_fill_is_skipped_by_backfill_and_replayed_with_fee_breakdown() -> None:
    """Backfill skips unpublished fill_observed rows so adoption replays them normally.

    Given: A missing-row order with one fill_observed row in venue_events that has no
        publication witness (empty order_booked_fills and empty _seen_exec_ids), plus an
        id-less duplicate check.
    When: _recover_one_missing_order_row and _unpublished_fill_update run.
    Then: _backfill_missing_executions inserts 0 rows into executions, coverage is False,
        _adopt_uncovered_missing_order_row runs, and _unpublished_fill_update preserves
        the row's payload_json fee breakdown and trade_id.
    """
    ex = _make_sweep_executor()
    entry = MissingOrderCommand(command=_make_cmd_row("cid-unpub"), exchange_order_id="ex-unpub")
    snap = _make_order_snapshot(
        order_id="ex-unpub",
        client_order_id="cid-unpub",
        filled=0.5,
        status=ExchangeOrderStatusEnum.CLOSED,
    )
    unpub_row = _fill_event(
        exec_id="exec-unpub",
        trade_id="777",
        fill_size=0.5,
        cum_fill_size=0.5,
        fee=0.05,
        fee_asset="EUR",
        payload_json='[{"asset": "EUR", "quantity": "0.0500"}]',
    )
    ex.exchange_client.get_order = AsyncMock(return_value=snap)
    ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(return_value=[unpub_row])
    ex.repository.get_executions_for_order = AsyncMock(return_value=[])
    ex._load_checkpoint_watermark_safe = AsyncMock(
        return_value=CheckpointFillWatermark(booked_exec_keys=frozenset())
    )
    ex._adopt_uncovered_missing_order_row = AsyncMock()

    async def repair(_req: object, _snap: ExchangeOrderSnapshot, target: PendingOrderState) -> bool:
        """Assign durable IDs to the recreated orders row."""
        target.db_order_id = 81
        target.order_public_id = "ord-unpub-1"
        return True

    ex._repair_adopted_order_row = AsyncMock(side_effect=repair)
    await ex._recover_one_missing_order_row(entry, "kraken")

    ex.exchange_client._log_execution_to_db.assert_not_awaited()
    ex._adopt_uncovered_missing_order_row.assert_awaited_once()

    rebuilt = ex._unpublished_fill_update(
        unpub_row, "ex-unpub", make_order(client_order_id="cid-unpub"), "kraken"
    )
    assert rebuilt.trade_id == 777
    assert rebuilt.fees == [
        ExecutionFeeBreakdown(asset="EUR", quantity=0.05, quantity_decimal="0.0500")
    ]

    conv = _execution_update_from_venue_event(
        unpub_row, make_order(client_order_id="cid-unpub"), "ex-unpub"
    )
    assert conv is not None
    assert conv.trade_id == 777
    assert conv.fee_usd_equiv is None
    assert conv.fees == [
        ExecutionFeeBreakdown(asset="EUR", quantity=0.05, quantity_decimal="0.0500")
    ]


@pytest.mark.asyncio
async def test_backfill_idless_dedup_and_startup_recovery_backfill_unblock() -> None:
    """Id-less backfill deduplicates by size/price and startup recovery unblocks booked fills.

    Given: Existing executions containing an id-less row and a trade_id-bearing row, plus a
        startup recovery order whose orders.filled_size=0.4 exceeds empty executions while
        order_booked_fills proves exec-booked=0.4.
    When: _backfill_missing_executions, _read_recovery_watermarks, and _recover_one_order run.
    Then: Existing id-less and trade_id rows are not duplicated; startup recovery unblocks
        published_total_record via proven_prefix, sets needs_execution_backfill=True, and
        backfills executions before closing.
    """
    ex = _make_sweep_executor()
    order = make_order(client_order_id="cid-idl", instrument="BTC-USD", quantity=0.4)
    pending = PendingOrderState(
        request=order,
        exchange_order_id="ex-idl",
        db_order_id=91,
        order_public_id="ord-idl-1",
    )
    ex._load_checkpoint_watermark_safe = AsyncMock(
        return_value=CheckpointFillWatermark(
            booked_exec_keys=frozenset(
                {"fallback-cid-idl-0.15-100.0", "fallback-cid-idl-0.25-101.0", "901"}
            )
        )
    )
    ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(
        return_value=[
            _fill_event(
                event_id=1,
                exec_id=None,
                trade_id=None,
                client_order_id="cid-idl",
                fill_size=0.15,
                fill_price=100.0,
            ),
            _fill_event(
                event_id=2,
                exec_id=None,
                trade_id=None,
                client_order_id="cid-idl",
                fill_size=0.25,
                fill_price=101.0,
            ),
            _fill_event(
                event_id=3,
                exec_id=None,
                trade_id="901",
                client_order_id="cid-idl",
                fill_size=0.1,
                fill_price=102.0,
            ),
            _fill_event(
                event_id=4,
                exec_id="exec-unbooked-2",
                trade_id="902",
                client_order_id="cid-idl",
                fill_size=0.1,
                fill_price=103.0,
            ),
        ]
    )
    ex.repository.get_executions_for_order = AsyncMock(
        return_value=[
            {"exec_id": None, "trade_id": None, "size": 0.15, "price": 100.0},
            {"exec_id": None, "trade_id": "901", "size": 0.1, "price": 102.0},
            {"exec_id": None, "trade_id": None, "size": 0.0, "price": 100.0},
        ]
    )
    assert await ex._backfill_missing_executions(pending, "kraken") is True
    assert ex.exchange_client._log_execution_to_db.await_count == 1
    assert ex.exchange_client._log_execution_to_db.await_args.kwargs["delta_size"] == pytest.approx(
        0.25
    )

    ex2 = _make_sweep_executor()
    ex2.repository.get_fill_venue_events_for_order_identity = AsyncMock(
        return_value=[
            _fill_event(
                event_id=10,
                exec_id="exec-booked",
                trade_id="555",
                fill_size=0.4,
                cum_fill_size=0.4,
                fee=0.02,
                fee_asset="USD",
            )
        ]
    )
    ex2.repository.get_executions_for_order = AsyncMock(
        side_effect=[
            [],
            [],
            [{"exec_id": "exec-booked", "size": 0.4}],
        ]
    )
    ex2._load_checkpoint_watermark_safe = AsyncMock(
        return_value=CheckpointFillWatermark(booked_exec_keys=frozenset({"exec-booked"}))
    )
    seeds = await ex2._read_recovery_watermarks(
        "cid-1", "ord-pub-1", _scope(), published_total_record=0.4
    )
    assert seeds is not None
    assert seeds.blocked_reason is None
    assert seeds.needs_execution_backfill is True

    db_order: dict[str, Any] = {
        "id": 95,
        "public_id": "ord-pub-1",
        "timestamp": _NOW,
        "created_at": _NOW,
        "session_id": "s1",
        "sequence_id": 1,
        "instrument_public_id": "inst-1",
        "client_order_id": "cid-1",
        "exchange_order_id": "ex-1",
        "instrument": "BTC-USD",
        "side": "buy",
        "order_type": "limit",
        "price": 100.0,
        "size": 0.4,
        "filled_size": 0.0,
        "status": "open",
        "mode": "live",
        "wallet_public_id": "wallet-1",
    }
    ex2.repository.get_executions_for_order = AsyncMock(
        side_effect=[
            [],
            [],
            [{"exec_id": "exec-booked", "size": 0.4}],
        ]
    )
    ex2.repository.get_venue_events_for_order_identity = AsyncMock(return_value=[])
    ex2.exchange_client.get_order = AsyncMock(
        return_value=_make_order_snapshot(
            order_id="ex-1",
            client_order_id="cid-1",
            filled=0.4,
            status=ExchangeOrderStatusEnum.CLOSED,
        )
    )
    ex2.exchange_client._log_execution_to_db = AsyncMock(return_value=True)
    ex2.exchange_client._log_order_update_to_db = AsyncMock(return_value=96)
    ex2._emit_disappeared_terminal = AsyncMock()
    await ex2._recover_single_order(db_order, {}, "kraken")
    ex2.exchange_client._log_execution_to_db.assert_awaited_once()
    ex2._emit_disappeared_terminal.assert_awaited_once()


@pytest.mark.asyncio
async def test_snapshot_identity_and_persistence_helper_guards() -> None:
    """Snapshot lookup verifies venue and client IDs and persistence helpers guard edge cases.

    Given: Mismatched venue IDs on get_order/find_order_by_client_id, missing client_order_id
        echoes, failing execution reads, and concurrent fill_lock contention.
    When: _fetch_missing_order_snapshot, _persisted_executions_filled_size,
        _sync_backfilled_order_filled_size, and _repair_tracked_order_persistence run.
    Then: Mismatched snapshots fail closed to None and persistence guards exit cleanly.
    """
    ex = _make_sweep_executor()
    entry = MissingOrderCommand(command=_make_cmd_row("cid-id"), exchange_order_id="ex-expected")

    ex.exchange_client.get_order = AsyncMock(
        return_value=_make_order_snapshot(order_id="ex-wrong", client_order_id="cid-id")
    )
    ex.exchange_client.find_order_by_client_id = AsyncMock()
    assert await ex._fetch_missing_order_snapshot(entry, "cid-id", "kraken") is None
    ex.exchange_client.find_order_by_client_id.assert_not_awaited()

    ex.exchange_client.get_order = AsyncMock(return_value=None)
    ex.exchange_client.find_order_by_client_id = AsyncMock(
        return_value=_make_order_snapshot(order_id="ex-expected", client_order_id=None)
    )
    assert await ex._fetch_missing_order_snapshot(entry, "cid-id", "kraken") is None

    ex.exchange_client.find_order_by_client_id = AsyncMock(
        return_value=_make_order_snapshot(order_id="ex-other", client_order_id="cid-id")
    )
    assert await ex._fetch_missing_order_snapshot(entry, "cid-id", "kraken") is None

    ex.exchange_client.find_order_by_client_id = AsyncMock(return_value=None)
    assert await ex._fetch_missing_order_snapshot(entry, "cid-id", "kraken") is None

    pending = PendingOrderState(request=make_order(client_order_id="cid-g"))
    assert await ex._persisted_executions_filled_size(pending) is None
    await ex._sync_backfilled_order_filled_size(pending)

    pending.db_order_id = 101
    pending.order_public_id = "ord-g"
    ex.repository.get_executions_for_order = AsyncMock(side_effect=RuntimeError("db err"))
    assert await ex._persisted_executions_filled_size(pending) is None
    await ex._sync_backfilled_order_filled_size(pending)

    ex.repository.get_executions_for_order = AsyncMock(return_value=[{"size": 0.3}])
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=None)
    await ex._sync_backfilled_order_filled_size(pending)

    pending.execution_backfill_pending = True
    async with pending.fill_lock:
        scheduled = asyncio.create_task(
            ex._repair_tracked_order_persistence(pending, "kraken", None)
        )
        await asyncio.sleep(0)
        pending.execution_backfill_pending = False
    await scheduled
    assert pending.execution_backfill_pending is False
    await ex._repair_tracked_order_persistence(pending, "kraken", None)


@pytest.mark.asyncio
async def test_remaining_recovery_and_fill_gap_precheck_branches() -> None:
    """Exercise remaining recovery watermark, startup backfill, and fill-gap precheck branches.

    Given: Orders hitting executions read errors, failed/unneeded startup backfills,
        normal disappeared-terminal emission, blocked recovery prechecks, queued-fill
        drains, and non-native fill-gap fallthrough.
    When: _read_recovery_watermarks, _recover_single_order, _reconcile_disappeared_order,
        and _reconcile_fill_gap run.
    Then: Every fallback and precheck branch returns its expected fail-closed outcome.
    """
    ex = _make_sweep_executor()
    ex.repository.get_fill_venue_events_for_order_identity = AsyncMock(return_value=[])
    ex.repository.get_executions_for_order = AsyncMock(side_effect=RuntimeError("exec read err"))
    err_seeds = await ex._read_recovery_watermarks("cid-e", "ord-e", _scope())
    assert err_seeds is not None
    assert err_seeds.blocked_reason is not None
    assert err_seeds.needs_execution_backfill is False

    db_order: dict[str, Any] = {
        "id": 110,
        "public_id": "ord-110",
        "timestamp": _NOW,
        "created_at": _NOW,
        "session_id": "s1",
        "sequence_id": 1,
        "instrument_public_id": "inst-1",
        "client_order_id": "cid-110",
        "exchange_order_id": "ex-110",
        "instrument": "BTC-USD",
        "side": "buy",
        "order_type": "limit",
        "price": 100.0,
        "size": 0.4,
        "filled_size": 0.0,
        "status": "open",
        "mode": "live",
        "wallet_public_id": "wallet-1",
    }
    ex.repository.get_executions_for_order = AsyncMock(return_value=[])
    ex.repository.get_venue_events_for_order_identity = AsyncMock(return_value=[])
    ex.exchange_client.get_order = AsyncMock(
        return_value=_make_order_snapshot(
            order_id="ex-110",
            client_order_id="cid-110",
            filled=0.0,
            status=ExchangeOrderStatusEnum.CANCELED,
        )
    )
    ex._emit_disappeared_terminal = AsyncMock()
    await ex._recover_single_order(db_order, {}, "kraken")
    ex._emit_disappeared_terminal.assert_awaited_once()

    ex3 = _make_sweep_executor()
    ex3.repository.get_fill_venue_events_for_order_identity = AsyncMock(
        return_value=[_fill_event(exec_id="exec-b2", fill_size=0.4, cum_fill_size=0.4)]
    )
    ex3.repository.get_executions_for_order = AsyncMock(return_value=[])
    ex3.repository.get_venue_events_for_order_identity = AsyncMock(return_value=[])
    ex3._load_checkpoint_watermark_safe = AsyncMock(
        return_value=CheckpointFillWatermark(booked_exec_keys=frozenset({"exec-b2"}))
    )
    ex3.exchange_client.get_order = AsyncMock(
        return_value=_make_order_snapshot(
            order_id="ex-110",
            client_order_id="cid-110",
            filled=0.4,
            status=ExchangeOrderStatusEnum.CLOSED,
        )
    )
    ex3.exchange_client._log_execution_to_db = AsyncMock(return_value=False)
    ex3._emit_disappeared_terminal = AsyncMock()
    assert await ex3._recover_single_order(db_order, {}, "kraken") is True
    ex3._emit_disappeared_terminal.assert_not_awaited()

    tracked = PendingOrderState(
        request=make_order(client_order_id="cid-norm", instrument="BTC-USD", quantity=1.0),
        exchange_order_id="ex-norm",
        last_seen_cum_qty=1.0,
    )
    ex3.pending_orders["cid-norm"] = tracked
    ex3.exchange_client.get_order = AsyncMock(
        return_value=_make_order_snapshot(
            order_id="ex-norm",
            client_order_id="cid-norm",
            filled=1.0,
            status=ExchangeOrderStatusEnum.CLOSED,
        )
    )
    assert await ex3._reconcile_disappeared_order("kraken", "ex-norm", tracked) is True
    ex3._emit_disappeared_terminal.assert_awaited_once()

    gap_pending = PendingOrderState(
        request=make_order(client_order_id="cid-gp", instrument="BTC-USD", quantity=1.0),
        exchange_order_id="ex-gp",
        recovery_blocked="unproven",
    )
    ex3.pending_orders["cid-gp"] = gap_pending
    gap_snap = _make_order_snapshot(
        order_id="ex-gp",
        client_order_id="cid-gp",
        filled=0.5,
        status=ExchangeOrderStatusEnum.OPEN,
    )
    ex3._retry_blocked_recovery = AsyncMock(return_value=False)
    assert await ex3._reconcile_fill_gap("kraken", "ex-gp", gap_pending, gap_snap) == "deferred"

    gap_pending.recovery_blocked = None
    ex3._drain_pending_fills_before_correction = AsyncMock(return_value="emitted")
    assert await ex3._reconcile_fill_gap("kraken", "ex-gp", gap_pending, gap_snap) == "emitted"

    ex3._drain_pending_fills_before_correction = AsyncMock(return_value=None)
    ex3.exchange_client.supports_native_order_fills = False
    ex3._process_execution = AsyncMock()
    assert await ex3._reconcile_fill_gap("kraken", "ex-gp", gap_pending, gap_snap) == "deferred"


@pytest.mark.asyncio
async def test_repair_adopted_order_row_validates_tuple_returns() -> None:
    """Order-row repair requires tuple identities from repository and exchange-client writes.

    Given: An executor whose repository or exchange client returns non-tuple, None, or valid
        tuple identities during _repair_adopted_order_row.
    When: _repair_adopted_order_row runs across each return shape.
    Then: Non-tuple existing values fail closed to False and only tuple writes bind IDs.
    """
    ex = _make_sweep_executor()
    row_order = make_order(client_order_id="cid-row", instrument="BTC-USD", quantity=1.0)
    row_pending = PendingOrderState(request=row_order, exchange_order_id="ex-row")
    row_snap = _make_order_snapshot(order_id="ex-row", client_order_id="cid-row")

    ex.repository.get_order_identity_for_client_order_id = AsyncMock(return_value=object())
    assert await ex._repair_adopted_order_row(row_order, row_snap, row_pending) is False

    ex.repository.get_order_identity_for_client_order_id = AsyncMock(
        return_value=(120, "ord-120", "ex-row", 0.0, "open", None)
    )
    assert await ex._repair_adopted_order_row(row_order, row_snap, row_pending) is True
    assert row_pending.db_order_id == 120

    row_pending2 = PendingOrderState(request=row_order, exchange_order_id="ex-row")
    ex.repository.get_order_identity_for_client_order_id = AsyncMock(return_value=None)
    ex.exchange_client._log_order_to_db = AsyncMock(return_value=None)
    assert await ex._repair_adopted_order_row(row_order, row_snap, row_pending2) is True
    assert row_pending2.db_order_id is None

    ex.exchange_client._log_order_to_db = AsyncMock(return_value=(121, "ord-121"))
    assert await ex._repair_adopted_order_row(row_order, row_snap, row_pending2) is True
    assert (row_pending2.db_order_id, row_pending2.order_public_id) == (121, "ord-121")


@pytest.mark.asyncio
async def test_unknown_journal_classification_holds_native_replay_without_scalar_fallback() -> None:
    """Failed journal classification fails closed and never falls through to scalar corrective.

    Given: A recovered Kraken Spot order with oneshot=None whose journal lookup raises
        (leaving oneshot=None) while native Spot fill lookup is unavailable across more
        than _GAP_FEE_DEFERRAL_MAX cycles, followed by journal recovery returning False.
    When: _reconcile_fill_gap and _reconcile_native_order_fills run across cycles.
    Then: Every cycle while oneshot is None defers without advancing _gap_fee_deferrals or
        emitting a scalar corrective; once journal lookup confirms False, non-journaled
        deferral exhaustion returns None.
    """
    ex = _make_sweep_executor()
    ex.exchange_client.supports_native_order_fills = True
    ex.exchange_client.get_native_order_fills = AsyncMock(side_effect=RuntimeError("ledger lag"))
    ex._publish_execution = AsyncMock(return_value=True)
    order = make_order(client_order_id="cid-unk-j", instrument="BTC-EUR", quantity=0.00006)
    pending = PendingOrderState(
        request=order,
        exchange_order_id="O-UNK-J",
        db_order_id=130,
        order_public_id="ord-unk-j",
        oneshot=None,
    )
    ex.pending_orders["cid-unk-j"] = pending
    ex.client_by_exchange["O-UNK-J"] = "cid-unk-j"
    snap = replace(
        _make_order_snapshot(
            order_id="O-UNK-J",
            client_order_id="cid-unk-j",
            filled=0.00006,
            status=ExchangeOrderStatusEnum.CLOSED,
        ),
        symbol="BTC-EUR",
    )

    with patch.object(
        base_module, "is_oneshot_client", new=AsyncMock(side_effect=RuntimeError("db down"))
    ):
        for _ in range(base_module._GAP_FEE_DEFERRAL_MAX + 2):
            assert await ex._reconcile_fill_gap("kraken", "O-UNK-J", pending, snap) == "deferred"
    assert pending.oneshot is None
    assert "O-UNK-J" not in ex._gap_fee_deferrals
    ex._publish_execution.assert_not_awaited()

    ex._gap_fee_deferrals["O-UNK-J"] = base_module._GAP_FEE_DEFERRAL_MAX
    with patch.object(base_module, "is_oneshot_client", new=AsyncMock(return_value=False)):
        assert await ex._reconcile_native_order_fills("kraken", "O-UNK-J", pending, snap) is None
    assert pending.oneshot is False


@pytest.mark.asyncio
async def test_native_fill_replay_serializes_with_concurrent_ws_stream_under_fill_lock() -> None:
    """Native fill selection and multi-fill replay hold fill_lock and block cum-jump absorption.

    Given: (1) A cumulative-jump WS frame for trade 2 arriving while get_native_order_fills
        is in flight on a journaled Spot order (plus a single-fill pre-closed gap check and a
        delta-only frame check); (2) a 2-fill native replay where a competing WS frame for
        trade 2 arrives mid-trade-1 publish; and (3) an exception thrown while applying trade 1.
    When: _reconcile_native_order_fills and _process_execution run concurrently.
    Then: The cumulative-jump WS frame is held without advancing last_seen_cum_qty so native
        recovery replays both trades with exact prices and EUR fees; concurrent WS frames wait
        on fill_lock until both native fills book their exact EUR fees; exceptions break cleanly.
    """
    ex = _make_sweep_executor()
    ex.exchange_client.supports_native_order_fills = True
    ex._record_venue_event = AsyncMock()
    ex.exchange_client._log_execution_to_db = AsyncMock(return_value=True)
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=141)

    order_a = make_order(client_order_id="cid-race-a", instrument="BTC-EUR", quantity=1.0)
    pending_a = PendingOrderState(
        request=order_a,
        exchange_order_id="O-RACE-A",
        db_order_id=140,
        order_public_id="ord-ra",
        oneshot=True,
    )
    ex.pending_orders["cid-race-a"] = pending_a
    ex.client_by_exchange["O-RACE-A"] = "cid-race-a"
    snap_a = replace(
        _make_order_snapshot(order_id="O-RACE-A", client_order_id="cid-race-a", filled=1.0),
        symbol="BTC-EUR",
    )
    assert (
        ex._defers_unproven_native_cum_jump(
            _execution_update(exec_id="recon-1", last_qty=0.5, cum_qty=None),
            pending_a,
            record_only=False,
        )
        is False
    )
    published_a: list[tuple[str | None, float, float, float | None, str | None]] = []

    async def capture_a(_topic: str, fill: ExecutionData) -> bool:
        """Record published execution details for O-RACE-A."""
        published_a.append(
            (fill.trade_id, fill.last_size, fill.last_price, fill.fee, fill.fee_asset)
        )
        return True

    ex._publish_execution = AsyncMock(side_effect=capture_a)
    fills_a = [
        VenueOrderFill(
            exec_id="T-RA-1",
            order_id="O-RACE-A",
            price=100.0,
            size=0.4,
            timestamp=_NOW,
            fees=(ExecutionFeeBreakdown(asset="EUR", quantity=0.01, quantity_decimal="0.0100"),),
            price_decimal="100.0",
            size_decimal="0.4",
        ),
        VenueOrderFill(
            exec_id="T-RA-2",
            order_id="O-RACE-A",
            price=102.0,
            size=0.6,
            timestamp=_NOW,
            fees=(ExecutionFeeBreakdown(asset="EUR", quantity=0.03, quantity_decimal="0.0300"),),
            price_decimal="102.0",
            size_decimal="0.6",
        ),
    ]

    async def fills_during_cum_jump_ws(_oid: str, _inst: str) -> list[VenueOrderFill]:
        """Deliver a real cumulative-jump WS frame for trade 2 during REST native-fills I/O."""
        ws_jump = ExecutionUpdate(
            order_id="O-RACE-A",
            exec_type="trade",
            symbol="BTC-EUR",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.CLOSED,
            timestamp=_NOW,
            cum_qty=1.0,
            last_qty=0.6,
            last_price=102.0,
            exec_id="T-RA-2",
            cl_ord_id="cid-race-a",
            fees=[ExecutionFeeBreakdown(asset="EUR", quantity=0.03, quantity_decimal="0.0300")],
        )
        await ex._process_execution(ws_jump)
        assert pending_a.last_seen_cum_qty == pytest.approx(0.0)
        assert published_a == []
        return fills_a

    ex.exchange_client.get_native_order_fills = AsyncMock(side_effect=fills_during_cum_jump_ws)
    assert await ex._reconcile_native_order_fills("kraken", "O-RACE-A", pending_a, snap_a) == (
        "emitted"
    )
    assert published_a == [
        ("T-RA-1", 0.4, 100.0, 0.01, "EUR"),
        ("T-RA-2", 0.6, 102.0, 0.03, "EUR"),
    ]

    await _assert_between_fills_and_preclosed_lock_cases(ex, snap_a)


async def _assert_between_fills_and_preclosed_lock_cases(
    ex: Any, snap_a: ExchangeOrderSnapshot
) -> None:
    """Verify pre-closed gap exit, mid-replay WS serialization with EUR fees, and error break."""
    pending_pre = PendingOrderState(
        request=make_order(client_order_id="cid-race-pre", instrument="BTC-EUR", quantity=1.0),
        exchange_order_id="O-RACE-PRE",
        db_order_id=149,
        order_public_id="ord-rp",
        oneshot=True,
    )
    ex.pending_orders["cid-race-pre"] = pending_pre
    ex.client_by_exchange["O-RACE-PRE"] = "cid-race-pre"
    snap_pre = replace(snap_a, id="O-RACE-PRE", client_order_id="cid-race-pre")

    async def single_ws_closes_gap(_oid: str, _inst: str) -> list[VenueOrderFill]:
        """Deliver a non-jumping full WS fill during REST lookup."""
        ws_full = ExecutionUpdate(
            order_id="O-RACE-PRE",
            exec_type="trade",
            symbol="BTC-EUR",
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.LIMIT,
            order_status=ExchangeOrderStatusEnum.CLOSED,
            timestamp=_NOW,
            cum_qty=1.0,
            last_qty=1.0,
            last_price=100.0,
            exec_id="T-RPRE-1",
            cl_ord_id="cid-race-pre",
            fees=[ExecutionFeeBreakdown(asset="EUR", quantity=0.04, quantity_decimal="0.0400")],
        )
        await ex._process_execution(ws_full)
        return [
            VenueOrderFill(
                exec_id="T-RPRE-1", order_id="O-RACE-PRE", price=100.0, size=1.0, timestamp=_NOW
            )
        ]

    ex._publish_execution = AsyncMock(return_value=True)
    ex.exchange_client.get_native_order_fills = AsyncMock(side_effect=single_ws_closes_gap)
    assert await ex._reconcile_native_order_fills(
        "kraken", "O-RACE-PRE", pending_pre, snap_pre
    ) == ("emitted")
    assert ex._publish_execution.await_count == 1

    order_b = make_order(client_order_id="cid-race-b", instrument="BTC-EUR", quantity=1.0)
    pending_b = PendingOrderState(
        request=order_b,
        exchange_order_id="O-RACE-B",
        db_order_id=142,
        order_public_id="ord-rb",
        oneshot=True,
    )
    ex.pending_orders["cid-race-b"] = pending_b
    ex.client_by_exchange["O-RACE-B"] = "cid-race-b"
    snap_b = replace(snap_a, id="O-RACE-B", client_order_id="cid-race-b")
    fills_b = [
        VenueOrderFill(
            exec_id="T-RB-1",
            order_id="O-RACE-B",
            price=100.0,
            size=0.4,
            timestamp=_NOW,
            fees=(ExecutionFeeBreakdown(asset="EUR", quantity=0.01, quantity_decimal="0.0100"),),
            price_decimal="100.0",
            size_decimal="0.4",
        ),
        VenueOrderFill(
            exec_id="T-RB-2",
            order_id="O-RACE-B",
            price=102.0,
            size=0.6,
            timestamp=_NOW,
            fees=(ExecutionFeeBreakdown(asset="EUR", quantity=0.03, quantity_decimal="0.0300"),),
            price_decimal="102.0",
            size_decimal="0.6",
        ),
    ]
    ex.exchange_client.get_native_order_fills = AsyncMock(return_value=fills_b)
    published_b: list[tuple[str | None, float, float, float | None, str | None]] = []
    ws_tasks: list[asyncio.Task[None]] = []

    async def publish_and_race(_topic: str, fill: ExecutionData) -> bool:
        """Spawn a competing WS execution for T-RB-2 (without EUR fee) while T-RB-1 holds lock."""
        published_b.append(
            (fill.trade_id, fill.last_size, fill.last_price, fill.fee, fill.fee_asset)
        )
        if fill.trade_id == "T-RB-1":
            ws_frame = ExecutionUpdate(
                order_id="O-RACE-B",
                exec_type="trade",
                symbol="BTC-EUR",
                side=OrderSideEnum.BUY,
                order_type=ExchangeOrderTypeEnum.LIMIT,
                order_status=ExchangeOrderStatusEnum.CLOSED,
                timestamp=_NOW,
                cum_qty=1.0,
                last_qty=0.6,
                last_price=102.0,
                exec_id="T-RB-2",
                cl_ord_id="cid-race-b",
            )
            ws_tasks.append(asyncio.create_task(ex._process_execution(ws_frame)))
            await asyncio.sleep(0)
        return True

    ex._publish_execution = AsyncMock(side_effect=publish_and_race)
    assert await ex._reconcile_native_order_fills("kraken", "O-RACE-B", pending_b, snap_b) == (
        "emitted"
    )
    await asyncio.gather(*ws_tasks)
    assert published_b == [
        ("T-RB-1", 0.4, 100.0, 0.01, "EUR"),
        ("T-RB-2", 0.6, 102.0, 0.03, "EUR"),
    ]

    order_c = make_order(client_order_id="cid-race-c", instrument="BTC-EUR", quantity=1.0)
    pending_c = PendingOrderState(
        request=order_c, exchange_order_id="O-RACE-C", db_order_id=145, order_public_id="ord-rc"
    )
    ex.pending_orders["cid-race-c"] = pending_c
    ex.client_by_exchange["O-RACE-C"] = "cid-race-c"
    snap_c = replace(snap_a, id="O-RACE-C", client_order_id="cid-race-c")
    ex.exchange_client.get_native_order_fills = AsyncMock(
        return_value=[
            replace(fills_b[0], exec_id="T-RC-1", order_id="O-RACE-C"),
            replace(fills_b[1], exec_id="T-RC-2", order_id="O-RACE-C"),
        ]
    )
    ex._publish_execution = AsyncMock(side_effect=RuntimeError("bus down"))
    assert await ex._reconcile_native_order_fills("kraken", "O-RACE-C", pending_c, snap_c) == (
        "deferred"
    )
    assert ex._publish_execution.await_count == 1


@pytest.mark.asyncio
async def test_native_cum_jump_holds_advancing_status_and_jumping_record_only_frames() -> None:
    """Advancing last_qty=None status frames and jumping record_only fills defer safely.

    Given: A journaled Kraken Spot order receiving (1) an advancing non-trade CLOSED
        status frame with last_qty=None and cum_qty=1.0 (plus a zero-delta echo once
        cum_qty==anchor), and (2) an order with an unpublished fill T0 (0.1) in
        unpublished_fills receiving a consecutive T1 (cum=0.4, last=0.3) vs a jumping
        T2 (cum=1.0, last=0.6) while publication fails (record_only=True).
    When: _process_execution and _defers_unproven_native_cum_jump run.
    Then: Advancing last_qty=None frames and jumping record_only frames defer without
        corrupting watermarks or durable rows, whereas zero-delta echoes and consecutive
        record_only frames pass cleanly.
    """
    ex = _make_sweep_executor()
    ex.exchange_client.supports_native_order_fills = True
    recorded: list[dict[str, object]] = []
    ex._record_venue_event = AsyncMock(side_effect=lambda payload: recorded.append(payload))
    ex._publish_execution = AsyncMock(return_value=True)
    ex.exchange_client._log_execution_to_db = AsyncMock(return_value=True)
    ex.exchange_client._log_order_update_to_db = AsyncMock(return_value=160)

    order_s = make_order(client_order_id="cid-st-jump", instrument="BTC-EUR", quantity=1.0)
    pending_s = PendingOrderState(
        request=order_s,
        exchange_order_id="O-ST-JUMP",
        db_order_id=159,
        order_public_id="ord-st",
        oneshot=True,
    )
    ex.pending_orders["cid-st-jump"] = pending_s
    ex.client_by_exchange["O-ST-JUMP"] = "cid-st-jump"
    advancing_status = ExecutionUpdate(
        order_id="O-ST-JUMP",
        exec_type="status",
        symbol="BTC-EUR",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.CLOSED,
        timestamp=_NOW,
        cum_qty=1.0,
        last_qty=None,
        average_price=101.2,
        exec_id="ST-1",
        cl_ord_id="cid-st-jump",
    )
    await ex._process_execution(advancing_status)
    assert pending_s.last_seen_cum_qty == pytest.approx(0.0)
    assert recorded == []
    ex._publish_execution.assert_not_awaited()

    pending_s.last_seen_cum_qty = 1.0
    assert (
        ex._defers_unproven_native_cum_jump(advancing_status, pending_s, record_only=False) is False
    )

    order_r = make_order(client_order_id="cid-ro-jump", instrument="BTC-EUR", quantity=1.0)
    pending_r = PendingOrderState(
        request=order_r,
        exchange_order_id="O-RO-JUMP",
        db_order_id=161,
        order_public_id="ord-ro",
        oneshot=True,
    )
    ex.pending_orders["cid-ro-jump"] = pending_r
    ex.client_by_exchange["O-RO-JUMP"] = "cid-ro-jump"
    ex._publish_execution = AsyncMock(return_value=False)

    t0 = ExecutionUpdate(
        order_id="O-RO-JUMP",
        exec_type="trade",
        symbol="BTC-EUR",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.OPEN,
        timestamp=_NOW,
        cum_qty=0.1,
        last_qty=0.1,
        last_price=100.0,
        exec_id="T-RO-0",
        cl_ord_id="cid-ro-jump",
    )
    await ex._process_execution(t0)
    assert pending_r.last_recorded_cum_qty == pytest.approx(0.1)
    assert list(pending_r.unpublished_fills) == ["T-RO-0"]

    t2_jump = replace(t0, exec_id="T-RO-2", cum_qty=1.0, last_qty=0.6, last_price=102.0)
    await ex._process_execution(t2_jump)
    assert pending_r.last_recorded_cum_qty == pytest.approx(0.1)
    assert list(pending_r.unpublished_fills) == ["T-RO-0"]

    t1_consec = replace(t0, exec_id="T-RO-1", cum_qty=0.4, last_qty=0.3, last_price=101.0)
    await ex._process_execution(t1_consec)
    assert pending_r.last_recorded_cum_qty == pytest.approx(0.4)
    assert list(pending_r.unpublished_fills) == ["T-RO-0", "T-RO-1"]
