"""Regression tests for cross-channel durable fill witness replay (#1114)."""

import json
from datetime import UTC
from datetime import datetime
from functools import partial
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest

from snapper.application.portfolio.fill_booking import AmbiguousSpotFinancingError
from snapper.application.trade.fill_aliases import aliases_cover_same_fills
from snapper.application.trade.fill_aliases import require_agreeing_cash_fill_times
from snapper.application.trade.fill_aliases import resolve_live_fill_event
from snapper.application.trade.spot_financing_admission import _dedup_fills
from snapper.application.trade.spot_financing_admission import _replay_fills
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import OrderTypeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.models import VenueEvent
from snapper.data.repository_types import VenueEventRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.contracts import VenueOrderFill
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.executors.base import RecordVenueEventParams
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderRequestData

_WS_TS = datetime(2026, 12, 26, 22, 0, 0, 123456, tzinfo=UTC)
_REST_TS = datetime(2026, 12, 26, 22, 0, 0, 123500, tzinfo=UTC)
_WS_TS_2 = datetime(2026, 12, 26, 22, 0, 1, 222222, tzinfo=UTC)
_REST_TS_2 = datetime(2026, 12, 26, 22, 0, 1, 222200, tzinfo=UTC)
_EXEC_ID = "TABCDE-12345-678901"
_EXEC_ID_2 = "TABCDE-12345-678902"
_TRADE_ID = 108590198
_TRADE_ID_2 = 108590199
_OID = "OABCDE-12345-678901"
_WALLET_ID = "wfd4d7fce5bdf"
_SHARD_KEY = f"kraken.BTC-EUR.live.{_WALLET_ID}"


class _KrakenCrossChannelExecutor(ExchangeExecutorService[KrakenExchangeClient]):
    """Concrete Kraken executor stub for cross-channel fill witness tests."""

    def _create_exchange_client(self) -> KrakenExchangeClient:
        """Return a mock Kraken exchange client."""
        return MagicMock(spec=KrakenExchangeClient)

    def _get_exchange_name(self) -> OrderExchange:
        """Return the Kraken Spot exchange identifier."""
        return ExchangeEnum.KRAKEN


def _make_executor(
    publish_results: list[bool],
) -> tuple[
    _KrakenCrossChannelExecutor,
    list[RecordVenueEventParams],
    list[ExecutionData],
    list[ExecutionData],
]:
    """Build a Kraken executor capturing durable writes, publish attempts, and published fills."""
    executor = _KrakenCrossChannelExecutor(wallet_public_id=_WALLET_ID)
    client = MagicMock(spec=KrakenExchangeClient)
    client.supports_native_order_fills = True
    client.get_native_order_fills = AsyncMock(return_value=None)
    client._log_execution_to_db = AsyncMock(return_value=True)
    executor.exchange_client = client
    recorded: list[RecordVenueEventParams] = []
    attempted: list[ExecutionData] = []
    published: list[ExecutionData] = []
    results = iter(publish_results)

    async def _record(payload: RecordVenueEventParams) -> None:
        recorded.append(payload)

    async def _publish(_topic: str, fill: ExecutionData) -> bool:
        attempted.append(fill)
        ok = next(results)
        if ok:
            published.append(fill)
        return ok

    executor._record_venue_event = AsyncMock(side_effect=_record)
    executor._publish_execution = AsyncMock(side_effect=_publish)
    executor._persist_correlated_fill = AsyncMock(return_value=True)
    executor._remove_filled_order = MagicMock()
    return executor, recorded, attempted, published


def _make_pending(
    cid: str, quantity: float = 0.00006
) -> tuple[OrderRequestData, PendingOrderState]:
    """Create a live Kraken Spot oneshot order request and its pending state."""
    request = OrderRequestData(
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=_WS_TS,
        session_id="s1",
        client_order_id=cid,
        instrument="BTC-EUR",
        exchange=ExchangeEnum.KRAKEN,
        side=TradeSideEnum.BUY,
        order_type=OrderTypeEnum.LIMIT,
        quantity=quantity,
        price=80800.0,
        mode=ExecutionModeEnum.LIVE,
        wallet_public_id=_WALLET_ID,
        strategy_id="oneshot_buy",
    )
    pending = PendingOrderState(request=request, exchange_order_id=_OID, oneshot=True)
    return request, pending


def _make_update(
    cid: str,
    ts: datetime,
    *,
    exec_id: str = _EXEC_ID,
    trade_id: int = _TRADE_ID,
    qty: tuple[float, float] = (0.00006, 0.00006),
) -> ExecutionUpdate:
    """Create one Kraken Spot ExecutionUpdate with the given timestamp and quantities."""
    last_qty, cum_qty = qty
    return ExecutionUpdate(
        order_id=_OID,
        exec_type="trade",
        symbol="BTC-EUR",
        side=OrderSideEnum.BUY,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        order_status=ExchangeOrderStatusEnum.FILLED,
        timestamp=ts,
        cum_qty=cum_qty,
        last_qty=last_qty,
        last_price=80000.0,
        exec_id=exec_id,
        trade_id=trade_id,
        cl_ord_id=cid,
        fees=[ExecutionFeeBreakdown(asset="EUR", quantity=0.0192, quantity_decimal="0.0192")],
        last_qty_decimal=f"{last_qty:.5f}",
        last_price_decimal="80000.0",
        cum_qty_decimal=f"{cum_qty:.5f}",
    )


def _margin_fee_private_read(nominal_fee: str) -> AsyncMock:
    """Build Kraken replies for one margin fill whose conversion funds the fee and loss."""
    time = f"{_REST_TS.timestamp():.6f}"
    order = {
        "descr": {"leverage": "none", "pair": "XBTEUR"},
        "vol_exec": "0.00006",
        "trades": [_EXEC_ID],
    }
    trade = {
        "ordertxid": _OID,
        "pair": "XXBTZEUR",
        "vol": "0.00006",
        "price": "80000.0",
        "cost": "4.8000",
        "fee": nominal_fee,
        "time": time,
        "trade_id": _TRADE_ID,
        "ledgers": ["L1", "L2", "L3"],
    }
    posting = {"refid": _EXEC_ID, "time": time, "subtype": "", "aclass": "currency", "balance": "0"}
    conversion = {**posting, "type": "collateralconversion", "fee": "0"}
    replies = {
        "QueryOrders": {_OID: order},
        "QueryTrades": {_EXEC_ID: trade},
        "QueryLedgers": {
            "L1": {
                **posting,
                "type": "margin",
                "asset": "EURC",
                "amount": "-0.000300",
                "fee": "0.039025",
            },
            "L2": {**conversion, "asset": "XETH", "amount": "-0.0000184466"},
            "L3": {**conversion, "asset": "EURC", "amount": "0.039325"},
        },
    }
    return AsyncMock(side_effect=lambda method, _params: replies[method])


def _venue_row(
    row_id: int,
    cid: str,
    ts: datetime,
    *,
    ids: tuple[str | None, str | None] = (_EXEC_ID, str(_TRADE_ID)),
    qty: tuple[float, float] = (0.00006, 0.00006),
) -> VenueEventRow:
    """Build a durable fill_observed VenueEventRow or live shadow row for witness checks."""
    exec_id, trade_id = ids
    fill_size, cum_size = qty
    return {
        "id": row_id,
        "public_id": f"ve-{row_id}",
        "timestamp": ts,
        "session_id": "s1",
        "sequence_id": row_id,
        "event_type": "fill_observed",
        "shard_key": _SHARD_KEY,
        "command_public_id": "cmd-1",
        "exchange": ExchangeEnum.KRAKEN,
        "instrument": "BTC-EUR",
        "mode": ExecutionModeEnum.LIVE,
        "exchange_order_id": _OID,
        "client_order_id": cid,
        "venue_client_id": cid,
        "side": "buy",
        "status": "filled",
        "fill_price": 80000.0,
        "fill_size": fill_size,
        "cum_fill_size": cum_size,
        "fee": 0.0192,
        "fee_asset": "EUR",
        "exec_id": exec_id,
        "trade_id": trade_id,
        "error": None,
        "payload_json": '[{"asset":"EUR","quantity":"0.0192"}]',
        "venue_timestamp": ts,
        "received_at": ts,
        "wallet_public_id": _WALLET_ID,
        "spot_financing": "spot",
    }


def _orm_venue_event(row_id: int, cid: str, ts: datetime) -> VenueEvent:
    """Build an ORM VenueEvent row for spot_financing_admission regression checks."""
    return VenueEvent(
        id=row_id,
        public_id=f"ve-{row_id}",
        timestamp=ts,
        session_id="s1",
        sequence_id=row_id,
        event_type="fill_observed",
        shard_key=_SHARD_KEY,
        command_public_id="cmd-1",
        exchange=ExchangeEnum.KRAKEN,
        instrument="BTC-EUR",
        mode=ExecutionModeEnum.LIVE,
        exchange_order_id=_OID,
        client_order_id=cid,
        venue_client_id=cid,
        side="buy",
        status="filled",
        fill_price=80000.0,
        fill_size=0.00006,
        cum_fill_size=0.00006,
        fee=0.0192,
        fee_asset="EUR",
        exec_id=_EXEC_ID,
        trade_id=str(_TRADE_ID),
        payload_json='[{"asset":"EUR","quantity":"0.0192"}]',
        venue_timestamp=ts,
        received_at=ts,
        wallet_public_id=_WALLET_ID,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("first_ts", "second_ts", "seeded_restart"),
    [
        pytest.param(_WS_TS, _REST_TS, False, id="in-process-ws-then-rest"),
        pytest.param(_REST_TS, _WS_TS, False, id="in-process-rest-then-ws"),
        pytest.param(_WS_TS, _REST_TS, True, id="post-restart-ws-then-rest"),
        pytest.param(_REST_TS, _WS_TS, True, id="post-restart-rest-then-ws"),
    ],
)
async def test_cross_channel_redelivery_replays_durable_witness_timestamp(
    first_ts: datetime,
    second_ts: datetime,
    seeded_restart: bool,
) -> None:
    """Replay the queued durable witness instead of publishing a mismatched cross-channel frame.

    Given: A fill persisted under the first channel's timestamp (either queued in-process after
        a publish failure or seeded from venue_events after a restart),
    When: The other channel delivers the same exec_id with a differently rounded timestamp,
    Then: The executor publishes the durable witness timestamp without writing a duplicate
        fill_observed row, and resolve_live_fill_event resolves the live shadow cleanly.
    """
    cid = str(uuid7())
    durable_row = _venue_row(1, cid, first_ts)
    if seeded_restart:
        executor, recorded, _, published = _make_executor([True])
        request, pending = _make_pending(cid)
        executor.pending_orders[cid] = pending
        executor._seed_unpublished_fills(pending, [durable_row])
        pending.last_recorded_cum_qty = 0.00006
    else:
        executor, recorded, _, published = _make_executor([False, True])
        request, pending = _make_pending(cid)
        executor.pending_orders[cid] = pending
        await executor._book_correlated_fill(
            _make_update(cid, first_ts), _OID, cid, request, ExchangeEnum.KRAKEN
        )
        assert len(recorded) == 1
        assert recorded[0]["venue_timestamp"] == first_ts
        assert published == []
        assert _EXEC_ID in pending.unpublished_fills

    await executor._book_correlated_fill(
        _make_update(cid, second_ts), _OID, cid, request, ExchangeEnum.KRAKEN
    )

    assert len(recorded) == (0 if seeded_restart else 1)
    assert len(published) == 1
    assert published[0].trade_id == _EXEC_ID
    assert published[0].executed_at == first_ts
    assert pending.unpublished_fills == {}
    live_shadow = _venue_row(0, cid, published[0].executed_at, ids=(None, _EXEC_ID))
    resolved = resolve_live_fill_event(live_shadow, [durable_row])
    assert resolved == durable_row


@pytest.mark.asyncio
async def test_native_reconcile_replays_ws_durable_witness_when_ws_publish_failed_mid_fetch() -> (
    None
):
    """Preserve WS durable timestamp when REST native reconciliation replays the same fill.

    Given: A Kraken Spot WS fill (.123456) persisted durably while its ZMQ publish failed
        during an in-flight REST native order-fills lookup returning .123500,
    When: _reconcile_native_order_fills acquires fill_lock and replays the REST fill,
    Then: The published ExecutionData carries the durable WS timestamp (.123456), no second
        fill_observed row is recorded, and resolve_live_fill_event succeeds.
    """
    cid = str(uuid7())
    executor, recorded, _, published = _make_executor([False, True])
    request, pending = _make_pending(cid)
    executor.pending_orders[cid] = pending

    await executor._book_correlated_fill(
        _make_update(cid, _WS_TS), _OID, cid, request, ExchangeEnum.KRAKEN
    )
    assert len(recorded) == 1
    assert published == []

    rest_fill = VenueOrderFill(
        exec_id=_EXEC_ID,
        order_id=_OID,
        price=80000.0,
        size=0.00006,
        timestamp=_REST_TS,
        trade_id=_TRADE_ID,
        fees=(ExecutionFeeBreakdown(asset="EUR", quantity=0.0192, quantity_decimal="0.0192"),),
        price_decimal="80000.0",
        size_decimal="0.00006",
    )
    assert executor.exchange_client is not None
    executor.exchange_client.get_native_order_fills = AsyncMock(return_value=[rest_fill])
    snapshot = ExchangeOrderSnapshot(
        id=_OID,
        client_order_id=cid,
        symbol="BTC-EUR",
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        status=ExchangeOrderStatusEnum.CLOSED,
        amount=0.00006,
        filled=0.00006,
        remaining=0.0,
        price=80800.0,
        timestamp=_REST_TS.timestamp(),
        average_price=80000.0,
    )

    result = await executor._reconcile_native_order_fills(
        ExchangeEnum.KRAKEN, _OID, pending, snapshot
    )

    assert result == "emitted"
    assert len(recorded) == 1
    assert len(published) == 1
    assert published[0].executed_at == _WS_TS
    durable_row = _venue_row(1, cid, _WS_TS)
    live_shadow = _venue_row(0, cid, published[0].executed_at, ids=(None, _EXEC_ID))
    assert resolve_live_fill_event(live_shadow, [durable_row]) == durable_row


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ws_first", [pytest.param(True, id="ws-first"), pytest.param(False, id="rest-first")]
)
async def test_margin_fee_booking_is_stable_across_ws_and_rest_repeats(ws_first: bool) -> None:
    """Book one margin fill with the venue's exact nominal quote fee in either order.

    Given: The WS fee is nominal EUR and private REST shows its rounded EURC debit
        with a conversion funding both the debit and the settlement loss.
    When: WS and REST deliver the same execution in both arrival orders and repeat it.
    Then: The first arrival yields one durable fill and one publication in nominal EUR.

    Args:
        ws_first: Whether the WS frame precedes the first REST lookup.
    """
    cid = str(uuid7())
    executor, recorded, attempted, published = _make_executor([True])
    request, pending = _make_pending(cid)
    request.strategy_id = "margin_close"
    request.leverage = 3
    request.reduce_only = True
    pending.oneshot = False
    executor.pending_orders[cid] = pending
    executor.client_by_exchange[_OID] = cid

    nominal_fee = "0.0390245"
    fee = float(nominal_fee)
    ws = _make_update(cid, _WS_TS)
    ws.margin = True
    ws.reduce_only = True
    ws.fees = [ExecutionFeeBreakdown(asset="EUR", quantity=fee, quantity_decimal=nominal_fee)]
    private_read = _margin_fee_private_read(nominal_fee)
    aliases = {"XBTEUR": "BTC-EUR", "XXBTZEUR": "BTC-EUR"}
    client = executor.exchange_client
    assert client is not None
    client._read_oneshot_private_result = private_read
    client._oneshot_currency_code = MagicMock(
        side_effect=lambda asset: "ETH" if asset == "XETH" else asset
    )
    client._resolve_oneshot_open_order_pair = MagicMock(side_effect=aliases.get)
    client.get_native_order_fills = AsyncMock(
        side_effect=partial(KrakenExchangeClient.get_native_order_fills, client)
    )
    snapshot = ExchangeOrderSnapshot(
        id=_OID,
        client_order_id=cid,
        symbol=request.instrument,
        side=OrderSideEnum.BUY,
        type=ExchangeOrderTypeEnum.LIMIT,
        status=ExchangeOrderStatusEnum.CLOSED,
        amount=request.quantity,
        filled=request.quantity,
        remaining=0.0,
        price=request.price,
        timestamp=_REST_TS.timestamp(),
        average_price=80000.0,
    )

    if ws_first:
        await executor._process_execution(ws)
        assert len(published) == 1
        private_read.assert_not_awaited()
    result = await executor._reconcile_native_order_fills(
        ExchangeEnum.KRAKEN, _OID, pending, snapshot
    )
    assert result == "emitted"
    await executor._process_execution(ws)
    await executor._process_execution(ws)
    result = await executor._reconcile_native_order_fills(
        ExchangeEnum.KRAKEN, _OID, pending, snapshot
    )
    assert result == "emitted"

    assert private_read.await_count == 6
    (row,) = recorded
    (fill,) = published
    assert attempted == published
    assert row["event_type"] == "fill_observed"
    assert row["exec_id"] == fill.trade_id == _EXEC_ID
    assert row["venue_timestamp"] == fill.executed_at == (_WS_TS if ws_first else _REST_TS)
    assert row["fee"] == fill.fee == fee
    assert row["fee_asset"] == fill.fee_asset == "EUR"
    payload = row["payload_json"]
    assert isinstance(payload, str)
    assert json.loads(payload) == [{"asset": "EUR", "quantity": nominal_fee}]


@pytest.mark.asyncio
async def test_non_head_cross_channel_match_drains_both_durable_witnesses() -> None:
    """Drain queued F1 and F2 from durable state when cross-channel F2 arrives after publish heals.

    Given: Two WS partial fills F1 (.123456) and F2 (.222222) queued unpublished while ZMQ was
        down,
    When: Publication heals and REST delivers F2 with a rounded timestamp (.222200),
    Then: Both F1 and F2 publish with their original durable WS timestamps, no duplicate
        fill_observed row is written, and both pass resolve_live_fill_event.
    """
    cid = str(uuid7())
    executor, recorded, _, published = _make_executor([False, False, True, True])
    executor._persist_correlated_fill = AsyncMock(return_value=False)
    request, pending = _make_pending(cid, quantity=0.00010)
    executor.pending_orders[cid] = pending

    ws_f1 = _make_update(cid, _WS_TS, exec_id=_EXEC_ID, trade_id=_TRADE_ID, qty=(0.00004, 0.00004))
    ws_f2 = _make_update(
        cid, _WS_TS_2, exec_id=_EXEC_ID_2, trade_id=_TRADE_ID_2, qty=(0.00006, 0.00010)
    )
    rest_f2 = _make_update(
        cid, _REST_TS_2, exec_id=_EXEC_ID_2, trade_id=_TRADE_ID_2, qty=(0.00006, 0.00010)
    )

    await executor._book_correlated_fill(ws_f1, _OID, cid, request, ExchangeEnum.KRAKEN)
    await executor._book_correlated_fill(ws_f2, _OID, cid, request, ExchangeEnum.KRAKEN)
    assert list(pending.unpublished_fills) == [_EXEC_ID, _EXEC_ID_2]
    assert len(recorded) == 2

    await executor._book_correlated_fill(rest_f2, _OID, cid, request, ExchangeEnum.KRAKEN)

    assert len(recorded) == 2
    assert [(fill.trade_id, fill.executed_at) for fill in published] == [
        (_EXEC_ID, _WS_TS),
        (_EXEC_ID_2, _WS_TS_2),
    ]
    assert pending.unpublished_fills == {}
    durable_rows = [
        _venue_row(1, cid, _WS_TS, ids=(_EXEC_ID, str(_TRADE_ID)), qty=(0.00004, 0.00004)),
        _venue_row(2, cid, _WS_TS_2, ids=(_EXEC_ID_2, str(_TRADE_ID_2)), qty=(0.00006, 0.00010)),
    ]
    shadow_1 = _venue_row(
        0, cid, published[0].executed_at, ids=(None, _EXEC_ID), qty=(0.00004, 0.00004)
    )
    shadow_2 = _venue_row(
        0, cid, published[1].executed_at, ids=(None, _EXEC_ID_2), qty=(0.00006, 0.00010)
    )
    assert resolve_live_fill_event(shadow_1, durable_rows) == durable_rows[0]
    assert resolve_live_fill_event(shadow_2, durable_rows) == durable_rows[1]


@pytest.mark.asyncio
async def test_failed_retry_on_matching_head_never_falls_through_to_incoming_frame() -> None:
    """Keep retrying only the queued durable entry when publication still fails.

    Given: WS fill T1 (.123456) failed to publish and remains head of unpublished_fills,
    When: REST T1 (.123500) arrives while publish returns False again, then arrives once more
        after publish recovers,
    Then: Every publish attempt carries the durable WS timestamp (.123456), never .123500, and
        only one fill_observed row is ever written.
    """
    cid = str(uuid7())
    executor, recorded, attempted, published = _make_executor([False, False, True])
    request, pending = _make_pending(cid)
    executor.pending_orders[cid] = pending

    await executor._book_correlated_fill(
        _make_update(cid, _WS_TS), _OID, cid, request, ExchangeEnum.KRAKEN
    )
    await executor._book_correlated_fill(
        _make_update(cid, _REST_TS), _OID, cid, request, ExchangeEnum.KRAKEN
    )
    assert _EXEC_ID in pending.unpublished_fills
    assert published == []

    await executor._book_correlated_fill(
        _make_update(cid, _REST_TS), _OID, cid, request, ExchangeEnum.KRAKEN
    )

    assert len(recorded) == 1
    assert [fill.executed_at for fill in attempted] == [_WS_TS, _WS_TS, _WS_TS]
    assert [fill.executed_at for fill in published] == [_WS_TS]
    assert pending.unpublished_fills == {}


@pytest.mark.asyncio
async def test_recon_frame_respects_queued_head_identity() -> None:
    """Skip a recon frame behind a distinct queued fill, but replay a matching queued recon head.

    Given: First a native fill T1 queued unpublished while a synthetic recon frame arrives,
        and second a synthetic recon fill itself queued unpublished when re-delivered with
        a different timestamp,
    When: _book_correlated_fill handles each recon frame under fill_lock,
    Then: The mismatched recon frame returns immediately without publishing, while the
        matching recon frame replays its durable queued timestamp.
    """
    cid_skip = str(uuid7())
    ex_skip, rec_skip, att_skip, pub_skip = _make_executor([False])
    req_skip, pend_skip = _make_pending(cid_skip)
    ex_skip.pending_orders[cid_skip] = pend_skip
    await ex_skip._book_correlated_fill(
        _make_update(cid_skip, _WS_TS), _OID, cid_skip, req_skip, ExchangeEnum.KRAKEN
    )
    await ex_skip._book_correlated_fill(
        _make_update(cid_skip, _REST_TS, exec_id=f"recon-{_OID}-c0.00006"),
        _OID,
        cid_skip,
        req_skip,
        ExchangeEnum.KRAKEN,
    )
    assert len(rec_skip) == 1
    assert len(att_skip) == 1
    assert pub_skip == []

    cid_match = str(uuid7())
    recon_id = f"recon-{_OID}-c0.00006"
    ex_match, rec_match, _, pub_match = _make_executor([False, True])
    req_match, pend_match = _make_pending(cid_match)
    ex_match.pending_orders[cid_match] = pend_match
    await ex_match._book_correlated_fill(
        _make_update(cid_match, _WS_TS, exec_id=recon_id),
        _OID,
        cid_match,
        req_match,
        ExchangeEnum.KRAKEN,
    )
    await ex_match._book_correlated_fill(
        _make_update(cid_match, _REST_TS, exec_id=recon_id),
        _OID,
        cid_match,
        req_match,
        ExchangeEnum.KRAKEN,
    )
    assert len(rec_match) == 1
    assert [fill.executed_at for fill in pub_match] == [_WS_TS]
    assert pend_match.unpublished_fills == {}


@pytest.mark.asyncio
async def test_clean_publish_skips_rest_and_contradictory_durable_rows_still_fail_closed() -> None:
    """Confirm clean WS publish skips REST and contradictory durable rows remain rejected.

    Given: First a clean WS publish followed by REST fill selection with a different timestamp,
        and second two synthetic durable fill_observed rows with disagreeing timestamps,
    When: _select_unmatched_venue_fills and all downstream cash/alias verifiers run,
    Then: Clean WS publish leaves zero unmatched REST fills, while contradictory durable rows
        continue to fail closed across every witness check.
    """
    cid = str(uuid7())
    executor, recorded, _, published = _make_executor([True])
    request, pending = _make_pending(cid)
    executor.pending_orders[cid] = pending

    await executor._book_correlated_fill(
        _make_update(cid, _WS_TS), _OID, cid, request, ExchangeEnum.KRAKEN
    )
    assert len(recorded) == 1
    assert [fill.executed_at for fill in published] == [_WS_TS]
    rest_fill = VenueOrderFill(
        exec_id=_EXEC_ID,
        order_id=_OID,
        price=80000.0,
        size=0.00006,
        timestamp=_REST_TS,
        trade_id=_TRADE_ID,
        fees=(ExecutionFeeBreakdown(asset="EUR", quantity=0.0192, quantity_decimal="0.0192"),),
    )
    assert executor._select_unmatched_venue_fills(_OID, pending, [rest_fill], 0.00006) == []

    rest_row = _venue_row(1, cid, _REST_TS)
    ws_row = _venue_row(2, cid, _WS_TS)
    with pytest.raises(
        AmbiguousSpotFinancingError, match="Cash fill observations disagree on execution time"
    ):
        require_agreeing_cash_fill_times([rest_row, ws_row])
    with pytest.raises(
        AmbiguousSpotFinancingError, match="Cash fill observations disagree on execution time"
    ):
        _dedup_fills([_orm_venue_event(1, cid, _REST_TS), _orm_venue_event(2, cid, _WS_TS)])
    qty, state = _replay_fills(
        [_orm_venue_event(1, cid, _REST_TS), _orm_venue_event(2, cid, _WS_TS)],
        [],
        (_WALLET_ID, ExchangeEnum.KRAKEN, "BTC-EUR", ExecutionModeEnum.LIVE),
    )
    assert (qty, state) == (0.0, "conflict")
    assert aliases_cover_same_fills({_EXEC_ID}, {_EXEC_ID}, [rest_row, ws_row]) is False
    with pytest.raises(ValueError, match="ambiguous execution alias"):
        resolve_live_fill_event(ws_row, [rest_row, ws_row])
