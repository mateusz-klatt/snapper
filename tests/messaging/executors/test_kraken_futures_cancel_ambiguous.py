"""Offline adapter-to-executor regressions for status-free Kraken Futures cancel replies (#1181)."""

from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderEventEnum
from snapper.messaging.schemas.data import OrderCancelData
from tests.messaging.executors.test_executor_fill_recovery_witnesses import (
    _setup_native_futures_reconcile_executor,
)


@pytest.fixture(autouse=True)
def _map_btc_perp_symbol() -> Iterator[None]:
    """Map the Kraken Futures BTC perpetual wire symbol without touching a database."""
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures."
        "kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        yield


def _cancel_command() -> OrderCancelData:
    """Build a Kraken Futures cancel command matching the native witness order."""
    return OrderCancelData(
        session_id="s1",
        sequence_id=2,
        public_id="cancel-fut-1",
        timestamp=datetime.now(UTC),
        exchange=ExchangeEnum.KRAKEN_FUTURES,
        instrument="BTC-USD-PERP",
        exchange_order_id="ex-1",
        client_order_id="c1",
    )


def _status_reply(status: str) -> dict[str, object]:
    """Build a Kraken Futures get_orders_status reply for the tracked witness order."""
    return {
        "result": "success",
        "orders": [
            {
                "status": status,
                "order": {
                    "orderId": "ex-1",
                    "cliOrdId": "c1",
                    "symbol": "PF_XBTUSD",
                    "side": "buy",
                    "type": "lmt",
                    "quantity": 2.0,
                    "filled": 0.0,
                    "limitPrice": 100.0,
                },
            }
        ],
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "cancel_reply",
    [
        pytest.param({"result": "success", "cancelStatus": {}}, id="success-empty-cancel-status"),
        pytest.param({"cancelStatus": {}}, id="empty-cancel-status"),
        pytest.param({}, id="empty-envelope"),
    ],
)
async def test_status_free_cancel_confirmed_by_read_back_publishes_cancelled(
    cancel_reply: dict[str, object],
) -> None:
    """Confirm a status-free cancel reply via identity-validated read-back.

    Given: A live tracked Kraken Futures order whose cancel reply omits status while
        get_orders_status returns a matching cancelled order snapshot.
    When: The executor processes one cancel request through the native adapter.
    Then: cancel_order is dispatched once, read-back runs once, CANCELLED is published,
        and order tracking retires cleanly.
    """
    executor, client, _, _, _ = _setup_native_futures_reconcile_executor()
    library = MagicMock()
    library.cancel_order.return_value = cancel_reply
    library.get_orders_status.return_value = _status_reply("cancelled")
    client._trade_client = library
    publish = AsyncMock()
    executor._publish_cancel_event = publish
    cancel = _cancel_command()

    await executor._process_cancel(cancel)

    library.cancel_order.assert_called_once_with(order_id="ex-1")
    library.get_orders_status.assert_called_once_with(orderIds=["ex-1"])
    publish.assert_awaited_once()
    assert publish.call_args.args[:2] == (cancel, OrderEventEnum.CANCELLED)
    assert executor.pending_orders == {}
    assert executor.client_by_exchange == {}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "cancel_reply",
    [
        pytest.param({"result": "success", "cancelStatus": {}}, id="success-empty-cancel-status"),
        pytest.param({"cancelStatus": {}}, id="empty-cancel-status"),
        pytest.param({}, id="empty-envelope"),
    ],
)
async def test_status_free_cancel_failed_read_back_publishes_unknown_and_keeps_correlation(
    cancel_reply: dict[str, object],
) -> None:
    """Publish UNKNOWN and retain order correlation when status-free read-back fails.

    Given: A live tracked Kraken Futures order whose cancel reply omits status and
        whose get_orders_status read-back fails after cancel dispatch.
    When: The executor processes the cancel through the native adapter.
    Then: cancel_order is dispatched once, UNKNOWN (never REJECTED) is published, and
        both pending_orders and client_by_exchange retain correlation for reconciliation.
    """
    executor, client, _, pending, _ = _setup_native_futures_reconcile_executor()
    library = MagicMock()
    library.cancel_order.return_value = cancel_reply
    library.get_orders_status.side_effect = ConnectionError("status endpoint offline")
    client._trade_client = library
    publish = AsyncMock()
    executor._publish_cancel_event = publish
    cancel = _cancel_command()

    await executor._process_cancel(cancel)

    library.cancel_order.assert_called_once_with(order_id="ex-1")
    publish.assert_awaited_once()
    assert publish.call_args.args[:2] == (cancel, OrderEventEnum.UNKNOWN)
    reason = str(publish.call_args.kwargs.get("reason", ""))
    assert "cancel reply carried no status" in reason
    assert "read-back failed" in reason
    assert executor.pending_orders == {"c1": pending}
    assert executor.client_by_exchange == {"ex-1": "c1"}


@pytest.mark.asyncio
async def test_status_free_cancel_inconclusive_open_read_back_publishes_unknown() -> None:
    """Publish UNKNOWN and preserve correlation if executor retry read-back sees OPEN.

    Given: A status-free cancel reply whose adapter read-back fails transiently and whose
        executor read-back subsequently observes the order still OPEN.
    When: The executor processes the cancel through the native adapter.
    Then: cancel_order is dispatched once, UNKNOWN is published with the open status
        reason, and order correlation remains intact.
    """
    executor, client, _, pending, _ = _setup_native_futures_reconcile_executor()
    library = MagicMock()
    library.cancel_order.return_value = {"result": "success", "cancelStatus": {}}
    library.get_orders_status.side_effect = [
        ConnectionError("transient timeout"),
        _status_reply("untouched"),
    ]
    client._trade_client = library
    publish = AsyncMock()
    executor._publish_cancel_event = publish
    cancel = _cancel_command()

    await executor._process_cancel(cancel)

    library.cancel_order.assert_called_once_with(order_id="ex-1")
    assert library.get_orders_status.call_count == 2
    publish.assert_awaited_once()
    assert publish.call_args.args[:2] == (cancel, OrderEventEnum.UNKNOWN)
    reason = str(publish.call_args.kwargs.get("reason", ""))
    assert "cancel reply carried no status" in reason
    assert "read-back status: open" in reason
    assert executor.pending_orders == {"c1": pending}
    assert executor.client_by_exchange == {"ex-1": "c1"}


@pytest.mark.asyncio
async def test_explicit_venue_cancel_refusal_keeps_rejected_outcome() -> None:
    """Preserve REJECTED when cancel dispatch itself fails with an explicit refusal.

    Given: A live tracked Kraken Futures order where trade_client.cancel_order itself
        raises an explicit venue refusal while the order remains OPEN.
    When: The executor processes the cancel.
    Then: cancel_order is dispatched once and REJECTED is published.
    """
    executor, client, _, pending, _ = _setup_native_futures_reconcile_executor()
    library = MagicMock()
    library.cancel_order.side_effect = RuntimeError("cannotCancel")
    library.get_orders_status.return_value = _status_reply("untouched")
    client._trade_client = library
    publish = AsyncMock()
    executor._publish_cancel_event = publish
    cancel = _cancel_command()

    await executor._process_cancel(cancel)

    library.cancel_order.assert_called_once_with(order_id="ex-1")
    publish.assert_awaited_once_with(cancel, OrderEventEnum.REJECTED)
    assert executor.pending_orders == {"c1": pending}
    assert executor.client_by_exchange == {"ex-1": "c1"}


@pytest.mark.asyncio
async def test_orderless_not_found_cancel_preserves_indeterminate_semantics() -> None:
    """Keep orderless notFound cancel replies out of fabricated CANCELLED outcomes.

    Given: A Kraken Futures cancel reply with status notFound and a failing read-back.
    When: The executor processes the cancel through the native adapter.
    Then: cancel_order is dispatched once, CANCELLED is never fabricated, and order
        correlation remains preserved for reconciliation.
    """
    executor, client, _, pending, _ = _setup_native_futures_reconcile_executor()
    library = MagicMock()
    library.cancel_order.return_value = {
        "result": "success",
        "cancelStatus": {"status": "notFound"},
    }
    library.get_orders_status.side_effect = ConnectionError("read-back failed")
    client._trade_client = library
    publish = AsyncMock()
    executor._publish_cancel_event = publish
    cancel = _cancel_command()

    await executor._process_cancel(cancel)

    library.cancel_order.assert_called_once_with(order_id="ex-1")
    library.get_orders_status.assert_called_once_with(orderIds=["ex-1"])
    publish.assert_awaited_once()
    assert publish.call_args.args[:2] == (cancel, OrderEventEnum.REJECTED)
    assert executor.pending_orders == {"c1": pending}
    assert executor.client_by_exchange == {"ex-1": "c1"}
