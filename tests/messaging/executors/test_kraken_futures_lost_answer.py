"""What becomes of a futures order whose answer or end got lost (snapper#975)."""

import time
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderEventEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.implementations import kraken_futures
from snapper.messaging.executors import base as executor_base
from snapper.messaging.executors.kraken_futures import KrakenFuturesOrderExecutor
from tests.messaging.executors.test_executor_base import make_order
from tests.messaging.executors.test_executor_fill_recovery_witnesses import (
    _setup_native_futures_reconcile_executor,
)

_LOST = AmbiguousOrderSubmitError("c1", "BTC-USD-PERP", "answer lost")


@pytest.fixture(autouse=True)
def _without_pauses(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Ask Kraken again at once, and name the contract without a database."""
    monkeypatch.setattr(executor_base, "_AMBIGUOUS_VERIFY_DELAYS_RESPONSE_LOST_S", (0.0, 0.0, 0.0))
    with patch(
        "snapper.infrastructure.exchanges.implementations.kraken_futures.kraken_futures_ws_to_native",
        return_value="BTC-USD-PERP",
    ):
        yield


def _fills(*sizes: float) -> dict[str, list[dict[str, object]]]:
    """Return Kraken's list of fills for the order, two minutes old."""
    at = (datetime.now(UTC) - timedelta(minutes=2)).isoformat()
    return {
        "fills": [
            {
                "fill_id": f"fill-{number}",
                "order_id": "ex-1",
                "cliOrdId": "c1",
                "symbol": "PF_XBTUSD",
                "side": "buy",
                "size": size,
                "price": 99.0 + number,
                "fillTime": at,
                "fillType": "taker",
            }
            for number, size in enumerate(sizes)
        ]
    }


@pytest.mark.parametrize("sizes", [(1.5, 0.5), (1.5,)], ids=["filled", "part"])
@pytest.mark.parametrize("answered", [True, False], ids=["answered", "answer-lost"])
async def test_executed_order_is_booked_although_kraken_no_longer_lists_it(
    sizes: tuple[float, ...], answered: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Book what was executed, and never call such an order rejected.

    Given: An order for 2.0 that ended two minutes ago, with all or a part of it filled. No
        report of it arrived, and maybe the answer to the order got lost as well.
    When: The executor looks for the order and then for its end.
    Then: The filled quantity is booked at the price that was paid, and the order is over. If
        only a part was filled, the order waits until a second read finds the same part.
    """
    executor, client, order, pending, ledger = _setup_native_futures_reconcile_executor()
    library = MagicMock()
    library.get_orders_status.return_value = {"orders": []}
    library.get_fills.return_value = _fills(*sizes)
    client._trade_client = library
    client._log_order_to_db = AsyncMock(return_value=(7, "pub-c1"))
    if not answered:
        pending.exchange_order_id = None
        executor.client_by_exchange.clear()
        await executor._handle_ambiguous_submit(order, _LOST)
    assert pending.exchange_order_id == "ex-1"
    assert executor.pending_orders == {"c1": pending}
    reconcile = executor._reconcile_disappeared_order
    if len(sizes) == 1:
        await reconcile(ExchangeEnum.KRAKEN_FUTURES, "ex-1", pending)
        assert (ledger, executor.pending_orders) == ([], {"c1": pending})
        monkeypatch.setattr(kraken_futures, "_PARTIAL_END_AFTER_S", 0.0)
    assert await reconcile(ExchangeEnum.KRAKEN_FUTURES, "ex-1", pending)
    assert sum(fill.last_size for fill in ledger) == pytest.approx(sum(sizes))
    paid = sum(size * (99.0 + number) for number, size in enumerate(sizes))
    assert sum(fill.last_size * fill.last_price for fill in ledger) == pytest.approx(paid)
    assert executor.pending_orders == {}
    events = [call.args[1] for call in executor._publish_order_status.await_args_list]
    assert OrderEventEnum.REJECTED not in events and OrderEventEnum.UNKNOWN not in events


@pytest.mark.parametrize("reduce_only", [False, True], ids=["can-open", "reduce-only"])
async def test_absent_order_waits_for_its_time_limit(reduce_only: bool) -> None:
    """Reject an order without an answer only when Kraken can't accept it any more.

    Given: An order whose answer got lost, and which Kraken doesn't know.
    When: The lookups right after it have ended.
    Then: An order that can open a position stays unknown for a minute, the thirty seconds of
        its time limit and thirty more for a wrong clock. A reduce-only order has no time
        limit and can be repeated without harm, so it's rejected at once.
    """
    with patch.object(executor_base, "get_settings", return_value=MagicMock(db_url="sqlite://")):
        executor = KrakenFuturesOrderExecutor()
    executor.exchange_client = AsyncMock(find_order_by_client_id=AsyncMock(return_value=None))
    reject = AsyncMock(return_value=True)
    unknown = AsyncMock()
    order = make_order(client_order_id="c1", instrument="BTC-USD-PERP", reduce_only=reduce_only)
    with (
        patch.object(executor, "_reject_verified_absent_order", reject),
        patch.object(executor, "_record_submit_unknown", AsyncMock()),
        patch.object(executor, "_publish_unknown_until_confirmed", unknown),
    ):
        await executor._handle_ambiguous_submit(order, _LOST)
    assert (reject.await_count, unknown.await_count) == ((1, 0) if reduce_only else (0, 1))
    wait_s = executor.pending_orders["c1"].acceptable_until - time.monotonic()
    assert wait_s == pytest.approx(0.0 if reduce_only else 60.0, abs=5.0)
