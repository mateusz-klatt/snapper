"""Focused witness tests for executor fill-lock holder replacement."""

import asyncio
from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.core.types import OrderExchange
from snapper.core.types import OrderTypeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.messaging.executors import base as base_module
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.schemas.data import ExecutionData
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
    executor.exchange_client._log_order_update_to_db = AsyncMock(return_value=1)
    executor.exchange_client._log_execution_to_db = AsyncMock(return_value=1)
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
