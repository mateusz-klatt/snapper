"""Verify final-fill alert ownership across the executor's serialized event boundary."""

from dataclasses import replace
from unittest.mock import ANY
from unittest.mock import AsyncMock
from unittest.mock import patch

import pytest

from snapper.application.notify.rules.order_fill_full import OrderFillFullRule
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderRequestData
from tests.messaging.executors.test_executor_base import _kraken_fee_executor
from tests.messaging.executors.test_executor_base import _kraken_fee_stream
from tests.messaging.executors.test_executor_base import make_order

_AUTHOR = "00000000-0000-7000-8000-000000000001"
_OPERATOR = "00000000-0000-7000-8000-000000000002"
_WALLET = "00000000-0000-7000-8000-000000000003"


def _command_repo(order: OrderRequestData) -> AsyncMock:
    """Supply the original command terms independently of the reported fill."""
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.get_instrument_public_id_by_symbol.return_value = None
    repo.get_active_create_command_by_client_order_id.return_value = {
        "client_order_id": order.client_order_id,
        "public_id": "command-123",
        "instrument": order.instrument,
        "exchange": order.exchange,
        "side": order.side,
        "wallet_public_id": order.wallet_public_id,
        "operator_public_id": order.operator_public_id,
        "user_public_id": order.user_public_id,
        "exchange_order_id": "ex-1",
        "quantity": order.quantity,
    }
    return repo


@pytest.mark.parametrize(
    ("author", "final", "recipients"),
    [(_AUTHOR, True, [_AUTHOR]), (None, True, []), (_AUTHOR, False, [])],
    ids=["author", "no-author", "partial"],
)
async def test_fill_alert_reaches_only_the_original_order_author(
    author: str | None, final: bool, recipients: list[str]
) -> None:
    """The executor carries the original author through correlation and serialization.

    Given: A tracked Spot request with wallet and operator scope and an optional author.
    When: The executor processes a fill and the alert rule reads its published bytes.
    Then: Only a full fill with an explicit author alerts that user in the original scope.
    """
    order = make_order(
        exchange="kraken", instrument="BTC-EUR", mode="live", wallet_public_id=_WALLET
    ).model_copy(update={"user_public_id": author, "operator_public_id": _OPERATOR})
    executor, _, published, _ = _kraken_fee_executor(order)
    await executor._process_execution(_kraken_fee_stream(order, final=final))

    published.assert_awaited_once()
    topic, fill = published.await_args_list[0].args
    assert isinstance(fill, ExecutionData)
    assert topic == "orders.events.kraken.BTC-EUR.executed"
    repo = _command_repo(order)
    alerts = await OrderFillFullRule().evaluate(topic, fill.publish_to(topic), repo, fill.timestamp)

    assert [row["user_public_id"] for row in alerts] == recipients
    assert fill.user_public_id == author
    for row in alerts:
        assert row["alert_type"] == "order_fill_full"
        assert row["wallet_public_id"] == _WALLET
        assert row["operator_public_id"] == _OPERATOR
        assert row["dedup_key"] == "order_fill_full.command.command-123"


@pytest.mark.parametrize(
    ("venue_status", "quantity"),
    [
        (ExchangeOrderStatusEnum.CANCELED, 0.4),
        (ExchangeOrderStatusEnum.CLOSED, 0.4),
        (ExchangeOrderStatusEnum.PARTIALLY_FILLED, 0.99999999),
    ],
    ids=["canceled-trade", "closed-trade", "one-lot-short"],
)
async def test_terminal_accounting_cannot_alert_on_an_incomplete_fill(
    venue_status: ExchangeOrderStatusEnum, quantity: float
) -> None:
    """Keep terminal bookkeeping separate from a full-fill notification.

    Given: A tracked one-unit Spot order with an explicit author and no held cancel.
    When: A trade is terminal by venue status or within the accounting tolerance.
    Then: The execution retains its filled status but no full-fill alert reaches the author.
    """
    order = make_order(
        exchange="kraken", instrument="BTC-EUR", mode="live", wallet_public_id=_WALLET
    ).model_copy(update={"user_public_id": _AUTHOR, "operator_public_id": _OPERATOR})
    executor, _, published, _ = _kraken_fee_executor(order)
    trade = replace(
        _kraken_fee_stream(order), order_status=venue_status, cum_qty=quantity, last_qty=quantity
    )
    await executor._process_execution(trade)

    published.assert_awaited_once()
    topic, fill = published.await_args_list[0].args
    assert isinstance(fill, ExecutionData)
    assert fill.status == "filled"
    assert fill.size == quantity < order.quantity
    assert ExecutionData.model_validate_json(fill.publish_to(topic)).user_public_id == _AUTHOR
    repo = _command_repo(order)
    alerts = await OrderFillFullRule().evaluate(topic, fill.publish_to(topic), repo, fill.timestamp)
    assert alerts == []


async def test_partial_then_final_alerts_the_original_author_once() -> None:
    """Compare cumulative size with the command across two trades.

    Given: A tracked one-unit order that first fills 0.4 units.
    When: A distinct final trade fills the remaining 0.6 units.
    Then: Both executions keep the author and only the final trade alerts.
    """
    order = make_order(
        exchange="kraken", instrument="BTC-EUR", mode="live", wallet_public_id=_WALLET
    ).model_copy(update={"user_public_id": _AUTHOR, "operator_public_id": _OPERATOR})
    executor, _, published, _ = _kraken_fee_executor(order)
    await executor._process_execution(_kraken_fee_stream(order))
    await executor._process_execution(
        replace(_kraken_fee_stream(order, final=True), exec_id="ws-final", last_qty=0.6)
    )

    assert published.await_count == 2
    repo = _command_repo(order)
    rule = OrderFillFullRule()
    recipients = []
    for call in published.await_args_list:
        topic, fill = call.args
        assert isinstance(fill, ExecutionData)
        assert fill.user_public_id == _AUTHOR
        alerts = await rule.evaluate(topic, fill.publish_to(topic), repo, fill.timestamp)
        recipients.append([row["user_public_id"] for row in alerts])
    assert recipients == [[], [_AUTHOR]]
    repo.get_active_create_command_by_client_order_id.assert_awaited_once_with(
        order.client_order_id, "kraken", fill_alert_scope=ANY
    )


@pytest.mark.parametrize("cum_qty", [None, 1.0], ids=["status-only", "cumulative-only"])
async def test_terminal_replay_keeps_one_durable_alert_key(cum_qty: float | None) -> None:
    """A later terminal frame can repeat a full fill after a failed state write.

    Given: The first fill is published while its terminal update remains pending.
    When: A distinct status frame arrives without an incremental quantity.
    Then: Accounting still sees both events and both alerts identify one command.
    """
    order = make_order(
        exchange="kraken", instrument="BTC-EUR", mode="live", wallet_public_id=_WALLET
    ).model_copy(update={"user_public_id": _AUTHOR, "operator_public_id": _OPERATOR})
    executor, _, published, _ = _kraken_fee_executor(order)
    trade = _kraken_fee_stream(order, final=True)
    terminal = replace(
        trade,
        exec_id="terminal-distinct",
        exec_type="filled",
        last_qty=None,
        cum_qty=cum_qty,
        fees=None,
        fee_usd_equiv=None,
        last_price=None,
    )
    with patch.object(executor, "_persist_correlated_fill", side_effect=[False, True]):
        await executor._process_execution(trade)
        assert order.client_order_id in executor.pending_orders
        await executor._process_execution(terminal)

    assert published.await_count == 2
    repo = _command_repo(order)
    rule = OrderFillFullRule()
    keys = []
    sizes = []
    for call in published.await_args_list:
        topic, fill = call.args
        assert isinstance(fill, ExecutionData)
        sizes.append(fill.last_size)
        (row,) = await rule.evaluate(topic, fill.publish_to(topic), repo, fill.timestamp)
        keys.append(row["dedup_key"])
    assert sizes == [1.0, 0.0]
    assert keys == ["order_fill_full.command.command-123"] * 2
