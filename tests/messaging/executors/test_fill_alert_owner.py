"""Verify final-fill alert ownership across the executor's serialized event boundary."""

from unittest.mock import AsyncMock

import pytest

from snapper.application.notify.rules.order_fill_full import OrderFillFullRule
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.schemas.data import ExecutionData
from tests.messaging.executors.test_executor_base import _kraken_fee_executor
from tests.messaging.executors.test_executor_base import _kraken_fee_stream
from tests.messaging.executors.test_executor_base import make_order

_AUTHOR = "00000000-0000-7000-8000-000000000001"
_OPERATOR = "00000000-0000-7000-8000-000000000002"
_WALLET = "00000000-0000-7000-8000-000000000003"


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
    repo = AsyncMock(spec=SQLAlchemyRepository)
    repo.get_instrument_public_id_by_symbol.return_value = None
    alerts = await OrderFillFullRule().evaluate(topic, fill.publish_to(topic), repo, fill.timestamp)

    assert [row["user_public_id"] for row in alerts] == recipients
    assert fill.user_public_id == author
    for row in alerts:
        assert row["alert_type"] == "order_fill_full"
        assert row["wallet_public_id"] == _WALLET
        assert row["operator_public_id"] == _OPERATOR
        assert row["dedup_key"] == f"order_fill_full.{order.client_order_id}"
