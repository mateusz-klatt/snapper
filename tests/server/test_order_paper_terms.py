"""Order terms must keep their execution context across history and publication."""

from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock

import pytest

from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderEventEnum
from snapper.data.repository_types import OrderRow
from snapper.messaging.executors.paper import PaperOrderExecutor
from snapper.messaging.schemas.data import OrderData


def _paper_row() -> OrderRow:
    """Build a stored order with all three optional requests."""
    now = datetime.now(UTC)
    return {
        "public_id": "paper-order",
        "session_id": "session",
        "sequence_id": 1,
        "timestamp": now,
        "created_at": now,
        "updated_at": None,
        "instrument": "ETH-EUR",
        "exchange": "paper",
        "mode": "paper",
        "client_order_id": "paper-limit",
        "exchange_order_id": "sim-1",
        "side": "buy",
        "order_type": "limit",
        "price": 2000.0,
        "size": 0.01,
        "filled_size": 0.0,
        "average_price": None,
        "status": "open",
        "time_in_force": "GTC",
        "error": None,
        "leverage": 2,
        "post_only": True,
        "reduce_only": True,
        "wallet_public_id": "paper-wallet",
        "operator_public_id": None,
        "plan_public_id": "paper-plan",
    }


@pytest.mark.parametrize(
    ("exchange", "mode", "ignored"),
    [
        ("paper", "paper", ["leverage", "post_only", "reduce_only"]),
        ("kraken", "paper", ["leverage", "post_only", "reduce_only"]),
        ("paper", "live", ["leverage", "post_only", "reduce_only"]),
        ("kraken", "live", []),
    ],
)
def test_history_derives_ignored_requests(exchange: str, mode: str, ignored: list[str]) -> None:
    """Disclose paper economics for either indication of simulated execution.

    Given: Order history that can contain a source venue or a legacy mode.
    When: A record with an untrusted disclosure is decoded for the API.
    Then: The stored terms and execution context alone determine the disclosure.
    """
    row = _paper_row()
    row["exchange"] = exchange
    row["mode"] = mode
    order = OrderData.model_validate({**row, "inert_flags": ["unknown"]})
    assert order.model_dump(mode="json")["inert_flags"] == ignored


def test_history_legacy_order_without_maker_flag() -> None:
    """Avoid inventing missing order terms.

    Given: An older paper order without a recorded maker-only request.
    When: The client reads an ordinary cash order.
    Then: No ignored modifiers are reported.
    """
    row = _paper_row()
    del row["post_only"]
    row["leverage"] = None
    row["reduce_only"] = False
    order = OrderData.model_validate(row)
    assert order.post_only is False
    assert order.inert_flags == []


@pytest.mark.asyncio
async def test_recovered_paper_status_preserves_request_and_disclosure() -> None:
    """Retain the distinction between requested and applied terms on recovery.

    Given: A stored paper limit order with leverage and both flags requested.
    When: The executor rebuilds its request and publishes a status event.
    Then: The transmitted order reports the same ignored terms as REST history.
    """
    row = _paper_row()
    executor = PaperOrderExecutor()
    publisher = AsyncMock()
    executor.msg_publisher = publisher
    executor.running = True
    request = executor._build_recovered_request(row, row["client_order_id"], ExchangeEnum.PAPER)
    assert await executor._publish_order_status(request, OrderEventEnum.ACCEPTED)
    publisher.send.assert_awaited_once()
    event = publisher.send.call_args.args[1]
    assert isinstance(event, OrderData)
    assert event.mode == "paper"
    assert event.leverage == 2
    assert event.post_only and event.reduce_only
    assert event.inert_flags == OrderData.model_validate(row).inert_flags
