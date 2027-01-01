"""Commands that arrived while an executor waited for its venue."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest

from snapper.core.types import OrderEventEnum
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.messaging.executors import base
from snapper.messaging.executors.kraken_futures import KrakenFuturesOrderExecutor
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderRequestData
from tests.helpers.command_socket import CommandSocket
from tests.helpers.command_socket import command_frame
from tests.helpers.command_socket import handle_commands

_WALLET = "11111111-1111-4111-8111-111111111111"
_SESSION = "33333333-3333-4333-8333-333333333333"
_CONTRACT = "ETH-USD-PERP"


def _submit(name: str, age: timedelta, *, reduce_only: bool = False) -> OrderRequestData:
    """Build an order whose signal has this age when the executor sees it."""
    now = datetime.now(UTC)
    return OrderRequestData(
        session_id=_SESSION,
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=now,
        strategy_id="manual",
        exchange="kraken_futures",
        instrument=_CONTRACT,
        mode="live",
        side="buy",
        quantity=0.01,
        client_order_id=name,
        order_type="market",
        reduce_only=reduce_only,
        signaled_at=now - age,
        wallet_public_id=_WALLET,
    )


def _cancel(name: str) -> OrderCancelData:
    """Build the cancel of an order that rests at the venue."""
    return OrderCancelData(
        session_id=_SESSION,
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        exchange="kraken_futures",
        instrument=_CONTRACT,
        exchange_order_id=f"venue-{name}",
        client_order_id=name,
        wallet_public_id=_WALLET,
    )


async def test_orders_from_a_long_outage_are_refused_and_not_sent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Send nothing into a market that has moved on.

    Given: An outage of ten minutes at the start. An entry came at its beginning, a close in
        the middle, a cancel after that, and another entry five seconds before its end.
    When: The executor works through them with its normal age limit of 30 seconds.
    Then: The first two are reported as rejected, after the venue has shown that it doesn't
        know them. The cancel is carried out, and the last entry goes on to be sent.
    """
    executor = KrakenFuturesOrderExecutor(wallet_public_id=_WALLET)
    executor.settings = MagicMock(trade_command_dispatch_ttl_s=30.0)
    venue = MagicMock(
        spec=KrakenFuturesExchangeClient, find_order_by_client_id=AsyncMock(return_value=None)
    )
    executor.exchange_client = venue
    reported, send, cancel = AsyncMock(return_value=True), AsyncMock(), AsyncMock()
    monkeypatch.setattr(base, "is_tradeable", lambda *_: True)
    for name, double in {
        "_hold_duplicate_or_inconsistent_submit": AsyncMock(return_value=False),
        "_interlock_before_first_submit": AsyncMock(return_value=False),
        "_publish_order_status": reported,
        "_record_venue_event": AsyncMock(),
        "_submit_checked_order": send,
        "_process_cancel": cancel,
    }.items():
        monkeypatch.setattr(executor, name, double)
    waiting = [
        _submit("entry", timedelta(minutes=10)),
        _submit("close", timedelta(minutes=5), reduce_only=True),
        _cancel("resting"),
        _submit("new", timedelta(seconds=5)),
    ]
    await handle_commands(executor, CommandSocket(*map(command_frame, waiting)))
    assert [call.args[0].client_order_id for call in send.await_args_list] == ["new"]
    assert [call.args[0].client_order_id for call in cancel.await_args_list] == ["resting"]
    assert [(call.args[0].client_order_id, call.args[1]) for call in reported.await_args_list] == [
        ("entry", OrderEventEnum.REJECTED),
        ("close", OrderEventEnum.REJECTED),
    ]
    assert [call.args for call in venue.find_order_by_client_id.await_args_list] == [
        ("entry", _CONTRACT),
        ("close", _CONTRACT),
    ]
    venue.create_order.assert_not_called()
