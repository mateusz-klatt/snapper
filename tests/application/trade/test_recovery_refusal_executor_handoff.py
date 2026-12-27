"""Coordinator-to-executor simulator handoff for Kraken Spot cash sells under recovery refusal."""

from datetime import UTC
from datetime import datetime
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest

import snapper.application.engine.trader as trader_module
from snapper.application.engine.service import compute_shard_key
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.core.live_halt_risk import LIVE_WALLET_EXIT_CONTESTED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXIT_NOT_COVERED
from snapper.data.repository_types import TradeCommandRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import OrderRequestData
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_live_wallet_admission import _wallet_executor
from tests.application.trade.test_live_wallet_admission import wallet_case
from tests.application.trade.test_live_wallet_admission import wallet_clock
from tests.helpers.kraken_account import raw_order

_FIXTURES = (wallet_case, wallet_clock)


def _refusing_coordinator(
    monkeypatch: pytest.MonkeyPatch, wallet_case: WalletCase
) -> tuple[TraderCoordinator, MagicMock]:
    """Create a real coordinator latched in global recovery refusal over the live DB."""
    settings = MagicMock(
        db_url=wallet_case.primary.db_url,
        risk_r_per_trade=0.01,
        risk_max_leverage=2.0,
        risk_max_drawdown=0.15,
    )
    monkeypatch.setattr(trader_module, "get_settings", lambda: settings)
    monkeypatch.setattr(trader_module, "get_repository", lambda _url: wallet_case.primary)
    monkeypatch.setattr(trader_module, "is_tradeable", MagicMock(return_value=True))
    coord = TraderCoordinator()
    publisher = MagicMock(tracker=SequenceTracker(), send=AsyncMock())
    coord.msg_publisher = cast(MessagePublisher, publisher)
    monkeypatch.setattr(coord, "_ensure_instrument", AsyncMock())
    monkeypatch.setattr(coord, "_resolve_instrument_specs", AsyncMock(return_value={}))
    coord._lifetime.workers = [MagicMock()]
    coord._recovery_certification_failed = True
    return coord, publisher


def _dispatched_sell_row(wallet_id: str, request: ExchangeOrderRequest) -> TradeCommandRow:
    """Build the durable trade command row handed to ``TraderCoordinator._outbox_publish``."""
    now = datetime.now(UTC)
    return {
        "public_id": f"cmd-{request.client_order_id}",
        "timestamp": now,
        "session_id": "handoff-session",
        "sequence_id": 1,
        "command_type": "create",
        "shard_key": compute_shard_key(
            instrument=request.symbol,
            exchange="kraken",
            mode="live",
            wallet_public_id=wallet_id,
            strategy_tag=None,
        ),
        "exchange": "kraken",
        "instrument": request.symbol,
        "mode": "live",
        "strategy_id": "manual",
        "client_order_id": request.client_order_id,
        "venue_client_id": request.client_order_id,
        "idempotency_key": None,
        "side": "sell",
        "order_type": "limit",
        "quantity": request.amount,
        "price": request.price,
        "stop_price": None,
        "leverage": None,
        "reduce_only": False,
        "post_only": False,
        "status": "created",
        "attempt_count": 0,
        "last_error": None,
        "created_at": now,
        "dispatched_at": None,
        "acked_at": None,
        "terminal_at": None,
        "exchange_order_id": None,
        "supersedes_command_id": None,
        "correlation_id": "handoff-corr",
        "wallet_public_id": wallet_id,
        "operator_public_id": "handoff-operator",
        "user_public_id": str(uuid7()),
        "source_surface": "rest",
        "plan_public_id": "handoff-plan",
    }


def _to_exchange_order(order: OrderRequestData) -> ExchangeOrderRequest:
    """Translate the coordinator's emitted bus message into the executor's order request."""
    return ExchangeOrderRequest(
        symbol=order.instrument,
        side=OrderSideEnum(order.side),
        type=ExchangeOrderTypeEnum(order.order_type),
        amount=order.quantity,
        client_order_id=order.client_order_id,
        price=order.price,
        leverage=order.leverage,
        reduce_only=order.reduce_only,
        wallet_public_id=order.wallet_public_id,
    )


async def test_covered_cash_sell_hands_off_from_refusing_coordinator_to_executor(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Submit a fully covered Kraken Spot cash sell end-to-end despite global recovery refusal.

    Given: A coordinator with ``_recovery_certification_failed = True`` and a live
        Kraken wallet holding ``0.2 BTC`` with a reserved ``0.2 BTC`` cash sell.
    When: The coordinator dispatches the command and the real ``KrakenOrderExecutor``
        executes ``_place_wallet_checked_order`` against the simulator venue.
    Then: The coordinator publishes the submit message without clearing its latch,
        and the executor verifies the fresh holding and submits the order once.
    """
    await wallet_case.observation("0.2")
    sell = wallet_case.request(0.2, OrderSideEnum.SELL)
    await wallet_case.command(sell)
    coord, publisher = _refusing_coordinator(monkeypatch, wallet_case)
    cmd = _dispatched_sell_row(wallet_case.credential.wallet_public_id, sell)

    await coord._outbox_publish(cmd)

    assert coord._recovery_certification_failed is True
    publisher.send.assert_awaited_once()
    topic, emitted = publisher.send.await_args.args
    assert topic == "orders.commands.kraken.BTC-EUR.submit"
    assert isinstance(emitted, OrderRequestData)

    executor = _wallet_executor(wallet_case)
    await executor._place_wallet_checked_order(wallet_case.client, _to_exchange_order(emitted))

    wallet_case.venue.create_order.assert_awaited_once()
    assert wallet_case.venue.sent().client_order_id == sell.client_order_id


@pytest.mark.parametrize(
    ("scenario", "expected_code"),
    [
        ("insufficient", LIVE_WALLET_EXIT_NOT_COVERED),
        ("contested", LIVE_WALLET_EXIT_CONTESTED),
    ],
)
async def test_uncovered_or_contested_cash_sell_blocked_at_executor_without_venue_submit(
    wallet_case: WalletCase,
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
    expected_code: str,
) -> None:
    """Block an insufficient or contested cash sell in the executor with zero venue submits.

    Given: A coordinator with ``_recovery_certification_failed = True`` and a reserved
        Kraken Spot live cash sell whose fresh venue balance either dropped below the
        sell quantity or is partially claimed by a resting foreign sell order.
    When: The coordinator dispatches the sell and the real ``KrakenOrderExecutor``
        runs its fenced wallet send claim.
    Then: The executor raises ``LiveSubmitRefusalError`` with the exact coverage code
        and sends zero orders to the simulator venue.
    """
    await wallet_case.observation("0.2")
    if scenario == "contested":
        resting = wallet_case.request(0.15, OrderSideEnum.SELL)
        wallet_case.venue.open["OTHER"] = raw_order(resting) | {"cl_ord_id": None}
        await wallet_case.gate().refresh()
        sell = wallet_case.request(0.1, OrderSideEnum.SELL)
        await wallet_case.command(sell)
    else:
        sell = wallet_case.request(0.2, OrderSideEnum.SELL)
        await wallet_case.command(sell)
        wallet_case.venue.balances = {"XXBT": "0.1", "ZEUR": "500"}

    coord, publisher = _refusing_coordinator(monkeypatch, wallet_case)
    cmd = _dispatched_sell_row(wallet_case.credential.wallet_public_id, sell)

    await coord._outbox_publish(cmd)

    assert coord._recovery_certification_failed is True
    publisher.send.assert_awaited_once()
    _, emitted = publisher.send.await_args.args
    assert isinstance(emitted, OrderRequestData)

    executor = _wallet_executor(wallet_case)
    with pytest.raises(LiveSubmitRefusalError, match=expected_code):
        await executor._place_wallet_checked_order(wallet_case.client, _to_exchange_order(emitted))

    wallet_case.venue.create_order.assert_not_awaited()
