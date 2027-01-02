"""Commands that arrived while an executor waited for its venue."""

import asyncio
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest

from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.core.types import OrderEventEnum
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.messaging.executors import base
from snapper.messaging.executors import kraken_futures
from snapper.messaging.executors.kraken_futures import KrakenFuturesOrderExecutor
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderRequestData
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import at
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


@dataclass(frozen=True)
class _Bench:
    """An executor that is ready for commands, with doubles at the end of each way.

    Attributes:
        executor: Works through the commands with its own code.
        venue: Says that it doesn't know any order.
        reported: Gets every status that the executor publishes.
        sent: Gets every order that would go to the venue.
        cancelled: Gets every cancel that would go to the venue.
    """

    executor: KrakenFuturesOrderExecutor
    venue: MagicMock
    reported: AsyncMock
    sent: AsyncMock
    cancelled: AsyncMock


@pytest.fixture
def bench(monkeypatch: pytest.MonkeyPatch) -> _Bench:
    """Provide the executor with its normal age limit of 30 seconds."""
    executor = KrakenFuturesOrderExecutor(wallet_public_id=_WALLET)
    executor.settings = MagicMock(trade_command_dispatch_ttl_s=30.0)
    venue = MagicMock(
        spec=KrakenFuturesExchangeClient, find_order_by_client_id=AsyncMock(return_value=None)
    )
    executor.exchange_client = venue
    made = _Bench(executor, venue, AsyncMock(return_value=True), AsyncMock(), AsyncMock())
    monkeypatch.setattr(base, "is_tradeable", lambda *_: True)
    for name, double in {
        "_hold_duplicate_or_inconsistent_submit": AsyncMock(return_value=False),
        "_interlock_before_first_submit": AsyncMock(return_value=False),
        "_publish_order_status": made.reported,
        "_record_venue_event": AsyncMock(),
        "_submit_checked_order": made.sent,
        "_process_cancel": made.cancelled,
    }.items():
        monkeypatch.setattr(executor, name, double)
    return made


async def test_orders_from_a_long_outage_are_refused_and_not_sent(bench: _Bench) -> None:
    """Send nothing into a market that has moved on.

    Given: An outage of ten minutes at the start. An entry came at its beginning, a close in
        the middle, a cancel after that, and another entry five seconds before its end.
    When: The executor works through them with its normal age limit of 30 seconds.
    Then: The first two are reported as rejected, after the venue has shown that it doesn't
        know them. The cancel is carried out, and the last entry goes on to be sent.
    """
    waiting = [
        _submit("entry", timedelta(minutes=10)),
        _submit("close", timedelta(minutes=5), reduce_only=True),
        _cancel("resting"),
        _submit("new", timedelta(seconds=5)),
    ]
    await handle_commands(bench.executor, CommandSocket(*map(command_frame, waiting)))
    assert [call.args[0].client_order_id for call in bench.sent.await_args_list] == ["new"]
    assert [call.args[0].client_order_id for call in bench.cancelled.await_args_list] == ["resting"]
    assert [
        (call.args[0].client_order_id, call.args[1]) for call in bench.reported.await_args_list
    ] == [("entry", OrderEventEnum.REJECTED), ("close", OrderEventEnum.REJECTED)]
    assert [call.args for call in bench.venue.find_order_by_client_id.await_args_list] == [
        ("entry", _CONTRACT),
        ("close", _CONTRACT),
    ]
    bench.venue.create_order.assert_not_called()


def _give_slow_loop(executor: KrakenFuturesOrderExecutor) -> FuturesTargetKeeper:
    """Give the executor a futures loop that never ends its first pass."""
    clock, tables = FakeClock(at("09:03")), FakeTables()
    keeper = FuturesTargetKeeper(tables, FakeKraken(tables, clock), _WALLET, clock)
    executor._futures_keeper = keeper
    return keeper


async def test_a_fresh_order_overtakes_a_slow_first_pass(
    bench: _Bench, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Hold up no command for long, although a close could be overdue.

    That is the limit of "overdue close first". It holds only for a pass that ends in time.

    Given: A fresh entry, and a futures loop whose first pass takes longer than the patience.
    When: The executor works through its commands.
    Then: The entry goes on to be sent before the pass is over.
    """
    monkeypatch.setattr(kraken_futures, "_FIRST_PASS_PATIENCE_S", 0.02)
    keeper = _give_slow_loop(bench.executor)
    await handle_commands(
        bench.executor, CommandSocket(command_frame(_submit("fresh", timedelta(seconds=5))))
    )
    bench.sent.assert_awaited_once()
    assert not keeper.has_made_a_pass


async def test_a_stop_lets_no_waiting_order_go(
    bench: _Bench, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Send nothing once the stop has begun, even if the executor takes its time to end.

    Given: A fresh entry that waits for the first pass of the futures loop, and an account
        observer that needs a while to clean up.
    When: The executor is stopped before that pass is over.
    Then: The entry stays in the socket, while the observer ends and afterwards. The handler
        ends by itself, and nobody has started it again.
    """
    executor = bench.executor
    _give_slow_loop(executor)
    monkeypatch.setattr(executor, "_release_zmq_resources", MagicMock())
    socket = CommandSocket(command_frame(_submit("fresh", timedelta(seconds=5))))
    executor.subscriber = socket
    executor.running = True
    is_ending, may_end = asyncio.Event(), asyncio.Event()

    async def observe() -> None:
        """Watch the account, and need a while to clean up."""
        try:
            await asyncio.Event().wait()
        finally:
            is_ending.set()
            await may_end.wait()

    executor._account_observer_tasks.add(asyncio.create_task(observe()))
    handler = asyncio.create_task(
        executor._supervise_loop("order_handler", executor._order_handler)
    )
    await asyncio.sleep(0)
    stop = asyncio.create_task(executor.stop())
    async with asyncio.timeout(20):
        await is_ending.wait()
        for _ in range(100):
            await asyncio.sleep(0)
        assert executor.running
        assert socket.has_pending()
        may_end.set()
        await stop
        await handler
    assert socket.has_pending()
    bench.sent.assert_not_awaited()
    assert not executor._task_restarts
