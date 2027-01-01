"""Check in which order an executor works through its waiting commands.

Every test feeds the real command handler through a scripted socket. Only the three
command handlers behind it are replaced, so the tests see what would reach the venue
and in which order.
"""

import asyncio
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from typing import Final
from typing import TypedDict
from typing import Unpack
from uuid import uuid7

import pytest
import zmq
import zmq.asyncio

from snapper.core.types import OrderExchange
from snapper.core.types import TradeSide
from snapper.messaging.executors.kraken import KrakenOrderExecutor
from snapper.messaging.executors.kraken_futures import KrakenFuturesOrderExecutor
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderReplaceData
from snapper.messaging.schemas.data import OrderRequestData
from tests.helpers.command_socket import CommandFrame
from tests.helpers.command_socket import CommandSocket
from tests.helpers.command_socket import OrderCommand
from tests.helpers.command_socket import command_frame
from tests.helpers.command_socket import handle_commands

_WALLET: Final = "11111111-1111-4111-8111-111111111111"
_OTHER_WALLET: Final = "22222222-2222-4222-8222-222222222222"
_SESSION: Final = "33333333-3333-4333-8333-333333333333"

type _Executor = KrakenOrderExecutor | KrakenFuturesOrderExecutor


class _Terms(TypedDict, total=False):
    """Terms of a submit that differ from a cash sale."""

    side: TradeSide
    leverage: int
    reduce_only: bool
    exchange: OrderExchange
    wallet: str


def _submit(name: str, instrument: str = "BTC-EUR", **terms: Unpack[_Terms]) -> OrderRequestData:
    """Build one submit command. Without other terms it sells coins that the wallet holds."""
    return OrderRequestData(
        session_id=_SESSION,
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        strategy_id="manual",
        exchange=terms.get("exchange", "kraken"),
        instrument=instrument,
        mode="live",
        side=terms.get("side", "sell"),
        quantity=1.0,
        client_order_id=name,
        order_type="market",
        leverage=terms.get("leverage"),
        reduce_only=terms.get("reduce_only", False),
        wallet_public_id=terms.get("wallet", _WALLET),
    )


def _cancel(
    name: str,
    instrument: str = "ETH-EUR",
    *,
    exchange: OrderExchange = "kraken",
    wallet: str = _WALLET,
) -> OrderCancelData:
    """Build the cancel of one resting order."""
    return OrderCancelData(
        session_id=_SESSION,
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        exchange=exchange,
        instrument=instrument,
        exchange_order_id=f"venue-{name}",
        client_order_id=name,
        wallet_public_id=wallet,
    )


def _replace(name: str) -> OrderReplaceData:
    """Build a command that moves the price of one resting order."""
    return OrderReplaceData(
        session_id=_SESSION,
        sequence_id=1,
        public_id=str(uuid7()),
        timestamp=datetime.now(UTC),
        exchange="kraken",
        instrument="ETH-EUR",
        exchange_order_id=f"venue-{name}",
        client_order_id=name,
        new_price=100.0,
        wallet_public_id=_WALLET,
    )


class _Bench:
    """An executor at work on a scripted socket.

    Attributes:
        executor: The executor under test.
        socket: Its command socket.
        handled: Client order ids in the order in which their commands were handled.
        during: What else happens while one command is handled, by its client order id.
    """

    def __init__(self, executor: _Executor, monkeypatch: pytest.MonkeyPatch) -> None:
        """Record every command instead of sending it."""
        self.executor = executor
        self.socket = CommandSocket()
        self.handled: list[str] = []
        self.during: dict[str, Callable[[], None]] = {}
        for method in ("_process_order", "_process_cancel", "_process_replace"):
            monkeypatch.setattr(executor, method, self._handle)

    async def _handle(self, command: OrderCommand) -> None:
        """Remember one command and let the test act while it is handled."""
        self.handled.append(command.client_order_id)
        self.during.pop(command.client_order_id, lambda: None)()

    async def work(self, *commands: OrderCommand | CommandFrame | Exception) -> list[str]:
        """Let commands arrive together, and run the handler until it waits for more.

        Args:
            commands: Commands, raw frames or receive errors, the oldest first.

        Returns:
            Everything handled so far.

        Raises:
            Exception: If the handler ends with an error.
        """
        self.socket = CommandSocket(
            *(
                command if isinstance(command, tuple | Exception) else command_frame(command)
                for command in commands
            )
        )
        await handle_commands(self.executor, self.socket)
        return self.handled


@pytest.fixture
def bench(monkeypatch: pytest.MonkeyPatch) -> _Bench:
    """Provide a Spot executor with an empty socket."""
    return _Bench(KrakenOrderExecutor(wallet_public_id=_WALLET), monkeypatch)


@pytest.mark.parametrize(
    ("waiting", "expected"),
    [
        pytest.param(
            [_cancel("eth"), _cancel("sol", "SOL-EUR"), _submit("exit")],
            ["exit", "eth", "sol"],
            id="exit before cancels in other assets",
        ),
        pytest.param(
            [_cancel("eth"), _cancel("btc", "BTC-USD"), _submit("exit"), _cancel("sol", "SOL-EUR")],
            ["btc", "exit", "eth", "sol"],
            id="cancel in the same asset before the exit",
        ),
        pytest.param(
            [_cancel("eth"), _cancel("quote", "ETH-BTC"), _submit("exit")],
            ["quote", "exit", "eth"],
            id="cancel of an order that pays with the asset before the exit",
        ),
        pytest.param(
            [_cancel("eth"), _submit("close", side="buy", leverage=2, reduce_only=True)],
            ["close", "eth"],
            id="closing a short is an exit",
        ),
        pytest.param(
            [_cancel("eth"), _submit("entry", side="buy")],
            ["eth", "entry"],
            id="purchase waits",
        ),
        pytest.param(
            [_cancel("eth"), _submit("short", leverage=2)],
            ["eth", "short"],
            id="leveraged sale that may open a short waits",
        ),
        pytest.param(
            [_cancel("eth"), _submit("entry", side="buy"), _submit("exit")],
            ["eth", "entry", "exit"],
            id="exit never passes another submit",
        ),
        pytest.param(
            [_cancel("eth"), _replace("moved"), _submit("exit")],
            ["eth", "moved", "exit"],
            id="exit never passes a replace",
        ),
        pytest.param(
            [_cancel("eth"), _submit("first"), _submit("second", "SOL-EUR")],
            ["first", "second", "eth"],
            id="exits keep their order",
        ),
        pytest.param(
            [_submit("exit"), _cancel("exit-cancel", "BTC-EUR"), _submit("again")],
            ["exit", "exit-cancel", "again"],
            id="cancel of an exit follows it",
        ),
        pytest.param(
            [
                _cancel("eth"),
                _submit("foreign-entry", side="buy", wallet=_OTHER_WALLET),
                _submit("foreign-exit", "ETH-EUR", wallet=_OTHER_WALLET),
                _submit("exit"),
            ],
            ["exit", "eth"],
            id="commands of another wallet hold nothing up",
        ),
        pytest.param(
            [_cancel("one"), _cancel("two", "SOL-EUR"), _cancel("three", "ADA-EUR")],
            ["one", "two", "three"],
            id="cancels alone keep their order",
        ),
    ],
)
async def test_waiting_commands_go_in_the_right_order(
    bench: _Bench, waiting: list[OrderCommand], expected: list[str]
) -> None:
    """Let an exit leave before cancels that it doesn't need.

    Given: Commands that have all arrived before the executor looks at them.
    When: The executor works through them.
    Then: Each one is handled exactly once. An exit goes before cancels in other assets,
        after cancels in its own asset, and never before another submit or a replace.
    """
    assert await bench.work(*waiting) == expected
    assert not bench.executor._waiting_commands


async def test_exit_that_arrives_during_a_cancel_goes_next(bench: _Bench) -> None:
    """Reach an exit that comes while a stop cancels many orders.

    Given: Four cancels of a stop, and an exit that arrives while the first one is handled.
    When: The executor finishes the first cancel.
    Then: The first cancel is finished, the exit is next, and the others follow.
    """
    bench.during["c0"] = lambda: bench.socket.frames.append(command_frame(_submit("exit")))
    handled = await bench.work(*(_cancel(f"c{n}") for n in range(4)))
    assert handled == ["c0", "exit", "c1", "c2", "c3"]


async def test_futures_exit_goes_before_cancels_in_other_contracts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Apply the same order to Kraken Futures.

    Given: Cancels in two contracts and a reduce-only order in one of them.
    When: The Futures executor works through them.
    Then: The cancel in the same contract goes first, then the exit, then the other cancel.
    """
    bench = _Bench(KrakenFuturesOrderExecutor(wallet_public_id=_WALLET), monkeypatch)
    handled = await bench.work(
        _cancel("sol", "SOL-USD-PERP", exchange="kraken_futures"),
        _cancel("eth", "ETH-USD-PERP", exchange="kraken_futures"),
        _submit("exit", "ETH-USD-PERP", side="buy", reduce_only=True, exchange="kraken_futures"),
    )
    assert handled == ["eth", "exit", "sol"]


@pytest.mark.parametrize(
    "unclear",
    [
        pytest.param(("system.settings", b"{}"), id="settings change"),
        pytest.param(("orders.commands.kraken.ETH-EUR.cancel", b"not json"), id="broken payload"),
        pytest.param(("orders.commands.kraken.ETH-EUR.cancel", b"[]"), id="unexpected payload"),
    ],
)
async def test_exit_never_passes_an_unclear_frame(bench: _Bench, unclear: CommandFrame) -> None:
    """Keep the order of arrival around anything but a cancel.

    Given: A cancel, a frame that isn't a clear command, an exit and another cancel.
    When: The executor works through them.
    Then: The unclear frame keeps its place, and everything after it is still handled.
    """
    handled = await bench.work(_cancel("before"), unclear, _cancel("after"), _submit("exit"))
    assert handled == ["before", "exit", "after"]


async def test_frame_that_cannot_be_received_is_dropped_alone(bench: _Bench) -> None:
    """Lose only the frame that is broken.

    Given: A frame with a wrong number of parts and one that isn't UTF-8, among commands.
    When: The executor takes over what has arrived.
    Then: Every readable command is handled, and the exit still goes first.
    """
    topic = "orders.commands.kraken.ETH-EUR.cancel"
    handled = await bench.work(
        _cancel("eth"), ValueError("Expected 2-part message"), (topic, b"\xff"), _submit("exit")
    )
    assert handled == ["exit", "eth"]


async def test_waiting_commands_survive_a_restart_of_the_handler(bench: _Bench) -> None:
    """Keep what has arrived when the socket breaks.

    Given: Two cancels. The socket breaks while the first one is handled.
    When: The handler ends with the error and starts again on a new socket, where an exit
        has arrived.
    Then: The second cancel isn't lost, and the exit goes before it.
    """
    bench.during["c0"] = lambda: bench.socket.frames.append(RuntimeError("socket broke"))
    with pytest.raises(RuntimeError, match="socket broke"):
        await bench.work(_cancel("c0"), _cancel("c1"))
    assert bench.handled == ["c0"]
    assert await bench.work(_submit("exit")) == ["c0", "exit", "c1"]


async def test_stopping_the_executor_forgets_waiting_commands(bench: _Bench) -> None:
    """Don't carry commands of an earlier run into the next one.

    Given: A cancel that waits while the executor stops during the command before it.
    When: The executor releases its sockets.
    Then: Nothing is left for a later start.
    """

    def stop() -> None:
        """End the handler after the current command."""
        bench.executor.running = False

    bench.during["c0"] = stop
    assert await bench.work(_cancel("c0"), _cancel("c1")) == ["c0"]
    assert len(bench.executor._waiting_commands) == 1
    bench.executor.subscriber = None
    bench.executor._release_zmq_resources()
    assert not bench.executor._waiting_commands


async def test_commands_of_a_real_socket_are_ordered(bench: _Bench) -> None:
    """Take over all frames that a ZMQ socket holds before choosing one.

    Given: A subscribed ZMQ socket that has received two cancels and then an exit.
    When: The executor reads from it.
    Then: It sees all three before it handles the first, so the exit goes first.
    """
    context = zmq.asyncio.Context()
    publisher = context.socket(zmq.XPUB)
    receiver = context.socket(zmq.SUB)
    subscriber = ValidatedSubscriber(receiver)
    try:
        publisher.bind("inproc://waiting-commands")
        receiver.connect("inproc://waiting-commands")
        subscriber.subscribe("orders.commands.kraken.")
        await asyncio.wait_for(publisher.recv(), 5)
        for command in (_cancel("eth"), _cancel("sol", "SOL-EUR"), _submit("exit")):
            topic, payload = command_frame(command)
            await publisher.send_multipart([topic.encode(), payload])
        bench.executor.running = True
        await asyncio.wait_for(bench.executor._receive_waiting_commands(subscriber), 5)
        waiting = [command.topic for command in bench.executor._waiting_commands]
        assert [topic.rsplit(".", 1)[1] for topic in waiting] == ["cancel", "cancel", "submit"]
        assert await bench.work() == ["exit", "eth", "sol"]
    finally:
        subscriber.close()
        publisher.close(0)
        context.term()
