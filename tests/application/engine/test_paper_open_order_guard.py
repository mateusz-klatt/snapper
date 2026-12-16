"""Tests that the trader never repeats a paper order that may still count."""

import time
from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import _OrderDispatch
from snapper.application.engine.trader import SignalRoutingContext
from snapper.application.engine.trader import TraderCoordinator
from snapper.messaging.schemas.data import SignalData

WALLET = "01968a3b-7c4d-7e0f-8a1b-2c3d4e5f6a7b"
NOW = datetime(2026, 12, 16, tzinfo=UTC)
EXPIRED = TradingEngineService.IN_FLIGHT_TIMEOUT + 1.0


def _engine(age: float) -> TradingEngineService:
    """Create an engine whose order ``first`` has been in flight for ``age`` seconds."""
    engine = TradingEngineService(
        instrument="BTC-EUR",
        execution_socket=AsyncMock(),
        exchange="paper",
        wallet_public_id=WALLET,
    )
    engine.order_in_flight = True
    engine.pending_client_order_id = "first"
    engine._in_flight_since = time.monotonic() - age
    return engine


def _event(event_type: str, **changes: str | float | None) -> dict[str, str | float | None]:
    """Describe a venue event of the order ``first`` with the given changes."""
    return {
        "event_type": event_type,
        "client_order_id": "first",
        "cum_fill_size": None,
        "exchange": "paper",
        "instrument": "BTC-EUR",
        "wallet_public_id": WALLET,
    } | changes


def _repository(
    status: str | None = None,
    events: tuple[str, ...] = (),
    venue_id: str | None = None,
    **changes: str | float | None,
) -> MagicMock:
    """Create a repository that knows the order's command status and venue events."""
    command = {"wallet_public_id": WALLET, "status": status, "exchange_order_id": venue_id}
    return MagicMock(
        get_order_lifecycle_events=AsyncMock(
            return_value=[_event(event_type, **changes) for event_type in events]
        ),
        get_active_commands_for_exchange=AsyncMock(return_value=[]),
        get_active_create_command_by_client_order_id=AsyncMock(
            return_value=None if status is None else command
        ),
    )


OTHER_WALLET_COMMAND = _repository("cancelled")
OTHER_WALLET_COMMAND.get_active_create_command_by_client_order_id.return_value = {
    "wallet_public_id": "other",
    "status": "cancelled",
    "exchange_order_id": None,
}


def _coordinator(repository: MagicMock) -> TraderCoordinator:
    """Create a coordinator that reads from the given repository."""
    with (
        patch("snapper.application.engine.trader.get_repository", return_value=repository),
        patch("snapper.application.engine.trader.get_settings"),
    ):
        return TraderCoordinator(signal_topics=[])


async def _send_target(coordinator: TraderCoordinator, engine: TradingEngineService) -> AsyncMock:
    """Route one buy target to the engine and return the mock that sends its orders."""
    signal = SignalData(
        public_id="signal",
        timestamp=NOW,
        session_id="session",
        sequence_id=1,
        instrument="BTC-EUR",
        exchange="paper",
        side="buy",
        strength=0.0004,
        reason="target",
        price=50_000.0,
        strategy_name="test",
        fired_at=NOW,
        wallet_public_id=WALLET,
    )
    context = SignalRoutingContext(
        exchange="paper",
        mode="paper",
        strategy_tag=None,
        wallet_public_id=WALLET,
        operator_public_id="",
        engine_key="BTC-EUR@paper",
        shard_key=engine._shard_key,
    )
    send = AsyncMock(return_value=_OrderDispatch("second", "command"))
    with (
        patch.object(coordinator, "_get_or_create_signal_engine", AsyncMock(return_value=engine)),
        patch.object(engine, "_send_order", send),
    ):
        await coordinator._execute_routed_signal(signal, context, None)
    return send


@pytest.mark.parametrize("age", [0.0, EXPIRED])
@pytest.mark.parametrize(
    "repository",
    [
        pytest.param(_repository("accepted", ("order_accepted",)), id="open"),
        pytest.param(_repository("rejected", ("order_rejected", "order_accepted")), id="revived"),
        pytest.param(_repository("filled", ("order_accepted", "fill_observed")), id="filled"),
        pytest.param(
            _repository("cancelled", ("order_accepted", "fill_observed", "order_terminal")),
            id="partly-filled-then-cancelled",
        ),
        pytest.param(_repository("dispatched"), id="sent-without-an-answer"),
        pytest.param(_repository("dispatched", ("order_submit_unknown",)), id="unknown"),
        pytest.param(_repository(), id="no-command"),
        pytest.param(OTHER_WALLET_COMMAND, id="command-of-another-wallet"),
        pytest.param(
            _repository("dispatched", ("order_terminal",), wallet_public_id="other"),
            id="ended-in-another-wallet",
        ),
        pytest.param(
            _repository("dispatched", ("order_terminal",), exchange="kraken"),
            id="ended-at-another-venue",
        ),
        pytest.param(
            _repository("dispatched", ("order_terminal",), instrument="ETH-EUR"),
            id="ended-on-another-instrument",
        ),
        pytest.param(
            _repository("cancelled", ("order_terminal",), cum_fill_size=0.0001),
            id="ended-with-a-fill",
        ),
        pytest.param(
            _repository("cancelled", ("order_terminal", "order_accepted")),
            id="accepted-after-its-end",
        ),
        pytest.param(
            _repository("rejected", ("order_accepted", "order_rejected")),
            id="rejected-after-its-acceptance",
        ),
        pytest.param(_repository("expired", ("order_submit_unknown",)), id="expired-but-unknown"),
        pytest.param(_repository("failed", venue_id="venue-1"), id="failed-with-a-venue-id"),
    ],
)
async def test_unsettled_order_is_not_repeated(repository: MagicMock, age: float) -> None:
    """Refuse a target while the previous order may have changed the position.

    Given: An order that is open, that has a fill the engine never saw, or whose fate is
        unknown,
    When: The next target arrives before or after the in-flight timeout,
    Then: No order is sent, and the guard holds with a fresh timeout window.
    """
    engine = _engine(age)
    before = time.monotonic()
    send = await _send_target(_coordinator(repository), engine)
    send.assert_not_awaited()
    assert (engine.order_in_flight, engine.pending_client_order_id) == (True, "first")
    assert engine._in_flight_since is not None
    assert engine._in_flight_since >= before


@pytest.mark.parametrize(
    "repository",
    [
        pytest.param(
            _repository("accepted", ("order_accepted", "order_terminal")), id="cancelled-at-venue"
        ),
        pytest.param(_repository("rejected", ("order_rejected",)), id="rejected"),
        pytest.param(
            _repository("rejected", ("order_submit_unknown", "order_rejected")),
            id="unknown-then-rejected",
        ),
        pytest.param(_repository("cancelled"), id="cancelled-before-it-was-sent"),
        pytest.param(_repository("expired"), id="expired"),
        pytest.param(_repository("failed", ("order_breaker_open",)), id="failed"),
    ],
)
async def test_order_that_ended_unfilled_permits_a_new_target(repository: MagicMock) -> None:
    """Let the guard of an order expire once it is proven to have changed nothing.

    Given: A timed-out order that ended without a fill,
    When: The next target arrives,
    Then: The engine sends a new order.
    """
    engine = _engine(EXPIRED)
    send = await _send_target(_coordinator(repository), engine)
    send.assert_awaited_once()
    assert engine.pending_client_order_id == "second"


async def test_ended_order_keeps_its_guard_until_the_timeout() -> None:
    """Leave the engine's own timeout in charge of an order that ended unfilled.

    Given: An order rejected just now, whose rejection has not reached the engine yet,
    When: The next target arrives,
    Then: No order is sent, and the timeout window does not start again.
    """
    engine = _engine(10.0)
    since = engine._in_flight_since
    send = await _send_target(_coordinator(_repository("rejected")), engine)
    send.assert_not_awaited()
    assert engine._in_flight_since == since


async def test_failed_read_keeps_the_guard() -> None:
    """Refuse the target when the order's fate cannot be read.

    Given: A timed-out order and a repository that fails,
    When: The next target arrives,
    Then: The error reaches the caller, no order is sent and the guard holds.
    """
    repository = _repository()
    repository.get_order_lifecycle_events.side_effect = OSError("database is away")
    engine = _engine(EXPIRED)
    with pytest.raises(OSError, match="database is away"):
        await _send_target(_coordinator(repository), engine)
    assert (engine.order_in_flight, engine.pending_client_order_id) == (True, "first")


async def test_fill_during_the_read_releases_the_engine() -> None:
    """Never arm the guard again for an order that finished during the read.

    Given: An open order whose fill releases the engine while the trader reads its state,
    When: The read returns the order as open,
    Then: The guard stays released and the target is sent.
    """
    engine = _engine(EXPIRED)
    repository = _repository()

    async def _fill_arrives(_: list[str]) -> list[dict[str, str | float | None]]:
        """Release the engine as a fill does, then answer with the older events."""
        engine.order_in_flight = False
        engine.pending_client_order_id = None
        return [_event("order_accepted")]

    repository.get_order_lifecycle_events.side_effect = _fill_arrives
    send = await _send_target(_coordinator(repository), engine)
    send.assert_awaited_once()
    assert engine.pending_client_order_id == "second"


async def test_reads_concern_only_the_pending_order() -> None:
    """Ask for the pending order on the paper venue and for nothing else.

    Given: An engine that waits for an order without any venue event,
    When: A target arrives,
    Then: Both reads name that order, and the command is looked up on paper.
    """
    repository = _repository("dispatched")
    await _send_target(_coordinator(repository), _engine(EXPIRED))
    repository.get_order_lifecycle_events.assert_awaited_once_with(["first"])
    repository.get_active_create_command_by_client_order_id.assert_awaited_once_with(
        "first", "paper"
    )


def _idle_engine() -> TradingEngineService:
    """Create an engine that waits for no order."""
    engine = _engine(0.0)
    engine.order_in_flight = False
    engine.pending_client_order_id = None
    engine._in_flight_since = None
    return engine


def _unfinished(engine: TradingEngineService, **changes: str) -> dict[str, str]:
    """Describe an unfinished command of the engine with the given changes."""
    return {
        "client_order_id": "first",
        "command_type": "create",
        "shard_key": engine._shard_key,
        "wallet_public_id": WALLET,
    } | changes


async def test_open_order_that_recovery_missed_is_recalled() -> None:
    """Find an accepted order by its command when its row was never stored.

    Given: A restarted engine that waits for nothing, and an unfinished command whose only
        event is an acceptance,
    When: A target arrives,
    Then: No order is sent, the engine waits for the old order, and its fill would be routed
        to this engine.
    """
    repository = _repository("accepted", ("order_accepted",))
    engine = _idle_engine()
    repository.get_active_commands_for_exchange.return_value = [_unfinished(engine)]
    coordinator = _coordinator(repository)
    send = await _send_target(coordinator, engine)
    send.assert_not_awaited()
    assert (engine.order_in_flight, engine.pending_client_order_id) == (True, "first")
    assert coordinator._order_shard_keys == {"first": engine._shard_key}


@pytest.mark.parametrize(
    ("events", "changes"),
    [
        pytest.param((), {}, id="not-accepted"),
        pytest.param(("order_accepted", "fill_observed"), {}, id="filled-and-recovered"),
        pytest.param(("order_accepted", "order_terminal"), {}, id="ended"),
        pytest.param(("order_accepted",), {"command_type": "cancel"}, id="cancel-command"),
        pytest.param(("order_accepted",), {"shard_key": "paper.ETH-EUR.paper"}, id="other-shard"),
        pytest.param(("order_accepted",), {"wallet_public_id": "other"}, id="other-wallet"),
    ],
)
async def test_idle_engine_trades_when_none_of_its_orders_is_open(
    events: tuple[str, ...], changes: dict[str, str]
) -> None:
    """Send the order when no unfinished command of the engine is open at the venue.

    Given: An engine that waits for nothing, and an unfinished command that is not its own or
        not simply open,
    When: A target arrives,
    Then: The order is sent.
    """
    repository = _repository("accepted", events)
    engine = _idle_engine()
    command = _unfinished(engine, **changes)
    repository.get_active_commands_for_exchange.return_value = [command]

    async def _events(client_order_ids: list[str]) -> list[dict[str, str | float | None]]:
        """Answer for the orders that were asked for."""
        return [
            _event(event_type, client_order_id=client_order_id)
            for client_order_id in client_order_ids
            for event_type in events
        ]

    repository.get_order_lifecycle_events.side_effect = _events
    send = await _send_target(_coordinator(repository), engine)
    send.assert_awaited_once()
    assert engine.pending_client_order_id == "second"


async def test_recall_refuses_the_target_when_another_shard_owns_the_order() -> None:
    """Leave the engine untouched when the order's fill route belongs to another shard.

    Given: An idle engine, its accepted order, and a fill route of the same order ID that
        leads to another shard,
    When: A target arrives,
    Then: The trader raises, so the signal is refused, and the engine waits for nothing.
    """
    repository = _repository("accepted", ("order_accepted",))
    engine = _idle_engine()
    repository.get_active_commands_for_exchange.return_value = [_unfinished(engine)]
    coordinator = _coordinator(repository)
    coordinator._order_shard_keys["first"] = "paper.ETH-EUR.paper"
    with pytest.raises(RuntimeError, match="first is routed to another shard"):
        await _send_target(coordinator, engine)
    assert (engine.order_in_flight, engine.pending_client_order_id) == (False, None)
    assert engine._in_flight_since is None


FOREIGN_SCOPES = [
    pytest.param({"wallet_public_id": "other"}, id="another-wallet"),
    pytest.param({"exchange": "kraken"}, id="another-venue"),
    pytest.param({"instrument": "ETH-EUR"}, id="another-instrument"),
]


@pytest.mark.parametrize("scope", FOREIGN_SCOPES)
async def test_foreign_fill_does_not_hide_an_open_order(scope: dict[str, str]) -> None:
    """Recall an accepted order although a fill with its ID is stored elsewhere.

    Given: An idle engine, its accepted order, and a fill of the same order ID in another
        wallet, venue or instrument,
    When: A target arrives,
    Then: No order is sent and the engine waits for its own order.
    """
    repository = _repository("accepted")
    repository.get_order_lifecycle_events.return_value = [
        _event("order_accepted"),
        _event("fill_observed", **scope),
    ]
    engine = _idle_engine()
    repository.get_active_commands_for_exchange.return_value = [_unfinished(engine)]
    send = await _send_target(_coordinator(repository), engine)
    send.assert_not_awaited()
    assert (engine.order_in_flight, engine.pending_client_order_id) == (True, "first")


@pytest.mark.parametrize("scope", FOREIGN_SCOPES)
async def test_foreign_acceptance_does_not_arm_an_idle_engine(scope: dict[str, str]) -> None:
    """Ignore an acceptance that was stored for another wallet, venue or instrument.

    Given: An idle engine and an unfinished command whose only acceptance is foreign,
    When: A target arrives,
    Then: The order is sent.
    """
    repository = _repository("accepted", ("order_accepted",), **scope)
    engine = _idle_engine()
    repository.get_active_commands_for_exchange.return_value = [_unfinished(engine)]
    send = await _send_target(_coordinator(repository), engine)
    send.assert_awaited_once()
    assert engine.pending_client_order_id == "second"
