"""Engine admission under the durable order-resolution guard.

The in-memory release paths (the 60 s working-order timer, the terminal fill
clear, ``cancelled``) only reopen the one-order-at-a-time gate. While the
order is unresolved the engine refuses new exposure and still lets exits
through.
"""

import time
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.engine.config import EngineConfigModel
from snapper.application.engine.service import TradingEngineService
from snapper.application.engine.service import _command_insert_options
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.data.order_resolution_admission import REFUSAL_CODE
from snapper.data.order_resolution_admission import OrderResolutionRefusalError
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import ExecutionData
from tests.application.engine.live_strategy_fixtures import live_order_policy
from tests.application.engine.live_strategy_fixtures import wire_live_order_backend
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import add_event
from tests.helpers.order_resolution import booked_row
from tests.helpers.order_resolution import checkpoint_row
from tests.helpers.order_resolution import command_row
from tests.helpers.order_resolution import guard_row
from tests.helpers.order_resolution import key


@pytest.fixture
async def guard(tmp_path: Path) -> AsyncIterator[OrderResolutionGuard]:
    """Provide a guard over a real SQLite store."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'engine.db').as_posix()}")
    await repo.create_all()
    try:
        yield OrderResolutionGuard(OrderResolutionStore(repo))
    finally:
        await repo.engine.dispose()


def live_engine(guard: OrderResolutionGuard, position: float = 1.0) -> TradingEngineService:
    """Build a live Kraken engine holding a booked long and one unresolved buy."""
    socket = MagicMock()
    socket.tracker = SequenceTracker()
    socket.send = AsyncMock()
    engine = TradingEngineService(
        "BTC-USD",
        socket,
        cfg=EngineConfigModel(initial_cash=10000.0),
        exchange="kraken",
        wallet_public_id=WALLET,
    )
    wire_live_order_backend(engine)
    engine.order_resolution = guard
    engine.position_qty = position
    guard.track(guard_row("cid-1", 0.5))
    engine.order_in_flight = True
    engine.pending_client_order_id = "cid-1"
    engine._in_flight_since = time.monotonic()
    return engine


def inserts(engine: TradingEngineService) -> AsyncMock:
    """Return the engine's mocked command insert."""
    assert engine._repository is not None
    return cast(AsyncMock, engine._repository.insert_trade_command)


async def assert_increase_refused(
    guard: OrderResolutionGuard, engine: TradingEngineService
) -> None:
    """Drive the engine through its real transactional admission on a pending scope."""
    repository = guard._store._repository
    assert isinstance(repository, SQLAlchemyRepository)
    if not await guard._store.list_open():
        await guard._store.open_guard(guard_row("cid-1", 0.5))

    async def insert(row: TradeCommandInsertRow, **_options: object) -> tuple[int, str]:
        """Run central admission without venue-dependent risk pricing."""
        return await repository.insert_trade_command(row)

    inserts(engine).side_effect = insert
    with pytest.raises(CapsViolationError) as refused:
        await engine.execute_desired_units(2.0, current_price=100.0, policy=live_order_policy())
    assert refused.value.cap_type == REFUSAL_CODE
    inserts(engine).assert_awaited_once()
    assert engine.order_in_flight is False


async def test_working_order_timer_does_not_release_unresolved_order(
    guard: OrderResolutionGuard,
) -> None:
    """The 60 s working-order timer reopens the gate but not new exposure.

    Given: a live engine whose unresolved buy has been in flight past the timeout,
    When: a signal asks to add exposure,
    Then: the timer clears the in-flight gate, yet the buy is refused.
    """
    engine = live_engine(guard)
    engine._in_flight_since = time.monotonic() - engine.IN_FLIGHT_TIMEOUT - 1.0
    await assert_increase_refused(guard, engine)


async def test_long_hold_expiry_does_not_release_unresolved_order(
    guard: OrderResolutionGuard,
) -> None:
    """No elapsed time releases an unresolved guard, not even past the 420 s hold.

    Given: an unresolved order opened an hour ago and a released in-flight gate,
    When: an increase is prepared,
    Then: it is refused because only proof or an owner reset releases.
    """
    engine = live_engine(guard)
    guard._orders[key()].opened_at = datetime(2026, 1, 1, tzinfo=UTC)
    engine._in_flight_since = time.monotonic() - 3600.0
    engine._check_in_flight_timeout()
    await assert_increase_refused(guard, engine)


async def test_terminal_fill_clear_does_not_release_unresolved_order(
    guard: OrderResolutionGuard,
) -> None:
    """The terminal-quantity clear releases the gate, not the unresolved guard.

    Given: an unresolved buy whose FILLED report the engine books,
    When: the next signal asks to add exposure,
    Then: the in-flight gate is clear but the increase is refused until proof.
    """
    engine = live_engine(guard)
    fill = ExecutionData(
        public_id="00000000-0000-7000-8000-000000000001",
        timestamp=datetime.now(UTC),
        session_id="00000000-0000-7000-8000-000000000002",
        sequence_id=1,
        trade_id="T1",
        client_order_id="cid-1",
        instrument="BTC-USD",
        exchange="kraken",
        side="buy",
        size=0.5,
        price=100.0,
        last_size=0.3,
        last_price=100.0,
        fee=0.0,
        fee_asset="USD",
        status="filled",
        executed_at=datetime.now(UTC),
        wallet_public_id=WALLET,
    )
    assert engine.apply_fill(fill) is True
    assert engine.order_in_flight is False
    await assert_increase_refused(guard, engine)


async def test_terminal_fill_timeout_does_not_release_unresolved_order(
    guard: OrderResolutionGuard,
) -> None:
    """The 420 s fill timeout releases sizing, but not new exposure.

    Given: an unresolved buy that the venue cancelled with an unbooked fill,
    When: the fill is still missing after 420 s and a signal asks to add exposure,
    Then: the in-flight gate is clear, yet the buy is refused.
    """
    engine = live_engine(guard)
    assert engine.hold_terminal_fill("cid-1", 0.3)
    assert engine.order_in_flight is True
    engine.pending_intents["cid-1"].since = time.monotonic() - engine.TERMINAL_FILL_TIMEOUT - 1.0
    engine._check_in_flight_timeout()
    assert engine.order_in_flight is False
    await assert_increase_refused(guard, engine)


async def test_cancelled_alone_does_not_release_unresolved_order(
    guard: OrderResolutionGuard,
) -> None:
    """A cancel clears the gate; the unresolved guard still refuses increases.

    Given: an unresolved buy that the venue reports cancelled,
    When: the engine clears its intent and an increase is prepared,
    Then: the increase is refused.
    """
    engine = live_engine(guard)
    assert engine.clear_pending_intent("cid-1") is True
    await assert_increase_refused(guard, engine)


async def test_stale_mirror_cannot_block_a_released_scope(guard: OrderResolutionGuard) -> None:
    """An old mirror entry has no authority over admission.

    Given: a mirror with a pending order and no durable guard,
    When: the engine sizes and inserts an increase,
    Then: the writer receives the order despite the stale entry.
    """
    engine = live_engine(guard)
    engine.clear_pending_intent("cid-1")
    assert await guard._store.list_open() == []
    assert await engine.execute_desired_units(2.0, 100.0, policy=live_order_policy()) == "cmd-live"
    inserts(engine).assert_awaited_once()


async def test_exit_allowed_while_guarded_and_guards_itself(
    guard: OrderResolutionGuard,
) -> None:
    """An exit is admitted while guarded, and its command is mirrored as unresolved.

    Given: a booked long of 1.0 with an unresolved buy and a released gate,
    When: the strategy flattens,
    Then: the sell is inserted through the repository, whose central admission
        commits its guard row, and is mirrored as unresolved.
    """
    engine = live_engine(guard)
    engine.clear_pending_intent("cid-1")
    result = await engine.execute_desired_units(
        0.0, current_price=100.0, policy=live_order_policy()
    )
    assert result == "cmd-live"
    call = inserts(engine).await_args
    assert call is not None
    inserted = call.args[0]
    assert (inserted["side"], inserted["quantity"]) == ("sell", 1.0)
    assert guard.is_unresolved(inserted["client_order_id"])


async def test_unguarded_engine_inserts_without_guard_row() -> None:
    """Paper engines and engines without a coordinator guard are unchanged.

    Given: a paper engine with a guard attached and a live engine without one,
    When: their guard accessors and rows are read,
    Then: no guard applies to either.
    """
    socket = MagicMock()
    socket.tracker = SequenceTracker()
    paper = TradingEngineService("BTC-USD", socket, exchange="paper")
    paper.order_resolution = MagicMock(spec=OrderResolutionGuard)
    assert paper.order_resolution is None
    live = TradingEngineService("BTC-USD", socket, exchange="kraken")
    assert live.order_resolution is None
    assert live.resolution_scope == ("", "kraken", "BTC-USD")


def test_oneshot_guard_is_mirrored(guard: OrderResolutionGuard) -> None:
    """A journaled one-shot order is mirrored as unresolved; without a guard nothing is.

    Given: a live engine with a guard,
    When: the one-shot guard committed by the journal is mirrored,
    Then: the order is unresolved in the engine's scope.
    """
    engine = live_engine(guard)
    engine._track_oneshot_guard("cid-oneshot", "buy", 0.25)
    assert guard.scope_of("cid-oneshot") == engine.resolution_scope
    engine.order_resolution = None
    engine._track_oneshot_guard("cid-none", "buy", 0.25)
    assert not guard.is_unresolved("cid-none")


async def test_unguarded_live_engine_inserts_without_guard_row() -> None:
    """A live engine without a coordinator guard inserts and mirrors nothing.

    Given: a live engine with no guard attached,
    When: it adds exposure,
    Then: the command is inserted with only its ownership and wallet admission;
        the repository's central admission still applies.
    """
    socket = MagicMock()
    socket.tracker = SequenceTracker()
    socket.send = AsyncMock()
    engine = TradingEngineService(
        "BTC-USD",
        socket,
        cfg=EngineConfigModel(initial_cash=10000.0),
        exchange="kraken",
        wallet_public_id=WALLET,
    )
    wire_live_order_backend(engine)
    assert await engine.execute_desired_units(1.0, 100.0, policy=live_order_policy()) == "cmd-live"
    call = inserts(engine).await_args
    assert call is not None and set(call.kwargs) == {"ownership", "wallet_admission"}


def test_insert_options_pass_only_what_applies() -> None:
    """Optional insert arguments are passed only when present.

    Given: no wallet admission,
    When: the options are built,
    Then: they are empty.
    """
    assert _command_insert_options(None) == {}


async def test_oneshot_dispatch_guards_before_notifying_outbox(
    guard: OrderResolutionGuard, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A journaled one-shot order is guarded before the outbox is woken.

    Given: a live engine whose one-shot journal admits a command,
    When: the one-shot order dispatches,
    Then: the order is unresolved by the time the outbox is notified.
    """
    engine = live_engine(guard)
    engine._caps_enforcer = None
    admitted = SimpleNamespace(handled=True, client_order_id="cid-oneshot", command_public_id="p")
    monkeypatch.setattr(engine, "_quote_oneshot_notional", AsyncMock(return_value=10.0))
    monkeypatch.setattr(engine, "_admit_oneshot_order", AsyncMock(return_value=admitted))
    seen: list[bool] = []
    assert engine._outbox is not None
    monkeypatch.setattr(
        engine._outbox, "notify", lambda: seen.append(guard.is_unresolved("cid-oneshot"))
    )
    dispatch = await engine._dispatch_oneshot_order(
        "buy", 0.25, 100.0, {"policy": live_order_policy()}
    )
    assert dispatch is not None and seen == [True]


async def test_terminal_fill_hold_expiry_with_unbooked_fill_keeps_refusing(
    guard: OrderResolutionGuard,
) -> None:
    """Once the 420 s terminal-fill hold has passed, an unbooked fill still blocks increases.

    Given: a durable guard whose order the venue filled 1.0 while 0.5 is
        booked, a FILLED terminal that cleared the in-flight gate, and 421 s
        elapsed,
    When: the sweep runs and the engine re-sizes against its stale position,
    Then: proof keeps the guard, an increase is refused and an exit of the
        booked position is allowed.
    """
    repository = guard._store._repository
    row = guard_row("cid-1", 1.0)
    row["opened_at"] = datetime.now(UTC) - timedelta(seconds=421)
    await OrderResolutionStore(repository).open_guard(row)
    await add_event(repository, "fill_observed", status="filled", fill_size=1.0, cum_fill_size=1.0)
    await repository.upsert_checkpoint(
        checkpoint_row(1), booked_fills=[booked_row("cid-1", "e1", 0.5)]
    )
    engine = live_engine(guard, position=0.5)
    guard.reset()
    engine.order_in_flight = False
    engine._in_flight_since = time.monotonic() - 421.0
    await guard.sweep()
    assert guard.is_unresolved("cid-1")
    await assert_increase_refused(guard, engine)
    assert engine.prepare_desired_units(0.0, 100.0, live_order_policy()) is not None


async def test_durable_refusal_maps_to_caps_violation(guard: OrderResolutionGuard) -> None:
    """A refusal by the central admission surfaces as the order-resolution cap.

    Given: a live engine whose repository refuses the command in its transaction,
    When: the engine inserts the command,
    Then: a caps violation with the order-resolution code is raised and the
        refused order is not mirrored.
    """
    engine = live_engine(guard)
    repository = engine._repository
    assert repository is not None
    inserts(engine).side_effect = OrderResolutionRefusalError("would add exposure")
    with pytest.raises(CapsViolationError) as refused:
        await engine._insert_owned_wallet_command(repository, command_row("cid-refused", "created"))
    assert refused.value.cap_type == REFUSAL_CODE
    assert not guard.is_unresolved("cid-refused")
