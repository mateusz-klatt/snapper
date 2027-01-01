"""Drive the live halt through the executor's real submit, cancel and recovery paths."""

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid7

import ccxt
import pytest
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade import live_halt_admission
from snapper.application.trade import live_halt_sweep
from snapper.application.trade.command_request import order_request_from_command
from snapper.application.trade.live_halt_sweep import LiveHaltSweeper
from snapper.application.trade.live_halt_sweep import live_halt_status
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.reconciler import ReconciliationLoop
from snapper.application.trade.trade_service import TradeService
from snapper.core.live_halt_risk import LIVE_CAP_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_WALLET_EXIT_CONTESTED
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXIT_NOT_COVERED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.types import OrderEventEnum
from snapper.core.types import OrderExchange
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import ExecutionPlan
from snapper.data.models import LiveWalletReservation
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.protective_plan_recovery import PROTECTIVE_DISPATCH_EXPIRED
from snapper.data.protective_plan_recovery import retire_expired_protective_child
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import RecordVenueEventParams
from snapper.data.repository_types import TradeCommandRow
from snapper.data.repository_types import VenueEventInsertRow
from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderCancelError
from snapper.infrastructure.exchanges.implementations import kraken as kraken_module
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.kraken_cancel_client import KRAKEN_CANCEL_TIMEOUT_S
from snapper.messaging.executors import base as base_module
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.executors.kraken import KrakenOrderExecutor
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderRequestData
from tests.helpers.command_socket import CommandSocket
from tests.helpers.command_socket import command_frame
from tests.helpers.command_socket import handle_commands
from tests.helpers.frozen_time import freeze_time_around_running_loop
from tests.helpers.live_halt import HALT_INSTRUMENT
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_cap_reduction_exemption
from tests.helpers.live_halt import seed_position
from tests.helpers.live_halt import stop
from tests.messaging.executors.test_executor_base import _place_with_test_client


class _HaltExecutor(ExchangeExecutorService[ExchangeClientBase]):
    """Run the production executor against a venue double and a real repository."""

    def __init__(self, repository: SQLAlchemyRepository, client: ExchangeClientBase) -> None:
        """Bind the private repository and the venue double."""
        super().__init__(wallet_public_id=HALT_WALLET)
        self.repository = repository
        self.exchange_client = client
        self._settings_service = MagicMock(get_setting_fresh=AsyncMock(return_value="enabled"))

    def _create_exchange_client(self) -> ExchangeClientBase:
        """Refuse to open a real venue client."""
        raise AssertionError("The venue is a double")

    def _get_exchange_name(self) -> OrderExchange:
        """Return the live venue under test."""
        return "kraken"


@pytest.fixture
async def halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated schema with the seeded released latch."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'halt.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


def _snapshot(
    client_id: str,
    status: ExchangeOrderStatusEnum = ExchangeOrderStatusEnum.OPEN,
    filled: float = 0.0,
    amount: float = 1.0,
) -> ExchangeOrderSnapshot:
    """Build the venue's view of one order."""
    return ExchangeOrderSnapshot(
        id=f"venue-{client_id}",
        client_order_id=client_id,
        symbol=HALT_MARKET,
        side=OrderSideEnum.SELL,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=amount,
        price=100.0,
        status=status,
        filled=filled,
        remaining=amount - filled,
        timestamp=0.0,
    )


@pytest.fixture
def venue() -> MagicMock:
    """Provide a venue double that accepts orders and lists none as open."""
    client = MagicMock(spec=ExchangeClientBase)
    client.create_order = AsyncMock(return_value=_snapshot("order"))
    client.get_orders = AsyncMock(return_value=[])
    client.get_balance = AsyncMock(return_value={})
    return client


@pytest.fixture
def executor(
    halt_repo: SQLAlchemyRepository, venue: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> _HaltExecutor:
    """Provide the executor with pricing and the wallet ledger out of the way."""
    service = _HaltExecutor(halt_repo, venue)
    monkeypatch.setattr(service, "_require_final_live_notional", AsyncMock())
    monkeypatch.setattr(
        service, "_place_wallet_checked_order", AsyncMock(side_effect=_place_with_test_client)
    )
    monkeypatch.setattr(service, "_publish_order_status", AsyncMock(return_value=True))
    monkeypatch.setattr(service, "_publish_cancel_event", AsyncMock(return_value=True))
    monkeypatch.setattr(base_module, "_LIVE_HALT_RETRY_DELAY_S", 0)
    return service


async def _command(repository: SQLAlchemyRepository, public_id: str | None) -> TradeCommand:
    """Load the open version of one command."""
    async with repository.session() as session:
        return (
            await session.scalars(
                select(TradeCommand).where(
                    TradeCommand.public_id == public_id, TradeCommand.known_to == KNOWN_TO_MAX
                )
            )
        ).one()


async def _queued(repository: SQLAlchemyRepository, order: TradeCommand) -> OrderRequestData:
    """Store an admitted command with its guard and build the trader's frame."""
    async with repository.session() as session:
        session.add(order)
        session.add(
            OrderResolutionGuard(
                wallet_public_id=order.wallet_public_id,
                exchange=order.exchange,
                client_order_id=order.client_order_id,
                instrument=order.instrument,
                side=order.side,
                quantity=order.quantity,
                opened_at=order.created_at,
            )
        )
        await session.commit()
    row = await repository.get_active_create_command_by_client_order_id(
        order.client_order_id, "kraken"
    )
    assert row is not None
    return order_request_from_command(row)


@pytest.fixture
async def stale_protective_order(
    halt_repo: SQLAlchemyRepository, request: pytest.FixtureRequest
) -> tuple[TradeCommand, OrderRequestData]:
    """Provide an expired bracket dispatch and reserve it by default."""
    command = halt_order("protective", status="dispatched", leverage=2)
    command.strategy_id = "bracket"
    command.reduce_only = True
    command.order_type = "market"
    command.price = None
    _, command.plan_public_id = await halt_repo.insert_execution_plan(
        {
            "plan_type": "bracket",
            "created_via": "strategy",
            "instrument_public_id": HALT_INSTRUMENT,
            "exchange": "kraken",
            "mode": "live",
            "shard_key": command.shard_key,
            "wallet_public_id": HALT_WALLET,
            "total_quantity": 1.0,
            "side": "buy",
            "params": {
                "native_instrument": HALT_MARKET,
                "child_client_order_ids": [command.client_order_id],
            },
            "status": "active",
            "created_at": command.created_at,
            "session_id": str(uuid7()),
            "sequence_id": 1,
            "timestamp": command.created_at,
        }
    )
    order = await _queued(halt_repo, command)
    if not getattr(request, "param", True):
        return command, order
    terms = WalletOrderTerms(HALT_MARKET, "sell", "market", Decimal("1"), None, 2, reduce_only=True)
    async with halt_repo.session() as session:
        session.add(
            LiveWalletReservation(
                wallet_id=HALT_WALLET,
                client_id=command.client_order_id,
                intent=terms.document(),
                upper_eur="0",
            )
        )
        await session.commit()
    return command, order


def _expired_refusal(command: TradeCommand) -> VenueEventInsertRow:
    """Build the retirement event for one expired protective dispatch."""
    now = datetime.now(UTC)
    return {
        "event_type": "order_interlock_blocked",
        "shard_key": command.shard_key,
        "exchange": command.exchange,
        "instrument": command.instrument,
        "wallet_public_id": HALT_WALLET,
        "mode": command.mode,
        "client_order_id": command.client_order_id,
        "side": command.side,
        "status": "failed",
        "error": PROTECTIVE_DISPATCH_EXPIRED,
        "timestamp": now,
        "received_at": now,
        "session_id": str(uuid7()),
        "sequence_id": 1,
        "liquidity_role": "unknown",
    }


async def _stopped_cancels(
    repository: SQLAlchemyRepository, *client_ids: str
) -> list[OrderCancelData]:
    """Stop live trading and build the frames of the sweep's cancels for some orders."""
    results = {row.client_order_id: row for row in (await stop(repository)).results}
    frames = []
    for sequence, client_id in enumerate(client_ids, 1):
        command_id = results[client_id].cancel_command_public_id
        assert command_id is not None
        async with repository.session() as session:
            await session.execute(
                update(TradeCommand)
                .where(TradeCommand.public_id == command_id)
                .values(status="dispatched")
            )
            await session.commit()
        frames.append(
            OrderCancelData(
                exchange="kraken",
                instrument=results[client_id].instrument,
                exchange_order_id=f"venue-{client_id}",
                client_order_id=client_id,
                command_public_id=command_id,
                wallet_public_id=HALT_WALLET,
                session_id=str(uuid7()),
                sequence_id=sequence,
                public_id=str(uuid7()),
                timestamp=datetime.now(UTC),
            )
        )
    return frames


async def _stopped_cancel(repository: SQLAlchemyRepository, client_id: str) -> OrderCancelData:
    """Stop live trading and build the frame of the sweep's cancel for one order."""
    (frame,) = await _stopped_cancels(repository, client_id)
    return frame


async def test_refused_cancel_is_recorded_and_retried(
    halt_repo: SQLAlchemyRepository, executor: _HaltExecutor, venue: MagicMock
) -> None:
    """Store the venue's refusal on the attempt, so the order is cancelled again.

    Given: A stop whose cancel the venue refuses while the order still works.
    When: The executor processes the cancel frame and the owner stops again.
    Then: The attempt is failed with the venue's text and a second attempt exists.
    """
    await add_rows(halt_repo, halt_order("resting"))
    cancel = await _stopped_cancel(halt_repo, "resting")
    venue.cancel_order = AsyncMock(side_effect=RuntimeError("EOrder:Cancel pending"))
    venue.get_order = AsyncMock(return_value=_snapshot("resting"))
    await executor._process_cancel(cancel)
    attempt = await _command(halt_repo, cancel.command_public_id)
    assert (attempt.status, attempt.last_error) == ("failed", "EOrder:Cancel pending")
    retry = (await stop(halt_repo)).results[0]
    assert (retry.outcome, retry.attempt) == ("requested", 2)


@pytest.mark.parametrize("reason", ["EAPI:Rate limit exceeded", "EOrder:Rate limit exceeded"])
@pytest.mark.parametrize("order_was_read", [True, False])
async def test_spot_rate_limit_refusal_allows_the_stop_sweep_to_retry(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    reason: str,
    order_was_read: bool,
) -> None:
    """Retry a rate-limited Spot cancel on the normal failed-attempt schedule.

    Given: STOP is latched and Kraken explicitly refuses the cancel of a working order.
        The read of that order is answered, or it isn't answered in time.
    When: The Spot executor processes the refusal decoded by CCXT.
    Then: The background sweep creates a fresh cancel at the normal retry delay.
    """
    await add_rows(halt_repo, halt_order("resting"))
    cancel = await _stopped_cancel(halt_repo, "resting")
    client = KrakenExchangeClient(api_key="key", api_secret="secret", enable_rate_limit=False)
    executor = KrakenOrderExecutor(wallet_public_id=HALT_WALLET)
    executor.repository = halt_repo
    executor.exchange_client = client
    publish = AsyncMock(return_value=True)
    read_back = AsyncMock(side_effect=[_snapshot("resting") if order_was_read else TimeoutError()])
    monkeypatch.setattr(executor, "_publish_cancel_event", publish)
    monkeypatch.setattr(client, "get_order", read_back)
    sdk = client.get_ccxt_client()

    def rate_limited(_order_id: str, _symbol: str) -> None:
        """Decode the actual Kraken rate-limit reply."""
        reply = {"error": [reason]}
        sdk.handle_errors(200, "OK", "", "POST", {}, json.dumps(reply), reply, {}, None)

    mutation = AsyncMock(side_effect=rate_limited)
    monkeypatch.setattr(sdk, "cancel_order", mutation)
    try:
        await executor._process_cancel(cancel)
        read_back.assert_awaited_once_with(
            cancel.exchange_order_id, cancel.instrument, after_cancel=True
        )
        publish.assert_awaited_once_with(cancel, OrderEventEnum.REJECTED)
        attempt = await _command(halt_repo, cancel.command_public_id)
        assert attempt.status == "failed"
        assert attempt.last_error is not None and reason in attempt.last_error
        retry_at = attempt.timestamp + live_halt_sweep.BACKGROUND_RETRY_DELAY
        monkeypatch.setattr(live_halt_sweep, "datetime", MagicMock(now=lambda _: retry_at))
        await LiveHaltSweeper(halt_repo).run_once()
        async with halt_repo.session() as session:
            retry = (await live_halt_status(session)).results[0]
        assert (retry.cancel_status, retry.attempt) == ("created", 2)
        assert retry.cancel_command_public_id != cancel.command_public_id
        mutation.assert_awaited_once()
    finally:
        await client.disconnect()


async def test_empty_cancel_reply_keeps_attempt_unresolved(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep an empty cancel response distinct from an authoritative refusal.

    Given: A dispatched halt cancel for a resting order.
    When: The client returns no snapshot and raises no exception.
    Then: The cancel event signals rejection but neither durable order is terminalized.
    """
    target = halt_order("resting")
    await add_rows(halt_repo, target)
    cancel = await _stopped_cancel(halt_repo, "resting")
    publish = AsyncMock(return_value=True)
    monkeypatch.setattr(executor, "_publish_cancel_event", publish)
    venue.cancel_order = AsyncMock(return_value=None)
    await executor._process_cancel(cancel)
    publish.assert_awaited_once_with(cancel, OrderEventEnum.REJECTED)
    assert (await _command(halt_repo, target.public_id)).status == "accepted"
    attempt = await _command(halt_repo, cancel.command_public_id)
    assert (attempt.status, attempt.last_error) == ("dispatched", None)
    async with halt_repo.session() as session:
        assert not (await live_halt_status(session)).failed


async def test_cancel_answered_with_a_working_order_is_a_failed_attempt(
    halt_repo: SQLAlchemyRepository, executor: _HaltExecutor, venue: MagicMock
) -> None:
    """Treat a cancel reply that still shows the order open as a refusal.

    Given: A venue that answers the cancel with an open order.
    When: The executor processes the frame.
    Then: The attempt is failed.
    """
    await add_rows(halt_repo, halt_order("resting"))
    cancel = await _stopped_cancel(halt_repo, "resting")
    venue.cancel_order = AsyncMock(return_value=_snapshot("resting"))
    await executor._process_cancel(cancel)
    attempt = await _command(halt_repo, cancel.command_public_id)
    assert attempt.status == "failed"
    assert attempt.last_error == "venue reports the order open after the cancel"


@pytest.mark.parametrize(
    "read_back",
    [
        RuntimeError("timeout"),
        _snapshot("resting", ExchangeOrderStatusEnum.CLOSED, filled=1.0),
    ],
)
async def test_unknown_cancel_outcome_is_not_called_a_failure(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    read_back: RuntimeError | ExchangeOrderSnapshot,
) -> None:
    """Leave the attempt in flight when the order's fate is unknown or it ended.

    Given: A refused cancel whose order cannot be read back, or was filled.
    When: The executor processes the frame.
    Then: The attempt stays dispatched, so nothing is retried blindly.
    """
    await add_rows(halt_repo, halt_order("resting"))
    cancel = await _stopped_cancel(halt_repo, "resting")
    venue.cancel_order = AsyncMock(side_effect=RuntimeError("EOrder:Unknown order"))
    venue.get_order = AsyncMock(side_effect=[read_back])
    await executor._process_cancel(cancel)
    assert (await _command(halt_repo, cancel.command_public_id)).status == "dispatched"
    async with halt_repo.session() as session:
        assert not (await live_halt_status(session)).failed


async def _never_answer(*_: object, **__: object) -> None:
    """Keep a request open until its caller gives up."""
    await asyncio.Event().wait()


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (RuntimeError("EOrder:Unknown order"), (OrderEventEnum.REJECTED, {})),
        (
            AmbiguousOrderCancelError("no answer"),
            (OrderEventEnum.UNKNOWN, {"reason": "no answer; read-back failed: TimeoutError"}),
        ),
    ],
)
async def test_order_that_is_not_read_in_time_keeps_its_cancel_in_flight(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    error: Exception,
    expected: tuple[OrderEventEnum, dict[str, str]],
) -> None:
    """Don't wait long for an order whose cancel failed, because an exit can wait behind it.

    Given: A venue that refuses a cancel or leaves its outcome open, and then never answers
        the read of the order.
    When: The executor processes the frame.
    Then: It gives up the read at its limit and reports the cancel. The attempt stays
        dispatched, so nothing is retried blindly.
    """
    event, details = expected
    await add_rows(halt_repo, halt_order("resting"))
    cancel = await _stopped_cancel(halt_repo, "resting")
    venue.cancel_order = AsyncMock(side_effect=error)
    venue.get_order = AsyncMock(side_effect=_never_answer)
    with (
        patch.object(executor, "_publish_cancel_event", AsyncMock(return_value=True)) as publish,
        patch.object(base_module, "_CANCEL_READ_BACK_TIMEOUT_S", 0.01),
    ):
        await asyncio.wait_for(executor._process_cancel(cancel), timeout=5)
    publish.assert_awaited_once_with(cancel, event, **details)
    assert (await _command(halt_repo, cancel.command_public_id)).status == "dispatched"


async def test_refused_cancel_of_a_cancelled_order_records_its_final_fill(
    halt_repo: SQLAlchemyRepository, executor: _HaltExecutor, venue: MagicMock
) -> None:
    """Complete a cancel that the venue had already carried out.

    Given: A venue that refuses the cancel because the order is already cancelled
        after a partial fill.
    When: The executor reads the order back.
    Then: The terminal event carries the venue's final fill total.
    """
    await add_rows(halt_repo, halt_order("resting"))
    cancel = await _stopped_cancel(halt_repo, "resting")
    venue.cancel_order = AsyncMock(side_effect=RuntimeError("EOrder:Unknown order"))
    venue.get_order = AsyncMock(
        return_value=_snapshot("resting", ExchangeOrderStatusEnum.CANCELED, filled=0.4)
    )
    await executor._process_cancel(cancel)
    assert await _terminal_total(halt_repo) == 0.4


async def _terminal_total(repository: SQLAlchemyRepository) -> float | None:
    """Return the cumulative fill of the single recorded terminal event."""
    async with repository.session() as session:
        event = (
            await session.scalars(
                select(VenueEvent).where(VenueEvent.event_type == "order_terminal")
            )
        ).one()
    return event.cum_fill_size


async def test_placeholder_cancel_reply_proves_no_fill_total(
    halt_repo: SQLAlchemyRepository, executor: _HaltExecutor, venue: MagicMock
) -> None:
    """Do not read a reply without quantities as an unfilled order.

    Given: A venue that confirms the cancel with zero amounts.
    When: The executor records the terminal.
    Then: The event leaves the final fill unknown.
    """
    await add_rows(halt_repo, halt_order("resting"))
    cancel = await _stopped_cancel(halt_repo, "resting")
    venue.cancel_order = AsyncMock(
        return_value=_snapshot("resting", ExchangeOrderStatusEnum.CANCELED, amount=0.0)
    )
    await executor._process_cancel(cancel)
    assert await _terminal_total(halt_repo) is None


async def test_failure_to_record_a_refusal_is_contained(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Survive a database error while recording a refused cancel.

    Given: A refused cancel and a failing status write.
    When: The executor processes the frame.
    Then: It returns normally and the attempt stays dispatched for the venue check.
    """
    await add_rows(halt_repo, halt_order("resting"))
    cancel = await _stopped_cancel(halt_repo, "resting")
    venue.cancel_order = AsyncMock(side_effect=RuntimeError("refused"))
    venue.get_order = AsyncMock(return_value=_snapshot("resting"))
    monkeypatch.setattr(base_module, "fail_cancel_command", AsyncMock(side_effect=OSError))
    await executor._process_cancel(cancel)
    assert (await _command(halt_repo, cancel.command_public_id)).status == "dispatched"


async def test_stop_during_a_paused_send_cancels_the_order_after_its_ack(
    halt_repo: SQLAlchemyRepository, executor: _HaltExecutor, venue: MagicMock
) -> None:
    """Catch an order that left the process just before the stop.

    Given: A create request paused on the wire while its command is still ``created``.
    When: The stop commits, the venue then accepts the order, and the sweep repeats.
    Then: The stop already holds a cancel, and the repeat releases it with the venue id.
    """
    order = await _queued(halt_repo, halt_order("order", status="created", age=timedelta(0)))
    sending, answer = asyncio.Event(), asyncio.Event()

    async def paused(_request: ExchangeOrderRequest) -> ExchangeOrderSnapshot:
        sending.set()
        await answer.wait()
        return _snapshot("order")

    venue.create_order.side_effect = paused
    submit = asyncio.create_task(executor._process_order(order))
    await asyncio.wait_for(sending.wait(), 5)
    held = (await stop(halt_repo)).results[0]
    assert (held.target_status, held.cancel_status) == ("created", "awaiting_target")
    answer.set()
    await submit
    await LiveHaltSweeper(halt_repo).run_once()
    cancel = await _command(halt_repo, held.cancel_command_public_id)
    assert (cancel.status, cancel.exchange_order_id) == ("created", "venue-order")


async def test_order_published_before_the_stop_is_refused_after_it(
    halt_repo: SQLAlchemyRepository, executor: _HaltExecutor, venue: MagicMock
) -> None:
    """Refuse a frame that was still on the bus when the stop committed.

    Given: An exposure-increasing order frame and a stop that commits before it is read.
    When: The executor processes the frame.
    Then: It never reaches the venue and ends with the latch code.
    """
    order = await _queued(
        halt_repo, halt_order("order", side="buy", status="created", age=timedelta(0))
    )
    await stop(halt_repo)
    await executor._process_order(order)
    venue.create_order.assert_not_awaited()
    assert order.client_order_id not in executor.pending_orders
    assert not executor._live_halt_retry_tasks


@pytest.mark.parametrize("exchange", ["walutomat", "kraken_futures"])
async def test_unfenced_executor_refuses_live_submit(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    exchange: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refuse an unfenced executor before it can call its client.

    Given: A queued order and a released latch.
    When: An executor without a fenced claim receives the order.
    Then: The client sees no submit and no reduction retry is scheduled.
    """
    order = await _queued(halt_repo, halt_order("order", status="created", age=timedelta(0)))
    monkeypatch.setattr(executor, "_get_exchange_name", lambda: exchange)
    with pytest.raises(LiveSubmitRefusalError, match="live_halt_unfenced_venue"):
        await executor._require_live_halt_clear(order, exchange)
    await executor._process_order(order.model_copy(update={"exchange": exchange}))
    venue.create_order.assert_not_awaited()
    assert not executor._live_halt_retry_tasks


async def _drain(executor: _HaltExecutor) -> None:
    """Run every held reduction until it is sent or refused."""
    while tasks := tuple(executor._live_halt_retry_tasks):
        await asyncio.gather(*tasks)
        await asyncio.sleep(0)


async def test_drain_yields_for_done_retry_callback(executor: _HaltExecutor) -> None:
    """Finish draining when a retry task already completed before its discard callback ran.

    Given: A retry task tracked in ``_live_halt_retry_tasks`` whose completion queues discard.
    When: The caller resumes in the same event-loop turn before the discard callback runs.
    Then: ``_drain`` yields so the discard callback executes instead of spinning forever.
    """
    loop = asyncio.get_running_loop()
    resume_caller = loop.create_future()

    async def complete_before_caller_resumes() -> None:
        """Queue caller resumption ahead of this task's done-callback."""
        resume_caller.set_result(None)

    task = asyncio.create_task(complete_before_caller_resumes())
    executor._live_halt_retry_tasks.add(task)
    task.add_done_callback(executor._live_halt_retry_tasks.discard)

    await resume_caller
    assert task.done()
    assert task in executor._live_halt_retry_tasks

    await asyncio.wait_for(_drain(executor), timeout=5.0)
    assert not executor._live_halt_retry_tasks


async def test_unreadable_latch_only_delays_a_reduction(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retry a protective sell after a transient latch read failure.

    Given: A cash long and a latch that cannot be read once.
    When: The executor processes a closing sell.
    Then: The sell is held without a rejection and sent on the next check.
    """
    await seed_position(halt_repo, 1)
    order = await _queued(halt_repo, halt_order("order", status="created", age=timedelta(0)))
    read = live_halt_admission.read_live_halt
    broken = AsyncMock(side_effect=[OSError])
    monkeypatch.setattr(live_halt_admission, "read_live_halt", broken)
    await executor._process_order(order)
    venue.create_order.assert_not_awaited()
    assert "order" in executor.pending_orders
    monkeypatch.setattr(live_halt_admission, "read_live_halt", read)
    await _drain(executor)
    venue.create_order.assert_awaited_once()


async def test_reduction_waits_for_its_evidence_under_a_confirmed_stop(
    halt_repo: SQLAlchemyRepository, executor: _HaltExecutor, venue: MagicMock
) -> None:
    """Send a closing sell once its sibling no longer claims the position.

    Given: A stop, a cash long of one and a sibling sell that is still working.
    When: The executor processes another sell and the sibling is then refused.
    Then: The sell is held while unproven and sent afterwards.
    """
    await seed_position(halt_repo, 1)
    sibling = halt_order("sibling", status="dispatched")
    order = await _queued(halt_repo, halt_order("order", status="created", age=timedelta(0)))
    await add_rows(halt_repo, sibling)
    await stop(halt_repo)
    await executor._process_order(order)
    venue.create_order.assert_not_awaited()
    async with halt_repo.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.public_id == sibling.public_id)
            .values(status="rejected")
        )
        await session.commit()
    await _drain(executor)
    venue.create_order.assert_awaited_once()


async def test_unproven_reduction_ends_after_its_last_retry(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bound the wait for evidence that never arrives.

    Given: A sell that stays unproven and a limit of two retries.
    When: The executor processes it.
    Then: It ends as refused with the retryable code and never reaches the venue.
    """
    monkeypatch.setattr(base_module, "_LIVE_HALT_MAX_DEFERRALS", 2)
    refuse = AsyncMock()
    monkeypatch.setattr(executor, "_handle_interlock_blocked_submit", refuse)
    order = await _queued(halt_repo, halt_order("order", status="created", age=timedelta(0)))
    await stop(halt_repo)
    await executor._process_order(order)
    await _drain(executor)
    refuse.assert_awaited_once_with(order, LIVE_HALT_REDUCTION_UNPROVEN)
    venue.create_order.assert_not_awaited()


async def test_deferred_stale_reduction_retains_adopted_order(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep both lookup directions when a stale retry finds an open order.

    Given: A reduction held past its dispatch deadline.
    When: The venue finds the client id on the stale check.
    Then: The executor adopts the order for later fills without sending it again.
    """
    order = await _queued(halt_repo, halt_order("order", status="dispatched"))
    executor.pending_orders["order"] = PendingOrderState(request=order)
    monkeypatch.setattr(executor, "_resolve_dispatch_ttl", lambda: 1.0)
    venue.find_order_by_client_id = AsyncMock(return_value=_snapshot("order"))
    assert executor._defer_possible_reduction(order, LIVE_HALT_REDUCTION_UNPROVEN)
    await _drain(executor)
    venue.find_order_by_client_id.assert_awaited_once_with("order", HALT_MARKET)
    venue.create_order.assert_not_awaited()
    assert executor.pending_orders["order"].exchange_order_id == "venue-order"
    assert executor.client_by_exchange["venue-order"] == "order"


@pytest.mark.parametrize("found", [False, True], ids=["adopted_in_place", "replaced"])
async def test_protective_retry_preserves_adoption_during_stale_lookup(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    stale_protective_order: tuple[TradeCommand, OrderRequestData],
    found: bool,
) -> None:
    """Preserve the newly adopted order when an older lookup returns.

    Given: The executor has deferred a protective child past the dispatch TTL.
    When: Another path adopts the order while the original lookup is in flight.
    Then: The deferred task leaves the adopted order and durable dispatch intact.
    """
    command, order = stale_protective_order
    client_id = order.client_order_id
    pending = PendingOrderState(request=order)
    executor.pending_orders[client_id] = pending
    adopted = PendingOrderState(request=order) if found else pending
    snapshot = _snapshot(client_id)
    publish = executor._publish_order_status
    assert isinstance(publish, AsyncMock)

    async def lookup(_: str, __: str) -> ExchangeOrderSnapshot | None:
        """Complete another adoption before returning the stale lookup's answer."""
        adopted.exchange_order_id = snapshot.id
        executor.pending_orders[client_id] = adopted
        executor.client_by_exchange[snapshot.id] = client_id
        return snapshot if found else None

    executor.settings.trade_command_dispatch_ttl_s = 1.0
    venue.find_order_by_client_id = AsyncMock(side_effect=lookup)
    assert executor._defer_possible_reduction(order, LIVE_HALT_REDUCTION_UNPROVEN)
    await _drain(executor)

    venue.find_order_by_client_id.assert_awaited_once_with(client_id, HALT_MARKET)
    venue.create_order.assert_not_awaited()
    publish.assert_not_awaited()
    assert executor.pending_orders[client_id] is adopted
    assert executor.client_by_exchange[snapshot.id] == client_id
    assert (await _command(halt_repo, command.public_id)).status == "dispatched"
    assert not await halt_repo.get_order_lifecycle_events([client_id])


@pytest.mark.parametrize("tracked", [False, True], ids=["new_tracking", "existing_tracking"])
async def test_protective_retirement_rechecks_tracking_after_durable_lookup(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    stale_protective_order: tuple[TradeCommand, OrderRequestData],
    tracked: bool,
) -> None:
    """Keep venue adoption that wins after absence but before durable retirement.

    Given: The venue reports a stale protective child absent.
    When: Another path adopts it while the retirement's command lookup yields.
    Then: The adopted order survives and the executor makes no retirement or send.
    """
    command, order = stale_protective_order
    client_id = order.client_order_id
    adopted = PendingOrderState(request=order)
    if tracked:
        executor.pending_orders[client_id] = adopted
    read_command = halt_repo.get_active_create_command_by_client_order_id
    venue.find_order_by_client_id = AsyncMock(return_value=None)

    async def lookup(client: str, exchange: str) -> TradeCommandRow | None:
        """Track an adopted order during the post-absence durable lookup."""
        row = await read_command(client, exchange)
        if venue.find_order_by_client_id.await_count:
            adopted.exchange_order_id = "venue-protective"
            executor.pending_orders[client] = adopted
            executor.client_by_exchange["venue-protective"] = client
        return row

    executor.settings.trade_command_dispatch_ttl_s = 1.0
    with patch.object(halt_repo, "get_active_create_command_by_client_order_id", new=lookup):
        if tracked:
            assert executor._defer_possible_reduction(order, LIVE_HALT_REDUCTION_UNPROVEN)
            await _drain(executor)
        else:
            await executor._process_order(order)

    venue.find_order_by_client_id.assert_awaited_once_with(client_id, HALT_MARKET)
    venue.create_order.assert_not_awaited()
    assert executor.pending_orders[client_id] is adopted
    assert executor.client_by_exchange["venue-protective"] == client_id
    assert (await _command(halt_repo, command.public_id)).status == "dispatched"
    assert not await halt_repo.get_order_lifecycle_events([client_id])


@pytest.mark.parametrize("disposition", ["removed", "acknowledged"])
async def test_stale_protective_frame_respects_concurrent_command_disposition(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    stale_protective_order: tuple[TradeCommand, OrderRequestData],
    disposition: str,
) -> None:
    """Leave a command to its durable owner when it no longer awaits a first send.

    Given: A delayed frame whose command is current at preflight.
    When: The active revision disappears or records a venue ID during a stale lookup.
    Then: This executor drops the old frame without publishing or storing a refusal.
    """
    command, order = stale_protective_order
    publish = executor._publish_order_status
    assert isinstance(publish, AsyncMock)

    async def lookup(_: str, __: str) -> None:
        """Commit the concurrent lifecycle change before returning venue absence."""
        async with halt_repo.session() as session:
            statement = update(TradeCommand).where(TradeCommand.public_id == command.public_id)
            if disposition == "removed":
                statement = statement.values(known_to=datetime.now(UTC))
            else:
                statement = statement.values(
                    status="accepted", exchange_order_id="venue-protective"
                )
            await session.execute(statement)
            await session.commit()

    executor.settings.trade_command_dispatch_ttl_s = 1.0
    venue.find_order_by_client_id = AsyncMock(side_effect=lookup)
    await executor._process_order(order)

    client_id = order.client_order_id
    row = await halt_repo.get_active_create_command_by_client_order_id(client_id, "kraken")
    if disposition == "removed":
        assert row is None
    else:
        assert row is not None
        assert (row["status"], row["exchange_order_id"]) == ("accepted", "venue-protective")
    venue.find_order_by_client_id.assert_awaited_once_with(client_id, HALT_MARKET)
    venue.create_order.assert_not_awaited()
    publish.assert_not_awaited()
    assert not await halt_repo.get_order_lifecycle_events([client_id])


async def test_stale_protective_retirement_requires_fenced_repository(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    stale_protective_order: tuple[TradeCommand, OrderRequestData],
) -> None:
    """Defer retirement if the repository cannot take the wallet send fence.

    Given: A repository can prove the material of a stale protective child.
    When: The venue confirms absence but the repository lacks fenced retirement.
    Then: The executor drops the frame without announcing a terminal rejection.
    """
    command, order = stale_protective_order
    client_id = order.client_order_id
    row = await halt_repo.get_active_create_command_by_client_order_id(client_id, "kraken")
    assert row is not None
    repository = MagicMock(spec=Repository)
    repository.session = halt_repo.session
    repository.dialect_name = halt_repo.dialect_name
    repository.get_active_create_command_by_client_order_id = AsyncMock(return_value=row)
    repository.require_consistent_trade_command_material = AsyncMock(return_value=row)
    executor.repository = repository
    executor.settings.trade_command_dispatch_ttl_s = 1.0
    venue.find_order_by_client_id = AsyncMock(return_value=None)

    await executor._process_order(order)

    publish = executor._publish_order_status
    assert isinstance(publish, AsyncMock)
    publish.assert_not_awaited()
    venue.find_order_by_client_id.assert_awaited_once_with(client_id, HALT_MARKET)
    venue.create_order.assert_not_awaited()
    assert (await _command(halt_repo, command.public_id)).status == "dispatched"
    assert not await halt_repo.get_order_lifecycle_events([client_id])


async def test_unlinked_stale_protective_frame_uses_ordinary_rejection(
    halt_repo: SQLAlchemyRepository, executor: _HaltExecutor, venue: MagicMock
) -> None:
    """Use regular staleness disposition for a frame without a durable parent.

    Given: A queued reduce-only bracket frame created without an execution plan.
    When: Its dispatch expires and the venue verifies absence.
    Then: Normal rejection wins and the executor creates no protective retirement marker.
    """
    command = halt_order("unlinked", status="dispatched", leverage=2)
    command.strategy_id = "bracket"
    command.reduce_only = True
    order = await _queued(halt_repo, command)
    executor.settings.trade_command_dispatch_ttl_s = 1.0
    venue.find_order_by_client_id = AsyncMock(return_value=None)

    await executor._process_order(order)

    publish = executor._publish_order_status
    assert isinstance(publish, AsyncMock)
    publish.assert_awaited_once_with(order, OrderEventEnum.REJECTED)
    venue.create_order.assert_not_awaited()
    events = await halt_repo.get_order_lifecycle_events([order.client_order_id])
    assert [event["event_type"] for event in events] == ["order_rejected"]


async def test_protective_retirement_write_failure_leaves_retryable_dispatch(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    stale_protective_order: tuple[TradeCommand, OrderRequestData],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retry an expired protective frame after its retirement transaction rolls back.

    Given: A stale protective child and authoritative absence from the venue.
    When: The retirement event flush succeeds but the transaction fails before commit.
    Then: The initial failure publishes nothing and a later check retires it safely.
    """
    command, order = stale_protective_order
    client_id = order.client_order_id
    executor.settings.trade_command_dispatch_ttl_s = 1.0
    venue.find_order_by_client_id = AsyncMock(return_value=None)
    write = halt_repo.insert_venue_event_in_transaction

    async def interrupted(session: AsyncSession, row: VenueEventInsertRow) -> VenueEvent:
        """Lose the transaction after the refusal has been flushed."""
        await write(session, row)
        raise OSError("retirement transaction interrupted")

    with monkeypatch.context() as patches:
        patches.setattr(halt_repo, "insert_venue_event_in_transaction", interrupted)
        await executor._process_order(order)

    publish = executor._publish_order_status
    assert isinstance(publish, AsyncMock)
    publish.assert_not_awaited()
    assert (await _command(halt_repo, command.public_id)).status == "dispatched"
    assert not await halt_repo.get_order_lifecycle_events([client_id])
    async with halt_repo.session() as session:
        assert client_id in await LiveWalletStore(session, HALT_WALLET).reservations()

    await executor._process_order(order)

    venue.create_order.assert_not_awaited()
    assert venue.find_order_by_client_id.await_count == 2
    assert (await _command(halt_repo, command.public_id)).status == "failed"
    events = await halt_repo.get_order_lifecycle_events([client_id])
    assert [(event["event_type"], event["error"]) for event in events] == [
        ("order_interlock_blocked", PROTECTIVE_DISPATCH_EXPIRED)
    ]


@pytest.mark.parametrize("blocker", ["send_claim", "changed_plan_child"])
async def test_absence_does_not_retire_protective_child_after_fence_changes(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    stale_protective_order: tuple[TradeCommand, OrderRequestData],
    blocker: str,
) -> None:
    """Keep the original dispatch when absence alone cannot prove safe retirement.

    Given: The venue reports an expired protective child absent by client ID.
    When: A send claim or a different linked child is committed during the lookup.
    Then: Both recovery paths retain the command and publish no false refusal.
    """
    command, order = stale_protective_order
    client_id = order.client_order_id
    publish = executor._publish_order_status
    assert isinstance(publish, AsyncMock)

    async def lookup(_: str, __: str) -> None:
        """Change durable wallet or plan ownership before the first absence returns."""
        if venue.find_order_by_client_id.await_count != 1:
            return
        async with halt_repo.live_wallet_writer(HALT_WALLET) as session:
            if blocker == "send_claim":
                deadline = datetime.now(UTC) + timedelta(seconds=30)
                LiveWalletStore(session, HALT_WALLET).record_fact(
                    client_id,
                    "started",
                    {
                        "account_id": "test-account",
                        "quantity": "1",
                        "deadline": deadline.isoformat(),
                    },
                )
            else:
                await session.execute(
                    update(ExecutionPlan)
                    .where(ExecutionPlan.public_id == command.plan_public_id)
                    .values(
                        params={
                            "native_instrument": HALT_MARKET,
                            "child_client_order_ids": ["new-child"],
                        }
                    )
                )
            await session.commit()

    executor.settings.trade_command_dispatch_ttl_s = 1.0
    venue.find_order_by_client_id = AsyncMock(side_effect=lookup)
    await executor._process_order(order)
    await executor._verify_unresolved_dispatched(set())
    await executor._verify_unresolved_dispatched(set())

    assert venue.find_order_by_client_id.await_count == 3
    venue.create_order.assert_not_awaited()
    publish.assert_not_awaited()
    assert (await _command(halt_repo, command.public_id)).status == "dispatched"
    assert not await halt_repo.get_order_lifecycle_events([client_id])
    async with halt_repo.session() as session:
        store = LiveWalletStore(session, HALT_WALLET)
        assert client_id in await store.reservations()
        assert await store.has_send_claim(client_id) is (blocker == "send_claim")


@pytest.mark.parametrize(
    ("blocker", "stale_protective_order"),
    [
        pytest.param("event_wallet", True, id="different_event_wallet"),
        pytest.param("stale_command", True, id="stale_command_public_id"),
        pytest.param("terminal_command", True, id="terminal_command"),
        pytest.param("missing_parent", True, id="missing_open_parent"),
        pytest.param("missing_reservation", False, id="never_reserved"),
    ],
    indirect=["stale_protective_order"],
)
async def test_protective_retirement_requires_exact_durable_scope(
    halt_repo: SQLAlchemyRepository,
    stale_protective_order: tuple[TradeCommand, OrderRequestData],
    blocker: str,
) -> None:
    """Refuse retirement when the caller's evidence or the locked records disagree.

    Given: The retirement caller has verified an expired protective dispatch absent.
    When: Its wallet or command evidence is stale, or the locked prerequisites fail.
    Then: The command and reservation keep their existing state without a refusal marker.
    """
    command, order = stale_protective_order
    client_id = order.client_order_id
    previous = await halt_repo.get_active_create_command_by_client_order_id(client_id, "kraken")
    assert previous is not None
    assert previous["status"] == "dispatched"
    event = _expired_refusal(command)
    expected_status = "dispatched"

    if blocker == "event_wallet":
        event["wallet_public_id"] = str(uuid7())
    elif blocker == "stale_command":
        previous["public_id"] = str(uuid7())
    elif blocker == "terminal_command":
        expected_status = "cancelled"
        assert await halt_repo.update_trade_command_status(
            command.public_id, expected_status, datetime.now(UTC), str(uuid7()), 1
        )
    elif blocker == "missing_parent":
        async with halt_repo.session() as session:
            await session.execute(
                update(ExecutionPlan)
                .where(ExecutionPlan.public_id == command.plan_public_id)
                .values(known_to=datetime.now(UTC))
            )
            await session.commit()

    assert not await retire_expired_protective_child(halt_repo, previous, event)

    current = await _command(halt_repo, command.public_id)
    assert current.status == expected_status
    assert current.last_error is None
    assert not await halt_repo.get_order_lifecycle_events([client_id])
    async with halt_repo.session() as session:
        reservations = await LiveWalletStore(session, HALT_WALLET).reservations()
        assert (client_id in reservations) is (blocker != "missing_reservation")


@pytest.mark.parametrize("status", ["cancelled", "filled", "failed", "accepted"])
async def test_deferred_reduction_rechecks_command_before_send(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    status: str,
) -> None:
    """Leave commands that advanced while deferred to their current owner.

    Given: The executor still holds the original dispatched frame.
    When: Its durable command is terminal or accepted at retry time.
    Then: The old frame is retired without another venue call or status change.
    """
    command = halt_order("order", status="dispatched", age=timedelta(0))
    order = await _queued(halt_repo, command)
    executor.pending_orders["order"] = PendingOrderState(request=order)
    wake = asyncio.Event()
    lookup = halt_repo.get_active_create_command_by_client_order_id

    async def delayed(client_id: str, exchange: str) -> TradeCommandRow | None:
        """Release the first durable read after the concurrent lifecycle write commits."""
        await wake.wait()
        return await lookup(client_id, exchange)

    monkeypatch.setattr(halt_repo, "get_active_create_command_by_client_order_id", delayed)
    assert executor._defer_possible_reduction(order, LIVE_HALT_REDUCTION_UNPROVEN)
    async with halt_repo.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.public_id == command.public_id)
            .values(status=status)
        )
        await session.commit()
    wake.set()
    await _drain(executor)
    venue.create_order.assert_not_awaited()
    assert "order" not in executor.pending_orders
    assert (await _command(halt_repo, command.public_id)).status == status


@pytest.mark.parametrize("change", ["replaced", "unreadable"])
async def test_deferred_reduction_requires_current_pending_and_command(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    """Fail closed without removing someone else's tracking state.

    Given: A reduction is scheduled for retry.
    When: Its pending entry changes or the durable status cannot be read.
    Then: No order is sent and any replacement entry survives.
    """
    order = await _queued(halt_repo, halt_order("order", status="created", age=timedelta(0)))
    executor.pending_orders["order"] = PendingOrderState(request=order)
    publish = AsyncMock(return_value=True)
    monkeypatch.setattr(executor, "_publish_order_status", publish)
    assert executor._defer_possible_reduction(order, LIVE_HALT_REDUCTION_UNPROVEN)
    replacement = PendingOrderState(request=order)

    if change == "replaced":
        executor.pending_orders["order"] = replacement
    else:
        monkeypatch.setattr(
            halt_repo,
            "get_active_create_command_by_client_order_id",
            AsyncMock(side_effect=OSError),
        )
    await _drain(executor)
    venue.create_order.assert_not_awaited()
    publish.assert_not_awaited()
    assert executor.pending_orders.get("order") is (None if change == "unreadable" else replacement)


@pytest.mark.parametrize("recovers", [True, False], ids=["restored", "exhausted"])
async def test_deferred_reduction_rechecks_unreadable_live_mode(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    recovers: bool,
) -> None:
    """Keep the original reduction through a failed mode read and bound its retries.

    Given: The executor has deferred a dispatched closing sell.
    When: The next mode read fails and a second read either recovers or fails.
    Then: The executor sends once after recovery or leaves the order for reconciliation.
    """
    await seed_position(halt_repo, 1)
    command = halt_order("order", status="dispatched", age=timedelta(0))
    order = await _queued(halt_repo, command)
    pending = PendingOrderState(request=order)
    executor.pending_orders["order"] = pending
    monkeypatch.setattr(base_module, "_LIVE_HALT_MAX_DEFERRALS", 2)
    read = AsyncMock(side_effect=[OSError(), "enabled" if recovers else OSError()])
    monkeypatch.setattr(executor, "_settings_service", MagicMock(get_setting_fresh=read))
    assert executor._defer_possible_reduction(order, LIVE_HALT_REDUCTION_UNPROVEN)
    await executor._process_order(order)
    await _drain(executor)
    assert read.await_count == 2
    assert not await halt_repo.has_venue_event("order", "order_interlock_blocked")
    if recovers:
        venue.create_order.assert_awaited_once()
        assert executor.pending_orders["order"] is pending
        assert pending.exchange_order_id == "venue-order"
    else:
        venue.create_order.assert_not_awaited()
        assert "order" not in executor.pending_orders
        assert (await _command(halt_repo, command.public_id)).status == "dispatched"
        assert not await halt_repo.has_venue_event("order", "order_rejected")


@pytest.mark.parametrize("mode", ["enabled", "halted", "reduce_only", "unavailable"])
async def test_deferred_reduction_adopted_during_mode_read(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    """Keep the reconciler's order intact for every interlock result.

    Given: The executor deferred a dispatched reduction.
    When: Reconciliation adopts its venue order while the mode read yields.
    Then: The old retry neither submits nor records or publishes a refusal.
    """
    command = halt_order("order", status="dispatched", age=timedelta(0))
    order = await _queued(halt_repo, command)
    executor.pending_orders["order"] = PendingOrderState(request=order)
    replacement = PendingOrderState(request=order, exchange_order_id="venue-order")
    publish = AsyncMock(return_value=True)

    async def read_mode() -> str:
        """Adopt the venue order before returning the durable mode."""
        executor.pending_orders["order"] = replacement
        executor.client_by_exchange["venue-order"] = "order"
        return base_module._LIVE_TRADING_UNAVAILABLE if mode == "unavailable" else mode

    monkeypatch.setattr(executor, "_publish_order_status", publish)
    monkeypatch.setattr(executor, "_read_live_trading_mode", read_mode)
    assert executor._defer_possible_reduction(order, LIVE_HALT_REDUCTION_UNPROVEN)
    await _drain(executor)
    venue.create_order.assert_not_awaited()
    assert not await halt_repo.has_venue_event("order", "order_interlock_blocked")
    assert (await _command(halt_repo, command.public_id)).status == "dispatched"
    publish.assert_not_awaited()
    assert executor.pending_orders["order"] is replacement
    assert executor.client_by_exchange["venue-order"] == "order"


async def test_deferred_reduction_cancelled_during_mode_read(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Revalidate the command after reading the interlock.

    Given: The retry has seen a dispatched command and still owns the frame.
    When: Another writer commits cancellation during an enabled mode read.
    Then: The retry releases the old frame and leaves the cancellation intact.
    """
    command = halt_order("order", status="dispatched", age=timedelta(0))
    order = await _queued(halt_repo, command)
    executor.pending_orders["order"] = PendingOrderState(request=order)

    async def read_mode() -> str:
        """Commit a terminal revision before the last submit check."""
        assert await halt_repo.update_trade_command_status(
            command.public_id, "cancelled", datetime.now(UTC), str(uuid7()), 1
        )
        return "enabled"

    monkeypatch.setattr(executor, "_read_live_trading_mode", read_mode)
    assert executor._defer_possible_reduction(order, LIVE_HALT_REDUCTION_UNPROVEN)
    await _drain(executor)
    venue.create_order.assert_not_awaited()
    assert (await _command(halt_repo, command.public_id)).status == "cancelled"
    assert "order" not in executor.pending_orders


async def test_deferred_reduction_adopted_during_final_status_read(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the replacement even when adoption races the last durable lookup.

    Given: The interlock has enabled a deferred order.
    When: Reconciliation adopts the order during the final command read.
    Then: The old frame cannot submit or remove the adopted order.
    """
    order = await _queued(halt_repo, halt_order("order", status="created", age=timedelta(0)))
    executor.pending_orders["order"] = PendingOrderState(request=order)
    replacement = PendingOrderState(request=order, exchange_order_id="venue-order")
    lookup = halt_repo.get_active_create_command_by_client_order_id

    async def adopt(client_id: str, exchange: str) -> TradeCommandRow | None:
        """Replace ownership before returning an otherwise sendable command."""
        executor.pending_orders[client_id] = replacement
        return await lookup(client_id, exchange)

    async def read_mode() -> str:
        """Let the next command read race adoption."""
        monkeypatch.setattr(halt_repo, "get_active_create_command_by_client_order_id", adopt)
        return "enabled"

    monkeypatch.setattr(executor, "_read_live_trading_mode", read_mode)
    assert executor._defer_possible_reduction(order, LIVE_HALT_REDUCTION_UNPROVEN)
    await _drain(executor)
    venue.create_order.assert_not_awaited()
    assert executor.pending_orders["order"] is replacement


@pytest.mark.parametrize("gate", ["_reject_if_stale", "_is_live_trading_interlocked"])
async def test_held_reduction_obeys_ttl_and_live_mode(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    gate: str,
) -> None:
    """Never send a held order that expired or whose live mode was turned off.

    Given: A held reduction.
    When: The dispatch TTL or the live mode refuses it before the retry.
    Then: It is not sent.
    """
    order = await _queued(halt_repo, halt_order("order", status="created", age=timedelta(0)))
    await stop(halt_repo)
    await executor._process_order(order)
    monkeypatch.setattr(executor, gate, AsyncMock(return_value=True))
    await _drain(executor)
    venue.create_order.assert_not_awaited()


async def test_stopping_the_executor_drops_held_reductions(
    halt_repo: SQLAlchemyRepository, executor: _HaltExecutor, venue: MagicMock
) -> None:
    """Leave no background submit behind after shutdown.

    Given: A held reduction.
    When: The executor stops.
    Then: The retry is cancelled and nothing is sent.
    """
    order = await _queued(halt_repo, halt_order("order", status="created", age=timedelta(0)))
    await stop(halt_repo)
    await executor._process_order(order)
    tasks = tuple(executor._live_halt_retry_tasks)
    assert len(tasks) == 1
    await executor.stop()
    await asyncio.gather(*tasks, return_exceptions=True)
    assert tasks[0].cancelled()
    venue.create_order.assert_not_awaited()


async def test_reconciliation_cancels_an_unclaimed_venue_order(
    halt_repo: SQLAlchemyRepository, executor: _HaltExecutor, venue: MagicMock
) -> None:
    """Run the venue check in every reconciliation cycle, even if it fails once.

    Given: A stop and an open venue order nobody stored.
    When: The venue check fails in one cycle and works in the next.
    Then: The first failure is contained and the order is then cancelled.
    """
    await stop(halt_repo)
    venue.get_orders.side_effect = RuntimeError("venue down")
    await executor._enforce_live_halt_at_venue(venue)
    venue.get_orders.side_effect = None
    venue.get_orders.return_value = [_snapshot("probe")]
    venue.cancel_order = AsyncMock(
        return_value=_snapshot("probe", ExchangeOrderStatusEnum.CANCELED)
    )
    await executor._reconcile_with_exchange()
    venue.cancel_order.assert_awaited_once_with("venue-probe", HALT_MARKET)


@pytest.mark.parametrize("short", [False, True], ids=["long", "short"])
@pytest.mark.parametrize(
    ("quantity", "setting"),
    [(1.0, "true"), (1.1, "true"), (1.0, "false"), (1.0, None)],
)
async def test_final_cap_check_passes_only_a_proven_reduction(
    halt_repo: SQLAlchemyRepository,
    venue: MagicMock,
    short: bool,
    quantity: float,
    setting: str | None,
) -> None:
    """Apply the reduction exemption to the last check before the venue.

    Given: A cash long or margin short and a queued close with its own client id.
    When: The executor rechecks the order right before the wallet claim.
    Then: The exact opted-in close passes, and larger or non-opted-in orders stay capped.
    """
    leverage = 2 if short else None
    await seed_position(halt_repo, -1.0 if short else 1.0, leverage=leverage)
    if setting is not None:
        await seed_cap_reduction_exemption(halt_repo, setting)
    service = _HaltExecutor(halt_repo, venue)
    command = halt_order(
        "closing", side="buy" if short else "sell", quantity=quantity, leverage=leverage
    )
    command.reduce_only = short
    order = await _queued(halt_repo, command)
    with patch.object(service, "_require_current_submit_caps", AsyncMock()):
        if setting == "true" and quantity == 1.0:
            await service._require_final_live_notional(order, "kraken")
            return
        with pytest.raises(LiveSubmitRefusalError, match="live_order_notional_cap_exceeded"):
            await service._require_final_live_notional(order, "kraken")


@pytest.mark.parametrize(
    ("side", "failure", "code"),
    [
        ("sell", TimeoutError(), LIVE_CAP_REDUCTION_UNPROVEN),
        ("buy", TimeoutError(), LIVE_ORDER_NOTIONAL_CAP_EXCEEDED),
        ("sell", RuntimeError("broken"), LIVE_ORDER_NOTIONAL_CAP_EXCEEDED),
    ],
)
async def test_final_cap_check_out_of_time_is_final_only_for_new_exposure(
    halt_repo: SQLAlchemyRepository, venue: MagicMock, side: str, failure: Exception, code: str
) -> None:
    """Separate a slow final check from a refusal.

    Given: A queued order and a final cap check that times out or breaks.
    When: The executor runs the check right before the wallet claim.
    Then: Only a timed out sell gets the retryable code.
    """
    service = _HaltExecutor(halt_repo, venue)
    order = await _queued(halt_repo, halt_order("order", side=side))
    with (
        patch.object(service, "_require_current_submit_caps", AsyncMock()),
        patch.object(
            base_module, "require_live_notional_or_reduction", AsyncMock(side_effect=failure)
        ),
        pytest.raises(LiveSubmitRefusalError, match=code),
    ):
        await service._require_final_live_notional(order, "kraken")


async def test_unproven_cap_exemption_only_delays_a_reduction(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Hold a closing sell until the cap can read its proof.

    Given: A cash long and a final cap check that is unproven once.
    When: The executor processes a closing sell.
    Then: The sell is held without a rejection and sent on the next check.
    """
    await seed_position(halt_repo, 1)
    order = await _queued(halt_repo, halt_order("order", status="created", age=timedelta(0)))
    check = AsyncMock(side_effect=[LiveSubmitRefusalError(LIVE_CAP_REDUCTION_UNPROVEN), None])
    monkeypatch.setattr(executor, "_require_final_live_notional", check)
    await executor._process_order(order)
    venue.create_order.assert_not_awaited()
    assert "order" in executor.pending_orders
    await _drain(executor)
    venue.create_order.assert_awaited_once()
    assert check.await_count == 2


@pytest.mark.parametrize(
    ("code", "sent"),
    [
        (LIVE_WALLET_EXIT_CONTESTED, 2),
        (LIVE_WALLET_EXPOSURE_UNVERIFIABLE, 2),
        (LIVE_WALLET_EXIT_NOT_COVERED, 1),
    ],
)
async def test_undecided_exit_is_sent_again_without_a_halt(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    code: str,
    sent: int,
) -> None:
    """Retry a close that the wallet can't prove yet, but not one it can't cover.

    Given: No halt, a cash long and a send claim that refuses a closing sell once.
    When: The executor processes the sell and its retries end.
    Then: A sell that is contested, or whose account couldn't be read, reaches the venue
        adapter again. An uncovered one is final.
    """
    await seed_position(halt_repo, 1)
    order = await _queued(halt_repo, halt_order("order", status="created", age=timedelta(0)))
    accepted = venue.create_order.return_value
    venue.create_order.side_effect = [LiveSubmitRefusalError(code), accepted]
    await executor._process_order(order)
    assert ("order" in executor.pending_orders) is (sent == 2)
    await _drain(executor)
    assert venue.create_order.await_count == sent


@pytest.mark.parametrize(
    "terms",
    [("buy", None, HALT_MARKET), ("sell", 2, HALT_MARKET), ("sell", None, "EUR-USD")],
    ids=["cash_buy", "leveraged_sell_without_reduce_only", "cash_sell_of_euros"],
)
async def test_entry_is_not_sent_again_when_the_wallet_is_unread(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    terms: tuple[str, int | None, str],
) -> None:
    """Hold an order that can add exposure after a single failed account read.

    Given: A buy, a leveraged sell without reduce-only or a sell of euros, and an account
        that can't be read once.
    When: The executor processes the order.
    Then: It makes one attempt and plans no other. The command keeps its state without a refusal.
    """
    side, leverage, instrument = terms
    command = halt_order(
        "order", side=side, status="dispatched", age=timedelta(0), leverage=leverage
    )
    command.instrument = instrument
    order = await _queued(halt_repo, command)
    accepted = venue.create_order.return_value
    venue.create_order.side_effect = [
        LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE),
        accepted,
    ]
    await executor._process_order(order)
    assert not executor._live_halt_retry_tasks
    assert "order" not in executor.pending_orders
    venue.create_order.assert_awaited_once()
    assert not await halt_repo.get_order_lifecycle_events(["order"])
    assert (await _command(halt_repo, command.public_id)).status == "dispatched"


@pytest.mark.parametrize("recovers", [True, False], ids=["restored", "exhausted"])
async def test_first_submit_reduction_retries_after_unreadable_live_mode(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    recovers: bool,
) -> None:
    """Retry a first-attempt reduction after an unreadable live mode and bound retries.

    Given: A dispatched closing sell with no pending entry yet and a failing mode read.
    When: The first submit runs, a duplicate arrives before retry, and retries recover or fail.
    Then: Ownership stays on the original request and sends once on recovery or stays recoverable.
    """
    await seed_position(halt_repo, 1)
    command = halt_order("order", status="dispatched", age=timedelta(0))
    order = await _queued(halt_repo, command)
    assert "order" not in executor.pending_orders
    monkeypatch.setattr(base_module, "_LIVE_HALT_MAX_DEFERRALS", 2)
    outcomes = [OSError(), "enabled"] if recovers else [OSError(), OSError(), OSError()]
    read = AsyncMock(side_effect=outcomes)
    monkeypatch.setattr(executor, "_settings_service", MagicMock(get_setting_fresh=read))
    notional = executor._require_final_live_notional
    wallet_place = executor._place_wallet_checked_order
    assert isinstance(notional, AsyncMock)
    assert isinstance(wallet_place, AsyncMock)

    await executor._process_order(order)
    venue.create_order.assert_not_awaited()
    notional.assert_not_awaited()
    wallet_place.assert_not_awaited()
    pending = executor.pending_orders["order"]
    assert pending.live_halt_deferrals == 1
    assert len(executor._live_halt_retry_tasks) == 1

    await executor._process_order(order)
    assert read.await_count == 1
    assert executor.pending_orders["order"] is pending
    assert len(executor._live_halt_retry_tasks) == 1

    await _drain(executor)
    assert read.await_count == len(outcomes)
    assert not await halt_repo.has_venue_event("order", "order_interlock_blocked")
    if recovers:
        notional.assert_awaited_once_with(order, "kraken")
        wallet_place.assert_awaited_once()
        venue.create_order.assert_awaited_once()
        assert executor.pending_orders["order"] is pending
        assert pending.exchange_order_id == "venue-order"
    else:
        notional.assert_not_awaited()
        wallet_place.assert_not_awaited()
        venue.create_order.assert_not_awaited()
        assert "order" not in executor.pending_orders
        assert (await _command(halt_repo, command.public_id)).status == "dispatched"
        assert not await halt_repo.has_venue_event("order", "order_rejected")


@pytest.mark.parametrize(
    "order_terms",
    [
        pytest.param(("buy", None, False), id="cash_buy"),
        pytest.param(("sell", 2, False), id="leveraged_sell_without_reduce_only"),
    ],
)
async def test_first_submit_non_reduction_skips_mode_retry(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    order_terms: tuple[str, int | None, bool],
) -> None:
    """Never schedule a deferred reduction retry for an order that can increase exposure.

    Given: A buy or leveraged non-reduce-only sell starting with no pending entry.
    When: The first live-mode read fails.
    Then: The order is held without creating a pending entry, scheduling retries, or sending.
    """
    side, leverage, reduce_only = order_terms
    command = halt_order(
        "order", side=side, status="dispatched", age=timedelta(0), leverage=leverage
    )
    command.reduce_only = reduce_only
    order = await _queued(halt_repo, command)
    executor._settings_service = MagicMock(get_setting_fresh=AsyncMock(side_effect=OSError()))

    await executor._process_order(order)

    venue.create_order.assert_not_awaited()
    assert "order" not in executor.pending_orders
    assert not executor._live_halt_retry_tasks
    assert not await halt_repo.has_venue_event("order", "order_interlock_blocked")
    assert (await _command(halt_repo, command.public_id)).status == "dispatched"


@pytest.mark.parametrize(
    "blocker",
    ["unproven_reduction", "exposure_increase_under_halt", "wallet_refusal", "halted_mode"],
)
async def test_first_submit_mode_retry_enforces_checks_after_recovery(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    blocker: str,
) -> None:
    """Enforce halt, reduction proof, wallet, and mode checks after a first-attempt mode retry.

    Given: A closing sell deferred by a failed first live-mode read with no initial pending entry.
    When: The retry runs against an unproven reduction, latched non-reduction, wallet error, or halt.
    Then: Normal checks refuse or hold the order within the retry bound and never reach the venue.
    """
    if blocker == "unproven_reduction":
        await seed_position(halt_repo, 1)
        await add_rows(halt_repo, halt_order("sibling", status="dispatched"))
    elif blocker == "exposure_increase_under_halt":
        await seed_position(halt_repo, 0.5)
    command = halt_order("order", status="dispatched", age=timedelta(0))
    order = await _queued(halt_repo, command)
    monkeypatch.setattr(base_module, "_LIVE_HALT_MAX_DEFERRALS", 2)
    second_mode = "halted" if blocker == "halted_mode" else "enabled"
    read = AsyncMock(side_effect=[OSError(), second_mode, second_mode])
    monkeypatch.setattr(executor, "_settings_service", MagicMock(get_setting_fresh=read))
    if blocker in {"unproven_reduction", "exposure_increase_under_halt"}:
        await stop(halt_repo)
    if blocker == "wallet_refusal":
        monkeypatch.setattr(
            executor,
            "_place_wallet_checked_order",
            AsyncMock(side_effect=LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE)),
        )

    await executor._process_order(order)
    assert executor.pending_orders["order"].live_halt_deferrals == 1
    await _drain(executor)

    venue.create_order.assert_not_awaited()
    assert "order" not in executor.pending_orders
    events = await halt_repo.get_order_lifecycle_events(["order"])
    if blocker == "wallet_refusal":
        assert not events
        assert (await _command(halt_repo, command.public_id)).status == "dispatched"
        return
    expected_reason = {
        "unproven_reduction": LIVE_HALT_REDUCTION_UNPROVEN,
        "exposure_increase_under_halt": LIVE_HALT_LATCHED,
        "halted_mode": "order_interlock_blocked",
    }[blocker]
    assert [(event["event_type"], event["error"]) for event in events] == [
        ("order_interlock_blocked", expected_reason)
    ]
    assert (await _command(halt_repo, command.public_id)).status == "failed"


@pytest.mark.parametrize("event", ["stale", "cancelled", "stopped"])
async def test_first_submit_mode_retry_respects_deadline_cancellation_and_stop(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    event: str,
) -> None:
    """Stop a first-attempt mode retry on expiry, command cancellation, or executor shutdown.

    Given: A closing sell deferred by a failed first live-mode read with no initial pending entry.
    When: The command expires, transitions to cancelled, or the executor stops before retry sends.
    Then: No order reaches the venue and lifecycle state matches the interruption.
    """
    await seed_position(halt_repo, 1)
    age = timedelta(seconds=5) if event == "stale" else timedelta(0)
    command = halt_order("order", status="dispatched", age=age)
    order = await _queued(halt_repo, command)
    read = AsyncMock(side_effect=[OSError(), "enabled"])
    monkeypatch.setattr(executor, "_settings_service", MagicMock(get_setting_fresh=read))
    executor.settings.trade_command_dispatch_ttl_s = 60.0
    release_retry: asyncio.Event | None = None
    if event == "cancelled":
        release_retry = asyncio.Event()
        real_owns = executor._owns_sendable_reduction

        async def hold_until_cancelled(client_id: str, pending: PendingOrderState) -> bool:
            """Pause the deferred retry check until the test commits command cancellation."""
            assert release_retry is not None
            await release_retry.wait()
            return await real_owns(client_id, pending)

        monkeypatch.setattr(executor, "_owns_sendable_reduction", hold_until_cancelled)

    await executor._process_order(order)
    assert "order" in executor.pending_orders
    tasks = tuple(executor._live_halt_retry_tasks)
    assert len(tasks) == 1

    if event == "stale":
        executor.settings.trade_command_dispatch_ttl_s = 1.0
        venue.find_order_by_client_id = AsyncMock(return_value=None)
        await _drain(executor)
        venue.find_order_by_client_id.assert_awaited_once_with("order", HALT_MARKET)
        assert "order" not in executor.pending_orders
        assert await halt_repo.has_venue_event("order", "order_rejected")
    elif event == "cancelled":
        assert await halt_repo.update_trade_command_status(
            command.public_id, "cancelled", datetime.now(UTC), str(uuid7()), 1
        )
        assert release_retry is not None
        release_retry.set()
        await _drain(executor)
        assert "order" not in executor.pending_orders
        assert (await _command(halt_repo, command.public_id)).status == "cancelled"
        assert read.await_count == 1
    else:
        await executor.stop()
        await asyncio.gather(*tasks, return_exceptions=True)
        assert tasks[0].cancelled()
    venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("mode", ["enabled", "halted", "reduce_only", "unavailable"])
async def test_first_submit_reduction_adopted_during_first_mode_read(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    """Preserve a concurrently adopted order across every first-submit interlock outcome.

    Given: A closing sell starting with no pending entry.
    When: Reconciliation adopts the venue order while the first live-mode read yields.
    Then: The first submit neither sends nor defers nor writes a refusal and keeps the adoption.
    """
    command = halt_order("order", status="dispatched", age=timedelta(0))
    order = await _queued(halt_repo, command)
    replacement = PendingOrderState(request=order, exchange_order_id="venue-order")
    publish = AsyncMock(return_value=True)

    async def read_mode() -> str:
        """Adopt the venue order before returning the first live-mode read."""
        executor.pending_orders["order"] = replacement
        executor.client_by_exchange["venue-order"] = "order"
        return base_module._LIVE_TRADING_UNAVAILABLE if mode == "unavailable" else mode

    monkeypatch.setattr(executor, "_publish_order_status", publish)
    monkeypatch.setattr(executor, "_read_live_trading_mode", read_mode)

    await executor._process_order(order)

    venue.create_order.assert_not_awaited()
    assert not executor._live_halt_retry_tasks
    assert not await halt_repo.has_venue_event("order", "order_interlock_blocked")
    assert (await _command(halt_repo, command.public_id)).status == "dispatched"
    publish.assert_not_awaited()
    assert executor.pending_orders["order"] is replacement
    assert executor.client_by_exchange["venue-order"] == "order"


@pytest.mark.parametrize("tracking", ["pending", "unhealed_accept"])
async def test_first_submit_reduction_adopted_before_first_mode_read(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    tracking: str,
) -> None:
    """Avoid overwriting tracking added while preflight checks yielded before the mode read.

    Given: A closing sell that passes the initial duplicate check with no pending entry.
    When: Another path records a pending adoption or unhealed accept during dispatch-guard check.
    Then: The first submit stops before reading live mode and leaves the new tracking intact.
    """
    command = halt_order("order", status="dispatched", age=timedelta(0))
    order = await _queued(halt_repo, command)
    replacement = PendingOrderState(request=order, exchange_order_id="venue-order")
    unhealed_event: RecordVenueEventParams = {
        "event_type": "order_accepted",
        "exchange_name": "kraken",
        "instrument": HALT_MARKET,
        "client_order_id": "order",
        "exchange_order_id": "venue-order",
        "side": "sell",
    }
    original_guard = executor._require_dispatch_guard
    read = AsyncMock(return_value="enabled")

    async def guard_with_concurrent_adoption(request: OrderRequestData) -> None:
        """Simulate concurrent tracking appearing while dispatch guard awaits."""
        await original_guard(request)
        if tracking == "pending":
            executor.pending_orders["order"] = replacement
        else:
            executor._unhealed_accept_events["order"] = unhealed_event

    monkeypatch.setattr(executor, "_require_dispatch_guard", guard_with_concurrent_adoption)
    monkeypatch.setattr(executor, "_read_live_trading_mode", read)

    await executor._process_order(order)

    read.assert_not_awaited()
    venue.create_order.assert_not_awaited()
    assert not executor._live_halt_retry_tasks
    if tracking == "pending":
        assert executor.pending_orders["order"] is replacement
    else:
        assert "order" not in executor.pending_orders
        assert executor._unhealed_accept_events["order"] is unhealed_event


@pytest.mark.parametrize("outcome", ["cancelled_read", "interlocked_without_deferral"])
async def test_first_submit_reduction_clears_unscheduled_pending_entry(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    outcome: str,
) -> None:
    """Drop the pre-registered reduction entry when the first mode check never schedules a retry.

    Given: A closing sell starting with no pending entry.
    When: The first mode read is cancelled mid-flight or returns interlocked without deferring.
    Then: The temporary pending entry is removed so reconciliation and replays stay unblocked.
    """
    order = await _queued(halt_repo, halt_order("order", status="dispatched", age=timedelta(0)))
    if outcome == "cancelled_read":
        started = asyncio.Event()

        async def blocked_read() -> str:
            """Hold the first mode read open until the submit task is cancelled."""
            started.set()
            await asyncio.Future()
            return "enabled"

        monkeypatch.setattr(executor, "_read_live_trading_mode", blocked_read)
        submit = asyncio.create_task(executor._process_order(order))
        await asyncio.wait_for(started.wait(), 5)
        assert "order" in executor.pending_orders
        submit.cancel()
        with pytest.raises(asyncio.CancelledError):
            await submit
    else:
        monkeypatch.setattr(executor, "_is_live_trading_interlocked", AsyncMock(return_value=True))
        await executor._process_order(order)

    assert "order" not in executor.pending_orders
    assert not executor._live_halt_retry_tasks
    venue.create_order.assert_not_awaited()


async def test_first_submit_reduce_only_margin_exit_retries_after_unreadable_mode(
    halt_repo: SQLAlchemyRepository,
    executor: _HaltExecutor,
    venue: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retry a first-attempt reduce-only margin close after a transient mode read failure.

    Given: A short margin position and a reduce-only buy starting with no pending entry.
    When: The first live-mode read fails and the retry reads enabled under a latched stop.
    Then: The exit passes reduction verification and sends once to the simulated venue.
    """
    await seed_position(halt_repo, -1.0, leverage=2)
    command = halt_order("order", side="buy", status="dispatched", age=timedelta(0), leverage=2)
    command.reduce_only = True
    order = await _queued(halt_repo, command)
    read = AsyncMock(side_effect=[OSError(), "enabled"])
    monkeypatch.setattr(executor, "_settings_service", MagicMock(get_setting_fresh=read))
    await stop(halt_repo)

    await executor._process_order(order)
    venue.create_order.assert_not_awaited()
    pending = executor.pending_orders["order"]
    assert pending.live_halt_deferrals == 1

    await _drain(executor)
    assert read.await_count == 2
    venue.create_order.assert_awaited_once()
    assert executor.pending_orders["order"] is pending
    assert pending.exchange_order_id == "venue-order"


@pytest.mark.parametrize(
    "timeout_error",
    [
        ccxt.RequestTimeout("kraken POST CancelOrder timed out"),
        TimeoutError("socket read timed out"),
    ],
)
async def test_unanswered_spot_cancel_leaves_attempt_dispatched_and_lets_exit_submit(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    timeout_error: Exception,
) -> None:
    """Report an unknown Spot cancel and let the next exit reach the venue.

    Given: A latched stop with an open 2x long position, a resting buy whose cancel
        times out without a venue refusal, and a reduce-only exit queued right behind it.
    When: ``_process_cancel`` handles the timed-out cancel and ``_process_order`` handles
        the queued exit immediately afterwards.
    Then: The executor publishes UNKNOWN, leaves the command dispatched for reconciliation,
        and submits the exit without an inline order lookup after the cancel timeout.
    """
    await seed_position(halt_repo, 1.0, leverage=2)
    await add_rows(halt_repo, halt_order("resting-buy"))
    cancel = await _stopped_cancel(halt_repo, "resting-buy")
    exit_cmd = halt_order(
        "manual-exit", side="sell", status="dispatched", age=timedelta(seconds=6), leverage=2
    )
    exit_cmd.reduce_only = True
    exit_order = await _queued(halt_repo, exit_cmd)
    executor = KrakenOrderExecutor(wallet_public_id=HALT_WALLET)
    executor.repository = halt_repo
    executor._settings_service = MagicMock(get_setting_fresh=AsyncMock(return_value="enabled"))
    monkeypatch.setattr(executor, "_resolve_dispatch_ttl", lambda: 30.0)
    monkeypatch.setattr(executor, "_require_final_live_notional", AsyncMock())
    monkeypatch.setattr(
        executor, "_place_wallet_checked_order", AsyncMock(side_effect=_place_with_test_client)
    )
    monkeypatch.setattr(executor, "_publish_order_status", AsyncMock(return_value=True))
    publish = AsyncMock(return_value=True)
    monkeypatch.setattr(executor, "_publish_cancel_event", publish)
    client = KrakenExchangeClient(api_key="key", api_secret="secret", enable_rate_limit=False)
    executor.exchange_client = client
    cancel_order = AsyncMock(side_effect=timeout_error)
    lookup = AsyncMock(side_effect=AssertionError("unexpected post-timeout read-back"))
    create = AsyncMock(return_value=_snapshot("order"))
    monkeypatch.setattr(client._ccxt_client, "cancel_order", cancel_order)
    monkeypatch.setattr(client._ccxt_client, "fetch_order", lookup)
    monkeypatch.setattr(client, "create_order", create)

    try:
        await executor._process_cancel(cancel)
        await executor._process_order(exit_order)
    finally:
        await client.disconnect()

    cancel_order.assert_awaited_once()
    lookup.assert_not_awaited()
    publish.assert_awaited_once_with(
        cancel, OrderEventEnum.UNKNOWN, reason="Kraken CancelOrder outcome unknown"
    )
    assert (await _command(halt_repo, cancel.command_public_id)).status == "dispatched"
    create.assert_awaited_once()
    assert executor.pending_orders["manual-exit"].exchange_order_id == "venue-order"


@pytest.fixture
async def rehearsal_executor(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[KrakenOrderExecutor]:
    """Use a real Spot client and executor with scripted I/O for the rehearsal."""
    service = KrakenOrderExecutor(wallet_public_id=HALT_WALLET)
    service.repository = halt_repo
    service._settings_service = MagicMock(get_setting_fresh=AsyncMock(return_value="enabled"))
    monkeypatch.setattr(service, "_resolve_dispatch_ttl", lambda: 30.0)
    monkeypatch.setattr(service, "_require_final_live_notional", AsyncMock())
    monkeypatch.setattr(
        service, "_place_wallet_checked_order", AsyncMock(side_effect=_place_with_test_client)
    )
    monkeypatch.setattr(service, "_publish_cancel_event", AsyncMock(return_value=True))
    monkeypatch.setattr(service, "_close_unsent", AsyncMock(return_value=True))
    client = KrakenExchangeClient(api_key="key", api_secret="secret", enable_rate_limit=False)
    service.exchange_client = client
    try:
        yield service
    finally:
        await client.disconnect()


async def _rehearsal_exit(repository: SQLAlchemyRepository, client_id: str) -> OrderRequestData:
    """Accept a new reducing exit while STOP is latched."""
    command = halt_order(client_id, side="sell", status="dispatched", age=timedelta(0), leverage=2)
    command.reduce_only = True
    return await _queued(repository, command)


async def _fill_rehearsal_exit(service: KrakenOrderExecutor, exchange_order_id: str) -> None:
    """Deliver a terminal execution from the simulated venue stream."""
    await service._process_execution(
        ExecutionUpdate(
            order_id=exchange_order_id,
            exec_type="trade",
            symbol=HALT_MARKET,
            side=OrderSideEnum.SELL,
            order_type=ExchangeOrderTypeEnum.MARKET,
            order_status=ExchangeOrderStatusEnum.FILLED,
            timestamp=datetime.now(UTC),
            exec_id="exit-fill",
            last_qty=1.0,
            last_price=100.0,
            cum_qty=1.0,
        )
    )


async def test_stop_rehearsal_sends_the_exit_before_the_other_cancels(
    halt_repo: SQLAlchemyRepository,
    rehearsal_executor: KrakenOrderExecutor,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Replay the stop rehearsal with more orders, and lose the reply to every cancel.

    Given: STOP latches at 17:36:16 with eight resting orders. From :20 on, Kraken carries
        out each cancel, but the reply is lost, so each one takes its limit of five seconds.
    When: An exit is accepted at :21, while the first cancel is under way.
    Then: It leaves at :25, exactly once, and fills. The other cancels follow it. Behind them
        the client would have refused it, because after five lost replies it sends nothing
        for a minute. This now only meets the last two cancels. They count as failed, so the
        stop repeats them.
    """
    start = datetime(2026, 12, 28, 17, 36, 16, tzinfo=UTC)
    resting = [f"resting-{number}" for number in range(8)]
    sent: list[tuple[float, str]] = []
    fill = AsyncMock(return_value=True)
    monkeypatch.setattr(rehearsal_executor, "_publish_order_status", AsyncMock(return_value=True))
    monkeypatch.setattr(rehearsal_executor, "_publish_execution", fill)
    client = rehearsal_executor._require_exchange_client()
    client._ccxt_client.set_markets(
        [
            {
                "id": "XXBTZUSD",
                "symbol": "BTC/USD",
                "base": "BTC",
                "quote": "USD",
                "spot": True,
                "precision": {"amount": 1e-8, "price": 0.1},
            }
        ]
    )
    with freeze_time_around_running_loop(start) as clock:

        def note(order_id: str) -> None:
            """Remember what left for Kraken and how long after the stop."""
            sent.append(((datetime.now(UTC) - start).total_seconds(), order_id))

        async def lost_cancel(order_id: str, _symbol: str | None) -> None:
            """Accept a cancel and let the client wait for its reply in vain."""
            note(order_id)
            clock.tick(1)
            if len(sent) == 1:
                socket.frames.append(command_frame(await _rehearsal_exit(halt_repo, "manual-exit")))
            clock.tick(KRAKEN_CANCEL_TIMEOUT_S - 1)
            raise ccxt.RequestTimeout("lost CancelOrder reply")

        def accept(*_: object) -> dict[str, object]:
            """Accept the exit at once."""
            note("manual-exit")
            return {"id": "venue-manual-exit", "status": "open", "amount": 1.0, "price": 100.0}

        monkeypatch.setattr(client._ccxt_client, "cancel_order", lost_cancel)
        monkeypatch.setattr(client._ccxt_client, "create_order", accept)
        await seed_position(halt_repo, 1.0, leverage=2)
        for client_id in resting:
            order = halt_order(client_id, side="buy")
            order.instrument = "ETH-USD"
            order.shard_key = order.shard_key.replace(HALT_MARKET, "ETH-USD")
            await add_rows(halt_repo, order)
        cancels = await _stopped_cancels(halt_repo, *resting)
        socket = CommandSocket(*(command_frame(cancel) for cancel in cancels))
        clock.tick(4)
        await handle_commands(rehearsal_executor, socket)
        await _fill_rehearsal_exit(rehearsal_executor, "venue-manual-exit")

    assert sent == [
        (4, "venue-resting-0"),
        (9, "manual-exit"),
        (9, "venue-resting-1"),
        (14, "venue-resting-2"),
        (19, "venue-resting-3"),
        (24, "venue-resting-4"),
        (29, "venue-resting-5"),
    ]
    fill.assert_awaited_once()
    attempts = [await _command(halt_repo, cancel.command_public_id) for cancel in cancels]
    assert [attempt.status for attempt in attempts] == ["dispatched"] * 6 + ["failed"] * 2
    assert {attempt.last_error for attempt in attempts[6:]} == {"Circuit breaker open"}


async def test_refused_cancel_with_an_unread_order_lets_the_exit_leave_once(
    halt_repo: SQLAlchemyRepository,
    rehearsal_executor: KrakenOrderExecutor,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the check of a refused cancel from using up the time of an exit.

    Given: Kraken refuses the cancel of an order in the market of the position, and then
        never answers the read of that order. An exit waits behind the cancel.
    When: The executor works through both.
    Then: It gives the read up at its limit and marks the cancel failed, so the stop
        repeats it. The exit is sent exactly once.
    """
    await seed_position(halt_repo, 1.0, leverage=2)
    await add_rows(halt_repo, halt_order("resting-buy", side="buy"))
    cancel = await _stopped_cancel(halt_repo, "resting-buy")
    exit_order = await _rehearsal_exit(halt_repo, "manual-exit")
    client = rehearsal_executor._require_exchange_client()
    refuse = AsyncMock(
        side_effect=ccxt.DDoSProtection('kraken {"error":["EAPI:Rate limit exceeded"]}')
    )
    read = AsyncMock(side_effect=_never_answer)
    send = AsyncMock(return_value=_snapshot("manual-exit"))
    monkeypatch.setattr(kraken_module, "KRAKEN_CANCEL_READ_BACK_S", 0.01)
    monkeypatch.setattr(client._ccxt_client, "cancel_order", refuse)
    monkeypatch.setattr(client._ccxt_client, "fetch_order", read)
    monkeypatch.setattr(client, "create_order", send)
    monkeypatch.setattr(rehearsal_executor, "_publish_order_status", AsyncMock(return_value=True))
    socket = CommandSocket(command_frame(cancel), command_frame(exit_order))
    await asyncio.wait_for(handle_commands(rehearsal_executor, socket), timeout=10)
    refuse.assert_awaited_once()
    read.assert_awaited_once()
    send.assert_awaited_once()
    attempt = await _command(halt_repo, cancel.command_public_id)
    assert attempt.status == "failed"
    assert attempt.last_error is not None and "EAPI:Rate limit exceeded" in attempt.last_error


async def test_exit_that_waited_too_long_is_refused_and_a_fresh_one_leaves(
    halt_repo: SQLAlchemyRepository,
    rehearsal_executor: KrakenOrderExecutor,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Never send an old exit late, and tell the owner to check the position.

    Given: STOP latches at 17:36:16. An exit is accepted at :21, but something else holds
        the executor until :53.
    When: It gets to the exit, and the owner sends a new one at 17:37:21.
    Then: The first exit is rejected unsent. Only the new one reaches the venue, and it
        fills at :23.
    """
    client = rehearsal_executor._require_exchange_client()
    accepted = _snapshot("manual-exit-again")
    send = AsyncMock(return_value=accepted)
    status, fill = AsyncMock(return_value=True), AsyncMock(return_value=True)
    monkeypatch.setattr(client, "create_order", send)
    monkeypatch.setattr(rehearsal_executor, "_publish_order_status", status)
    monkeypatch.setattr(rehearsal_executor, "_publish_execution", fill)

    start = datetime(2026, 12, 28, 17, 36, 16, tzinfo=UTC)
    with freeze_time_around_running_loop(start) as clock:
        await seed_position(halt_repo, 1.0, leverage=2)
        await stop(halt_repo)
        clock.move_to(start + timedelta(seconds=5))
        first = await _rehearsal_exit(halt_repo, "manual-exit")
        clock.move_to(start + timedelta(seconds=37))
        await rehearsal_executor._process_order(first)
        send.assert_not_awaited()
        status.assert_awaited_once_with(
            first,
            OrderEventEnum.REJECTED,
            reason="command was never sent to Kraken. "
            "Check whether the position is still open before submitting another close",
        )
        fold = ReconciliationLoop("kraken", halt_repo, MagicMock(spec=TradeService))
        await fold._reconcile_cycle()
        persisted = await halt_repo.get_active_create_command_by_client_order_id(
            first.client_order_id, "kraken"
        )
        assert persisted is not None and persisted["status"] == "rejected"
        clock.move_to(start + timedelta(seconds=65))
        await rehearsal_executor._process_order(
            await _rehearsal_exit(halt_repo, "manual-exit-again")
        )
        clock.move_to(start + timedelta(seconds=67))
        await _fill_rehearsal_exit(rehearsal_executor, accepted.id)

    send.assert_awaited_once()
    assert (submission := send.await_args) is not None
    assert submission.args[0].client_order_id == "manual-exit-again"
    fill.assert_awaited_once()
