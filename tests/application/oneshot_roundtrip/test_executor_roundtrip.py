"""Exercise the journal through the managed signal, outbox, and executor rails."""

import asyncio
from collections.abc import Awaitable
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import delete
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.engine.trader import TraderCoordinator
from snapper.application.oneshot_roundtrip.venue import refresh_venue_evidence
from snapper.application.trade.command_request import order_request_from_command
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import require_live_halt_admission
from snapper.application.trade.live_loss_sampler import LiveLossSampler
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.application.trade.reconciler import ReconciliationLoop
from snapper.config.credentials import CredentialVersion
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletSpotTotals
from snapper.core.live_wallet_risk import WalletVenueOrder
from snapper.core.live_wallet_risk import WalletWorkingOrders
from snapper.core.types import ExchangeEnum
from snapper.core.types import OrderCommandEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Execution
from snapper.data.models import Setting
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import read_loaded_credential_witness
from snapper.data.repository_types import TradeCommandRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.messaging.executors import base as executor_base
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.executors.base import RecordVenueEventParams
from snapper.messaging.executors.kraken import KrakenOrderExecutor
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.infrastructure.validated_socket import ValidatedPublisher
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import OrderEventData
from snapper.messaging.schemas.data import SignalData
from snapper.messaging.topics.builders import order_command_topic
from tests.application.oneshot_roundtrip.support import EXCHANGE
from tests.application.oneshot_roundtrip.support import INSTRUMENT
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import shard_key
from tests.application.oneshot_roundtrip.test_config_fence import _add_catalog_scope
from tests.application.oneshot_roundtrip.test_engine import _commands
from tests.application.oneshot_roundtrip.test_review_fixes import _ready
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.live_halt import stop


def _publisher(callback: object) -> MessagePublisher:
    """Use in-process transport and retain the publisher's sequence tracker."""
    publisher = MagicMock(spec=MessagePublisher)
    publisher.tracker = SequenceTracker()
    publisher.send = AsyncMock(side_effect=callback)
    return publisher


class _Venue:
    """Simulate authenticated order creation and send raw execution updates."""

    def __init__(
        self,
        executor: KrakenOrderExecutor,
        client: KrakenExchangeClient,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Keep the real exchange DB adapter and replace venue I/O."""
        self.executor = executor
        self.client = client
        self.orders: list[ExchangeOrderSnapshot] = []
        self.balances = {"BTC": Decimal(0)}
        monkeypatch.setattr(self.client, "create_order", self.create)
        monkeypatch.setattr(self.client, "verify_oneshot_quote_fees", AsyncMock(return_value=True))
        monkeypatch.setattr(self.client, "read_wallet_working_orders", self.working_orders)
        monkeypatch.setattr(self.client, "read_wallet_spot_totals", self.spot_totals)
        monkeypatch.setattr(self.client, "read_wallet_margin_sizes", AsyncMock(return_value={}))
        monkeypatch.setattr(
            self.client, "read_wallet_account_id", AsyncMock(return_value=ACCOUNT_A)
        )
        monkeypatch.setattr(
            self.client, "wallet_wire_quantity", lambda sent: Decimal(str(sent.amount))
        )
        monkeypatch.setattr(self.client, "get_order", self.get_order)

    async def working_orders(self) -> WalletWorkingOrders:
        """Return the mocked Kraken account's current working identities and quantities."""
        return WalletWorkingOrders(
            tuple(
                WalletVenueOrder(
                    order.client_order_id,
                    WalletOrderTerms(
                        order.symbol,
                        order.side.value,
                        order.type.value,
                        Decimal(str(order.amount)),
                        None if order.price is None else Decimal(str(order.price)),
                        None,
                    ),
                    Decimal(str(order.filled)),
                    order.id,
                )
                for order in self.orders
                if order.status == ExchangeOrderStatusEnum.OPEN
            )
        )

    async def spot_totals(self) -> WalletSpotTotals:
        """Return the cash balances of the simulated account."""
        return WalletSpotTotals(self.balances.copy())

    async def get_order(self, order_id: str, symbol: str | None = None) -> ExchangeOrderSnapshot:
        """Look up an accepted or terminal order by its venue identity."""
        return next(
            order for order in self.orders if order.id == order_id and order.symbol == symbol
        )

    async def create(self, request: ExchangeOrderRequest) -> ExchangeOrderSnapshot:
        """Accept a cash market order and use the real adapter to record it."""
        assert request.prefer_quote_fee is True
        assert request.leverage is None and not request.reduce_only
        order = ExchangeOrderSnapshot(
            id=f"sim-{len(self.orders) + 1}",
            client_order_id=request.client_order_id,
            symbol=request.symbol,
            side=request.side,
            type=request.type,
            amount=request.amount,
            price=request.price,
            status=ExchangeOrderStatusEnum.OPEN,
            filled=0.0,
            remaining=request.amount,
            timestamp=datetime.now(UTC).timestamp(),
        )
        result = await self.client._log_order_to_db(request, order)
        assert result is not None
        order.db_order_id, order.db_order_public_id = result
        self.orders.append(order)
        return order

    async def fill(
        self,
        index: int,
        cumulative: str,
        delta: str,
        *,
        fee_usd_equiv: float | None = None,
    ) -> None:
        """Deliver a partial or terminal venue fill to the real executor."""
        order = self.orders[index]
        terminal = float(cumulative) == order.amount
        status = ExchangeOrderStatusEnum.CLOSED if terminal else ExchangeOrderStatusEnum.OPEN
        order.filled = float(cumulative)
        order.status = status
        self.balances["BTC"] += Decimal(delta) if order.side.value == "buy" else -Decimal(delta)
        await self.executor._process_execution(
            ExecutionUpdate(
                order_id=order.id,
                exec_type="trade",
                symbol=INSTRUMENT,
                side=order.side,
                order_type=order.type,
                order_status=status,
                timestamp=datetime.now(UTC),
                exec_id=f"{order.id}:{cumulative}",
                cum_qty=float(cumulative),
                cum_qty_decimal=cumulative,
                last_qty=float(delta),
                last_qty_decimal=delta,
                last_price=100.0,
                average_price=100.0,
                fee_usd_equiv=fee_usd_equiv,
                fees=[ExecutionFeeBreakdown(asset="EUR", quantity=0.01)],
            )
        )


class _RoundTrip:
    """Wire the production handlers across simulated in-process messaging."""

    def __init__(
        self,
        repository: SQLAlchemyRepository,
        revision: CredentialVersion,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Use real repositories, trader, outbox, reconciler, and Kraken executor."""
        self.repository = repository
        self.revision = revision
        self.trader = TraderCoordinator()
        self.trader.repository = repository
        self.trader.msg_publisher = _publisher(AsyncMock())
        self.trader.execution_publisher = MagicMock(spec=ValidatedPublisher)
        self.outbox = OutboxDispatcher(repository, self.send_order)
        self.trader.outbox = self.outbox
        self.reconciler = ReconciliationLoop(EXCHANGE, repository, self.trader.trade_service)
        self.executor = KrakenOrderExecutor(WALLET)
        self.executor.repository = repository
        self.executor._credential_version = revision
        self.executor.running = True
        self.executor.msg_publisher = _publisher(self.on_order_event)
        monkeypatch.setattr(
            self.executor, "_read_live_trading_mode", AsyncMock(return_value="enabled")
        )
        client = KrakenExchangeClient("sim-key", "sim-secret", repository=repository)
        client.set_tracker(self.executor._tracker)
        self.executor.exchange_client = client
        self.venue = _Venue(self.executor, client, monkeypatch)

    async def send_order(self, command: TradeCommandRow) -> None:
        """Serialize the outbox command and deliver it to the executor subscriber."""
        order = order_request_from_command(command)
        topic = order_command_topic(ExchangeEnum.KRAKEN, INSTRUMENT, OrderCommandEnum.SUBMIT)
        await self.executor._handle_submit_command(
            order.publish_to(topic).decode(), ExchangeEnum.KRAKEN, INSTRUMENT
        )

    async def on_order_event(
        self, topic: str, payload: ExecutionData | OrderData | OrderEventData
    ) -> None:
        """Deliver executor publications to the trader's normal event path."""
        await self.trader._dispatch_order_event(topic, payload.publish_to(topic))

    async def on_signal(self, topic: str, payload: SignalData) -> None:
        """Deliver only published managed signals through normal trader routing."""
        await self.trader._handle_signal_message(topic, payload.publish_to(topic))

    async def observe_venue(self) -> None:
        """Run the executor's private evidence collector without starting sockets.

        One pass verifies the fees of a filled leg and the next reads the account.
        """
        for at in (NOW - timedelta(seconds=5), NOW):
            await refresh_venue_evidence(self.repository, self.venue.client, self.revision, at)
        await self.executor._refresh_kraken_wallet_exposure()


async def _roundtrip(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> _RoundTrip:
    """Use the test fixture's exact witnessed executor credential."""
    async with repository.session() as session:
        loaded = await read_loaded_credential_witness(session, WALLET, EXCHANGE)
    assert loaded is not None
    return _RoundTrip(
        repository,
        CredentialVersion(loaded[0], WALLET, EXCHANGE, "api_key_secret", loaded[1]),
        monkeypatch,
    )


@pytest.mark.parametrize("latched", [False, True])
async def test_managed_roundtrip_with_executor_split_fills_and_healed_acceptance(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, latched: bool
) -> None:
    """Consume actual executor fills and persist trader checkpoints for both legs.

    Given: A simulated Kraken venue with a transient BUY acceptance write failure.
    When: The trader admits BUY then SELL and each executes in two parts.
    Then: The later acceptance repair leaves the exact round trip successful.
    """
    await _add_catalog_scope(repo)
    run = await _roundtrip(repo, monkeypatch)
    strategy = await _ready(monkeypatch, repo, run.on_signal)
    record = run.executor._record_venue_event
    failed = False

    async def fail_once(params: RecordVenueEventParams) -> None:
        nonlocal failed
        if params["event_type"] == "order_accepted" and not failed:
            failed = True
            raise RuntimeError("transient accept write")
        await record(params)

    monkeypatch.setattr(run.executor, "_record_venue_event", fail_once)
    async with repo.session() as session:
        await session.execute(delete(Setting).where(Setting.key.startswith("oneshot-buy-")))
        await session.commit()
    await strategy._poll_once()
    assert await journal(repo) is None
    await run.observe_venue()
    await strategy._poll_once()
    await run.outbox._dispatch_batch()
    assert len(run.venue.orders) == 1
    assert run.venue.orders[0].type.value == "limit" and run.venue.orders[0].price == 101.0
    pending = next(iter(run.executor.pending_orders.values()))
    pending.oneshot = None
    await run.venue.fill(0, "0.00002", "0.00002")
    assert pending.oneshot is True
    await run.venue.fill(0, "0.00006", "0.00004")
    buy_client = run.venue.orders[0].client_order_id
    assert buy_client is not None
    await run.executor._retry_accept_event(buy_client)
    await run.reconciler._reconcile_cycle()
    if latched:
        await _stop_and_refuse_buy(repo)
    await strategy._poll_once()
    claimed = await journal(repo)
    assert claimed is not None and claimed.phase == "buy_filled"
    await run.observe_venue()
    await strategy._poll_once()
    await run.outbox._dispatch_batch()
    assert len(run.venue.orders) == 2
    await run.venue.fill(1, "0.00004", "0.00004")
    await run.venue.fill(1, "0.00006", "0.00002")
    await run.reconciler._reconcile_cycle()
    await run.observe_venue()
    await strategy._poll_once()
    finished = await journal(repo)
    assert finished is not None and finished.outcome == "success"
    assert await _commands(repo) == 2
    await _assert_checkpoints_and_fills(repo)


async def test_recovered_buy_keeps_exact_fills_during_journal_read_failure(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep booking correlated fills exactly while a recovered order is unclassified.

    Given: A one-shot buy with persisted and published partial-fill watermarks.
    When: Its first journal read after recovery fails between cumulative fills.
    Then: The fill is recorded and published exactly, the next frame retries
        classification, and the journal accepts the completed buy.
    """
    await _add_catalog_scope(repo)
    run = await _roundtrip(repo, monkeypatch)
    strategy = await _ready(monkeypatch, repo, run.on_signal)
    await run.observe_venue()
    await strategy._poll_once()
    await run.outbox._dispatch_batch()
    pending = next(iter(run.executor.pending_orders.values()))
    await run.venue.fill(0, "0.00001", "0.00001")
    assert pending.last_recorded_cum_qty == pending.last_seen_cum_qty == 0.00001

    pending.oneshot = None
    classify = executor_base.is_oneshot_client
    attempts = 0

    async def fail_once(repository: SQLAlchemyRepository, client: str, wallet: str) -> bool:
        """Fail the next lookup and perform the real read on the following frame."""
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("transient journal read")
        return await classify(repository, client, wallet)

    monkeypatch.setattr(executor_base, "is_oneshot_client", fail_once)
    publish = AsyncMock(wraps=run.executor._publish_execution)
    monkeypatch.setattr(run.executor, "_publish_execution", publish)
    await run.venue.fill(0, "0.00003", "0.00002")
    assert attempts == 1 and pending.oneshot is None
    assert pending.last_recorded_cum_qty == pending.last_seen_cum_qty == 0.00003
    assert publish.await_args is not None
    published = publish.await_args.args[1]
    async with repo.session() as session:
        partial = await session.scalar(
            select(VenueEvent).where(VenueEvent.exec_id == "sim-1:0.00003")
        )
    assert partial is not None
    assert (published.last_size, partial.fill_size) == (0.00002, 0.00002)

    await run.venue.fill(0, "0.00006", "0.00003")
    assert attempts == 2 and pending.oneshot is True
    await run.reconciler._reconcile_cycle()
    await strategy._poll_once()
    result = await journal(repo)
    assert result is not None and result.phase == "buy_filled"


async def _shard_checkpoint(session: AsyncSession) -> TradeProjectionCheckpoint | None:
    """Read the current stored position of the round trip."""
    return await session.scalar(
        select(TradeProjectionCheckpoint).where(
            TradeProjectionCheckpoint.shard_key == shard_key(),
            TradeProjectionCheckpoint.known_to == KNOWN_TO_MAX,
        )
    )


async def _assert_checkpoints_and_fills(repo: SQLAlchemyRepository) -> None:
    """Verify the exact recorded deltas and consumed final flat checkpoint."""
    async with repo.session() as session:
        rows = list(await session.scalars(select(VenueEvent).order_by(VenueEvent.id)))
        checkpoint = await _shard_checkpoint(session)
    fills = [row for row in rows if row.event_type == "fill_observed"]
    assert [row.fill_size for row in fills] == [0.00002, 0.00004, 0.00004, 0.00002]
    assert rows.index(next(row for row in rows if row.event_type == "order_accepted")) > rows.index(
        fills[1]
    )
    assert checkpoint is not None and checkpoint.position_qty == 0
    assert checkpoint.last_venue_event_id == fills[-1].id


async def test_supervised_executor_starts_private_evidence_for_loaded_scope(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Schedule evidence and loss samples only for an executor with a witnessed credential.

    Given: A Kraken executor with a repository and its loaded credential.
    When: The executor creates its supervised tasks.
    Then: The evidence worker invokes the collector on that client, and the loss worker
        sees live order and REST contention and can resume after either clears.
    """
    run = await _roundtrip(repo, monkeypatch)
    monkeypatch.setattr(
        ExchangeExecutorService, "_create_supervised_tasks", MagicMock(side_effect=lambda _: [])
    )

    async def collect(
        repository: SQLAlchemyRepository,
        client: KrakenExchangeClient,
        revision: CredentialVersion,
        now: datetime,
    ) -> bool:
        assert repository is repo
        assert client is run.venue.client
        assert revision == run.revision
        assert now.tzinfo is UTC
        run.executor.running = False
        return True

    proof = AsyncMock(side_effect=collect)
    monkeypatch.setattr("snapper.messaging.executors.kraken.refresh_venue_evidence", proof)
    workers: list[LiveLossSampler] = []

    def make_sampler(
        repository: SQLAlchemyRepository,
        client: KrakenExchangeClient,
        revision: CredentialVersion,
        busy: Callable[[], bool],
    ) -> LiveLossSampler:
        worker = LiveLossSampler(repository, client, revision, busy)
        workers.append(worker)
        return worker

    monkeypatch.setattr("snapper.messaging.executors.kraken.LiveLossSampler", make_sampler)
    tasks = run.executor._create_supervised_tasks(False)
    assert len(tasks) == 2
    await asyncio.gather(*tasks)
    (worker,) = workers
    busy = MagicMock(return_value=False)
    monkeypatch.setattr(run.venue.client, "private_rest_busy", busy)
    assert not worker.busy()
    run.executor._order_inflight_started = 1.0
    assert worker.busy()
    run.executor._order_inflight_started = None
    busy.return_value = True
    assert worker.busy()
    busy.return_value = False
    assert not worker.busy()
    proof.assert_awaited_once()
    run.executor._credential_version = None
    assert run.executor._create_supervised_tasks(False) == []
    run.executor._credential_version = run.revision
    run.executor.repository = None
    assert run.executor._create_supervised_tasks(False) == []


async def test_evidence_worker_counts_the_samples_of_the_loss_worker(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Let the loss guard's own count decide when the evidence is read again.

    Given: A Kraken executor whose loss guard has stored three valid samples.
    When: The evidence worker starts, the guard stores one more, and the executor stops.
    Then: The worker sees each of these changes.
    """
    run = await _roundtrip(repo, monkeypatch)
    monkeypatch.setattr(
        ExchangeExecutorService, "_create_supervised_tasks", MagicMock(side_effect=lambda _: [])
    )
    sampler = MagicMock(valid_samples=3, run=AsyncMock())
    monkeypatch.setattr(
        "snapper.messaging.executors.kraken.LiveLossSampler", MagicMock(return_value=sampler)
    )
    seen: list[tuple[int, bool]] = []

    async def keep(
        _: Callable[[], Awaitable[bool]],
        valid_samples: Callable[[], int],
        running: Callable[[], bool],
    ) -> None:
        seen.append((valid_samples(), running()))
        sampler.valid_samples += 1
        seen.append((valid_samples(), running()))
        run.executor.running = False
        seen.append((valid_samples(), running()))

    monkeypatch.setattr("snapper.messaging.executors.kraken.keep_venue_evidence", keep)
    await asyncio.gather(*run.executor._create_supervised_tasks(False))
    assert seen == [(3, True), (4, True), (4, False)]


@pytest.mark.parametrize(
    "buy_fills",
    [(("0.00006", "0.00006"),), (("0.00002", "0.00002"), ("0.00006", "0.00004"))],
    ids=["whole", "split"],
)
async def test_btc_eur_fills_with_fee_usd_equiv_reach_closing_sell(
    repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    buy_fills: tuple[tuple[str, str], ...],
) -> None:
    """Every fee of a round trip reaches the realized P&L in EUR.

    Given: A BTC-EUR one-shot run where the executor receives Kraken WS v2 fills
        carrying native EUR fees and a non-zero fee_usd_equiv.
    When: The BUY fills in one or two parts and the closing SELL executes at the
        same price.
    Then: The BUY does not incident as fee-asset, the closing SELL is sent, and
        the round trip succeeds. Each fill is stored with its EUR fee, and the
        realized P&L is exactly the loss of all fees.
    """
    await _add_catalog_scope(repo)
    run = await _roundtrip(repo, monkeypatch)
    strategy = await _ready(monkeypatch, repo, run.on_signal)
    await strategy._poll_once()
    await run.outbox._dispatch_batch()
    assert len(run.venue.orders) == 1
    for cumulative, delta in buy_fills:
        await run.venue.fill(0, cumulative, delta, fee_usd_equiv=0.011)
    await run.reconciler._reconcile_cycle()
    await strategy._poll_once()
    claimed = await journal(repo)
    assert claimed is not None and claimed.phase == "buy_filled"
    await run.observe_venue()
    await strategy._poll_once()
    await run.outbox._dispatch_batch()
    assert len(run.venue.orders) == 2
    await run.venue.fill(1, "0.00006", "0.00006", fee_usd_equiv=0.011)
    await run.reconciler._reconcile_cycle()
    await run.observe_venue()
    await strategy._poll_once()
    finished = await journal(repo)
    assert finished is not None and finished.phase == "done" and finished.outcome == "success"
    async with repo.session() as session:
        executions = list(await session.scalars(select(Execution)))
        checkpoint = await _shard_checkpoint(session)
    fees = [(row.fee, row.fee_asset) for row in executions]
    assert fees == [(0.01, "EUR")] * (len(buy_fills) + 1)
    assert checkpoint is not None and checkpoint.position_qty == 0
    assert checkpoint.realized_pnl == pytest.approx(-0.01 * len(fees))


async def _stop_and_refuse_buy(repo: SQLAlchemyRepository) -> None:
    """Stop while holding the bought lot and verify the mode cannot admit a second buy."""
    assert await repo.get_active_setting_value("live_trading_mode") == ("enabled", False)
    assert (await stop(repo)).state.latched
    with pytest.raises(LiveSubmitRefusalError, match="live_halt_latched"):
        await require_live_halt_admission(
            repo, LiveHaltOrder(EXCHANGE, WALLET, "buy", 0.00006, native_instrument=INSTRUMENT)
        )
