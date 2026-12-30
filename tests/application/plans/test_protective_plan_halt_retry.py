"""Tests for protective plan retries on refusals that can pass later."""

import json
from asyncio import CancelledError
from asyncio import Event
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import tzinfo
from decimal import Decimal
from pathlib import Path
from typing import ClassVar
from typing import Self
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid7

import pytest
import zmq
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.exc import OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError

from snapper.application.engine.service import compute_shard_key
from snapper.application.notify.rules.critical_system_error import CriticalSystemErrorRule
from snapper.application.notify.rules.dedup import STOP_WAITING_DEDUP_KEY_META_KEY
from snapper.application.notify.rules.rejection_audience import waiting_stop_dedup_key
from snapper.application.notify.rules.strategy_close_refused import STRATEGY_CLOSE_REFUSED_TOPIC
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedPage
from snapper.application.notify.rules.strategy_close_refused import StrategyCloseRefusedRule
from snapper.application.plans import service as plan_service
from snapper.application.plans.bracket import BracketEvaluator
from snapper.application.plans.routing import PlanRouteRefusal
from snapper.application.plans.service import PlanExecutorService
from snapper.application.plans.trailing_stop import TrailingStopEvaluator
from snapper.application.pricing.usd_converter import PriceUnavailableError
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.trade import caps_enforcer
from snapper.application.trade import live_wallet_admission
from snapper.application.trade import live_wallet_reconciliation
from snapper.application.trade import outbox as outbox_module
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.command_request import order_request_from_command
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.config.credentials import CredentialVersion
from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_EXIT_UNSETTLED
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_CAP_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.core.live_order_risk import LIVE_CAPS_ROW_REQUIRED
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_order_risk import LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT
from snapper.core.live_wallet_risk import LIVE_SPOT_FINANCING_CONFLICT
from snapper.core.live_wallet_risk import LIVE_WALLET_EXIT_NOT_COVERED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.types import ExecutionPlanStatusEnum
from snapper.core.types import HealthStatusEnum
from snapper.core.types import OrderEventEnum
from snapper.core.types import TradeCommandStatusEnum
from snapper.data import live_wallet_inventory
from snapper.data import live_wallet_store
from snapper.data import protective_plan_recovery
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import Control
from snapper.data.models import ExecutionPlan
from snapper.data.models import Instrument
from snapper.data.models import InstrumentOrderCapability
from snapper.data.models import InstrumentSpec
from snapper.data.models import LiveHaltLatch
from snapper.data.models import LiveWalletReservation
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import Symbol
from snapper.data.models import SymbolExchangeCapability
from snapper.data.models import TradeCommand
from snapper.data.models import User
from snapper.data.models import UserTradingCaps
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.order_resolution_admission import REFUSAL_CODE
from snapper.data.order_resolution_admission import OrderResolutionRefusalError
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import ExecutionPlanInsertRow
from snapper.data.repository_types import ExecutionPlanRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.data.repository_types import TradeCommandRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.messaging.executors import base as executor_base
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import HeartbeatData
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import OrderRequestData
from snapper.messaging.schemas.data import TickData
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.kraken_account import KrakenAccount
from tests.helpers.kraken_account import margin_position
from tests.helpers.live_admission import seed_strategy_wallet_exposure
from tests.helpers.live_halt import HALT_INSTRUMENT
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_event
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_cap_reduction_exemption
from tests.helpers.live_halt import seed_position
from tests.helpers.live_halt import set_live_mode
from tests.helpers.live_halt import stop
from tests.helpers.order_resolution import command_row
from tests.messaging.executors.test_executor_live_halt import _HaltExecutor
from tests.messaging.executors.test_executor_live_halt import _snapshot

_OWNER_USER_ID = "00000000-0000-7000-8000-000000000250"


@pytest.fixture
async def plan_halt_repo(
    tmp_path: Path, request: pytest.FixtureRequest
) -> AsyncIterator[SQLAlchemyRepository]:
    """Build an isolated SQLite repo seeded for live margin protective plans."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'plan_halt.db'}")
    await repo.create_all()
    try:
        short = getattr(request, "param", None) == "short"
        await seed_position(repo, -1.0 if short else 1.0, leverage=2)
        now = datetime.now(UTC)
        stamp = {"timestamp": now, "session_id": str(uuid7()), "sequence_id": 1}
        fx_symbol_id = str(uuid7())
        fx_instrument_id = str(uuid7())
        async with repo.session() as session:
            session.add_all(
                (
                    Wallet(
                        public_id=HALT_WALLET,
                        label="halt-live",
                        is_paper=False,
                        **stamp,
                    ),
                    Symbol(
                        public_id=fx_symbol_id,
                        native_symbol="EUR-USD",
                        base="EUR",
                        quote="USD",
                        asset_type="forex",
                        created_at=now,
                        **stamp,
                    ),
                    SymbolExchangeCapability(
                        symbol_public_id=fx_symbol_id,
                        exchange="kraken",
                        can_market_data=True,
                        can_trade=True,
                        created_at=now,
                        **stamp,
                    ),
                    Instrument(
                        public_id=fx_instrument_id,
                        symbol_public_id=fx_symbol_id,
                        exchange="kraken",
                        **stamp,
                    ),
                    Candle(
                        instrument_public_id=fx_instrument_id,
                        timeframe="1m",
                        open_at=now,
                        open=1.0,
                        high=1.0,
                        low=1.0,
                        close=1.0,
                        volume=1.0,
                        **stamp,
                    ),
                )
            )
            await session.commit()
        await seed_strategy_wallet_exposure(repo, HALT_WALLET, HALT_INSTRUMENT)
        async with repo.session() as session:
            session.add_all(
                (
                    User(
                        public_id=_OWNER_USER_ID,
                        email="owner@example.test",
                        username="owner",
                        password_hash="not-used",
                        role="admin",
                        is_active=True,
                        created_at=now,
                        **stamp,
                    ),
                    UserTradingCaps(
                        user_public_id=_OWNER_USER_ID,
                        max_open_orders=10,
                        **stamp,
                    ),
                    InstrumentOrderCapability(
                        exchange="kraken",
                        instrument_public_id=HALT_INSTRUMENT,
                        supported_order_types=["market", "limit"],
                        supports_reduce_only=True,
                        **stamp,
                    ),
                    InstrumentSpec(
                        instrument_public_id=HALT_INSTRUMENT,
                        lot_size=0.001,
                        min_order_size=0.001,
                        tick_size=0.01,
                        **stamp,
                    ),
                )
            )
            await session.flush()
            store = await LiveWalletStore.open(session, HALT_WALLET)
            evidence = WalletEvidence({"BTC": Decimal("1")}, {})
            if short:
                evidence = WalletEvidence({}, {HALT_MARKET: WalletMarginSize(short=Decimal("1"))})
            store.record_snapshot(now, WalletSnapshot(now, ACCOUNT_A, evidence))
            await session.commit()
        yield repo
    finally:
        await repo.engine.dispose()


def _tick(price: float, at: datetime) -> TickData:
    """Build one live Kraken tick for the seeded halt market."""
    return TickData(
        public_id=str(uuid7()),
        timestamp=at,
        session_id="feed-s1",
        sequence_id=1,
        exchange="kraken",
        instrument=HALT_MARKET,
        volume=1.0,
        last=price,
        bid=price,
        ask=price,
    )


async def _insert_protective_plan(
    repo: SQLAlchemyRepository,
    *,
    plan_type: str,
    quantity: float = 1.0,
    side: str = "buy",
) -> str:
    """Persist an armed bracket or trailing-stop plan for the seeded margin position."""
    now = datetime.now(UTC)
    params: JsonObject = {
        "native_instrument": HALT_MARKET,
        "leverage": 2,
    }
    if plan_type == "bracket":
        params["sl_price"] = 95.0 if side == "buy" else 105.0
    else:
        params["entry_price"] = 100.0
        params["trailing_pct"] = 5.0
    row: ExecutionPlanInsertRow = {
        "plan_type": plan_type,
        "created_by_user_id": _OWNER_USER_ID,
        "created_via": "api",
        "instrument_public_id": HALT_INSTRUMENT,
        "exchange": "kraken",
        "mode": "live",
        "shard_key": compute_shard_key(
            instrument=HALT_MARKET,
            exchange="kraken",
            mode="live",
            wallet_public_id=HALT_WALLET,
            strategy_tag=None,
        ),
        "wallet_public_id": HALT_WALLET,
        "total_quantity": quantity,
        "side": side,
        "params": params,
        "status": ExecutionPlanStatusEnum.ARMED,
        "created_at": now,
        "session_id": "plan-s1",
        "sequence_id": 1,
        "timestamp": now,
    }
    _, plan_id = await repo.insert_execution_plan(row)
    return plan_id


async def _plan_commands(repo: SQLAlchemyRepository, plan_id: str) -> list[TradeCommand]:
    """Read active TradeCommand rows emitted by one execution plan."""
    async with repo.session() as session:
        rows = (
            (
                await session.execute(
                    select(TradeCommand).where(
                        TradeCommand.plan_public_id == plan_id,
                        TradeCommand.known_to == KNOWN_TO_MAX,
                    )
                )
            )
            .scalars()
            .all()
        )
        return list(rows)


def _build_service(repo: SQLAlchemyRepository) -> PlanExecutorService:
    """Create a real PlanExecutorService backed by the real TradingCapsEnforcer."""
    enforcer = TradingCapsEnforcer(repository=repo, pricing=USDConverter(repository=repo))
    with (
        patch("snapper.application.plans.service.get_settings") as mock_settings,
        patch("snapper.application.plans.service.get_repository", return_value=repo),
    ):
        mock_settings.return_value.db_url = "sqlite+aiosqlite:///:memory:"
        mock_settings.return_value.plan_recovery_auto_settle_enabled = False
        service = PlanExecutorService(caps_enforcer=enforcer)
    return service


class _ExitClock(datetime):
    """Advance the dispatch and wallet clocks without moving market-data marks.

    ``held_at`` detaches the clock from real time, so a slow runner cannot let a
    short backoff expire between two passes. Each reading still moves it by one
    microsecond, which keeps successive row versions ordered.
    """

    elapsed: ClassVar[timedelta] = timedelta()
    held_at: ClassVar[datetime | None] = None

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> Self:
        """Return the simulated wall time."""
        wall_time = datetime.now(tz)
        if cls.held_at is not None:
            cls.held_at += timedelta(microseconds=1)
            wall_time = cls.held_at.astimezone(tz)
        return cls.fromisoformat((wall_time + cls.elapsed).isoformat())


@dataclass
class _FiredExit:
    """A committed protective child and its real executor and wallet gate."""

    repo: SQLAlchemyRepository
    executor: _HaltExecutor
    wallet: KrakenWalletAdmission
    venue: KrakenAccount
    command: TradeCommandRow
    frame: OrderRequestData
    service: PlanExecutorService
    sibling_client_id: str | None

    @property
    def plan_id(self) -> str:
        """Return the originating plan of this committed child."""
        assert self.command["plan_public_id"] is not None
        return self.command["plan_public_id"]

    async def has_send_claim(self) -> bool:
        """Check the permanent wallet send fact for the first attempt."""
        async with self.repo.session() as session:
            return await LiveWalletStore(session, HALT_WALLET).has_send_claim(
                self.frame.client_order_id
            )

    async def children(self) -> list[TradeCommand]:
        """Return the create attempts across all current child identities."""
        return [
            command
            for command in await _plan_commands(self.repo, self.plan_id)
            if command.command_type in ("create", "submit")
        ]

    async def restart_plans(self) -> None:
        """Restart plan recovery with auto-settlement and reconnect the order subscriber."""
        self.service = _build_service(self.repo)
        self.service.settings.plan_recovery_auto_settle_enabled = True
        await self.service._recover_plans()

    def restart_executor(self) -> None:
        """Construct an executor with the same wallet but no pending state."""
        previous = self.executor
        self.executor = _HaltExecutor(self.repo, previous._require_exchange_client())
        self.executor._credential_version = previous._credential_version
        self.executor.settings.trade_command_dispatch_ttl_s = 30.0
        self.executor.running = True
        self.executor.msg_publisher = MagicMock(send=AsyncMock(side_effect=self.publish))

    async def publish(self, topic: str, message: OrderData) -> None:
        """Deliver the executor's actual status payload to the current plan consumer."""
        await self.service._handle_order_status(message)

    async def submit_frame(self, frame: OrderRequestData) -> None:
        """Pass the serialized command through the executor's submit entry point."""
        await self.executor._handle_submit_command(frame.model_dump_json(), "kraken", HALT_MARKET)

    async def recover_at_market_price(self) -> None:
        """Deliver a recovered market price and give the plan a clock pass."""
        now = _ExitClock.now(UTC)
        await self.service._handle_tick(f"market.kraken.{HALT_MARKET}.ticks", _tick(100.0, now))
        await self.service._dispatch_clock_commands(now)


@pytest.fixture
async def fired_exit(
    plan_halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
) -> _FiredExit:
    """Fire a short-cover stop with a real Kraken adapter backed by a synthetic account.

    The executor's final reads get the long test bound, so a slow test host
    can't turn a correct refusal into a timeout. Production keeps two seconds.
    """
    repo = plan_halt_repo
    await set_live_mode(repo, "enabled")
    await seed_cap_reduction_exemption(repo, "true")
    async with repo.session() as session:
        stored_credential = (await session.scalars(select(WalletCredential))).one()
    credential = CredentialVersion(
        stored_credential.public_id,
        HALT_WALLET,
        "kraken",
        "api_key_secret",
        stored_credential.timestamp,
    )
    venue = KrakenAccount(balances={"ZEUR": "1000"})
    venue.positions["short"] = {**margin_position("sell", "1"), "pair": HALT_MARKET}
    client = venue.client(monkeypatch)
    executor = _HaltExecutor(repo, client)
    executor._credential_version = credential
    executor.settings.trade_command_dispatch_ttl_s = 30.0
    executor.running = True
    for module in (
        executor_base,
        live_wallet_reconciliation,
        live_wallet_admission,
        live_wallet_inventory,
        live_wallet_store,
        outbox_module,
        plan_service,
    ):
        monkeypatch.setattr(module, "datetime", _ExitClock)
    monkeypatch.setattr(_ExitClock, "elapsed", timedelta())
    monkeypatch.setattr(executor_base, "_LIVE_HALT_RETRY_DELAY_S", 0)
    monkeypatch.setattr(client, "find_order_by_client_id", AsyncMock(return_value=None))
    wallet = KrakenWalletAdmission(repo, client, credential)
    blocked_plan_type: str | None = getattr(request, "param", None)
    sibling_id = await _place_sibling(wallet, venue) if blocked_plan_type else None
    venue.create_order.return_value = _snapshot("protective")
    plan_type = "bracket" if blocked_plan_type in (None, "outbox") else blocked_plan_type
    plan_id = await _insert_protective_plan(repo, plan_type=plan_type, side="sell")
    service = _build_service(repo)
    await service._recover_plans()
    await service._handle_tick(
        f"market.kraken.{HALT_MARKET}.ticks", _tick(106.0, datetime.now(UTC))
    )
    [child] = await _plan_commands(repo, plan_id)
    if blocked_plan_type != "outbox":
        assert await repo.advance_trade_command_lifecycle(
            public_id=child.public_id,
            expected_status=TradeCommandStatusEnum.CREATED,
            new_status=TradeCommandStatusEnum.DISPATCHED,
            bus_time=datetime.now(UTC),
            session_id=child.session_id,
            sequence_id=child.sequence_id,
        )
    command = await repo.get_active_create_command_by_client_order_id(
        child.client_order_id, "kraken"
    )
    assert command is not None
    fired = _FiredExit(
        repo,
        executor,
        wallet,
        venue,
        command,
        order_request_from_command(command),
        service,
        sibling_id,
    )
    executor.msg_publisher = MagicMock(send=AsyncMock(side_effect=fired.publish))
    return fired


async def _place_sibling(wallet: KrakenWalletAdmission, venue: KrakenAccount) -> str:
    """Reserve and place a sibling, then capture its zero-fill terminal report."""
    sibling = ExchangeOrderRequest(
        HALT_MARKET,
        OrderSideEnum.BUY,
        ExchangeOrderTypeEnum.LIMIT,
        0.6,
        str(uuid7()),
        price=100.0,
        leverage=2,
        reduce_only=True,
        wallet_public_id=HALT_WALLET,
    )
    now = _ExitClock.now(UTC)
    row: TradeCommandInsertRow = {
        **command_row(sibling.client_order_id, "dispatched"),
        "instrument": HALT_MARKET,
        "wallet_public_id": HALT_WALLET,
        "shard_key": f"kraken.{HALT_MARKET}.live.{HALT_WALLET}",
        "order_type": "limit",
        "quantity": sibling.amount,
        "price": sibling.price,
        "leverage": sibling.leverage,
        "reduce_only": True,
        "created_at": now,
        "timestamp": now,
    }
    _, command_id = await wallet.repository.insert_trade_command(row)
    venue.create_order.return_value = _snapshot("sibling")
    placed = await wallet.submit(sibling, probe=True)
    txid = venue.accept(venue.sent())
    venue.open[placed.id] = venue.open.pop(txid)
    venue.finish(placed.id, "0", "canceled", record=False)
    terminal = halt_event(sibling.client_order_id, event_type="order_terminal", total=0.0)
    terminal.shard_key = row["shard_key"]
    terminal.command_public_id = command_id
    terminal.status = "canceled"
    terminal.exchange_order_id = placed.id
    await add_rows(wallet.repository, terminal)
    proof = await OrderResolutionStore(wallet.repository).prove_and_release(
        GuardKey(HALT_WALLET, "kraken", sibling.client_order_id), _ExitClock.now(UTC)
    )
    assert proof.released
    await wallet.refresh()
    venue.create_order.reset_mock()
    return sibling.client_order_id


async def _settle_sibling(fired: _FiredExit) -> None:
    """Read consecutive agreeing account snapshots past the settlement delay."""
    assert fired.sibling_client_id is not None
    _ExitClock.elapsed = timedelta(seconds=120)
    await fired.wallet.refresh()
    _ExitClock.elapsed += timedelta(seconds=11)
    await fired.wallet.refresh()
    async with fired.repo.session() as session:
        store = LiveWalletStore(session, HALT_WALLET)
        assert await store.has_send_claim(fired.sibling_client_id)
        assert fired.sibling_client_id not in await store.reservations()


async def _park_exit(fired: _FiredExit, settled: Event, monkeypatch: pytest.MonkeyPatch) -> None:
    """Pause the executor retry behind a sibling which Kraken has yet to settle."""
    await stop(fired.repo)
    owns = fired.executor._owns_sendable_reduction

    async def after_settlement(client_id: str, pending: PendingOrderState) -> bool:
        """Keep the original retry parked while a fresh plan service starts up."""
        await settled.wait()
        return await owns(client_id, pending)

    monkeypatch.setattr(fired.executor, "_owns_sendable_reduction", after_settlement)
    await fired.submit_frame(fired.frame)
    fired.venue.create_order.assert_not_awaited()
    assert fired.frame.client_order_id in fired.executor.pending_orders
    assert fired.executor.pending_orders[fired.frame.client_order_id].live_halt_deferrals == 1


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("fired_exit", ["bracket", "trailing_stop"], indirect=True)
@pytest.mark.parametrize("budget_exhausted", [False, True], ids=["ttl", "retry_budget"])
async def test_fired_protective_exit_retries_after_restart_and_ttl(
    fired_exit: _FiredExit, monkeypatch: pytest.MonkeyPatch, budget_exhausted: bool
) -> None:
    """Require one fresh exit after a 120-second settlement without another stop breach.

    Given: A fired protective exit held behind a sibling reservation.
    When: The child expires or exhausts retry, the service restarts, and the sibling settles.
    Then: The stale child cannot send, and exactly one fresh child places the exit.
    """
    if budget_exhausted:
        monkeypatch.setattr(executor_base, "_LIVE_HALT_MAX_DEFERRALS", 1)
    settled = Event()
    await _park_exit(fired_exit, settled, monkeypatch)
    [retry] = fired_exit.executor._live_halt_retry_tasks
    try:
        await fired_exit.submit_frame(fired_exit.frame)
        if budget_exhausted:
            with patch.object(fired_exit.executor.msg_publisher, "send", AsyncMock()):
                settled.set()
                await retry
            events = await fired_exit.repo.get_order_lifecycle_events(
                [fired_exit.frame.client_order_id]
            )
            assert [event["event_type"] for event in events] == ["order_interlock_blocked"]
            with monkeypatch.context() as held_clock:
                held_clock.setattr(_ExitClock, "held_at", datetime.now(UTC))
                await fired_exit.recover_at_market_price()
                first_backoff = fired_exit.service._halt_retry_state[fired_exit.plan_id]
                await fired_exit.recover_at_market_price()
            assert fired_exit.service._halt_retry_state[fired_exit.plan_id] is first_backoff
            assert first_backoff.attempts == 1
            assert len(await fired_exit.children()) == 1
        _ExitClock.elapsed = timedelta(seconds=120)
        await fired_exit.restart_plans()
        await _settle_sibling(fired_exit)
    finally:
        settled.set()
        await retry
    await fired_exit.submit_frame(fired_exit.frame)
    fired_exit.venue.create_order.assert_not_awaited()
    assert not await fired_exit.has_send_claim()
    await _assert_single_replacement(fired_exit)


async def _assert_single_replacement(fired_exit: _FiredExit) -> None:
    """Dispatch only the new child through the real repository and executor paths."""
    await fired_exit.recover_at_market_price()
    candidates = [
        command
        for command in await fired_exit.children()
        if command.client_order_id != fired_exit.frame.client_order_id
    ]
    assert candidates, "No fresh child after sibling settlement and plan restart"
    [candidate] = candidates
    assert candidate.created_at > fired_exit.command["created_at"]
    assert candidate.idempotency_key != fired_exit.command["idempotency_key"]
    assert candidate.supersedes_command_id == fired_exit.command["public_id"]
    async with fired_exit.repo.session() as session:
        guard = await session.get(
            OrderResolutionGuard,
            (candidate.wallet_public_id, candidate.exchange, candidate.client_order_id, 0),
        )
        assert guard is not None
        assert guard.opened_at == candidate.created_at
        assert guard.quantity == candidate.quantity
    current = await fired_exit.repo.get_execution_plan(fired_exit.plan_id, as_of=None)
    assert current is not None
    assert current["params"]["child_client_order_ids"] == [candidate.client_order_id]
    await fired_exit.restart_plans()
    await fired_exit.recover_at_market_price()
    requests = await fired_exit.repo.get_undispatched_commands(_ExitClock.now(UTC))
    [request] = [row for row in requests if row.get("plan_public_id") == fired_exit.plan_id]
    assert request["client_order_id"] == candidate.client_order_id
    await fired_exit.submit_frame(order_request_from_command(request))
    fired_exit.venue.create_order.assert_awaited_once()
    assert fired_exit.venue.sent().client_order_id == candidate.client_order_id


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("fired_exit", ["bracket"], indirect=True)
@pytest.mark.parametrize("via_reconcile", [False, True], ids=["stale_frame", "reconcile"])
async def test_fired_protection_survives_executor_restart(
    fired_exit: _FiredExit, monkeypatch: pytest.MonkeyPatch, via_reconcile: bool
) -> None:
    """Recover a fired protective close without the original executor's memory.

    Given: The first child parks behind a competing reservation at send time.
    When: Both processes restart and find the expired child absent at Kraken.
    Then: Only one newly linked child is allowed to place the close.
    """
    settled = Event()
    await _park_exit(fired_exit, settled, monkeypatch)
    [retry] = fired_exit.executor._live_halt_retry_tasks
    retry.cancel()
    with pytest.raises(CancelledError):
        await retry
    fired_exit.restart_executor()
    await fired_exit.restart_plans()
    await _settle_sibling(fired_exit)
    if via_reconcile:
        for _ in range(2):
            await fired_exit.executor._verify_one_dispatched_command(fired_exit.command)
    else:
        await fired_exit.submit_frame(fired_exit.frame)
    fired_exit.venue.create_order.assert_not_awaited()
    assert not await fired_exit.has_send_claim()
    await _assert_single_replacement(fired_exit)


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("fired_exit", ["outbox"], indirect=True)
async def test_fired_protection_recovers_outbox_expiry(fired_exit: _FiredExit) -> None:
    """Recover the protective intent after the outbox retires a stale command.

    Given: An expired child with a reservation and no venue history or send claim.
    When: Plan recovery reads the outbox's persistent expiry disposition.
    Then: A freshly timed child carries the same fired exit to the venue.
    """
    await _settle_sibling(fired_exit)
    publish = AsyncMock()
    dispatcher = OutboxDispatcher(fired_exit.repo, publish_fn=publish, dispatch_ttl_s=30.0)
    await dispatcher._dispatch_batch()
    publish.assert_not_awaited()
    expired = await fired_exit.repo.get_current_trade_command_status(
        fired_exit.command["public_id"]
    )
    assert expired == TradeCommandStatusEnum.EXPIRED
    await fired_exit.restart_plans()
    await _assert_single_replacement(fired_exit)


async def _expire_and_replace(fired_exit: _FiredExit) -> OrderRequestData:
    """Let the outbox retire the unsent child, and return the frame of its replacement."""
    await fired_exit.wallet.refresh()
    dispatcher = OutboxDispatcher(fired_exit.repo, publish_fn=AsyncMock(), dispatch_ttl_s=30.0)
    await dispatcher._dispatch_batch()
    await fired_exit.recover_at_market_price()
    return await _latest_frame(fired_exit)


async def _latest_frame(fired_exit: _FiredExit) -> OrderRequestData:
    """Return the frame of the newest close of the plan."""
    latest = max(await fired_exit.children(), key=lambda child: child.created_at)
    command = await fired_exit.repo.get_active_create_command_by_client_order_id(
        latest.client_order_id, "kraken"
    )
    assert command is not None
    return order_request_from_command(command)


def _record_heartbeats(service: PlanExecutorService) -> list[HealthStatusEnum]:
    """Collect the health that the plan service publishes, one entry per frame."""
    seen: list[HealthStatusEnum] = []

    async def capture(*, topic: str, payload: bytes, flags: int = 0) -> None:
        """Keep the status of one heartbeat frame."""
        if topic.startswith("system.heartbeats."):
            seen.append(HeartbeatData.model_validate_json(payload).status)

    service._publisher = MagicMock(send_multipart=AsyncMock(side_effect=capture))
    return seen


def _stop_notices(service: PlanExecutorService) -> list[tuple[str | None, str]]:
    """Return the state and the reason of every notice about a stop, oldest first."""
    assert isinstance(service._publisher, MagicMock)
    pages = [
        StrategyCloseRefusedPage.model_validate_json(call.kwargs["payload"])
        for call in service._publisher.send_multipart.await_args_list
        if call.kwargs["topic"] == STRATEGY_CLOSE_REFUSED_TOPIC
    ]
    return [(page.stop, page.reason) for page in pages]


async def _end_unsent_exit(fired_exit: _FiredExit, frame: OrderRequestData, outcome: str) -> None:
    """End the wait of a fired exit by acceptance, a fill or the end of its plan."""
    if outcome == "accepted":
        assert await fired_exit.executor._publish_order_status(frame, OrderEventEnum.ACCEPTED)
    elif outcome == "filled":
        now = _ExitClock.now(UTC)
        await fired_exit.service._handle_execution(
            ExecutionData(
                public_id=str(uuid7()),
                timestamp=now,
                session_id="venue-s1",
                sequence_id=1,
                client_order_id=frame.client_order_id,
                instrument=HALT_MARKET,
                exchange="kraken",
                side="buy",
                size=1.0,
                price=106.0,
                last_size=1.0,
                last_price=106.0,
                fee=0.0,
                fee_asset="USD",
                status="filled",
                executed_at=now,
            )
        )
    else:
        fired_exit.service._unregister_plan(fired_exit.plan_id)


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("fired_exit", ["outbox"], indirect=True)
@pytest.mark.parametrize("restarted", [False, True])
@pytest.mark.parametrize("outcome", ["accepted", "filled", "plan_ended"])
async def test_unsent_exit_alerts_from_the_fired_stop_until_it_ends(
    fired_exit: _FiredExit, restarted: bool, outcome: str
) -> None:
    """Report a fired stop whose closes expire unsent, however often they are replaced.

    Given: A fired stop whose close expires in the outbox without being sent.
    When: Each replacement expires too, also across a restart, until one ends the wait.
    Then: Operators are alerted once, counted from the fired stop, and then told it is over.
    """
    await _settle_sibling(fired_exit)
    plan = await fired_exit.repo.get_execution_plan(fired_exit.plan_id, as_of=None)
    assert plan is not None and plan["started_at"] is not None
    health = _record_heartbeats(fired_exit.service)

    first = await _expire_and_replace(fired_exit)
    if restarted:
        _ExitClock.elapsed += timedelta(seconds=35)
        await fired_exit.restart_plans()
        health = _record_heartbeats(fired_exit.service)
        await fired_exit.recover_at_market_price()
        first = await _expire_and_replace(fired_exit)
    service = fired_exit.service
    await service._alert_stalled_halt_blocks(_ExitClock.now(UTC))
    assert service._halt_retry_state[fired_exit.plan_id].first_blocked_at == plan["started_at"]
    assert health == [HealthStatusEnum.WARNING] * 3

    _ExitClock.elapsed += timedelta(seconds=35)
    second = await _expire_and_replace(fired_exit)
    assert second.client_order_id != first.client_order_id
    assert await fired_exit.executor._publish_order_status(second, OrderEventEnum.SUBMITTED)
    await service._alert_stalled_halt_blocks(_ExitClock.now(UTC))
    assert service._halt_retry_state[fired_exit.plan_id].first_blocked_at == plan["started_at"]
    assert health == [HealthStatusEnum.WARNING] * 3

    await _end_unsent_exit(fired_exit, second, outcome)
    await service._alert_stalled_halt_blocks(_ExitClock.now(UTC))
    assert service._halt_retry_state == {}
    assert health == [HealthStatusEnum.WARNING] * 3 + [HealthStatusEnum.HEALTHY]


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("fired_exit", ["outbox"], indirect=True)
async def test_fired_stop_alerts_while_its_position_cannot_be_read(
    fired_exit: _FiredExit, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Report a fired stop that gets no new order because the database doesn't answer.

    Given: A stop that fired two minutes ago, and whose close expired without being sent.
    When: Its position can't be read twice, and then it can again.
    Then: The plan stays active, the tries are spaced and one alert goes out. Afterwards the
        stop gets its new order.
    """
    await _settle_sibling(fired_exit)
    monkeypatch.setattr(_ExitClock, "held_at", datetime.now(UTC))
    service = fired_exit.service
    health = _record_heartbeats(service)
    async with fired_exit.repo.session() as session:
        await session.execute(
            update(ExecutionPlan)
            .where(ExecutionPlan.public_id == fired_exit.plan_id)
            .values(position_cycle_public_id=str(uuid7()))
        )
        await session.commit()
    await service._refresh_dispatch_state(fired_exit.plan_id)
    lookup = AsyncMock(side_effect=[OSError("down"), OSError("down"), {"status": "open"}])
    monkeypatch.setattr(fired_exit.repo, "get_position_cycle_by_public_id", lookup)
    await fired_exit.wallet.refresh()
    outbox = OutboxDispatcher(fired_exit.repo, publish_fn=AsyncMock(), dispatch_ttl_s=30.0)
    await outbox._dispatch_batch()

    for seconds, tries in ((0, 1), (1, 1), (5, 2)):
        _ExitClock.elapsed += timedelta(seconds=seconds)
        await service._dispatch_clock_commands(_ExitClock.now(UTC))
        assert lookup.await_count == tries
    assert service.plans[fired_exit.plan_id]["status"] == ExecutionPlanStatusEnum.ACTIVE
    assert len(await fired_exit.children()) == 1
    assert health == [HealthStatusEnum.WARNING] * 3

    _ExitClock.elapsed += timedelta(seconds=10)
    await service._dispatch_clock_commands(_ExitClock.now(UTC))
    assert len(await fired_exit.children()) == 2
    frame = await _latest_frame(fired_exit)
    await _end_unsent_exit(fired_exit, frame, "accepted")
    await service._alert_stalled_halt_blocks(_ExitClock.now(UTC))
    assert health[3:] == [HealthStatusEnum.HEALTHY]


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("fired_exit", ["outbox"], indirect=True)
async def test_fired_stop_takes_over_an_order_that_was_stored_before_an_error(
    fired_exit: _FiredExit, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Know the new order of a fired stop at once, although the database lost its answer.

    Given: A fired stop whose close expired without being sent.
    When: Its new order is stored, but the answer of the database gets lost.
    Then: The plan follows the new order without waiting, so a fill isn't dropped, and
        never sends another one. The alert ends when Kraken accepts the order.
    """
    await _settle_sibling(fired_exit)
    monkeypatch.setattr(_ExitClock, "held_at", datetime.now(UTC))
    service = fired_exit.service
    health = _record_heartbeats(service)
    store = plan_service.replace_refused_protective_child

    async def lose_answer(*args: object, **kwargs: object) -> None:
        """Store the replacement and fail afterwards."""
        await store(*args, **kwargs)
        raise OSError("answer lost")

    replace_child = AsyncMock(side_effect=lose_answer)
    monkeypatch.setattr(plan_service, "replace_refused_protective_child", replace_child)
    await fired_exit.wallet.refresh()
    outbox = OutboxDispatcher(fired_exit.repo, publish_fn=AsyncMock(), dispatch_ttl_s=30.0)
    await outbox._dispatch_batch()

    await service._dispatch_clock_commands(_ExitClock.now(UTC))

    frame = await _latest_frame(fired_exit)
    assert service._client_order_id_index[frame.client_order_id] == fired_exit.plan_id
    plan = service.plans[fired_exit.plan_id]
    assert service._extract_child_ids(plan["params"]) == [frame.client_order_id]
    _ExitClock.elapsed += timedelta(seconds=10)
    await service._dispatch_clock_commands(_ExitClock.now(UTC))
    replace_child.assert_awaited_once()
    assert len(await fired_exit.children()) == 2
    await _end_unsent_exit(fired_exit, frame, "accepted")
    await service._alert_stalled_halt_blocks(_ExitClock.now(UTC))
    assert health[-1] == HealthStatusEnum.HEALTHY


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("fired_exit", ["outbox"], indirect=True)
async def test_fired_stop_whose_order_cannot_be_looked_up_counts_no_refusal(
    fired_exit: _FiredExit, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Don't call a stop refused while nobody knows whether its order is working.

    Given: A fired stop.
    When: The state of its order can't be read.
    Then: Nothing counts as refused, and no second order is stored.
    """
    lookup = AsyncMock(side_effect=OSError("down"))
    monkeypatch.setattr(plan_service, "load_protective_retry_source", lookup)

    await fired_exit.service._dispatch_clock_commands(_ExitClock.now(UTC))

    lookup.assert_awaited_once()
    assert fired_exit.service._halt_retry_state == {}
    assert len(await fired_exit.children()) == 1


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("fired_exit", ["bracket"], indirect=True)
@pytest.mark.parametrize("change", ["cancelled", "expired", "send_claim"])
async def test_protective_replacement_requires_current_locked_evidence(
    fired_exit: _FiredExit, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    """Keep a refused child when a later commit invalidates replacement proof.

    Given: The original protective exit is recorded as expired and unplaced.
    When: Cancellation, plan expiry or a permanent send claim wins the race.
    Then: The planner creates no fresh child and submits no extra close.
    """
    await _settle_sibling(fired_exit)
    await fired_exit.submit_frame(fired_exit.frame)
    previous = await fired_exit.repo.get_active_create_command_by_client_order_id(
        fired_exit.frame.client_order_id, "kraken"
    )
    assert previous is not None and previous["status"] == TradeCommandStatusEnum.FAILED
    release = plan_service.release_refused_protective_reservation

    async def advance_before_replacement(
        repo: SQLAlchemyRepository, plan: ExecutionPlanRow, current: TradeCommandRow
    ) -> bool:
        """Let another wallet writer win between the preliminary proof and the commit."""
        assert await release(repo, plan, current)
        await _invalidate_fired_proof(fired_exit, change)
        return True

    monkeypatch.setattr(
        plan_service, "release_refused_protective_reservation", advance_before_replacement
    )
    if change == "send_claim":
        await _invalidate_fired_proof(fired_exit, change)
        monkeypatch.setattr(plan_service, "release_refused_protective_reservation", release)
    await fired_exit.recover_at_market_price()
    (old,) = await fired_exit.children()
    assert old.client_order_id == previous["client_order_id"]
    fired_exit.venue.create_order.assert_not_awaited()


async def _invalidate_fired_proof(fired_exit: _FiredExit, change: str) -> None:
    """Write the competing plan state or authentic ledger fact under the wallet fence."""
    async with fired_exit.repo.live_wallet_writer(HALT_WALLET) as session:
        if change == "send_claim":
            LiveWalletStore(session, HALT_WALLET).record_fact(
                fired_exit.frame.client_order_id,
                "started",
                {
                    "account_id": ACCOUNT_A,
                    "quantity": "1",
                    "deadline": (_ExitClock.now(UTC) + timedelta(seconds=30)).isoformat(),
                },
            )
        else:
            fields = (
                {"status": ExecutionPlanStatusEnum.CANCELLED}
                if change == "cancelled"
                else {"expires_at": _ExitClock.now(UTC) - timedelta(seconds=1)}
            )
            await session.execute(
                update(ExecutionPlan)
                .where(
                    ExecutionPlan.public_id == fired_exit.plan_id,
                    ExecutionPlan.known_to == KNOWN_TO_MAX,
                )
                .values(**fields)
            )
        await session.commit()


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
async def test_protective_rejection_preserves_a_concurrent_terminal_plan(
    fired_exit: _FiredExit,
) -> None:
    """Keep the persisted outcome when a delayed callback uses an old active plan.

    Given: The plan executor still has the active protective child in memory.
    When: Cancellation reaches the database before the buffered child rejects.
    Then: The later callback cannot replace the cancelled plan with a failure.
    """
    now = datetime.now(UTC)
    assert await fired_exit.repo.update_execution_plan_status(
        fired_exit.plan_id, ExecutionPlanStatusEnum.CANCELLED, now, str(uuid7()), 1
    )
    assert await fired_exit.executor._publish_order_status(
        fired_exit.frame, OrderEventEnum.REJECTED, reason=LIVE_WALLET_EXPOSURE_UNVERIFIABLE
    )
    stored = await fired_exit.repo.get_execution_plan(fired_exit.plan_id, as_of=None)
    assert stored is not None and stored["status"] == ExecutionPlanStatusEnum.CANCELLED
    assert fired_exit.plan_id not in fired_exit.service.plans


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("fired_exit", ["bracket"], indirect=True)
async def test_protective_replacement_rejection_refreshes_pending_cancel(
    fired_exit: _FiredExit,
) -> None:
    """Keep the plan's cancel request when the executor refuses a queued replacement.

    Given: A replacement close has been prepared but has no wallet send claim.
    When: Cancellation reaches the database before the replacement reaches the executor.
    Then: The real status event refreshes the pending cancel and the replacement cannot send.
    """
    await _settle_sibling(fired_exit)
    await fired_exit.submit_frame(fired_exit.frame)
    await fired_exit.recover_at_market_price()
    [child] = [row for row in await fired_exit.children() if row.supersedes_command_id is not None]
    now = _ExitClock.now(UTC)
    assert await fired_exit.repo.advance_trade_command_lifecycle(
        public_id=child.public_id,
        expected_status=TradeCommandStatusEnum.CREATED,
        new_status=TradeCommandStatusEnum.DISPATCHED,
        bus_time=now,
        session_id=child.session_id,
        sequence_id=child.sequence_id,
    )
    replacement = await fired_exit.repo.get_active_create_command_by_client_order_id(
        child.client_order_id, "kraken"
    )
    assert replacement is not None
    assert await fired_exit.repo.update_execution_plan_status(
        fired_exit.plan_id, ExecutionPlanStatusEnum.CANCEL_REQUESTED, now, str(uuid7()), 1
    )
    assert fired_exit.service.plans[fired_exit.plan_id]["status"] == ExecutionPlanStatusEnum.ACTIVE

    await fired_exit.submit_frame(order_request_from_command(replacement))

    fired_exit.venue.create_order.assert_not_awaited()
    events = await fired_exit.repo.get_order_lifecycle_events([child.client_order_id])
    [refusal] = events
    assert refusal["error"] == LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT
    stored = await fired_exit.repo.get_execution_plan(fired_exit.plan_id, as_of=None)
    assert stored is not None and stored["status"] == ExecutionPlanStatusEnum.CANCEL_REQUESTED
    assert fired_exit.service.plans[fired_exit.plan_id] == stored


async def _record_short(repo: SQLAlchemyRepository, quantity: str) -> None:
    """Record a fresh private wallet snapshot holding one short margin position."""
    now = datetime.now(UTC)
    evidence = WalletEvidence({}, {HALT_MARKET: WalletMarginSize(short=Decimal(quantity))})
    async with repo.session() as session:
        store = await LiveWalletStore.open(session, HALT_WALLET)
        store.record_snapshot(now, WalletSnapshot(now, ACCOUNT_A, evidence))
        await session.commit()


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("plan_type", ["bracket", "trailing_stop"])
async def test_first_protective_close_waits_for_the_open_entry_guard(
    plan_halt_repo: SQLAlchemyRepository, plan_type: str
) -> None:
    """Keep the stop armed while the entry order is unresolved and then close once.

    Given: An unresolved entry order and a wallet snapshot that covers only part of it.
    When: The stop fires, and fires again after a fresh snapshot covers the position.
    Then: The first close is refused with the plan still armed, and one exit follows.
    """
    repo = plan_halt_repo
    await set_live_mode(repo, "enabled")
    await seed_cap_reduction_exemption(repo, "true")
    async with repo.session() as session:
        session.add(
            OrderResolutionGuard(
                wallet_public_id=HALT_WALLET,
                exchange="kraken",
                client_order_id=str(uuid7()),
                instrument=HALT_MARKET,
                side="sell",
                quantity=1.0,
                opened_at=datetime.now(UTC),
            )
        )
        await session.commit()
    await _record_short(repo, "0.4")
    plan_id = await _insert_protective_plan(repo, plan_type=plan_type, side="sell")
    service = _build_service(repo)
    await service._recover_plans()
    topic = f"market.kraken.{HALT_MARKET}.ticks"

    await service._handle_tick(topic, _tick(106.0, datetime.now(UTC)))

    refused = await repo.get_execution_plan(plan_id, as_of=None)
    assert refused is not None
    assert (refused["status"], refused["last_error"]) == (ExecutionPlanStatusEnum.ARMED, None)
    assert await _plan_commands(repo, plan_id) == []
    state = service._halt_retry_state[plan_id]
    assert (state.attempts, state.last_code) == (1, REFUSAL_CODE)

    await _record_short(repo, "1")
    state.next_attempt_at = datetime.now(UTC)
    for _ in range(2):
        await service._handle_tick(topic, _tick(106.0, datetime.now(UTC)))

    [exit_order] = await _plan_commands(repo, plan_id)
    assert (exit_order.side, exit_order.quantity, exit_order.reduce_only) == ("buy", 1.0, True)
    closing = await repo.get_execution_plan(plan_id, as_of=None)
    assert closing is not None and closing["status"] == ExecutionPlanStatusEnum.ACTIVE
    assert plan_id not in service._halt_retry_state


async def _record_stale_short(repo: SQLAlchemyRepository) -> None:
    """Make the last account read older than the admission allows."""
    requested_at = datetime.now(UTC) - timedelta(seconds=120)
    evidence = WalletEvidence({}, {HALT_MARKET: WalletMarginSize(short=Decimal(1))})
    async with repo.session() as session:
        store = await LiveWalletStore.open(session, HALT_WALLET)
        store.record_snapshot(requested_at, WalletSnapshot(requested_at, ACCOUNT_A, evidence))
        await session.commit()


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("plan_type", ["bracket", "trailing_stop"])
@pytest.mark.parametrize(
    "fault",
    [None, TimeoutError(), OperationalError("SELECT 1", {}, OSError("connection lost"))],
    ids=["stale", "timeout", "failed_read"],
)
async def test_first_protective_close_waits_for_wallet_evidence(
    plan_halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    plan_type: str,
    fault: Exception | None,
) -> None:
    """Keep the stop armed while the wallet cannot be proven and then close once.

    Given: A held short whose account evidence is stale, times out or cannot be read.
    When: The stop fires, and fires again after a fresh account read.
    Then: The first close is refused with the plan still armed, and one exit follows.
    """
    repo = plan_halt_repo
    await set_live_mode(repo, "enabled")
    await seed_cap_reduction_exemption(repo, "true")
    plan_id = await _insert_protective_plan(repo, plan_type=plan_type, side="sell")
    service = _build_service(repo)
    await service._recover_plans()
    topic = f"market.kraken.{HALT_MARKET}.ticks"

    with monkeypatch.context() as broken:
        if fault is None:
            await _record_stale_short(repo)
        else:
            broken.setattr(
                live_wallet_admission, "reserve_wallet_order", AsyncMock(side_effect=fault)
            )
        await service._handle_tick(topic, _tick(106.0, datetime.now(UTC)))

    refused = await repo.get_execution_plan(plan_id, as_of=None)
    assert refused is not None
    assert (refused["status"], refused["last_error"]) == (ExecutionPlanStatusEnum.ARMED, None)
    assert await _plan_commands(repo, plan_id) == []
    state = service._halt_retry_state[plan_id]
    assert (state.attempts, state.last_code) == (1, LIVE_WALLET_EXPOSURE_UNVERIFIABLE)

    await _record_short(repo, "1")
    state.next_attempt_at = datetime.now(UTC)
    for _ in range(2):
        await service._handle_tick(topic, _tick(106.0, datetime.now(UTC)))

    [exit_order] = await _plan_commands(repo, plan_id)
    assert (exit_order.side, exit_order.quantity, exit_order.reduce_only) == ("buy", 1.0, True)
    assert plan_id not in service._halt_retry_state


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("fired_exit", ["bracket"], indirect=True)
async def test_protective_resolution_refusal_rolls_back_replacement(
    fired_exit: _FiredExit, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the original child and retry if resolution admission refuses a replacement.

    Given: The sibling is settled and the expired protective child has never been sent.
    When: Resolution admission refuses after the new wallet reservation is staged.
    Then: The new reservation and command roll back and the plan retains its retry state.
    """
    await _settle_sibling(fired_exit)
    await fired_exit.submit_frame(fired_exit.frame)
    refuse = AsyncMock(side_effect=OrderResolutionRefusalError("insufficient coverage"))
    monkeypatch.setattr(protective_plan_recovery, "admit_live_create", refuse)

    await fired_exit.recover_at_market_price()

    refuse.assert_awaited_once()
    assert refuse.await_args is not None
    replacement = refuse.await_args.args[1]
    async with fired_exit.repo.session() as session:
        key = (replacement["wallet_public_id"], replacement["client_order_id"])
        assert await session.get(LiveWalletReservation, key) is None
    assert fired_exit.service._halt_retry_state[fired_exit.plan_id].last_code == REFUSAL_CODE
    [original] = await fired_exit.children()
    assert original.client_order_id == fired_exit.frame.client_order_id
    fired_exit.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("fired_exit", ["bracket"], indirect=True)
@pytest.mark.parametrize("late_refusal", [False, True], ids=["unavailable", "refused_under_fence"])
async def test_protective_replacement_waits_for_wallet_admission(
    fired_exit: _FiredExit, monkeypatch: pytest.MonkeyPatch, late_refusal: bool
) -> None:
    """Keep the original intent when the fresh replacement cannot be reserved.

    Given: The old protected close has expired without reaching the venue.
    When: Replacement lacks a reservation writer or that writer refuses under the wallet fence.
    Then: The original child remains linked and a fenced refusal schedules another attempt.
    """
    await _settle_sibling(fired_exit)
    await fired_exit.submit_frame(fired_exit.frame)
    reserve = AsyncMock(side_effect=LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_UNVERIFIABLE))
    unavailable = MagicMock(return_value=None)
    if late_refusal:
        monkeypatch.setattr(live_wallet_admission, "reserve_wallet_order", reserve)
    else:
        monkeypatch.setattr(plan_service, "wallet_command_admission", unavailable)

    await fired_exit.recover_at_market_price()

    if late_refusal:
        reserve.assert_awaited_once()
        retry = fired_exit.service._halt_retry_state[fired_exit.plan_id]
        assert retry.last_code == LIVE_WALLET_EXPOSURE_UNVERIFIABLE
        assert retry.next_attempt_at > retry.first_blocked_at
    else:
        unavailable.assert_called_once()
        assert fired_exit.plan_id not in fired_exit.service._halt_retry_state
    plan = await fired_exit.repo.get_execution_plan(fired_exit.plan_id, as_of=None)
    assert plan is not None and plan["status"] == ExecutionPlanStatusEnum.ACTIVE
    assert plan["params"]["child_client_order_ids"] == [fired_exit.frame.client_order_id]
    [old] = await fired_exit.children()
    assert old.client_order_id == fired_exit.frame.client_order_id
    fired_exit.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("fired_exit", ["bracket"], indirect=True)
@pytest.mark.parametrize(
    ("blocker", "expected_status"),
    [
        ("unlinked", ExecutionPlanStatusEnum.ACTIVE),
        ("capability_revoked", ExecutionPlanStatusEnum.FAILED),
        ("cycle_closed", ExecutionPlanStatusEnum.CANCELLED),
        ("cycle_unreadable", ExecutionPlanStatusEnum.ACTIVE),
    ],
)
async def test_fired_protection_rechecks_dispatch_guards(
    fired_exit: _FiredExit,
    monkeypatch: pytest.MonkeyPatch,
    blocker: str,
    expected_status: ExecutionPlanStatusEnum,
) -> None:
    """Revalidate the plan and its close prerequisites before replacing the child.

    Given: A fired protective close with an expired child.
    When: The cached link disappears, reduce-only support is revoked, or the cycle closes
        or can't be read.
    Then: The clock creates no new close and preserves or terminates the plan as appropriate.
    """
    await _settle_sibling(fired_exit)
    await fired_exit.submit_frame(fired_exit.frame)
    plan = fired_exit.service.plans[fired_exit.plan_id]
    if blocker == "unlinked":
        plan["params"]["child_client_order_ids"] = []
    elif blocker == "capability_revoked":
        monkeypatch.setattr(
            fired_exit.repo, "get_instrument_capabilities", AsyncMock(return_value=[])
        )
    else:
        plan["position_cycle_public_id"] = str(uuid7())
        answer = OSError("down") if blocker == "cycle_unreadable" else [{"status": "closed"}]
        monkeypatch.setattr(
            fired_exit.repo, "get_position_cycle_by_public_id", AsyncMock(side_effect=answer)
        )

    await fired_exit.service._retry_fired_protection_safely(fired_exit.plan_id, _ExitClock.now(UTC))

    stored = await fired_exit.repo.get_execution_plan(fired_exit.plan_id, as_of=None)
    assert stored is not None and stored["status"] == expected_status
    is_kept = expected_status == ExecutionPlanStatusEnum.ACTIVE
    assert (fired_exit.plan_id in fired_exit.service.plans) == is_kept
    is_refusal = blocker == "cycle_unreadable"
    assert (fired_exit.plan_id in fired_exit.service._halt_retry_state) == is_refusal
    [old] = await fired_exit.children()
    assert old.client_order_id == fired_exit.frame.client_order_id
    fired_exit.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
async def test_failed_protective_retry_lookup_keeps_other_plans_on_clock(
    fired_exit: _FiredExit, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Continue the clock pass when the protective replacement lookup fails.

    Given: A fired bracket and a second armed bracket.
    When: Reading the fired bracket's old command raises during its retry.
    Then: The armed bracket still receives its clock tick and the fired child remains linked.
    """
    next_id = await _insert_protective_plan(fired_exit.repo, plan_type="bracket")
    await fired_exit.service._recover_plans()
    next_clock = AsyncMock(return_value=None)
    monkeypatch.setattr(fired_exit.service.evaluators[next_id], "on_clock", next_clock)
    lookup = AsyncMock(side_effect=RuntimeError("protective command lookup unavailable"))
    monkeypatch.setattr(plan_service, "load_protective_retry_source", lookup)
    now = _ExitClock.now(UTC)

    await fired_exit.service._dispatch_clock_commands(now)

    lookup.assert_awaited_once()
    next_clock.assert_awaited_once_with(fired_exit.service.plans[next_id], now)
    [old] = await fired_exit.children()
    assert old.client_order_id == fired_exit.frame.client_order_id
    assert fired_exit.service.plans[fired_exit.plan_id]["status"] == ExecutionPlanStatusEnum.ACTIVE
    fired_exit.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("accepted", [True, False], ids=["accepted", "uncertain"])
async def test_fired_protective_exit_with_send_claim_keeps_its_child(
    fired_exit: _FiredExit, monkeypatch: pytest.MonkeyPatch, accepted: bool
) -> None:
    """Keep accepted and unresolved requests attached to their original child.

    Given: A fired child with an accepted or ambiguous placement and a wallet send claim.
    When: The plan service restarts and evaluates the position.
    Then: The original child remains linked and a replacement cannot submit.
    """
    if not accepted:
        fired_exit.venue.create_order.side_effect = AmbiguousOrderSubmitError(
            client_order_id=fired_exit.frame.client_order_id,
            instrument=HALT_MARKET,
            message="Response lost after create",
        )
        monkeypatch.setattr(executor_base, "_AMBIGUOUS_VERIFY_DELAYS_RESPONSE_LOST_S", (0,))
        monkeypatch.setattr(
            fired_exit.wallet.client, "find_order_by_client_id", AsyncMock(side_effect=TimeoutError)
        )
    await fired_exit.submit_frame(fired_exit.frame)
    assert await fired_exit.has_send_claim()
    events = await fired_exit.repo.get_order_lifecycle_events([fired_exit.frame.client_order_id])
    expected_event = "order_accepted" if accepted else "order_submit_unknown"
    assert any(event["event_type"] == expected_event for event in events)
    _ExitClock.elapsed = timedelta(seconds=120)
    await fired_exit.restart_plans()
    await fired_exit.recover_at_market_price()
    fired_exit.executor._forget_pending_order(fired_exit.frame.client_order_id)
    await fired_exit.submit_frame(fired_exit.frame)
    fired_exit.venue.create_order.assert_awaited_once()
    [child] = await fired_exit.children()
    assert child.client_order_id == fired_exit.frame.client_order_id


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("fired_exit", ["bracket"], indirect=True)
@pytest.mark.parametrize("cancel", [True, False], ids=["cancel_requested", "missing_proof"])
async def test_parked_protective_exit_without_exact_refusal_has_no_replacement(
    fired_exit: _FiredExit, monkeypatch: pytest.MonkeyPatch, cancel: bool
) -> None:
    """Keep recovery from creating a replacement without durable proof.

    Given: A parked child with a cancellation request or missing pre-submit refusal evidence.
    When: The plan service restarts and re-evaluates the position.
    Then: It creates no fresh child and does not send an extra order to the venue.
    """
    settled = Event()
    await _park_exit(fired_exit, settled, monkeypatch)
    [retry] = fired_exit.executor._live_halt_retry_tasks
    try:
        if cancel:
            now = datetime.now(UTC)
            claim = await fired_exit.repo.claim_execution_plan_cancel(
                fired_exit.plan_id, str(uuid7()), now, str(uuid7()), 1, now
            )
            assert claim["outcome"] == "claimed"
    finally:
        retry.cancel()
        with pytest.raises(CancelledError):
            await retry
    assert not await fired_exit.has_send_claim()
    assert (
        await fired_exit.repo.get_order_lifecycle_events([fired_exit.frame.client_order_id]) == []
    )
    await _settle_sibling(fired_exit)
    await fired_exit.restart_plans()
    await fired_exit.recover_at_market_price()
    [child] = await fired_exit.children()
    assert child.client_order_id == fired_exit.frame.client_order_id
    assert child.status == TradeCommandStatusEnum.DISPATCHED
    current = await fired_exit.repo.get_execution_plan(fired_exit.plan_id, as_of=None)
    assert current is not None
    expected = (
        ExecutionPlanStatusEnum.CANCEL_REQUESTED if cancel else ExecutionPlanStatusEnum.ACTIVE
    )
    assert current["status"] == expected
    fired_exit.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("plan_type", ["bracket", "trailing_stop"])
@pytest.mark.parametrize("enabled", [True, False])
async def test_protective_stop_on_over_cap_short(
    plan_halt_repo: SQLAlchemyRepository, plan_type: str, enabled: bool
) -> None:
    """Send an over-cap stop through the real plan, caps and reservation writers.

    Given: A leveraged short marked at EUR 110 with the EUR 25 order cap in force.
    When: Two breach ticks reach an armed stop during a live halt.
    Then: Opt-in activates exactly one buy to cover. Otherwise the cap refuses it
        and the plan stays armed.
    """
    repo = plan_halt_repo
    plan_id = await _insert_protective_plan(repo, plan_type=plan_type, side="sell")
    await seed_cap_reduction_exemption(repo, str(enabled).lower())
    async with repo.session() as session:
        await session.execute(
            update(Candle)
            .where(Candle.instrument_public_id == HALT_INSTRUMENT)
            .values(open=110.0, high=110.0, low=110.0, close=110.0)
        )
        await session.commit()
    await stop(repo)
    service = _build_service(repo)
    await service._recover_plans()
    for price in (110.0, 111.0):
        await service._handle_tick(
            f"market.kraken.{HALT_MARKET}.ticks", _tick(price, datetime.now(UTC))
        )
    stored = await repo.get_execution_plan(plan_id, as_of=None)
    assert stored is not None
    commands = await _plan_commands(repo, plan_id)
    async with repo.session() as session:
        reservations = list(await session.scalars(select(LiveWalletReservation)))
    if not enabled:
        assert stored["status"] == "armed"
        assert service._halt_retry_state[plan_id].last_code == LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
        assert commands == []
        assert reservations == []
        return
    assert stored["status"] == "active"
    (child,) = commands
    assert (child.side, child.quantity, child.leverage, child.reduce_only) == ("buy", 1.0, 2, True)
    assert child.idempotency_key == f"{plan_id}:0"
    assert stored["params"]["child_client_order_ids"] == [child.client_order_id]
    (reservation,) = reservations
    assert reservation.client_id == child.client_order_id
    assert Decimal(reservation.upper_eur) > 100


async def _committed_close(repo: SQLAlchemyRepository, plan_id: str) -> TradeCommand:
    """Recreate a committed bracket close from a previous executor."""
    child = halt_order("own-close", leverage=2)
    child.strategy_id = "bracket"
    child.plan_public_id = plan_id
    child.reduce_only = True
    child.idempotency_key = f"{plan_id}:0"
    await add_rows(repo, child)
    return child


@pytest.mark.parametrize("fault", ["exception", "ahead"])
async def test_protective_activation_links_child_in_one_revision(
    plan_halt_repo: SQLAlchemyRepository, fault: str
) -> None:
    """An unreliable standalone transition cannot strand a working protective close.

    Given: A bracket whose old status write would raise or miss a future-dated row.
    When: Two breach ticks arrive.
    Then: The sole successor is active with its original child and only one close exists.
    """
    repo = plan_halt_repo
    plan_id = await _insert_protective_plan(repo, plan_type="bracket")
    service = _build_service(repo)
    await service._recover_plans()
    topic = f"market.kraken.{HALT_MARKET}.ticks"
    if fault == "ahead":
        async with repo.session() as session:
            await session.execute(
                update(ExecutionPlan)
                .where(ExecutionPlan.public_id == plan_id)
                .values(timestamp=datetime.now(UTC) + timedelta(minutes=1))
            )
            await session.commit()
    with patch.object(
        repo,
        "update_execution_plan_status",
        side_effect=Exception("transition unavailable") if fault == "exception" else None,
        wraps=repo.update_execution_plan_status,
    ):
        await service._handle_tick(topic, _tick(94, datetime.now(UTC)))
    await service._handle_tick(topic, _tick(93, datetime.now(UTC)))
    (child,) = await _plan_commands(repo, plan_id)
    async with repo.session() as session:
        versions = list(
            await session.scalars(
                select(ExecutionPlan)
                .where(ExecutionPlan.public_id == plan_id)
                .order_by(ExecutionPlan.id)
            )
        )
    assert [row.status for row in versions] == ["armed", "active"]
    assert versions[0].known_to == versions[1].timestamp >= versions[0].timestamp
    assert versions[1].params["child_client_order_ids"] == [child.client_order_id]
    assert service.plans[plan_id]["status"] == "active"
    assert service.plans[plan_id]["params"]["child_client_order_ids"] == [child.client_order_id]


async def test_failed_protective_revision_retries_link_without_emitting_again(
    plan_halt_repo: SQLAlchemyRepository,
) -> None:
    """Keep the original close even when the atomic link transaction fails.

    Given: The outbox commit succeeds but a plain exception aborts the plan revision, also
        at the next breach.
    When: The running executor sees one more breach.
    Then: The original unlinked plan gains one active child without a second emission. The
        close is stored, so nothing counts as refused meanwhile.
    """
    repo = plan_halt_repo
    plan_id = await _insert_protective_plan(repo, plan_type="trailing_stop")
    service = _build_service(repo)
    await service._recover_plans()
    topic = f"market.kraken.{HALT_MARKET}.ticks"
    with patch(
        "snapper.data.protective_plan_recovery.close_and_insert_existing",
        side_effect=Exception("write interrupted"),
    ) as write:
        for price in (94, 93.5):
            await service._handle_tick(topic, _tick(price, datetime.now(UTC)))
    assert write.await_count == 2
    assert service._halt_retry_state == {}
    (child,) = await _plan_commands(repo, plan_id)
    before = await repo.get_execution_plan(plan_id, as_of=None)
    assert before is not None and before["status"] == "armed"
    assert "child_client_order_ids" not in before["params"]
    with patch.object(service, "_emit_trade_command", wraps=service._emit_trade_command) as emit:
        await service._handle_tick(topic, _tick(93, datetime.now(UTC)))
        emit.assert_not_awaited()
    after = await repo.get_execution_plan(plan_id, as_of=None)
    assert after is not None and after["status"] == "active"
    assert after["params"]["child_client_order_ids"] == [child.client_order_id]
    assert service.plans[plan_id]["status"] == "active"


async def test_protective_activation_respects_concurrent_terminal_revision(
    plan_halt_repo: SQLAlchemyRepository,
) -> None:
    """Do not revive a plan another writer settled after command commit.

    Given: The outbox command exists and the plan is still armed.
    When: A cancellation commits before the protective revision can be written.
    Then: The cancellation survives and the executor retires both in-memory indexes.
    """
    repo = plan_halt_repo
    plan_id = await _insert_protective_plan(repo, plan_type="bracket")
    service = _build_service(repo)
    await service._recover_plans()
    emit = service._emit_trade_command

    async def emit_then_cancel(row: TradeCommandInsertRow, *, plan: ExecutionPlanRow) -> None:
        """Settle the plan just after the real command commit."""
        await emit(row, plan=plan)
        assert await repo.update_execution_plan_status(
            plan_id, "cancelled", datetime.now(UTC), str(uuid7()), 1
        )

    with patch.object(service, "_emit_trade_command", side_effect=emit_then_cancel):
        await service._handle_tick(
            f"market.kraken.{HALT_MARKET}.ticks", _tick(94, datetime.now(UTC))
        )
    (child,) = await _plan_commands(repo, plan_id)
    after = await repo.get_execution_plan(plan_id, as_of=None)
    assert after is not None and after["status"] == "cancelled"
    assert plan_id not in service.plans
    assert child.client_order_id not in service._client_order_id_index


async def test_protective_dispatch_respects_a_concurrently_linked_child(
    plan_halt_repo: SQLAlchemyRepository,
) -> None:
    """Do not trust a stale in-memory plan over a committed link.

    Given: Two executors loaded an armed bracket.
    When: One activates a close and the other sees the same breach.
    Then: The second executor leaves the first close and active plan intact.
    """
    repo = plan_halt_repo
    plan_id = await _insert_protective_plan(repo, plan_type="bracket")
    first, second = _build_service(repo), _build_service(repo)
    await first._recover_plans()
    await second._recover_plans()
    topic = f"market.kraken.{HALT_MARKET}.ticks"
    await first._handle_tick(topic, _tick(94, datetime.now(UTC)))
    (child,) = await _plan_commands(repo, plan_id)
    with patch.object(second, "_emit_trade_command", wraps=second._emit_trade_command) as emit:
        await second._handle_tick(topic, _tick(93, datetime.now(UTC)))
        emit.assert_not_awaited()
    after = await repo.get_execution_plan(plan_id, as_of=None)
    assert after is not None and after["status"] == "active"
    assert after["params"]["child_client_order_ids"] == [child.client_order_id]


@pytest.mark.parametrize("link", ["list", "legacy", "different"])
async def test_armed_link_never_reemits_and_only_own_child_activates(
    plan_halt_repo: SQLAlchemyRepository, link: str
) -> None:
    """Repair a stranded link only when it matches the durable close.

    Given: An armed bracket with a persisted child id and a committed keyed command.
    When: A new executor recovers and sees another breach.
    Then: It activates only a matching child and never emits a second order.
    """
    repo = plan_halt_repo
    plan_id = await _insert_protective_plan(repo, plan_type="bracket")
    child = await _committed_close(repo, plan_id)
    linked_id = "other-child" if link == "different" else child.client_order_id
    params: JsonObject = {"child_client_order_ids": [linked_id]}
    if link == "legacy":
        params = {"child_client_order_id": linked_id}
    await repo.revise_execution_plan_params(plan_id, params, datetime.now(UTC), str(uuid7()), 1)
    restarted = _build_service(repo)
    await restarted._recover_plans()
    with patch.object(
        restarted, "_emit_trade_command", wraps=restarted._emit_trade_command
    ) as emit:
        await restarted._handle_tick(
            f"market.kraken.{HALT_MARKET}.ticks", _tick(93, datetime.now(UTC))
        )
        emit.assert_not_awaited()
    stored = await repo.get_execution_plan(plan_id, as_of=None)
    assert stored is not None
    assert stored["status"] == ("armed" if link == "different" else "active")
    assert restarted.plans[plan_id]["status"] == stored["status"]
    assert restarted._extract_child_ids(stored["params"]) == [linked_id]
    assert restarted._client_order_id_index[linked_id] == plan_id


async def test_recovery_never_dates_a_revision_before_its_plan(
    plan_halt_repo: SQLAlchemyRepository,
) -> None:
    """Recover a committed close even after a backward clock step.

    Given: An armed plan and a close already in the outbox.
    When: The recovery writer sees a clock earlier than the plan timestamp.
    Then: Its active revision starts at the plan timestamp and retains the close.
    """
    repo = plan_halt_repo
    plan_id = await _insert_protective_plan(repo, plan_type="bracket")
    child = await _committed_close(repo, plan_id)
    before = await repo.get_execution_plan(plan_id, as_of=None)
    assert before is not None
    service = _build_service(repo)
    with patch("snapper.data.protective_plan_recovery.datetime") as clock:
        clock.now.return_value = before["timestamp"] - timedelta(minutes=1)
        await service._recover_plans()
    assert service.plans[plan_id]["timestamp"] == before["timestamp"]
    assert service.plans[plan_id]["status"] == "active"
    assert service._client_order_id_index[child.client_order_id] == plan_id


async def test_recovery_reloads_after_concurrent_cancel_without_local_write(
    plan_halt_repo: SQLAlchemyRepository,
) -> None:
    """Drop stale armed rows even when the local recovery did no work.

    Given: Startup has loaded an armed plan.
    When: Another executor cancels it while recovery is running.
    Then: Its old armed version is never registered for ticks.
    """
    repo = plan_halt_repo
    plan_id = await _insert_protective_plan(repo, plan_type="bracket")
    service = _build_service(repo)

    async def cancel(*args: object) -> bool:
        """Commit a competing revision before the local recovery returns."""
        assert await repo.update_execution_plan_status(
            plan_id, "cancelled", datetime.now(UTC), str(uuid7()), 1
        )
        return False

    with patch("snapper.application.plans.service.recover_protective_children", side_effect=cancel):
        await service._recover_plans()
    assert plan_id not in service.plans
    assert plan_id not in service.evaluators


async def test_unrelated_command_holding_protective_key_blocks_next_tick(
    plan_halt_repo: SQLAlchemyRepository,
) -> None:
    """Treat an idempotency collision as a failed close, never an adopted one.

    Given: Another plan owns the command stored with this bracket's key.
    When: A recovered bracket receives its next breach tick.
    Then: The collision is visible as a failure without a new order or reservation.
    """
    repo = plan_halt_repo
    plan_id = await _insert_protective_plan(repo, plan_type="bracket")
    other = halt_order("unrelated", leverage=2)
    other.plan_public_id = str(uuid7())
    other.idempotency_key = f"{plan_id}:0"
    other.instrument = "ETH-USD"
    await add_rows(repo, other)
    service = _build_service(repo)
    await service._recover_plans()
    await service._handle_tick(f"market.kraken.{HALT_MARKET}.ticks", _tick(93, datetime.now(UTC)))
    stored = await repo.get_execution_plan(plan_id, as_of=None)
    assert stored is not None and stored["status"] == "failed"
    assert "child_client_order_ids" not in stored["params"]
    assert "unrelated" not in service._client_order_id_index
    assert await _plan_commands(repo, plan_id) == []
    assert [row.public_id for row in await _plan_commands(repo, other.plan_public_id)] == [
        other.public_id
    ]
    async with repo.session() as session:
        assert await session.scalar(select(LiveWalletReservation)) is None


@pytest.mark.parametrize("mismatch", ["key", "instrument", "wallet"])
async def test_restart_ignores_unrelated_protective_command(
    plan_halt_repo: SQLAlchemyRepository, mismatch: str
) -> None:
    """Keep an armed plan separate from another command with an incomplete match.

    Given: A command references the plan but differs in its key, market or wallet.
    When: A fresh executor restores protective plans.
    Then: The unproven child is neither registered nor used to activate the plan.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    other = halt_order("unrelated", leverage=2)
    other.strategy_id = "bracket"
    other.plan_public_id = plan_id
    other.reduce_only = True
    other.idempotency_key = f"{plan_id}:1" if mismatch == "key" else f"{plan_id}:0"
    if mismatch == "instrument":
        other.instrument = "ETH-USD"
    if mismatch == "wallet":
        other.wallet_public_id = str(uuid7())
    await add_rows(plan_halt_repo, other)
    restarted = _build_service(plan_halt_repo)
    await restarted._recover_plans()
    assert restarted.plans[plan_id]["status"] == ExecutionPlanStatusEnum.ARMED
    assert "unrelated" not in restarted._client_order_id_index
    assert "child_client_order_ids" not in restarted.plans[plan_id]["params"]


@pytest.mark.parametrize("plan_type", ["bracket", "trailing_stop"])
@pytest.mark.parametrize("before", [ExecutionPlanStatusEnum.ARMED, ExecutionPlanStatusEnum.ACTIVE])
async def test_restart_recovers_committed_protective_child(
    plan_halt_repo: SQLAlchemyRepository,
    plan_type: str,
    before: ExecutionPlanStatusEnum,
) -> None:
    """Reconnect the committed child without issuing another close.

    Given: The outbox command committed before activation or before child linkage.
    When: A fresh executor recovers and receives another breach tick.
    Then: The original client id owns one reservation and one command, and the plan is active.
    """
    repo = plan_halt_repo
    plan_id = await _insert_protective_plan(repo, plan_type=plan_type)
    await stop(repo)
    service = _build_service(repo)
    await service._recover_plans()
    topic = f"market.kraken.{HALT_MARKET}.ticks"
    with (
        patch.object(service, "_activate_protective_close", side_effect=CancelledError),
        pytest.raises(CancelledError),
    ):
        await service._handle_tick(topic, _tick(94, datetime.now(UTC)))
    if before == ExecutionPlanStatusEnum.ACTIVE:
        assert await repo.update_execution_plan_status(
            plan_id, before, datetime.now(UTC), str(uuid7()), 1
        )
    stored = await repo.get_execution_plan(plan_id, as_of=None)
    assert stored is not None and stored["status"] == before
    assert "child_client_order_ids" not in stored["params"]
    (original,) = await _plan_commands(repo, plan_id)
    assert original.idempotency_key == f"{plan_id}:0"
    restarted = _build_service(repo)
    with patch.object(
        restarted, "_emit_trade_command", wraps=restarted._emit_trade_command
    ) as emit:
        await restarted._recover_plans()
        await restarted._handle_tick(topic, _tick(93, datetime.now(UTC)))
        emit.assert_not_awaited()
    recovered = await repo.get_execution_plan(plan_id, as_of=None)
    assert recovered is not None and recovered["status"] == ExecutionPlanStatusEnum.ACTIVE
    assert recovered["params"]["child_client_order_ids"] == [original.client_order_id]
    assert restarted._client_order_id_index[original.client_order_id] == plan_id
    assert [
        (row.public_id, row.client_order_id) for row in await _plan_commands(repo, plan_id)
    ] == [(original.public_id, original.client_order_id)]
    async with repo.session() as session:
        assert list(await session.scalars(select(LiveWalletReservation.client_id))) == [
            original.client_order_id
        ]
    again = _build_service(repo)
    await again._recover_plans()
    assert again._client_order_id_index[original.client_order_id] == plan_id
    assert await repo.get_execution_plan(plan_id, as_of=None) == recovered


@pytest.mark.asyncio
@pytest.mark.parametrize("plan_type", ["bracket", "trailing_stop"])
async def test_protective_plan_retries_after_retryable_halt_refusal(
    plan_halt_repo: SQLAlchemyRepository,
    plan_type: str,
) -> None:
    """Keep a protective plan armed on a retryable refusal and fire once unblocked.

    Given: A latched live halt, a held margin long, a working sibling sell that
        makes the reduction unproven, and an armed bracket or trailing-stop plan.
    When: A breach tick hits during the block, another arrives inside the retry
        cooldown, then the sibling is cancelled with nothing executed and a
        later tick arrives after cooldown.
    Then: The plan stays armed instead of failing, skips the in-cooldown tick
        without a busy loop, fires once with the plan's idempotency key after
        clearing, and emits no duplicate on subsequent ticks.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type=plan_type)
    await stop(plan_halt_repo)
    await add_rows(
        plan_halt_repo, halt_order("sibling-sell", side="sell", quantity=1.0, leverage=2)
    )
    service = _build_service(plan_halt_repo)
    await service._recover_plans()

    t0 = datetime.now(UTC) + timedelta(seconds=10)
    topic = f"market.kraken.{HALT_MARKET}.ticks"

    with patch("snapper.application.plans.service.datetime") as mock_dt:
        mock_dt.now.return_value = t0
        await service._handle_tick(topic, _tick(94.0, t0))

    stored = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert stored is not None
    assert stored["status"] == ExecutionPlanStatusEnum.ARMED
    assert plan_id in service.plans
    assert service.plans[plan_id]["status"] == ExecutionPlanStatusEnum.ARMED
    assert await _plan_commands(plan_halt_repo, plan_id) == []

    with (
        patch("snapper.application.plans.service.datetime") as mock_dt,
        patch.object(service, "_emit_trade_command", wraps=service._emit_trade_command) as emit_spy,
    ):
        t_cooldown = t0 + timedelta(milliseconds=500)
        mock_dt.now.return_value = t_cooldown
        await service._handle_tick(topic, _tick(93.0, t_cooldown))
        emit_spy.assert_not_awaited()

    async with plan_halt_repo.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.client_order_id == "sibling-sell")
            .values(status="cancelled", timestamp=t0 - timedelta(minutes=30))
        )
        await session.commit()
    await add_rows(
        plan_halt_repo,
        halt_event("sibling-sell", side="sell", event_type="order_terminal", total=0.0),
    )

    with patch("snapper.application.plans.service.datetime") as mock_dt:
        t_retry = t0 + timedelta(seconds=3)
        mock_dt.now.return_value = t_retry
        await service._handle_tick(topic, _tick(92.0, t_retry))
        t_after = t_retry + timedelta(seconds=10)
        mock_dt.now.return_value = t_after
        await service._handle_tick(topic, _tick(91.0, t_after))

    commands = await _plan_commands(plan_halt_repo, plan_id)
    assert len(commands) == 1
    assert commands[0].idempotency_key == f"{plan_id}:0"
    assert commands[0].side == "sell"
    assert commands[0].reduce_only is True
    active_plan = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert active_plan is not None
    assert active_plan["status"] == ExecutionPlanStatusEnum.ACTIVE


@pytest.mark.asyncio
async def test_protective_plan_alerts_when_blocked_and_fails_on_final_refusal(
    plan_halt_repo: SQLAlchemyRepository,
) -> None:
    """Alert when a retryable refusal persists and fail on a final halt refusal.

    Given: A latched live halt with a bracket blocked by a working sibling and
        a trailing stop whose size exceeds the held position (final refusal).
    When: Ticks persist past the alert threshold for the blocked bracket, and a
        breach tick hits the oversized trailing stop.
    Then: The blocked bracket stays armed, emits a safety-critical heartbeat
        alert through CriticalSystemErrorRule without spamming within the
        reminder interval. The final refusal marks the trailing stop FAILED, and
        the owners are told at once that this stop has ended.
    """
    bracket_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket", quantity=1.0)
    oversized_id = await _insert_protective_plan(
        plan_halt_repo, plan_type="trailing_stop", quantity=5.0
    )
    await stop(plan_halt_repo)
    await add_rows(
        plan_halt_repo, halt_order("sibling-sell", side="sell", quantity=1.0, leverage=2)
    )
    service = _build_service(plan_halt_repo)
    publisher = MagicMock()
    published: list[tuple[str, bytes]] = []

    async def _capture(*, topic: str, payload: bytes, flags: int = 0) -> None:
        published.append((topic, payload))

    publisher.send_multipart = AsyncMock(side_effect=_capture)
    service._publisher = publisher
    await service._recover_plans()

    t0 = datetime.now(UTC) + timedelta(seconds=10)
    topic = f"market.kraken.{HALT_MARKET}.ticks"

    with patch("snapper.application.plans.service.datetime") as mock_dt:
        mock_dt.now.return_value = t0
        await service._handle_tick(topic, _tick(94.0, t0))

    oversized_row = await plan_halt_repo.get_execution_plan(oversized_id, as_of=None)
    assert oversized_row is not None
    assert oversized_row["status"] == ExecutionPlanStatusEnum.FAILED
    assert LIVE_HALT_LATCHED in (oversized_row["last_error"] or "")
    assert oversized_id not in service.plans
    [notice] = [p for t, p in published if t == STRATEGY_CLOSE_REFUSED_TOPIC]
    [page] = await StrategyCloseRefusedRule().evaluate(
        STRATEGY_CLOSE_REFUSED_TOPIC, notice, plan_halt_repo, t0
    )
    assert (page["title"], page["is_safety_critical"]) == ("Stop ended", True)
    assert page["user_public_id"] == _OWNER_USER_ID
    assert page["body"] == (
        f"The trailing stop plan for {HALT_MARKET} on kraken has ended without closing the "
        f"position: {LIVE_HALT_LATCHED}. Check the position, then set a new stop or close it "
        "by hand."
    )

    bracket_row = await plan_halt_repo.get_execution_plan(bracket_id, as_of=None)
    assert bracket_row is not None
    assert bracket_row["status"] == ExecutionPlanStatusEnum.ARMED
    assert not any(t.startswith("system.heartbeats.") for t, _ in published)

    t_blocked = t0 + timedelta(seconds=65)
    with patch("snapper.application.plans.service.datetime") as mock_dt:
        mock_dt.now.return_value = t_blocked
        await service._handle_tick(topic, _tick(93.0, t_blocked))
        t_soon = t_blocked + timedelta(seconds=40)
        mock_dt.now.return_value = t_soon
        await service._handle_tick(topic, _tick(92.0, t_soon))

    hb_frames = [(t, p) for t, p in published if t.startswith("system.heartbeats.")]
    assert len(hb_frames) == 3

    rule = CriticalSystemErrorRule()
    alerts = []
    for hb_topic, hb_payload in hb_frames:
        alerts.extend(await rule.evaluate(hb_topic, hb_payload, plan_halt_repo, t_blocked))
    assert len(alerts) == 1
    assert alerts[0]["is_safety_critical"] is True
    assert (alerts[0]["payload"] or {}).get(DEGRADED_CODE_META_KEY) == DEGRADED_EXIT_UNSETTLED


@pytest.mark.asyncio
async def test_protective_plan_recovers_on_state_unavailable_and_clears_alert(
    plan_halt_repo: SQLAlchemyRepository,
) -> None:
    """Keep a protective plan armed on state-unavailable and clear alerts once unblocked.

    Given: A latched halt whose latch row is temporarily missing (state unavailable),
        and an armed bracket plan with a wired publisher.
    When: The plan is blocked past the alert threshold, then the price bounces
        away from the stop, and later the latch is restored and the stop breaches.
    Then: The plan stays armed, emits WARNING then HEALTHY heartbeats, and fires
        cleanly once the halt state is readable again.
    """
    bracket_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket", quantity=1.0)
    await stop(plan_halt_repo)
    service = _build_service(plan_halt_repo)
    published: list[tuple[str, bytes]] = []
    publisher = MagicMock()

    async def _capture(*, topic: str, payload: bytes) -> None:
        published.append((topic, payload))

    publisher.send_multipart = AsyncMock(side_effect=_capture)
    service._publisher = publisher
    await service._recover_plans()

    async with plan_halt_repo.session() as session:
        await session.execute(
            update(LiveHaltLatch).values(known_to=datetime(2020, 1, 1, tzinfo=UTC))
        )
        await session.commit()

    t0 = datetime.now(UTC) + timedelta(seconds=10)
    topic = f"market.kraken.{HALT_MARKET}.ticks"
    with patch("snapper.application.plans.service.datetime") as mock_dt:
        mock_dt.now.return_value = t0
        await service._handle_tick(topic, _tick(94.0, t0))
        t_clock = t0 + timedelta(seconds=65)
        mock_dt.now.return_value = t_clock
        await service._alert_stalled_halt_blocks(t_clock)
        t_bounce = t_clock + timedelta(seconds=1)
        mock_dt.now.return_value = t_bounce
        await service._handle_tick(topic, _tick(101.0, t_bounce))

    hb_frames = [(t, p) for t, p in published if t.startswith("system.heartbeats.")]
    assert len(hb_frames) == 4
    assert HealthStatusEnum.HEALTHY.value in hb_frames[-1][1].decode("utf-8")
    assert service.plans[bracket_id]["status"] == ExecutionPlanStatusEnum.ARMED
    assert LIVE_HALT_REDUCTION_UNPROVEN != LIVE_HALT_LATCHED
    assert isinstance(service.evaluators[bracket_id], BracketEvaluator)
    assert isinstance(TrailingStopEvaluator(), TrailingStopEvaluator)


@pytest.mark.asyncio
async def test_protective_plan_halt_retry_edge_branches(
    plan_halt_repo: SQLAlchemyRepository,
) -> None:
    """Cover publisher absence, publish failure, stale retry state, and active-plan race.

    Given: A latched halt with a blocked bracket plan.
    When: Alerts fire without a publisher, then with a failing publisher, when a
        plan disappears from memory before a clock sweep, and when a protective
        plan is already active during dispatch.
    Then: No unhandled errors occur, stale retry entries are pruned, and an
        already-active protective plan emits no duplicate command.
    """
    bracket_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket", quantity=1.0)
    await stop(plan_halt_repo)
    await add_rows(
        plan_halt_repo, halt_order("sibling-sell", side="sell", quantity=1.0, leverage=2)
    )
    service = _build_service(plan_halt_repo)
    await service._recover_plans()

    t0 = datetime.now(UTC) + timedelta(seconds=10)
    topic = f"market.kraken.{HALT_MARKET}.ticks"
    with patch("snapper.application.plans.service.datetime") as mock_dt:
        mock_dt.now.return_value = t0
        await service._handle_tick(topic, _tick(94.0, t0))
        t_alert = t0 + timedelta(seconds=65)
        mock_dt.now.return_value = t_alert
        await service._alert_stalled_halt_blocks(t_alert)

        failing_publisher = MagicMock()
        failing_publisher.send_multipart = AsyncMock(side_effect=RuntimeError("broker down"))
        service._publisher = failing_publisher
        t_remind = t_alert + timedelta(seconds=905)
        mock_dt.now.return_value = t_remind
        await service._alert_stalled_halt_blocks(t_remind)
        assert failing_publisher.send_multipart.await_count >= 3

        service.plans.pop(bracket_id, None)
        await service._alert_stalled_halt_blocks(t_remind + timedelta(seconds=1))
        assert bracket_id not in service._halt_retry_state

    active_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket", quantity=1.0)
    await service._recover_plans()
    await service._transition_plan(active_id, ExecutionPlanStatusEnum.ACTIVE)
    await service._dispatch_commands(
        active_id,
        [
            {
                "command_type": "create",
                "instrument": HALT_MARKET,
                "side": "sell",
                "order_type": "market",
                "quantity": 1.0,
                "reduce_only": True,
                "leverage": 2,
            }
        ],
    )
    assert await _plan_commands(plan_halt_repo, active_id) == []


async def test_protective_plan_survives_an_unreadable_cap_exemption(
    plan_halt_repo: SQLAlchemyRepository,
) -> None:
    """Keep a fired plan armed when a cap cannot read its reduction proof in time.

    Given: No halt, a held margin long and an armed bracket plan.
    When: The cap check refuses the close as not proven yet, then works again.
    Then: The plan stays armed after the refusal and sends exactly one close later.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    await service._recover_plans()
    t0 = datetime.now(UTC) + timedelta(seconds=10)
    topic = f"market.kraken.{HALT_MARKET}.ticks"
    gate = AsyncMock(side_effect=[LiveSubmitRefusalError(LIVE_CAP_REDUCTION_UNPROVEN), None])
    with (
        patch("snapper.application.plans.service.datetime") as mock_dt,
        patch("snapper.application.trade.caps_enforcer.require_live_notional_or_reduction", gate),
    ):
        mock_dt.now.return_value = t0
        await service._handle_tick(topic, _tick(94.0, t0))
        assert service.plans[plan_id]["status"] == ExecutionPlanStatusEnum.ARMED
        assert await _plan_commands(plan_halt_repo, plan_id) == []
        t_retry = t0 + timedelta(seconds=3)
        mock_dt.now.return_value = t_retry
        await service._handle_tick(topic, _tick(93.0, t_retry))
    assert gate.await_count == 2
    [command] = await _plan_commands(plan_halt_repo, plan_id)
    assert (command.side, command.reduce_only) == ("sell", True)


async def test_stop_survives_a_position_that_cannot_be_read(
    plan_halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep a stop when the database can't say whether its position is still open.

    Given: A live bracket that belongs to a position cycle.
    When: The price stays below the stop while the cycle can't be read for more than a
        minute, and then the database answers again.
    Then: The plan stays armed without an order, and one alert goes out. Afterwards
        exactly one close is stored and the alert ends.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    statuses = _record_heartbeats(service)
    await service._recover_plans()
    service.plans[plan_id]["position_cycle_public_id"] = str(uuid7())
    lookup = AsyncMock(side_effect=[OSError("down"), OSError("down"), {"status": "open"}])
    monkeypatch.setattr(plan_halt_repo, "get_position_cycle_by_public_id", lookup)
    t0 = datetime.now(UTC) + timedelta(seconds=10)
    topic = f"market.kraken.{HALT_MARKET}.ticks"
    with patch("snapper.application.plans.service.datetime") as mock_dt:
        for seconds, tries in ((0, 1), (1, 1), (65, 2)):
            mock_dt.now.return_value = t0 + timedelta(seconds=seconds)
            await service._handle_tick(topic, _tick(94.0, mock_dt.now.return_value))
            assert service.plans[plan_id]["status"] == ExecutionPlanStatusEnum.ARMED
            assert service._halt_retry_state[plan_id].last_code == "OSError"
            assert lookup.await_count == tries
        assert statuses == [HealthStatusEnum.WARNING] * 3
        assert await _plan_commands(plan_halt_repo, plan_id) == []
        for seconds in (100, 101):
            mock_dt.now.return_value = t0 + timedelta(seconds=seconds)
            await service._handle_tick(topic, _tick(94.0, mock_dt.now.return_value))
    [command] = await _plan_commands(plan_halt_repo, plan_id)
    assert (command.side, command.reduce_only) == ("sell", True)
    assert service.plans[plan_id]["status"] == ExecutionPlanStatusEnum.ACTIVE
    assert statuses[3:] == [HealthStatusEnum.HEALTHY]


async def _set_limits(
    repo: SQLAlchemyRepository,
    *,
    quantity: float | None = None,
    open_orders: int | None = None,
    daily_usd: float | None = None,
) -> None:
    """Replace all limits of the user who created the plans."""
    async with repo.session() as session:
        await session.execute(
            update(UserTradingCaps).values(
                max_order_quantity_per_instrument=(
                    None if quantity is None else {HALT_INSTRUMENT: quantity}
                ),
                max_open_orders=open_orders,
                max_daily_notional_usd=daily_usd,
            )
        )
        await session.commit()


async def _set_marks(repo: SQLAlchemyRepository, price: float, opened: datetime) -> None:
    """Replace every candle of the held market."""
    async with repo.session() as session:
        await session.execute(
            update(Candle)
            .where(Candle.instrument_public_id == HALT_INSTRUMENT)
            .values(open=price, high=price, low=price, close=price, open_at=opened)
        )
        await session.commit()


async def _use_up_limit(
    repo: SQLAlchemyRepository, service: PlanExecutorService, code: str
) -> None:
    """Leave the plan's creator one limit that refuses a close of one unit.

    Args:
        repo: Isolated repository.
        service: Plan service whose price source is replaced.
        code: Refusal that the limit causes.
    """
    assert service._caps_enforcer is not None
    price = AsyncMock(return_value=Decimal("100"))
    if code == "price_unavailable":
        price.side_effect = PriceUnavailableError("no_market_snapshot", HALT_INSTRUMENT)
    service._caps_enforcer._pricing = MagicMock(spec=USDConverter, to_usd=price)
    resting = halt_order("resting", exchange="paper")
    resting.user_public_id = _OWNER_USER_ID
    await add_rows(repo, resting)
    if code == "max_order_quantity_per_instrument":
        await _set_limits(repo, quantity=0.5)
    elif code == "max_open_orders":
        await _set_limits(repo, open_orders=1)
    elif code == LIVE_CAPS_ROW_REQUIRED:
        await _set_limits(repo)
    else:
        await _set_limits(repo, daily_usd=50.0)


async def _audited_cap_exemptions(repo: SQLAlchemyRepository) -> list[str]:
    """Read the cap names recorded by committed protective close exemptions."""
    async with repo.session() as session:
        audits = await session.scalars(
            select(Control.payload).where(Control.message_type == "live-cap-exemption")
        )
        return [cast(str, json.loads(payload or "")["cap"]) for payload in audits]


@pytest.mark.parametrize("plan_type", ["bracket", "trailing_stop"])
@pytest.mark.parametrize(
    "code",
    [
        "max_order_quantity_per_instrument",
        "max_open_orders",
        "max_daily_notional_usd",
        "price_unavailable",
        LIVE_CAPS_ROW_REQUIRED,
    ],
)
async def test_stop_waits_for_its_creators_limits_and_alerts(
    plan_halt_repo: SQLAlchemyRepository, plan_type: str, code: str
) -> None:
    """Keep a live stop that its creator's own limits refuse, and tell the operators.

    Given: A held long with a stop, and a creator whose limit refuses the close.
    When: The price stays below the stop for more than a minute, and then the
        creator gets enough room.
    Then: The plan stays armed without an order and one alert goes out. Afterwards
        exactly one close is stored and the alert ends.
    """
    service = _build_service(plan_halt_repo)
    await _use_up_limit(plan_halt_repo, service, code)

    async def give_room() -> None:
        """Let the creator have ten open orders and no other limit."""
        await _set_limits(plan_halt_repo, open_orders=10)

    await _assert_stop_waits_alerts_and_closes(service, plan_type, code, give_room)


async def _assert_stop_waits_alerts_and_closes(
    service: PlanExecutorService,
    plan_type: str,
    code: str,
    give_room: Callable[[], Awaitable[None]],
) -> None:
    """Run a stop into a refusal for more than a minute, then make room for it.

    The owners must hear of the first refusal, and the operators after a minute.

    Args:
        service: Plan service whose limits refuse the close.
        plan_type: Bracket or trailing stop.
        code: Expected refusal.
        give_room: Removes the reason of the refusal.
    """
    repo = service.repository
    assert isinstance(repo, SQLAlchemyRepository)
    plan_id = await _insert_protective_plan(repo, plan_type=plan_type)
    statuses = _record_heartbeats(service)
    await service._recover_plans()
    t0 = datetime.now(UTC) + timedelta(seconds=10)
    topic = f"market.kraken.{HALT_MARKET}.ticks"
    with patch("snapper.application.plans.service.datetime") as mock_dt:
        for seconds, price in ((0, 94.0), (65, 93.0)):
            mock_dt.now.return_value = t0 + timedelta(seconds=seconds)
            await service._handle_tick(topic, _tick(price, mock_dt.now.return_value))
            assert service.plans[plan_id]["status"] == ExecutionPlanStatusEnum.ARMED
            assert service._halt_retry_state[plan_id].last_code == code
            assert _stop_notices(service) == [("waiting", code)]
        assert statuses == [HealthStatusEnum.WARNING] * 3
        assert await _plan_commands(repo, plan_id) == []
        await give_room()
        for seconds, price in ((100, 92.0), (101, 91.0)):
            mock_dt.now.return_value = t0 + timedelta(seconds=seconds)
            await service._handle_tick(topic, _tick(price, mock_dt.now.return_value))
    [command] = await _plan_commands(repo, plan_id)
    assert (command.side, command.reduce_only) == ("sell", True)
    assert service.plans[plan_id]["status"] == ExecutionPlanStatusEnum.ACTIVE
    assert statuses[3:] == [HealthStatusEnum.HEALTHY]
    assert len(_stop_notices(service)) == 1


@pytest.mark.parametrize("plan_type", ["bracket", "trailing_stop"])
@pytest.mark.parametrize(
    ("price", "age"),
    [(110.0, timedelta()), (1.0, timedelta(days=1))],
    ids=["above the cap", "no current price"],
)
async def test_stop_waits_for_the_eur_cap_and_alerts(
    plan_halt_repo: SQLAlchemyRepository, plan_type: str, price: float, age: timedelta
) -> None:
    """Keep a live stop that the EUR cap per order refuses, and tell the operators.

    Given: A held long whose value is above the cap, or can't be known because the
        last price is a day old. The exemption for proven reductions is off.
    When: The price stays below the stop for more than a minute, and then the
        value fits the cap.
    Then: The plan stays armed without an order and one alert goes out. Afterwards
        exactly one close is stored and the alert ends.
    """
    await _set_marks(plan_halt_repo, price, datetime.now(UTC) - age)

    async def give_room() -> None:
        """Bring a current price that fits the cap."""
        await _set_marks(plan_halt_repo, 1.0, datetime.now(UTC))

    await _assert_stop_waits_alerts_and_closes(
        _build_service(plan_halt_repo), plan_type, LIVE_ORDER_NOTIONAL_CAP_EXCEEDED, give_room
    )


@pytest.mark.parametrize("plan_type", ["bracket", "trailing_stop"])
@pytest.mark.parametrize(
    "code",
    [
        "max_order_quantity_per_instrument",
        "max_open_orders",
        "max_daily_notional_usd",
        "price_unavailable",
    ],
)
async def test_proven_stop_passes_its_creators_limits(
    plan_halt_repo: SQLAlchemyRepository, plan_type: str, code: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Send a stop at once when it is proven to only reduce the position.

    Given: The exemption for proven reductions is on, and the creator's limit
        refuses the close of a held long.
    When: The price falls below the stop.
    Then: The first tick stores one close, and one audit row names the limit.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type=plan_type)
    await seed_cap_reduction_exemption(plan_halt_repo, "true")
    service = _build_service(plan_halt_repo)
    await _use_up_limit(plan_halt_repo, service, code)
    await service._recover_plans()
    monkeypatch.setattr(caps_enforcer, "_CAP_EXEMPTION_CHECK_TIMEOUT_SECONDS", None)
    await service._handle_tick(f"market.kraken.{HALT_MARKET}.ticks", _tick(94.0, datetime.now(UTC)))
    [command] = await _plan_commands(plan_halt_repo, plan_id)
    assert (command.side, command.quantity, command.reduce_only) == ("sell", 1.0, True)
    assert command.submitted_notional_usd == (None if code == "price_unavailable" else 100.0)
    assert service.plans[plan_id]["status"] == ExecutionPlanStatusEnum.ACTIVE
    assert await _audited_cap_exemptions(plan_halt_repo) == [code]


async def test_protective_stop_retries_after_creator_exemption_lookup_timeout(
    plan_halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Defer a capped stop when its creator lookup times out, then close once.

    Given: A held margin long with a stop and an exempt creator whose size cap has no room.
    When: The creator lookup times out on the first trigger and SQL works on retry.
    Then: The stop waits without dispatch or an exemption audit until it can close once.
    """
    cap = "max_order_quantity_per_instrument"
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    await seed_cap_reduction_exemption(plan_halt_repo, "true")
    service = _build_service(plan_halt_repo)
    _record_heartbeats(service)
    await _use_up_limit(plan_halt_repo, service, cap)
    await service._recover_plans()
    lookup = AsyncMock(
        wraps=plan_halt_repo.user_has_protective_close_cap_exemption,
        side_effect=TimeoutError(),
    )
    enqueue = AsyncMock(wraps=plan_service.insert_wallet_admitted_command)
    monkeypatch.setattr(caps_enforcer, "_CAP_EXEMPTION_CHECK_TIMEOUT_SECONDS", None)
    monkeypatch.setattr(plan_halt_repo, "user_has_protective_close_cap_exemption", lookup)
    monkeypatch.setattr(plan_service, "insert_wallet_admitted_command", enqueue)
    t0 = datetime.now(UTC) + timedelta(seconds=10)
    topic = f"market.kraken.{HALT_MARKET}.ticks"
    with patch("snapper.application.plans.service.datetime") as mock_dt:
        mock_dt.now.return_value = t0
        await service._handle_tick(topic, _tick(94.0, t0))
        assert service.plans[plan_id]["status"] == ExecutionPlanStatusEnum.ARMED
        retry = service._halt_retry_state[plan_id]
        assert (retry.attempts, retry.last_code) == (1, LIVE_CAP_REDUCTION_UNPROVEN)
        assert retry.child_may_exist is False
        assert _stop_notices(service) == [("waiting", LIVE_CAP_REDUCTION_UNPROVEN)]

        lookup.side_effect = None
        cooling_down = t0 + timedelta(seconds=1)
        assert cooling_down < retry.next_attempt_at
        mock_dt.now.return_value = cooling_down
        await service._handle_tick(topic, _tick(93.0, cooling_down))
        lookup.assert_awaited_once_with(_OWNER_USER_ID)
        enqueue.assert_not_awaited()
        assert await _plan_commands(plan_halt_repo, plan_id) == []
        assert await _audited_cap_exemptions(plan_halt_repo) == []

        t_retry = retry.next_attempt_at + timedelta(microseconds=1)
        mock_dt.now.return_value = t_retry
        await service._handle_tick(topic, _tick(92.0, t_retry))

    assert lookup.await_count == 2
    enqueue.assert_awaited_once()
    [command] = await _plan_commands(plan_halt_repo, plan_id)
    assert (command.side, command.quantity, command.reduce_only) == ("sell", 1.0, True)
    assert service.plans[plan_id]["status"] == ExecutionPlanStatusEnum.ACTIVE
    assert plan_id not in service._halt_retry_state
    assert await _audited_cap_exemptions(plan_halt_repo) == [cap]


@pytest.mark.parametrize(
    ("mode", "code", "waits"),
    [
        ("live", "max_open_orders", True),
        ("live", "prior_notional_unpriced", True),
        ("paper", "max_open_orders", False),
        ("paper", LIVE_CAP_REDUCTION_UNPROVEN, True),
        ("live", LIVE_ORDER_NOTIONAL_CAP_EXCEEDED, True),
        ("live", LIVE_WALLET_EXPOSURE_CAP_EXCEEDED, True),
        ("live", LIVE_WALLET_EXIT_NOT_COVERED, False),
        ("live", LIVE_SPOT_FINANCING_CONFLICT, False),
        ("live", LIVE_HALT_LATCHED, False),
    ],
)
def test_only_a_live_close_waits_for_a_limit(mode: str, code: str, waits: bool) -> None:
    """A limit on the size of an order keeps a live stop, and nothing else does.

    Given: A live or paper plan and a refusal of its close.
    When: The service decides whether the plan waits.
    Then: A limit keeps only a live plan. Codes that later evidence can clear
        don't depend on the mode. A close that no longer fits the position ends
        the plan.
    """
    plan = cast(ExecutionPlanRow, {"mode": mode})
    assert PlanExecutorService._is_retryable_refusal(plan, CapsViolationError(code)) is waits


@pytest.mark.parametrize(
    "ending", ["capability_revoked", "instrument_route_unavailable", "OSError"]
)
async def test_owners_hear_when_a_live_stop_ends_without_its_close(
    plan_halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, ending: str
) -> None:
    """Tell the owners at once when a fired stop can't be sent for good.

    Given: A live bracket whose market lost a capability or its route, or whose
        close can't be stored.
    When: The price falls below the stop.
    Then: The plan ends without an order, and one notice names a short code but
        no error text.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    await service._recover_plans()
    if ending == "capability_revoked":
        monkeypatch.setattr(
            plan_halt_repo, "get_instrument_capabilities", AsyncMock(return_value=[])
        )
    elif ending == "OSError":
        monkeypatch.setattr(
            plan_service,
            "insert_wallet_admitted_command",
            AsyncMock(side_effect=OSError("password=hidden")),
        )
    else:
        refusal = PlanRouteRefusal(error_code=ending, message="password=hidden", details={})
        monkeypatch.setattr(
            service, "_resolve_and_verify_plan_route", AsyncMock(return_value=refusal)
        )
    send = AsyncMock()
    service._publisher = MagicMock(send_multipart=send)
    await service._handle_tick(f"market.kraken.{HALT_MARKET}.ticks", _tick(94.0, datetime.now(UTC)))
    stored = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert stored is not None and stored["status"] == ExecutionPlanStatusEnum.FAILED
    assert await _plan_commands(plan_halt_repo, plan_id) == []
    [notice] = [
        call.kwargs
        for call in send.await_args_list
        if call.kwargs["topic"] == STRATEGY_CLOSE_REFUSED_TOPIC
    ]
    assert notice["flags"] == zmq.NOBLOCK
    page = StrategyCloseRefusedPage.model_validate_json(notice["payload"])
    assert (page.stop, page.plan_public_id, page.reason) == ("ended", plan_id, ending)
    assert (page.strategy_name, page.wallet_public_id) == ("bracket", HALT_WALLET)
    assert (page.exchange, page.instrument) == ("kraken", HALT_MARKET)
    assert b"hidden" not in notice["payload"]


async def test_owners_hear_of_a_refused_stop_although_the_price_recovers(
    plan_halt_repo: SQLAlchemyRepository,
) -> None:
    """Report a limit at the first refusal, not only after a minute beyond the stop.

    Given: A live bracket whose creator may only sell half of the position.
    When: The price crosses the stop for some seconds, again and again for more than
        15 minutes.
    Then: The plan stays armed. The owners get a safety-critical alert that names the
        limit, and a second one when the refusals go on. The crossings in between
        send nothing, and the operators hear nothing.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    await _set_limits(plan_halt_repo, quantity=0.5)
    statuses = _record_heartbeats(service)
    await service._recover_plans()
    t0 = datetime.now(UTC) + timedelta(seconds=10)
    topic = f"market.kraken.{HALT_MARKET}.ticks"
    counts: list[int] = []
    with patch("snapper.application.plans.service.datetime") as mock_dt:
        for minutes in (0, 5, 15, 16, 17):
            mock_dt.now.return_value = t0 + timedelta(minutes=minutes)
            for price in (94.0, 100.0):
                await service._handle_tick(topic, _tick(price, mock_dt.now.return_value))
            counts.append(len(_stop_notices(service)))
    assert counts == [1, 1, 1, 2, 2]
    assert service.plans[plan_id]["status"] == ExecutionPlanStatusEnum.ARMED
    assert (service._halt_retry_state, statuses) == ({}, [])
    assert isinstance(service._publisher, MagicMock)
    call = service._publisher.send_multipart.await_args_list[0]
    [alert] = await StrategyCloseRefusedRule().evaluate(
        call.kwargs["topic"], call.kwargs["payload"], plan_halt_repo, t0
    )
    assert (alert["title"], alert["is_safety_critical"]) == ("Stop waiting", True)
    assert alert["user_public_id"] == _OWNER_USER_ID
    assert alert["body"] == (
        f"The bracket plan for {HALT_MARKET} on kraken can't close the position yet: "
        "max_order_quantity_per_instrument. Snapper tries again while the price is beyond "
        "the stop. Check the position and the limits, or close it by hand."
    )
    service._unregister_plan(plan_id)
    assert service._stop_notices == {}


async def test_every_stop_that_ends_alerts(
    plan_halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tell the owners about each stop that is gone, not only about the first one.

    Given: A bracket and a trailing stop on one position, and a market that lost a
        capability.
    When: One price falls below both stops.
    Then: Both plans end, and the owners get one alert for each of them.
    """
    plans = {
        await _insert_protective_plan(plan_halt_repo, plan_type=kind): kind
        for kind in ("bracket", "trailing_stop")
    }
    service = _build_service(plan_halt_repo)
    await service._recover_plans()
    monkeypatch.setattr(plan_halt_repo, "get_instrument_capabilities", AsyncMock(return_value=[]))
    send = AsyncMock()
    service._publisher = MagicMock(send_multipart=send)
    now = datetime.now(UTC)
    await service._handle_tick(f"market.kraken.{HALT_MARKET}.ticks", _tick(80.0, now))
    assert service.plans == {}
    alerts: list[AlertEventInsertRow] = []
    for call in send.await_args_list:
        if call.kwargs["topic"] != STRATEGY_CLOSE_REFUSED_TOPIC:
            continue
        rows = await StrategyCloseRefusedRule().evaluate(
            call.kwargs["topic"], call.kwargs["payload"], plan_halt_repo, now
        )
        for row in rows:
            stored = {"session_id": "test", "sequence_id": len(alerts), "timestamp": now}
            await plan_halt_repo.insert_alert_event(cast(AlertEventInsertRow, {**row, **stored}))
            alerts.append(row)
    assert {(row["payload"] or {})["plan_public_id"] for row in alerts} == set(plans)
    assert sorted(row["body"].split(" for ")[0] for row in alerts) == [
        "The bracket plan",
        "The trailing stop plan",
    ]


@pytest.mark.parametrize(
    ("code", "notices"),
    [(LIVE_CAP_REDUCTION_UNPROVEN, 1), (LIVE_HALT_STATE_UNAVAILABLE, 0)],
)
async def test_owners_hear_of_limits_and_missing_proof_only(
    plan_halt_repo: SQLAlchemyRepository, code: str, notices: int
) -> None:
    """Report a refusal that only a person may be able to end, and no short outage.

    Given: A live bracket that is still armed.
    When: Its close is refused because a limit was exceeded without a proof, or
        because the state of the halt couldn't be read.
    Then: The owners hear of the limit. The outage is left to the alert after a minute.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    await service._recover_plans()
    _record_heartbeats(service)
    await service._record_retryable_halt_block(plan_id, code, datetime.now(UTC))
    assert _stop_notices(service) == [("waiting", code)] * notices


async def test_only_a_lost_live_stop_is_reported(plan_halt_repo: SQLAlchemyRepository) -> None:
    """Report no plan that still runs, risks nothing or is no stop.

    Given: A live bracket and the publisher of the service.
    When: The report is asked for a running, a paper and a one-time plan, without a
        publisher, and with a publisher that fails.
    Then: Only the ended live bracket is sent, and a failed send raises nothing.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    plan = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert plan is not None
    await service._report_lost_stop(plan, "refused")
    send = AsyncMock(side_effect=OSError("bus down"))
    service._publisher = MagicMock(send_multipart=send)
    await service._report_lost_stop({**plan, "mode": "paper"}, "refused")
    await service._report_lost_stop({**plan, "plan_type": "manual_once"}, "refused")
    service.plans[plan_id] = plan
    await service._report_lost_stop(plan, "refused")
    send.assert_not_awaited()
    del service.plans[plan_id]
    await service._report_lost_stop({**plan, "params": {}, "wallet_public_id": ""}, "refused")
    send.assert_awaited_once()
    page = StrategyCloseRefusedPage.model_validate_json(send.await_args_list[0].kwargs["payload"])
    assert (page.instrument, page.wallet_public_id) == (HALT_INSTRUMENT, "")


@pytest.mark.parametrize(
    ("last_error", "expected_found"),
    [
        (LIVE_CAPS_ROW_REQUIRED, True),
        ("insufficient_balance", False),
    ],
)
async def test_load_protective_retry_source_accepts_live_caps_row_required(
    plan_halt_repo: SQLAlchemyRepository,
    last_error: str,
    expected_found: bool,
) -> None:
    """Retry a fired live protective child refused for missing user live caps.

    Given: An active live bracket plan linked to a failed reduce-only create command.
    When: load_protective_retry_source inspects last_error=live_caps_row_required vs a
        non-retryable refusal.
    Then: Missing live caps qualifies for no-send retry while other refusals do not.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    plan = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert plan is not None
    child_cid = f"child-{uuid7()}"
    now = datetime.now(UTC)
    active_plan: ExecutionPlanRow = {
        **plan,
        "status": ExecutionPlanStatusEnum.ACTIVE,
        "filled_quantity": 0.0,
        "params": {**plan["params"], "child_client_order_ids": [child_cid]},
    }
    row: TradeCommandInsertRow = {
        **command_row(child_cid, TradeCommandStatusEnum.CREATED),
        "plan_public_id": plan_id,
        "strategy_id": "bracket",
        "instrument": HALT_MARKET,
        "side": "sell",
        "wallet_public_id": HALT_WALLET,
        "shard_key": plan["shard_key"],
        "exchange": "kraken",
        "mode": "live",
        "order_type": "market",
        "quantity": 1.0,
        "reduce_only": True,
        "exchange_order_id": None,
        "origin": "live",
        "created_at": now,
        "timestamp": now,
    }
    _, command_id = await plan_halt_repo.insert_trade_command(row)
    await plan_halt_repo.update_trade_command_status(
        command_id,
        TradeCommandStatusEnum.FAILED,
        now,
        "test-s1",
        2,
        terminal_at=now,
        last_error=last_error,
    )
    found = await protective_plan_recovery.load_protective_retry_source(
        plan_halt_repo, active_plan, child_cid
    )
    if expected_found:
        assert found is not None
        assert found["client_order_id"] == child_cid
        assert found["last_error"] == LIVE_CAPS_ROW_REQUIRED
    else:
        assert found is None


async def test_live_stop_stays_armed_and_retries_after_transient_db_error(
    plan_halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep a live stop armed when a transient DB error interrupts command insert.

    Given: An armed live bracket plan whose first command insert raises OperationalError.
    When: _dispatch_commands runs during the error and again after the database recovers.
    Then: The plan stays ARMED instead of failing, and the retry emits one close and
        activates the plan.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    await service._recover_plans()
    now = datetime.now(UTC)
    command: JsonObject = {
        "command_type": "create",
        "instrument": HALT_MARKET,
        "side": "sell",
        "order_type": "market",
        "quantity": 1.0,
        "reduce_only": True,
        "leverage": 2,
    }
    real_insert = plan_service.insert_wallet_admitted_command
    attempts = 0

    async def fail_once(
        repository: SQLAlchemyRepository,
        row: TradeCommandInsertRow,
    ) -> None:
        """Raise a transient DB error on the first insert attempt only."""
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise OperationalError("INSERT", {}, OSError("connection lost"))
        await real_insert(repository, row)

    monkeypatch.setattr(plan_service, "insert_wallet_admitted_command", fail_once)
    await service._dispatch_commands(plan_id, [command])
    plan_after_error = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert plan_after_error is not None
    assert plan_after_error["status"] == ExecutionPlanStatusEnum.ARMED
    assert plan_id in service.plans

    retry_state = service._halt_retry_state.get(plan_id)
    assert retry_state is not None
    retry_state.next_attempt_at = now - timedelta(seconds=1)
    await service._dispatch_commands(plan_id, [command])
    plan_after_retry = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert plan_after_retry is not None
    assert plan_after_retry["status"] == ExecutionPlanStatusEnum.ACTIVE
    assert len(await _plan_commands(plan_halt_repo, plan_id)) == 1


async def test_live_stop_adopts_committed_child_after_post_commit_db_error(
    plan_halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Adopt a committed protective close when the insert reply is lost.

    Given: An armed live bracket plan whose command insert commits and then raises
        OperationalError.
    When: _dispatch_commands handles the exception.
    Then: The plan activates with the committed child instead of entering FAILED.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    await service._recover_plans()
    command: JsonObject = {
        "command_type": "create",
        "instrument": HALT_MARKET,
        "side": "sell",
        "order_type": "market",
        "quantity": 1.0,
        "reduce_only": True,
        "leverage": 2,
    }
    real_insert = plan_service.insert_wallet_admitted_command

    async def commit_then_lose_reply(
        repository: SQLAlchemyRepository,
        row: TradeCommandInsertRow,
    ) -> None:
        """Persist the deterministic child row before losing the DB reply."""
        await real_insert(repository, row)
        raise OperationalError("COMMIT", {}, OSError("lost reply"))

    monkeypatch.setattr(plan_service, "insert_wallet_admitted_command", commit_then_lose_reply)
    await service._dispatch_commands(plan_id, [command])
    plan_after = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert plan_after is not None
    assert plan_after["status"] == ExecutionPlanStatusEnum.ACTIVE
    commands = await _plan_commands(plan_halt_repo, plan_id)
    assert len(commands) == 1
    assert commands[0].client_order_id in service._client_order_id_index


async def test_live_stop_still_fails_on_non_transient_dispatch_error(
    plan_halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Preserve fail-closed termination for non-transient programming errors.

    Given: An armed live bracket plan whose command insert raises ValueError.
    When: _dispatch_commands runs.
    Then: The plan transitions to FAILED rather than spinning indefinitely.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    await service._recover_plans()
    command: JsonObject = {
        "command_type": "create",
        "instrument": HALT_MARKET,
        "side": "sell",
        "order_type": "market",
        "quantity": 1.0,
        "reduce_only": True,
        "leverage": 2,
    }
    monkeypatch.setattr(
        plan_service,
        "insert_wallet_admitted_command",
        AsyncMock(side_effect=ValueError("invalid close")),
    )
    await service._dispatch_commands(plan_id, [command])
    plan_after = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert plan_after is not None
    assert plan_after["status"] == ExecutionPlanStatusEnum.FAILED


@pytest.mark.parametrize("via_clock", [False, True], ids=["next-dispatch", "clock-tick"])
async def test_live_stop_probes_uncertain_child_after_failed_adoption(
    plan_halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    via_clock: bool,
) -> None:
    """Adopt a committed close on retry or clock tick when the first probe failed.

    Given: An armed live bracket whose insert commits and loses its reply, and whose
        immediate adoption probe also fails with OperationalError during the outage.
    When: Either the next dispatch runs or the clock ticks after backoff expires.
    Then: The child is adopted without re-inserting, the plan becomes ACTIVE with one
        command, and no ended-stop alert is emitted.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    await service._recover_plans()
    send = AsyncMock()
    service._publisher = MagicMock(send_multipart=send)
    command: JsonObject = {
        "command_type": "create",
        "instrument": HALT_MARKET,
        "side": "sell",
        "order_type": "market",
        "quantity": 1.0,
        "reduce_only": True,
        "leverage": 2,
    }
    real_insert = plan_service.insert_wallet_admitted_command
    real_complete = service._complete_protective_dispatches
    insert_calls = 0
    probe_calls = 0

    async def commit_then_lose_reply(
        repository: SQLAlchemyRepository,
        row: TradeCommandInsertRow,
    ) -> None:
        """Persist the child row once before raising OperationalError."""
        nonlocal insert_calls
        insert_calls += 1
        await real_insert(repository, row)
        raise OperationalError("COMMIT", {}, OSError("lost reply"))

    async def fail_first_probe(plan_ids: list[str]) -> None:
        """Simulate the database staying unreachable during the immediate probe."""
        nonlocal probe_calls
        probe_calls += 1
        if probe_calls == 1:
            raise OperationalError("SELECT", {}, OSError("still down"))
        await real_complete(plan_ids)

    monkeypatch.setattr(plan_service, "insert_wallet_admitted_command", commit_then_lose_reply)
    monkeypatch.setattr(service, "_complete_protective_dispatches", fail_first_probe)

    await service._dispatch_commands(plan_id, [command])
    plan_during_outage = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert plan_during_outage is not None
    assert plan_during_outage["status"] == ExecutionPlanStatusEnum.ARMED
    retry_state = service._halt_retry_state.get(plan_id)
    assert retry_state is not None and retry_state.child_may_exist is True

    retry_state.next_attempt_at = datetime.now(UTC) - timedelta(seconds=1)
    if via_clock:
        await service._dispatch_clock_commands(datetime.now(UTC))
    else:
        await service._dispatch_commands(plan_id, [command])

    plan_after = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert plan_after is not None
    assert plan_after["status"] == ExecutionPlanStatusEnum.ACTIVE
    assert insert_calls == 1
    assert probe_calls == 2
    commands = await _plan_commands(plan_halt_repo, plan_id)
    assert len(commands) == 1
    assert commands[0].client_order_id in service._client_order_id_index
    assert plan_id not in service._halt_retry_state
    ended = [
        call.kwargs
        for call in send.await_args_list
        if call.kwargs["topic"] == STRATEGY_CLOSE_REFUSED_TOPIC
    ]
    assert ended == []


async def test_probe_and_resolve_pending_protective_child_branches(
    plan_halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cover non-SQLAlchemy probe and uncertain-child unavailable/missing retry paths.

    Given: A live protective plan with ``child_may_exist=True`` in ``_halt_retry_state``.
    When: ``_probe_committed_protective_child`` runs with a non-SQLAlchemy repository, and
        ``_resolve_pending_protective_child`` sees ``unavailable`` then ``missing``.
    Then: The non-SQLAlchemy probe returns ``missing``, ``unavailable`` keeps
        ``child_may_exist=True`` and holds dispatch, and ``missing`` clears the flag
        and lets dispatch proceed.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    now = datetime.now(UTC)

    service.repository = cast(SQLAlchemyRepository, MagicMock())
    assert await service._probe_committed_protective_child(plan_id) == "missing"
    service.repository = plan_halt_repo

    service._halt_retry_state[plan_id] = plan_service._HaltRetryState(
        first_blocked_at=now - timedelta(seconds=5),
        next_attempt_at=now - timedelta(seconds=1),
        attempts=1,
        last_code="OperationalError",
        child_may_exist=True,
    )
    monkeypatch.setattr(
        service,
        "_probe_committed_protective_child",
        AsyncMock(return_value="unavailable"),
    )
    assert await service._resolve_pending_protective_child(plan_id, now) is True
    assert service._halt_retry_state[plan_id].child_may_exist is True

    monkeypatch.setattr(
        service,
        "_probe_committed_protective_child",
        AsyncMock(return_value="missing"),
    )
    assert await service._resolve_pending_protective_child(plan_id, now) is False
    assert service._halt_retry_state[plan_id].child_may_exist is False


class _SqlstateError(Exception):
    """Minimal asyncpg-style driver error carrying only a SQLSTATE."""

    def __init__(self, sqlstate: str) -> None:
        super().__init__(f"sqlstate={sqlstate}")
        self.sqlstate = sqlstate


@pytest.mark.parametrize(
    "error",
    [
        ConnectionRefusedError("refused"),
        ConnectionResetError("reset"),
        PoolTimeoutError("QueuePool limit reached"),
        _SqlstateError("57P03"),
    ],
    ids=["conn-refused", "conn-reset", "pool-timeout", "starting-sqlstate"],
)
async def test_live_stop_stays_armed_on_unwrapped_outage_errors(
    plan_halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
) -> None:
    """Keep a live stop armed on raw connection, pool, and startup SQLSTATE errors.

    Given: An armed live bracket whose insert raises an unwrapped outage error.
    When: The stop dispatches its close command.
    Then: The plan stays ARMED for retry and emits no stop-ended alert.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    await service._recover_plans()
    send = AsyncMock()
    service._publisher = MagicMock(send_multipart=send)
    command: JsonObject = {
        "command_type": "create",
        "instrument": HALT_MARKET,
        "side": "sell",
        "order_type": "market",
        "quantity": 1.0,
        "reduce_only": True,
        "leverage": 2,
    }
    monkeypatch.setattr(
        plan_service,
        "insert_wallet_admitted_command",
        AsyncMock(side_effect=error),
    )
    await service._dispatch_commands(plan_id, [command])
    plan_after = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert plan_after is not None
    assert plan_after["status"] == ExecutionPlanStatusEnum.ARMED
    assert plan_id in service._halt_retry_state
    assert [
        call.kwargs
        for call in send.await_args_list
        if call.kwargs["topic"] == STRATEGY_CLOSE_REFUSED_TOPIC
    ] == []


async def test_live_stop_adopts_committed_child_on_unique_key_collision(
    plan_halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Adopt a committed close when any exception, including IntegrityError, fires.

    Given: An armed live bracket whose close row was already committed under ``<plan>:0``
        before a retry raises ``IntegrityError`` on the unique key.
    When: The stop dispatches again.
    Then: The child is adopted and the plan becomes ACTIVE with no stop-ended alert.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    await service._recover_plans()
    send = AsyncMock()
    service._publisher = MagicMock(send_multipart=send)
    command: JsonObject = {
        "command_type": "create",
        "instrument": HALT_MARKET,
        "side": "sell",
        "order_type": "market",
        "quantity": 1.0,
        "reduce_only": True,
        "leverage": 2,
    }
    real_insert = plan_service.insert_wallet_admitted_command

    async def commit_then_unique_error(
        repository: SQLAlchemyRepository,
        row: TradeCommandInsertRow,
    ) -> None:
        """Persist the row once, then raise IntegrityError like a lost-commit retry."""
        await real_insert(repository, row)
        raise IntegrityError("INSERT", {}, Exception(f"duplicate key {plan_id}:0"))

    monkeypatch.setattr(plan_service, "insert_wallet_admitted_command", commit_then_unique_error)
    await service._dispatch_commands(plan_id, [command])
    plan_after = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert plan_after is not None
    assert plan_after["status"] == ExecutionPlanStatusEnum.ACTIVE
    assert len(await _plan_commands(plan_halt_repo, plan_id)) == 1
    assert [
        call.kwargs
        for call in send.await_args_list
        if call.kwargs["topic"] == STRATEGY_CLOSE_REFUSED_TOPIC
    ] == []


async def test_price_recovery_preserves_uncertain_child_flag(
    plan_halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep child_may_exist across price recovery so the clock still probes the child.

    Given: An armed live bracket with ``child_may_exist=True`` in ``_halt_retry_state``.
    When: A tick arrives where the price has recovered and the evaluator emits no commands.
    Then: ``_halt_retry_state`` and ``child_may_exist=True`` remain intact.
    """
    plan_id = await _insert_protective_plan(plan_halt_repo, plan_type="bracket")
    service = _build_service(plan_halt_repo)
    await service._recover_plans()
    now = datetime.now(UTC)
    service._halt_retry_state[plan_id] = plan_service._HaltRetryState(
        first_blocked_at=now - timedelta(seconds=5),
        next_attempt_at=now + timedelta(seconds=10),
        attempts=1,
        last_code="OperationalError",
        child_may_exist=True,
    )
    monkeypatch.setattr(service, "_run_tick_evaluator", AsyncMock(return_value=[]))
    await service._handle_tick(f"market.kraken.{HALT_MARKET}.ticks", _tick(105.0, now))
    state = service._halt_retry_state.get(plan_id)
    assert state is not None and state.child_may_exist is True


async def test_paper_protective_plan_dispatch_error_fails_without_child_probe(
    plan_halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail non-live protective dispatch errors without probing for a committed child.

    Given: An armed paper protective plan and a transient database OperationalError.
    When: ``_handle_protective_dispatch_error`` evaluates the exception.
    Then: It returns False immediately without probing committed children or arming retry state.
    """
    now = datetime.now(UTC)
    row: ExecutionPlanInsertRow = {
        "plan_type": "bracket",
        "created_by_user_id": _OWNER_USER_ID,
        "created_via": "api",
        "instrument_public_id": HALT_INSTRUMENT,
        "exchange": "paper",
        "mode": "paper",
        "shard_key": compute_shard_key(
            instrument=HALT_MARKET,
            exchange="paper",
            mode="paper",
            wallet_public_id=HALT_WALLET,
            strategy_tag=None,
        ),
        "wallet_public_id": HALT_WALLET,
        "total_quantity": 1.0,
        "side": "sell",
        "params": {"native_instrument": HALT_MARKET, "sl_price": 105.0},
        "status": ExecutionPlanStatusEnum.ARMED,
        "created_at": now,
        "session_id": "plan-paper-s1",
        "sequence_id": 1,
        "timestamp": now,
    }
    _, plan_id = await plan_halt_repo.insert_execution_plan(row)
    paper_plan = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert paper_plan is not None
    service = _build_service(plan_halt_repo)
    probe = AsyncMock(return_value="missing")
    monkeypatch.setattr(service, "_probe_committed_protective_child", probe)
    kept = await service._handle_protective_dispatch_error(
        paper_plan,
        OperationalError("INSERT", {}, Exception("transient")),
        now,
    )
    assert kept is False
    probe.assert_not_awaited()
    assert plan_id not in service._halt_retry_state


@pytest.mark.asyncio
async def test_alert_blocked_exit_attaches_stop_waiting_dedup_key(
    plan_halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Include stop_waiting_dedup_key in exit_unsettled heartbeats only for stop-notice codes.

    Given: A registered live bracket plan blocked for 90s first by max_open_orders
        and second by a non-stop-notice code (live_halt_latched).
    When: ``_alert_blocked_exit`` publishes each heartbeat.
    Then: The stop-notice heartbeat carries the exact shared ``waiting_stop_dedup_key``;
        the non-stop-notice heartbeat omits it.
    """
    now = datetime.now(UTC)
    row: ExecutionPlanInsertRow = {
        "plan_type": "bracket",
        "created_by_user_id": _OWNER_USER_ID,
        "created_via": "api",
        "instrument_public_id": HALT_INSTRUMENT,
        "exchange": "kraken",
        "mode": "live",
        "shard_key": compute_shard_key(
            instrument=HALT_MARKET,
            exchange="kraken",
            mode="live",
            wallet_public_id=HALT_WALLET,
            strategy_tag=None,
        ),
        "wallet_public_id": HALT_WALLET,
        "total_quantity": 1.0,
        "side": "sell",
        "params": {"native_instrument": HALT_MARKET, "sl_price": 105.0},
        "status": ExecutionPlanStatusEnum.ARMED,
        "created_at": now,
        "session_id": "plan-dedup-s1",
        "sequence_id": 1,
        "timestamp": now,
    }
    _, plan_id = await plan_halt_repo.insert_execution_plan(row)
    live_plan = await plan_halt_repo.get_execution_plan(plan_id, as_of=None)
    assert live_plan is not None
    service = _build_service(plan_halt_repo)
    service.plans[plan_id] = live_plan
    captured: list[JsonObject] = []

    async def _capture(_status: object, meta: JsonObject, _at: datetime) -> None:
        captured.append(meta)

    monkeypatch.setattr(service, "_publish_halt_heartbeat", _capture)
    state = plan_service._HaltRetryState(
        first_blocked_at=now - timedelta(seconds=90),
        next_attempt_at=now,
        last_code="max_open_orders",
        attempts=3,
    )
    await service._maybe_alert_halt_blocked(plan_id, state, now)
    assert captured[-1][STOP_WAITING_DEDUP_KEY_META_KEY] == waiting_stop_dedup_key(
        wallet_public_id=HALT_WALLET,
        exchange="kraken",
        instrument=HALT_MARKET,
        plan_public_id=plan_id,
        reason="max_open_orders",
    )

    state.alerted_at = None
    state.last_code = LIVE_HALT_LATCHED
    await service._maybe_alert_halt_blocked(plan_id, state, now)
    assert STOP_WAITING_DEDUP_KEY_META_KEY not in captured[-1]
