"""Exercise live Kraken wallet admission on real isolated database connections.

Every case goes through the real command writer, gate, store and Kraken adapter.
Only the venue's HTTP answers and the clock are replaced.
"""

import asyncio
import contextlib
import copy
import json
from collections.abc import AsyncIterator
from collections.abc import Iterator
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import tzinfo
from decimal import Decimal
from functools import partial
from importlib import import_module
from itertools import count
from pathlib import Path
from types import SimpleNamespace
from typing import ClassVar
from typing import Self
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import call
from uuid import uuid7

import ccxt
import pytest
from loguru import logger
from sqlalchemy import create_engine
from sqlalchemy import event
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update
from sqlalchemy.engine.interfaces import DBAPIConnection
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import Session
from sqlalchemy.pool import AsyncAdaptedQueuePool
from sqlalchemy.pool import ConnectionPoolEntry
from sqlalchemy.schema import CreateSchema
from sqlalchemy.schema import DropSchema

from snapper.application.engine.service import TradingEngineService
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_SAFETY_TOPIC
from snapper.application.notify.live_wallet_paging import LiveWalletSafetyPage
from snapper.application.notify.sidecar import NotifySidecar
from snapper.application.trade import live_cap_exemption
from snapper.application.trade import live_halt_admission
from snapper.application.trade import live_notional
from snapper.application.trade import live_wallet_admission
from snapper.application.trade import live_wallet_reconciliation
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.command_request import order_request_from_command
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import require_fenced_live_halt_admission
from snapper.application.trade.live_halt_sweep import sweep_live_halt
from snapper.application.trade.live_halt_venue import LiveHaltVenueGuard
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import LiveWalletSubmitAlreadyStartedError
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.live_wallet_admission import wallet_command_admission
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.live_wallet_reconciliation import WalletReleaseRefusedError
from snapper.application.trade.live_wallet_reconciliation import WalletSafetyIssue
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.application.trade.trade_service import FillProjection
from snapper.application.trade.trade_service import TradeService
from snapper.config.credentials import CredentialVersion
from snapper.core.command_material import TradeCommandMaterialUnavailableError
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_CAP_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_WALLET_EXIT_CONTESTED
from snapper.core.live_order_risk import LIVE_CAP_REDUCTION_EXEMPTION
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_order_risk import LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT
from snapper.core.live_wallet_risk import LIVE_SPOT_FINANCING_CONFLICT
from snapper.core.live_wallet_risk import LIVE_WALLET_DEFAULTS
from snapper.core.live_wallet_risk import LIVE_WALLET_EXIT_NOT_COVERED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import LIVE_WALLET_MAX_EXPOSURE_EUR
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletOrderReport
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletSpotTotals
from snapper.core.live_wallet_risk import WalletWorkingOrders
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.core.partitioning import ShardOwnership
from snapper.core.strategy_order_cap import LiveStrategyOrderPolicy
from snapper.data import live_wallet_inventory
from snapper.data import live_wallet_store
from snapper.data.live_halt_store import contradicted_orders
from snapper.data.live_halt_store import ended_executions
from snapper.data.live_wallet_fills import stalled_wallet_fills
from snapper.data.live_wallet_inventory import OPERATOR_RELEASE_FACT
from snapper.data.live_wallet_inventory import operator_releases
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AlertEvent
from snapper.data.models import Base
from snapper.data.models import Candle
from snapper.data.models import Control
from snapper.data.models import Instrument
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Position
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import User
from snapper.data.models import VenueEvent
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.order_resolution_admission import REFUSAL_CODE
from snapper.data.order_resolution_dispatch import DispatchGuardUnavailableError
from snapper.data.order_resolution_dispatch import DispatchRejectedError
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertDeliveryInsertRow
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.errors import KrakenOrderCredentialsError
from snapper.infrastructure.exchanges.errors import KrakenOrderValidationError
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken import _wallet_order_leverage
from snapper.messaging.executors import base as executor_base
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.executors.kraken import KrakenOrderExecutor
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import OrderCancelData
from tests.data.test_apns_admission_pg_witness import _SKIP_REASON
from tests.data.test_apns_admission_pg_witness import _WITNESS_URL
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.kraken_account import ACCOUNT_B
from tests.helpers.kraken_account import KrakenAccount
from tests.helpers.kraken_account import margin_position
from tests.helpers.kraken_account import raw_order
from tests.helpers.live_admission import admitting_caps_enforcer
from tests.helpers.live_admission import live_halt_row
from tests.helpers.live_halt import OWNER_ACTOR
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_event
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_cap_reduction_exemption
from tests.helpers.live_loss import seed_loss_anchor
from tests.helpers.order_resolution import checkpoint_row
from tests.strategies import test_heartbeat_consult_live as heartbeat

_PAIR = "BTC-EUR"


class _Clock(datetime):
    """A clock the settlement tests move forward. Market marks keep the real one."""

    offset: ClassVar[timedelta] = timedelta(0)

    @classmethod
    def now(cls, tz: tzinfo | None = None) -> Self:
        """Return the real time plus the simulated offset."""
        return cls.fromisoformat((datetime.now(tz) + cls.offset).isoformat())


@dataclass(frozen=True)
class WalletCase:
    """One live wallet, its Kraken account and two independent repositories."""

    primary: SQLAlchemyRepository
    rival: SQLAlchemyRepository
    credential: CredentialVersion
    venue: KrakenAccount
    client: KrakenExchangeClient
    instrument_id: str

    def gate(self, repository: SQLAlchemyRepository | None = None) -> KrakenWalletAdmission:
        """Bind a fresh gate to the selected repository and the same adapter."""
        return KrakenWalletAdmission(repository or self.primary, self.client, self.credential)

    async def command(
        self,
        request: ExchangeOrderRequest,
        repository: SQLAlchemyRepository | None = None,
        *,
        exchange: str = "kraken",
    ) -> str:
        """Insert a live command and its co-committed reservation through the normal writer."""
        _, command_id = await insert_wallet_admitted_command(
            repository or self.primary, self.command_row(request, exchange=exchange)
        )
        return command_id

    def command_row(
        self, request: ExchangeOrderRequest, *, exchange: str = "kraken"
    ) -> TradeCommandInsertRow:
        """Build an attributed live command for the requested venue and terms."""
        now = datetime.now(UTC)
        return {
            "command_type": "create",
            "shard_key": "wallet-test",
            "exchange": exchange,
            "instrument": request.symbol,
            "mode": "live",
            "strategy_id": "manual",
            "client_order_id": request.client_order_id,
            "venue_client_id": request.client_order_id,
            "side": request.side.value,
            "order_type": request.type.value,
            "quantity": request.amount,
            "price": request.price,
            "leverage": request.leverage,
            "reduce_only": request.reduce_only,
            "status": "created",
            "created_at": now,
            "session_id": str(uuid7()),
            "sequence_id": 1,
            "timestamp": now,
            "wallet_public_id": self.credential.wallet_public_id,
            "user_public_id": str(uuid7()),
        }

    def request(
        self, amount: float, side: OrderSideEnum = OrderSideEnum.BUY
    ) -> ExchangeOrderRequest:
        """Prepare an executable limit order with a unique venue client identifier."""
        return ExchangeOrderRequest(
            _PAIR,
            side,
            ExchangeOrderTypeEnum.LIMIT,
            amount,
            str(uuid7()),
            price=100.0,
            wallet_public_id=self.credential.wallet_public_id,
        )

    async def other_buy(self, amount: float, base: str = "ETH") -> ExchangeOrderRequest:
        """Use another instrument at the same mark to isolate wallet-wide capacity."""
        await _add_pair(self, base, "EUR", 100.0)
        return replace(self.request(amount), symbol=f"{base}-EUR")

    async def place(self, request: ExchangeOrderRequest) -> str:
        """Admit, send and rest an order, and return its venue ID."""
        await self.command(request)
        await self.gate().submit(request)
        return self.venue.accept(self.venue.sent())

    async def observation(self, held: str, *, long: str = "0", short: str = "0") -> None:
        """Set the account's positions and take a snapshot."""
        self.venue.balances = {"XXBT": held, "ZEUR": "500"}
        self.venue.positions = {
            side: margin_position(side, quantity)
            for side, quantity in (("buy", long), ("sell", short))
            if Decimal(quantity)
        }
        await self.gate().refresh()

    async def refresh_after(self, seconds: int) -> None:
        """Move the clock and run one reconciliation pass."""
        _Clock.offset += timedelta(seconds=seconds)
        await self.gate().refresh()

    async def facts(self, client_id: str) -> set[str]:
        """Read the settlement steps of one reservation, without the venue order ID."""
        async with self.primary.session() as session:
            rows = await session.scalars(
                select(LiveWalletReservationFact.fact).where(
                    LiveWalletReservationFact.client_id == client_id,
                    LiveWalletReservationFact.fact != "accepted",
                )
            )
            return set(rows)

    async def venue_id(self, client_id: str) -> str | None:
        """Read the stored venue order ID of one reservation."""
        async with self.primary.session() as session:
            detail = await session.scalar(
                select(LiveWalletReservationFact.detail).where(
                    LiveWalletReservationFact.client_id == client_id,
                    LiveWalletReservationFact.fact == "accepted",
                )
            )
            return None if detail is None else str(detail["exchange_id"])

    async def set_value(self, key: str, value: str) -> None:
        """Set one policy value."""
        async with self.primary.session() as session:
            await session.execute(update(Setting).where(Setting.key == key).values(value=value))
            await session.commit()

    async def require_room(self, amount: float) -> None:
        """Prove wallet-wide capacity on a pair with no earlier unresolved order."""
        request = await self.other_buy(amount, "SOL")
        with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
            await self.command(replace(request, amount=amount + 0.001))
        assert await self.command(request)


@pytest.fixture(autouse=True)
def wallet_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give the wallet modules one movable clock, reset for every test."""
    monkeypatch.setattr(_Clock, "offset", timedelta(0))
    for module in (
        live_wallet_admission,
        live_wallet_reconciliation,
        live_wallet_inventory,
        live_wallet_store,
    ):
        monkeypatch.setattr(module, "datetime", _Clock)


def _untimed_admission_timeout(_seconds: float) -> asyncio.Timeout:
    """Keep wallet-policy assertions independent of CI SQLite scheduling delays."""
    return asyncio.timeout(None)


@pytest.fixture
async def wallet_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[WalletCase]:
    """Seed one live wallet and its pricing catalog in an isolated file-backed SQLite DB."""
    for module in (live_wallet_admission, live_notional):
        monkeypatch.setattr(module, "asyncio", SimpleNamespace(timeout=_untimed_admission_timeout))
    url = f"sqlite+aiosqlite:///{(tmp_path / 'wallet.db').as_posix()}"
    primary, rival = SQLAlchemyRepository(url), SQLAlchemyRepository(url)
    try:
        await primary.create_all()
        case = await _seed_wallet_case(primary, rival, monkeypatch)
        case.venue.executions = partial(
            _store_execution,
            f"sqlite:///{(tmp_path / 'wallet.db').as_posix()}",
            case.credential.wallet_public_id,
        )
        yield case
    finally:
        await primary.engine.dispose()
        await rival.engine.dispose()


def _store_execution(url: str, wallet_id: str, row: JsonObject, filled: str) -> None:
    """Store the identified fill event the executor records for a finished order."""
    descr = row["descr"]
    assert isinstance(descr, dict)
    now = datetime.now(UTC)
    engine = create_engine(url)
    try:
        with Session(engine) as session:
            session.add(
                VenueEvent(
                    exec_id=f"exec-{uuid7()}",
                    event_type="fill_observed",
                    shard_key=f"kraken.{descr['pair']}.live",
                    exchange="kraken",
                    instrument=str(descr["pair"]),
                    mode="live",
                    side=str(descr["type"]),
                    client_order_id=str(row["cl_ord_id"]),
                    fill_size=float(filled),
                    wallet_public_id=wallet_id,
                    received_at=now,
                    timestamp=now,
                    session_id=str(uuid7()),
                    sequence_id=1,
                )
            )
            session.commit()
    finally:
        engine.dispose()


async def _add_wallet(
    repository: SQLAlchemyRepository, label: str, *, age: timedelta = timedelta(0)
) -> CredentialVersion:
    """Persist one live wallet with a Kraken credential."""
    now = datetime.now(UTC) - age
    clock = {"session_id": str(uuid7()), "sequence_id": 1, "timestamp": now}
    wallet_id, credential_id = str(uuid7()), str(uuid7())
    async with repository.session() as session:
        session.add_all(
            (
                Wallet(public_id=wallet_id, label=label, is_paper=False, **clock),
                WalletCredential(
                    public_id=credential_id,
                    wallet_public_id=wallet_id,
                    exchange="kraken",
                    credential_type="api_key_secret",
                    encrypted_payload="fixture",
                    **clock,
                ),
            )
        )
        await session.commit()
    return CredentialVersion(credential_id, wallet_id, "kraken", "api_key_secret", now)


async def _seed_wallet_case(
    primary: SQLAlchemyRepository, rival: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> WalletCase:
    """Write a wallet, its policy and a 100 EUR mark."""
    now = datetime.now(UTC)
    clock = {"session_id": str(uuid7()), "sequence_id": 1, "timestamp": now}
    instrument_id, symbol_id = str(uuid7()), str(uuid7())
    async with primary.session() as session:
        session.add_all(
            (
                Symbol(
                    public_id=symbol_id,
                    native_symbol=_PAIR,
                    base="BTC",
                    quote="EUR",
                    created_at=now,
                    **clock,
                ),
                Instrument(
                    public_id=instrument_id, symbol_public_id=symbol_id, exchange="kraken", **clock
                ),
                Candle(
                    instrument_public_id=instrument_id,
                    open_at=now - timedelta(minutes=1),
                    timeframe="1m",
                    open=100.0,
                    high=100.0,
                    low=100.0,
                    close=100.0,
                    volume=1.0,
                    **clock,
                ),
            )
        )
        session.add_all(
            Setting(key=key, value=value, category="risk", **clock)
            for key, value in {
                **LIVE_NOTIONAL_DEFAULTS,
                **LIVE_WALLET_DEFAULTS,
                "live_trading_mode": "enabled",
            }.items()
        )
        await session.commit()
    credential = await _add_wallet(primary, "live test", age=timedelta(minutes=1))
    await seed_loss_anchor(primary, credential.wallet_public_id)
    venue = KrakenAccount()
    return WalletCase(primary, rival, credential, venue, venue.client(monkeypatch), instrument_id)


def _mark(monkeypatch: pytest.MonkeyPatch, case: WalletCase, close: float, age: int = 1) -> None:
    """Replace the BTC-EUR mark."""
    price = {"close": close, "open_at": datetime.now(UTC) - timedelta(minutes=age)}
    monkeypatch.setattr(
        case.primary, "get_active_latest_1m_candle_price", AsyncMock(return_value=price)
    )


def _wallet_executor(wallet_case: WalletCase) -> KrakenOrderExecutor:
    """Select the fixture venue's exact persisted credential in the real executor."""
    executor = KrakenOrderExecutor(wallet_case.credential.wallet_public_id)
    executor.repository = wallet_case.primary
    executor._credential_version = wallet_case.credential
    executor.exchange_client = wallet_case.client
    executor.running = True
    return executor


@pytest.mark.parametrize("changed", [None, "client", "credential"])
async def test_reservation_wake_keeps_the_same_executor_account(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, changed: str | None
) -> None:
    """Keep a wallet's observer signal bound to the provisioned client and key.

    Given: The executor created an admission gate for its selected account.
    When: That gate reports a closure, with or without a subsequent credential or client change.
    Then: Only a still-current gate wakes the observer.
    """
    executor = _wallet_executor(wallet_case)
    gate = executor._kraken_wallet_admission(wallet_case.client)
    assert gate is not None
    notify = gate.on_last_filled_reservation_closed
    assert notify is not None
    wake = MagicMock()
    monkeypatch.setattr(type(executor._spot_account_reread), "last_reservation_committed", wake)
    if changed == "client":
        executor.exchange_client = None
    if changed == "credential":
        executor._credential_version = replace(wallet_case.credential, timestamp=datetime.now(UTC))
    notify()
    assert wake.call_count == (1 if changed is None else 0)


def _margin(request: ExchangeOrderRequest, leverage: int | None) -> ExchangeOrderRequest:
    """Turn an order into a reduce-only margin order when a leverage is given."""
    return replace(request, leverage=leverage, reduce_only=leverage is not None)


@pytest.mark.parametrize("amount,permitted", [(0.2, True), (0.20001, False)])
async def test_wallet_cap_boundary(wallet_case: WalletCase, amount: float, permitted: bool) -> None:
    """Enforce the last tick of wallet exposure.

    Given: Existing inventory worth 80 EUR and a 100 EUR wallet cap.
    When: A buy would bring exposure exactly to or just above the cap.
    Then: The exact boundary commits and the excess refuses without a command.
    """
    await wallet_case.observation("0.8")
    request = wallet_case.request(amount)
    if permitted:
        assert await wallet_case.command(request)
        return
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(request)
    async with wallet_case.primary.session() as session:
        assert await session.scalar(select(TradeCommand)) is None


async def test_two_principals_share_one_database_fence(wallet_case: WalletCase) -> None:
    """Serialize real admission across independent database sessions.

    Given: Two actors can submit different commands against the same wallet.
    When: Two independent connections compete for its last 20 EUR.
    Then: Exactly one command and its reservation commit.
    """
    await wallet_case.observation("0.8")
    first_row = wallet_case.command_row(wallet_case.request(0.2))
    admission = wallet_command_admission(wallet_case.primary, first_row)
    assert admission is not None
    winner_staged = asyncio.Event()
    rival_started = asyncio.Event()

    async def hold_winner(session: AsyncSession) -> None:
        """Keep the reservation transaction open until the independent writer attempts admission."""
        assert admission is not None
        await admission(session)
        winner_staged.set()
        await rival_started.wait()
        await asyncio.sleep(0.1)

    async def admit_rival() -> str:
        """Race a distinct principal while the first reservation is still uncommitted."""
        await winner_staged.wait()
        rival_started.set()
        return await wallet_case.command(wallet_case.request(0.2), wallet_case.rival)

    outcomes = await asyncio.gather(
        wallet_case.primary.insert_trade_command(first_row, wallet_admission=hold_winner),
        admit_rival(),
        return_exceptions=True,
    )
    assert isinstance(outcomes[0], tuple)
    errors = [outcome for outcome in outcomes if isinstance(outcome, CapsViolationError)]
    assert [exc.cap_type for exc in errors] == [LIVE_WALLET_EXPOSURE_CAP_EXCEEDED]


@contextlib.asynccontextmanager
async def _postgresql_case(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[WalletCase]:
    """Seed the wallet in a unique schema of the opt-in scratch database.

    The schema gets every table. A list of the tables that admission reads goes
    stale unnoticed, because the hosted checks skip these cases.
    """
    assert _WITNESS_URL is not None
    url = _WITNESS_URL.render_as_string(hide_password=False)
    control, primary, rival = (SQLAlchemyRepository(url) for _ in range(3))
    schema = f"wallet_{uuid7().hex}"
    try:
        async with control.engine.begin() as connection:
            await connection.execute(CreateSchema(schema))
        _use_witness_schema(primary, schema)
        _use_witness_schema(rival, schema)
        async with primary.engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        await add_rows(primary, live_halt_row(latched=False))
        yield await _seed_wallet_case(primary, rival, monkeypatch)
    finally:
        await primary.engine.dispose()
        await rival.engine.dispose()
        try:
            async with control.engine.begin() as connection:
                await connection.execute(DropSchema(schema, cascade=True, if_exists=True))
        finally:
            await control.engine.dispose()


def _use_witness_schema(repository: SQLAlchemyRepository, schema: str) -> None:
    """Confine both opt-in PostgreSQL engines to a unique scratch schema."""

    @event.listens_for(repository.engine.sync_engine, "connect")
    def select_schema(connection: DBAPIConnection, _record: ConnectionPoolEntry) -> None:
        """Set search_path before the repository begins its admission transaction."""
        cursor = connection.cursor()
        try:
            cursor.execute(f'SET search_path TO "{schema}"')
        finally:
            cursor.close()
        connection.commit()


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_two_principals_share_the_postgresql_wallet_fence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise the same concurrent admission through real PostgreSQL advisory locks.

    Given: Two independent engines on an opt-in scratch database with an isolated schema.
    When: Two principals compete for the last 20 EUR in a single wallet.
    Then: The wallet fence serializes them and exactly one commits.
    """
    async with _postgresql_case(monkeypatch) as case:
        await test_two_principals_share_one_database_fence(case)


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_postgresql_wallets_race_for_one_kraken_account(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Let the account lock pick one of two wallets that arm at the same moment.

    Given: Two live wallets with keys of the same Kraken account and no history.
    When: Both take their first snapshot concurrently on separate connections.
    Then: Exactly one of them records the account.
    """
    async with _postgresql_case(monkeypatch) as case:
        twin = await _add_wallet(case.primary, "twin")
        other = KrakenWalletAdmission(case.rival, case.venue.client(monkeypatch), twin)
        await asyncio.gather(case.gate().refresh(), other.refresh())
        async with case.primary.session() as session:
            rows = (await session.scalars(select(LiveWalletObservation.account_id))).all()
        assert sorted(rows, key=str) == [ACCOUNT_A, None]


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_postgresql_downgrade_cannot_deadlock_with_a_submit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Take the migration's locks while a submit transaction is half done.

    Given: A submit that has opened the wallet store and not yet read the other tables.
    When: The downgrade runs its lock statements and the submit then continues.
    Then: The downgrade waits, the submit commits and neither is a deadlock victim.
    """
    migration = import_module("snapper.data.migrations.versions.0082_live_wallet_exposure")
    async with _postgresql_case(monkeypatch) as case:
        await case.observation("0")
        wallet_id = case.credential.wallet_public_id

        async def lock_tables() -> None:
            """Run the downgrade's lock statements on their own connection."""
            async with case.rival.engine.begin() as connection:
                for table in migration._LOCK_ORDER:
                    await connection.execute(text(f"LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE"))

        async with case.primary.live_wallet_writer(wallet_id) as session:
            store = await LiveWalletStore.open(session, wallet_id)
            downgrade = asyncio.create_task(lock_tables())
            await asyncio.sleep(0.5)
            assert not downgrade.done()
            assert await store.fresh_snapshot()
            assert await store.reservations() == {}
            store.record_snapshot(datetime.now(UTC), None)
            await session.commit()
        await asyncio.wait_for(downgrade, 10)


async def test_missing_executed_quantity_is_never_zero(wallet_case: WalletCase) -> None:
    """Keep the reservation until Kraken states how much was executed.

    Given: A full fill that Kraken lists as closed without an executed quantity.
    When: Reconciliation passes run long after the settlement delay.
    Then: The order keeps its capacity, and the wallet recovers once Kraken states the fill.
    """
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    wallet_case.venue.finish(txid, None)
    for _ in range(4):
        await wallet_case.refresh_after(70)
    assert await wallet_case.facts(client_id) == {"started", "unusable_report"}
    wallet_case.venue.closed[txid]["vol_exec"] = "0.2"
    assert wallet_case.venue.executions is not None
    wallet_case.venue.executions(wallet_case.venue.closed[txid], "0.2")
    wallet_case.venue.balances["XXBT"] = "0.2"
    for _ in range(3):
        await wallet_case.refresh_after(70)
    assert await wallet_case.facts(client_id) == {
        "started",
        "unusable_report",
        "terminal",
        "settled",
        "closed",
    }
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    await wallet_case.require_room(0.8)


async def test_stale_snapshot_cannot_drop_a_fill(wallet_case: WalletCase) -> None:
    """Hold the filled amount as a floor until two consecutive snapshots agree.

    Given: A filled buy whose position is missing from a late, stale snapshot.
    When: The next snapshot shows the position.
    Then: The fill counts at every step, and the floor ends only on the next agreeing snapshot.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.6))
    client_id = wallet_case.venue.sent().client_order_id
    wallet_case.venue.finish(txid, "0.5")
    await wallet_case.refresh_after(11)
    assert await wallet_case.facts(client_id) == {"started", "terminal"}
    await wallet_case.refresh_after(30)
    assert await wallet_case.facts(client_id) == {"started", "terminal"}
    await wallet_case.refresh_after(40)
    assert await wallet_case.facts(client_id) == {"started", "terminal", "settled"}
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.501))
    wallet_case.venue.balances["XXBT"] = "0.5"
    await wallet_case.refresh_after(30)
    assert await wallet_case.facts(client_id) == {"started", "terminal", "settled"}
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.001))
    await wallet_case.refresh_after(30)
    assert "closed" in await wallet_case.facts(client_id)
    await wallet_case.require_room(0.5)


@pytest.mark.parametrize("endpoint", ["OpenOrders", "Balance", "OpenPositions", "GetApiKeyInfo"])
async def test_failed_read_is_not_a_snapshot(
    wallet_case: WalletCase, endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse on a partial read and restart the count of consecutive snapshots.

    Given: A settled fill that needs one more agreeing snapshot.
    When: One venue read fails between two complete snapshots.
    Then: Orders are refused meanwhile, and two new snapshots are needed to end the floor.
    """
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    wallet_case.venue.finish(txid, "0.2")
    wallet_case.venue.balances["XXBT"] = "0.2"
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(70)
    assert "settled" in await wallet_case.facts(client_id)
    wallet_case.venue.failing = {endpoint}
    failing = replace(wallet_case, client=wallet_case.venue.client(monkeypatch))
    await failing.refresh_after(30)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.01))
    wallet_case.venue.failing = set()
    await wallet_case.refresh_after(30)
    assert "closed" not in await wallet_case.facts(client_id)
    await wallet_case.refresh_after(30)
    assert "closed" in await wallet_case.facts(client_id)


async def test_later_close_does_not_keep_the_floor(wallet_case: WalletCase) -> None:
    """End the floor after the position was sold again.

    Given: A filled buy that has settled and whose units were then sold elsewhere.
    When: Two consecutive snapshots both show the empty position.
    Then: They agree, so the floor ends although the fill is no longer visible.
    """
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    wallet_case.venue.finish(txid, "0.2")
    wallet_case.venue.balances["XXBT"] = "0.2"
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(70)
    wallet_case.venue.balances["XXBT"] = "0"
    await wallet_case.refresh_after(30)
    assert "closed" not in await wallet_case.facts(client_id)
    await wallet_case.refresh_after(30)
    assert "closed" in await wallet_case.facts(client_id)


async def test_deposit_and_fees_do_not_lock_the_wallet(wallet_case: WalletCase) -> None:
    """Settle while balances change for reasons Snapper did not cause.

    Given: A filled buy, a deposit of cash and coins, and margin fees that overdraw EUR.
    When: The normal reconciliation passes run.
    Then: The reservation closes and the wallet trades against its real positions.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    wallet_case.venue.finish(txid, "0.2")
    wallet_case.venue.balances = {"XXBT": "0.33", "ZEUR": "5000"}
    await wallet_case.refresh_after(11)
    wallet_case.venue.balances["ZEUR"] = "-1.25"
    await wallet_case.refresh_after(70)
    await wallet_case.refresh_after(30)
    assert "closed" in await wallet_case.facts(client_id)
    await wallet_case.require_room(0.67)


async def test_opposite_fills_between_snapshots_settle(wallet_case: WalletCase) -> None:
    """Settle a buy and a sell whose effects cancel between two snapshots.

    Given: Held inventory, then a buy and an equal sell that both fill before the next read.
    When: The balance looks as if nothing happened.
    Then: Both reservations close from their own reports, one per pair of snapshots.
    """
    await wallet_case.observation("0.2")
    ids = []
    for side in (OrderSideEnum.BUY, OrderSideEnum.SELL):
        txid = await wallet_case.place(wallet_case.request(0.2, side))
        ids.append(wallet_case.venue.sent().client_order_id)
        wallet_case.venue.finish(txid, "0.2")
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(70)
    for _ in range(3):
        await wallet_case.refresh_after(30)
    for client_id in ids:
        assert "closed" in await wallet_case.facts(client_id)


@pytest.mark.parametrize("closed", ["0.05", "0.2"])
async def test_margin_round_trip_between_snapshots_settles(
    wallet_case: WalletCase, closed: str
) -> None:
    """Settle margin orders from position sizes alone.

    Given: A margin long and a leveraged sell that closes part or all of it.
    When: The closing order follows an observation of the long.
    Then: Both reservations close without any link between trades, postings and lots.
    """
    await wallet_case.observation("0")
    buy = replace(wallet_case.request(0.2), leverage=2)
    wallet_case.venue.finish(await wallet_case.place(buy), "0.2")
    wallet_case.venue.positions = {"lot": margin_position("buy", "0.2")}
    await wallet_case.gate().refresh()
    sell = _margin(wallet_case.request(float(closed), OrderSideEnum.SELL), 2)
    wallet_case.venue.finish(await wallet_case.place(sell), closed)
    wallet_case.venue.positions = {"lot": margin_position("buy", "0.2", closed=closed)}
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(70)
    for _ in range(3):
        await wallet_case.refresh_after(30)
    for request in (buy, sell):
        assert "closed" in await wallet_case.facts(request.client_order_id)


@pytest.mark.parametrize(
    "outcome",
    [
        TimeoutError("lost"),
        AmbiguousOrderSubmitError("client", _PAIR, "lost"),
        asyncio.CancelledError(),
    ],
)
async def test_submit_that_never_arrived_is_released_after_its_deadline(
    wallet_case: WalletCase, outcome: BaseException
) -> None:
    """Recover from a lost submit or a crash after the send claim.

    Given: A claimed send with no answer, after which the process restarts.
    When: Kraken lists the client ID in neither open nor closed orders.
    Then: The capacity stays taken until the venue deadline plus the delay, then returns.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8")
    await wallet_case.command(request)
    wallet_case.venue.create_order.side_effect = outcome
    with pytest.raises(type(outcome)):
        await wallet_case.gate().submit(request)
    restarted = wallet_case.gate(wallet_case.rival)
    await restarted.refresh()
    with pytest.raises(LiveWalletSubmitAlreadyStartedError):
        await restarted.submit(request)
    await wallet_case.refresh_after(80)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.01), wallet_case.rival)
    await wallet_case.refresh_after(15)
    assert await wallet_case.facts(request.client_order_id) == {"started", "closed"}
    await wallet_case.require_room(0.2)
    with pytest.raises(LiveWalletSubmitAlreadyStartedError):
        await restarted.submit(request)
    wallet_case.venue.create_order.assert_awaited_once()


async def test_send_carries_the_claimed_deadline(wallet_case: WalletCase) -> None:
    """Send Kraken the deadline that the reservation relies on.

    Given: A reserved order.
    When: The gate claims and sends it.
    Then: The request holds a whole-second deadline 30 seconds ahead, equal to the stored one.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0")
    await wallet_case.command(request)
    before = datetime.now(UTC)
    await wallet_case.gate().submit(request)
    deadline = wallet_case.venue.sent().venue_deadline
    assert deadline is not None and deadline.microsecond == 0
    assert timedelta(seconds=29) <= deadline - before <= timedelta(seconds=35)
    async with wallet_case.primary.live_wallet_writer(request.wallet_public_id) as session:
        store = await LiveWalletStore.open(session, request.wallet_public_id)
        send = (await store.reservations())[request.client_order_id].send
    assert send is not None and send.deadline == deadline


@pytest.fixture
def submit_timing_log(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[JsonObject]]:
    """Capture Spot submit summaries with one millisecond per monotonic clock read."""
    monkeypatch.setattr(live_wallet_reconciliation, "monotonic_ns", count(0, 1_000_000).__next__)
    prefix = "Kraken Spot submit timing "
    summaries: list[JsonObject] = []

    def collect(message: str) -> None:
        """Read only the dedicated timing summary from the wallet module."""
        if message.startswith(prefix):
            summaries.append(json.loads(message.removeprefix(prefix)))

    sink = logger.add(collect, filter=live_wallet_reconciliation.__name__, format="{message}")
    try:
        yield summaries
    finally:
        logger.remove(sink)


@pytest.mark.parametrize("has_venue_id", [True, False], ids=["answered", "missing-venue-id"])
async def test_live_submit_timing_reports_the_committed_margin_attempt(
    wallet_case: WalletCase, submit_timing_log: list[JsonObject], has_venue_id: bool
) -> None:
    """Measure the full local path of one margin order.

    Given: A ready wallet and a margin opening with a reservation.
    When: The client returns a snapshot, with or without a usable venue ID.
    Then: Only the submit emits a summary and an unclear reply stays unclear.
    """
    await wallet_case.observation("0")
    request = replace(wallet_case.request(0.2), leverage=2)
    await wallet_case.command(request)
    if not has_venue_id:
        wallet_case.venue.create_order.return_value = SimpleNamespace(id="")
    await wallet_case.gate().submit(request)
    offsets = {
        "wallet_fence_started": 1,
        "wallet_fence_acquired": 2,
        "account_read_started": 3,
        "account_read_finished": 4,
        "account_fence_acquired": 5,
        "observation_finished": 6,
        "claim_started": 7,
        "claim_staged": 8,
        "commit_started": 9,
        "claim_committed": 10,
        "client_order_call_started": 11,
        "client_order_call_finished": 12,
    }
    if has_venue_id:
        offsets |= {"response_recording_started": 13, "response_recording_finished": 14}
    assert submit_timing_log == [
        {
            "outcome": "returned" if has_venue_id else "unclear",
            "margin": True,
            "probe": False,
            "total_ms": 15 if has_venue_id else 13,
            "offsets_ms": offsets,
        }
    ]


@pytest.mark.parametrize(
    ("outcome", "error"),
    [
        ("refused", None),
        ("cancelled", asyncio.CancelledError("private detail")),
        ("unclear", AmbiguousOrderSubmitError("fixture-client-id", _PAIR, "private detail")),
    ],
    ids=["refused", "cancelled", "unclear"],
)
async def test_live_submit_timing_reports_only_reached_checkpoints_on_error(
    wallet_case: WalletCase,
    submit_timing_log: list[JsonObject],
    outcome: str,
    error: BaseException | None,
) -> None:
    """Keep the observation commit distinct from a committed send claim.

    Given: A reserved order and a trading-mode refusal, a cancellation or an ambiguous reply.
    When: The order submission raises.
    Then: The summary stops at its reached checkpoints, and the original error propagates.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await wallet_case.command(request)
    if error is not None:
        wallet_case.venue.create_order.side_effect = error
        with pytest.raises(type(error), match="private detail"):
            await wallet_case.gate().submit(request)
        assert await wallet_case.facts(request.client_order_id) == {"started"}
    else:
        await wallet_case.set_value("live_trading_mode", "halted")
        with pytest.raises(LiveSubmitRefusalError, match="live_trading_mode_blocks_submit"):
            await wallet_case.gate().submit(request)
        wallet_case.venue.create_order.assert_not_awaited()
        assert await wallet_case.facts(request.client_order_id) == set()

    offsets = {
        "wallet_fence_started": 1,
        "wallet_fence_acquired": 2,
        "account_read_started": 3,
        "account_read_finished": 4,
        "account_fence_acquired": 5,
        "observation_finished": 6,
        "claim_started": 7,
    }
    if error is not None:
        offsets |= {
            "claim_staged": 8,
            "commit_started": 9,
            "claim_committed": 10,
            "client_order_call_started": 11,
            "client_order_call_finished": 12,
        }
    else:
        offsets["commit_started"] = 8
    assert submit_timing_log == [
        {
            "outcome": outcome,
            "margin": False,
            "probe": False,
            "total_ms": 13 if error is not None else 9,
            "offsets_ms": offsets,
        }
    ]


@pytest.mark.parametrize(
    ("error", "outcome"),
    [
        pytest.param(OrderNotionalWireBoundError("private detail"), "refused", id="size"),
        pytest.param(DispatchRejectedError("private detail"), "refused", id="durable-refusal"),
        pytest.param(
            LiveWalletSubmitAlreadyStartedError("private detail"), "unclear", id="claimed"
        ),
    ],
)
async def test_live_submit_timing_classifies_failures_before_client_order_call(
    wallet_case: WalletCase,
    submit_timing_log: list[JsonObject],
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    outcome: str,
) -> None:
    """Distinguish a definite refusal from an earlier claim of unknown outcome.

    Given: The order cannot make a new venue call because of its terms or a durable guard.
    When: The local formatting or claim raises an error.
    Then: The timing records the outcome once without the exception details.
    """
    if isinstance(error, OrderNotionalWireBoundError):
        monkeypatch.setattr(
            wallet_case.client, "wallet_wire_quantity", MagicMock(side_effect=error)
        )
    else:
        monkeypatch.setattr(KrakenWalletAdmission, "_claim", AsyncMock(side_effect=error))

    with pytest.raises(type(error), match="private detail"):
        await wallet_case.gate().submit(wallet_case.request(0.2))

    wallet_case.venue.create_order.assert_not_awaited()
    assert submit_timing_log == [
        {"outcome": outcome, "margin": False, "probe": False, "total_ms": 1, "offsets_ms": {}}
    ]


@pytest.mark.parametrize("problem", ["OpenOrders", "ClosedOrders", "paged", "other_order"])
async def test_unproven_absence_keeps_the_reservation(
    wallet_case: WalletCase, problem: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Treat only two complete answers as proof of absence.

    Given: A lost submit whose deadline passed long ago.
    When: A lookup fails, may be paged, or answers with a different order.
    Then: The reservation stays, the snapshot survives, and a proper answer releases it.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8")
    await wallet_case.command(request)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(request)
    answer = wallet_case.venue.answer

    async def unreliable(operation: str, params: dict[str, object]) -> dict[str, object]:
        """Spoil only the lookup by client ID."""
        result = await answer(operation, params)
        if "cl_ord_id" not in params:
            return result
        if operation == problem:
            raise TimeoutError(operation)
        if operation == "ClosedOrders" and problem == "paged":
            return result | {"count": 250_000}
        if operation == "ClosedOrders" and problem == "other_order":
            return {"closed": {"OTHER": raw_order(wallet_case.request(0.1))}, "count": 1}
        return result

    with monkeypatch.context() as patched:
        patched.setattr(wallet_case.client, "_read_oneshot_private_result", unreliable)
        await wallet_case.refresh_after(100)
    assert await wallet_case.facts(request.client_order_id) == {"started"}
    assert await wallet_case.command(wallet_case.request(0.2, OrderSideEnum.SELL))
    await wallet_case.refresh_after(10)
    assert "closed" in await wallet_case.facts(request.client_order_id)


@pytest.mark.parametrize("seen", ["response", "lookup", "open_orders", "partial_read", "no_fill"])
async def test_order_kraken_ever_named_is_never_closed_by_absence(
    wallet_case: WalletCase, seen: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Remember a venue order ID from whichever answer showed it first.

    Given: An order whose Kraken ID appeared in exactly one answer and in no local order row.
    When: Kraken later lists the client ID nowhere, long after the deadline and the delay.
    Then: The reservation stays for the operator.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0")
    await wallet_case.command(request)
    if seen != "response":
        wallet_case.venue.create_order.side_effect = TimeoutError
    with contextlib.suppress(TimeoutError):
        await wallet_case.gate().submit(request)
    if seen != "response":
        txid = wallet_case.venue.accept(wallet_case.venue.sent())
        if seen == "no_fill":
            wallet_case.venue.finish(txid, None)
        if seen == "partial_read":
            wallet_case.venue.failing = {"Balance"}
        with monkeypatch.context() as patched:
            if seen == "lookup":
                nothing = AsyncMock(return_value=WalletWorkingOrders())
                patched.setattr(wallet_case.client, "read_wallet_working_orders", nothing)
            await wallet_case.refresh_after(11)
        wallet_case.venue.open.clear()
        wallet_case.venue.closed.clear()
        wallet_case.venue.failing = set()
    for _ in range(3):
        await wallet_case.refresh_after(100)
    assert "closed" not in await wallet_case.facts(request.client_order_id)


async def test_order_found_open_by_the_lookup_stays_reserved(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Handle an order that reaches the book between the snapshot and the lookup.

    Given: A sent order missing from the snapshot's open orders.
    When: The lookup by client ID finds it working.
    Then: Nothing is recorded and it still counts.
    """
    await wallet_case.observation("0")
    await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    nothing = AsyncMock(return_value=WalletWorkingOrders())
    monkeypatch.setattr(wallet_case.client, "read_wallet_working_orders", nothing)
    await wallet_case.refresh_after(11)
    assert await wallet_case.facts(client_id) == {"started"}


async def test_report_is_validated_and_recorded_once(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Recheck the reservation after the unfenced lookup.

    Given: A report of more than was sent, and then a correct one that two processes read.
    When: The slower process reopens the wallet after the faster one recorded it.
    Then: The impossible fill is never accepted and the correct one is stored once.
    """
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    wallet_case.venue.finish(txid, "0.3")
    wallet_case.venue.closed[txid]["vol"] = "0.3"
    await wallet_case.refresh_after(11)
    assert await wallet_case.facts(client_id) == {"started", "unusable_report"}
    wallet_case.venue.closed[txid] |= {"vol": "0.2", "vol_exec": "0.2"}
    read = wallet_case.client.read_wallet_order_report
    rival = replace(
        wallet_case.gate(wallet_case.rival), client=wallet_case.venue.client(monkeypatch)
    )

    async def slow(client_order_id: str) -> WalletOrderReport | None:
        """Let a second executor finish first."""
        report = await read(client_order_id)
        await rival.refresh()
        return report

    monkeypatch.setattr(wallet_case.client, "read_wallet_order_report", slow)
    await wallet_case.refresh_after(11)
    assert await wallet_case.facts(client_id) == {"started", "unusable_report", "terminal"}


async def test_cancelled_order_without_fill_returns_its_capacity(wallet_case: WalletCase) -> None:
    """Close an unfilled order after two agreeing snapshots.

    Given: An order cancelled with an explicit executed quantity of zero.
    When: The settlement delay has passed.
    Then: A second agreeing snapshot returns the capacity.
    """
    await wallet_case.observation("0.8")
    txid = await wallet_case.place(wallet_case.request(0.2))
    wallet_case.venue.finish(txid, "0.00000000", "canceled")
    await wallet_case.refresh_after(11)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.01))
    await wallet_case.refresh_after(70)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.01))
    await wallet_case.refresh_after(11)
    await wallet_case.require_room(0.2)


async def test_settlement_delay_is_configurable(wallet_case: WalletCase) -> None:
    """Apply the operator's delay instead of the default.

    Given: A delay of 300 seconds and an expired order.
    When: Snapshots arrive 200, 400 and 401 seconds after the report.
    Then: The two later snapshots can return the capacity.
    """
    await wallet_case.set_value("live_wallet_settlement_delay_seconds", "300")
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    wallet_case.venue.finish(txid, "0", "expired")
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(200)
    assert "closed" not in await wallet_case.facts(client_id)
    await wallet_case.refresh_after(200)
    assert "closed" not in await wallet_case.facts(client_id)
    await wallet_case.refresh_after(11)
    assert "closed" in await wallet_case.facts(client_id)


async def test_raised_delay_applies_to_both_agreeing_snapshots(wallet_case: WalletCase) -> None:
    """Require both snapshots to be late enough under the current delay.

    Given: A settled fill, after which the operator raises the delay to 100 seconds.
    When: Snapshots follow 91, 111 and 131 seconds after the report.
    Then: The floor ends only on the third, because the first is too early to count.
    """
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    wallet_case.venue.finish(txid, "0.2")
    wallet_case.venue.balances["XXBT"] = "0.2"
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(61)
    assert "settled" in await wallet_case.facts(client_id)
    await wallet_case.set_value("live_wallet_settlement_delay_seconds", "100")
    await wallet_case.refresh_after(30)
    await wallet_case.refresh_after(20)
    assert "closed" not in await wallet_case.facts(client_id)
    await wallet_case.refresh_after(20)
    assert "closed" in await wallet_case.facts(client_id)


@pytest.mark.parametrize("callback_fails", [False, True])
async def test_one_snapshot_pair_closes_one_filled_order(
    wallet_case: WalletCase, callback_fails: bool
) -> None:
    """Limit what two stale reads can release to one order.

    Given: Three buys Kraken reports as filled and one as cancelled, while its balance stays stale.
    When: Snapshot after snapshot misses the same fills.
    Then: The cancelled order needs a pair, and each filled one needs a pair of its own.
        The oldest filled report goes first and no snapshot serves two filled orders.
        Only the last closure wakes the observer, with all four commits visible.
    """
    await wallet_case.observation("0")
    orders = [await wallet_case.place(wallet_case.request(0.2))]
    for base in ("ETH", "SOL", "ADA"):
        orders.append(await wallet_case.place(await wallet_case.other_buy(0.2, base)))
    ids = [str(wallet_case.venue.open[txid]["cl_ord_id"]) for txid in orders]
    wallet_case.venue.finish(orders[3], "0", "canceled")
    for txid in (orders[2], orders[0], orders[1]):
        wallet_case.venue.finish(txid, "0.2")
        await wallet_case.refresh_after(11)

    async def closed() -> list[int]:
        """List the closed orders by position."""
        return [i for i, key in enumerate(ids) if "closed" in await wallet_case.facts(key)]

    observed_commits: list[set[str]] = []
    engine = create_engine(wallet_case.primary.engine.url.set(drivername="sqlite"))

    def wake() -> None:
        """Verify the facts are visible through a second connection before waking the observer."""
        with Session(engine) as session:
            observed_commits.append(
                set(
                    session.scalars(
                        select(LiveWalletReservationFact.client_id).where(
                            LiveWalletReservationFact.fact == "closed"
                        )
                    )
                )
            )
        if callback_fails:
            raise RuntimeError("observer callback failed")

    gate = replace(wallet_case.gate(), on_last_filled_reservation_closed=wake)
    seen = []
    try:
        for seconds in (70, 30, 30, 30, 30, 30, 30):
            _Clock.offset += timedelta(seconds=seconds)
            await gate.refresh()
            seen.append(await closed())
    finally:
        engine.dispose()
    assert seen == [[], [2, 3], [2, 3], [0, 2, 3], [0, 2, 3], [0, 1, 2, 3], [0, 1, 2, 3]]
    assert observed_commits == [set(ids)]


async def test_expired_probe_wakes_after_committing_the_last_fill(wallet_case: WalletCase) -> None:
    """Keep the observation when a probe expires before obtaining a claim.

    Given: Only one filled order remains reserved, and its first clean snapshot is stored.
    When: An expired probe obtains the agreeing snapshot and leaves no reservation of its own.
    Then: The stored final closure wakes the observer and the expired order stays local.
    """
    await wallet_case.observation("0")
    original = wallet_case.request(0.2)
    txid = await wallet_case.place(original)
    wallet_case.venue.finish(txid, "0.2")
    wallet_case.venue.balances["XXBT"] = "0.2"
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(61)
    assert "closed" not in await wallet_case.facts(original.client_order_id)
    _Clock.offset += timedelta(seconds=15)

    wake = MagicMock()
    gate = replace(wallet_case.gate(), dispatch_ttl_s=1.0, on_last_filled_reservation_closed=wake)
    probe = replace(wallet_case.request(0.1), signaled_at=datetime.now(UTC))
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await gate.submit(probe, probe=True)
    assert "closed" in await wallet_case.facts(original.client_order_id)
    assert await wallet_case.facts(probe.client_order_id) == set()
    wake.assert_called_once_with()


async def test_filled_order_that_does_not_close_is_paged_once(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tell administrators about a fill that waits too long, through the notify sidecar.

    Given: One filled order, one cancelled order and one that rests, with two
        administrators and a service principal.
    When: Two scans see the fill before either inserts a page, then another scan runs later.
    Then: Each administrator gets exactly one page, and only for the filled order, although
        the live update for the first one fails.
    """
    now = datetime.now(UTC)
    async with wallet_case.primary.session() as session:
        session.add_all(
            User(
                username=name,
                password_hash="unused",
                role=role,
                is_active=True,
                created_at=now,
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=now,
            )
            for name, role in (("one", "admin"), ("two", "admin"), ("service", "strategy"))
        )
        await session.commit()
    await wallet_case.observation("0")
    filled = await wallet_case.place(wallet_case.request(0.1))
    cancelled = await wallet_case.place(await wallet_case.other_buy(0.1))
    await wallet_case.place(await wallet_case.other_buy(0.1, "SOL"))
    client_id = str(wallet_case.venue.open[filled]["cl_ord_id"])
    wallet_case.venue.finish(filled, "0.1")
    wallet_case.venue.finish(cancelled, "0", "canceled")
    await wallet_case.refresh_after(11)
    reported = _Clock.now(UTC)
    tracker = SequenceTracker()
    send = AsyncMock(side_effect=[RuntimeError("bus down"), None])
    sidecar = NotifySidecar(
        MagicMock(),
        wallet_case.primary,
        None,
        "",
        tracker,
        MagicMock(send=send, tracker=tracker),
    )

    async def pages(minutes: int) -> list[tuple[str, str]]:
        """Scan at the given age of the report and read every stored page."""
        await sidecar._portfolio_drift_recovery_scanner.run_once(
            reported + timedelta(minutes=minutes)
        )
        async with wallet_case.primary.session() as session:
            rows = await session.scalars(select(AlertEvent))
            return [(row.user_public_id, str(row.dedup_key)) for row in rows]

    assert await pages(9) == []
    scanner = sidecar._portfolio_drift_recovery_scanner
    emit_alert = scanner._emit_alert_row
    barrier = asyncio.Barrier(2)

    async def overlapping_emit(row: AlertEventInsertRow, now: datetime) -> None:
        """Let both scans prepare all their pages before either scan inserts one."""
        await barrier.wait()
        await emit_alert(row, now)

    with monkeypatch.context() as patch:
        patch.setattr(scanner, "_emit_alert_row", overlapping_emit)
        await asyncio.gather(pages(11), pages(11))
    sent = await pages(20)
    assert len({user for user, _ in sent}) == len(sent) == 2
    assert {key for _, key in sent} == {f"live_wallet_fill.{client_id}"}
    assert send.await_count == 2
    for _ in range(2):
        await wallet_case.refresh_after(70)
    assert "closed" in await wallet_case.facts(client_id)
    async with wallet_case.primary.session() as session:
        assert await stalled_wallet_fills(session, reported + timedelta(days=1)) == []


@pytest.mark.parametrize("legacy_is_newer", [False, True])
async def test_malformed_terminal_total_preserves_latest_evidence(
    wallet_case: WalletCase, legacy_is_newer: bool
) -> None:
    """Keep the freshest unusable evidence without claiming a positive execution.

    Given: A malformed legacy terminal total and an explicit unusable report.
    When: The store reconstructs the reservation and the stalled-fill scan runs.
    Then: The later report sets the settlement boundary and no stalled fill is reported.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await wallet_case.command(request)
    client_id = request.client_order_id
    latest = _Clock.now(UTC)
    earlier = latest - timedelta(seconds=1)
    legacy, unusable = (latest, earlier) if legacy_is_newer else (earlier, latest)
    async with wallet_case.primary.session() as session:
        store = LiveWalletStore(session, request.wallet_public_id)
        store.record_fact(client_id, "terminal", {"filled": "bad total"}, recorded_at=legacy)
        store.record_fact(client_id, "unusable_report", recorded_at=unusable)
        await session.commit()
        reservation = (await store.reservations())[client_id]
        assert reservation.terminal is None
        assert reservation.unusable_report_at == latest
        assert await stalled_wallet_fills(session, latest) == []


async def test_absence_counts_no_sooner_than_thirty_seconds_after_the_deadline(
    wallet_case: WalletCase,
) -> None:
    """Keep a margin for the local clock at the smallest allowed delay.

    Given: The minimum settlement delay of 30 seconds and a submit without an answer.
    When: Kraken lists the order nowhere 28 and then 32 seconds after its deadline.
    Then: Only the later lookup proves absence, and a shorter delay refuses the wallet.
    """
    await wallet_case.set_value("live_wallet_settlement_delay_seconds", "30")
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await wallet_case.command(request)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(request)
    deadline = wallet_case.venue.sent().venue_deadline
    assert deadline is not None
    _Clock.offset = deadline + timedelta(seconds=28) - datetime.now(UTC)
    await wallet_case.gate().refresh()
    assert await wallet_case.facts(request.client_order_id) == {"started"}
    _Clock.offset += timedelta(seconds=4)
    await wallet_case.gate().refresh()
    assert await wallet_case.facts(request.client_order_id) == {"started", "closed"}
    await wallet_case.set_value("live_wallet_settlement_delay_seconds", "29")
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.gate().submit(wallet_case.request(0.1), probe=True)


@pytest.mark.parametrize(
    ("ttl_s", "read_s", "sent"), [(30.0, 20, True), (30.0, 31, False), (0.0, 31, True)]
)
async def test_order_that_got_too_old_during_the_account_read_is_not_claimed(
    wallet_case: WalletCase,
    monkeypatch: pytest.MonkeyPatch,
    ttl_s: float,
    read_s: int,
    sent: bool,
) -> None:
    """Check an order's age again once its account is read.

    Given: An order that was signaled right now, and a dispatch TTL of 30 seconds or none.
    When: The account read before its send ends 20 or 31 seconds later.
    Then: The order is claimed and sent unless its TTL has ended. The read counts either way.
    """
    await wallet_case.observation("0")
    request = replace(wallet_case.request(0.2), signaled_at=_Clock.now(UTC))
    await wallet_case.command(request)
    read = wallet_case.client.read_wallet_margin_sizes

    async def slow_read() -> dict[str, WalletMarginSize]:
        """Answer after the given time."""
        _Clock.offset += timedelta(seconds=read_s)
        return await read()

    monkeypatch.setattr(wallet_case.client, "read_wallet_margin_sizes", slow_read)
    gate = replace(wallet_case.gate(), dispatch_ttl_s=ttl_s)
    if sent:
        await gate.submit(request)
    else:
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
            await gate.submit(request)
    assert wallet_case.venue.create_order.await_count == int(sent)
    assert await wallet_case.facts(request.client_order_id) == ({"started"} if sent else set())
    async with wallet_case.primary.session() as session:
        newest = await session.scalar(
            select(LiveWalletObservation).order_by(LiveWalletObservation.id.desc()).limit(1)
        )
    assert newest is not None and newest.account_id is not None


async def test_order_without_a_signal_time_is_claimed_at_any_age(wallet_case: WalletCase) -> None:
    """Apply the dispatch TTL only to an order that says when it was signaled.

    Given: An order without a signal time, and a dispatch TTL that is far too short for the read.
    When: The order is submitted.
    Then: It is claimed and sent, as before the age was checked here.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    assert request.signaled_at is None
    await wallet_case.command(request)

    await replace(wallet_case.gate(), dispatch_ttl_s=1e-9).submit(request)

    wallet_case.venue.create_order.assert_awaited_once()


async def _assert_failed_proof_leaves_the_transaction(
    case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Break one evidence read in the database and use the same transaction afterwards."""
    await _store_cash_position(case, 0.2)

    async def broken(session: AsyncSession, *_arguments: object) -> None:
        """Send a statement that the database refuses."""
        await session.execute(text("SELECT missing FROM no_such_table"))

    read = AsyncMock(side_effect=broken)
    monkeypatch.setattr(live_halt_admission, "live_position_quantity", read)
    order = LiveHaltOrder(
        "kraken",
        case.credential.wallet_public_id,
        "sell",
        0.1,
        native_instrument=case.request(0.1).symbol,
    )
    async with case.primary.session() as session:
        assert await live_halt_admission.order_verdict(session, order) == "unproven"
        read.assert_awaited_once()
        assert await session.scalar(text("SELECT 1")) == 1


async def test_failed_proof_leaves_the_transaction_usable(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the caller's transaction usable after an unreadable proof.

    Given: A cash position, and a database error in one of the reads that prove a reduction.
    When: A sell asks for its verdict.
    Then: It is unproven, and the next statement of the same transaction still works.
    """
    await _assert_failed_proof_leaves_the_transaction(wallet_case, monkeypatch)


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_failed_proof_leaves_the_postgresql_transaction_usable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the caller's transaction usable where one error blocks every later statement.

    Given: The same database error on PostgreSQL.
    When: A sell asks for its verdict.
    Then: It is unproven, and the next statement of the same transaction still works.
    """
    async with _postgresql_case(monkeypatch) as case:
        await _assert_failed_proof_leaves_the_transaction(case, monkeypatch)


@pytest.mark.parametrize("with_halt_and_exemption", [False, True])
async def test_admission_and_send_need_one_connection(
    wallet_case: WalletCase, with_halt_and_exemption: bool
) -> None:
    """Read settings and marks on the connection that holds the fence.

    Given: A pool of exactly one connection and a wallet with a position.
    When: An order is admitted and sent, including a proven close above the cap under a stop.
    Then: Nothing waits for another connection.
    """
    await wallet_case.observation("0.2")
    if with_halt_and_exemption:
        await _store_cash_position(wallet_case, 0.2)
        await seed_cap_reduction_exemption(wallet_case.primary, "true")
        await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "10")
    else:
        await wallet_case.place(wallet_case.request(0.2))
    request = wallet_case.request(0.2, OrderSideEnum.SELL)
    engine = wallet_case.primary.engine
    single = create_async_engine(
        engine.url,
        poolclass=AsyncAdaptedQueuePool,
        pool_size=1,
        max_overflow=0,
        pool_timeout=1,
        connect_args=(
            {"server_settings": {"search_path": await _search_path(wallet_case)}}
            if engine.dialect.name == "postgresql"
            else {}
        ),
    )
    repository = copy.copy(wallet_case.primary)
    repository.engine = single
    repository.session_factory = async_sessionmaker(single, expire_on_commit=False)
    try:
        assert await wallet_case.command(request, repository)
        if with_halt_and_exemption:
            await _stop(wallet_case.rival)
        await wallet_case.gate(repository).submit(request)
        assert wallet_case.venue.sent().client_order_id == request.client_order_id
        assert await wallet_case.venue_id(request.client_order_id) == "OACCEPTED"
    finally:
        await single.dispose()


async def _search_path(wallet_case: WalletCase) -> str:
    """Read the scratch schema of an opt-in PostgreSQL case."""
    async with wallet_case.primary.session() as session:
        return str(await session.scalar(text("SHOW search_path")))


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_postgresql_admission_needs_one_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Repeat the single-connection case on PostgreSQL.

    Given: An opt-in scratch database and a pool of one.
    When: An order is admitted, sent and remembered.
    Then: The fence holder never waits for a second connection.
    """
    async with _postgresql_case(monkeypatch) as case:
        await test_admission_and_send_need_one_connection(case, False)


async def test_unstored_venue_id_does_not_fail_the_placement(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Return Kraken's answer even when its ID cannot be stored at once.

    Given: A database that fails right after Kraken accepted an order.
    When: Periodic refreshes run during and after the database fault.
    Then: The caller gets the answer without an alert. The retry of each refresh alerts
        until one stores the ID. An answer without an ID stores nothing.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await wallet_case.command(request)
    writer = wallet_case.rival.live_wallet_writer

    def accept(_request: ExchangeOrderRequest) -> SimpleNamespace:
        """Break the writer while Kraken's answer is in flight."""
        monkeypatch.setattr(
            wallet_case.rival, "live_wallet_writer", MagicMock(side_effect=RuntimeError("down"))
        )
        return SimpleNamespace(id="O1")

    wallet_case.venue.create_order.side_effect = accept
    executor = _wallet_executor(wallet_case)
    executor.repository = wallet_case.rival
    publisher = MagicMock(tracker=SequenceTracker(), send=AsyncMock())
    executor.msg_publisher = publisher
    placed = await executor._place_wallet_checked_order(wallet_case.client, request)
    assert placed.id == "O1" and await wallet_case.venue_id(request.client_order_id) is None
    wallet_case.venue.create_order.assert_awaited_once()
    await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    publisher.send.assert_not_awaited()
    for failures in (1, 2):
        await executor._refresh_kraken_wallet_exposure()
        await asyncio.gather(*executor._portfolio_drift_notification_tasks)
        assert publisher.send.await_count == failures
        page = publisher.send.await_args.args[1]
        assert page.client_order_id == request.client_order_id and not page.unsent
    assert await wallet_case.venue_id(request.client_order_id) is None
    monkeypatch.setattr(wallet_case.rival, "live_wallet_writer", writer)
    await executor._refresh_kraken_wallet_exposure()
    assert await wallet_case.venue_id(request.client_order_id) == "O1"
    await executor._refresh_kraken_wallet_exposure()
    await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    assert publisher.send.await_count == 2
    wallet_case.venue.create_order.assert_awaited_once()
    unnamed = await wallet_case.other_buy(0.1)
    await wallet_case.command(unnamed)
    wallet_case.venue.create_order.side_effect = None
    wallet_case.venue.create_order.return_value = SimpleNamespace(id="")
    await wallet_case.gate().submit(unnamed)
    assert await wallet_case.venue_id(unnamed.client_order_id) is None


@pytest.mark.parametrize("leverage", [None, 2])
async def test_exit_passes_a_full_wallet_with_an_unsettled_order(
    wallet_case: WalletCase, leverage: int | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Never let the cap or a stuck reservation trap a held position.

    Given: A wallet above its cap with an unknown submit outcome and no usable total.
    When: An exit covered by held inventory is admitted and sent.
    Then: It reaches Kraken while any new buy is refused.
    """
    await wallet_case.observation("0.4", long="0.4")
    unknown = replace(wallet_case.request(0.2), leverage=leverage)
    await wallet_case.command(unknown)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(unknown)
    wallet_case.venue.create_order.side_effect = None
    await wallet_case.observation("0.9", long="0.9")
    exit_order = _margin(wallet_case.request(0.2, OrderSideEnum.SELL), leverage)
    monkeypatch.setattr(
        live_wallet_admission,
        "current_live_notional_eur",
        AsyncMock(side_effect=ValueError("no mark for the other order")),
    )
    await wallet_case.command(exit_order)
    await wallet_case.gate().submit(exit_order)
    assert wallet_case.venue.sent().client_order_id == exit_order.client_order_id
    with pytest.raises(CapsViolationError):
        await wallet_case.command(replace(wallet_case.request(0.01), leverage=leverage))


@pytest.mark.parametrize(("leverage", "reduce_only"), [(None, False), (2, False), (2, True)])
async def test_stale_long_cannot_authorize_an_uncovered_sale(
    wallet_case: WalletCase, leverage: int | None, reduce_only: bool
) -> None:
    """A checkpoint cannot justify a sale or a margin reversal.

    Given: A stale long of one, one unresolved buy of the same financing and little inventory.
    When: An otherwise affordable sale could increase risk or lacks backing.
    Then: The transaction rolls back without committing another reservation.
    """
    checkpoint = checkpoint_row(position=1.0)
    checkpoint["shard_key"] = "wallet-test"
    checkpoint["wallet_public_id"] = wallet_case.credential.wallet_public_id
    await wallet_case.primary.upsert_checkpoint(checkpoint)
    await wallet_case.observation("0.1", long="0.3" if not reduce_only else "0.1")
    await wallet_case.command(replace(wallet_case.request(0.1), leverage=leverage))
    sell = replace(
        wallet_case.request(0.2, OrderSideEnum.SELL), leverage=leverage, reduce_only=reduce_only
    )
    with pytest.raises(CapsViolationError, match=REFUSAL_CODE):
        await wallet_case.command(sell)
    wallet_case.venue.create_order.assert_not_awaited()
    async with wallet_case.primary.session() as session:
        assert (
            await session.get(
                LiveWalletReservation,
                (wallet_case.credential.wallet_public_id, sell.client_order_id),
            )
            is None
        )


async def test_capped_strategy_close_passes_a_full_wallet(wallet_case: WalletCase) -> None:
    """Admit a strategy exit that sells only its own part of a full wallet.

    Given: 120 EUR of BTC in a 100 EUR wallet, of which a strategy may sell 0.2 BTC.
    When: The engine sizes and stores its capped flat target, and a buy follows.
    Then: Exactly 0.2 BTC is reserved for sale and the buy is refused.
    """
    await wallet_case.observation("1.2")
    publisher = MagicMock(spec=MessagePublisher)
    publisher.tracker = SequenceTracker()
    publisher.send = AsyncMock()
    wallet = wallet_case.credential.wallet_public_id
    engine = TradingEngineService(
        _PAIR,
        publisher,
        exchange="kraken",
        wallet_public_id=wallet,
        repository=wallet_case.primary,
        outbox=MagicMock(spec=OutboxDispatcher),
        caps_enforcer=admitting_caps_enforcer(),
        instrument_specs={
            _PAIR: {
                "public_id": wallet_case.instrument_id,
                "lot_size": 1e-8,
                "quantity_unit": "base_asset",
                "native_order_quantity_unit": "base_asset",
            }
        },
    )
    engine.position_qty = 1.2
    lot = Decimal("0.2")
    policy = LiveStrategyOrderPolicy("exit", wallet, str(uuid7()), lot, order_base_qty=lot)
    prepared = engine.prepare_desired_units(0.0, 100.0, policy, max_close_base_qty=lot)
    assert prepared is not None
    command_id = await engine.execute_desired_units(0.0, 100.0, policy=policy, prepared=prepared)
    async with wallet_case.primary.session() as session:
        command = (await session.scalars(select(TradeCommand))).one()
        reservation = (await session.scalars(select(LiveWalletReservation))).one()
    assert (command.public_id, command.side, command.quantity) == (command_id, "sell", 0.2)
    assert reservation.client_id == command.client_order_id
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.01))


async def test_margin_order_without_reduce_only_is_never_an_exit(wallet_case: WalletCase) -> None:
    """Budget a margin order that may open the opposite side.

    Given: A full wallet whose whole exposure is one margin long.
    When: Opposite margin orders of the held size follow, without and with reduce-only.
    Then: The first is refused as 20 EUR of new exposure and only the second is an exit.
    """
    await wallet_case.observation("0", long="1")
    plain = replace(wallet_case.request(0.2, OrderSideEnum.SELL), leverage=2)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(plain)
    closing = _margin(wallet_case.request(0.2, OrderSideEnum.SELL), 2)
    await wallet_case.command(closing)
    await wallet_case.gate().submit(closing)
    assert wallet_case.venue.sent().client_order_id == closing.client_order_id


async def _store_protective_send_candidate(
    wallet_case: WalletCase, request: ExchangeOrderRequest, plan_type: str, state: str
) -> str | None:
    """Reserve a marked replacement or initial child against the chosen plan revision."""
    row = wallet_case.command_row(request)
    row["strategy_id"] = plan_type
    row["supersedes_command_id"] = None if state == "initial" else str(uuid7())
    plan_id = str(uuid7()) if state == "missing" else None
    if state not in {"missing", "unowned"}:
        now = datetime.now(UTC)
        params: JsonObject = {"native_instrument": request.symbol}
        if state == "legacy":
            params["child_client_order_id"] = request.client_order_id
        else:
            current = str(uuid7()) if state == "replaced" else request.client_order_id
            params["child_client_order_ids"] = [current]
        _, plan_id = await wallet_case.primary.insert_execution_plan(
            {
                "plan_type": plan_type,
                "created_via": "api",
                "instrument_public_id": wallet_case.instrument_id,
                "exchange": "kraken",
                "mode": "live",
                "shard_key": row["shard_key"],
                "wallet_public_id": request.wallet_public_id,
                "total_quantity": request.amount,
                "side": "buy",
                "params": params,
                "status": "armed" if state == "initial" else "active",
                "created_at": now,
                "session_id": str(uuid7()),
                "sequence_id": 1,
                "timestamp": now,
            }
        )
    row["plan_public_id"] = plan_id
    await insert_wallet_admitted_command(wallet_case.primary, row)
    return plan_id


@pytest.mark.parametrize(
    ("plan_type", "state", "send"),
    [
        ("bracket", "current", True),
        ("trailing_stop", "legacy", True),
        ("bracket", "cancel_requested", False),
        ("trailing_stop", "replaced", False),
        ("bracket", "missing", False),
        ("bracket", "unowned", False),
        ("trailing_stop", "initial", True),
        ("manual_once", "cancel_requested", True),
    ],
)
async def test_protective_replacement_rechecks_its_plan_before_send(
    wallet_case: WalletCase, plan_type: str, state: str, send: bool
) -> None:
    """Fence a replacement's first venue send against its latest parent revision.

    Given: A durable reduce-only command and a current, changed or absent parent.
    When: The already queued command reaches the wallet send boundary.
    Then: A replacement needs the exact active child link before it can record
        a send claim. Initial protective children and other plan types keep
        their ordinary send behavior.
    """
    await wallet_case.observation("0", long="1")
    request = _margin(wallet_case.request(0.2, OrderSideEnum.SELL), 2)
    plan_id = await _store_protective_send_candidate(wallet_case, request, plan_type, state)
    if state == "cancel_requested":
        assert plan_id is not None
        now = datetime.now(UTC)
        cancel = await wallet_case.primary.claim_execution_plan_cancel(
            plan_id, None, now, str(uuid7()), 2, now
        )
        assert cancel["outcome"] == "claimed"
    if send:
        await wallet_case.gate().submit(request)
        assert wallet_case.venue.sent().client_order_id == request.client_order_id
    else:
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT):
            await wallet_case.gate().submit(request)
        wallet_case.venue.create_order.assert_not_awaited()
    facts = await wallet_case.facts(request.client_order_id)
    assert ("started" in facts) is send


@pytest.mark.parametrize("first", ["working", "unknown", "foreign"])
@pytest.mark.parametrize("leverage", [None, 2])
async def test_second_exit_cannot_sell_more_than_is_held(
    wallet_case: WalletCase, first: str, leverage: int | None
) -> None:
    """Subtract working and unsettled exits from the covered quantity.

    Given: 0.2 held and an earlier exit of 0.15 that rests, is unknown or came from elsewhere.
    When: A second exit of 0.1 reaches the send boundary, and then one of 0.05.
    Then: The first would oversell and is refused; the second is covered and is sent.
    """
    create = wallet_case.venue.create_order
    await wallet_case.observation("0" if leverage else "0.2", long="0.2" if leverage else "0")
    earlier = _margin(wallet_case.request(0.15, OrderSideEnum.SELL), leverage)
    if first == "foreign":
        wallet_case.venue.open["OTHER"] = raw_order(earlier) | {"cl_ord_id": None}
        await wallet_case.gate().refresh()
    else:
        await wallet_case.command(earlier)
        create.side_effect = TimeoutError if first == "unknown" else None
        with contextlib.suppress(TimeoutError):
            await wallet_case.gate().submit(earlier)
        create.side_effect = None
    sent = create.await_count
    oversell = _margin(wallet_case.request(0.1, OrderSideEnum.SELL), leverage)
    if first == "foreign":
        command_id = await wallet_case.command(oversell)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXIT_CONTESTED):
            await wallet_case.gate().submit(oversell)
        await wallet_case.primary.update_trade_command_status(
            public_id=command_id,
            new_status="failed",
            bus_time=datetime.now(UTC),
            session_id=str(uuid7()),
            sequence_id=2,
        )
        await wallet_case.gate().refresh()
        assert await wallet_case.facts(oversell.client_order_id) == {"closed"}
    else:
        with pytest.raises(CapsViolationError, match=REFUSAL_CODE):
            await wallet_case.command(oversell)
        async with wallet_case.primary.session() as session:
            assert (
                await session.get(
                    LiveWalletReservation,
                    (wallet_case.credential.wallet_public_id, oversell.client_order_id),
                )
                is None
            )
    assert create.await_count == sent
    covered = _margin(wallet_case.request(0.05, OrderSideEnum.SELL), leverage)
    await wallet_case.command(covered)
    await wallet_case.gate().submit(covered)
    assert create.await_count == sent + 1


@pytest.mark.parametrize("leverage", [None, 2])
async def test_partly_filled_exit_claims_the_full_sent_quantity(
    wallet_case: WalletCase, leverage: int | None
) -> None:
    """Hold back an exit that fits only if a working sibling's partial fill is deducted.

    Given: A working sale of 0.6, a partial fill of 0.3 and a held balance of 0.7.
    When: Another sale of 0.4 reaches the send boundary.
    Then: The new sale is refused because the sibling still claims the full 0.6.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    await wallet_case.set_value(LIVE_WALLET_MAX_EXPOSURE_EUR, "500")
    await wallet_case.observation("0" if leverage else "1", long="1" if leverage else "0")
    sibling = _margin(wallet_case.request(0.6, OrderSideEnum.SELL), leverage)
    txid = await wallet_case.place(sibling)
    stop_exit = _margin(wallet_case.request(0.4, OrderSideEnum.SELL), leverage)
    await wallet_case.command(stop_exit)
    wallet_case.venue.open[txid]["vol_exec"] = "0.3"
    await wallet_case.observation("0" if leverage else "0.7", long="0.7" if leverage else "0")
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXIT_CONTESTED):
        await wallet_case.gate().submit(stop_exit)
    wallet_case.venue.create_order.assert_awaited_once()


async def _record_executions(
    wallet_case: WalletCase,
    client_id: str,
    fills: Sequence[str],
    cumulative: str | None,
    *,
    instrument: str = _PAIR,
) -> None:
    """Store the durable fill events and terminal event of one ended order.

    A fill written as ``0.3=E1`` carries the execution id ``E1``.
    """
    now = datetime.now(UTC)
    rows: list[tuple[str, str | None, str, str | None]] = [
        ("fill_observed", size, exec_id, None)
        for size, _, exec_id in (fill.partition("=") for fill in fills)
    ]
    rows.append(("order_terminal", None, "", cumulative))
    async with wallet_case.primary.session() as session:
        for event_type, size, exec_id, total in rows:
            session.add(
                VenueEvent(
                    exec_id=exec_id or None,
                    event_type=event_type,
                    shard_key=f"kraken.{instrument}.live",
                    exchange="kraken",
                    instrument=instrument,
                    mode="live",
                    side="sell",
                    client_order_id=client_id,
                    fill_size=None if size is None else float(size),
                    fill_price=100.0 if event_type == "fill_observed" else None,
                    cum_fill_size=None if total is None else float(total),
                    wallet_public_id=wallet_case.credential.wallet_public_id,
                    received_at=now,
                    timestamp=now,
                    session_id=str(uuid7()),
                    sequence_id=1,
                )
            )
        await session.commit()


@dataclass(frozen=True)
class _EndedCase:
    """Durable events, Kraken's report and whether settlement can close the reservation."""

    fills: tuple[str, ...]
    cumulative: str | None
    reported: str
    closes: bool


@pytest.mark.parametrize(
    "case",
    [
        _EndedCase(("0.1=E1", "0.2=E2"), "0.3", "0.3", True),
        _EndedCase(("0.3=E1",), None, "0.3", True),
        _EndedCase((), None, "0", True),
        _EndedCase(("0.2=E1",), "0.3", "0.3", False),
        _EndedCase(("0.15=E1", "0.15=E1"), "0.3", "0.3", False),
        _EndedCase(("0.15", "0.15"), "0.3", "0.3", False),
        _EndedCase(("0.1=E1", "0.2=E2"), "0.3", "0.25", False),
        _EndedCase((), "0.1", "0", False),
    ],
)
async def test_ended_exit_keeps_its_claim_until_its_reservation_closes(
    wallet_case: WalletCase, case: _EndedCase
) -> None:
    """Require both agreeing snapshots and accounted fills to release an ended exit.

    Given: An ended sibling and durable fills that may or may not account for its report.
    When: An exit is attempted before and after the wallet takes an agreeing snapshot pair.
    Then: Only the combination of agreeing snapshots and accounted fills releases the claim.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
    await wallet_case.set_value(LIVE_WALLET_MAX_EXPOSURE_EUR, "500")
    await wallet_case.observation("1.3")
    sibling = wallet_case.request(0.6, OrderSideEnum.SELL)
    txid = await wallet_case.place(sibling)
    stop_exit = wallet_case.request(0.7, OrderSideEnum.SELL)
    await wallet_case.command(stop_exit)
    wallet_case.venue.finish(txid, case.reported, "canceled", record=False)
    await wallet_case.observation("0.7")
    await _record_executions(wallet_case, sibling.client_order_id, case.fills, case.cumulative)
    await wallet_case.refresh_after(120)
    assert "closed" not in await wallet_case.facts(sibling.client_order_id)
    wallet_case.venue.balances["XXBT"] = "0.71"
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXIT_CONTESTED):
        await wallet_case.gate().submit(stop_exit)
    await wallet_case.refresh_after(120)
    facts = await wallet_case.facts(sibling.client_order_id)
    assert ("closed" in facts) is case.closes
    if case.closes:
        await wallet_case.gate().submit(stop_exit)
        assert wallet_case.venue.sent().client_order_id == stop_exit.client_order_id
    else:
        assert "settled" not in facts
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXIT_CONTESTED):
            await wallet_case.gate().submit(stop_exit)


async def test_id_less_fill_contradicting_a_zero_total_keeps_the_claim(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep a sale that a partial fill shows was executed, though Kraken reports none.

    Given: A BTC-USD sale of 0.5 that left an id-less partial
        fill of 0.3 and was then reported cancelled with nothing executed.
    When: Two BTC-EUR sales of 0.5 are admitted with 1.5 BTC and the balance falls to one
        before the second send.
    Then: The first fits beside the BTC-USD sale, which still claims its 0.5.
        The second would sell the same BTC again and is refused.
    """
    await _add_pair(wallet_case, "BTC", "USD", 100.0)
    _fx(monkeypatch, wallet_case, 0.8)
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
    await wallet_case.set_value(LIVE_WALLET_MAX_EXPOSURE_EUR, "500")
    await wallet_case.observation("1.5")
    sibling = replace(wallet_case.request(0.5, OrderSideEnum.SELL), symbol="BTC-USD")
    txid = await wallet_case.place(sibling)
    await _record_executions(
        wallet_case, sibling.client_order_id, ("0.3",), None, instrument="BTC-USD"
    )
    wallet_case.venue.finish(txid, "0", "canceled")
    await _record_executions(wallet_case, sibling.client_order_id, (), "0", instrument="BTC-USD")
    await wallet_case.refresh_after(120)
    await wallet_case.refresh_after(120)
    assert "closed" not in await wallet_case.facts(sibling.client_order_id)
    part = wallet_case.request(0.5, OrderSideEnum.SELL)
    await wallet_case.command(part)
    await wallet_case.gate().submit(part)
    rest = wallet_case.request(0.5, OrderSideEnum.SELL)
    await wallet_case.command(rest)
    wallet_case.venue.balances["XXBT"] = "1"
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXIT_CONTESTED):
        await wallet_case.gate().submit(rest)


async def test_agreeing_balances_do_not_close_a_fill_the_events_disagree_with(
    wallet_case: WalletCase,
) -> None:
    """Keep a reservation whose durable fills exceed what Kraken reports.

    Given: A sale that Kraken reports with 0.3 executed, while two identified
        fill events show 0.6, and a balance that never changes.
    When: Reconciliation passes run long after the settlement delay.
    Then: The reservation never closes, and each pass logs an error.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    await wallet_case.observation("1")
    sibling = wallet_case.request(0.6, OrderSideEnum.SELL)
    txid = await wallet_case.place(sibling)
    wallet_case.venue.finish(txid, "0.3", "canceled", record=False)
    await _record_executions(wallet_case, sibling.client_order_id, ("0.3=E1", "0.3=E2"), "0.3")
    errors: list[str] = []
    sink = logger.add(errors.append, level="ERROR", format="{message}")
    try:
        for _ in range(4):
            await wallet_case.refresh_after(120)
    finally:
        logger.remove(sink)
    assert "closed" not in await wallet_case.facts(sibling.client_order_id)
    assert any("stays fully reserved" in error and "disagrees" in error for error in errors)


@pytest.mark.parametrize("during_close", [False, True])
async def test_delayed_fill_blocks_wallet_send_after_automatic_close(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, during_close: bool
) -> None:
    """Restore the full sibling claim once contradictory evidence arrives.

    Given: A zero-fill terminal report and agreeing snapshots.
    When: A late execution becomes visible during or after the automatic close.
    Then: The sibling keeps its full claim and the proposed exit cannot send.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
    await wallet_case.set_value(LIVE_WALLET_MAX_EXPOSURE_EUR, "500")
    await wallet_case.observation("1.5")
    sibling = wallet_case.request(0.6, OrderSideEnum.SELL)
    txid = await wallet_case.place(sibling)
    wallet_case.venue.finish(txid, "0", "canceled", record=False)
    exit_order = wallet_case.request(0.9, OrderSideEnum.SELL)
    await wallet_case.command(exit_order)
    wallet_case.venue.balances["XXBT"] = "1"
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(120)
    late_fill = halt_event(sibling.client_order_id, side="sell", size=0.1)
    late_fill.instrument = sibling.symbol
    late_fill.wallet_public_id = sibling.wallet_public_id
    close_withheld = live_wallet_reconciliation._close_withheld

    async def evidence_arrives_during_close(
        store: LiveWalletStore, client_id: str, reservation: WalletReservation
    ) -> bool:
        """Model evidence visible after settlement's last proof read."""
        withheld = await close_withheld(store, client_id, reservation)
        assert not withheld
        store.session.add(late_fill)
        return withheld

    if during_close:
        monkeypatch.setattr(
            live_wallet_reconciliation, "_close_withheld", evidence_arrives_during_close
        )
    await wallet_case.refresh_after(11)
    assert "closed" in await wallet_case.facts(sibling.client_order_id)
    if not during_close:
        await add_rows(wallet_case.primary, late_fill)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXIT_CONTESTED):
        await wallet_case.gate().submit(exit_order)
    assert await wallet_case.facts(exit_order.client_order_id) == set()
    wallet_case.venue.create_order.assert_awaited_once()


async def test_short_cover_uses_each_unit_once(wallet_case: WalletCase) -> None:
    """Apply the exit rule to buys that close a margin short.

    Given: A short of 0.2 in a full wallet.
    When: Two leveraged reduce-only buys of 0.2 follow each other.
    Then: The first is sent and the second is refused as new exposure.
    """
    await wallet_case.observation("0.8", short="0.2")
    cover = _margin(wallet_case.request(0.2), 2)
    await wallet_case.command(cover)
    await wallet_case.gate().submit(cover)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(_margin(wallet_case.request(0.2), 2))


async def test_cash_and_margin_do_not_cover_each_other(wallet_case: WalletCase) -> None:
    """Keep cash and margin as different products.

    Given: A full wallet that holds spot and a margin short.
    When: A cash buy and a leveraged sell are proposed.
    Then: Neither counts as an exit, so both exceed the cap.
    """
    await wallet_case.observation("0.6", short="0.4")
    for request in (
        wallet_case.request(0.1),
        replace(wallet_case.request(0.1, OrderSideEnum.SELL), leverage=2),
    ):
        with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
            await wallet_case.command(request)


def test_selling_the_settlement_currency_is_not_an_exit() -> None:
    """Treat EUR-USD as a trade in dollars.

    Given: Cash orders on a pair whose base is the settlement currency.
    When: The order names the holding it reduces and the asset that shows its fill.
    Then: Neither side reduces anything and the dollar balance is the evidence.
    """
    for side in ("buy", "sell"):
        terms = WalletOrderTerms("EUR-USD", side, "market", Decimal(10), None, None)
        assert terms.reduces is None
        assert terms.asset == "USD"


async def test_foreign_order_counts_without_locking_the_wallet(wallet_case: WalletCase) -> None:
    """Count an order that has no reservation by its own remainder.

    Given: A partly filled order placed by hand, without a client ID.
    When: Snapper trades beside it and it is later cancelled.
    Then: Its remainder takes capacity while it rests and nothing needs repair afterwards.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    manual = wallet_case.request(0.5)
    wallet_case.venue.open["MANUAL"] = raw_order(manual, "0.1") | {"cl_ord_id": None}
    await wallet_case.observation("0.1")
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.51))
    del wallet_case.venue.open["MANUAL"]
    await wallet_case.gate().refresh()
    await wallet_case.require_room(0.9)


async def test_altered_venue_order_counts_twice(wallet_case: WalletCase) -> None:
    """Count a venue order that outgrew its reservation.

    Given: An order amended at Kraken to more than Snapper reserved.
    When: The wallet is valued.
    Then: The reservation and the venue order both count.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    wallet_case.venue.open[txid]["vol"] = "0.3"
    await wallet_case.gate().refresh()
    await wallet_case.require_room(0.5)


async def test_market_order_survives_an_uptick_that_fits(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Judge the total on the new mark instead of refusing any increase.

    Given: Two market buys reserved at 100 EUR per coin.
    When: The mark rises to 110 and then far enough to break the cap.
    Then: The first is sent and the second is refused.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    await wallet_case.observation("0.5")
    orders = [
        replace(request, type=ExchangeOrderTypeEnum.MARKET, price=None)
        for request in (wallet_case.request(0.18), await wallet_case.other_buy(0.18))
    ]
    for order in orders:
        await wallet_case.command(order)
    _mark(monkeypatch, wallet_case, 110.0)
    await wallet_case.gate().submit(orders[0])
    assert wallet_case.venue.sent().client_order_id == orders[0].client_order_id
    _mark(monkeypatch, wallet_case, 120.0)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.gate().submit(orders[1])
    wallet_case.venue.create_order.assert_awaited_once()


async def test_rounded_quantity_is_what_is_reserved_and_settled(wallet_case: WalletCase) -> None:
    """Keep one quantity from the claim to the final report.

    Given: A command whose quantity Kraken's precision rounds down.
    When: It is sent, fills in full and settles.
    Then: The request, the claim and the report all carry the rounded quantity.
    """
    request = wallet_case.request(0.123456789)
    await wallet_case.observation("0")
    txid = await wallet_case.place(request)
    assert wallet_case.venue.sent().amount == 0.12345
    async with wallet_case.primary.live_wallet_writer(request.wallet_public_id) as session:
        store = await LiveWalletStore.open(session, request.wallet_public_id)
        assert (await store.reservations())[request.client_order_id].counted == Decimal("0.12345")
    wallet_case.venue.finish(txid, "0.12345")
    wallet_case.venue.balances["XXBT"] = "0.12345"
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(70)
    await wallet_case.refresh_after(30)
    assert "closed" in await wallet_case.facts(request.client_order_id)


async def _require_new_budget(case: WalletCase, account: str) -> None:
    """A usable wallet still needs its own seal, both at reservation and at claim."""
    with pytest.raises(CapsViolationError, match="live_loss_anchor_missing"):
        await case.command(case.request(0.1))
    with pytest.raises(LiveSubmitRefusalError, match="live_loss_anchor_missing"):
        await case.gate().submit(case.request(0.1), probe=True)
    await seed_loss_anchor(case.primary, case.credential.wallet_public_id, account_id=account)
    assert await case.command(await case.other_buy(0.1, "SOL"))


async def test_existing_duplicate_wallet_is_refused_until_the_first_retires(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Let one Kraken account back one live wallet.

    Given: Two live wallets whose different API keys belong to the same account.
    When: The second arms and submits, and later the first wallet loses its credential.
    Then: The second is refused while the first is live or has an unsettled order, then works.
    """

    async def credential_until(known_to: datetime) -> None:
        """Close or reopen the first wallet's credential."""
        async with wallet_case.primary.session() as session:
            await session.execute(
                update(WalletCredential)
                .where(WalletCredential.public_id == wallet_case.credential.public_id)
                .values(known_to=known_to)
            )
            await session.commit()

    twin = replace(
        wallet_case,
        credential=await _add_wallet(wallet_case.primary, "twin"),
        client=wallet_case.venue.client(monkeypatch),
    )
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    await twin.gate().refresh()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await twin.command(twin.request(0.1))
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await twin.gate().submit(twin.request(0.1), probe=True)
    await wallet_case.gate().refresh()
    assert await wallet_case.command(await wallet_case.other_buy(0.1))
    await credential_until(datetime.now(UTC))
    await twin.gate().refresh()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await twin.command(twin.request(0.1))
    await credential_until(KNOWN_TO_MAX)
    wallet_case.venue.finish(txid, "0", "canceled")
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(70)
    await wallet_case.refresh_after(11)
    await credential_until(datetime.now(UTC))
    await twin.gate().refresh()
    await _require_new_budget(twin, ACCOUNT_A)


async def _rotate_credential(case: WalletCase) -> CredentialVersion:
    """Close the loaded credential and insert its next revision."""
    rotated = replace(case.credential, timestamp=datetime.now(UTC))
    async with case.primary.session() as session:
        await session.execute(
            update(WalletCredential)
            .where(WalletCredential.public_id == rotated.public_id)
            .values(known_to=rotated.timestamp)
        )
        session.add(
            WalletCredential(
                public_id=rotated.public_id,
                wallet_public_id=rotated.wallet_public_id,
                exchange=rotated.exchange,
                credential_type=rotated.credential_type,
                encrypted_payload="rotated fixture",
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=rotated.timestamp,
            )
        )
        await session.commit()
    return rotated


async def test_running_executor_refuses_rotated_credential(wallet_case: WalletCase) -> None:
    """Require the running executor to restart on a same-account rotation.

    Given: The executor loaded a revision and a live order has reserved capacity.
    When: The credential rotates before the executor claims the send.
    Then: The old executor refuses and no order reaches Kraken.
    """
    executor = _wallet_executor(wallet_case)
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await wallet_case.command(request)
    await _rotate_credential(wallet_case)
    with pytest.raises(LiveSubmitRefusalError, match="Restart the executor"):
        await executor._place_wallet_checked_order(wallet_case.client, request)
    assert not await wallet_case.facts(request.client_order_id)
    wallet_case.venue.create_order.assert_not_awaited()


async def test_rotated_executor_resends_and_can_cancel(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the original client available for cancels even with a stalled pager.

    Given: The loaded credential rotates after the executor sends an order.
    When: The stale executor refreshes twice and processes a cancel from the stop sweep.
    Then: Both refreshes send the safety notice without holding up refresh or cancellation.
    """
    executor = _wallet_executor(wallet_case)
    send_started = asyncio.Event()
    send_allowed = asyncio.Event()

    async def slow_send(_topic: str, _notice: LiveWalletSafetyPage, *, flags: int) -> None:
        """Hold the notification transport until after cancellation."""
        send_started.set()
        await send_allowed.wait()

    publisher = MagicMock(tracker=SequenceTracker(), send=AsyncMock(side_effect=slow_send))
    executor.msg_publisher = publisher
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    command_id = await wallet_case.command(request)
    placed = await executor._place_wallet_checked_order(wallet_case.client, request)
    await wallet_case.primary.update_trade_command_status(
        command_id, "accepted", datetime.now(UTC), str(uuid7()), 1, exchange_order_id=placed.id
    )
    await _rotate_credential(wallet_case)
    wallet_case.venue.calls.clear()
    await executor._refresh_kraken_wallet_exposure()
    await send_started.wait()
    await executor._refresh_kraken_wallet_exposure()
    assert wallet_case.venue.calls == []
    await _cancel_stopped_wallet_order(wallet_case, executor, request, placed.id, monkeypatch)
    send_allowed.set()
    await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    assert publisher.send.await_count == 2
    topic, page = publisher.send.await_args.args
    assert topic == LIVE_WALLET_SAFETY_TOPIC
    assert page.wallet_public_id == request.wallet_public_id and page.client_order_id is None


async def _dispatch_wallet_cancel(
    executor: KrakenOrderExecutor,
    request: ExchangeOrderRequest,
    venue_id: str,
    command_public_id: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Dispatch one durable cancel command through the still-loaded Kraken client."""
    client = executor.exchange_client
    cancel_order = AsyncMock()
    monkeypatch.setattr(client, "cancel_order", cancel_order)
    monkeypatch.setattr(executor, "_handle_cancel_result", AsyncMock())
    tracker = SequenceTracker()
    await executor._process_cancel(
        OrderCancelData(
            sequence_id=1,
            timestamp=datetime.now(UTC),
            session_id=tracker.session_id,
            public_id=str(uuid7()),
            exchange="kraken",
            instrument=request.symbol,
            exchange_order_id=venue_id,
            client_order_id=request.client_order_id,
            wallet_public_id=request.wallet_public_id,
            command_public_id=command_public_id,
        )
    )
    cancel_order.assert_awaited_once_with(venue_id, request.symbol)


async def _cancel_stopped_wallet_order(
    wallet_case: WalletCase,
    executor: KrakenOrderExecutor,
    request: ExchangeOrderRequest,
    venue_id: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Dispatch the stop sweep's durable cancel through the still-loaded client."""
    await _stop(wallet_case.rival)
    report = await sweep_live_halt(wallet_case.rival, LiveHaltActor("system", "test", "system"))
    (result,) = report.results
    assert result.outcome == "requested" and result.cancel_command_public_id is not None
    await _dispatch_wallet_cancel(
        executor, request, venue_id, result.cancel_command_public_id, monkeypatch
    )


async def _cancel_kept_wallet_order(
    wallet_case: WalletCase,
    executor: KrakenOrderExecutor,
    request: ExchangeOrderRequest,
    venue_id: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the stop sweep keeps a proven close and an explicit cancel still executes."""
    await _stop(wallet_case.rival)
    report = await sweep_live_halt(wallet_case.rival, LiveHaltActor("system", "test", "system"))
    assert not report.results
    now = datetime.now(UTC)
    tracker = SequenceTracker()
    cancel_row: TradeCommandInsertRow = {
        "command_type": "cancel",
        "shard_key": f"kraken.{request.symbol}.live",
        "exchange": "kraken",
        "instrument": request.symbol,
        "mode": "live",
        "strategy_id": "manual-cancel",
        "client_order_id": request.client_order_id,
        "venue_client_id": request.client_order_id,
        "exchange_order_id": venue_id,
        "side": request.side.value,
        "order_type": request.type.value,
        "quantity": request.amount,
        "price": request.price,
        "status": "created",
        "created_at": now,
        "correlation_id": str(uuid7()),
        "session_id": tracker.session_id,
        "sequence_id": tracker.next_sequence("cancel"),
        "timestamp": now,
        "wallet_public_id": request.wallet_public_id,
        "operator_public_id": None,
        "source_surface": "rest",
    }
    _, cancel_public_id = await wallet_case.primary.insert_trade_command(cancel_row, ownership=None)
    await _dispatch_wallet_cancel(executor, request, venue_id, cancel_public_id, monkeypatch)


async def test_report_read_during_rotation_leaves_order_reserved(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Discard a terminal report read during a credential rotation.

    Given: A filled order and a client whose credential rotates during the report lookup.
    When: The old client tries to store the report or release the reservation.
    Then: The report is discarded and the release is refused before a fresh venue read.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    txid = await wallet_case.place(request)
    wallet_case.venue.finish(txid, "0.2")
    read_report = wallet_case.client.read_wallet_order_report

    async def rotate_before_return(client_id: str) -> WalletOrderReport | None:
        """Rotate after obtaining the old client's answer."""
        report = await read_report(client_id)
        await _rotate_credential(wallet_case)
        return report

    monkeypatch.setattr(wallet_case.client, "read_wallet_order_report", rotate_before_return)
    await wallet_case.gate().refresh()
    assert await wallet_case.facts(request.client_order_id) == {"started"}
    wallet_case.venue.calls.clear()
    async with wallet_case.primary.live_wallet_writer(request.wallet_public_id) as session:
        with pytest.raises(WalletReleaseRefusedError, match="Restart the executor"):
            await wallet_case.gate().release(session, request.client_order_id)
    assert wallet_case.venue.calls == []


async def test_probe_refuses_rotation_even_when_alert_handoff_fails(
    wallet_case: WalletCase,
) -> None:
    """Keep the credential refusal independent of notification scheduling.

    Given: A direct wallet probe with a stale loaded revision and a broken alert handoff.
    When: It claims its send.
    Then: The credential refusal surfaces and no order reaches Kraken.
    """
    await _rotate_credential(wallet_case)
    handoff = MagicMock(side_effect=RuntimeError("cannot schedule"))
    gate = replace(wallet_case.gate(), on_safety_issue=handoff)
    with pytest.raises(LiveSubmitRefusalError, match="Restart the executor"):
        await gate.submit(wallet_case.request(0.2), probe=True)
    handoff.assert_called_once_with(WalletSafetyIssue())
    wallet_case.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("order_id", [None, "probe-reservation"])
async def test_executor_contains_wallet_page_transport_errors(
    wallet_case: WalletCase, order_id: str | None
) -> None:
    """Keep transport failures isolated and let a failed page be attempted again.

    Given: The notify transport throws during a wallet page.
    When: The executor's detached publisher task finishes.
    Then: The task succeeds from the executor's perspective and the page can retry.
    """
    executor = _wallet_executor(wallet_case)
    send = AsyncMock(side_effect=[RuntimeError("bus down"), None])
    executor.msg_publisher = MagicMock(tracker=SequenceTracker(), send=send)
    for _ in range(2):
        executor._schedule_wallet_safety_page(WalletSafetyIssue(order_id))
        await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    assert send.await_count == 2


@pytest.mark.parametrize("order_id", [None, "probe-reservation"])
async def test_notify_persists_one_wallet_safety_page(
    wallet_case: WalletCase, order_id: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Route and persist executor safety pages through the notify sidecar.

    Given: Notify misses the first notice, and lookup and persistence each fail once.
    When: The sidecar dispatches the notices.
    Then: The sidecar stays up and each recipient sees one safety-critical alert.
    """
    repo = wallet_case.primary
    recipients = [str(uuid7()), str(uuid7())]
    lookup = AsyncMock(
        side_effect=[RuntimeError("recipient database unavailable"), *[recipients] * 5]
    )
    monkeypatch.setattr(repo, "list_users_with_permission", lookup)
    insert = repo.insert_alert_event_if_dedup_absent

    async def insert_after_failure(
        row: AlertEventInsertRow, deliveries: list[AlertDeliveryInsertRow]
    ) -> str | None:
        """Leave the first recipient's failed write eligible for a resend."""
        if write.await_count == 1:
            raise RuntimeError("alert database unavailable")
        return await insert(row, deliveries)

    write = AsyncMock(side_effect=insert_after_failure)
    monkeypatch.setattr(repo, "insert_alert_event_if_dedup_absent", write)
    tracker = SequenceTracker()
    send = AsyncMock()
    sidecar = NotifySidecar(
        MagicMock(), repo, None, "", tracker, MagicMock(send=send, tracker=tracker)
    )
    executor = _wallet_executor(wallet_case)
    publisher = MagicMock(tracker=SequenceTracker(), send=AsyncMock())
    executor.msg_publisher = publisher
    await _rotate_credential(wallet_case)
    await _send_wallet_notice(executor, order_id)
    publisher.send.assert_awaited_once()
    lookup.assert_not_awaited()

    async def forward(topic: str, notice: LiveWalletSafetyPage, *, flags: int) -> None:
        """Deliver a resent notice now that notify has subscribed."""
        await sidecar._dispatch(topic, notice.publish_to(topic), datetime.now(UTC))

    await sidecar._dispatch(LIVE_WALLET_SAFETY_TOPIC, b"{}", datetime.now(UTC))
    topic, missed_notice = publisher.send.await_args.args
    await forward(topic, missed_notice, flags=0)
    send.assert_not_awaited()
    async with repo.session() as session:
        assert not list(await session.scalars(select(AlertEvent)))
    publisher.send.side_effect = forward
    await _send_wallet_notice(executor, order_id)
    send.assert_awaited_once()
    for _ in range(4):
        await _send_wallet_notice(executor, order_id)
    assert lookup.await_count == 6 and send.await_count == 2
    async with repo.session() as session:
        alerts = list(await session.scalars(select(AlertEvent)))
    assert {alert.user_public_id for alert in alerts} == set(recipients)
    assert len(alerts) == 2
    assert all(alert.is_safety_critical for alert in alerts)
    assert all((order_id or "Restart the Kraken executor") in alert.body for alert in alerts)


async def _send_wallet_notice(executor: KrakenOrderExecutor, order_id: str | None) -> None:
    """Resend a stale credential or an order ID notice and drain detached bus writes."""
    if order_id is None:
        await executor._refresh_kraken_wallet_exposure()
    else:
        executor._schedule_wallet_safety_page(WalletSafetyIssue(order_id))
    await asyncio.gather(*executor._portfolio_drift_notification_tasks)


@pytest.mark.parametrize("refresh_fails", [False, True])
async def test_order_reconciliation_failure_does_not_skip_wallet_refresh(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, refresh_fails: bool
) -> None:
    """Keep the wallet current through an unrelated periodic REST failure.

    Given: The executor's open-order read fails.
    When: It runs a reconciliation cycle.
    Then: The wallet still observes the account and the same error reaches the caller.
    """
    executor = _wallet_executor(wallet_case)
    error = RuntimeError("open orders unavailable")
    refresh = AsyncMock(side_effect=TimeoutError("wallet") if refresh_fails else None)
    if refresh_fails:
        monkeypatch.setattr(KrakenWalletAdmission, "refresh", refresh)
    monkeypatch.setattr(wallet_case.client, "get_orders", AsyncMock(side_effect=error))
    with pytest.raises(RuntimeError) as caught:
        await executor._reconcile_with_exchange_unlocked()
    assert caught.value is error
    if refresh_fails:
        refresh.assert_awaited_once()
    else:
        assert "Balance" in wallet_case.venue.calls


async def test_key_rotation_keeps_the_wallet_working(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Follow the account instead of the API key.

    Given: An unsettled order and a new API key of the same Kraken account.
    When: The executor restarts with the new credential.
    Then: The wallet trades at once and the old order settles.
    """
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    rotated = replace(
        wallet_case,
        credential=await _rotate_credential(wallet_case),
        client=wallet_case.venue.client(monkeypatch),
    )
    await rotated.place(await rotated.other_buy(0.1))
    rotated.venue.finish(txid, "0.2")
    rotated.venue.balances["XXBT"] = "0.2"
    await rotated.refresh_after(11)
    await rotated.refresh_after(70)
    await rotated.refresh_after(30)
    assert "closed" in await rotated.facts(client_id)


async def test_account_change_is_refused_while_orders_are_unresolved(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep a wallet on its account until every order there is resolved.

    Given: An unsettled order and a credential that now points to another Kraken account.
    When: The wallet arms on the new account, returns to the old one, settles and changes again.
    Then: The new account is refused while the order counts, and accepted afterwards.
    """
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    other = KrakenAccount(iban=ACCOUNT_B)
    moved = replace(wallet_case, venue=other, client=other.client(monkeypatch))
    await moved.refresh_after(200)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await moved.command(moved.request(0.1))
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await moved.gate().submit(moved.request(0.1), probe=True)
    assert await wallet_case.facts(client_id) == {"started"}
    wallet_case.venue.finish(txid, "0.2")
    for seconds in (1, 70, 30):
        await wallet_case.refresh_after(seconds)
    assert "closed" in await wallet_case.facts(client_id)
    await moved.gate().refresh()
    await _require_new_budget(moved, ACCOUNT_B)


async def test_lost_account_is_released_only_by_an_explicit_override(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Let the owner leave an account that can no longer be read.

    Given: An unsettled order of an old account and a key of a new one.
    When: The operator releases it early, without the override, and with it. The override is also
        tried on an order of the current account.
    Then: Only the late, explicit override works, and the wallet then arms on the new account.
    """
    await wallet_case.observation("0")
    await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    other = KrakenAccount(iban=ACCOUNT_B)
    moved = replace(wallet_case, venue=other, client=other.client(monkeypatch))
    async with wallet_case.primary.live_wallet_writer(moved.gate()._wallet_id) as session:
        with pytest.raises(WalletReleaseRefusedError, match="has not passed"):
            await moved.gate().release(session, client_id, account_lost=True)
        _Clock.offset += timedelta(seconds=100)
        with pytest.raises(WalletReleaseRefusedError, match="another Kraken account"):
            await moved.gate().release(session, client_id)
        with pytest.raises(WalletReleaseRefusedError, match="does not belong to another"):
            await wallet_case.gate().release(session, client_id, account_lost=True)
        evidence = await moved.gate().release(session, client_id, account_lost=True)
        await session.commit()
    assert evidence == {"basis": "operator", "venue": "account_unreachable"}
    await moved.gate().refresh()
    await _require_new_budget(moved, ACCOUNT_B)


@pytest.mark.parametrize("iban", [None, "DE89370400440532013000", "aa11 n84g wow6 wq7z"])
async def test_unidentified_account_refuses(wallet_case: WalletCase, iban: object) -> None:
    """Refuse live orders when Kraken does not name the account.

    Given: An API key answer without a valid internal account identifier.
    When: The wallet takes a snapshot.
    Then: There is no snapshot and no order is admitted.
    """
    wallet_case.venue.iban = iban
    await wallet_case.observation("0")
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.1))


@pytest.mark.parametrize("stuck", ["no_quantity", "oversized_quantity", "vanished", "unsent"])
async def test_operator_releases_a_dead_order(wallet_case: WalletCase, stuck: str) -> None:
    """Release what Kraken no longer works on and cannot settle by itself.

    Given: A report with unusable quantity, an order Kraken lost, or a queued command.
    When: The operator releases it after the settlement delay.
    Then: The reservation closes with Kraken's evidence, and a queued command cannot be sent.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    unusable = stuck in {"no_quantity", "oversized_quantity"}
    if stuck == "unsent":
        await wallet_case.command(request)
    else:
        txid = await wallet_case.place(request)
        if unusable:
            wallet_case.venue.finish(txid, None if stuck == "no_quantity" else "0.3")
            wallet_case.venue.closed[txid]["vol"] = "0.3"
            await wallet_case.refresh_after(100)
            async with wallet_case.primary.live_wallet_writer(request.wallet_public_id) as session:
                with pytest.raises(WalletReleaseRefusedError, match="has not passed"):
                    await wallet_case.gate().release(session, request.client_order_id)
            assert await wallet_case.facts(request.client_order_id) == {
                "started",
                "unusable_report",
            }
            if stuck == "oversized_quantity":
                async with wallet_case.rival.session() as session:
                    conflicts = await contradicted_orders(session)
                assert [conflict.reported for conflict in conflicts] == [Decimal("0.3")]
            await wallet_case.refresh_after(31)
            await wallet_case.refresh_after(30)
        else:
            del wallet_case.venue.open[txid]
            _Clock.offset += timedelta(seconds=100)
    async with wallet_case.primary.live_wallet_writer(request.wallet_public_id) as session:
        evidence = await wallet_case.gate().release(session, request.client_order_id)
        await session.commit()
    expected = "terminal" if unusable else "absent"
    assert (evidence["basis"], evidence["venue"]) == ("operator", expected)
    assert "closed" in await wallet_case.facts(request.client_order_id)
    if stuck == "oversized_quantity":
        await wallet_case.refresh_after(11)
        await wallet_case.refresh_after(11)
        async with wallet_case.rival.session() as session:
            conflicts = await contradicted_orders(session)
        assert [conflict.reported for conflict in conflicts] == [Decimal("0.3")]
    with pytest.raises((LiveSubmitRefusalError, LiveWalletSubmitAlreadyStartedError)):
        await wallet_case.gate().submit(request)


@pytest.mark.parametrize(
    ("state", "error"),
    [
        ("open", "still shows the order open"),
        ("early", "has not passed"),
        ("unknown_id", "no such unreleased reservation"),
        ("other_account", "another Kraken account"),
        ("unreadable", "ClosedOrders"),
    ],
)
async def test_operator_release_is_refused_without_proof(
    wallet_case: WalletCase, state: str, error: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse a release that current evidence does not support.

    Given: An order that is open, recent, unknown, unreadable or on another account.
    When: The operator asks to release it.
    Then: The release is refused and the reservation stays.
    """
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    gate = wallet_case.gate()
    if state != "open":
        wallet_case.venue.finish(txid, "0.2")
    if state != "early":
        _Clock.offset += timedelta(seconds=100)
    if state == "unreadable":
        wallet_case.venue.failing = {"ClosedOrders"}
    if state == "other_account":
        gate = replace(gate, client=KrakenAccount(iban=ACCOUNT_B).client(monkeypatch))
    async with wallet_case.primary.live_wallet_writer(gate._wallet_id) as session:
        with pytest.raises((WalletReleaseRefusedError, TimeoutError), match=error):
            await gate.release(session, "other" if state == "unknown_id" else client_id)
    expected = {"started", "terminal"} if state == "early" else {"started"}
    assert await wallet_case.facts(client_id) == expected


async def test_operator_release_waits_after_a_fresh_report(wallet_case: WalletCase) -> None:
    """Give a reported fill time to reach the positions before a release.

    Given: An old order whose terminal report has never been observed.
    When: The operator previews release, then tries twice with a delay between attempts.
    Then: Only the first real attempt saves the report, and the second releases it.
    """
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    _Clock.offset += timedelta(seconds=500)
    wallet_case.venue.finish(txid, "0.2")
    wallet_id = wallet_case.credential.wallet_public_id
    with pytest.raises(WalletReleaseRefusedError, match="has not passed"):
        async with wallet_case.primary.live_wallet_writer(wallet_id) as session:
            await wallet_case.gate().release(session, client_id, dry_run=True)
    assert await wallet_case.facts(client_id) == {"started"}
    with pytest.raises(WalletReleaseRefusedError, match="has not passed"):
        async with wallet_case.primary.live_wallet_writer(wallet_id) as session:
            await wallet_case.gate().release(session, client_id)
    assert await wallet_case.facts(client_id) == {"started", "terminal"}
    _Clock.offset += timedelta(seconds=61)
    async with wallet_case.primary.live_wallet_writer(wallet_id) as session:
        evidence = await wallet_case.gate().release(session, client_id)
        await session.commit()
    assert (evidence["exchange_id"], evidence["filled"]) == (txid, "0.2")
    assert "closed" in await wallet_case.facts(client_id)


async def test_late_unusable_report_keeps_polling_until_usable_terminal_arrives(
    wallet_case: WalletCase,
) -> None:
    """Keep checking a never-accepted order after a late unusable report until terminal arrives.

    Given: An order closed as ``never_accepted`` that later appears closed on
        Kraken with ``filled=None`` (recording ``accepted`` and ``unusable_report``).
    When: ``refresh()`` runs once while the report is unusable and again after
        Kraken supplies a usable executed quantity.
    Then: ``never_accepted_since`` keeps returning the order until the usable
        ``terminal`` fact lands, and stops returning it afterward.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    client_id = request.client_order_id
    await wallet_case.command(request)
    wallet_case.venue.create_order.side_effect = AmbiguousOrderSubmitError(
        client_id, "BTC-EUR", "lost"
    )
    with pytest.raises(AmbiguousOrderSubmitError):
        await wallet_case.gate().submit(request)
    await wallet_case.refresh_after(95)
    assert await wallet_case.facts(client_id) == {"started", "closed"}
    assert await wallet_case.venue_id(client_id) is None

    txid = wallet_case.venue.accept(wallet_case.venue.sent())
    wallet_case.venue.finish(txid, None, record=False)
    await wallet_case.refresh_after(11)
    assert await wallet_case.venue_id(client_id) == txid
    assert await wallet_case.facts(client_id) == {"started", "closed", "unusable_report"}
    async with wallet_case.rival.session() as session:
        inventory = LiveWalletStore(session, request.wallet_public_id)
        pending_late = await inventory.never_accepted_since(datetime(2000, 1, 1, tzinfo=UTC))
        assert client_id in pending_late

    wallet_case.venue.closed[txid]["vol_exec"] = "0.2"
    await wallet_case.refresh_after(11)
    assert await wallet_case.facts(client_id) == {
        "started",
        "closed",
        "unusable_report",
        "terminal",
    }
    async with wallet_case.rival.session() as session:
        inventory = LiveWalletStore(session, request.wallet_public_id)
        assert await inventory.never_accepted_since(datetime(2000, 1, 1, tzinfo=UTC)) == {}


@pytest.mark.parametrize("mode", ["ordinary", "account_lost"])
async def test_operator_releases_late_unusable_report_without_pk_collision(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Release a never-accepted order with a late unusable report via ``operator_release``.

    Given: An order closed as ``never_accepted`` that later receives an
        ``unusable_report`` (no ``terminal``), keeping its contradiction open.
    When: An operator releases it after the settlement delay (ordinary or
        ``account_lost`` on a replaced account), then tries a repeat release.
    Then: ``operator_release`` persists beside ``closed(never_accepted)`` with no
        PK collision, polling stops, repeat release is refused, and
        contradictions clear via snapshot confirmation or ``account_lost``.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    client_id = request.client_order_id
    wallet_id = request.wallet_public_id
    await wallet_case.command(request)
    wallet_case.venue.create_order.side_effect = AmbiguousOrderSubmitError(
        client_id, "BTC-EUR", "lost"
    )
    with pytest.raises(AmbiguousOrderSubmitError):
        await wallet_case.gate().submit(request)
    await wallet_case.refresh_after(95)
    assert await wallet_case.facts(client_id) == {"started", "closed"}

    txid = wallet_case.venue.accept(wallet_case.venue.sent())
    wallet_case.venue.finish(txid, None, record=False)
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(61)

    if mode == "account_lost":
        other = KrakenAccount(iban=ACCOUNT_B)
        gate = replace(wallet_case.gate(), client=other.client(monkeypatch))
        expected_venue = "account_unreachable"
        account_lost = True
    else:
        gate = wallet_case.gate()
        expected_venue = "terminal"
        account_lost = False

    async with wallet_case.primary.live_wallet_writer(wallet_id) as session:
        evidence = await gate.release(session, client_id, account_lost=account_lost)
        await session.commit()
    assert (evidence["basis"], evidence["venue"]) == ("operator", expected_venue)
    assert await wallet_case.venue_id(client_id) == txid
    assert await wallet_case.facts(client_id) == {
        "started",
        "closed",
        "unusable_report",
        OPERATOR_RELEASE_FACT,
    }

    async with wallet_case.primary.live_wallet_writer(wallet_id) as session:
        with pytest.raises(WalletReleaseRefusedError, match="no such unreleased reservation"):
            await gate.release(session, client_id, account_lost=account_lost)

    async with wallet_case.rival.session() as session:
        inventory = LiveWalletStore(session, wallet_id)
        assert await inventory.never_accepted_since(datetime(2000, 1, 1, tzinfo=UTC)) == {}
        releases = await operator_releases(session, wallet_id)
        assert [(item.client_id, confirmed) for item, confirmed in releases] == [
            (client_id, mode == "account_lost")
        ]
        if mode == "account_lost":
            assert await contradicted_orders(session) == []
        else:
            future_since = datetime.now(UTC) - timedelta(seconds=10)
            await session.execute(
                update(LiveWalletReservationFact)
                .where(
                    LiveWalletReservationFact.wallet_id == wallet_id,
                    LiveWalletReservationFact.client_id == client_id,
                    LiveWalletReservationFact.fact.in_(("closed", "unusable_report")),
                )
                .values(recorded_at=datetime.now(UTC) - timedelta(days=5))
            )
            await session.commit()
            assert [
                conflict.client_order_id
                for conflict in await contradicted_orders(session, since=future_since)
            ] == [client_id]
            await wallet_case.refresh_after(11)
            await wallet_case.refresh_after(11)
            async with wallet_case.rival.session() as check_session:
                confirmed_releases = await operator_releases(check_session, wallet_id)
                assert [(item.client_id, ok) for item, ok in confirmed_releases] == [
                    (client_id, True)
                ]


async def test_reservation_is_required_at_the_send_boundary(wallet_case: WalletCase) -> None:
    """Never send an order the wallet did not reserve.

    Given: A fresh snapshot and a request without a command.
    When: It reaches the gate, and then with terms beyond its reservation.
    Then: All are refused before the transport, and smaller terms are sent.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.gate().submit(request)
    await wallet_case.command(request)
    for changed in (
        replace(request, amount=0.2),
        replace(request, price=101.0),
        replace(request, side=OrderSideEnum.SELL),
        replace(request, leverage=2),
        replace(request, type=ExchangeOrderTypeEnum.MARKET, price=None),
        replace(request, wallet_public_id=str(uuid7())),
        replace(request, symbol=""),
    ):
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
            await wallet_case.gate().submit(changed)
    wallet_case.venue.create_order.assert_not_awaited()
    await wallet_case.gate().submit(replace(request, amount=0.05, price=99.0))
    assert wallet_case.venue.sent().amount == 0.05


@pytest.mark.parametrize("reserved", [True, False])
async def test_reduce_only_may_be_added_but_not_dropped_at_the_send(
    wallet_case: WalletCase, reserved: bool
) -> None:
    """Let the send narrow a margin order and never widen it.

    Given: A margin long and an opposite order reserved with or without reduce-only.
    When: The request reaches the gate with the other value.
    Then: Adding the flag is sent and dropping it is refused.
    """
    await wallet_case.observation("0", long="0.5")
    order = replace(wallet_case.request(0.2, OrderSideEnum.SELL), leverage=2, reduce_only=reserved)
    await wallet_case.command(order)
    changed = replace(order, reduce_only=not reserved)
    if reserved:
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
            await wallet_case.gate().submit(changed)
        wallet_case.venue.create_order.assert_not_awaited()
        return
    await wallet_case.gate().submit(changed)
    assert wallet_case.venue.sent().reduce_only


@pytest.mark.parametrize(
    ("mode", "reason"),
    [
        ("halted", "live_trading_mode_blocks_submit"),
        ("unrecognized", LIVE_WALLET_EXPOSURE_UNVERIFIABLE),
    ],
)
async def test_unavailable_or_halted_mode_rolls_the_claim_back(
    wallet_case: WalletCase, mode: str, reason: str
) -> None:
    """Read the trading mode in the claim's own transaction.

    Given: A reserved order and a blocked or invalid mode.
    When: The order reaches the send boundary, and later the mode is enabled again.
    Then: The first attempt leaves no claim, so the second one can send.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0")
    await wallet_case.command(request)
    await wallet_case.set_value("live_trading_mode", mode)
    with pytest.raises(LiveSubmitRefusalError, match=reason):
        await wallet_case.gate().submit(request)
    assert await wallet_case.facts(request.client_order_id) == set()
    await wallet_case.set_value("live_trading_mode", "enabled")
    await wallet_case.gate().submit(request)
    wallet_case.venue.create_order.assert_awaited_once()


async def test_executor_durably_records_wallet_refusal(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Record the final wallet refusal before publishing the failed order.

    Given: A durably reserved order and later excess exposure.
    When: The Kraken executor attempts its final submit.
    Then: The exact refusal is persisted and the request never reaches Kraken.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8")
    await wallet_case.command(request)
    wallet_case.venue.balances["XXBT"] = "0.9"
    executor = _wallet_executor(wallet_case)
    monkeypatch.setattr(executor, "_refuse_before_live_submit", AsyncMock(return_value=False))
    monkeypatch.setattr(executor, "_require_final_live_notional", AsyncMock())
    monkeypatch.setattr(executor, "_publish_order_status", AsyncMock(return_value=True))
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    await executor._process_order(order_request_from_command(command))
    stored = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    expected = LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
    assert stored is not None and (stored["status"], stored["last_error"]) == ("failed", expected)
    events = await wallet_case.primary.get_order_lifecycle_events([request.client_order_id])
    assert [(entry["event_type"], entry["error"]) for entry in events] == [
        ("order_interlock_blocked", expected)
    ]
    wallet_case.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("quantity_fields", [{"cum_qty": 0.0}, {}], ids=["zero", "absent"])
async def test_kraken_websocket_terminal_cumulative_is_recoverable(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, quantity_fields: JsonObject
) -> None:
    """Recover a terminal statement independently of the executor's pending state.

    Given: A Kraken websocket cancellation that states zero or omits cumulative quantity.
    When: The running executor ingests the update and the ledger is read independently.
    Then: The recovered cumulative retains the original distinction.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    txid = await wallet_case.place(request)
    executor = _wallet_executor(wallet_case)
    monkeypatch.setattr(executor, "_publish_order_status", AsyncMock(return_value=True))
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    executor.pending_orders[request.client_order_id] = PendingOrderState(
        request=order_request_from_command(command)
    )
    executor.client_by_exchange[txid] = request.client_order_id
    await wallet_case.client._handle_executions_data(
        {
            "data": [
                {
                    "order_id": txid,
                    "exec_type": "canceled",
                    "order_status": "canceled",
                    "symbol": "BTC/EUR",
                    "side": "buy",
                    "order_type": "limit",
                    "timestamp": datetime.now(UTC).isoformat(),
                    "last_qty": 0,
                    "cum_cost": 0,
                    **quantity_fields,
                }
            ]
        }
    )
    execution = wallet_case.client._execution_queue.get_nowait()
    assert execution.last_qty is None and execution.cum_cost is None
    await executor._process_execution(execution)
    assert request.client_order_id not in executor.pending_orders
    async with wallet_case.rival.session() as session:
        events = await ended_executions(
            session, request.wallet_public_id, [request.client_order_id]
        )
    assert events[request.client_order_id].cumulative == (Decimal(0) if quantity_fields else None)


@pytest.mark.parametrize("acknowledged", [True, False], ids=["accepted", "ambiguous"])
async def test_executor_preserves_the_original_send_claim(
    wallet_case: WalletCase, acknowledged: bool
) -> None:
    """Prevent any second send of an accepted or ambiguous exit.

    Given: An exit that either was acknowledged or had an ambiguous submit.
    When: A second executor reaches the placement boundary for the same command.
    Then: The original claim persists and the venue is called only once.
    """
    request = wallet_case.request(0.2, OrderSideEnum.SELL)
    await wallet_case.observation("1")
    await wallet_case.command(request)
    if acknowledged:
        await wallet_case.gate().submit(request)
    else:
        wallet_case.venue.create_order.side_effect = AmbiguousOrderSubmitError(
            client_order_id=request.client_order_id,
            instrument=request.symbol,
            message="timeout after submit",
        )
        with pytest.raises(AmbiguousOrderSubmitError):
            await wallet_case.gate().submit(request)
    assert await wallet_case.facts(request.client_order_id) == {"started"}
    executor = _wallet_executor(wallet_case)
    with pytest.raises(TradeCommandMaterialUnavailableError):
        await executor._place_wallet_checked_order(wallet_case.client, request)
    assert await wallet_case.facts(request.client_order_id) == {"started"}
    wallet_case.venue.create_order.assert_awaited_once()


async def test_executor_refuses_missing_selected_wallet_credential(wallet_case: WalletCase) -> None:
    """Require the actual selected credential at the final venue boundary.

    Given: A live order request and a client without a proven credential revision.
    When: The final executor placement boundary is called.
    Then: It refuses the request before contacting the exchange.
    """
    executor = _wallet_executor(wallet_case)
    executor._credential_version = None
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await executor._place_wallet_checked_order(wallet_case.client, wallet_case.request(0.2))
    wallet_case.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("margin", ["0.5", "0.6"])
async def test_marketable_sell_limit_counts_at_buffered_mark_in_wallet(
    wallet_case: WalletCase, margin: str
) -> None:
    """Price uncovered sell limits at the buffered mark when sizing the wallet.

    Given: EUR 50 or 60 of gross margin and no spot inventory eligible for a sale.
    When: A half-unit sell limit at EUR 50 is proposed against a EUR 100 mark.
    Then: The buffered EUR 50.5 bound breaches the cap even if the raw mark fits exactly.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    await wallet_case.observation("0", long=margin)
    request = replace(wallet_case.request(0.5, OrderSideEnum.SELL), price=50.0)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(request)


async def test_short_remainder_of_a_cover_is_marked(wallet_case: WalletCase) -> None:
    """Price the part of a cover that would open a long at the mark.

    Given: A short of 0.6 and one reduce-only buy of 0.6 below the mark.
    When: A second low reduce-only buy of 0.6 finds no short left to close.
    Then: The mark, not the low limit, is charged, which exceeds the cap.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    await wallet_case.observation("0", short="0.6")
    cover = _margin(replace(wallet_case.request(0.6), price=50.0), 2)
    assert await wallet_case.command(cover)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(replace(cover, client_order_id=str(uuid7())))


async def test_low_limit_is_budgeted_at_the_mark_of_its_position(wallet_case: WalletCase) -> None:
    """Count an order at what its position will be worth.

    Given: EUR 75 of gross margin and a EUR 100 mark.
    When: Leveraged buys of 0.5 and 0.25 bid EUR 50, so their own price adds 25 and 12.50 EUR.
    Then: They count as 50 and 25 EUR, so only the smaller one fits.
    """
    await wallet_case.observation("0", long="0.75")
    for amount, permitted in ((0.5, False), (0.25, True)):
        order = replace(wallet_case.request(amount), leverage=2, price=50.0)
        if permitted:
            assert await wallet_case.command(order)
            continue
        with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
            await wallet_case.command(order)


async def _add_pair(wallet_case: WalletCase, base: str, quote: str, close: float) -> str:
    """Add one Kraken pair with a fresh mark, beside BTC-EUR."""
    now = datetime.now(UTC)
    clock = {"session_id": str(uuid7()), "sequence_id": 1, "timestamp": now}
    symbol_id, instrument_id = str(uuid7()), str(uuid7())
    async with wallet_case.primary.session() as session:
        session.add_all(
            (
                Symbol(
                    public_id=symbol_id,
                    native_symbol=f"{base}-{quote}",
                    base=base,
                    quote=quote,
                    created_at=now,
                    **clock,
                ),
                Instrument(
                    public_id=instrument_id, symbol_public_id=symbol_id, exchange="kraken", **clock
                ),
                Candle(
                    instrument_public_id=instrument_id,
                    open_at=now - timedelta(minutes=1),
                    timeframe="1m",
                    open=close,
                    high=close,
                    low=close,
                    close=close,
                    volume=1.0,
                    **clock,
                ),
            )
        )
        await session.commit()
    return instrument_id


def _fx(monkeypatch: pytest.MonkeyPatch, wallet_case: WalletCase, rate: float) -> None:
    """Make one USD worth this many EUR."""
    row = {
        "base": "USD",
        "quote": "EUR",
        "close": rate,
        "open_at": datetime.now(UTC) - timedelta(minutes=1),
    }
    monkeypatch.setattr(
        wallet_case.primary, "get_active_usd_fx_candle_candidates", AsyncMock(return_value=[row])
    )


async def test_order_is_reserved_at_the_larger_of_price_and_position_mark(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Budget a USD order at the EUR mark that will value its balance.

    Given: BTC-USD at a price worth 80 EUR while BTC-EUR marks at 100, then at 130.
    When: A BTC-USD buy of 0.2 is admitted beside 80 EUR of holdings and then sent.
    Then: It reserves 20 EUR instead of 16, and the higher mark refuses it at the send.
    """
    await _add_pair(wallet_case, "BTC", "USD", 100.0)
    _fx(monkeypatch, wallet_case, 0.8)
    await wallet_case.observation("0.8")
    over = replace(wallet_case.request(0.21), symbol="BTC-USD")
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(over)
    order = replace(wallet_case.request(0.2), symbol="BTC-USD")
    await wallet_case.command(order)
    async with wallet_case.primary.session() as session:
        assert Decimal(str(await session.scalar(select(LiveWalletReservation.upper_eur)))) == 20
    wallet_case.venue.balances["XXBT"] = "0.75"
    async with wallet_case.primary.session() as session:
        await session.execute(
            update(Candle)
            .where(Candle.instrument_public_id == wallet_case.instrument_id)
            .values(close=130.0)
        )
        await session.commit()
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.gate().submit(order)
    wallet_case.venue.create_order.assert_not_awaited()


async def test_euro_limit_buy_is_an_exit_from_held_dollars(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Let a full wallet turn counted USD back into EUR.

    Given: 125 USD worth 100 EUR, which fills the cap.
    When: EUR-USD limit buys for 25, and then 101, USD follow, and a market buy.
    Then: The first is a covered exit. The second would spend the same dollars twice and the
        market buy has no price to measure, so both count as new exposure.
    """
    await _add_pair(wallet_case, "EUR", "USD", 1.25)
    _fx(monkeypatch, wallet_case, 0.8)
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    wallet_case.venue.balances = {"ZUSD": "125", "ZEUR": "0"}
    await wallet_case.gate().refresh()
    first = replace(wallet_case.request(20.0), symbol="EUR-USD", price=1.25)
    await wallet_case.command(first)
    await wallet_case.gate().submit(first)
    for order in (
        replace(wallet_case.request(80.8), symbol="EUR-USD", price=1.25),
        replace(
            wallet_case.request(10.0),
            symbol="EUR-USD",
            type=ExchangeOrderTypeEnum.MARKET,
            price=None,
        ),
    ):
        with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
            await wallet_case.command(order)


async def test_covered_exit_and_its_holding_count_once(wallet_case: WalletCase) -> None:
    """Pin how a pending exit counts beside the position it sells.

    Given: 95 EUR of holdings and a covered exit for 20 EUR of them that rests at Kraken.
    When: Buys of 5.10 and then 5 EUR follow.
    Then: The exit adds nothing and frees nothing, so only the second fits.
    """
    await wallet_case.observation("0.95")
    await wallet_case.place(wallet_case.request(0.2, OrderSideEnum.SELL))
    await wallet_case.require_room(0.05)


async def test_covered_btc_usd_exit_can_leave_the_wallet_above_cap(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Allow a BTC exit whose USD proceeds are worth more than the BTC mark.

    Given: A wallet at 100 EUR and a sale of 0.1 BTC marked at 10 EUR for 12 EUR in USD.
    When: The sale fills and settles, then a new entry is requested.
    Then: The exit is allowed and the resulting 102 EUR blocks the entry.
    """
    await _add_pair(wallet_case, "BTC", "USD", 125.0)
    _fx(monkeypatch, wallet_case, 0.8)
    await wallet_case.observation("1")
    sale = replace(wallet_case.request(0.1, OrderSideEnum.SELL), symbol="BTC-USD", price=150.0)
    txid = await wallet_case.place(sale)
    wallet_case.venue.finish(txid, "0.1")
    wallet_case.venue.balances |= {"XXBT": "0.9", "ZUSD": "15"}
    for seconds in (1, 61, 11):
        await wallet_case.refresh_after(seconds)
    assert "closed" in await wallet_case.facts(sale.client_order_id)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.01))


@pytest.mark.parametrize("stale", [False, True])
async def test_usd_cash_counts_with_fresh_eur_fx(
    wallet_case: WalletCase, stale: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Include USD cash in the cap while excluding the native EUR cash balance.

    Given: 100 USD of balances convertible to 80 EUR and separate EUR settlement cash.
    When: A 21 EUR buy is proposed with fresh or stale EUR FX.
    Then: Fresh FX proves a cap breach and stale FX makes the exposure unverifiable.
    """
    wallet_case.venue.balances = {"ZEUR": "250", "ZUSD": "100"}
    await wallet_case.gate().refresh()
    rate = {
        "base": "USD",
        "quote": "EUR",
        "close": 0.8,
        "open_at": datetime.now(UTC) - timedelta(minutes=10 if stale else 1),
    }
    monkeypatch.setattr(
        wallet_case.primary, "get_active_usd_fx_candle_candidates", AsyncMock(return_value=[rate])
    )
    message = LIVE_WALLET_EXPOSURE_UNVERIFIABLE if stale else LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
    with pytest.raises(CapsViolationError, match=message):
        await wallet_case.command(wallet_case.request(0.21))
    if not stale:
        assert await wallet_case.command(wallet_case.request(0.2))


async def test_stale_position_mark_refuses(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse when the existing position cannot be marked.

    Given: A valid limit candidate and observed inventory with a stale mark.
    When: The cap is evaluated.
    Then: The wallet returns an unverifiable exposure refusal.
    """
    await wallet_case.observation("0.3")
    _mark(monkeypatch, wallet_case, 100.0, age=6)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.2))


async def test_venue_rejection_releases_at_once(wallet_case: WalletCase) -> None:
    """Return the capacity of a positively classified rejection.

    Given: A claim that occupies the remaining cap.
    When: Kraken definitively refuses the request.
    Then: The reservation closes and another intent can take the same capacity.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8")
    await wallet_case.command(request)
    wallet_case.venue.create_order.side_effect = ccxt.InsufficientFunds
    with pytest.raises(ccxt.InsufficientFunds):
        await wallet_case.gate().submit(request)
    assert await wallet_case.facts(request.client_order_id) == {"started", "closed"}
    assert await wallet_case.command(await wallet_case.other_buy(0.2))


async def test_unrecorded_rejection_keeps_the_original_error(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the reservation when the rejection cannot be stored.

    Given: A definitive rejection and a database that fails right after it.
    When: The gate tries to close the reservation.
    Then: The caller still sees Kraken's error and the absence rule closes it later.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8")
    await wallet_case.command(request)

    def reject(_request: ExchangeOrderRequest) -> None:
        """Break the writer while Kraken's answer is in flight."""
        monkeypatch.setattr(
            wallet_case.rival, "live_wallet_writer", MagicMock(side_effect=RuntimeError("down"))
        )
        raise ccxt.InvalidOrder("rejected")

    wallet_case.venue.create_order.side_effect = reject
    with pytest.raises(ccxt.InvalidOrder):
        await wallet_case.gate(wallet_case.rival).submit(request)
    assert await wallet_case.facts(request.client_order_id) == {"started"}
    await wallet_case.refresh_after(100)
    assert "closed" in await wallet_case.facts(request.client_order_id)


@pytest.mark.parametrize("failure", ["price", "credentials", "cash_reduce_only", "native_mapping"])
async def test_authentic_pre_send_failure_releases_cap_once(
    wallet_case: WalletCase, failure: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retire a provably unsent intent without allowing delivery to send it again.

    Given: A real Kraken adapter and a reservation for the last 20 EUR.
    When: Price precision, missing credentials or request validation fails before HTTP.
    Then: Another command can use the capacity and a replay cannot invoke AddOrder.
    """
    request = replace(wallet_case.request(0.2), enforce_notional_bound=True)
    await wallet_case.observation("0.8")
    await wallet_case.command(request)
    client = KrakenExchangeClient(*(() if failure == "credentials" else ("key", "secret")))
    send = MagicMock()
    monkeypatch.setattr(client._ccxt_client, "privatePostAddOrder", send)
    monkeypatch.setattr(client._ccxt_client, "price_to_precision", MagicMock(return_value="101"))
    monkeypatch.setattr(client._ccxt_client, "amount_to_precision", MagicMock(return_value="0.2"))

    async def transport(prepared: ExchangeOrderRequest) -> ExchangeOrderSnapshot:
        """Hand the claimed request to the untouched adapter."""
        if failure == "cash_reduce_only":
            return await client.create_order(replace(prepared, reduce_only=True))
        if failure == "native_mapping":
            for name in ("native_to_ccxt", "native_to_kraken_rest"):
                monkeypatch.setattr(
                    f"snapper.infrastructure.exchanges.implementations.kraken.{name}",
                    MagicMock(side_effect=ValueError("Unknown native symbol")),
                )
        return await client.create_order(prepared)

    wallet_case.venue.create_order.side_effect = transport
    error = {
        "price": OrderLimitPriceUnconfirmedError,
        "credentials": KrakenOrderCredentialsError,
        "cash_reduce_only": KrakenOrderValidationError,
        "native_mapping": KrakenOrderValidationError,
    }[failure]
    with pytest.raises(error):
        await wallet_case.gate().submit(request)
    assert await wallet_case.command(await wallet_case.other_buy(0.2), wallet_case.rival)
    with pytest.raises(LiveWalletSubmitAlreadyStartedError):
        await wallet_case.gate(wallet_case.rival).submit(request)
    send.assert_not_called()
    wallet_case.venue.create_order.assert_awaited_once()


async def test_unconfirmed_wire_volume_refuses_before_the_claim(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse an order whose wire volume would exceed the request.

    Given: Market metadata that rounds a volume up.
    When: The gate prepares the request.
    Then: It refuses without a claim.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0")
    await wallet_case.command(request)
    monkeypatch.setattr(
        wallet_case.client._ccxt_client, "amount_to_precision", MagicMock(return_value="0.21")
    )
    with pytest.raises(OrderNotionalWireBoundError):
        await wallet_case.gate().submit(request)
    assert await wallet_case.facts(request.client_order_id) == set()


@pytest.mark.parametrize("state", ["working", "filled", "long_delay", "already_closed"])
async def test_probe_reconciles_its_own_reservation(
    wallet_case: WalletCase, state: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Make the probe settle its own terminal order or report that it remains reserved.

    Given: A probe with a reservation and a scripted venue lifecycle.
    When: The probe reconciles after finishing its venue operations.
    Then: It releases a settled reservation and reports open or delayed ones as unresolved.
    """
    await wallet_case.observation("0")
    gate = wallet_case.gate()
    request = wallet_case.request(0.2)
    await wallet_case.command(request)
    await gate.submit(request)
    txid = wallet_case.venue.accept(wallet_case.venue.sent())
    if state != "working":
        wallet_case.venue.finish(txid, "0.2")
        wallet_case.venue.balances["XXBT"] = "0.2"
    if state == "long_delay":
        await wallet_case.set_value("live_wallet_settlement_delay_seconds", "91")
    if state == "already_closed":
        for seconds in (1, 61, 11):
            await wallet_case.refresh_after(seconds)

    def advance(seconds: float) -> None:
        """Fast-forward only the wallet reconciliation clock."""
        _Clock.offset += timedelta(seconds=seconds + 1)

    with monkeypatch.context() as patch:
        wait = AsyncMock(side_effect=advance)
        patch.setattr(live_wallet_reconciliation.asyncio, "sleep", wait)
        outcome = await gate.reconcile_probe(request.client_order_id)
    assert outcome is (state in {"filled", "already_closed"})
    assert ("closed" in await wallet_case.facts(request.client_order_id)) is outcome
    assert wait.await_args_list[1:] == ([call(10.0)] if state == "filled" else [])


async def test_unguarded_probe_never_sends(wallet_case: WalletCase) -> None:
    """A direct probe cannot bypass the command and its co-committed guard.

    Given: A verified wallet with capacity and a direct operator probe.
    When: The probe reaches the common final wallet boundary.
    Then: The entire claim rolls back before the exchange can be called.
    """
    request = wallet_case.request(0.2)
    with pytest.raises(DispatchGuardUnavailableError):
        await wallet_case.gate().submit(request, probe=True)
    wallet_case.venue.create_order.assert_not_awaited()
    assert await wallet_case.facts(request.client_order_id) == set()
    async with wallet_case.rival.session() as session:
        assert await session.scalar(select(TradeCommand)) is None
        assert await session.scalar(select(LiveWalletReservation)) is None


@pytest.mark.parametrize("age", [timedelta(seconds=91), timedelta(seconds=-5)])
async def test_stale_or_future_wallet_observation_refuses(
    wallet_case: WalletCase, age: timedelta
) -> None:
    """Accept only a recent snapshot at insert.

    Given: A complete snapshot.
    When: The clock moves past its maximum age or behind it.
    Then: A command is refused.
    """
    await wallet_case.observation("0")
    _Clock.offset += age
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.2))


async def test_wallet_without_any_observation_refuses(wallet_case: WalletCase) -> None:
    """Require a complete account observation before the first reservation.

    Given: A configured wallet with no authenticated account reads yet.
    When: A producer proposes an order.
    Then: The admission has no valuation proof and reserves nothing.
    """
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.01))


async def test_wallet_without_credential_refuses(wallet_case: WalletCase) -> None:
    """Require a live wallet with a current Kraken credential.

    Given: A fresh snapshot of a wallet whose credential was then closed.
    When: A producer proposes an order.
    Then: The wallet is no longer live on Kraken and refuses.
    """
    await wallet_case.observation("0")
    async with wallet_case.primary.session() as session:
        await session.execute(update(WalletCredential).values(known_to=datetime.now(UTC)))
        await session.commit()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.01))


async def test_refused_command_without_send_claim_can_retire(wallet_case: WalletCase) -> None:
    """Prevent a terminal local refusal from holding capacity forever.

    Given: One command that failed before any send claim and one that is still queued.
    When: The next snapshot is taken.
    Then: Only the failed command returns its capacity.
    """
    await wallet_case.observation("0.6")
    first = await wallet_case.command(wallet_case.request(0.2))
    queued = await wallet_case.other_buy(0.2)
    await wallet_case.command(queued)
    await wallet_case.primary.update_trade_command_status(
        public_id=first,
        new_status="failed",
        bus_time=datetime.now(UTC),
        session_id=str(uuid7()),
        sequence_id=2,
    )
    await wallet_case.gate().refresh()
    assert await wallet_case.facts(queued.client_order_id) == set()
    await wallet_case.require_room(0.2)


async def test_fully_closed_margin_position_needs_no_mark(wallet_case: WalletCase) -> None:
    """Accept new risk when a retained margin row has no outstanding quantity.

    Given: A position with equal opened and closed volume in a pair without a mark.
    When: A fresh order requests wallet admission.
    Then: The closed position consumes no capacity and requires no pricing data.
    """
    wallet_case.venue.positions = {
        "done": margin_position("buy", "0.2", closed="0.2") | {"pair": "UNPRICED-EUR"}
    }
    await wallet_case.gate().refresh()
    assert await wallet_case.command(wallet_case.request(0.2))


async def test_strategy_wallet_refusal_retains_shard_ownership(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the coordinator shard and caps refusal on the atomic wallet insert.

    Given: An owned shard and a strategy order above the wallet's remaining capacity.
    When: The engine uses its durable command writer.
    Then: The owned insert runs its wallet callback and reports the cap refusal.
    """
    await wallet_case.observation("0.9")
    ownership = ShardOwnership(instance_id=0, instance_count=1)
    engine = TradingEngineService(_PAIR, MagicMock(), ownership=ownership)
    row = wallet_case.command_row(wallet_case.request(0.2))
    insert = AsyncMock(wraps=wallet_case.primary.insert_trade_command)
    monkeypatch.setattr(wallet_case.primary, "insert_trade_command", insert)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await engine._insert_owned_wallet_command(wallet_case.primary, row)
    assert insert.await_args is not None
    assert insert.await_args.kwargs["ownership"] is ownership


@pytest.mark.parametrize(
    "evidence",
    [
        {"inventory": [], "margin": {}, "orders": []},
        {"inventory": {}, "margin": [], "orders": []},
        {"inventory": {}, "margin": {}, "orders": {}},
        {"inventory": {"BTC": "-1"}, "margin": {}, "orders": []},
        {"inventory": {}, "margin": {}, "orders": [1]},
    ],
)
async def test_corrupt_persisted_evidence_refuses(
    wallet_case: WalletCase, evidence: JsonObject
) -> None:
    """Block on an invalid persisted snapshot.

    Given: A current snapshot row with a corrupted document.
    When: A buy requests admission.
    Then: The transaction refuses rather than substituting a zero.
    """
    async with wallet_case.primary.session() as session:
        session.add(
            LiveWalletObservation(
                wallet_id=wallet_case.credential.wallet_public_id,
                observed_at=datetime.now(UTC),
                account_id=ACCOUNT_A,
                evidence=evidence,
                spent=False,
            )
        )
        await session.commit()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.01))


def test_corrupt_persisted_terms_refuse() -> None:
    """Reject reserved terms that no writer could have stored.

    Given: Persisted terms with a textual leverage.
    When: They are decoded.
    Then: Decoding fails instead of dropping the leverage.
    """
    terms = WalletOrderTerms(_PAIR, "buy", "limit", Decimal(1), Decimal(100), 2)
    assert WalletOrderTerms.from_document(terms.document()) == terms
    with pytest.raises(ValueError, match="leverage"):
        WalletOrderTerms.from_document(terms.document() | {"leverage": "2"})


async def test_non_kraken_commands_leave_exposure_ledger_empty(wallet_case: WalletCase) -> None:
    """Keep the wallet admission scoped to Kraken spot.

    Given: A command for a separately governed venue.
    When: It passes through the common command writer.
    Then: The ordinary command persists without claiming Kraken capacity.
    """
    assert await wallet_case.command(wallet_case.request(0.2), exchange="paper")
    async with wallet_case.primary.session() as session:
        assert await session.scalar(select(LiveWalletReservation)) is None


async def test_missing_bound_from_order_gate_refuses(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Require a positive risk witness from the shared order gate.

    Given: Fresh wallet evidence and a pricing gate that returns no live bound.
    When: The wallet admission computes prospective exposure.
    Then: The candidate remains unreserved.
    """
    await wallet_case.observation("0")
    monkeypatch.setattr(
        live_wallet_admission, "require_live_order_notional", AsyncMock(return_value=None)
    )
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.2))


@pytest.mark.parametrize("value", [None, True, "-0.1", "NaN", "Infinity"])
def test_wallet_decimal_rejects_bad_evidence(value: object) -> None:
    """Reject sizes that cannot be counted.

    Given: A missing, boolean, negative or nonfinite value.
    When: It is parsed as a wallet quantity.
    Then: Parsing fails.
    """
    with pytest.raises(ValueError):
        wallet_decimal(value)


async def test_native_kraken_wallet_evidence(wallet_case: WalletCase) -> None:
    """Read exact balances, working volume and gross positions from Kraken payloads.

    Given: Spot inventory, two working orders and opposing margin positions.
    When: The adapter decodes the native responses.
    Then: Source decimals survive, EUR cash is left out and margin is never netted.
    """
    venue, client = wallet_case.venue, wallet_case.client
    market = replace(wallet_case.request(0.2), type=ExchangeOrderTypeEnum.MARKET, leverage=2)
    venue.open = {"L": raw_order(wallet_case.request(0.2), "0.1"), "M": raw_order(market)}
    venue.balances = {"XXBT": "0.123456789012345678", "ZEUR": "-3"}
    venue.positions = {
        "a": margin_position("buy", "0.2", closed="0.05"),
        "b": margin_position("buy", "0.1"),
        "c": margin_position("sell", "0.3"),
    }
    limit_order, market_order = await client.read_wallet_open_orders()
    assert limit_order.filled == Decimal("0.1") and limit_order.terms.price == 100
    assert market_order.terms.price is None and market_order.terms.leverage == 2
    assert await client.read_wallet_spot_totals() == WalletSpotTotals(
        {"BTC": Decimal("0.123456789012345678")}
    )
    size = (await client.read_wallet_margin_sizes())[_PAIR]
    assert (size.long, size.short) == (Decimal("0.25"), Decimal("0.3"))


@pytest.mark.parametrize(
    "patch",
    [
        {"status": "closed"},
        {"status": "unheard-of"},
        {"oflags": None},
        {"oflags": "viqc"},
        {"descr": {}},
        {"vol": "NaN"},
        {"vol": "0"},
        {"vol_exec": None},
        {"vol_exec": "0.3"},
        {
            "descr": {
                "pair": _PAIR,
                "ordertype": "market",
                "type": "buy",
                "leverage": "none",
                "close": "sell at stop",
            }
        },
    ],
)
async def test_native_kraken_wallet_refuses_corrupt_working_set(
    wallet_case: WalletCase, patch: JsonObject
) -> None:
    """Fail rather than silently dropping an order whose size is unclear.

    Given: A complete open set with one row of unverifiable material.
    When: The adapter prepares it for the wallet.
    Then: It refuses the whole read.
    """
    wallet_case.venue.open = {"L": raw_order(wallet_case.request(0.2)) | patch}
    with pytest.raises(ValueError):
        await wallet_case.client.read_wallet_open_orders()


async def test_native_wallet_rejects_empty_order_id(wallet_case: WalletCase) -> None:
    """Require a venue identity for every order.

    Given: A plausible working order with no transaction ID.
    When: The account adapter decodes the book.
    Then: The whole read fails.
    """
    wallet_case.venue.open = {"": raw_order(wallet_case.request(0.2))}
    with pytest.raises(ValueError, match="Malformed Kraken wallet order"):
        await wallet_case.client.read_wallet_open_orders()


@pytest.mark.parametrize(
    "balances", [{"XXBT": "1", "XBT": "1"}, {"": "1"}, {"XXBT": "-0.01"}, {"XXBT": "x"}]
)
async def test_native_wallet_rejects_unusable_balances(
    wallet_case: WalletCase, balances: dict[str, str]
) -> None:
    """Require one unambiguous nonnegative total per asset.

    Given: Duplicate, unnamed, negative or malformed balances.
    When: The wallet takes a snapshot.
    Then: There is no usable snapshot instead of a dropped or doubled balance.
    """
    wallet_case.venue.balances = balances
    await wallet_case.gate().refresh()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.1))


@pytest.mark.parametrize("value", [None, "1:1", "3:2", "bad"])
def test_native_working_leverage_must_be_explicit(value: object) -> None:
    """Reject leverage evidence that cannot distinguish margin from held spot.

    Given: A working order with missing or unsupported leverage metadata.
    When: The wallet parses the venue's leverage field.
    Then: The order cannot earn reducing-inventory credit.
    """
    with pytest.raises(ValueError):
        _wallet_order_leverage(value)


@pytest.mark.parametrize(
    "row",
    [
        None,
        {"pair": "unknown", "type": "buy", "vol": "0.1", "vol_closed": "0"},
        {"pair": _PAIR, "type": "flat", "vol": "0.1", "vol_closed": "0"},
        {"pair": _PAIR, "type": "buy", "vol": "0", "vol_closed": "0"},
        {"pair": _PAIR, "type": "buy", "vol": "0.1", "vol_closed": "0.2"},
    ],
)
async def test_native_wallet_refuses_invalid_margin_position(
    wallet_case: WalletCase, row: JsonObject | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Require a known pair, a side and consistent position quantities.

    Given: A malformed position or a row with inconsistent native size.
    When: The adapter prepares gross margin evidence.
    Then: It refuses the complete read.
    """
    monkeypatch.setattr(
        wallet_case.client, "_read_oneshot_private_result", AsyncMock(return_value={"lot": row})
    )
    with pytest.raises(ValueError, match="Kraken margin position"):
        await wallet_case.client.read_wallet_margin_sizes()


@pytest.mark.parametrize("transport", ["ccxt", "native"])
async def test_deadline_reaches_both_kraken_transports(
    wallet_case: WalletCase, transport: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Put the documented deadline field on every AddOrder this client can send.

    Given: A request with a venue deadline and one without.
    When: It leaves through CCXT or through the native SDK fallback.
    Then: The whole-second UTC deadline is on the wire only when it was set.
    """
    client = KrakenExchangeClient("key", "secret")
    deadline = datetime(2026, 12, 12, 10, 0, 30, tzinfo=UTC)
    for value, expected in ((deadline, "2026-12-12T10:00:30Z"), (None, None)):
        prepared = replace(wallet_case.request(0.2), venue_deadline=value)
        if transport == "native":
            fields = client._native_extra_params(prepared)
        else:
            symbol, order_type, params = client._build_ccxt_order_submit(prepared)
            exchange = client._ccxt_client
            send = MagicMock(return_value={"result": {"txid": ["O1"], "descr": {"order": ""}}})
            monkeypatch.setattr(exchange, "load_markets", MagicMock())
            monkeypatch.setattr(
                exchange, "market", MagicMock(return_value={"id": "XXBTZEUR", "symbol": symbol})
            )
            monkeypatch.setattr(exchange, "amount_to_precision", MagicMock(return_value="0.2"))
            monkeypatch.setattr(exchange, "price_to_precision", MagicMock(return_value="100"))
            monkeypatch.setattr(exchange, "privatePostAddOrder", send)
            monkeypatch.setattr(exchange, "parse_order", MagicMock(return_value={}))
            exchange.create_order(symbol, order_type, "buy", 0.2, 100.0, params)
            fields = send.call_args.args[0]
        assert fields.get("deadline") == expected


async def test_native_wire_quantity_is_the_requested_amount(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Take the amount as sent when a pair has no CCXT market.

    Given: A pair that only the native transport knows.
    When: The gate asks for the wire quantity.
    Then: It is the exact request amount.
    """
    monkeypatch.setattr(
        "snapper.infrastructure.exchanges.implementations.kraken.native_to_ccxt",
        MagicMock(side_effect=ValueError("Unknown native symbol")),
    )
    request = wallet_case.request(0.123456789)
    assert wallet_case.client.wallet_wire_quantity(request) == Decimal("0.123456789")


async def _stop(repository: SQLAlchemyRepository) -> None:
    """Commit a stop using a separate repository connection."""
    async with repository.session() as session:
        await latch_live_halt(session, "Stop", LiveHaltActor("system", "test", "system"))
        await session.commit()


async def test_stop_commits_while_send_waits_for_the_wallet_fence(wallet_case: WalletCase) -> None:
    """Refuse an already reserved buy when a competing stop wins the transaction.

    Given: A reserved buy and a second connection holding an uncommitted stop.
    When: The send starts and the stop commits.
    Then: The later claim refuses, with no started fact and no venue send.
    """
    request = wallet_case.request(0.1)
    await wallet_case.observation("0.5")
    await wallet_case.command(request)
    started = asyncio.Event()

    async def send() -> None:
        """Start the submit while the stop still holds SQLite's writer reservation."""
        started.set()
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_LATCHED):
            await wallet_case.gate().submit(request)

    async with asyncio.TaskGroup() as tasks, wallet_case.rival.session() as session:
        await latch_live_halt(session, "Stop", LiveHaltActor("system", "test", "system"))
        tasks.create_task(send())
        await started.wait()
        await session.commit()
    assert await wallet_case.facts(request.client_order_id) == set()
    wallet_case.venue.create_order.assert_not_awaited()


async def test_stop_waits_until_the_send_claim_commits(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the stop behind a send that has already read the released latch.

    Given: A send paused after its fenced latch check and before its claim commits.
    When: A stop attempts to write through a second connection.
    Then: The stop commits after the claim and the earlier send can reach the venue.
    """
    request = wallet_case.request(0.1)
    await wallet_case.observation("0.5")
    await wallet_case.command(request)
    checked = asyncio.Event()
    stopping = asyncio.Event()

    async def check(session: AsyncSession, order: LiveHaltOrder) -> None:
        """Hold the claim until the stop task starts."""
        await require_fenced_live_halt_admission(session, order)
        checked.set()
        await stopping.wait()

    async def stop() -> None:
        """Wait for the fenced read, then start the independent stop transaction."""
        await checked.wait()
        stopping.set()
        await _stop(wallet_case.rival)
        assert await wallet_case.facts(request.client_order_id) == {"started"}

    monkeypatch.setattr(live_wallet_admission, "require_fenced_live_halt_admission", check)
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(wallet_case.gate().submit(request))
        tasks.create_task(stop())
    wallet_case.venue.create_order.assert_awaited_once()


@pytest.mark.parametrize("age", [1, 10], ids=["buffer", "stale"])
@pytest.mark.parametrize("enabled", [True, False], ids=["on", "off"])
@pytest.mark.parametrize("at_claim", [False, True], ids=["insert", "claim"])
async def test_covered_limit_sell_rechecks_exemption(
    wallet_case: WalletCase,
    monkeypatch: pytest.MonkeyPatch,
    age: int,
    enabled: bool,
    at_claim: bool,
) -> None:
    """Apply the opt-in independently at both wallet fences.

    Given: A covered EUR 24.80 sale whose buffered mark exceeds EUR 25 or is stale.
    When: Those conditions first apply at insertion or after a normal reservation.
    Then: Only an opted-in proven close passes and every waived cap is audited.
    """
    await wallet_case.observation("0.248")
    await _store_cash_position(wallet_case, 0.248)
    await seed_cap_reduction_exemption(wallet_case.primary, str(enabled).lower())
    request = wallet_case.request(0.248, OrderSideEnum.SELL)
    if at_claim:
        await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "30")
        await wallet_case.command(request)
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "25")
    _mark(monkeypatch, wallet_case, 100, age)
    if enabled:
        if not at_claim:
            await wallet_case.command(request)
        await wallet_case.gate().submit(request)
        wallet_case.venue.create_order.assert_awaited_once()
        assert await wallet_case.facts(request.client_order_id) == {"started"}
    else:
        if at_claim:
            with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
                await wallet_case.gate().submit(request)
        else:
            with pytest.raises(CapsViolationError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
                await wallet_case.command(request)
        wallet_case.venue.create_order.assert_not_awaited()
        assert not await wallet_case.facts(request.client_order_id)
    async with wallet_case.primary.session() as session:
        audits = await session.scalars(
            select(Control.payload).where(Control.message_type == "live-cap-exemption")
        )
        count = (1 if at_claim else 2) if enabled else 0
        assert [json.loads(row or "{}")["cap"] for row in audits] == [
            LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
        ] * count


async def test_buy_never_gets_limit_sell_exemption(wallet_case: WalletCase) -> None:
    """Keep the per-order cap on a spot buy at both fences.

    Given: Opted-in inventory and a buy worth EUR 26.
    When: A EUR 25 cap applies at insertion and later at the send claim.
    Then: Neither fence lets the buy through and no order reaches the venue.
    """
    await wallet_case.observation("0.3")
    await _store_cash_position(wallet_case, 0.3)
    await seed_cap_reduction_exemption(wallet_case.primary, "true")
    request = wallet_case.request(0.26)
    with pytest.raises(CapsViolationError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await wallet_case.command(request)
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "30")
    await wallet_case.command(request)
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "25")
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await wallet_case.gate().submit(request)
    wallet_case.venue.create_order.assert_not_awaited()
    assert not await wallet_case.facts(request.client_order_id)


async def _store_booked_short(case: WalletCase) -> None:
    """Book a 1.18 BTC margin sale and a 0.02 BTC fee through the trader."""
    opening = halt_order("opening", side="sell", quantity=1.18, status="filled", leverage=2)
    fill = halt_event("opening", side="sell", size=1.18)
    fill.fee, fill.fee_asset = 0.02, "BTC"
    await _store_opening(case, opening, fill)
    async with case.primary.session() as session:
        assert await session.scalar(select(Position.quantity)) == pytest.approx(-1.2)


async def _buy_exemptions(case: WalletCase) -> list[str]:
    """Read every cap audited for each successful buy exemption in commit order."""
    async with case.primary.session() as session:
        rows = await session.scalars(
            select(Control.payload)
            .where(Control.message_type == "live-cap-exemption")
            .order_by(Control.id)
        )
        audits = [json.loads(payload or "{}") for payload in rows]
    assert all(audit["side"] == "buy" for audit in audits)
    return [cap for audit in audits for cap in audit["caps"]]


@pytest.mark.parametrize("at_claim", [False, True], ids=["insert", "claim"])
async def test_booked_short_cover_exceeds_order_cap(
    wallet_case: WalletCase, at_claim: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Use the booked short for the whole order at each wallet fence.

    Given: The gross sale alone is smaller than the cover, but its base fee is booked.
    When: The EUR 25 cap applies from insertion or first applies at the send claim.
    Then: The entire EUR 120 cover is sent once and each applicable gate audits the proof.
    """

    def untimed_admission_timeout(_seconds: float) -> asyncio.Timeout:
        """Keep the booked-short policy assertions independent of SQLite scheduling delays."""
        return asyncio.timeout(None)

    monkeypatch.setattr(
        live_wallet_admission, "asyncio", SimpleNamespace(timeout=untimed_admission_timeout)
    )
    await wallet_case.observation("0", short="1.2")
    await _store_booked_short(wallet_case)
    await seed_cap_reduction_exemption(wallet_case.primary, "true")
    request = _margin(wallet_case.request(1.2), 2)
    if at_claim:
        await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
    await wallet_case.command(request)
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "25")
    await wallet_case.gate().submit(request)
    wallet_case.venue.create_order.assert_awaited_once()
    sent = wallet_case.venue.sent()
    assert (sent.side, sent.reduce_only, sent.leverage, sent.amount) == (
        OrderSideEnum.BUY,
        True,
        2,
        1.2,
    )
    assert await wallet_case.facts(request.client_order_id) == {"started"}
    assert await _buy_exemptions(wallet_case) == [LIVE_ORDER_NOTIONAL_CAP_EXCEEDED] * (
        1 if at_claim else 2
    )


@pytest.mark.parametrize("at_claim", [False, True], ids=["insert", "claim"])
@pytest.mark.parametrize("reason", ["disabled", "oversized", "unproven", "opening", "spot"])
async def test_over_cap_buy_requires_full_short_proof(
    wallet_case: WalletCase, reason: str, at_claim: bool
) -> None:
    """Venue inventory cannot replace a durable proof for every unit of a buy.

    Given: The venue reports a larger short than the local 1.2 BTC position.
    When: An order lacks opt-in, size, booking or reduce-only evidence at either gate.
    Then: The order is refused without an exemption audit or venue call, and only
        missing booking evidence gets the retryable code.
    """
    await wallet_case.observation("0", short="1.3")
    await seed_cap_reduction_exemption(
        wallet_case.primary, "false" if reason == "disabled" else "true"
    )
    request = wallet_case.request(1.21 if reason == "oversized" else 1.2)
    if reason != "spot":
        await _store_booked_short(wallet_case)
        request = replace(request, leverage=2, reduce_only=reason != "opening")
    elif not at_claim:
        await _store_booked_short(wallet_case)
    if at_claim:
        await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
        await wallet_case.set_value(LIVE_WALLET_MAX_EXPOSURE_EUR, "500")
        await wallet_case.command(request)
        if reason == "spot":
            await _store_booked_short(wallet_case)
        await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "25")
    if reason == "unproven":
        async with wallet_case.primary.session() as session:
            await session.execute(update(Position).values(source_venue_event_id=None))
            await session.commit()
    expected = {
        "spot": LIVE_SPOT_FINANCING_CONFLICT,
        "unproven": LIVE_CAP_REDUCTION_UNPROVEN,
    }.get(reason, LIVE_ORDER_NOTIONAL_CAP_EXCEEDED)
    if at_claim:
        with pytest.raises(LiveSubmitRefusalError, match=expected):
            await wallet_case.gate().submit(request)
    else:
        with pytest.raises(CapsViolationError, match=expected):
            await wallet_case.command(request)
    assert not await wallet_case.facts(request.client_order_id)
    assert await _buy_exemptions(wallet_case) == []
    wallet_case.venue.create_order.assert_not_awaited()


async def _book_wallet_fill(
    case: WalletCase, command: TradeCommand, fill: VenueEvent
) -> FillProjection:
    """Project all fills on this market using the trader's signed fee accounting."""
    for row in (command, fill):
        row.wallet_public_id = case.credential.wallet_public_id
        row.instrument = _PAIR
        row.shard_key = f"kraken.{_PAIR}.live"
    await add_rows(case.primary, command, fill)
    events = await case.primary.get_venue_events_after(fill.shard_key, 0)
    financing = await case.primary.get_fill_financing(events)
    for venue_event in events:
        venue_event["spot_financing"] = financing.get(venue_event["id"], "unknown")
    return TradeService().project_fill_state_from_events(events)


async def _book_partial_cover(case: WalletCase) -> None:
    """Project a second buy that consumes 0.1 BTC of the reserved short."""
    buy = halt_order("partial", side="buy", quantity=0.1, leverage=2, status="filled")
    buy.reduce_only = True
    projection = await _book_wallet_fill(case, buy, halt_event("partial", side="buy", size=0.1))
    assert projection["position_qty"] == pytest.approx(-1.1)
    async with case.primary.session() as session:
        await session.execute(
            update(Position).values(
                quantity=projection["position_qty"],
                source_venue_event_id=projection["last_venue_event_id"],
            )
        )
        await session.commit()


@pytest.mark.parametrize("change", ["disabled", "sibling", "partial", "venue"])
async def test_short_cover_exemption_cannot_be_reused_at_claim(
    wallet_case: WalletCase, change: str
) -> None:
    """Invalidate an earlier proof before the send.

    Given: A full short cover already holds an exempt reservation.
    When: The opt-in is revoked, a sibling claims inventory or the short shrinks.
    Then: The original audit is retained but no new exemption or send is recorded.
    """
    await wallet_case.observation("0", short="1.2")
    await _store_booked_short(wallet_case)
    await seed_cap_reduction_exemption(wallet_case.primary, "true")
    request = _margin(wallet_case.request(1.2), 2)
    await wallet_case.command(request)
    refusal = LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
    if change == "disabled":
        await wallet_case.set_value(LIVE_CAP_REDUCTION_EXEMPTION, "false")
    elif change == "partial":
        await _book_partial_cover(wallet_case)
    elif change == "sibling":
        sibling = halt_order("sibling", side="buy", quantity=0.1, leverage=2)
        sibling.wallet_public_id = wallet_case.credential.wallet_public_id
        sibling.instrument = _PAIR
        sibling.reduce_only = True
        await add_rows(wallet_case.primary, sibling)
        refusal = LIVE_CAP_REDUCTION_UNPROVEN
    else:
        wallet_case.venue.positions = {"sell": margin_position("sell", "1.1")}
        refusal = LIVE_WALLET_EXIT_NOT_COVERED
    with pytest.raises(LiveSubmitRefusalError, match=refusal):
        await wallet_case.gate().submit(request)
    assert await _buy_exemptions(wallet_case) == [LIVE_ORDER_NOTIONAL_CAP_EXCEEDED]
    assert not await wallet_case.facts(request.client_order_id)
    wallet_case.venue.create_order.assert_not_awaited()


async def test_slow_exemption_read_rolls_back_the_whole_reservation(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Leave nothing behind when the opt-in times out inside the wallet transaction.

    Given: An opted-in short cover above only the wallet cap.
    When: The opt-in read times out once while the command is stored, then the
        same command is sent again.
    Then: The first attempt is retryable and stores no command, reservation or
        audit row. The second one is stored with one exemption.
    """
    await wallet_case.observation("0", short="0.4")
    await _store_booked_short(wallet_case)
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
    await seed_cap_reduction_exemption(wallet_case.primary, "true")
    request = _margin(wallet_case.request(1.2), 2)
    read = AsyncMock(side_effect=TimeoutError)
    with monkeypatch.context() as slow:
        slow.setattr(live_cap_exemption, "_read_opt_in", read)
        with pytest.raises(CapsViolationError, match=LIVE_CAP_REDUCTION_UNPROVEN):
            await wallet_case.command(request)
    read.assert_awaited_once()
    assert await _buy_exemptions(wallet_case) == []
    async with wallet_case.primary.session() as session:
        for column in (TradeCommand.client_order_id, LiveWalletReservation.client_id):
            stored = await session.scalars(select(column).where(column == request.client_order_id))
            assert stored.all() == []
    assert await wallet_case.command(request)
    assert await _buy_exemptions(wallet_case) == [LIVE_WALLET_EXPOSURE_CAP_EXCEEDED]


@pytest.mark.parametrize("enabled", [True, False])
async def test_short_cover_exceeds_wallet_cap_only_with_opt_in(
    wallet_case: WalletCase, enabled: bool
) -> None:
    """Allow a proven short cover over the wallet cap pending fresh venue evidence.

    Given: The wallet snapshot predates most of a booked EUR 120 margin short.
    When: The closing buy exceeds only the EUR 100 wallet cap at insertion.
    Then: Only opt-in permits reservation and the send requires the full venue short.
    """
    await wallet_case.observation("0", short="0.4")
    await _store_booked_short(wallet_case)
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
    await seed_cap_reduction_exemption(wallet_case.primary, str(enabled).lower())
    request = _margin(wallet_case.request(1.2), 2)
    if not enabled:
        with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
            await wallet_case.command(request)
        assert await _buy_exemptions(wallet_case) == []
        wallet_case.venue.create_order.assert_not_awaited()
        return
    await wallet_case.command(request)
    wallet_case.venue.positions = {"sell": margin_position("sell", "1.2")}
    await wallet_case.gate().submit(request)
    wallet_case.venue.create_order.assert_awaited_once()
    assert await _buy_exemptions(wallet_case) == [LIVE_WALLET_EXPOSURE_CAP_EXCEEDED]


async def test_stale_mark_exemption_requires_venue_coverage(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep strict valuation when the sale could add exposure.

    Given: A proven local close but only part of its inventory at the venue.
    When: The mark is stale at insertion with the exemption enabled.
    Then: No reservation or audit is committed.
    """
    await wallet_case.observation("0.1")
    await _store_cash_position(wallet_case, 0.248)
    await seed_cap_reduction_exemption(wallet_case.primary, "true")
    _mark(monkeypatch, wallet_case, 100, age=10)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.248, OrderSideEnum.SELL))
    async with wallet_case.primary.session() as session:
        assert await session.scalar(select(LiveWalletReservation)) is None
        assert (
            await session.scalar(
                select(Control.id).where(Control.message_type == "live-cap-exemption")
            )
            is None
        )


async def test_covered_stale_limit_sell_requires_fresh_reduction_proof_at_claim(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Venue coverage alone cannot exempt a stale sell at send time.

    Given: A covered limit sale reserved with the exemption enabled.
    When: The local position shrinks before the send claim and the mark goes stale.
    Then: The claim fails without an exemption audit or a venue submission.
    """
    await wallet_case.observation("0.248")
    await _store_cash_position(wallet_case, 0.248)
    await seed_cap_reduction_exemption(wallet_case.primary, "true")
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "30")
    request = wallet_case.request(0.248, OrderSideEnum.SELL)
    await wallet_case.command(request)
    async with wallet_case.primary.session() as session:
        await session.execute(update(Position).values(quantity=0.1))
        await session.commit()
    _mark(monkeypatch, wallet_case, 100, age=10)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await wallet_case.gate().submit(request)
    wallet_case.venue.create_order.assert_not_awaited()
    assert not await wallet_case.facts(request.client_order_id)
    async with wallet_case.primary.session() as session:
        assert (
            await session.scalar(
                select(Control.id).where(Control.message_type == "live-cap-exemption")
            )
            is None
        )


async def test_exemption_never_waives_the_send_coverage_check(wallet_case: WalletCase) -> None:
    """Maintain the venue inventory requirement for any exempt cash sell.

    Given: Local reduction proof and an exempt sell reserved against a stale snapshot.
    When: The fresh venue snapshot still cannot cover its full size.
    Then: The send is refused and no claim starts.
    """
    await wallet_case.observation("0.4")
    await _store_cash_position(wallet_case, 1)
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "25")
    await seed_cap_reduction_exemption(wallet_case.primary, "true")
    request = wallet_case.request(1, OrderSideEnum.SELL)
    await wallet_case.command(request)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXIT_NOT_COVERED):
        await wallet_case.gate().submit(request)
    assert await wallet_case.facts(request.client_order_id) == set()
    wallet_case.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize(
    ("order_cap", "wallet_cap", "refused"),
    [
        ("25", "100", LIVE_ORDER_NOTIONAL_CAP_EXCEEDED),
        ("200", "50", LIVE_WALLET_EXPOSURE_CAP_EXCEEDED),
    ],
)
@pytest.mark.parametrize("setting", ["true", "false", None, "invalid", "encrypted"])
async def test_proven_reduction_passes_the_wallet_caps(
    wallet_case: WalletCase,
    order_cap: str,
    wallet_cap: str,
    refused: str,
    setting: str | None,
) -> None:
    """Reserve and send a full close that a cap would otherwise block.

    Given: Coins worth 100 EUR under a lower order cap or wallet cap.
    When: The owner sells them before and after the position is stored.
    Then: Only the proven close is reserved and sent, and each gate audits it.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, order_cap)
    if setting is not None:
        await seed_cap_reduction_exemption(
            wallet_case.primary,
            "true" if setting == "encrypted" else setting,
            encrypted=setting == "encrypted",
        )
    await wallet_case.set_value(LIVE_WALLET_MAX_EXPOSURE_EUR, wallet_cap)
    wallet_cap_refusal = refused == LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
    await wallet_case.observation("0.4" if wallet_cap_refusal else "1")
    with pytest.raises(CapsViolationError, match=refused):
        await wallet_case.command(wallet_case.request(1.0, OrderSideEnum.SELL))
    await _store_cash_position(wallet_case, 1.0)
    request = wallet_case.request(1.0, OrderSideEnum.SELL)
    if setting != "true":
        with pytest.raises(CapsViolationError, match=refused):
            await wallet_case.command(request)
        wallet_case.venue.create_order.assert_not_awaited()
        async with wallet_case.primary.session() as session:
            assert (
                await session.scalar(
                    select(Control.id).where(Control.message_type == "live-cap-exemption")
                )
                is None
            )
        return
    await wallet_case.command(request)
    wallet_case.venue.balances["XXBT"] = "1"
    await wallet_case.gate().submit(request)
    assert wallet_case.venue.sent().client_order_id == request.client_order_id
    async with wallet_case.primary.session() as session:
        rows = await session.scalars(
            select(Control.payload).where(Control.message_type == "live-cap-exemption")
        )
        assert [json.loads(payload or "{}")["cap"] for payload in rows] == [refused] * (
            1 if wallet_cap_refusal else 2
        )


async def _store_cash_position(wallet_case: WalletCase, quantity: float) -> None:
    """Store the filled buy, its fill and the position that resulted from them."""
    opening = halt_order("opening", side="buy", quantity=quantity, status="filled")
    fill = halt_event("opening", side="buy", size=quantity)
    await _store_opening(wallet_case, opening, fill)


async def _store_opening(wallet_case: WalletCase, opening: TradeCommand, fill: VenueEvent) -> None:
    """Store the position and watermark from the opening fill."""
    projection = await _book_wallet_fill(wallet_case, opening, fill)
    await _store_projection(wallet_case, wallet_case.instrument_id, projection)


async def _store_projection(
    wallet_case: WalletCase, instrument_id: str, projection: FillProjection
) -> None:
    """Store the trader's booked position and venue event watermark for one pair."""
    async with wallet_case.primary.session() as session:
        session.add(
            Position(
                wallet_public_id=wallet_case.credential.wallet_public_id,
                instrument_public_id=instrument_id,
                mode="live",
                quantity=projection["position_qty"],
                realized_pnl=0,
                source_venue_event_id=projection["last_venue_event_id"],
                timestamp=datetime.now(UTC),
                session_id=str(uuid7()),
                sequence_id=1,
            )
        )
        await session.commit()


async def test_episode_reduction_survives_sweep(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the EUR 26 exit admitted by this episode even during the first sweep.

    Given: A latched wallet with a covered EUR 26 lot and the default EUR 25 cap.
    When: A strategy exits immediately after the stop.
    Then: Opt-in allows the close through both gates and no sweep cancels it.
    """
    monkeypatch.setattr(heartbeat, "_OPEN_AT", datetime.now(UTC) - timedelta(hours=1))
    harness = heartbeat._Harness(monkeypatch, heartbeat._approved_outcome())
    await harness.enter()
    harness.age_entry(timedelta(hours=3))
    harness.wallet.price = 65000.0
    await wallet_case.observation("0.0004")
    await _store_cash_position(wallet_case, 0.0004)
    await _stop(wallet_case.rival)
    await harness.check()
    assert harness.emit.await_args is not None
    signal = harness.emit.await_args.args[0]
    assert signal.strength == 0 and signal.max_close_base_qty == Decimal("0.0004")
    request = replace(
        wallet_case.request(float(signal.max_close_base_qty), OrderSideEnum.SELL),
        price=signal.price,
    )
    assert request.price is not None and request.amount * request.price == 26
    with pytest.raises(CapsViolationError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await wallet_case.command(request)
    await seed_cap_reduction_exemption(wallet_case.primary, "true")
    await harness.check()
    assert harness.strengths() == [0.0004, 0.0, 0.0]
    await wallet_case.command(request)
    actor = LiveHaltActor("system", "test", "system")
    assert not (await sweep_live_halt(wallet_case.rival, actor)).results
    await wallet_case.gate().submit(request)
    wallet_case.venue.create_order.assert_awaited_once()
    assert not (await sweep_live_halt(wallet_case.rival, actor)).results
    await wallet_case.set_value("live_trading_mode", "halted")
    state = (await sweep_live_halt(wallet_case.rival, actor)).state
    assert state.episode_id
    async with wallet_case.primary.session() as session:
        await reset_live_halt(session, "review", OWNER_ACTOR, episode_id=state.episode_id)
        await session.commit()
    await _stop(wallet_case.rival)
    assert not (await sweep_live_halt(wallet_case.rival, actor)).results
    async with wallet_case.primary.session() as session:
        await session.execute(update(Position).values(quantity=0.0))
        await session.commit()
    report = await sweep_live_halt(wallet_case.rival, actor)
    assert [row.client_order_id for row in report.results] == [request.client_order_id]


async def test_inventory_identity_from_wallet_acceptance(wallet_case: WalletCase) -> None:
    """Protect an admitted reduction when the venue omits its client id.

    Given: The wallet recorded acceptance before the create command was updated.
    When: The open inventory omits client ids for this order and an unknown one.
    Then: Only the unknown order is cancelled.
    """
    await wallet_case.observation("0.1")
    await _store_cash_position(wallet_case, 0.1)
    await _stop(wallet_case.rival)
    request = wallet_case.request(0.1, OrderSideEnum.SELL)
    await wallet_case.command(request)
    answer = await wallet_case.gate().submit(request)
    assert await wallet_case.venue_id(request.client_order_id) == answer.id
    order = ExchangeOrderSnapshot(
        id=answer.id,
        client_order_id=None,
        symbol=_PAIR,
        side=request.side,
        type=request.type,
        amount=request.amount,
        price=request.price,
        status=ExchangeOrderStatusEnum.OPEN,
        filled=0.0,
        remaining=request.amount,
        timestamp=0.0,
    )
    client = MagicMock()
    client.get_orders = AsyncMock(return_value=[order, replace(order, id="unknown")])
    client.cancel_order = AsyncMock(
        return_value=replace(order, id="unknown", status=ExchangeOrderStatusEnum.CANCELED)
    )
    guard = LiveHaltVenueGuard(
        wallet_case.rival,
        client,
        "kraken",
        wallet_case.credential.wallet_public_id,
        SequenceTracker(),
    )
    await guard.enforce()
    client.cancel_order.assert_awaited_once_with("unknown", _PAIR)


async def test_exit_reservation_waits_for_a_settled_sibling_to_close(
    wallet_case: WalletCase,
) -> None:
    """Keep the cap in force until the sibling's reservation closes.

    Given: A full wallet with a sibling that has settled after its first snapshot.
    When: Another sale asks for a reservation before and after its sibling closes.
    Then: Only the second attempt is a covered exit that can exceed the exposure cap.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    await wallet_case.observation("1")
    sibling = wallet_case.request(0.6, OrderSideEnum.SELL)
    txid = await wallet_case.place(sibling)
    wallet_case.venue.finish(txid, "0.3", "canceled")
    wallet_case.venue.balances["XXBT"] = "0.7"
    await wallet_case.refresh_after(120)
    await wallet_case.refresh_after(120)
    assert {"terminal", "settled"} <= await wallet_case.facts(sibling.client_order_id)
    assert "closed" not in await wallet_case.facts(sibling.client_order_id)
    await wallet_case.set_value(LIVE_WALLET_MAX_EXPOSURE_EUR, "50")
    exit_order = wallet_case.request(0.7, OrderSideEnum.SELL)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(exit_order)
    await wallet_case.refresh_after(120)
    assert await wallet_case.command(exit_order)


async def test_latched_reservation_defers_a_contested_exit_in_a_full_wallet(
    wallet_case: WalletCase,
) -> None:
    """Return a retryable refusal when an external sale holds some of the inventory.

    Given: A latched wallet at its cap and an external sale claiming held inventory.
    When: A protective exit requests more than the remaining unclaimed inventory.
    Then: Admission defers the exit as retryable and writes no reservation facts.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
    await wallet_case.observation("1")
    await _store_cash_position(wallet_case, 1.0)
    sibling = wallet_case.request(0.6, OrderSideEnum.SELL)
    wallet_case.venue.open["MANUAL"] = raw_order(sibling) | {"cl_ord_id": None}
    await wallet_case.refresh_after(11)
    await wallet_case.set_value(LIVE_WALLET_MAX_EXPOSURE_EUR, "50")
    await _stop(wallet_case.rival)
    exit_order = wallet_case.request(0.7, OrderSideEnum.SELL)

    with pytest.raises(CapsViolationError, match=LIVE_HALT_REDUCTION_UNPROVEN):
        await wallet_case.command(exit_order)
    assert await wallet_case.facts(exit_order.client_order_id) == set()


@pytest.mark.parametrize("reported", ["0.1", "0.6"], ids=["contradiction", "agreement"])
async def test_cross_pair_exit_defers_then_retries_on_settlement(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, reported: str
) -> None:
    """Keep a BTC-USD sale's full claim against a BTC-EUR reduction until closure.

    Given: One BTC held and a BTC-USD sale of 0.6 booked at 0.6, with a matching
        or contradictory Kraken total.
    When: A BTC-EUR stop of 0.9 is sent under the latch, then retried.
    Then: Both cases defer initially. Only agreeing settlement lets the same stop send.
    """
    usd_instrument = await _add_pair(wallet_case, "BTC", "USD", 100.0)
    _fx(monkeypatch, wallet_case, 0.8)
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
    await wallet_case.set_value(LIVE_WALLET_MAX_EXPOSURE_EUR, "500")
    await wallet_case.observation("1.0")
    await _store_cash_position(wallet_case, 1.0)
    sibling = replace(wallet_case.request(0.6, OrderSideEnum.SELL), symbol="BTC-USD")
    txid = await wallet_case.place(sibling)
    wallet_case.venue.finish(txid, reported, "canceled", record=False)
    await _record_executions(
        wallet_case, sibling.client_order_id, ("0.6=E1",), None, instrument="BTC-USD"
    )
    events = await wallet_case.primary.get_venue_events_after("kraken.BTC-USD.live", 0)
    assert sibling.leverage is None
    for venue_event in events:
        venue_event["spot_financing"] = "spot"
    projection = TradeService().project_fill_state_from_events(events)
    assert projection["position_qty"] == pytest.approx(0.0)
    assert projection["last_venue_event_id"] == events[-1]["id"]
    await _store_projection(wallet_case, usd_instrument, projection)
    await wallet_case.refresh_after(11)
    if reported == "0.6":
        wallet_case.venue.balances["XXBT"] = "0.95"
    await wallet_case.refresh_after(120)
    wallet_case.venue.balances["XXBT"] = "1.0"
    stop_exit = wallet_case.request(0.9, OrderSideEnum.SELL)
    command_id = await wallet_case.command(stop_exit)
    await _stop(wallet_case.rival)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_REDUCTION_UNPROVEN):
        await wallet_case.gate().submit(stop_exit)
    assert await wallet_case.facts(stop_exit.client_order_id) == set()
    wallet_case.venue.create_order.assert_awaited_once()
    await wallet_case.refresh_after(120)
    if reported == "0.1":
        assert "settled" not in await wallet_case.facts(sibling.client_order_id)
        async with wallet_case.primary.live_wallet_writer(sibling.wallet_public_id) as session:
            await wallet_case.gate().release(session, sibling.client_order_id)
            await session.commit()
        assert "closed" in await wallet_case.facts(sibling.client_order_id)
        await wallet_case.refresh_after(11)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_REDUCTION_UNPROVEN):
            await wallet_case.gate().submit(stop_exit)
    else:
        assert "closed" in await wallet_case.facts(sibling.client_order_id)
        await wallet_case.gate().submit(stop_exit)
        assert wallet_case.venue.sent().client_order_id == stop_exit.client_order_id
    async with wallet_case.primary.session() as session:
        status = await session.scalar(
            select(TradeCommand.status).where(TradeCommand.public_id == command_id)
        )
    assert status == "created"


async def test_executor_never_reuses_an_expired_exit_frame_after_settlement(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the original dispatch TTL through settlement.

    Given: An exit frame held for a sibling order to settle.
    When: The sibling closes after 120 seconds and the original frame retries.
    Then: The stale frame is rejected and the exit never reaches the venue.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
    await wallet_case.set_value(LIVE_WALLET_MAX_EXPOSURE_EUR, "500")
    await wallet_case.observation("1.5")
    await _store_cash_position(wallet_case, 1)
    sibling = wallet_case.request(0.6, OrderSideEnum.SELL)
    txid = await wallet_case.place(sibling)
    wallet_case.venue.finish(txid, "0", "canceled", record=False)
    await wallet_case.refresh_after(11)
    exit_order = wallet_case.request(0.9, OrderSideEnum.SELL)
    await wallet_case.command(exit_order)
    wallet_case.venue.balances["XXBT"] = "1"
    monkeypatch.setattr(wallet_case.client, "find_order_by_client_id", AsyncMock(return_value=None))
    await _stop(wallet_case.rival)
    executor = _wallet_executor(wallet_case)
    monkeypatch.setattr(executor.settings, "trade_command_dispatch_ttl_s", 30.0)
    monkeypatch.setattr(executor, "_read_live_trading_mode", AsyncMock(return_value="enabled"))
    monkeypatch.setattr(executor, "_publish_order_status", AsyncMock(return_value=True))
    monkeypatch.setattr(executor, "_require_final_live_notional", AsyncMock())
    monkeypatch.setattr(executor_base, "datetime", _Clock)
    monkeypatch.setattr(executor_base, "_LIVE_HALT_RETRY_DELAY_S", 0)
    settled = asyncio.Event()
    owns_sendable = executor._owns_sendable_reduction

    async def after_settlement(client_id: str, pending: PendingOrderState) -> bool:
        """Hold the retry at its first read until both account snapshots complete."""
        await settled.wait()
        return await owns_sendable(client_id, pending)

    monkeypatch.setattr(executor, "_owns_sendable_reduction", after_settlement)
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        exit_order.client_order_id, "kraken"
    )
    assert command is not None
    await executor._process_order(order_request_from_command(command))
    wallet_case.venue.create_order.assert_awaited_once()
    assert exit_order.client_order_id in executor.pending_orders
    [retry] = executor._live_halt_retry_tasks
    await wallet_case.refresh_after(120)
    await wallet_case.refresh_after(11)
    assert "closed" in await wallet_case.facts(sibling.client_order_id)
    settled.set()
    await retry
    wallet_case.venue.create_order.assert_awaited_once()
    assert await wallet_case.facts(exit_order.client_order_id) == set()
    events = await wallet_case.primary.get_order_lifecycle_events([exit_order.client_order_id])
    assert [entry["event_type"] for entry in events] == ["order_rejected"]


async def test_operator_close_keeps_exit_deferred_until_snapshots_agree(
    wallet_case: WalletCase,
) -> None:
    """Hold an exit through an operator close and two disagreeing account reads.

    Given: A BTC sale with an operator close and a latched halt.
    When: The exit retries as the account reads first disagree and then agree.
    Then: The exit is deferred until the reads agree, then it sends.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "200")
    await wallet_case.set_value(LIVE_WALLET_MAX_EXPOSURE_EUR, "500")
    await wallet_case.observation("1.5")
    await _store_cash_position(wallet_case, 1)
    sibling = wallet_case.request(0.6, OrderSideEnum.SELL)
    txid = await wallet_case.place(sibling)
    del wallet_case.venue.open[txid]
    stop_exit = wallet_case.request(0.9, OrderSideEnum.SELL)
    await wallet_case.command(stop_exit)
    wallet_case.venue.balances["XXBT"] = "1"
    await _stop(wallet_case.rival)
    _Clock.offset += timedelta(seconds=120)
    async with wallet_case.primary.live_wallet_writer(sibling.wallet_public_id) as session:
        await wallet_case.gate().release(session, sibling.client_order_id)
        await session.commit()
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_REDUCTION_UNPROVEN):
        await wallet_case.gate().submit(stop_exit)
    wallet_case.venue.balances["XXBT"] = "0.95"
    _Clock.offset += timedelta(seconds=11)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_REDUCTION_UNPROVEN):
        await wallet_case.gate().submit(stop_exit)
    _Clock.offset += timedelta(seconds=11)
    await wallet_case.gate().submit(stop_exit)
    assert wallet_case.venue.sent().client_order_id == stop_exit.client_order_id
