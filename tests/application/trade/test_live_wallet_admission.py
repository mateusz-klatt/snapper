"""Exercise live Kraken wallet admission on real isolated database connections.

Every case goes through the real command writer, gate, store and Kraken adapter.
Only the venue's HTTP answers and the clock are replaced.
"""

import asyncio
import contextlib
import copy
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import tzinfo
from decimal import Decimal
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from typing import ClassVar
from typing import Self
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import ccxt
import pytest
from loguru import logger
from sqlalchemy import delete
from sqlalchemy import event
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update
from sqlalchemy.engine.interfaces import DBAPIConnection
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool
from sqlalchemy.pool import ConnectionPoolEntry
from sqlalchemy.schema import CreateSchema
from sqlalchemy.schema import DropSchema

from snapper.application.engine.service import TradingEngineService
from snapper.application.notify.live_wallet_paging import LIVE_WALLET_SAFETY_TOPIC
from snapper.application.notify.live_wallet_paging import LiveWalletSafetyPage
from snapper.application.notify.live_wallet_paging import build_stalled_fill_alert_rows
from snapper.application.notify.sidecar import NotifySidecar
from snapper.application.trade import live_wallet_admission
from snapper.application.trade import live_wallet_reconciliation
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.command_request import order_request_from_command
from snapper.application.trade.live_notional import LiveMarkUnavailableError
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import LiveWalletSubmitAlreadyStartedError
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.live_wallet_admission import wallet_command_admission
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.live_wallet_reconciliation import WalletReleaseRefusedError
from snapper.application.trade.live_wallet_reconciliation import WalletSafetyIssue
from snapper.application.trade.outbox import OutboxDispatcher
from snapper.application.trade.reconciler import ReconciliationLoop
from snapper.config.credentials import CredentialVersion
from snapper.core.command_material import TradeCommandMaterialUnavailableError
from snapper.core.json_types import JsonObject
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_DEFAULTS
from snapper.core.live_wallet_risk import LIVE_WALLET_EXIT_NOT_COVERED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderReport
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.core.partitioning import ShardOwnership
from snapper.core.strategy_order_cap import LiveStrategyOrderPolicy
from snapper.core.types import OrderEventEnum
from snapper.data import live_wallet_store
from snapper.data.live_wallet_fills import UnsentWalletOrder
from snapper.data.live_wallet_fills import stalled_wallet_fills
from snapper.data.live_wallet_fills import unsent_wallet_orders
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import AlertEvent
from snapper.data.models import Base
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Order
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import User
from snapper.data.models import VenueEvent
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.errors import KrakenOrderCredentialsError
from snapper.infrastructure.exchanges.errors import KrakenOrderValidationError
from snapper.infrastructure.exchanges.errors import OrderLimitPriceUnconfirmedError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken import _wallet_order_leverage
from snapper.messaging.executors.base import PendingOrderState
from snapper.messaging.executors.kraken import KrakenOrderExecutor
from snapper.messaging.infrastructure.publisher import MessagePublisher
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderRequestData
from tests.data.test_apns_admission_pg_witness import _SKIP_REASON
from tests.data.test_apns_admission_pg_witness import _WITNESS_URL
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.kraken_account import ACCOUNT_B
from tests.helpers.kraken_account import KrakenAccount
from tests.helpers.kraken_account import margin_position
from tests.helpers.kraken_account import raw_order
from tests.helpers.live_admission import admitting_caps_enforcer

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
        """Prove with the real writer that exactly this much capacity is left."""
        with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
            await self.command(self.request(amount + 0.001))
        assert await self.command(self.request(amount))


@pytest.fixture(autouse=True)
def wallet_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give the wallet modules one movable clock, reset for every test."""
    monkeypatch.setattr(_Clock, "offset", timedelta(0))
    for module in (live_wallet_admission, live_wallet_reconciliation, live_wallet_store):
        monkeypatch.setattr(module, "datetime", _Clock)


@pytest.fixture
async def wallet_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[WalletCase]:
    """Seed one live wallet and its pricing catalog in an isolated file-backed SQLite DB."""
    url = f"sqlite+aiosqlite:///{(tmp_path / 'wallet.db').as_posix()}"
    primary, rival = SQLAlchemyRepository(url), SQLAlchemyRepository(url)
    try:
        await primary.create_all()
        yield await _seed_wallet_case(primary, rival, monkeypatch)
    finally:
        await primary.engine.dispose()
        await rival.engine.dispose()


async def _add_wallet(repository: SQLAlchemyRepository, label: str) -> CredentialVersion:
    """Persist one live wallet with a Kraken credential."""
    now = datetime.now(UTC)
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
    credential = await _add_wallet(primary, "live test")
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
    """Seed the wallet in a unique schema of the opt-in scratch database."""
    assert _WITNESS_URL is not None
    url = _WITNESS_URL.render_as_string(hide_password=False)
    control, primary, rival = (SQLAlchemyRepository(url) for _ in range(3))
    schema = f"wallet_{uuid7().hex}"
    try:
        async with control.engine.begin() as connection:
            await connection.execute(CreateSchema(schema))
        _use_witness_schema(primary, schema)
        _use_witness_schema(rival, schema)
        tables = [
            model.__table__
            for model in (
                Wallet,
                WalletCredential,
                Setting,
                Instrument,
                InstrumentSpec,
                Symbol,
                Candle,
                Order,
                TradeCommand,
                VenueEvent,
                LiveWalletReservation,
                LiveWalletReservationFact,
                LiveWalletObservation,
            )
        ]
        async with primary.engine.begin() as connection:
            await connection.run_sync(lambda sync: Base.metadata.create_all(sync, tables=tables))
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


async def _expired_order(wallet_case: WalletCase) -> OrderRequestData:
    """Create a lost acknowledgement with an expired claim and no stored venue ID."""
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await _dispatch(wallet_case, request, 300, 290)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(request)
    _Clock.offset = timedelta(minutes=3)
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    return order_request_from_command(command)


async def _wait_for_adoption_lock(case: WalletCase, adoption: asyncio.Task[None]) -> None:
    """Observe the adopter waiting for the verifier's PostgreSQL advisory lock."""
    waiting = text(
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' "
        "AND classid = CAST(hashtext('execution_fence') AS oid) "
        "AND objid = CAST(hashtext(:wallet) AS oid) AND NOT granted)"
    )
    async with asyncio.timeout(5), case.primary.session() as observer:
        while not adoption.done():
            if await observer.scalar(waiting, {"wallet": case.credential.wallet_public_id}):
                return
            await asyncio.sleep(0.02)
    pytest.fail("Adoption bypassed the wallet fence")


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
@pytest.mark.parametrize("path", ["ambiguous", "dispatched"])
async def test_postgresql_adoption_serializes_with_absence_guard(
    monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    """Serialize a rival's acceptance against an active absence decision.

    Given: Two independent PostgreSQL engines and an expired send.
    When: A rival waits to adopt during REJECTED and runs first after the fence opens.
    Then: The durable rejection precedes acceptance in the same order as publication.
    """
    async with _postgresql_case(monkeypatch) as case:
        order = await _expired_order(case)
        cid = order.client_order_id
        verifier, lookup, publish = _sweep_executor(case, monkeypatch, ttl=30.0)
        lookup.side_effect = None
        lookup.return_value = None
        rival = _wallet_executor(case)
        rival.repository = case.rival
        accepted = AsyncMock(return_value=True)
        monkeypatch.setattr(rival, "_publish_order_status", accepted)
        monkeypatch.setattr("snapper.messaging.executors.kraken._ABSENCE_PUBLISH_TIMEOUT_S", 6.0)
        writer = case.primary.live_wallet_writer
        adoptions: list[asyncio.Task[None]] = []

        @contextlib.asynccontextmanager
        async def yield_to_adopter(wallet_id: str) -> AsyncIterator[AsyncSession]:
            """Let the waiting writer finish before any unfenced follow-up work."""
            async with writer(wallet_id) as session:
                yield session
            await asyncio.gather(*adoptions)

        async def reject(frame: OrderRequestData, event: OrderEventEnum) -> bool:
            """Queue a competing acceptance during the final negative decision."""
            assert frame.client_order_id == cid and event == OrderEventEnum.REJECTED
            adoption = tasks.create_task(
                rival._finalize_accepted_submit(order, "OLATE", adopted=True)
            )
            adoptions.append(adoption)
            await _wait_for_adoption_lock(case, adoption)
            accepted.assert_not_awaited()
            return True

        monkeypatch.setattr(case.primary, "live_wallet_writer", yield_to_adopter)
        publish.side_effect = reject
        async with asyncio.TaskGroup() as tasks:
            if path == "ambiguous":
                monkeypatch.setattr(verifier, "_ambiguous_verify_delays", lambda _: (0, 0))
                pending = PendingOrderState(request=order, submit_ambiguous=True)
                verifier.pending_orders[cid] = pending
                assert await verifier._verify_ambiguous_submit(order, pending, None)
            else:
                await verifier._verify_unresolved_dispatched(set())
                await verifier._verify_unresolved_dispatched(set())
        assert lookup.await_count == 2
        publish.assert_awaited_once()
        accepted.assert_awaited_once_with(order, OrderEventEnum.ACCEPTED, "OLATE", reason="adopted")
        assert await case.venue_id(cid) == "OLATE"
        events = await case.primary.get_order_lifecycle_events([cid])
        assert [row["event_type"] for row in events] == ["order_rejected", "order_accepted"]
        assert events[0]["id"] < events[1]["id"]
        async with case.gate().guard_absence(cid) as eligible:
            assert not eligible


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
    await wallet_case.refresh_after(1)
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
    await wallet_case.refresh_after(1)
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
    await wallet_case.refresh_after(1)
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
    await wallet_case.refresh_after(1)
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
    await wallet_case.refresh_after(1)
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
    When: Opening and closing both happen between two snapshots.
    Then: Both reservations close without any link between trades, postings and lots.
    """
    await wallet_case.observation("0")
    buy = replace(wallet_case.request(0.2), leverage=2)
    wallet_case.venue.finish(await wallet_case.place(buy), "0.2")
    wallet_case.venue.positions = {"lot": margin_position("buy", "0.2")}
    sell = _margin(wallet_case.request(float(closed), OrderSideEnum.SELL), 2)
    wallet_case.venue.finish(await wallet_case.place(sell), closed)
    wallet_case.venue.positions = {"lot": margin_position("buy", "0.2", closed=closed)}
    await wallet_case.refresh_after(1)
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
                patched.setattr(
                    wallet_case.client, "read_wallet_open_orders", AsyncMock(return_value=())
                )
            await wallet_case.refresh_after(1)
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
    monkeypatch.setattr(wallet_case.client, "read_wallet_open_orders", AsyncMock(return_value=()))
    await wallet_case.refresh_after(1)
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
    await wallet_case.refresh_after(1)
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
    await wallet_case.refresh_after(1)
    assert await wallet_case.facts(client_id) == {"started", "unusable_report", "terminal"}


async def test_cancelled_order_without_fill_returns_its_capacity(wallet_case: WalletCase) -> None:
    """Close an unfilled order after one confirming snapshot.

    Given: An order cancelled with an explicit executed quantity of zero.
    When: The settlement delay has passed.
    Then: One snapshot returns the capacity.
    """
    await wallet_case.observation("0.8")
    txid = await wallet_case.place(wallet_case.request(0.2))
    wallet_case.venue.finish(txid, "0.00000000", "canceled")
    await wallet_case.refresh_after(1)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.01))
    await wallet_case.refresh_after(70)
    await wallet_case.require_room(0.2)


async def test_settlement_delay_is_configurable(wallet_case: WalletCase) -> None:
    """Apply the operator's delay instead of the default.

    Given: A delay of 300 seconds and an expired order.
    When: 200 and then 400 seconds have passed.
    Then: Only the later snapshot returns the capacity.
    """
    await wallet_case.set_value("live_wallet_settlement_delay_seconds", "300")
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    wallet_case.venue.finish(txid, "0", "expired")
    await wallet_case.refresh_after(1)
    await wallet_case.refresh_after(200)
    assert "closed" not in await wallet_case.facts(client_id)
    await wallet_case.refresh_after(200)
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
    await wallet_case.refresh_after(1)
    await wallet_case.refresh_after(61)
    assert "settled" in await wallet_case.facts(client_id)
    await wallet_case.set_value("live_wallet_settlement_delay_seconds", "100")
    await wallet_case.refresh_after(30)
    await wallet_case.refresh_after(20)
    assert "closed" not in await wallet_case.facts(client_id)
    await wallet_case.refresh_after(20)
    assert "closed" in await wallet_case.facts(client_id)


async def test_one_snapshot_pair_closes_one_filled_order(wallet_case: WalletCase) -> None:
    """Limit what two stale reads can release to one order.

    Given: Three buys Kraken reports as filled and one as cancelled, while its balance stays stale.
    When: Snapshot after snapshot misses the same fills.
    Then: The cancelled order needs no pair, and each filled one needs a pair of its own. The
        oldest report goes first and no snapshot serves two of them.
    """
    await wallet_case.observation("0")
    orders = [await wallet_case.place(wallet_case.request(0.2)) for _ in range(4)]
    ids = [str(wallet_case.venue.open[txid]["cl_ord_id"]) for txid in orders]
    wallet_case.venue.finish(orders[3], "0", "canceled")
    for txid in (orders[2], orders[0], orders[1]):
        wallet_case.venue.finish(txid, "0.2")
        await wallet_case.refresh_after(1)

    async def closed() -> list[int]:
        """List the closed orders by position."""
        return [i for i, key in enumerate(ids) if "closed" in await wallet_case.facts(key)]

    await wallet_case.refresh_after(70)
    seen = [await closed()]
    for _ in range(6):
        await wallet_case.refresh_after(30)
        seen.append(await closed())
    assert seen == [[3], [2, 3], [2, 3], [0, 2, 3], [0, 2, 3], [0, 1, 2, 3], [0, 1, 2, 3]]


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
    filled, cancelled, _ = [await wallet_case.place(wallet_case.request(0.1)) for _ in range(3)]
    client_id = str(wallet_case.venue.open[filled]["cl_ord_id"])
    wallet_case.venue.finish(filled, "0.1")
    wallet_case.venue.finish(cancelled, "0", "canceled")
    await wallet_case.refresh_after(1)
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


async def _dispatch(
    wallet_case: WalletCase, request: ExchangeOrderRequest, created: float, dispatched: float | None
) -> None:
    """Reserve a command and date its creation and dispatch this many seconds ago."""
    await wallet_case.command(request)
    now = datetime.now(UTC)
    async with wallet_case.primary.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.client_order_id == request.client_order_id)
            .values(
                status="dispatched",
                created_at=now - timedelta(seconds=created),
                dispatched_at=None if dispatched is None else now - timedelta(seconds=dispatched),
            )
        )
        await session.commit()


def _sweep_executor(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, *, ttl: float, published: bool = True
) -> tuple[KrakenOrderExecutor, AsyncMock, AsyncMock]:
    """Build an executor whose venue lookup fails and whose broker answers as told."""
    executor = _wallet_executor(wallet_case)
    lookup, publish = AsyncMock(side_effect=TimeoutError), AsyncMock(return_value=published)
    monkeypatch.setattr(executor.settings, "trade_command_dispatch_ttl_s", ttl)
    monkeypatch.setattr(wallet_case.client, "find_order_by_client_id", lookup)
    monkeypatch.setattr(executor, "_publish_order_status", publish)
    return executor, lookup, publish


@pytest.mark.parametrize("ttl", [0.0, 30.0])
@pytest.mark.parametrize(
    ("created", "dispatched"), [(200, None), (200, 190), (7_200, 7_190), (864_000, 863_000)]
)
async def test_unsent_command_is_ended_at_any_age(
    wallet_case: WalletCase,
    monkeypatch: pytest.MonkeyPatch,
    ttl: float,
    created: float,
    dispatched: float | None,
) -> None:
    """End a dispatched command whose frame was dropped, without asking Kraken.

    Given: A covered sale whose frame was dropped, at any age, with and without the dispatch
        time limit, while the venue lookup keeps failing.
    When: The executor verifies its dispatched commands and the frame then arrives late.
    Then: The units can be sold again, the order is rejected like any other rejection, and the
        late frame reaches Kraken neither before nor after another verification.
    """
    await wallet_case.observation("0.2")
    sale = wallet_case.request(0.2, OrderSideEnum.SELL)
    await _dispatch(wallet_case, sale, created, dispatched)
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=ttl)
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        sale.client_order_id, "kraken"
    )
    assert command is not None
    await executor._verify_unresolved_dispatched(set())
    lookup.assert_not_awaited()
    assert await wallet_case.facts(sale.client_order_id) == {"closed"}
    assert [call.args[1] for call in publish.await_args_list] == [OrderEventEnum.REJECTED]
    events = await wallet_case.primary.get_order_lifecycle_events([sale.client_order_id])
    assert [(entry["event_type"], entry["error"]) for entry in events] == [
        ("order_rejected", "dispatched command was never sent to the venue")
    ]
    await ReconciliationLoop("kraken", wallet_case.primary, MagicMock())._reconcile_cycle()
    stored = await wallet_case.primary.get_current_trade_command_status(command["public_id"])
    assert stored == "rejected"
    monkeypatch.setattr(executor, "_refuse_before_live_submit", AsyncMock(return_value=False))
    monkeypatch.setattr(executor, "_require_final_live_notional", AsyncMock())
    await executor._process_order(order_request_from_command(command))
    await executor._verify_unresolved_dispatched(set())
    wallet_case.venue.create_order.assert_not_awaited()
    again = wallet_case.request(0.2, OrderSideEnum.SELL)
    await wallet_case.command(again)
    await wallet_case.gate().submit(again)
    assert wallet_case.venue.sent().client_order_id == again.client_order_id


@pytest.mark.parametrize("state", ["claimed", "just_dispatched", "unreadable", "unreserved"])
async def test_possibly_sent_command_still_asks_the_venue(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    """Treat a command as never sent only when the ledger proves it.

    Given: An old command that holds a claim, left the outbox a moment ago, whose ledger cannot
        be read, or that has no reservation.
    When: The executor verifies its dispatched commands.
    Then: It asks Kraken as before, publishes nothing and leaves the reservation alone.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await _dispatch(wallet_case, request, 7_200, 5 if state == "just_dispatched" else 7_190)
    if state == "claimed":
        await wallet_case.gate().submit(request)
    if state == "unreserved":
        async with wallet_case.primary.session() as session:
            await session.execute(delete(LiveWalletReservation))
            await session.commit()
    if state == "unreadable":
        monkeypatch.setattr(LiveWalletStore, "close_unsent", AsyncMock(side_effect=OSError))
    executor, lookup, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    await executor._verify_unresolved_dispatched(set())
    lookup.assert_awaited_once()
    publish.assert_not_awaited()
    expected = {"started"} if state == "claimed" else set()
    assert await wallet_case.facts(request.client_order_id) == expected


@pytest.mark.parametrize("lost", ["publish", "event"])
async def test_unsent_command_is_rejected_again_after_a_lost_step(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, lost: str
) -> None:
    """Finish the rejection after a broker or database failure between its steps.

    Given: A reservation that closed as never sent while its rejection could not be published
        or recorded.
    When: A restarted executor verifies the same command.
    Then: It publishes and records the rejection, and the reservation stays closed once.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await _dispatch(wallet_case, request, 300, 290)
    first, _, _ = _sweep_executor(wallet_case, monkeypatch, ttl=30.0, published=lost != "publish")
    if lost == "event":
        monkeypatch.setattr(first, "_record_venue_event", AsyncMock(side_effect=OSError))
    await first._verify_unresolved_dispatched(set())
    assert await wallet_case.facts(request.client_order_id) == {"closed"}
    read = wallet_case.primary.get_order_lifecycle_events
    assert await read([request.client_order_id]) == []
    second, _, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    await second._verify_unresolved_dispatched(set())
    publish.assert_awaited_once()
    events = await read([request.client_order_id])
    assert [entry["event_type"] for entry in events] == ["order_rejected"]


async def test_unsent_command_that_cannot_be_rebuilt_frees_its_capacity(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Return the capacity even when no rejection can be addressed.

    Given: A never sent command with terms the dispatch payload does not accept.
    When: The executor verifies it.
    Then: The reservation closes and nothing is published.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await _dispatch(wallet_case, request, 300, 290)
    executor, _, publish = _sweep_executor(wallet_case, monkeypatch, ttl=30.0)
    monkeypatch.setattr(executor, "_reconstruct_dispatched_order", MagicMock(return_value=None))
    await executor._verify_unresolved_dispatched(set())
    assert await wallet_case.facts(request.client_order_id) == {"closed"}
    publish.assert_not_awaited()


@pytest.mark.parametrize("first", ["claim", "close"])
async def test_claim_and_never_sent_close_exclude_each_other(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, first: str
) -> None:
    """Let exactly one of the send claim and the never sent close win the wallet fence.

    Given: One reserved order, a late frame about to claim it and a second connection that is
        about to close it as never sent.
    When: The first holds the fence with its work uncommitted while the other one starts.
    Then: A claim keeps the reservation and is sent once, a close refuses the frame before the
        transport, and a replay of the frame is never sent again.
    """
    await wallet_case.observation("0.2")
    request = wallet_case.request(0.2, OrderSideEnum.SELL)
    await wallet_case.command(request)
    recorded, holding, release = (asyncio.Event() for _ in range(3))
    record, commit = LiveWalletStore.record_fact, AsyncSession.commit

    def noted(store: LiveWalletStore, client_id: str, fact: str, detail: JsonObject) -> None:
        """Notice the first ledger step of either side."""
        record(store, client_id, fact, detail)
        recorded.set()

    async def held_commit(session: AsyncSession) -> None:
        """Keep the fence over the first ledger step until the other side has started."""
        if recorded.is_set() and not holding.is_set():
            await session.flush()
            holding.set()
            await release.wait()
        await commit(session)

    with monkeypatch.context() as patch:
        patch.setattr(LiveWalletStore, "record_fact", noted)
        patch.setattr(AsyncSession, "commit", held_commit)
        claim = wallet_case.gate().submit
        close = wallet_case.gate(wallet_case.rival).close_unsent
        if first == "claim":
            winner = asyncio.create_task(claim(request))
            await holding.wait()
            loser = asyncio.create_task(close(request.client_order_id))
        else:
            winner = asyncio.create_task(close(request.client_order_id))
            await holding.wait()
            loser = asyncio.create_task(claim(request))
        await asyncio.sleep(0.3)
        assert not winner.done() and not loser.done()
        wallet_case.venue.create_order.assert_not_awaited()
        release.set()
        results = await asyncio.gather(winner, loser, return_exceptions=True)
    if first == "claim":
        assert results[1] is False
        assert await wallet_case.facts(request.client_order_id) == {"started"}
    else:
        assert results[0] is True
        assert isinstance(results[1], LiveSubmitRefusalError)
        assert await wallet_case.facts(request.client_order_id) == {"closed"}
    sent = 1 if first == "claim" else 0
    with pytest.raises((LiveSubmitRefusalError, LiveWalletSubmitAlreadyStartedError)):
        await claim(request)
    assert wallet_case.venue.create_order.await_count == sent


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
@pytest.mark.parametrize("first", ["claim", "close"])
async def test_postgresql_claim_and_never_sent_close_exclude_each_other(
    monkeypatch: pytest.MonkeyPatch, first: str
) -> None:
    """Run both orders of the same race through PostgreSQL advisory locks.

    Given: Two independent engines on an opt-in scratch database with an isolated schema.
    When: A late frame claims and another connection closes the same reservation.
    Then: The wallet fence lets exactly one of them win, in either order.
    """
    async with _postgresql_case(monkeypatch) as case:
        await test_claim_and_never_sent_close_exclude_each_other(case, monkeypatch, first)


async def test_unsent_scan_matches_wallet_and_kraken_submit(wallet_case: WalletCase) -> None:
    """Distinguish two wallets sharing a client ID from unrelated commands.

    Given: Two reservations and orders on other wallets and exchanges with the same ID.
    When: The sidecar selects old unsent Kraken create and submit commands.
    Then: Each matching wallet gets its own page, without repeats for replace or cancel.
    """
    request = wallet_case.request(0.1)
    client_id = request.client_order_id
    first, second = wallet_case.credential.wallet_public_id, str(uuid7())
    async with wallet_case.primary.session() as session:
        for wallet_id, instrument in ((first, _PAIR), (second, "ETH-EUR")):
            session.add(
                LiveWalletReservation(
                    wallet_id=wallet_id,
                    client_id=client_id,
                    intent={"instrument": instrument},
                    upper_eur="10",
                )
            )
        for wallet_id, exchange, kind in (
            (first, "kraken", "create"),
            (second, "kraken", "submit"),
            (str(uuid7()), "kraken", "create"),
            (first, "kraken_futures", "create"),
            (second, "kraken", "replace"),
            (second, "kraken", "cancel"),
        ):
            row = wallet_case.command_row(request, exchange=exchange)
            row["wallet_public_id"] = wallet_id
            row["command_type"] = kind
            session.add(TradeCommand(**row))
        await session.commit()
        orders = await unsent_wallet_orders(session, datetime.now(UTC))
    assert len(orders) == 2
    assert set(orders) == {
        UnsentWalletOrder(first, client_id, _PAIR),
        UnsentWalletOrder(second, client_id, "ETH-EUR"),
    }
    repository = MagicMock(
        session=wallet_case.primary.session,
        list_users_with_permission=AsyncMock(return_value=["admin"]),
    )
    pages = await build_stalled_fill_alert_rows(repository, datetime.now(UTC) + timedelta(hours=1))
    assert len({page["dedup_key"] for page in pages}) == 2


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_postgresql_unsent_scan_matches_wallet_and_kraken_submit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise the ``unsent_wallet_orders`` tuple IN predicate on PostgreSQL.

    Given: An opt-in PostgreSQL witness database where ``trade_commands.wallet_public_id``
        is native UUID and ``live_wallet_reservations.wallet_id`` is VARCHAR(36).
    When: ``unsent_wallet_orders`` queries reservations across wallets and exchanges.
    Then: PostgreSQL executes the tuple IN predicate without type errors and returns
        both matching wallet orders.
    """
    async with _postgresql_case(monkeypatch) as case:
        async with case.primary.session() as session:
            cmd_type = await session.scalar(
                text(
                    "SELECT data_type FROM information_schema.columns "
                    "WHERE table_schema = current_schema() "
                    "AND table_name = 'trade_commands' AND column_name = 'wallet_public_id'"
                )
            )
            res_type = await session.scalar(
                text(
                    "SELECT data_type FROM information_schema.columns "
                    "WHERE table_schema = current_schema() "
                    "AND table_name = 'live_wallet_reservations' AND column_name = 'wallet_id'"
                )
            )
        assert cmd_type == "uuid"
        assert res_type == "character varying"
        await test_unsent_scan_matches_wallet_and_kraken_submit(case)


async def test_empty_unsent_scan_skips_command_query(wallet_case: WalletCase) -> None:
    """Avoid reading commands on the normal empty scan.

    Given: A wallet without reservations.
    When: The sidecar queries unsent orders.
    Then: One query establishes that there is nothing to report.
    """
    statements = MagicMock()
    engine = wallet_case.primary.engine.sync_engine
    event.listen(engine, "before_cursor_execute", statements)
    try:
        async with wallet_case.primary.session() as session:
            assert await unsent_wallet_orders(session, datetime.now(UTC)) == []
    finally:
        event.remove(engine, "before_cursor_execute", statements)
    statements.assert_called_once()


async def test_reservation_that_is_never_sent_is_paged(wallet_case: WalletCase) -> None:
    """Tell administrators about an order that keeps capacity without being sent.

    Given: An old queued command, one that was sent, one that closed and one created just now.
    When: The wallet scan runs.
    Then: Each administrator gets one page, for the queued order only, and none once it closes.
    """
    await wallet_case.observation("0")
    requests = [wallet_case.request(0.1) for _ in range(4)]
    queued, sent, closed, _ = requests
    for request in requests:
        await wallet_case.command(request)
    await wallet_case.gate().submit(sent)
    assert await wallet_case.gate().close_unsent(closed.client_order_id)
    now = datetime.now(UTC)
    async with wallet_case.primary.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(
                TradeCommand.client_order_id.in_([item.client_order_id for item in requests[:3]])
            )
            .values(created_at=now - timedelta(minutes=11))
        )
        await session.commit()
    repository = MagicMock(
        session=wallet_case.primary.session,
        list_users_with_permission=AsyncMock(return_value=["one", "two"]),
    )
    rows = await build_stalled_fill_alert_rows(repository, now)
    key = f"live_wallet_unsent.{wallet_case.credential.wallet_public_id}.{queued.client_order_id}"
    assert [(row["user_public_id"], row["dedup_key"]) for row in rows] == [
        ("one", key),
        ("two", key),
    ]
    assert "never sent" in str(rows[0]["body"])
    assert await wallet_case.gate().close_unsent(queued.client_order_id)
    assert await build_stalled_fill_alert_rows(repository, now) == []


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


async def test_admission_and_send_need_one_connection(wallet_case: WalletCase) -> None:
    """Read settings and marks on the connection that holds the fence.

    Given: A pool of exactly one connection and a wallet with a position and a resting order.
    When: A second order is admitted, sent and reconciled.
    Then: Nothing waits for another connection.
    """
    await wallet_case.observation("0.2")
    await wallet_case.place(wallet_case.request(0.2))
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
        request = wallet_case.request(0.2)
        assert await wallet_case.command(request, repository)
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
        await test_admission_and_send_need_one_connection(case)


async def test_unstored_venue_id_does_not_fail_the_placement(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Return Kraken's answer even when its ID cannot be stored at once.

    Given: A database that fails right after Kraken accepted an order.
    When: Periodic refreshes run during and after the database fault.
    Then: The caller gets the answer, and retries alert until they store the ID. An answer
        without an ID stores nothing.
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
    publisher.send.assert_awaited_once()
    assert publisher.send.await_args.args[1].client_order_id == request.client_order_id
    await executor._refresh_kraken_wallet_exposure()
    await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    assert publisher.send.await_count == 2
    assert publisher.send.await_args.args[1].client_order_id == request.client_order_id
    assert await wallet_case.venue_id(request.client_order_id) is None
    monkeypatch.setattr(wallet_case.rival, "live_wallet_writer", writer)
    await executor._refresh_kraken_wallet_exposure()
    assert await wallet_case.venue_id(request.client_order_id) == "O1"
    await executor._refresh_kraken_wallet_exposure()
    await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    assert publisher.send.await_count == 2
    wallet_case.venue.create_order.assert_awaited_once()
    unnamed = wallet_case.request(0.1)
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
    unknown = wallet_case.request(0.2)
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
        await wallet_case.command(wallet_case.request(0.01))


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
    command_id = await wallet_case.command(oversell)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXIT_NOT_COVERED):
        await wallet_case.gate().submit(oversell)
    assert create.await_count == sent
    await wallet_case.primary.update_trade_command_status(
        public_id=command_id,
        new_status="failed",
        bus_time=datetime.now(UTC),
        session_id=str(uuid7()),
        sequence_id=2,
    )
    await wallet_case.gate().refresh()
    assert await wallet_case.facts(oversell.client_order_id) == {"closed"}
    covered = _margin(wallet_case.request(0.05, OrderSideEnum.SELL), leverage)
    await wallet_case.command(covered)
    await wallet_case.gate().submit(covered)
    assert create.await_count == sent + 1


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
        replace(wallet_case.request(0.18), type=ExchangeOrderTypeEnum.MARKET, price=None)
        for _ in range(2)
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
    await wallet_case.refresh_after(1)
    await wallet_case.refresh_after(70)
    await wallet_case.refresh_after(30)
    assert "closed" in await wallet_case.facts(request.client_order_id)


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
    assert await wallet_case.command(wallet_case.request(0.1))
    await credential_until(datetime.now(UTC))
    await twin.gate().refresh()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await twin.command(twin.request(0.1))
    await credential_until(KNOWN_TO_MAX)
    wallet_case.venue.finish(txid, "0", "canceled")
    await wallet_case.refresh_after(1)
    await wallet_case.refresh_after(70)
    await credential_until(datetime.now(UTC))
    await twin.gate().refresh()
    assert await twin.command(twin.request(0.1))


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
    When: The stale executor refreshes twice and cancels its existing order.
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
    await wallet_case.command(request)
    placed = await executor._place_wallet_checked_order(wallet_case.client, request)
    await _rotate_credential(wallet_case)
    wallet_case.venue.calls.clear()
    await executor._refresh_kraken_wallet_exposure()
    await send_started.wait()
    await executor._refresh_kraken_wallet_exposure()
    assert wallet_case.venue.calls == []
    await _cancel_wallet_order(executor, request, placed.id, monkeypatch)
    send_allowed.set()
    await asyncio.gather(*executor._portfolio_drift_notification_tasks)
    assert publisher.send.await_count == 2
    topic, page = publisher.send.await_args.args
    assert topic == LIVE_WALLET_SAFETY_TOPIC
    assert page.wallet_public_id == request.wallet_public_id and page.client_order_id is None


async def _cancel_wallet_order(
    executor: KrakenOrderExecutor,
    request: ExchangeOrderRequest,
    venue_id: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancel an existing order through the executor with its still-loaded client."""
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
        )
    )
    cancel_order.assert_awaited_once_with(venue_id, request.symbol)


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

    async def insert_after_failure(row: AlertEventInsertRow) -> str | None:
        """Leave the first recipient's failed write eligible for a resend."""
        if write.await_count == 1:
            raise RuntimeError("alert database unavailable")
        return await insert(row)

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
    await rotated.place(rotated.request(0.1))
    rotated.venue.finish(txid, "0.2")
    rotated.venue.balances["XXBT"] = "0.2"
    await rotated.refresh_after(1)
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
    assert await moved.command(moved.request(0.1))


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
    assert await moved.command(moved.request(0.1))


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
    When: The operator tries to release it twice, with a delay between attempts.
    Then: The first refuses and commits the terminal report, and the second releases it.
    """
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    client_id = wallet_case.venue.sent().client_order_id
    _Clock.offset += timedelta(seconds=500)
    wallet_case.venue.finish(txid, "0.2")
    wallet_id = wallet_case.credential.wallet_public_id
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


async def test_halted_mode_rolls_the_claim_back(wallet_case: WalletCase) -> None:
    """Read the trading mode in the claim's own transaction.

    Given: A reserved order and a mode changed to halted.
    When: The order reaches the send boundary, and later the mode is enabled again.
    Then: The first attempt leaves no claim, so the second one can send.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0")
    await wallet_case.command(request)
    await wallet_case.set_value("live_trading_mode", "halted")
    with pytest.raises(LiveSubmitRefusalError, match="live_trading_mode_blocks_submit"):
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


async def test_executor_preserves_the_original_send_claim(wallet_case: WalletCase) -> None:
    """Reject redelivery without rejecting the original venue order.

    Given: A command already holds a durable send claim.
    When: The same order reaches a second executor's final placement boundary.
    Then: Neither another venue submit nor a fabricated rejection is emitted.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0")
    await wallet_case.command(request)
    await wallet_case.gate().submit(request)
    executor = _wallet_executor(wallet_case)
    with pytest.raises(TradeCommandMaterialUnavailableError):
        await executor._place_wallet_checked_order(wallet_case.client, request)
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


async def _add_pair(wallet_case: WalletCase, base: str, quote: str, close: float) -> None:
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
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.051))
    assert await wallet_case.command(wallet_case.request(0.05))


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
    for seconds in (1, 61, 1):
        await wallet_case.refresh_after(seconds)
    assert "closed" in await wallet_case.facts(sale.client_order_id)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.01))


async def test_filled_btc_usd_sale_needs_two_agreeing_usd_balances(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the fill counted while the sale proceeds are unresolved or changing.

    Given: A filled BTC-USD sale and an unusable USD balance.
    When: The USD balance recovers, changes and eventually stays constant.
    Then: Only two consecutive snapshots agreeing on both balances close the fill.
    """
    await _add_pair(wallet_case, "BTC", "USD", 125.0)
    _fx(monkeypatch, wallet_case, 0.8)
    await wallet_case.observation("1")
    sale = replace(wallet_case.request(0.1, OrderSideEnum.SELL), symbol="BTC-USD", price=150.0)
    txid = await wallet_case.place(sale)
    wallet_case.venue.finish(txid, "0.1")
    wallet_case.venue.balances = {"XXBT": "0.9", "ZUSD": "-1"}
    for seconds in (1, 61, 1):
        await wallet_case.refresh_after(seconds)
    expected = {"started", "terminal", "settled"}
    assert await wallet_case.facts(sale.client_order_id) == expected
    for proceeds in ("0", "15"):
        wallet_case.venue.balances["ZUSD"] = proceeds
        await wallet_case.refresh_after(1)
        assert await wallet_case.facts(sale.client_order_id) == expected
    await wallet_case.refresh_after(1)
    assert "closed" in await wallet_case.facts(sale.client_order_id)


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


@pytest.mark.parametrize("unavailable", [True, False])
async def test_cash_value_refuses_only_an_unavailable_mark(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, unavailable: bool
) -> None:
    """Show only mark failures to the caller as an unverifiable exposure.

    Given: A spot balance whose valuation fails with a missing mark or an internal error.
    When: The balance is valued for admission.
    Then: A missing mark refuses with its reason and any other error propagates unchanged.
    """
    failure = LiveMarkUnavailableError("stale") if unavailable else ValueError("internal")
    monkeypatch.setattr(
        live_wallet_admission, "marked_kraken_notional", AsyncMock(side_effect=failure)
    )
    catalog = {_PAIR: (wallet_case.instrument_id, "BTC", "EUR")}
    expected: type[Exception] = LiveSubmitRefusalError if unavailable else ValueError
    with pytest.raises(expected) as raised:
        await live_wallet_admission._cash_value(wallet_case.primary, "BTC", Decimal("0.1"), catalog)
    assert (raised.value is failure) is not unavailable


async def test_order_cap_excess_has_no_mark_failure_detail(wallet_case: WalletCase) -> None:
    """Keep pricing failures distinct from an actual per-order limit breach.

    Given: A wallet with room but a 25 EUR per-order cap.
    When: A buy would spend 30 EUR.
    Then: The cap refusal carries no stale-price detail.
    """
    await wallet_case.observation("0")
    with pytest.raises(CapsViolationError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED) as refusal:
        await wallet_case.command(wallet_case.request(0.3))
    assert refusal.value.detail == ""


@pytest.mark.parametrize("stage", ["candidate", "pending"])
@pytest.mark.parametrize("market", [True, False])
async def test_stale_order_mark_names_the_affected_pair(
    wallet_case: WalletCase, stage: str, market: bool
) -> None:
    """Keep the stale pair visible whether valuing the order or its future position.

    Given: A stale BTC mark and a fresh ETH mark.
    When: The candidate or a pending reservation requires the BTC mark.
    Then: The refusal names BTC and preserves the failing cap's reason.
    """
    await _add_pair(wallet_case, "ETH", "EUR", 100.0)
    await wallet_case.observation("0")
    btc = wallet_case.request(0.1)
    if market:
        btc = replace(btc, type=ExchangeOrderTypeEnum.MARKET, price=None)
    candidate = btc
    if stage == "pending":
        await wallet_case.command(btc)
        candidate = replace(wallet_case.request(0.1), symbol="ETH-EUR")
    async with wallet_case.primary.session() as session:
        await session.execute(
            update(Candle)
            .where(Candle.instrument_public_id == wallet_case.instrument_id)
            .values(open_at=datetime.now(UTC) - timedelta(minutes=10))
        )
        await session.commit()
    with pytest.raises(CapsViolationError) as refusal:
        await wallet_case.command(candidate)
    expected = LIVE_WALLET_EXPOSURE_UNVERIFIABLE
    if stage == "candidate" and market:
        expected = LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
    assert refusal.value.cap_type == expected
    assert _PAIR in refusal.value.detail
    assert "stale" in refusal.value.detail


async def test_marked_order_bound_preserves_missing_cash_mark_detail(
    wallet_case: WalletCase,
) -> None:
    """Surface the missing EUR/USD mark pair detail from _cash_mark_id via _marked_order_bound.

    Given: Order terms whose base asset name lacks an EUR or USD mark pair in the catalog.
    When: ``_marked_order_bound`` values the order's future position mark.
    Then: It raises LiveSubmitRefusalError naming the order pair and missing mark asset.
    """
    terms = WalletOrderTerms("XBT-EUR", "buy", "limit", Decimal("0.1"), Decimal("100"), None)
    catalog = {"XBT-EUR": (wallet_case.instrument_id, "BTC", "EUR")}
    with pytest.raises(LiveSubmitRefusalError) as refusal:
        await live_wallet_admission._marked_order_bound(
            wallet_case.primary, terms, catalog, Decimal("10")
        )
    assert refusal.value.refusal_reason == LIVE_WALLET_EXPOSURE_UNVERIFIABLE
    assert "XBT-EUR" in refusal.value.detail
    assert "XBT has no EUR or USD pair on Kraken" in refusal.value.detail


@pytest.mark.parametrize("reason", ["stale", "uncatalogued"])
async def test_margin_position_mark_refusal_names_the_affected_pair(
    wallet_case: WalletCase, reason: str
) -> None:
    """Preserve the affected margin pair detail when valuing gross margin positions fails.

    Given: An open margin position whose mark candle is stale or whose pair is absent
        from the EUR/USD catalog.
    When: A new BTC buy requests live wallet admission.
    Then: Admission refuses with LIVE_WALLET_EXPOSURE_UNVERIFIABLE naming the margin pair.
    """
    if reason == "stale":
        await _add_pair(wallet_case, "ETH", "EUR", 100.0)
        pair = "ETH-EUR"
        async with wallet_case.primary.session() as session:
            await session.execute(
                update(Candle)
                .where(Candle.instrument_public_id != wallet_case.instrument_id)
                .values(open_at=datetime.now(UTC) - timedelta(minutes=10))
            )
            await session.commit()
    else:
        pair = "UNPRICED-EUR"
    wallet_case.venue.positions = {"open": margin_position("buy", "0.2") | {"pair": pair}}
    await wallet_case.gate().refresh()
    with pytest.raises(CapsViolationError) as refusal:
        await wallet_case.command(wallet_case.request(0.1))
    assert refusal.value.cap_type == LIVE_WALLET_EXPOSURE_UNVERIFIABLE
    assert pair in refusal.value.detail
    if reason == "stale":
        assert "stale" in refusal.value.detail
    else:
        assert "no EUR or USD pair" in refusal.value.detail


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
    assert await wallet_case.command(wallet_case.request(0.2))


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
    assert await wallet_case.command(wallet_case.request(0.2), wallet_case.rival)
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
    await gate.submit(request, probe=True)
    txid = wallet_case.venue.accept(wallet_case.venue.sent())
    if state != "working":
        wallet_case.venue.finish(txid, "0.2")
        wallet_case.venue.balances["XXBT"] = "0.2"
    if state == "long_delay":
        await wallet_case.set_value("live_wallet_settlement_delay_seconds", "91")
    if state == "already_closed":
        for seconds in (1, 61, 1):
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
    assert wait.await_count == int(state == "filled")


async def test_probe_creates_its_own_reservation(wallet_case: WalletCase) -> None:
    """Reserve and claim direct probe intent together.

    Given: A verified wallet with capacity and a direct operator probe.
    When: The probe reaches the common final wallet boundary.
    Then: Its send claim survives an ambiguous response even without a command row.
    """
    request = wallet_case.request(0.2)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(request, probe=True)
    assert await wallet_case.facts(request.client_order_id) == {"started"}
    async with wallet_case.rival.session() as session:
        assert await session.scalar(select(TradeCommand)) is None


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
    queued = wallet_case.request(0.2)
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


async def test_strategy_wallet_refusal_keeps_asset_detail(wallet_case: WalletCase) -> None:
    """Preserve the unresolved asset on the engine's owned command path.

    Given: An invalid ETH balance and a strategy requesting a BTC buy.
    When: The engine reserves the strategy order under shard ownership.
    Then: The refusal names ETH.
    """
    wallet_case.venue.balances = {"XETH": "-1"}
    await wallet_case.gate().refresh()
    ownership = ShardOwnership(instance_id=0, instance_count=1)
    engine = TradingEngineService(_PAIR, MagicMock(), ownership=ownership)
    row = wallet_case.command_row(wallet_case.request(0.1))
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE) as refusal:
        await engine._insert_owned_wallet_command(wallet_case.primary, row)
    assert "ETH" in refusal.value.detail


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


@pytest.mark.parametrize(
    "corrupt_evidence",
    [
        {"inventory": {"USD": None}, "margin": {}, "orders": []},
        {"inventory": {"USD": "abc"}, "margin": {}, "orders": []},
        {},
    ],
)
async def test_observe_recovers_fail_closed_from_undecodable_prior_snapshot(
    wallet_case: WalletCase, corrupt_evidence: JsonObject
) -> None:
    """Append a fresh observation fail-closed instead of wedging on an undecodable row.

    Given: A settled fill and a newest observation row whose evidence cannot be decoded.
    When: Admission is attempted before refresh, then two fresh wallet refreshes run.
    Then: Admission fails closed before refresh, the first refresh appends a clean
        observation without closing the settled fill (treating prior as unavailable),
        covered exits work again immediately, and the second agreeing refresh closes
        the fill.
    """
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    filled_id = wallet_case.venue.sent().client_order_id
    wallet_case.venue.finish(txid, "0.2")
    wallet_case.venue.balances["XXBT"] = "0.2"
    await wallet_case.refresh_after(1)
    await wallet_case.refresh_after(70)
    assert await wallet_case.facts(filled_id) == {"started", "terminal", "settled"}

    async with wallet_case.primary.session() as session:
        session.add(
            LiveWalletObservation(
                wallet_id=wallet_case.credential.wallet_public_id,
                observed_at=datetime.now(UTC) + _Clock.offset,
                account_id=ACCOUNT_A,
                evidence=corrupt_evidence,
                spent=False,
            )
        )
        await session.commit()

    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.2, OrderSideEnum.SELL))

    await wallet_case.refresh_after(30)
    assert "closed" not in await wallet_case.facts(filled_id)

    exit_order = wallet_case.request(0.2, OrderSideEnum.SELL)
    await wallet_case.command(exit_order)
    await wallet_case.gate().submit(exit_order)
    assert wallet_case.venue.sent().client_order_id == exit_order.client_order_id

    await wallet_case.refresh_after(30)
    assert "closed" in await wallet_case.facts(filled_id)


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
    venue.balances = {
        "XXBT": "0.123456789012345678",
        "ZEUR": "-3",
        "EUR.HOLD": "7",
        "XBT": "0.0000",
        "XXDG": "-2",
    }
    venue.positions = {
        "a": margin_position("buy", "0.2", closed="0.05"),
        "b": margin_position("buy", "0.1"),
        "c": margin_position("sell", "0.3"),
    }
    limit_order, market_order = await client.read_wallet_open_orders()
    assert limit_order.filled == Decimal("0.1") and limit_order.terms.price == 100
    assert market_order.terms.price is None and market_order.terms.leverage == 2
    totals = await client.read_wallet_spot_totals()
    assert totals.held == {"BTC": Decimal("0.123456789012345678")}
    assert totals.unresolved == {"DOGE": "Negative or nonfinite wallet quantity"}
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
    """Require one unambiguous nonnegative total per asset before a buy.

    Given: Duplicate, unnamed, negative or malformed balances.
    When: The wallet takes a snapshot and a buy requests admission.
    Then: The buy is refused instead of counting a dropped or doubled balance.
    """
    wallet_case.venue.balances = balances
    await wallet_case.gate().refresh()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.1))


@pytest.mark.parametrize("asset", ["EUR.", "XBT.", "EUR.HOLD.X", "", "  ", ".HOLD", " EUR"])
@pytest.mark.parametrize("amount", ["1", "0.000"])
async def test_malformed_spot_key_is_isolated(
    wallet_case: WalletCase, asset: str, amount: str
) -> None:
    """Keep unrelated inventory usable without treating malformed cash as exempt.

    Given: BTC and held EUR alongside a malformed currency key.
    When: The wallet reads spot totals.
    Then: BTC remains usable and a nonzero malformed row stays unresolved.
    """
    wallet_case.venue.balances = {"XXBT": "0.2", "EUR.HOLD": "10", asset: amount}
    totals = await wallet_case.client.read_wallet_spot_totals()
    assert totals.held == {"BTC": Decimal("0.2")}
    name = asset.strip() or "unnamed asset"
    assert totals.unresolved == ({name: "Invalid Kraken currency code"} if Decimal(amount) else {})


async def test_spot_currency_decoder_failure_is_isolated(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Contain a ccxt normalization exception to the affected nonzero balance.

    Given: Two nonzero balances and a decoder that raises on the first one.
    When: The wallet reads the snapshot.
    Then: The first row is unresolved and the second still supplies BTC inventory.
    """
    wallet_case.venue.balances = {"BROKEN": "1", "XXBT": "0.2"}
    decoder = MagicMock(side_effect=[TypeError("cannot normalize"), "BTC"])
    monkeypatch.setattr(wallet_case.client, "_oneshot_currency_code", decoder)
    totals = await wallet_case.client.read_wallet_spot_totals()
    assert totals.held == {"BTC": Decimal("0.2")}
    assert totals.unresolved == {"BROKEN": "Invalid Kraken currency code"}


@pytest.mark.parametrize("balances", [{"EUR.HOLD": "20"}, {"XBT": "0.000"}, {"KFEE": "0"}])
async def test_cash_and_empty_balances_leave_buys_open(
    wallet_case: WalletCase, balances: dict[str, str]
) -> None:
    """Ignore what is not exposure and not ambiguous.

    Given: Held EUR cash, an empty second spelling of BTC, or an empty unpriced asset.
    When: A buy takes exactly the room that is left.
    Then: It is admitted and sent.
    """
    await wallet_case.observation("0.8")
    wallet_case.venue.balances |= balances
    await wallet_case.gate().refresh()
    request = wallet_case.request(0.2)
    await wallet_case.command(request)
    await wallet_case.gate().submit(request)
    assert wallet_case.venue.sent().client_order_id == request.client_order_id


@pytest.mark.parametrize(
    ("balances", "asset"),
    [
        ({"KFEE": "5"}, "KFEE"),
        ({"XBT.F": "0.01"}, "BTC.F"),
        ({"EUR.M": "1"}, "EUR.M"),
        ({"DOT.S": "1", "ADA.B": "1"}, "DOT.S"),
        ({"XXDG": "-1"}, "DOGE"),
        ({"XETH": "1", "ETH": "1"}, "ETH"),
        ({"XETH": "x"}, "ETH"),
        ({"": "1"}, "unnamed asset"),
    ],
)
async def test_unrelated_balance_blocks_only_buys_and_is_named(
    wallet_case: WalletCase, balances: dict[str, str], asset: str
) -> None:
    """Refuse new exposure by name while exits and settlement continue.

    Given: A filled BTC buy that has not settled and a balance in another asset that is unknown,
        unpriced, negative, ambiguous or malformed.
    When: A buy is requested, a reserved buy reaches the send, the fill settles and BTC is sold.
    Then: Both buys are refused with a reason and a log line that name the asset, the fill
        closes, and the covered sale is admitted and sent.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    await wallet_case.observation("0.2")
    txid = await wallet_case.place(wallet_case.request(0.1))
    filled = wallet_case.venue.sent().client_order_id
    reserved = wallet_case.request(0.1)
    await wallet_case.command(reserved)
    wallet_case.venue.create_order.reset_mock()
    wallet_case.venue.finish(txid, "0.1")
    wallet_case.venue.balances = {"XXBT": "0.3", "ZEUR": "500"} | balances
    await wallet_case.refresh_after(1)
    lines: list[str] = []
    sink = logger.add(lines.append, format="{message}", level="WARNING")
    try:
        with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE) as caps:
            await wallet_case.command(wallet_case.request(0.1))
        with pytest.raises(LiveSubmitRefusalError, match=asset) as refusal:
            await wallet_case.gate().submit(reserved)
    finally:
        logger.remove(sink)
    assert asset in caps.value.detail
    assert refusal.value.refusal_reason == LIVE_WALLET_EXPOSURE_UNVERIFIABLE
    assert sum(asset in line for line in lines) == 2
    wallet_case.venue.create_order.assert_not_awaited()
    for _ in range(2):
        await wallet_case.refresh_after(70)
    assert "closed" in await wallet_case.facts(filled)
    sale = wallet_case.request(0.3, OrderSideEnum.SELL)
    await wallet_case.command(sale)
    await wallet_case.gate().submit(sale)
    assert wallet_case.venue.sent().client_order_id == sale.client_order_id


@pytest.mark.parametrize("extra", ["0.3", "-0.1"])
async def test_ambiguous_asset_is_neither_sold_nor_settled(
    wallet_case: WalletCase, extra: str
) -> None:
    """Refuse a sale of an asset whose own balance is unclear.

    Given: A filled BTC buy, and Kraken reporting BTC under two names.
    When: A reserved BTC sale reaches the send, and consecutive snapshots are taken.
    Then: The sale is refused by name, and the fill keeps its floor until BTC is clear again.
    """
    await wallet_case.set_value(LIVE_MAX_ORDER_NOTIONAL_EUR, "100")
    await wallet_case.observation("0.3")
    sale = wallet_case.request(0.3, OrderSideEnum.SELL)
    await wallet_case.command(sale)
    txid = await wallet_case.place(wallet_case.request(0.1))
    filled = wallet_case.venue.sent().client_order_id
    wallet_case.venue.finish(txid, "0.1")
    wallet_case.venue.balances = {"XXBT": "0.4", "XBT": extra}
    with pytest.raises(LiveSubmitRefusalError, match="BTC") as refusal:
        await wallet_case.gate().submit(sale)
    assert refusal.value.refusal_reason == LIVE_WALLET_EXIT_NOT_COVERED
    await wallet_case.refresh_after(1)
    for _ in range(4):
        await wallet_case.refresh_after(70)
    assert await wallet_case.facts(filled) == {"started", "terminal", "settled"}
    wallet_case.venue.balances = {"XXBT": "0.4"}
    for _ in range(2):
        await wallet_case.refresh_after(70)
    assert "closed" in await wallet_case.facts(filled)
    await wallet_case.gate().submit(sale)
    assert wallet_case.venue.sent().client_order_id == sale.client_order_id


def test_unresolved_snapshot_refuses_legacy_inventory_decode() -> None:
    """Prevent legacy inventory readers from treating unresolved USD as zero.

    Given: A persisted snapshot with a known BTC balance and ambiguous USD.
    When: A reader parses each inventory value with wallet_decimal as master does.
    Then: It refuses the snapshot, while a reader with the reasons can reconstruct it.
    """
    evidence = WalletEvidence({"BTC": Decimal(1)}, {}, unresolved={"USD": "ambiguous"})
    document = evidence.document()
    inventory = document["inventory"]
    assert isinstance(inventory, dict)
    with pytest.raises(ValueError, match="invalid wallet quantity"):
        _ = {key: wallet_decimal(value) for key, value in inventory.items()}
    assert WalletEvidence.from_document(document) == evidence
    del document["unresolved"]
    with pytest.raises(ValueError, match="invalid wallet quantity"):
        WalletEvidence.from_document(document)


def test_unresolved_snapshot_cannot_also_offer_the_balance() -> None:
    """Refuse conflicting inventory before an exit can consume it.

    Given: A snapshot with an unresolved USD balance.
    When: Its inventory also claims to hold a usable dollar amount.
    Then: The decoder refuses the conflicting evidence.
    """
    document = WalletEvidence({}, {}, unresolved={"USD": "ambiguous"}).document()
    document["inventory"] = {"USD": "10"}
    with pytest.raises(ValueError, match="USD"):
        WalletEvidence.from_document(document)


def test_snapshot_written_before_the_upgrade_is_still_read() -> None:
    """Accept a stored snapshot that cannot name unresolved balances.

    Given: A document without the field, and one with it.
    When: Each is decoded.
    Then: The first has no unresolved balance and the second keeps its own.
    """
    evidence = WalletEvidence({"BTC": Decimal(1)}, {}, unresolved={"ETH": "two balances"})
    document: JsonObject = {
        "inventory": {"BTC": "1"},
        "margin": {},
        "orders": [],
        "unresolved": {"ETH": "two balances"},
    }
    assert WalletEvidence.from_document(document) == evidence
    del document["unresolved"]
    assert WalletEvidence.from_document(document).unresolved == {}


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
