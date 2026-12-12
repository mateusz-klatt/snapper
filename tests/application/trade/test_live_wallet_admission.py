"""Exercise live Kraken wallet admission on real isolated database connections."""

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import ccxt
import pytest
from sqlalchemy import event
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.engine.interfaces import DBAPIConnection
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.pool import ConnectionPoolEntry
from sqlalchemy.schema import CreateSchema
from sqlalchemy.schema import DropSchema

from snapper.application.engine.service import TradingEngineService
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.command_request import order_request_from_command
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import LiveWalletSubmitAlreadyStartedError
from snapper.application.trade.live_wallet_admission import claim_wallet_send
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.live_wallet_admission import wallet_command_admission
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.config.credentials import CredentialVersion
from snapper.core.command_material import TradeCommandMaterialUnavailableError
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import LIVE_WALLET_MAX_EXPOSURE_EUR
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletMarginPosition
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletOrderIntent
from snapper.core.live_wallet_risk import WalletVenueOrder
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.core.live_wallet_risk import wallet_margin_sizes
from snapper.core.partitioning import ShardOwnership
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import Base
from snapper.data.models import Candle
from snapper.data.models import Control
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Order
from snapper.data.models import Position
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.errors import KrakenOrderCredentialsError
from snapper.infrastructure.exchanges.errors import KrakenOrderValidationError
from snapper.infrastructure.exchanges.errors import OrderNotionalWireBoundError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken import _wallet_order_leverage
from snapper.infrastructure.exchanges.kraken_ledger import KrakenWalletMarginClose
from snapper.infrastructure.exchanges.kraken_ledger import KrakenWalletPosting
from snapper.infrastructure.exchanges.kraken_ledger import KrakenWalletTrade
from snapper.messaging.executors.kraken import KrakenOrderExecutor
from tests.data.test_apns_admission_pg_witness import _SKIP_REASON
from tests.data.test_apns_admission_pg_witness import _WITNESS_URL
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_event
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_cap_reduction_exemption

_PAIR = "BTC-EUR"


@dataclass(frozen=True)
class WalletCase:
    """One actual wallet with a mocked authenticated venue and two independent repositories."""

    primary: SQLAlchemyRepository
    rival: SQLAlchemyRepository
    credential: CredentialVersion
    venue: AsyncMock
    instrument_id: str

    def gate(self, repository: SQLAlchemyRepository | None = None) -> KrakenWalletAdmission:
        """Bind a fresh gate to the selected repository and the same venue account."""
        return KrakenWalletAdmission(
            repository or self.primary, cast(KrakenExchangeClient, self.venue), self.credential
        )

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

    async def write_order(
        self, request: ExchangeOrderRequest, exchange_id: str, *, status: str = "open"
    ) -> None:
        """Persist the exact local order identity normally recorded by the adapter."""
        now = datetime.now(UTC)
        async with self.primary.session() as session:
            session.add(
                Order(
                    instrument_public_id=self.instrument_id,
                    wallet_public_id=request.wallet_public_id,
                    client_order_id=request.client_order_id,
                    exchange_order_id=exchange_id,
                    created_at=now,
                    side=request.side.value,
                    order_type=request.type.value,
                    price=request.price,
                    size=request.amount,
                    status=status,
                    session_id=str(uuid7()),
                    sequence_id=1,
                    timestamp=now,
                )
            )
            await session.commit()

    async def observation(
        self, held: str, *, margin: str = "0", short: str = "0", cash: str = "0"
    ) -> None:
        """Publish a stable authenticated account observation for producer admission."""
        self.venue.read_wallet_spot_totals.return_value = {
            "BTC": Decimal(held),
            "EUR": Decimal(cash),
        }
        self.venue.read_wallet_margin_positions.return_value = {
            f"initial-{side}": WalletMarginPosition(
                f"order-{side}", _PAIR, side, quantity, Decimal(0)
            )
            for side, quantity in (("buy", Decimal(margin)), ("sell", Decimal(short)))
            if quantity
        }
        await self.gate().refresh()

    async def set_order_cap(self, value: str) -> None:
        """Set the fixture's order cap before exercising larger wallet intents."""
        async with self.primary.session() as session:
            await session.execute(
                update(Setting)
                .where(Setting.key == LIVE_MAX_ORDER_NOTIONAL_EUR)
                .values(value=value)
            )
            await session.commit()

    async def persist_evidence(
        self, evidence: JsonObject, *, credential_id: str | None = None
    ) -> None:
        """Append a raw observation in the supplied credential scope."""
        async with self.primary.session() as session:
            session.add(
                LiveWalletObservation(
                    wallet_id=self.credential.wallet_public_id,
                    observed_at=datetime.now(UTC),
                    credential_id=credential_id or self.credential.public_id,
                    credential_at=self.credential.timestamp,
                    evidence=evidence,
                )
            )
            await session.commit()


@pytest.fixture
async def wallet_case(tmp_path: Path) -> AsyncIterator[WalletCase]:
    """Seed one live wallet and its pricing catalog in an isolated file-backed SQLite DB."""
    url = f"sqlite+aiosqlite:///{(tmp_path / 'wallet.db').as_posix()}"
    primary, rival = SQLAlchemyRepository(url), SQLAlchemyRepository(url)
    try:
        await primary.create_all()
        yield await _seed_wallet_case(primary, rival)
    finally:
        await primary.engine.dispose()
        await rival.engine.dispose()


async def _seed_wallet_case(
    primary: SQLAlchemyRepository, rival: SQLAlchemyRepository
) -> WalletCase:
    """Write dedicated durable wallet, credential, policy and 100 EUR mark rows."""
    now = datetime.now(UTC)
    clock = {"session_id": str(uuid7()), "sequence_id": 1, "timestamp": now}
    wallet_id, instrument_id, symbol_id, credential_id = (str(uuid7()) for _ in range(4))
    credential = CredentialVersion(credential_id, wallet_id, "kraken", "api_key_secret", now)
    async with primary.session() as session:
        session.add_all(
            (
                Wallet(public_id=wallet_id, label="live test", is_paper=False, **clock),
                WalletCredential(
                    public_id=credential_id,
                    wallet_public_id=wallet_id,
                    exchange="kraken",
                    credential_type="api_key_secret",
                    encrypted_payload="fixture",
                    **clock,
                ),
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
                LIVE_WALLET_MAX_EXPOSURE_EUR: "100",
                "live_trading_mode": "enabled",
            }.items()
        )
        await session.commit()
    venue = AsyncMock(spec=KrakenExchangeClient)
    venue.read_wallet_open_orders.return_value = {}
    venue.read_wallet_spot_totals.return_value = {}
    venue.read_wallet_margin_positions.return_value = {}
    venue.read_wallet_margin_closures.return_value = {}
    venue.read_wallet_fill_postings.return_value = {}
    venue.find_order_by_client_id.return_value = None
    return WalletCase(primary, rival, credential, venue, instrument_id)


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
        command_id = await wallet_case.command(request)
        assert command_id
    else:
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


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_two_principals_share_the_postgresql_wallet_fence() -> None:
    """Exercise the same concurrent admission through real PostgreSQL advisory locks.

    Given: Two independent engines on an opt-in scratch database with an isolated schema.
    When: Two principals compete for the last 20 EUR in a single wallet.
    Then: The wallet fence serializes them and exactly one commits.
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
                LiveWalletReservation,
                LiveWalletReservationFact,
                LiveWalletObservation,
            )
        ]
        async with primary.engine.begin() as connection:
            await connection.run_sync(lambda sync: Base.metadata.create_all(sync, tables=tables))
        wallet = await _seed_wallet_case(primary, rival)
        await test_two_principals_share_one_database_fence(wallet)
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


@pytest.mark.parametrize(
    "error_type", [TimeoutError, AmbiguousOrderSubmitError, RuntimeError, ValueError]
)
async def test_submit_timeout_survives_restart(
    wallet_case: WalletCase, error_type: type[Exception]
) -> None:
    """Retain ambiguous submit liability across executor restart.

    Given: A durably reserved order reaches the submit boundary.
    When: The venue times out and a restarted gate finds no order.
    Then: Its claim persists, retry cannot submit again and the next buy exceeds the cap.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8")
    await wallet_case.command(request)
    error = (
        AmbiguousOrderSubmitError(request.client_order_id, request.symbol, "transport fixture")
        if error_type is AmbiguousOrderSubmitError
        else error_type("placement unproven")
    )
    wallet_case.venue.create_order.side_effect = error
    with pytest.raises(error_type):
        await wallet_case.gate().submit(request)
    restarted = wallet_case.gate(wallet_case.rival)
    await restarted.refresh()
    with pytest.raises(LiveWalletSubmitAlreadyStartedError):
        await restarted.submit(request)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.01), wallet_case.rival)
    wallet_case.venue.create_order.assert_awaited_once_with(request)


def _spot_posting(amount: str, btc: str, eur: str) -> KrakenWalletTrade:
    """Construct an authenticated fixture fill with a EUR 100 unit price and zero fees."""
    quantity = Decimal(amount)
    return KrakenWalletTrade(
        abs(quantity),
        (
            KrakenWalletPosting("BTC", quantity, Decimal(btc)),
            KrakenWalletPosting("EUR", -100 * quantity, Decimal(eur)),
        ),
    )


def _raw_wallet_posting(trade_id: str, asset: str, amount: str, balance: str) -> JsonObject:
    """Encode a native cash posting for the authenticated adapter regression."""
    return {
        "refid": trade_id,
        "asset": asset,
        "amount": amount,
        "balance": balance,
        "fee": "0",
        "type": "trade",
        "subtype": "",
        "aclass": "currency",
        "time": 1_700_000_000,
    }


@pytest.mark.parametrize("case", ["external_credit", "posted", "delta_mismatch", "balance_gap"])
async def test_wallet_requires_order_attributed_postings(
    wallet_case: WalletCase, case: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Credit a live fill only after its own ledger postings explain the observed balances.

    Given: A 0.1 BTC partial fill at Kraken and a potentially equal unrelated credit.
    When: The wallet reads authentic order, trade and ledger responses before the balances.
    Then: Only complete postings for the exact order with matching balance transitions give credit.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8", cash="100")
    await wallet_case.command(request)
    await wallet_case.gate().submit(request)
    await wallet_case.write_order(request, "known")
    wallet_case.venue.read_wallet_open_orders.return_value = {
        "known": WalletVenueOrder(
            "known",
            request.client_order_id,
            _PAIR,
            "buy",
            Decimal("0.2"),
            Decimal("0.1"),
            "limit",
            Decimal(100),
            None,
        ),
    }
    postings = {
        "LB": _raw_wallet_posting("T1", "BTC", "0.1", "1.0" if case == "balance_gap" else "0.9"),
        "LQ": _raw_wallet_posting("T1", "EUR", "-10", "90"),
    }
    if case == "external_credit":
        postings = {
            "deposit": _raw_wallet_posting("other-transaction", "BTC", "0.1", "0.9")
            | {"type": "deposit"}
        }
    client = KrakenExchangeClient("key", "secret")
    monkeypatch.setattr(client, "_oneshot_currency_code", lambda asset: asset)
    lookup = AsyncMock(
        side_effect=[
            {"known": {"vol_exec": "0.1", "trades": ["T1"]}},
            {"T1": {"ordertxid": "known", "vol": "0.1", "ledgers": ["LB", "LQ"]}},
            postings,
        ]
    )
    monkeypatch.setattr(client, "_read_oneshot_private_result", lookup)
    wallet_case.venue.read_wallet_fill_postings.side_effect = client.read_wallet_fill_postings
    await wallet_case.observation("0.85" if case == "delta_mismatch" else "0.9", cash="90")
    assert lookup.await_args_list[0].args[1]["txid"] == "known"
    async with wallet_case.rival.session() as session:
        store = await LiveWalletStore.open(session, request.wallet_public_id)
        if case == "posted":
            evidence = await store.observation()
            assert evidence.working == {request.client_order_id: Decimal("0.1")}
            assert evidence.fill_trade_ids == {request.client_order_id: ("T1",)}
        else:
            prior, _ = await store.reconciliation_baseline(required=True)
            assert prior.fills == {}
            with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
                await wallet_case.command(wallet_case.request(0.01))


@pytest.mark.parametrize("change", ["missing", "wrong_volume", "new_id"])
async def test_wallet_credits_only_new_trade_ids(wallet_case: WalletCase, change: str) -> None:
    """Require cumulative lookups to retain every exact previously credited trade.

    Given: The first 0.05 BTC of a working order was already credited.
    When: The cumulative volume rises to 0.1 BTC with varying trade-ID evidence.
    Then: Only the prior trade plus a new posting for the fresh 0.05 BTC can advance it.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8", cash="100")
    await wallet_case.command(request)
    await wallet_case.gate().submit(request)
    await wallet_case.write_order(request, "known")
    working = WalletVenueOrder(
        "known",
        request.client_order_id,
        _PAIR,
        "buy",
        Decimal("0.2"),
        Decimal("0.05"),
        "limit",
        Decimal(100),
        None,
    )
    first = _spot_posting("0.05", "0.85", "95")
    wallet_case.venue.read_wallet_open_orders.return_value = {"known": working}
    wallet_case.venue.read_wallet_fill_postings.return_value = {"T1": first}
    await wallet_case.observation("0.85", cash="95")
    wallet_case.venue.read_wallet_open_orders.return_value = {
        "known": replace(working, filled=Decimal("0.1"))
    }
    wallet_case.venue.read_wallet_fill_postings.return_value = {
        "missing": {"T2": _spot_posting("0.1", "0.9", "90")},
        "wrong_volume": {"T1": first, "T2": _spot_posting("0.04", "0.9", "90")},
        "new_id": {"T1": first, "T2": _spot_posting("0.05", "0.9", "90")},
    }[change]
    await wallet_case.observation("0.9", cash="90")
    async with wallet_case.rival.session() as session:
        store = await LiveWalletStore.open(session, request.wallet_public_id)
        evidence, _ = await store.reconciliation_baseline(required=True)
        expected = ("T1", "T2") if change == "new_id" else ("T1",)
        assert evidence.fill_trade_ids[request.client_order_id] == expected


async def test_wallet_repairs_legacy_fill_only_after_its_own_postings(
    wallet_case: WalletCase,
) -> None:
    """Re-prove a durable fill watermark saved without its credited trade IDs.

    Given: A working order with legacy evidence that already claims a partial fill.
    When: A restart first sees insufficient proof, then the order's own ledger postings.
    Then: Admission resumes only after a repaired watermark credits the exact trade.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.5", cash="100")
    await wallet_case.command(request)
    await wallet_case.gate().submit(request)
    await wallet_case.write_order(request, "known")
    client_id = request.client_order_id
    await wallet_case.persist_evidence(
        {
            "inventory": {"BTC": "0.6", "EUR": "90"},
            "margin": {},
            "working": {client_id: "0.1"},
            "fills": {client_id: "0.1"},
        }
    )
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.2))
    working = WalletVenueOrder(
        "known",
        client_id,
        _PAIR,
        "buy",
        Decimal("0.2"),
        Decimal("0.05"),
        "limit",
        Decimal(100),
        None,
    )
    wallet_case.venue.read_wallet_open_orders.return_value = {"known": working}
    wallet_case.venue.read_wallet_fill_postings.return_value = {
        "T0": _spot_posting("0.05", "0.55", "95")
    }
    await wallet_case.observation("0.55", cash="95")
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.2))
    wallet_case.venue.read_wallet_open_orders.return_value = {
        "known": replace(working, filled=Decimal("0.1"))
    }
    wallet_case.venue.read_wallet_fill_postings.return_value = {}
    await wallet_case.observation("0.6", cash="90")
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.2))
    wallet_case.venue.read_wallet_fill_postings.return_value = {
        "T1": _spot_posting("0.1", "0.6", "90")
    }
    await wallet_case.gate(wallet_case.rival).refresh()
    async with wallet_case.rival.session() as session:
        store = await LiveWalletStore.open(session, request.wallet_public_id)
        repaired = await store.observation()
        assert repaired.fills == {client_id: Decimal("0.1")}
        assert repaired.fill_trade_ids == {client_id: ("T1",)}
        assert repaired.working == {client_id: Decimal("0.1")}
    assert await wallet_case.command(wallet_case.request(0.2))


@pytest.mark.parametrize("old_credential", [False, True])
async def test_wallet_repair_needs_a_verified_baseline(
    wallet_case: WalletCase, old_credential: bool
) -> None:
    """Keep an unproved fill from becoming the initial authenticated watermark.

    Given: The only retained observation has a legacy fill with no attributed trades.
    When: The executor refreshes with no unsettled sends and a matching or rotated credential.
    Then: It refuses the unresolved watermark in the current credential scope.
    """
    await wallet_case.persist_evidence(
        {"inventory": {}, "margin": {}, "working": {}, "fills": {"unresolved": "0.1"}},
        credential_id=str(uuid7()) if old_credential else None,
    )
    await wallet_case.observation("0.6")
    if old_credential:
        assert await wallet_case.command(wallet_case.request(0.2))
    else:
        with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
            await wallet_case.command(wallet_case.request(0.2))


async def test_partial_fill_then_cancel(wallet_case: WalletCase) -> None:
    """Fold a partial fill into position exposure and retire only confirmed cancellation.

    Given: An accepted buy used the wallet's remaining 20 EUR.
    When: Half fills, the order disappears, and the venue later confirms cancellation.
    Then: Its working remainder is counted once until the confirmation releases it.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8", cash="100")
    await wallet_case.command(request)
    await wallet_case.gate().submit(request)
    await wallet_case.write_order(request, "known")
    wallet_case.venue.read_wallet_open_orders.return_value = {
        "known": WalletVenueOrder(
            "known",
            request.client_order_id,
            _PAIR,
            "buy",
            Decimal("0.2"),
            Decimal("0.1"),
            "limit",
            Decimal(100),
            None,
        ),
    }
    wallet_case.venue.read_wallet_fill_postings.return_value = {
        "T1": _spot_posting("0.1", "0.9", "90")
    }
    await wallet_case.observation("0.9", cash="90")
    async with wallet_case.primary.session() as session:
        store = await LiveWalletStore.open(session, request.wallet_public_id)
        assert (await store.observation()).working == {request.client_order_id: Decimal("0.1")}
    wallet_case.venue.read_wallet_open_orders.return_value = {}
    wallet_case.venue.get_order.side_effect = TimeoutError
    await wallet_case.gate().refresh()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.1))
    wallet_case.venue.get_order.side_effect = None
    wallet_case.venue.get_order.return_value = ExchangeOrderSnapshot(
        "known",
        request.client_order_id,
        _PAIR,
        request.side,
        request.type,
        0.2,
        100.0,
        ExchangeOrderStatusEnum.CANCELED,
        0.1,
        0.1,
        0.0,
    )
    await wallet_case.gate().refresh()
    assert await wallet_case.command(wallet_case.request(0.1))


@pytest.mark.parametrize(
    "terminal", [None, ExchangeOrderStatusEnum.CANCELED, ExchangeOrderStatusEnum.CLOSED]
)
async def test_visible_fill_without_account_change_blocks(
    wallet_case: WalletCase, terminal: ExchangeOrderStatusEnum | None
) -> None:
    """Keep every observed fill charged until its position effect is verified.

    Given: A buy has reserved the last 20 EUR.
    When: Kraken reports a partial or terminal fill while the balance still lags.
    Then: The observation blocks admissions and cannot release the original reservation.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8", cash="100")
    await wallet_case.command(request)
    await wallet_case.gate().submit(request)
    await wallet_case.write_order(request, "known")
    filled = Decimal("0.2") if terminal is ExchangeOrderStatusEnum.CLOSED else Decimal("0.1")
    if terminal is None:
        wallet_case.venue.read_wallet_open_orders.return_value = {
            "known": WalletVenueOrder(
                "known",
                request.client_order_id,
                _PAIR,
                "buy",
                Decimal("0.2"),
                filled,
                "limit",
                Decimal(100),
                None,
            )
        }
    else:
        wallet_case.venue.get_order.return_value = ExchangeOrderSnapshot(
            "known",
            request.client_order_id,
            _PAIR,
            request.side,
            request.type,
            0.2,
            100.0,
            terminal,
            float(filled),
            float(Decimal("0.2") - filled),
            0.0,
        )
    held = Decimal("0.8") + filled
    cash = Decimal(100) - 100 * filled
    wallet_case.venue.read_wallet_fill_postings.return_value = {
        "T1": _spot_posting(str(filled), str(held), str(cash))
    }
    await wallet_case.gate(wallet_case.rival).refresh()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.1))
    async with wallet_case.rival.session() as session:
        assert set(await session.scalars(select(LiveWalletReservationFact.fact))) == {"started"}
    await wallet_case.observation(str(held), cash=str(cash))
    async with wallet_case.rival.session() as session:
        store = await LiveWalletStore.open(session, request.wallet_public_id)
        assert (await store.observation()).fills[request.client_order_id] == filled
        assert (await store.observation()).fill_trade_ids[request.client_order_id] == ("T1",)
        assert (request.client_order_id in await store.reservations()) is (terminal is None)


@pytest.mark.parametrize("regressed", [False, True])
async def test_offsetting_or_regressed_fills_fail_the_wallet_observation(
    wallet_case: WalletCase, regressed: bool
) -> None:
    """Keep a fill watermark monotonic and avoid treating net-zero as proof of two fills.

    Given: Started orders on the same spot asset and an authenticated account balance.
    When: A proved fill regresses or two visible fills cancel out in the balance.
    Then: The observation fails closed and the original send claims remain intact.
    """
    buy = wallet_case.request(0.1)
    sell = wallet_case.request(0.1, OrderSideEnum.SELL)
    await wallet_case.observation("0.2", cash="100")
    await wallet_case.command(buy)
    await wallet_case.gate().submit(buy)
    bought = WalletVenueOrder(
        "buy",
        buy.client_order_id,
        _PAIR,
        "buy",
        Decimal("0.1"),
        Decimal("0.05"),
        "limit",
        Decimal(100),
        None,
    )
    await wallet_case.write_order(buy, "buy")
    if regressed:
        wallet_case.venue.read_wallet_open_orders.return_value = {"buy": bought}
        wallet_case.venue.read_wallet_fill_postings.return_value = {
            "TB": _spot_posting("0.05", "0.25", "95")
        }
        await wallet_case.observation("0.25", cash="95")
        wallet_case.venue.read_wallet_open_orders.return_value = {
            "buy": replace(bought, filled=Decimal("0.04"))
        }
    else:
        wallet_case.venue.read_wallet_open_orders.return_value = {
            "buy": replace(bought, filled=Decimal(0))
        }
        await wallet_case.command(sell)
        await wallet_case.gate().submit(sell)
        await wallet_case.write_order(sell, "sell")
        sold = replace(bought, exchange_id="sell", client_id=sell.client_order_id, side="sell")
        wallet_case.venue.read_wallet_open_orders.return_value = {"buy": bought, "sell": sold}
        wallet_case.venue.read_wallet_fill_postings.side_effect = [
            {"TB": _spot_posting("0.05", "0.25", "95")},
            {"TS": _spot_posting("-0.05", "0.2", "100")},
        ]
    await wallet_case.gate().refresh()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.1))


async def test_final_boundary_refuses_missing_reservation_or_unknown_order(
    wallet_case: WalletCase,
) -> None:
    """Require both a matching local hold and a reconciled whole-wallet working set.

    Given: A request with no reservation or a subsequently observed untracked venue order.
    When: A request reaches the final placement gate.
    Then: The executor cannot submit in either case.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0")
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.gate().submit(request)
    await wallet_case.command(request)
    wallet_case.venue.read_wallet_open_orders.return_value = {
        "outside": WalletVenueOrder(
            "outside",
            "foreign",
            _PAIR,
            "buy",
            Decimal("0.1"),
            Decimal(0),
            "limit",
            Decimal(100),
            None,
        ),
    }
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.gate().submit(request)
    wallet_case.venue.create_order.assert_not_awaited()


@pytest.mark.parametrize("unknown_order", [False, True])
async def test_executor_durably_records_wallet_refusal(
    wallet_case: WalletCase, unknown_order: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Record the final wallet refusal before publishing the failed order.

    Given: A durably reserved order and later excess exposure or an unknown venue order.
    When: The Kraken executor attempts its final submit.
    Then: The exact refusal is persisted and the request never reaches Kraken.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8")
    await wallet_case.command(request)
    if unknown_order:
        wallet_case.venue.read_wallet_open_orders.return_value = {
            "unknown": WalletVenueOrder(
                "unknown",
                "external",
                _PAIR,
                "buy",
                Decimal("0.1"),
                Decimal(0),
                "limit",
                Decimal(100),
                None,
            )
        }
    else:
        wallet_case.venue.read_wallet_spot_totals.return_value = {"BTC": Decimal("0.9")}
    executor = _wallet_executor(wallet_case)
    monkeypatch.setattr(executor, "_refuse_before_live_submit", AsyncMock(return_value=False))
    monkeypatch.setattr(executor, "_require_final_live_notional", AsyncMock())
    monkeypatch.setattr(executor, "_publish_order_status", AsyncMock(return_value=True))
    command = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert command is not None
    await executor._process_order(order_request_from_command(command))
    expected = (
        LIVE_WALLET_EXPOSURE_UNVERIFIABLE if unknown_order else LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
    )
    stored = await wallet_case.primary.get_active_create_command_by_client_order_id(
        request.client_order_id, "kraken"
    )
    assert stored is not None and (stored["status"], stored["last_error"]) == ("failed", expected)
    events = await wallet_case.primary.get_order_lifecycle_events([request.client_order_id])
    assert [(event["event_type"], event["error"]) for event in events] == [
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
        await executor._place_wallet_checked_order(
            cast(KrakenExchangeClient, wallet_case.venue), request
        )
    wallet_case.venue.create_order.assert_awaited_once_with(request)


def _wallet_executor(wallet_case: WalletCase) -> KrakenOrderExecutor:
    """Select the fixture venue's exact persisted credential in the real executor."""
    executor = KrakenOrderExecutor(wallet_case.credential.wallet_public_id)
    executor.repository = wallet_case.primary
    executor._credential_version = wallet_case.credential
    executor.exchange_client = cast(KrakenExchangeClient, wallet_case.venue)
    executor.running = True
    return executor


async def test_executor_refuses_missing_selected_wallet_credential(wallet_case: WalletCase) -> None:
    """Require the actual selected credential at the final venue boundary.

    Given: A live order request and a client without a proven credential revision.
    When: The final executor placement boundary is called.
    Then: It refuses the request before contacting the exchange.
    """
    executor = _wallet_executor(wallet_case)
    executor._credential_version = None
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await executor._place_wallet_checked_order(
            cast(KrakenExchangeClient, wallet_case.venue), wallet_case.request(0.2)
        )
    wallet_case.venue.create_order.assert_not_awaited()


async def test_reducing_sell_uses_inventory_once(wallet_case: WalletCase) -> None:
    """Allow a genuine spot reduction at the cap.

    Given: Held spot and gross margin positions already mark to 100 EUR.
    When: Two unlevered orders compete to sell the same held spot inventory.
    Then: The first uses that inventory at the cap and the second would add exposure.
    """
    await wallet_case.observation("0.24", margin="0.76")
    assert await wallet_case.command(wallet_case.request(0.24, OrderSideEnum.SELL))
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(wallet_case.request(0.01, OrderSideEnum.SELL), wallet_case.rival)


@pytest.mark.parametrize("amount,leverage", [(0.2, None), (0.1, 2)])
async def test_oversell_and_explicit_margin_add_exposure(
    wallet_case: WalletCase, amount: float, leverage: int | None
) -> None:
    """Value sells that can open short risk.

    Given: 10 EUR in spot inventory and 90 EUR in gross margin positions.
    When: A sale exceeds held inventory or explicitly uses margin.
    Then: The nonreducing quantity counts against the wallet cap.
    """
    await wallet_case.observation("0.1", short="0.9")
    request = replace(wallet_case.request(amount, OrderSideEnum.SELL), leverage=leverage)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(request)


@pytest.mark.parametrize("margin", ["0.5", "0.6"])
async def test_marketable_sell_limit_counts_at_buffered_mark_in_wallet(
    wallet_case: WalletCase,
    margin: str,
) -> None:
    """Price uncovered sell limits at the buffered mark when sizing the wallet.

    Given: EUR 50 or 60 of gross margin and no spot inventory eligible for a sale.
    When: A half-unit sell limit at EUR 50 is proposed against a EUR 100 mark.
    Then: The buffered EUR 50.5 bound breaches the cap even if the raw mark fits exactly.
    """
    await wallet_case.set_order_cap("100")
    await wallet_case.observation("0", margin=margin)
    request = replace(wallet_case.request(0.5, OrderSideEnum.SELL), price=50.0)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(request)


async def test_marketable_sell_limit_reprices_before_send(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Apply a newer buffered sell mark under the final wallet lock.

    Given: A sell reservation fit at the original mark even though the limit was below it.
    When: The mark rises between durable admission and the venue send.
    Then: The new gross exposure breaches the cap before Kraken receives the order.
    """
    await wallet_case.set_order_cap("100")
    await wallet_case.observation("0", margin="0.4")
    request = replace(wallet_case.request(0.5, OrderSideEnum.SELL), price=50.0)
    await wallet_case.command(request)
    monkeypatch.setattr(
        wallet_case.primary,
        "get_active_latest_1m_candle_price",
        AsyncMock(
            return_value={"close": 115.0, "open_at": datetime.now(UTC) - timedelta(minutes=1)}
        ),
    )
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.gate().submit(request)
    wallet_case.venue.create_order.assert_not_awaited()


async def test_margin_cover_uses_each_unit_once(wallet_case: WalletCase) -> None:
    """Admit a true margin close without promising the same short twice.

    Given: A 60 EUR short and no other account exposure.
    When: Two 60 EUR leveraged buys compete for the same closing capacity.
    Then: The first fits and retains its reduce-only flag, and the second would open 60 EUR of risk.
    """
    await wallet_case.set_order_cap("100")
    await wallet_case.observation("0", short="0.6")
    request = replace(wallet_case.request(0.6), leverage=2, price=50.0, reduce_only=True)
    assert await wallet_case.command(request)
    reservation_request = replace(request, reduce_only=False)
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.gate().submit(reservation_request)
    await wallet_case.gate().submit(request)
    rival = replace(wallet_case.request(0.6), leverage=2, price=50.0, reduce_only=True)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_CAP_EXCEEDED):
        await wallet_case.command(rival, wallet_case.rival)
    wallet_case.venue.create_order.assert_awaited_once_with(request)


@pytest.mark.parametrize("has_margin", [False, True])
async def test_margin_opening_buy_keeps_its_limit(
    wallet_case: WalletCase, has_margin: bool
) -> None:
    """Retain the buy-limit bound when a leveraged buy has no opposing margin.

    Given: EUR 75 of gross wallet exposure and no short in the order's pair.
    When: A half-unit leveraged limit buy bids EUR 50 against a EUR 100 mark.
    Then: The executable limit adds EUR 25 and the order fits exactly.
    """
    if has_margin:
        await wallet_case.observation("0", margin="0.75")
    else:
        wallet_case.venue.read_wallet_spot_totals.return_value = {"BTC": Decimal("0.75")}
        await wallet_case.gate().refresh()
    request = replace(wallet_case.request(0.5), leverage=2, price=50.0)
    assert await wallet_case.command(request)


@pytest.mark.parametrize(
    ("side", "case"),
    [
        (OrderSideEnum.BUY, "unrelated"),
        (OrderSideEnum.SELL, "unrelated"),
        (OrderSideEnum.BUY, "extra"),
        (OrderSideEnum.BUY, "missing-opening-trade"),
        (OrderSideEnum.BUY, "wrong-close-id"),
        (OrderSideEnum.BUY, "wrong-closed-volume"),
        (OrderSideEnum.BUY, "wrong-closure-total"),
        (OrderSideEnum.BUY, "wrong-opening-side"),
        (OrderSideEnum.BUY, "full"),
        (OrderSideEnum.SELL, "partial"),
    ],
)
async def test_margin_close_requires_visible_position_change(
    wallet_case: WalletCase, side: OrderSideEnum, case: str
) -> None:
    """Verify the exact opening trade and closed volume as well as the pair-level delta.

    Given: A leveraged reduce-only order to close a prior position.
    When: Its ledger and trade postings appear with varying OpenPositions evidence.
    Then: Only the linked partial or full closure with the expected pair-wide delta gives credit.
    """
    await wallet_case.set_order_cap("100")
    await wallet_case.observation(
        "0",
        short="0.6" if side is OrderSideEnum.BUY else "0",
        margin={"wrong-opening-side": "0.1"}.get(
            case, "0.6" if side is OrderSideEnum.SELL else "0"
        ),
    )
    opening_side = "sell" if side is OrderSideEnum.BUY else "buy"
    position_id = f"initial-{opening_side}"
    initial = wallet_case.venue.read_wallet_margin_positions.return_value[position_id]
    quantity = Decimal("0.3") if case in {"partial", "wrong-closed-volume"} else Decimal("0.6")
    request = replace(wallet_case.request(float(quantity), side), leverage=2, reduce_only=True)
    await wallet_case.command(request)
    await wallet_case.gate().submit(request)
    wallet_case.venue.find_order_by_client_id.return_value = ExchangeOrderSnapshot(
        "closed",
        request.client_order_id,
        _PAIR,
        request.side,
        request.type,
        float(quantity),
        100.0,
        ExchangeOrderStatusEnum.CLOSED,
        float(quantity),
        0.0,
        0.0,
    )
    reference = {
        "missing-opening-trade": "absent",
        "wrong-opening-side": f"initial-{side.value}",
    }.get(case, position_id)
    wallet_case.venue.read_wallet_fill_postings.return_value = {
        "TM": KrakenWalletTrade(
            quantity, (KrakenWalletPosting("EUR", Decimal(0), Decimal(0)),), reference
        )
    }
    wallet_case.venue.read_wallet_margin_closures.return_value = {
        reference: KrakenWalletMarginClose(
            quantity + (Decimal("0.01") if case == "wrong-closure-total" else Decimal(0)),
            ("unrelated-close",) if case == "wrong-close-id" else ("TM",),
        )
    }
    unrelated = WalletMarginPosition("another-order", _PAIR, side.value, quantity, Decimal(0))
    positions = {
        "unrelated": {position_id: initial, "unrelated-fill": unrelated},
        "extra": {"unrelated-fill": unrelated},
        "wrong-closed-volume": {position_id: replace(initial, closed=Decimal("0.2"))},
        "partial": {position_id: replace(initial, closed=quantity)},
    }.get(case, {})
    wallet_case.venue.read_wallet_margin_positions.return_value = positions
    await wallet_case.gate().refresh()
    wallet_case.venue.read_wallet_margin_closures.assert_awaited_once_with((reference,))
    if case in {"full", "partial"}:
        assert await wallet_case.command(wallet_case.request(0.5))
        async with wallet_case.rival.session() as session:
            store = await LiveWalletStore.open(session, request.wallet_public_id)
            assert (await store.observation()).fill_trade_ids == {request.client_order_id: ("TM",)}
    else:
        with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
            await wallet_case.command(wallet_case.request(0.5))


@pytest.mark.parametrize("linked", [False, True])
async def test_margin_open_requires_the_filled_orders_position(
    wallet_case: WalletCase, linked: bool
) -> None:
    """Tie an opening margin fill to both its opening trade and its order ID.

    Given: A leveraged buy that opens a long position of 0.1 BTC.
    When: Kraken reports the exact signed change but may show a different opening order.
    Then: Only the OpenPositions row bearing the filled order ID credits the fill.
    """
    await wallet_case.observation("0")
    request = replace(wallet_case.request(0.2), leverage=2)
    await wallet_case.command(request)
    await wallet_case.gate().submit(request)
    await wallet_case.write_order(request, "known")
    quantity = Decimal("0.1")
    wallet_case.venue.read_wallet_open_orders.return_value = {
        "known": WalletVenueOrder(
            "known",
            request.client_order_id,
            _PAIR,
            "buy",
            Decimal("0.2"),
            quantity,
            "limit",
            Decimal(100),
            2,
        )
    }
    wallet_case.venue.read_wallet_fill_postings.return_value = {
        "margin-trade": KrakenWalletTrade(
            quantity, (KrakenWalletPosting("EUR", Decimal(0), Decimal(0)),)
        )
    }
    wallet_case.venue.read_wallet_margin_positions.return_value = {
        "margin-trade": WalletMarginPosition(
            "known" if linked else "some-other-order", _PAIR, "buy", quantity, Decimal(0)
        )
    }
    await wallet_case.gate().refresh()
    if linked:
        async with wallet_case.rival.session() as session:
            store = await LiveWalletStore.open(session, request.wallet_public_id)
            assert (await store.observation()).fill_trade_ids == {
                request.client_order_id: ("margin-trade",),
            }
        assert await wallet_case.command(wallet_case.request(0.2))
    else:
        with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
            await wallet_case.command(wallet_case.request(0.2))


async def test_margin_trade_cannot_credit_two_orders(wallet_case: WalletCase) -> None:
    """Reject duplicate attribution of an otherwise valid closing trade.

    Given: Two separately reserved margin buys with authenticated working order identities.
    When: Both cumulative fill lookups claim the same Kraken trade ID.
    Then: Neither fill advances the watermark.
    """
    await wallet_case.observation("0")
    working: dict[str, WalletVenueOrder] = {}
    quantity = Decimal("0.1")
    for order_id in ("order-one", "order-two"):
        request = replace(wallet_case.request(0.2), leverage=2)
        await wallet_case.command(request)
        await wallet_case.gate().submit(request)
        await wallet_case.write_order(request, order_id)
        working[order_id] = WalletVenueOrder(
            order_id,
            request.client_order_id,
            _PAIR,
            "buy",
            Decimal("0.2"),
            Decimal(0),
            "limit",
            Decimal(100),
            2,
        )
        wallet_case.venue.read_wallet_open_orders.return_value = dict(working)
    wallet_case.venue.read_wallet_open_orders.return_value = {
        order_id: replace(order, filled=quantity) for order_id, order in working.items()
    }
    wallet_case.venue.read_wallet_fill_postings.return_value = {
        "repeated": KrakenWalletTrade(
            quantity, (KrakenWalletPosting("EUR", Decimal(0), Decimal(0)),)
        )
    }
    await wallet_case.gate().refresh()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.2))
    async with wallet_case.rival.session() as session:
        store = await LiveWalletStore.open(session, wallet_case.credential.wallet_public_id)
        prior, _ = await store.reconciliation_baseline(required=True)
        assert prior.fills == {working["order-one"].client_id: Decimal(0)}


@pytest.mark.parametrize("stale", [False, True])
async def test_usd_cash_counts_with_fresh_eur_fx(
    wallet_case: WalletCase, stale: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Include USD cash in the cap while excluding the native EUR cash balance.

    Given: 100 USD of balances convertible to 80 EUR and separate EUR settlement cash.
    When: A 21 EUR buy is proposed with fresh or stale EUR FX.
    Then: Fresh FX proves a cap breach and stale FX makes the exposure unverifiable.
    """
    wallet_case.venue.read_wallet_spot_totals.return_value = {
        "EUR": Decimal(250),
        "USD": Decimal(100),
    }
    await wallet_case.gate().refresh()
    fx = AsyncMock(
        return_value=[
            {
                "base": "USD",
                "quote": "EUR",
                "close": 0.8,
                "open_at": datetime.now(UTC) - timedelta(minutes=10 if stale else 1),
            }
        ]
    )
    monkeypatch.setattr(wallet_case.primary, "get_active_usd_fx_candle_candidates", fx)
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
    monkeypatch.setattr(
        wallet_case.primary,
        "get_active_latest_1m_candle_price",
        AsyncMock(
            return_value={
                "close": 100.0,
                "open_at": datetime.now(UTC) - timedelta(minutes=6),
            }
        ),
    )
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.2))


async def test_venue_rejection_releases_once(wallet_case: WalletCase) -> None:
    """Release a positively classified venue rejection.

    Given: A claim that occupies the remaining cap.
    When: Kraken definitively refuses the request.
    Then: The release is durable and another intent can take the same capacity.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8")
    await wallet_case.command(request)
    wallet_case.venue.create_order.side_effect = ccxt.InsufficientFunds
    with pytest.raises(ccxt.InsufficientFunds):
        await wallet_case.gate().submit(request)
    async with wallet_case.rival.session() as session:
        facts = await session.scalars(select(LiveWalletReservationFact.fact))
        assert set(facts) == {"started", "released"}
    assert await wallet_case.command(wallet_case.request(0.2))


@pytest.mark.parametrize("failure", ["wire", "credentials", "cash_reduce_only", "native_mapping"])
async def test_authentic_pre_send_failure_releases_cap_once(
    wallet_case: WalletCase, failure: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retire a provably unsent intent without allowing delivery to send it again.

    Given: A real Kraken adapter and a reservation for the last 20 EUR.
    When: Wire precision, missing credentials or reduce-only validation fails before HTTP.
    Then: Another command can use the capacity and a replay cannot invoke AddOrder.
    """
    request = replace(
        wallet_case.request(0.2),
        enforce_notional_bound=True,
        reduce_only=failure == "cash_reduce_only",
    )
    await wallet_case.observation("0.8")
    await wallet_case.command(request)
    client = (
        KrakenExchangeClient("key", "secret")
        if failure != "credentials"
        else KrakenExchangeClient()
    )
    send = MagicMock()
    ccxt_client = client._ccxt_client
    monkeypatch.setattr(ccxt_client, "privatePostAddOrder", send)
    monkeypatch.setattr(ccxt_client, "price_to_precision", MagicMock(return_value="100"))
    monkeypatch.setattr(ccxt_client, "amount_to_precision", MagicMock(return_value="0.21"))
    native_send = AsyncMock()
    monkeypatch.setattr(client, "_submit_native_order", native_send)
    if failure == "native_mapping":
        adapter = "snapper.infrastructure.exchanges.implementations.kraken"
        monkeypatch.setattr(
            f"{adapter}.native_to_ccxt", MagicMock(side_effect=ValueError("Unknown native symbol"))
        )
        monkeypatch.setattr(
            f"{adapter}.native_to_kraken_rest", MagicMock(side_effect=ValueError("No native pair"))
        )
    wallet_case.venue.create_order.side_effect = client.create_order
    error = {
        "wire": OrderNotionalWireBoundError,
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
    native_send.assert_not_awaited()
    wallet_case.venue.create_order.assert_awaited_once_with(request)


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
    async with wallet_case.rival.session() as session:
        store = await LiveWalletStore.open(session, request.wallet_public_id)
        assert (await store.reservations())[request.client_order_id].started
        assert await session.scalar(select(TradeCommand)) is None


@pytest.mark.parametrize("drift", ["mode", "wallet", "side", "quantity", "mark", "credential"])
async def test_send_refuses_changed_evidence(
    wallet_case: WalletCase, drift: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bind the send claim to the reserved terms and current operating evidence.

    Given: A valid reservation and mutable account or execution evidence.
    When: Its wallet, terms, credential revision, valuation or mode changes.
    Then: The exchange receives no request and the premature send claim rolls back.
    """
    request = replace(wallet_case.request(0.2), type=ExchangeOrderTypeEnum.MARKET, price=None)
    await wallet_case.observation("0")
    await wallet_case.command(request)
    request = await _change_send_evidence(wallet_case, request, drift, monkeypatch)
    message = (
        "live_trading_mode_blocks_submit" if drift == "mode" else LIVE_WALLET_EXPOSURE_UNVERIFIABLE
    )
    with pytest.raises(LiveSubmitRefusalError, match=message):
        await wallet_case.gate().submit(request)
    wallet_case.venue.create_order.assert_not_awaited()
    async with wallet_case.primary.session() as session:
        assert await session.scalar(select(LiveWalletReservationFact)) is None


async def _change_send_evidence(
    wallet_case: WalletCase,
    request: ExchangeOrderRequest,
    drift: str,
    monkeypatch: pytest.MonkeyPatch,
) -> ExchangeOrderRequest:
    """Apply one simulated post-admission change to a fresh request and local store."""
    if drift == "wallet":
        return replace(request, wallet_public_id=str(uuid7()))
    if drift == "side":
        return replace(request, side=OrderSideEnum.SELL)
    if drift == "quantity":
        return replace(request, amount=0.1)
    if drift == "mark":
        monkeypatch.setattr(
            wallet_case.primary,
            "get_active_latest_1m_candle_price",
            AsyncMock(
                return_value={
                    "close": 110.0,
                    "open_at": datetime.now(UTC) - timedelta(minutes=1),
                }
            ),
        )
        return request
    async with wallet_case.primary.session() as session:
        if drift == "mode":
            await session.execute(
                update(Setting).where(Setting.key == "live_trading_mode").values(value="halted")
            )
        else:
            await session.execute(update(WalletCredential).values(timestamp=datetime.now(UTC)))
        await session.commit()
    return request


@pytest.mark.parametrize("age", [timedelta(seconds=91), timedelta(seconds=-1)])
async def test_stale_or_future_wallet_observation_refuses(
    wallet_case: WalletCase, age: timedelta
) -> None:
    """Reject temporally invalid account evidence.

    Given: A prior fresh account observation and a later database write with a skewed time.
    When: The command writer requests current evidence.
    Then: The latest committed observation refuses irrespective of wall-clock ordering.
    """
    await wallet_case.observation("0")
    async with wallet_case.primary.live_wallet_writer(
        wallet_case.credential.wallet_public_id
    ) as session:
        store = await LiveWalletStore.open(session, wallet_case.credential.wallet_public_id)
        store.record_observation(datetime.now(UTC) - age, WalletEvidence({}, {}, {}))
        await session.commit()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.01))


@pytest.mark.parametrize("value", [None, True, "-0.1", "NaN", "Infinity"])
def test_wallet_decimal_rejects_bad_evidence(value: object) -> None:
    """Reject corrupt quantities at the evidence boundary.

    Given: A missing, nonnumeric or unexpected negative venue quantity.
    When: Its numeric value is parsed into exposure evidence.
    Then: Admission cannot treat it as available inventory or zero exposure.
    """
    with pytest.raises(ValueError):
        wallet_decimal(value)


@pytest.mark.parametrize("local", [False, True])
async def test_started_full_fill_recovers(wallet_case: WalletCase, local: bool) -> None:
    """Use a positive full-fill lookup following an ambiguous submit.

    Given: A submitted buy timed out before its local order row could be written.
    When: Kraken returns the exact closed order and the bracketed balances include its fill.
    Then: The original reservation retires and the wallet marks the bought inventory.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.7", cash="100")
    await wallet_case.command(request)
    wallet_case.venue.create_order.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await wallet_case.gate().submit(request)
    terminal = ExchangeOrderSnapshot(
        "filled",
        request.client_order_id,
        _PAIR,
        request.side,
        request.type,
        0.2,
        100.0,
        ExchangeOrderStatusEnum.CLOSED,
        0.2,
        0.0,
        0.0,
    )
    if local:
        await wallet_case.write_order(request, "filled", status="filled")
        wallet_case.venue.get_order.return_value = terminal
    else:
        wallet_case.venue.find_order_by_client_id.return_value = terminal
    wallet_case.venue.read_wallet_fill_postings.return_value = {
        "T1": _spot_posting("0.2", "0.9", "80")
    }
    await wallet_case.observation("0.9", cash="80")
    assert await wallet_case.command(wallet_case.request(0.1))


async def test_refused_command_without_send_claim_can_retire(wallet_case: WalletCase) -> None:
    """Prevent a terminal local refusal from holding capacity forever.

    Given: A durable command reserved capacity and failed before any send claim.
    When: The authenticated wallet observation reconciles its terminal intent.
    Then: The reservation retires and its capacity is available to another order.
    """
    await wallet_case.observation("0.8")
    first = await wallet_case.command(wallet_case.request(0.2))
    await wallet_case.primary.update_trade_command_status(
        public_id=first,
        new_status="failed",
        bus_time=datetime.now(UTC),
        session_id=str(uuid7()),
        sequence_id=2,
    )
    await wallet_case.gate().refresh()
    assert await wallet_case.command(wallet_case.request(0.2))


def _native_open_order() -> JsonObject:
    """Return an exact Kraken OpenOrders datum for a partially filled limit."""
    return {
        "cl_ord_id": "client",
        "status": "open",
        "oflags": "fciq",
        "vol": "0.2",
        "vol_exec": "0.1",
        "descr": {
            "pair": "XBTEUR",
            "type": "buy",
            "ordertype": "limit",
            "price": "100",
            "leverage": "none",
        },
    }


async def test_native_kraken_wallet_evidence(monkeypatch: pytest.MonkeyPatch) -> None:
    """Read exact balances, working volume and gross positions from Kraken payloads.

    Given: Spot inventory, a working order and opposing margin positions.
    When: The authenticated wallet adapters decode their native responses.
    Then: The stored sizes preserve source decimals and margin positions are never netted.
    """
    client = KrakenExchangeClient("fixture-key", "fixture-secret")
    monkeypatch.setattr(client, "_resolve_oneshot_open_order_pair", lambda _pair: _PAIR)
    monkeypatch.setattr(client, "_oneshot_currency_code", lambda _asset: "BTC")
    order = _native_open_order()
    leverage_market = {
        **order,
        "descr": {"pair": "XBTEUR", "type": "sell", "ordertype": "market", "leverage": "2:1"},
    }
    read = AsyncMock(
        side_effect=[
            {"open": {"working": order, "market": leverage_market}},
            {"XXBT": "0.123456789012345678"},
            {
                "long": {
                    "ordertxid": "OL",
                    "pair": "XBTEUR",
                    "type": "buy",
                    "vol": "0.2",
                    "vol_closed": "0.05",
                },
                "short": {
                    "ordertxid": "OS",
                    "pair": "XBTEUR",
                    "type": "sell",
                    "vol": "0.3",
                    "vol_closed": "0",
                },
            },
        ]
    )
    monkeypatch.setattr(client, "_read_private_ledger_payload", read)
    orders = await client.read_wallet_open_orders()
    assert orders["working"].filled == Decimal("0.1")
    assert orders["market"].price is None and orders["market"].leverage == 2
    assert await client.read_wallet_spot_totals() == {"BTC": Decimal("0.123456789012345678")}
    positions = await client.read_wallet_margin_positions()
    assert positions == {
        "long": WalletMarginPosition("OL", _PAIR, "buy", Decimal("0.2"), Decimal("0.05")),
        "short": WalletMarginPosition("OS", _PAIR, "sell", Decimal("0.3"), Decimal(0)),
    }
    assert wallet_margin_sizes(positions.values()) == {
        _PAIR: WalletMarginSize(Decimal("0.15"), Decimal("0.3"))
    }


async def test_fully_closed_margin_position_needs_no_mark(wallet_case: WalletCase) -> None:
    """Accept new risk when a retained margin row has no outstanding quantity.

    Given: An authenticated position with equal opened and closed volume and no mark.
    When: A fresh order requests wallet admission.
    Then: The closed position consumes no capacity and requires no pricing data.
    """
    quantity = Decimal("0.2")
    wallet_case.venue.read_wallet_margin_positions.return_value = {
        "closed-trade": WalletMarginPosition(
            "closed-order", "UNPRICED-EUR", "buy", quantity, quantity
        )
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
    "patch",
    [
        {"cl_ord_id": None},
        {"status": "closed"},
        {"oflags": None},
        {"oflags": "viqc"},
        {"descr": {}},
        {"vol": "NaN"},
        {
            "descr": {
                "ordertype": "limit",
                "type": "buy",
                "leverage": "none",
                "close": "sell at stop",
            }
        },
    ],
)
async def test_native_kraken_wallet_refuses_corrupt_working_set(
    monkeypatch: pytest.MonkeyPatch, patch: JsonObject
) -> None:
    """Fail rather than silently dropping an unpriceable working order.

    Given: A complete native open set with a row containing unverifiable material.
    When: The adapter prepares it for wallet reconciliation.
    Then: It refuses the whole observation.
    """
    client = KrakenExchangeClient("fixture-key", "fixture-secret")
    monkeypatch.setattr(client, "_resolve_oneshot_open_order_pair", lambda _pair: _PAIR)
    monkeypatch.setattr(
        client,
        "_read_oneshot_private_result",
        AsyncMock(
            return_value={
                "open": {"working": {**_native_open_order(), **patch}},
            }
        ),
    )
    with pytest.raises(ValueError):
        await client.read_wallet_open_orders()


async def test_negative_native_balance_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reject unexpected negative balances, including settlement currency.

    Given: An authenticated Kraken balance with a negative currency quantity.
    When: Exact venue balances are decoded.
    Then: There is no usable wallet observation.
    """
    client = KrakenExchangeClient("fixture-key", "fixture-secret")
    monkeypatch.setattr(client, "_oneshot_currency_code", lambda _asset: "EUR")
    monkeypatch.setattr(
        client, "_read_private_ledger_payload", AsyncMock(return_value={"ZEUR": "-0.01"})
    )
    with pytest.raises(ValueError, match="Negative"):
        await client.read_wallet_spot_totals()


@pytest.mark.parametrize("value", [None, "1:1", "3:2", "bad"])
def test_native_working_leverage_must_be_explicit(value: object) -> None:
    """Reject leverage evidence that cannot distinguish margin from held spot.

    Given: A working order with missing or unsupported leverage metadata.
    When: The wallet parses the venue's leverage field.
    Then: The order cannot earn reducing-inventory credit.
    """
    with pytest.raises(ValueError):
        _wallet_order_leverage(value)


async def test_native_wallet_rejects_empty_order_id(monkeypatch: pytest.MonkeyPatch) -> None:
    """Require a venue identity for every working order.

    Given: A plausible working order with no transaction ID.
    When: The account adapter decodes the book.
    Then: The whole observation fails.
    """
    client = KrakenExchangeClient("fixture-key", "fixture-secret")
    monkeypatch.setattr(
        client,
        "_read_oneshot_private_result",
        AsyncMock(return_value={"open": {"": _native_open_order()}}),
    )
    with pytest.raises(ValueError, match="Malformed Kraken wallet order"):
        await client.read_wallet_open_orders()


async def test_native_wallet_rejects_duplicate_balance_asset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Require an unambiguous canonical asset total.

    Given: A venue returns two balances mapping to the same asset.
    When: The wallet adapter normalizes the currency identifiers.
    Then: It refuses instead of dropping or double-counting a balance.
    """
    client = KrakenExchangeClient("fixture-key", "fixture-secret")
    monkeypatch.setattr(client, "_oneshot_currency_code", lambda _asset: "EUR")
    monkeypatch.setattr(
        client, "_read_private_ledger_payload", AsyncMock(return_value={"ZEUR": "1", "EUR": "1"})
    )
    with pytest.raises(ValueError, match="Ambiguous Kraken balance asset"):
        await client.read_wallet_spot_totals()


@pytest.mark.parametrize(
    ("position_id", "position"),
    [
        ("position", None),
        ("", {}),
        ("not,a,trade", {}),
        (
            "position",
            {
                "ordertxid": "order",
                "pair": "unknown",
                "type": "buy",
                "vol": "0.1",
                "vol_closed": "0",
            },
        ),
        (
            "position",
            {"ordertxid": "", "pair": "XBTEUR", "type": "buy", "vol": "0.1", "vol_closed": "0"},
        ),
        (
            "position",
            {"ordertxid": "order", "pair": "XBTEUR", "type": "buy", "vol": "0", "vol_closed": "0"},
        ),
        (
            "position",
            {
                "ordertxid": "order",
                "pair": "XBTEUR",
                "type": "buy",
                "vol": "0.1",
                "vol_closed": "0.2",
            },
        ),
    ],
)
async def test_native_wallet_refuses_invalid_margin_quantity(
    monkeypatch: pytest.MonkeyPatch, position_id: str, position: JsonObject | None
) -> None:
    """Require a valid trade ID, opening order, and consistent position quantities.

    Given: A malformed position or a row with inconsistent native size.
    When: The adapter prepares gross margin evidence.
    Then: It refuses the complete account observation.
    """
    client = KrakenExchangeClient("fixture-key", "fixture-secret")
    monkeypatch.setattr(
        client, "_resolve_oneshot_open_order_pair", lambda pair: _PAIR if pair == "XBTEUR" else None
    )
    monkeypatch.setattr(
        client, "_read_private_ledger_payload", AsyncMock(return_value={position_id: position})
    )
    with pytest.raises(ValueError, match="Kraken margin position"):
        await client.read_wallet_margin_positions()


@pytest.mark.parametrize("local", [False, True])
async def test_unreserved_legacy_intent_blocks(wallet_case: WalletCase, local: bool) -> None:
    """Block a working order or pending command left over from before migration.

    Given: A legacy Kraken order or create intent with no durable reservation.
    When: The executor refreshes exposure evidence.
    Then: No new live command can be admitted until the exposure is reconciled.
    """
    request = wallet_case.request(0.2)
    if local:
        await wallet_case.write_order(request, "legacy")
    else:
        await wallet_case.primary.insert_trade_command(wallet_case.command_row(request))
    await wallet_case.gate().refresh()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.01))


@pytest.mark.parametrize("status", ["canceled", "closed"])
async def test_terminal_legacy_order_uses_wire_status(wallet_case: WalletCase, status: str) -> None:
    """Settle a legacy venue-terminal order through the authenticated account observation.

    Given: A historical local Kraken order with a terminal wire status and no reservation.
    When: The authenticated working set is empty and the account totals are fresh.
    Then: The historical row does not block unrelated new exposure.
    """
    await wallet_case.write_order(wallet_case.request(0.2), "legacy", status=status)
    await wallet_case.observation("0.8")
    assert await wallet_case.command(wallet_case.request(0.2))


@pytest.mark.parametrize(
    "variation", ["duplicate", "local-size", "symbol", "fill", "leverage", "price", "book-moved"]
)
async def test_unreconciled_working_material_blocks(
    wallet_case: WalletCase, variation: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Hold admission when working order identity or executable risk cannot be proven.

    Given: A reserved order with an authenticated working record and a local order row.
    When: A venue identifier, quantity, order term or account-read bracket contradicts it.
    Then: The complete wallet observation is discarded.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0")
    await wallet_case.command(request)
    await wallet_case.gate().submit(request)
    await wallet_case.write_order(request, "known")
    native = WalletVenueOrder(
        "known",
        request.client_order_id,
        _PAIR,
        "buy",
        Decimal("0.2"),
        Decimal(0),
        "limit",
        Decimal(100),
        None,
    )
    _set_unreconciled_book(wallet_case, native, variation, monkeypatch)
    await wallet_case.gate().refresh()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.01))


def _set_unreconciled_book(
    wallet_case: WalletCase,
    order: WalletVenueOrder,
    variation: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Install one inconsistent Kraken working-book scenario."""
    if variation == "duplicate":
        local_orders = LiveWalletStore.local_orders

        async def repeated_local_client(store: LiveWalletStore) -> dict[str, Order]:
            """Simulate a duplicated local client linkage from separate venue IDs."""
            local = await local_orders(store)
            return {**local, "other": local["known"]}

        monkeypatch.setattr(LiveWalletStore, "local_orders", repeated_local_client)
        wallet_case.venue.read_wallet_open_orders.return_value = {
            "known": order,
            "other": replace(order, exchange_id="other"),
        }
    elif variation == "book-moved":
        wallet_case.venue.read_wallet_open_orders.side_effect = [{"known": order}, {}]
    else:
        changed = {
            "local-size": replace(order, quantity=Decimal("0.21")),
            "symbol": replace(order, instrument="ETH-EUR"),
            "fill": replace(order, filled=Decimal("0.2")),
            "leverage": replace(order, leverage=2),
            "price": replace(order, price=Decimal(101)),
        }[variation]
        wallet_case.venue.read_wallet_open_orders.return_value = {"known": changed}


@pytest.mark.parametrize("variation", ["wrong-order", "still-open", "wrong-client"])
async def test_uncertain_terminal_retains_reservation(
    wallet_case: WalletCase, variation: str
) -> None:
    """Never release a disappeared order on contradictory terminal evidence.

    Given: A known venue order disappears from the working set.
    When: Its exact terminal query returns inconsistent identity or a still-working status.
    Then: The reservation survives and a new submit cannot use the capacity.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8")
    await wallet_case.command(request)
    await wallet_case.gate().submit(request)
    await wallet_case.write_order(request, "known")
    wallet_case.venue.get_order.return_value = ExchangeOrderSnapshot(
        "wrong" if variation == "wrong-order" else "known",
        "wrong" if variation == "wrong-client" else request.client_order_id,
        _PAIR,
        request.side,
        request.type,
        0.2,
        100.0,
        (
            ExchangeOrderStatusEnum.OPEN
            if variation == "still-open"
            else ExchangeOrderStatusEnum.CANCELED
        ),
        0.0,
        0.2,
        0.0,
    )
    await wallet_case.gate().refresh()
    async with wallet_case.primary.session() as session:
        store = await LiveWalletStore.open(session, request.wallet_public_id)
        assert (await store.reservations())[request.client_order_id].started
        with pytest.raises(ValueError, match="Missing complete wallet observation"):
            await store.observation()


async def test_bad_request_identity_refuses_before_wallet_io(wallet_case: WalletCase) -> None:
    """Report a durable wallet refusal for malformed order scope.

    Given: A request missing its instrument identity.
    When: The final Kraken placement boundary receives it.
    Then: It refuses without consulting authenticated venue endpoints.
    """
    request = replace(wallet_case.request(0.2), symbol="")
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.gate().submit(request)
    wallet_case.venue.read_wallet_open_orders.assert_not_awaited()


async def test_claim_cannot_be_acquired_twice_in_store(wallet_case: WalletCase) -> None:
    """Enforce send uniqueness even for a caller already inside the database fence.

    Given: A request that has committed its once-only send claim.
    When: Its intent is passed again to the claim writer.
    Then: It detects the already-started reservation.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8")
    await wallet_case.command(request)
    await wallet_case.gate().submit(request)
    intent = WalletOrderIntent(
        request.wallet_public_id, request.client_order_id, _PAIR, "buy", "limit", 0.2, 100.0, None
    )
    async with wallet_case.primary.live_wallet_writer(request.wallet_public_id) as session:
        store = await LiveWalletStore.open(session, request.wallet_public_id)
        with pytest.raises(LiveWalletSubmitAlreadyStartedError):
            await claim_wallet_send(wallet_case.primary, store, intent, await store.observation())


@pytest.mark.parametrize(
    "variation",
    [
        "shape",
        "margin_shape",
        "margin_positions_shape",
        "margin_position_row",
        "margin_position_key",
        "margin_position_identity",
        "margin_size_mismatch",
        "size",
        "client",
        "watermark_shape",
        "watermark_ids",
        "watermark_duplicates",
        "orphan_watermark_trade_id",
        "unattributed",
    ],
)
async def test_corrupt_persisted_evidence_refuses(wallet_case: WalletCase, variation: str) -> None:
    """Block on invalid persisted observation or reservation evidence.

    Given: A current observation with a corrupted document or working quantity.
    When: A successor buy requests admission.
    Then: The transaction refuses rather than substituting a zero.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    await wallet_case.command(request)
    document = WalletEvidence({}, {}, {}).document()
    evidence = {
        "shape": document | {"inventory": []},
        "margin_shape": document | {"margin": []},
        "margin_positions_shape": document | {"margin_positions": []},
        "margin_position_row": document | {"margin_positions": {"trade": []}},
        "margin_position_key": document | {"margin_positions": {"": {}}},
        "margin_position_identity": document
        | {
            "margin_positions": {
                "trade": {
                    "order_id": 1,
                    "instrument": _PAIR,
                    "side": "buy",
                    "opened": "0.1",
                    "closed": "0",
                }
            }
        },
        "margin_size_mismatch": document | {"margin": {_PAIR: {"long": "0.1", "short": "0"}}},
        "size": WalletEvidence({}, {}, {request.client_order_id: Decimal("0.3")}).document(),
        "client": WalletEvidence({}, {}, {"unknown": Decimal("0.1")}).document(),
        "watermark_shape": document | {"fill_trade_ids": []},
        "watermark_ids": document | {"fill_trade_ids": {"client": [1]}},
        "watermark_duplicates": document | {"fill_trade_ids": {"client": ["T1", "T1"]}},
        "orphan_watermark_trade_id": document | {"fill_trade_ids": {"client": ["T1"]}},
        "unattributed": {"inventory": {}, "margin": {}, "working": {}, "fills": {"client": "0.1"}},
    }[variation]
    await wallet_case.persist_evidence(evidence)
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.01))


async def test_wallet_without_any_observation_refuses(wallet_case: WalletCase) -> None:
    """Require a complete account observation before the first reservation.

    Given: A configured wallet with no authenticated account reads yet.
    When: A producer proposes an order.
    Then: The admission has no valuation proof and reserves nothing.
    """
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.01))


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
        "snapper.application.trade.live_wallet_admission.require_live_order_notional",
        AsyncMock(return_value=None),
    )
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
        await wallet_case.command(wallet_case.request(0.2))


async def test_definitive_release_is_idempotent(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Handle retried terminal receipt writes without releasing unresolved orders.

    Given: A definitively rejected claim that was already released.
    When: Its release is retried and a later retry cannot open the writer.
    Then: The existing release is preserved and the retry performs no venue write.
    """
    request = wallet_case.request(0.2)
    await wallet_case.observation("0.8")
    await wallet_case.command(request)
    wallet_case.venue.create_order.side_effect = ccxt.InsufficientFunds
    gate = wallet_case.gate()
    with pytest.raises(ccxt.InsufficientFunds):
        await gate.submit(request)
    intent = WalletOrderIntent(
        request.wallet_public_id, request.client_order_id, _PAIR, "buy", "limit", 0.2, 100.0, None
    )
    await gate._record_rejection(intent)
    monkeypatch.setattr(
        wallet_case.primary, "live_wallet_writer", MagicMock(side_effect=RuntimeError("fixture"))
    )
    await gate._record_rejection(intent)
    wallet_case.venue.create_order.assert_awaited_once()


async def test_stop_before_the_send_claim_refuses_the_order(wallet_case: WalletCase) -> None:
    """Order the live halt against the durable send claim.

    Given: A reserved buy that passed every earlier check.
    When: A stop commits just before the claim, and the claim then runs.
    Then: The claim is refused with the latch code and nothing reaches the venue.
    """
    request = wallet_case.request(0.1)
    await wallet_case.observation("0.5", cash="100")
    await wallet_case.command(request)
    async with wallet_case.primary.session() as session:
        await latch_live_halt(session, "Stop", LiveHaltActor("system", "test", "system"))
        await session.commit()
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_LATCHED):
        await wallet_case.gate().submit(request)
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
    await wallet_case.set_order_cap(order_cap)
    if setting is not None:
        await seed_cap_reduction_exemption(
            wallet_case.primary,
            "true" if setting == "encrypted" else setting,
            encrypted=setting == "encrypted",
        )
    async with wallet_case.primary.session() as session:
        await session.execute(
            update(Setting)
            .where(Setting.key == LIVE_WALLET_MAX_EXPOSURE_EUR)
            .values(value=wallet_cap)
        )
        await session.commit()
    await wallet_case.observation("1")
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
    await wallet_case.gate().submit(request)
    wallet_case.venue.create_order.assert_awaited_once_with(request)
    async with wallet_case.primary.session() as session:
        rows = await session.scalars(
            select(Control.payload).where(Control.message_type == "live-cap-exemption")
        )
        assert [json.loads(payload or "{}")["cap"] for payload in rows] == [refused, refused]


async def _store_cash_position(wallet_case: WalletCase, quantity: float) -> None:
    """Store the filled buy, its fill and the position that resulted from them."""
    opening = halt_order("opening", side="buy", quantity=quantity, status="filled")
    fill = halt_event("opening", side="buy", size=quantity)
    for row in (opening, fill):
        row.wallet_public_id = wallet_case.credential.wallet_public_id
        row.instrument = _PAIR
    await add_rows(wallet_case.primary, opening, fill)
    async with wallet_case.primary.session() as session:
        session.add(
            Position(
                wallet_public_id=wallet_case.credential.wallet_public_id,
                instrument_public_id=wallet_case.instrument_id,
                mode="live",
                quantity=quantity,
                realized_pnl=0,
                source_venue_event_id=fill.id,
                timestamp=datetime.now(UTC),
                session_id=str(uuid7()),
                sequence_id=1,
            )
        )
        await session.commit()
