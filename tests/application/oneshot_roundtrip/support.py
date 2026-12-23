"""SQLite fixtures for one-shot round-trip claims and admission."""

import json
from collections.abc import Awaitable
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.engine.service import compute_shard_key
from snapper.application.oneshot_roundtrip import workflow
from snapper.application.oneshot_roundtrip.cash_attestation import attest_cash_credential
from snapper.application.oneshot_roundtrip.records import AdmissionRequest
from snapper.application.oneshot_roundtrip.records import CommandIdentity
from snapper.application.oneshot_roundtrip.records import RoundtripRequest
from snapper.application.oneshot_roundtrip.records import SignalIds
from snapper.application.oneshot_roundtrip.venue import BuyVenueProbe
from snapper.application.oneshot_roundtrip.venue import VenueObservation
from snapper.application.oneshot_roundtrip.venue import _buy_key
from snapper.application.oneshot_roundtrip.venue import _buy_prefix
from snapper.application.oneshot_roundtrip.venue import _key
from snapper.application.trade import live_cap_exemption
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.core.json_types import JsonObject
from snapper.core.live_order_risk import LIVE_MAX_ORDER_NOTIONAL_EUR
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.core.live_wallet_risk import LIVE_WALLET_DEFAULTS
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_CAP_EXCEEDED
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.types import ExchangeEnum
from snapper.core.types import ExecutionModeEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import Candle
from snapper.data.models import Execution
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import Order
from snapper.data.models import PortfolioSpotReconciliationAnchor
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueAccountState
from snapper.data.models import VenueEvent
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import loaded_credential_setting_key
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.strategies.oneshot_roundtrip import OneShotRoundtrip
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.live_loss import seed_loss_anchor

NOW = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
QUANTITY = Decimal("0.00006")
WALLET = "00000000-0000-7000-8000-000000000010"
WALLET_LABEL = "Cash test wallet"
OPERATOR = "00000000-0000-7000-8000-000000000011"
NAME = "oneshot_roundtrip"
INSTRUMENT = "BTC-EUR"
EXCHANGE = "kraken"

_ = OneShotRoundtrip


def shard_key() -> str:
    """Return the live shard key pinned by the fixture wallet."""
    return compute_shard_key(
        instrument=INSTRUMENT,
        exchange=ExchangeEnum.KRAKEN,
        mode=ExecutionModeEnum.LIVE,
        wallet_public_id=WALLET,
        strategy_tag=None,
    )


def signal_ids(sequence: int) -> SignalIds:
    """Allocate one signal identity."""
    return SignalIds(str(uuid7()), str(uuid7()), sequence)


def command_identity(sequence: int) -> CommandIdentity:
    """Allocate one command identity."""
    client = str(uuid7())
    return CommandIdentity(client, str(uuid7()), str(uuid7()), sequence, NOW)


class Poll:
    """Optional fields for one poll request."""

    def __init__(
        self,
        price: float | None = 100.0,
        now: datetime = NOW,
        allow_publish: bool = True,
        ids: Callable[[], SignalIds] | None = None,
        quantity: Decimal = QUANTITY,
    ) -> None:
        """Store the poll overrides.

        Args:
            price: Fresh price, or None when the feed is stale.
            now: Poll clock.
            allow_publish: Whether a new claim may be published.
            ids: Signal identity factory.
            quantity: Base quantity and cap.
        """
        self.price = price
        self.now = now
        self.allow_publish = allow_publish
        self.ids = ids
        self.quantity = quantity
        self.cap = quantity


class Admit:
    """Optional fields for one admission request."""

    def __init__(
        self,
        now: datetime = NOW,
        quantity: Decimal = QUANTITY,
        strength: float = float(QUANTITY),
        command_side: str = "buy",
        position: float = 0.0,
    ) -> None:
        """Store the admission overrides.

        Args:
            now: Admission clock.
            quantity: Submitted base quantity.
            strength: Signal strength.
            command_side: Engine order side.
            position: Engine position.
        """
        self.now = now
        self.quantity = quantity
        self.strength = strength
        self.command_side = command_side
        self.position = position
        self.side = "buy"
        self.in_flight = False
        self.pending: str | None = None
        self.leverage: int | None = None
        self.reduce_only = False
        self.identity: Callable[[], CommandIdentity] | None = None


def request(poll: Poll | None = None) -> RoundtripRequest:
    """Build one poll request for the fixture scope."""
    chosen = poll or Poll()
    return RoundtripRequest(
        strategy_name=NAME,
        exchange=EXCHANGE,
        instrument=INSTRUMENT,
        wallet_public_id=WALLET,
        operator_public_id=OPERATOR,
        quantity=chosen.quantity,
        cap=chosen.cap,
        price=chosen.price,
        now=chosen.now,
        allow_publish=chosen.allow_publish,
        signal_ids=chosen.ids or (lambda: signal_ids(1)),
        shard_key=shard_key(),
        price_source_at=chosen.now,
        ask_price=chosen.price,
        ask_source_at=chosen.now,
    )


def admission(signal_public_id: str, admit: Admit | None = None) -> AdmissionRequest:
    """Build one admission request for the fixture scope."""
    chosen = admit or Admit()
    return AdmissionRequest(
        strategy_name=NAME,
        signal_public_id=signal_public_id,
        exchange=EXCHANGE,
        instrument=INSTRUMENT,
        wallet_public_id=WALLET,
        operator_public_id=OPERATOR,
        side=chosen.side,
        strength=chosen.strength,
        origin="live",
        quantity=chosen.quantity,
        cap=QUANTITY,
        now=chosen.now,
        shard_key=shard_key(),
        engine_position_qty=chosen.position,
        engine_in_flight=chosen.in_flight,
        engine_pending=chosen.pending,
        command_side=chosen.command_side,
        reference_price=100.0,
        leverage=chosen.leverage,
        reduce_only=chosen.reduce_only,
        submitted_notional_usd=None,
        ownership=None,
        identity_factory=chosen.identity or (lambda: command_identity(1)),
    )


async def persist(repository: SQLAlchemyRepository, *rows: object) -> None:
    """Commit ORM rows."""
    async with repository.session() as session:
        for row in rows:
            session.add(row)
        await session.commit()


async def seed(repository: SQLAlchemyRepository, *, trading: str = "enabled") -> str:
    """Insert the catalog, credential, flat checkpoint, and enabled process.

    Returns:
        The instrument public id.
    """
    symbol_id = str(uuid7())
    instrument_id = str(uuid7())
    credential_id = str(uuid7())
    observed_at = datetime.now(UTC)
    risk_settings = [
        Setting(
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=NOW,
            key=key,
            value=value,
            category="risk",
        )
        for key, value in {**LIVE_NOTIONAL_DEFAULTS, **LIVE_WALLET_DEFAULTS}.items()
    ]
    await persist(
        repository,
        *risk_settings,
        Wallet(
            public_id=WALLET,
            label=WALLET_LABEL,
            is_paper=False,
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=NOW,
        ),
        Candle(
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=observed_at,
            instrument_public_id=instrument_id,
            timeframe="1m",
            open_at=observed_at.replace(second=0, microsecond=0),
            open=65_000.0,
            high=65_000.0,
            low=65_000.0,
            close=65_000.0,
            volume=1.0,
        ),
        Symbol(
            public_id=symbol_id,
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=NOW,
            native_symbol=INSTRUMENT,
            base="BTC",
            quote="EUR",
            asset_type="crypto",
            created_at=NOW,
        ),
        Instrument(
            public_id=instrument_id,
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=NOW,
            symbol_public_id=symbol_id,
            exchange=EXCHANGE,
        ),
        InstrumentSpec(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=NOW,
            instrument_public_id=instrument_id,
            lot_size=1e-8,
            tick_size=0.01,
            min_order_size=float(QUANTITY),
            instrument_kind="spot",
            quantity_unit="base_asset",
            native_order_quantity_unit="base_asset",
            unit_certified=False,
        ),
        Setting(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=NOW,
            key="live_trading_mode",
            value=trading,
            category="risk",
        ),
        WalletCredential(
            public_id=credential_id,
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=NOW,
            wallet_public_id=WALLET,
            exchange=EXCHANGE,
            credential_type="api_key_secret",
            encrypted_payload="fixture-ciphertext",
        ),
        TradeProjectionCheckpoint(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=NOW,
            shard_key=shard_key(),
            wallet_public_id=WALLET,
            cash=10_000.0,
            peak_equity=10_000.0,
            position_qty=0.0,
            open_command_ids="[]",
            checkpoint_at=NOW,
        ),
        Setting(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=3,
            timestamp=NOW,
            key=loaded_credential_setting_key(WALLET),
            value=json.dumps(
                {EXCHANGE: {"public_id": credential_id, "timestamp": NOW.isoformat()}},
                sort_keys=True,
            ),
            category="execution",
        ),
        anchor(),
        cash_account_state(),
        Setting(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=2,
            timestamp=NOW,
            key=f"process_{NAME}",
            value=_process_config(),
            category="process",
        ),
    )
    await observe_wallet_inventory(repository, Decimal(0))
    await seed_loss_anchor(repository, WALLET)
    await attest_cash_credential(repository, WALLET, (credential_id, NOW), NOW)
    prefix = _buy_prefix(WALLET, EXCHANGE, (credential_id, NOW))
    proof = BuyVenueProbe(
        instrument=INSTRUMENT, checked_at=NOW, verdict="ready", scope="account-v1"
    )
    await persist(
        repository,
        Setting(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=1,
            timestamp=NOW,
            key=_buy_key(prefix, INSTRUMENT),
            value=proof.model_dump_json(),
            category="execution",
        ),
    )
    return instrument_id


async def observe_wallet_inventory(repository: SQLAlchemyRepository, quantity: Decimal) -> None:
    """Publish the fixture's authenticated account evidence under the real wallet fence."""
    async with repository.live_wallet_writer(WALLET) as session:
        store = await LiveWalletStore.open(session, WALLET)
        now = datetime.now(UTC)
        evidence = WalletEvidence({"BTC": quantity}, {})
        store.record_snapshot(now, WalletSnapshot(now, ACCOUNT_A, evidence))
        await session.commit()


async def record_reservation_fact(
    repository: SQLAlchemyRepository, client_id: str, fact: str, detail: JsonObject | None = None
) -> None:
    """Store one step in the life of a reservation under the real wallet fence."""
    async with repository.live_wallet_writer(WALLET) as session:
        store = await LiveWalletStore.open(session, WALLET)
        store.record_fact(client_id, fact, detail)
        await session.commit()


def _process_config() -> str:
    """Return the enabled process row that owns the fixture scope."""
    return json.dumps(
        {
            "class": "snapper.strategies.oneshot_roundtrip.OneShotRoundtrip",
            "enabled": True,
            "role": "strategy",
            "parameters": {
                "name": NAME,
                "inputs": [f"market.kraken.{INSTRUMENT}.ticks"],
                "outputs": [INSTRUMENT],
                "exchange": EXCHANGE,
                "params": {"quantity": float(QUANTITY)},
                "wallet_public_id": WALLET,
                "operator_public_id": OPERATOR,
                "max_order_base_qty": float(QUANTITY),
            },
        }
    )


def anchor() -> PortfolioSpotReconciliationAnchor:
    """Return a cash spot anchor for the fixture wallet."""
    return PortfolioSpotReconciliationAnchor(
        public_id=str(uuid7()),
        wallet_public_id=WALLET,
        exchange=EXCHANGE,
        mode="live",
        venue_account_state_public_id=str(uuid7()),
        balance_observation_id=1,
        source_watermark_kind="scope_sequence",
        source_watermark=1,
        balances_json='{"BTC":"0","EUR":"1000"}',
        first_request_started_at=NOW,
        first_request_completed_at=NOW,
        second_request_started_at=NOW,
        second_request_completed_at=NOW,
        boundary_status="cursor_certified",
        inventory_status="venue_reported_full",
        margin_status="cash",
        provenance="kraken:ccxt.fetch_balance",
        source_chain_tip="a" * 64,
        venue_cursor_kind="account_history_item_id",
        venue_cursor_scheme=f"{EXCHANGE}:ccxt:account/history:v1",
        venue_cursor_value="1",
        venue_cursor_requested_at=NOW,
        venue_cursor_observed_at=NOW,
        venue_cursor_confirmed_at=NOW,
        source_watermark_requested_at=NOW,
        source_watermark_captured_at=NOW,
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=NOW,
    )


def cash_account_state() -> VenueAccountState:
    """Return the executor's observed flat and funded Kraken cash account."""
    return VenueAccountState(
        public_id=str(uuid7()),
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=NOW,
        wallet_public_id=WALLET,
        exchange=EXCHANGE,
        mode="live",
        sync_status="observed",
        balance_status="observed",
        position_status="observed",
        balances_json='[{"currency":"EUR","total":1000,"free":1000,"used":0}]',
        open_positions_json="[]",
        balance_observed_at=NOW,
        position_observed_at=NOW,
        current_attempt_observation_id=1,
        balance_payload_source_observation_id=1,
        position_payload_source_observation_id=1,
        authoritative_until=NOW + timedelta(minutes=5),
    )


async def journal(repository: SQLAlchemyRepository) -> OneshotRoundtripJournal | None:
    """Return the fixture journal row."""
    async with repository.session() as session:
        return await session.scalar(
            select(OneshotRoundtripJournal).where(OneshotRoundtripJournal.strategy_name == NAME)
        )


async def close_order(
    repository: SQLAlchemyRepository, client_order_id: str, *, status: str, filled: float
) -> None:
    """Set the open order for one client id to a terminal size."""
    async with repository.session() as session:
        order = await session.scalar(select(Order).where(Order.client_order_id == client_order_id))
        assert order is not None
        order.status = status
        order.filled_size = filled
        await session.commit()


async def set_position(
    repository: SQLAlchemyRepository, position: float, watermark: int | None
) -> None:
    """Update the open checkpoint position and watermark."""
    async with repository.session() as session:
        row = await session.scalar(
            select(TradeProjectionCheckpoint).where(
                TradeProjectionCheckpoint.shard_key == shard_key()
            )
        )
        assert row is not None
        row.position_qty = position
        row.last_venue_event_id = watermark
        row.open_command_ids = "[]"
        await session.commit()


class Fill:
    """Order, fill, and venue facts attached to one command."""

    def __init__(
        self,
        side: str,
        status: str = "filled",
        order_status: str = "filled",
        filled: float = float(QUANTITY),
        fee_asset: str = "EUR",
    ) -> None:
        """Store the fill facts.

        Args:
            side: Order and fill side.
            status: Command status.
            order_status: Order status.
            filled: Filled base size.
            fee_asset: Fee asset code.
        """
        self.side = side
        self.status = status
        self.order_status = order_status
        self.filled = filled
        self.fee_asset = fee_asset
        self.execution_status = "filled"
        self.scope_sequence = 1
        self.exec_id = str(uuid7())
        self.omit_command_id = False
        self.payload_json: str | None = None


async def fill_command(
    repository: SQLAlchemyRepository,
    command_public_id: str,
    client_order_id: str,
    instrument_id: str,
    fill: Fill,
) -> int:
    """Mark a command filled and attach one order, fill, and venue event.

    The fixture wallet starts flat and trades one BTC-EUR round trip. For a
    complete fill with the standard EUR fee, simulate a fresh private balance
    observation independently of checkpoint updates. Keep the order guard open
    so the SELL requires real inventory and a matching reservation.

    Returns:
        The venue event id.
    """
    await repository.update_trade_command_status(
        command_public_id, fill.status, NOW, str(uuid7()), fill.scope_sequence + 10
    )
    order_id = str(uuid7())
    event = VenueEvent(
        public_id=str(uuid7()),
        session_id=str(uuid7()),
        sequence_id=fill.scope_sequence,
        timestamp=NOW,
        event_type="fill_observed",
        shard_key=shard_key(),
        wallet_public_id=WALLET,
        command_public_id=None if fill.omit_command_id else command_public_id,
        exchange=EXCHANGE,
        instrument=INSTRUMENT,
        mode="live",
        client_order_id=client_order_id,
        exec_id=fill.exec_id,
        fill_size=fill.filled,
        fill_price=100.0,
        fee=0.01,
        fee_asset=fill.fee_asset,
        payload_json=fill.payload_json
        or json.dumps([{"asset": fill.fee_asset, "quantity": "0.01"}], sort_keys=True),
        side=fill.side,
        status="filled" if fill.order_status == "filled" else fill.order_status,
        received_at=NOW,
        liquidity_role="unknown",
    )
    await persist(
        repository,
        Order(
            public_id=order_id,
            session_id=str(uuid7()),
            sequence_id=fill.scope_sequence,
            timestamp=NOW,
            instrument_public_id=instrument_id,
            mode="live",
            wallet_public_id=WALLET,
            operator_public_id=OPERATOR,
            client_order_id=client_order_id,
            created_at=NOW,
            side=fill.side,
            order_type="market",
            size=float(QUANTITY),
            status=fill.order_status,
            filled_size=fill.filled,
        ),
        Execution(
            public_id=str(uuid7()),
            session_id=str(uuid7()),
            sequence_id=fill.scope_sequence,
            timestamp=NOW,
            order_public_id=order_id,
            wallet_public_id=WALLET,
            exchange=EXCHANGE,
            mode="live",
            scope_sequence=fill.scope_sequence,
            side=fill.side,
            status=fill.execution_status,
            price=100.0,
            size=fill.filled,
            fee=0.01,
            fee_asset=fill.fee_asset,
        ),
        event,
    )
    if fill.execution_status == "filled" and fill.fee_asset == "EUR" and fill.payload_json is None:
        quantity = Decimal(str(fill.filled))
        inventory = quantity if fill.side == "buy" else QUANTITY - quantity
        await observe_wallet_inventory(repository, inventory)
    await record_venue_observation(repository, command_public_id, "ready")

    async with repository.session() as session:
        stored = await session.scalar(
            select(VenueEvent).where(VenueEvent.public_id == event.public_id)
        )
        assert stored is not None
        return int(stored.id)


async def record_venue_observation(
    repository: SQLAlchemyRepository, command_public_id: str, verdict: str, at: datetime = NOW
) -> None:
    """Install a venue observation in synthetic journal-state tests."""
    run = await journal(repository)
    assert run is not None
    payload = VenueObservation.model_validate(
        {
            "command_id": command_public_id,
            "checked_at": at,
            "verdict": verdict,
            "scope": "account-v1",
        }
    ).model_dump_json()
    async with repository.session() as session:
        key = _key(run.id)
        row = await session.scalar(select(Setting).where(Setting.key == key))
        if row is None:
            session.add(
                Setting(
                    public_id=str(uuid7()),
                    session_id=str(uuid7()),
                    sequence_id=1,
                    timestamp=at,
                    key=key,
                    value=payload,
                    category="execution",
                )
            )
        else:
            row.value = payload
        await session.commit()


type SessionRead = Callable[[AsyncSession], Awaitable[bool]]


async def interrupt_cap_exemption(
    repository: SQLAlchemyRepository, fault: pytest.MonkeyPatch, stage: str, read: SessionRead
) -> None:
    """Make a size cap refuse the next leg and interrupt the opt-in read behind it.

    Args:
        repository: Repository that owns the cap setting.
        fault: Patch context that ends with the fault.
        stage: ``order cap`` uses the real check, ``reservation`` the savepoint.
        read: Replacement for the opt-in read, which must fail.
    """
    fault.setattr(live_cap_exemption, "_read_opt_in", read)
    if stage == "order cap":
        async with repository.session() as session:
            await session.execute(
                update(Setting)
                .where(Setting.key == LIVE_MAX_ORDER_NOTIONAL_EUR)
                .values(value="0.00001")
            )
            await session.commit()
        return

    def reservation(
        _repository: SQLAlchemyRepository, command: TradeCommandInsertRow
    ) -> Callable[[AsyncSession], Awaitable[None]]:
        """Build a reservation that the wallet cap refuses."""

        async def admit(session: AsyncSession) -> None:
            """Ask for an exemption inside the caller's savepoint."""
            order = LiveHaltOrder(EXCHANGE, WALLET, command["side"], command["quantity"])
            await live_cap_exemption.exempt_reduction(
                session, order, LiveSubmitRefusalError(LIVE_WALLET_EXPOSURE_CAP_EXCEEDED)
            )

        return admit

    fault.setattr(workflow, "wallet_command_admission", reservation)


def later(minutes: int = 4) -> datetime:
    """Return a time after the three-minute leg deadline."""
    return NOW + timedelta(minutes=minutes)
