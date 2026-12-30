"""Integration tests for below-minimum Kraken Spot margin residual closes and incidents."""

from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import ccxt
import pytest
from sqlalchemy import update

from snapper.application.engine.service import TradingEngineService
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import LiveWalletSubmitAlreadyStartedError
from snapper.application.trade.live_wallet_admission import WalletSendClaim
from snapper.application.trade.live_wallet_admission import WalletSendRequest
from snapper.application.trade.live_wallet_admission import claim_wallet_send
from snapper.application.trade.live_wallet_admission import claim_wallet_send_with_plan
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.margin_residual_close import MarginResidualCheckInput
from snapper.application.trade.margin_residual_close import MarginResidualIncident
from snapper.application.trade.margin_residual_close import _load_fresh_mark_price
from snapper.application.trade.margin_residual_close import _positive_decimal
from snapper.application.trade.margin_residual_close import incident_from_decision
from snapper.application.trade.margin_residual_close import list_margin_residual_incidents
from snapper.application.trade.margin_residual_close import load_margin_residual_limits
from snapper.application.trade.margin_residual_close import load_margin_residual_ownership
from snapper.application.trade.margin_residual_close import persist_margin_residual_incident
from snapper.application.trade.margin_residual_close import (
    persist_margin_residual_refusal_if_applicable,
)
from snapper.application.trade.margin_residual_close import verify_below_min_margin_close
from snapper.config.credentials import CredentialVersion
from snapper.core.json_types import JsonObject
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_AMBIGUOUS_OWNERSHIP
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_CAPABILITY_UNAVAILABLE
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_ORDER_TYPE_UNSUPPORTED
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_OUTSTANDING_EXIT
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_STALE_SNAPSHOT
from snapper.core.live_margin_residual import LIVE_MARGIN_RESIDUAL_VENUE_REJECTED
from snapper.core.live_margin_residual import MarginOpenPosition
from snapper.core.live_margin_residual import parse_kraken_open_positions
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.core.live_wallet_risk import LIVE_WALLET_DEFAULTS
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import Control
from snapper.data.models import Instrument
from snapper.data.models import InstrumentOrderCapability
from snapper.data.models import InstrumentSpec
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Order
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import Position
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderSubmitError
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.kraken_account import KrakenAccount
from tests.helpers.kraken_account import margin_position
from tests.helpers.live_halt import OWNER_ACTOR
from tests.helpers.live_loss import seed_loss_anchor

_PAIR = "BTC-EUR"


def _pos(side: str, volume: str, ordertxid: str) -> JsonObject:
    """Build a raw Kraken OpenPositions entry with explicit posstatus and vol_closed."""
    return margin_position(side, volume) | {"ordertxid": ordertxid, "posstatus": "open"}


class _MarginResidualFixture:
    """Isolated live Kraken wallet seeded with BTC-EUR minimum sizing and margin state."""

    def __init__(
        self,
        repo: SQLAlchemyRepository,
        credential: CredentialVersion,
        instrument_id: str,
        venue: KrakenAccount,
        client: KrakenExchangeClient,
    ) -> None:
        """Bind fixture handles."""
        self.repo = repo
        self.credential = credential
        self.wallet_id = credential.wallet_public_id
        self.instrument_id = instrument_id
        self.venue = venue
        self.client = client
        self.incidents: list[MarginResidualIncident] = []

    def gate(self) -> KrakenWalletAdmission:
        """Return a KrakenWalletAdmission capturing emitted margin residual incidents."""
        return KrakenWalletAdmission(
            self.repo,
            self.client,
            self.credential,
            on_margin_residual_incident=self.incidents.append,
        )

    def close_request(
        self,
        side: OrderSideEnum,
        amount: float = 0.00003,
        *,
        order_type: ExchangeOrderTypeEnum = ExchangeOrderTypeEnum.MARKET,
        price: float | None = None,
        post_only: bool = False,
    ) -> ExchangeOrderRequest:
        """Build a Kraken Spot margin closing request."""
        return ExchangeOrderRequest(
            _PAIR,
            side,
            order_type,
            amount,
            str(uuid7()),
            price=price,
            leverage=2,
            reduce_only=True,
            post_only=post_only,
            wallet_public_id=self.wallet_id,
        )

    def command_row(self, request: ExchangeOrderRequest) -> TradeCommandInsertRow:
        """Build a live TradeCommand row for ``request``."""
        now = datetime.now(UTC)
        return {
            "command_type": "create",
            "shard_key": f"kraken:{_PAIR}:live:{self.wallet_id[:12]}",
            "exchange": "kraken",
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
            "post_only": request.post_only,
            "status": "created",
            "created_at": now,
            "session_id": str(uuid7()),
            "sequence_id": 1,
            "timestamp": now,
            "wallet_public_id": self.wallet_id,
            "user_public_id": str(uuid7()),
        }

    async def seed_open_margin_position(
        self,
        *,
        side: str,
        qty: float = 0.00003,
        opening_txid: str = "O-OPEN-1",
        seed_order_witness: bool = True,
    ) -> str:
        """Persist a live margin opening Order, TradeCommand, fill VenueEvent, and Position."""
        now = datetime.now(UTC)
        opening_cid = str(uuid7())
        signed_qty = qty if side == "buy" else -qty
        async with self.repo.session() as session:
            cmd = TradeCommand(
                public_id=str(uuid7()),
                command_type="create",
                shard_key=f"kraken:{_PAIR}:live:{self.wallet_id[:12]}",
                wallet_public_id=self.wallet_id,
                exchange="kraken",
                instrument=_PAIR,
                mode="live",
                strategy_id="manual",
                client_order_id=opening_cid,
                venue_client_id=opening_cid,
                side=side,
                order_type="market",
                quantity=0.00006,
                price=None,
                leverage=2,
                reduce_only=False,
                status="cancelled",
                created_at=now - timedelta(minutes=2),
                exchange_order_id=opening_txid if seed_order_witness else None,
                origin="live",
                session_id="seed",
                sequence_id=10,
                timestamp=now - timedelta(minutes=2),
                known_to=KNOWN_TO_MAX,
            )
            session.add(cmd)
            if seed_order_witness:
                session.add(
                    Order(
                        public_id=str(uuid7()),
                        instrument_public_id=self.instrument_id,
                        mode="live",
                        wallet_public_id=self.wallet_id,
                        client_order_id=opening_cid,
                        exchange_order_id=opening_txid,
                        created_at=now - timedelta(minutes=2),
                        side=side,
                        order_type="market",
                        size=0.00006,
                        filled_size=qty,
                        status="canceled",
                        leverage=2,
                        reduce_only=False,
                        session_id="seed",
                        sequence_id=11,
                        timestamp=now - timedelta(minutes=2),
                        known_to=KNOWN_TO_MAX,
                    )
                )
            fill = VenueEvent(
                public_id=str(uuid7()),
                event_type="fill_observed",
                shard_key=f"kraken:{_PAIR}:live:{self.wallet_id[:12]}",
                wallet_public_id=self.wallet_id,
                command_public_id=cmd.public_id,
                exchange="kraken",
                instrument=_PAIR,
                mode="live",
                exchange_order_id=opening_txid,
                client_order_id=opening_cid,
                side=side,
                status="partial",
                fill_price=80000.0,
                fill_size=qty,
                cum_fill_size=qty,
                fee=0.01,
                fee_asset="EUR",
                exec_id=f"T-{opening_txid}",
                venue_timestamp=now - timedelta(minutes=1),
                received_at=now - timedelta(minutes=1),
                session_id="seed",
                sequence_id=12,
                timestamp=now - timedelta(minutes=1),
                known_to=KNOWN_TO_MAX,
            )
            session.add(fill)
            await session.flush()
            updated = await session.execute(
                update(Position)
                .where(
                    Position.wallet_public_id == self.wallet_id,
                    Position.instrument_public_id == self.instrument_id,
                    Position.mode == "live",
                    Position.known_to == KNOWN_TO_MAX,
                )
                .values(quantity=signed_qty, source_venue_event_id=fill.id)
            )
            if updated.rowcount == 0:
                session.add(
                    Position(
                        public_id=str(uuid7()),
                        instrument_public_id=self.instrument_id,
                        mode="live",
                        wallet_public_id=self.wallet_id,
                        quantity=signed_qty,
                        average_price=80000.0,
                        realized_pnl=-0.01,
                        source_venue_event_id=fill.id,
                        session_id="seed",
                        sequence_id=13,
                        timestamp=now - timedelta(minutes=1),
                        known_to=KNOWN_TO_MAX,
                    )
                )
            await session.commit()
        return opening_cid


@pytest.fixture
async def residual_fixture(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[_MarginResidualFixture]:
    """Create an isolated SQLite repository and live Kraken wallet with min_order_size=0.00005."""
    url = f"sqlite+aiosqlite:///{(tmp_path / 'residual.db').as_posix()}"
    repo = SQLAlchemyRepository(url)
    await repo.create_all()
    now = datetime.now(UTC)
    wallet_id = str(uuid7())
    cred_id = str(uuid7())
    symbol_id = str(uuid7())
    instrument_id = str(uuid7())
    try:
        async with repo.session() as session:
            session.add(
                Wallet(
                    public_id=wallet_id,
                    label="live-margin",
                    is_paper=False,
                    session_id="seed",
                    sequence_id=1,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                )
            )
            session.add(
                WalletCredential(
                    public_id=cred_id,
                    wallet_public_id=wallet_id,
                    exchange="kraken",
                    credential_type="api_key_secret",
                    encrypted_payload="{}",
                    session_id="seed",
                    sequence_id=2,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                )
            )
            session.add(
                Symbol(
                    public_id=symbol_id,
                    native_symbol=_PAIR,
                    base="BTC",
                    quote="EUR",
                    asset_type="crypto",
                    created_at=now,
                    session_id="seed",
                    sequence_id=3,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                )
            )
            session.add(
                Instrument(
                    public_id=instrument_id,
                    symbol_public_id=symbol_id,
                    exchange="kraken",
                    session_id="seed",
                    sequence_id=4,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                )
            )
            session.add(
                InstrumentSpec(
                    public_id=str(uuid7()),
                    instrument_public_id=instrument_id,
                    min_order_size=0.00005,
                    lot_size=0.00000001,
                    tick_size=0.1,
                    session_id="seed",
                    sequence_id=5,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                )
            )
            session.add(
                InstrumentOrderCapability(
                    public_id=str(uuid7()),
                    instrument_public_id=instrument_id,
                    exchange="kraken",
                    supported_order_types=["market", "limit"],
                    supports_reduce_only=True,
                    supports_leverage=True,
                    min_notional=0.5,
                    session_id="seed",
                    sequence_id=6,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                )
            )
            session.add(
                Candle(
                    public_id=str(uuid7()),
                    instrument_public_id=instrument_id,
                    timeframe="1m",
                    open_at=now - timedelta(seconds=30),
                    open=80000.0,
                    high=80000.0,
                    low=80000.0,
                    close=80000.0,
                    volume=1.0,
                    session_id="seed",
                    sequence_id=7,
                    timestamp=now - timedelta(seconds=10),
                    known_to=KNOWN_TO_MAX,
                )
            )
            defaults = (
                LIVE_WALLET_DEFAULTS | LIVE_NOTIONAL_DEFAULTS | {"live_trading_mode": "enabled"}
            )
            for idx, (key, value) in enumerate(defaults.items(), start=20):
                session.add(
                    Setting(
                        public_id=str(uuid7()),
                        key=key,
                        value=value,
                        category="risk",
                        is_encrypted=False,
                        session_id="seed",
                        sequence_id=idx,
                        timestamp=now,
                        known_to=KNOWN_TO_MAX,
                    )
                )
            await session.commit()

        await seed_loss_anchor(repo, wallet_id)
        venue = KrakenAccount(iban=ACCOUNT_A, balances={"ZEUR": "100"})
        client = venue.client(monkeypatch)

        async def _read_margin_positions() -> tuple[MarginOpenPosition, ...]:
            raw = await client._read_oneshot_private_result("OpenPositions", {})
            return parse_kraken_open_positions(raw, client._resolve_oneshot_open_order_pair)

        monkeypatch.setattr(
            client, "read_wallet_margin_positions", _read_margin_positions, raising=False
        )
        monkeypatch.setattr(client, "supports_below_min_margin_volume_zero", True, raising=False)
        credential = CredentialVersion(cred_id, wallet_id, "kraken", "api_key_secret", now)
        yield _MarginResidualFixture(repo, credential, instrument_id, venue, client)
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_below_min_short_and_long_close_approved_including_while_halted(
    residual_fixture: _MarginResidualFixture,
) -> None:
    """Approve below-minimum short close including while halted and prevent double send.

    Given: An exclusive below-minimum short margin position and an active live trading halt.
    When: A reduce-only market buy for the exact remainder is reserved and submitted.
    Then: ``close_remaining_margin=True`` is sent once, persisted on ``started``, and a retry
        fails with ``LiveWalletSubmitAlreadyStartedError``.
    """
    await residual_fixture.seed_open_margin_position(
        side="sell", qty=0.00003, opening_txid="O-SHORT-1"
    )
    residual_fixture.venue.positions = {"P-SHORT": _pos("sell", "0.00003", "O-SHORT-1")}
    await residual_fixture.gate().refresh()

    async with residual_fixture.repo.session() as session:
        await latch_live_halt(session, "test halt active", OWNER_ACTOR)
        await session.commit()

    req = residual_fixture.close_request(OrderSideEnum.BUY, 0.00003)
    await insert_wallet_admitted_command(residual_fixture.repo, residual_fixture.command_row(req))
    await residual_fixture.gate().submit(req)

    sent = residual_fixture.venue.sent()
    assert sent.close_remaining_margin is True
    assert sent.reduce_only is True
    assert sent.leverage == 2
    assert sent.amount == pytest.approx(0.00003)

    async with residual_fixture.repo.session() as session:
        started = await session.get(
            LiveWalletReservationFact, (residual_fixture.wallet_id, req.client_order_id, "started")
        )
        assert started is not None
        assert started.detail is not None
        assert started.detail["close_remaining_margin"] is True

    with pytest.raises(LiveWalletSubmitAlreadyStartedError):
        await residual_fixture.gate().submit(req)


@pytest.mark.asyncio
async def test_below_min_long_close_and_timeout_prevents_duplicate_send(
    residual_fixture: _MarginResidualFixture,
) -> None:
    """Approve below-minimum long market close and block duplicate send after timeout.

    Given: An exclusive below-minimum long margin position whose submit times out ambiguously.
    When: The close is reserved, submitted once (timing out), and retried after restart.
    Then: Only one venue order is attempted and retry raises ``LiveWalletSubmitAlreadyStartedError``.
    """
    await residual_fixture.seed_open_margin_position(
        side="buy", qty=0.00003, opening_txid="O-LONG-1"
    )
    residual_fixture.venue.positions = {"P-LONG": _pos("buy", "0.00003", "O-LONG-1")}
    await residual_fixture.gate().refresh()

    req = residual_fixture.close_request(OrderSideEnum.SELL, 0.00003)
    await insert_wallet_admitted_command(residual_fixture.repo, residual_fixture.command_row(req))
    residual_fixture.venue.create_order.side_effect = AmbiguousOrderSubmitError(
        client_order_id=req.client_order_id,
        instrument=_PAIR,
        message="timeout after send",
    )
    with pytest.raises(AmbiguousOrderSubmitError):
        await residual_fixture.gate().submit(req)

    with pytest.raises(LiveWalletSubmitAlreadyStartedError):
        await residual_fixture.gate().submit(req)
    assert residual_fixture.venue.create_order.await_count == 1


@pytest.mark.asyncio
async def test_refuses_multiple_positions_and_records_durable_incident(
    residual_fixture: _MarginResidualFixture,
) -> None:
    """Refuse below-minimum close across multiple opening orders and persist durable incident.

    Given: Two distinct opening orders on BTC-EUR in ``OpenPositions``.
    When: Below-minimum reduce-only close admission runs via ``insert_wallet_admitted_command``.
    Then: Admission refuses with ``live_margin_residual_multiple_positions`` and persists one
        durable ``Control`` incident carrying its ``control_public_id``.
    """
    await residual_fixture.seed_open_margin_position(
        side="sell", qty=0.00003, opening_txid="O-SHORT-1"
    )
    residual_fixture.venue.positions = {
        "P1": _pos("sell", "0.00001", "O-SHORT-1"),
        "P2": _pos("sell", "0.00002", "O-FOREIGN-2"),
    }
    await residual_fixture.gate().refresh()

    req = residual_fixture.close_request(OrderSideEnum.BUY, 0.00003)
    with pytest.raises(CapsViolationError) as exc_info:
        await insert_wallet_admitted_command(
            residual_fixture.repo, residual_fixture.command_row(req)
        )
    assert exc_info.value.cap_type == LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS

    async with residual_fixture.repo.session() as session:
        incidents = await list_margin_residual_incidents(
            session, residual_fixture.wallet_id, instrument=_PAIR
        )
    assert len(incidents) == 1
    assert incidents[0]["reason"] == LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS
    assert incidents[0]["outcome"] == "refused"
    assert isinstance(incidents[0]["control_public_id"], str)


@pytest.mark.asyncio
async def test_send_boundary_recheck_catches_late_position_change_and_pages_incident(
    residual_fixture: _MarginResidualFixture,
) -> None:
    """Recheck venue exposure at send claim and page with stable Control ID on late conflict.

    Given: A reserved below-minimum close where a second opening position appears before send.
    When: ``KrakenWalletAdmission.submit`` claims the send on a fresh snapshot.
    Then: Claim refuses with ``live_margin_residual_multiple_positions``, sends zero venue orders,
        and emits an incident carrying the committed ``control_public_id``.
    """
    await residual_fixture.seed_open_margin_position(
        side="sell", qty=0.00003, opening_txid="O-SHORT-1"
    )
    residual_fixture.venue.positions = {"P1": _pos("sell", "0.00003", "O-SHORT-1")}
    await residual_fixture.gate().refresh()

    req = residual_fixture.close_request(OrderSideEnum.BUY, 0.00003)
    await insert_wallet_admitted_command(residual_fixture.repo, residual_fixture.command_row(req))

    residual_fixture.venue.positions["P2"] = _pos("sell", "0.00001", "O-EXTRA-2")
    with pytest.raises(LiveSubmitRefusalError) as exc_info:
        await residual_fixture.gate().submit(req)
    assert exc_info.value.refusal_reason == LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS
    assert residual_fixture.venue.create_order.await_count == 0
    assert len(residual_fixture.incidents) == 1
    assert residual_fixture.incidents[0].reason == LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS
    assert residual_fixture.incidents[0].control_public_id is not None


@pytest.mark.asyncio
async def test_venue_rejection_of_below_min_close_records_incident_and_closes_reservation(
    residual_fixture: _MarginResidualFixture,
) -> None:
    """Record durable incident and close reservation when Kraken rejects a below-min close.

    Given: A verified below-minimum close whose venue ``create_order`` raises ``InvalidOrder``.
    When: ``KrakenWalletAdmission.submit`` handles the rejection.
    Then: Reservation closes, a ``venue_rejected`` ``Control`` incident persists, and the
        signaled incident carries the committed ``control_public_id``.
    """
    await residual_fixture.seed_open_margin_position(
        side="sell", qty=0.00003, opening_txid="O-SHORT-1"
    )
    residual_fixture.venue.positions = {"P1": _pos("sell", "0.00003", "O-SHORT-1")}
    await residual_fixture.gate().refresh()

    req = residual_fixture.close_request(OrderSideEnum.BUY, 0.00003)
    await insert_wallet_admitted_command(residual_fixture.repo, residual_fixture.command_row(req))
    residual_fixture.venue.create_order.side_effect = ccxt.InvalidOrder(
        "EOrder:Order minimum not met"
    )
    with pytest.raises(ccxt.InvalidOrder):
        await residual_fixture.gate().submit(req)

    assert len(residual_fixture.incidents) == 1
    assert residual_fixture.incidents[0].reason == LIVE_MARGIN_RESIDUAL_VENUE_REJECTED
    assert residual_fixture.incidents[0].outcome == "venue_rejected"
    assert residual_fixture.incidents[0].control_public_id is not None
    async with residual_fixture.repo.session() as session:
        closed = await session.get(
            LiveWalletReservationFact, (residual_fixture.wallet_id, req.client_order_id, "closed")
        )
        assert closed is not None
        incidents = await list_margin_residual_incidents(session, residual_fixture.wallet_id)
        assert any(item["outcome"] == "venue_rejected" for item in incidents)


@pytest.mark.asyncio
async def test_refuses_foreign_ownership_behind_fills_and_unresolved_guards(
    residual_fixture: _MarginResidualFixture,
) -> None:
    """Refuse unowned venue orders and active peer order-resolution guards.

    Given: An opening margin position lacking local ``Order`` ownership witness and an active
        peer ``OrderResolutionGuard`` on the pair.
    When: Admission and direct ``verify_below_min_margin_close`` run.
    Then: Unowned order refuses with ``ambiguous_ownership`` and peer guard refuses with
        ``outstanding_exit``.
    """
    await residual_fixture.seed_open_margin_position(
        side="sell", qty=0.00003, opening_txid="O-SHORT-1", seed_order_witness=False
    )
    residual_fixture.venue.positions = {"P1": _pos("sell", "0.00003", "O-SHORT-1")}
    await residual_fixture.gate().refresh()

    req = residual_fixture.close_request(OrderSideEnum.BUY, 0.00003)
    with pytest.raises(CapsViolationError) as exc_info:
        await insert_wallet_admitted_command(
            residual_fixture.repo, residual_fixture.command_row(req)
        )
    assert exc_info.value.cap_type == LIVE_MARGIN_RESIDUAL_AMBIGUOUS_OWNERSHIP

    async with residual_fixture.repo.session() as session:
        now = datetime.now(UTC)
        session.add(
            OrderResolutionGuard(
                wallet_public_id=residual_fixture.wallet_id,
                exchange="kraken",
                client_order_id="peer-open-guard",
                generation=0,
                instrument=_PAIR,
                side="sell",
                quantity=0.00006,
                opened_at=now,
            )
        )
        await session.commit()

        snapshot = await LiveWalletStore(session, residual_fixture.wallet_id).last_snapshot()
        assert snapshot is not None
        check = MarginResidualCheckInput(
            wallet_id=residual_fixture.wallet_id,
            client_id=req.client_order_id,
            terms=WalletOrderTerms(_PAIR, "buy", "market", Decimal("0.00003"), None, 2, True),
            snapshot=snapshot,
            sibling_reservations=(),
        )
        decision = await verify_below_min_margin_close(session, check)
        assert decision.reason == LIVE_MARGIN_RESIDUAL_OUTSTANDING_EXIT
        inc = incident_from_decision(check, decision)
        assert inc.reason == LIVE_MARGIN_RESIDUAL_OUTSTANDING_EXIT


@pytest.mark.asyncio
async def test_wallet_evidence_margin_positions_and_helpers_edge_cases(
    residual_fixture: _MarginResidualFixture,
) -> None:
    """Verify backward-compatible WalletEvidence decoding, legacy snapshots, and error isolation.

    Given: ``WalletEvidence`` with/without ``margin_positions``, cash orders, corrupt ``Control``
        rows, and a failing repository in ``persist_margin_residual_incident``.
    When: Each helper executes.
    Then: Legacy snapshots decode safely, non-applicable orders pass through, bad ``Control`` rows
        are ignored, and persistence errors log without raising.
    """
    pos = MarginOpenPosition("P1", "O1", _PAIR, "sell", Decimal("0.00003"), Decimal("0"))
    ev_with = WalletEvidence(
        {}, {_PAIR: WalletMarginSize(short=Decimal("0.00003"))}, (), {}, (), (pos,)
    )
    doc = ev_with.document()
    assert "margin_positions" in doc
    assert WalletEvidence.from_document(doc) == ev_with

    ev_legacy = WalletEvidence({}, {_PAIR: WalletMarginSize(short=Decimal("0.00003"))})
    legacy_doc = ev_legacy.document()
    assert "margin_positions" not in legacy_doc
    assert WalletEvidence.from_document(legacy_doc).margin_positions is None

    with pytest.raises(ValueError, match="margin_positions"):
        WalletEvidence.from_document(legacy_doc | {"margin_positions": "bad"})

    async with residual_fixture.repo.session() as session:
        legacy_snap = WalletSnapshot(datetime.now(UTC), ACCOUNT_A, ev_legacy)
        decision = await verify_below_min_margin_close(
            session,
            MarginResidualCheckInput(
                wallet_id=residual_fixture.wallet_id,
                client_id="cid-legacy",
                terms=WalletOrderTerms(_PAIR, "buy", "market", Decimal("0.00003"), None, 2, True),
                snapshot=legacy_snap,
                sibling_reservations=(),
            ),
        )
        assert decision.reason == LIVE_MARGIN_RESIDUAL_STALE_SNAPSHOT

        cash_decision = await verify_below_min_margin_close(
            session,
            MarginResidualCheckInput(
                wallet_id=residual_fixture.wallet_id,
                client_id="cid-cash",
                terms=WalletOrderTerms(
                    _PAIR, "buy", "market", Decimal("0.00003"), None, None, False
                ),
                snapshot=legacy_snap,
                sibling_reservations=(),
            ),
        )
        assert cash_decision.outcome == "not_applicable"

        session.add(
            Control(
                transport="system",
                direction="internal",
                message_type="margin-residual-close-incident",
                outcome="refused",
                detail="bad",
                payload="not-json",
                session_id="s",
                sequence_id=99,
                timestamp=datetime.now(UTC),
                known_to=KNOWN_TO_MAX,
            )
        )
        session.add(
            Control(
                transport="system",
                direction="internal",
                message_type="margin-residual-close-incident",
                outcome="refused",
                detail="list",
                payload="[]",
                session_id="s",
                sequence_id=100,
                timestamp=datetime.now(UTC),
                known_to=KNOWN_TO_MAX,
            )
        )
        session.add(
            Control(
                transport="system",
                direction="internal",
                message_type="margin-residual-close-incident",
                outcome="refused",
                detail="other",
                payload='{"wallet_public_id":"other-wallet","instrument":"ETH-EUR"}',
                session_id="s",
                sequence_id=101,
                timestamp=datetime.now(UTC),
                known_to=KNOWN_TO_MAX,
            )
        )
        await session.commit()
        assert await list_margin_residual_incidents(session, residual_fixture.wallet_id) == []

    bad_repo = MagicMock()
    bad_repo.session.side_effect = RuntimeError("db down")
    await persist_margin_residual_incident(
        bad_repo,
        MarginResidualIncident(
            wallet_public_id=residual_fixture.wallet_id,
            exchange="kraken",
            instrument=_PAIR,
            side="buy",
            requested_quantity="0.00003",
            reason=LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH,
            detail="test",
            outcome="refused",
        ),
    )

    assert callable(claim_wallet_send)
    assert isinstance(
        WalletSendRequest(
            "c", WalletOrderTerms(_PAIR, "buy", "market", Decimal("1"), None, 2, True)
        ),
        WalletSendRequest,
    )


@pytest.mark.asyncio
async def test_margin_residual_close_catalog_and_ownership_branches(
    residual_fixture: _MarginResidualFixture,
) -> None:
    """Fail closed across missing catalog specs, unknown instruments, and empty ownership.

    Given: Symbols without specs, zero ``min_order_size``, unknown pairs, and empty positions.
    When: ``load_margin_residual_limits``, ``verify_below_min_margin_close``, and
        ``load_margin_residual_ownership`` run.
    Then: Invalid catalog rows return None, explicit unknown-pair requests refuse, and empty
        position lists return empty ownership.
    """
    assert _positive_decimal(None) is None
    assert _positive_decimal(True) is None
    assert _positive_decimal("not-a-decimal") is None
    assert _positive_decimal(0) is None
    assert _positive_decimal("0.01") == Decimal("0.01")

    now = datetime.now(UTC)
    other_sym = str(uuid7())
    zero_sym = str(uuid7())
    other_inst = str(uuid7())
    zero_spec_inst = str(uuid7())
    async with residual_fixture.repo.session() as session:
        session.add_all(
            [
                Symbol(
                    public_id=other_sym,
                    native_symbol="ETH-EUR",
                    base="ETH",
                    quote="EUR",
                    asset_type="crypto",
                    created_at=now,
                    session_id="seed",
                    sequence_id=30,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                ),
                Symbol(
                    public_id=zero_sym,
                    native_symbol="SOL-EUR",
                    base="SOL",
                    quote="EUR",
                    asset_type="crypto",
                    created_at=now,
                    session_id="seed",
                    sequence_id=34,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                ),
                Instrument(
                    public_id=other_inst,
                    symbol_public_id=other_sym,
                    exchange="kraken",
                    session_id="seed",
                    sequence_id=31,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                ),
                Instrument(
                    public_id=zero_spec_inst,
                    symbol_public_id=zero_sym,
                    exchange="kraken",
                    session_id="seed",
                    sequence_id=32,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                ),
                InstrumentSpec(
                    public_id=str(uuid7()),
                    instrument_public_id=zero_spec_inst,
                    min_order_size=0.0,
                    lot_size=0.01,
                    tick_size=0.1,
                    session_id="seed",
                    sequence_id=33,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                ),
            ]
        )
        await session.commit()

        assert await load_margin_residual_limits(session, other_inst) is None
        assert await load_margin_residual_limits(session, zero_spec_inst) is None

        unknown_snap = WalletSnapshot(now, ACCOUNT_A, WalletEvidence({}, {}, (), {}, (), ()))
        unknown_decision = await verify_below_min_margin_close(
            session,
            MarginResidualCheckInput(
                wallet_id=residual_fixture.wallet_id,
                client_id="cid-unknown-sym",
                terms=WalletOrderTerms("DOGE-EUR", "buy", "market", Decimal("1"), None, 2, True),
                snapshot=unknown_snap,
                sibling_reservations=(),
                explicit_below_min=True,
            ),
        )
        assert unknown_decision.outcome == "refused"

        empty_owner = await load_margin_residual_ownership(
            session, residual_fixture.wallet_id, residual_fixture.instrument_id, _PAIR, ()
        )
        assert empty_owner.owned_order_ids == frozenset()


@pytest.mark.asyncio
async def test_margin_residual_close_mismatch_and_callback_branches(
    residual_fixture: _MarginResidualFixture,
) -> None:
    """Reject mismatched local orders/commands and isolate failing incident callbacks.

    Given: Spot orders, leverage-mismatched commands, missing commands, empty payloads, and a
        raising incident callback.
    When: Ownership lookup, incident listing, and callback signaling run.
    Then: Mismatched rows are never treated as owned and callback errors never propagate.
    """
    now = datetime.now(UTC)
    cid_spot = str(uuid7())
    cid_bad_cmd = str(uuid7())
    async with residual_fixture.repo.session() as session:
        session.add_all(
            [
                Order(
                    public_id=str(uuid7()),
                    instrument_public_id=residual_fixture.instrument_id,
                    mode="live",
                    wallet_public_id=residual_fixture.wallet_id,
                    client_order_id=cid_spot,
                    exchange_order_id="O-SPOT",
                    created_at=now,
                    side="sell",
                    order_type="market",
                    size=0.00003,
                    filled_size=0.00003,
                    status="closed",
                    leverage=None,
                    reduce_only=False,
                    session_id="seed",
                    sequence_id=40,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                ),
                Order(
                    public_id=str(uuid7()),
                    instrument_public_id=residual_fixture.instrument_id,
                    mode="live",
                    wallet_public_id=residual_fixture.wallet_id,
                    client_order_id=cid_bad_cmd,
                    exchange_order_id="O-BAD-CMD",
                    created_at=now,
                    side="sell",
                    order_type="market",
                    size=0.00003,
                    filled_size=0.00003,
                    status="closed",
                    leverage=2,
                    reduce_only=False,
                    session_id="seed",
                    sequence_id=41,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                ),
                TradeCommand(
                    public_id=str(uuid7()),
                    command_type="create",
                    shard_key=f"kraken:{_PAIR}:live:{residual_fixture.wallet_id[:12]}",
                    wallet_public_id=residual_fixture.wallet_id,
                    exchange="kraken",
                    instrument=_PAIR,
                    mode="live",
                    strategy_id="manual",
                    client_order_id=cid_bad_cmd,
                    venue_client_id=cid_bad_cmd,
                    side="sell",
                    order_type="market",
                    quantity=0.00003,
                    price=None,
                    leverage=3,
                    reduce_only=False,
                    status="filled",
                    created_at=now,
                    exchange_order_id="O-BAD-CMD",
                    origin="live",
                    session_id="seed",
                    sequence_id=42,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                ),
                Order(
                    public_id=str(uuid7()),
                    instrument_public_id=residual_fixture.instrument_id,
                    mode="live",
                    wallet_public_id=residual_fixture.wallet_id,
                    client_order_id=str(uuid7()),
                    exchange_order_id="O-NOCMD",
                    created_at=now,
                    side="sell",
                    order_type="market",
                    size=0.00003,
                    filled_size=0.00003,
                    status="closed",
                    leverage=2,
                    reduce_only=False,
                    session_id="seed",
                    sequence_id=43,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                ),
                Control(
                    transport="system",
                    direction="internal",
                    message_type="margin-residual-close-incident",
                    outcome="refused",
                    detail="empty",
                    payload="",
                    session_id="seed",
                    sequence_id=44,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                ),
                Control(
                    transport="system",
                    direction="internal",
                    message_type="margin-residual-close-incident",
                    outcome="refused",
                    detail="other-inst",
                    payload=(
                        f'{{"wallet_public_id":"{residual_fixture.wallet_id}",'
                        '"instrument":"BTC-EUR"}'
                    ),
                    session_id="seed",
                    sequence_id=45,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                ),
            ]
        )
        await session.commit()

        mismatched = await load_margin_residual_ownership(
            session,
            residual_fixture.wallet_id,
            residual_fixture.instrument_id,
            _PAIR,
            (
                MarginOpenPosition("P1", "O-SPOT", _PAIR, "sell", Decimal("0.00003"), Decimal("0")),
                MarginOpenPosition(
                    "P2", "O-BAD-CMD", _PAIR, "sell", Decimal("0.00003"), Decimal("0")
                ),
                MarginOpenPosition(
                    "P3", "O-NOCMD", _PAIR, "sell", Decimal("0.00003"), Decimal("0")
                ),
            ),
        )
        assert mismatched.owned_order_ids == frozenset()
        assert (
            await list_margin_residual_incidents(
                session, residual_fixture.wallet_id, instrument="ETH-EUR"
            )
            == []
        )

    def _boom(_incident: MarginResidualIncident) -> None:
        """Raise inside incident callback to verify isolation."""
        raise RuntimeError("callback failure")

    faulty_gate = KrakenWalletAdmission(
        residual_fixture.repo,
        residual_fixture.client,
        residual_fixture.credential,
        on_margin_residual_incident=_boom,
    )
    sample_incident = MarginResidualIncident(
        wallet_public_id=residual_fixture.wallet_id,
        exchange="kraken",
        instrument=_PAIR,
        side="buy",
        requested_quantity="0.00003",
        reason=LIVE_MARGIN_RESIDUAL_VENUE_REJECTED,
        detail="test",
        outcome="venue_rejected",
    )
    faulty_gate._signal_margin_residual_incident(sample_incident)
    silent_gate = KrakenWalletAdmission(
        residual_fixture.repo,
        residual_fixture.client,
        residual_fixture.credential,
    )
    silent_gate._signal_margin_residual_incident(sample_incident)
    req = residual_fixture.close_request(OrderSideEnum.BUY, 0.00003)
    assert KrakenWalletAdmission._is_below_min_venue_rejection(
        req,
        WalletSendClaim(deadline=now, close_remaining_margin=False),
        ccxt.InvalidOrder("EOrder:Order minimum not met"),
    )
    assert not KrakenWalletAdmission._is_below_min_venue_rejection(
        req,
        WalletSendClaim(deadline=now, close_remaining_margin=False),
        ccxt.InvalidOrder("other error"),
    )


@pytest.mark.asyncio
async def test_claim_enforces_reserved_opening_pin_and_rejects_corrupt_pin(
    residual_fixture: _MarginResidualFixture,
) -> None:
    """Reject claim if opening order changes from A to B or reservation pin is missing/corrupt.

    Given: A below-minimum close reserved against opening order ``O-LOT-A`` that is replaced
        by an identical-size opening order ``O-LOT-B`` before send claim, plus reservations with
        missing or non-dict ``below_min_margin_pin``.
    When: ``KrakenWalletAdmission.submit`` and ``claim_wallet_send_with_plan`` run.
    Then: Lot-swap claim refuses with ``position_mismatch`` without sending, missing pin refuses
        with ``position_mismatch``, and corrupt pin fails decoding with ``ValueError``.
    """
    await residual_fixture.seed_open_margin_position(
        side="sell", qty=0.00003, opening_txid="O-LOT-A"
    )
    residual_fixture.venue.positions = {"P-A": _pos("sell", "0.00003", "O-LOT-A")}
    await residual_fixture.gate().refresh()

    req = residual_fixture.close_request(OrderSideEnum.BUY, 0.00003)
    await insert_wallet_admitted_command(residual_fixture.repo, residual_fixture.command_row(req))

    await residual_fixture.seed_open_margin_position(
        side="sell", qty=0.00003, opening_txid="O-LOT-B"
    )
    residual_fixture.venue.positions = {"P-B": _pos("sell", "0.00003", "O-LOT-B")}
    with pytest.raises(LiveSubmitRefusalError) as exc_info:
        await residual_fixture.gate().submit(req)
    assert exc_info.value.refusal_reason == LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH
    assert residual_fixture.venue.create_order.await_count == 0

    async with residual_fixture.repo.session() as session:
        res_row = await session.get(
            LiveWalletReservation, (residual_fixture.wallet_id, req.client_order_id)
        )
        assert res_row is not None
        stripped = {k: v for k, v in res_row.intent.items() if k != "below_min_margin_pin"}
        await session.execute(
            update(LiveWalletReservation)
            .where(
                LiveWalletReservation.wallet_id == residual_fixture.wallet_id,
                LiveWalletReservation.client_id == req.client_order_id,
            )
            .values(intent=stripped)
        )
        await session.commit()

    async with residual_fixture.repo.session() as session:
        store = LiveWalletStore(session, residual_fixture.wallet_id)
        snap = await store.last_snapshot()
        assert snap is not None
        with pytest.raises(LiveSubmitRefusalError) as missing_pin_exc:
            await claim_wallet_send_with_plan(
                residual_fixture.repo,
                store,
                WalletSendRequest(
                    req.client_order_id,
                    WalletOrderTerms(_PAIR, "buy", "market", Decimal("0.00003"), None, 2, True),
                ),
                snap,
                venue_volume_zero_supported=True,
            )
        assert missing_pin_exc.value.refusal_reason == LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH

    async with residual_fixture.repo.session() as session:
        await session.execute(
            update(LiveWalletReservation)
            .where(
                LiveWalletReservation.wallet_id == residual_fixture.wallet_id,
                LiveWalletReservation.client_id == req.client_order_id,
            )
            .values(intent=stripped | {"below_min_margin_pin": "corrupt"})
        )
        await session.commit()

    async with residual_fixture.repo.session() as session:
        with pytest.raises(ValueError, match="below_min_margin_pin"):
            await LiveWalletStore(session, residual_fixture.wallet_id).reservations()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("reserve_minimum", "claim_minimum"),
    [(0.00002, 0.00005), (0.00005, 0.00002)],
    ids=["ordinary-becomes-residual", "residual-becomes-ordinary"],
)
async def test_claim_cannot_switch_reserved_close_mode(
    residual_fixture: _MarginResidualFixture, reserve_minimum: float, claim_minimum: float
) -> None:
    """Reject changes to the reserved close mode when venue limits move.

    Given: A reserved close and a new pair minimum that changes its residual eligibility.
    When: Dispatch observes the current opening lot and tries to claim the send.
    Then: Neither switching send mode can commit a started fact, and the owner is paged.
    """
    await residual_fixture.seed_open_margin_position(side="sell", opening_txid="O-BEFORE")
    residual_fixture.venue.positions = {"P1": _pos("sell", "0.00003", "O-BEFORE")}
    await residual_fixture.gate().refresh()
    request = residual_fixture.close_request(OrderSideEnum.BUY)
    async with residual_fixture.repo.session() as session:
        await session.execute(update(InstrumentSpec).values(min_order_size=reserve_minimum))
        await session.commit()
    await insert_wallet_admitted_command(
        residual_fixture.repo, residual_fixture.command_row(request)
    )
    await residual_fixture.seed_open_margin_position(side="sell", opening_txid="O-AFTER")
    residual_fixture.venue.positions = {"P2": _pos("sell", "0.00003", "O-AFTER")}
    async with residual_fixture.repo.session() as session:
        await session.execute(update(InstrumentSpec).values(min_order_size=claim_minimum))
        await session.commit()

    with pytest.raises(LiveSubmitRefusalError) as refusal:
        await residual_fixture.gate().submit(request)

    assert refusal.value.refusal_reason == LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH
    residual_fixture.venue.create_order.assert_not_awaited()
    async with residual_fixture.repo.session() as session:
        assert not await LiveWalletStore(session, residual_fixture.wallet_id).has_send_claim(
            request.client_order_id
        )
        incidents = await list_margin_residual_incidents(session, residual_fixture.wallet_id)
        assert [incident["reason"] for incident in incidents] == [
            LIVE_MARGIN_RESIDUAL_POSITION_MISMATCH
        ]
    assert len(residual_fixture.incidents) == 1
    assert residual_fixture.incidents[0].control_public_id is not None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("amount", "reason"),
    [
        (0.00003, LIVE_MARGIN_RESIDUAL_OUTSTANDING_EXIT),
        (0.00005, LIVE_WALLET_EXPOSURE_UNVERIFIABLE),
    ],
    ids=["residual-barrier", "ordinary-claimability"],
)
async def test_claim_refuses_candidate_already_working_on_pair(
    residual_fixture: _MarginResidualFixture, amount: float, reason: str
) -> None:
    """Refuse a new send when its own client ID appears in the fresh venue read.

    Given: A reserved close and an opposite-side working order bearing its ID.
    When: The send fence observes the working order for the first time.
    Then: Its acceptance is recorded, no new send is claimed, and a residual refusal is paged.
    """
    await residual_fixture.seed_open_margin_position(side="sell", qty=amount)
    residual_fixture.venue.positions = {"P1": _pos("sell", str(amount), "O-OPEN-1")}
    await residual_fixture.gate().refresh()
    request = residual_fixture.close_request(OrderSideEnum.BUY, amount)
    await insert_wallet_admitted_command(
        residual_fixture.repo, residual_fixture.command_row(request)
    )
    exchange_id = residual_fixture.venue.accept(
        replace(request, side=OrderSideEnum.SELL, reduce_only=False)
    )

    with pytest.raises(LiveSubmitRefusalError) as refusal:
        await residual_fixture.gate().submit(request)

    assert refusal.value.refusal_reason == reason
    residual_fixture.venue.create_order.assert_not_awaited()
    async with residual_fixture.repo.session() as session:
        store = LiveWalletStore(session, residual_fixture.wallet_id)
        assert not await store.has_send_claim(request.client_order_id)
        accepted = await session.get(
            LiveWalletReservationFact,
            (residual_fixture.wallet_id, request.client_order_id, "accepted"),
        )
        assert accepted is not None
        assert accepted.detail is not None and accepted.detail["exchange_id"] == exchange_id
    if reason == LIVE_MARGIN_RESIDUAL_OUTSTANDING_EXIT:
        assert len(residual_fixture.incidents) == 1
        assert residual_fixture.incidents[0].control_public_id is not None


@pytest.mark.asyncio
async def test_market_close_meeting_base_minimum_sends_despite_low_candle(
    residual_fixture: _MarginResidualFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep normal market admission independent of a cached notional estimate.

    Given: A market close that meets the base minimum, and a low candle whose estimated
        notional misses the quote minimum even though the executable price clears it.
    When: A client without zero-volume support reserves and submits the close.
    Then: The venue receives the full explicit quantity and no residual page is created.
    """
    amount = 0.00005
    await residual_fixture.seed_open_margin_position(side="sell", qty=amount)
    residual_fixture.venue.positions = {"P1": _pos("sell", str(amount), "O-OPEN-1")}
    async with residual_fixture.repo.session() as session:
        await session.execute(update(InstrumentOrderCapability).values(min_notional=4.05))
        await session.commit()
        mark = await _load_fresh_mark_price(
            session, residual_fixture.instrument_id, datetime.now(UTC)
        )
    assert mark is not None
    assert Decimal(str(amount)) * mark < Decimal("4.05") < Decimal(str(amount)) * Decimal(82000)
    monkeypatch.setattr(residual_fixture.client, "supports_below_min_margin_volume_zero", False)
    await residual_fixture.gate().refresh()
    request = residual_fixture.close_request(OrderSideEnum.BUY, amount)

    await insert_wallet_admitted_command(
        residual_fixture.repo, residual_fixture.command_row(request)
    )
    await residual_fixture.gate().submit(request)

    assert residual_fixture.venue.sent().amount == amount
    assert not residual_fixture.venue.sent().close_remaining_margin
    assert residual_fixture.incidents == []


@pytest.mark.asyncio
async def test_post_only_limit_and_missing_wire_capability_block_before_started_claim(
    residual_fixture: _MarginResidualFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Carry post_only through WalletOrderTerms and require inseparable reader + wire capability.

    Given: A below-minimum ``post_only=True`` limit close and a client with ``OpenPositions``
        reader enabled but ``supports_below_min_margin_volume_zero`` disabled.
    When: Admission and claim run.
    Then: ``post_only=True`` roundtrips through ``WalletOrderTerms`` and is refused with
        ``order_type_unsupported``; lacking wire capability refuses claim with
        ``capability_unavailable`` BEFORE committing any ``started`` reservation fact.
    """
    post_terms = WalletOrderTerms(
        _PAIR, "buy", "limit", Decimal("0.00003"), Decimal("80000"), 2, True, post_only=True
    )
    assert WalletOrderTerms.from_document(post_terms.document()) == post_terms
    assert post_terms.covers(post_terms) is True
    assert (
        post_terms.covers(
            WalletOrderTerms(_PAIR, "buy", "limit", Decimal("0.00003"), Decimal("80000"), 2, True)
        )
        is False
    )

    await residual_fixture.seed_open_margin_position(
        side="sell", qty=0.00003, opening_txid="O-SHORT-1"
    )
    residual_fixture.venue.positions = {"P1": _pos("sell", "0.00003", "O-SHORT-1")}
    await residual_fixture.gate().refresh()

    post_req = residual_fixture.close_request(
        OrderSideEnum.BUY,
        0.00003,
        order_type=ExchangeOrderTypeEnum.LIMIT,
        price=80000.0,
        post_only=True,
    )
    with pytest.raises(CapsViolationError) as post_exc:
        await insert_wallet_admitted_command(
            residual_fixture.repo, residual_fixture.command_row(post_req)
        )
    assert post_exc.value.cap_type == LIVE_MARGIN_RESIDUAL_ORDER_TYPE_UNSUPPORTED

    market_req = residual_fixture.close_request(OrderSideEnum.BUY, 0.00003)
    await insert_wallet_admitted_command(
        residual_fixture.repo, residual_fixture.command_row(market_req)
    )
    monkeypatch.setattr(
        residual_fixture.client, "supports_below_min_margin_volume_zero", False, raising=False
    )
    with pytest.raises(LiveSubmitRefusalError) as cap_exc:
        await residual_fixture.gate().submit(market_req)
    assert cap_exc.value.refusal_reason == LIVE_MARGIN_RESIDUAL_CAPABILITY_UNAVAILABLE
    assert residual_fixture.venue.create_order.await_count == 0
    async with residual_fixture.repo.session() as session:
        started = await session.get(
            LiveWalletReservationFact,
            (residual_fixture.wallet_id, market_req.client_order_id, "started"),
        )
        assert started is None


@pytest.mark.asyncio
async def test_prefilter_skips_shard_replay_and_market_min_notional_uses_candle_mark(
    residual_fixture: _MarginResidualFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Short-circuit above-min closes before shard replay and resolve mark_price for min_notional.

    Given: An above-minimum leveraged close and a market close meeting ``min_order_size`` but
        falling strictly below ``min_notional`` at the fresh 1m candle mark.
    When: ``verify_below_min_margin_close`` runs on both, plus stale/missing candle mark reads.
    Then: Above-min returns ``not_applicable`` without invoking guard or shard-financing reads,
        market min-notional evaluates against the fresh 1m candle and approves, and missing or
        stale candles safely return None.
    """
    await residual_fixture.seed_open_margin_position(
        side="sell", qty=0.00005, opening_txid="O-NOTIONAL-1"
    )
    residual_fixture.venue.positions = {"P1": _pos("sell", "0.00005", "O-NOTIONAL-1")}
    await residual_fixture.gate().refresh()

    guard_spy = AsyncMock(side_effect=AssertionError("must not run on above-min close"))
    shard_spy = AsyncMock(side_effect=AssertionError("must not run on above-min close"))
    monkeypatch.setattr(
        "snapper.application.trade.margin_residual_close.has_other_open_guard", guard_spy
    )
    monkeypatch.setattr(
        "snapper.application.trade.margin_residual_close.shard_pool_financing_state", shard_spy
    )
    async with residual_fixture.repo.session() as session:
        snap = await LiveWalletStore(session, residual_fixture.wallet_id).last_snapshot()
        assert snap is not None
        normal = await verify_below_min_margin_close(
            session,
            MarginResidualCheckInput(
                wallet_id=residual_fixture.wallet_id,
                client_id="cid-normal",
                terms=WalletOrderTerms(_PAIR, "buy", "market", Decimal("0.00010"), None, 2, True),
                snapshot=snap,
                sibling_reservations=(),
            ),
        )
        assert normal.outcome == "not_applicable"
        assert guard_spy.await_count == 0
        assert shard_spy.await_count == 0

    monkeypatch.undo()
    async with residual_fixture.repo.session() as session:
        await session.execute(
            update(InstrumentOrderCapability)
            .where(InstrumentOrderCapability.instrument_public_id == residual_fixture.instrument_id)
            .values(min_notional=10.0)
        )
        await session.commit()
        snap = await LiveWalletStore(session, residual_fixture.wallet_id).last_snapshot()
        assert snap is not None
        notional_res = await verify_below_min_margin_close(
            session,
            MarginResidualCheckInput(
                wallet_id=residual_fixture.wallet_id,
                client_id="cid-min-notional",
                terms=WalletOrderTerms(_PAIR, "buy", "market", Decimal("0.00005"), None, 2, True),
                snapshot=snap,
                sibling_reservations=(),
                explicit_below_min=True,
            ),
        )
        assert notional_res.outcome == "approved"
        assert notional_res.use_venue_volume_zero is True
        assert (
            await _load_fresh_mark_price(
                session, residual_fixture.instrument_id, datetime.now(UTC) + timedelta(hours=1)
            )
            is None
        )
        assert await _load_fresh_mark_price(session, str(uuid7()), datetime.now(UTC)) is None


@pytest.mark.asyncio
async def test_strategy_engine_entry_point_persists_durable_incident_post_rollback(
    residual_fixture: _MarginResidualFixture,
) -> None:
    """Persist durable residual incident after rollback on StrategyEngineService entry path.

    Given: Two opening margin positions on BTC-EUR and a ``StrategyEngineService`` submitting
        a below-minimum reduce-only close through ``_insert_owned_wallet_command``.
    When: Wallet admission refuses and rolls back the command transaction.
    Then: ``CapsViolationError`` is raised, a durable ``Control`` incident survives rollback,
        and non-residual refusals do not create residual incidents.
    """
    await residual_fixture.seed_open_margin_position(
        side="sell", qty=0.00003, opening_txid="O-SHORT-1"
    )
    residual_fixture.venue.positions = {
        "P1": _pos("sell", "0.00001", "O-SHORT-1"),
        "P2": _pos("sell", "0.00002", "O-FOREIGN-2"),
    }
    await residual_fixture.gate().refresh()

    engine = TradingEngineService.__new__(TradingEngineService)
    engine._ownership = None
    req = residual_fixture.close_request(OrderSideEnum.BUY, 0.00003)
    row = residual_fixture.command_row(req)
    with pytest.raises(CapsViolationError) as exc_info:
        await engine._insert_owned_wallet_command(residual_fixture.repo, row)
    assert exc_info.value.cap_type == LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS

    async with residual_fixture.repo.session() as session:
        incidents = await list_margin_residual_incidents(
            session, residual_fixture.wallet_id, instrument=_PAIR
        )
    assert len(incidents) == 1
    assert incidents[0]["reason"] == LIVE_MARGIN_RESIDUAL_MULTIPLE_POSITIONS

    non_residual = await persist_margin_residual_refusal_if_applicable(
        residual_fixture.repo, row, LiveSubmitRefusalError("other_refusal")
    )
    assert non_residual is None
