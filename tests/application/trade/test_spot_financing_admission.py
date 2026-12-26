"""Tests for live Kraken Spot cash/margin financing conflict admission (#708)."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.trade import live_wallet_admission
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.application.trade.spot_financing_admission import SpotFinancingContext
from snapper.application.trade.spot_financing_admission import _load_projections
from snapper.application.trade.spot_financing_admission import require_spot_financing_admission
from snapper.config.credentials import CredentialVersion
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.core.live_order_risk import LIVE_SUBMIT_REFUSAL_CODES
from snapper.core.live_wallet_risk import LIVE_SPOT_FINANCING_CONFLICT
from snapper.core.live_wallet_risk import LIVE_WALLET_DEFAULTS
from snapper.core.live_wallet_risk import LIVE_WALLET_EXPOSURE_UNVERIFIABLE
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletReservation
from snapper.core.live_wallet_risk import WalletTerminal
from snapper.core.live_wallet_risk import WalletVenueOrder
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import LiveWalletReservation
from snapper.data.models import Order
from snapper.data.models import Position
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.order_resolution_admission import REFUSAL_CODE
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from tests.helpers.kraken_account import KrakenAccount
from tests.helpers.kraken_account import margin_position
from tests.helpers.kraken_account import raw_order
from tests.helpers.live_halt import add_rows
from tests.helpers.live_loss import seed_loss_anchor

_PAIR = "BTC-EUR"
_OTHER_PAIR = "ETH-EUR"


@dataclass(frozen=True)
class _Harness:
    """Isolated SQLite wallet harness backed by the real admission and Kraken adapter."""

    repository: SQLAlchemyRepository
    credential: CredentialVersion
    venue: KrakenAccount
    client: KrakenExchangeClient
    instrument_id: str
    other_instrument_id: str

    @property
    def wallet_id(self) -> str:
        """Return the active live wallet public ID."""
        return self.credential.wallet_public_id

    def gate(self) -> KrakenWalletAdmission:
        """Build a KrakenWalletAdmission bound to this wallet."""
        return KrakenWalletAdmission(self.repository, self.client, self.credential)

    def request(
        self,
        amount: float = 0.1,
        *,
        side: OrderSideEnum = OrderSideEnum.BUY,
        leverage: int | None = None,
        reduce_only: bool = False,
        symbol: str = _PAIR,
    ) -> ExchangeOrderRequest:
        """Build a valid limit order request for this live wallet."""
        return ExchangeOrderRequest(
            symbol,
            side,
            ExchangeOrderTypeEnum.LIMIT,
            amount,
            str(uuid7()),
            price=100.0,
            wallet_public_id=self.wallet_id,
            leverage=leverage,
            reduce_only=reduce_only,
        )

    def command_row(self, request: ExchangeOrderRequest) -> TradeCommandInsertRow:
        """Build a live Kraken TradeCommand insert row matching ``request``."""
        now = datetime.now(UTC)
        return {
            "command_type": "create",
            "shard_key": f"kraken.{request.symbol}.live",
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
            "status": "created",
            "created_at": now,
            "session_id": str(uuid7()),
            "sequence_id": 1,
            "timestamp": now,
            "wallet_public_id": self.wallet_id,
            "user_public_id": str(uuid7()),
        }

    async def admit(self, request: ExchangeOrderRequest) -> str:
        """Insert a command through live wallet admission and return its public ID."""
        _, command_id = await insert_wallet_admitted_command(
            self.repository, self.command_row(request)
        )
        return command_id

    async def observe(
        self,
        held: str = "0",
        *,
        long: str = "0",
        short: str = "0",
        open_orders: dict[str, object] | None = None,
    ) -> None:
        """Refresh the live wallet snapshot with controlled balances and open orders."""
        self.venue.balances = {"XXBT": held, "XETH": "0", "ZEUR": "500"}
        self.venue.positions = {
            side: margin_position(side, qty)
            for side, qty in (("buy", long), ("sell", short))
            if Decimal(qty)
        }
        self.venue.open = dict(open_orders or {})
        await self.gate().refresh()


def _clock() -> dict[str, object]:
    """Return fresh temporal metadata fields for seeded ORM rows."""
    return {"session_id": str(uuid7()), "sequence_id": 1, "timestamp": datetime.now(UTC)}


def _trade_command(
    wallet_id: str,
    client_order_id: str,
    *,
    leverage: int | None = None,
    **overrides: Any,
) -> TradeCommand:
    """Build a persisted TradeCommand row."""
    now = datetime.now(UTC)
    exchange = str(overrides.pop("exchange", "kraken"))
    instrument = str(overrides.pop("instrument", _PAIR))
    mode = str(overrides.pop("mode", "live"))
    command_public_id = str(overrides.pop("command_public_id", None) or uuid7())
    defaults: dict[str, Any] = {
        "public_id": command_public_id,
        "command_type": "create",
        "shard_key": f"{exchange}.{instrument}.{mode}",
        "wallet_public_id": wallet_id,
        "exchange": exchange,
        "instrument": instrument,
        "mode": mode,
        "strategy_id": "manual",
        "client_order_id": client_order_id,
        "venue_client_id": client_order_id,
        "side": "buy",
        "order_type": "limit",
        "quantity": 0.1,
        "price": 100.0,
        "leverage": leverage,
        "status": "filled",
        "origin": "live",
        "created_at": now,
    }
    return TradeCommand(**(defaults | overrides), **_clock())


def _fill_event(
    wallet_id: str,
    client_order_id: str | None,
    **overrides: Any,
) -> VenueEvent:
    """Build a persisted live Kraken fill_observed VenueEvent."""
    now = datetime.now(UTC)
    instrument = str(overrides.pop("instrument", _PAIR))
    defaults: dict[str, Any] = {
        "event_type": "fill_observed",
        "shard_key": f"kraken.{instrument}.live",
        "wallet_public_id": wallet_id,
        "command_public_id": None,
        "exchange": "kraken",
        "instrument": instrument,
        "mode": "live",
        "client_order_id": client_order_id,
        "side": "buy",
        "status": "filled",
        "fill_price": 100.0,
        "fill_size": 0.1,
        "fee": 0.0,
        "fee_asset": "EUR",
        "exec_id": None,
        "trade_id": None,
        "venue_timestamp": now,
        "received_at": now,
    }
    return VenueEvent(**(defaults | overrides), **_clock())


def _order_row(
    wallet_id: str,
    instrument_id: str,
    client_order_id: str | None,
    *,
    leverage: int | None = None,
    **overrides: Any,
) -> Order:
    """Build a persisted Order row."""
    now = datetime.now(UTC)
    defaults: dict[str, Any] = {
        "instrument_public_id": instrument_id,
        "mode": "live",
        "wallet_public_id": wallet_id,
        "client_order_id": client_order_id,
        "created_at": now,
        "side": "buy",
        "order_type": "limit",
        "price": 100.0,
        "size": 0.1,
        "status": "filled",
        "leverage": leverage,
    }
    return Order(**(defaults | overrides), **_clock())


def _position_row(
    wallet_id: str,
    instrument_id: str,
    quantity: float,
    *,
    source_venue_event_id: int | None = None,
) -> Position:
    """Build a persisted live Position row."""
    return Position(
        wallet_public_id=wallet_id,
        instrument_public_id=instrument_id,
        mode="live",
        quantity=quantity,
        realized_pnl=0.0,
        source_venue_event_id=source_venue_event_id,
        **_clock(),
    )


def _checkpoint_row(
    wallet_id: str,
    position_qty: float,
    *,
    last_venue_event_id: int | None = None,
    instrument: str = _PAIR,
) -> TradeProjectionCheckpoint:
    """Build a persisted TradeProjectionCheckpoint row."""
    now = datetime.now(UTC)
    return TradeProjectionCheckpoint(
        shard_key=f"kraken.{instrument}.live",
        wallet_public_id=wallet_id,
        position_qty=position_qty,
        cash=1000.0,
        peak_equity=1000.0,
        last_venue_event_id=last_venue_event_id,
        checkpoint_at=now,
        **_clock(),
    )


def _untimed_admission_timeout(_seconds: float) -> asyncio.Timeout:
    """Keep financing-policy assertions independent of SQLite scheduling delays."""
    return asyncio.timeout(None)


@pytest.fixture
async def harness(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Harness]:
    """Create a fresh SQLite DB with one live Kraken wallet, two pairs, and loss anchor."""
    monkeypatch.setattr(
        live_wallet_admission, "asyncio", SimpleNamespace(timeout=_untimed_admission_timeout)
    )
    url = f"sqlite+aiosqlite:///{(tmp_path / 'financing.db').as_posix()}"
    repo = SQLAlchemyRepository(url)
    try:
        await repo.create_all()
        now = datetime.now(UTC)
        clock = {"session_id": str(uuid7()), "sequence_id": 1, "timestamp": now}
        wallet_id, cred_id = str(uuid7()), str(uuid7())
        btc_sym, btc_inst = str(uuid7()), str(uuid7())
        eth_sym, eth_inst = str(uuid7()), str(uuid7())
        async with repo.session() as session:
            session.add_all(
                (
                    Wallet(public_id=wallet_id, label="spot-wallet", is_paper=False, **clock),
                    WalletCredential(
                        public_id=cred_id,
                        wallet_public_id=wallet_id,
                        exchange="kraken",
                        credential_type="api_key_secret",
                        encrypted_payload="fixture",
                        **clock,
                    ),
                    Symbol(
                        public_id=btc_sym,
                        native_symbol=_PAIR,
                        base="BTC",
                        quote="EUR",
                        created_at=now,
                        **clock,
                    ),
                    Instrument(
                        public_id=btc_inst, symbol_public_id=btc_sym, exchange="kraken", **clock
                    ),
                    Candle(
                        instrument_public_id=btc_inst,
                        open_at=now - timedelta(minutes=1),
                        timeframe="1m",
                        open=100.0,
                        high=100.0,
                        low=100.0,
                        close=100.0,
                        volume=1.0,
                        **clock,
                    ),
                    Symbol(
                        public_id=eth_sym,
                        native_symbol=_OTHER_PAIR,
                        base="ETH",
                        quote="EUR",
                        created_at=now,
                        **clock,
                    ),
                    Instrument(
                        public_id=eth_inst, symbol_public_id=eth_sym, exchange="kraken", **clock
                    ),
                    Candle(
                        instrument_public_id=eth_inst,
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
        credential = CredentialVersion(cred_id, wallet_id, "kraken", "api_key_secret", now)
        venue = KrakenAccount()
        client = venue.client(monkeypatch)
        await seed_loss_anchor(repo, wallet_id)
        item = _Harness(repo, credential, venue, client, btc_inst, eth_inst)
        await item.observe()
        yield item
    finally:
        await repo.engine.dispose()


def test_spot_financing_refusal_code_is_registered() -> None:
    """The stable financing refusal code is part of LIVE_SUBMIT_REFUSAL_CODES.

    Given: The shared live submit refusal code registry.
    When: Membership of ``LIVE_SPOT_FINANCING_CONFLICT`` is checked.
    Then: The code is registered so every live surface maps it consistently.
    """
    assert LIVE_SPOT_FINANCING_CONFLICT == "live_spot_financing_conflict"
    assert LIVE_SPOT_FINANCING_CONFLICT in LIVE_SUBMIT_REFUSAL_CODES


@pytest.mark.halt_read_bound
async def test_wallet_admission_deadline_refuses_without_persisting(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify that an expired wallet admission rolls back the transaction.

    Given: A command for a live wallet with current evidence in SQLite.
    When: The five-second admission deadline expires at its first suspension.
    Then: Admission reports unverifiable exposure and commits neither a command nor a reservation.
    """

    def expire_immediately(seconds: float) -> asyncio.Timeout:
        """Verify the production deadline and trigger its real cancellation path."""
        assert seconds == 5
        return asyncio.timeout(0)

    monkeypatch.setattr(
        live_wallet_admission, "asyncio", SimpleNamespace(timeout=expire_immediately)
    )
    request = harness.request()
    with pytest.raises(CapsViolationError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE) as refusal:
        await harness.admit(request)

    reason = refusal.value.__cause__
    assert isinstance(reason, LiveSubmitRefusalError)
    assert isinstance(reason.__cause__, TimeoutError)
    async with harness.repository.session() as session:
        committed_command = await session.scalar(
            select(TradeCommand).where(TradeCommand.client_order_id == request.client_order_id)
        )
        assert committed_command is None
        assert (await session.scalars(select(LiveWalletReservation))).all() == []


@pytest.mark.parametrize(
    ("sold", "held", "refused"),
    [
        pytest.param(0.00099999, "0.00000001", False, id="one-step"),
        pytest.param(0.00099998, "0.00000002", True, id="two-steps"),
    ],
)
async def test_cash_remainder_blocks_leverage_only_above_one_step(
    harness: _Harness, sold: float, held: str, refused: bool
) -> None:
    """One venue step of cash dust doesn't block a leveraged order; two steps do.

    Given: A Kraken Spot shard left with one or two steps of cash BTC.
    When: A leveraged order is admitted and sent.
    Then: One step lets it reach the venue. Two steps refuse it with
        ``live_spot_financing_conflict`` without a reservation or a venue call.
    """
    await add_rows(
        harness.repository,
        _trade_command(harness.wallet_id, "cash-buy-1", leverage=None, quantity=0.001),
        _trade_command(harness.wallet_id, "cash-sell-1", leverage=None, side="sell", quantity=sold),
        _fill_event(
            harness.wallet_id, "cash-buy-1", side="buy", fill_size=0.001, exec_id="exec-buy-1"
        ),
        _fill_event(
            harness.wallet_id, "cash-sell-1", side="sell", fill_size=sold, exec_id="exec-sell-1"
        ),
    )
    await harness.observe(held=held)
    leveraged = harness.request(0.1, leverage=2)

    if refused:
        with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await harness.admit(leveraged)
        harness.venue.create_order.assert_not_awaited()
        async with harness.repository.session() as session:
            assert (await session.scalars(select(LiveWalletReservation))).all() == []
        return
    await harness.admit(leveraged)
    await harness.gate().submit(leveraged)
    assert harness.venue.sent().client_order_id == leveraged.client_order_id


async def test_cash_order_adds_to_its_own_dust(harness: _Harness) -> None:
    """Cash dust accepts another cash order.

    Given: A Kraken Spot shard left with one step of cash BTC.
    When: A cash buy is admitted and sent.
    Then: It reaches the venue.
    """
    await add_rows(
        harness.repository,
        _trade_command(harness.wallet_id, "cash-dust", leverage=None, quantity=1e-8),
        _fill_event(
            harness.wallet_id, "cash-dust", side="buy", fill_size=1e-8, exec_id="exec-dust"
        ),
    )
    await harness.observe(held="0.00000001")
    cash_buy = harness.request(0.1, leverage=None)
    await harness.admit(cash_buy)
    await harness.gate().submit(cash_buy)
    assert harness.venue.sent().client_order_id == cash_buy.client_order_id


async def test_margin_position_opened_over_cash_dust_is_not_a_conflict(
    harness: _Harness,
) -> None:
    """The replay books a margin fill after cash dust like the trader does.

    Given: One step of cash BTC followed by a margin short fill.
    When: A cash buy and then a leveraged reduce-only cover are proposed.
    Then: The shard is a proven margin short: the cash buy is refused and the
        cover reaches the venue.
    """
    await add_rows(
        harness.repository,
        _trade_command(harness.wallet_id, "cash-dust", leverage=None, quantity=1e-8),
        _trade_command(harness.wallet_id, "margin-short", leverage=2, side="sell", quantity=0.2),
        _fill_event(
            harness.wallet_id, "cash-dust", side="buy", fill_size=1e-8, exec_id="exec-dust"
        ),
        _fill_event(
            harness.wallet_id, "margin-short", side="sell", fill_size=0.2, exec_id="exec-short"
        ),
    )
    await harness.observe(short="0.2")
    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(harness.request(0.1, side=OrderSideEnum.BUY, leverage=None))
    cover = harness.request(0.2, side=OrderSideEnum.BUY, leverage=2, reduce_only=True)
    await harness.admit(cover)
    await harness.gate().submit(cover)
    assert harness.venue.sent().client_order_id == cover.client_order_id


async def test_send_claim_refuses_when_cash_dust_lands_after_admission(harness: _Harness) -> None:
    """A leveraged order reserved on a flat shard is still blocked before venue send.

    Given: A leveraged order reserved while the shard was flat, followed by a
        cash dust fill arriving before the executor claims the send.
    When: The executor calls ``KrakenWalletAdmission.submit``.
    Then: The send claim refuses with ``live_spot_financing_conflict`` and never
        invokes Kraken's ``create_order``.
    """
    leveraged = harness.request(0.1, leverage=2)
    await harness.admit(leveraged)

    await add_rows(
        harness.repository,
        _trade_command(harness.wallet_id, "late-cash-dust", leverage=None, quantity=0.00001),
        _fill_event(
            harness.wallet_id,
            "late-cash-dust",
            side="buy",
            fill_size=0.00001,
            exec_id="exec-late-dust",
        ),
    )

    with pytest.raises(LiveSubmitRefusalError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.gate().submit(leveraged)
    harness.venue.create_order.assert_not_awaited()


async def test_margin_short_refuses_cash_buy_and_allows_leveraged_cover(
    harness: _Harness,
) -> None:
    """An open margin short blocks cash orders while admitting leveraged covers.

    Given: A Kraken Spot shard holding a proven margin short (-0.2 BTC).
    When: A cash buy is proposed, then a leveraged reduce-only cover buy is
        submitted.
    Then: The cash buy is refused with ``live_spot_financing_conflict`` before
        any venue call, while the leveraged cover is admitted and sent.
    """
    await add_rows(
        harness.repository,
        _trade_command(harness.wallet_id, "margin-short-1", leverage=2, side="sell", quantity=0.2),
        _fill_event(
            harness.wallet_id,
            "margin-short-1",
            side="sell",
            fill_size=0.2,
            exec_id="exec-short-1",
        ),
    )
    await harness.observe(short="0.2")

    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(harness.request(0.1, side=OrderSideEnum.BUY, leverage=None))
    harness.venue.create_order.assert_not_awaited()

    cover = harness.request(0.2, side=OrderSideEnum.BUY, leverage=2, reduce_only=True)
    await harness.admit(cover)
    await harness.gate().submit(cover)
    assert harness.venue.sent().client_order_id == cover.client_order_id


async def test_flat_shard_with_open_cash_order_refuses_leveraged_order(
    harness: _Harness,
) -> None:
    """An open cash order on a flat shard blocks leveraged admission, and the reverse.

    Given: A flat shard with an open cash order reservation.
    When: A leveraged order is submitted, and then in a separate scenario a
        cash order is submitted alongside an open leveraged reservation.
    Then: Each opposite-financing order is refused with
        ``live_spot_financing_conflict``, while a second same-financing order
        passes this check and waits only for the unresolved first order.
    """
    open_cash = harness.request(0.1, leverage=None)
    await harness.admit(open_cash)

    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(harness.request(0.1, leverage=2))
    harness.venue.create_order.assert_not_awaited()

    second_cash = harness.request(0.05, leverage=None)
    with pytest.raises(CapsViolationError, match=REFUSAL_CODE):
        await harness.admit(second_cash)


async def test_flat_shard_with_open_margin_order_refuses_cash_order(harness: _Harness) -> None:
    """An open leveraged order on a flat shard blocks cash admission.

    Given: A flat shard with an open leveraged order reservation.
    When: A cash order is submitted, followed by a second leveraged order.
    Then: The cash order is refused with ``live_spot_financing_conflict`` and
        the second leveraged order passes this check and waits only for the
        unresolved first order.
    """
    await harness.admit(harness.request(0.1, leverage=2))

    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(harness.request(0.1, leverage=None))
    harness.venue.create_order.assert_not_awaited()

    with pytest.raises(CapsViolationError, match=REFUSAL_CODE):
        await harness.admit(harness.request(0.05, leverage=3))


async def test_flat_shard_without_open_orders_accepts_cash_and_leveraged(
    harness: _Harness,
) -> None:
    """A flat shard with no open orders accepts cash or leveraged orders.

    Given: A shard that completed and flattened a cash cycle, plus an active
        cash position on a different pair (``ETH-EUR``) on the same wallet.
    When: A leveraged order is submitted on the flat ``BTC-EUR`` shard, and a
        cash order is submitted on another flat shard.
    Then: Both are accepted cleanly and reach Kraken.
    """
    await add_rows(
        harness.repository,
        _trade_command(harness.wallet_id, "closed-buy", leverage=None, quantity=0.1),
        _trade_command(harness.wallet_id, "closed-sell", leverage=None, side="sell", quantity=0.1),
        _fill_event(harness.wallet_id, "closed-buy", side="buy", fill_size=0.1, exec_id="e1"),
        _fill_event(harness.wallet_id, "closed-sell", side="sell", fill_size=0.1, exec_id="e2"),
        _trade_command(
            harness.wallet_id, "eth-cash", leverage=None, quantity=0.1, instrument=_OTHER_PAIR
        ),
        _fill_event(
            harness.wallet_id,
            "eth-cash",
            side="buy",
            fill_size=0.1,
            exec_id="e-eth",
            instrument=_OTHER_PAIR,
        ),
    )

    leveraged = harness.request(0.1, leverage=2)
    await harness.admit(leveraged)
    await harness.gate().submit(leveraged)
    assert harness.venue.sent().client_order_id == leveraged.client_order_id

    await harness.observe()
    other_cash = harness.request(0.1, leverage=None, symbol=_OTHER_PAIR)
    await harness.admit(other_cash)


async def test_flat_shard_accepts_cash_order_directly(harness: _Harness) -> None:
    """A brand-new flat shard accepts a cash order and sends it to Kraken.

    Given: A flat shard with no fills, positions, or open orders.
    When: A cash buy order is admitted and submitted.
    Then: It is admitted and reaches Kraken.
    """
    cash = harness.request(0.1, leverage=None)
    await harness.admit(cash)
    await harness.gate().submit(cash)
    assert harness.venue.sent().client_order_id == cash.client_order_id


async def test_concurrent_cash_and_leveraged_admissions_serialize_on_flat_shard(
    harness: _Harness,
) -> None:
    """Racing cash and leveraged admissions never both commit on one flat shard.

    Given: A flat shard with no open orders.
    When: A cash order and a leveraged order race concurrently through
        ``insert_wallet_admitted_command``.
    Then: Exactly one commits and the other fails with
        ``live_spot_financing_conflict``.
    """
    results = await asyncio.gather(
        harness.admit(harness.request(0.1, leverage=None)),
        harness.admit(harness.request(0.1, leverage=2)),
        return_exceptions=True,
    )
    successes = [item for item in results if isinstance(item, str)]
    failures = [item for item in results if isinstance(item, CapsViolationError)]
    assert len(successes) == 1
    assert len(failures) == 1
    assert failures[0].cap_type == LIVE_SPOT_FINANCING_CONFLICT


async def test_open_db_commands_orders_and_venue_orders_all_block_opposite_financing(
    harness: _Harness,
) -> None:
    """Unreserved open TradeCommand, open Order, and open venue orders count too.

    Given: A flat shard carrying, in turn, a foreign open venue cash order, an
        unreserved open cash ``TradeCommand``, and an unreserved open cash
        ``Order``.
    When: A leveraged order is submitted in each state.
    Then: Every case refuses with ``live_spot_financing_conflict`` before any
        venue call.
    """
    foreign_cash = harness.request(0.1, leverage=None)
    await harness.observe(open_orders={"FOREIGN-1": raw_order(foreign_cash) | {"cl_ord_id": None}})
    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(harness.request(0.1, leverage=2))

    await harness.observe()
    await add_rows(
        harness.repository,
        _trade_command(harness.wallet_id, "legacy-open-cmd", leverage=None, status="dispatched"),
    )
    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(harness.request(0.1, leverage=2))

    async with harness.repository.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.client_order_id == "legacy-open-cmd")
            .values(status="cancelled")
        )
        await session.commit()

    await add_rows(
        harness.repository,
        _order_row(harness.wallet_id, harness.instrument_id, None, leverage=None, status="open"),
    )
    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(harness.request(0.1, leverage=2))
    harness.venue.create_order.assert_not_awaited()


async def test_unknown_and_conflicting_pool_financing_refuse_both_modes(
    harness: _Harness,
) -> None:
    """Unknown or conflicting fill provenance refuses both cash and leveraged orders.

    Given: A fill with no order/command witness (``unknown`` financing).
    When: Both a cash order and a leveraged order are proposed.
    Then: Both are refused with ``live_spot_financing_conflict``.
    """
    await add_rows(
        harness.repository,
        _fill_event(harness.wallet_id, None, side="buy", fill_size=0.05, exec_id="exec-anon"),
    )
    for leverage in (None, 2):
        with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await harness.admit(harness.request(0.1, leverage=leverage))


async def test_conflicting_order_and_command_witnesses_refuse_both_modes(
    harness: _Harness,
) -> None:
    """Disagreeing Order and TradeCommand leverage witnesses fail closed.

    Given: A fill whose ``TradeCommand`` says cash and whose ``Order`` says
        margin.
    When: Cash and leveraged orders are submitted.
    Then: Both are refused with ``live_spot_financing_conflict``.
    """
    await add_rows(
        harness.repository,
        _trade_command(harness.wallet_id, "clash-1", leverage=None),
        _order_row(harness.wallet_id, harness.instrument_id, "clash-1", leverage=2),
        _fill_event(harness.wallet_id, "clash-1", side="buy", fill_size=0.1, exec_id="exec-clash"),
    )
    for leverage in (None, 2):
        with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await harness.admit(harness.request(0.1, leverage=leverage))


async def test_command_derived_fill_witness_and_dedup_and_lagging_projection(
    harness: _Harness,
) -> None:
    """Command-derived fills, redeliveries, and lagging projections resolve accurately.

    Given: A cash buy fill carrying only ``command_public_id`` (no
        ``client_order_id``), a redelivered duplicate fill, an id-less closing
        cash sell with a duplicate fallback row, and a lagging ``Position``
        row whose watermark precedes the closing sell.
    When: A leveraged order is submitted after the closing fill flattened the
        shard.
    Then: The command-derived witness resolves cleanly, duplicates are ignored,
        the lagging position does not stale-block the flattened shard, and the
        leveraged order is admitted.
    """
    buy_cmd_id = str(uuid7())
    sell_time = datetime.now(UTC)
    buy_time = sell_time - timedelta(seconds=1)
    await add_rows(
        harness.repository,
        _trade_command(
            harness.wallet_id,
            "cmd-derived-buy",
            leverage=None,
            command_public_id=buy_cmd_id,
        ),
        _order_row(harness.wallet_id, harness.instrument_id, "cmd-derived-buy", leverage=None),
        _trade_command(harness.wallet_id, "idless-sell", leverage=None, side="sell"),
        _fill_event(
            harness.wallet_id,
            None,
            side="buy",
            fill_size=0.1,
            exec_id="exec-cd-1",
            command_public_id=buy_cmd_id,
            venue_timestamp=buy_time,
        ),
        _fill_event(
            harness.wallet_id,
            None,
            side="buy",
            fill_size=0.1,
            exec_id="exec-cd-1",
            command_public_id=buy_cmd_id,
            venue_timestamp=buy_time,
        ),
        _fill_event(
            harness.wallet_id, "idless-sell", side="sell", fill_size=0.1, venue_timestamp=sell_time
        ),
        _fill_event(
            harness.wallet_id, "idless-sell", side="sell", fill_size=0.1, venue_timestamp=sell_time
        ),
    )
    async with harness.repository.session() as session:
        first_id = int(
            (await session.scalars(select(VenueEvent.id).order_by(VenueEvent.id))).first() or 0
        )
    await add_rows(
        harness.repository,
        _position_row(
            harness.wallet_id, harness.instrument_id, 0.1, source_venue_event_id=first_id
        ),
        _checkpoint_row(harness.wallet_id, 0.0, last_venue_event_id=first_id + 100),
    )

    await harness.admit(harness.request(0.1, leverage=2))


async def test_reservation_edge_cases_and_direct_helper_branches(harness: _Harness) -> None:
    """Exercise reservation filtering, candidate validation, and instrument lookup guards.

    Given: Direct calls to ``require_spot_financing_admission`` covering
        malformed leverage, self-exclusion, unrelated pairs, cleanly cancelled
        zero-fill reservations, contradicted zero-fill reservations, unsettled
        filled reservations, and missing/duplicate Kraken catalog rows.
    When: Each edge condition is evaluated under a live wallet store.
    Then: Every invalid or conflicting case raises the expected
        ``LiveSubmitRefusalError`` and benign reservations are ignored.
    """
    now = datetime.now(UTC)
    cash_terms = WalletOrderTerms(_PAIR, "buy", "limit", Decimal("0.1"), Decimal("100"), None)
    margin_terms = WalletOrderTerms(_PAIR, "buy", "limit", Decimal("0.1"), Decimal("100"), 2)
    other_terms = WalletOrderTerms(
        _OTHER_PAIR, "buy", "limit", Decimal("0.1"), Decimal("100"), None
    )
    bad_terms = replace(cash_terms, leverage=0)
    empty_evidence = WalletEvidence({}, {}, ())

    cancelled_zero = WalletReservation(
        "cancel-zero", cash_terms, Decimal("10"), terminal=WalletTerminal(now, Decimal("0"))
    )
    unsettled_fill = WalletReservation(
        "filled-cash", cash_terms, Decimal("10"), terminal=WalletTerminal(now, Decimal("0.1"))
    )
    other_pair_res = WalletReservation("other-pair", other_terms, Decimal("10"))
    self_res = WalletReservation("self-id", cash_terms, Decimal("10"))

    async with harness.repository.session() as session:
        store = await LiveWalletStore.open(session, harness.wallet_id)

        with pytest.raises(LiveSubmitRefusalError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await require_spot_financing_admission(
                store, "bad-lev", bad_terms, SpotFinancingContext([], empty_evidence)
            )

        await require_spot_financing_admission(
            store,
            "self-id",
            margin_terms,
            SpotFinancingContext([self_res, other_pair_res, cancelled_zero], empty_evidence),
        )

        with pytest.raises(LiveSubmitRefusalError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await require_spot_financing_admission(
                store,
                "cand-1",
                margin_terms,
                SpotFinancingContext(
                    [cancelled_zero], empty_evidence, contradicted_ids=frozenset({"cancel-zero"})
                ),
            )

        with pytest.raises(LiveSubmitRefusalError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await require_spot_financing_admission(
                store,
                "cand-2",
                margin_terms,
                SpotFinancingContext([unsettled_fill], empty_evidence),
            )

        venue_self = WalletVenueOrder("self-id", cash_terms, Decimal("0"), "EX-SELF")
        venue_other = WalletVenueOrder("other", other_terms, Decimal("0"), "EX-OTHER")
        await require_spot_financing_admission(
            store,
            "self-id",
            margin_terms,
            SpotFinancingContext([], WalletEvidence({}, {}, (venue_self, venue_other))),
        )

        missing_symbol = WalletOrderTerms("DOGE-EUR", "buy", "limit", Decimal("1"), Decimal("1"), 2)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_WALLET_EXPOSURE_UNVERIFIABLE):
            await require_spot_financing_admission(
                store, "missing-sym", missing_symbol, SpotFinancingContext([], empty_evidence)
            )


async def test_projection_only_pool_states_without_fills(harness: _Harness) -> None:
    """Projection-only shards handle margin short, unknown positive, and conflicts.

    Given: No durable ``VenueEvent`` fills on the shard, varying ``Position``
        and ``TradeProjectionCheckpoint`` rows.
    When: Cash and leveraged orders are evaluated directly.
    Then: A negative short allows leveraged cover and refuses cash; an
        unattributed positive balance refuses both; disagreeing, duplicate, or
        non-finite projections fail closed and refuse both.
    """
    cash = WalletOrderTerms(_PAIR, "buy", "limit", Decimal("0.1"), Decimal("100"), None)
    margin = WalletOrderTerms(_PAIR, "buy", "limit", Decimal("0.1"), Decimal("100"), 2)
    ctx = SpotFinancingContext([], WalletEvidence({}, {}, ()))

    await add_rows(
        harness.repository, _position_row(harness.wallet_id, harness.instrument_id, -0.2)
    )
    async with harness.repository.session() as session:
        store = await LiveWalletStore.open(session, harness.wallet_id)
        await require_spot_financing_admission(store, "m-ok", margin, ctx)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await require_spot_financing_admission(store, "c-no", cash, ctx)

    await add_rows(harness.repository, _checkpoint_row(harness.wallet_id, 0.2))
    async with harness.repository.session() as session:
        store = await LiveWalletStore.open(session, harness.wallet_id)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await require_spot_financing_admission(store, "m-disagree", margin, ctx)

    async with harness.repository.session() as session:
        await session.execute(
            update(Position)
            .where(Position.wallet_public_id == harness.wallet_id)
            .values(quantity=0.05)
        )
        await session.execute(
            update(TradeProjectionCheckpoint)
            .where(TradeProjectionCheckpoint.wallet_public_id == harness.wallet_id)
            .values(position_qty=0.05)
        )
        await session.commit()
    async with harness.repository.session() as session:
        store = await LiveWalletStore.open(session, harness.wallet_id)
        for terms in (cash, margin):
            with pytest.raises(LiveSubmitRefusalError, match=LIVE_SPOT_FINANCING_CONFLICT):
                await require_spot_financing_admission(store, "pos-unk", terms, ctx)

    async with harness.repository.session() as session:
        await session.execute(
            update(Position)
            .where(Position.wallet_public_id == harness.wallet_id)
            .values(quantity=float("inf"))
        )
        await session.commit()
    async with harness.repository.session() as session:
        store = await LiveWalletStore.open(session, harness.wallet_id)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await require_spot_financing_admission(store, "inf-pos", margin, ctx)

    async with harness.repository.session() as session:
        await session.execute(
            update(Position)
            .where(Position.wallet_public_id == harness.wallet_id)
            .values(quantity=0.0)
        )
        await session.execute(
            update(TradeProjectionCheckpoint)
            .where(TradeProjectionCheckpoint.wallet_public_id == harness.wallet_id)
            .values(position_qty=float("inf"))
        )
        await session.commit()
    async with harness.repository.session() as session:
        store = await LiveWalletStore.open(session, harness.wallet_id)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await require_spot_financing_admission(store, "inf-cp", margin, ctx)


async def test_duplicate_projections_and_up_to_date_projection_contradictions(
    harness: _Harness,
) -> None:
    """Duplicate projections or up-to-date contradictions against fills fail closed.

    Given: Fills that replay flat or long, paired with up-to-date projections
        holding unexplained inventory, opposite direction, or duplicate rows.
    When: Orders are admitted against each faulted state.
    Then: Every case raises ``live_spot_financing_conflict``.
    """
    margin = WalletOrderTerms(_PAIR, "buy", "limit", Decimal("0.1"), Decimal("100"), 2)
    cash = WalletOrderTerms(_PAIR, "buy", "limit", Decimal("0.1"), Decimal("100"), None)
    ctx = SpotFinancingContext([], WalletEvidence({}, {}, ()))

    await add_rows(
        harness.repository,
        _trade_command(harness.wallet_id, "c-buy", leverage=None, quantity=0.1),
        _fill_event(harness.wallet_id, "c-buy", side="buy", fill_size=0.1, exec_id="ex-1"),
    )
    async with harness.repository.session() as session:
        fill_id = int((await session.scalars(select(VenueEvent.id))).one())

    await add_rows(
        harness.repository,
        _position_row(harness.wallet_id, harness.instrument_id, 0.1, source_venue_event_id=fill_id),
    )
    async with harness.repository.session() as session:
        store = await LiveWalletStore.open(session, harness.wallet_id)
        await require_spot_financing_admission(store, "same-sign-ok", cash, ctx)

    async with harness.repository.session() as session:
        await session.execute(
            update(Position)
            .where(Position.wallet_public_id == harness.wallet_id)
            .values(quantity=-0.1, source_venue_event_id=fill_id)
        )
        await session.commit()
    async with harness.repository.session() as session:
        store = await LiveWalletStore.open(session, harness.wallet_id)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await require_spot_financing_admission(store, "sign-mismatch", cash, ctx)

    await add_rows(
        harness.repository,
        _trade_command(harness.wallet_id, "c-sell", leverage=None, side="sell", quantity=0.1),
        _fill_event(harness.wallet_id, "c-sell", side="sell", fill_size=0.1, exec_id="ex-2"),
    )
    async with harness.repository.session() as session:
        max_id = int(
            (await session.scalars(select(VenueEvent.id).order_by(VenueEvent.id))).all()[-1]
        )
        await session.execute(
            update(Position)
            .where(Position.wallet_public_id == harness.wallet_id)
            .values(quantity=0.1, source_venue_event_id=max_id)
        )
        await session.commit()
    async with harness.repository.session() as session:
        store = await LiveWalletStore.open(session, harness.wallet_id)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await require_spot_financing_admission(store, "flat-mismatch", margin, ctx)

    dup_session = MagicMock()
    dup_pos = MagicMock()
    dup_pos.all.return_value = [
        _position_row(harness.wallet_id, harness.instrument_id, 0.1),
        _position_row(harness.wallet_id, harness.instrument_id, 0.2),
    ]
    empty_cp = MagicMock()
    empty_cp.all.return_value = []
    dup_session.scalars = AsyncMock(side_effect=[dup_pos, empty_cp])
    assert (
        await _load_projections(dup_session, harness.wallet_id, harness.instrument_id, _PAIR)
        is None
    )


@pytest.mark.parametrize(
    "scenario",
    [
        "missing_client_witness",
        "missing_command_witness",
        "empty_command_client_id",
        "foreign_scope_witness",
        "two_commands_same_client",
        "order_only_with_explicit_command_id",
        "malformed_fill_side",
        "mixed_fills",
    ],
)
async def test_fill_witness_and_replay_fault_matrix(
    harness: _Harness,
    scenario: str,
) -> None:
    """Every witness resolution fault and malformed or mixed fill fails closed.

    Given: A shard seeded with one specific fill-witness or replay anomaly.
    When: A cash order is evaluated against the shard.
    Then: Admission refuses with ``live_spot_financing_conflict``.
    """
    if scenario == "missing_client_witness":
        await add_rows(
            harness.repository,
            _fill_event(harness.wallet_id, "unknown-cid", side="buy", fill_size=0.1, exec_id="e1"),
        )
    elif scenario == "missing_command_witness":
        await add_rows(
            harness.repository,
            _fill_event(
                harness.wallet_id,
                None,
                side="buy",
                fill_size=0.1,
                exec_id="e1",
                command_public_id=str(uuid7()),
            ),
        )
    elif scenario == "empty_command_client_id":
        cmd_id = str(uuid7())
        await add_rows(
            harness.repository,
            _trade_command(harness.wallet_id, "", leverage=None, command_public_id=cmd_id),
            _fill_event(
                harness.wallet_id,
                None,
                side="buy",
                fill_size=0.1,
                exec_id="e1",
                command_public_id=cmd_id,
            ),
        )
    elif scenario == "foreign_scope_witness":
        await add_rows(
            harness.repository,
            _trade_command(harness.wallet_id, "foreign-1", leverage=None, instrument=_OTHER_PAIR),
            _fill_event(harness.wallet_id, "foreign-1", side="buy", fill_size=0.1, exec_id="e1"),
        )
    elif scenario == "two_commands_same_client":
        await add_rows(
            harness.repository,
            _trade_command(harness.wallet_id, "dup-cmd", leverage=None),
            _trade_command(harness.wallet_id, "dup-cmd", leverage=None),
            _fill_event(harness.wallet_id, "dup-cmd", side="buy", fill_size=0.1, exec_id="e1"),
        )
    elif scenario == "order_only_with_explicit_command_id":
        await add_rows(
            harness.repository,
            _order_row(harness.wallet_id, harness.instrument_id, "ord-only", leverage=None),
            _fill_event(
                harness.wallet_id,
                "ord-only",
                side="buy",
                fill_size=0.1,
                exec_id="e1",
                command_public_id=str(uuid7()),
            ),
        )
    elif scenario == "malformed_fill_side":
        await add_rows(
            harness.repository,
            _trade_command(harness.wallet_id, "bad-fill", leverage=None),
            _fill_event(harness.wallet_id, "bad-fill", side="invalid", fill_size=0.1, exec_id="e1"),
        )
    elif scenario == "mixed_fills":
        await add_rows(
            harness.repository,
            _trade_command(harness.wallet_id, "mix-cash", leverage=None),
            _trade_command(harness.wallet_id, "mix-margin", leverage=2, side="sell"),
            _fill_event(harness.wallet_id, "mix-cash", side="buy", fill_size=0.1, exec_id="e1"),
            _fill_event(harness.wallet_id, "mix-margin", side="sell", fill_size=0.05, exec_id="e2"),
        )

    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(harness.request(0.1, leverage=None))


async def test_other_wallet_cash_pool_does_not_block_flat_shard(harness: _Harness) -> None:
    """Cash inventory on a different wallet never blocks a flat shard on this wallet.

    Given: Another wallet holding an open cash BTC-EUR position and open cash
        order while the target wallet's BTC-EUR shard is flat.
    When: A leveraged order is submitted for the target wallet.
    Then: The leveraged order is admitted and reaches Kraken.
    """
    other_wallet = str(uuid7())
    await add_rows(
        harness.repository,
        _trade_command(other_wallet, "other-wallet-buy", leverage=None, status="filled"),
        _trade_command(other_wallet, "other-wallet-open", leverage=None, status="dispatched"),
        _fill_event(other_wallet, "other-wallet-buy", side="buy", fill_size=0.5, exec_id="ow-1"),
        _position_row(other_wallet, harness.instrument_id, 0.5),
    )

    leveraged = harness.request(0.1, leverage=2)
    await harness.admit(leveraged)
    await harness.gate().submit(leveraged)
    assert harness.venue.sent().client_order_id == leveraged.client_order_id


async def test_cash_long_exit_passes_beside_open_leveraged_order_while_oversize_and_buy_refuse(
    harness: _Harness,
) -> None:
    """Proven cash sells pass beside an unrelated leveraged order; new exposure still fails.

    Given: A Kraken Spot shard holding a proven 0.2 BTC cash long and a manual
        leveraged buy resting open on the same pair at Kraken.
    When: An oversized cash sell (0.25), an opening cash buy (0.05), a partial
        cash sell (0.15), a second oversized cash sell (0.1), and a final
        fitting cash sell (0.05) are proposed and sent.
    Then: The oversized sell, the opening buy, and the over-claimed second sell
        are refused with ``live_spot_financing_conflict``, while the fitting
        cash sells pass both reservation and send claim and reach Kraken.
    """
    await add_rows(
        harness.repository,
        _trade_command(harness.wallet_id, "cash-long-open", leverage=None, quantity=0.2),
        _fill_event(
            harness.wallet_id, "cash-long-open", side="buy", fill_size=0.2, exec_id="exec-cl-1"
        ),
    )
    manual_margin = harness.request(0.1, side=OrderSideEnum.BUY, leverage=2)
    await harness.observe(
        held="0.2",
        open_orders={"MANUAL-MARGIN": raw_order(manual_margin) | {"cl_ord_id": None}},
    )

    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(harness.request(0.25, side=OrderSideEnum.SELL, leverage=None))
    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(harness.request(0.05, side=OrderSideEnum.BUY, leverage=None))

    first_exit = harness.request(0.15, side=OrderSideEnum.SELL, leverage=None)
    await harness.admit(first_exit)
    await harness.gate().submit(first_exit)
    assert harness.venue.sent().client_order_id == first_exit.client_order_id

    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(harness.request(0.1, side=OrderSideEnum.SELL, leverage=None))

    second_exit = harness.request(0.05, side=OrderSideEnum.SELL, leverage=None)
    await harness.admit(second_exit)
    await harness.gate().submit(second_exit)
    assert harness.venue.sent().client_order_id == second_exit.client_order_id


async def test_margin_short_reduce_only_cover_passes_beside_open_cash_order(
    harness: _Harness,
) -> None:
    """Proven reduce-only leveraged covers pass beside an unrelated open cash order.

    Given: A Kraken Spot shard holding a proven -0.2 BTC margin short and an
        open cash buy resting on the same pair at Kraken.
    When: An oversized reduce-only cover (0.25), a non-reduce-only leveraged
        buy (0.2), an opening leveraged sell (0.1), and a fitting reduce-only
        cover (0.2) are proposed and sent.
    Then: The oversized cover, non-reduce-only buy, and opening sell are
        refused with ``live_spot_financing_conflict``, while the fitting
        reduce-only cover passes both reservation and send claim and reaches
        Kraken.
    """
    await add_rows(
        harness.repository,
        _trade_command(
            harness.wallet_id, "margin-short-open", leverage=2, side="sell", quantity=0.2
        ),
        _fill_event(
            harness.wallet_id,
            "margin-short-open",
            side="sell",
            fill_size=0.2,
            exec_id="exec-ms-1",
        ),
    )
    manual_cash = harness.request(0.1, side=OrderSideEnum.BUY, leverage=None)
    await harness.observe(
        short="0.2",
        open_orders={"MANUAL-CASH": raw_order(manual_cash) | {"cl_ord_id": None}},
    )

    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(
            harness.request(0.25, side=OrderSideEnum.BUY, leverage=2, reduce_only=True)
        )
    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(
            harness.request(0.2, side=OrderSideEnum.BUY, leverage=2, reduce_only=False)
        )
    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(
            harness.request(0.1, side=OrderSideEnum.SELL, leverage=2, reduce_only=False)
        )

    cover = harness.request(0.2, side=OrderSideEnum.BUY, leverage=2, reduce_only=True)
    await harness.admit(cover)
    await harness.gate().submit(cover)
    assert harness.venue.sent().client_order_id == cover.client_order_id


async def test_unreserved_venue_exit_counts_against_proven_reduction_without_double_counting(
    harness: _Harness,
) -> None:
    """Unreserved foreign venue exits reduce remaining room while reserved orders count once.

    Given: A proven 0.2 BTC cash long with a resting leveraged order, one
        reserved cash sell of 0.1 echoed on the venue, and one unreserved
        foreign cash sell of 0.05 on the venue.
    When: A cash sell of 0.06 (exceeding the 0.05 left) and a cash sell of 0.05
        are evaluated directly.
    Then: The 0.06 sell is refused because 0.15 is already claimed, while the
        0.05 sell passes without double-counting the reserved 0.1 order.
    """
    await add_rows(
        harness.repository,
        _trade_command(harness.wallet_id, "cash-long-2", leverage=None, quantity=0.2),
        _fill_event(
            harness.wallet_id, "cash-long-2", side="buy", fill_size=0.2, exec_id="exec-cl-2"
        ),
    )
    reserved_sell = harness.request(0.1, side=OrderSideEnum.SELL, leverage=None)
    await harness.observe(held="0.2")
    await harness.admit(reserved_sell)
    await harness.gate().submit(reserved_sell)

    foreign_sell = harness.request(0.05, side=OrderSideEnum.SELL, leverage=None)
    foreign_margin = harness.request(0.1, side=OrderSideEnum.BUY, leverage=2)
    await harness.observe(
        held="0.2",
        open_orders={
            "RES-SELL": raw_order(reserved_sell),
            "FOR-SELL": raw_order(foreign_sell) | {"cl_ord_id": None},
            "FOR-MARGIN": raw_order(foreign_margin) | {"cl_ord_id": None},
        },
    )

    with pytest.raises(CapsViolationError, match=LIVE_SPOT_FINANCING_CONFLICT):
        await harness.admit(harness.request(0.06, side=OrderSideEnum.SELL, leverage=None))

    final_exit = harness.request(0.05, side=OrderSideEnum.SELL, leverage=None)
    await harness.admit(final_exit)
    await harness.gate().submit(final_exit)
    assert harness.venue.sent().client_order_id == final_exit.client_order_id


async def test_wallet_aware_checkpoint_shard_keys_are_enforced(harness: _Harness) -> None:
    """Wallet-aware checkpoint shard keys participate in contradiction and duplicate checks.

    Given: Flat fills on ``BTC-EUR`` alongside a wallet-aware checkpoint on
        ``ETH-EUR`` (ignored), then a contradicting wallet-aware checkpoint
        ``kraken.BTC-EUR.live.w0123456789ab``, and finally both legacy and
        wallet-aware checkpoints for ``BTC-EUR`` simultaneously.
    When: Orders are admitted at each step.
    Then: The unrelated pair's wallet-aware checkpoint does not block admission,
        while both the contradicting wallet-aware checkpoint and duplicate
        legacy+wallet-aware checkpoints refuse with
        ``live_spot_financing_conflict``.
    """
    wallet_short = "0123456789ab"
    await add_rows(
        harness.repository,
        _trade_command(harness.wallet_id, "wa-buy", leverage=None, quantity=0.1),
        _trade_command(harness.wallet_id, "wa-sell", leverage=None, side="sell", quantity=0.1),
        _fill_event(harness.wallet_id, "wa-buy", side="buy", fill_size=0.1, exec_id="wa-1"),
        _fill_event(harness.wallet_id, "wa-sell", side="sell", fill_size=0.1, exec_id="wa-2"),
    )
    async with harness.repository.session() as session:
        max_id = int(
            (await session.scalars(select(VenueEvent.id).order_by(VenueEvent.id))).all()[-1]
        )

    other_cp = _checkpoint_row(
        harness.wallet_id, 0.5, last_venue_event_id=max_id, instrument=_OTHER_PAIR
    )
    other_cp.shard_key = f"kraken.{_OTHER_PAIR}.live.w{wallet_short}"
    await add_rows(harness.repository, other_cp)

    ctx = SpotFinancingContext([], WalletEvidence({}, {}, ()))
    margin = WalletOrderTerms(_PAIR, "buy", "limit", Decimal("0.1"), Decimal("100"), 2)
    async with harness.repository.session() as session:
        store = await LiveWalletStore.open(session, harness.wallet_id)
        await require_spot_financing_admission(store, "other-pair-wa-ok", margin, ctx)

    btc_wa_cp = _checkpoint_row(harness.wallet_id, 0.1, last_venue_event_id=max_id)
    btc_wa_cp.shard_key = f"kraken.{_PAIR}.live.w{wallet_short}"
    await add_rows(harness.repository, btc_wa_cp)
    async with harness.repository.session() as session:
        store = await LiveWalletStore.open(session, harness.wallet_id)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await require_spot_financing_admission(store, "wa-contradiction", margin, ctx)

    async with harness.repository.session() as session:
        await session.execute(
            update(TradeProjectionCheckpoint)
            .where(TradeProjectionCheckpoint.shard_key == f"kraken.{_PAIR}.live.w{wallet_short}")
            .values(position_qty=0.0)
        )
        await session.commit()
    await add_rows(harness.repository, _checkpoint_row(harness.wallet_id, 0.0))
    async with harness.repository.session() as session:
        store = await LiveWalletStore.open(session, harness.wallet_id)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_SPOT_FINANCING_CONFLICT):
            await require_spot_financing_admission(store, "legacy-plus-wa-dup", margin, ctx)


@pytest.mark.parametrize("mode", ["cash", "margin"])
async def test_proven_exit_passes_send_claim_when_opposite_order_appears_after_reservation(
    harness: _Harness,
    mode: str,
) -> None:
    """An unrelated opposite-financing buy arriving before send never blocks a proven exit.

    Given: A proven 0.2 BTC cash long (or -0.2 BTC margin short) with a
        matching exit reserved cleanly, followed by an unrelated 0.01 BTC
        opposite-financing buy appearing on Kraken before ``submit``.
    When: The executor claims the send for the reserved exit.
    Then: The exit passes ``claim_wallet_send`` and reaches Kraken.
    """
    if mode == "cash":
        await add_rows(
            harness.repository,
            _trade_command(harness.wallet_id, "late-open-c", leverage=None, quantity=0.2),
            _fill_event(
                harness.wallet_id, "late-open-c", side="buy", fill_size=0.2, exec_id="exec-lc-1"
            ),
        )
        await harness.observe(held="0.2")
        exit_order = harness.request(0.2, side=OrderSideEnum.SELL, leverage=None)
        opposite = harness.request(0.01, side=OrderSideEnum.BUY, leverage=2)
    else:
        await add_rows(
            harness.repository,
            _trade_command(harness.wallet_id, "late-open-m", leverage=2, side="sell", quantity=0.2),
            _fill_event(
                harness.wallet_id, "late-open-m", side="sell", fill_size=0.2, exec_id="exec-lm-1"
            ),
        )
        await harness.observe(short="0.2")
        exit_order = harness.request(0.2, side=OrderSideEnum.BUY, leverage=2, reduce_only=True)
        opposite = harness.request(0.01, side=OrderSideEnum.BUY, leverage=None)

    await harness.admit(exit_order)
    harness.venue.open = {"LATE-OPPOSITE": raw_order(opposite) | {"cl_ord_id": None}}
    await harness.gate().submit(exit_order)
    assert harness.venue.sent().client_order_id == exit_order.client_order_id
