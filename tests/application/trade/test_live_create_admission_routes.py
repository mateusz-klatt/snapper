"""Manual and execution-plan live submits pass the central order-resolution admission.

The manual REST and MCP order paths and the plan executor all write their live
command through ``insert_wallet_admitted_command``. While the wallet and
instrument have an unresolved order, an order that could add exposure is
refused with the ``order-resolution-pending`` cap. A covered exit commits
with its matching reservation and guard.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.plans.service import PlanExecutorService
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import Guard
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.core.live_order_risk import LIVE_NOTIONAL_DEFAULTS
from snapper.core.live_wallet_risk import LIVE_SPOT_FINANCING_CONFLICT
from snapper.core.live_wallet_risk import LIVE_WALLET_DEFAULTS
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.data.live_wallet_inventory import command_wallet_terms
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import Setting
from snapper.data.models import Symbol
from snapper.data.models import SymbolExchangeCapability
from snapper.data.models import TradeCommand
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.order_resolution_admission import REFUSAL_CODE
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import ExecutionPlanRow
from snapper.data.repository_types import TradeCommandInsertRow
from tests.helpers.live_loss import seed_loss_anchor
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import SHARD
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import checkpoint_row
from tests.helpers.order_resolution import command_row
from tests.helpers.order_resolution import seed_filled_order

_INSTRUMENT_ID = "01975a8b-3c7d-7000-8000-cccccccccccc"


def _seed_marks(session: AsyncSession, now: datetime) -> None:
    """Keep BTC and FX marks low enough for all test orders to fit the EUR caps."""
    stamp = {"timestamp": now, "session_id": SESSION, "sequence_id": 1}
    pairs = (("BTC", "crypto", _INSTRUMENT_ID), ("EUR", "forex", str(uuid7())))
    for base, kind, instrument_id in pairs:
        symbol_id = str(uuid7())
        session.add_all(
            (
                Symbol(
                    public_id=symbol_id,
                    native_symbol=f"{base}-USD",
                    base=base,
                    quote="USD",
                    asset_type=kind,
                    created_at=now,
                    **stamp,
                ),
                Instrument(
                    public_id=instrument_id, symbol_public_id=symbol_id, exchange="kraken", **stamp
                ),
                SymbolExchangeCapability(
                    symbol_public_id=symbol_id,
                    exchange="kraken",
                    can_market_data=True,
                    can_trade=True,
                    created_at=now,
                    **stamp,
                ),
                Candle(
                    instrument_public_id=instrument_id,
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


async def _seed_wallet(repo: SQLAlchemyRepository) -> None:
    """Back real wallet reservations with two spot BTC and a separate half-BTC short."""
    now = datetime.now(UTC)
    stamp = {"timestamp": now, "session_id": SESSION, "sequence_id": 1}
    evidence = WalletEvidence(
        {"BTC": Decimal(2)}, {"BTC-USD": WalletMarginSize(short=Decimal("0.5"))}
    )
    async with repo.session() as session:
        _seed_marks(session, now)
        settings = {**LIVE_NOTIONAL_DEFAULTS, **LIVE_WALLET_DEFAULTS}
        session.add_all(
            Setting(key=key, value=value, category="risk", **stamp)
            for key, value in settings.items()
        )
        session.add(Wallet(public_id=WALLET, label="guarded", is_paper=False, **stamp))
        session.add(
            WalletCredential(
                wallet_public_id=WALLET,
                exchange="kraken",
                credential_type="api_key_secret",
                encrypted_payload="fixture",
                **stamp,
            )
        )
        session.add(
            LiveWalletObservation(
                wallet_id=WALLET,
                observed_at=now,
                account_id="account",
                evidence=evidence.document(),
                spent=False,
            )
        )
        await session.commit()


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide a live wallet with an unresolved buy and its reservation."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'admit.db').as_posix()}")
    try:
        await repo.create_all()
        await _seed_wallet(repo)
        await seed_loss_anchor(repo, WALLET, account_id="account")
        await insert_wallet_admitted_command(repo, command_row("cid-open", "created"))
        yield repo
    finally:
        await repo.engine.dispose()


def order(
    cid: str, side: str, quantity: float, *, reduce_only: bool = False
) -> TradeCommandInsertRow:
    """Build a live manual or plan order on the guarded wallet and instrument."""
    row = command_row(cid, "created")
    row["side"] = side
    row["quantity"] = quantity
    row["reduce_only"] = reduce_only
    return row


async def _assert_committed(
    repository: SQLAlchemyRepository, *additional: TradeCommandInsertRow
) -> None:
    """Check that the exact commands, guards and matching reservations committed together."""
    rows = (command_row("cid-open", "created"), *additional)
    expected = {row["client_order_id"]: command_wallet_terms(row).document() for row in rows}
    async with repository.session() as session:
        commands = await session.scalars(select(TradeCommand.client_order_id))
        guards = await session.scalars(select(OrderResolutionGuard.client_order_id))
        reservations = (await session.scalars(select(LiveWalletReservation))).all()
        assert sorted(commands) == sorted(expected)
        assert sorted(guards) == sorted(expected)
        assert {row.wallet_id for row in reservations} == {WALLET}
        assert {row.client_id: row.intent for row in reservations} == expected


async def _book_position(
    repository: SQLAlchemyRepository, position: float, leverage: int | None = None
) -> None:
    """Store a position as a checkpoint and the filled order that proves its financing."""
    await repository.upsert_checkpoint(checkpoint_row(position=position))
    async with repository.session() as session:
        await seed_filled_order(session, (WALLET, _INSTRUMENT_ID, "BTC-USD"), position, leverage)
        await session.commit()


def plan_service(repository: SQLAlchemyRepository) -> PlanExecutorService:
    """Build a plan executor whose caps enforcer admits every child."""

    @asynccontextmanager
    async def admit(submission: TradeCommandSubmission) -> AsyncIterator[Guard]:
        """Yield an admitted caps guard for the child."""
        yield Guard(submission=submission, assigned_public_id="guard", submitted_notional_usd=1.0)

    enforcer = MagicMock(spec=TradingCapsEnforcer)
    enforcer.guard_service_principal = admit
    service = PlanExecutorService(caps_enforcer=enforcer)
    service.repository = repository
    return service


def plan(child: TradeCommandInsertRow) -> ExecutionPlanRow:
    """Build the service-principal plan row that owns the child orders."""
    return {
        "public_id": "plan-1",
        "timestamp": NOW,
        "session_id": "plan-session",
        "sequence_id": 1,
        "plan_type": "manual_once",
        "created_by_user_id": None,
        "created_by_strategy": None,
        "created_via": "rest",
        "instrument_public_id": _INSTRUMENT_ID,
        "exchange": "kraken",
        "mode": "live",
        "shard_key": SHARD,
        "wallet_public_id": WALLET,
        "operator_public_id": None,
        "total_quantity": child["quantity"],
        "filled_quantity": 0.0,
        "side": child["side"],
        "parent_plan_public_id": None,
        "position_cycle_public_id": None,
        "params": {},
        "status": "active",
        "created_at": NOW,
        "started_at": None,
        "completed_at": None,
        "expires_at": None,
        "cancel_requested_at": None,
        "last_evaluated_at": None,
        "last_error": None,
        "idempotency_key": None,
        "cancel_idempotency_key": None,
    }


async def test_manual_increasing_submit_refused_while_guard_open(
    repository: SQLAlchemyRepository,
) -> None:
    """Block exposure even when the checkpoint overstates the available balance.

    Given: a checkpoint showing four cash BTC and fresh wallet evidence of two spot BTC.
    When: manual spot buys and an oversized sale are submitted under an open guard.
    Then: all are refused, including the spot buy carrying a reduce-only flag.
    """
    await _book_position(repository, 4.0)
    for row in (
        order("cid-buy", "buy", 0.1),
        order("cid-flag", "buy", 0.5, reduce_only=True),
        order("cid-big", "sell", 2.5),
    ):
        with pytest.raises(CapsViolationError) as refused:
            await insert_wallet_admitted_command(repository, row)
        assert refused.value.cap_type == REFUSAL_CODE

    await _assert_committed(repository)


async def test_manual_reducing_submit_admitted_with_its_guard(
    repository: SQLAlchemyRepository,
) -> None:
    """A manual reduction commits with its own guard while another order is unresolved.

    Given: a flat checkpoint and two spot BTC.
    When: a 1.5 BTC sale reserves its holding.
    Then: it commits and another one-BTC sale exceeds the remaining spot balance.
    """
    await repository.upsert_checkpoint(checkpoint_row(position=0.0))
    sell = order("cid-sell", "sell", 1.5)
    await insert_wallet_admitted_command(repository, sell)
    with pytest.raises(CapsViolationError) as refused:
        await insert_wallet_admitted_command(repository, order("cid-more", "sell", 1.0))

    assert refused.value.cap_type == REFUSAL_CODE
    await _assert_committed(repository, sell)


async def test_manual_margin_cover_admitted_only_for_a_proven_short(
    repository: SQLAlchemyRepository,
) -> None:
    """A reduce-only margin buy passes an unresolved cash order once fills prove the short.

    Given: a half-BTC margin short at the venue and an unresolved cash buy.
    When: the cover is submitted before and after the fill that opened the short is stored,
        and a further cover follows.
    Then: the first is a financing conflict, the second commits with its guard and the third,
        which exceeds the short, conflicts with the open cash order again.
    """
    cover = order("cid-ro", "buy", 0.5, reduce_only=True)
    cover["leverage"] = 2
    with pytest.raises(CapsViolationError) as refused:
        await insert_wallet_admitted_command(repository, cover)
    assert refused.value.cap_type == LIVE_SPOT_FINANCING_CONFLICT

    await _book_position(repository, -0.5, leverage=2)
    await insert_wallet_admitted_command(repository, cover)
    more = order("cid-more", "buy", 0.1, reduce_only=True)
    more["leverage"] = 2
    with pytest.raises(CapsViolationError) as exceeded:
        await insert_wallet_admitted_command(repository, more)
    assert exceeded.value.cap_type == LIVE_SPOT_FINANCING_CONFLICT
    await _assert_committed(repository, cover)


async def test_plan_increasing_submit_refused_while_guard_open(
    repository: SQLAlchemyRepository,
) -> None:
    """A plan child that adds exposure is refused while an order is unresolved.

    Given: two spot BTC, a checkpoint showing four and an unresolved buy.
    When: the plan executor emits a buy or a sale of more than two BTC.
    Then: the guard rejects each child and its reservation rolls back.
    """
    await _book_position(repository, 4.0)
    service = plan_service(repository)
    for child in (order("cid-plan", "buy", 0.1), order("cid-plan-big", "sell", 2.5)):
        with pytest.raises(CapsViolationError) as refused:
            await service._emit_trade_command(child, plan=plan(child))
        assert refused.value.cap_type == REFUSAL_CODE

    await _assert_committed(repository)


async def test_plan_reducing_submit_admitted_with_its_guard(
    repository: SQLAlchemyRepository,
) -> None:
    """A plan child that reduces the position commits with its guard.

    Given: a flat checkpoint, an unresolved buy and two spot BTC in the wallet.
    When: the plan executor emits a sell child for one BTC.
    Then: the child, its reservation and its guard commit together.
    """
    await repository.upsert_checkpoint(checkpoint_row(position=0.0))
    child = order("cid-plan", "sell", 1.0)
    await plan_service(repository)._emit_trade_command(child, plan=plan(child))

    await _assert_committed(repository, child)
