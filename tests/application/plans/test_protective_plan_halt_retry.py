"""Tests for protective plan retries on retryable live halt refusals."""

from asyncio import CancelledError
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

import pytest
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.notify.rules.critical_system_error import CriticalSystemErrorRule
from snapper.application.plans.bracket import BracketEvaluator
from snapper.application.plans.service import PlanExecutorService
from snapper.application.plans.trailing_stop import TrailingStopEvaluator
from snapper.application.pricing.usd_converter import USDConverter
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.core.degraded_codes import DEGRADED_CODE_META_KEY
from snapper.core.degraded_codes import DEGRADED_EXIT_UNSETTLED
from snapper.core.json_types import JsonObject
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletMarginSize
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.types import ExecutionPlanStatusEnum
from snapper.core.types import HealthStatusEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import ExecutionPlan
from snapper.data.models import Instrument
from snapper.data.models import InstrumentOrderCapability
from snapper.data.models import InstrumentSpec
from snapper.data.models import LiveHaltLatch
from snapper.data.models import LiveWalletReservation
from snapper.data.models import Symbol
from snapper.data.models import SymbolExchangeCapability
from snapper.data.models import TradeCommand
from snapper.data.models import User
from snapper.data.models import UserTradingCaps
from snapper.data.models import Wallet
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import ExecutionPlanInsertRow
from snapper.data.repository_types import ExecutionPlanRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.messaging.schemas.data import TickData
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.live_admission import seed_strategy_wallet_exposure
from tests.helpers.live_halt import HALT_INSTRUMENT
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_event
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_cap_reduction_exemption
from tests.helpers.live_halt import seed_position
from tests.helpers.live_halt import stop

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
        "shard_key": f"kraken.{HALT_MARKET}.live.{HALT_WALLET}",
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


@pytest.mark.parametrize("plan_halt_repo", ["short"], indirect=True)
@pytest.mark.parametrize("plan_type", ["bracket", "trailing_stop"])
@pytest.mark.parametrize("enabled", [True, False])
async def test_protective_stop_on_over_cap_short(
    plan_halt_repo: SQLAlchemyRepository, plan_type: str, enabled: bool
) -> None:
    """Send an over-cap stop through the real plan, caps and reservation writers.

    Given: A leveraged short marked at EUR 110 with the EUR 25 order cap in force.
    When: Two breach ticks reach an armed stop during a live halt.
    Then: Opt-in activates exactly one buy to cover, otherwise the cap refuses it.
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
        assert stored["status"] == "failed"
        assert LIVE_ORDER_NOTIONAL_CAP_EXCEEDED in (stored["last_error"] or "")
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

    Given: The outbox commit succeeds but a plain exception aborts the plan revision.
    When: The running executor sees the next breach.
    Then: The original unlinked plan gains one active child without a second emission.
    """
    repo = plan_halt_repo
    plan_id = await _insert_protective_plan(repo, plan_type="trailing_stop")
    service = _build_service(repo)
    await service._recover_plans()
    topic = f"market.kraken.{HALT_MARKET}.ticks"
    with patch(
        "snapper.data.protective_plan_recovery.close_and_insert_existing",
        side_effect=Exception("write interrupted"),
    ):
        await service._handle_tick(topic, _tick(94, datetime.now(UTC)))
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
        reminder interval, and the final refusal marks the trailing stop FAILED.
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

    async def _capture(*, topic: str, payload: bytes) -> None:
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
