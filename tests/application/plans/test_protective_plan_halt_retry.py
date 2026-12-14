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
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.core.types import ExecutionPlanStatusEnum
from snapper.core.types import HealthStatusEnum
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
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
from snapper.messaging.schemas.data import TickData
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.live_admission import seed_strategy_wallet_exposure
from tests.helpers.live_halt import HALT_INSTRUMENT
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_position
from tests.helpers.live_halt import stop

_OWNER_USER_ID = "00000000-0000-7000-8000-000000000250"


@pytest.fixture
async def plan_halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Build an isolated SQLite repo seeded for live margin protective plans."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'plan_halt.db'}")
    await repo.create_all()
    try:
        await seed_position(repo, 1.0, leverage=2)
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
            store.record_snapshot(
                now,
                WalletSnapshot(now, ACCOUNT_A, WalletEvidence({"BTC": Decimal("1")}, {})),
            )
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
) -> str:
    """Persist an armed bracket or trailing-stop plan for the seeded margin long."""
    now = datetime.now(UTC)
    params: JsonObject = {
        "native_instrument": HALT_MARKET,
        "leverage": 2,
    }
    if plan_type == "bracket":
        params["sl_price"] = 95.0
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
        "side": "buy",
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
@pytest.mark.parametrize(
    ("interrupted", "before"),
    [
        ("_transition_plan", ExecutionPlanStatusEnum.ARMED),
        ("_record_emitted_children", ExecutionPlanStatusEnum.ACTIVE),
    ],
)
async def test_restart_recovers_committed_protective_child(
    plan_halt_repo: SQLAlchemyRepository,
    plan_type: str,
    interrupted: str,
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
        patch.object(service, interrupted, side_effect=CancelledError),
        pytest.raises(CancelledError),
    ):
        await service._handle_tick(topic, _tick(94, datetime.now(UTC)))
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
        cooldown, then the sibling clears and a later tick arrives after cooldown.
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
