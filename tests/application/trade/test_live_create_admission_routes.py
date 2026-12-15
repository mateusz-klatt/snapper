"""Manual and execution-plan live submits pass the central order-resolution admission.

The manual REST and MCP order paths and the plan executor all write their live
command through ``insert_wallet_admitted_command``. While the wallet and
instrument have an unresolved order, an order that could add exposure is
refused with the ``order-resolution-pending`` cap, and a reducing order still
commits with its own guard.
"""

from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from contextlib import asynccontextmanager
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.plans.service import PlanExecutorService
from snapper.application.trade import live_wallet_admission
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.caps_enforcer import Guard
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.live_wallet_admission import insert_wallet_admitted_command
from snapper.application.trade.submission import TradeCommandSubmission
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import TradeCommand
from snapper.data.order_resolution_admission import REFUSAL_CODE
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import ExecutionPlanRow
from snapper.data.repository_types import TradeCommandInsertRow
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SHARD
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import checkpoint_row
from tests.helpers.order_resolution import command_row

Admission = Callable[[AsyncSession], Awaitable[None]]


@pytest.fixture
async def repository(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide a long 2.0 BTC wallet with one unresolved buy order.

    The wallet reservation is replaced with a no-op, so only the central
    order-resolution admission decides.
    """

    async def reserve(session: AsyncSession) -> None:
        """Stand in for the Kraken wallet reservation."""
        del session

    def admission(repository: Repository, row: TradeCommandInsertRow) -> Admission:
        """Return the no-op reservation for every command."""
        del repository, row
        return reserve

    monkeypatch.setattr(live_wallet_admission, "wallet_command_admission", admission)
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'admit.db').as_posix()}")
    await repo.create_all()
    await repo.upsert_checkpoint(checkpoint_row(position=2.0))
    await repo.insert_trade_command(command_row("cid-open", "created"))
    try:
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


async def counts(repository: SQLAlchemyRepository) -> tuple[int, int]:
    """Return the number of command rows and guard rows."""
    async with repository.session() as session:
        commands = await session.scalar(select(func.count()).select_from(TradeCommand))
        guards = await session.scalar(select(func.count()).select_from(OrderResolutionGuard))
    return int(commands or 0), int(guards or 0)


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


def plan() -> ExecutionPlanRow:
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
        "instrument_public_id": "instrument-1",
        "exchange": "kraken",
        "mode": "live",
        "shard_key": SHARD,
        "wallet_public_id": WALLET,
        "operator_public_id": None,
        "total_quantity": 1.0,
        "filled_quantity": 0.0,
        "side": "buy",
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
    """A manual buy on a long wallet with an unresolved order is refused.

    Given: a long position and an unresolved buy order,
    When: a manual buy and an oversized manual sell are submitted,
    Then: both fail with the order-resolution cap and nothing is written.
    """
    for row in (order("cid-buy", "buy", 0.1), order("cid-big", "sell", 2.5)):
        with pytest.raises(CapsViolationError) as refused:
            await insert_wallet_admitted_command(repository, row)
        assert refused.value.cap_type == REFUSAL_CODE

    assert await counts(repository) == (1, 1)


async def test_manual_reducing_submit_admitted_with_its_guard(
    repository: SQLAlchemyRepository,
) -> None:
    """A manual reduction commits with its own guard while another order is unresolved.

    Given: a long position of 2.0 and an unresolved buy order,
    When: a sell of 1.5, a reduce-only buy and then a further sell of 1.0 are submitted,
    Then: the first two commit with guards, and the last is refused because the
        unbooked sells would exceed the position.
    """
    await insert_wallet_admitted_command(repository, order("cid-sell", "sell", 1.5))
    await insert_wallet_admitted_command(repository, order("cid-ro", "buy", 0.5, reduce_only=True))
    with pytest.raises(CapsViolationError):
        await insert_wallet_admitted_command(repository, order("cid-more", "sell", 1.0))

    assert await counts(repository) == (3, 3)


async def test_plan_increasing_submit_refused_while_guard_open(
    repository: SQLAlchemyRepository,
) -> None:
    """A plan child that adds exposure is refused while an order is unresolved.

    Given: a long position and an unresolved buy order,
    When: the plan executor emits a buy child,
    Then: the emit fails with the order-resolution cap and nothing is written.
    """
    with pytest.raises(CapsViolationError) as refused:
        await plan_service(repository)._emit_trade_command(
            order("cid-plan", "buy", 0.1), plan=plan()
        )

    assert refused.value.cap_type == REFUSAL_CODE
    assert await counts(repository) == (1, 1)


async def test_plan_reducing_submit_admitted_with_its_guard(
    repository: SQLAlchemyRepository,
) -> None:
    """A plan child that reduces the position commits with its guard.

    Given: a long position of 2.0 and an unresolved buy order,
    When: the plan executor emits a sell child of 1.0,
    Then: the child and its guard commit.
    """
    await plan_service(repository)._emit_trade_command(order("cid-plan", "sell", 1.0), plan=plan())

    assert await counts(repository) == (2, 2)
