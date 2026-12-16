"""Enforce the live halt against the venue's own list of open orders."""

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.trade import live_halt_venue
from snapper.application.trade.live_halt import HaltWrite
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import LiveHaltResetAcknowledgement
from snapper.application.trade.live_halt import audit_live_halt
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_halt_protection import unresolved_halt_orders
from snapper.application.trade.live_halt_sweep import live_halt_status
from snapper.application.trade.live_halt_venue import LiveHaltVenueGuard
from snapper.data.models import Control
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Position
from snapper.data.models import TradeCommand
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import where_current_revision
from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.infrastructure.exchanges.contracts import ExchangeOrderSnapshot
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.messaging.infrastructure.publisher import SequenceTracker
from tests.helpers.live_halt import HALT_INSTRUMENT
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import OWNER_ACTOR
from tests.helpers.live_halt import SYSTEM_ACTOR
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_position
from tests.helpers.live_halt import set_live_mode
from tests.helpers.live_halt import stop


@pytest.fixture
async def halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated schema with the seeded released latch."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'halt.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


def _snapshot(client_id: str | None, status: ExchangeOrderStatusEnum) -> ExchangeOrderSnapshot:
    """Build the venue's view of one order."""
    return ExchangeOrderSnapshot(
        id=f"venue-{client_id}",
        client_order_id=client_id,
        symbol=HALT_MARKET,
        side=OrderSideEnum.SELL,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=1.0,
        price=100.0,
        status=status,
        filled=0.0,
        remaining=1.0,
        timestamp=0.0,
    )


def _venue(
    repository: SQLAlchemyRepository, *open_ids: str | None
) -> tuple[LiveHaltVenueGuard, MagicMock]:
    """Bind a guard to a venue double that lists the given orders as open."""
    client = MagicMock(spec=ExchangeClientBase)
    client.get_orders = AsyncMock(
        return_value=[_snapshot(i, ExchangeOrderStatusEnum.OPEN) for i in open_ids]
    )
    client.cancel_order = AsyncMock(
        return_value=_snapshot("done", ExchangeOrderStatusEnum.CANCELED)
    )
    guard = LiveHaltVenueGuard(repository, client, "kraken", HALT_WALLET, SequenceTracker())
    return guard, client


async def _age(repository: SQLAlchemyRepository, minutes: int) -> None:
    """Move the stop and its cancels into the past."""
    past = datetime.now(UTC) - timedelta(minutes=minutes)
    async with repository.session() as session:
        await session.execute(
            update(LiveHaltLatch).where(LiveHaltLatch.state == "latched").values(latched_at=past)
        )
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.command_type == "cancel")
            .values(timestamp=past, status="dispatched")
        )
        await session.commit()


async def test_released_latch_never_queries_or_cancels(halt_repo: SQLAlchemyRepository) -> None:
    """Stay out of the way while live trading is allowed.

    Given: A released latch and an open venue order.
    When: The guard runs.
    Then: It makes no venue call.
    """
    guard, client = _venue(halt_repo, "manual")
    await guard.enforce()
    client.get_orders.assert_not_awaited()
    client.cancel_order.assert_not_awaited()


async def test_orders_without_a_working_command_are_cancelled(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Reach orders that the command sweep cannot see.

    Given: A stop, and open venue orders from a probe, without a client id, and
        from a command that already ended.
    When: The guard runs and one cancel fails.
    Then: Each is cancelled at the venue, and every answer is audited.
    """
    await add_rows(halt_repo, halt_order("ended", status="failed"))
    await stop(halt_repo)
    guard, client = _venue(halt_repo, "probe", None, "ended")
    client.cancel_order.side_effect = [
        _snapshot("probe", ExchangeOrderStatusEnum.CANCELED),
        RuntimeError("venue down"),
        _snapshot("ended", ExchangeOrderStatusEnum.CANCELED),
    ]
    await guard.enforce()
    assert [call.args for call in client.cancel_order.await_args_list] == [
        ("venue-probe", HALT_MARKET),
        ("venue-None", HALT_MARKET),
        ("venue-ended", HALT_MARKET),
    ]
    async with halt_repo.session() as session:
        audits = (
            await session.scalars(
                select(Control)
                .where(Control.message_type == "live-halt-venue-cancel")
                .order_by(Control.id)
            )
        ).all()
    assert [row.outcome for row in audits] == ["ok", "error", "ok"]
    assert audits[1].detail == "RuntimeError: venue down"
    assert json.loads(audits[0].payload or "{}")["client_order_id"] == "probe"


async def test_admitted_reductions_and_other_wallets_are_left_alone(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Cancel nothing that the latch admitted or that another wallet owns.

    Given: A stop from five minutes ago, a reduction admitted since, and an open
        order that belongs to another wallet's command.
    When: The guard runs.
    Then: It cancels neither.
    """
    await stop(halt_repo)
    await _age(halt_repo, 5)
    foreign = halt_order("foreign")
    foreign.wallet_public_id = str(uuid7())
    await add_rows(halt_repo, halt_order("reduction", age=timedelta(0)), foreign)
    guard, client = _venue(halt_repo, "reduction", "foreign")
    await guard.enforce()
    client.cancel_order.assert_not_awaited()


async def test_reset_waits_for_an_unclaimed_order_on_the_wire(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Refuse a reset between venue order discovery and the cancel response.

    Given: A venue-only order and a committed stop.
    When: The executor stops before the cancellation returns.
    Then: Reset requires an explicit override and records the venue identity.
    """
    await set_live_mode(halt_repo, "halted")
    state = (await stop(halt_repo)).state
    assert state.episode_id
    guard, client = _venue(halt_repo, "manual")
    client.cancel_order.side_effect = asyncio.CancelledError
    with pytest.raises(asyncio.CancelledError):
        await guard.enforce()
    async with halt_repo.session() as session:
        with pytest.raises(LiveHaltRequestError, match="unresolved"):
            await reset_live_halt(session, "review", OWNER_ACTOR, episode_id=state.episode_id)
    async with halt_repo.session() as session:
        await reset_live_halt(
            session,
            "review",
            OWNER_ACTOR,
            episode_id=state.episode_id,
            acknowledged=LiveHaltResetAcknowledgement(override_unresolved=True),
        )
        await session.commit()
        payload = await session.scalar(
            select(Control.payload).where(Control.message_type == "live-halt-reset")
        )
    assert json.loads(payload or "{}")["unresolved_orders"] == [
        f"{HALT_WALLET}:kraken:venue-manual"
    ]


async def test_audit_failure_cannot_prevent_venue_cancel(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Preserve the cancel even if its preliminary audit fails.

    Given: The pending-target write fails.
    When: The executor sees a venue order.
    Then: The cancel still goes to the venue.
    """
    await stop(halt_repo)
    guard, client = _venue(halt_repo, "manual")
    monkeypatch.setattr(
        LiveHaltVenueGuard, "_record_target", AsyncMock(side_effect=[OSError, None])
    )
    await guard.enforce()
    client.cancel_order.assert_awaited_once_with("venue-manual", HALT_MARKET)


async def test_every_exposed_wallet_needs_its_own_completed_inventory(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """An empty inventory covers just the wallet that was queried.

    Given: Two non-flat live wallets and a stop.
    When: The first wallet is scanned twice and the second once.
    Then: The report becomes known only after both scans succeed.
    """
    await seed_position(halt_repo, 1)
    other = str(uuid7())
    async with halt_repo.session() as session:
        session.add(
            Position(
                wallet_public_id=other,
                instrument_public_id=HALT_INSTRUMENT,
                mode="live",
                quantity=2,
                realized_pnl=0,
                timestamp=datetime.now(UTC),
                session_id=str(uuid7()),
                sequence_id=1,
            )
        )
        await session.commit()
    assert (await stop(halt_repo)).protection.protective_cancels_state == "pending"
    guard, _ = _venue(halt_repo)
    await guard.enforce()
    await guard.enforce()
    async with halt_repo.session() as session:
        assert (await live_halt_status(session)).protection.protective_cancels_state == "pending"
    await replace(guard, wallet_public_id=other).enforce()
    async with halt_repo.session() as session:
        assert (await live_halt_status(session)).protection.protective_cancels_state == "known"


async def test_protection_includes_confirmed_venue_only_cancels(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Include audited protective orders placed directly at the venue.

    Given: A stop and venue-only orders with different types and cancel outcomes.
    When: The guard sweeps the venue and the operator requests status.
    Then: Only confirmed protective cancels appear in the report.
    """
    state = (await stop(halt_repo)).state
    guard, client = _venue(halt_repo)
    client.get_orders.return_value = [
        replace(
            _snapshot(None, ExchangeOrderStatusEnum.OPEN), type=ExchangeOrderTypeEnum.STOP_LOSS
        ),
        replace(_snapshot("reduce", ExchangeOrderStatusEnum.OPEN), reduce_only=True),
        replace(_snapshot("refused", ExchangeOrderStatusEnum.OPEN), reduce_only=True),
        _snapshot("ordinary", ExchangeOrderStatusEnum.OPEN),
    ]
    client.cancel_order.side_effect = [
        _snapshot("done", status)
        for status in (
            ExchangeOrderStatusEnum.CANCELED,
            ExchangeOrderStatusEnum.CANCELED,
            ExchangeOrderStatusEnum.OPEN,
            ExchangeOrderStatusEnum.CANCELED,
        )
    ]
    await guard.enforce()
    async with halt_repo.session() as session:
        protection = (await live_halt_status(session)).protection
        assert state.episode_id and state.latched_at
        assert await unresolved_halt_orders(session, state.episode_id, state.latched_at) == [
            f"{HALT_WALLET}:kraken:venue-refused"
        ]
    assert protection.cancelled_protective_orders is not None
    assert {
        (order.client_order_id, order.exchange_order_id, order.order_type, order.reduce_only)
        for order in protection.cancelled_protective_orders
    } == {
        (None, "venue-None", "stop-loss", False),
        ("reduce", "venue-reduce", "limit", True),
    }


async def test_missing_venue_audit_details_remain_unknown(halt_repo: SQLAlchemyRepository) -> None:
    """Keep incomplete audit evidence visible as unknown.

    Given: An episode with a venue cancel audit that lacks order details.
    When: The operator requests status.
    Then: The protective cancel list is unknown.
    """
    stopped = await stop(halt_repo)
    async with halt_repo.session() as session:
        audit_live_halt(
            session,
            "live-halt-venue-cancel",
            {"episode_id": stopped.state.episode_id},
            HaltWrite(SYSTEM_ACTOR, datetime.now(UTC), SequenceTracker()),
        )
        await session.commit()
        protection = (await live_halt_status(session)).protection
        assert stopped.state.episode_id and stopped.state.latched_at
        assert await unresolved_halt_orders(
            session, stopped.state.episode_id, stopped.state.latched_at
        ) == ["unknown-venue-order"]
    assert protection.protective_cancels_state == "unknown"
    assert protection.cancelled_protective_orders is None


async def test_unknown_cancel_outcome_is_settled_by_the_open_order(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Turn a sent cancel without an answer into a retry when the order is still open.

    Given: A sweep cancel that was sent and never answered.
    When: The guard sees the order open right away and again minutes later.
    Then: The fresh cancel is left alone, the old one fails with the evidence, and
        the next stop retries it.
    """
    await add_rows(halt_repo, halt_order("resting"), halt_order("other"))
    await stop(halt_repo)
    await _age(halt_repo, 0)
    guard, client = _venue(halt_repo, "resting")
    await guard.enforce()
    assert not await _failed(halt_repo)
    await _age(halt_repo, 2)
    await guard.enforce()
    assert await _failed(halt_repo) == {
        "resting": "venue still lists the order as open after the cancel"
    }
    client.cancel_order.assert_not_awaited()
    retried = {row.client_order_id: row.attempt for row in (await stop(halt_repo)).results}
    assert retried == {"resting": 2, "other": 1}


async def _failed(repository: SQLAlchemyRepository) -> dict[str, str | None]:
    """Return the orders whose cancel is recorded as failed."""
    async with repository.session() as session:
        report = await live_halt_status(session)
    return {row.client_order_id: row.cancel_error for row in report.failed}


async def test_stale_inventory_cannot_cancel_after_reset(halt_repo: SQLAlchemyRepository) -> None:
    """Invalidate a slow venue scan when the reviewed episode ends.

    Given: An executor waiting for the open orders response.
    When: An owner releases the halt and a new order appears before the response.
    Then: No cancel is authorized by the old episode.
    """
    await set_live_mode(halt_repo, "halted")
    episode = (await stop(halt_repo)).state.episode_id
    assert episode
    guard, client = _venue(halt_repo)

    async def inventory(*, status: ExchangeOrderStatusEnum) -> list[ExchangeOrderSnapshot]:
        async with halt_repo.session() as session:
            await reset_live_halt(session, "review", OWNER_ACTOR, episode_id=episode)
            await session.commit()
        return [_snapshot("new", status)]

    client.get_orders.side_effect = inventory
    await guard.enforce()
    client.cancel_order.assert_not_awaited()


async def test_inventory_identity_survives_missing_or_reused_client_id(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Prefer the actual venue order identity over an optional client id.

    Given: A working order with no client id on the venue and a second order reusing it.
    When: The inventory is checked.
    Then: The sweep owns the known order and the unexplained venue order is cancelled.
    """
    await add_rows(halt_repo, halt_order("known"))
    await stop(halt_repo)
    guard, client = _venue(halt_repo)
    original = _snapshot("known", ExchangeOrderStatusEnum.OPEN)
    client.get_orders.return_value = [
        replace(original, client_order_id=None),
        replace(original, id="other"),
    ]
    await guard.enforce()
    client.cancel_order.assert_awaited_once_with("other", HALT_MARKET)


async def test_inventory_recovers_lost_ack(halt_repo: SQLAlchemyRepository) -> None:
    """Use the venue inventory to resolve an in-flight cancel.

    Given: A created order with no durable acknowledgement.
    When: The venue reports its actual order id.
    Then: The held cancel becomes dispatchable without waiting for another ack.
    """
    await add_rows(halt_repo, halt_order("lost", status="created"))
    await stop(halt_repo)
    guard, _ = _venue(halt_repo, "lost")
    await guard.enforce()
    async with halt_repo.session() as session:
        cancel = await session.scalar(
            select(TradeCommand).where(
                TradeCommand.command_type == "cancel", where_current_revision(TradeCommand.known_to)
            )
        )
        assert cancel and (cancel.status, cancel.exchange_order_id) == ("created", "venue-lost")


async def test_ambiguous_inventory_client_id_does_not_hide_orders(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Keep sweeping when multiple wallets used the same client id.

    Given: Two unrelated venue orders with the same client id on different wallets.
    When: One inventory includes a local order and an order placed by hand.
    Then: The known order remains with the command sweep and the manual order is reached.
    """
    foreign = halt_order("shared")
    foreign.wallet_public_id = str(uuid7())
    foreign.exchange_order_id = "foreign"
    await add_rows(halt_repo, foreign, halt_order("shared"))
    await stop(halt_repo)
    guard, client = _venue(halt_repo, "shared", "manual")
    await guard.enforce()
    client.cancel_order.assert_awaited_once_with("venue-manual", HALT_MARKET)


async def test_stale_inventory_cannot_bypass_unavailable_episode(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Do not confuse an authorization failure with an optional audit failure.

    Given: The latch is visible before a slow open-order read.
    When: The episode cannot be verified after the response.
    Then: The guard fails without sending any cancellation.
    """
    state = (await stop(halt_repo)).state
    guard, client = _venue(halt_repo, "manual")
    monkeypatch.setattr(live_halt_venue, "read_live_halt", AsyncMock(side_effect=[state, OSError]))
    with pytest.raises(OSError):
        await guard.enforce()
    client.cancel_order.assert_not_awaited()
