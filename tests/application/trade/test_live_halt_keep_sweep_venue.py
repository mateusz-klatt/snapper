"""Integration tests for #601 Part 2a: live_halt_sweep and live_halt_venue keep enforcement."""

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
from unittest.mock import patch
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.trade import live_halt_keep
from snapper.application.trade import live_halt_sweep
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltResetAcknowledgement
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_halt_keep import KEEP_WAIT_DEADLINE
from snapper.application.trade.live_halt_keep import HaltOrderDecision
from snapper.application.trade.live_halt_sweep import LiveHaltSweeper
from snapper.application.trade.live_halt_sweep import _reconcile_decisions_under_lock
from snapper.application.trade.live_halt_sweep import live_halt_status
from snapper.application.trade.live_halt_sweep import sweep_live_halt
from snapper.application.trade.live_halt_venue import LiveHaltVenueGuard
from snapper.application.trade.live_halt_venue import _venue_order_matches_kept
from snapper.core.live_halt_risk import LIVE_HALT_ORDER_DECISION_TYPE
from snapper.data.live_halt_store import latest_order_decisions
from snapper.data.models import Control
from snapper.data.models import Position
from snapper.data.models import TradeCommand
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository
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
from tests.helpers.live_halt import halt_event
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_position
from tests.helpers.live_halt import set_live_mode
from tests.helpers.live_halt import stop


@pytest.fixture
async def halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated schema with the seeded released latch."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'halt_part2a.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


async def _cancels(repository: SQLAlchemyRepository) -> list[TradeCommand]:
    """Load open sweep cancel commands ordered by creation."""
    async with repository.session() as session:
        rows = await session.scalars(
            select(TradeCommand)
            .where(
                TradeCommand.command_type == "cancel",
                where_current_revision(TradeCommand.known_to),
            )
            .order_by(TradeCommand.created_at, TradeCommand.id)
        )
        return list(rows.all())


async def _decision_rows(repository: SQLAlchemyRepository, episode_id: str) -> list[Control]:
    """Load persisted live-halt-order-decision rows for ``episode_id``."""
    async with repository.session() as session:
        rows = await session.scalars(
            select(Control)
            .where(
                Control.client_public_id == episode_id,
                Control.message_type == LIVE_HALT_ORDER_DECISION_TYPE,
            )
            .order_by(Control.id)
        )
        return list(rows.all())


def _venue_snapshot(
    client_id: str,
    *,
    side: OrderSideEnum = OrderSideEnum.SELL,
    amount: float = 0.6,
    reduce_only: bool = False,
) -> ExchangeOrderSnapshot:
    """Build an open venue snapshot for kept-order verification."""
    return ExchangeOrderSnapshot(
        id=f"venue-{client_id}",
        client_order_id=client_id,
        symbol=HALT_MARKET,
        side=side,
        type=ExchangeOrderTypeEnum.LIMIT,
        amount=amount,
        price=100.0,
        status=ExchangeOrderStatusEnum.OPEN,
        filled=0.0,
        remaining=amount,
        timestamp=0.0,
        reduce_only=reduce_only,
    )


async def test_sweep_keeps_covered_stop_and_cancels_excess_concurrently(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Concurrent sweeps keep a covered stop-loss, cancel the excess, and do not duplicate rows.

    Given: A 1.0 cash long with a 0.7 stop-loss and a 0.5 limit sell.
    When: Two sweeps run concurrently after stopping live trading.
    Then: Only the 0.5 limit sell gets one cancel command, the 0.7 stop-loss is kept and
        omitted from cancel results, and decision rows are persisted once per order.
    """
    await seed_position(halt_repo, 1.0)
    stop_loss = halt_order("sl-keep", quantity=0.7, age=timedelta(minutes=20))
    stop_loss.order_type = "stop-loss"
    excess = halt_order("limit-cancel", quantity=0.5, age=timedelta(minutes=30))
    await add_rows(halt_repo, stop_loss, excess)

    first_report = await stop(halt_repo)
    episode_id = first_report.state.episode_id
    assert episode_id is not None
    await asyncio.gather(
        sweep_live_halt(halt_repo, SYSTEM_ACTOR),
        sweep_live_halt(halt_repo, SYSTEM_ACTOR),
    )

    cancels = await _cancels(halt_repo)
    assert [row.client_order_id for row in cancels] == ["limit-cancel"]
    async with halt_repo.session() as session:
        status = await live_halt_status(session)
        decisions = await latest_order_decisions(session, episode_id)
    assert [r.client_order_id for r in status.results] == ["limit-cancel"]
    assert decisions[stop_loss.public_id].decision == "keep"
    assert decisions[excess.public_id].decision == "cancel"
    assert len(await _decision_rows(halt_repo, episode_id)) == 2


async def test_sweeper_rechecks_kept_and_waiting_orders_and_never_rekeeps_cancelled(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Background sweeper rechecks kept/waiting orders, cancels when cover vanishes, and locks cancel.

    Given: A 1.0 cash long with a kept 0.6 stop-loss and a transient read failure on a second run.
    When: The position shrinks to 0.3, the sweeper runs, and the position later returns to 1.0.
    Then: The stop-loss transitions from keep to cancel, gets a cancel command, and stays
        cancelled on subsequent sweeps even after the position grows back.
    """
    await seed_position(halt_repo, 1.0)
    stop_loss = halt_order("sl-recheck", quantity=0.6)
    stop_loss.order_type = "stop-loss"
    await add_rows(halt_repo, stop_loss)

    report = await stop(halt_repo)
    episode_id = report.state.episode_id
    assert episode_id is not None
    assert await _cancels(halt_repo) == []

    await LiveHaltSweeper(halt_repo).run_once()
    assert await _cancels(halt_repo) == []

    async with halt_repo.session() as session:
        await session.execute(
            update(Position)
            .where(
                Position.wallet_public_id == HALT_WALLET,
                Position.instrument_public_id == HALT_INSTRUMENT,
                where_current_revision(Position.known_to),
            )
            .values(quantity=0.3)
        )
        await session.commit()

    await LiveHaltSweeper(halt_repo).run_once()
    assert [row.client_order_id for row in await _cancels(halt_repo)] == ["sl-recheck"]

    async with halt_repo.session() as session:
        await session.execute(
            update(Position)
            .where(
                Position.wallet_public_id == HALT_WALLET,
                Position.instrument_public_id == HALT_INSTRUMENT,
                where_current_revision(Position.known_to),
            )
            .values(quantity=1.0)
        )
        await session.commit()

    await LiveHaltSweeper(halt_repo).run_once()
    async with halt_repo.session() as session:
        decisions = await latest_order_decisions(session, episode_id)
    assert decisions[stop_loss.public_id].decision == "cancel"


async def test_wait_expires_on_sweeper_recheck_and_released_race_exits_cleanly(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """A waiting cash sell expires after 2 minutes via sweeper, and a mid-sweep release stops cleanly.

    Given: A cash sell whose evidence read fails past KEEP_WAIT_DEADLINE, and a latch released
        between pre-lock decision and writer lock.
    When: Sweeper rechecks after aging the wait control row, and sweep_live_halt runs across release.
    Then: The expired wait inserts a cancel command, and the mid-sweep release returns unlatched.
    """
    await seed_position(halt_repo, 1.0)
    sell = halt_order("sl-wait-expire", quantity=0.5)
    sell.order_type = "stop-loss"
    await add_rows(halt_repo, sell)

    with patch.object(live_halt_keep, "open_cash_sells", AsyncMock(side_effect=RuntimeError("db"))):
        report = await stop(halt_repo)
        episode_id = report.state.episode_id
        assert episode_id is not None
        assert await _cancels(halt_repo) == []

        expired_ts = (datetime.now(UTC) - KEEP_WAIT_DEADLINE - timedelta(seconds=5)).isoformat()
        rows = await _decision_rows(halt_repo, episode_id)
        assert len(rows) == 1
        doc = json.loads(rows[0].payload or "{}")
        doc["wait_since"] = expired_ts
        async with halt_repo.session() as session:
            row = await session.get(Control, rows[0].id)
            assert row is not None
            row.payload = json.dumps(doc, sort_keys=True, separators=(",", ":"))
            await session.commit()

        await LiveHaltSweeper(halt_repo).run_once()
        assert [row.client_order_id for row in await _cancels(halt_repo)] == ["sl-wait-expire"]

    real_decide = live_halt_sweep._decide_before_lock

    async def decide_then_override(
        repo: SQLAlchemyRepository,
    ) -> tuple[LiveHaltState, dict[str, HaltOrderDecision]]:
        """Release the latch with override right after pre-lock evaluation."""
        state, decisions = await real_decide(repo)
        assert state.episode_id is not None
        await set_live_mode(repo, "halted")
        async with repo.session() as s:
            await reset_live_halt(
                s,
                "owner release",
                OWNER_ACTOR,
                episode_id=state.episode_id,
                acknowledged=LiveHaltResetAcknowledgement(override_unresolved=True),
            )
            await s.commit()
        return state, decisions

    with patch.object(live_halt_sweep, "_decide_before_lock", side_effect=decide_then_override):
        raced = await sweep_live_halt(halt_repo, SYSTEM_ACTOR)
    assert not raced.state.latched and raced.results == ()


async def test_reconcile_under_lock_covers_episode_change_prior_cancel_and_naive_wait_since(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Episode change defers to wait, prior cancel locks cancel, and naive wait_since is rejected.

    Given: A pre-lock decision for an older episode, a prior cancel decision without cancel row,
        and a control row containing a naive wait_since timestamp.
    When: sweep_live_halt runs across an episode mismatch, _reconcile_decisions_under_lock runs,
        and latest_order_decisions parses the naive timestamp.
    Then: The episode mismatch records 'wait' ('pending_evaluation'), prior cancel stays 'cancel',
        and the naive wait_since row is ignored.
    """
    await seed_position(halt_repo, 1.0)
    sell = halt_order("sl-ep-race", quantity=0.5)
    sell.order_type = "stop-loss"
    await add_rows(halt_repo, sell)
    report = await stop(halt_repo)
    episode_id = report.state.episode_id
    assert episode_id is not None

    stale_state = replace(report.state, episode_id=str(uuid7()))
    with patch.object(
        live_halt_sweep,
        "_decide_before_lock",
        AsyncMock(return_value=(stale_state, {})),
    ):
        raced = await sweep_live_halt(halt_repo, SYSTEM_ACTOR)
    assert raced.results == ()
    async with halt_repo.session() as session:
        decisions = await latest_order_decisions(session, episode_id)
    assert decisions[sell.public_id].decision == "wait"
    assert decisions[sell.public_id].reason == "pending_evaluation"

    async with halt_repo.session() as session:
        session.add(
            Control(
                transport="system",
                direction="inbound",
                message_type=LIVE_HALT_ORDER_DECISION_TYPE,
                outcome="ok",
                payload=(
                    '{"target_command_public_id":"t-naive","client_order_id":"c-naive",'
                    '"decision":"wait","reason":"r","wait_since":"2026-12-25T10:00:00"}'
                ),
                client_public_id=episode_id,
                session_id=str(uuid7()),
                sequence_id=99,
                timestamp=datetime.now(UTC),
            )
        )
        await session.commit()
    async with halt_repo.session() as session:
        parsed = await latest_order_decisions(session, episode_id)
    assert "t-naive" not in parsed

    prior_cancel = live_halt_sweep.StoredOrderDecision(
        target_command_public_id=sell.public_id,
        client_order_id=sell.client_order_id,
        decision="cancel",
        reason="venue_attribute_mismatch",
        wait_since=None,
        decided_at=datetime.now(UTC),
    )
    reconciled = _reconcile_decisions_under_lock(
        [live_halt_sweep._EpisodeOrder(sell, None)],
        {},
        {sell.public_id: prior_cancel},
        datetime.now(UTC),
    )
    assert reconciled[sell.public_id].decision == "cancel"
    assert reconciled[sell.public_id].reason == "venue_attribute_mismatch"


async def test_venue_guard_keeps_matching_order_and_cancels_modified_kept_order(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Venue guard leaves matching kept orders alone and cancels any kept order altered on Kraken.

    Given: A kept 0.6 cash stop-loss and a kept margin reduce-only order.
    When: Kraken lists matching snapshots first, then lists a larger size (0.9) on the cash
        stop-loss and missing reduce_only on the margin order.
    Then: Matching orders are untouched; altered orders are cancelled at Kraken and marked
        permanently cancelled ('venue_attribute_mismatch') so future sweeps never re-keep them.
    """
    await seed_position(halt_repo, 1.0)
    cash_stop = halt_order("sl-kept-ok", quantity=0.6)
    cash_stop.order_type = "stop-loss"
    margin_ro = halt_order("m-kept-ro", side="buy", quantity=0.4, leverage=2)
    margin_ro.reduce_only = True
    await add_rows(halt_repo, cash_stop, margin_ro)

    report = await stop(halt_repo)
    episode_id = report.state.episode_id
    assert episode_id is not None
    assert await _cancels(halt_repo) == []

    client = MagicMock(spec=ExchangeClientBase)
    client.cancel_order = AsyncMock(
        return_value=replace(
            _venue_snapshot("done", amount=0.6), status=ExchangeOrderStatusEnum.CANCELED
        )
    )
    client.get_orders = AsyncMock(
        return_value=[
            _venue_snapshot("sl-kept-ok", side=OrderSideEnum.SELL, amount=0.6),
            _venue_snapshot("m-kept-ro", side=OrderSideEnum.BUY, amount=0.4, reduce_only=True),
        ]
    )
    guard = LiveHaltVenueGuard(halt_repo, client, "kraken", HALT_WALLET, SequenceTracker())
    await guard.enforce()
    client.cancel_order.assert_not_awaited()

    assert not _venue_order_matches_kept(
        _venue_snapshot("sl-kept-ok", side=OrderSideEnum.BUY, amount=0.6), cash_stop, "kraken"
    )
    assert not _venue_order_matches_kept(
        _venue_snapshot("sl-kept-ok", side=OrderSideEnum.SELL, amount=0.0), cash_stop, "kraken"
    )

    client.get_orders = AsyncMock(
        return_value=[
            _venue_snapshot("sl-kept-ok", side=OrderSideEnum.SELL, amount=0.9),
            _venue_snapshot("m-kept-ro", side=OrderSideEnum.BUY, amount=0.4, reduce_only=False),
        ]
    )
    await guard.enforce()
    assert [call.args for call in client.cancel_order.await_args_list] == [
        ("venue-sl-kept-ok", HALT_MARKET),
        ("venue-m-kept-ro", HALT_MARKET),
    ]
    async with halt_repo.session() as session:
        decisions = await latest_order_decisions(session, episode_id)
    assert decisions[cash_stop.public_id].decision == "cancel"
    assert decisions[cash_stop.public_id].reason == "venue_attribute_mismatch"
    assert decisions[margin_ro.public_id].decision == "cancel"
    assert decisions[margin_ro.public_id].reason == "venue_attribute_mismatch"

    await sweep_live_halt(halt_repo, LiveHaltActor("system", "recheck", "system"))
    async with halt_repo.session() as session:
        after = await latest_order_decisions(session, episode_id)
    assert after[cash_stop.public_id].decision == "cancel"
    assert after[margin_ro.public_id].decision == "cancel"


async def test_venue_guard_cancel_modified_kept_exits_cleanly_if_released(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """If the latch releases before _cancel_modified_kept locks, no venue cancel is sent.

    Given: A latched stop state and a kept cash order whose venue snapshot grew.
    When: The latch is released before _cancel_modified_kept runs.
    Then: No venue cancel call is issued.
    """
    await seed_position(halt_repo, 1.0)
    cash_stop = halt_order("sl-rel", quantity=0.6)
    cash_stop.order_type = "stop-loss"
    await add_rows(halt_repo, cash_stop)
    report = await stop(halt_repo)
    assert report.state.episode_id is not None

    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        await reset_live_halt(
            session,
            "release",
            OWNER_ACTOR,
            episode_id=report.state.episode_id,
            acknowledged=LiveHaltResetAcknowledgement(override_unresolved=True),
        )
        await session.commit()

    client = MagicMock(spec=ExchangeClientBase)
    client.cancel_order = AsyncMock()
    guard = LiveHaltVenueGuard(halt_repo, client, "kraken", HALT_WALLET, SequenceTracker())
    await guard._cancel_modified_kept(
        _venue_snapshot("sl-rel", side=OrderSideEnum.SELL, amount=0.9),
        report.state,
        cash_stop,
    )
    client.cancel_order.assert_not_awaited()


async def test_sweeper_keeps_surviving_tp_after_venue_guard_revokes_modified_stop(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Revoking a modified stop-loss on the venue leaves a covered take-profit kept.

    Given: A 1.0 BTC cash long with a kept 0.6 BTC stop-loss and a kept 0.4 BTC
        take-profit sell.
    When: The venue guard revokes the stop-loss after Kraken reports an amended
        0.9 BTC size, the position shrinks to 0.8 BTC, and the sweeper runs.
    Then: Only the revoked stop-loss receives a sweep cancel command while the
        covered 0.4 BTC take-profit remains kept.
    """
    await seed_position(halt_repo, 1.0)
    stop_loss = halt_order("sl-amended", quantity=0.6, age=timedelta(minutes=20))
    stop_loss.order_type = "stop-loss"
    take_profit = halt_order("tp-kept", quantity=0.4, age=timedelta(minutes=10))
    take_profit.order_type = "take-profit"
    await add_rows(halt_repo, stop_loss, take_profit)

    report = await stop(halt_repo)
    episode_id = report.state.episode_id
    assert episode_id is not None
    assert await _cancels(halt_repo) == []

    client = MagicMock(spec=ExchangeClientBase)
    client.cancel_order = AsyncMock(
        return_value=replace(
            _venue_snapshot("sl-amended", amount=0.9), status=ExchangeOrderStatusEnum.CANCELED
        )
    )
    client.get_orders = AsyncMock(
        return_value=[
            _venue_snapshot("sl-amended", side=OrderSideEnum.SELL, amount=0.9),
            _venue_snapshot("tp-kept", side=OrderSideEnum.SELL, amount=0.4),
        ]
    )
    guard = LiveHaltVenueGuard(halt_repo, client, "kraken", HALT_WALLET, SequenceTracker())
    await guard.enforce()

    trim_order = halt_order("trim-fill", side="sell", quantity=0.2, status="filled")
    trim_fill = halt_event("trim-fill", side="sell", size=0.2)
    await add_rows(halt_repo, trim_order, trim_fill)
    async with halt_repo.session() as session:
        await session.execute(
            update(Position)
            .where(
                Position.wallet_public_id == HALT_WALLET,
                Position.instrument_public_id == HALT_INSTRUMENT,
                where_current_revision(Position.known_to),
            )
            .values(quantity=0.8, source_venue_event_id=trim_fill.id)
        )
        await session.commit()

    await LiveHaltSweeper(halt_repo).run_once()
    assert [row.client_order_id for row in await _cancels(halt_repo)] == ["sl-amended"]
    async with halt_repo.session() as session:
        decisions = await latest_order_decisions(session, episode_id)
    assert decisions[stop_loss.public_id].decision == "cancel"
    assert decisions[stop_loss.public_id].reason == "venue_attribute_mismatch"
    assert decisions[take_profit.public_id].decision == "keep"


async def test_sweeper_defers_stale_exceeds_position_when_guard_revokes_between_phases(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Defer a sibling exceeds_position cancel when a higher-priority stop revokes mid-sweep.

    Given: A 1.0 BTC cash long with a kept 0.6 BTC stop-loss and 0.4 BTC take-profit,
        trimmed to 0.8 BTC before the sweep runs.
    When: ``_decide_before_lock`` finishes first (keeping the 0.6 BTC stop-loss and
        marking the 0.4 BTC take-profit ``exceeds_position``), and ``guard.enforce()``
        commits ``venue_attribute_mismatch`` on the stop-loss before the sweep enters
        its writer lock.
    Then: The sweep inserts a cancel only for ``sl-amended``, defers ``tp-kept`` to
        ``wait`` instead of cancelling it on stale budget, and the next sweep re-keeps
        ``tp-kept`` cleanly.
    """
    await seed_position(halt_repo, 1.0)
    stop_loss = halt_order("sl-amended", quantity=0.6, age=timedelta(minutes=20))
    stop_loss.order_type = "stop-loss"
    take_profit = halt_order("tp-kept", quantity=0.4, age=timedelta(minutes=10))
    take_profit.order_type = "take-profit"
    await add_rows(halt_repo, stop_loss, take_profit)

    report = await stop(halt_repo)
    episode_id = report.state.episode_id
    assert episode_id is not None
    assert await _cancels(halt_repo) == []

    trim_order = halt_order("trim-interleave", side="sell", quantity=0.2, status="filled")
    trim_fill = halt_event("trim-interleave", side="sell", size=0.2)
    await add_rows(halt_repo, trim_order, trim_fill)
    async with halt_repo.session() as session:
        await session.execute(
            update(Position)
            .where(
                Position.wallet_public_id == HALT_WALLET,
                Position.instrument_public_id == HALT_INSTRUMENT,
                where_current_revision(Position.known_to),
            )
            .values(quantity=0.8, source_venue_event_id=trim_fill.id)
        )
        await session.commit()

    client = MagicMock(spec=ExchangeClientBase)
    client.cancel_order = AsyncMock(
        return_value=replace(
            _venue_snapshot("sl-amended", amount=0.9), status=ExchangeOrderStatusEnum.CANCELED
        )
    )
    client.get_orders = AsyncMock(
        return_value=[
            _venue_snapshot("sl-amended", side=OrderSideEnum.SELL, amount=0.9),
            _venue_snapshot("tp-kept", side=OrderSideEnum.SELL, amount=0.4),
        ]
    )
    guard = LiveHaltVenueGuard(halt_repo, client, "kraken", HALT_WALLET, SequenceTracker())
    real_decide = live_halt_sweep._decide_before_lock

    async def decide_then_revoke(
        repo: SQLAlchemyRepository,
    ) -> tuple[LiveHaltState, dict[str, HaltOrderDecision]]:
        """Run pre-lock calculation first, then commit the venue guard revocation."""
        state, decisions = await real_decide(repo)
        assert decisions[stop_loss.public_id].decision == "keep"
        assert decisions[take_profit.public_id].decision == "cancel"
        assert decisions[take_profit.public_id].reason == "exceeds_position"
        await guard.enforce()
        return state, decisions

    with patch.object(live_halt_sweep, "_decide_before_lock", side_effect=decide_then_revoke):
        await LiveHaltSweeper(halt_repo).run_once()

    assert [row.client_order_id for row in await _cancels(halt_repo)] == ["sl-amended"]
    async with halt_repo.session() as session:
        mid_decisions = await latest_order_decisions(session, episode_id)
    assert mid_decisions[stop_loss.public_id].decision == "cancel"
    assert mid_decisions[stop_loss.public_id].reason == "venue_attribute_mismatch"
    assert mid_decisions[take_profit.public_id].decision == "wait"
    assert mid_decisions[take_profit.public_id].reason == "pending_evaluation"

    await LiveHaltSweeper(halt_repo).run_once()
    assert [row.client_order_id for row in await _cancels(halt_repo)] == ["sl-amended"]
    async with halt_repo.session() as session:
        final_decisions = await latest_order_decisions(session, episode_id)
    assert final_decisions[take_profit.public_id].decision == "keep"
    assert final_decisions[take_profit.public_id].reason == "cash_sell_covered"


def test_reconcile_defers_stale_exceeds_position_preserving_wait_since() -> None:
    """Preserve original wait_since when deferring a sibling after a budget consumer ends.

    Given: A pre-lock kept stop-loss that disappeared before the lock, a take-profit
        previously waiting since ``earlier`` now marked ``exceeds_position``, and an
        exposure-increasing buy on the same wallet and asset.
    When: ``_reconcile_decisions_under_lock`` reconciles the decisions.
    Then: The take-profit is deferred to ``wait`` keeping ``earlier``, while the
        exposure-increasing buy still cancels immediately.
    """
    stop_loss = halt_order("sl-gone", quantity=0.6)
    take_profit = halt_order("tp-wait", quantity=0.4)
    buy_order = halt_order("buy-cancel", side="buy", quantity=0.2)
    earlier = datetime.now(UTC) - timedelta(seconds=45)
    prior_wait = live_halt_sweep.StoredOrderDecision(
        target_command_public_id=take_profit.public_id,
        client_order_id=take_profit.client_order_id,
        decision="wait",
        reason="position_behind_fills",
        wait_since=earlier,
        decided_at=earlier,
    )
    gone_stop = HaltOrderDecision(
        target_command_public_id=stop_loss.public_id,
        client_order_id=stop_loss.client_order_id,
        exchange=stop_loss.exchange,
        instrument=stop_loss.instrument,
        wallet_public_id=stop_loss.wallet_public_id,
        decision="keep",
        reason="cash_sell_covered",
    )
    stale_tp = HaltOrderDecision(
        target_command_public_id=take_profit.public_id,
        client_order_id=take_profit.client_order_id,
        exchange=take_profit.exchange,
        instrument=take_profit.instrument,
        wallet_public_id=take_profit.wallet_public_id,
        decision="cancel",
        reason="exceeds_position",
    )
    cancel_buy = HaltOrderDecision(
        target_command_public_id=buy_order.public_id,
        client_order_id=buy_order.client_order_id,
        exchange=buy_order.exchange,
        instrument=buy_order.instrument,
        wallet_public_id=buy_order.wallet_public_id,
        decision="cancel",
        reason="increases_exposure",
    )
    reconciled = _reconcile_decisions_under_lock(
        [
            live_halt_sweep._EpisodeOrder(take_profit, None),
            live_halt_sweep._EpisodeOrder(buy_order, None),
        ],
        {
            stop_loss.public_id: gone_stop,
            take_profit.public_id: stale_tp,
            buy_order.public_id: cancel_buy,
        },
        {take_profit.public_id: prior_wait},
        datetime.now(UTC),
    )
    assert reconciled[take_profit.public_id].decision == "wait"
    assert reconciled[take_profit.public_id].wait_since == earlier
    assert reconciled[buy_order.public_id].decision == "cancel"
    assert reconciled[buy_order.public_id].reason == "increases_exposure"
