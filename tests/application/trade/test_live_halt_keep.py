"""Tests for live halt keep/wait/cancel decisions and store helpers (#601 Part 1)."""

import asyncio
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

from snapper.application.trade import live_halt_keep
from snapper.application.trade.live_halt import HaltWrite
from snapper.application.trade.live_halt_keep import KEEP_WAIT_DEADLINE
from snapper.application.trade.live_halt_keep import HaltOrderDecision
from snapper.application.trade.live_halt_keep import KeepEpisodeContext
from snapper.application.trade.live_halt_keep import decide_working_orders
from snapper.application.trade.live_halt_keep import evaluate_halt_episode_orders
from snapper.application.trade.live_halt_keep import order_keep_priority
from snapper.application.trade.live_halt_keep import record_order_decisions
from snapper.core.live_halt_risk import LIVE_HALT_ORDER_DECISION_TYPE
from snapper.core.live_halt_risk import live_halt_cancel_key
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.data.live_halt_store import LiveHaltEvidenceError
from snapper.data.live_halt_store import PositionBehindFillsError
from snapper.data.live_halt_store import cash_market_evidence
from snapper.data.live_halt_store import latest_order_decisions
from snapper.data.live_halt_store import open_cash_sells
from snapper.data.live_wallet_inventory import wallet_limit_price
from snapper.data.models import Control
from snapper.data.models import LiveWalletReservation
from snapper.data.models import Position
from snapper.data.models import TradeCommand
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from tests.helpers.live_halt import HALT_INSTRUMENT
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import SYSTEM_ACTOR
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_event
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_position


@pytest.fixture
async def halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated SQLite repository with schema initialized."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'halt_keep.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


async def _reserve_cash_sell(
    repository: SQLAlchemyRepository,
    order: TradeCommand,
    *,
    halt_episode_id: str | None = None,
) -> None:
    """Create an open Kraken wallet reservation for ``order``."""
    terms = WalletOrderTerms(
        order.instrument,
        order.side,
        order.order_type,
        wallet_decimal(order.quantity),
        wallet_limit_price(order.order_type, order.price),
        order.leverage,
        order.reduce_only,
    )
    intent = terms.document()
    if halt_episode_id is not None:
        intent["halt_episode_id"] = halt_episode_id
    async with repository.session() as session:
        session.add(
            LiveWalletReservation(
                wallet_id=order.wallet_public_id,
                client_id=order.client_order_id,
                intent=intent,
                upper_eur="1",
            )
        )
        await session.commit()


async def _record_sweep_cancel(
    repository: SQLAlchemyRepository, episode_id: str, target: TradeCommand
) -> None:
    """Insert an episode sweep cancel targeting ``target``."""
    now = datetime.now(UTC)
    cancel = TradeCommand(
        public_id=str(uuid7()),
        command_type="cancel",
        shard_key=target.shard_key,
        wallet_public_id=target.wallet_public_id,
        exchange=target.exchange,
        instrument=target.instrument,
        mode="live",
        strategy_id=target.strategy_id,
        client_order_id=target.client_order_id,
        venue_client_id=target.venue_client_id,
        side=target.side,
        order_type=target.order_type,
        quantity=target.quantity,
        status="created",
        created_at=now,
        supersedes_command_id=target.public_id,
        idempotency_key=live_halt_cancel_key(episode_id, target.public_id, 1),
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=now,
    )
    await add_rows(repository, cancel)


async def _set_position_quantity(
    repository: SQLAlchemyRepository, quantity: float, consumed_event_id: int
) -> None:
    """Update the seeded live position row to a new quantity and event watermark."""
    async with repository.session() as session:
        await session.execute(
            update(Position)
            .where(
                Position.wallet_public_id == HALT_WALLET,
                Position.instrument_public_id == HALT_INSTRUMENT,
                where_current_revision(Position.known_to),
            )
            .values(quantity=quantity, source_venue_event_id=consumed_event_id)
        )
        await session.commit()


async def _decision_control_rows(
    repository: SQLAlchemyRepository, episode_id: str
) -> list[Control]:
    """Load persisted ``live-halt-order-decision`` control rows for an episode."""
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


async def test_partly_filled_stop_loss_stays_using_remaining_quantity(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """A partly filled stop-loss is evaluated on remaining quantity, not original size.

    Given: A cash long of 1.0 BTC and a 1.0 BTC stop-loss sell that already filled 0.4 BTC
        (projected position is now 0.6 BTC).
    When: Decisions are computed for the episode.
    Then: The stop-loss stays kept with remaining quantity 0.6 BTC.
    """
    episode_id = str(uuid7())
    await seed_position(halt_repo, 1.0)
    stop_loss = halt_order("sl-partial", quantity=1.0, status="partially_filled")
    stop_loss.order_type = "stop-loss"
    partial_fill = halt_event("sl-partial", side="sell", size=0.4)
    await add_rows(halt_repo, stop_loss, partial_fill)
    await _set_position_quantity(halt_repo, 0.6, partial_fill.id)

    evaluation = await evaluate_halt_episode_orders(halt_repo, episode_id)
    decision = evaluation.decisions[stop_loss.public_id]
    assert decision.decision == "keep"
    assert decision.reason == "cash_sell_covered"
    assert decision.remaining_quantity == Decimal("0.6")


async def test_two_sells_that_exceed_position_keep_stop_and_oldest_first(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Competing cash sells are prioritized stop types first, then take-profit, then oldest.

    Given: A cash long of 1.0 BTC with an older limit sell (0.5), a newer take-profit (0.5),
        and a newest stop-loss (0.6).
    When: Decisions are evaluated.
    Then: Stop-loss ranks first and stays (0.6), take-profit (0.5) exceeds remaining 0.4 and
        is cancelled, and limit (0.5) also exceeds remaining 0.4 and is cancelled; when a
        0.4 take-profit and 0.4 limit compete after the 0.6 stop-loss, the take-profit stays.
    """
    episode_id = str(uuid7())
    await seed_position(halt_repo, 1.0)
    old_limit = halt_order("old-limit", quantity=0.5, age=timedelta(minutes=40))
    tp_order = halt_order("tp-fit", quantity=0.4, age=timedelta(minutes=20))
    tp_order.order_type = "take-profit"
    stop_loss = halt_order("stop-new", quantity=0.6, age=timedelta(minutes=5))
    stop_loss.order_type = "stop-loss"
    await add_rows(halt_repo, old_limit, tp_order, stop_loss)

    assert order_keep_priority(stop_loss) < order_keep_priority(tp_order)
    assert order_keep_priority(tp_order) < order_keep_priority(old_limit)

    evaluation = await evaluate_halt_episode_orders(halt_repo, episode_id)
    assert evaluation.decisions[stop_loss.public_id].decision == "keep"
    assert evaluation.decisions[tp_order.public_id].decision == "keep"
    assert evaluation.decisions[old_limit.public_id].decision == "cancel"
    assert evaluation.decisions[old_limit.public_id].reason == "exceeds_position"


async def test_admitted_sell_and_unsettled_filled_exit_reduce_available_room(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Sells admitted under the stop and filled-but-unsettled exits count in other open sells.

    Given: A cash long of 1.0 BTC, a 0.3 sell admitted under this stop episode, a 0.3 filled
        exit whose wallet reservation is still open, and two pre-stop stops (0.4 and 0.2).
    When: Decisions are evaluated.
    Then: Only 0.4 fits beside the 0.6 of non-candidate open sells; the 0.4 stop stays and
        the 0.2 stop is cancelled.
    """
    episode_id = str(uuid7())
    await seed_position(halt_repo, 1.0)
    admitted = halt_order("admitted-sell", quantity=0.3, age=timedelta(minutes=1))
    unsettled_exit = halt_order("unsettled-exit", quantity=0.3, status="filled")
    stop_fit = halt_order("stop-fit", quantity=0.4, age=timedelta(minutes=20))
    stop_fit.order_type = "stop-loss"
    stop_over = halt_order("stop-over", quantity=0.2, age=timedelta(minutes=10))
    stop_over.order_type = "stop-loss"
    await add_rows(halt_repo, admitted, unsettled_exit, stop_fit, stop_over)
    other_buy = halt_order("other-buy", side="buy", quantity=0.2)
    margin_legacy = halt_order("margin-legacy", side="sell", quantity=0.2, leverage=2)
    await add_rows(halt_repo, other_buy, margin_legacy)
    await _reserve_cash_sell(halt_repo, admitted, halt_episode_id=episode_id)
    await _reserve_cash_sell(halt_repo, unsettled_exit)
    await _reserve_cash_sell(halt_repo, other_buy)

    async with halt_repo.session() as session:
        sells = await open_cash_sells(session, HALT_WALLET, "BTC")
    assert {item.client_order_id for item in sells} == {
        "admitted-sell",
        "unsettled-exit",
        "stop-fit",
        "stop-over",
    }

    evaluation = await evaluate_halt_episode_orders(halt_repo, episode_id)
    assert admitted.public_id not in evaluation.decisions
    assert evaluation.decisions[stop_fit.public_id].decision == "keep"
    assert evaluation.decisions[stop_over.public_id].decision == "cancel"


async def test_cancelled_order_is_never_kept_again_and_does_not_block_siblings(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Once a cancel was requested in this episode, the order stays cancelled and claims nothing.

    Given: A cash long of 1.0 BTC, an older stop of 0.8 already cancelled in this episode,
        and a newer stop of 1.0 without a cancel.
    When: Decisions are evaluated in episode 1, then again in a fresh episode 2.
    Then: In episode 1 the cancelled stop stays cancelled and the 1.0 stop is kept; in
        episode 2 (second stop) the older stop is eligible again and kept first.
    """
    episode_1 = str(uuid7())
    episode_2 = str(uuid7())
    await seed_position(halt_repo, 1.0)
    first_stop = halt_order("first-stop", quantity=0.8, age=timedelta(minutes=30))
    first_stop.order_type = "stop-loss"
    second_stop = halt_order("second-stop", quantity=1.0, age=timedelta(minutes=10))
    second_stop.order_type = "stop-loss"
    await add_rows(halt_repo, first_stop, second_stop)
    await _reserve_cash_sell(halt_repo, first_stop)
    await _record_sweep_cancel(halt_repo, episode_1, first_stop)

    eval_1 = await evaluate_halt_episode_orders(halt_repo, episode_1)
    assert eval_1.decisions[first_stop.public_id].decision == "cancel"
    assert eval_1.decisions[first_stop.public_id].reason == "already_cancelled"
    assert eval_1.decisions[second_stop.public_id].decision == "keep"

    eval_2 = await evaluate_halt_episode_orders(halt_repo, episode_2)
    assert eval_2.decisions[first_stop.public_id].decision == "keep"
    assert eval_2.decisions[second_stop.public_id].decision == "cancel"


async def test_immediate_rules_cover_margin_futures_buys_eur_base_and_other_venues(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Venue reduce-only orders keep iff flagged; buys, EUR-base cash and unfenced venues cancel.

    Given: Margin reduce-only, margin non-reduce-only, futures reduce-only, futures plain,
        cash buy, EUR-USD cash sell, Coinbase cash sell, and invalid zero-qty sell.
    When: decide_working_orders evaluates them without touching the database.
    Then: Only reduce-only margin and futures orders are kept; all others cancel immediately.
    """
    episode_id = str(uuid7())
    margin_ro = halt_order("m-ro", side="buy", leverage=2)
    margin_ro.reduce_only = True
    margin_plain = halt_order("m-plain", side="buy", leverage=2)
    futures_ro = halt_order("f-ro", side="buy", exchange="kraken_futures")
    futures_ro.reduce_only = True
    futures_plain = halt_order("f-plain", side="sell", exchange="kraken_futures")
    cash_buy = halt_order("c-buy", side="buy")
    eur_sell = halt_order("eur-sell", side="sell")
    eur_sell.instrument = "EUR-USD"
    coinbase_sell = halt_order("cb-sell", side="sell", exchange="coinbase")
    coinbase_margin = halt_order("cb-margin", side="sell", exchange="coinbase", leverage=2)
    bad_qty = halt_order("bad-qty", side="sell", quantity=0.0)

    decisions = await decide_working_orders(
        halt_repo,
        [
            margin_ro,
            margin_plain,
            futures_ro,
            futures_plain,
            cash_buy,
            eur_sell,
            coinbase_sell,
            coinbase_margin,
            bad_qty,
        ],
        KeepEpisodeContext(episode_id=episode_id),
    )
    assert decisions[margin_ro.public_id].decision == "keep"
    assert decisions[margin_ro.public_id].reason == "venue_reduce_only"
    assert decisions[margin_plain.public_id].decision == "cancel"
    assert decisions[margin_plain.public_id].reason == "missing_reduce_only"
    assert decisions[futures_ro.public_id].decision == "keep"
    assert decisions[futures_plain.public_id].decision == "cancel"
    assert decisions[cash_buy.public_id].decision == "cancel"
    assert decisions[eur_sell.public_id].decision == "cancel"
    assert decisions[eur_sell.public_id].reason == "settlement_currency_base"
    assert decisions[coinbase_sell.public_id].decision == "cancel"
    assert decisions[coinbase_sell.public_id].reason == "unsupported_venue"
    assert decisions[coinbase_margin.public_id].decision == "cancel"
    assert decisions[coinbase_margin.public_id].reason == "increases_exposure"
    assert decisions[bad_qty.public_id].decision == "cancel"


async def test_read_failure_waits_two_minutes_across_restart_then_cancels(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Transient read failures persist wait_since once, stay waiting <2m, and cancel >=2m.

    Given: A cash sell whose evidence read fails repeatedly across process restarts.
    When: Evaluated at t=0, t=90s, and t=120s, persisting changed decisions as control rows.
    Then: t=0 writes one 'wait' row, t=90s keeps 'wait' without writing a duplicate row,
        and t=120s transitions to 'cancel' ('wait_expired') and writes the second row.
    """
    episode_id = str(uuid7())
    await seed_position(halt_repo, 1.0)
    sell = halt_order("sl-wait", quantity=0.5)
    sell.order_type = "stop-loss"
    await add_rows(halt_repo, sell)
    t0 = datetime(2026, 12, 25, 10, 0, 0, tzinfo=UTC)
    tracker = SequenceTracker()

    with patch.object(live_halt_keep, "open_cash_sells", AsyncMock(side_effect=RuntimeError("db"))):
        eval_0 = await evaluate_halt_episode_orders(halt_repo, episode_id, now=t0)
        assert eval_0.decisions[sell.public_id].decision == "wait"
        assert eval_0.decisions[sell.public_id].wait_since == t0
        async with halt_repo.session() as session:
            written_0 = record_order_decisions(
                session,
                episode_id,
                eval_0.decisions,
                eval_0.previous_decisions,
                HaltWrite(SYSTEM_ACTOR, t0, tracker),
            )
            await session.commit()
        assert len(written_0) == 1

        t1 = t0 + timedelta(seconds=90)
        eval_1 = await evaluate_halt_episode_orders(halt_repo, episode_id, now=t1)
        assert eval_1.decisions[sell.public_id].decision == "wait"
        assert eval_1.decisions[sell.public_id].wait_since == t0
        async with halt_repo.session() as session:
            written_1 = record_order_decisions(
                session,
                episode_id,
                eval_1.decisions,
                eval_1.previous_decisions,
                HaltWrite(SYSTEM_ACTOR, t1, tracker),
            )
            await session.commit()
        assert written_1 == []

        t2 = t0 + KEEP_WAIT_DEADLINE
        eval_2 = await evaluate_halt_episode_orders(halt_repo, episode_id, now=t2)
        assert eval_2.decisions[sell.public_id].decision == "cancel"
        assert eval_2.decisions[sell.public_id].reason == "wait_expired"
        async with halt_repo.session() as session:
            written_2 = record_order_decisions(
                session,
                episode_id,
                eval_2.decisions,
                eval_2.previous_decisions,
                HaltWrite(SYSTEM_ACTOR, t2, tracker),
            )
            await session.commit()
        assert len(written_2) == 1

    rows = await _decision_control_rows(halt_repo, episode_id)
    assert len(rows) == 2


async def test_position_behind_fills_and_timeout_wait_then_recover(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """A lagging position projection or 2 s session timeout waits, then recovers to keep.

    Given: A cash long with an unconsumed durable fill ahead of Position.source_venue_event_id.
    When: Evaluated while behind, during a session timeout, and after projection catches up.
    Then: Both behind-fills and timeout yield 'wait', and catching up yields 'keep'.
    """
    episode_id = str(uuid7())
    await seed_position(halt_repo, 1.0)
    sell = halt_order("sl-lag", quantity=0.5)
    sell.order_type = "stop-loss"
    unconsumed = halt_event("late-buy", side="buy", size=0.2)
    await add_rows(halt_repo, sell, unconsumed)
    t0 = datetime(2026, 12, 25, 10, 0, 0, tzinfo=UTC)

    async with halt_repo.session() as session:
        with pytest.raises(PositionBehindFillsError):
            await cash_market_evidence(
                session, HALT_WALLET, HALT_INSTRUMENT, ("kraken", HALT_MARKET)
            )

    eval_lag = await evaluate_halt_episode_orders(halt_repo, episode_id, now=t0)
    assert eval_lag.decisions[sell.public_id].decision == "wait"
    assert eval_lag.decisions[sell.public_id].reason == "position_behind_fills"

    second_wallet_sell = halt_order("sl-other-wallet", quantity=0.5)
    second_wallet_sell.wallet_public_id = str(uuid7())
    calls = 0

    async def slow_on_second(*_args: object, **_kwargs: object) -> list[object]:
        """Return cleanly for the first group, then sleep past timeout on the second."""
        nonlocal calls
        calls += 1
        if calls == 1:
            return []
        await asyncio.sleep(1.0)
        return []

    with patch.object(live_halt_keep, "open_cash_sells", side_effect=slow_on_second):
        timeout_decisions = await decide_working_orders(
            halt_repo,
            [sell, second_wallet_sell],
            KeepEpisodeContext(episode_id=episode_id, now=t0),
            timeout=0.05,
        )
    assert timeout_decisions[sell.public_id].decision == "wait"
    assert timeout_decisions[sell.public_id].reason == "position_behind_fills"
    assert timeout_decisions[second_wallet_sell.public_id].decision == "wait"
    assert timeout_decisions[second_wallet_sell.public_id].reason == "evidence_read_failed"

    await add_rows(halt_repo, halt_order("late-buy", side="buy", quantity=0.2, status="filled"))
    await _set_position_quantity(halt_repo, 1.2, unconsumed.id)
    eval_ok = await evaluate_halt_episode_orders(
        halt_repo, episode_id, now=t0 + timedelta(seconds=30)
    )
    assert eval_ok.decisions[sell.public_id].decision == "keep"
    async with halt_repo.session() as session:
        record_order_decisions(
            session,
            episode_id,
            eval_ok.decisions,
            eval_ok.previous_decisions,
            HaltWrite(SYSTEM_ACTOR, t0 + timedelta(seconds=30), SequenceTracker()),
        )
        await session.commit()
    async with halt_repo.session() as session:
        stored = await latest_order_decisions(session, episode_id)
    assert stored[sell.public_id].decision == "keep"
    assert stored[sell.public_id].wait_since is None


async def test_unproven_product_flat_position_zero_remaining_and_malformed_controls(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Ambiguous/non-cash evidence cancels at once, zero-remaining fits, bad controls skip.

    Given: Missing instrument, margin-attributed position, flat position, fully-filled
        working stop (remaining=0), ambiguous duplicate position rows, and malformed control rows.
    When: Evaluated through decide_working_orders, cash_market_evidence, and latest_order_decisions.
    Then: Unproven/non-cash/flat orders cancel immediately, remaining=0 keeps when covered,
        duplicate position rows raise LiveHaltEvidenceError, and malformed controls are ignored.
    """
    episode_id = str(uuid7())
    await seed_position(halt_repo, 1.0, leverage=2)
    margin_pos_sell = halt_order("cash-on-margin-pos", quantity=0.5)
    unknown_inst = halt_order("unknown-inst", quantity=0.5)
    unknown_inst.instrument = "DOGE-USD"
    await add_rows(halt_repo, margin_pos_sell, unknown_inst)

    eval_margin = await evaluate_halt_episode_orders(halt_repo, episode_id)
    assert eval_margin.decisions[margin_pos_sell.public_id].decision == "cancel"
    assert eval_margin.decisions[margin_pos_sell.public_id].reason == "increases_exposure"
    assert eval_margin.decisions[unknown_inst.public_id].decision == "cancel"
    assert eval_margin.decisions[unknown_inst.public_id].reason == "unproven_evidence"

    with patch.object(
        live_halt_keep,
        "cash_market_evidence",
        AsyncMock(side_effect=RuntimeError("unexpected")),
    ):
        err_decisions = await decide_working_orders(
            halt_repo, [margin_pos_sell], KeepEpisodeContext(episode_id=episode_id)
        )
    assert err_decisions[margin_pos_sell.public_id].decision == "wait"

    now = datetime.now(UTC)
    async with halt_repo.session() as session:
        session.add_all(
            (
                Control(
                    transport="system",
                    direction="inbound",
                    message_type=LIVE_HALT_ORDER_DECISION_TYPE,
                    outcome="ok",
                    payload="{not-json",
                    client_public_id=episode_id,
                    session_id=str(uuid7()),
                    sequence_id=1,
                    timestamp=now,
                ),
                Control(
                    transport="system",
                    direction="inbound",
                    message_type=LIVE_HALT_ORDER_DECISION_TYPE,
                    outcome="ok",
                    payload="[]",
                    client_public_id=episode_id,
                    session_id=str(uuid7()),
                    sequence_id=2,
                    timestamp=now,
                ),
                Control(
                    transport="system",
                    direction="inbound",
                    message_type=LIVE_HALT_ORDER_DECISION_TYPE,
                    outcome="ok",
                    payload='{"target_command_public_id":"x","client_order_id":"c","decision":"bogus","reason":"r"}',
                    client_public_id=episode_id,
                    session_id=str(uuid7()),
                    sequence_id=3,
                    timestamp=now,
                ),
                Control(
                    transport="system",
                    direction="inbound",
                    message_type=LIVE_HALT_ORDER_DECISION_TYPE,
                    outcome="ok",
                    payload='{"target_command_public_id":"x","client_order_id":"c","decision":"wait","reason":"r","wait_since":123}',
                    client_public_id=episode_id,
                    session_id=str(uuid7()),
                    sequence_id=4,
                    timestamp=now,
                ),
                Control(
                    transport="system",
                    direction="inbound",
                    message_type=LIVE_HALT_ORDER_DECISION_TYPE,
                    outcome="ok",
                    payload='{"target_command_public_id":"x","client_order_id":"c","decision":"wait","reason":"r","wait_since":"bad-ts"}',
                    client_public_id=episode_id,
                    session_id=str(uuid7()),
                    sequence_id=5,
                    timestamp=now,
                ),
            )
        )
        await session.commit()

    async with halt_repo.session() as session:
        assert await latest_order_decisions(session, episode_id) == {}
    fake_session = AsyncMock()
    dup_scalars = MagicMock()
    dup_scalars.all.return_value = [MagicMock(), MagicMock()]
    fake_session.scalars.return_value = dup_scalars
    with pytest.raises(LiveHaltEvidenceError, match="ambiguous"):
        await cash_market_evidence(
            fake_session, HALT_WALLET, HALT_INSTRUMENT, ("kraken", HALT_MARKET)
        )


async def test_flat_unattributed_and_zero_remaining_cash_branches(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Flat, unattributed-product, and zero-remaining cash sells follow exact rules.

    Given: A flat cash position, an unattributed (missing opening command) cash position,
        and a 1.0 cash position with a 0.5 stop that already filled 0.5 (remaining=0) both
        with and without an excessive competing sell.
    When: Decisions are computed.
    Then: Flat and unattributed cancel; remaining=0 keeps when committed <= position and
        cancels when committed > position.
    """
    episode_id = str(uuid7())
    await seed_position(halt_repo, 1.0)
    done_stop = halt_order("done-stop", quantity=0.5, status="partially_filled")
    done_stop.order_type = "stop-loss"
    fill_all = halt_event("done-stop", side="sell", size=0.5)
    await add_rows(halt_repo, done_stop, fill_all)
    await _set_position_quantity(halt_repo, 0.5, fill_all.id)

    eval_ok = await evaluate_halt_episode_orders(halt_repo, episode_id)
    assert eval_ok.decisions[done_stop.public_id].decision == "keep"
    assert eval_ok.decisions[done_stop.public_id].remaining_quantity == Decimal(0)

    excess_other = halt_order("excess-other", quantity=0.8, status="filled")
    await add_rows(halt_repo, excess_other)
    await _reserve_cash_sell(halt_repo, excess_other)
    eval_over = await evaluate_halt_episode_orders(halt_repo, episode_id)
    assert eval_over.decisions[done_stop.public_id].decision == "cancel"

    await _set_position_quantity(halt_repo, 0.0, fill_all.id)
    eval_flat = await evaluate_halt_episode_orders(halt_repo, episode_id)
    assert eval_flat.decisions[done_stop.public_id].decision == "cancel"

    await _set_position_quantity(halt_repo, 5.0, fill_all.id)
    eval_unattr = await evaluate_halt_episode_orders(halt_repo, episode_id)
    assert eval_unattr.decisions[done_stop.public_id].decision == "cancel"
    assert eval_unattr.decisions[done_stop.public_id].reason == "unproven_evidence"

    bad_side_fill = halt_event("done-stop", side="hold", size=0.1)
    bad_side_fill.client_order_id = None
    await add_rows(halt_repo, bad_side_fill)
    await _set_position_quantity(halt_repo, 0.5, bad_side_fill.id)
    eval_bad_fill = await evaluate_halt_episode_orders(halt_repo, episode_id)
    assert eval_bad_fill.decisions[done_stop.public_id].decision == "cancel"
    assert eval_bad_fill.decisions[done_stop.public_id].reason == "unproven_evidence"


def test_keep_decision_timeout_relaxed_by_default() -> None:
    """Give halt-keep evidence reads the relaxed bound under loaded xdist hosts.

    Given: A normal test that does not apply ``@pytest.mark.halt_read_bound``.
    When: ``relax_halt_read_bound`` runs before the test body.
    Then: ``KEEP_DECISION_TIMEOUT_SECONDS`` and the ``timeout`` kw-only defaults
        on ``evaluate_halt_episode_orders`` and ``decide_working_orders`` are
        all set to ``60.0`` seconds.
    """
    assert live_halt_keep.KEEP_DECISION_TIMEOUT_SECONDS == 60.0
    for fn in (
        live_halt_keep.evaluate_halt_episode_orders,
        live_halt_keep.decide_working_orders,
    ):
        assert fn.__kwdefaults__ is not None
        assert fn.__kwdefaults__["timeout"] == 60.0


@pytest.mark.halt_read_bound
def test_keep_decision_timeout_preserves_production_bound_when_marked() -> None:
    """Keep the 2-second production bound when a test opts in with ``halt_read_bound``.

    Given: A test decorated with ``@pytest.mark.halt_read_bound``.
    When: ``relax_halt_read_bound`` runs before the test body.
    Then: ``KEEP_DECISION_TIMEOUT_SECONDS`` and the ``timeout`` kw-only defaults
        on ``evaluate_halt_episode_orders`` and ``decide_working_orders`` stay
        at the production ``2.0``-second bound.
    """
    assert live_halt_keep.KEEP_DECISION_TIMEOUT_SECONDS == 2.0
    for fn in (
        live_halt_keep.evaluate_halt_episode_orders,
        live_halt_keep.decide_working_orders,
    ):
        assert fn.__kwdefaults__ is not None
        assert fn.__kwdefaults__["timeout"] == 2.0


async def test_revoked_cancel_decision_does_not_consume_budget_of_surviving_cash_sell(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """A persisted cancel decision without a cancel command cannot steal cash-sell budget.

    Given: A 0.8 BTC cash long with a 0.6 BTC stop-loss already marked ``cancel``
        (``venue_attribute_mismatch``) in control rows before any sweep cancel
        command exists, plus a 0.4 BTC take-profit sell.
    When: ``evaluate_halt_episode_orders`` computes decisions for the episode.
    Then: The revoked stop-loss stays ``cancel`` with its original reason and does
        not consume ``kept_total``, so the covered 0.4 BTC take-profit stays ``keep``.
    """
    episode_id = str(uuid7())
    await seed_position(halt_repo, 0.8)
    stop_loss = halt_order("sl-revoked", quantity=0.6, age=timedelta(minutes=20))
    stop_loss.order_type = "stop-loss"
    take_profit = halt_order("tp-survive", quantity=0.4, age=timedelta(minutes=10))
    take_profit.order_type = "take-profit"
    await add_rows(halt_repo, stop_loss, take_profit)

    revoked = HaltOrderDecision(
        target_command_public_id=stop_loss.public_id,
        client_order_id=stop_loss.client_order_id,
        exchange=stop_loss.exchange,
        instrument=stop_loss.instrument,
        wallet_public_id=stop_loss.wallet_public_id,
        decision="cancel",
        reason="venue_attribute_mismatch",
    )
    async with halt_repo.session() as session:
        record_order_decisions(
            session,
            episode_id,
            {stop_loss.public_id: revoked},
            {},
            HaltWrite(SYSTEM_ACTOR, datetime.now(UTC), SequenceTracker()),
        )
        await session.commit()

    evaluation = await evaluate_halt_episode_orders(halt_repo, episode_id)
    assert evaluation.decisions[stop_loss.public_id].decision == "cancel"
    assert evaluation.decisions[stop_loss.public_id].reason == "venue_attribute_mismatch"
    assert evaluation.decisions[take_profit.public_id].decision == "keep"
    assert evaluation.decisions[take_profit.public_id].reason == "cash_sell_covered"
    assert evaluation.decisions[take_profit.public_id].remaining_quantity == Decimal("0.4")
