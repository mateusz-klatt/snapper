"""Exercise the resumable cancel sweep of the live halt through its real paths."""

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.trade import live_halt_protection
from snapper.application.trade import live_halt_sweep
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import LiveHaltStateError
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import read_live_halt
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_halt_sweep import LiveHaltSweeper
from snapper.application.trade.live_halt_sweep import LiveHaltSweepReport
from snapper.application.trade.live_halt_sweep import live_halt_status
from snapper.application.trade.live_halt_sweep import sweep_live_halt
from snapper.application.trade.live_halt_venue import fail_cancel_command
from snapper.core.live_halt_risk import live_halt_cancel_attempt
from snapper.core.live_halt_risk import live_halt_cancel_key
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import Control
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Position
from snapper.data.models import TradeCommand
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository
from snapper.messaging.infrastructure.publisher import SequenceTracker
from tests.application.trade.test_live_halt_venue import _venue
from tests.helpers.live_halt import HALT_MARKET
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
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'halt.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


async def _status(repository: SQLAlchemyRepository) -> LiveHaltSweepReport:
    """Read the durable sweep state."""
    async with repository.session() as session:
        return await live_halt_status(session)


async def _cancels(repository: SQLAlchemyRepository) -> list[TradeCommand]:
    """Load the open version of every cancel command."""
    async with repository.session() as session:
        rows = await session.scalars(
            select(TradeCommand)
            .where(
                TradeCommand.command_type == "cancel", where_current_revision(TradeCommand.known_to)
            )
            .order_by(TradeCommand.created_at, TradeCommand.id)
        )
        return list(rows.all())


async def test_stop_cancels_every_working_order_once(halt_repo: SQLAlchemyRepository) -> None:
    """Reach all wallets, venues and states, and repeat without duplicates.

    Given: A resting order, one being sent, one on another venue and wallet that is
        only ``created``, a finished order and a paper order.
    When: Two stops run at once.
    Then: Each live working order has exactly one cancel, and the repeat reports
        the cancels in flight as pending, not as failures.
    """
    other = halt_order("created-only", status="created", exchange="kraken_futures")
    other.wallet_public_id = str(uuid7())
    await add_rows(
        halt_repo,
        halt_order("resting"),
        halt_order("sending", status="dispatched"),
        other,
        halt_order("done", status="filled"),
        halt_order("paper", exchange="paper"),
    )
    reports = await asyncio.gather(stop(halt_repo, "First"), stop(halt_repo, "Second"))
    first, repeated = sorted(reports, key=lambda report: report.already_latched)
    assert first.state == repeated.state and not repeated.failed
    cancels = {row.client_order_id: row.status for row in await _cancels(halt_repo)}
    assert cancels == {
        "resting": "created",
        "sending": "awaiting_target",
        "created-only": "awaiting_target",
    }
    status = await _status(halt_repo)
    assert {row.outcome for row in status.results} == {"pending"} and not status.failed


async def test_refused_cancel_is_retried_with_a_new_attempt(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Retry a cancel that the venue refused, at once on request and later in background.

    Given: A stop whose cancel the executor recorded as refused by the venue.
    When: The background sweep runs early, the owner stops again, and the next
        attempt fails long ago.
    Then: The early cycle waits, the stop retries at once, the late cycle retries too.
    """
    await add_rows(halt_repo, halt_order("resting"))
    first = (await stop(halt_repo)).results[0]
    await _refuse(halt_repo, first.cancel_command_public_id)
    assert [row.cancel_error for row in (await _status(halt_repo)).failed] == ["venue said no"]
    await LiveHaltSweeper(halt_repo).run_once()
    assert len(await _cancels(halt_repo)) == 1
    second = (await stop(halt_repo)).results[0]
    assert (second.outcome, second.attempt) == ("requested", 2)
    await _refuse(halt_repo, second.cancel_command_public_id)
    async with halt_repo.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.public_id == second.cancel_command_public_id)
            .values(timestamp=datetime.now(UTC) - timedelta(minutes=1))
        )
        await session.commit()
    await LiveHaltSweeper(halt_repo).run_once()
    latest = (await _status(halt_repo)).results[0]
    assert (latest.outcome, latest.attempt) == ("pending", 3)


async def test_protection_reports_only_reconciled_cancels_and_live_positions(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Keep protective orders in the sweep and count confirmed cancellations.

    Given: A short live position and protective and ordinary resting orders.
    When: The stop requests every cancel and the outcomes arrive in stages.
    Then: The responses show the position and only confirmed protective cancels.
    """
    await seed_position(halt_repo, -2.5)
    loss, profit, reduce, ordinary, moot = (
        halt_order(name) for name in ("loss", "profit", "reduce", "ordinary", "moot")
    )
    loss.order_type = "stop-loss"
    profit.order_type = "take-profit"
    reduce.reduce_only = True
    moot.reduce_only = True
    moot.status = "created"
    moot.exchange_order_id = None
    await add_rows(halt_repo, loss, profit, reduce, ordinary, moot)

    report = await stop(halt_repo)
    assert {row.client_order_id for row in report.results} == {
        "loss",
        "profit",
        "reduce",
        "ordinary",
        "moot",
    }
    assert report.protection.protective_cancels_state == "pending"
    assert report.protection.cancelled_protective_orders is None
    assert report.protection.open_positions is not None
    (position,) = report.protection.open_positions
    assert (position.instrument, position.side, position.quantity) == (HALT_MARKET, "short", 2.5)

    cancels = {row.client_order_id: row for row in await _cancels(halt_repo)}
    for order in (loss, reduce, ordinary, moot):
        await _settle_order_and_cancel(halt_repo, order, cancels[order.client_order_id])
    partial = (await _status(halt_repo)).protection
    assert partial.protective_cancels_state == "pending"
    assert partial.cancelled_protective_orders is not None
    assert {row.client_order_id for row in partial.cancelled_protective_orders} == {
        "loss",
        "reduce",
    }

    await _settle_order_and_cancel(halt_repo, profit, cancels["profit"])
    assert (await _status(halt_repo)).protection.protective_cancels_state == "pending"
    guard, client = _venue(halt_repo)
    client.get_orders.side_effect = TimeoutError
    with pytest.raises(TimeoutError):
        await guard.enforce()
    assert (await _status(halt_repo)).protection.protective_cancels_state == "pending"
    client.get_orders.side_effect = None
    await guard.enforce()
    protection = (await _status(halt_repo)).protection
    assert protection.protective_cancels_state == "known"
    assert protection.cancelled_protective_orders is not None
    assert {
        (row.order_type, row.reduce_only) for row in protection.cancelled_protective_orders
    } == {("stop-loss", False), ("take-profit", False), ("limit", True)}


async def test_failed_cancel_then_venue_confirmed_target(halt_repo: SQLAlchemyRepository) -> None:
    """A failed request cannot erase the venue-backed cancellation of the target.

    Given: The first attempt failed.
    When: The venue confirms the target was cancelled.
    Then: The protection report counts that order once.
    """
    loss = halt_order("loss")
    loss.reduce_only = True
    await add_rows(halt_repo, loss)
    report = await stop(halt_repo)
    await _refuse(halt_repo, report.results[0].cancel_command_public_id)
    now = datetime.now(UTC)
    await halt_repo.advance_trade_command_lifecycle(
        loss.public_id,
        TradeCommandStatusEnum.ACCEPTED,
        TradeCommandStatusEnum.CANCELLED,
        now,
        str(uuid7()),
        1,
        terminal_at=now,
    )
    guard, _ = _venue(halt_repo)
    await guard.enforce()
    protection = (await _status(halt_repo)).protection
    assert protection.protective_cancels_state == "known"
    assert protection.cancelled_protective_orders
    assert protection.cancelled_protective_orders[0].exchange_order_id == loss.exchange_order_id


async def test_venue_timeout_preserves_positions_and_caller(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A timeout in venue evidence leaves the other sessions usable.

    Given: An exposed wallet and a venue evidence timeout.
    When: The operator reads status.
    Then: Positions and the caller's latch transaction remain available.
    """
    await seed_position(halt_repo, 1)
    await stop(halt_repo)
    monkeypatch.setattr(live_halt_protection, "_venue_cancels", AsyncMock(side_effect=TimeoutError))
    async with halt_repo.session() as session:
        protection = (await live_halt_status(session)).protection
        assert protection.protective_cancels_state == "unknown"
        assert protection.open_positions
        assert (await read_live_halt(session)).latched


async def test_flat_live_projection_is_known_empty(halt_repo: SQLAlchemyRepository) -> None:
    """Keep the difference between flat and unreadable exposure.

    Given: A wallet whose live position has closed.
    When: The operator stops trading and reads the episode again.
    Then: Both reports contain a known empty collection.
    """
    await seed_position(halt_repo, 0)
    report = await stop(halt_repo)
    assert report.protection.open_positions == ()
    assert (await _status(halt_repo)).protection.open_positions == ()


async def test_nonfinite_position_is_never_reported_flat(halt_repo: SQLAlchemyRepository) -> None:
    """Avoid reporting a corrupt position as a confirmed flat account.

    Given: A position whose quantity is not finite.
    When: The stop reads the live projection.
    Then: The exposure stays unknown.
    """
    await seed_position(halt_repo, 1)
    async with halt_repo.session() as session:
        await session.execute(update(Position).values(quantity=float("inf")))
        await session.commit()
    assert (await stop(halt_repo)).protection.open_positions is None


async def test_position_timeout_does_not_claim_final_protection(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A missing projection prevents a premature follow-up.

    Given: The venue and command reads succeed.
    When: Only the open position read times out.
    Then: The report explicitly keeps protection unknown.
    """
    await stop(halt_repo)
    monkeypatch.setattr(
        live_halt_protection, "_open_positions", AsyncMock(side_effect=TimeoutError)
    )
    protection = (await _status(halt_repo)).protection
    assert protection.protective_cancels_state == "unknown"
    assert protection.open_positions is None


async def _settle_order_and_cancel(
    repo: SQLAlchemyRepository, order: TradeCommand, cancel: TradeCommand
) -> None:
    """Store the terminal command versions after the reconciliation result."""
    now = datetime.now(UTC)
    for command in (order, cancel):
        await repo.advance_trade_command_lifecycle(
            command.public_id,
            TradeCommandStatusEnum(command.status),
            TradeCommandStatusEnum.CANCELLED,
            now,
            str(uuid7()),
            1,
            terminal_at=now,
        )


async def test_stop_commits_when_optional_detail_reads_fail(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the stop and required sweep independent of optional detail reads.

    Given: A working live order and unavailable cancel and position details.
    When: The operator stops live trading.
    Then: The stop and audit commit, the cancel is requested, and details are unknown.
    """
    await add_rows(halt_repo, halt_order("resting"))
    monkeypatch.setattr(
        live_halt_protection, "latch_cancel_commands", AsyncMock(side_effect=OSError)
    )
    monkeypatch.setattr(live_halt_protection, "Position", None)
    report = await stop(halt_repo)
    assert report.state.latched and report.sweep_error is None
    assert report.results[0].outcome == "requested"
    assert report.protection.protective_cancels_state == "unknown"
    assert report.protection.cancelled_protective_orders is None
    assert report.protection.open_positions is None
    async with halt_repo.session() as session:
        assert await session.scalar(
            select(Control.id).where(Control.message_type == "live-halt-latch")
        )


async def _refuse(repository: SQLAlchemyRepository, cancel_id: str | None) -> None:
    """Record a venue refusal the way the executor does."""
    assert cancel_id is not None
    assert await fail_cancel_command(repository, cancel_id, "venue said no", SequenceTracker())
    assert not await fail_cancel_command(repository, cancel_id, "again", SequenceTracker())
    assert not await fail_cancel_command(repository, str(uuid7()), "unknown", SequenceTracker())


async def test_background_sweep_finishes_a_stop_that_never_swept(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Cancel for a trigger that only latched, and catch an order that appears late.

    Given: A drawdown trigger that commits the latch and dies.
    When: The trader's sweeper runs, then a pre-stop order is revived and it runs again.
    Then: Both orders get a cancel.
    """
    await add_rows(halt_repo, halt_order("resting"))
    async with halt_repo.session() as session:
        await latch_live_halt(session, "Drawdown", SYSTEM_ACTOR)
        await session.commit()
    sweeper = LiveHaltSweeper(halt_repo)
    await sweeper.run_once()
    await add_rows(halt_repo, halt_order("revived", status="dispatched"))
    await sweeper.run_once()
    assert {row.client_order_id for row in await _cancels(halt_repo)} == {"resting", "revived"}


async def test_order_without_episode_proof_remains_a_target(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """A recent timestamp alone cannot prove admission under this stop.

    Given: A stop from two minutes ago.
    When: An order appears without a reservation proving episode admission.
    Then: The sweep requests its cancellation.
    """
    async with halt_repo.session() as session:
        await latch_live_halt(session, "Stop", SYSTEM_ACTOR)
        await session.execute(
            update(LiveHaltLatch)
            .where(LiveHaltLatch.state == "latched")
            .values(latched_at=datetime.now(UTC) - timedelta(minutes=2))
        )
        await session.commit()
    await add_rows(halt_repo, halt_order("unproven", age=timedelta(0)))
    assert [row.client_order_id for row in (await stop(halt_repo)).results] == ["unproven"]


async def test_lost_ack_on_a_created_row_is_cancelled_when_the_venue_id_arrives(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Follow an order whose submit was in flight during the stop.

    Given: An order still ``created`` whose acknowledgement was lost, and a stop.
    When: The sweeper runs before and after the venue's accept event is recovered.
    Then: The cancel is held, then released with the recovered venue id.
    """
    await add_rows(halt_repo, halt_order("in-flight", status="created"))
    await stop(halt_repo)
    sweeper = LiveHaltSweeper(halt_repo)
    await sweeper.run_once()
    assert [(c.status, c.exchange_order_id) for c in await _cancels(halt_repo)] == [
        ("awaiting_target", None)
    ]
    accepted = halt_event("in-flight", event_type="order_accepted")
    accepted.exchange_order_id = "venue-found"
    await add_rows(halt_repo, accepted)
    await sweeper.run_once()
    assert [(c.status, c.exchange_order_id) for c in await _cancels(halt_repo)] == [
        ("created", "venue-found")
    ]


async def test_held_cancel_ends_with_its_order_even_after_a_reset(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Do not strand a held cancel whose order never reached the venue.

    Given: A held cancel for an order the executor then refused, and a reset.
    When: The sweeper runs.
    Then: The cancel ends as cancelled with the reason.
    """
    order = halt_order("refused", status="created")
    await add_rows(halt_repo, order)
    state = (await stop(halt_repo)).state
    now = datetime.now(UTC)
    await halt_repo.advance_trade_command_lifecycle(
        order.public_id,
        TradeCommandStatusEnum.CREATED,
        TradeCommandStatusEnum.REJECTED,
        now,
        str(uuid7()),
        1,
        terminal_at=now,
        last_error="live_halt_latched",
    )
    await set_live_mode(halt_repo, "halted")

    async def release(episode: str) -> LiveHaltState:
        async with halt_repo.session() as session:
            released = await reset_live_halt(session, "Reviewed", OWNER_ACTOR, episode_id=episode)
            await session.commit()
            return released

    assert state.episode_id is not None and not (await release(state.episode_id)).latched
    await LiveHaltSweeper(halt_repo).run_once()
    cancel = (await _cancels(halt_repo))[0]
    assert cancel.status == "cancelled"
    assert cancel.last_error == "target order ended without a venue order id"
    assert (await _status(halt_repo)).results == ()


async def test_sweep_failure_cannot_undo_the_stop(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Commit the latch and its audit before the sweep starts.

    Given: A working order and a sweep that crashes.
    When: The owner stops, and the fault then clears.
    Then: The latch and its audit are durable, the report names the failure, and
        the next background cycle sends the cancel.
    """
    await add_rows(halt_repo, halt_order("resting"))
    with monkeypatch.context() as broken:
        broken.setattr(live_halt_sweep, "working_live_orders", AsyncMock(side_effect=RuntimeError))
        report = await stop(halt_repo)
    assert report.state.latched and report.sweep_error == "RuntimeError"
    async with halt_repo.session() as session:
        assert (await read_live_halt(session)).latched
        audits = (await session.scalars(select(Control))).all()
    assert [row.message_type for row in audits] == ["live-halt-latch"]
    assert [row.outcome for row in (await _status(halt_repo)).failed] == ["unrequested"]
    await LiveHaltSweeper(halt_repo).run_once()
    assert [row.status for row in await _cancels(halt_repo)] == ["created"]


async def test_one_refused_row_never_discards_the_other_cancels(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Isolate each cancel insert.

    Given: Two working orders, one of which yields an invalid cancel row.
    When: The stop sweeps.
    Then: The other cancel is committed and the audit marks the failure.
    """
    await add_rows(halt_repo, halt_order("broken"), halt_order("resting"))

    def key(episode: str, target: str, attempt: int) -> str:
        return "duplicate"

    monkeypatch.setattr(live_halt_sweep, "live_halt_cancel_key", key)
    report = await stop(halt_repo)
    assert sorted(row.outcome for row in report.results) == ["requested", "unrequested"]
    assert len(report.failed) == 1 and report.failed[0].cancel_error == "IntegrityError"
    async with halt_repo.session() as session:
        audit = (
            await session.scalars(select(Control).where(Control.message_type == "live-halt-sweep"))
        ).one()
    assert audit.outcome == "error" and audit.detail == "1 cancels could not be written"
    assert len(json.loads(audit.payload or "{}")["cancels"]) == 2


async def test_status_uses_the_highest_attempt(halt_repo: SQLAlchemyRepository) -> None:
    """Order cancels by attempt number, not by row time.

    Given: A second attempt whose row is older than the first, and a cancel
        without a known target.
    When: Status reconstructs the sweep.
    Then: The second attempt is reported and the orphan is ignored.
    """
    target = halt_order("resting")
    await add_rows(halt_repo, target)
    episode = (await stop(halt_repo)).state.episode_id
    assert episode is not None
    rows = []
    for name, target_id in (("resting", target.public_id), ("orphan", str(uuid7()))):
        cancel = halt_order(name, status="failed")
        cancel.command_type = "cancel"
        cancel.supersedes_command_id = target_id
        cancel.idempotency_key = live_halt_cancel_key(episode, target_id, 2)
        rows.append(cancel)
    await add_rows(halt_repo, *rows)
    assert [row.attempt for row in (await _status(halt_repo)).results] == [2]


async def test_sweep_does_nothing_while_released(halt_repo: SQLAlchemyRepository) -> None:
    """Never cancel without a stop.

    Given: A working order and a released latch.
    When: The sweep and a sweeper cycle run.
    Then: There is no cancel.
    """
    await add_rows(halt_repo, halt_order("resting"))
    assert (await sweep_live_halt(halt_repo, SYSTEM_ACTOR)).results == ()
    await LiveHaltSweeper(halt_repo).run_once()
    assert await _cancels(halt_repo) == []


async def test_sweeper_survives_failed_cycles(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep sweeping after a database error.

    Given: A sweeper whose first cycle fails.
    When: It keeps running.
    Then: The next cycle runs, and cancelling the task stops it.
    """
    sweeper = LiveHaltSweeper(halt_repo, interval_seconds=0)
    recovered = asyncio.Event()
    calls = 0

    async def cycle() -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise OSError
        recovered.set()

    monkeypatch.setattr(sweeper, "run_once", cycle)
    task = asyncio.create_task(sweeper.run())
    await asyncio.wait_for(recovered.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


def test_latched_state_without_identity_is_refused() -> None:
    """Never sweep an episode that cannot be named.

    Given: A latched state without its episode.
    When: The sweep asks for the identity.
    Then: It fails instead of writing cancels nobody can match.
    """
    state = LiveHaltState(True, None, "x", "system", "x", None, datetime.now(UTC))
    with pytest.raises(LiveHaltStateError, match="episode identity"):
        live_halt_sweep._episode(state)


@pytest.mark.parametrize("key", [None, "other:a:b:1", "live-halt:a:b:\u00b2", "live-halt:a:b:z"])
def test_cancel_attempt_parser_refuses_malformed_keys(key: str | None) -> None:
    """Ignore keys that are not sweep cancel keys.

    Given: A missing, foreign or malformed key.
    When: The attempt is read.
    Then: There is none.
    """
    assert live_halt_cancel_attempt(key) is None


async def test_skewed_order_is_still_swept(halt_repo: SQLAlchemyRepository) -> None:
    """Cover pre-stop orders from a fast host.

    Given: A committed order dated ten minutes ahead.
    When: A stop commits on this worker.
    Then: The command is a sweep target and prevents an implicit reset.
    """
    replay = halt_order("replay", status="created")
    replay.origin = "replay"
    await add_rows(halt_repo, halt_order("ahead", age=-timedelta(minutes=10)), replay)
    report = await stop(halt_repo)
    assert [row.client_order_id for row in report.results] == ["ahead"]
    assert [row.client_order_id for row in (await _status(halt_repo)).results] == ["ahead"]
    assert report.state.episode_id
    await set_live_mode(halt_repo, "halted")
    async with halt_repo.session() as session:
        with pytest.raises(LiveHaltRequestError, match="unresolved"):
            await reset_live_halt(
                session, "review", OWNER_ACTOR, episode_id=report.state.episode_id
            )


@pytest.mark.parametrize(
    "wrong", ["wallet_public_id", "exchange", "instrument", "mode", "command_public_id"]
)
async def test_foreign_ack_never_releases_held_cancel(
    halt_repo: SQLAlchemyRepository, wrong: str
) -> None:
    """Resolve held cancels only with evidence for their exact target.

    Given: A client id reused outside the target's execution scope.
    When: A foreign acknowledgement arrives, then the correct one.
    Then: Only the correct id can be dispatched.
    """
    target = halt_order("shared", status="created")
    await add_rows(halt_repo, target)
    await stop(halt_repo)
    foreign = halt_event("shared", event_type="order_accepted")
    foreign.exchange_order_id = "foreign"
    setattr(
        foreign,
        wrong,
        {"exchange": "kraken_futures", "instrument": "ETH-USD", "mode": "paper"}.get(
            wrong, str(uuid7())
        ),
    )
    await add_rows(halt_repo, foreign)
    sweeper = LiveHaltSweeper(halt_repo)
    await sweeper.run_once()
    assert (await _cancels(halt_repo))[0].status == "awaiting_target"
    own = halt_event("shared", event_type="order_accepted")
    own.command_public_id = target.public_id
    own.exchange_order_id = "own"
    await add_rows(halt_repo, own)
    await sweeper.run_once()
    assert (await _cancels(halt_repo))[0].exchange_order_id == "own"


async def test_keeper_lookup_failure_never_rolls_back_ordinary_stop_cancels(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Commit ordinary stop cancels independently before running keeper halt lookups.

    Given: A working live order and a failing keeper lookup during the sweep, plus a
        concurrent unlatch before the second keeper sweep transaction.
    When: ``stop_live_trading`` runs with ``unsettled_live_keeper_openings`` failing, and
        ``_sweep_live_keeper`` runs against an unlatched database.
    Then: The stop latch stays set, the ordinary cancel command stays durably committed
        despite the reported sweep error, and an unlatched keeper sweep returns empty.
    """
    assert await live_halt_sweep._sweep_live_keeper(halt_repo, SYSTEM_ACTOR) == ()
    await add_rows(halt_repo, halt_order("resting-keep-committed"))

    async def fail_keeper(_session: object) -> list[object]:
        """Inject a keeper lookup timeout after ordinary cancels commit."""
        raise TimeoutError("keeper table unavailable")

    monkeypatch.setattr(live_halt_sweep, "unsettled_live_keeper_openings", fail_keeper)
    monkeypatch.setattr(live_halt_sweep, "has_live_pre_send_manual_opens", fail_keeper)
    report = await stop(halt_repo, "Stop despite keeper timeout")
    assert report.state.latched is True
    assert report.sweep_error == "TimeoutError"
    assert [row.client_order_id for row in report.results] == ["resting-keep-committed"]
    assert report.protection.protective_cancels_state is not None
    cancels = await _cancels(halt_repo)
    assert [row.client_order_id for row in cancels] == ["resting-keep-committed"]

    held_target = halt_order("held-during-keeper-outage", status="created")
    await add_rows(halt_repo, held_target)
    sweeper = LiveHaltSweeper(halt_repo)
    await sweeper.run_once()
    held_cancel = next(
        row
        for row in await _cancels(halt_repo)
        if row.client_order_id == "held-during-keeper-outage"
    )
    assert held_cancel.status == "awaiting_target"

    own = halt_event("held-during-keeper-outage", event_type="order_accepted")
    own.command_public_id = held_target.public_id
    own.exchange_order_id = "venue-oid-isolated"
    await add_rows(halt_repo, own)
    await sweeper.run_once()
    advanced = next(
        row
        for row in await _cancels(halt_repo)
        if row.client_order_id == "held-during-keeper-outage"
    )
    assert advanced.exchange_order_id == "venue-oid-isolated"

    failed_target = halt_order("retry-during-keeper-outage", status="accepted")
    failed_target.exchange_order_id = "venue-oid-retry"
    await add_rows(halt_repo, failed_target)
    await sweeper.run_once()
    first_cancel = next(
        row
        for row in await _cancels(halt_repo)
        if row.client_order_id == "retry-during-keeper-outage"
    )
    async with halt_repo.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.public_id == first_cancel.public_id)
            .values(
                status="rejected",
                terminal_at=first_cancel.timestamp,
                timestamp=first_cancel.timestamp - timedelta(seconds=60),
            )
        )
        await session.commit()
    await sweeper.run_once()
    retries = [
        row
        for row in await _cancels(halt_repo)
        if row.client_order_id == "retry-during-keeper-outage"
    ]
    assert len(retries) == 2


async def test_stalled_keeper_lookup_never_delays_ordinary_stop_recovery_or_status(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Complete ordinary stop cancels, protection reads, and held-cancel work before keeper timeout.

    Given: Working live orders and genuinely stalled keeper lookups (never resolving until
        cancelled by timeout) across ``stop_live_trading``, ``LiveHaltSweeper.run_once``,
        and ``live_halt_status``.
    When: Each entry point runs with ``_KEEPER_HALT_TIMEOUT_SECONDS`` bounded to 50 ms.
    Then: Ordinary stop cancels, held-cancel hydration, and protection reads finish BEFORE
        the keeper query begins stalling, and each call finishes promptly within the bound.
    """
    monkeypatch.setattr(live_halt_sweep, "_KEEPER_HALT_TIMEOUT_SECONDS", 0.05)
    events: list[str] = []

    async def stalled_keeper(_session: object) -> list[object]:
        """Record entry and block indefinitely until cancelled by the keeper timeout."""
        events.append("keeper_stalled")
        await asyncio.Event().wait()
        return []

    real_protection = live_halt_sweep.read_halt_protection

    async def traced_protection(*args: object, **kwargs: object) -> object:
        """Record ordinary protection read completion ahead of keeper lookups."""
        result = await real_protection(*args, **kwargs)
        events.append("protection_done")
        return result

    monkeypatch.setattr(live_halt_sweep, "unsettled_live_keeper_openings", stalled_keeper)
    monkeypatch.setattr(live_halt_sweep, "has_live_pre_send_manual_opens", stalled_keeper)
    monkeypatch.setattr(live_halt_sweep, "read_halt_protection", traced_protection)

    held_target = halt_order("stalled-keeper-ordinary", status="created")
    await add_rows(halt_repo, held_target)

    async with asyncio.timeout(2.0):
        report = await stop(halt_repo, "Stop despite stalled keeper")
    assert report.state.latched is True
    assert report.sweep_error == "TimeoutError"
    assert [row.client_order_id for row in report.results] == ["stalled-keeper-ordinary"]
    assert events.index("protection_done") < events.index("keeper_stalled")

    own = halt_event("stalled-keeper-ordinary", event_type="order_accepted")
    own.command_public_id = held_target.public_id
    own.exchange_order_id = "venue-oid-stalled"
    await add_rows(halt_repo, own)
    events.clear()
    sweeper = LiveHaltSweeper(halt_repo)
    real_advance = sweeper._advance_held_cancels

    async def traced_advance(episode_id: str) -> None:
        """Record held-cancel hydration before the keeper phase stalls."""
        await real_advance(episode_id)
        events.append("held_hydrated")

    monkeypatch.setattr(sweeper, "_advance_held_cancels", traced_advance)
    async with asyncio.timeout(2.0):
        await sweeper.run_once()
    assert events == ["held_hydrated", "keeper_stalled"]
    hydrated = next(
        row for row in await _cancels(halt_repo) if row.client_order_id == "stalled-keeper-ordinary"
    )
    assert hydrated.exchange_order_id == "venue-oid-stalled"

    events.clear()
    async with asyncio.timeout(2.0), halt_repo.session() as session:
        status = await live_halt_sweep.live_halt_status(session)
    assert events == ["protection_done", "keeper_stalled"]
    assert [row.client_order_id for row in status.results] == ["stalled-keeper-ordinary"]


async def test_stalled_keeper_reset_fails_closed_without_blocking_ordinary_sweep(
    halt_repo: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bound keeper lookups during halt reset so ordinary sweeps never block on the writer lock.

    Given: A latched live halt in ``halted`` mode with a pending working live order and a
        genuinely stalled ``unsettled_live_keeper_openings`` query.
    When: ``reset_live_halt`` runs concurrently with ``LiveHaltSweeper.run_once`` under a
        50 ms ``_KEEPER_RESET_TIMEOUT_SECONDS`` budget.
    Then: Reset fails closed promptly with ``live_halt_keeper_check_timed_out``, releasing
        the writer lock so the ordinary sweep commits its cancel without stalling.
    """
    monkeypatch.setattr(live_halt_protection, "_KEEPER_RESET_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(live_halt_sweep, "_KEEPER_HALT_TIMEOUT_SECONDS", 0.05)
    report = await stop(halt_repo, "Stop before stalled reset test")
    assert report.state.episode_id is not None

    await set_live_mode(halt_repo, "halted")
    await add_rows(halt_repo, halt_order("sweep-after-stalled-reset", status="created"))

    reset_entered = asyncio.Event()

    async def stalled_reset_keeper(_session: object) -> list[object]:
        """Signal entry under the reset writer lock and stall indefinitely until timeout."""
        reset_entered.set()
        await asyncio.Event().wait()
        return []

    monkeypatch.setattr(
        live_halt_protection, "unsettled_live_keeper_openings", stalled_reset_keeper
    )
    monkeypatch.setattr(
        live_halt_sweep, "unsettled_live_keeper_openings", AsyncMock(return_value=[])
    )
    monkeypatch.setattr(
        live_halt_sweep, "has_live_pre_send_manual_opens", AsyncMock(return_value=False)
    )

    async def run_reset() -> str:
        """Attempt owner reset and return the expected timeout refusal code."""
        try:
            await commit_live_halt_write(
                halt_repo,
                lambda session: reset_live_halt(
                    session,
                    "Owner reset test",
                    OWNER_ACTOR,
                    episode_id=str(report.state.episode_id),
                ),
            )
        except LiveHaltRequestError as exc:
            return exc.code
        raise AssertionError("Expected reset_live_halt to fail closed on keeper timeout")

    async def run_sweep_once_reset_holds_lock() -> None:
        """Start an ordinary sweep right after reset enters its stalled keeper check."""
        await reset_entered.wait()
        await LiveHaltSweeper(halt_repo).run_once()

    async with asyncio.timeout(2.0):
        reset_code, _ = await asyncio.gather(run_reset(), run_sweep_once_reset_holds_lock())
    assert reset_code == "live_halt_keeper_check_timed_out"
    assert any(
        row.client_order_id == "sweep-after-stalled-reset" for row in await _cancels(halt_repo)
    )
