"""Coordinator-side order-resolution guard: admission, proof-only release and alerts."""

import math
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from loguru import logger
from sqlalchemy import event as sqlalchemy_event

from snapper.application.trade import order_resolution
from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.application.trade.trade_service import TradeService
from snapper.core.types import HealthStatusEnum
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import Symbol
from snapper.data.order_resolution_admission import OrderResolutionRefusalError
from snapper.data.order_resolution_store import FILL_WITHOUT_EXEC_ID
from snapper.data.order_resolution_store import UNUSABLE_FILL_AMOUNTS
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OpenGuard
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import ResolutionProof
from snapper.data.order_resolution_store import load_futures_fill_multipliers
from snapper.data.order_resolution_store import release_by_owner
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueEventRow
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import SHARD
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import add_event
from tests.helpers.order_resolution import booked_row
from tests.helpers.order_resolution import checkpoint_row
from tests.helpers.order_resolution import command_row
from tests.helpers.order_resolution import guard_row
from tests.helpers.order_resolution import open_tracked

SCOPE = (WALLET, "kraken", "BTC-USD")


class Clock:
    """Settable wall clock."""

    def __init__(self) -> None:
        """Start at the fixture time."""
        self.now = NOW

    def __call__(self) -> datetime:
        """Return the current time."""
        return self.now


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide a SQLite repository with the schema."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'guard.db').as_posix()}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


@pytest.fixture
def clock() -> Clock:
    """Provide a settable clock."""
    return Clock()


@pytest.fixture
def guard(repository: SQLAlchemyRepository, clock: Clock) -> OrderResolutionGuard:
    """Provide a guard over the real store."""
    return OrderResolutionGuard(OrderResolutionStore(repository), clock)


def test_mirror_tracks_booking_in_one_scope(guard: OrderResolutionGuard) -> None:
    """Track unresolved orders separately from wallet admission.

    Given: an unresolved sell and a partial fill,
    When: the coordinator updates its local mirror,
    Then: only the relevant scope reports an unresolved order.
    """
    assert guard.unresolved(SCOPE) == []
    row = guard_row("cid-sell", 0.5)
    row["side"] = "sell"
    guard.track(row)
    guard.note_booked("cid-sell", 0.1)
    guard.note_booked("cid-other", 1.0)
    assert guard.unresolved((WALLET, "kraken", "ETH-USD")) == []
    assert guard._orders[GuardKey(WALLET, "kraken", "cid-sell")].booked == 0.1
    assert guard.unresolved(SCOPE) == ["cid-sell"]
    assert guard.is_unresolved("cid-sell") and not guard.is_unresolved("cid-x")
    assert guard.key_of("cid-x") is None and guard.scope_of("cid-x") is None
    assert guard.scope_of("cid-sell") == SCOPE
    guard.reset()
    assert guard.unresolved_orders() == []


async def test_shared_client_order_id_needs_an_exact_owner_for_proof(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository
) -> None:
    """Keep both wallets visible when a venue client id is reused.

    Given: two wallets have the same client order id, one cancelled and one held.
    When: a bare id is passed to the mirror and then the sweep runs.
    Then: only the sweep can select each owner and release the cancelled order.
    """
    first = GuardKey(WALLET, "kraken", "cid-1")
    second = GuardKey(SESSION, "kraken", "cid-1")
    await open_tracked(repository, guard, guard_row())
    other = guard_row()
    other["wallet_public_id"] = SESSION
    other["opened_at"] = NOW + timedelta(seconds=1)
    await open_tracked(repository, guard, other)
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=0.0)
    assert guard.unresolved_keys() == [first, second]
    assert guard.unresolved(SCOPE) == guard.unresolved((SESSION, "kraken", "BTC-USD")) == ["cid-1"]
    assert guard.is_unresolved("cid-1")
    assert guard.key_of("cid-1") is None and guard.scope_of("cid-1") is None
    assert await guard.resolve("cid-1") is None
    assert not await guard.hold("cid-1", "review", "unknown owner")
    guard.note_booked("cid-1", 1.0)
    guard.note_booked(second, 0.25)
    assert [guard._orders[key].booked for key in (first, second)] == [0.0, 0.25]
    assert await guard.hold(second, "review", "recheck the venue")
    await guard.sweep()
    assert guard.unresolved_keys() == [second]
    assert guard.key_of("cid-1") == second
    assert [(row.key, row.hold_kind) for row in await guard._store.list_open()] == [
        (second, "review")
    ]


async def test_resolve_releases_only_on_proof(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository
) -> None:
    """A tracked order leaves the mirror only when proof releases it.

    Given: a durable guard whose order filled 1.0 with 0.4 booked,
    When: proof runs before and after the rest is booked,
    Then: the first keeps it with the booked quantity, the second releases.
    """
    await OrderResolutionStore(repository).open_guard(guard_row())
    await guard.refresh()
    await add_event(repository, "fill_observed", exec_id="e1", fill_size=0.4)
    await add_event(
        repository, "fill_observed", exec_id="e2", status="filled", fill_size=0.6, cum_fill_size=1.0
    )
    await repository.upsert_checkpoint(
        checkpoint_row(1), booked_fills=[booked_row("cid-1", "e1", 0.4)]
    )
    proof = await guard.resolve("cid-1")
    assert proof is not None and proof.outcome == "booked_mismatch"
    assert guard.is_unresolved("cid-1")
    await repository.upsert_checkpoint(
        checkpoint_row(2), booked_fills=[booked_row("cid-1", "e2", 0.6)]
    )
    assert await guard.booked_exec_keys(GuardKey(WALLET, "kraken", "cid-1")) == {"e1", "e2"}
    assert (await guard.resolve("cid-1")) == ResolutionProof("released", 1.0, 1.0)
    assert not guard.is_unresolved("cid-1")
    assert await guard.resolve("cid-1") is None


async def test_refresh_keeps_orders_tracked_during_the_read(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An order tracked while a refresh reads the database is not dropped.

    Given: a durable guard, and a second order tracked while the read is in flight,
    When: the refresh completes,
    Then: both orders are unresolved.
    """
    await open_tracked(repository, guard, guard_row())
    guard.reset()
    store = guard._store
    read = store.list_open

    async def read_while_tracking() -> list[OpenGuard]:
        """Track an order committed after the read started."""
        rows = await read()
        guard.track(guard_row("cid-late"))
        return rows

    monkeypatch.setattr(store, "list_open", read_while_tracking)
    await guard.refresh()
    assert sorted(guard.unresolved_orders()) == ["cid-1", "cid-late"]


async def test_old_sweep_cannot_clear_a_new_projection_hold(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the hold when the sweep receives its snapshot after a newer refresh.

    Given: a sweep has read the guard before an unidentified fill arrives.
    When: the fill handler persists and reads its hold before the sweep resumes.
    Then: both the durable guard and its projection hold remain visible.
    """
    await open_tracked(repository, guard, guard_row())
    store = guard._store
    read = store.list_open

    async def delayed_snapshot() -> list[OpenGuard]:
        """Complete the fill handler between the sweep's read and its return."""
        stale = await read()
        monkeypatch.setattr(store, "list_open", read)
        await guard.park_unbookable_fill(guard_row())
        assert guard.has_unbookable_fill(SCOPE)
        return stale

    monkeypatch.setattr(store, "list_open", delayed_snapshot)
    await guard.sweep()
    assert guard.has_unbookable_fill(SCOPE)
    assert guard.unresolved(SCOPE) == ["cid-1"]
    assert [row.hold_kind for row in await read()] == ["fill_without_exec_id"]


async def test_old_proof_preserves_reopened_generation(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A proof result may refer to a superseded generation.

    Given: proof released a cancelled order.
    When: a late fill reopens it before the proof result reaches the mirror.
    Then: the mirror keeps the new generation.
    """
    await open_tracked(repository, guard, guard_row())
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=0.0)
    prove = guard._store.prove_and_release

    async def delayed_proof(key: GuardKey, now: datetime) -> ResolutionProof:
        """Reopen the released order before the previous proof resumes."""
        proof = await prove(key, now)
        assert await guard.reopen_after_late_fill(key)
        return proof

    monkeypatch.setattr(guard._store, "prove_and_release", delayed_proof)
    assert await guard.resolve("cid-1") == ResolutionProof("released")
    assert guard.key_of("cid-1") == GuardKey(WALLET, "kraken", "cid-1", 1)


async def test_stale_read_cannot_restore_a_released_or_superseded_generation(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the replacement guard across delayed reads and delayed tracking.

    Given: an old snapshot of a guard with a definitive cancellation.
    When: a proof commits during the read and an unidentified fill then reopens it.
    Then: neither a stale snapshot nor a delayed command callback revives generation zero.
    """
    await open_tracked(repository, guard, guard_row())
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=0.0)
    original = GuardKey(WALLET, "kraken", "cid-1")
    read = guard._store.list_open
    stale = await read()

    async def read_during_release() -> list[OpenGuard]:
        """Complete proof while the snapshot is still in flight."""
        assert await guard.resolve(original) == ResolutionProof("released")
        return stale

    monkeypatch.setattr(guard._store, "list_open", read_during_release)
    await guard.refresh()
    assert not guard.unresolved_keys()
    monkeypatch.setattr(guard._store, "list_open", read)
    await guard.park_unbookable_fill(guard_row())
    guard.track(guard_row())
    monkeypatch.setattr(guard._store, "list_open", AsyncMock(return_value=stale))
    await guard.refresh()
    assert guard.unresolved_keys() == [GuardKey(WALLET, "kraken", "cid-1", 1)]
    assert guard.has_unbookable_fill(SCOPE)
    assert await guard.resolve(original) is None


@pytest.mark.parametrize(("size", "cumulative"), [(1.0, None), (None, 1.0)])
async def test_restart_skips_foreign_and_owner_reviewed_fills(
    guard: OrderResolutionGuard,
    repository: SQLAlchemyRepository,
    size: float | None,
    cumulative: float | None,
) -> None:
    """Only unreviewed local observations require a new hold.

    Given: an unidentified durable fill without an active order.
    When: the owning coordinator recovers it, then an owner audits the hold.
    Then: foreign recovery and recovery after the reset open no generation.
    """
    await add_event(
        repository,
        "fill_observed",
        status="filled",
        side="buy",
        fill_size=size,
        cum_fill_size=cumulative,
        fill_price=100.0,
    )
    await guard.restore_unbookable_fills(repository, lambda _shard: False)
    assert guard.unresolved_orders() == []
    await guard.restore_unbookable_fills(repository, lambda _shard: True)
    assert guard.has_unbookable_fill(SCOPE)
    [observation] = await repository.get_venue_events_after(SHARD, 0)
    assert guard.blocks_replay(observation)
    with pytest.raises(OrderResolutionRefusalError):
        await repository.insert_trade_command(command_row("cid-next", "created"))
    rows = await guard._store.list_open()
    async with repository.session() as session:
        await release_by_owner(session, rows, ("owner", "verified"), NOW)
        await session.commit()
    await guard.refresh()
    assert not guard.has_unbookable_fill(SCOPE)
    assert guard.blocks_replay(observation)
    guard.reset()
    await guard.restore_unbookable_fills(repository, lambda _shard: True)
    assert guard.unresolved_orders() == []
    assert not guard.has_unbookable_fill(SCOPE)
    assert guard.blocks_replay(observation)
    await repository.insert_trade_command(command_row("cid-next", "created"))
    await guard.refresh()
    assert guard.unresolved(SCOPE) == ["cid-next"]


@pytest.mark.parametrize("reset_offset", [-1, 0, 1])
async def test_reset_only_covers_observations_visible_to_the_owner(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository, reset_offset: int
) -> None:
    """A later insert can carry the same receive time or an earlier one.

    Given: an owner reviews an unidentified fill with a skewed or tied clock.
    When: recovery runs before and after a second observation with the same timestamp.
    Then: only the second observation opens another generation and neither can replay.
    """
    await add_event(repository, "fill_observed", side="buy", fill_size=1.0)
    await guard.restore_unbookable_fills(repository, lambda _shard: True)
    guards = await guard._store.list_open()
    async with repository.session() as session:
        await release_by_owner(
            session, guards, ("owner", "verified"), NOW + timedelta(seconds=reset_offset)
        )
        await session.commit()
    recovered = OrderResolutionGuard(OrderResolutionStore(repository))
    await recovered.restore_unbookable_fills(repository, lambda _shard: True)
    assert recovered.unresolved_orders() == []
    await add_event(repository, "fill_observed", side="buy", fill_size=1.0)
    await recovered.restore_unbookable_fills(repository, lambda _shard: True)
    assert recovered.key_of("cid-1") == GuardKey(WALLET, "kraken", "cid-1", 1)
    assert recovered.has_unbookable_fill(SCOPE)
    events = await repository.get_venue_events_after(SHARD, 0)
    assert len(events) == 2
    assert all(recovered.blocks_replay(event) for event in events)
    with pytest.raises(OrderResolutionRefusalError):
        await repository.insert_trade_command(command_row("cid-next", "created"))


async def test_recovery_rechecks_a_concurrent_owner_reset_under_lock(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stale startup scan cannot undo a concurrent owner review.

    Given: the coordinator saw an unidentified fill before the reset committed.
    When: it acquires the order lock after the release.
    Then: it leaves the guard released and creates no extra generation.
    """
    await add_event(repository, "fill_observed", side="buy", fill_size=1.0)
    await guard.restore_unbookable_fills(repository, lambda _shard: True)
    guards = await guard._store.list_open()
    async with repository.session() as session:
        await release_by_owner(session, guards, ("owner", "verified"), NOW)
        await session.commit()
    stale_scan = AsyncMock(return_value={})
    monkeypatch.setattr(order_resolution, "reviewed_unidentified_fills", stale_scan)
    await guard.restore_unbookable_fills(repository, lambda _shard: True)
    stale_scan.assert_awaited_once()
    assert await guard._store.list_open() == []
    assert not guard.has_unbookable_fill(SCOPE)


@pytest.mark.parametrize("identifier", ["exec_id", "trade_id"])
async def test_replay_books_only_the_identified_copy_after_owner_reset(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository, identifier: str
) -> None:
    """Keep the original observation out of the position after durable attribution.

    Given: an owner reviewed an unidentified fill and the venue later supplied its ID.
    When: a fresh coordinator replays both durable observations.
    Then: the position and turnover reflect one fill with only its native ID.
    """
    await add_event(repository, "fill_observed", side="buy", fill_size=1.0, fill_price=100.0)
    await guard.restore_unbookable_fills(repository, lambda _shard: True)
    rows = await guard._store.list_open()
    async with repository.session() as session:
        await release_by_owner(session, rows, ("owner", "verified"), NOW)
        await session.commit()
    await add_event(
        repository,
        "fill_observed",
        side="buy",
        fill_size=1.0,
        fill_price=100.0,
        **{identifier: "native-id"},
    )
    recovered = OrderResolutionGuard(OrderResolutionStore(repository))
    await recovered.restore_unbookable_fills(repository, lambda _shard: True)
    events = await repository.get_venue_events_after(SHARD, 0)
    projection = TradeService().project_fill_state_from_events(
        [event for event in events if not recovered.blocks_replay(event)]
    )
    assert projection["position_qty"] == 1.0
    assert projection["turnover"] == 100.0
    assert list(projection["seen_exec_ids"]) == ["native-id"]


async def test_replay_exclusion_only_applies_to_unidentified_live_fills(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository
) -> None:
    """Keep lifecycle events and paper fills eligible for replay.

    Given: an empty mirror, a live fill with blank IDs and a cancellation.
    When: recovery checks the events and a paper copy of the fill.
    Then: only the unidentified live fill is excluded.
    """
    await add_event(repository, "fill_observed", exec_id="", trade_id="", fill_size=1.0)
    await add_event(repository, "order_terminal", status="canceled")
    live, terminal = await repository.get_venue_events_after(SHARD, 0)
    paper = live.copy()
    paper["mode"] = "paper"
    assert guard.blocks_replay(live)
    assert not guard.blocks_replay(terminal)
    assert not guard.blocks_replay(paper)


async def test_hold_and_contradiction(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository
) -> None:
    """Holds and contradictions keep the guard; unknown orders are ignored.

    Given: an open guard and a rejected order whose guard was released,
    When: the hooks are called,
    Then: holds are recorded once and an acceptance reopens the released guard.
    """
    assert await guard.hold("cid-x", "fill_recovery_blocked", "why") is False
    guard.track(guard_row())
    assert await guard.hold("cid-1", "fill_recovery_blocked", "why") is False
    guard.reset()
    await open_tracked(repository, guard, guard_row())
    assert await guard.hold("cid-1", "fill_recovery_blocked", "why") is True
    assert await guard.hold("cid-1", "fill_recovery_blocked", "why") is False
    await open_tracked(repository, guard, guard_row("cid-2"))
    await add_event(repository, "order_rejected", cid="cid-2")
    assert (await guard.resolve("cid-2")) == ResolutionProof("released")
    key = GuardKey(WALLET, "kraken", "cid-2")
    assert await guard.contradict_if_rejected(key) is True
    assert guard.key_of("cid-2") == GuardKey(WALLET, "kraken", "cid-2", 1)
    assert await guard.contradict_if_rejected(GuardKey(WALLET, "kraken", "cid-9")) is False


async def test_rebuild_opens_live_orders_and_never_clears(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository
) -> None:
    """Restart rebuilds guards from durable state and releases only on proof.

    Given: an open guard from before the restart and a live order without one,
    When: the guard is rebuilt,
    Then: both are unresolved; a rejected one is released by proof.
    """
    await OrderResolutionStore(repository).open_guard(guard_row("cid-old"))
    await add_event(repository, "order_rejected", cid="cid-rejected")
    await guard.rebuild([guard_row("cid-live"), guard_row("cid-rejected")])
    assert sorted(guard.unresolved_orders()) == ["cid-live", "cid-old"]


async def test_sweep_alerts_at_two_and_fifteen_minutes(
    guard: OrderResolutionGuard,
    clock: Clock,
    monkeypatch: pytest.MonkeyPatch,
    repository: SQLAlchemyRepository,
) -> None:
    """The sweep warns after two minutes and errors after fifteen, once each.

    Given: one durable unresolved guard,
    When: the sweep runs at 1, 3, 4 and 16 minutes, then proof raises,
    Then: one warning, one error, no repeats, and the failure is logged.
    """
    await open_tracked(repository, guard, guard_row())
    messages: list[tuple[str, str]] = []
    sink = logger.add(
        lambda message: messages.append((message.record["level"].name, message.record["message"]))
    )
    try:
        for minutes in (1, 3, 4, 16, 17):
            clock.now = NOW + timedelta(minutes=minutes)
            await guard.sweep()
        failing = AsyncMock(side_effect=RuntimeError("boom"))
        monkeypatch.setattr(guard._store, "prove_and_release", failing)
        await guard.sweep()
    finally:
        logger.remove(sink)
    unresolved = [level for level, text in messages if "has been unresolved" in text]
    assert unresolved == ["WARNING", "ERROR"]
    assert any("proof failed" in text for _, text in messages)


async def test_health_levels(guard: OrderResolutionGuard) -> None:
    """Health reports HEALTHY, WARNING after two minutes and ERROR after fifteen.

    Given: no guard, then one guard on Kraken,
    When: health is read at several ages and for another exchange,
    Then: the levels and metadata match the age.
    """
    assert guard.health("kraken", NOW).status == HealthStatusEnum.HEALTHY
    guard.track(guard_row())
    assert guard.health("kraken", NOW + timedelta(minutes=1)).status == HealthStatusEnum.HEALTHY
    warning = guard.health("kraken", NOW + timedelta(minutes=3))
    assert warning.status == HealthStatusEnum.WARNING
    assert warning.meta["unresolved_client_order_ids"] == ["cid-1"]
    assert guard.health("kraken", NOW + timedelta(minutes=15)).status == HealthStatusEnum.ERROR
    assert guard.health("walutomat", NOW + timedelta(hours=1)).status == HealthStatusEnum.HEALTHY


async def test_unidentified_fill_is_scoped_even_if_wallet_ids_share_an_order_id(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository
) -> None:
    """A second wallet with the same client order id cannot hide a missing fill.

    Given: one held order and a matching client order id on a different wallet,
    When: the coordinator rebuilds its view,
    Then: only the held wallet's projection remains unavailable.
    """
    await guard.park_unbookable_fill(guard_row())
    other = guard_row()
    other["wallet_public_id"] = "00000000-0000-7000-8000-000000000075"
    other["opened_at"] = NOW + timedelta(seconds=1)
    await OrderResolutionStore(repository).open_guard(other)
    await guard.refresh()
    assert guard.has_unbookable_fill(SCOPE)
    assert not guard.has_unbookable_fill((other["wallet_public_id"], "kraken", "BTC-USD"))
    guard.reset()
    assert not guard.has_unbookable_fill(SCOPE)


async def test_late_fill_reopens_released_guard(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository
) -> None:
    """A fill after the release reopens the guard as a new generation.

    Given: a released guard still in the mirror, a tracked order and an unknown one,
    When: a late fill is announced for each,
    Then: only the released guard reopens, with a warning, as generation 1.
    """
    await open_tracked(repository, guard, guard_row("cid-2"))
    await add_event(repository, "order_rejected", cid="cid-2")
    assert (await guard.resolve("cid-2")) == ResolutionProof("released")
    guard.track(guard_row("cid-open"))
    guard.track(guard_row("cid-2"))
    assert guard.key_of("cid-2") == GuardKey(WALLET, "kraken", "cid-2")
    messages: list[str] = []
    sink = logger.add(lambda message: messages.append(message.record["level"].name))
    try:
        assert await guard.reopen_after_late_fill(GuardKey(WALLET, "kraken", "cid-2")) is True
    finally:
        logger.remove(sink)
    assert messages == ["WARNING"]
    assert guard.key_of("cid-2") == GuardKey(WALLET, "kraken", "cid-2", 1)
    assert await guard.reopen_after_late_fill(GuardKey(WALLET, "kraken", "cid-open")) is False
    assert await guard.reopen_after_late_fill(GuardKey(WALLET, "kraken", "cid-9")) is False


def test_guard_clock_defaults_to_utc(repository: SQLAlchemyRepository) -> None:
    """The default clock is timezone aware.

    Given: a guard built without a clock,
    When: its clock is read,
    Then: the time is in UTC.
    """
    assert OrderResolutionGuard(OrderResolutionStore(repository))._clock().tzinfo == UTC


async def test_order_parked_for_review_blocks_exposure(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository
) -> None:
    """An order the executor parked for recovery review refuses new exposure on its scope.

    Given: an order without a guard that the executor parks for review,
    When: the coordinator refreshes and proof runs,
    Then: increases are refused and proof keeps the guard held.
    """
    await OrderResolutionStore(repository).park_for_review(guard_row("cid-r"), "ValueError", NOW)
    await guard.refresh()
    assert guard.unresolved(SCOPE) == ["cid-r"]
    assert (await guard.resolve("cid-r")) == ResolutionProof("held")


async def test_restart_parks_id_bearing_unusable_fill_and_honors_owner_review(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository
) -> None:
    """Recover durable holds for identified fills with unusable amounts or cumulative sizes.

    Given: an identified live fill with NaN fee and +inf cumulative size and no guard,
        alongside a zero-quantity status row and a sound identified fill on another order,
    When: startup recovery runs, an owner resets the guard, recovery runs again,
        and a second malformed fill arrives,
    Then: only the malformed fill parks with a finite quantity and UNUSABLE_FILL_AMOUNTS,
        owner review prevents re-parking it, and a new malformed fill reopens gen 1.
    """
    await add_event(
        repository,
        "fill_observed",
        cid="cid-zero",
        exec_id="e-zero",
        side="buy",
        fill_size=0.0,
        cum_fill_size=0.0,
        fill_price=0.0,
        fee=0.0,
    )
    await add_event(
        repository,
        "fill_observed",
        cid="cid-good",
        exec_id="e-good",
        side="buy",
        fill_size=0.5,
        cum_fill_size=0.5,
        fill_price=100.0,
        fee=0.01,
    )
    await add_event(
        repository,
        "fill_observed",
        cid="cid-bad",
        exec_id="e-bad-1",
        side="buy",
        fill_size=0.5,
        cum_fill_size=math.inf,
        fill_price=100.0,
        fee=math.nan,
    )
    await guard.restore_unbookable_fills(repository, lambda _shard: True)
    open_rows = await guard._store.list_open()
    assert [(row.key.client_order_id, row.hold_kind, row.quantity) for row in open_rows] == [
        ("cid-bad", UNUSABLE_FILL_AMOUNTS, 0.5)
    ]
    assert guard.has_unbookable_fill(SCOPE)
    with pytest.raises(OrderResolutionRefusalError):
        await repository.insert_trade_command(command_row("cid-next", "created"))

    async with repository.session() as session:
        await release_by_owner(session, open_rows, ("owner", "verified"), NOW)
        await session.commit()
    guard.reset()
    await guard.restore_unbookable_fills(repository, lambda _shard: True)
    assert guard.unresolved_orders() == []

    await add_event(
        repository,
        "fill_observed",
        cid="cid-bad",
        exec_id="e-bad-2",
        side="buy",
        fill_size=math.nan,
        cum_fill_size=math.inf,
        fill_price=100.0,
    )
    await guard.restore_unbookable_fills(repository, lambda _shard: True)
    assert guard.key_of("cid-bad") == GuardKey(WALLET, "kraken", "cid-bad", 1)
    assert guard.has_unbookable_fill(SCOPE)


async def test_restart_merges_mixed_unbookable_hold_kinds_and_futures_multiplier_overflow(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository
) -> None:
    """Keep FILL_WITHOUT_EXEC_ID precedence and detect futures multiplier overflows.

    Given: one spot order with both an unusable identified fill and an unidentified fill,
        a Kraken Futures order without catalog spec, and a Kraken Futures order whose
        active linear contract_size overflows quote notional,
    When: startup recovery runs and the owner releases the futures hold,
    Then: the mixed order keeps FILL_WITHOUT_EXEC_ID, the catalog-less sound futures fill
        is skipped, and the overflowing futures fill parks and clears after owner review.
    """
    await add_event(
        repository,
        "fill_observed",
        cid="cid-mix",
        exec_id="e-mix-bad",
        side="buy",
        fill_size=math.nan,
        cum_fill_size=math.inf,
        fill_price=100.0,
    )
    await add_event(
        repository,
        "fill_observed",
        cid="cid-mix",
        exec_id="e-mix-second",
        side="buy",
        fill_size=1.0,
        fill_price=math.inf,
    )
    await add_event(
        repository,
        "fill_observed",
        cid="cid-mix",
        side="buy",
        fill_size=1.0,
        fill_price=100.0,
    )
    await add_event(
        repository,
        "fill_observed",
        cid="cid-mix",
        exec_id="e-mix-bad-after",
        side="buy",
        fill_size=0.5,
        fill_price=100.0,
        fee=math.nan,
    )
    await add_event(
        repository,
        "fill_observed",
        cid="cid-fut-nospec",
        exchange="kraken_futures",
        instrument="ETH-USD-PERP",
        shard_key="kraken_futures.ETH-USD-PERP.live",
        exec_id="e-fut-ok",
        side="buy",
        fill_size=1.0,
        fill_price=100.0,
    )
    symbol_pid = str(uuid7())
    inst_pid = str(uuid7())
    async with repository.session() as session:
        session.add(
            Symbol(
                public_id=symbol_pid,
                native_symbol="BTC-USD-PERP",
                base="BTC",
                quote="USD",
                created_at=NOW - timedelta(hours=1),
                timestamp=NOW - timedelta(hours=1),
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=1,
            )
        )
        session.add(
            Instrument(
                public_id=inst_pid,
                symbol_public_id=symbol_pid,
                exchange="kraken_futures",
                timestamp=NOW - timedelta(hours=1),
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=2,
            )
        )
        session.add(
            InstrumentSpec(
                public_id=str(uuid7()),
                instrument_public_id=inst_pid,
                timestamp=NOW - timedelta(hours=1),
                known_to=KNOWN_TO_MAX,
                session_id=SESSION,
                sequence_id=3,
                quantity_unit="contract_count",
                contract_payoff_model="linear",
                contract_value_currency="USD",
                settlement_currency="USD",
                contract_size=Decimal("1e20"),
            )
        )
        await session.commit()
    await add_event(
        repository,
        "fill_observed",
        cid="cid-fut-ovf",
        exchange="kraken_futures",
        instrument="BTC-USD-PERP",
        shard_key="kraken_futures.BTC-USD-PERP.live",
        exec_id="e-fut-ovf",
        side="buy",
        fill_size=1e200,
        fill_price=1e100,
        fee=0.0,
    )

    await guard.restore_unbookable_fills(repository, lambda _shard: True)
    open_by_cid = {row.key.client_order_id: row for row in await guard._store.list_open()}
    assert set(open_by_cid) == {"cid-mix", "cid-fut-ovf"}
    assert open_by_cid["cid-mix"].hold_kind == FILL_WITHOUT_EXEC_ID
    assert open_by_cid["cid-fut-ovf"].hold_kind == UNUSABLE_FILL_AMOUNTS

    async with repository.session() as session:
        await release_by_owner(session, [open_by_cid["cid-fut-ovf"]], ("owner", "verified"), NOW)
        await session.commit()
    guard.reset()
    await guard.restore_unbookable_fills(repository, lambda _shard: True)
    assert set(guard.unresolved_orders()) == {"cid-mix"}


async def _seed_futures_spec(
    repository: SQLAlchemyRepository,
    native_symbol: str,
    contract_size: Decimal,
    *,
    valid_from: datetime = NOW - timedelta(hours=1),
    known_to: datetime = KNOWN_TO_MAX,
) -> None:
    """Persist one Kraken Futures symbol, instrument and linear contract spec."""
    symbol_pid = str(uuid7())
    inst_pid = str(uuid7())
    base, quote = native_symbol.split("-", 1)
    async with repository.session() as session:
        session.add(
            Symbol(
                public_id=symbol_pid,
                native_symbol=native_symbol,
                base=base,
                quote=quote,
                created_at=valid_from,
                timestamp=valid_from,
                known_to=known_to,
                session_id=SESSION,
                sequence_id=1,
            )
        )
        session.add(
            Instrument(
                public_id=inst_pid,
                symbol_public_id=symbol_pid,
                exchange="kraken_futures",
                timestamp=valid_from,
                known_to=known_to,
                session_id=SESSION,
                sequence_id=2,
            )
        )
        session.add(
            InstrumentSpec(
                public_id=str(uuid7()),
                instrument_public_id=inst_pid,
                timestamp=valid_from,
                known_to=known_to,
                session_id=SESSION,
                sequence_id=3,
                quantity_unit="contract_count",
                contract_payoff_model="linear",
                contract_value_currency="USD",
                settlement_currency="USD",
                contract_size=contract_size,
            )
        )
        await session.commit()


async def test_restore_unbookable_fills_contains_cross_instrument_guard_conflicts(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository
) -> None:
    """Isolate cross-instrument CID guard conflicts without aborting other scopes.

    Given: an existing guard on BTC-USD for cid-conflict, a malformed fill reusing
        cid-conflict on ETH-USD, and an unrelated malformed fill on SOL-USD,
    When: restore_unbookable_fills runs and refresh runs afterward,
    Then: ValueError is contained, ETH-USD is returned as conflicted and stays blocked
        in has_unbookable_fill across refresh, and SOL-USD still parks normally.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row("cid-conflict"))
    eth_shard = f"kraken.ETH-USD.live.{WALLET[-12:]}"
    sol_shard = f"kraken.SOL-USD.live.{WALLET[-12:]}"
    await add_event(
        repository,
        "fill_observed",
        cid="cid-conflict",
        instrument="ETH-USD",
        shard_key=eth_shard,
        exec_id="e-eth-bad",
        side="buy",
        fill_size=0.0,
        fill_price=100.0,
        fee=0.5,
    )
    await add_event(
        repository,
        "fill_observed",
        cid="cid-sol",
        instrument="SOL-USD",
        shard_key=sol_shard,
        exec_id="e-sol-bad",
        side="buy",
        fill_size=0.0,
        fill_price=50.0,
        fee=0.25,
    )

    conflicts = await guard.restore_unbookable_fills(repository, lambda _shard: True)

    assert conflicts == [(eth_shard, WALLET, NOW)]
    assert guard.has_unbookable_fill((WALLET, "kraken", "ETH-USD"))
    assert guard.has_unbookable_fill((WALLET, "kraken", "SOL-USD"))
    await guard.refresh()
    assert guard.has_unbookable_fill((WALLET, "kraken", "ETH-USD"))
    assert guard.is_unresolved("cid-sol")


async def test_restore_unbookable_fills_uses_bounded_sql_and_batches_futures_specs(
    guard: OrderResolutionGuard,
    repository: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep startup unbookable-fill scan bounded in SQL queries and rows.

    Given: 25 sound spot fills, 15 sound Kraken Futures fills across two symbols,
        one overflowing futures fill, three unbookable spot fills, and a small scan batch size,
    When: restore_unbookable_fills scans venue_events and a huge-multiplier spec is also tested,
    Then: instrument_specs is queried once per scan (never N+1), venue_events reads use
        LIMIT keyset pagination skipping sound fills, and all unbookable orders park.
    """
    await _seed_futures_spec(repository, "BTC-USD-PERP", Decimal("0.001"))
    await _seed_futures_spec(repository, "ETH-USD-PERP", Decimal("10"))
    await _seed_futures_spec(repository, "SOL-USD-PERP", Decimal("1e20"))
    await _seed_futures_spec(
        repository,
        "ADA-USD-PERP",
        Decimal("1"),
        valid_from=NOW - timedelta(hours=2),
        known_to=NOW - timedelta(hours=1),
    )

    for idx in range(25):
        await add_event(
            repository,
            "fill_observed",
            cid=f"cid-spot-ok-{idx}",
            exec_id=f"e-spot-ok-{idx}",
            side="buy",
            fill_size=1.0,
            cum_fill_size=1.0,
            fill_price=100.0,
            fee=0.01,
        )
    for idx in range(15):
        sym = "BTC-USD-PERP" if idx % 2 == 0 else "ETH-USD-PERP"
        await add_event(
            repository,
            "fill_observed",
            cid=f"cid-fut-ok-{idx}",
            exchange="kraken_futures",
            instrument=sym,
            shard_key=f"kraken_futures.{sym}.live",
            exec_id=f"e-fut-ok-{idx}",
            side="buy",
            fill_size=2.0,
            cum_fill_size=2.0,
            fill_price=200.0,
            fee=0.01,
        )
    await add_event(
        repository,
        "fill_observed",
        cid="cid-fut-expired",
        exchange="kraken_futures",
        instrument="ADA-USD-PERP",
        shard_key="kraken_futures.ADA-USD-PERP.live",
        exec_id="e-fut-expired",
        side="buy",
        fill_size=1e200,
        fill_price=1.0,
        fee=0.0,
    )
    await add_event(
        repository,
        "fill_observed",
        cid="cid-fut-ovf",
        exchange="kraken_futures",
        instrument="SOL-USD-PERP",
        shard_key="kraken_futures.SOL-USD-PERP.live",
        exec_id="e-fut-ovf",
        side="buy",
        fill_size=1e200,
        fill_price=1e100,
        fee=0.0,
    )
    for idx in range(3):
        await add_event(
            repository,
            "fill_observed",
            cid=f"cid-bad-{idx}",
            exec_id=f"e-bad-{idx}",
            side="buy",
            fill_size=0.0,
            fill_price=100.0,
            fee=0.5,
        )

    monkeypatch.setattr(order_resolution, "_RECOVERY_SCAN_BATCH_SIZE", 2)
    sql_log: list[str] = []

    def _capture_sql(
        _conn: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _executemany: bool,
    ) -> None:
        """Record each SQL statement executed during recovery scan."""
        sql_log.append(statement)

    sqlalchemy_event.listen(repository.engine.sync_engine, "before_cursor_execute", _capture_sql)
    try:
        conflicts = await guard.restore_unbookable_fills(repository, lambda _shard: True)
    finally:
        sqlalchemy_event.remove(
            repository.engine.sync_engine, "before_cursor_execute", _capture_sql
        )

    assert conflicts == []
    assert set(guard.unresolved_orders()) == {"cid-fut-ovf", "cid-bad-0", "cid-bad-1", "cid-bad-2"}
    spec_selects = [
        stmt for stmt in sql_log if "FROM symbols" in stmt and "instrument_specs" in stmt
    ]
    venue_selects = [stmt for stmt in sql_log if "FROM venue_events" in stmt]
    assert len(spec_selects) == 1
    assert len(venue_selects) == 3
    assert all("LIMIT" in stmt for stmt in venue_selects)

    await _seed_futures_spec(repository, "DOGE-USD-PERP", Decimal("1e400"))
    await add_event(
        repository,
        "fill_observed",
        cid="cid-fut-huge-mult",
        exchange="kraken_futures",
        instrument="DOGE-USD-PERP",
        shard_key="kraken_futures.DOGE-USD-PERP.live",
        exec_id="e-fut-huge-mult",
        side="buy",
        fill_size=1.0,
        fill_price=1.0,
        fee=0.0,
    )
    await guard.restore_unbookable_fills(repository, lambda _shard: True)
    assert guard.is_unresolved("cid-fut-huge-mult")

    async with repository.session() as session:
        assert await load_futures_fill_multipliers(session, []) == {}

    assert (
        guard.is_owner_reviewed(
            cast(
                VenueEventRow,
                {
                    "event_type": "order_terminal",
                    "mode": "live",
                    "public_id": "p",
                    "wallet_public_id": WALLET,
                    "exchange": "kraken",
                    "client_order_id": "cid-1",
                    "instrument": "BTC-USD",
                },
            )
        )
        is False
    )
    assert (
        guard.is_owner_reviewed(
            cast(
                VenueEventRow,
                {
                    "event_type": "fill_observed",
                    "mode": "live",
                    "public_id": "",
                    "wallet_public_id": WALLET,
                    "exchange": "kraken",
                    "client_order_id": "cid-1",
                    "instrument": "BTC-USD",
                },
            )
        )
        is False
    )
    assert (
        guard.is_owner_reviewed(
            cast(
                VenueEventRow,
                {
                    "event_type": "fill_observed",
                    "mode": "live",
                    "public_id": "p-no-wallet",
                    "wallet_public_id": "",
                    "exchange": "kraken",
                    "client_order_id": "cid-1",
                    "instrument": "BTC-USD",
                },
            )
        )
        is False
    )
