"""Coordinator-side order-resolution guard: admission, proof-only release and alerts."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from loguru import logger

from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.core.types import HealthStatusEnum
from snapper.data.order_resolution_store import GuardKey
from snapper.data.order_resolution_store import OpenGuard
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import ResolutionProof
from snapper.data.repository import SQLAlchemyRepository
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import add_event
from tests.helpers.order_resolution import booked_row
from tests.helpers.order_resolution import checkpoint_row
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


def test_admission_refuses_increases_and_admits_proven_reductions(
    guard: OrderResolutionGuard,
) -> None:
    """Only orders proven to reduce the booked position pass while guarded.

    Given: no guard, then an unresolved 0.5 sell on a booked long of 1.0,
    When: orders of each shape are checked,
    Then: increases and possible overshoots are refused, reductions admitted.
    """
    assert guard.exposure_refusal(SCOPE, "buy", 5.0, 0.0, reduce_only=False) is None
    row = guard_row("cid-sell", 0.5)
    row["side"] = "sell"
    guard.track(row)
    guard.note_booked("cid-sell", 0.1)
    guard.note_booked("cid-other", 1.0)
    assert guard.exposure_refusal(SCOPE, "buy", 0.1, 1.0, reduce_only=False) is not None
    assert guard.exposure_refusal(SCOPE, "buy", 0.1, 0.0, reduce_only=False) is not None
    assert guard.exposure_refusal(SCOPE, "sell", 0.6, 1.0, reduce_only=False) is None
    assert guard.exposure_refusal(SCOPE, "sell", 0.7, 1.0, reduce_only=False) is not None
    assert guard.exposure_refusal(SCOPE, "buy", 0.5, -1.0, reduce_only=False) is None
    assert guard.exposure_refusal(SCOPE, "sell", 9.0, 1.0, reduce_only=True) is None
    assert (
        guard.exposure_refusal((WALLET, "kraken", "ETH-USD"), "buy", 1.0, 0.0, reduce_only=False)
        is None
    )
    assert guard.unresolved(SCOPE) == ["cid-sell"]
    assert guard.is_unresolved("cid-sell") and not guard.is_unresolved("cid-x")
    assert guard.key_of("cid-x") is None and guard.scope_of("cid-x") is None
    assert guard.scope_of("cid-sell") == SCOPE
    guard.reset()
    assert guard.unresolved_orders() == []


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
    await add_event(repository, "fill_observed", status="filled", fill_size=1.0, cum_fill_size=1.0)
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


async def test_late_fill_reopens_released_guard(
    guard: OrderResolutionGuard, repository: SQLAlchemyRepository
) -> None:
    """A fill after the release reopens the guard as a new generation.

    Given: a guard released on a rejection, a tracked order and an unknown one,
    When: a late fill is announced for each,
    Then: only the released guard reopens, with a warning, as generation 1.
    """
    await open_tracked(repository, guard, guard_row("cid-2"))
    await add_event(repository, "order_rejected", cid="cid-2")
    assert (await guard.resolve("cid-2")) == ResolutionProof("released")
    guard.track(guard_row("cid-open"))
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
    assert guard.exposure_refusal(SCOPE, "buy", 0.1, 0.0, reduce_only=False) is not None
    assert (await guard.resolve("cid-r")) == ResolutionProof("held")
