"""Late live fill durability before any coordinator delivery."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import select

from snapper.application.trade.order_resolution import OrderResolutionGuard
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_admission import OrderResolutionRefusalError
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import list_open_guards
from snapper.data.order_resolution_store import release_by_owner
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueEventInsertRow
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import SHARD
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import booked_row
from tests.helpers.order_resolution import checkpoint_row
from tests.helpers.order_resolution import command_row
from tests.helpers.order_resolution import guard_row
from tests.helpers.order_resolution import key


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated database and a guarded live order."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'late.db'}")
    await repo.create_all()
    try:
        await OrderResolutionStore(repo).open_guard(guard_row())
        yield repo
    finally:
        await repo.engine.dispose()


def _fill(exec_id: str = "second") -> VenueEventInsertRow:
    """Build a live fill before the coordinator has received its frame."""
    return {
        "event_type": "fill_observed",
        "shard_key": SHARD,
        "wallet_public_id": WALLET,
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "client_order_id": "cid-1",
        "session_id": SESSION,
        "sequence_id": 1 if exec_id == "first" else 2,
        "received_at": NOW,
        "timestamp": NOW,
        "exec_id": exec_id,
        "side": "buy",
        "fill_price": 100.0,
        "fill_size": 0.4 if exec_id == "first" else 0.1,
        "cum_fill_size": 0.4 if exec_id == "first" else 0.5,
        "status": "filled" if exec_id == "first" else "partially_filled",
    }


async def _prove(repository: SQLAlchemyRepository) -> None:
    """Book a first fill and close its guard on proof."""
    await repository.insert_venue_event(_fill("first"))
    await repository.upsert_checkpoint(
        checkpoint_row(1), booked_fills=[booked_row("cid-1", "first", 0.4)]
    )
    assert (await OrderResolutionStore(repository).prove_and_release(key(), NOW)).released


async def _snapshot(repository: SQLAlchemyRepository) -> None:
    """Seed inventory that is fresh by time but predates a subsequent fill."""
    now = datetime.now(UTC)
    async with repository.session() as session:
        LiveWalletStore(session, WALLET).record_snapshot(
            now, WalletSnapshot(now, "account", WalletEvidence({"BTC": Decimal(1)}, {}))
        )
        await session.commit()


@pytest.mark.parametrize("owner_reset", [False, True])
async def test_late_fill_without_new_terminal_reopens_across_restart(
    repository: SQLAlchemyRepository, owner_reset: bool
) -> None:
    """Persist the next generation even if the fill frame never arrives.

    Given: a guard released by proof or by its owner and a recent wallet observation,
    When: the executor commits a late fill before a coordinator restart,
    Then: the new generation blocks exposure and the old inventory cannot cover an exit.
    """
    if owner_reset:
        async with repository.session() as session:
            await release_by_owner(
                session, await list_open_guards(session), ("op", "reviewed"), NOW
            )
            await session.commit()
    else:
        await _prove(repository)
    await _snapshot(repository)
    await repository.insert_venue_event(_fill())
    store = OrderResolutionStore(repository)
    assert [row.key for row in await store.list_open()] == [key(generation=1)]
    await repository.engine.dispose()
    coordinator = OrderResolutionGuard(store)
    await coordinator.rebuild([])
    assert coordinator.is_unresolved("cid-1")
    with pytest.raises(OrderResolutionRefusalError):
        await repository.insert_trade_command(command_row("cid-2", "created"))
    async with repository.session() as session:
        with pytest.raises(ValueError, match="missing or failed"):
            await LiveWalletStore(session, WALLET).fresh_snapshot()
    await _snapshot(repository)
    assert not await coordinator.reopen_after_late_fill(key())
    async with repository.session() as session:
        assert (await LiveWalletStore(session, WALLET).fresh_snapshot()).account_id == "account"


async def test_booked_replay_stays_released_but_changed_economics_reopen(
    repository: SQLAlchemyRepository,
) -> None:
    """Do not treat reuse of a venue ID with changed economics as a replay.

    Given: a booked execution with a proven release,
    When: its exact copy arrives and then a copy with a different price arrives,
    Then: only the conflict reopens the guard and invalidates the snapshot.
    """
    await _prove(repository)
    await _snapshot(repository)
    store = OrderResolutionStore(repository)
    await repository.insert_venue_event(_fill("first"))
    assert not await store.list_open()
    async with repository.session() as session:
        assert await LiveWalletStore(session, WALLET).fresh_snapshot()
    await repository.insert_venue_event({**_fill("first"), "fill_price": 101.0})
    assert [row.key for row in await store.list_open()] == [key(generation=1)]
    assert not (await store.prove_and_release(key(generation=1), NOW)).released


async def test_transactional_fill_reopens_and_rolls_back_with_evidence(
    repository: SQLAlchemyRepository,
) -> None:
    """Respect caller ownership of the transaction on both outcomes.

    Given: a released guard and a snapshot,
    When: a writer stages a new fill and rolls back before retrying,
    Then: the fill, the guard and the inventory change are atomic.
    """
    await _prove(repository)
    await _snapshot(repository)
    async with repository.session() as session, session.begin():
        await repository.insert_venue_event_in_transaction(session, _fill())
        assert [g.key for g in await list_open_guards(session)] == [key(generation=1)]
        assert await LiveWalletStore(session, WALLET).last_snapshot() is None
        await session.rollback()
    async with repository.session() as session:
        assert not await list_open_guards(session)
        assert await LiveWalletStore(session, WALLET).fresh_snapshot()
        assert (
            await session.scalar(select(VenueEvent.id).where(VenueEvent.exec_id == "second"))
            is None
        )
        await repository.insert_venue_event_in_transaction(session, _fill())
        await session.commit()
    assert [g.key for g in await OrderResolutionStore(repository).list_open()] == [
        key(generation=1)
    ]


async def test_late_futures_fill_only_reopens_its_own_scope(
    repository: SQLAlchemyRepository,
) -> None:
    """Isolate a futures fill from an identically named spot order.

    Given: two released guards sharing the same wallet and client order ID,
    When: a futures writer stages a late fill in its existing transaction,
    Then: only the futures guard reopens and the spot inventory remains current.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard({**guard_row(), "exchange": "kraken_futures"})
    async with repository.session() as session:
        await release_by_owner(session, await list_open_guards(session), ("op", "reviewed"), NOW)
        await session.commit()
    await _snapshot(repository)
    async with repository.session() as session, session.begin():
        await repository.insert_venue_event_in_transaction(
            session, {**_fill(), "exchange": "kraken_futures", "exec_id": None, "trade_id": "t2"}
        )
        assert await LiveWalletStore(session, WALLET).fresh_snapshot()
    [pending] = await store.list_open()
    assert pending.key.exchange == "kraken_futures"
    assert pending.key.generation == 1
