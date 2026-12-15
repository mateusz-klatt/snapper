"""Proof needs an authoritative cumulative, and expiry needs an untouched CREATE."""

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from sqlalchemy import update

from snapper.data.models import TradeCommand
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.repository import SQLAlchemyRepository
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import add_event
from tests.helpers.order_resolution import booked_row
from tests.helpers.order_resolution import checkpoint_row
from tests.helpers.order_resolution import command_row
from tests.helpers.order_resolution import guard_row
from tests.helpers.order_resolution import key
from tests.helpers.order_resolution import seed_trade_command


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide a migrated-schema SQLite repository."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'proof.db').as_posix()}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


async def test_terminal_without_cumulative_never_releases(
    repository: SQLAlchemyRepository,
) -> None:
    """A cancel without a cumulative is not proof that nothing filled.

    Given: an open guard whose only evidence is an ``order_terminal`` without
        ``cum_fill_size`` and nothing booked,
    When: proof runs,
    Then: the guard stays open with ``terminal_without_cumulative``.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "order_terminal", status="canceled")

    proof = await store.prove_and_release(key(), NOW)

    assert (proof.outcome, proof.released) == ("terminal_without_cumulative", False)


async def test_terminal_with_zero_cumulative_releases(repository: SQLAlchemyRepository) -> None:
    """A cancel whose venue cumulative is zero, with nothing booked, is proof.

    Given: an ``order_terminal`` carrying ``cum_fill_size`` 0.0,
    When: proof runs,
    Then: the guard is released.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=0.0)

    assert (await store.prove_and_release(key(), NOW)).released is True


async def test_terminal_cumulative_above_booked_holds(repository: SQLAlchemyRepository) -> None:
    """A cancel reporting a fill the consumer has not booked keeps the guard.

    Given: an ``order_terminal`` with ``cum_fill_size`` 0.4 and nothing booked,
    When: proof runs, then the fill is booked and proof runs again,
    Then: the first attempt is a mismatch and the second releases.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=0.4)

    assert (await store.prove_and_release(key(), NOW)).outcome == "booked_mismatch"
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", "E1", 0.4)]
    )
    assert (await store.prove_and_release(key(), NOW)).released is True


async def test_filled_fill_without_cumulative_is_not_terminal(
    repository: SQLAlchemyRepository,
) -> None:
    """A ``filled`` fill row without a cumulative is not terminal evidence.

    Given: a ``fill_observed`` with status filled and size 1.0 but no
        cumulative, booked in full,
    When: proof runs,
    Then: the guard stays open.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "fill_observed", status="filled", fill_size=1.0, exec_id="E1")
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", "E1", 1.0)]
    )

    assert (await store.prove_and_release(key(), NOW)).outcome == "terminal_without_cumulative"


async def test_expiry_with_venue_id_is_not_never_dispatched(
    repository: SQLAlchemyRepository,
) -> None:
    """An expired CREATE that carries a venue order id may exist at the venue.

    Given: an expired, never-dispatched command with an exchange order id,
    When: proof runs,
    Then: the guard stays open.
    """
    store = OrderResolutionStore(repository)
    row = command_row("cid-1", "expired")
    row["exchange_order_id"] = "OVENUE-1"
    await seed_trade_command(repository, row)
    await store.open_guard(guard_row())

    assert (await store.prove_and_release(key(), NOW)).outcome == "not_terminal"


async def test_expired_cancel_command_is_not_create_expiry(
    repository: SQLAlchemyRepository,
) -> None:
    """Only the order's CREATE can prove it never reached the venue.

    Given: an expired, never-dispatched cancel command under the order's
        client order id and no CREATE row,
    When: proof runs,
    Then: the guard stays open.
    """
    store = OrderResolutionStore(repository)
    row = command_row("cid-1", "expired")
    row["command_type"] = "cancel"
    await seed_trade_command(repository, row)
    await store.open_guard(guard_row())

    assert (await store.prove_and_release(key(), NOW)).outcome == "not_terminal"


async def test_dispatched_create_is_not_never_dispatched(
    repository: SQLAlchemyRepository,
) -> None:
    """An expired CREATE with a dispatch stamp is not proof either.

    Given: an expired create whose dispatch time is set,
    When: proof runs,
    Then: the guard stays open.
    """
    store = OrderResolutionStore(repository)
    await seed_trade_command(repository, command_row("cid-1", "expired"))
    async with repository.session() as session:
        await session.execute(update(TradeCommand).values(dispatched_at=NOW))
        await session.commit()
    await store.open_guard(guard_row())

    assert (await store.prove_and_release(key(), NOW)).outcome == "not_terminal"
