"""Durable order-resolution guards and the persisted consumer fill dedupe.

These tests pin when a guard may be released (only on proof or by an owner
reset), that contradicted rejections stay held, and that the booked-fill
unique key rejects a second booking inside the checkpoint transaction.
"""

from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.exc import IntegrityError

from snapper.data.models import OrderBookedFill
from snapper.data.models import OrderResolutionFact
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import VenueEvidence
from snapper.data.order_resolution_store import assess_evidence
from snapper.data.order_resolution_store import begin_guard_transaction
from snapper.data.order_resolution_store import list_open_guards
from snapper.data.order_resolution_store import quantities_match
from snapper.data.order_resolution_store import release_by_owner
from snapper.data.order_resolution_store import unresolved_reason
from snapper.data.repository import SQLAlchemyRepository
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import WALLET
from tests.helpers.order_resolution import add_event
from tests.helpers.order_resolution import booked_row
from tests.helpers.order_resolution import checkpoint_row
from tests.helpers.order_resolution import command_row
from tests.helpers.order_resolution import guard_row
from tests.helpers.order_resolution import key


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide a migrated-schema SQLite repository."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'guards.db').as_posix()}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


async def facts(repository: SQLAlchemyRepository) -> list[tuple[str, int, str, str]]:
    """Return every recorded fact as (client id, generation, fact, kind)."""
    async with repository.session() as session:
        rows = await session.execute(
            select(
                OrderResolutionFact.client_order_id,
                OrderResolutionFact.generation,
                OrderResolutionFact.fact,
                OrderResolutionFact.kind,
            ).order_by(OrderResolutionFact.generation, OrderResolutionFact.fact)
        )
        return [tuple(row) for row in rows]


async def test_proof_releases_terminal_order_booked_to_venue_cumulative(
    repository: SQLAlchemyRepository,
) -> None:
    """A terminal order whose booked quantity equals the venue cumulative releases.

    Given: a guard, a complete fill at the venue and the same quantity booked,
    When: proof runs,
    Then: the guard is released with a proof fact and no longer listed.
    """
    store = OrderResolutionStore(repository)
    assert await store.open_guard(guard_row()) is True
    await add_event(repository, "fill_observed", status="filled", fill_size=1.0, cum_fill_size=1.0)
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", "e1", 1.0)]
    )
    proof = await store.prove_and_release(key(), NOW)
    assert (proof.outcome, proof.released, proof.venue_cum, proof.booked) == (
        "released",
        True,
        1.0,
        1.0,
    )
    assert await facts(repository) == [("cid-1", 0, "released", "proof")]
    assert await store.list_open() == []
    again = await store.prove_and_release(key(), NOW)
    assert (again.outcome, again.released) == ("already_released", True)


async def test_cancelled_alone_does_not_release_unbooked_fills(
    repository: SQLAlchemyRepository,
) -> None:
    """A cancel report does not release a guard whose fills are not all booked.

    Given: a guard whose order partially filled 0.4 and was then cancelled,
        with nothing booked yet,
    When: proof runs,
    Then: the guard holds (booked mismatch) until the fill is booked.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "fill_observed", status="partial", fill_size=0.4, cum_fill_size=0.4)
    await add_event(repository, "order_terminal", status="canceled")
    proof = await store.prove_and_release(key(), NOW)
    assert (proof.outcome, proof.venue_cum, proof.booked) == ("booked_mismatch", 0.4, 0.0)
    assert [guard.key for guard in await store.list_open()] == [key()]
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", "e1", 0.4)]
    )
    assert (await store.prove_and_release(key(), NOW)).released is True


async def test_working_order_is_not_terminal(repository: SQLAlchemyRepository) -> None:
    """An accepted, partially filled order is not terminal.

    Given: a guard with an acceptance and a partial fill, both booked,
    When: proof runs,
    Then: the outcome is not_terminal and the guard stays open.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "order_accepted")
    await add_event(
        repository, "fill_observed", status="partial", fill_size=0.4, cum_fill_size=None
    )
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", "e1", 0.4)]
    )
    assert (await store.prove_and_release(key(), NOW)).outcome == "not_terminal"


@pytest.mark.parametrize(
    "event_type", ["order_rejected", "order_breaker_open", "order_interlock_blocked"]
)
async def test_uncontradicted_rejection_releases(
    repository: SQLAlchemyRepository, event_type: str
) -> None:
    """A rejection nothing contradicts is terminal with nothing filled.

    Given: a guard whose only evidence is a pre-venue or venue rejection,
    When: proof runs,
    Then: the guard is released.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, event_type)
    assert (await store.prove_and_release(key(), NOW)).outcome == "released"


@pytest.mark.parametrize("contradiction", ["order_accepted", "order_terminal", "fill_observed"])
async def test_contradicted_rejection_is_stored_and_holds(
    repository: SQLAlchemyRepository, contradiction: str
) -> None:
    """A rejection contradicted by a later fact stores a hold until an owner reset.

    Given: a guard whose order was rejected and also accepted, terminal or filled,
    When: proof runs twice,
    Then: the first stores a rejection_contradicted hold and both refuse release.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "order_rejected")
    await add_event(repository, contradiction, status="filled", fill_size=1.0, cum_fill_size=1.0)
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", "e1", 1.0)]
    )
    assert (await store.prove_and_release(key(), NOW)).outcome == "rejection_contradicted"
    assert await facts(repository) == [("cid-1", 0, "hold", "rejection_contradicted")]
    assert (await store.prove_and_release(key(), NOW)).outcome == "held"
    async with repository.session() as session:
        assert (
            await unresolved_reason(session, WALLET, "kraken", "cid-1") == "rejection_contradicted"
        )


async def test_acceptance_after_released_rejection_reopens_guard(
    repository: SQLAlchemyRepository,
) -> None:
    """An ACCEPTED re-published after a released rejection reopens a held guard.

    Given: a guard released on an uncontradicted rejection,
    When: an acceptance arrives for the same order,
    Then: generation 1 opens with a rejection_contradicted hold and proof keeps it.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "order_rejected")
    assert (await store.prove_and_release(key(), NOW)).released is True
    async with repository.session() as session:
        assert await unresolved_reason(session, WALLET, "kraken", "cid-1") is None
    held = await store.contradict_if_rejected(key(), NOW)
    assert held == key(generation=1)
    assert await facts(repository) == [
        ("cid-1", 0, "released", "proof"),
        ("cid-1", 1, "hold", "rejection_contradicted"),
    ]
    assert [guard.key for guard in await store.list_open()] == [key(generation=1)]
    assert (await store.prove_and_release(key(generation=1), NOW)).outcome == "held"
    assert await store.open_guard(guard_row()) is False


async def test_acceptance_without_rejection_changes_nothing(
    repository: SQLAlchemyRepository,
) -> None:
    """An ordinary acceptance neither holds nor reopens a guard.

    Given: an open guard without any rejection, and an order with no guard,
    When: acceptances arrive,
    Then: nothing is recorded.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    assert await store.contradict_if_rejected(key(), NOW) is None
    await add_event(repository, "order_rejected", cid="cid-unguarded")
    assert await store.contradict_if_rejected(key("cid-unguarded"), NOW) is None
    assert await facts(repository) == []
    async with repository.session() as session:
        assert await unresolved_reason(session, WALLET, "kraken", "cid-1") == "open"
        assert await unresolved_reason(session, WALLET, "kraken", "cid-unguarded") is None


async def test_acceptance_after_rejection_holds_open_guard_once(
    repository: SQLAlchemyRepository,
) -> None:
    """A contradiction on an open guard adds one hold and no new generation.

    Given: an open guard whose order was rejected,
    When: two acceptances arrive,
    Then: one hold is stored on generation 0.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "order_rejected")
    assert await store.contradict_if_rejected(key(), NOW) == key()
    assert await store.contradict_if_rejected(key(), NOW) == key()
    assert await facts(repository) == [("cid-1", 0, "hold", "rejection_contradicted")]


async def test_hold_blocks_proof_until_owner_reset(repository: SQLAlchemyRepository) -> None:
    """A hold keeps a provable guard until an owner reset, which is audited.

    Given: a guard held for blocked fill recovery whose order is fully booked,
    When: proof runs and then the owner resets it,
    Then: proof refuses, the reset releases it with the operator and reason.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await store.open_guard(guard_row("cid-2"))
    assert await store.hold(key(), ("fill_recovery_blocked", "executor", "why"), NOW) is True
    assert await store.hold(key(), ("fill_recovery_blocked", "executor", "why"), NOW) is False
    assert await store.hold(key("cid-missing"), ("k", "a", "r"), NOW) is False
    await add_event(repository, "fill_observed", status="filled", fill_size=1.0, cum_fill_size=1.0)
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", "e1", 1.0)]
    )
    assert (await store.prove_and_release(key(), NOW)).outcome == "held"
    async with repository.session() as session:
        guards = await list_open_guards(
            session, wallet_public_id=WALLET, exchange="kraken", instrument="BTC-USD"
        )
        assert [(guard.key.client_order_id, guard.hold_kind, guard.booked) for guard in guards] == [
            ("cid-1", "fill_recovery_blocked", 1.0),
            ("cid-2", None, 0.0),
        ]
        released = await release_by_owner(session, guards[:1], ("admin", "venue checked"), NOW)
        await session.commit()
    assert released == ["cid-1"]
    async with repository.session() as session:
        reset = await session.scalar(
            select(OrderResolutionFact).where(OrderResolutionFact.fact == "released")
        )
        assert reset is not None
        assert (reset.kind, reset.actor, reset.reason) == ("owner_reset", "admin", "venue checked")
        assert await list_open_guards(session, instrument="ETH-USD") == []
    assert [guard.key for guard in await store.list_open()] == [key("cid-2")]
    assert await store.hold(key(), ("k", "a", "r"), NOW) is False


async def test_never_dispatched_command_releases(repository: SQLAlchemyRepository) -> None:
    """A command expired before dispatch, with no venue evidence, is terminal.

    Given: guards for an expired never-dispatched command, a dispatched one,
        and an order without any command,
    When: proof runs,
    Then: only the never-dispatched command releases.
    """
    store = OrderResolutionStore(repository)
    await repository.insert_trade_command(command_row("cid-1", "expired"))
    await repository.insert_trade_command(command_row("cid-2", "expired"))
    async with repository.session() as session:
        await session.execute(
            update(TradeCommand)
            .where(TradeCommand.client_order_id == "cid-2")
            .values(dispatched_at=NOW)
        )
        await session.commit()
    for cid in ("cid-1", "cid-2", "cid-3"):
        await store.open_guard(guard_row(cid))
    assert (await store.prove_and_release(key("cid-1"), NOW)).outcome == "released"
    assert (await store.prove_and_release(key("cid-2"), NOW)).outcome == "not_terminal"
    assert (await store.prove_and_release(key("cid-3"), NOW)).outcome == "not_terminal"
    assert (await store.prove_and_release(key("cid-9"), NOW)).outcome == "unknown_guard"


async def test_guard_commits_with_its_command(repository: SQLAlchemyRepository) -> None:
    """The guard row commits in the command's transaction, or neither does.

    Given: a command inserted with a guard row, and a second insert of a
        guard for the same order,
    When: both inserts run,
    Then: the first commits both rows and the failing second commits neither.
    """
    await repository.insert_trade_command(
        command_row("cid-1", "created"), resolution_guard=guard_row()
    )
    with pytest.raises(IntegrityError):
        await repository.insert_trade_command(
            command_row("cid-1", "created"), resolution_guard=guard_row()
        )
    async with repository.session() as session:
        assert await session.scalar(select(func.count()).select_from(OrderResolutionGuard)) == 1
        assert await session.scalar(select(func.count()).select_from(TradeCommand)) == 1


async def test_duplicate_booking_rejected_inside_checkpoint_transaction(
    repository: SQLAlchemyRepository,
) -> None:
    """The unique key refuses a second booking and the checkpoint rolls back with it.

    Given: one fill booked with the first checkpoint,
    When: a second checkpoint books the same execution again,
    Then: IntegrityError is raised and neither the checkpoint nor the fill commits.
    """
    await repository.upsert_checkpoint(
        checkpoint_row(1), booked_fills=[booked_row("cid-1", "e1", 1.0)]
    )
    with pytest.raises(IntegrityError):
        await repository.upsert_checkpoint(
            checkpoint_row(2, position=2.0), booked_fills=[booked_row("cid-1", "e1", 1.0)]
        )
    async with repository.session() as session:
        assert await session.scalar(select(func.count()).select_from(OrderBookedFill)) == 1
        positions = (await session.scalars(select(TradeProjectionCheckpoint.position_qty))).all()
        assert positions == [0.0]


async def test_booked_fill_dedupe_survives_restart(tmp_path: Path) -> None:
    """A booked execution is still known after the process restarts.

    Given: a fill booked through one repository,
    When: a new repository opens the same database,
    Then: the execution key is still reported as booked.
    """
    url = f"sqlite+aiosqlite:///{(tmp_path / 'restart.db').as_posix()}"
    first = SQLAlchemyRepository(url)
    await first.create_all()
    await first.upsert_checkpoint(checkpoint_row(), booked_fills=[booked_row("cid-1", "e1", 1.0)])
    await first.engine.dispose()
    second = SQLAlchemyRepository(url)
    try:
        assert await OrderResolutionStore(second).booked_exec_keys(key()) == {"e1"}
    finally:
        await second.engine.dispose()


def test_assess_and_compare_helpers() -> None:
    """The pure helpers classify evidence and compare quantities within noise.

    Given: evidence shapes and quantity pairs,
    When: they are assessed and compared,
    Then: terminal shapes yield None and others name their reason.
    """
    assert assess_evidence(VenueEvidence(frozenset(), 0.0, False, True)) is None
    assert assess_evidence(VenueEvidence(frozenset({"order_terminal"}), 0.0, False, False)) is None
    assert assess_evidence(VenueEvidence(frozenset(), 0.0, False, False)) == "not_terminal"
    assert quantities_match(0.30000000000000004, 0.3)
    assert not quantities_match(0.3, 0.4)


async def test_guard_transaction_dialects() -> None:
    """PostgreSQL takes an advisory lock, other dialects fail closed.

    Given: sessions on PostgreSQL and an unsupported dialect,
    When: the guard transaction opens,
    Then: PostgreSQL issues the isolation and lock statements, others raise.
    """
    session = MagicMock(execute=AsyncMock())
    await begin_guard_transaction(session, "postgresql", "cid-1")
    assert session.execute.await_count == 2
    with pytest.raises(NotImplementedError):
        await begin_guard_transaction(session, "mysql", "cid-1")
