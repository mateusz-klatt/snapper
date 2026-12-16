"""Proof needs an authoritative cumulative, and expiry needs an untouched CREATE."""

from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select
from sqlalchemy import update

import snapper.data.repository as repository_module
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_store import REJECTION_CONTRADICTED
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueEventInsertRow
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import SHARD
from tests.helpers.order_resolution import WALLET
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


@pytest.mark.parametrize(
    "case",
    [
        ("order_rejected", "live", "cid-1", WALLET, True),
        ("order_breaker_open", "live", "cid-1", WALLET, True),
        ("order_interlock_blocked", "live", "cid-1", WALLET, True),
        ("order_rejected", "live", "cid-1", "", True),
        ("order_rejected", "paper", "cid-1", WALLET, False),
        ("order_accepted", "live", "cid-1", WALLET, False),
        ("balance_mismatch", "live", None, WALLET, False),
    ],
)
async def test_live_rejection_serializes_with_the_final_claim(
    repository: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
    case: tuple[str, str, str | None, str, bool],
) -> None:
    """Only live refusal evidence requires the shared rejection lock.

    Given: A real SQLite event writer and a spy on the order lock.
    When: A venue event commits.
    Then: Every rejection took the matching order lock and the evidence is visible.
    """
    kind, mode, cid, wallet, serialized = case
    lock = AsyncMock(wraps=repository_module.begin_order_transaction)
    monkeypatch.setattr(repository_module, "begin_order_transaction", lock)
    row = VenueEventInsertRow(
        event_type=kind,
        exchange="kraken",
        instrument="BTC-USD",
        mode=mode,
        client_order_id=cid,
        session_id=SESSION,
        timestamp=NOW,
        sequence_id=1,
        shard_key=SHARD,
        received_at=NOW,
    )
    if wallet:
        row["wallet_public_id"] = wallet
    seq = await repository.insert_venue_event(row)
    async with repository.session() as session:
        assert (
            await session.scalar(select(VenueEvent.event_type).where(VenueEvent.id == seq)) == kind
        )
    if serialized:
        assert lock.await_args is not None
        assert lock.await_args.args[1:] == ("sqlite", wallet, [cid])
    else:
        lock.assert_not_awaited()


async def test_resurrection_holds_the_order_without_a_subscriber(
    repository: SQLAlchemyRepository,
) -> None:
    """A durable rejection reversal must restore the guard even if delivery was lost.

    Given: A rejected live order released at zero and a newly discovered fill.
    When: The reconciler reverses the rejection with no running engine.
    Then: The transition reopens one held generation and a stale retry does nothing.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    _, public_id = await seed_trade_command(repository, command_row("cid-1", "rejected"))
    await add_event(repository, "order_rejected")
    assert (await store.prove_and_release(key(), NOW)).released
    await add_event(repository, "fill_observed", fill_size=0.25, exec_id="late")
    now = NOW + timedelta(seconds=1)
    for expected in (True, False):
        assert (
            await repository.advance_trade_command_lifecycle(
                public_id, "rejected", "accepted", now, SESSION, 2, clear_terminal_at=True
            )
            is expected
        )
    [guard] = await store.list_open()
    assert guard.key == key(generation=1)
    assert guard.hold_kind == REJECTION_CONTRADICTED


async def test_missing_rejected_command_loses_the_recovery_race(
    repository: SQLAlchemyRepository,
) -> None:
    """Keep an absent command out of the guard ledger.

    Given: The public ID no longer names a current revision.
    When: A stale recovery task tries to reverse the rejection.
    Then: It loses the compare-and-swap without inventing a guard.
    """
    assert not await repository.advance_trade_command_lifecycle(
        SESSION, "rejected", "accepted", NOW, SESSION, 1, clear_terminal_at=True
    )
    assert await OrderResolutionStore(repository).list_open() == []


async def test_resurrection_cannot_commit_without_its_hold(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Roll back the command transition if persisting its hold fails.

    Given: A durable live rejection and a store that cannot record its contradiction.
    When: The reconciler attempts resurrection.
    Then: The rejection remains visible for the next recovery cycle.
    """
    _, public_id = await seed_trade_command(repository, command_row("cid-1", "rejected"))
    failure = AsyncMock(side_effect=RuntimeError("hold unavailable"))
    monkeypatch.setattr(repository_module, "record_contradiction", failure)
    with pytest.raises(RuntimeError, match="hold unavailable"):
        await repository.advance_trade_command_lifecycle(
            public_id, "rejected", "accepted", NOW, SESSION, 2, clear_terminal_at=True
        )
    command = await repository.get_active_create_command_by_client_order_id("cid-1", "kraken")
    assert command is not None and command["status"] == "rejected"


async def test_postgres_rejection_without_a_wallet_cannot_lock_a_different_identity(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Missing wallet scope fails before the PostgreSQL advisory lock.

    Given: A live rejection missing its executor wallet.
    When: The PostgreSQL writer would acquire its order lock.
    Then: It raises explicitly instead of pretending an empty wallet protects the order.
    """
    monkeypatch.setattr(SQLAlchemyRepository, "dialect_name", "postgresql")
    with pytest.raises(ValueError, match="requires a wallet"):
        await repository.insert_venue_event(
            {"event_type": "order_rejected", "mode": "live", "client_order_id": "cid-1"}
        )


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
    When: a receipt arrives before the matching venue execution,
    Then: proof waits for both the booking and its execution identity.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=0.4)

    assert (await store.prove_and_release(key(), NOW)).outcome == "booked_mismatch"
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", "E1", 0.4)]
    )
    assert (await store.prove_and_release(key(), NOW)).outcome == "booked_mismatch"
    await add_event(repository, "fill_observed", exec_id="E1", fill_size=0.4)
    assert (await store.prove_and_release(key(), NOW)).released is True


@pytest.mark.parametrize(
    ("kind", "status", "first", "second"),
    [
        ("order_terminal", "canceled", 0.4, 1.0),
        ("order_terminal", "canceled", 1.0, 0.4),
        ("fill_observed", "filled", 0.0, 1.0),
        ("fill_observed", "FILLED", 1.0, 0.0),
        ("fill_observed", "filled", 0.0, 1e-12),
        ("fill_observed", "partial", 0.4, 1.0),
    ],
)
async def test_booking_the_larger_report_cannot_override_a_conflicting_final(
    repository: SQLAlchemyRepository, kind: str, status: str, first: float, second: float
) -> None:
    """A competing cumulative cannot override a terminal report.

    Given: two venue observations and bookings matching the higher cumulative,
    When: a terminal cumulative disagrees with that quantity,
    Then: proof keeps the guard open regardless of which report came first.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=first)
    await add_event(repository, kind, status=status, cum_fill_size=second)
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", "E1", max(first, second))]
    )

    proof = await store.prove_and_release(key(), NOW)

    assert (proof.outcome, proof.released) == ("ambiguous_evidence", False)
    assert [guard.key for guard in await store.list_open()] == [key()]


async def test_deltas_above_a_terminal_cumulative_keep_the_guard_open(
    repository: SQLAlchemyRepository,
) -> None:
    """A terminal cumulative must cover every observed fill.

    Given: two deltas without cumulatives and a final covering only one of them,
    When: the booked quantity matches the sum of the deltas,
    Then: that sum cannot replace the final as proof.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    for execution in ("E1", "E2"):
        await add_event(
            repository, "fill_observed", status="partial", exec_id=execution, fill_size=0.5
        )
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=0.5)
    await repository.upsert_checkpoint(
        checkpoint_row(),
        booked_fills=[booked_row("cid-1", execution, 0.5) for execution in ("E1", "E2")],
    )
    assert (await store.prove_and_release(key(), NOW)).outcome == "ambiguous_evidence"


async def test_matching_finals_allow_earlier_partials_and_float_noise(
    repository: SQLAlchemyRepository,
) -> None:
    """Consistent final evidence can follow a smaller partial cumulative.

    Given: two fills and a final report with ordinary floating point noise,
    When: the consumer books both executions,
    Then: the matching final reports permit release.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(
        repository,
        "fill_observed",
        status="partial",
        exec_id="E1",
        fill_size=0.1,
        cum_fill_size=0.1,
    )
    await add_event(
        repository, "fill_observed", status="filled", exec_id="E2", fill_size=0.2, cum_fill_size=0.3
    )
    await add_event(repository, "order_terminal", status="filled", cum_fill_size=0.1 + 0.2)
    await repository.upsert_checkpoint(
        checkpoint_row(),
        booked_fills=[booked_row("cid-1", "E1", 0.1), booked_row("cid-1", "E2", 0.2)],
    )
    assert (await store.prove_and_release(key(), NOW)).released


async def test_bookings_must_match_each_final_directly(repository: SQLAlchemyRepository) -> None:
    """The tolerance between two reports cannot extend the tolerance on bookings.

    Given: two close finals and a booking close only to the larger one,
    When: proof compares the three quantities,
    Then: the booking still disagrees with the smaller final.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    for cumulative in (1.0 - 1.6e-9, 1.0 - 0.8e-9):
        await add_event(repository, "order_terminal", status="canceled", cum_fill_size=cumulative)
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", "E1", 1.0)]
    )
    assert (await store.prove_and_release(key(), NOW)).outcome == "booked_mismatch"


@pytest.mark.parametrize(
    ("delta", "cumulative"),
    [(-0.2, 0.0), (0.0, -0.2), (float("inf"), None), (0.0, float("-inf"))],
)
async def test_invalid_fill_cannot_be_hidden_by_a_matching_final(
    repository: SQLAlchemyRepository, delta: float, cumulative: float | None
) -> None:
    """Invalid venue inputs invalidate proof before reduction.

    Given: a malformed fill followed by a zero terminal cumulative,
    When: proof runs with nothing booked,
    Then: the malformed quantity keeps the guard open.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(
        repository, "fill_observed", status="partial", fill_size=delta, cum_fill_size=cumulative
    )
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=0.0)
    assert (await store.prove_and_release(key(), NOW)).outcome == "ambiguous_evidence"


@pytest.mark.parametrize("quantity", [float("inf"), -0.5])
async def test_invalid_terminal_cumulative_never_releases(
    repository: SQLAlchemyRepository, quantity: float
) -> None:
    """A malformed terminal quantity cannot establish proof against zero bookings.

    Given: a negative or infinite final cumulative,
    When: proof runs with nothing booked,
    Then: the guard stays open.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=quantity)
    assert (await store.prove_and_release(key(), NOW)).outcome == "ambiguous_evidence"
    assert [guard.key for guard in await store.list_open()] == [key()]


@pytest.mark.parametrize("quantity", [float("inf"), -0.5])
async def test_invalid_booking_cannot_be_offset_by_other_fills(
    repository: SQLAlchemyRepository, quantity: float
) -> None:
    """A negative booking cannot cancel a valid one and an infinite booking fails proof.

    Given: a valid booking and a malformed one against a final of zero,
    When: proof runs,
    Then: the bookings cannot prove release even if they sum to zero.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=0.0)
    await repository.upsert_checkpoint(
        checkpoint_row(),
        booked_fills=[booked_row("cid-1", "E1", 0.5), booked_row("cid-1", "E2", quantity)],
    )
    assert (await store.prove_and_release(key(), NOW)).outcome == "booked_mismatch"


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
