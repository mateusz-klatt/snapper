"""Durable order-resolution guards and the persisted consumer fill dedupe.

These tests pin when a guard may be released (only on proof or by an owner
reset), that contradicted rejections stay held, and that the booked-fill
unique key rejects a second booking inside the checkpoint transaction.
"""

from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.exc import IntegrityError

from snapper.core.json_types import JsonObject
from snapper.data import order_locks
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import OrderBookedFill
from snapper.data.models import OrderResolutionFact
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_admission import guard_row_for_command
from snapper.data.order_resolution_store import FILL_WITHOUT_EXEC_ID
from snapper.data.order_resolution_store import OrderResolutionStore
from snapper.data.order_resolution_store import VenueEvidence
from snapper.data.order_resolution_store import assess_evidence
from snapper.data.order_resolution_store import begin_guard_transaction
from snapper.data.order_resolution_store import guard_row_for_order
from snapper.data.order_resolution_store import list_open_guards
from snapper.data.order_resolution_store import quantities_match
from snapper.data.order_resolution_store import release_by_owner
from snapper.data.order_resolution_store import reviewed_unidentified_fills
from snapper.data.order_resolution_store import unresolved_reason
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import OrderRow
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
    await add_event(
        repository, "fill_observed", status="filled", exec_id="e1", fill_size=1.0, cum_fill_size=1.0
    )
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


@pytest.mark.parametrize(
    ("exec_id", "trade_id", "size"),
    [("E1", None, 1.0), (None, "T1", 1.0), ("E1", "T1", 1.0), ("E1", None, None)],
)
async def test_redelivered_fill_counts_once_and_retains_its_final(
    repository: SQLAlchemyRepository, exec_id: str | None, trade_id: str | None, size: float | None
) -> None:
    """A redelivery can add terminal evidence without adding a second execution.

    Given: two observations of one execution and one booking,
    When: only the second report carries the terminal status,
    Then: proof keeps that final and counts the execution once.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    for status in ("partial", "filled"):
        await add_event(
            repository,
            "fill_observed",
            status=status,
            exec_id=exec_id,
            trade_id=trade_id,
            fill_size=size,
            cum_fill_size=1.0,
        )
    execution = exec_id or trade_id
    assert execution is not None
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", execution, 1.0)]
    )

    proof = await store.prove_and_release(key(), NOW)

    assert (proof.outcome, proof.venue_cum) == ("released", 1.0)


async def test_fill_aliases_and_cumulative_only_reports_preserve_the_delta(
    repository: SQLAlchemyRepository,
) -> None:
    """An additional venue identifier can link later reports to the same execution.

    Given: a cumulative-only report, its delta with both ids and a trade-only retry,
    When: a second distinct execution also fills,
    Then: the two actual deltas are counted once each.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "fill_observed", exec_id="E1", cum_fill_size=0.5)
    await add_event(repository, "fill_observed", exec_id="E1", trade_id="T1", fill_size=0.5)
    await add_event(repository, "fill_observed", trade_id="T1", fill_size=0.5)
    await add_event(repository, "fill_observed", exec_id="E2", fill_size=0.5)
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=1.0)
    await repository.upsert_checkpoint(
        checkpoint_row(),
        booked_fills=[booked_row("cid-1", execution, 0.5) for execution in ("E1", "E2")],
    )

    proof = await store.prove_and_release(key(), NOW)

    assert (proof.outcome, proof.venue_cum) == ("released", 1.0)


@pytest.mark.parametrize(
    ("keys", "first_size", "wrong_shard", "expected"),
    [
        (("T1", "E2"), 0.25, False, "released"),
        (("E1", "T1"), 0.25, False, "booked_mismatch"),
        (("E1", "unrelated"), 0.25, False, "booked_mismatch"),
        (("E1", "E2"), 0.75, False, "booked_mismatch"),
        (("E1", "E2"), 0.25, True, "booked_mismatch"),
    ],
)
async def test_proof_requires_one_matching_receipt_per_identified_execution(
    repository: SQLAlchemyRepository,
    keys: tuple[str, str],
    first_size: float,
    wrong_shard: bool,
    expected: str,
) -> None:
    """The right total cannot substitute for the right execution receipts.

    Given: two distinct executions, one with both a native and a trade identifier,
    When: two bookings total the terminal amount,
    Then: each execution needs one receipt of its own size on its own shard.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(repository, "fill_observed", exec_id="E1", trade_id="T1", fill_size=0.25)
    await add_event(repository, "fill_observed", exec_id="E2", fill_size=0.75)
    await add_event(repository, "order_terminal", status="filled", cum_fill_size=1.0)
    first = booked_row("cid-1", keys[0], first_size)
    second = booked_row("cid-1", keys[1], 1.0 - first_size)
    if wrong_shard:
        second["shard_key"] = "other"
    await repository.upsert_checkpoint(checkpoint_row(), booked_fills=[first, second])

    proof = await store.prove_and_release(key(), NOW)

    assert (proof.outcome, proof.venue_cum, proof.booked) == (expected, 1.0, 1.0)


@pytest.mark.parametrize(
    ("fills", "receipts", "expected"),
    [
        ((("E1", 0.25, None), (None, 0.75, None)), (("E1", 0.25), ("X", 0.75)), False),
        ((("E1", None, 1.0),), (("E1", 0.25), ("X", 0.75)), False),
        ((), (("X", 1.0),), False),
        ((("E1", None, 0.25), ("E2", 0.25, None)), (("E1", 0.75), ("E2", 0.25)), False),
        ((("E1", 1.0, None), ("status", None, 1.0)), (("E1", 1.0),), True),
        ((("E1", None, 1.0),), (("E1", 1.0),), True),
        ((("E1", None, 0.75), ("E2", 0.5, None)), (("E1", 0.5), ("E2", 0.5)), False),
        ((("E1", None, 0.6), ("E2", None, 1.0)), (("E1", 0.2), ("E2", 0.8)), False),
        ((("E1", None, 0.5), ("E2", 0.5, None)), (("E1", 0.5), ("E2", 0.5)), False),
        ((("E1", None, 0.75),), (("E1", 1.0),), False),
        ((("E1", None, 1.0),), (("E1", 0.0),), False),
        ((("E1", 0.5, 0.75), ("E2", 0.5, None)), (("E1", 0.5), ("E2", 0.5)), False),
        ((("E1", 0.5, 1.0), ("E2", 0.5, 1.0)), (("E1", 0.5), ("E2", 0.5)), False),
        (
            (("E1", 1.0 - 1e-10, 1.0), ("E2", 1e-10, 1.0)),
            (("E1", 1.0 - 1e-10), ("E2", 1e-10)),
            False,
        ),
        ((("E1", 0.5, 1.0), ("E2", 0.5, 0.5)), (("E1", 0.5), ("E2", 0.5)), True),
        ((("E1", 0.5, 1.0), ("E2", 0.5, None)), (("E1", 0.5), ("E2", 0.5)), True),
        ((("E1", 1.0, None), ("status", None, 0.75)), (("E1", 1.0),), False),
        ((("status", None, 1.0), ("E1", 1.0, 1.0)), (("E1", 1.0),), True),
        (
            (("E1", 0.25, None), ("E2", 0.5, 0.75), ("E3", 0.25, None)),
            (("E1", 0.25), ("E2", 0.5), ("E3", 0.25)),
            False,
        ),
        (
            (("E1", 0.5, 0.5 - 4e-10), ("E2", 0.5, 1.0)),
            (("E1", 0.5 + 4e-10), ("E2", 0.5 - 4e-10)),
            False,
        ),
        (
            (("E1", 0.25, None), ("E2", 0.25, 0.5 - 4e-10), ("E3", 0.5, 1.0)),
            (("E1", 0.25 + 2e-10), ("E2", 0.25 + 2e-10), ("E3", 0.5 - 4e-10)),
            False,
        ),
        ((("E1", 0.25, None), ("E2", 0.75, None)), (("E1", 0.25), ("E2", 0.75), ("X", 0.0)), False),
        ((("E1", 1.0, None), (None, None, 1.0)), (("E1", 1.0),), False),
        ((("E1", None, 1.0),), (("X", 1.0),), False),
        ((("E1", 0.25, None), ("E2", 0.75, None)), (("E1", 0.25), ("E2", 0.75)), True),
        ((("E1", 1.0, None), ("status", None, 1.0)), (("E1", 1.0), ("status", 0.0)), False),
    ],
)
async def test_proof_accounts_for_every_receipt_and_distinguishes_status_reports(
    repository: SQLAlchemyRepository,
    fills: tuple[tuple[str | None, float | None, float | None], ...],
    receipts: tuple[tuple[str, float], ...],
    expected: bool,
) -> None:
    """Every receipt must refer to an execution with compatible evidence.

    Given: a terminal order with a cumulative of one and receipts totaling one,
    When: release proof compares native identities and individual quantities,
    Then: an unambiguous single receipt or complete deltas must explain every
        cumulative. A corroborating status adds no extra booking requirement.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    for identity, size, cumulative in fills:
        await add_event(
            repository,
            "fill_observed",
            exec_id=identity,
            fill_size=size,
            cum_fill_size=cumulative,
        )
    await add_event(repository, "order_terminal", status="filled", cum_fill_size=1.0)
    await repository.upsert_checkpoint(
        checkpoint_row(),
        booked_fills=[booked_row("cid-1", identity, size) for identity, size in receipts],
    )

    proof = await store.prove_and_release(key(), NOW)

    assert proof.released is expected
    assert proof.outcome == ("released" if expected else "booked_mismatch")
    assert bool(await store.list_open()) is not expected


@pytest.mark.parametrize("conflict", ["fee", "fee_asset", "venue_timestamp"])
async def test_proof_refuses_incompatible_execution_cost_or_time(
    repository: SQLAlchemyRepository, conflict: str
) -> None:
    """A replay of a fill cannot change its fee or execution time.

    Given: a single booked execution,
    When: a redelivery changes one known economic field,
    Then: no release follows from the matching terminal amount.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    for repeated in (False, True):
        await add_event(
            repository,
            "fill_observed",
            exec_id="E1",
            fill_size=1.0,
            fee=0.2 if repeated and conflict == "fee" else 0.1,
            fee_asset="BTC" if repeated and conflict == "fee_asset" else "USD",
            venue_timestamp=(
                NOW + timedelta(seconds=1) if repeated and conflict == "venue_timestamp" else NOW
            ),
        )
    await add_event(repository, "order_terminal", status="filled", cum_fill_size=1.0)
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", "E1", 1.0)]
    )

    assert (await store.prove_and_release(key(), NOW)).outcome == "ambiguous_evidence"


@pytest.mark.parametrize("identifier", [None, ""])
async def test_identical_unidentified_deltas_stay_distinct(
    repository: SQLAlchemyRepository, identifier: str | None
) -> None:
    """Matching economics cannot prove two anonymous fills are one.

    Given: two equal deltas without stable execution or trade ids,
    When: the final and booking cover just one of them,
    Then: the total of both deltas prevents release.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    for _ in range(2):
        await add_event(
            repository,
            "fill_observed",
            exec_id=identifier,
            trade_id=identifier,
            fill_size=1.0,
            fill_price=20.0,
        )
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=1.0)
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", "E1", 1.0)]
    )

    proof = await store.prove_and_release(key(), NOW)

    assert (proof.outcome, proof.venue_cum) == ("ambiguous_evidence", 2.0)


@pytest.mark.parametrize(
    "fills",
    [
        ({"exec_id": "E1", "fill_size": 0.25}, {"exec_id": "E1", "fill_size": 0.75}),
        ({"exec_id": "123", "fill_size": 1.0}, {"trade_id": "123", "fill_size": 1.0}),
        ({"trade_id": "T1", "fill_size": 0.75}, {"trade_id": "T1", "fill_size": 0.25}),
        ({"exec_id": "E1", "cum_fill_size": 0.5}, {"exec_id": "E1", "cum_fill_size": 1.0}),
        (
            {"exec_id": "E1", "trade_id": "T1", "fill_size": 0.5},
            {"exec_id": "E1", "trade_id": "T2", "fill_size": 0.5},
        ),
        (
            {"exec_id": "E1", "fill_size": 0.25},
            {"trade_id": "T1", "fill_size": 0.25},
            {"exec_id": "E1", "trade_id": "T1", "fill_size": 0.25},
        ),
        (
            {"exec_id": "E1", "fill_size": 0.5, "fill_price": 10.0},
            {"exec_id": "E1", "fill_size": 0.5, "fill_price": 20.0},
        ),
        ({"exec_id": "E1", "fill_size": 1.0, "cum_fill_size": 0.5},),
        ({"exec_id": " E1", "fill_size": 1.0},),
        ({"exec_id": "E1", "fill_size": 0.0},),
        ({"exec_id": "E1"},),
    ],
)
async def test_matching_final_cannot_hide_ambiguous_fill_history(
    repository: SQLAlchemyRepository, fills: tuple[dict[str, str | float | None], ...]
) -> None:
    """Conflicting or malformed observations prevent release even when totals match.

    Given: a history without a reliable quantity for each execution,
    When: the booked quantity matches the final venue cumulative,
    Then: the order remains guarded.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    for fields in fills:
        await add_event(repository, "fill_observed", status="partial", **fields)
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=1.0)
    await repository.upsert_checkpoint(
        checkpoint_row(), booked_fills=[booked_row("cid-1", "E1", 1.0)]
    )

    assert (await store.prove_and_release(key(), NOW)).outcome == "ambiguous_evidence"
    assert [guard.key for guard in await store.list_open()] == [key()]


async def test_cancelled_alone_does_not_release_unbooked_fills(
    repository: SQLAlchemyRepository,
) -> None:
    """A cancel report does not release a guard whose fills are not all booked.

    Given: a guard whose order partially filled 0.4 and was then cancelled
        with a venue cumulative of 0.4, with nothing booked yet,
    When: proof runs,
    Then: the guard holds (booked mismatch) until the fill is booked.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(
        repository,
        "fill_observed",
        status="partial",
        exec_id="e1",
        fill_size=0.4,
        cum_fill_size=0.4,
    )
    await add_event(repository, "order_terminal", status="canceled", cum_fill_size=0.4)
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


async def test_recovery_and_contradiction_take_the_wallet_fence_before_the_order_lock(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every path that adds a guard serializes with the final wallet claim.

    Given: a recovered order that is released and subsequently contradicted,
    When: recovery opens generation zero and an acceptance opens generation one,
    Then: each writer takes the wallet fence followed by the order lock.
    """
    locks = MagicMock()
    locks.attach_mock(AsyncMock(wraps=order_locks.lock_wallet_fence), "wallet")
    locks.attach_mock(AsyncMock(wraps=order_locks.lock_orders), "orders")
    monkeypatch.setattr(order_locks, "lock_wallet_fence", locks.wallet)
    monkeypatch.setattr(order_locks, "lock_orders", locks.orders)
    store = OrderResolutionStore(repository)
    assert await store.open_guard(guard_row())
    await add_event(repository, "order_rejected")
    async with repository.session() as session:
        await release_by_owner(session, await list_open_guards(session), ("op", "reviewed"), NOW)
        await session.commit()
    assert await store.contradict_if_rejected(key(), NOW) == key(generation=1)
    assert [call[0] for call in locks.mock_calls] == ["wallet", "orders", "wallet", "orders"]
    assert all(call.args[2] == WALLET for call in locks.mock_calls)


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


async def test_owner_reset_records_only_same_scope_unidentified_observations(
    repository: SQLAlchemyRepository,
) -> None:
    """Capture immutable review evidence for the selected order only.

    Given: the same live client ID in distinct wallets, venues, modes and markets.
    When: the owner releases the hold on one wallet and instrument.
    Then: only its unidentified live observations are named, including a UUID alias.
    """
    store = OrderResolutionStore(repository)
    await store.park_for_review(guard_row(), "unidentified", NOW, (FILL_WITHOUT_EXEC_ID, "engine"))
    async with repository.session() as session:
        events: list[VenueEvent] = []
        for overrides in (
            {},
            {"wallet_public_id": WALLET.upper().replace("-", "")},
            {"wallet_public_id": SESSION},
            {"wallet_public_id": ""},
            {"exchange": "walutomat"},
            {"mode": "paper"},
            {"instrument": "ETH-USD"},
            {"client_order_id": "cid-2"},
            {"side": "sell"},
            {"event_type": "order_terminal"},
            {"trade_id": "trade"},
            {"exec_id": "execution"},
            {"exec_id": "bad-fee", "fee": float("nan")},
        ):
            fields = {
                "wallet_public_id": WALLET,
                "exchange": "kraken",
                "mode": "live",
                "instrument": "BTC-USD",
                "client_order_id": "cid-1",
                "event_type": "fill_observed",
                "side": "buy",
                **overrides,
            }
            event = VenueEvent(
                session_id=SESSION,
                sequence_id=len(events) + 1,
                timestamp=NOW,
                shard_key=SHARD,
                received_at=NOW,
                fill_size=1.0,
                fill_price=100.0,
                **fields,
            )
            session.add(event)
            events.append(event)
        await session.flush()
        expected = {events[0].public_id, events[1].public_id, events[-1].public_id}
        await release_by_owner(session, await list_open_guards(session), ("owner", "verified"), NOW)
        await session.commit()
    async with repository.session() as session:
        assert await reviewed_unidentified_fills(session) == {(key(), "BTC-USD"): expected}
        assert await reviewed_unidentified_fills(session, key("cid-2")) == {}


@pytest.mark.parametrize(
    "detail",
    [
        None,
        {},
        {"reviewed_fill_ids": "invalid"},
        {"reviewed_fill_ids": [WALLET, 1]},
        {"reviewed_fill_ids": [WALLET, "broken"]},
    ],
)
async def test_invalid_reset_detail_cannot_exclude_an_observation(
    repository: SQLAlchemyRepository, detail: JsonObject | None
) -> None:
    """Require a complete receipt for any exclusion after an owner reset.

    Given: a historical release with absent or malformed review details.
    When: the recovery query loads the owner's reviewed observations.
    Then: the fact cannot suppress any event, even a valid subset of a malformed list.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    async with repository.session() as session:
        session.add(
            OrderResolutionFact(
                wallet_public_id=WALLET,
                exchange="kraken",
                client_order_id="cid-1",
                generation=0,
                fact="released",
                kind="owner_reset",
                actor="owner",
                reason="reviewed",
                recorded_at=NOW,
                detail=detail,
            )
        )
        await session.commit()
    async with repository.session() as session:
        assert await reviewed_unidentified_fills(session) == {}


async def test_never_dispatched_command_releases(repository: SQLAlchemyRepository) -> None:
    """A command expired before dispatch, with no venue evidence, is terminal.

    Given: guards for an expired never-dispatched command, a dispatched one,
        and an order without any command,
    When: proof runs,
    Then: only the never-dispatched command releases.
    """
    store = OrderResolutionStore(repository)
    async with repository.session() as session:
        session.add_all([TradeCommand(**command_row(cid, "expired")) for cid in ("cid-1", "cid-2")])
        await session.flush()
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

    Given: a live command inserted through central admission, its guard
        released by the owner, and a second insert of the same order,
    When: both inserts run,
    Then: the first commits both rows and the second, whose guard collides,
        commits neither.
    """
    await repository.insert_trade_command(command_row("cid-1", "created"))
    async with repository.session() as session:
        await release_by_owner(session, await list_open_guards(session), ("op", "test"), NOW)
        await session.commit()
    with pytest.raises(IntegrityError):
        await repository.insert_trade_command(command_row("cid-1", "created"))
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
    terminal = frozenset({"order_terminal"})
    assert assess_evidence(VenueEvidence(terminal, 0.0, False, False, (0.0,))) is None
    assert (
        assess_evidence(VenueEvidence(terminal, 0.0, False, False)) == "terminal_without_cumulative"
    )
    assert assess_evidence(VenueEvidence(frozenset(), 0.0, False, False)) == "not_terminal"
    assert quantities_match(0.30000000000000004, 0.3)
    assert not quantities_match(0.3, 0.4)


@pytest.mark.parametrize("quantity", [float("inf"), float("-inf"), float("nan"), -1e-12, -1.0])
def test_invalid_quantities_never_match(quantity: float) -> None:
    """Invalid quantities cannot establish a match on either side.

    Given: a negative or nonfinite fill quantity,
    When: it is compared with zero or itself,
    Then: proof rejects it even when the ordinary tolerance could include it.
    """
    assert not quantities_match(0.0, quantity)
    assert not quantities_match(quantity, 0.0)
    assert not quantities_match(quantity, quantity)


def test_zero_does_not_match_a_small_positive_fill() -> None:
    """An explicit zero cumulative excludes even the smallest positive fills.

    Given: zero and a positive quantity below the old absolute tolerance,
    When: the booked and venue quantities are compared in either direction,
    Then: the positive fill stays distinguishable from no fill.
    """
    assert not quantities_match(0.0, 1e-12)
    assert not quantities_match(1e-12, 0.0)


async def test_guard_transaction_dialects() -> None:
    """PostgreSQL takes an advisory lock, other dialects fail closed.

    Given: sessions on PostgreSQL and an unsupported dialect,
    When: the guard transaction opens,
    Then: PostgreSQL issues the isolation and lock statements, others raise.
    """
    session = MagicMock(execute=AsyncMock())
    await begin_guard_transaction(session, "postgresql", key())
    assert session.execute.await_count == 2
    await begin_guard_transaction(session, "postgresql", key(), fence=True)
    assert session.execute.await_count == 5
    with pytest.raises(NotImplementedError):
        await begin_guard_transaction(session, "mysql", key())


async def _started(repository: SQLAlchemyRepository, cid: str) -> None:
    """Record the Kraken wallet admission's dispatch marker for one order."""
    async with repository.session() as session:
        session.add(
            LiveWalletReservation(wallet_id=WALLET, client_id=cid, intent={}, upper_eur="1")
        )
        await session.flush()
        session.add(
            LiveWalletReservationFact(
                wallet_id=WALLET, client_id=cid, fact="started", recorded_at=NOW
            )
        )
        await session.commit()


async def test_refusal_before_send_releases_only_without_dispatch_marker(
    repository: SQLAlchemyRepository,
) -> None:
    """A durable refusal before send proves nothing reached the venue, unless a marker says so.

    Given: three dispatched commands refused by the executor before send; one
        also has the wallet's ``started`` marker and one a venue event with a
        venue order id,
    When: proof runs,
    Then: only the order without marker and venue id is released.
    """
    store = OrderResolutionStore(repository)
    for cid in ("cid-1", "cid-2", "cid-3"):
        await store.open_guard(guard_row(cid))
        assert await store.refuse_before_send(key(cid), "material unproven", NOW) == key(cid)
    await _started(repository, "cid-2")
    await add_event(repository, "order_submit_unknown", cid="cid-3", exchange_order_id="X3")
    assert (await store.prove_and_release(key("cid-1"), NOW)).outcome == "released"
    assert (await store.prove_and_release(key("cid-2"), NOW)).outcome == "not_terminal"
    assert (await store.prove_and_release(key("cid-3"), NOW)).outcome == "not_terminal"
    assert await store.refuse_before_send(key("cid-2"), "again", NOW) == key("cid-2")
    assert await store.refuse_before_send(key("cid-1"), "released", NOW) is None
    assert await store.refuse_before_send(key("cid-9"), "unknown", NOW) is None
    refusals = [fact for fact in await facts(repository) if fact[2] == "refused"]
    assert len(refusals) == 3


async def test_late_fill_with_a_conflicting_final_keeps_reopened_guard(
    repository: SQLAlchemyRepository,
) -> None:
    """A larger final cannot supersede the evidence that released the first generation.

    Given: a guard released after a 1.0 fill was booked,
    When: a 0.2 fill arrives later and is booked,
    Then: generation 1 stays open even when bookings match the larger final.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    await add_event(
        repository, "fill_observed", status="filled", exec_id="e1", fill_size=1.0, cum_fill_size=1.0
    )
    await repository.upsert_checkpoint(
        checkpoint_row(1), booked_fills=[booked_row("cid-1", "e1", 1.0)]
    )
    assert (await store.prove_and_release(key(), NOW)).released
    assert await store.reopen_after_late_fill(key(), NOW) == key(generation=1)
    assert await store.reopen_after_late_fill(key(), NOW) is None
    assert await store.reopen_after_late_fill(key("cid-9"), NOW) is None
    await repository.upsert_checkpoint(
        checkpoint_row(2), booked_fills=[booked_row("cid-1", "e2", 0.2)]
    )
    late = await store.prove_and_release(key(generation=1), NOW)
    assert (late.outcome, late.booked) == ("booked_mismatch", 1.2)
    await add_event(
        repository, "fill_observed", status="filled", exec_id="e2", fill_size=0.2, cum_fill_size=1.2
    )
    assert (await store.prove_and_release(key(generation=1), NOW)).outcome == "ambiguous_evidence"
    assert [guard.key for guard in await store.list_open()] == [key(generation=1)]
    assert await facts(repository) == [("cid-1", 0, "released", "proof")]


async def test_late_fill_after_owner_reset_releases_with_consistent_final(
    repository: SQLAlchemyRepository,
) -> None:
    """A reopened generation can release on a consistent final.

    Given: a guard released by its owner before any final report,
    When: a late fill reopens the guard and is then booked,
    Then: proof releases the new generation once all quantities agree.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row())
    async with repository.session() as session:
        await release_by_owner(session, await list_open_guards(session), ("op", "reviewed"), NOW)
        await session.commit()
    await add_event(
        repository, "fill_observed", status="filled", exec_id="e1", fill_size=1.0, cum_fill_size=1.0
    )
    reopened = await store.reopen_after_late_fill(key(), NOW)
    assert reopened is not None and reopened == key(generation=1)
    assert (await store.prove_and_release(reopened, NOW)).outcome == "booked_mismatch"
    await repository.upsert_checkpoint(
        checkpoint_row(1), booked_fills=[booked_row("cid-1", "e1", 1.0)]
    )
    assert (await store.prove_and_release(reopened, NOW)).released


async def test_recovery_review_parks_and_holds(repository: SQLAlchemyRepository) -> None:
    """An order parked for recovery review is guarded and held, whatever its prior state.

    Given: an order without a guard, an open one and a released one,
    When: the executor parks each for review,
    Then: each has a held open guard of kind recovery_review.
    """
    store = OrderResolutionStore(repository)
    await store.open_guard(guard_row("cid-open"))
    await store.open_guard(guard_row("cid-done"))
    await add_event(repository, "order_rejected", cid="cid-done")
    assert (await store.prove_and_release(key("cid-done"), NOW)).released
    assert await store.park_for_review(guard_row("cid-new"), "ValueError", NOW) == key("cid-new")
    assert await store.park_for_review(guard_row("cid-open"), "ValueError", NOW) == key("cid-open")
    assert await store.park_for_review(guard_row("cid-done"), "ValueError", NOW) == key(
        "cid-done", 1
    )
    held = {(g.key.client_order_id, g.key.generation, g.hold_kind) for g in await store.list_open()}
    assert held == {
        ("cid-new", 0, "recovery_review"),
        ("cid-open", 0, "recovery_review"),
        ("cid-done", 1, "recovery_review"),
    }


def test_guard_rows_from_orders_and_commands() -> None:
    """Guard rows come from live order rows and command rows, never paper or wallet-less ones.

    Given: live, paper and wallet-less order rows and a command row,
    When: guard rows are built,
    Then: only the live order and the command yield one.
    """
    order = cast(
        OrderRow,
        {
            "client_order_id": "cid-1",
            "mode": "live",
            "wallet_public_id": WALLET,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "side": "buy",
            "size": 1.0,
            "created_at": NOW,
        },
    )
    assert guard_row_for_order(order) == guard_row()
    assert guard_row_for_order(cast(OrderRow, {**order, "mode": "paper"})) is None
    assert guard_row_for_order(cast(OrderRow, {**order, "wallet_public_id": None})) is None
    assert guard_row_for_command(command_row("cid-1", "created")) == guard_row()
