"""Exercise the Spot reservation reread proof with independent SQLite readers."""

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.data.margin_capture_binding import MarginCaptureIdentity
from snapper.data.margin_capture_binding import load_margin_capture_binding
from snapper.data.margin_capture_binding import spot_reservation_clear_after_fill
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.repository import SQLAlchemyRepository
from tests.data.test_margin_capture_binding import _observe
from tests.data.test_margin_capture_binding import capture_database
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import WALLET

_OTHER_WALLET = "01975a8b-3c7d-7000-8000-bbbbbbbbbbbb"


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide independent connections to a file-backed test database."""
    async with capture_database(tmp_path) as repo:
        yield repo


async def _reserve(repository: SQLAlchemyRepository, *clients: str, wallet: str = WALLET) -> None:
    """Commit the indicated reservations without any settlement facts."""
    async with repository.live_wallet_writer(wallet) as writer:
        writer.add_all(
            [
                LiveWalletReservation(wallet_id=wallet, client_id=client, intent={}, upper_eur="1")
                for client in clients
            ]
        )
        await writer.commit()


def _record_facts(writer: AsyncSession, client: str, *facts: str, wallet: str = WALLET) -> None:
    """Append already-validated wallet facts through the supplied transaction."""
    writer.add_all(
        [
            LiveWalletReservationFact(
                wallet_id=wallet, client_id=client, fact=fact, recorded_at=NOW
            )
            for fact in facts
        ]
    )


async def _record(
    repository: SQLAlchemyRepository, client: str, *facts: str, wallet: str = WALLET
) -> None:
    """Commit the transition facts visible to a later independent reader."""
    async with repository.live_wallet_writer(wallet) as writer:
        _record_facts(writer, client, *facts, wallet=wallet)
        await writer.commit()


async def _blockers(
    repository: SQLAlchemyRepository, identity: MarginCaptureIdentity
) -> frozenset[str]:
    """Return the exact blockers from a refused initial account capture."""
    seen: list[frozenset[str]] = []
    async with repository.session() as reader:
        assert (
            await load_margin_capture_binding(
                reader, identity, NOW, on_reservation_blocked=seen.append
            )
            is None
        )
    (blockers,) = seen
    return blockers


async def _can_reread(repository: SQLAlchemyRepository, blockers: frozenset[str]) -> bool:
    """Ask a separate reader whether the refused capture is eligible to wake."""
    async with repository.session() as reader:
        return await spot_reservation_clear_after_fill(reader, WALLET, blockers)


async def test_old_filled_closure_is_not_part_of_the_current_veto(
    repository: SQLAlchemyRepository,
) -> None:
    """Keep the old fill out of a later refused observation's proof.

    Given: Reservation A settled and closed before reservation B blocked the capture.
    When: B is read as the sole blocker and later closes without a fill.
    Then: Neither B's open state nor its unfilled closure requests an early reread.
    """
    identity = await _observe(repository)
    await _reserve(repository, "a")
    await _record(repository, "a", "settled", "closed")
    await _reserve(repository, "b")
    blockers = await _blockers(repository, identity)
    assert blockers == frozenset({"b"})
    assert not await _can_reread(repository, blockers)
    await _record(repository, "b", "closed")
    assert not await _can_reread(repository, blockers)
    assert not await _can_reread(repository, frozenset())


async def test_unfilled_final_closure_unlocks_the_earlier_filled_blocker(
    repository: SQLAlchemyRepository,
) -> None:
    """Wait for all reservations even when the last one had no execution.

    Given: Reservations A and B blocked the same capture.
    When: A closes after settlement, then the wallet writer commits B's unfilled close.
    Then: The reread is eligible only after both closures are committed.
    """
    identity = await _observe(repository)
    await _reserve(repository, "a", "b")
    blockers = await _blockers(repository, identity)
    assert blockers == frozenset({"a", "b"})
    await _record(repository, "a", "settled")
    assert not await _can_reread(repository, blockers)
    await _record(repository, "a", "closed")
    assert not await _can_reread(repository, blockers)

    async with repository.live_wallet_writer(WALLET) as writer:
        _record_facts(writer, "b", "closed")
        await writer.flush()
        assert not await _can_reread(repository, blockers)
        await writer.commit()
    assert await _can_reread(repository, blockers)


async def test_reread_proof_is_wallet_scoped_and_checks_new_reservations(
    repository: SQLAlchemyRepository,
) -> None:
    """Use actual current wallet state rather than a previously empty snapshot.

    Given: A filled closure with the same client ID exists in another wallet.
    When: The local blocker closes unfilled, then a later filled blocker closes.
    Then: Foreign facts never authorize a reread and any newer local reservation still vetoes it.
    """
    identity = await _observe(repository)
    await _reserve(repository, "a", wallet=_OTHER_WALLET)
    await _record(repository, "a", "settled", "closed", wallet=_OTHER_WALLET)
    await _reserve(repository, "a")
    first = await _blockers(repository, identity)
    await _record(repository, "a", "closed")
    assert not await _can_reread(repository, first)

    await _reserve(repository, "b")
    second = await _blockers(repository, identity)
    await _record(repository, "b", "settled", "closed")
    assert await _can_reread(repository, second)
    await _reserve(repository, "c")
    assert not await _can_reread(repository, second)


async def test_pinned_or_unblocked_capture_does_not_notify(
    repository: SQLAlchemyRepository,
) -> None:
    """Keep the new signal specific to the first refused read.

    Given: One eligible observation and a callback recording reservation IDs.
    When: The initial read succeeds, then the pinned reread hits an open reservation.
    Then: Neither read emits a blocking set.
    """
    identity = await _observe(repository)
    seen: list[frozenset[str]] = []
    async with repository.session() as reader:
        assert (
            await load_margin_capture_binding(
                reader, identity, NOW, on_reservation_blocked=seen.append
            )
            is not None
        )
    await _reserve(repository, "a")
    async with repository.live_wallet_writer(WALLET) as reader:
        assert (
            await load_margin_capture_binding(
                reader, identity, NOW, pin=True, on_reservation_blocked=seen.append
            )
            is None
        )
    assert not seen
