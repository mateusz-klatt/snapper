"""Scope evidence for accepted orders and terminal fills."""

from uuid import uuid7

import pytest

from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import VenueEvent
from snapper.data.repository import OneshotScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import oneshot_live_venue_count
from snapper.data.repository import oneshot_scope_venue_max_id
from tests.application.oneshot_roundtrip.support import EXCHANGE
from tests.application.oneshot_roundtrip.support import INSTRUMENT
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import persist
from tests.application.oneshot_roundtrip.support import record_reservation_fact
from tests.application.oneshot_roundtrip.support import shard_key

SCOPE = OneshotScope(wallet_public_id=WALLET, exchange=EXCHANGE, instrument=INSTRUMENT)


def venue_event(
    event_type: str,
    venue_id: str | None,
    client_id: str | None,
    status: str | None = None,
    command_id: str | None = None,
) -> VenueEvent:
    """Build an event with the private venue's two order identities.

    Args:
        event_type: Type of observation to record.
        venue_id: Venue order identity, if known.
        client_id: Client order identity, if known.
        status: Venue status, if known.
        command_id: Snapper command UUID, if associated.

    Returns:
        A new venue event for the test scope.
    """
    return VenueEvent(
        event_type=event_type,
        public_id=str(uuid7()),
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=NOW,
        received_at=NOW,
        shard_key=shard_key(),
        wallet_public_id=WALLET,
        command_public_id=command_id,
        exchange=EXCHANGE,
        instrument=INSTRUMENT,
        mode="live",
        exchange_order_id=venue_id,
        client_order_id=client_id,
        side="buy",
        status=status,
        exec_id=str(uuid7()) if event_type == "fill_observed" else None,
        fill_size=0.00006 if event_type == "fill_observed" else None,
    )


async def test_late_acceptance_is_covered_by_its_executed_fill(repo: SQLAlchemyRepository) -> None:
    """A healed acceptance does not reopen a proven fill.

    Given: The venue fill is durable and fully filled.
    When: A healed acceptance for the same order lands after it.
    Then: The watermark remains at the fill and the order stays resolved.
    """
    fill = venue_event("fill_observed", "venue-order", "client-order", "filled")
    await persist(repo, fill)
    healed = venue_event("order_accepted", "venue-order", "client-order")
    await persist(repo, healed)
    assert healed.id > fill.id
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) == fill.id
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 0


@pytest.mark.parametrize(
    ("fill_status", "accepted_venue_id", "accepted_client_id"),
    [
        ("partial", "venue-order", "client-order"),
        ("filled", "other-order", "client-order"),
        ("filled", "venue-order", None),
    ],
)
async def test_acceptance_without_exact_terminal_fill_stays_unresolved(
    repo: SQLAlchemyRepository,
    fill_status: str,
    accepted_venue_id: str,
    accepted_client_id: str | None,
) -> None:
    """Partial or uncorrelated executions cannot clear an acceptance.

    Given: A partial fill or a fill with a different order identity.
    When: A later acceptance arrives without matching terminal evidence.
    Then: The acceptance remains unresolved and raises the required watermark.
    """
    fill = venue_event("fill_observed", "venue-order", "client-order", fill_status)
    await persist(repo, fill)
    unknown = venue_event("order_accepted", accepted_venue_id, accepted_client_id)
    await persist(repo, unknown)
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) == unknown.id
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 1


async def _refused(
    repo: SQLAlchemyRepository, event_type: str, facts: tuple[str, ...]
) -> VenueEvent:
    """Store the refusal of a reserved order and what its reservation went through."""
    await persist(
        repo,
        LiveWalletReservation(wallet_id=WALLET, client_id="client-order", intent={}, upper_eur="1"),
    )
    for fact in facts:
        await record_reservation_fact(repo, "client-order", fact)
    refusal = venue_event(event_type, None, "client-order")
    await persist(repo, refusal)
    return refusal


@pytest.mark.parametrize(
    "event_type", ["order_rejected", "order_breaker_open", "order_interlock_blocked"]
)
async def test_refusal_of_an_order_that_never_left_is_resolved(
    repo: SQLAlchemyRepository, event_type: str
) -> None:
    """Ignore the refusal of an order that can't reach the venue any more.

    Given: A refused order whose reservation closed without a send claim.
    When: The scope is read for open orders and for its watermark.
    Then: The refusal asks for neither, because nothing can follow it.
    """
    await _refused(repo, event_type, ("closed",))
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) is None
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 0


@pytest.mark.parametrize(
    ("event_type", "facts"),
    [
        ("order_rejected", ()),
        ("order_rejected", ("started",)),
        ("order_rejected", ("started", "closed")),
        ("order_submit_unknown", ("closed",)),
    ],
    ids=["still-reserved", "claimed", "claimed-and-closed", "unknown-outcome"],
)
async def test_refusal_that_may_have_reached_the_venue_stays_unresolved(
    repo: SQLAlchemyRepository, event_type: str, facts: tuple[str, ...]
) -> None:
    """Count an order whose reservation doesn't prove that it never left.

    Given: An event without a status for an order that is still reserved, was claimed
        for sending, or has an unknown submit outcome.
    When: The scope is read for open orders and for its watermark.
    Then: The order counts as open and its event has to be covered.
    """
    event = await _refused(repo, event_type, facts)
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) == event.id
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 1


async def test_refusal_is_not_resolved_by_another_wallet(repo: SQLAlchemyRepository) -> None:
    """Judge a refusal only by the reservation of its own wallet.

    Given: A refused order that is still reserved, and another wallet that closed a
        reservation with the same client id.
    When: The scope is read for open orders and for its watermark.
    Then: The order counts as open and its event has to be covered.
    """
    other = {"wallet_id": str(uuid7()), "client_id": "client-order"}
    await persist(repo, LiveWalletReservation(**other, intent={}, upper_eur="1"))
    await persist(repo, LiveWalletReservationFact(**other, fact="closed", recorded_at=NOW))
    event = await _refused(repo, "order_rejected", ())
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) == event.id
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 1


@pytest.mark.parametrize("accepted_first", [True, False], ids=["before", "after"])
async def test_acceptance_beside_a_refusal_stays_unresolved(
    repo: SQLAlchemyRepository, accepted_first: bool
) -> None:
    """Count an order again when the venue accepted what Snapper refused.

    Given: A refused order whose reservation closed without a send claim.
    When: An acceptance of the same order lands before or after the refusal.
    Then: The acceptance keeps the scope busy, whatever the reservation says.
    """
    accepted = venue_event("order_accepted", "venue-order", "client-order")
    if accepted_first:
        await persist(repo, accepted)
    await _refused(repo, "order_rejected", ("closed",))
    if not accepted_first:
        await persist(repo, accepted)
    async with repo.session() as session:
        watermark = await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT)
        assert watermark == accepted.id
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 1
