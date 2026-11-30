"""Scope evidence for accepted orders and terminal fills."""

from uuid import uuid7

import pytest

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
