"""Scope evidence for accepted orders and terminal fills."""

from dataclasses import replace
from uuid import uuid7

import pytest

from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import OrderResolutionFact
from snapper.data.models import OrderResolutionGuard
from snapper.data.models import VenueEvent
from snapper.data.order_resolution_store import GuardKey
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
GUARD = GuardKey(WALLET, EXCHANGE, "client-order", 0)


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


def unfilled_end() -> VenueEvent:
    """Build the end of an order with a proven filled quantity of zero."""
    end = venue_event("order_terminal", "venue-order", "client-order", "canceled")
    end.cum_fill_size = 0.0
    return end


@pytest.mark.parametrize("accepted_first", [True, False], ids=["before", "after"])
async def test_order_that_ended_unfilled_is_resolved(
    repo: SQLAlchemyRepository, accepted_first: bool
) -> None:
    """Ignore an order that the venue ended with nothing filled.

    Given: An end with a filled quantity of zero, and the acceptance of the same
        order, stored before or after it.
    When: The scope is read for open orders and for its watermark.
    Then: The order asks for neither.
    """
    accepted = venue_event("order_accepted", "venue-order", "client-order")
    for event in (accepted, unfilled_end()) if accepted_first else (unfilled_end(), accepted):
        await persist(repo, event)
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) is None
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 0


@pytest.mark.parametrize(
    ("cumulative", "size"),
    [(0.00002, None), (None, 0.00002)],
    ids=["cumulative-quantity", "size-of-the-fill"],
)
async def test_end_that_contradicts_a_fill_stays_unresolved(
    repo: SQLAlchemyRepository, cumulative: float | None, size: float | None
) -> None:
    """Count an order whose end says that nothing was filled, although a fill exists.

    Given: A partial fill, and a later end of the same order with a quantity of zero.
    When: The scope is read for open orders and for its watermark.
    Then: The order counts as open and its end has to be covered.
    """
    fill = venue_event("fill_observed", "venue-order", "client-order", "partial")
    fill.cum_fill_size, fill.fill_size = cumulative, size
    await persist(repo, fill)
    end = unfilled_end()
    await persist(repo, end)
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) == end.id
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 1


async def refused(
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
    await refused(repo, event_type, ("closed",))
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
    event = await refused(repo, event_type, facts)
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) == event.id
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 1


async def guard_fact(
    repo: SQLAlchemyRepository, fact: str, kind: str, key: GuardKey = GUARD
) -> None:
    """Store one fact about one generation of an order's guard."""
    row = OrderResolutionFact(
        wallet_public_id=key.wallet_public_id,
        exchange=key.exchange,
        client_order_id=key.client_order_id,
        generation=key.generation,
        fact=fact,
        recorded_at=NOW,
        kind=kind,
        actor="engine",
        reason="test",
    )
    await persist(repo, row)


async def guard(repo: SQLAlchemyRepository, *facts: tuple[str, str], key: GuardKey = GUARD) -> None:
    """Store one generation of an order's guard with the kind of each of its facts."""
    row = OrderResolutionGuard(
        wallet_public_id=key.wallet_public_id,
        exchange=key.exchange,
        client_order_id=key.client_order_id,
        generation=key.generation,
        instrument=INSTRUMENT,
        side="buy",
        quantity=0.00006,
        opened_at=NOW,
    )
    await persist(repo, row)
    for fact, kind in facts:
        await guard_fact(repo, fact, kind, key)


@pytest.mark.parametrize(
    "facts",
    [
        [("released", "proof")],
        [("hold", "rejection_contradicted"), ("released", "owner_reset")],
    ],
    ids=["refused-by-the-venue", "held-and-reset-by-the-owner"],
)
async def test_refusal_is_resolved_once_nothing_is_kept_for_the_order(
    repo: SQLAlchemyRepository, facts: list[tuple[str, str]]
) -> None:
    """Ignore a sent order that the venue refused or never got, once that is settled.

    Given: A refusal of an order that was claimed for sending, whose reservation is
        closed and whose guard is released.
    When: The scope is read for open orders and for its watermark.
    Then: The refusal asks for neither, so the next round trip can buy.
    """
    await refused(repo, "order_rejected", ("started", "closed"))
    await guard(repo, *facts)
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) is None
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 0


@pytest.mark.parametrize(
    ("reservation", "facts"),
    [
        (("started",), [("released", "proof")]),
        (("started", "closed"), []),
        (("started", "closed"), [("hold", "rejection_contradicted")]),
    ],
    ids=["still-reserved", "guard-open", "guard-held"],
)
async def test_refusal_stays_unresolved_while_something_is_kept_for_the_order(
    repo: SQLAlchemyRepository, reservation: tuple[str, ...], facts: list[tuple[str, str]]
) -> None:
    """Count a sent order until both its reservation and its guard are settled.

    Given: A refusal of an order that was claimed for sending, and either its
        reservation or its guard is still open.
    When: The scope is read for open orders and for its watermark.
    Then: The order counts as open and its event has to be covered.
    """
    event = await refused(repo, "order_rejected", reservation)
    await guard(repo, *facts)
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) == event.id
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 1


async def lost_answer(repo: SQLAlchemyRepository, *facts: str) -> VenueEvent:
    """Store a reserved order whose submit ended without an answer from the venue."""
    return await refused(repo, "order_submit_unknown", ("started", *facts))


@pytest.mark.parametrize(
    ("rejected", "kind"),
    [(True, "proof"), (False, "owner_reset")],
    ids=["proven-absent", "reset-by-the-owner"],
)
async def test_lost_answer_is_resolved_once_nothing_is_kept_for_the_order(
    repo: SQLAlchemyRepository, rejected: bool, kind: str
) -> None:
    """Ignore an order that the venue never got and never answered, once that is settled.

    Given: An order without an answer from the venue. Either the venue was asked, didn't
        know it and the order was rejected, or its owner reset it. Its reservation is
        closed and its guard released.
    When: The scope is read for open orders and for its watermark.
    Then: Neither the lost answer nor the rejection asks for anything, so the next
        round trip can buy.
    """
    await lost_answer(repo, "closed")
    if rejected:
        await persist(repo, venue_event("order_rejected", None, "client-order"))
    await guard(repo, ("released", kind))
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) is None
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 0


@pytest.mark.parametrize(
    ("closed", "facts"),
    [((), [("released", "proof")]), (("closed",), [])],
    ids=["still-reserved", "guard-open"],
)
async def test_lost_answer_stays_unresolved_while_something_is_kept_for_the_order(
    repo: SQLAlchemyRepository, closed: tuple[str, ...], facts: list[tuple[str, str]]
) -> None:
    """Count an order without an answer until both its reservation and its guard are settled.

    Given: An order without an answer from the venue, and either its reservation or its
        guard is still open.
    When: The scope is read for open orders and for its watermark.
    Then: The order counts as open and its event has to be covered.
    """
    event = await lost_answer(repo, *closed)
    await guard(repo, *facts)
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) == event.id
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 1


@pytest.mark.parametrize(
    ("event_type", "status", "still_open"),
    [
        ("order_accepted", None, 1),
        ("fill_observed", "partial", 1),
        ("fill_observed", "filled", 0),
    ],
    ids=["accepted", "partly-filled", "filled"],
)
async def test_order_that_the_venue_took_after_all_counts_by_its_own_events(
    repo: SQLAlchemyRepository, event_type: str, status: str | None, still_open: int
) -> None:
    """Leave out only the lost answer, never what the venue reports about the order later.

    Given: A settled order without an answer, and a later event which proves that the
        venue took it.
    When: The scope is read for open orders and for its watermark.
    Then: That event has to be covered, and the order counts as open until it is filled.
    """
    await lost_answer(repo, "closed")
    await guard(repo, ("released", "proof"))
    event = venue_event(event_type, "venue-order", "client-order", status)
    await persist(repo, event)
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) == event.id
        open_orders = await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",))
    assert open_orders == still_open


async def test_refusal_counts_again_when_its_guard_opens_again(repo: SQLAlchemyRepository) -> None:
    """Judge a refusal by every generation of its guard.

    Given: A settled refusal whose guard was opened again after its release.
    When: The scope is read before and after the second release.
    Then: The order counts as open until that release.
    """
    event = await refused(repo, "order_rejected", ("started", "closed"))
    await guard(repo, ("released", "proof"))
    reopened = replace(GUARD, generation=1)
    await guard(repo, key=reopened)
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) == event.id
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 1
    await guard_fact(repo, "released", "owner_reset", reopened)
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) is None
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 0


async def test_fill_after_a_settled_refusal_still_has_to_be_covered(
    repo: SQLAlchemyRepository,
) -> None:
    """Leave out only the refusal, never a fill of the same order.

    Given: A settled refusal, and a partial fill of the same order that came later.
    When: The scope is read for open orders and for its watermark.
    Then: The order counts as open and the fill has to be covered.
    """
    await refused(repo, "order_rejected", ("started", "closed"))
    await guard(repo, ("released", "owner_reset"))
    fill = venue_event("fill_observed", "venue-order", "client-order", "partial")
    await persist(repo, fill)
    async with repo.session() as session:
        assert await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT) == fill.id
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 1


@pytest.mark.parametrize(
    "other",
    [
        replace(GUARD, wallet_public_id=str(uuid7())),
        replace(GUARD, exchange="kraken_futures"),
        replace(GUARD, client_order_id="another-order"),
    ],
    ids=["another-wallet", "another-exchange", "another-order"],
)
async def test_refusal_is_not_resolved_by_the_guard_of_something_else(
    repo: SQLAlchemyRepository, other: GuardKey
) -> None:
    """Judge a sent order only by its own guard.

    Given: A closed refusal without a guard, and a released guard that differs in the
        wallet, the exchange or the client id.
    When: The scope is read for open orders and for its watermark.
    Then: The order counts as open and its event has to be covered.
    """
    event = await refused(repo, "order_rejected", ("started", "closed"))
    await guard(repo, ("released", "proof"), key=other)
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
    event = await refused(repo, "order_rejected", ())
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
    await refused(repo, "order_rejected", ("closed",))
    if not accepted_first:
        await persist(repo, accepted)
    async with repo.session() as session:
        watermark = await oneshot_scope_venue_max_id(session, WALLET, EXCHANGE, INSTRUMENT)
        assert watermark == accepted.id
        assert await oneshot_live_venue_count(session, SCOPE, None, None, ("filled",)) == 1
