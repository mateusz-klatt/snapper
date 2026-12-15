"""Settled durable evidence that ends the claim of an ended live order without a stated total."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid7

import pytest

from snapper.data.live_halt_store import SiblingScope
from snapper.data.live_halt_store import committed_same_side_quantity
from snapper.data.live_halt_store import ended_executions
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Symbol
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_event
from tests.helpers.live_halt import halt_order


@pytest.fixture
async def halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated schema with the seeded released latch."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'halt.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


async def _claim(repository: SQLAlchemyRepository, consumed: int) -> Decimal:
    """Return what the sale side of the halt market still claims."""
    scope = SiblingScope(HALT_WALLET, ("kraken", HALT_MARKET), "sell", None, consumed)
    async with repository.session() as session:
        return await committed_same_side_quantity(session, scope, datetime.now(UTC))


async def _wallet_facts(
    repository: SQLAlchemyRepository, client_id: str, filled: str, facts: tuple[str, ...]
) -> None:
    """Store a wallet reservation with Kraken's reported execution and its later facts."""
    now = datetime.now(UTC)
    async with repository.session() as session:
        session.add(
            LiveWalletReservation(
                wallet_id=HALT_WALLET, client_id=client_id, intent={}, upper_eur="1"
            )
        )
        await session.flush()
        for fact in facts:
            session.add(
                LiveWalletReservationFact(
                    wallet_id=HALT_WALLET,
                    client_id=client_id,
                    fact=fact,
                    recorded_at=now,
                    detail={"filled": filled} if fact == "terminal" else None,
                )
            )
        await session.commit()


@dataclass(frozen=True)
class _SettledCase:
    """Wallet facts, Kraken's reported execution and the fill of one cancelled sale."""

    facts: tuple[str, ...]
    filled: str
    identified: bool
    claim: str


@pytest.mark.parametrize(
    "case",
    [
        _SettledCase(("terminal", "settled"), "0.4", True, "0"),
        _SettledCase(("terminal", "closed"), "0.4", True, "0"),
        _SettledCase(("terminal",), "0.4", True, "0.6"),
        _SettledCase(("terminal", "settled"), "0.5", True, "0.6"),
        _SettledCase(("terminal", "settled"), "0.3", True, "0.6"),
        _SettledCase(("terminal", "settled"), "0.4", False, "1"),
        _SettledCase(("settled",), "0.4", True, "0.6"),
    ],
)
async def test_settled_wallet_reservation_proves_a_missing_total(
    halt_repo: SQLAlchemyRepository, case: _SettledCase
) -> None:
    """End the claim of a total-less cancel only when its settled reservation matches its fills.

    Given: A cancelled sale of one whose terminal event states no total, one
        fill of 0.4, and a wallet reservation with Kraken's reported
        execution and its facts.
    When: The sibling claim of the sale side is computed.
    Then: The claim ends only when the reservation settled or closed, Kraken
        reported exactly the identified 0.4, and no fill row exceeds it.
        Otherwise the sale keeps all of its quantity that no identified fill
        shows.
    """
    fill = halt_event(
        "cancelled",
        side="sell",
        size=0.4,
        exec_id=f"exec-{uuid7()}" if case.identified else None,
    )
    terminal = halt_event("cancelled", side="sell", event_type="order_terminal")
    await add_rows(halt_repo, halt_order("cancelled", status="cancelled"), fill, terminal)
    await _wallet_facts(halt_repo, "cancelled", case.filled, case.facts)
    assert await _claim(halt_repo, terminal.id) == Decimal(case.claim)


@pytest.mark.parametrize(
    ("events", "status", "claim"),
    [
        (("order_submit_unknown", "order_rejected"), "rejected", "0"),
        (("order_submit_unknown",), "rejected", "1"),
        (("order_rejected", "order_submit_unknown"), "rejected", "1"),
        (("order_submit_unknown", "order_rejected", "order_accepted"), "rejected", "1"),
        (("order_submit_unknown", "order_rejected"), "cancelled", "1"),
    ],
)
async def test_verified_absent_submit_claims_nothing(
    halt_repo: SQLAlchemyRepository, events: tuple[str, ...], status: str, claim: str
) -> None:
    """Release a refused submit once reconciliation proved Kraken never had it.

    Given: A sale whose submit outcome was unknown, with the events written
        around it and its command status.
    When: The sibling claim of the sale side is computed.
    Then: Only a rejection recorded after the unknown submit, with no other
        venue event, proves the order never traded and ends its claim.
    """
    rows = [halt_event("unknown", side="sell", event_type=event) for event in events]
    await add_rows(halt_repo, halt_order("unknown", status=status), *rows)
    assert await _claim(halt_repo, rows[-1].id) == Decimal(claim)


@pytest.mark.parametrize(("decimals", "step"), [((8,), Decimal("1E-8")), ((), None)])
async def test_ended_evidence_carries_the_catalog_lot_step(
    halt_repo: SQLAlchemyRepository, decimals: tuple[int, ...], step: Decimal | None
) -> None:
    """Attach the instrument's quantity step to the send boundary's evidence.

    Given: An ended order on a market whose catalog lists its quantity
        decimals, or has no specification for it.
    When: Its durable execution evidence is read.
    Then: The listed step is attached, or none when the catalog has none.
    """
    now = datetime.now(UTC)
    stamp = {"timestamp": now, "session_id": str(uuid7()), "sequence_id": 1}
    symbol_id = str(uuid7())
    async with halt_repo.session() as session:
        session.add(
            Symbol(
                public_id=symbol_id,
                native_symbol=HALT_MARKET,
                base="BTC",
                quote="USD",
                created_at=now,
                **stamp,
            )
        )
        for places in decimals:
            instrument_id = str(uuid7())
            session.add_all(
                (
                    Instrument(
                        public_id=instrument_id,
                        symbol_public_id=symbol_id,
                        exchange="kraken",
                        **stamp,
                    ),
                    InstrumentSpec(
                        instrument_public_id=instrument_id, qty_decimals=places, **stamp
                    ),
                )
            )
        await session.commit()
    fill: VenueEvent = halt_event("ended", side="sell", size=0.4)
    await add_rows(halt_repo, fill)
    async with halt_repo.session() as session:
        evidence = await ended_executions(session, HALT_WALLET, ["ended"])
    assert evidence["ended"].step == step
