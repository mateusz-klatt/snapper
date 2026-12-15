"""Full-quantity sibling claims of the live halt proof and the contradiction scan."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid7

import pytest

from snapper.core.json_types import JsonObject
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import WalletTerminal
from snapper.core.live_wallet_risk import ended_evidence
from snapper.data.live_halt_store import ContradictedOrder
from snapper.data.live_halt_store import SiblingScope
from snapper.data.live_halt_store import committed_same_side_quantity
from snapper.data.live_halt_store import contradicted_orders
from snapper.data.live_halt_store import ended_executions
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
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


async def _claim(repository: SQLAlchemyRepository, market: str = "BTC-EUR") -> Decimal:
    """Return what the sale side of one Kraken market still claims."""
    scope = SiblingScope(HALT_WALLET, ("kraken", market), "sell", None)
    async with repository.session() as session:
        return await committed_same_side_quantity(session, scope)


def _order(client_id: str, instrument: str, status: str, quantity: float) -> TradeCommand:
    """Build a stored live order on any pair."""
    order = halt_order(client_id, status=status, quantity=quantity)
    order.instrument = instrument
    return order


@dataclass(frozen=True)
class _Facts:
    """Wallet facts of one reservation: name, detail and how long ago each was recorded."""

    entries: tuple[tuple[str, JsonObject | None], ...]
    age: timedelta = timedelta(minutes=5)


async def _reserve(
    repository: SQLAlchemyRepository, client_id: str, terms: WalletOrderTerms, facts: _Facts
) -> None:
    """Store a wallet reservation of a sent order with its later facts."""
    at = datetime.now(UTC) - facts.age
    entries = (
        (
            "started",
            {"account_id": "acct", "quantity": str(terms.quantity), "deadline": at.isoformat()},
        ),
        *facts.entries,
    )
    async with repository.session() as session:
        session.add(
            LiveWalletReservation(
                wallet_id=HALT_WALLET, client_id=client_id, intent=terms.document(), upper_eur="1"
            )
        )
        await session.flush()
        for fact, detail in entries:
            session.add(
                LiveWalletReservationFact(
                    wallet_id=HALT_WALLET,
                    client_id=client_id,
                    fact=fact,
                    recorded_at=at,
                    detail=detail,
                )
            )
        await session.commit()


async def _observe(repository: SQLAlchemyRepository, *held: str, age: timedelta) -> None:
    """Store complete account reads that held these BTC balances, the oldest first."""
    async with repository.session() as session:
        for index, balance in enumerate(held):
            evidence = WalletEvidence({"BTC": Decimal(balance)}, {})
            session.add(
                LiveWalletObservation(
                    wallet_id=HALT_WALLET,
                    observed_at=datetime.now(UTC) - age + timedelta(seconds=index),
                    account_id="acct",
                    evidence=evidence.document(),
                    spent=False,
                )
            )
            await session.flush()
        await session.commit()


def _sell(instrument: str, quantity: str) -> WalletOrderTerms:
    """Return the terms of a cash limit sell."""
    return WalletOrderTerms(instrument, "sell", "limit", Decimal(quantity), Decimal(100), None)


_REPORTED = ("terminal", {"filled": "0.6"})


async def test_siblings_claim_their_full_quantity_across_pairs(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Count every same-asset sale on any pair at its full quantity until it closes.

    Given: A working BTC-USD sale of 0.5, a BTC-USD sale of 0.6 that Kraken
        reported filled with fills of 0.6 and that settled after one
        snapshot, a working ETH-USD sale and a working BTC-EUR buy.
    When: The BTC-EUR sale side is scanned.
    Then: Both BTC sales claim their full quantity, 1.6, and the others
        claim nothing.
    """
    buy = _order("buy", "BTC-EUR", "accepted", 3)
    buy.side = "buy"
    await add_rows(
        halt_repo,
        _order("working", HALT_MARKET, "accepted", 0.5),
        _order("filled", HALT_MARKET, "filled", 0.6),
        halt_event("filled", side="sell", size=0.6),
        halt_event("filled", side="sell", event_type="order_terminal", total=0.6),
        _order("ether", "ETH-USD", "accepted", 2),
        buy,
    )
    for client_id, instrument in (("working", HALT_MARKET), ("ether", "ETH-USD")):
        await _reserve(halt_repo, client_id, _sell(instrument, "1"), _Facts(()))
    await _reserve(
        halt_repo, "filled", _sell(HALT_MARKET, "0.6"), _Facts((_REPORTED, ("settled", None)))
    )
    assert await _claim(halt_repo) == Decimal("1.6")


@pytest.mark.parametrize(
    ("basis", "held", "claim"),
    [
        ({"basis": "snapshot"}, (), "0"),
        ({"basis": "operator", "venue": "absent"}, (), "0.6"),
        ({"basis": "operator", "venue": "absent"}, ("1", "0.4"), "0.6"),
        ({"basis": "operator", "venue": "absent"}, ("0.4", "0.4"), "0"),
    ],
)
async def test_only_an_agreed_close_ends_the_claim(
    halt_repo: SQLAlchemyRepository, basis: JsonObject, held: tuple[str, ...], claim: str
) -> None:
    """End a claim at a settlement close, or at an operator close two later reads confirm.

    Given: A filled BTC-USD sale of 0.6 whose reservation closed after
        agreeing snapshots, or that an operator released, followed by no
        reads, by two that disagree, or by two that agree.
    When: The BTC-EUR sale side is scanned.
    Then: Only the settlement close and the confirmed operator close end
        the claim. Otherwise the full 0.6 stays claimed.
    """
    await add_rows(halt_repo, _order("released", HALT_MARKET, "filled", 0.6))
    await _reserve(
        halt_repo,
        "released",
        _sell(HALT_MARKET, "0.6"),
        _Facts((_REPORTED, ("settled", None), ("closed", basis)), timedelta(minutes=5)),
    )
    if held:
        await _observe(halt_repo, *held, age=timedelta(minutes=1))
    assert await _claim(halt_repo) == Decimal(claim)


async def test_reads_before_an_operator_close_do_not_confirm_it(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Ignore agreeing reads that an operator close followed.

    Given: Two agreeing reads, then an operator release of a 0.6 sale.
    When: The sale side is scanned.
    Then: The full 0.6 stays claimed.
    """
    await _observe(halt_repo, "0.4", "0.4", age=timedelta(minutes=10))
    await add_rows(halt_repo, _order("released", HALT_MARKET, "filled", 0.6))
    await _reserve(
        halt_repo,
        "released",
        _sell(HALT_MARKET, "0.6"),
        _Facts((_REPORTED, ("closed", {"basis": "operator"}))),
    )
    assert await _claim(halt_repo) == Decimal("0.6")


async def test_late_contradiction_retains_an_operator_released_claim(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Keep the full claim when late fill evidence contradicts an operator release.

    Given: An operator close, two agreeing snapshots and a contradictory durable fill.
    When: The sibling proof and contradiction scan read the order.
    Then: The full claim stays in place and the order is listed for paging.
    """
    await add_rows(
        halt_repo,
        _order("operator", HALT_MARKET, "filled", 0.6),
        halt_event("operator", side="sell", size=0.6),
    )
    await _reserve(
        halt_repo,
        "operator",
        _sell(HALT_MARKET, "0.6"),
        _Facts((("terminal", {"filled": "0.1"}), ("closed", {"basis": "operator"}))),
    )
    await _observe(halt_repo, "1", "1", age=timedelta(minutes=1))
    assert await _claim(halt_repo) == Decimal("0.6")
    async with halt_repo.session() as session:
        orders = await contradicted_orders(session)
    assert [order.client_order_id for order in orders] == ["operator"]


async def test_an_unreserved_order_claims_only_while_it_works(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Claim an order stored without a wallet reservation only while it works.

    Given: A working and a filled BTC-USD sale without reservations.
    When: The BTC-USD sale side is scanned, without and with the working one.
    Then: Only the working sale claims, and never against itself.
    """
    await add_rows(
        halt_repo,
        _order("working", HALT_MARKET, "accepted", 0.5),
        _order("filled", HALT_MARKET, "filled", 0.7),
    )
    assert await _claim(halt_repo, HALT_MARKET) == Decimal("0.5")
    scope = SiblingScope(HALT_WALLET, ("kraken", HALT_MARKET), "sell", "working")
    async with halt_repo.session() as session:
        assert await committed_same_side_quantity(session, scope) == 0


async def test_an_operator_release_never_claims_against_itself(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Skip the order's own unconfirmed release, and releases of the other side.

    Given: Unconfirmed operator releases of a BTC-USD sale and a BTC-USD buy.
    When: The sale itself is scanned.
    Then: Nothing is claimed.
    """
    await _reserve(
        halt_repo, "self", _sell(HALT_MARKET, "0.6"), _Facts((("closed", {"basis": "operator"}),))
    )
    buy = WalletOrderTerms(HALT_MARKET, "buy", "limit", Decimal(1), Decimal(100), None)
    await _reserve(halt_repo, "buy", buy, _Facts((("closed", {"basis": "operator"}),)))
    scope = SiblingScope(HALT_WALLET, ("kraken", "BTC-EUR"), "sell", "self")
    async with halt_repo.session() as session:
        assert await committed_same_side_quantity(session, scope) == 0


async def test_contradicted_reservations_are_listed(halt_repo: SQLAlchemyRepository) -> None:
    """List an open reservation whose fills contradict Kraken's report, and nothing else.

    Given: A sale Kraken reported at 0.1 whose fills show 0.6, a sale whose
        fills account for Kraken's 0.6, a sale reported without any event,
        and a closed contradicted sale.
    When: The contradiction scan runs.
    Then: Only the open contradicted sale is listed, with both quantities.
    """
    await add_rows(
        halt_repo,
        halt_event("contradicted", side="sell", size=0.6),
        halt_event("accounted", side="sell", size=0.6),
        halt_event("closed", side="sell", size=0.6),
    )
    await _reserve(
        halt_repo,
        "contradicted",
        _sell(HALT_MARKET, "0.6"),
        _Facts((("terminal", {"filled": "0.1"}),)),
    )
    await _reserve(halt_repo, "accounted", _sell(HALT_MARKET, "0.6"), _Facts((_REPORTED,)))
    await _reserve(
        halt_repo, "silent", _sell(HALT_MARKET, "0.6"), _Facts((("terminal", {"filled": "0"}),))
    )
    await _reserve(
        halt_repo,
        "closed",
        _sell(HALT_MARKET, "0.6"),
        _Facts((("terminal", {"filled": "0.1"}), ("closed", {"basis": "snapshot"}))),
    )
    async with halt_repo.session() as session:
        listed = await contradicted_orders(session)
    assert listed == [
        ContradictedOrder(HALT_WALLET, "contradicted", Decimal("0.1"), None, Decimal("0.6"))
    ]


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


async def test_durable_execution_does_not_round_away_a_split_fill_shortfall(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Compare the exact durable execution sum against the stated total.

    Given: Two identified fills whose binary float sum rounds up to the stated total.
    When: The store folds the fills and reconciliation compares the quantities.
    Then: The stored cumulative is read from the final fill, and the shortfall is missing.
    """
    first = halt_event("split", side="sell", size=70000000.00000001, exec_id="E1")
    last = halt_event(
        "split", side="sell", size=70000000.00000001, total=140000000.00000003, exec_id="E2"
    )
    last.status = "filled"
    await add_rows(halt_repo, first, last)
    async with halt_repo.session() as session:
        execution = (await ended_executions(session, HALT_WALLET, ["split"]))["split"]
    terminal = WalletTerminal(datetime.now(UTC), Decimal("140000000.00000003"))
    assert execution.executed == Decimal("140000000.00000002")
    assert execution.cumulative == terminal.filled
    assert ended_evidence(terminal, execution) == "missing"
