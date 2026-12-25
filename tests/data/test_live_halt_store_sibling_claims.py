"""Full-quantity sibling claims of the live halt proof and the contradiction scan."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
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
    started: bool = True


async def _reserve(
    repository: SQLAlchemyRepository, client_id: str, terms: WalletOrderTerms, facts: _Facts
) -> None:
    """Store a wallet reservation with its durable facts."""
    at = datetime.now(UTC) - facts.age
    entries = facts.entries
    if facts.started:
        started: JsonObject = {
            "account_id": "acct",
            "quantity": str(terms.quantity),
            "deadline": at.isoformat(),
        }
        entries = (("started", started), *entries)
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


async def _observe(
    repository: SQLAlchemyRepository,
    *held: str | None,
    age: timedelta,
    account: str = "acct",
    spent: bool = False,
) -> None:
    """Store consecutive observations, using None for a failed read."""
    async with repository.session() as session:
        for index, balance in enumerate(held):
            evidence = None if balance is None else WalletEvidence({"BTC": Decimal(balance)}, {})
            session.add(
                LiveWalletObservation(
                    wallet_id=HALT_WALLET,
                    observed_at=datetime.now(UTC) - age + timedelta(seconds=index),
                    account_id=None if evidence is None else account,
                    evidence=None if evidence is None else evidence.document(),
                    spent=spent,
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


@pytest.mark.parametrize("basis", ["snapshot", "operator"])
async def test_delayed_identified_fill_restores_full_claim(
    halt_repo: SQLAlchemyRepository, basis: str
) -> None:
    """Restore the claim and alert after durable evidence arrives after the close."""
    await _reserve(
        halt_repo,
        "late",
        _sell(HALT_MARKET, "0.6"),
        _Facts((("terminal", {"filled": "0"}), ("closed", {"basis": basis}))),
    )
    await _observe(halt_repo, "1", "1", age=timedelta(minutes=1))
    assert await _claim(halt_repo) == 0
    await add_rows(halt_repo, halt_event("late", side="sell", size=0.1))
    async with halt_repo.session() as session:
        orders = await contradicted_orders(session)
    assert [order.client_order_id for order in orders] == ["late"]
    assert await _claim(halt_repo) == Decimal("0.6")


@pytest.mark.parametrize("override", [False, True])
async def test_operator_release_checks_the_sent_account(
    halt_repo: SQLAlchemyRepository, override: bool
) -> None:
    """Keep account A's claim through account B reads unless the owner overrode it."""
    venue = "account_unreachable" if override else "absent"
    await _reserve(
        halt_repo,
        "switched",
        _sell(HALT_MARKET, "0.6"),
        _Facts((("closed", {"basis": "operator", "venue": venue}),)),
    )
    await _observe(halt_repo, "1", "1", age=timedelta(minutes=3), account="other")
    assert await _claim(halt_repo) == (0 if override else Decimal("0.6"))
    await _observe(halt_repo, "1", "1", age=timedelta(minutes=2))
    assert await _claim(halt_repo) == 0
    await _observe(halt_repo, "1", "1", age=timedelta(minutes=1), account="other")
    assert await _claim(halt_repo) == 0


async def test_operator_confirmation_survives_later_failed_or_moving_reads(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Keep agreement durable through normal observations, and independently detect contradictions."""
    await _reserve(
        halt_repo,
        "confirmed",
        _sell(HALT_MARKET, "0.6"),
        _Facts((("terminal", {"filled": "0"}), ("closed", {"basis": "operator"}))),
    )
    await _observe(halt_repo, "1", "1", age=timedelta(minutes=3))
    assert await _claim(halt_repo) == 0
    await _observe(halt_repo, None, "1.1", "1.2", age=timedelta(minutes=2))
    assert await _claim(halt_repo) == 0
    await add_rows(halt_repo, halt_event("confirmed", side="sell", size=0.1))
    assert await _claim(halt_repo) == Decimal("0.6")


async def test_spent_snapshot_cannot_confirm_an_operator_release(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Require a consecutive pair that has not already settled a different order."""
    await _reserve(
        halt_repo,
        "waiting",
        _sell(HALT_MARKET, "0.6"),
        _Facts((("closed", {"basis": "operator"}),)),
    )
    await _observe(halt_repo, "1", age=timedelta(minutes=3), spent=True)
    await _observe(halt_repo, "1", age=timedelta(minutes=2))
    assert await _claim(halt_repo) == Decimal("0.6")
    await _observe(halt_repo, "1", age=timedelta(minutes=1))
    assert await _claim(halt_repo) == 0


async def test_operator_close_keeps_an_unusable_terminal_total(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Treat an operator's 0.3 terminal statement for a 0.2 send as contradictory."""
    await _reserve(
        halt_repo,
        "oversized",
        _sell(HALT_MARKET, "0.2"),
        _Facts(
            (
                ("unusable_report", None),
                ("closed", {"basis": "operator", "venue": "terminal", "filled": "0.3"}),
            )
        ),
    )
    await _observe(halt_repo, "1", "1", age=timedelta(minutes=1))
    async with halt_repo.session() as session:
        orders = await contradicted_orders(session)
    assert [order.reported for order in orders] == [Decimal("0.3")]
    assert await _claim(halt_repo) == Decimal("0.2")


@pytest.mark.parametrize(
    ("close", "pending_page", "pending_claim"),
    [
        ({"venue": "terminal", "filled": None}, True, "0.2"),
        ({"venue": "absent"}, True, "0.2"),
        ({"venue": "terminal", "filled": "0"}, False, "0.2"),
        ({"venue": "account_unreachable"}, False, "0"),
    ],
)
async def test_operator_close_resolves_missing_quantity_after_confirmation(
    halt_repo: SQLAlchemyRepository, close: JsonObject, pending_page: bool, pending_claim: str
) -> None:
    """Keep an ordinary claim until two fresh account snapshots confirm the close.

    Given: A terminal report without a total, an operator close before the scan,
        and one later account observation.
    When: The scan checks the report before and after the second agreeing observation.
    Then: An incomplete report stays pageable until confirmation unless another report
        states the total. The account-unreachable override releases the claim immediately.
    """
    await _reserve(
        halt_repo,
        "unstated",
        _sell(HALT_MARKET, "0.2"),
        _Facts((("unusable_report", None), ("closed", {"basis": "operator", **close}))),
    )
    await _observe(halt_repo, "1", age=timedelta(minutes=2))
    async with halt_repo.session() as session:
        orders = await contradicted_orders(session)
    if pending_page:
        assert [order.client_order_id for order in orders] == ["unstated"]
        assert orders[0].reported.is_nan()
    else:
        assert orders == []
    assert await _claim(halt_repo) == Decimal(pending_claim)
    await _observe(halt_repo, "1", age=timedelta(minutes=1))
    async with halt_repo.session() as session:
        assert await contradicted_orders(session) == []
    assert await _claim(halt_repo) == 0


@pytest.mark.parametrize(
    ("fill", "finals", "started", "pages"),
    [
        (0.1, (), True, False),
        (0.1, (0.1,), True, False),
        (0.1, (0.1, 0.2), True, True),
        (0.1, (0.3,), True, True),
        (0.3, (), True, True),
        (-0.1, (), False, True),
        (0.1, (), False, False),
    ],
)
async def test_confirmed_release_preserves_independent_fill_contradictions(
    halt_repo: SQLAlchemyRepository,
    fill: float,
    finals: tuple[float, ...],
    started: bool,
    pages: bool,
) -> None:
    """Keep contradictions in the durable fills after clearing incomplete reports.

    Given: A release with an unstated terminal quantity and actual fill or final event rows.
    When: Two subsequent account observations confirm the operator close.
    Then: Consistent execution releases the claim. Conflicting finals, an amount beyond the
        send, or an invalid fill keeps the full claim and remains visible to the pager.
    """
    await _reserve(
        halt_repo,
        "unstated",
        _sell(HALT_MARKET, "0.2"),
        _Facts(
            (("unusable_report", None), ("closed", {"basis": "operator", "venue": "absent"})),
            started=started,
        ),
    )
    await add_rows(
        halt_repo,
        halt_event("unstated", side="sell", size=fill),
        *(
            halt_event("unstated", side="sell", event_type="order_terminal", total=amount)
            for amount in finals
        ),
    )
    await _observe(halt_repo, "1", "1", age=timedelta(minutes=1))
    async with halt_repo.session() as session:
        orders = await contradicted_orders(session)
    assert [order.client_order_id for order in orders] == (["unstated"] if pages else [])
    assert await _claim(halt_repo) == (Decimal("0.2") if pages else Decimal(0))


@pytest.mark.parametrize(
    ("decimals", "cumulative", "pages"),
    [
        ((8,), 0.30000000000000004, False),
        ((8,), 0.30000001, True),
        ((), 0.30000000000000004, True),
        ((8,), 1e100, True),
    ],
)
async def test_operator_confirmation_compares_the_final_total_on_the_lot_step(
    halt_repo: SQLAlchemyRepository, decimals: tuple[int, ...], cumulative: float, pages: bool
) -> None:
    """Release harmless final-total rounding once the two account snapshots agree.

    Given: A send of 0.3, a missing terminal report total and a durable final
        event that appears above the send size. The lot step may be known.
    When: Two later account observations confirm the operator close.
    Then: Noise at the known step clears. A full-lot excess, an excess
        without a step, or a total that cannot be quantized remains pageable.
    """
    await _seed_lot_steps(halt_repo, decimals)
    await _reserve(
        halt_repo,
        "unstated",
        _sell(HALT_MARKET, "0.3"),
        _Facts((("unusable_report", None), ("closed", {"basis": "operator", "venue": "absent"}))),
    )
    await add_rows(
        halt_repo,
        halt_event("unstated", side="sell", size=0.3),
        halt_event("unstated", side="sell", event_type="order_terminal", total=cumulative),
    )
    await _observe(halt_repo, "1", age=timedelta(minutes=2))
    async with halt_repo.session() as session:
        assert [order.client_order_id for order in await contradicted_orders(session)] == [
            "unstated"
        ]
    assert await _claim(halt_repo) == Decimal("0.3")
    await _observe(halt_repo, "1", age=timedelta(minutes=1))
    async with halt_repo.session() as session:
        orders = await contradicted_orders(session)
    assert [order.client_order_id for order in orders] == (["unstated"] if pages else [])
    assert await _claim(halt_repo) == (Decimal("0.3") if pages else Decimal(0))


@pytest.mark.parametrize("report", [{"filled": "bad total"}, {}])
async def test_malformed_terminal_total_keeps_the_claim_and_is_reported(
    halt_repo: SQLAlchemyRepository, report: JsonObject
) -> None:
    """Surface an unparseable durable terminal total without releasing capacity."""
    await _reserve(
        halt_repo,
        "malformed",
        _sell(HALT_MARKET, "0.2"),
        _Facts((("terminal", report),)),
    )
    async with halt_repo.session() as session:
        orders = await contradicted_orders(session)
    assert len(orders) == 1
    assert orders[0].client_order_id == "malformed"
    assert orders[0].reported.is_nan()
    assert await _claim(halt_repo) == Decimal("0.2")


async def test_ended_executions_without_client_ids_is_empty(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Return no execution evidence when the caller has no ended order IDs."""
    async with halt_repo.session() as session:
        assert await ended_executions(session, HALT_WALLET, []) == {}


@pytest.mark.parametrize("low_first", [False, True])
async def test_every_final_total_must_agree_with_the_venue_report(
    halt_repo: SQLAlchemyRepository, low_first: bool
) -> None:
    """An explicit zero final contradicts an otherwise accounted positive fill in either order."""
    partial = halt_event("conflict", side="sell", size=0.2, total=0.2)
    high = halt_event("conflict", side="sell", size=0.4, total=0.6)
    high.status = "filled"
    low = halt_event("conflict", side="sell", event_type="order_terminal", total=0)
    await add_rows(halt_repo, partial, *((low, high) if low_first else (high, low)))
    await _reserve(halt_repo, "conflict", _sell(HALT_MARKET, "0.8"), _Facts((_REPORTED,)))
    async with halt_repo.session() as session:
        execution = (await ended_executions(session, HALT_WALLET, ["conflict"]))["conflict"]
        terminal = WalletTerminal(datetime.now(UTC), Decimal("0.6"))
        assert ended_evidence(terminal, execution) == "disagrees"
        orders = await contradicted_orders(session)
    assert [order.stated for order in orders] == [Decimal(0)]
    assert await _claim(halt_repo) == Decimal("0.8")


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
    """List open and closed reservations whose fills contradict Kraken's report.

    Given: A sale Kraken reported at 0.1 whose fills show 0.6, a sale whose
        fills account for Kraken's 0.6, a sale reported without any event,
        and a closed contradicted sale.
    When: The contradiction scan runs.
    Then: Both contradicted sales are listed with their quantities.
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
        ContradictedOrder(HALT_WALLET, "contradicted", Decimal("0.1"), None, Decimal("0.6")),
        ContradictedOrder(HALT_WALLET, "closed", Decimal("0.1"), None, Decimal("0.6")),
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
    await _seed_lot_steps(halt_repo, decimals)
    fill: VenueEvent = halt_event("ended", side="sell", size=0.4, total=0.4)
    final = halt_event("ended", side="sell", size=0.2, total=0.6)
    final.status = "filled"
    terminal = halt_event(
        "ended", side="sell", event_type="order_terminal", total=0.6000000000000001
    )
    await add_rows(halt_repo, fill, final, terminal)
    async with halt_repo.session() as session:
        evidence = await ended_executions(session, HALT_WALLET, ["ended"])
    assert evidence["ended"].step == step
    report = WalletTerminal(datetime.now(UTC), Decimal("0.6"))
    assert ended_evidence(report, evidence["ended"]) == ("accounted" if step else "disagrees")


async def _seed_lot_steps(repository: SQLAlchemyRepository, decimals: tuple[int, ...]) -> None:
    """Write quantity specifications for the test market."""
    now = datetime.now(UTC)
    stamp = {"timestamp": now, "session_id": str(uuid7()), "sequence_id": 1}
    symbol_id = str(uuid7())
    async with repository.session() as session:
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


async def test_contradiction_scan_retains_unquantizable_and_negative_amounts(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Surface invalid execution evidence while keeping the scan and claims intact.

    Given: One report too large to represent at the market lot step, and an
        unrelated order with a negative durable fill amount.
    When: The store scans both orders for contradictions.
    Then: Both reservations retain their full claims and both issues can be
        paged with their original amounts and available venue evidence.
    """
    await _seed_lot_steps(halt_repo, (8,))
    await add_rows(
        halt_repo,
        halt_event("oversized", side="sell", size=0.1),
        halt_event("oversized", side="sell", event_type="order_terminal", total=0.1),
        halt_event("negative", side="sell", size=-0.1),
    )
    await _reserve(
        halt_repo,
        "oversized",
        _sell(HALT_MARKET, "0.2"),
        _Facts((("terminal", {"filled": "1E100"}),)),
    )
    await _reserve(
        halt_repo, "negative", _sell(HALT_MARKET, "0.2"), _Facts((("terminal", {"filled": "0.1"}),))
    )
    async with halt_repo.session() as session:
        orders = {order.client_order_id: order for order in await contradicted_orders(session)}
    assert orders == {
        "oversized": ContradictedOrder(
            HALT_WALLET, "oversized", Decimal("1E100"), Decimal("0.1"), Decimal("0.1")
        ),
        "negative": ContradictedOrder(
            HALT_WALLET, "negative", Decimal("0.1"), None, Decimal("-0.1")
        ),
    }
    assert await _claim(halt_repo) == Decimal("0.4")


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


async def test_probe_and_legacy_siblings_compete_only_for_their_product(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Include standalone probes and distinguish cash custody from pair-specific margin."""
    legacy_margin = _order("margin-legacy", "BTC-EUR", "accepted", 0.1)
    legacy_margin.leverage = 2
    await add_rows(halt_repo, legacy_margin, _order("cash-legacy", "BTC-EUR", "accepted", 0.2))
    await _reserve(halt_repo, "cash-probe", _sell("BTC-USD", "0.3"), _Facts((), started=False))
    await _reserve(
        halt_repo, "margin-probe", replace(_sell("BTC-EUR", "0.4"), leverage=2), _Facts(())
    )
    await _reserve(
        halt_repo, "other-margin-pair", replace(_sell("BTC-USD", "0.8"), leverage=2), _Facts(())
    )
    assert await _claim(halt_repo) == Decimal("0.5")
    scope = SiblingScope(HALT_WALLET, ("kraken", "BTC-EUR"), "sell", None, product="margin")
    async with halt_repo.session() as session:
        assert await committed_same_side_quantity(session, scope) == Decimal("0.5")


async def test_bounded_contradiction_scan_skips_aged_closed_history_but_keeps_active_and_late(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Skip settled reservations older than ``since`` while keeping active and late-event ones.

    Given: Five reservations across a 7-day cutoff:
        (1) aged closed settled order (30 d old, old agreeing fill),
        (2) aged closed contradicted order (30 d old, old contradicting fill),
        (3) aged unclosed contradicted order (30 d old, no closed fact),
        (4) aged terminal order closed recently (terminal 30 d old, closed 2 d old),
        (5) aged closed order that received a late contradicting fill 1 d ago,
        and (6) recent closed contradicted order (2 d old).
    When: ``_terminal_reports`` and ``contradicted_orders`` run with ``since = now - 7 d``
        (with and without ``wallet_id``) and ``committed_same_side_quantity`` checks claims.
    Then: The bounded scan excludes the aged settled orders (1) and (2) from SQL results,
        keeps (3), (4), (5), and (6), and admission claims without ``since`` still retain (2).
    """
    from snapper.data.live_halt_store import _terminal_reports

    now = datetime.now(UTC)
    cutoff = now - timedelta(days=7)
    old_at = now - timedelta(days=30)
    recent_at = now - timedelta(days=2)

    async def seed(
        client_id: str,
        facts: tuple[tuple[str, JsonObject | None, datetime], ...],
        *,
        fill_at: datetime | None,
        fill_size: float,
    ) -> None:
        terms = _sell(HALT_MARKET, "0.6")
        async with halt_repo.session() as session:
            session.add(
                LiveWalletReservation(
                    wallet_id=HALT_WALLET,
                    client_id=client_id,
                    intent=terms.document(),
                    upper_eur="1",
                )
            )
            await session.flush()
            session.add(
                LiveWalletReservationFact(
                    wallet_id=HALT_WALLET,
                    client_id=client_id,
                    fact="started",
                    recorded_at=old_at,
                    detail={
                        "account_id": "acct",
                        "quantity": "0.6",
                        "deadline": old_at.isoformat(),
                    },
                )
            )
            for name, detail, recorded_at in facts:
                session.add(
                    LiveWalletReservationFact(
                        wallet_id=HALT_WALLET,
                        client_id=client_id,
                        fact=name,
                        recorded_at=recorded_at,
                        detail=detail,
                    )
                )
            if fill_at is not None:
                event = halt_event(client_id, side="sell", size=fill_size)
                event.received_at = fill_at
                event.timestamp = fill_at
                session.add(event)
            await session.commit()

    await seed(
        "aged-settled-ok",
        (
            ("terminal", {"filled": "0.6"}, old_at),
            ("closed", {"basis": "snapshot"}, old_at),
        ),
        fill_at=old_at,
        fill_size=0.6,
    )
    await seed(
        "aged-settled-contradicted",
        (
            ("terminal", {"filled": "0"}, old_at),
            ("closed", {"basis": "snapshot"}, old_at),
        ),
        fill_at=old_at,
        fill_size=0.2,
    )
    await seed(
        "aged-unclosed",
        (("terminal", {"filled": "0"}, old_at),),
        fill_at=old_at,
        fill_size=0.2,
    )
    await seed(
        "aged-terminal-recent-close",
        (
            ("terminal", {"filled": "0"}, old_at),
            ("closed", {"basis": "snapshot"}, recent_at),
        ),
        fill_at=old_at,
        fill_size=0.2,
    )
    await seed(
        "aged-closed-late-fill",
        (
            ("terminal", {"filled": "0"}, old_at),
            ("closed", {"basis": "snapshot"}, old_at),
        ),
        fill_at=now - timedelta(days=1),
        fill_size=0.2,
    )
    await seed(
        "recent-closed",
        (
            ("terminal", {"filled": "0"}, recent_at),
            ("closed", {"basis": "snapshot"}, recent_at),
        ),
        fill_at=recent_at,
        fill_size=0.2,
    )

    expected = {
        "aged-unclosed",
        "aged-terminal-recent-close",
        "aged-closed-late-fill",
        "recent-closed",
    }
    async with halt_repo.session() as session:
        bounded_rows = await _terminal_reports(session, None, since=cutoff)
        assert {fact.client_id for fact, _, _ in bounded_rows} == expected
        all_wallets = await contradicted_orders(session, since=cutoff)
        assert {order.client_order_id for order in all_wallets} == expected
        one_wallet = await contradicted_orders(session, wallet_id=HALT_WALLET, since=cutoff)
        assert {order.client_order_id for order in one_wallet} == expected
        unbounded = await contradicted_orders(session)
        assert "aged-settled-contradicted" in {order.client_order_id for order in unbounded}

    assert await _claim(halt_repo, HALT_MARKET) == Decimal("3.0")
