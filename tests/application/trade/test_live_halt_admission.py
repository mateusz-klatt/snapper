"""Prove that a set latch admits only orders that can only reduce a live position."""

from collections.abc import AsyncIterator
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from loguru import logger
from sqlalchemy import delete
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_cap_exemption import commit_exemption
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import may_only_reduce
from snapper.application.trade.live_halt_admission import proves_reduction
from snapper.application.trade.live_halt_admission import require_fenced_live_halt_admission
from snapper.application.trade.live_halt_admission import require_live_halt_admission
from snapper.application.trade.live_halt_admission import require_live_halt_released
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.trade_service import TradeService
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.core.live_halt_risk import PositionProduct
from snapper.core.live_halt_risk import ReductionEvidence
from snapper.core.live_halt_risk import reduction_verdict
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.data import live_halt_store
from snapper.data.live_halt_store import LiveHaltEvidenceError
from snapper.data.live_halt_store import SiblingScope
from snapper.data.live_halt_store import committed_same_side_quantity
from snapper.data.live_halt_store import live_position_quantity
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Position
from snapper.data.models import TradeCommand
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from tests.helpers.live_halt import HALT_INSTRUMENT
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import add_rows
from tests.helpers.live_halt import halt_event
from tests.helpers.live_halt import halt_order
from tests.helpers.live_halt import seed_cap_reduction_exemption
from tests.helpers.live_halt import seed_position
from tests.helpers.live_halt import stop

_SELL = LiveHaltOrder("kraken", HALT_WALLET, "sell", 1, instrument_public_id=HALT_INSTRUMENT)
_MARGIN_BUY = replace(_SELL, side="buy", leverage=2, reduce_only=True)


@pytest.fixture
async def halt_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated schema with the seeded released latch."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'halt.db'}")
    await repository.create_all()
    try:
        yield repository
    finally:
        await repository.engine.dispose()


async def _refusal(repository: SQLAlchemyRepository, order: LiveHaltOrder) -> str | None:
    """Return the refusal code of an order, checking both admission entry points agree."""
    codes: list[str | None] = []
    try:
        await require_live_halt_admission(repository, order)
        codes.append(None)
    except LiveSubmitRefusalError as exc:
        codes.append(exc.refusal_reason)
    async with repository.session() as session:
        try:
            await require_fenced_live_halt_admission(session, order)
            codes.append(None)
        except LiveSubmitRefusalError as exc:
            codes.append(exc.refusal_reason)
    assert codes[0] == codes[1]
    return codes[0]


async def test_latch_admits_only_the_unclaimed_part_of_a_cash_position(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Allow cash sells that fit the position net of other working sells.

    Given: A cash long of two, a resting sell of one, and a set latch.
    When: Buys, sells of several sizes and malformed orders ask for admission.
    Then: Only a sell that fits the unclaimed part passes.
    """
    await seed_position(halt_repo, 2)
    assert await _refusal(halt_repo, replace(_SELL, side="buy")) is None
    await require_live_halt_released(halt_repo)
    await stop(halt_repo)
    await add_rows(halt_repo, halt_order("sibling"))
    assert await _refusal(halt_repo, _SELL) is None
    assert await _refusal(halt_repo, replace(_SELL, quantity=2, client_order_id="sibling")) is None
    by_symbol = replace(_SELL, instrument_public_id=None, native_instrument=HALT_MARKET)
    assert await _refusal(halt_repo, by_symbol) is None
    assert await _refusal(halt_repo, replace(_SELL, quantity=1.01)) == LIVE_HALT_REDUCTION_UNPROVEN
    for refused in (
        replace(_SELL, side="buy"),
        replace(_SELL, side=None),
        replace(_SELL, quantity=None),
        replace(_SELL, quantity=2.01),
        replace(_SELL, quantity=float("nan")),
        replace(_SELL, wallet_public_id=None),
        replace(_SELL, wallet_public_id=HALT_INSTRUMENT),
    ):
        assert await _refusal(halt_repo, refused) == LIVE_HALT_LATCHED
    for unknown in (None, HALT_WALLET):
        order = replace(_SELL, instrument_public_id=unknown)
        assert await _refusal(halt_repo, order) == LIVE_HALT_REDUCTION_UNPROVEN
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_LATCHED):
        await require_live_halt_released(halt_repo)


async def test_cash_buy_never_reduces_a_margin_short(halt_repo: SQLAlchemyRepository) -> None:
    """Keep spot cash and margin apart, although both share one net position.

    Given: A margin short of two and a set latch.
    When: A cash buy, a plain margin buy and a reduce-only margin buy of one arrive.
    Then: Only the reduce-only margin buy passes, and never beyond the short.
    """
    await seed_position(halt_repo, -2, leverage=2)
    await stop(halt_repo)
    assert await _refusal(halt_repo, replace(_SELL, side="buy")) == LIVE_HALT_LATCHED
    assert await _refusal(halt_repo, replace(_MARGIN_BUY, reduce_only=False)) == LIVE_HALT_LATCHED
    assert await _refusal(halt_repo, _MARGIN_BUY) is None
    assert await _refusal(halt_repo, replace(_MARGIN_BUY, quantity=3)) == LIVE_HALT_LATCHED


async def test_margin_close_never_reduces_cash_inventory(halt_repo: SQLAlchemyRepository) -> None:
    """Refuse a margin sell against owned coins.

    Given: A cash long and a set latch.
    When: A reduce-only margin sell arrives.
    Then: It is refused, because it belongs to another product.
    """
    await seed_position(halt_repo, 2)
    await stop(halt_repo)
    order = replace(_SELL, leverage=2, reduce_only=True)
    assert await _refusal(halt_repo, order) == LIVE_HALT_LATCHED


async def test_mixed_or_unattributed_position_stays_unproven(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Refuse a reduction when the position's product is not certain.

    Given: A margin long whose last part was bought for cash, then a fill of an
        order Snapper never stored.
    When: A cash sell asks for admission after each step.
    Then: It stays unproven both times.
    """
    await seed_position(halt_repo, 1, leverage=2)
    mixed = halt_event("cash-part", size=1.0)
    await add_rows(halt_repo, halt_order("cash-part", side="buy", status="filled"), mixed)
    await _project(halt_repo, 2.0, mixed.id)
    await stop(halt_repo)
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_REDUCTION_UNPROVEN
    foreign = halt_event("foreign", size=3.0)
    await add_rows(halt_repo, foreign)
    await _project(halt_repo, 5.0, foreign.id)
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_REDUCTION_UNPROVEN
    await _project(halt_repo, 50.0, foreign.id)
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_REDUCTION_UNPROVEN


async def _project(repository: SQLAlchemyRepository, quantity: float, event_id: int) -> None:
    """Move the stored position to a new quantity and consumed event."""
    async with repository.session() as session:
        await session.execute(
            update(Position).values(quantity=quantity, source_venue_event_id=event_id)
        )
        await session.commit()


async def _book_fills(repository: SQLAlchemyRepository, shard: str) -> float:
    """Project the durable fills through the same accounting fold as the trader."""
    events = await repository.get_venue_events_after(shard, 0)
    projection = TradeService().project_fill_state_from_events(events)
    quantity = projection["position_qty"]
    await _project(repository, quantity, projection["last_venue_event_id"])
    return quantity


@pytest.mark.parametrize(("asset", "leverage"), [("BTC", None), ("USD", None), ("BTC", 2)])
async def test_booked_inventory_bounds_halt_and_cap_exemption(
    halt_repo: SQLAlchemyRepository, asset: str, leverage: int | None
) -> None:
    """Prove reductions against the actual booked inventory.

    Given: A cash or margin opening and another purchase charged in base or quote.
    When: A latched wallet requests a close and a slightly larger sale.
    Then: Both halt gates and the cap exemption allow only the booked quantity.
    """
    await seed_position(halt_repo, 1, leverage=leverage)
    fill = halt_event("purchase", size=1)
    fill.fee, fill.fee_asset = 0.02, asset
    purchase = halt_order("purchase", side="buy", status="filled", leverage=leverage)
    await add_rows(halt_repo, purchase, fill)
    quantity = await _book_fills(halt_repo, fill.shard_key)
    assert quantity == pytest.approx(1.98 if asset == "BTC" else 2.0)
    await seed_cap_reduction_exemption(halt_repo, "true")
    await stop(halt_repo)
    close = replace(_SELL, quantity=quantity, leverage=leverage, reduce_only=leverage is not None)
    excess = replace(close, quantity=quantity + 0.01)
    refusal = LiveSubmitRefusalError(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED)
    assert await _refusal(halt_repo, close) is None
    await commit_exemption(halt_repo, close, refusal)
    assert await _refusal(halt_repo, excess) == LIVE_HALT_LATCHED
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await commit_exemption(halt_repo, excess, refusal)


async def test_unknown_fill_side_cannot_prove_inventory(halt_repo: SQLAlchemyRepository) -> None:
    """Prevent malformed fill evidence from being interpreted as a sale.

    Given: A long and a second fill whose side is unknown.
    When: The trader skips the malformed fill and a full close is requested.
    Then: The unexplained fill prevents attribution of the position.
    """
    await seed_position(halt_repo, 1)
    fill = halt_event("unknown", side="unknown", size=0.1)
    await add_rows(halt_repo, halt_order("unknown", status="filled"), fill)
    assert await _book_fills(halt_repo, fill.shard_key) == 1
    await stop(halt_repo)
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_REDUCTION_UNPROVEN


async def test_base_fee_cannot_settle_a_missing_venue_fill(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Distinguish the gross execution total from the net inventory debit.

    Given: A cancelled sale reports 0.51 but only 0.50 plus a 0.02 BTC fee is booked.
    When: The final 0.01 execution arrives and is subsequently projected.
    Then: The missing execution stays claimed until that projection, and the
        booked fee gives nothing back.
    """
    await seed_position(halt_repo, 2)
    first = halt_event("partial", side="sell", size=0.5)
    first.fee, first.fee_asset = 0.02, "BTC"
    await add_rows(
        halt_repo,
        halt_order("partial", status="cancelled"),
        first,
        halt_event("partial", side="sell", event_type="order_terminal", total=0.51),
    )
    quantity = await _book_fills(halt_repo, first.shard_key)
    assert quantity == pytest.approx(1.48)
    await stop(halt_repo)
    assert (
        await _refusal(halt_repo, replace(_SELL, quantity=quantity)) == LIVE_HALT_REDUCTION_UNPROVEN
    )
    close = replace(_SELL, quantity=1.47)
    assert await _refusal(halt_repo, close) is None
    assert await _refusal(halt_repo, replace(close, quantity=1.471)) == LIVE_HALT_REDUCTION_UNPROVEN
    await add_rows(halt_repo, halt_event("partial", side="sell", size=0.01))
    assert await _refusal(halt_repo, replace(close, quantity=1.471)) == LIVE_HALT_REDUCTION_UNPROVEN
    assert await _book_fills(halt_repo, first.shard_key) == pytest.approx(1.47)
    assert await _refusal(halt_repo, close) is None
    assert await _refusal(halt_repo, replace(close, quantity=1.471)) == LIVE_HALT_LATCHED


async def test_filled_sibling_counts_until_its_fill_reaches_the_position(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Do not sell the same coins twice while a fill report is under way.

    Given: A cash long of one and a sell of one whose venue answer already made
        it filled, while its fill event has not arrived.
    When: A second sell asks before the fill, before the projection, and after it.
    Then: The second sell never passes.
    """
    await seed_position(halt_repo, 1)
    sibling = halt_order("sibling", status="filled", age=timedelta(seconds=1))
    await add_rows(halt_repo, sibling)
    await stop(halt_repo)
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_REDUCTION_UNPROVEN
    fill = halt_event("sibling", side="sell", size=1.0)
    await add_rows(halt_repo, fill)
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_REDUCTION_UNPROVEN
    await _project(halt_repo, 0.0, fill.id)
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_LATCHED


async def test_old_filled_sibling_counts_when_its_terminal_is_newer_than_the_position(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Keep a filled order claimed past the settlement window while its fill is missing.

    Given: A sell that the venue reported filled after the position's last fill,
        long ago, with no fill row.
    When: Another sell asks for admission.
    Then: It stays unproven.
    """
    await seed_position(halt_repo, 1)
    await add_rows(
        halt_repo,
        halt_order("sibling", status="filled"),
        halt_event("sibling", side="sell", event_type="order_terminal", total=1.0),
    )
    await stop(halt_repo)
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_REDUCTION_UNPROVEN


@pytest.mark.parametrize("partial", [1.0, 1e-10])
async def test_old_cancel_with_unbooked_fill_survives_watermark(
    halt_repo: SQLAlchemyRepository,
    partial: float,
) -> None:
    """Keep the partial fill claimed even after an unrelated fill advances the watermark.

    Given: An old cancellation reports a partial fill.
    When: The watermark advances before the missing fill arrives.
    Then: The claim persists until the position includes that fill.
    """
    await seed_position(halt_repo, 2)
    terminal = halt_event("old", side="sell", event_type="order_terminal", total=partial)
    await add_rows(halt_repo, halt_order("old", status="cancelled", quantity=2), terminal)
    await _project(halt_repo, 2, terminal.id)
    await stop(halt_repo)
    assert await _refusal(halt_repo, replace(_SELL, quantity=2)) == LIVE_HALT_REDUCTION_UNPROVEN
    fill = halt_event("old", side="sell", size=partial)
    await add_rows(halt_repo, fill)
    await _project(halt_repo, 2 - partial, fill.id)
    assert await _refusal(halt_repo, replace(_SELL, quantity=2 - partial)) is None


async def test_cancelled_sibling_counts_until_its_partial_fill_is_explained(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Treat a cancelled order as filled until the venue's total is accounted for.

    Given: A cash long of two and a sell of two that was just cancelled after an
        unknown partial fill.
    When: The final total of one arrives, then its fill, then the projection.
    Then: A sell of one passes only once the position contains the partial fill.
    """
    await seed_position(halt_repo, 2)
    sibling = halt_order("sibling", status="cancelled", quantity=2, age=timedelta(seconds=1))
    await add_rows(halt_repo, sibling)
    await stop(halt_repo)
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_REDUCTION_UNPROVEN
    await add_rows(
        halt_repo, halt_event("sibling", side="sell", event_type="order_terminal", total=1.0)
    )
    assert await _refusal(halt_repo, replace(_SELL, quantity=2)) == LIVE_HALT_REDUCTION_UNPROVEN
    fill = halt_event("sibling", side="sell", size=1.0)
    await add_rows(halt_repo, fill)
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_REDUCTION_UNPROVEN
    await _project(halt_repo, 1.0, fill.id)
    assert await _refusal(halt_repo, _SELL) is None


async def test_refused_sibling_without_venue_evidence_claims_nothing(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Release the claim of an order that never reached the venue.

    Given: A just rejected sell with no venue event, then one the venue may have seen.
    When: A sell of the whole position asks for admission.
    Then: It passes first and is unproven once the sibling's outcome is uncertain.
    """
    await seed_position(halt_repo, 1)
    await add_rows(halt_repo, halt_order("sibling", status="rejected", age=timedelta(seconds=1)))
    await stop(halt_repo)
    assert await _refusal(halt_repo, _SELL) is None
    await add_rows(halt_repo, halt_event("sibling", side="sell", event_type="order_submit_unknown"))
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_REDUCTION_UNPROVEN


async def test_futures_reduction_needs_a_fenced_claim(halt_repo: SQLAlchemyRepository) -> None:
    """Refuse even a flagged reduction without a fenced claim.

    Given: A futures long of one and a set latch.
    When: A sell arrives with and without the flag.
    Then: Neither may pass.
    """
    await seed_position(halt_repo, 1, exchange="kraken_futures")
    await stop(halt_repo)
    plain = replace(_SELL, exchange="kraken_futures")
    assert not may_only_reduce(plain)
    assert await _refusal(halt_repo, plain) == "live_halt_unfenced_venue"
    assert await _refusal(halt_repo, replace(plain, reduce_only=True)) == "live_halt_unfenced_venue"


async def test_duplicate_position_rows_are_unproven() -> None:
    """Refuse to choose between two open position versions.

    Given: A set latch and a position read that returns two open versions.
    When: A sell asks for admission.
    Then: It stays unproven.
    """
    session = AsyncMock(spec=AsyncSession)
    session.scalars.return_value = MagicMock(all=MagicMock(return_value=[1.0, 2.0]))
    with pytest.raises(LiveHaltEvidenceError, match="ambiguous"):
        await live_position_quantity(session, HALT_WALLET, HALT_INSTRUMENT, ("kraken", "BTC-USD"))


async def test_missing_latch_row_refuses_every_live_order(halt_repo: SQLAlchemyRepository) -> None:
    """Read an empty latch table as unavailable, never as released.

    Given: A database whose latch row is gone.
    When: Live and paper orders ask for admission.
    Then: Live orders are refused as unavailable and paper is unaffected.
    """
    async with halt_repo.session() as session:
        await session.execute(delete(LiveHaltLatch))
        await session.commit()
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_STATE_UNAVAILABLE
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_STATE_UNAVAILABLE):
        await require_live_halt_released(halt_repo)
    assert await _refusal(halt_repo, replace(_SELL, exchange="paper")) is None


def _evidence(
    position: str, product: PositionProduct | None = "cash", committed: str = "0"
) -> ReductionEvidence:
    """Build position evidence from decimal text."""
    return ReductionEvidence(Decimal(position), product, Decimal(committed))


@pytest.mark.parametrize(
    ("side", "quantity", "evidence", "expected"),
    [
        ("buy", "1", _evidence("-3", committed="2"), "reduces"),
        ("sell", "1", _evidence("-3"), "increases"),
        ("invalid", "1", _evidence("3"), "increases"),
        ("sell", "0", _evidence("3"), "increases"),
        ("sell", "1", _evidence("3", committed="-1"), "unproven"),
        ("sell", "1", _evidence("NaN"), "unproven"),
        ("sell", "1", _evidence("3", None), "unproven"),
        ("sell", "1", _evidence("3", "margin"), "increases"),
        ("sell", "1", _evidence("1.5", committed="0.6"), "unproven"),
        ("sell", "0.4", _evidence("0.6976", committed="0.3"), "unproven"),
        ("sell", "0.3976", _evidence("0.6976", committed="0.3"), "reduces"),
    ],
)
def test_reduction_verdict(
    side: str, quantity: str, evidence: ReductionEvidence, expected: str
) -> None:
    """Judge direction, size, product and sibling claims.

    Given: A signed position with its product and sibling quantity.
    When: The rule evaluates one order.
    Then: Only a proven reduction passes and uncertain evidence stays unproven.
    """
    assert reduction_verdict(side, Decimal(quantity), "cash", evidence) == expected


def test_float_close_noise() -> None:
    """Allow projection noise for a full close and shared closes but never an extra lot.

    Given: A projected sum just below eight tenths.
    When: The close claims the whole lot alone or with a sibling.
    Then: Only float noise is tolerated.
    """
    evidence = ReductionEvidence(Decimal(str(0.1 + 0.7)), "cash", Decimal(0))
    assert reduction_verdict("sell", Decimal("0.8"), "cash", evidence) == "reduces"
    shared = replace(evidence, committed_same_side=Decimal("0.1"))
    assert reduction_verdict("sell", Decimal("0.7"), "cash", shared) == "reduces"
    assert reduction_verdict("sell", Decimal("0.8000000001"), "cash", evidence) == "increases"
    assert reduction_verdict("sell", Decimal("0.7000000001"), "cash", shared) == "unproven"


@pytest.mark.parametrize("venue", ["walutomat", "kraken_futures"])
async def test_unfenced_venue_is_refused_even_when_released(
    halt_repo: SQLAlchemyRepository, venue: str
) -> None:
    """Block both admission paths even before a stop.

    Given: A venue without a transactional send claim.
    When: A new order reaches either admission path.
    Then: Both refuse it with the unfenced venue code.
    """
    assert await _refusal(halt_repo, replace(_SELL, exchange=venue)) == "live_halt_unfenced_venue"


@pytest.mark.parametrize("status", ["accepted", "cancelled"])
async def test_pending_sale_claims_only_its_gross_size(
    halt_repo: SQLAlchemyRepository, status: str
) -> None:
    """Count an unsettled sale at its gross size at both halt gates and the cap proof.

    Given: A sale with a pending half unit and no proven fee currency.
    When: A second sale claims all remaining gross inventory, then a little more.
    Then: The exact remainder passes with its exemption, and the excess is refused.
    """
    await seed_position(halt_repo, 2)
    await seed_cap_reduction_exemption(halt_repo, "true")
    await stop(halt_repo)
    await add_rows(halt_repo, halt_order("pending", status=status, quantity=0.5))
    if status == "cancelled":
        await add_rows(
            halt_repo, halt_event("pending", side="sell", event_type="order_terminal", total=0.5)
        )
    close = replace(_SELL, quantity=1.5)
    refusal = LiveSubmitRefusalError(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED)
    assert await _refusal(halt_repo, close) is None
    await commit_exemption(halt_repo, close, refusal)
    excess = replace(close, quantity=1.51)
    assert await _refusal(halt_repo, excess) == LIVE_HALT_REDUCTION_UNPROVEN
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
        await commit_exemption(halt_repo, excess, refusal)


async def test_filled_sibling_crossed_watermark(halt_repo: SQLAlchemyRepository) -> None:
    """Keep the missing fill claimed across projection advances.

    Given: A filled sell whose final execution has not arrived.
    When: Another fill advances the projection past the terminal event.
    Then: The missing execution still blocks a full close.
    """
    await seed_position(halt_repo, 1)
    later = halt_event("later", size=1)
    await add_rows(
        halt_repo,
        halt_order("missing", status="filled"),
        halt_event("missing", side="sell", event_type="order_terminal", total=1),
        halt_order("later", status="filled", side="buy"),
        later,
    )
    assert await _book_fills(halt_repo, later.shard_key) == 2
    await stop(halt_repo)
    assert await _refusal(halt_repo, replace(_SELL, quantity=2)) == LIVE_HALT_REDUCTION_UNPROVEN


async def test_pending_sale_reserves_only_unbooked_debits(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Avoid counting a booked partial fill and fee again as pending.

    Given: A sale of one with a 0.6 execution and a 0.02 BTC fee already booked.
    When: Another order uses the free part of the 1.38 BTC remaining.
    Then: The proof claims the open 0.4 and gives no fee back.
    """
    await seed_position(halt_repo, 2)
    partial = halt_event("pending", side="sell", size=0.6)
    partial.fee, partial.fee_asset = 0.02, "BTC"
    await add_rows(halt_repo, halt_order("pending", status="partially_filled"), partial)
    assert await _book_fills(halt_repo, partial.shard_key) == pytest.approx(1.38)
    await stop(halt_repo)
    assert await _refusal(halt_repo, replace(_SELL, quantity=0.98)) is None
    assert await _refusal(halt_repo, replace(_SELL, quantity=0.981)) == LIVE_HALT_REDUCTION_UNPROVEN


async def _proven(repository: SQLAlchemyRepository, order: LiveHaltOrder) -> bool:
    """Return the reduction proof the cap exemption uses."""
    async with repository.session() as session:
        return await proves_reduction(session, order)


@pytest.mark.parametrize("leverage", [None, 2])
async def test_working_sibling_leaves_the_rest_of_the_position_to_a_stop(
    halt_repo: SQLAlchemyRepository, leverage: int | None
) -> None:
    """Admit a stop for exactly what an unsettled sibling sale leaves over.

    Given: A cash or margin long of one, a working sale of 0.6 and a set latch.
    When: A stop of 0.4 and a sale of 0.5 ask for admission and cap exemption.
    Then: The stop passes every gate. Only the over-sale is refused.
    """
    await seed_position(halt_repo, 1, leverage=leverage)
    await stop(halt_repo)
    await add_rows(halt_repo, halt_order("sibling", quantity=0.6, leverage=leverage))
    stop_sell = replace(_SELL, quantity=0.4, leverage=leverage, reduce_only=leverage is not None)
    assert await _refusal(halt_repo, stop_sell) is None
    assert await _proven(halt_repo, stop_sell)
    over_sale = replace(stop_sell, quantity=0.5)
    assert await _refusal(halt_repo, over_sale) == LIVE_HALT_REDUCTION_UNPROVEN
    assert not await _proven(halt_repo, over_sale)


async def test_futures_sibling_leaves_the_rest_of_the_position_to_a_stop(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Prove a futures stop against contract counts, which never book base fees.

    Given: A futures long of one, a working sale of 0.6 that already filled 0.3
        with a base-denominated fee, and its projection to 0.7 contracts.
    When: The reduction proof judges reduce-only sales of 0.4 and 0.41.
    Then: The stop is proven. The fee widens nothing, so the larger sale is not.
    """
    await seed_position(halt_repo, 1, exchange="kraken_futures")
    partial = halt_event("sibling", side="sell", size=0.3, exchange="kraken_futures")
    partial.fee, partial.fee_asset = 0.0024, "BTC"
    sibling = halt_order(
        "sibling", quantity=0.6, status="partially_filled", exchange="kraken_futures"
    )
    await add_rows(halt_repo, sibling, partial)
    await _project(halt_repo, 0.7, partial.id)
    stop_sell = replace(_SELL, exchange="kraken_futures", quantity=0.4, reduce_only=True)
    assert await _proven(halt_repo, stop_sell)
    assert not await _proven(halt_repo, replace(stop_sell, quantity=0.41))


@pytest.mark.parametrize(
    ("asset", "fee", "leverage", "fits"),
    [
        ("BTC", 0.0024, None, "0.3976"),
        ("BTC", 0.0024, 2, "0.3976"),
        ("USD", 0.0024, None, "0.4"),
        ("USD", 0.0024, 2, "0.4"),
        ("BTC", -0.0006, None, "0.4006"),
    ],
)
async def test_partly_filled_sibling_claims_only_its_remaining_quantity(
    halt_repo: SQLAlchemyRepository, asset: str, fee: float, leverage: int | None, fits: str
) -> None:
    """Size an exit to the held position minus what the sibling may still sell.

    Given: A long of one and a sale of 0.6 that filled 0.3 with a 0.8 percent fee,
        charged in base or, as with ``oflags=fciq``, in quote, or with a maker
        rebate paid in base.
    When: Sales of the exact free quantity, of 0.4 and just above the free
        quantity arrive at both gates and the cap proof.
    Then: Only sales that fit the held position minus the open 0.3 pass. A
        booked fee is never given back, so unrelated coins cannot fund it, and
        a rebate only adds what it booked.
    """
    await seed_position(halt_repo, 1, leverage=leverage)
    partial = halt_event("sibling", side="sell", size=0.3)
    partial.fee, partial.fee_asset = fee, asset
    sibling = halt_order("sibling", quantity=0.6, status="partially_filled", leverage=leverage)
    await add_rows(halt_repo, sibling, partial)
    booked = await _book_fills(halt_repo, partial.shard_key)
    assert booked == pytest.approx(float(fits) + 0.3)
    await stop(halt_repo)
    exit_sell = replace(_SELL, quantity=float(fits), leverage=leverage, reduce_only=bool(leverage))
    assert await _refusal(halt_repo, exit_sell) is None
    assert await _proven(halt_repo, exit_sell)
    stop_sell = replace(exit_sell, quantity=0.4)
    expected = None if float(fits) >= 0.4 else LIVE_HALT_REDUCTION_UNPROVEN
    assert await _refusal(halt_repo, stop_sell) == expected
    over_sale = replace(exit_sell, quantity=float(fits) + 0.001)
    assert await _refusal(halt_repo, over_sale) == LIVE_HALT_REDUCTION_UNPROVEN
    assert not await _proven(halt_repo, over_sale)


async def test_float_sum_cannot_settle_a_split_fill(halt_repo: SQLAlchemyRepository) -> None:
    """Keep a claim that a binary floating-point sum would round away.

    Given: An old filled sale of 140000000.00000003 with two booked fills of
        70000000.00000001, which binary64 sums to exactly the ordered size.
    When: The sibling scan runs.
    Then: The decimal remainder of 0.00000001 still claims the position.
    """
    first = halt_event("split", side="sell", size=70000000.00000001)
    second = halt_event("split", side="sell", size=70000000.00000001)
    first.exec_id, second.exec_id = "E1", "E2"
    split = halt_order("split", status="filled", quantity=140000000.00000003)
    await add_rows(halt_repo, split, first, second)
    scope = SiblingScope(HALT_WALLET, ("kraken", HALT_MARKET), "sell", None, second.id)
    async with halt_repo.session() as session:
        claim = await committed_same_side_quantity(session, scope, datetime.now(UTC))
    assert claim == Decimal("0.00000001")


async def test_settled_history_is_filtered_before_it_leaves_the_database(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the sibling scan independent of settled history.

    Given: Old filled sales whose fills reached the position, one old filled sale
        whose fill is missing, an old cancel with a reported unbooked part, an
        old cancel that executed nothing, an old rejection, and an old cancel
        whose executed total was never stated.
    When: A sale asks for admission under a set latch.
    Then: Only the three unsettled commands are folded, and all still claim.
    """
    await seed_position(halt_repo, 3)
    rows: list[TradeCommand | VenueEvent] = []
    for index in range(3):
        client_id = f"settled-{index}"
        rows.append(halt_order(client_id, status="filled", quantity=0.25))
        rows.append(halt_event(client_id, side="sell", size=0.25))
        rows.append(halt_event(client_id, side="sell", event_type="order_terminal", total=0.25))
    rows.append(halt_order("missing", status="filled", quantity=0.5))
    rows.append(halt_order("cancelled", status="cancelled", quantity=1))
    rows.append(halt_event("cancelled", side="sell", event_type="order_terminal", total=0.5))
    rows.append(halt_order("nothing", status="cancelled", quantity=1))
    rows.append(halt_event("nothing", side="sell", event_type="order_terminal", total=0))
    rows.append(halt_order("refused", status="rejected", quantity=1))
    rows.append(halt_order("unknown", status="cancelled", quantity=0.4))
    rows.append(halt_event("unknown", side="sell", event_type="order_terminal"))
    await add_rows(halt_repo, *rows)
    await _project(halt_repo, 2.25, rows[-1].id)
    await stop(halt_repo)
    folded: list[str] = []
    original = live_halt_store._unsettled_quantity

    def spy(
        command: TradeCommand, events: Sequence[VenueEvent], known: live_halt_store._KnownTotals
    ) -> Decimal:
        """Record which command reached the Python fold."""
        folded.append(str(command.client_order_id))
        return original(command, events, known)

    monkeypatch.setattr(live_halt_store, "_unsettled_quantity", spy)
    assert await _refusal(halt_repo, replace(_SELL, quantity=0.85)) is None
    assert sorted(set(folded)) == ["cancelled", "missing", "unknown"]
    assert await _refusal(halt_repo, replace(_SELL, quantity=0.86)) == LIVE_HALT_REDUCTION_UNPROVEN


async def test_filled_fill_event_states_the_final_total(halt_repo: SQLAlchemyRepository) -> None:
    """Accept the venue cumulative of a filled fill event as the order's final total.

    Given: An old filled sale of one whose only fill of 0.5 Kraken marks filled
        with a cumulative of 0.5, booked into a position of 1.5.
    When: A sale of the whole position and one just above it arrive.
    Then: The ended sibling claims nothing, so the whole position is sellable.
    """
    await seed_position(halt_repo, 2)
    fill = halt_event("ended", side="sell", size=0.5, total=0.5)
    fill.status = "filled"
    await add_rows(halt_repo, halt_order("ended", status="filled"), fill)
    await _project(halt_repo, 1.5, fill.id)
    await stop(halt_repo)
    assert await _refusal(halt_repo, replace(_SELL, quantity=1.5)) is None
    assert await _refusal(halt_repo, replace(_SELL, quantity=1.501)) == LIVE_HALT_LATCHED


@pytest.mark.parametrize("status", ["partially_filled", "filled"])
async def test_redelivered_fill_counts_once(halt_repo: SQLAlchemyRepository, status: str) -> None:
    """Never let a duplicated fill row settle or shrink a sibling's claim.

    Given: A sale of one, working or long since filled, whose first 0.5 fill
        E1 was stored twice while its second fill is still missing, and a
        position that booked E1 once.
    When: Sales of the free 1.0 and just above it arrive.
    Then: The missing 0.5 stays claimed, the position still explains itself,
        and only the free quantity passes.
    """
    await seed_position(halt_repo, 2)
    first, again = (halt_event("sibling", side="sell", size=0.5) for _ in range(2))
    first.exec_id = again.exec_id = "E1"
    await add_rows(halt_repo, halt_order("sibling", status=status), first, again)
    await _project(halt_repo, 1.5, again.id)
    scope = SiblingScope(HALT_WALLET, ("kraken", HALT_MARKET), "sell", None, again.id)
    async with halt_repo.session() as session:
        assert await committed_same_side_quantity(session, scope, datetime.now(UTC)) == Decimal(
            "0.5"
        )
    await stop(halt_repo)
    assert await _refusal(halt_repo, replace(_SELL, quantity=1.0)) is None
    assert await _refusal(halt_repo, replace(_SELL, quantity=1.01)) == LIVE_HALT_REDUCTION_UNPROVEN


async def _claim_and_levels(
    repository: SQLAlchemyRepository, consumed: int, phrase: str
) -> tuple[Decimal, set[str]]:
    """Return the sibling claim of the sale side and the levels of messages naming a phrase."""
    levels: set[str] = set()

    def keep(message: str) -> None:
        """Remember the level of a matching message."""
        level, _, text = message.partition("|")
        if phrase in text:
            levels.add(level)

    sink = logger.add(keep, level="WARNING", format="{level.name}|{message}")
    try:
        scope = SiblingScope(HALT_WALLET, ("kraken", HALT_MARKET), "sell", None, consumed)
        async with repository.session() as session:
            claim = await committed_same_side_quantity(session, scope, datetime.now(UTC))
    finally:
        logger.remove(sink)
    return claim, levels


@pytest.mark.parametrize("status", ["partially_filled", "filled"])
async def test_id_less_fills_never_reduce_a_claim(
    halt_repo: SQLAlchemyRepository, status: str
) -> None:
    """Keep the whole claim of an order whose fills carry no execution or trade id.

    Given: A sale of one, working or long since filled, with two identical
        fills of 0.5 that carry no id.
    When: The sibling scan runs.
    Then: Neither fill is merged with the other or subtracted, so the sale
        claims all of its quantity. An ended sale is reported as an error at
        once, a working one resolves itself.
    """
    first, second = (halt_event("sibling", side="sell", size=0.5, exec_id=None) for _ in "ab")
    await add_rows(halt_repo, halt_order("sibling", status=status), first, second)
    claim, levels = await _claim_and_levels(halt_repo, second.id, "fill without an id")
    assert claim == Decimal(1)
    assert levels == ({"ERROR"} if status == "filled" else set())


async def test_id_less_fills_cannot_certify_an_oversell(halt_repo: SQLAlchemyRepository) -> None:
    """Refuse a proof whose position the trader built from id-less fills.

    Given: A long of one and a filled sale with a stated total of 0.5, made of
        two genuine fills of 0.25 without an id, each paying 0.001 BTC. The
        trader merges them and projects 0.749, while 0.498 is held.
    When: A sale of 0.499 asks for admission and for the cap proof.
    Then: Both refuse: the merged id-less fill may have been genuine, so its
        0.251 is doubt on top of the sibling's open claim of 0.5.
    """
    await seed_position(halt_repo, 1)
    fills = [halt_event("sibling", side="sell", size=0.25, exec_id=None) for _ in "ab"]
    for fill in fills:
        fill.fee, fill.fee_asset = 0.001, "BTC"
    terminal = halt_event("sibling", side="sell", event_type="order_terminal", total=0.5)
    sibling = halt_order("sibling", quantity=0.5, status="filled")
    await add_rows(halt_repo, sibling, *fills, terminal)
    assert await _book_fills(halt_repo, fills[0].shard_key) == pytest.approx(0.749)
    await stop(halt_repo)
    sale = replace(_SELL, quantity=0.499)
    assert await _refusal(halt_repo, sale) == LIVE_HALT_REDUCTION_UNPROVEN
    assert not await _proven(halt_repo, sale)


async def test_unknown_terminal_total_never_expires(halt_repo: SQLAlchemyRepository) -> None:
    """Keep an ended order's claim while the venue never stated what executed.

    Given: A long of two and a sale of one, cancelled long ago after an
        execution whose fill is missing, with a terminal event without a total.
    When: Sales of the free 1.0 and just above it arrive under a set latch.
    Then: The sale still claims its whole quantity, which is reported as an
        error, so only the free quantity passes.
    """
    await seed_position(halt_repo, 2)
    terminal = halt_event("sibling", side="sell", event_type="order_terminal")
    sibling = halt_order("sibling", status="cancelled", age=timedelta(days=2))
    await add_rows(halt_repo, sibling, terminal)
    consumed = terminal.id
    claim, levels = await _claim_and_levels(halt_repo, consumed, "no stated executed total")
    assert (claim, levels) == (Decimal(1), {"ERROR"})
    await stop(halt_repo)
    assert await _refusal(halt_repo, replace(_SELL, quantity=1.0)) is None
    assert await _refusal(halt_repo, replace(_SELL, quantity=1.01)) == LIVE_HALT_REDUCTION_UNPROVEN


@pytest.mark.parametrize("side", ["buy", "sell"])
async def test_id_less_fill_holds_back_only_its_own_part(
    halt_repo: SQLAlchemyRepository, side: str
) -> None:
    """Refuse only the part of an exit that rests on an id-less fill.

    Given: A long of 1.5 built from an identified buy of two, and either an
        id-less buy of 0.5 on top of an identified buy of one, or an ended
        sale of 0.5 whose only fill has no id.
    When: Stops of the covered 1.0 and just above it arrive under the latch.
    Then: The covered stop passes and only the larger one waits, so the
        market is not blocked as a whole.
    """
    if side == "buy":
        await seed_position(halt_repo, 1)
        opening = halt_order("topup", side="buy", quantity=0.5, status="filled")
        fill = halt_event("topup", side="buy", size=0.5, exec_id=None)
    else:
        await seed_position(halt_repo, 2)
        opening = halt_order("ended", quantity=0.5, status="filled")
        fill = halt_event("ended", side="sell", size=0.5, exec_id=None)
    await add_rows(halt_repo, opening, fill)
    await _project(halt_repo, 1.5, fill.id)
    await stop(halt_repo)
    assert await _refusal(halt_repo, replace(_SELL, quantity=1.0)) is None
    assert await _proven(halt_repo, replace(_SELL, quantity=1.0))
    assert await _refusal(halt_repo, replace(_SELL, quantity=1.01)) == LIVE_HALT_REDUCTION_UNPROVEN


@pytest.mark.parametrize(
    ("exec_id", "claim", "reason"),
    [
        (None, Decimal(1), "fill without an id"),
        ("E1", Decimal("0.7"), "fill above the stated total"),
    ],
)
async def test_fill_above_the_stated_total_keeps_the_whole_claim(
    halt_repo: SQLAlchemyRepository, exec_id: str | None, claim: Decimal, reason: str
) -> None:
    """Distrust a stated total that a fill row contradicts.

    Given: A long of two and a sale of one that Kraken reported cancelled with
        nothing executed, while a partial fill row, with or without an id,
        shows 0.3.
    When: The sibling scan runs.
    Then: The zero total is ignored, so the sale claims all of its quantity
        that no identified fill shows, and the reason is reported as an error.
    """
    await seed_position(halt_repo, 2)
    fill = halt_event("ended", side="sell", size=0.3, exec_id=exec_id, total=0.3)
    fill.status = "partially_filled"
    terminal = halt_event("ended", side="sell", event_type="order_terminal", total=0.0)
    await add_rows(halt_repo, halt_order("ended", status="cancelled"), fill, terminal)
    found = await _claim_and_levels(halt_repo, terminal.id, reason)
    assert found == (claim, {"ERROR"})
