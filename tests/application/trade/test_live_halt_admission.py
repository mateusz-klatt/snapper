"""Prove that a set latch admits only orders that can only reduce a live position."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from loguru import logger
from sqlalchemy import delete
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade import live_cap_exemption
from snapper.application.trade import live_halt_admission
from snapper.application.trade import live_notional
from snapper.application.trade import live_wallet_admission
from snapper.application.trade.live_cap_exemption import commit_exemption
from snapper.application.trade.live_halt_admission import LiveHaltOrder
from snapper.application.trade.live_halt_admission import may_only_reduce
from snapper.application.trade.live_halt_admission import proves_reduction
from snapper.application.trade.live_halt_admission import require_fenced_live_halt_admission
from snapper.application.trade.live_halt_admission import require_live_halt_admission
from snapper.application.trade.live_halt_admission import require_live_halt_released
from snapper.application.trade.live_notional import LiveOrderTerms
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_notional import require_live_order_notional
from snapper.application.trade.live_wallet_admission import wallet_command_admission
from snapper.application.trade.trade_service import TradeService
from snapper.core.live_halt_risk import LIVE_CAP_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_HALT_LATCHED
from snapper.core.live_halt_risk import LIVE_HALT_REDUCTION_UNPROVEN
from snapper.core.live_halt_risk import LIVE_HALT_STATE_UNAVAILABLE
from snapper.core.live_halt_risk import PositionProduct
from snapper.core.live_halt_risk import ReductionEvidence
from snapper.core.live_halt_risk import reduction_verdict
from snapper.core.live_order_risk import LIVE_ORDER_NOTIONAL_CAP_EXCEEDED
from snapper.core.live_wallet_risk import WalletOrderTerms
from snapper.core.live_wallet_risk import wallet_decimal
from snapper.data.live_halt_store import LiveHaltEvidenceError
from snapper.data.live_halt_store import live_position_quantity
from snapper.data.live_wallet_inventory import wallet_limit_price
from snapper.data.models import LiveHaltLatch
from snapper.data.models import LiveWalletReservation
from snapper.data.models import Position
from snapper.data.models import TradeCommand
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.messaging.executors import base as executor_base
from tests.helpers.live_halt import HALT_INSTRUMENT
from tests.helpers.live_halt import HALT_MARKET
from tests.helpers.live_halt import HALT_READ_TEST_BOUND_SECONDS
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


@pytest.mark.parametrize("check", ["halt", "cap"])
async def test_cash_eur_sale_cannot_reduce_wallet_exposure(
    halt_repo: SQLAlchemyRepository, check: str
) -> None:
    """Refuse to treat selling EUR as a wallet reduction.

    Given: A projected EUR-USD spot long of 30 and no siblings.
    When: A spot sell of 10 seeks halt admission or a cap exemption.
    Then: Both paths refuse it because the order spends settlement currency.
    """
    await seed_position(halt_repo, 30, market="EUR-USD")
    await seed_cap_reduction_exemption(halt_repo, "true")
    await stop(halt_repo)
    sale = replace(_SELL, quantity=10)
    if check == "halt":
        assert await _refusal(halt_repo, sale) == LIVE_HALT_LATCHED
    else:
        refusal = LiveSubmitRefusalError(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_ORDER_NOTIONAL_CAP_EXCEEDED):
            await commit_exemption(halt_repo, sale, refusal)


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


async def test_filled_sibling_blocks_before_and_after_fill_booking(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Hold the full sale claim across terminal status, fill arrival and projection.

    Given: An open sale reservation whose terminal status arrives before its fill.
    When: The fill arrives and is booked with a base fee.
    Then: The claim stays full and coverage uses the debited inventory.
    """
    await seed_position(halt_repo, 2)
    sibling = halt_order("sibling", status="filled")
    await add_rows(halt_repo, sibling)
    await _reserve_sibling(halt_repo, sibling)
    await stop(halt_repo)
    assert await _refusal(halt_repo, replace(_SELL, quantity=2)) == LIVE_HALT_REDUCTION_UNPROVEN
    fill = halt_event("sibling", side="sell", size=0.5)
    fill.fee, fill.fee_asset = 0.02, "BTC"
    await add_rows(halt_repo, fill)
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_REDUCTION_UNPROVEN
    assert await _book_fills(halt_repo, fill.shard_key) == pytest.approx(1.48)
    assert await _refusal(halt_repo, replace(_SELL, quantity=0.48)) is None
    assert await _refusal(halt_repo, replace(_SELL, quantity=0.481)) == LIVE_HALT_REDUCTION_UNPROVEN


async def _reserve_sibling(repository: SQLAlchemyRepository, sibling: TradeCommand) -> None:
    """Leave an open wallet reservation for the sibling's exact executable terms."""
    terms = WalletOrderTerms(
        sibling.instrument,
        sibling.side,
        sibling.order_type,
        wallet_decimal(sibling.quantity),
        wallet_limit_price(sibling.order_type, sibling.price),
        sibling.leverage,
        sibling.reduce_only,
    )
    async with repository.session() as session:
        session.add(
            LiveWalletReservation(
                wallet_id=sibling.wallet_public_id,
                client_id=sibling.client_order_id,
                intent=terms.document(),
                upper_eur="1",
            )
        )
        await session.commit()


async def test_refused_sibling_without_venue_evidence_claims_nothing(
    halt_repo: SQLAlchemyRepository,
) -> None:
    """Release the claim of an order that never reached the venue.

    Given: A rejected legacy sell without a wallet reservation.
    When: A sell of the whole position asks for admission.
    Then: It passes while the sibling has no active reservation.
    """
    await seed_position(halt_repo, 1)
    sibling = halt_order("sibling", status="rejected", age=timedelta(seconds=1))
    await add_rows(halt_repo, sibling)
    await stop(halt_repo)
    assert await _refusal(halt_repo, _SELL) is None
    await _reserve_sibling(halt_repo, sibling)
    assert await _refusal(halt_repo, _SELL) == LIVE_HALT_REDUCTION_UNPROVEN


@pytest.mark.parametrize(
    ("exchange", "instrument", "reduces"),
    [
        ("kraken", "BTC-EUR", True),
        ("kraken", None, True),
        ("kraken", "EUR-USD", False),
        ("walutomat", "EUR-USD", True),
    ],
)
def test_cash_sell_of_euros_adds_exposure(
    exchange: str, instrument: str | None, reduces: bool
) -> None:
    """Treat a sell that pays with the settlement currency as an entry.

    Given: A cash sell without leverage, at Kraken or at a venue without a live wallet in euros.
    When: Its pair names euros as the base, another base, or isn't known yet.
    Then: Only the sell of euros at Kraken can't be a reduction, because it buys the other
        currency with what the wallet counts in.
    """
    order = replace(_SELL, exchange=exchange, native_instrument=instrument)
    assert may_only_reduce(order) is reduces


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


@pytest.mark.halt_read_bound
async def test_hung_latch_read_is_refused_at_the_bound(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse a live order when the latch read never answers.

    Given: The production bound of two seconds, shortened for the test, and a hung read.
    When: A live order and a direct operator probe ask for admission.
    Then: Both are refused as unavailable and the read is cancelled each time.
    """
    assert pytest.approx(2.0) == live_halt_admission._ADMISSION_TIMEOUT_SECONDS
    cancelled: list[bool] = []

    async def hung_read(_session: AsyncSession) -> None:
        """Wait forever and record the cancellation."""
        try:
            await asyncio.Event().wait()
        finally:
            cancelled.append(True)

    monkeypatch.setattr(live_halt_admission, "_ADMISSION_TIMEOUT_SECONDS", 0.01)
    monkeypatch.setattr(live_halt_admission, "read_live_halt", hung_read)
    async with asyncio.timeout(30):
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_STATE_UNAVAILABLE):
            await require_live_halt_admission(halt_repo, _SELL)
        with pytest.raises(LiveSubmitRefusalError, match=LIVE_HALT_STATE_UNAVAILABLE):
            await require_live_halt_released(halt_repo)
    assert len(cancelled) == 2


@pytest.mark.parametrize("check", ["notional", "wallet"])
async def test_hung_cap_check_is_refused_at_the_bound_and_named(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch, check: str
) -> None:
    """Refuse a live order when a cap check never answers, and log that it hung.

    Given: A read of the notional cap or of the wallet that never ends.
    When: A live order asks for admission.
    Then: It is refused, and the log says that the time ran out.
    """
    lines: list[str] = []
    sink = logger.add(lines.append, level="WARNING", format="{message}")

    async def hung_read(*_args: object) -> None:
        """Wait forever."""
        await asyncio.Event().wait()

    monkeypatch.setattr(live_notional, "_ADMISSION_TIMEOUT_SECONDS", 0.01)
    monkeypatch.setattr(live_wallet_admission, "_ADMISSION_TIMEOUT_SECONDS", 0.01)
    monkeypatch.setattr(live_notional, "_setting", hung_read)
    monkeypatch.setattr(live_wallet_admission.LiveWalletStore, "open", hung_read)
    monkeypatch.setattr(live_wallet_admission, "command_wallet_terms", lambda _row: None)
    row = cast(TradeCommandInsertRow, {"exchange": "kraken", "wallet_public_id": HALT_WALLET})
    terms = LiveOrderTerms("kraken", HALT_INSTRUMENT, "limit", 1, 1, "sell")
    admit = wallet_command_admission(halt_repo, row)
    assert admit is not None
    try:
        async with asyncio.timeout(30), halt_repo.session() as session:
            with pytest.raises(LiveSubmitRefusalError):
                if check == "wallet":
                    await admit(session)
                else:
                    await require_live_order_notional(halt_repo, terms)
    finally:
        logger.remove(sink)
    assert "TimeoutError" in "".join(lines)


def _live_check_bounds() -> list[float]:
    """Return the bounds of the latch, the notional cap, its exemption, the wallet and the executor."""
    return [
        live_halt_admission._ADMISSION_TIMEOUT_SECONDS,
        live_notional._ADMISSION_TIMEOUT_SECONDS,
        live_cap_exemption._EXEMPTION_TIMEOUT_SECONDS,
        live_wallet_admission._ADMISSION_TIMEOUT_SECONDS,
        executor_base._LIVE_TRADING_MODE_READ_TIMEOUT_S,
    ]


async def test_other_tests_check_live_orders_under_the_relaxed_bounds() -> None:
    """A test that does not check a bound gets the relaxed ones.

    Given: The root conftest's fixture for the checks of a live order.
    When: An unmarked test reads the five bounds.
    Then: Each is the relaxed test bound, so a slow machine can't change an answer.
    """
    assert _live_check_bounds() == [HALT_READ_TEST_BOUND_SECONDS] * 5


@pytest.mark.halt_read_bound
async def test_production_keeps_its_bounds_for_live_orders() -> None:
    """The relaxed bounds exist in tests only.

    Given: A test that opts out of the relaxed bounds.
    When: It reads the five bounds.
    Then: They are the short ones that a live order is checked with.
    """
    assert _live_check_bounds() == [2.0, 5.0, 2.0, 5.0, 2.0]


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
    sibling = halt_order("pending", status=status, quantity=0.5)
    await add_rows(halt_repo, sibling)
    if status == "cancelled":
        await _reserve_sibling(halt_repo, sibling)
    close = replace(_SELL, quantity=1.5)
    refusal = LiveSubmitRefusalError(LIVE_ORDER_NOTIONAL_CAP_EXCEEDED)
    assert await _refusal(halt_repo, close) is None
    await commit_exemption(halt_repo, close, refusal)
    excess = replace(close, quantity=1.51)
    assert await _refusal(halt_repo, excess) == LIVE_HALT_REDUCTION_UNPROVEN
    with pytest.raises(LiveSubmitRefusalError, match=LIVE_CAP_REDUCTION_UNPROVEN):
        await commit_exemption(halt_repo, excess, refusal)


async def test_filled_sibling_crossed_watermark(halt_repo: SQLAlchemyRepository) -> None:
    """Keep the missing fill claimed across projection advances.

    Given: A filled sell whose final execution has not arrived.
    When: Another fill advances the projection past the terminal event.
    Then: The missing execution still blocks a full close.
    """
    await seed_position(halt_repo, 1)
    later = halt_event("later", size=1)
    missing = halt_order("missing", status="filled")
    await add_rows(
        halt_repo,
        missing,
        halt_event("missing", side="sell", event_type="order_terminal", total=1),
        halt_order("later", status="filled", side="buy"),
        later,
    )
    await _reserve_sibling(halt_repo, missing)
    assert await _book_fills(halt_repo, later.shard_key) == 2
    await stop(halt_repo)
    assert await _refusal(halt_repo, replace(_SELL, quantity=2)) == LIVE_HALT_REDUCTION_UNPROVEN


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
    When: The reduction proof judges reduce-only sales of 0.1 and 0.11.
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
    stop_sell = replace(_SELL, exchange="kraken_futures", quantity=0.1, reduce_only=True)
    assert await _proven(halt_repo, stop_sell)
    assert not await _proven(halt_repo, replace(stop_sell, quantity=0.11))


@pytest.mark.parametrize(
    ("asset", "fee", "leverage", "fits"),
    [
        ("BTC", 0.0024, None, "0.0976"),
        ("BTC", 0.0024, 2, "0.0976"),
        ("USD", 0.0024, None, "0.1"),
        ("USD", 0.0024, 2, "0.1"),
        ("BTC", -0.0006, None, "0.1006"),
    ],
)
async def test_partly_filled_sibling_claims_its_full_quantity(
    halt_repo: SQLAlchemyRepository, asset: str, fee: float, leverage: int | None, fits: str
) -> None:
    """Size an exit to the held position minus what the sibling may still sell.

    Given: A long of one and a sale of 0.6 that filled 0.3 with a 0.8 percent fee,
        charged in base or, as with ``oflags=fciq``, in quote, or with a maker
        rebate paid in base.
    When: Sales of the exact free quantity, of 0.4 and just above the free
        quantity arrive at both gates and the cap proof.
    Then: Only sales that fit the held position minus the full 0.6 pass. A
        booked fee is never given back, so unrelated coins cannot fund it, and
        a rebate only adds what it booked.
    """
    await seed_position(halt_repo, 1, leverage=leverage)
    partial = halt_event("sibling", side="sell", size=0.3)
    partial.fee, partial.fee_asset = fee, asset
    sibling = halt_order("sibling", quantity=0.6, status="partially_filled", leverage=leverage)
    await add_rows(halt_repo, sibling, partial)
    booked = await _book_fills(halt_repo, partial.shard_key)
    assert booked == pytest.approx(float(fits) + 0.6)
    await stop(halt_repo)
    exit_sell = replace(_SELL, quantity=float(fits), leverage=leverage, reduce_only=bool(leverage))
    assert await _refusal(halt_repo, exit_sell) is None
    assert await _proven(halt_repo, exit_sell)
    stop_sell = replace(exit_sell, quantity=0.4)
    assert await _refusal(halt_repo, stop_sell) == LIVE_HALT_REDUCTION_UNPROVEN
    over_sale = replace(exit_sell, quantity=float(fits) + 0.001)
    assert await _refusal(halt_repo, over_sale) == LIVE_HALT_REDUCTION_UNPROVEN
    assert not await _proven(halt_repo, over_sale)


@pytest.mark.parametrize("status", ["partially_filled", "filled"])
async def test_redelivered_fill_counts_once(halt_repo: SQLAlchemyRepository, status: str) -> None:
    """Book a redelivered fill once and keep the open reservation's whole claim.

    Given: A sale reservation and two copies of the same fill.
    When: The trader books the fill and another sale asks for admission.
    Then: The fill is booked once and the reservation claims its whole quantity.
    """
    await seed_position(halt_repo, 2)
    first, again = (halt_event("sibling", side="sell", size=0.5) for _ in range(2))
    first.exec_id = again.exec_id = "E1"
    sibling = halt_order("sibling", status=status)
    await add_rows(halt_repo, sibling, first, again)
    await _reserve_sibling(halt_repo, sibling)
    assert await _book_fills(halt_repo, first.shard_key) == pytest.approx(1.5)
    await _project(halt_repo, 1.5, again.id)
    await stop(halt_repo)
    assert await _refusal(halt_repo, replace(_SELL, quantity=0.5)) is None
    assert await _refusal(halt_repo, replace(_SELL, quantity=0.51)) == LIVE_HALT_REDUCTION_UNPROVEN


async def test_unknown_terminal_total_never_expires(halt_repo: SQLAlchemyRepository) -> None:
    """Keep an open reservation's full claim long after a cancel without a total.

    Given: An old cancellation without a reported execution total.
    When: The latch checks a sale against the open reservation.
    Then: The reservation claims just as much as it did before the cancellation.
    """
    await seed_position(halt_repo, 2)
    terminal = halt_event("sibling", side="sell", event_type="order_terminal")
    sibling = halt_order("sibling", status="cancelled", age=timedelta(days=2))
    await add_rows(halt_repo, sibling, terminal)
    await _reserve_sibling(halt_repo, sibling)
    await stop(halt_repo)
    assert await _refusal(halt_repo, _SELL) is None
    assert await _refusal(halt_repo, replace(_SELL, quantity=1.01)) == LIVE_HALT_REDUCTION_UNPROVEN
