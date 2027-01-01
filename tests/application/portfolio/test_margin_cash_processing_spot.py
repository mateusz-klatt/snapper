"""Exercise a consolidated cash trade through the real Kraken Spot cash certificate."""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch
from uuid import uuid7

from sqlalchemy import select

from snapper.application.portfolio.margin_cash_trade_group_capture import SpotTradeGroupGap
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.data.kraken_spot_trade_group_store import store_spot_trade_group_evidence
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Execution
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import Symbol
from snapper.data.models import VenueAccountState
from snapper.data.venue_ledger_store import VenueLedgerInsertRow
from snapper.infrastructure.exchanges.kraken_spot_consolidation import KrakenSpotTradeGroup
from snapper.infrastructure.exchanges.kraken_spot_consolidation import KrakenSpotTradeMember
from tests.application.portfolio import test_margin_cash_processing_leverage as fixture
from tests.data.test_venue_ledger_repository import _entry

run = fixture.run

_PARTS = (
    (fixture._PARTS[0], 101, "0.00000000004", "0.00000010", "0.0000000004"),
    (fixture._PARTS[1], 102, "0.00100002004", "2.50004995", "0.0100499998"),
)
_LEDGER = (
    (108, fixture._OPEN, "trade", "XETH", "0.0010000200", "0.0000000000", "0.0010000200"),
    (108, fixture._OPEN, "trade", "ZEUR", "-2.5000", "0.0100", "7.4900"),
)


async def _store_cash_fills(run: fixture._Run, filled_at: datetime) -> None:
    """Record the raw taker fills with their common native order, time and distinct IDs."""
    version = {"known_to": KNOWN_TO_MAX, "session_id": fixture._SESSION, "sequence_id": 1}
    symbol, instrument, order = str(uuid7()), str(uuid7()), str(uuid7())
    wallet = run.scope.wallet_public_id
    async with run.repository.session() as session, session.begin():
        session.add_all(
            [
                Symbol(
                    public_id=symbol,
                    native_symbol="ETH-EUR",
                    base="ETH",
                    quote="EUR",
                    created_at=run.origin,
                    timestamp=run.origin,
                    **version,
                ),
                Instrument(
                    public_id=instrument,
                    symbol_public_id=symbol,
                    exchange="kraken",
                    timestamp=run.origin,
                    **version,
                ),
                Order(
                    public_id=order,
                    instrument_public_id=instrument,
                    wallet_public_id=wallet,
                    mode="live",
                    side="buy",
                    order_type="limit",
                    exchange_order_id=fixture._OPEN_ORDER,
                    price=2500,
                    size=0.00100002008,
                    status="filled",
                    leverage=None,
                    created_at=filled_at,
                    timestamp=filled_at,
                    **version,
                ),
            ]
        )
        for sequence, (refid, number, size, cost, fee) in enumerate(_PARTS, 1):
            session.add(
                Execution(
                    public_id=str(uuid7()),
                    order_public_id=order,
                    wallet_public_id=wallet,
                    exchange="kraken",
                    mode="live",
                    scope_sequence=sequence,
                    exec_id=refid,
                    trade_id=str(number),
                    side="buy",
                    status="filled",
                    price=float(Decimal(cost) / Decimal(size)),
                    size=float(size),
                    fee=float(fee),
                    size_decimal=size,
                    counter_amount_decimal=cost,
                    fee_decimal=fee,
                    fee_asset="EUR",
                    numeric_provenance="venue_raw",
                    executed_at=filled_at,
                    liquidity_role="taker",
                    timestamp=filled_at,
                    known_to=KNOWN_TO_MAX,
                    session_id=fixture._SESSION,
                    sequence_id=sequence,
                )
            )


def _spot_entry(ledger_id: str, amount: str, observation_id: str) -> VenueLedgerInsertRow:
    """Build a native cash row using the shared terminal receipt fixture."""
    entry = _entry(ledger_id, amount, observation_id)
    entry["subtype"] = "tradespot"
    return entry


def _proof(time: Decimal) -> KrakenSpotTradeGroup:
    """Supply the venue's exact, unrounded totals and the two native member fills."""
    parts = tuple(
        KrakenSpotTradeMember(
            refid, number, time, Decimal(size), Decimal(cost), Decimal(fee), Decimal(0), None, False
        )
        for refid, number, size, cost, fee in _PARTS
    )
    return KrakenSpotTradeGroup(
        fixture._OPEN_ORDER,
        fixture._OPEN,
        "XETHZEUR",
        "buy",
        time,
        "fixture-position",
        0,
        Decimal("0.00100002008"),
        Decimal("2.50005005"),
        Decimal("0.0100500002"),
        Decimal(0),
        ("L108-0", "L108-1"),
        parts,
    )


async def test_tiny_consolidated_spot_fill_resumes_the_original_cash_cut(run: fixture._Run) -> None:
    """Require positive per-asset group totals while preserving zero-rounded parts.

    Given: Two raw unleveraged fills whose first size, cost and fee each round to zero.
    When: The same terminal receipt is processed before and after the group proof arrives.
    Then: The first attempt preserves the opening and the second certifies each native balance.
    """
    wallet = run.scope.wallet_public_id
    async with run.repository.session() as session, session.begin():
        opening = await fixture._capture(session, run, 1, 90, {"ZEUR": "10", "XETH": "0"})
    first = await fixture._ledger(run, 0, 105, None, ())
    assert (await fixture._process(run, first, opening, 1)).status == "opening_recorded"

    filled_at = run.origin + timedelta(seconds=108, microseconds=250000)
    await _store_cash_fills(run, filled_at)
    async with run.repository.session() as session, session.begin():
        state = await session.get(VenueAccountState, 1)
        assert state is not None
        state.known_to = run.origin + timedelta(seconds=180)
        await session.flush()
        closing = await fixture._capture(
            session, run, 2, 180, {"ZEUR": "7.4900", "XETH": "0.0010000200"}
        )
    with patch.object(fixture, "_entry", side_effect=_spot_entry):
        receipt = await fixture._ledger(run, 105, 195, first.observation_id, _LEDGER)

    before = await fixture._process(run, receipt, closing, 2)
    assert before.status == "incomplete"
    assert before.trade_group_gap == SpotTradeGroupGap(
        run.scope, fixture._OPEN, frozenset({fixture._OPEN_ORDER})
    )
    certificate = select(PortfolioMarginCashCertificate).where(
        PortfolioMarginCashCertificate.closing_cut_public_id == closing
    )
    async with run.repository.live_wallet_writer(wallet) as session:
        head = await get_margin_cash_opening_head(session, wallet)
        assert head is not None and head.opening_cut_public_id == opening
        assert await session.scalar(certificate) is None
        observed_at = receipt.observed_at + timedelta(milliseconds=100)
        trade_time = Decimal(int(filled_at.timestamp())) + Decimal("0.25")
        await store_spot_trade_group_evidence(
            session, run.scope, fixture._OPEN_ORDER, (_proof(trade_time),), observed_at
        )
        await session.commit()

    after = await fixture._process(run, receipt, closing, 2, evaluated_at=observed_at)
    assert after.status == "matched", after.reason
    assert after.trade_group_gap is None
    async with run.repository.session() as session:
        stored = await session.scalar(certificate)
        assert stored is not None and stored.opening_cut_public_id == opening
    (context,) = await run.repository.get_portfolio_reconciliation_read_contexts([wallet])
    view = build_portfolio_reconciliation_view(context, datetime.now(UTC))
    assert (view.evaluation_status, view.is_authoritative) == ("matched", True)
    assert view.anchor_public_id == opening
    assert view.expected == {
        "assets": {"XETH": {"total": "0.0010000200"}, "ZEUR": {"total": "7.4900"}}
    }
    assert view.actual == {
        "assets": {
            "XETH": {"ledger_total": "0.0010000200", "total": "0.0010000200"},
            "ZEUR": {"ledger_total": "7.4900", "total": "7.4900"},
        }
    }
