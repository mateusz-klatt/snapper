"""Exercise a closed trade with leverage through the real Kraken Spot processing path."""

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from uuid import uuid7

import pytest
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio import margin_cash_processing as processing
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.margin_cash_certificate import LocalCashExecutionRow
from snapper.application.portfolio.margin_cash_fallback import MarginCashFallback
from snapper.application.portfolio.margin_cash_fallback import PreservedMarginCashVerdict
from snapper.application.portfolio.margin_cash_fallback import record_margin_cash_fallback
from snapper.application.portfolio.margin_cash_processing import MarginCashAssetCatalog
from snapper.application.portfolio.margin_cash_processing import MarginCashProcessingResult
from snapper.application.portfolio.margin_cash_processing import process_margin_cash_receipt
from snapper.application.portfolio.margin_cash_trade_group_binding import BoundSpotTradeGroups
from snapper.application.portfolio.margin_cash_writer import MarginCashCaptureAttempt
from snapper.application.portfolio.margin_cash_writer import prepare_pending_margin_cash_capture
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.data.kraken_spot_trade_group_store import store_spot_trade_group_evidence
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.margin_cash_pending import append_margin_cash_pending
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Execution
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import Symbol
from snapper.data.models import VenueAccountState
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.venue_ledger_store import VenueLedgerNativePageRead
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from snapper.data.venue_ledger_store import VenueLedgerNativeWindowRead
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance
from snapper.infrastructure.exchanges.kraken_spot_consolidation import KrakenSpotTradeGroup
from snapper.infrastructure.exchanges.kraken_spot_consolidation import KrakenSpotTradeMember
from tests.application.portfolio.test_margin_cash_processing_integration import _baseline
from tests.data.test_margin_cash_verdict_store import _account_observation
from tests.data.test_margin_cash_verdict_store import _account_state
from tests.data.test_margin_cash_verdict_store import _seed_scope
from tests.data.test_venue_ledger_repository import _cursor
from tests.data.test_venue_ledger_repository import _entry

_CODES = {"ZEUR": "EUR", "XETH": "ETH", "EURC": "EURC"}
_CATALOG = MarginCashAssetCatalog(
    native_assets={
        code: {"aclass": "currency", "altname": name, "decimals": decimals, "status": "enabled"}
        for (code, name), decimals in zip(_CODES.items(), (4, 10, 6), strict=True)
    },
    native_pairs={
        "ETH-EUR": {
            "rest_id": "XETHZEUR",
            "aclass_base": "currency",
            "base": "XETH",
            "aclass_quote": "currency",
            "quote": "ZEUR",
        }
    },
    normalized_currency_codes=_CODES,
)
_SESSION = str(uuid7())
_OPEN, _CLOSE = "TAAAAA-AAAAA-AAAAAA", "TBBBBB-BBBBB-BBBBBB"
_PARTS = ("TCCCCC-CCCCC-CCCCCC", "TDDDDD-DDDDD-DDDDDD")
_SPLIT_FEES = ("0.12000", "0.08000")
_OPEN_ORDER = "OAAAAA-AAAAA-AAAAAA"
_FILLS = ((108, _OPEN, "buy", "25.00000", "0.20000"), (118, _CLOSE, "sell", "26.00000", "0.20800"))
_NEWEST_FIRST = (
    (118, _CLOSE, "margin", "ZEUR", "1.0000", "0.2080", "10.7920"),
    (108, _OPEN, "margin", "EURC", "0.000000", "0.200000", "0.000000"),
    (108, _OPEN, "collateralconversion", "XETH", "-0.0000800000", "0.0000000000", "0.0009200000"),
    (108, _OPEN, "collateralconversion", "EURC", "0.200000", "0.000000", "0.200000"),
)
_BEFORE = {"ZEUR": "10.0000", "XETH": "0.0010000000"}
_AFTER = {"ZEUR": "10.7920", "XETH": "0.0009200000", "EURC": "0.000000"}


@dataclass(frozen=True, slots=True)
class _Run:
    """A real repository and a timeline that is recent enough for its write clock."""

    repository: SQLAlchemyRepository
    scope: MarginCashPendingScope
    origin: datetime


@pytest.fixture
async def run(tmp_path: Path) -> AsyncIterator[_Run]:
    """Create an active Kraken account with two looks at its loan page.

    Args:
        tmp_path: Scratch directory for this repository's SQLite database.

    Yields:
        Repository, scope and the start of the timeline.
    """
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'leverage.db'}")
    try:
        await repository.create_all()
        origin = datetime.now(UTC).replace(microsecond=0) - timedelta(seconds=270)
        async with repository.session() as session, session.begin():
            scope = await _seed_scope(session, origin)
            await _baseline(session, scope, origin)
        yield _Run(repository, scope, origin)
    finally:
        await repository.engine.dispose()


async def _store_fills(
    run: _Run, *, split: bool = False, split_fees: tuple[str, str] = _SPLIT_FEES
) -> None:
    """Store a leveraged purchase and sale, optionally splitting the purchase."""
    start = run.origin
    versioned = {"known_to": KNOWN_TO_MAX, "session_id": _SESSION, "sequence_id": 1}
    symbol, instrument = str(uuid7()), str(uuid7())
    async with run.repository.session() as session, session.begin():
        session.add(
            Symbol(
                public_id=symbol,
                native_symbol="ETH-EUR",
                base="ETH",
                quote="EUR",
                created_at=start,
                timestamp=start,
                **versioned,
            )
        )
        session.add(
            Instrument(
                public_id=instrument,
                symbol_public_id=symbol,
                exchange="kraken",
                timestamp=start,
                **versioned,
            )
        )
        sequence = 0
        for second, refid, side, cost, fee in _FILLS:
            order, filled_at = str(uuid7()), start + timedelta(seconds=second)
            session.add(
                Order(
                    public_id=order,
                    instrument_public_id=instrument,
                    wallet_public_id=run.scope.wallet_public_id,
                    mode="live",
                    side=side,
                    order_type="limit",
                    exchange_order_id=_OPEN_ORDER if refid == _OPEN else "OBBBBB-BBBBB-BBBBBB",
                    price=float(cost) * 100,
                    size=0.01,
                    status="filled",
                    leverage=2,
                    created_at=filled_at,
                    timestamp=filled_at,
                    **versioned,
                )
            )
            fills = (
                [
                    (_PARTS[0], "0.006", "15.00000", split_fees[0]),
                    (_PARTS[1], "0.004", "10.00000", split_fees[1]),
                ]
                if split and refid == _OPEN
                else [(refid, "0.0100000000", cost, fee)]
            )
            for fill_id, size, fill_cost, fill_fee in fills:
                sequence += 1
                session.add(
                    Execution(
                        public_id=str(uuid7()),
                        order_public_id=order,
                        wallet_public_id=run.scope.wallet_public_id,
                        exchange="kraken",
                        mode="live",
                        scope_sequence=sequence,
                        exec_id=fill_id,
                        trade_id=str(10 + sequence if fill_id in _PARTS else sequence),
                        executed_at=filled_at.replace(microsecond=250000),
                        side=side,
                        status="filled",
                        price=float(cost) * 100,
                        size=float(size),
                        fee=float(fill_fee),
                        size_decimal=size,
                        counter_amount_decimal=fill_cost,
                        fee_decimal=fill_fee,
                        fee_asset="EUR",
                        numeric_provenance="venue_raw",
                        timestamp=filled_at,
                        known_to=KNOWN_TO_MAX,
                        session_id=_SESSION,
                        sequence_id=sequence,
                    )
                )


async def _capture(
    session: AsyncSession,
    run: _Run,
    attempt: int,
    second: int,
    totals: dict[str, str],
) -> str:
    """Store one reading of the account and the capture that belongs to it."""
    read_at, scope = run.origin + timedelta(seconds=second), run.scope
    account = _account_state(
        attempt, read_at, read_at + timedelta(minutes=5), known_to=KNOWN_TO_MAX
    )
    account.balances_json = json.dumps(
        [
            {
                "currency": _CODES[code],
                "total": float(total),
                "free": float(total),
                "used": 0.0,
                "total_decimal": total,
            }
            for code, total in totals.items()
        ]
    )
    session.add_all([_account_observation(account), account])
    await session.flush()
    watermark = await session.scalar(
        select(func.count())
        .select_from(Execution)
        .where(Execution.wallet_public_id == scope.wallet_public_id)
    )
    assert isinstance(watermark, int)
    capture = MarginCutCapture(
        wallet_public_id=scope.wallet_public_id,
        scope=NativeLedgerScope(
            scope.account_scope,
            scope.credential_public_id,
            scope.credential_timestamp.isoformat(),
        ),
        watermark_before=watermark,
        watermark_after=watermark,
        started_at=read_at + timedelta(seconds=1),
        completed_at=read_at + timedelta(seconds=5),
        balances_json=json.dumps(
            {code: {"balance": total, "hold_trade": "0"} for code, total in totals.items()}
        ),
        trade_balance=KrakenTradeBalance("10", "10", "0", "0", "0", "0", None, "0.00"),
        position_ids=(),
        order_ids=(),
    )
    pending = prepare_pending_margin_cash_capture(
        capture,
        scope,
        MarginCashCaptureAttempt(
            str(uuid7()),
            account.id,
            account.public_id,
            account.current_attempt_observation_id,
            read_at + timedelta(minutes=5),
        ),
    )
    assert await append_margin_cash_pending(session, pending)
    return pending.public_id


async def _ledger(
    run: _Run, start: int, end: int, prior: str | None, rows: tuple[tuple[int | str, ...], ...]
) -> MarginLedgerPass:
    """Store one complete reading of Kraken's ledger."""
    origin, terminal = int(run.origin.timestamp()), str(uuid7())
    native = VenueLedgerNativeScope(
        run.scope.account_scope, run.scope.credential_public_id, run.scope.credential_timestamp
    )
    started = run.origin + timedelta(seconds=end + 61)
    done = started + timedelta(milliseconds=110)
    entries = tuple(
        _entry(f"L{second}-{number}", str(amount), terminal)
        | {
            "wallet_public_id": run.scope.wallet_public_id,
            "ledger_time_text": f"{origin + int(second)}.25",
            "observed_at": done,
            "refid": str(refid),
            "ledger_type": str(kind),
            "subtype": "tradespot" if kind == "trade" else "",
            "asset": str(asset),
            "fee_text": str(fee),
            "balance_text": str(balance),
        }
        for number, (second, refid, kind, asset, amount, fee, balance) in enumerate(rows)
    )
    window = VenueLedgerNativeWindowRead(
        start_second=origin + start - 1,
        end_second=origin + end,
        logical_start_second=origin + start,
        completed_at=done,
        scope=native,
        resume_token=None,
        next_token=None,
        pages=(VenueLedgerNativePageRead(None, None, entries, started, done),),
        expected_previous_observation_id=prior,
    )
    cursor = replace(
        _cursor(second=origin + end, as_of=run.origin, session_id=_SESSION),
        wallet_public_id=run.scope.wallet_public_id,
        boundary_watermark=0,
        reported_count=None,
        ingested_count=len(entries),
        pass_started_at=started,
        observed_at=done,
        observation_id=terminal,
        trade_balance_json=None,
        trade_balance_observed_at=None,
        window_read=window,
    )
    assert await run.repository.commit_venue_ledger_pass(entries, cursor) == len(entries)
    return MarginLedgerPass(terminal, native, origin + end, None, started, done)


async def _process(
    run: _Run,
    receipt: MarginLedgerPass,
    pending: str,
    sequence: int,
    *,
    evaluated_at: datetime | None = None,
) -> MarginCashProcessingResult:
    """Run the processing with its real sources and its real writer."""
    return await process_margin_cash_receipt(
        run.repository,
        run.scope.wallet_public_id,
        receipt,
        pending_capture_public_id=pending,
        evaluated_at=evaluated_at or receipt.observed_at,
        evaluation_session_id=_SESSION,
        evaluation_sequence_id=sequence,
        asset_catalog=_CATALOG,
    )


@pytest.mark.parametrize(("euros", "status"), [("10.7920", "matched"), ("10.7921", "mismatched")])
async def test_a_trade_with_leverage_reaches_the_accounts_page(
    run: _Run, euros: str, status: str
) -> None:
    """The stored fills, Kraken's ledger and both balances have to agree.

    Given: A purchase paid with the coin and a sale paid in euros, both with 2x and stored
        with their orders, between two readings of the account.
    When: Both readings are processed.
    Then: The page shows the exact amounts of all three assets, and one missing unit of the
        last decimal is a mismatch.
    """
    async with run.repository.session() as session, session.begin():
        opening = await _capture(session, run, 1, 90, _BEFORE)
    first = await _ledger(run, 0, 105, None, ())
    assert (await _process(run, first, opening, 1)).status == "opening_recorded"
    await _store_fills(run)
    async with run.repository.session() as session, session.begin():
        state = await session.get(VenueAccountState, 1)
        assert state is not None
        state.known_to = run.origin + timedelta(seconds=180)
        await session.flush()
        closing = await _capture(session, run, 2, 180, _AFTER | {"ZEUR": euros})
    second = await _ledger(run, 105, 195, first.observation_id, _NEWEST_FIRST)
    result = await _process(run, second, closing, 2)
    assert result.status == status, result.reason
    (context,) = await run.repository.get_portfolio_reconciliation_read_contexts(
        [run.scope.wallet_public_id]
    )
    view = build_portfolio_reconciliation_view(context, datetime.now(UTC))
    assert (view.evaluation_status, view.is_authoritative) == (status, True)
    assert view.expected == {
        "assets": {
            "EURC": {"total": "0.000000"},
            "XETH": {"total": "0.0009200000"},
            "ZEUR": {"total": "10.7920"},
        }
    }


@pytest.mark.parametrize("evidence", ["stable", "changed", "out_of_window", "ambiguous_fee"])
async def test_consolidated_margin_fills_reconcile_from_the_original_cut(
    run: _Run, evidence: str
) -> None:
    """Repair a failed comparison when Kraken proves the aggregate membership.

    Given: Two raw opening fills and one ledger group, followed by a regular leveraged close.
    When: Native membership is retained and independently checked against the ledger.
    Then: The match requires valid and stable evidence with one provable fee treatment.
    """
    async with run.repository.session() as session, session.begin():
        opening = await _capture(session, run, 1, 90, _BEFORE)
    first = await _ledger(run, 0, 105, None, ())
    assert (await _process(run, first, opening, 1)).status == "opening_recorded"
    split_fees = ("0.1200005", "0.0799995") if evidence == "ambiguous_fee" else _SPLIT_FEES
    await _store_fills(run, split=True, split_fees=split_fees)
    async with run.repository.session() as session, session.begin():
        state = await session.get(VenueAccountState, 1)
        assert state is not None
        state.known_to = run.origin + timedelta(seconds=180)
        await session.flush()
        closing = await _capture(session, run, 2, 180, _AFTER)
    second = await _ledger(run, 105, 195, first.observation_id, _NEWEST_FIRST)
    before = await _process(run, second, closing, 2)
    assert (before.status, before.reason) == ("incomplete", "unattributed_trade_legs")
    assert before.trade_group_gap is not None
    assert before.trade_group_gap.aggregate_refid == _OPEN
    assert before.trade_group_gap.candidate_order_ids == frozenset({_OPEN_ORDER})

    trade_time = Decimal(int(run.origin.timestamp()) + 108) + Decimal("0.25")
    if evidence == "out_of_window":
        trade_time += Decimal(200)
    proof = KrakenSpotTradeGroup(
        _OPEN_ORDER,
        _OPEN,
        "XETHZEUR",
        "buy",
        trade_time,
        "fixture-position",
        2,
        Decimal("0.010"),
        Decimal("25.00000"),
        Decimal("0.20000"),
        Decimal("12.50"),
        ("L108-1", "L108-2", "L108-3"),
        (
            KrakenSpotTradeMember(
                _PARTS[0],
                11,
                trade_time,
                Decimal("0.006"),
                Decimal("15"),
                Decimal(split_fees[0]),
                Decimal("7.50"),
                Decimal("2500"),
                False,
            ),
            KrakenSpotTradeMember(
                _PARTS[1],
                12,
                trade_time,
                Decimal("0.004"),
                Decimal("10"),
                Decimal(split_fees[1]),
                Decimal("5.00"),
                Decimal("2500"),
                False,
            ),
        ),
    )
    observed_at = second.observed_at + timedelta(milliseconds=100)
    for _ in range(2):
        async with run.repository.session() as session, session.begin():
            await store_spot_trade_group_evidence(
                session, run.scope, _OPEN_ORDER, (proof,), observed_at
            )

    reads = 0
    read_groups = processing._trade_groups

    async def verify(
        session: AsyncSession,
        request: processing._Processing,
        scope: MarginCashPendingScope,
        executions: tuple[LocalCashExecutionRow, ...],
        window: processing._TradeGroupWindow,
    ) -> BoundSpotTradeGroups:
        """Simulate a different retained proof when the pinned writer rereads it."""
        nonlocal reads
        reads += 1
        bound = await read_groups(session, request, scope, executions, window)
        if reads > 1 and evidence == "changed":
            return replace(bound, source_digest="changed")
        return bound

    with patch.object(processing, "_trade_groups", side_effect=verify):
        after = await _process(run, second, closing, 2, evaluated_at=observed_at)
    async with run.repository.session() as session:
        certificate = await session.scalar(
            select(PortfolioMarginCashCertificate).where(
                PortfolioMarginCashCertificate.closing_cut_public_id == closing
            )
        )
    if evidence == "stable":
        assert after.status == "matched", after.reason
        assert after.evaluation is not None
        assert certificate is not None and certificate.opening_cut_public_id == opening
    else:
        expected = (
            "rounding_unproven"
            if evidence == "ambiguous_fee"
            else "invalid_consolidated_trade_evidence"
        )
        assert (after.status, after.reason) == ("incomplete", expected)
        assert after.trade_group_gap is None
        assert certificate is None


_AMBIGUOUS_SPLIT_FEES = ("0.1200005", "0.0799995")
_AFTER_SPOT_SINGLE = {"ZEUR": "7.5000", "XETH": "0.0020000000"}
_SPOT_SINGLE_ROWS = (
    (108, _OPEN, "trade", "ZEUR", "-2.5000", "0.0000", "7.5000"),
    (108, _OPEN, "trade", "XETH", "0.0010000000", "0.0000000000", "0.0020000000"),
)


def _group_proof(origin_second: int, split_fees: tuple[str, str]) -> KrakenSpotTradeGroup:
    """Build complete native membership proof for the split leveraged purchase."""
    trade_time = Decimal(origin_second + 108) + Decimal("0.25")
    members = tuple(
        KrakenSpotTradeMember(
            _PARTS[index],
            11 + index,
            trade_time,
            Decimal(size),
            Decimal(cost),
            Decimal(fee),
            Decimal(margin),
            Decimal("2500"),
            False,
        )
        for index, (size, cost, fee, margin) in enumerate(
            (
                ("0.006", "15", split_fees[0], "7.50"),
                ("0.004", "10", split_fees[1], "5.00"),
            )
        )
    )
    return KrakenSpotTradeGroup(
        _OPEN_ORDER,
        _OPEN,
        "XETHZEUR",
        "buy",
        trade_time,
        "fixture-position",
        2,
        Decimal("0.010"),
        Decimal("25.00000"),
        Decimal("0.20000"),
        Decimal("12.50"),
        ("L108-1", "L108-2", "L108-3"),
        members,
    )


async def _expire_state(run: _Run, attempt: int, second: int) -> None:
    """Close an earlier account row before capturing a newer reading."""
    async with run.repository.session() as session, session.begin():
        state = await session.get(VenueAccountState, attempt)
        assert state is not None
        state.known_to = run.origin + timedelta(seconds=second)


async def _record_rounding_fallback(run: _Run, attempt: int, evaluated_at: datetime) -> None:
    """Persist the incomplete rounding_unproven verdict for the refused poll."""
    async with run.repository.session() as session:
        state = await session.get(VenueAccountState, attempt)
        assert state is not None
    stored = await record_margin_cash_fallback(
        run.repository,
        MarginCashFallback(
            run.scope.wallet_public_id,
            state.id,
            state.session_id,
            state.sequence_id,
            run.scope.method_config_public_id,
            run.scope.method_config_revision_id,
            "rounding_unproven",
        ),
        evaluated_at,
    )
    assert stored is not None and not isinstance(stored, PreservedMarginCashVerdict)


async def _store_single_spot_fill(run: _Run, cost: str) -> None:
    """Store one unleveraged ETH-EUR purchase whose quote cost carries an extra digit."""
    filled_at = run.origin + timedelta(seconds=108)
    versioned = {"known_to": KNOWN_TO_MAX, "session_id": _SESSION, "sequence_id": 1}
    symbol, instrument, order = str(uuid7()), str(uuid7()), str(uuid7())
    async with run.repository.session() as session, session.begin():
        session.add(
            Symbol(
                public_id=symbol,
                native_symbol="ETH-EUR",
                base="ETH",
                quote="EUR",
                created_at=run.origin,
                timestamp=run.origin,
                **versioned,
            )
        )
        session.add(
            Instrument(
                public_id=instrument,
                symbol_public_id=symbol,
                exchange="kraken",
                timestamp=run.origin,
                **versioned,
            )
        )
        session.add(
            Order(
                public_id=order,
                instrument_public_id=instrument,
                wallet_public_id=run.scope.wallet_public_id,
                mode="live",
                side="buy",
                order_type="limit",
                exchange_order_id=_OPEN_ORDER,
                price=2500.05,
                size=0.001,
                status="filled",
                leverage=None,
                created_at=filled_at,
                timestamp=filled_at,
                **versioned,
            )
        )
        session.add(
            Execution(
                public_id=str(uuid7()),
                order_public_id=order,
                wallet_public_id=run.scope.wallet_public_id,
                exchange="kraken",
                mode="live",
                scope_sequence=1,
                exec_id=_OPEN,
                trade_id="1",
                executed_at=filled_at.replace(microsecond=250000),
                side="buy",
                status="filled",
                price=2500.05,
                size=0.001,
                fee=0.0,
                size_decimal="0.0010000000",
                counter_amount_decimal=cost,
                fee_decimal="0.00000",
                fee_asset="EUR",
                numeric_provenance="venue_raw",
                timestamp=filled_at,
                **versioned,
            )
        )


async def _assert_reopen_state(
    run: _Run, refused_cut: str, expected_head: str, status: str
) -> None:
    """Confirm the refused interval stays recorded and the opening head updates only on reopen."""
    async with run.repository.session() as session:
        assert await session.get(PortfolioMarginCashCut, refused_cut) is None
        observation = await session.scalar(
            select(PortfolioReconciliationObservation).where(
                PortfolioReconciliationObservation.error == "rounding_unproven"
            )
        )
        assert observation is not None and observation.evaluation_status == "incomplete"
        head = await get_margin_cash_opening_head(session, run.scope.wallet_public_id)
        assert head is not None
        assert head.opening_cut_public_id == expected_head
        if status == "opening_recorded":
            cut = await session.get(PortfolioMarginCashCut, expected_head)
            assert cut is not None and cut.is_opening


@pytest.mark.parametrize(("first_look", "status"), [(119, "opening_recorded"), (112, "incomplete")])
async def test_ambiguous_margin_group_fee_rounding_reopens_after_last_trade(
    run: _Run, first_look: int, status: str
) -> None:
    """Allow a new opening after a leveraged group's fee rounding cannot be proven.

    Given: A split leveraged purchase whose per-part and summed fees round differently,
        followed by a leveraged sale and the stored rounding_unproven refusal.
    When: Two new loan-page looks start before or after the last trade in the refused window.
    Then: Only looks starting after the last trade record a new opening while keeping the
        refused interval recorded as refused.
    """
    async with run.repository.session() as session, session.begin():
        opening = await _capture(session, run, 1, 90, _BEFORE)
    first = await _ledger(run, 0, 105, None, ())
    assert (await _process(run, first, opening, 1)).status == "opening_recorded"
    await _store_fills(run, split=True, split_fees=_AMBIGUOUS_SPLIT_FEES)
    await _expire_state(run, 1, 180)
    async with run.repository.session() as session, session.begin():
        closing = await _capture(session, run, 2, 180, _AFTER)
    second = await _ledger(run, 105, 195, first.observation_id, _NEWEST_FIRST)
    async with run.repository.session() as session, session.begin():
        await store_spot_trade_group_evidence(
            session,
            run.scope,
            _OPEN_ORDER,
            (_group_proof(int(run.origin.timestamp()), _AMBIGUOUS_SPLIT_FEES),),
            second.observed_at,
        )
    refused_at = second.observed_at + timedelta(milliseconds=100)
    refused = await _process(run, second, closing, 2, evaluated_at=refused_at)
    assert (refused.status, refused.reason) == ("incomplete", "rounding_unproven")
    await _record_rounding_fallback(run, 2, refused_at)
    async with run.repository.session() as session, session.begin():
        await _baseline(session, run.scope, run.origin + timedelta(seconds=first_look - 10))
    await _expire_state(run, 2, 196)
    async with run.repository.session() as session, session.begin():
        third = await _capture(session, run, 3, 196, _AFTER)
    last = await _ledger(run, 130, 205, second.observation_id, ())
    result = await _process(run, last, third, 3)
    expected = (status, None) if status == "opening_recorded" else (status, "rounding_unproven")
    assert (result.status, result.reason) == expected
    await _assert_reopen_state(
        run, closing, third if status == "opening_recorded" else opening, status
    )


@pytest.mark.parametrize(
    ("first_look", "status"),
    [(109, "opening_recorded"), (108, "opening_recorded"), (90, "incomplete")],
)
async def test_single_fill_rounding_unproven_reopens_after_fill(
    run: _Run, first_look: int, status: str
) -> None:
    """Allow a new opening after a single plain Spot fill triggers rounding_unproven.

    Given: One unleveraged Spot purchase whose ledger debit matches only a rounding rule other
        than half-up, with that refusal stored durably.
    When: Two new loan-page looks start after the fill, just before the matching plain Spot
        fill (still after the previous cutoff), or on the previous opening cutoff.
    Then: Both pairs after the previous cutoff record a new opening because the plain Spot
        fill carries matching opposing legs, while looks on the previous cutoff stay refused.
    """
    async with run.repository.session() as session, session.begin():
        opening = await _capture(session, run, 1, 90, _BEFORE)
    first = await _ledger(run, 0, 105, None, ())
    assert (await _process(run, first, opening, 1)).status == "opening_recorded"
    await _store_single_spot_fill(run, "2.50005")
    await _expire_state(run, 1, 180)
    async with run.repository.session() as session, session.begin():
        closing = await _capture(session, run, 2, 180, _AFTER_SPOT_SINGLE)
    second = await _ledger(run, 105, 195, first.observation_id, _SPOT_SINGLE_ROWS)
    refused_at = second.observed_at + timedelta(milliseconds=100)
    refused = await _process(run, second, closing, 2, evaluated_at=refused_at)
    assert (refused.status, refused.reason) == ("incomplete", "rounding_unproven")
    await _record_rounding_fallback(run, 2, refused_at)
    async with run.repository.session() as session, session.begin():
        await _baseline(session, run.scope, run.origin + timedelta(seconds=first_look - 10))
    await _expire_state(run, 2, 196)
    async with run.repository.session() as session, session.begin():
        third = await _capture(session, run, 3, 196, _AFTER_SPOT_SINGLE)
    last = await _ledger(run, 130, 205, second.observation_id, ())
    result = await _process(run, last, third, 3)
    expected = (status, None) if status == "opening_recorded" else (status, "rounding_unproven")
    assert (result.status, result.reason) == expected
    await _assert_reopen_state(
        run, closing, third if status == "opening_recorded" else opening, status
    )
