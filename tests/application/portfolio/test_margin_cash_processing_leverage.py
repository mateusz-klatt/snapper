"""Exercise a closed trade with leverage through the real Kraken Spot processing path."""

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.margin_cash_processing import MarginCashAssetCatalog
from snapper.application.portfolio.margin_cash_processing import MarginCashProcessingResult
from snapper.application.portfolio.margin_cash_processing import process_margin_cash_receipt
from snapper.application.portfolio.margin_cash_writer import MarginCashCaptureAttempt
from snapper.application.portfolio.margin_cash_writer import prepare_pending_margin_cash_capture
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.margin_cash_pending import append_margin_cash_pending
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Execution
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import Symbol
from snapper.data.models import VenueAccountState
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.venue_ledger_store import VenueLedgerNativePageRead
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from snapper.data.venue_ledger_store import VenueLedgerNativeWindowRead
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance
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


async def _store_fills(run: _Run) -> None:
    """Store a purchase and a sale of the same size, each from its own order with 2x."""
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
        for sequence, (second, refid, side, cost, fee) in enumerate(_FILLS, start=1):
            order, filled_at = str(uuid7()), start + timedelta(seconds=second)
            session.add(
                Order(
                    public_id=order,
                    instrument_public_id=instrument,
                    wallet_public_id=run.scope.wallet_public_id,
                    mode="live",
                    side=side,
                    order_type="limit",
                    price=float(cost) * 100,
                    size=0.01,
                    status="filled",
                    leverage=2,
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
                    scope_sequence=sequence,
                    exec_id=refid,
                    trade_id=str(sequence),
                    side=side,
                    status="filled",
                    price=float(cost) * 100,
                    size=0.01,
                    fee=float(fee),
                    size_decimal="0.0100000000",
                    counter_amount_decimal=cost,
                    fee_decimal=fee,
                    fee_asset="EUR",
                    numeric_provenance="venue_raw",
                    timestamp=filled_at,
                    known_to=KNOWN_TO_MAX,
                    session_id=_SESSION,
                    sequence_id=sequence,
                )
            )


async def _capture(
    session: AsyncSession, run: _Run, attempt: int, second: int, totals: dict[str, str]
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
    watermark = len(_FILLS) if attempt > 1 else 0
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
    run: _Run, receipt: MarginLedgerPass, pending: str, sequence: int
) -> MarginCashProcessingResult:
    """Run the processing with its real sources and its real writer."""
    return await process_margin_cash_receipt(
        run.repository,
        run.scope.wallet_public_id,
        receipt,
        pending_capture_public_id=pending,
        evaluated_at=receipt.observed_at,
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
