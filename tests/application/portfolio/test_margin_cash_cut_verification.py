"""Verify cash cuts from real SQLite account, ledger, and loan observations."""

import hashlib
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import timedelta
from uuid import uuid7

import pytest
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.margin_cash_cut_verification import (
    verify_persisted_margin_cash_cut,
)
from snapper.application.portfolio.margin_cash_writer import MarginCashCaptureAttempt
from snapper.application.portfolio.margin_cash_writer import prepare_pending_margin_cash_capture
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.data.margin_cash_cut_loan_store import MarginCashCreditLine
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaseline
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaselineScope
from snapper.data.margin_cash_loan_baseline import PortfolioMarginCashLoanBaseline
from snapper.data.margin_cash_loan_baseline import append_margin_cash_loan_baseline
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingCapture
from snapper.data.margin_cash_pending import append_margin_cash_pending
from snapper.data.margin_cash_pending import load_margin_cash_pending
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import VenueAccountObservation
from snapper.data.models import VenueAccountState
from snapper.data.models import VenueLedgerCursor
from snapper.data.models import VenueLedgerEntry
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance
from tests.application.portfolio.test_margin_receipt_history import _ORIGIN
from tests.application.portfolio.test_margin_receipt_history import _append
from tests.application.portfolio.test_margin_receipt_history import _trade
from tests.application.portfolio.test_margin_receipt_history import _Window
from tests.data.test_margin_cash_loan_baseline import _RAW_ACCOUNT
from tests.data.test_margin_cash_loan_baseline import _baseline
from tests.data.test_margin_cash_verdict_store import _account_observation
from tests.data.test_margin_cash_verdict_store import _account_state
from tests.data.test_margin_cash_verdict_store import _seed_scope

_ACCOUNT_READ = _ORIGIN + timedelta(seconds=200, microseconds=125_000)
_CAPTURE_START = _ORIGIN + timedelta(seconds=201)
_CAPTURE_END = _ORIGIN + timedelta(seconds=205)
_CUTOFF = 220
_NOW = _ORIGIN + timedelta(seconds=285)
_BALANCE = '{"ZEUR":{"balance":"10.0000","hold_trade":"0.0000"}}'
_TABLES = [
    Base.metadata.tables[model.__tablename__]
    for model in (
        Wallet,
        WalletCredential,
        PortfolioReconciliationMethodConfig,
        VenueAccountObservation,
        VenueAccountState,
        PortfolioMarginCashPendingCapture,
        PortfolioMarginCashLoanBaseline,
        VenueLedgerCursor,
        VenueLedgerEntry,
        VenueLedgerWindowObservation,
    )
]


@dataclass(frozen=True, slots=True)
class _StoredCut:
    """The receipt and identifiers needed to reload one cash cut's evidence."""

    capture_public_id: str
    receipt: MarginLedgerPass
    baseline: MarginCashLoanBaseline


@pytest.fixture
async def session() -> AsyncIterator[AsyncSession]:
    """Create and dispose the actual isolated evidence tables for each test.

    Yields:
        Session backed by an in-memory SQLite database.
    """
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    try:
        async with engine.begin() as conn:
            await conn.exec_driver_sql("PRAGMA foreign_keys = ON")
            await conn.run_sync(Base.metadata.create_all, tables=_TABLES)
        async with AsyncSession(engine) as active:
            yield active
    finally:
        await engine.dispose()


async def _store_pending(
    session: AsyncSession, scope: MarginCashPendingScope, credit: str | None
) -> MarginCashPendingCapture:
    """Record the account attempt, its current state, and the original private replies."""
    authority = _ACCOUNT_READ + timedelta(minutes=5)
    state = _account_state(1, _ACCOUNT_READ, authority, known_to=KNOWN_TO_MAX)
    session.add_all([_account_observation(state), state])
    await session.flush()
    capture = MarginCutCapture(
        wallet_public_id=scope.wallet_public_id,
        scope=NativeLedgerScope(
            scope.account_scope, scope.credential_public_id, scope.credential_timestamp.isoformat()
        ),
        watermark_before=0,
        watermark_after=0,
        started_at=_CAPTURE_START,
        completed_at=_CAPTURE_END,
        balances_json=_BALANCE,
        trade_balance=KrakenTradeBalance("10.00", "10.00", "0", "0", "0", "0", None, credit),
        position_ids=(),
        order_ids=(),
    )
    pending = prepare_pending_margin_cash_capture(
        capture,
        scope,
        MarginCashCaptureAttempt(
            str(uuid7()), state.id, state.public_id, state.current_attempt_observation_id, authority
        ),
    )
    assert await append_margin_cash_pending(session, pending)
    return pending


async def _seed(
    session: AsyncSession,
    *,
    with_baseline: bool = True,
    credit: str | None = None,
    logical_start: int = 0,
) -> _StoredCut:
    """Commit a flat retained account and real native page containing an earlier trade."""
    async with session.begin():
        scope = replace(await _seed_scope(session, _ORIGIN), account_scope=_RAW_ACCOUNT)
        pending = await _store_pending(session, scope, credit)
        baseline = _baseline(
            MarginCashLoanBaselineScope(
                scope.wallet_public_id,
                kraken_spot_loan_account_hash(scope.account_scope),
                scope.credential_public_id,
                scope.credential_timestamp,
            ),
            _ORIGIN + timedelta(seconds=130),
        )
        if with_baseline:
            assert await append_margin_cash_loan_baseline(session, baseline, now=_ACCOUNT_READ)
    native_scope = VenueLedgerNativeScope(
        scope.account_scope, scope.credential_public_id, scope.credential_timestamp
    )
    receipt = await _append(
        session,
        _Window(logical_start, _CUTOFF, (_trade("before-quiet-band", 20),), scope=native_scope),
        wallet=scope.wallet_public_id,
    )
    return _StoredCut(pending.public_id, receipt, baseline)


async def _load_pending(session: AsyncSession, stored: _StoredCut) -> MarginCashPendingCapture:
    """Read the original pending evidence instead of passing the fixture object through."""
    pending = await load_margin_cash_pending(session, stored.capture_public_id)
    assert pending is not None
    return pending


@pytest.mark.parametrize(("credit", "classification"), [(None, "not_reported"), ("0.00", "zero")])
async def test_actual_receipt_covers_quiet_account_and_loan_witnesses(
    session: AsyncSession, credit: str | None, classification: MarginCashCreditLine
) -> None:
    """Certify both independent cash-cut proofs from the durable SQLite evidence.

    Given: One persisted native receipt with a trade before the physical quiet band.
    When: The stored cut is verified after two loan witnesses and the same account read.
    Then: The receipt proves both intervals and the cut names the exact dated loan evidence.
    """
    stored = await _seed(session, credit=credit)
    async with session.begin():
        pending = await _load_pending(session, stored)
        cut = await verify_persisted_margin_cash_cut(
            session, pending, stored.receipt, now=_NOW, pin=True
        )
    assert cut.settled.terminal_receipt_id == stored.receipt.observation_id
    assert cut.settled.cutoff_text == str(stored.receipt.window_end_second)
    assert cut.settled.authoritative_until == pending.authoritative_until
    assert cut.capture.started_at == _CAPTURE_START
    assert cut.loan_history.witness_since == stored.baseline.first_witness.observed_at
    assert cut.loan_history.chain_terminal_ids == (stored.receipt.observation_id,)
    assert [row.venue_ledger_id for row in cut.loan_history.postings] == ["before-quiet-band"]
    assert cut.loan_evidence.cut_public_id == pending.public_id
    assert cut.loan_evidence.baseline_public_id == stored.baseline.public_id
    assert cut.loan_evidence.trade_balance_credit_line == classification
    digest_payload = json.dumps(
        [
            "spot_credit_and_loan_observation",
            stored.baseline.public_id,
            str(stored.receipt.window_end_second),
            stored.receipt.observation_id,
        ],
        separators=(",", ":"),
    ).encode("utf-8")
    assert cut.loan_evidence.native_history_ref == hashlib.sha256(digest_payload).hexdigest()


async def test_missing_native_pages_do_not_certify_an_empty_window(session: AsyncSession) -> None:
    """Require original native page evidence even when the receipt claims success.

    Given: A committed successful receipt whose stored page payload is corrupted.
    When: The verifier attempts to recover the quiet-band proof.
    Then: No cash cut is certified from the empty page list.
    """
    stored = await _seed(session)
    async with session.begin():
        terminal = await session.get(VenueLedgerWindowObservation, stored.receipt.observation_id)
        assert terminal is not None
        payload = json.loads(terminal.pages_json)
        payload["pages"] = []
        terminal.pages_json = json.dumps(payload)
    async with session.begin():
        pending = await _load_pending(session, stored)
        with pytest.raises(RuntimeError, match="malformed_pages_json"):
            await verify_persisted_margin_cash_cut(
                session, pending, stored.receipt, now=_NOW, pin=False
            )


async def test_new_native_cursor_cannot_certify_its_previous_receipt(session: AsyncSession) -> None:
    """Keep the cut bound to the exact receipt that is current at verification.

    Given: A valid terminal receipt followed by a newer committed ledger pass.
    When: The original receipt is supplied for the same retained cash cut.
    Then: The newer durable cursor prevents the old receipt from certifying it.
    """
    stored = await _seed(session)
    await _append(
        session,
        _Window(_CUTOFF, _CUTOFF + 10, scope=stored.receipt.scope),
        stored.receipt,
        wallet=stored.baseline.scope.wallet_public_id,
    )
    async with session.begin():
        pending = await _load_pending(session, stored)
        with pytest.raises(RuntimeError, match="stale_ledger_receipt"):
            await verify_persisted_margin_cash_cut(
                session, pending, stored.receipt, now=_NOW, pin=True
            )


async def test_missing_witness_pair_withholds_cut_after_valid_quiet_band(
    session: AsyncSession,
) -> None:
    """Require a stored loan baseline even if every native receipt checks out.

    Given: A valid retained flat account and real native evidence with no stored witnesses.
    When: The verifier loads the dated loan observations under the cut's exact scope.
    Then: It refuses the cut because witness evidence is missing.
    """
    stored = await _seed(session, with_baseline=False)
    async with session.begin():
        pending = await _load_pending(session, stored)
        with pytest.raises(RuntimeError, match="cash_loan_baseline_missing"):
            await verify_persisted_margin_cash_cut(
                session, pending, stored.receipt, now=_NOW, pin=False
            )


async def test_quiet_receipt_cannot_cover_an_earlier_witness_gap(session: AsyncSession) -> None:
    """Require ledger coverage back to the first witness for a settled cash cut.

    Given: A complete native page that starts after the first witness and covers the quiet band.
    When: The verifier checks the retained account and both dated observations.
    Then: The valid quiet band leaves the earlier gap unproven and the cut is withheld.
    """
    stored = await _seed(session, logical_start=15)
    async with session.begin():
        pending = await _load_pending(session, stored)
        with pytest.raises(RuntimeError, match="witness_history_gap"):
            await verify_persisted_margin_cash_cut(
                session, pending, stored.receipt, now=_NOW, pin=False
            )
