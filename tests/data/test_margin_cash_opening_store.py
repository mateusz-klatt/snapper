"""Tests for the immutable wallet-scoped Kraken cash opening generation chain."""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from typing import TypedDict
from typing import Unpack
from unittest.mock import AsyncMock
from unittest.mock import Mock
from uuid import uuid7

import pytest
import sqlalchemy as sa
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import event
from sqlalchemy.dialects import postgresql
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.data import margin_cash_opening_store
from snapper.data.margin_cash_cut_loan_store import MarginCashCutLoanEvidence
from snapper.data.margin_cash_cut_loan_store import PortfolioMarginCashCutLoanEvidence
from snapper.data.margin_cash_cut_loan_store import append_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaselineScope
from snapper.data.margin_cash_loan_baseline import PortfolioMarginCashLoanBaseline
from snapper.data.margin_cash_loan_baseline import append_margin_cash_loan_baseline
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash
from snapper.data.margin_cash_opening_store import MarginCashOpeningConflictError
from snapper.data.margin_cash_opening_store import MarginCashOpeningScope
from snapper.data.margin_cash_opening_store import MarginCashOpeningTransition
from snapper.data.margin_cash_opening_store import PortfolioMarginCashOpeningTransition
from snapper.data.margin_cash_opening_store import advance_margin_cash_matched_checkpoint
from snapper.data.margin_cash_opening_store import advance_margin_cash_opening
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.margin_cash_opening_store import install_margin_cash_opening_transition_guards
from snapper.data.margin_cash_opening_store import load_margin_cash_opening_promotion
from snapper.data.margin_cash_opening_store import margin_cash_checkpoint_sources_are_current
from snapper.data.margin_cash_opening_store import verified_margin_cash_checkpoint_sources
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingCapture
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import ExecutionAnnulment
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import VenueLedgerEntry
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.venue_ledger_store import ledger_entry_insert
from tests.data.test_margin_cash_loan_baseline import _RAW_ACCOUNT
from tests.data.test_margin_cash_loan_baseline import _baseline
from tests.data.test_margin_cash_native_authority import _posting
from tests.data.test_margin_cash_native_authority import _receipt
from tests.data.test_margin_cash_pending import sqlite_legacy_cash_writer_layout

_NOW = datetime(2026, 12, 29, 0, 0, tzinfo=UTC)
_CHECKPOINT_START = _NOW - timedelta(hours=7)
_CHECKPOINT_START_SECOND = int(_CHECKPOINT_START.timestamp())
_TABLES = (
    PortfolioReconciliationMethodConfig.__table__,
    VenueLedgerWindowObservation.__table__,
    PortfolioMarginCashCut.__table__,
    PortfolioMarginCashCertificate.__table__,
    PortfolioMarginCashOpeningTransition.__table__,
    PortfolioReconciliationObservation.__table__,
    PortfolioReconciliationState.__table__,
    PortfolioMarginCashLoanBaseline.__table__,
    PortfolioMarginCashCutLoanEvidence.__table__,
    ExecutionAnnulment.__table__,
    VenueLedgerEntry.__table__,
)


class _CutOptions(TypedDict, total=False):
    """Fixture cut role and the expected recorded generation of a closing cut."""

    is_opening: bool
    predecessor: PortfolioMarginCashCut
    wire_start: int
    watermark: int


@pytest.fixture
async def session(tmp_path: Path) -> AsyncIterator[AsyncSession]:
    """Build the real opening evidence tables in an isolated SQLite database.

    Args:
        tmp_path: Scratch path owned by this test.

    Yields:
        A disposable SQLAlchemy session for opening operations.
    """
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'margin-opening.db'}")
    try:
        async with engine.begin() as conn:
            await conn.exec_driver_sql("PRAGMA foreign_keys = ON")
            await conn.run_sync(lambda sync: Base.metadata.create_all(sync, tables=_TABLES))
        async with AsyncSession(engine) as active:
            yield active
    finally:
        await engine.dispose()


async def _method(
    session: AsyncSession, existing: MarginCashOpeningScope | None = None
) -> MarginCashOpeningScope:
    """Create one active margin method or a later immutable revision of that method."""
    if existing is not None:
        previous = await session.get(
            PortfolioReconciliationMethodConfig, existing.method_config_revision_id
        )
        assert previous is not None
        previous.known_to = _NOW
        await session.flush()
    model = PortfolioReconciliationMethodConfig(
        wallet_public_id=existing.wallet_public_id if existing is not None else str(uuid7()),
        exchange="kraken",
        mode="live",
        method="margin_ledger_replay",
        public_id=existing.method_config_public_id if existing is not None else str(uuid7()),
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=_NOW if existing is not None else _NOW - timedelta(days=1),
        known_to=KNOWN_TO_MAX,
    )
    session.add(model)
    await session.flush()
    return MarginCashOpeningScope(model.wallet_public_id, model.public_id, model.id)


async def _cut(
    session: AsyncSession,
    scope: MarginCashOpeningScope,
    observation: int,
    cutoff: str,
    **options: Unpack[_CutOptions],
) -> PortfolioMarginCashCut:
    """Persist real receipt-linked immutable cash cut evidence for transition tests."""
    receipt = VenueLedgerWindowObservation(
        observation_id=str(uuid7()),
        wallet_public_id=scope.wallet_public_id,
        exchange=scope.exchange,
        mode=scope.mode,
        window_start=options.get("wire_start", 0),
        window_end=1_900_000_000,
        first_offset=0,
        next_offset=0,
        received_count=0,
        started_at=_NOW,
        completed_at=_NOW,
        pages_json="[]",
    )
    session.add(receipt)
    await session.flush()
    predecessor = options.get("predecessor")
    cut_id = str(uuid7())
    credential_id = predecessor.credential_public_id if predecessor is not None else str(uuid7())
    watermark = options.get("watermark", 0)
    cut = PortfolioMarginCashCut(
        public_id=cut_id,
        wallet_public_id=scope.wallet_public_id,
        exchange=scope.exchange,
        mode=scope.mode,
        method_config_public_id=scope.method_config_public_id,
        method_config_revision_id=scope.method_config_revision_id,
        opening_generation_public_id=predecessor.public_id if predecessor is not None else cut_id,
        account_scope=_RAW_ACCOUNT,
        credential_public_id=credential_id,
        credential_timestamp=_NOW - timedelta(days=1),
        venue_account_state_public_id=str(uuid7()),
        venue_account_observation_id=observation,
        terminal_receipt_id=receipt.observation_id,
        cutoff_text=cutoff,
        source_watermark=watermark,
        source_chain_tip=("b" if watermark else "a") * 64,
        balances_json='{"ZEUR":"10.0000"}',
        is_opening=options.get("is_opening", True),
    )
    session.add(cut)
    await session.flush()
    return cut


async def _link_initial_witnesses(
    session: AsyncSession, opening: PortfolioMarginCashCut
) -> datetime:
    """Record the original dated link with evidence beginning before the primary wire start."""
    baseline = _baseline(
        MarginCashLoanBaselineScope(
            opening.wallet_public_id,
            kraken_spot_loan_account_hash(opening.account_scope),
            opening.credential_public_id,
            opening.credential_timestamp,
        ),
        _CHECKPOINT_START - timedelta(seconds=70, microseconds=125_000),
    )
    assert await append_margin_cash_loan_baseline(session, baseline, now=_NOW)
    await append_margin_cash_cut_loan_evidence(
        session, MarginCashCutLoanEvidence(opening.public_id, baseline.public_id, "a" * 64, "zero")
    )
    return baseline.first_witness.observed_at


async def _checkpoint_certificate(
    session: AsyncSession,
    opening: PortfolioMarginCashCut,
    closing: PortfolioMarginCashCut,
    *,
    status: str = "matched",
) -> PortfolioMarginCashCertificate:
    """Write the scoped certificate supplied by the already validated writer transaction."""
    certificate = PortfolioMarginCashCertificate(
        public_id=str(uuid7()),
        opening_cut_public_id=opening.public_id,
        closing_cut_public_id=closing.public_id,
        method_config_public_id=opening.method_config_public_id,
        native_manifest_ref="exact-test-checkpoint-manifest",
        evaluation_status=status,
        authoritative_until=_NOW,
    )
    session.add(certificate)
    await session.flush()
    return certificate


async def _activate_match(
    session: AsyncSession,
    certificate: PortfolioMarginCashCertificate,
    closing: PortfolioMarginCashCut,
) -> None:
    """Project a matched observation as the just-written active reconciliation state."""
    evidence = {
        "wallet_public_id": closing.wallet_public_id,
        "exchange": closing.exchange,
        "mode": closing.mode,
        "method": "margin_ledger_replay",
        "anchor_public_id": certificate.opening_cut_public_id,
        "venue_account_state_public_id": closing.venue_account_state_public_id,
        "venue_account_observation_id": closing.venue_account_observation_id,
        "source_watermark_kind": "scope_sequence",
        "source_watermark": closing.source_watermark,
        "source_chain_tip": closing.source_chain_tip,
        "expected_json": "{}",
        "actual_json": "{}",
        "difference_json": "{}",
        "tolerance_json": "{}",
        "session_id": str(uuid7()),
        "sequence_id": 1,
        "timestamp": _NOW,
        "known_to": KNOWN_TO_MAX,
    }
    observation = PortfolioReconciliationObservation(
        **evidence,
        evaluation_status="matched",
        resulting_full_mismatch_count=0,
        margin_certificate_public_id=certificate.public_id,
        account_authoritative_until=certificate.authoritative_until,
    )
    session.add(observation)
    await session.flush()
    session.add(
        PortfolioReconciliationState(
            **evidence,
            current_evaluation_status="matched",
            current_observation_id=observation.id,
            detail_source_observation_id=observation.id,
            last_full_observation_id=observation.id,
            last_full_outcome="matched",
            consecutive_full_mismatches=0,
            reconciled_at=_NOW,
            authoritative_until=certificate.authoritative_until,
        )
    )
    await session.flush()


@pytest.mark.parametrize("span", [21_599, 21_600])
async def test_checkpoint_promotes_the_exact_immutable_matched_cut(
    session: AsyncSession, span: int
) -> None:
    """Advance only at the exact six-hour cut boundary.

    Given: The active opening and a matched comparison with a known native cutoff.
    When: The locked writer asks for a checkpoint immediately below or at six hours.
    Then: The transition reuses the exact closing cut and leaves its evidence unchanged.
    """
    async with session.begin():
        scope = await _method(session)
        opening = await _cut(session, scope, 1, str(_CHECKPOINT_START_SECOND))
        await _link_initial_witnesses(session, opening)
        closing = await _cut(
            session,
            scope,
            2,
            str(_CHECKPOINT_START_SECOND + span),
            is_opening=False,
            predecessor=opening,
        )
        root = await advance_margin_cash_opening(
            session,
            scope,
            opening_cut_public_id=opening.public_id,
            expected_previous_opening_cut_public_id=None,
        )
        certificate = await _checkpoint_certificate(session, opening, closing)
        assert await load_margin_cash_opening_promotion(session, opening) is None
        assert await load_margin_cash_opening_promotion(session, closing) is None
        assert not await margin_cash_checkpoint_sources_are_current(session, closing)
        if span == 21_600:
            with pytest.raises(MarginCashOpeningConflictError, match="no longer current"):
                await advance_margin_cash_matched_checkpoint(
                    session, scope, certificate_public_id=certificate.public_id, now=_NOW
                )
        await _activate_match(session, certificate, closing)
        rolled = await advance_margin_cash_matched_checkpoint(
            session, scope, certificate_public_id=certificate.public_id, now=_NOW
        )
        if span < 21_600:
            assert rolled is None
            assert await get_margin_cash_opening_head(session, scope.wallet_public_id) == root
            return
        assert rolled == MarginCashOpeningTransition(scope, closing.public_id, opening.public_id)
        promotion = await load_margin_cash_opening_promotion(session, closing)
        assert (
            promotion is not None
            and promotion.source_certificate_public_id == certificate.public_id
        )
        assert await margin_cash_checkpoint_sources_are_current(session, closing)
        assert (
            closing.is_opening is False
            and closing.opening_generation_public_id == opening.public_id
        )
        assert await get_margin_cash_opening_head(session, scope.wallet_public_id) == rolled
        assert (
            await session.scalar(sa.select(sa.func.count()).select_from(PortfolioMarginCashCut))
        ) == 2
        with pytest.raises(MarginCashOpeningConflictError, match="opening changed"):
            await advance_margin_cash_matched_checkpoint(
                session, scope, certificate_public_id=certificate.public_id, now=_NOW
            )


@pytest.mark.parametrize(
    ("status", "elapsed", "reason"),
    [("mismatched", 0, "exact matched closing"), ("matched", 1, "current matched certificate")],
)
async def test_checkpoint_rejects_mismatched_or_expired_certificate(
    session: AsyncSession, status: str, elapsed: int, reason: str
) -> None:
    """Require both a match and an original authority deadline at the transition.

    Given: A long cash interval and a mismatched or expired certificate.
    When: The writer attempts to roll forward the anchor with that certificate.
    Then: The current opening remains on its original cut.
    """
    async with session.begin():
        scope = await _method(session)
        opening = await _cut(session, scope, 1, "1000")
        closing = await _cut(session, scope, 2, "22600", is_opening=False, predecessor=opening)
        root = await advance_margin_cash_opening(
            session,
            scope,
            opening_cut_public_id=opening.public_id,
            expected_previous_opening_cut_public_id=None,
        )
        certificate = await _checkpoint_certificate(session, opening, closing, status=status)
        with pytest.raises(ValueError, match=reason):
            await advance_margin_cash_matched_checkpoint(
                session,
                scope,
                certificate_public_id=certificate.public_id,
                now=_NOW + timedelta(seconds=elapsed),
            )
        assert await get_margin_cash_opening_head(session, scope.wallet_public_id) == root


@pytest.mark.asyncio
@pytest.mark.parametrize("revocation", ["witness_prefix", "post_cut", "late_gap", "annulled_fill"])
async def test_checkpoint_remembers_retroactive_contradictions(
    session: AsyncSession, revocation: str
) -> None:
    """Keep inherited source revocations attached to the promoted opening.

    Given: A matching promoted closing and a real post-checkpoint ledger movement.
    When: A later receipt or correction contradicts an inherited source interval.
    Then: The checkpoint loses authority, including for evidence before the initial primary window.
    """
    async with session.begin():
        scope = await _method(session)
        opening = await _cut(
            session,
            scope,
            1,
            str(_CHECKPOINT_START_SECOND),
            wire_start=_CHECKPOINT_START_SECOND - 30,
        )
        witness_at = await _link_initial_witnesses(session, opening)
        closing = await _cut(
            session,
            scope,
            2,
            str(_CHECKPOINT_START_SECOND + 21_600),
            is_opening=False,
            predecessor=opening,
            watermark=1,
        )
        await advance_margin_cash_opening(
            session,
            scope,
            opening_cut_public_id=opening.public_id,
            expected_previous_opening_cut_public_id=None,
        )
        certificate = await _checkpoint_certificate(session, opening, closing)
        await _activate_match(session, certificate, closing)
        assert (
            await advance_margin_cash_matched_checkpoint(
                session, scope, certificate_public_id=certificate.public_id, now=_NOW
            )
            is not None
        )
        later = _receipt(later=True, wallet_public_id=scope.wallet_public_id)
        session.add(later)
        await session.execute(
            ledger_entry_insert(
                "sqlite",
                [
                    _posting(
                        later, str(int(closing.cutoff_text) + 1), "normal-post-checkpoint-posting"
                    )
                ],
            )
        )
        assert await margin_cash_checkpoint_sources_are_current(session, closing)
        await _add_checkpoint_revocation(session, scope, later, witness_at, revocation)
        assert not await margin_cash_checkpoint_sources_are_current(session, closing)


async def _add_checkpoint_revocation(
    session: AsyncSession,
    scope: MarginCashOpeningScope,
    later: VenueLedgerWindowObservation,
    witness_at: datetime,
    revocation: str,
) -> None:
    """Write the actual late receipt, posting, or correction used to invalidate ancestry."""
    if revocation == "annulled_fill":
        session.add(
            ExecutionAnnulment(
                target_execution_public_id=str(uuid7()),
                target_execution_digest="a" * 64,
                wallet_public_id=scope.wallet_public_id,
                exchange=scope.exchange,
                mode=scope.mode,
                scope_sequence=1,
                annulled_by_user_public_id=str(uuid7()),
                correction_time=_NOW,
                reason="unwitnessed_phantom",
                evidence_json='{"diagnosis":"fixture"}',
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=_NOW,
                known_to=KNOWN_TO_MAX,
            )
        )
    elif revocation == "late_gap":
        gap = _receipt(later=True, wallet_public_id=scope.wallet_public_id)
        gap.window_start = _CHECKPOINT_START_SECOND + 1
        gap.window_end = _CHECKPOINT_START_SECOND + 60
        gap.evidence_status = "ledger_cursor_gap"
        session.add(gap)
    else:
        stamp = (
            f"{int(witness_at.timestamp())}.{witness_at.microsecond:06d}"
            if revocation == "witness_prefix"
            else str(_CHECKPOINT_START_SECOND + 60)
        )
        posting = _posting(later, stamp, "late-historical-posting")
        posting["ledger_type"] = "consumerborrowwithdrawal"
        await session.execute(ledger_entry_insert("sqlite", [posting]))
    await session.flush()


@pytest.mark.parametrize("corruption", ["foreign_scope", "missing_certificate", "early_checkpoint"])
async def test_stored_checkpoint_requires_its_exact_matched_link(
    session: AsyncSession, corruption: str
) -> None:
    """Reject damaged transition provenance before it can establish an opening.

    Given: A stored transition with inconsistent scope, age, or certificate linkage.
    When: An existing closing is resolved as a presumptive opening.
    Then: The transition cannot produce valid promotion provenance.
    """
    async with session.begin():
        scope = await _method(session)
        opening = await _cut(session, scope, 1, "1000")
        closing = await _cut(session, scope, 2, "22599", is_opening=False, predecessor=opening)
        await advance_margin_cash_opening(
            session,
            scope,
            opening_cut_public_id=opening.public_id,
            expected_previous_opening_cut_public_id=None,
        )
        session.add(
            PortfolioMarginCashOpeningTransition(
                opening_cut_public_id=closing.public_id,
                wallet_public_id=scope.wallet_public_id,
                exchange=scope.exchange,
                mode=scope.mode,
                method_config_public_id=scope.method_config_public_id,
                method_config_revision_id=scope.method_config_revision_id
                + int(corruption == "foreign_scope"),
                previous_opening_cut_public_id=opening.public_id,
            )
        )
        if corruption == "missing_certificate":
            assert await load_margin_cash_opening_promotion(session, closing) is None
        elif corruption == "foreign_scope":
            with pytest.raises(ValueError, match="foreign scope"):
                await load_margin_cash_opening_promotion(session, closing)
        else:
            await _checkpoint_certificate(session, opening, closing)
            with pytest.raises(ValueError, match="precedes the roll-forward interval"):
                await load_margin_cash_opening_promotion(session, closing)


@pytest.mark.parametrize("corruption", ["missing_witnesses", "receipt_bounds", "opening_identity"])
async def test_checkpoint_cannot_rely_on_an_invalid_initial_cut(
    session: AsyncSession, corruption: str
) -> None:
    """Require the initial cut's identity, dated evidence link, and native boundary.

    Given: An independently stored opening with missing or contradictory underlying evidence.
    When: The exact current match is proposed as the next opening.
    Then: The promotion is refused even though the new match itself is current.
    """
    async with session.begin():
        scope = await _method(session)
        opening = await _cut(
            session,
            scope,
            1,
            str(_CHECKPOINT_START_SECOND),
            wire_start=_CHECKPOINT_START_SECOND + int(corruption == "receipt_bounds") - 1,
        )
        closing = await _cut(
            session,
            scope,
            2,
            str(_CHECKPOINT_START_SECOND + 21_600),
            is_opening=False,
            predecessor=opening,
        )
        await advance_margin_cash_opening(
            session,
            scope,
            opening_cut_public_id=opening.public_id,
            expected_previous_opening_cut_public_id=None,
        )
        if corruption != "missing_witnesses":
            await _link_initial_witnesses(session, opening)
        if corruption == "opening_identity":
            session.expunge(opening)
            opening.opening_generation_public_id = str(uuid7())
            assert not await margin_cash_checkpoint_sources_are_current(session, opening)
            return
        if corruption == "receipt_bounds":
            assert not await margin_cash_checkpoint_sources_are_current(session, opening)
        certificate = await _checkpoint_certificate(session, opening, closing)
        await _activate_match(session, certificate, closing)
        with pytest.raises(
            MarginCashOpeningConflictError, match="source margin cash checkpoint was revoked"
        ):
            await advance_margin_cash_matched_checkpoint(
                session, scope, certificate_public_id=certificate.public_id, now=_NOW
            )


async def test_opening_mutations_refuse_missing_predecessor_and_unsupported_dialect() -> None:
    """Fail closed when required storage invariants cannot be met.

    Given: A damaged predecessor lookup or an unsupported database dialect.
    When: The opening store tries to validate or append a transition.
    Then: No unchecked transition is returned.
    """
    scope = MarginCashOpeningScope(str(uuid7()), str(uuid7()), 10)
    session = AsyncMock(spec=AsyncSession)
    session.in_transaction.return_value = True
    previous_id = str(uuid7())
    certificate = PortfolioMarginCashCertificate(
        opening_cut_public_id=previous_id, authoritative_until=_NOW
    )
    session.get.side_effect = [certificate, None, None]
    with pytest.raises(ValueError, match="checkpoint predecessor is missing"):
        await advance_margin_cash_matched_checkpoint(
            session, scope, certificate_public_id=str(uuid7()), now=_NOW
        )
    with pytest.raises(RuntimeError, match="opening predecessor is missing"):
        await margin_cash_opening_store._require_later_opening(
            session, PortfolioMarginCashCut(cutoff_text="1000"), previous_id
        )
    session.get_bind.return_value = SimpleNamespace(dialect=SimpleNamespace(name="other"))
    with pytest.raises(NotImplementedError, match="unsupported on other"):
        await margin_cash_opening_store._append_opening_transition(
            session, scope, str(uuid7()), previous_id
        )


@pytest.mark.asyncio
async def test_opening_generation_can_only_extend_current_head(session: AsyncSession) -> None:
    """Keep the original cut and one explicitly linked successor in history.

    Given: Two immutable opening cuts in the same live wallet.
    When: The initial cut is adopted and a later cut names it.
    Then: The later cut is the head and neither cut can serve as another root.
    """
    async with session.begin():
        scope = await _method(session)
        initial = await _cut(session, scope, 1, "1000")
        next_cut = await _cut(session, scope, 2, "1001")
        assert await get_margin_cash_opening_head(session, scope.wallet_public_id) is None
        root = await advance_margin_cash_opening(
            session,
            scope,
            opening_cut_public_id=initial.public_id,
            expected_previous_opening_cut_public_id=None,
        )
        assert root.previous_opening_cut_public_id is None
        with pytest.raises(MarginCashOpeningConflictError, match="opening changed"):
            await advance_margin_cash_opening(
                session,
                scope,
                opening_cut_public_id=next_cut.public_id,
                expected_previous_opening_cut_public_id=None,
            )
        next_head = await advance_margin_cash_opening(
            session,
            scope,
            opening_cut_public_id=next_cut.public_id,
            expected_previous_opening_cut_public_id=initial.public_id,
        )
        assert next_head.previous_opening_cut_public_id == initial.public_id
        assert await get_margin_cash_opening_head(session, scope.wallet_public_id) == next_head
        with pytest.raises(MarginCashOpeningConflictError, match="already used"):
            await advance_margin_cash_opening(
                session,
                scope,
                opening_cut_public_id=initial.public_id,
                expected_previous_opening_cut_public_id=next_cut.public_id,
            )
        assert (
            await session.scalar(sa.select(sa.func.count()).select_from(PortfolioMarginCashCut))
            == 2
        )


@pytest.mark.asyncio
async def test_method_revision_cannot_open_an_independent_root(session: AsyncSession) -> None:
    """Keep one opening history across config revisions.

    Given: A wallet whose method revision changes after its first opening.
    When: A cut from the new revision first omits and then names the old head.
    Then: Only the explicitly linked transition can install the new head.
    """
    async with session.begin():
        old_scope = await _method(session)
        initial = await _cut(session, old_scope, 1, "1000")
        await advance_margin_cash_opening(
            session,
            old_scope,
            opening_cut_public_id=initial.public_id,
            expected_previous_opening_cut_public_id=None,
        )
        new_scope = await _method(session, old_scope)
        still_old = await _cut(session, old_scope, 2, "1001")
        newer_revision = await _cut(session, new_scope, 2, "1001")
        with pytest.raises(ValueError, match="current method revision"):
            await advance_margin_cash_opening(
                session,
                old_scope,
                opening_cut_public_id=still_old.public_id,
                expected_previous_opening_cut_public_id=initial.public_id,
            )
        with pytest.raises(MarginCashOpeningConflictError, match="opening changed"):
            await advance_margin_cash_opening(
                session,
                new_scope,
                opening_cut_public_id=newer_revision.public_id,
                expected_previous_opening_cut_public_id=None,
            )
        head = await advance_margin_cash_opening(
            session,
            new_scope,
            opening_cut_public_id=newer_revision.public_id,
            expected_previous_opening_cut_public_id=initial.public_id,
        )
        assert head.scope == new_scope
        assert head.previous_opening_cut_public_id == initial.public_id


@pytest.mark.asyncio
async def test_opening_refuses_foreign_nonopening_and_older_cuts(session: AsyncSession) -> None:
    """Move the head only to later opening evidence from its own scope.

    Given: Missing, non-opening, foreign and chronologically older cuts.
    When: Each is offered as the successor of an active opening.
    Then: Every invalid transition is rejected before it changes the head.
    """
    async with session.begin():
        scope = await _method(session)
        foreign = await _cut(session, await _method(session), 3, "1002")
        closing = await _cut(session, scope, 3, "1002", is_opening=False)
        initial = await _cut(session, scope, 2, "1001")
        older = await _cut(session, scope, 1, "1000")
        head = await advance_margin_cash_opening(
            session,
            scope,
            opening_cut_public_id=initial.public_id,
            expected_previous_opening_cut_public_id=None,
        )
        bad_candidates = (
            (str(uuid7()), ValueError, "persisted opening cut"),
            (closing.public_id, ValueError, "persisted opening cut"),
            (foreign.public_id, ValueError, "foreign scope"),
            (older.public_id, MarginCashOpeningConflictError, "follow its predecessor"),
        )
        for candidate, exception, message in bad_candidates:
            with pytest.raises(exception, match=message):
                await advance_margin_cash_opening(
                    session,
                    scope,
                    opening_cut_public_id=candidate,
                    expected_previous_opening_cut_public_id=initial.public_id,
                )
        assert await get_margin_cash_opening_head(session, scope.wallet_public_id) == head


@pytest.mark.asyncio
async def test_competing_opening_successors_cannot_both_win(session: AsyncSession) -> None:
    """Serialize two writers that both name the same predecessor.

    Given: A current opening and two eligible successor cuts.
    When: Two SQLite sessions compete under their caller-owned write reservation.
    Then: One transition succeeds and the other sees its expected head is stale.
    """
    async with session.begin():
        scope = await _method(session)
        initial = await _cut(session, scope, 1, "1000")
        left = await _cut(session, scope, 2, "1001")
        right = await _cut(session, scope, 3, "1002")
        initial_id, next_ids = initial.public_id, (left.public_id, right.public_id)
        await advance_margin_cash_opening(
            session,
            scope,
            opening_cut_public_id=initial_id,
            expected_previous_opening_cut_public_id=None,
        )

    async def attempt(next_id: str) -> MarginCashOpeningTransition | None:
        """Hold SQLite's write reservation for the reconciler's transaction."""
        async with AsyncSession(session.bind) as writer:
            await writer.execute(sa.text("BEGIN IMMEDIATE"))
            try:
                result = await advance_margin_cash_opening(
                    writer,
                    scope,
                    opening_cut_public_id=next_id,
                    expected_previous_opening_cut_public_id=initial_id,
                )
            except MarginCashOpeningConflictError:
                await writer.rollback()
                return None
            await writer.commit()
            return result

    proposals = await asyncio.gather(*(attempt(next_id) for next_id in next_ids))
    winners = [proposal for proposal in proposals if proposal is not None]
    assert len(winners) == 1
    async with session.begin():
        assert await get_margin_cash_opening_head(session, scope.wallet_public_id) == winners[0]


@pytest.mark.asyncio
async def test_sqlite_opening_guards_reject_update_delete_and_replace(
    session: AsyncSession,
) -> None:
    """Prevent destructive rewriting of the opening chain.

    Given: A wallet with a persisted initial opening transition.
    When: Direct SQL attempts UPDATE, DELETE and INSERT OR REPLACE.
    Then: Physical triggers refuse each write and preserve the original head.
    """
    async with session.begin():
        scope = await _method(session)
        initial = await _cut(session, scope, 1, "1000")
        head = await advance_margin_cash_opening(
            session,
            scope,
            opening_cut_public_id=initial.public_id,
            expected_previous_opening_cut_public_id=None,
        )
        table = PortfolioMarginCashOpeningTransition.__table__
        mutation = (
            sa.update(table).values(method_config_revision_id=99),
            sa.delete(table),
            sa.insert(table)
            .prefix_with("OR REPLACE")
            .values(
                opening_cut_public_id=initial.public_id,
                wallet_public_id=scope.wallet_public_id,
                exchange=scope.exchange,
                mode=scope.mode,
                method_config_public_id=scope.method_config_public_id,
                method_config_revision_id=99,
                previous_opening_cut_public_id=None,
            ),
        )
        for statement in mutation:
            with pytest.raises(sa.exc.IntegrityError, match="append-only"):
                await session.execute(statement)
        assert await get_margin_cash_opening_head(session, scope.wallet_public_id) == head


@pytest.mark.asyncio
async def test_opening_store_requires_caller_transaction_and_rollback_removes_transition(
    session: AsyncSession,
) -> None:
    """Keep activation and rollback in the caller's transaction.

    Given: A connection without an explicit caller transaction.
    When: The caller attempts a read, then appends and rolls back a transition.
    Then: The initial read fails and a later transaction finds no committed root.
    """
    async with session.begin():
        scope = await _method(session)
        initial = await _cut(session, scope, 1, "1000")
        initial_id = initial.public_id
    with pytest.raises(RuntimeError, match="caller-owned transaction"):
        await get_margin_cash_opening_head(session, scope.wallet_public_id)
    await session.begin()
    await advance_margin_cash_opening(
        session,
        scope,
        opening_cut_public_id=initial_id,
        expected_previous_opening_cut_public_id=None,
    )
    await session.rollback()
    async with session.begin():
        assert await get_margin_cash_opening_head(session, scope.wallet_public_id) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("return_id", [True, False])
async def test_postgres_opening_transition_uses_competing_unique_arbiter(return_id: bool) -> None:
    """Handle a concurrent PostgreSQL root or successor without overwriting it.

    Given: A PostgreSQL-bound caller transaction and a valid persisted opening cut.
    When: The insert returns an ID or finds a competing unique transition.
    Then: The operation succeeds once or raises the opening conflict.
    """
    scope = MarginCashOpeningScope(str(uuid7()), str(uuid7()), 10)
    public_id = str(uuid7())
    statement = Mock()
    statement.one_or_none.return_value = None
    connection = AsyncMock(spec=AsyncSession)
    connection.in_transaction.return_value = True
    connection.get_bind.return_value = SimpleNamespace(dialect=postgresql.dialect())
    connection.scalars.return_value = statement
    connection.get.side_effect = [
        None,
        SimpleNamespace(
            is_opening=True,
            wallet_public_id=scope.wallet_public_id,
            exchange=scope.exchange,
            mode=scope.mode,
            method_config_public_id=scope.method_config_public_id,
            method_config_revision_id=scope.method_config_revision_id,
            cutoff_text="1000",
        ),
    ]
    connection.scalar.side_effect = [
        scope.method_config_revision_id,
        public_id if return_id else None,
    ]
    if return_id:
        assert await advance_margin_cash_opening(
            connection,
            scope,
            opening_cut_public_id=public_id,
            expected_previous_opening_cut_public_id=None,
        ) == MarginCashOpeningTransition(scope, public_id, None)
    else:
        with pytest.raises(MarginCashOpeningConflictError, match="competing"):
            await advance_margin_cash_opening(
                connection,
                scope,
                opening_cut_public_id=public_id,
                expected_previous_opening_cut_public_id=None,
            )
    query = connection.scalar.await_args.args[0]
    assert "ON CONFLICT DO NOTHING" in str(query.compile(dialect=postgresql.dialect()))
    connection.commit.assert_not_awaited()


def test_postgres_immutability_rejects_row_and_truncate_mutation() -> None:
    """Install both PostgreSQL physical transition guard types.

    Given: A PostgreSQL dialect connection.
    When: The migration hook installs its guards.
    Then: UPDATE, DELETE and TRUNCATE are all covered by always-enabled triggers.
    """
    connection = Mock(spec=Connection)
    connection.dialect = postgresql.dialect()
    install_margin_cash_opening_transition_guards(connection)
    sql = [str(call.args[0]) for call in connection.execute.call_args_list]
    assert any("BEFORE UPDATE OR DELETE" in statement for statement in sql)
    assert any("BEFORE TRUNCATE" in statement for statement in sql)
    assert sum("ENABLE ALWAYS TRIGGER" in statement for statement in sql) == 2


def test_opening_migration_refuses_downgrade_with_evidence() -> None:
    """Avoid erasing pending captures on rollback to an older schema.

    Given: The integrated upgraded schema with one pending candidate.
    When: A downgrade is attempted.
    Then: Both writer tables remain and the downgrade fails explicitly.
    """
    migration = import_module("snapper.data.migrations.versions.0094_margin_cash_writer_evidence")
    with (
        sqlite_legacy_cash_writer_layout() as conn,
        Operations.context(MigrationContext.configure(conn)),
    ):
        migration.upgrade()
        table = PortfolioMarginCashPendingCapture.__table__
        conn.execute(
            sa.insert(table).values(
                public_id=str(uuid7()),
                wallet_public_id=str(uuid7()),
                exchange="kraken",
                mode="live",
                method_config_public_id=str(uuid7()),
                method_config_revision_id=1,
                account_scope="native-kraken-account",
                credential_public_id=str(uuid7()),
                credential_timestamp=_NOW,
                venue_account_state_id=1,
                venue_account_state_public_id=str(uuid7()),
                venue_account_observation_id=1,
                started_at=_NOW,
                completed_at=_NOW,
                authoritative_until=_NOW,
                watermark_before=0,
                watermark_after=0,
                raw_evidence_json="{}",
            )
        )
        with pytest.raises(RuntimeError, match="recorded cash writer evidence"):
            migration.downgrade()
        assert sa.inspect(conn).has_table(PortfolioMarginCashOpeningTransition.__tablename__)


def test_opening_scope_rejects_nonlive_route_and_missing_method_revision() -> None:
    """Keep opening transitions within the certified live Kraken method.

    Given: A canonical wallet and config identifier.
    When: Scope construction receives a foreign route or an invalid revision.
    Then: Neither scope can be used to select or change an opening.
    """
    wallet, config = str(uuid7()), str(uuid7())
    with pytest.raises(ValueError, match="live Kraken Spot"):
        MarginCashOpeningScope(wallet, config, 1, exchange="kraken_futures")
    with pytest.raises(ValueError, match="exact method revision"):
        MarginCashOpeningScope(wallet, config, 0)
    with pytest.raises(ValueError, match="exact method revision"):
        MarginCashOpeningScope(wallet, config, True)


@pytest.mark.asyncio
async def test_opening_refuses_nonplain_decimal_cutoff(session: AsyncSession) -> None:
    """Reject an opening with a stored cutoff that cannot be replayed as exact decimal text.

    Given: A persisted opening cut with an exponent-form cutoff.
    When: A writer requests its initial transition.
    Then: The transition fails and the wallet remains without a head.
    """
    async with session.begin():
        scope = await _method(session)
        cut = await _cut(session, scope, 1, "1e2")
        with pytest.raises(ValueError, match="Invalid margin cash opening cutoff"):
            await advance_margin_cash_opening(
                session,
                scope,
                opening_cut_public_id=cut.public_id,
                expected_previous_opening_cut_public_id=None,
            )
        assert await get_margin_cash_opening_head(session, scope.wallet_public_id) is None


def test_opening_guards_reject_an_unsupported_database() -> None:
    """Fail closed if immutable trigger semantics are unavailable.

    Given: An unsupported database dialect.
    When: The opening transition guard installer is called.
    Then: It refuses to leave the evidence table without guards.
    """
    connection = Mock(spec=Connection)
    connection.dialect = SimpleNamespace(name="unsupported")
    with pytest.raises(NotImplementedError, match="unsupported"):
        install_margin_cash_opening_transition_guards(connection)
    connection.execute.assert_not_called()


def test_opening_migration_refuses_offline_downgrade(monkeypatch: pytest.MonkeyPatch) -> None:
    """Require a live catalog inspection before removing writer evidence.

    Given: An offline PostgreSQL Alembic context.
    When: The migration is asked to produce downgrade SQL.
    Then: It refuses because no records can be inspected.
    """
    migration = import_module("snapper.data.migrations.versions.0094_margin_cash_writer_evidence")
    ctx = MigrationContext.configure(dialect=postgresql.dialect(), opts={"as_sql": True})
    monkeypatch.setattr(migration, "op", Operations(ctx))
    with pytest.raises(RuntimeError, match="must inspect the database"):
        migration.downgrade()


@pytest.mark.asyncio
async def test_opening_refuses_missing_predecessor_and_unsupported_dialect(
    tmp_path: Path,
) -> None:
    """Fail closed when the stored head lacks its parent cut or runs on an unsupported dialect.

    Given: A SQLite opening transition whose predecessor cut row is absent, and an unsupported dialect.
    When: Advancing the opening chain is attempted in each case.
    Then: Missing predecessor raises RuntimeError and unsupported dialect raises NotImplementedError.

    Args:
        tmp_path: Scratch directory for the un-enforced SQLite corruption check.
    """
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'corrupt-opening.db'}")
    try:
        async with engine.begin() as conn:
            await conn.run_sync(lambda sync: Base.metadata.create_all(sync, tables=_TABLES))
        async with AsyncSession(engine) as active, active.begin():
            scope = await _method(active)
            missing_head_id = str(uuid7())
            next_cut = await _cut(active, scope, 2, "1001")
            await active.execute(
                sa.insert(PortfolioMarginCashOpeningTransition).values(
                    opening_cut_public_id=missing_head_id,
                    wallet_public_id=scope.wallet_public_id,
                    exchange=scope.exchange,
                    mode=scope.mode,
                    method_config_public_id=scope.method_config_public_id,
                    method_config_revision_id=scope.method_config_revision_id,
                    previous_opening_cut_public_id=None,
                )
            )
            with pytest.raises(RuntimeError, match="predecessor is missing"):
                await advance_margin_cash_opening(
                    active,
                    scope,
                    opening_cut_public_id=next_cut.public_id,
                    expected_previous_opening_cut_public_id=missing_head_id,
                )
    finally:
        await engine.dispose()

    scope = MarginCashOpeningScope(str(uuid7()), str(uuid7()), 10)
    public_id = str(uuid7())
    statement = Mock()
    statement.one_or_none.return_value = None
    connection = AsyncMock(spec=AsyncSession)
    connection.in_transaction.return_value = True
    connection.get_bind.return_value = SimpleNamespace(dialect=SimpleNamespace(name="unsupported"))
    connection.scalars.return_value = statement
    connection.get.side_effect = [
        None,
        SimpleNamespace(
            is_opening=True,
            wallet_public_id=scope.wallet_public_id,
            exchange=scope.exchange,
            mode=scope.mode,
            method_config_public_id=scope.method_config_public_id,
            method_config_revision_id=scope.method_config_revision_id,
            cutoff_text="1000",
        ),
    ]
    connection.scalar.return_value = scope.method_config_revision_id
    with pytest.raises(NotImplementedError, match="unsupported"):
        await advance_margin_cash_opening(
            connection,
            scope,
            opening_cut_public_id=public_id,
            expected_previous_opening_cut_public_id=None,
        )


async def _build_checkpoint_chain(
    session: AsyncSession, hops: int
) -> tuple[MarginCashOpeningScope, list[PortfolioMarginCashCut], datetime]:
    """Persist an opening and ``hops`` consecutive 6-hour promoted checkpoints."""
    scope = await _method(session)
    opening = await _cut(
        session,
        scope,
        1,
        str(_CHECKPOINT_START_SECOND),
        wire_start=_CHECKPOINT_START_SECOND - 60,
        watermark=1,
    )
    opening_receipt = await session.get(VenueLedgerWindowObservation, opening.terminal_receipt_id)
    assert opening_receipt is not None
    opening_receipt.started_at = _CHECKPOINT_START
    opening_receipt.completed_at = _CHECKPOINT_START
    await advance_margin_cash_opening(
        session,
        scope,
        opening_cut_public_id=opening.public_id,
        expected_previous_opening_cut_public_id=None,
    )
    witness_at = await _link_initial_witnesses(session, opening)
    chain = [opening]
    previous = opening
    for index in range(1, hops + 1):
        cutoff_second = _CHECKPOINT_START_SECOND + index * 21_600
        wire_start = cutoff_second - 21_600
        closing = await _cut(
            session,
            scope,
            index + 1,
            str(cutoff_second),
            is_opening=False,
            predecessor=previous,
            wire_start=wire_start,
            watermark=index + 1,
        )
        closing_receipt = await session.get(
            VenueLedgerWindowObservation, closing.terminal_receipt_id
        )
        assert closing_receipt is not None
        closing_receipt.started_at = _CHECKPOINT_START + timedelta(hours=6 * index)
        closing_receipt.completed_at = closing_receipt.started_at
        certificate = await _checkpoint_certificate(session, previous, closing)
        existing_states = (
            await session.scalars(
                sa.select(PortfolioReconciliationState).where(
                    PortfolioReconciliationState.wallet_public_id == scope.wallet_public_id,
                    PortfolioReconciliationState.known_to == KNOWN_TO_MAX,
                )
            )
        ).all()
        for existing in existing_states:
            existing.known_to = _CHECKPOINT_START + timedelta(hours=6 * index)
        await session.flush()
        await _activate_match(session, certificate, closing)
        rolled = await advance_margin_cash_matched_checkpoint(
            session, scope, certificate_public_id=certificate.public_id, now=_NOW
        )
        assert rolled is not None
        chain.append(closing)
        previous = closing
    return scope, chain, witness_at


async def _inject_ancestry_defect(
    session: AsyncSession,
    defect: str,
    later_snapshot: VenueLedgerWindowObservation,
    witness_at: datetime,
    mid_start: int,
) -> None:
    """Insert one retroactive ledger, gap, or annulment defect into the active transaction."""
    if defect == "witness-boundary":
        witness_epoch = witness_at - datetime(1970, 1, 1, tzinfo=UTC)
        exact_text = str(
            Decimal(witness_epoch.days * 86_400 + witness_epoch.seconds)
            + Decimal(witness_epoch.microseconds).scaleb(-6)
        )
        await session.execute(
            ledger_entry_insert("sqlite", [_posting(later_snapshot, exact_text, f"late-{defect}")])
        )
    elif defect == "intermediate-gap":
        session.add(
            VenueLedgerWindowObservation(
                observation_id=str(uuid7()),
                wallet_public_id=later_snapshot.wallet_public_id,
                exchange="kraken",
                mode="live",
                window_start=mid_start,
                window_end=mid_start + 50,
                first_offset=0,
                next_offset=0,
                received_count=0,
                evidence_status="ledger_cursor_gap",
                started_at=_CHECKPOINT_START + timedelta(hours=35),
                completed_at=_CHECKPOINT_START + timedelta(hours=35),
                pages_json="[]",
            )
        )
    elif defect == "inherited-annulment":
        session.add(
            ExecutionAnnulment(
                public_id=str(uuid7()),
                wallet_public_id=later_snapshot.wallet_public_id,
                exchange="kraken",
                mode="live",
                target_execution_public_id=str(uuid7()),
                target_execution_digest="c" * 64,
                scope_sequence=4,
                annulled_by_user_public_id=str(uuid7()),
                correction_time=_NOW,
                reason="unwitnessed_phantom",
                evidence_json='{"diagnosis":"fixture"}',
                session_id=str(uuid7()),
                sequence_id=1,
                timestamp=_NOW,
                known_to=KNOWN_TO_MAX,
            )
        )
    else:
        await session.execute(
            ledger_entry_insert(
                "sqlite",
                [
                    _posting(
                        later_snapshot,
                        "not-a-timestamp",
                        f"late-{defect}",
                        ("derivativesfuturestrade", "", "currency"),
                    )
                ],
            )
        )
    await session.flush()


@pytest.mark.asyncio
async def test_batched_ancestry_bounds_sql_and_matches_fail_closed_invariants(
    session: AsyncSession,
) -> None:
    """Keep ancestry SQL constant across hops while matching every fail-closed revocation rule.

    Given:
        A ten-hop promoted checkpoint chain with watermarks, dated witness evidence, harmless
        earlier postings, and subsequent legitimate postings.
    When:
        ``margin_cash_checkpoint_sources_are_current`` runs on 2-hop and 10-hop checkpoints,
        and then faces a late fractional witness-boundary posting, a late intermediate gap,
        an inherited execution annulment, or a malformed late timestamp.
    Then:
        The SQL query count stays constant between 2 and 10 hops, harmless and post-checkpoint
        postings stay valid, and each retroactive defect revokes checkpoint authority.
    """
    sql_counts: list[int] = []
    current_count = 0

    def _count_sql(*_args: object) -> None:
        """Increment the SQL statement counter."""
        nonlocal current_count
        current_count += 1

    sync_engine = session.get_bind()
    async with session.begin():
        scope, chain, witness_at = await _build_checkpoint_chain(session, hops=10)
        head = chain[-1]
        later_ok = _receipt(later=True, wallet_public_id=scope.wallet_public_id)
        later_ok.started_at = _CHECKPOINT_START + timedelta(hours=70)
        later_ok.completed_at = later_ok.started_at + timedelta(seconds=1)
        session.add(later_ok)
        await session.flush()
        later_snapshot = VenueLedgerWindowObservation(
            observation_id=later_ok.observation_id,
            wallet_public_id=later_ok.wallet_public_id,
            exchange=later_ok.exchange,
            mode=later_ok.mode,
            window_start=later_ok.window_start,
            window_end=later_ok.window_end,
            first_offset=0,
            next_offset=0,
            received_count=1,
            started_at=later_ok.started_at,
            completed_at=later_ok.completed_at,
            pages_json=later_ok.pages_json,
        )
        earlier_second = str(int(witness_at.timestamp()) - 5)
        subsequent_second = str(int(head.cutoff_text) + 120)
        chain_two_id = chain[2].public_id
        chain_ten_id = chain[10].public_id
        mid_start = int(chain[4].cutoff_text) + 10
        await session.execute(
            ledger_entry_insert(
                "sqlite",
                [
                    _posting(later_snapshot, earlier_second, "harmless-before-witness"),
                    _posting(
                        later_snapshot,
                        subsequent_second,
                        "legitimate-post-checkpoint",
                        ("trade", "tradespot", "currency"),
                    ),
                ],
            )
        )

    sa.event.listen(sync_engine, "before_cursor_execute", _count_sql)
    try:
        for cut_id in (chain_two_id, chain_ten_id):
            async with session.begin():
                cut = await session.get(PortfolioMarginCashCut, cut_id)
                assert cut is not None
                current_count = 0
                assert await margin_cash_checkpoint_sources_are_current(session, cut)
                sql_counts.append(current_count)
    finally:
        sa.event.remove(sync_engine, "before_cursor_execute", _count_sql)

    assert sql_counts[0] == sql_counts[1] <= 9

    for defect in ("witness-boundary", "intermediate-gap", "inherited-annulment", "malformed-time"):
        async with session.begin(), session.begin_nested() as nested:
            head_ten = await session.get(PortfolioMarginCashCut, chain_ten_id)
            assert head_ten is not None
            await _inject_ancestry_defect(session, defect, later_snapshot, witness_at, mid_start)
            assert not await margin_cash_checkpoint_sources_are_current(session, head_ten)
            await nested.rollback()


@pytest.mark.asyncio
async def test_verified_checkpoint_scoping_restores_nested_tokens(session: AsyncSession) -> None:
    """Deduplicate repeated ancestry checks inside one scope and restore nested state.

    Given:
        A promoted checkpoint chain inside an active transaction.
    When:
        ``verified_margin_cash_checkpoint_sources`` is entered and nested, and
        ``margin_cash_checkpoint_sources_are_current`` is called twice inside it.
    Then:
        The second call reuses the transaction-local verified set without emitting SQL,
        and nested exits restore the outer verified set and clean up ``session.info``.
    """
    key = margin_cash_opening_store._VERIFIED_CHECKPOINT_SOURCES_KEY
    async with session.begin():
        _, chain, _ = await _build_checkpoint_chain(session, hops=1)
        head = chain[-1]
        with verified_margin_cash_checkpoint_sources(session):
            outer_set = session.info[key]
            assert isinstance(outer_set, set)
            assert await margin_cash_checkpoint_sources_are_current(session, head)
            assert head.public_id in outer_set

            sql_count = 0

            def _count(_conn: object, _cursor: object, *_args: object) -> None:
                """Count SQL statements during the deduplicated repeat check."""
                nonlocal sql_count
                sql_count += 1

            bind = session.get_bind()
            event.listen(bind, "before_cursor_execute", _count)
            try:
                assert await margin_cash_checkpoint_sources_are_current(session, head)
                assert sql_count == 0
            finally:
                event.remove(bind, "before_cursor_execute", _count)

            with verified_margin_cash_checkpoint_sources(session):
                assert session.info[key] == set()
            assert session.info[key] is outer_set
        assert key not in session.info


@pytest.mark.asyncio
async def test_batched_ancestry_rejects_corrupt_ancestry_and_witness_bounds(
    session: AsyncSession,
) -> None:
    """Fail closed on missing transitions, certificates, receipts, short spans, or late witnesses.

    Given:
        A promoted checkpoint chain, tampered in-memory ancestry batches, and an opening
        whose dated witness exceeds its cutoff.
    When:
        ``_collect_promoted_intervals`` and ``margin_cash_checkpoint_sources_are_current``
        evaluate each defective state.
    Then:
        Missing ancestry rows or late witnesses return None or False, and short spans raise.
    """
    async with session.begin():
        scope, chain, _ = await _build_checkpoint_chain(session, hops=1)
        opening, closing = chain[0], chain[1]
        session.expunge(opening)
        opening.is_opening = False
        assert not await margin_cash_checkpoint_sources_are_current(session, opening)
        opening.is_opening = True
        session.add(opening)

        batch = await margin_cash_opening_store._load_ancestry_batch(session, closing)
        assert batch is not None
        assert (
            margin_cash_opening_store._collect_promoted_intervals(
                margin_cash_opening_store._AncestryBatch(
                    {}, batch.cuts, batch.certificates, batch.receipts
                ),
                closing,
            )
            is None
        )
        assert (
            margin_cash_opening_store._collect_promoted_intervals(
                margin_cash_opening_store._AncestryBatch(
                    batch.transitions, batch.cuts, {}, batch.receipts
                ),
                closing,
            )
            is None
        )
        assert (
            margin_cash_opening_store._collect_promoted_intervals(
                margin_cash_opening_store._AncestryBatch(
                    batch.transitions, batch.cuts, batch.certificates, {}
                ),
                closing,
            )
            is None
        )

        short_opening = await _cut(
            session,
            scope,
            90,
            str(_CHECKPOINT_START_SECOND + 21_500),
            wire_start=_CHECKPOINT_START_SECOND,
        )
        short_closing = await _cut(
            session,
            scope,
            91,
            str(_CHECKPOINT_START_SECOND + 21_550),
            is_opening=False,
            predecessor=short_opening,
        )
        short_cert = await _checkpoint_certificate(session, short_opening, short_closing)
        short_trans = PortfolioMarginCashOpeningTransition(
            opening_cut_public_id=short_closing.public_id,
            wallet_public_id=short_closing.wallet_public_id,
            exchange="kraken",
            mode="live",
            method_config_public_id=short_closing.method_config_public_id,
            method_config_revision_id=short_closing.method_config_revision_id,
            previous_opening_cut_public_id=short_opening.public_id,
        )
        short_batch = margin_cash_opening_store._AncestryBatch(
            {short_closing.public_id: short_trans},
            {short_opening.public_id: short_opening, short_closing.public_id: short_closing},
            {(short_opening.public_id, short_closing.public_id): short_cert},
            batch.receipts,
        )
        with pytest.raises(ValueError, match="roll-forward interval"):
            margin_cash_opening_store._collect_promoted_intervals(short_batch, short_closing)

        late_witness_cut = await _cut(
            session,
            scope,
            95,
            str(_CHECKPOINT_START_SECOND - 1000),
            wire_start=_CHECKPOINT_START_SECOND - 1200,
        )
        await _link_initial_witnesses(session, late_witness_cut)
        assert not await margin_cash_checkpoint_sources_are_current(session, late_witness_cut)

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(margin_cash_opening_store, "_collect_promoted_intervals", lambda *_: None)
            assert not await margin_cash_checkpoint_sources_are_current(session, closing)
        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(
                margin_cash_opening_store,
                "_initial_opening_interval",
                AsyncMock(return_value=None),
            )
            assert not await margin_cash_checkpoint_sources_are_current(session, closing)


@pytest.mark.asyncio
async def test_walk_wallet_transitions_handles_foreign_and_cyclic_rows(
    session: AsyncSession,
) -> None:
    """Fall back to primary-key lookup on foreign-wallet rows and terminate cycles safely.

    Given:
        A persisted promoted transition queried under a different wallet scope and a
        synthetic self-referencing transition cycle.
    When:
        ``_walk_wallet_transitions`` walks both graphs.
    Then:
        The foreign-wallet row is recovered for downstream scope rejection and the cycle
        terminates cleanly after visiting each cut once.
    """
    async with session.begin():
        _, chain, _ = await _build_checkpoint_chain(session, hops=1)
        closing = chain[1]
        foreign_view = PortfolioMarginCashCut(
            public_id=closing.public_id,
            wallet_public_id=str(uuid7()),
            exchange="kraken",
            mode="live",
        )
        found_transitions, _, _ = await margin_cash_opening_store._walk_wallet_transitions(
            session, foreign_view
        )
        assert closing.public_id in found_transitions

        self_cycle = PortfolioMarginCashOpeningTransition(
            opening_cut_public_id=closing.public_id,
            wallet_public_id=closing.wallet_public_id,
            exchange="kraken",
            mode="live",
            method_config_public_id=closing.method_config_public_id,
            method_config_revision_id=closing.method_config_revision_id,
            previous_opening_cut_public_id=closing.public_id,
        )
        cycle_session = AsyncMock(spec=AsyncSession)
        cycle_session.execute.return_value = SimpleNamespace(all=lambda: [(self_cycle, False)])
        cycled, _, _ = await margin_cash_opening_store._walk_wallet_transitions(
            cycle_session, closing
        )
        assert cycled == {closing.public_id: self_cycle}
