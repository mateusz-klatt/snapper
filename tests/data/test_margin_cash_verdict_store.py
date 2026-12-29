"""Fenced SQLite integration tests of certified Kraken margin cash verdict writes."""

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Literal
from unittest.mock import patch
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.execution_chain import execution_chain_genesis
from snapper.application.portfolio.margin_cash_fallback import MarginCashFallback
from snapper.application.portfolio.margin_cash_fallback import record_margin_cash_fallback
from snapper.data.margin_cash_cut_loan_store import MarginCashCutLoanEvidence
from snapper.data.margin_cash_cut_loan_store import append_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_cut_loan_store import get_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_lineage_types import SettledMarginCashCapture
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaseline
from snapper.data.margin_cash_loan_baseline import MarginCashLoanBaselineScope
from snapper.data.margin_cash_loan_baseline import MarginCashLoanWitness
from snapper.data.margin_cash_loan_baseline import append_margin_cash_loan_baseline
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash
from snapper.data.margin_cash_opening_store import MarginCashOpeningScope
from snapper.data.margin_cash_opening_store import advance_margin_cash_opening
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_pending import MarginCashPendingScope
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.margin_cash_pending import append_margin_cash_pending
from snapper.data.margin_cash_verdict_store import MarginCashOpeningWrite
from snapper.data.margin_cash_verdict_store import MarginCashVerdictVerification
from snapper.data.margin_cash_verdict_store import MarginCashVerdictWrite
from snapper.data.margin_cash_verdict_store import require_margin_cash_bound_account_clock
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Execution
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import VenueAccountObservation
from snapper.data.models import VenueAccountState
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import MarginCashCertificateRow
from snapper.data.repository_types import MarginCashCutRow
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow

_WALLET = str(uuid7())
_ACCOUNT_STATE = str(uuid7())
_CREDENTIAL = str(uuid7())
_SESSION = str(uuid7())
_ACCOUNT = "AA01 1111 2222 3333"
_BALANCES = '{"ZEUR":"10.0000"}'
_GENESIS = execution_chain_genesis(_WALLET, "kraken", "live")


@dataclass(frozen=True, slots=True)
class _PreparedVerdict:
    """A committed candidate and its prepared comparison at a recent fixed boundary."""

    repository: SQLAlchemyRepository
    pending: MarginCashPendingCapture
    opening: MarginCashCutRow
    evaluation: PortfolioReconciliationEvaluationRow
    evidence: MarginCashVerdictWrite


async def _seed_scope(session: AsyncSession, now: datetime) -> MarginCashPendingScope:
    """Commit-time data for the exact active wallet, method and credential revision."""
    earlier = now - timedelta(days=1)
    config = PortfolioReconciliationMethodConfig(
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        method="margin_ledger_replay",
        session_id=_SESSION,
        sequence_id=1,
        timestamp=earlier,
        known_to=KNOWN_TO_MAX,
    )
    session.add_all(
        [
            Wallet(
                public_id=_WALLET,
                label="synthetic-margin-cash",
                is_paper=False,
                session_id=_SESSION,
                sequence_id=1,
                timestamp=earlier,
                known_to=KNOWN_TO_MAX,
            ),
            WalletCredential(
                public_id=_CREDENTIAL,
                wallet_public_id=_WALLET,
                exchange="kraken",
                credential_type="api_key_secret",
                encrypted_payload="synthetic-fixture",
                session_id=_SESSION,
                sequence_id=1,
                timestamp=earlier,
                known_to=KNOWN_TO_MAX,
            ),
            config,
        ]
    )
    await session.flush()
    return MarginCashPendingScope(
        _WALLET, config.public_id, config.id, _ACCOUNT, _CREDENTIAL, earlier
    )


def _account_state(
    attempt: int, read_at: datetime, authority: datetime, *, known_to: datetime
) -> VenueAccountState:
    """Build one physical account version under the same logical account identity."""
    return VenueAccountState(
        public_id=_ACCOUNT_STATE,
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        sync_status="observed",
        balance_status="observed",
        position_status="observed",
        balances_json=_BALANCES,
        open_positions_json="[]",
        balance_observed_at=read_at,
        position_observed_at=read_at,
        current_attempt_observation_id=attempt,
        balance_payload_source_observation_id=attempt,
        position_payload_source_observation_id=attempt,
        authoritative_until=authority,
        session_id=_SESSION,
        sequence_id=attempt,
        timestamp=read_at,
        known_to=known_to,
    )


def _account_observation(state: VenueAccountState) -> VenueAccountObservation:
    """Store the original account attempt from which the SCD2 row was projected."""
    return VenueAccountObservation(
        id=state.current_attempt_observation_id,
        public_id=str(uuid7()),
        wallet_public_id=state.wallet_public_id,
        exchange=state.exchange,
        mode=state.mode,
        attempt_status="observed",
        balance_status="observed",
        position_status="observed",
        balances_json=state.balances_json,
        open_positions_json=state.open_positions_json,
        balance_observed_at=state.balance_observed_at,
        position_observed_at=state.position_observed_at,
        session_id=state.session_id,
        sequence_id=state.sequence_id,
        timestamp=state.timestamp,
        known_to=KNOWN_TO_MAX,
    )


def _receipt(scope: MarginCashPendingScope, cutoff: datetime) -> VenueLedgerWindowObservation:
    """Build a terminal native receipt scoped to the same credential and cash account."""
    return VenueLedgerWindowObservation(
        observation_id=str(uuid7()),
        wallet_public_id=scope.wallet_public_id,
        exchange=scope.exchange,
        mode=scope.mode,
        window_start=int(cutoff.timestamp()) - 60,
        window_end=int(cutoff.timestamp()) + 15,
        first_offset=0,
        next_offset=0,
        reported_count=0,
        received_count=0,
        started_at=cutoff + timedelta(seconds=16),
        completed_at=cutoff + timedelta(seconds=17),
        pages_json=json.dumps(
            {
                "format": "kraken_native_cursor_v1",
                "scope": {
                    "account_id": scope.account_scope,
                    "credential_public_id": scope.credential_public_id,
                    "credential_timestamp": scope.credential_timestamp.isoformat(),
                },
                "next_token": None,
                "pages": [],
            }
        ),
    )


def _cut(
    pending: MarginCashPendingCapture,
    receipt: VenueLedgerWindowObservation,
    generation: str,
    *,
    opening: bool,
) -> MarginCashCutRow:
    """Restate the saved live account boundary as exact immutable cut evidence."""
    scope = pending.scope
    return {
        "public_id": pending.public_id,
        "wallet_public_id": scope.wallet_public_id,
        "exchange": scope.exchange,
        "mode": scope.mode,
        "method_config_public_id": scope.method_config_public_id,
        "method_config_revision_id": scope.method_config_revision_id,
        "opening_generation_public_id": generation,
        "account_scope": scope.account_scope,
        "credential_public_id": scope.credential_public_id,
        "credential_timestamp": scope.credential_timestamp,
        "venue_account_state_public_id": pending.venue_account_state_public_id,
        "venue_account_observation_id": pending.venue_account_observation_id,
        "terminal_receipt_id": receipt.observation_id,
        "cutoff_text": str(int(pending.completed_at.timestamp())),
        "source_watermark": pending.watermark_after,
        "source_chain_tip": _GENESIS if pending.watermark_after == 0 else "b" * 64,
        "balances_json": _BALANCES,
        "is_opening": opening,
    }


def _candidate(
    scope: MarginCashPendingScope,
    state: VenueAccountState,
    completed_at: datetime,
    *,
    watermark: int = 0,
) -> MarginCashPendingCapture:
    """Bind the candidate to its exact historical physical account state."""
    assert state.authoritative_until is not None
    return MarginCashPendingCapture(
        public_id=str(uuid7()),
        scope=scope,
        venue_account_state_id=state.id,
        venue_account_state_public_id=state.public_id,
        venue_account_observation_id=state.current_attempt_observation_id,
        started_at=completed_at - timedelta(seconds=4),
        completed_at=completed_at,
        authoritative_until=state.authoritative_until,
        watermark_before=watermark,
        watermark_after=watermark,
        raw_evidence={"balances_json": _BALANCES},
    )


def _opening_scope(scope: MarginCashPendingScope) -> MarginCashOpeningScope:
    """Project the exact configuration required by the opening transition."""
    return MarginCashOpeningScope(
        scope.wallet_public_id, scope.method_config_public_id, scope.method_config_revision_id
    )


async def _record_opening(
    session: AsyncSession,
    scope: MarginCashPendingScope,
    cut: MarginCashCutRow,
    previous: str | None,
) -> None:
    """Install a real immutable opening cut and extend the current opening chain."""
    session.add(PortfolioMarginCashCut(**cut))
    await session.flush()
    await advance_margin_cash_opening(
        session,
        _opening_scope(scope),
        opening_cut_public_id=cut["public_id"],
        expected_previous_opening_cut_public_id=previous,
    )


async def _seed_candidates(
    session: AsyncSession,
    scope: MarginCashPendingScope,
    now: datetime,
    *,
    closing_watermark: int,
) -> tuple[MarginCashCutRow, MarginCashCutRow, MarginCashPendingCapture]:
    """Commit a valid opening and a newly superseded physical closing capture."""
    opened_at = now - timedelta(minutes=2)
    closed_at = now - timedelta(seconds=30)
    later_at = now - timedelta(seconds=3)
    opening_read_at = opened_at - timedelta(seconds=5)
    closing_read_at = closed_at - timedelta(seconds=5)
    opening_state = _account_state(
        40,
        opening_read_at,
        opening_read_at + timedelta(seconds=300),
        known_to=closing_read_at,
    )
    closing_state = _account_state(
        41,
        closing_read_at,
        closing_read_at + timedelta(seconds=300),
        known_to=later_at,
    )
    later_state = _account_state(
        42, later_at, later_at + timedelta(seconds=300), known_to=KNOWN_TO_MAX
    )
    snapshots = (opening_state, closing_state, later_state)
    session.add_all(_account_observation(state) for state in snapshots)
    session.add_all(snapshots)
    opening_receipt, closing_receipt = _receipt(scope, opened_at), _receipt(scope, closed_at)
    session.add_all([opening_receipt, closing_receipt])
    await session.flush()
    opening_candidate = _candidate(scope, opening_state, opened_at)
    pending = _candidate(scope, closing_state, closed_at, watermark=closing_watermark)
    generation = opening_candidate.public_id
    opening = _cut(opening_candidate, opening_receipt, generation, opening=True)
    closing = _cut(pending, closing_receipt, generation, opening=False)
    await _record_opening(session, scope, opening, None)
    assert await append_margin_cash_pending(session, pending)
    return opening, closing, pending


def _evaluation(
    now: datetime, closing: MarginCashCutRow, certificate: MarginCashCertificateRow
) -> PortfolioReconciliationEvaluationRow:
    """Produce a typed full evaluation for a candidate cash comparison."""
    return {
        "wallet_public_id": _WALLET,
        "exchange": "kraken",
        "mode": "live",
        "method": "margin_ledger_replay",
        "evaluation_status": certificate["evaluation_status"],
        "venue_account_state_public_id": closing["venue_account_state_public_id"],
        "venue_account_observation_id": closing["venue_account_observation_id"],
        "account_authoritative_until": certificate["authoritative_until"],
        "source_watermark_kind": "scope_sequence",
        "source_watermark": closing["source_watermark"],
        "source_chain_tip": closing["source_chain_tip"],
        "margin_certificate_public_id": certificate["public_id"],
        "anchor_public_id": certificate["opening_cut_public_id"],
        "expected_json": _BALANCES,
        "actual_json": _BALANCES,
        "difference_json": '{"ZEUR":"0"}',
        "tolerance_json": '{"ZEUR":"0.0001"}',
        "error": None,
        "session_id": _SESSION,
        "sequence_id": 1,
        "bus_time": now,
    }


async def _seed_loan_baseline(
    session: AsyncSession,
    scope: MarginCashPendingScope,
    now: datetime,
    *,
    age: timedelta = timedelta(minutes=4),
) -> str:
    """Store references for the separately verified loan observations in the fixture.

    Args:
        session: Open transaction to append the baseline.
        scope: Exact account and credential.
        now: Clock of the witness recording.
        age: Time since the dated observations were taken.

    Returns:
        The retained baseline public ID.
    """
    observed_at = now - age
    digest = kraken_spot_loan_account_hash(scope.account_scope)
    baseline = MarginCashLoanBaseline(
        str(uuid7()),
        MarginCashLoanBaselineScope(
            scope.wallet_public_id, digest, scope.credential_public_id, scope.credential_timestamp
        ),
        observed_at,
        MarginCashLoanWitness("seat-a", "receipt-a", digest, observed_at, True, True, "a" * 64),
        MarginCashLoanWitness("seat-b", "receipt-b", digest, observed_at, True, True, "b" * 64),
    )
    assert await append_margin_cash_loan_baseline(session, baseline, now=now)
    return baseline.public_id


@pytest.fixture
async def verdict(
    tmp_path: Path, request: pytest.FixtureRequest
) -> AsyncIterator[_PreparedVerdict]:
    """Prepare a fresh SQLite repository at actual clock time with isolated evidence.

    Args:
        tmp_path: Scratch directory owned by this test.
        request: Optional indirect parameter for the candidate's claimed execution watermark.

    Yields:
        A repository and one prepared certified margin cash verdict.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'margin-verdict.db'}")
    now = datetime.now(UTC).replace(microsecond=0)
    closing_watermark = getattr(request, "param", 0)
    assert type(closing_watermark) is int
    try:
        await repo.create_all()
        async with repo.session() as session:
            scope = await _seed_scope(session, now)
            opening, closing, pending = await _seed_candidates(
                session, scope, now, closing_watermark=closing_watermark
            )
            baseline_id = await _seed_loan_baseline(session, scope, now)
            await append_margin_cash_cut_loan_evidence(
                session,
                MarginCashCutLoanEvidence(opening["public_id"], baseline_id, "a" * 64, "zero"),
            )
            await session.commit()
        certificate: MarginCashCertificateRow = {
            "public_id": str(uuid7()),
            "opening_cut_public_id": opening["public_id"],
            "closing_cut_public_id": closing["public_id"],
            "method_config_public_id": scope.method_config_public_id,
            "native_manifest_ref": "synthetic-terminal-chain",
            "evaluation_status": "matched",
            "authoritative_until": pending.authoritative_until,
        }
        settled = SettledMarginCashCapture(
            closing["terminal_receipt_id"],
            closing["cutoff_text"],
            closing_watermark,
            pending.authoritative_until,
        )
        loan = MarginCashCutLoanEvidence(closing["public_id"], baseline_id, "b" * 64, "zero")

        async def reverify(
            session: AsyncSession, candidate: MarginCashPendingCapture, checked_at: datetime
        ) -> MarginCashVerdictVerification:
            """Supply the isolated proof result while checking actual physical account binding."""
            assert candidate == pending
            assert await require_margin_cash_bound_account_clock(session, candidate) < checked_at
            return MarginCashVerdictVerification(settled, loan, certificate["native_manifest_ref"])

        yield _PreparedVerdict(
            repo,
            pending,
            opening,
            _evaluation(now, closing, certificate),
            MarginCashVerdictWrite(closing, certificate, settled, loan, reverify),
        )
    finally:
        await repo.engine.dispose()


async def test_certified_margin_writer_commits_linked_evidence_and_replays(
    verdict: _PreparedVerdict,
) -> None:
    """Commit the verdict, closing record and consumption in one writer transaction.

    Given: A committed pending capture whose exact physical account version is historical.
    When: The fenced wallet writer records and exactly replays the prepared verdict.
    Then: One closing cut, certificate, disposition, observation and active state are linked.
    """
    repo, evaluation, evidence = verdict.repository, verdict.evaluation, verdict.evidence
    first = await repo.record_certified_margin_cash_verdict(evaluation, evidence)
    with patch("snapper.data.repository.datetime", wraps=datetime) as clock:
        clock.now.return_value = verdict.pending.authoritative_until + timedelta(seconds=1)
        assert await repo.record_certified_margin_cash_verdict(evaluation, evidence) == first
    async with repo.session() as session:
        cuts = (await session.scalars(select(PortfolioMarginCashCut))).all()
        assert {cut.public_id for cut in cuts} == {
            verdict.opening["public_id"],
            verdict.pending.public_id,
        }
        closing = await session.get(PortfolioMarginCashCut, verdict.pending.public_id)
        assert closing is not None
        assert closing.venue_account_observation_id == 41
        assert (
            await get_margin_cash_cut_loan_evidence(session, closing.public_id)
            == evidence.loan_evidence
        )
        certificate = (await session.scalars(select(PortfolioMarginCashCertificate))).one()
        assert certificate.public_id == evidence.certificate["public_id"]
        assert certificate.authoritative_until == verdict.pending.authoritative_until
        account = await session.get(VenueAccountState, verdict.pending.venue_account_state_id)
        assert account is not None and account.balance_observed_at is not None
        assert account.balance_observed_at < verdict.pending.started_at
        assert certificate.authoritative_until - account.balance_observed_at == timedelta(
            seconds=300
        )
        disposition = (await session.scalars(select(PortfolioMarginCashPendingDisposition))).one()
        assert disposition.pending_capture_public_id == verdict.pending.public_id
        assert disposition.status == "settled"
        observation = (await session.scalars(select(PortfolioReconciliationObservation))).one()
        assert observation.margin_certificate_public_id == certificate.public_id
        state = (await session.scalars(select(PortfolioReconciliationState))).one()
        assert state.id == first
        assert state.detail_source_observation_id == state.current_observation_id == observation.id
        assert state.last_full_outcome == "matched"


@pytest.mark.parametrize("kind", ["closing", "certificate"])
async def test_certified_margin_writer_refuses_altered_evidence_on_replay(
    verdict: _PreparedVerdict, kind: Literal["closing", "certificate"]
) -> None:
    """A repeated evaluation cannot silently substitute different durable proof.

    Given: A stored evaluation and certificate with their original closing evidence.
    When: The same evaluation and certificate identity are retried with altered evidence.
    Then: The replay refuses and leaves the original verdict and proof intact.
    """
    repo, evaluation, evidence = verdict.repository, verdict.evaluation, verdict.evidence
    first = await repo.record_certified_margin_cash_verdict(evaluation, evidence)
    if kind == "closing":
        altered = replace(evidence, closing={**evidence.closing, "balances_json": "{}"})
    else:
        altered = replace(
            evidence, certificate={**evidence.certificate, "native_manifest_ref": "altered"}
        )
    with pytest.raises(RuntimeError, match="replay"):
        await repo.record_certified_margin_cash_verdict(evaluation, altered)
    async with repo.session() as session:
        closing = await session.get(PortfolioMarginCashCut, verdict.pending.public_id)
        certificate = await session.get(
            PortfolioMarginCashCertificate, evidence.certificate["public_id"]
        )
        assert closing is not None and closing.balances_json == _BALANCES
        assert certificate is not None
        assert certificate.native_manifest_ref == evidence.certificate["native_manifest_ref"]
        assert await session.scalar(select(PortfolioReconciliationState.id)) == first


async def _change_current_sources(
    verdict: _PreparedVerdict, change: Literal["opening", "credential", "execution"]
) -> None:
    """Commit one independent source change after the candidate was captured."""
    now = verdict.evaluation["bus_time"]
    async with verdict.repository.session() as session:
        if change == "opening":
            new_id = str(uuid7())
            cut: MarginCashCutRow = {
                **verdict.evidence.closing,
                "is_opening": True,
                "public_id": new_id,
                "opening_generation_public_id": new_id,
            }
            await _record_opening(session, verdict.pending.scope, cut, verdict.opening["public_id"])
        elif change == "credential":
            previous = (
                await session.scalars(
                    select(WalletCredential).where(WalletCredential.public_id == _CREDENTIAL)
                )
            ).one()
            previous.known_to = now
            await session.flush()
            session.add(
                WalletCredential(
                    wallet_public_id=_WALLET,
                    exchange="kraken",
                    credential_type="api_key_secret",
                    encrypted_payload="rotated-synthetic-fixture",
                    session_id=_SESSION,
                    sequence_id=2,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                )
            )
        else:
            session.add(
                Execution(
                    order_public_id=str(uuid7()),
                    wallet_public_id=_WALLET,
                    exchange="kraken",
                    mode="live",
                    scope_sequence=1,
                    side="buy",
                    status="filled",
                    price=1.0,
                    size=1.0,
                    fee=0.0,
                    fee_asset="EUR",
                    executed_at=now,
                    session_id=_SESSION,
                    sequence_id=1,
                    timestamp=now,
                    known_to=KNOWN_TO_MAX,
                )
            )
        await session.commit()


@pytest.mark.parametrize("change", ["opening", "credential", "execution"])
async def test_certified_margin_writer_rolls_back_after_source_changes(
    verdict: _PreparedVerdict, change: Literal["opening", "credential", "execution"]
) -> None:
    """A changed source invalidates the append under the writer fence.

    Given: A posted candidate superseded by a new opening, credential or execution prefix.
    When: Its old comparison attempts to insert a closing cut and certified verdict.
    Then: No closing cut, certificate, disposition, verdict or reconciliation state survives.
    """
    await _change_current_sources(verdict, change)
    with pytest.raises(RuntimeError, match="no longer has current certificate authority"):
        await verdict.repository.record_certified_margin_cash_verdict(
            verdict.evaluation, verdict.evidence
        )
    await _assert_verdict_rolled_back(verdict)


async def _assert_verdict_rolled_back(verdict: _PreparedVerdict) -> None:
    """Witness absence of all closing evidence after the rejected writer transaction."""
    async with verdict.repository.session() as session:
        assert await session.get(PortfolioMarginCashCut, verdict.pending.public_id) is None
        assert await get_margin_cash_cut_loan_evidence(session, verdict.pending.public_id) is None
        assert (
            await session.get(
                PortfolioMarginCashCertificate, verdict.evidence.certificate["public_id"]
            )
            is None
        )
        assert await session.scalar(select(PortfolioMarginCashPendingDisposition)) is None
        assert await session.scalar(select(PortfolioReconciliationObservation)) is None
        assert await session.scalar(select(PortfolioReconciliationState)) is None


async def test_margin_writer_refuses_changed_verification_under_the_fence(
    verdict: _PreparedVerdict,
) -> None:
    """A different durable loan proof must stop both the cut and verdict from committing.

    Given: The prepared cut and the reconstructed cut use different native history digests.
    When: The fenced writer checks the durable source before publication.
    Then: The entire publication transaction rolls back.
    """

    async def reverify_changed(
        session: AsyncSession, pending: MarginCashPendingCapture, now: datetime
    ) -> MarginCashVerdictVerification:
        """Return the reconstructed proof with different native history."""
        current = await verdict.evidence.reverify(session, pending, now)
        return replace(
            current, loan_evidence=replace(current.loan_evidence, native_history_ref="c" * 64)
        )

    evidence = replace(verdict.evidence, reverify=reverify_changed)
    with pytest.raises(RuntimeError, match="evidence changed before publication"):
        await verdict.repository.record_certified_margin_cash_verdict(verdict.evaluation, evidence)
    await _assert_verdict_rolled_back(verdict)


async def _seed_stored_refusal(
    verdict: _PreparedVerdict, reason: str = "unsupported_posting"
) -> None:
    """Persist a lasting incomplete refusal after the fixture's current opening."""
    async with verdict.repository.session() as session:
        state = (
            await session.scalars(
                select(VenueAccountState).where(
                    VenueAccountState.wallet_public_id == verdict.pending.scope.wallet_public_id,
                    where_current_revision(VenueAccountState.known_to),
                )
            )
        ).one()
    evaluation = await record_margin_cash_fallback(
        verdict.repository,
        MarginCashFallback(
            verdict.pending.scope.wallet_public_id,
            state.id,
            state.session_id,
            state.sequence_id,
            verdict.pending.scope.method_config_public_id,
            verdict.pending.scope.method_config_revision_id,
            reason,
        ),
        verdict.evaluation["bus_time"],
    )
    assert evaluation is not None


async def _replacement_opening_write(
    verdict: _PreparedVerdict, *, store_refusal: bool = True
) -> MarginCashOpeningWrite:
    """Give the synthetic replacement a distinct, newer, stored loan baseline.

    Args:
        verdict: Earlier opening and a later retained capture.
        store_refusal: Persist a lasting incomplete refusal on the active opening first.

    Returns:
        A replacement whose proof callback agrees with its prepared loan evidence.
    """
    if store_refusal:
        await _seed_stored_refusal(verdict)
    prepared = verdict.evidence
    async with verdict.repository.session() as session, session.begin():
        baseline = await _seed_loan_baseline(
            session, verdict.pending.scope, verdict.evaluation["bus_time"], age=timedelta(minutes=1)
        )
    loan = replace(prepared.loan_evidence, baseline_public_id=baseline)
    opening = prepared.closing.copy()
    opening["is_opening"] = True
    opening["opening_generation_public_id"] = opening["public_id"]

    async def verify(
        session: AsyncSession, pending: MarginCashPendingCapture, now: datetime
    ) -> MarginCashVerdictVerification:
        """Verify account binding and substitute the replacement witness evidence.

        Args:
            session: Wallet-fenced transaction.
            pending: Candidate for the replacement opening.
            now: Clock of the proposed publication.

        Returns:
            The synthetic proof bound to the newer baseline.
        """
        return replace(await prepared.reverify(session, pending, now), loan_evidence=loan)

    return MarginCashOpeningWrite(
        opening, prepared.settled, loan, verdict.opening["public_id"], verify
    )


async def test_opening_writer_links_loan_evidence_and_advances_exact_predecessor(
    verdict: _PreparedVerdict,
) -> None:
    """Persist one opening and its loan observation in the same wallet transaction.

    Given: An earlier opening and a later independent captured cut in the same route.
    When: The new opening becomes the active generation and is then retried.
    Then: Only one transition and loan link exist, and the original candidate is consumed.
    """
    write = await _replacement_opening_write(verdict)
    opening = write.opening

    assert (
        await verdict.repository.record_certified_margin_cash_opening(write) == opening["public_id"]
    )
    assert (
        await verdict.repository.record_certified_margin_cash_opening(write) == opening["public_id"]
    )

    async with verdict.repository.session() as session, session.begin():
        recorded = await get_margin_cash_opening_head(session, _WALLET)
        assert recorded is not None
        assert recorded.opening_cut_public_id == opening["public_id"]
        assert recorded.previous_opening_cut_public_id == verdict.opening["public_id"]
        assert (
            await get_margin_cash_cut_loan_evidence(session, opening["public_id"])
            == write.loan_evidence
        )
        disposition = await session.get(
            PortfolioMarginCashPendingDisposition, verdict.pending.public_id
        )
        assert disposition is not None and disposition.reason == "margin_cash_opening_written"


@pytest.mark.parametrize("verdict", [1], indirect=True)
async def test_certified_margin_writer_rejects_an_ahead_of_ledger_boundary(
    verdict: _PreparedVerdict,
) -> None:
    """Reject an apparently settled boundary ahead of the committed execution ledger.

    Given: A matching pending capture, closing cut and certificate claiming execution one on an
        empty local execution ledger.
    When: The certified margin writer revalidates the current source.
    Then: The invented boundary is refused and all attempted closing evidence rolls back.
    """
    assert verdict.evaluation["source_watermark"] == 1
    async with verdict.repository.session() as session:
        assert await session.scalar(select(Execution.id)) is None
    with pytest.raises(RuntimeError, match="no longer has current certificate authority"):
        await verdict.repository.record_certified_margin_cash_verdict(
            verdict.evaluation, verdict.evidence
        )
    await _assert_verdict_rolled_back(verdict)
