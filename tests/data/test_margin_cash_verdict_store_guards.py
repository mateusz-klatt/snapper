"""Exercise the closed failure paths of the Kraken cash evidence store."""

import json
from dataclasses import replace
from datetime import timedelta
from typing import Literal
from unittest.mock import AsyncMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio.execution_chain import execution_chain_genesis
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.margin_cash_verdict_store import MarginCashOpeningWrite
from snapper.data.margin_cash_verdict_store import _certificate_row
from snapper.data.margin_cash_verdict_store import append_margin_cash_opening_evidence
from snapper.data.margin_cash_verdict_store import append_margin_cash_verdict_evidence
from snapper.data.margin_cash_verdict_store import load_margin_cash_certificate_lineage
from snapper.data.margin_cash_verdict_store import load_margin_cash_read_authority
from snapper.data.margin_cash_verdict_store import load_recent_margin_loan_baseline_scope
from snapper.data.margin_cash_verdict_store import require_margin_cash_bound_account_clock
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import VenueAccountObservation
from snapper.data.models import VenueAccountState
from snapper.data.models import VenueLedgerWindowObservation
from tests.data.test_margin_cash_verdict_store import _assert_verdict_rolled_back
from tests.data.test_margin_cash_verdict_store import _PreparedVerdict
from tests.data.test_margin_cash_verdict_store import _receipt
from tests.data.test_margin_cash_verdict_store import _replacement_opening_write
from tests.data.test_margin_cash_verdict_store import _seed_loan_baseline
from tests.data.test_margin_cash_verdict_store import _seed_stored_refusal
from tests.data.test_margin_cash_verdict_store import verdict as _verdict_fixture

verdict = _verdict_fixture


@pytest.mark.parametrize(
    ("opening", "check_sources", "expected_start"),
    [(True, True, 0), (False, True, 17), (False, False, 17)],
)
async def test_execution_prefix_keeps_continuations_incremental(
    verdict: _PreparedVerdict, opening: bool, check_sources: bool, expected_start: int
) -> None:
    """Keep the execution prefix independent of the batched ancestry check.

    Given: A wallet whose promoted predecessor already covers seventeen executions.
    When: A writer checks a fresh opening, a direct continuation or a fenced verdict.
    Then: Only a new opening starts at genesis and only the direct continuation reads ancestry.
    """
    repo = verdict.repository
    cut = verdict.evidence.closing.copy()
    cut["is_opening"] = opening
    cut["source_watermark"] = 19
    wallet = cut["wallet_public_id"]
    prior = PortfolioMarginCashCut(
        public_id=str(uuid7()),
        wallet_public_id=wallet,
        is_opening=False,
        source_watermark=17,
        source_chain_tip="prior-tip",
    )
    session = AsyncMock(spec=AsyncSession)
    session.scalar.return_value = 19
    session.get.return_value = prior
    with (
        patch.object(
            repo, "_fold_execution_chain_tip", return_value=cut["source_chain_tip"]
        ) as fold,
        patch(
            "snapper.data.repository.margin_cash_checkpoint_sources_are_current",
            return_value=not opening,
        ) as sources,
    ):
        await repo._require_margin_cash_execution_prefix(
            session, cut, prior.public_id, check_checkpoint_sources=check_sources
        )
    tip = execution_chain_genesis(wallet, "kraken", "live") if opening else prior.source_chain_tip
    fold.assert_awaited_once_with(session, wallet, "kraken", "live", expected_start, tip, 19)
    if check_sources and not opening:
        sources.assert_awaited_once_with(session, prior)
    else:
        sources.assert_not_awaited()


@pytest.mark.parametrize(
    ("payload", "reason"),
    (
        ([], "Invalid native margin receipt format"),
        ({"format": "kraken_legacy_offset"}, "Invalid native margin receipt format"),
        ({"format": "kraken_native_cursor_v1"}, "missing its terminal marker"),
        (
            {"format": "kraken_native_cursor_v1", "next_token": "continue"},
            "missing its terminal marker",
        ),
        (
            {"format": "kraken_native_cursor_v1", "next_token": None, "pages": [{}]},
            "has no account scope",
        ),
        (
            {
                "format": "kraken_native_cursor_v1",
                "next_token": None,
                "pages": [{}],
                "scope": {"account_id": "account", "credential_public_id": 17},
            },
            "contains invalid account scope",
        ),
    ),
)
async def test_malformed_completed_receipt_cannot_bind_a_loan_witness(
    verdict: _PreparedVerdict, payload: object, reason: str
) -> None:
    """Reject invalid pagination or account binding even on the latest completed row.

    Given: A stored receipt with a plausible window and incorrect native evidence.
    When: An operator tries to resolve the account for a loan witness.
    Then: The receipt cannot convey authority to bind that witness.
    """
    now = verdict.evaluation["bus_time"]
    receipt = _receipt(verdict.pending.scope, now - timedelta(seconds=18))
    receipt.pages_json = json.dumps(payload)
    async with verdict.repository.session() as session, session.begin():
        session.add(receipt)
        await session.flush()
        with pytest.raises(ValueError, match=reason):
            await load_recent_margin_loan_baseline_scope(session, receipt.wallet_public_id, now)


@pytest.mark.parametrize(
    ("change", "reason"),
    (
        ("physical_id", "points to a different account observation"),
        ("failed_attempt", "does not cover its account attempt"),
        ("premature_capture", "did not follow its account attempt"),
        ("extended_authority", "extends its ordinary account authority"),
        ("different_observation", "no matching immutable account observation"),
    ),
)
async def test_clock_binding_refuses_a_mismatched_account_attempt(
    verdict: _PreparedVerdict, change: str, reason: str
) -> None:
    """Require both physical identity and clocks of the original account attempt.

    Given: A saved pending capture whose account provenance differs from its stored attempt.
    When: The verifier resolves the exact source observation and deadline.
    Then: It refuses to certify using different, older or extended account evidence.
    """
    pending = verdict.pending
    async with verdict.repository.session() as session, session.begin():
        state = await session.get(VenueAccountState, pending.venue_account_state_id)
        observation = await session.get(
            VenueAccountObservation, pending.venue_account_observation_id
        )
        assert state is not None and observation is not None
        if change == "physical_id":
            pending = replace(pending, venue_account_state_id=pending.venue_account_state_id + 100)
        elif change == "failed_attempt":
            state.sync_status = "error"
        elif change == "premature_capture":
            pending = replace(pending, started_at=pending.started_at - timedelta(seconds=2))
        elif change == "extended_authority":
            until = pending.authoritative_until + timedelta(seconds=1)
            state.authoritative_until = until
            pending = replace(pending, authoritative_until=until)
        else:
            observation.wallet_public_id = str(uuid7())
        await session.flush()
        with pytest.raises(RuntimeError, match=reason):
            await require_margin_cash_bound_account_clock(session, pending)


@pytest.mark.parametrize(
    ("change", "reason"),
    (
        ("capture", "does not match its stored pending capture"),
        ("boundary", "does not match its settled cut boundary"),
    ),
)
async def test_mismatched_closing_evidence_creates_no_verdict(
    verdict: _PreparedVerdict, change: Literal["capture", "boundary"], reason: str
) -> None:
    """Refuse a closing cut that diverges from its pending capture or settlement.

    Given: Real persisted candidates and a contradictory closing proposal.
    When: The normal repository writer attempts to publish the verdict.
    Then: No cut, certificate, verdict, disposition or new state remains.
    """
    cut = verdict.evidence.closing.copy()
    if change == "capture":
        cut["balances_json"] = '{"ZEUR":"9"}'
    else:
        cut["terminal_receipt_id"] = verdict.opening["terminal_receipt_id"]
    with pytest.raises(RuntimeError, match=reason):
        await verdict.repository.record_certified_margin_cash_verdict(
            verdict.evaluation, replace(verdict.evidence, closing=cut)
        )
    await _assert_verdict_rolled_back(verdict)


def _opening_write(verdict: _PreparedVerdict) -> MarginCashOpeningWrite:
    """Prepare the next exact opening from the fixture's retained account attempt."""
    evidence = verdict.evidence
    cut = evidence.closing.copy()
    cut["is_opening"] = True
    cut["opening_generation_public_id"] = cut["public_id"]
    return MarginCashOpeningWrite(
        cut,
        evidence.settled,
        evidence.loan_evidence,
        verdict.opening["public_id"],
        evidence.reverify,
    )


@pytest.mark.parametrize(
    ("change", "reason"),
    (
        ("capture", "does not match its stored pending capture"),
        ("boundary", "changed before publication"),
        ("expired", "changed before publication"),
    ),
)
async def test_opening_rejects_mismatched_or_expired_evidence(
    verdict: _PreparedVerdict, change: str, reason: str
) -> None:
    """Require a real pending capture and the exact still-authoritative opening cut.

    Given: A fresh candidate with a modified generation, receipt or publication clock.
    When: The fenced evidence store attempts to write that opening cut.
    Then: The previously active opening and pending candidate are preserved.
    """
    write = _opening_write(verdict)
    now = verdict.evaluation["bus_time"]
    if change == "capture":
        write.opening["opening_generation_public_id"] = str(uuid7())
    elif change == "boundary":
        write.opening["terminal_receipt_id"] = verdict.opening["terminal_receipt_id"]
    else:
        now = write.settled.authoritative_until + timedelta(seconds=1)
    with pytest.raises(RuntimeError, match=reason):
        async with verdict.repository.session() as session, session.begin():
            await append_margin_cash_opening_evidence(session, write, now=now)
    await _assert_verdict_rolled_back(verdict)


async def test_opening_replay_refuses_a_different_previous_generation(
    verdict: _PreparedVerdict,
) -> None:
    """Keep the stored transition's causal link on retry.

    Given: A committed opening with a known previous generation.
    When: A retry claims that the same opening had no predecessor.
    Then: The store rejects the contradictory replay and still accepts the exact replay.
    """
    write = await _replacement_opening_write(verdict)
    assert (
        await verdict.repository.record_certified_margin_cash_opening(write)
        == write.opening["public_id"]
    )
    changed = replace(write, expected_previous_opening_cut_public_id=None)
    with pytest.raises(RuntimeError, match="Conflicting margin cash opening replay"):
        await verdict.repository.record_certified_margin_cash_opening(changed)
    assert (
        await verdict.repository.record_certified_margin_cash_opening(write)
        == write.opening["public_id"]
    )


async def _assert_replacement_rolled_back(verdict: _PreparedVerdict) -> None:
    """Confirm a refused replacement left cuts, transitions, and pending disposition untouched."""
    async with verdict.repository.session() as session:
        cuts = (await session.scalars(select(PortfolioMarginCashCut))).all()
        assert [row.public_id for row in cuts] == [verdict.opening["public_id"]]
        head = await get_margin_cash_opening_head(session, verdict.pending.scope.wallet_public_id)
        assert head is not None and head.opening_cut_public_id == verdict.opening["public_id"]
        assert (
            await session.get(PortfolioMarginCashPendingDisposition, verdict.pending.public_id)
            is None
        )


@pytest.mark.parametrize(
    ("defect", "reason"),
    [
        ("same-id", "cash_reopen_requires_newer_loan_baseline"),
        ("same-time", "cash_reopen_requires_newer_loan_baseline"),
        ("missing-baseline", "cash_loan_baseline_missing"),
    ],
)
async def test_replacement_writer_requires_a_distinct_later_baseline(
    verdict: _PreparedVerdict, defect: str, reason: str
) -> None:
    """Recheck the original and proposed witnesses in the writer transaction.

    Given:
        A replacement proposed with a reused, contemporaneous or missing baseline.
    When:
        The wallet-fenced writer reads the supplied loan evidence.
    Then:
        The exact predecessor remains and no part of the replacement commits.
    """
    await _seed_stored_refusal(verdict)
    write = _opening_write(verdict)
    if defect == "same-time":
        async with verdict.repository.session() as session, session.begin():
            baseline_id = await _seed_loan_baseline(
                session, verdict.pending.scope, verdict.evaluation["bus_time"]
            )
        write = replace(
            write, loan_evidence=replace(write.loan_evidence, baseline_public_id=baseline_id)
        )
    elif defect == "missing-baseline":
        write = replace(
            write, loan_evidence=replace(write.loan_evidence, baseline_public_id=str(uuid7()))
        )
    with pytest.raises(RuntimeError, match=reason):
        await verdict.repository.record_certified_margin_cash_opening(write)
    await _assert_replacement_rolled_back(verdict)


async def test_replacement_writer_requires_earlier_opening_loan_evidence(
    verdict: _PreparedVerdict,
) -> None:
    """Fail closed if the writer cannot read the predecessor's loan link.

    Given:
        A prepared replacement and a predecessor missing its earlier loan evidence.
    When:
        The wallet-fenced writer compares the dates of the two baselines.
    Then:
        It refuses the replacement and leaves the candidate unconsumed.
    """
    write = await _replacement_opening_write(verdict)
    with (
        patch("snapper.data.repository.get_margin_cash_cut_loan_evidence", return_value=None),
        pytest.raises(RuntimeError, match="^cash_opening_evidence_missing$"),
    ):
        await verdict.repository.record_certified_margin_cash_opening(write)
    await _assert_replacement_rolled_back(verdict)


@pytest.mark.parametrize("case", ["absent", "passing", "stale", "missing-previous"])
async def test_replacement_writer_requires_stored_lasting_refusal(
    verdict: _PreparedVerdict, case: str
) -> None:
    """Refuse a replacement opening unless a lasting refusal is already stored after the opening.

    Given:
        A replacement opening write with a valid newer loan baseline.
    When:
        No reconciliation state exists, the newest state is a passing refusal, the stored
        refusal predates the current opening, or the predecessor cut is missing.
    Then:
        The wallet-fenced writer refuses publication and leaves no partial state.
    """
    write = await _replacement_opening_write(verdict, store_refusal=False)
    if case == "passing":
        await _seed_stored_refusal(verdict, reason="ledger_backlog")
    elif case == "stale":
        await _seed_stored_refusal(verdict, reason="unsupported_posting")
        async with verdict.repository.session() as session, session.begin():
            row = (await session.scalars(select(PortfolioReconciliationState))).one()
            row.timestamp = verdict.evaluation["bus_time"] - timedelta(minutes=5)
    elif case == "missing-previous":
        async with verdict.repository.session() as session:
            with pytest.raises(RuntimeError, match="^cash_opening_evidence_missing$"):
                await verdict.repository.require_margin_cash_reopen_refusal_stored(
                    session, verdict.pending.scope.wallet_public_id, str(uuid7())
                )
        return
    with pytest.raises(RuntimeError, match="^cash_reopen_requires_stored_refusal$"):
        await verdict.repository.record_certified_margin_cash_opening(write)
    await _assert_replacement_rolled_back(verdict)


def test_certificate_projection_refuses_an_invalid_outcome(verdict: _PreparedVerdict) -> None:
    """Keep invalid outcomes outside the typed read model.

    Given: An ORM object carrying an outcome forbidden by the current database constraint.
    When: The decoder attempts to use that object as a cash certificate.
    Then: It refuses to convert the untrusted outcome.
    """
    certificate = PortfolioMarginCashCertificate(
        **{**verdict.evidence.certificate, "evaluation_status": "error"}
    )
    with pytest.raises(RuntimeError, match="certificate has an invalid outcome"):
        _certificate_row(certificate)


async def test_certificate_lookup_refuses_a_malformed_id_and_handles_absence(
    verdict: _PreparedVerdict,
) -> None:
    """Distinguish a missing certificate from an invalid certificate identifier.

    Given: A repository before its pending candidate has been certified.
    When: A reader asks for a well-formed absent ID, a bad ID, or authority without an ID.
    Then: An absent certificate conveys no authority and malformed identity is refused.
    """
    async with verdict.repository.session() as session:
        assert await load_margin_cash_certificate_lineage(session, str(uuid7())) is None
        with pytest.raises(RuntimeError, match="Invalid margin cash certificate identity"):
            await load_margin_cash_certificate_lineage(session, "not-a-uuid")
        config = await session.get(
            PortfolioReconciliationMethodConfig, verdict.pending.scope.method_config_revision_id
        )
        assert config is not None
        authority = await load_margin_cash_read_authority(session, None, config)
        assert authority.lineage is None
        assert not authority.source_is_current


@pytest.mark.parametrize("missing_opening", [False, True])
async def test_certificate_lookup_refuses_a_missing_cut_link(
    verdict: _PreparedVerdict, missing_opening: bool
) -> None:
    """Exercise the decoder when inconsistent storage returns only one named cut.

    Given: A simulated lookup of a legacy orphan certificate outside current FK guarantees.
    When: The loader resolves its immutable opening and closing cut references.
    Then: Either missing dependency invalidates the certificate lineage.
    """
    session = AsyncMock(spec=AsyncSession)
    opening = PortfolioMarginCashCut(**verdict.opening)
    closing = PortfolioMarginCashCut(**verdict.evidence.closing)
    certificate = PortfolioMarginCashCertificate(**verdict.evidence.certificate)
    session.get.side_effect = [
        certificate,
        None if missing_opening else opening,
        closing if missing_opening else None,
    ]
    with pytest.raises(RuntimeError, match="certificate lacks its exact cuts"):
        await load_margin_cash_certificate_lineage(session, certificate.public_id)


async def test_corrupt_native_receipt_payload_invalidates_certificate_lineage(
    verdict: _PreparedVerdict,
) -> None:
    """Require syntactically valid account scope on the stored terminal receipt.

    Given: A linked certificate whose terminal receipt is corrupt despite its row identity.
    When: A reader loads the certificate lineage from the actual database rows.
    Then: No native terminal authority is granted.
    """
    certificate_id = verdict.evidence.certificate["public_id"]
    async with verdict.repository.session() as session, session.begin():
        await append_margin_cash_verdict_evidence(
            session, verdict.evidence, now=verdict.evaluation["bus_time"]
        )
        receipt = await session.get(
            VenueLedgerWindowObservation, verdict.evidence.closing["terminal_receipt_id"]
        )
        assert receipt is not None
        receipt.pages_json = "truncated-json"
        await session.flush()
        with pytest.raises(RuntimeError, match="lacks a terminal receipt for its native scope"):
            await load_margin_cash_certificate_lineage(session, certificate_id)


@pytest.mark.parametrize("change", ["short_window", "overlapping_gap", "inactive_method"])
async def test_read_authority_demotes_short_or_interrupted_native_evidence(
    verdict: _PreparedVerdict, change: str
) -> None:
    """Resolve existing lineage without retaining authority after evidence is incomplete.

    Given: A stored certificate and a shortened receipt, later gap, or removed active method.
    When: The reader evaluates the native and method prerequisites at read time.
    Then: The stored lineage remains auditable and the read loses current authority.
    """
    certificate_id = verdict.evidence.certificate["public_id"]
    now = verdict.evaluation["bus_time"]
    async with verdict.repository.session() as session, session.begin():
        await append_margin_cash_verdict_evidence(session, verdict.evidence, now=now)
        config = await session.get(
            PortfolioReconciliationMethodConfig, verdict.pending.scope.method_config_revision_id
        )
        assert config is not None
        if change == "short_window":
            receipt = await session.get(
                VenueLedgerWindowObservation, verdict.evidence.closing["terminal_receipt_id"]
            )
            assert receipt is not None
            receipt.window_end = int(verdict.evidence.closing["cutoff_text"]) - 1
        elif change == "overlapping_gap":
            gap = _receipt(verdict.pending.scope, now)
            gap.evidence_status = "ledger_cursor_gap"
            session.add(gap)
        else:
            config = None
        await session.flush()
        authority = await load_margin_cash_read_authority(session, certificate_id, config)
        assert authority.lineage is not None
        assert not authority.source_is_current
