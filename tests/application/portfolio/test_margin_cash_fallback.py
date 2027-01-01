"""Verify weak Kraken verdicts against real account snapshots and certified cash evidence."""

import asyncio
import inspect
import re
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio import margin_round_trips
from snapper.application.portfolio.margin_cash_fallback import MarginCashFallback
from snapper.application.portfolio.margin_cash_fallback import PreservedMarginCashVerdict
from snapper.application.portfolio.margin_cash_fallback import _current_certified_verdict_id
from snapper.application.portfolio.margin_cash_fallback import _incomplete
from snapper.application.portfolio.margin_cash_fallback import record_margin_cash_fallback
from snapper.application.portfolio.reconciliation_view import build_portfolio_reconciliation_view
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_pending import append_margin_cash_pending
from snapper.data.margin_cash_verdict_store import MarginCashVerdictVerification
from snapper.data.margin_cash_verdict_store import require_margin_cash_bound_account_clock
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import VenueAccountState
from snapper.data.repository import SQLAlchemyRepository
from tests.data import test_margin_cash_verdict_store as fixtures

cash_verdict = fixtures.verdict


async def _request(case: fixtures._PreparedVerdict) -> MarginCashFallback:
    """Use the newer physical poll in the certified writer's historical-cut fixture."""
    async with case.repository.session() as session:
        state = (
            await session.scalars(
                select(VenueAccountState).where(VenueAccountState.known_to == KNOWN_TO_MAX)
            )
        ).one()
        assert state.id != case.pending.venue_account_state_id
        return MarginCashFallback(
            state.wallet_public_id,
            state.id,
            state.session_id,
            state.sequence_id,
            case.pending.scope.method_config_public_id,
            case.pending.scope.method_config_revision_id,
            "missing_anchor",
        )


async def _count(repo: SQLAlchemyRepository) -> int:
    """Count all committed observations, including historical versions."""
    async with repo.session() as session:
        return await session.scalar(select(func.count(PortfolioReconciliationObservation.id))) or 0


async def _refresh_account(
    repo: SQLAlchemyRepository, previous: MarginCashFallback, observed_at: datetime
) -> MarginCashFallback:
    """Commit a newer ordinary snapshot with the same cash and flat positions."""
    sequence = previous.sequence_id + 1
    state_id = await repo.record_venue_account_snapshot(
        {
            "wallet_public_id": previous.wallet_public_id,
            "exchange": "kraken",
            "mode": "live",
            "balance_status": "observed",
            "position_status": "observed",
            "valuation_status": "native_only",
            "balances_json": fixtures._BALANCES,
            "open_positions_json": "[]",
            "balance_observed_at": observed_at,
            "position_observed_at": observed_at,
            "authoritative_until": observed_at + timedelta(minutes=5),
            "error": None,
            "session_id": previous.session_id,
            "sequence_id": sequence,
            "bus_time": observed_at,
        }
    )
    return replace(previous, state_id=state_id, sequence_id=sequence)


async def _certify_recovery(
    case: fixtures._PreparedVerdict, previous: MarginCashFallback, observed_at: datetime
) -> datetime:
    """Certify a new cut on the live repository writer using the established fixture proof."""
    repo = case.repository
    snapshot = await _refresh_account(repo, previous, observed_at)
    scope = case.pending.scope
    cut_at = observed_at + timedelta(seconds=5)
    receipt = fixtures._receipt(scope, cut_at)
    async with repo.session() as session:
        state = await session.get(VenueAccountState, snapshot.state_id)
        assert state is not None
        pending = fixtures._candidate(scope, state, cut_at)
        session.add(receipt)
        assert await append_margin_cash_pending(session, pending)
        await session.commit()

    closing = fixtures._cut(pending, receipt, case.opening["public_id"], opening=False)
    certificate = case.evidence.certificate.copy()
    certificate["public_id"] = str(uuid7())
    certificate["closing_cut_public_id"] = closing["public_id"]
    certificate["native_manifest_ref"] = "synthetic-recovery-terminal-chain"
    certificate["authoritative_until"] = pending.authoritative_until
    settled = replace(
        case.evidence.settled,
        terminal_receipt_id=receipt.observation_id,
        cutoff_text=closing["cutoff_text"],
        authoritative_until=pending.authoritative_until,
    )
    loan = replace(case.evidence.loan_evidence, cut_public_id=closing["public_id"])

    async def reverify(
        session: AsyncSession, candidate: MarginCashPendingCapture, checked_at: datetime
    ) -> MarginCashVerdictVerification:
        """Check the new physical snapshot before accepting the fixture's venue proof."""
        assert candidate == pending
        assert await require_margin_cash_bound_account_clock(session, candidate) < checked_at
        return MarginCashVerdictVerification(settled, loan, certificate["native_manifest_ref"])

    checked_at = receipt.completed_at + timedelta(seconds=1)
    evaluation = fixtures._evaluation(checked_at, closing, certificate)
    evaluation["sequence_id"] = snapshot.sequence_id
    evidence = replace(
        case.evidence,
        closing=closing,
        certificate=certificate,
        settled=settled,
        loan_evidence=loan,
        reverify=reverify,
    )
    with patch("snapper.data.repository.datetime", wraps=datetime) as clock:
        clock.now.return_value = checked_at
        await repo.record_certified_margin_cash_verdict(evaluation, evidence)
    return checked_at


def test_fallback_only_declassifies_known_reason_codes() -> None:
    """Check that the public reason is drawn from bounded constants.

    Given: Known refusal codes and an untrusted upstream exception description.
    When: Each is projected into the same weak evaluation.
    Then: Known codes survive exactly and free text is discarded.
    """
    request = MarginCashFallback(str(uuid7()), 1, str(uuid7()), 3, str(uuid7()), 5, "invalid")
    now = datetime.now(UTC)
    for reason in (
        "margin_execution",
        "missing_anchor",
        "unsupported_posting",
        "ledger_cursor_gap",
        "order_interrupted_capture",
        "missing_ledger_receipt",
        "cash_checkpoint_conflict",
        "cash_checkpoint_source_revoked",
        "cash_history_gap",
        "cash_opening_scope_changed",
        "operator_review_required",
        "receipt_history_limit_exceeded",
        "receipt_posting_limit_exceeded",
        "stored_posting_limit_exceeded",
        "window_chain_gap",
        "witness_outside_window",
    ):
        assert _incomplete(replace(request, reason=reason), now)["error"] == reason
    unsafe = replace(request, reason="ledger_cursor_gap: private upstream payload")
    assert _incomplete(unsafe, now)["error"] == "observation_failed"


def test_every_refusal_of_a_trade_with_leverage_reaches_the_page() -> None:
    """A new refusal must not end as a failed observation because its name is unknown.

    Given: All names with which the comparison of trades with leverage can refuse.
    When: Each is projected into a weak evaluation.
    Then: The page gets the exact name.
    """
    request = MarginCashFallback(str(uuid7()), 1, str(uuid7()), 3, str(uuid7()), 5, "invalid")
    names = set(re.findall(r'"(margin_[a-z_]+)"', inspect.getsource(margin_round_trips)))
    assert "margin_rollover_unproven" in names
    for reason in names | {
        "ambiguous_trade_legs",
        "rounding_unproven",
        "unattributed_trade_legs",
        "unsupported_result_asset",
    }:
        assert _incomplete(replace(request, reason=reason), datetime.now(UTC))["error"] == reason


async def test_invalid_fallback_keys_never_acquire_wallet_locks() -> None:
    """Reject ambiguous wallet spelling, clocks and physical keys before database access.

    Given: A weak observation whose scope has not been validated.
    When: The supplied identity or clock cannot select a unique ordered evaluation.
    Then: The repository is never opened.
    """
    repo = AsyncMock(spec=SQLAlchemyRepository)
    request = MarginCashFallback(
        str(uuid7()), 1, str(uuid7()), 3, str(uuid7()), 5, "missing_anchor"
    )
    now = datetime.now(UTC)
    for invalid in (
        replace(request, wallet_public_id="not-a-uuid"),
        replace(request, wallet_public_id=request.wallet_public_id.replace("-", "")),
        replace(request, state_id=True),
        replace(request, sequence_id=0),
        replace(request, method_config_revision_id=-1),
    ):
        assert await record_margin_cash_fallback(repo, invalid, now) is None
    assert await record_margin_cash_fallback(repo, request, now.replace(tzinfo=None)) is None
    repo.session.assert_not_called()


async def test_fallback_is_durable_evidence_free_and_race_safe(
    cash_verdict: fixtures._PreparedVerdict,
) -> None:
    """Publish exactly one incomplete result for a current account poll.

    Given: An active Kraken wallet with an older retained pending capture.
    When: Two engines concurrently publish the same poll before a conflicting replay.
    Then: The first cause is durable and the public view has no full evidence.
    """
    repo = cash_verdict.repository
    request = await _request(cash_verdict)
    now = cash_verdict.evaluation["bus_time"]
    peer = SQLAlchemyRepository(repo.db_url, caller_disposes=True)
    try:
        results = await asyncio.gather(
            record_margin_cash_fallback(repo, request, now),
            record_margin_cash_fallback(peer, request, now),
        )
    finally:
        await peer.engine.dispose()
    assert results.count(None) == 1 and _incomplete(request, now) in results
    conflict = replace(request, reason="ledger_backlog")
    assert await record_margin_cash_fallback(repo, conflict, now) is None
    assert await _count(repo) == 1
    (context,) = await repo.get_portfolio_reconciliation_read_contexts([request.wallet_public_id])
    view = build_portfolio_reconciliation_view(context, now)
    assert view.method == "margin_ledger_replay"
    assert view.evaluation_status == view.effective_status == "incomplete"
    assert view.error == "missing_anchor" and view.current_observation_id is not None
    assert view.venue_account_observation_id is view.venue_account_state_public_id is None
    assert view.authoritative_until is view.last_full_observation_id is None
    assert not view.is_authoritative and view.open_drift_episode is None


async def test_fallback_rejects_replaced_poll_or_configuration(
    cash_verdict: fixtures._PreparedVerdict,
) -> None:
    """A stable wallet or public method ID cannot stand in for the physical version.

    Given: A historical snapshot, current snapshot and an exact configured method.
    When: A request names the earlier row, a foreign poll, changed method or outdated instant.
    Then: No fallback is recorded, including after the last active snapshot has retired.
    """
    repo = cash_verdict.repository
    request = await _request(cash_verdict)
    now = cash_verdict.evaluation["bus_time"]
    for invalid in (
        replace(request, state_id=cash_verdict.pending.venue_account_state_id),
        replace(request, sequence_id=request.sequence_id + 1),
        replace(request, session_id=str(uuid7())),
        replace(request, method_config_public_id=str(uuid7())),
        replace(request, method_config_revision_id=request.method_config_revision_id + 1),
    ):
        assert await record_margin_cash_fallback(repo, invalid, now) is None
    assert await record_margin_cash_fallback(repo, request, now - timedelta(minutes=1)) is None
    async with repo.session() as session:
        state = await session.get(VenueAccountState, request.state_id)
        assert state is not None
        prior = cash_verdict.pending.venue_account_observation_id
        state.current_attempt_observation_id = prior
        state.balance_payload_source_observation_id = prior
        state.position_payload_source_observation_id = prior
        await session.commit()
    assert await record_margin_cash_fallback(repo, request, now) is None
    async with repo.session() as session:
        state = await session.get(VenueAccountState, request.state_id)
        assert state is not None
        state.known_to = now
        await session.commit()
    assert await record_margin_cash_fallback(repo, request, now) is None
    assert await _count(repo) == 0


async def test_obsolete_poll_does_not_override_a_newer_reconciliation(
    cash_verdict: fixtures._PreparedVerdict,
) -> None:
    """Return no publication signal for a stale delivery.

    Given: A newer evaluation committed by a separate settlement identity.
    When: An otherwise current physical poll completes late.
    Then: Neither a second observation nor a post-commit notification is produced.
    """
    repo = cash_verdict.repository
    request = await _request(cash_verdict)
    now = cash_verdict.evaluation["bus_time"]
    newer = replace(request, sequence_id=request.sequence_id + 1, reason="ledger_backlog")
    await repo.record_portfolio_reconciliation(_incomplete(newer, now))
    assert await record_margin_cash_fallback(repo, request, now) is None
    assert await _count(repo) == 1


async def test_new_failed_snapshot_replaces_a_legacy_unsupported_status(
    cash_verdict: fixtures._PreparedVerdict,
) -> None:
    """Keep the new reason visible after an account poll retained older balances.

    Given: The older physical row has a legacy implementation error.
    When: A failed poll takes its place and the earlier fallback also finishes late.
    Then: Only the current poll reports incomplete, without any borrowed authority.
    """
    repo = cash_verdict.repository
    old = await _request(cash_verdict)
    now = cash_verdict.evaluation["bus_time"]
    legacy = _incomplete(old, now)
    legacy["evaluation_status"] = "error"
    legacy["error"] = "margin_ledger_replay_not_implemented"
    await repo.record_portfolio_reconciliation(legacy)
    sequence = old.sequence_id + 1
    state_id = await repo.record_venue_account_snapshot(
        {
            "wallet_public_id": old.wallet_public_id,
            "exchange": "kraken",
            "mode": "live",
            "balance_status": "error",
            "position_status": "error",
            "valuation_status": "native_only",
            "balances_json": None,
            "open_positions_json": None,
            "balance_observed_at": None,
            "position_observed_at": None,
            "authoritative_until": None,
            "error": "failed",
            "session_id": old.session_id,
            "sequence_id": sequence,
            "bus_time": now,
        }
    )
    request = replace(old, state_id=state_id, sequence_id=sequence, reason="capture_unavailable")
    assert await record_margin_cash_fallback(repo, old, now) is None
    assert await record_margin_cash_fallback(repo, request, now) == _incomplete(request, now)
    (context,) = await repo.get_portfolio_reconciliation_read_contexts([old.wallet_public_id])
    view = build_portfolio_reconciliation_view(context, now)
    assert view.effective_status == "incomplete" and view.error == "capture_unavailable"
    assert not view.is_authoritative and view.last_full_observation_id is None


@pytest.mark.parametrize("mismatch", [False, True])
async def test_concurrent_certified_result_survives_until_its_deadline(
    cash_verdict: fixtures._PreparedVerdict, mismatch: bool
) -> None:
    """Protect an authoritative result even after the physical account snapshot changes.

    Given: A full verdict for an earlier capture and a failed poll with a newer sequence.
    When: The settlement commits first, then the poll reports a failure at and after expiry.
    Then: Only the expired result can be superseded, preserving the original drift streak.
    """
    repo = cash_verdict.repository
    request = await _request(cash_verdict)
    now = cash_verdict.evaluation["bus_time"]
    if mismatch:
        cash_verdict.evidence.certificate["evaluation_status"] = "mismatched"
        cash_verdict.evaluation["evaluation_status"] = "mismatched"
        cash_verdict.evaluation["expected_json"] = '{"ZEUR":"9.0000"}'
        cash_verdict.evaluation["difference_json"] = '{"ZEUR":"1.0000"}'
    _, skipped = await asyncio.gather(
        repo.record_certified_margin_cash_verdict(cash_verdict.evaluation, cash_verdict.evidence),
        record_margin_cash_fallback(repo, request, now),
    )
    (before,) = await repo.get_portfolio_reconciliation_read_contexts([request.wallet_public_id])
    view_before = build_portfolio_reconciliation_view(before, now)
    assert view_before.is_authoritative and view_before.current_observation_id is not None
    retained = PreservedMarginCashVerdict(view_before.current_observation_id)
    assert skipped == retained
    deadline = cash_verdict.pending.authoritative_until
    assert await record_margin_cash_fallback(repo, request, deadline) == retained
    assert await _count(repo) == 1
    late = deadline + timedelta(microseconds=1)
    assert await record_margin_cash_fallback(repo, request, late) is not None
    (after,) = await repo.get_portfolio_reconciliation_read_contexts([request.wallet_public_id])
    state = after["state"]
    assert state is not None and before["state"] is not None
    assert state["last_full_observation_id"] == before["state"]["current_observation_id"]
    assert state["consecutive_full_mismatches"] == int(mismatch)
    view = build_portfolio_reconciliation_view(after, late)
    assert view.effective_status == "incomplete" and view.error == "missing_anchor"
    assert not view.is_authoritative and view.expected is None and view.last_full_outcome is None


async def test_deferred_trade_balance_refusal_survives_expiry_without_another_poll(
    cash_verdict: fixtures._PreparedVerdict,
) -> None:
    """Keep a public capture diagnostic once the original certificate expires.

    Given: A valid Kraken cash certificate and a newer poll whose TradeBalance timed out.
    When: A fresh reader checks the wallet on both sides of the certificate deadline.
    Then: The valid result survives through its deadline and only the reason remains afterward,
        also when newer account entries have moved the source of that result.
    """
    repo = cash_verdict.repository
    request = replace(await _request(cash_verdict), reason="trade_balance_unavailable")
    now = cash_verdict.evaluation["bus_time"]
    await repo.record_certified_margin_cash_verdict(cash_verdict.evaluation, cash_verdict.evidence)
    await record_margin_cash_fallback(repo, request, now)
    assert await _count(repo) == 1
    reader = SQLAlchemyRepository(repo.db_url, caller_disposes=True)
    try:
        (context,) = await reader.get_portfolio_reconciliation_read_contexts(
            [request.wallet_public_id]
        )
    finally:
        await reader.engine.dispose()
    deadline = cash_verdict.pending.authoritative_until
    current = build_portfolio_reconciliation_view(context, deadline)
    assert current.is_authoritative and current.effective_status == "matched"
    assert current.error is None
    late = deadline + timedelta(microseconds=1)
    stale = build_portfolio_reconciliation_view(context, late)
    assert (stale.effective_status, stale.error) == ("stale", "trade_balance_unavailable")
    assert not stale.is_authoritative
    assert stale.expected is stale.actual is stale.difference is stale.tolerance is None
    assert stale.last_full_observation_id is None
    assert context["account_state"]["balance_status"] == "observed"
    assert context["account_state"]["balances_json"] == fixtures._BALANCES

    refusal = context["margin_capture_refusal"]
    for inapplicable in (
        replace(refusal, wallet_public_id=str(uuid7())),
        replace(refusal, verdict_observation_id=refusal.verdict_observation_id + 1),
        replace(refusal, method_config_revision_id=refusal.method_config_revision_id + 1),
        replace(refusal, evaluated_at=now - timedelta(microseconds=1)),
        replace(refusal, evaluated_at=late + timedelta(microseconds=1)),
        replace(refusal, reason="private exchange response"),
    ):
        assert (
            build_portfolio_reconciliation_view(
                {**context, "margin_capture_refusal": inapplicable}, late
            ).error
            is None
        )
    authority = context["margin_authority"]
    assert authority is not None
    for ineligible in (
        replace(authority, opening_is_current=False),
        replace(authority, credential_is_current=False),
    ):
        assert (
            build_portfolio_reconciliation_view(
                {**context, "margin_authority": ineligible}, late
            ).error
            is None
        )
    moved = build_portfolio_reconciliation_view(
        {**context, "margin_authority": replace(authority, source_is_current=False)}, late
    )
    assert (moved.effective_status, moved.error) == ("stale", "trade_balance_unavailable")
    assert not moved.is_authoritative


async def test_newest_deferred_refusal_is_replaced_by_a_new_certified_verdict(
    cash_verdict: fixtures._PreparedVerdict,
) -> None:
    """Expose the latest capture diagnostic until a fresh comparison succeeds.

    Given: A valid Kraken verdict and an ordinary poll whose TradeBalance timed out.
    When: Another successful balance poll encounters a different capture refusal, then a later
        eligible capture certifies a new comparison on the same wallet.
    Then: Expiry shows the newer reason without adding a verdict, and the recovered comparison
        never inherits the old diagnostic.
    """
    repo = cash_verdict.repository
    request = replace(await _request(cash_verdict), reason="trade_balance_unavailable")
    now = cash_verdict.evaluation["bus_time"]
    await repo.record_certified_margin_cash_verdict(cash_verdict.evaluation, cash_verdict.evidence)
    wallets = [request.wallet_public_id]
    (certified,) = await repo.get_portfolio_reconciliation_read_contexts(wallets)
    assert certified["state"] is not None
    retained = PreservedMarginCashVerdict(certified["state"]["current_observation_id"])
    assert await record_margin_cash_fallback(repo, request, now) == retained

    refreshed_at = now + timedelta(seconds=1)
    refreshed = await _refresh_account(repo, request, refreshed_at)
    newest = replace(refreshed, reason="open_orders_unavailable")
    assert await record_margin_cash_fallback(repo, newest, refreshed_at) == retained
    assert await record_margin_cash_fallback(repo, request, refreshed_at) is None
    assert await _count(repo) == 1

    (before,) = await repo.get_portfolio_reconciliation_read_contexts(wallets)
    prior_refusal = before["margin_capture_refusal"]
    assert prior_refusal.account_state_id == newest.state_id
    assert before["account_state"]["balance_status"] == "observed"
    assert before["account_state"]["balances_json"] == fixtures._BALANCES
    assert before["account_state"]["balance_observed_at"] == refreshed_at
    deadline = cash_verdict.pending.authoritative_until
    current = build_portfolio_reconciliation_view(before, deadline)
    assert current.is_authoritative and current.error is None
    stale = build_portfolio_reconciliation_view(before, deadline + timedelta(microseconds=1))
    assert (stale.effective_status, stale.error) == ("stale", newest.reason)
    assert not stale.is_authoritative and stale.expected is stale.actual is None

    recovered_at = await _certify_recovery(cash_verdict, newest, deadline + timedelta(seconds=1))
    assert await _count(repo) == 2
    (after,) = await repo.get_portfolio_reconciliation_read_contexts(wallets)
    recovered = build_portfolio_reconciliation_view(after, recovered_at)
    assert recovered.is_authoritative and recovered.effective_status == "matched"
    assert recovered.current_observation_id != prior_refusal.verdict_observation_id
    assert recovered.error is None and recovered.authoritative_until is not None
    later = recovered.authoritative_until + timedelta(microseconds=1)
    expired = build_portfolio_reconciliation_view(after, later)
    assert (expired.effective_status, expired.error) == ("stale", None)


async def test_fallback_rechecks_the_current_certificate_source(
    cash_verdict: fixtures._PreparedVerdict,
) -> None:
    """A nominally fresh closing certificate can lose execution authority.

    Given: A full verdict and a later execution advancing the local source.
    When: The new poll reports a margin execution before the prior deadline.
    Then: The durable cause replaces the revoked result without exposing its retained detail.
    """
    repo = cash_verdict.repository
    request = replace(await _request(cash_verdict), reason="margin_execution")
    now = cash_verdict.evaluation["bus_time"]
    await repo.record_certified_margin_cash_verdict(cash_verdict.evaluation, cash_verdict.evidence)
    await fixtures._change_current_sources(cash_verdict, "execution")
    assert await record_margin_cash_fallback(repo, request, now) == _incomplete(request, now)
    (context,) = await repo.get_portfolio_reconciliation_read_contexts([request.wallet_public_id])
    view = build_portfolio_reconciliation_view(context, now)
    assert view.effective_status == "incomplete" and view.error == "margin_execution"
    assert not view.is_authoritative and view.difference is None


@pytest.mark.parametrize(
    "reason",
    [
        "account_capture_credit_not_excluded",
        "account_capture_open_orders_not_excluded",
        "account_capture_position_not_flat",
        "balance_scale_mismatch",
        "cash_checkpoint_source_revoked",
        "cash_loan_baseline_scope_mismatch",
        "credit_line_unsupported",
        "duplicate_balance",
        "inventory_coverage",
        "margin_rollover_unproven",
        "posting_scale_mismatch",
        "receipt_posting_not_stored",
        "source_version_conflict",
        "stored_posting_missing",
        "unattributed_trade_legs",
        "unknown_asset",
        "unsupported_asset_class",
        "window_chain_overlap_mismatch",
    ],
)
async def test_contradictory_evidence_ends_a_verdict_that_is_still_valid(
    cash_verdict: fixtures._PreparedVerdict, reason: str
) -> None:
    """Revoke a prior verdict when its supporting evidence becomes unreliable.

    Given: A full verdict before its deadline.
    When: The next poll contradicts the verified account, ledger or checkpoint evidence.
    Then: The page shows this reason at once and no longer the old verdict.
    """
    repo = cash_verdict.repository
    request = replace(await _request(cash_verdict), reason=reason)
    now = cash_verdict.evaluation["bus_time"]
    await repo.record_certified_margin_cash_verdict(cash_verdict.evaluation, cash_verdict.evidence)
    assert await record_margin_cash_fallback(repo, request, now) == _incomplete(request, now)
    (context,) = await repo.get_portfolio_reconciliation_read_contexts([request.wallet_public_id])
    view = build_portfolio_reconciliation_view(context, now)
    assert (view.effective_status, view.error) == ("incomplete", reason)
    assert not view.is_authoritative


async def test_missing_certificate_predecessor_cannot_be_overwritten(
    cash_verdict: fixtures._PreparedVerdict,
) -> None:
    """Fail closed if a selected predecessor disappears during the authority check.

    Given: A locked reconciliation state referring to a real certified comparison.
    When: Reloading its exact observation unexpectedly returns no row.
    Then: The transaction refuses to replace the damaged history.
    """
    repo = cash_verdict.repository
    request = await _request(cash_verdict)
    now = cash_verdict.evaluation["bus_time"]
    await repo.record_certified_margin_cash_verdict(cash_verdict.evaluation, cash_verdict.evidence)
    async with repo.session() as session:
        context = await repo._load_portfolio_reconciliation_write_context(
            session, _incomplete(request, now), lock_execution=True
        )
        with (
            patch.object(session, "get", return_value=None),
            pytest.raises(RuntimeError, match="Missing current margin"),
        ):
            await _current_certified_verdict_id(session, context, now)
    assert await _count(repo) == 1


async def test_stalled_fallback_releases_wallet_and_abandons_uncommitted_work(
    cash_verdict: fixtures._PreparedVerdict,
) -> None:
    """Bound the time an incomplete observation may block order admission.

    Given: A weak evaluation ready to commit under the wallet fence.
    When: The final database write stalls beyond the one-second writer budget.
    Then: The attempt is cancelled once, the transaction rolls back and the wallet is available.
    """
    repo = cash_verdict.repository
    request = await _request(cash_verdict)
    now = cash_verdict.evaluation["bus_time"]
    with (
        patch("snapper.data.repository.MARGIN_CASH_WRITE_TIMEOUT_S", 1.0),
        patch.object(AsyncSession, "commit", side_effect=asyncio.Event().wait) as commit,
        pytest.raises(TimeoutError),
    ):
        await record_margin_cash_fallback(repo, request, now)
    commit.assert_awaited_once()
    assert await _count(repo) == 0
    assert await record_margin_cash_fallback(repo, request, now) is not None
