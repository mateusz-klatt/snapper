"""Verify independent cash reopenings after durable Kraken refusals."""

import asyncio
import json
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from unittest.mock import AsyncMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio import margin_cash_processing as processing
from snapper.application.portfolio.margin_cash_fallback import MarginCashFallback
from snapper.application.portfolio.margin_cash_fallback import record_margin_cash_fallback
from snapper.application.portfolio.margin_cash_processing import MarginCashProcessingResult
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.data.margin_cash_cut_loan_store import get_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_opening_store import MarginCashOpeningConflictError
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.margin_cash_opening_store import load_margin_cash_opening_promotion
from snapper.data.margin_cash_opening_store import margin_cash_checkpoint_sources_are_current
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.margin_cash_verdict_store import MarginCashOpeningWrite
from snapper.data.margin_cash_verdict_store import MarginCashVerdictVerification
from snapper.data.margin_cash_verdict_store import _cut_row
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import VenueAccountState
from snapper.data.models import WalletCredential
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow
from tests.application.portfolio.test_margin_cash_processing_integration import _CATALOG
from tests.application.portfolio.test_margin_cash_processing_integration import _baseline
from tests.application.portfolio.test_margin_cash_processing_integration import _Cycle
from tests.application.portfolio.test_margin_cash_processing_integration import _ledger_receipt
from tests.application.portfolio.test_margin_cash_processing_integration import _Posting
from tests.application.portfolio.test_margin_cash_processing_integration import _process
from tests.application.portfolio.test_margin_cash_processing_integration import _record_cycle
from tests.application.portfolio.test_margin_cash_processing_integration import _RecordedCycle
from tests.application.portfolio.test_margin_cash_processing_integration import _Run
from tests.application.portfolio.test_margin_cash_processing_integration import run as _run_fixture
from tests.data.test_margin_cash_checkpoint_read_authority import _SIX_HOURS
from tests.data.test_margin_cash_checkpoint_read_authority import _Checkpoint
from tests.data.test_margin_cash_checkpoint_read_authority import checkpoint as _checkpoint_fixture
from tests.data.test_margin_cash_verdict_store import _SESSION

processing_run = _run_fixture
checkpoint = _checkpoint_fixture


@pytest.fixture
def run(processing_run: _Run) -> _Run:
    """Use the retained physical poll's bus session for fallback ordering.

    Args:
        processing_run: Initialized repository and retained observation timeline.

    Returns:
        The cash processing fixture with the physical poll's session identity.
    """
    return replace(processing_run, evaluation_session_id=_SESSION)


async def _open(run: _Run) -> _RecordedCycle:
    """Commit a first opening with the fixture's original dated witnesses.

    Args:
        run: Initialized cash processing repository and timeline.

    Returns:
        The retained and committed first cycle.
    """
    first = await _record_cycle(run, _Cycle(1, 90, 0, 105))
    assert await _process(run, first.receipt, first.pending.public_id, 1) == (
        MarginCashProcessingResult("opening_recorded")
    )
    return first


async def _new_looks(run: _Run, first_second: int) -> str:
    """Append a pair of looks eight seconds apart.

    Args:
        run: Cash processing repository and current credential scope.
        first_second: First witness time relative to the fixture origin.

    Returns:
        The new baseline public ID.
    """
    async with run.repository.session() as session, session.begin():
        return await _baseline(
            session, run.scope, run.origin + timedelta(seconds=first_second - 10)
        )


async def _fallback(
    run: _Run, cycle: _RecordedCycle, reason: str, now: datetime
) -> PortfolioReconciliationEvaluationRow | None:
    """Record the same durable fallback as the account poll.

    Args:
        run: Cash processing repository and current configuration.
        cycle: Current account attempt and its exact persisted poll.
        reason: Refusal to expose in the public reconciliation.
        now: Fallback evaluation clock.

    Returns:
        The weak evaluation when it replaced the current state.
    """
    async with run.repository.session() as session:
        state = await session.get(VenueAccountState, cycle.pending.venue_account_state_id)
        assert state is not None
    return await record_margin_cash_fallback(
        run.repository,
        MarginCashFallback(
            run.scope.wallet_public_id,
            state.id,
            state.session_id,
            state.sequence_id,
            run.scope.method_config_public_id,
            run.scope.method_config_revision_id,
            reason,
        ),
        now,
    )


def _request(run: _Run, cycle: _RecordedCycle, sequence: int) -> processing._Processing:
    """Build the preparation request with the exact receipt and bus identity.

    Args:
        run: Repository and evaluation session.
        cycle: Exact capture and ledger receipt under examination.
        sequence: Evaluation sequence for this attempt.

    Returns:
        A request suitable for preparing a write before releasing the wallet fence.
    """
    return processing._Processing(
        run.repository,
        run.scope.wallet_public_id,
        cycle.receipt,
        datetime.now(UTC),
        {
            "pending_capture_public_id": cycle.pending.public_id,
            "evaluated_at": cycle.receipt.observed_at,
            "evaluation_session_id": run.evaluation_session_id,
            "evaluation_sequence_id": sequence,
        },
        _CATALOG,
    )


async def _assert_head(run: _Run, cycle: _RecordedCycle) -> None:
    """Confirm which cut remains the persisted opening for the wallet.

    Args:
        run: Repository holding opening transitions.
        cycle: Expected current opening.
    """
    async with run.repository.session() as session, session.begin():
        head = await get_margin_cash_opening_head(session, run.scope.wallet_public_id)
        assert head is not None and head.opening_cut_public_id == cycle.pending.public_id


async def _assert_reopening(
    run: _Run, reopened: _RecordedCycle, previous: _RecordedCycle, baseline_id: str, balance: str
) -> None:
    """Verify that the stored replacement presents as an independent opening to readers.

    Args:
        run: Cash processing repository and wallet.
        reopened: Replacement account attempt and receipt.
        previous: Predecessor cut named in the transition.
        baseline_id: Expected dated evidence for the replacement.
        balance: Current Kraken balance from the new independent capture.
    """
    async with run.repository.session() as session, session.begin():
        cut_id = reopened.pending.public_id
        head = await get_margin_cash_opening_head(session, run.scope.wallet_public_id)
        assert head is not None and head.opening_cut_public_id == cut_id
        assert head.previous_opening_cut_public_id == previous.pending.public_id
        cut = await session.get(PortfolioMarginCashCut, cut_id)
        assert cut is not None and cut.is_opening and cut.opening_generation_public_id == cut_id
        assert json.loads(cut.balances_json)["ZEUR"]["balance"] == balance
        loan = await get_margin_cash_cut_loan_evidence(session, cut_id)
        assert loan is not None and loan.baseline_public_id == baseline_id
        assert await load_margin_cash_opening_promotion(session, cut) is None
        assert await margin_cash_checkpoint_sources_are_current(session, cut)


@pytest.mark.parametrize("balance", ["11.0000", "11.5000"], ids=["deposit", "deposit-and-drift"])
async def test_two_looks_after_deposit_keep_the_old_refusal_and_open_again(
    run: _Run, balance: str
) -> None:
    """Keep the original refusal and resume matching from exact Kraken balances.

    Given:
        A deposit that blocks comparison, with or without unexplained balance drift.
    When:
        Two later loan looks cover a clean new cash capture and the process restarts.
    Then:
        The old interval stays refused and the next comparison matches the new opening.
    """
    first = await _open(run)
    refused = await _record_cycle(
        run,
        _Cycle(2, 150, 105, 165, balance, balance, posting=_Posting(110, "11.0000", "deposit", "")),
        first,
    )
    original = await _process(run, refused.receipt, refused.pending.public_id, 2)
    assert original == MarginCashProcessingResult("incomplete", "unsupported_posting")
    assert await _fallback(run, refused, "unsupported_posting", refused.receipt.observed_at)
    baseline_id = await _new_looks(run, 160)
    reopened = await _record_cycle(run, _Cycle(3, 177, 111, 185, balance, balance), refused)
    assert await _process(run, reopened.receipt, reopened.pending.public_id, 3) == (
        MarginCashProcessingResult("opening_recorded")
    )
    await _assert_reopening(run, reopened, first, baseline_id, balance)
    peer = SQLAlchemyRepository(run.repository.db_url, caller_disposes=True)
    try:
        replay = await _process(
            replace(run, repository=peer), reopened.receipt, reopened.pending.public_id, 3
        )
        assert replay == MarginCashProcessingResult("opening_recorded", replayed=True)
    finally:
        await peer.engine.dispose()
    following = await _record_cycle(run, _Cycle(4, 197, 127, 205, balance, balance), reopened)
    outcome = await _process(run, following.receipt, following.pending.public_id, 4)
    assert outcome.status == "matched", outcome.reason
    async with run.repository.session() as session:
        assert await session.get(PortfolioMarginCashCut, refused.pending.public_id) is None
        refusal = await session.scalar(
            select(PortfolioReconciliationObservation).where(
                PortfolioReconciliationObservation.error == "unsupported_posting"
            )
        )
        assert refusal is not None and refusal.evaluation_status == "incomplete"
        certificate = (await session.scalars(select(PortfolioMarginCashCertificate))).one()
        assert certificate.opening_cut_public_id == reopened.pending.public_id


@pytest.mark.parametrize(
    "deposit_second", [112, 115, 124], ids=["on-first-look", "between", "after"]
)
async def test_deposit_on_or_after_first_new_look_stays_refused(
    run: _Run, deposit_second: int
) -> None:
    """Require the first new look to be strictly later than the blocking deposit.

    Given:
        A healthy opening and two freshly retained independent looks.
    When:
        The cash interval includes a deposit on or after the first look.
    Then:
        The deposit refusal survives and the active opening is unchanged.
    """
    first = await _open(run)
    await _new_looks(run, 112)
    closing = await _record_cycle(
        run,
        _Cycle(2, 145, 105, 160, posting=_Posting(deposit_second, "10.0000", "deposit", "")),
        first,
    )
    assert await _process(run, closing.receipt, closing.pending.public_id, 2) == (
        MarginCashProcessingResult("incomplete", "unsupported_posting")
    )
    await _assert_head(run, first)


@pytest.mark.parametrize(("first_look", "opens"), [(110, False), (111, True)])
async def test_unattributed_spot_trade_sets_the_reopening_boundary(
    run: _Run, first_look: int, opens: bool
) -> None:
    """Include plain Spot postings without a matching execution in the timing check.

    Given:
        The old comparison interval includes one Spot trade with no local execution.
    When:
        The new pair of witnesses starts on the posting instant or one second later.
    Then:
        Only the pair whose first look follows the unmatched posting can open again.
    """
    first = await _open(run)
    window = await _ledger_receipt(
        run, _Cycle(0, 0, 105, 120, posting=_Posting(110, "10.9900")), first
    )
    await _new_looks(run, first_look)
    closing = await _record_cycle(
        run,
        _Cycle(
            2,
            175,
            111,
            190,
            "10.9900",
            "10.9900",
            posting=_Posting(140, "45.0000", "derivativesfuturestrade", "", "ZUSD"),
        ),
        _RecordedCycle(first.pending, window),
    )
    result = await _process(run, closing.receipt, closing.pending.public_id, 2)
    expected = (
        MarginCashProcessingResult("opening_recorded")
        if opens
        else MarginCashProcessingResult("incomplete", "unattributed_trade_legs")
    )
    assert result == expected


@pytest.mark.parametrize("defect", ["old-look", "margin-posting"])
async def test_reopen_without_comparison_window_requires_later_clean_looks(
    run: _Run, defect: str
) -> None:
    """Apply the remaining witness and history checks after a missing comparison.

    Given:
        A lasting history gap and a distinct newer baseline.
    When:
        The first look predates the opening cutoff or the new history includes a margin posting.
    Then:
        No replacement is written and the original history gap is returned.
    """
    first = await _open(run)
    prior = first
    if defect == "old-look":
        await _new_looks(run, 105)
        logical_start = 105
    else:
        await _new_looks(run, 107)
        native = await _ledger_receipt(
            run, _Cycle(0, 0, 105, 125, posting=_Posting(110, "10.0000", "margin", "")), first
        )
        prior = _RecordedCycle(first.pending, native)
        logical_start = 111
    closing = await _record_cycle(run, _Cycle(2, 175, logical_start, 190), prior)
    with patch.object(
        processing, "_prepare_comparison", side_effect=RuntimeError("cash_history_gap")
    ):
        result = await _process(run, closing.receipt, closing.pending.public_id, 2)
    assert result == MarginCashProcessingResult("incomplete", "cash_history_gap")
    await _assert_head(run, first)


@pytest.mark.parametrize(
    "reason",
    [
        None,
        "ledger_backlog",
        "settlement_interrupted",
        "account_capture_open_orders_not_excluded",
        "account_capture_position_not_flat",
        "margin_position_open",
    ],
)
async def test_healthy_opening_survives_new_looks_and_passing_refusals(
    run: _Run, reason: str | None
) -> None:
    """Allow a healthy opening to continue when a transient condition clears.

    Given:
        An active healthy opening, a clean interval and two more loan looks.
    When:
        Comparison succeeds or the normal verification path reports a passing refusal.
    Then:
        No replacement is prepared and the same opening remains current.
    """
    first = await _open(run)
    await _new_looks(run, 112)
    closing = await _record_cycle(run, _Cycle(2, 170, 105, 185), first)
    if reason is None:
        result = await _process(run, closing.receipt, closing.pending.public_id, 2)
        assert result.status == "matched", result.reason
    else:
        with patch.object(processing, "_prepare_comparison", side_effect=RuntimeError(reason)):
            assert await _process(run, closing.receipt, closing.pending.public_id, 2) == (
                MarginCashProcessingResult("incomplete", reason)
            )
    await _assert_head(run, first)


async def _mismatches(run: _Run, first: _RecordedCycle, count: int) -> _RecordedCycle:
    """Commit genuine consecutive mismatches against the original generation.

    Args:
        run: Initialized cash processing repository and timeline.
        first: Independent opening that all the new cuts compare against.
        count: Number of mismatches needed before the refused interval.

    Returns:
        The final mismatched cycle.
    """
    previous = first
    for index in range(count):
        start = 105 + index * 10
        closing = await _record_cycle(
            run, _Cycle(index + 2, start + 3, 45, start + 10, "10.0001", "10.0001"), previous
        )
        result = await _process(run, closing.receipt, closing.pending.public_id, index + 2)
        assert result.status == "mismatched", result.reason
        previous = closing
    return previous


@pytest.mark.parametrize("count", [1, 3], ids=["mismatch", "drift-episode"])
async def test_mismatch_and_drift_veto_reopening_at_prepare_and_under_the_fence(
    run: _Run, count: int
) -> None:
    """Retain unresolved mismatch evidence across the preparation and writer snapshots.

    Given:
        One earlier mismatch or three consecutive mismatches opening a drift episode.
    When:
        A deposit blocks comparison despite two fresh looks, also from a stale preparation.
    Then:
        Both gates require operator review, and fallback retains the fresh mismatch.
    """
    first = await _open(run)
    last = await _mismatches(run, first, count)
    deposit = await _ledger_receipt(
        run,
        _Cycle(0, 0, 105 + count * 10, 150, posting=_Posting(138, "11.0000", "deposit", "")),
        last,
    )
    await _new_looks(run, 155)
    closing = await _record_cycle(
        run,
        _Cycle(count + 2, 199, 139, 207, "10.0001", "10.0001"),
        _RecordedCycle(last.pending, deposit),
    )
    async with run.repository.session() as session:
        state = (
            await session.scalars(
                select(PortfolioReconciliationState).where(
                    where_current_revision(PortfolioReconciliationState.known_to)
                )
            )
        ).one()
        assert state.current_evaluation_status == "mismatched"
        assert (state.open_drift_episode_public_id is not None) == (count == 3)
        with pytest.raises(RuntimeError, match="^operator_review_required$"):
            await run.repository.require_margin_cash_reopen_review_clear(
                session, run.scope.wallet_public_id, str(uuid7())
            )
        state.known_to = closing.receipt.observed_at
        await session.flush()
        with pytest.raises(RuntimeError, match="^operator_review_required$"):
            await run.repository.require_margin_cash_reopen_review_clear(
                session, run.scope.wallet_public_id, first.pending.public_id
            )
    result = await _process(run, closing.receipt, closing.pending.public_id, count + 2)
    assert result == MarginCashProcessingResult("incomplete", "operator_review_required")
    with patch.object(
        SQLAlchemyRepository, "require_margin_cash_reopen_review_clear", return_value=None
    ):
        prepared = await processing._prepare(_request(run, closing, count + 2))
    assert isinstance(prepared, MarginCashOpeningWrite)
    with pytest.raises(RuntimeError, match="^operator_review_required$"):
        await run.repository.record_certified_margin_cash_opening(prepared)
    await _assert_head(run, first)
    assert (
        await _fallback(run, closing, "operator_review_required", closing.receipt.observed_at)
        is None
    )
    evaluation = await _fallback(
        run,
        closing,
        "operator_review_required",
        last.pending.authoritative_until + timedelta(seconds=1),
    )
    assert evaluation is not None and evaluation["error"] == "operator_review_required"


@pytest.mark.parametrize("cause", ["deposit", "revoked"])
async def test_reopening_after_a_promoted_checkpoint(checkpoint: _Checkpoint, cause: str) -> None:
    """Discard blocked checkpoint ancestry when two fresh looks prove a standalone opening.

    Given:
        A checkpoint promoted after six hours of matched comparison.
    When:
        A deposit blocks its next comparison or a late row revokes inherited authority.
    Then:
        The first refusal remains and the fresh opening is readable without promotion.
    """
    run = checkpoint.run
    previous = checkpoint.promoted
    if cause == "revoked":
        late = await _ledger_receipt(
            run, _Cycle(3, 0, 5, _SIX_HOURS + 205, posting=_Posting(20, "10.0000")), previous
        )
        async with run.repository.session() as session, session.begin():
            cut = await session.get(PortfolioMarginCashCut, previous.pending.public_id)
            assert cut is not None
            with pytest.raises(RuntimeError, match="^cash_checkpoint_source_revoked$"):
                await run.repository._require_margin_cash_execution_prefix(
                    session, _cut_row(cut), cut.public_id
                )
        prior = _RecordedCycle(previous.pending, late)
        cycle = _Cycle(3, _SIX_HOURS + 225, _SIX_HOURS + 205, _SIX_HOURS + 240)
        reason = "cash_checkpoint_source_revoked"
    else:
        prior = previous
        cycle = _Cycle(
            3,
            _SIX_HOURS + 225,
            _SIX_HOURS + 195,
            _SIX_HOURS + 240,
            posting=_Posting(_SIX_HOURS + 210, "10.0000", "deposit", ""),
        )
        reason = "unsupported_posting"
    blocked = await _record_cycle(run, cycle, prior)
    assert await _process(run, blocked.receipt, blocked.pending.public_id, 3) == (
        MarginCashProcessingResult("incomplete", reason)
    )
    baseline_id = await _new_looks(run, _SIX_HOURS + 243)
    reopened = await _record_cycle(
        run, _Cycle(4, _SIX_HOURS + 285, _SIX_HOURS + 211, _SIX_HOURS + 300), blocked
    )
    assert await _process(run, reopened.receipt, reopened.pending.public_id, 4) == (
        MarginCashProcessingResult("opening_recorded")
    )
    await _assert_reopening(run, reopened, previous, baseline_id, "10.0000")


async def test_new_credential_reopens_after_scoped_looks(run: _Run) -> None:
    """Use a new credential's scoped receipts and witnesses after rotation.

    Given:
        The previous opening is retained and the wallet activates a different key.
    When:
        A capture under the new key first lacks witnesses and later has a fresh pair.
    Then:
        The first attempt exposes the changed scope and the second opens independently.
    """
    first = await _open(run)
    rotated_at = run.origin + timedelta(seconds=107)
    new_key = str(uuid7())
    async with run.repository.session() as session, session.begin():
        old = (await session.scalars(select(WalletCredential))).one()
        old.known_to = rotated_at
        await session.flush()
        session.add(
            WalletCredential(
                public_id=new_key,
                wallet_public_id=run.scope.wallet_public_id,
                exchange="kraken",
                credential_type="api_key_secret",
                encrypted_payload="replacement-fixture",
                session_id=run.evaluation_session_id,
                sequence_id=2,
                timestamp=rotated_at,
                known_to=KNOWN_TO_MAX,
            )
        )
    rotated = replace(
        run, scope=replace(run.scope, credential_public_id=new_key, credential_timestamp=rotated_at)
    )
    blocked = await _record_cycle(rotated, _Cycle(2, 168, 107, 185), first)
    assert await _process(rotated, blocked.receipt, blocked.pending.public_id, 2) == (
        MarginCashProcessingResult("incomplete", "cash_opening_scope_changed")
    )
    baseline_id = await _new_looks(rotated, 172)
    reopened = await _record_cycle(rotated, _Cycle(3, 197, 108, 205), blocked)
    assert await _process(rotated, reopened.receipt, reopened.pending.public_id, 3) == (
        MarginCashProcessingResult("opening_recorded")
    )
    await _assert_reopening(rotated, reopened, first, baseline_id, "10.0000")


async def test_reopening_after_old_history_exceeds_a_day(run: _Run) -> None:
    """Resume from recent evidence when the old opening is beyond the history bound.

    Given:
        An unpromoted opening that is more than 24 hours behind the next cut.
    When:
        Its comparison history is refused and both new looks have a clean local history.
    Then:
        A replacement opening commits using only recent, separately witnessed evidence.
    """
    first = await _open(run)
    end = 86_400 + 180
    baseline_id = await _new_looks(run, end - 45)
    reopened = await _record_cycle(run, _Cycle(2, end - 15, end - 85, end), first)
    now = reopened.receipt.observed_at + timedelta(seconds=1)
    with (
        patch.object(processing, "datetime", wraps=datetime) as app_clock,
        patch("snapper.data.repository.datetime", wraps=datetime) as writer_clock,
        patch.object(
            processing, "_prepare_reopening", wraps=processing._prepare_reopening
        ) as prepare,
    ):
        app_clock.now.return_value = writer_clock.now.return_value = now
        assert await _process(run, reopened.receipt, reopened.pending.public_id, 2) == (
            MarginCashProcessingResult("opening_recorded")
        )
        assert prepare.call_args.args[-1].reason == "witness_outside_window"
    await _assert_reopening(run, reopened, first, baseline_id, "10.0000")


async def test_concurrent_reopen_writers_only_publish_one_replacement(run: _Run) -> None:
    """Serialize independent preparations through the wallet fence and predecessor check.

    Given:
        Two opening candidates prepared against the same blocked predecessor.
    When:
        Separate repository instances try to commit them at the same time.
    Then:
        The newest candidate commits, and the other sees a conflict with no partial write.
    """
    first = await _open(run)
    deposit = await _ledger_receipt(
        run, _Cycle(0, 0, 105, 115, posting=_Posting(110, "10.0000", "deposit", "")), first
    )
    await _new_looks(run, 120)
    earlier = await _record_cycle(
        run, _Cycle(2, 171, 111, 180), _RecordedCycle(first.pending, deposit)
    )
    loser = await processing._prepare(_request(run, earlier, 2))
    assert isinstance(loser, MarginCashOpeningWrite)
    later = await _record_cycle(run, _Cycle(3, 190, 112, 205), earlier)
    winner = await processing._prepare(_request(run, later, 3))
    assert isinstance(winner, MarginCashOpeningWrite)
    entered = asyncio.Event()

    async def verify(
        session: AsyncSession, pending: MarginCashPendingCapture, now: datetime
    ) -> MarginCashVerdictVerification:
        """Tell the competing writer that the winner holds the wallet fence.

        Args:
            session: Winning writer transaction.
            pending: Winning attempt's original capture.
            now: Clock of the fenced write.

        Returns:
            The revalidated opening evidence.
        """
        entered.set()
        return await winner.reverify(session, pending, now)

    async def compete(peer: SQLAlchemyRepository) -> None:
        """Try to publish the losing candidate once the winner holds the fence.

        Args:
            peer: Separate repository sharing the same SQLite database.
        """
        await entered.wait()
        with pytest.raises(MarginCashOpeningConflictError, match="^cash_checkpoint_conflict$"):
            await peer.record_certified_margin_cash_opening(loser)

    peer = SQLAlchemyRepository(run.repository.db_url, caller_disposes=True)
    try:
        committed, _ = await asyncio.gather(
            run.repository.record_certified_margin_cash_opening(replace(winner, reverify=verify)),
            compete(peer),
        )
        assert committed == later.pending.public_id
        assert await peer.record_certified_margin_cash_opening(winner) == committed
    finally:
        await peer.engine.dispose()
    await _assert_head(run, later)
    async with run.repository.session() as session:
        assert await session.get(PortfolioMarginCashCut, earlier.pending.public_id) is None
        assert (
            await session.get(PortfolioMarginCashPendingDisposition, earlier.pending.public_id)
            is None
        )


async def test_pinned_reopen_recheck_preserves_refusal_when_baseline_moves(run: _Run) -> None:
    """Refuse a write when the newest usable baseline changes after preparation.

    Given:
        A deposit and an independently prepared fresh opening.
    When:
        A newer eligible baseline arrives before the fenced verification.
    Then:
        The verifier pins the proof again, preserves the first reason and writes nothing.
    """
    first = await _open(run)
    deposit = await _ledger_receipt(
        run, _Cycle(0, 0, 105, 115, posting=_Posting(110, "10.0000", "deposit", "")), first
    )
    await _new_looks(run, 120)
    closing = await _record_cycle(
        run, _Cycle(2, 175, 111, 190), _RecordedCycle(first.pending, deposit)
    )
    prepared = await processing._prepare(_request(run, closing, 2))
    assert isinstance(prepared, MarginCashOpeningWrite)
    await _new_looks(run, 135)
    with (
        patch.object(
            processing,
            "verify_persisted_margin_cash_cut",
            wraps=processing.verify_persisted_margin_cash_cut,
        ) as verify,
        pytest.raises(RuntimeError, match="^unsupported_posting$"),
    ):
        await run.repository.record_certified_margin_cash_opening(prepared)
    assert verify.await_args is not None and verify.await_args.kwargs["pin"] is True
    await _assert_head(run, first)
    async with run.repository.session() as session:
        assert await session.get(PortfolioMarginCashCut, closing.pending.public_id) is None


async def test_last_refusal_stays_visible_when_the_full_window_cannot_be_loaded(run: _Run) -> None:
    """Keep the original refusal when the recovery window is incomplete.

    Given:
        Two fresh looks and an otherwise valid cut after a full-window refusal.
    When:
        The retained comparison window is missing during the independent verification.
    Then:
        The candidate stays unconsumed and the original posting refusal is returned.
    """
    first = await _open(run)
    await _new_looks(run, 120)
    closing = await _record_cycle(run, _Cycle(2, 175, 105, 190), first)
    proof = NativeWindowProof(
        False, "window_chain_gap", run.scope.wallet_public_id, "kraken", "live"
    )
    with (
        patch.object(
            processing, "_prepare_comparison", side_effect=RuntimeError("unsupported_posting")
        ),
        patch.object(processing, "load_margin_receipt_proof", return_value=proof),
    ):
        result = await _process(run, closing.receipt, closing.pending.public_id, 2)
    assert result == MarginCashProcessingResult("incomplete", "unsupported_posting")
    await _assert_head(run, first)


async def test_reopening_requires_the_retained_predecessor_cut(run: _Run) -> None:
    """Refuse an independent opening if its predecessor vanishes from the read.

    Given:
        A valid fresh proof for a proposed reopening.
    When:
        The recovery read has no immutable predecessor from which to establish timing.
    Then:
        Verification raises the original refusal and never accepts the fresh proof alone.
    """
    first = await _open(run)
    await _new_looks(run, 120)
    closing = await _record_cycle(run, _Cycle(2, 175, 105, 190), first)
    request = _request(run, closing, 2)
    async with run.repository.session() as session, session.begin():
        proof = await processing.verify_persisted_margin_cash_cut(
            session, closing.pending, closing.receipt, now=request.now, pin=False
        )
    missing = AsyncMock(spec=AsyncSession)
    missing.get.return_value = None
    with (
        patch.object(processing, "verify_persisted_margin_cash_cut", return_value=proof),
        pytest.raises(RuntimeError, match="^cash_history_gap$"),
    ):
        await processing._verify_reopening(
            missing,
            request,
            closing.pending,
            processing._Reopening(first.pending.public_id, "cash_history_gap"),
            pin=False,
        )
