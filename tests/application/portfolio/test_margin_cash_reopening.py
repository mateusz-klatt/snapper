"""Verify independent cash reopenings after durable Kraken refusals."""

import asyncio
import json
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.portfolio import margin_cash_processing as processing
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.margin_cash_fallback import MarginCashFallback
from snapper.application.portfolio.margin_cash_fallback import PreservedMarginCashVerdict
from snapper.application.portfolio.margin_cash_fallback import record_margin_cash_fallback
from snapper.application.portfolio.margin_cash_processing import MarginCashAssetCatalog
from snapper.application.portfolio.margin_cash_processing import MarginCashProcessingResult
from snapper.application.portfolio.margin_cash_processing import process_margin_cash_receipt
from snapper.application.portfolio.margin_cash_writer import MarginCashCaptureAttempt
from snapper.application.portfolio.margin_cash_writer import prepare_pending_margin_cash_capture
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.data import margin_cash_opening_store as opening_store
from snapper.data.margin_cash_cut_loan_store import get_margin_cash_cut_loan_evidence
from snapper.data.margin_cash_opening_store import MarginCashOpeningConflictError
from snapper.data.margin_cash_opening_store import get_margin_cash_opening_head
from snapper.data.margin_cash_opening_store import load_margin_cash_opening_promotion
from snapper.data.margin_cash_opening_store import margin_cash_checkpoint_sources_are_current
from snapper.data.margin_cash_pending import MarginCashPendingCapture
from snapper.data.margin_cash_pending import PortfolioMarginCashPendingDisposition
from snapper.data.margin_cash_pending import append_margin_cash_pending
from snapper.data.margin_cash_verdict_store import MarginCashVerdictVerification
from snapper.data.margin_cash_verdict_store import _cut_row
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Execution
from snapper.data.models import Instrument
from snapper.data.models import Order
from snapper.data.models import PortfolioMarginCashCertificate
from snapper.data.models import PortfolioMarginCashCut
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import Symbol
from snapper.data.models import VenueAccountObservation
from snapper.data.models import VenueAccountState
from snapper.data.models import WalletCredential
from snapper.data.models import where_current_revision
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from snapper.data.venue_ledger_store import VenueLedgerNativePageRead
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from snapper.data.venue_ledger_store import VenueLedgerNativeWindowRead
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance
from tests.application.portfolio.test_margin_cash_processing_integration import _AUTHORITY
from tests.application.portfolio.test_margin_cash_processing_integration import _CATALOG
from tests.application.portfolio.test_margin_cash_processing_integration import _baseline
from tests.application.portfolio.test_margin_cash_processing_integration import _Cycle
from tests.application.portfolio.test_margin_cash_processing_integration import _ledger_receipt
from tests.application.portfolio.test_margin_cash_processing_integration import _Posting
from tests.application.portfolio.test_margin_cash_processing_integration import _process
from tests.application.portfolio.test_margin_cash_processing_integration import _record_cycle
from tests.application.portfolio.test_margin_cash_processing_integration import _RecordedCycle
from tests.application.portfolio.test_margin_cash_processing_integration import _Run
from tests.application.portfolio.test_margin_cash_processing_integration import (
    _store_ordinary_account,
)
from tests.application.portfolio.test_margin_cash_processing_integration import run as _run_fixture
from tests.data.test_margin_cash_checkpoint_read_authority import _SIX_HOURS
from tests.data.test_margin_cash_checkpoint_read_authority import _Checkpoint
from tests.data.test_margin_cash_checkpoint_read_authority import checkpoint as _checkpoint_fixture
from tests.data.test_margin_cash_verdict_store import _SESSION
from tests.data.test_venue_ledger_repository import _cursor
from tests.data.test_venue_ledger_repository import _entry

processing_run = _run_fixture
raw_checkpoint = _checkpoint_fixture


@pytest.fixture
async def checkpoint(raw_checkpoint: _Checkpoint) -> _Checkpoint:
    """Align promoted checkpoint state session with the physical account poll's session."""
    async with raw_checkpoint.run.repository.session() as session, session.begin():
        state = (await session.scalars(select(PortfolioReconciliationState))).one()
        obs = await session.get(PortfolioReconciliationObservation, state.current_observation_id)
        assert obs is not None
        state.session_id = _SESSION
        obs.session_id = _SESSION
    return replace(raw_checkpoint, run=replace(raw_checkpoint.run, evaluation_session_id=_SESSION))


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
    result = await record_margin_cash_fallback(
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
    return None if isinstance(result, PreservedMarginCashVerdict) else result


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


async def _poll(
    run: _Run, cycle: _Cycle, prior: _RecordedCycle
) -> tuple[_RecordedCycle, MarginCashProcessingResult]:
    """Record one account poll and process it a second after its ledger page."""
    recorded = await _record_cycle(run, cycle, prior)
    now = recorded.receipt.observed_at + timedelta(seconds=1)
    with (
        patch.object(processing, "datetime", wraps=datetime) as app_clock,
        patch("snapper.data.repository.datetime", wraps=datetime) as writer_clock,
    ):
        app_clock.now.return_value = writer_clock.now.return_value = now
        result = await _process(run, recorded.receipt, recorded.pending.public_id, cycle.attempt)
    return recorded, result


async def _refused_reward(run: _Run, head: _RecordedCycle, cutoff: int) -> _RecordedCycle:
    """Store a reward right after the cutoff and the refusal an older version wrote for it."""
    reward = _Posting(cutoff + 5, "10.9900", "staking", "")
    cycle = _Cycle(3, cutoff + 75, cutoff, cutoff + 90, "10.9900", "10.9900", posting=reward)
    refused = await _record_cycle(run, cycle, head)
    assert await _fallback(run, refused, "unsupported_posting", refused.receipt.observed_at)
    return refused


async def _assert_matched(
    run: _Run, result: MarginCashProcessingResult, closing: _RecordedCycle, opening: _RecordedCycle
) -> None:
    """Confirm a match with this opening that still rests on the original loan looks."""
    assert result.status == "matched", result.reason
    assert result.evaluation is not None
    assert result.evaluation["anchor_public_id"] == opening.pending.public_id
    async with run.repository.session() as session, session.begin():
        loan = await get_margin_cash_cut_loan_evidence(session, closing.pending.public_id)
        assert loan is not None and loan.baseline_public_id == run.baseline_id


async def test_checkpoints_roll_forward_across_a_reward(checkpoint: _Checkpoint) -> None:
    """Keep promoting checkpoints when a reward falls into their interval.

    Given:
        A promoted checkpoint and a reward five seconds after its cutoff.
    When:
        One poll follows at once, one six hours later and one right after that.
    Then:
        All match on the original looks, and the second becomes the next checkpoint.
    """
    run, begin = checkpoint.run, _SIX_HOURS + 195
    previous = head = checkpoint.promoted
    postings = (_Posting(begin + 5, "10.9900", "staking", ""),)
    for attempt, seconds in ((3, 90), (4, _SIX_HOURS), (5, 90)):
        end = begin + seconds
        cycle = _Cycle(attempt, end - 15, begin, end, "10.9900", "10.9900", postings=postings)
        closing, result = await _poll(run, cycle, previous)
        await _assert_matched(run, result, closing, head)
        head = closing if seconds == _SIX_HOURS else head
        await _assert_head(run, head)
        begin, previous, postings = end, closing, ()


@pytest.mark.parametrize("promoted", [False, True], ids=["opening", "checkpoint"])
async def test_reward_refused_by_an_older_version_heals_on_the_next_poll(
    run: _Run, promoted: bool
) -> None:
    """Recover by itself from a refusal that an older version stored because of a reward.

    Given:
        An opening or a promoted checkpoint, a reward after it and the stored refusal.
    When:
        The new version processes a poll twelve hours after the cutoff, without new looks.
    Then:
        It matches the old opening on the original looks and becomes the next checkpoint.
    """
    head, cutoff = await _open(run), 105
    if promoted:
        cutoff += _SIX_HOURS
        head, result = await _poll(run, _Cycle(2, cutoff - 15, 105, cutoff), head)
        assert result.status == "matched", result.reason
    refused = await _refused_reward(run, head, cutoff)
    await _assert_head(run, head)
    end = cutoff + 2 * _SIX_HOURS
    cycle = _Cycle(4, end - 15, cutoff + 90, end, "10.9900", "10.9900")
    closing, result = await _poll(run, cycle, refused)
    await _assert_matched(run, result, closing, head)
    await _assert_head(run, closing)


@pytest.mark.parametrize("balance", ["10.9900", "11.9800"], ids=["before-looks", "after-look"])
async def test_reward_refused_for_over_a_day_needs_two_new_looks(
    checkpoint: _Checkpoint, balance: str
) -> None:
    """Show the way back when the new version starts too late for a comparison.

    Given:
        A checkpoint, a reward after it and the refusal an older version stored for it.
    When:
        The next poll ends a second more than a day after the checkpoint, and two new looks
        follow, with or without another reward after the first of them.
    Then:
        The long history is refused, the new looks open again and the next poll matches.
    """
    run, head, cutoff = checkpoint.run, checkpoint.promoted, _SIX_HOURS + 195
    refused = await _refused_reward(run, head, cutoff)
    end = cutoff + 86_401
    cycle = _Cycle(4, end - 15, cutoff + 90, end, "10.9900", "10.9900")
    late, result = await _poll(run, cycle, refused)
    assert result == MarginCashProcessingResult("incomplete", "witness_outside_window")
    await _assert_head(run, head)
    assert await _fallback(run, late, "witness_outside_window", late.receipt.observed_at)
    baseline_id = await _new_looks(run, end + 5)
    another = (_Posting(end + 6, balance, "staking", ""),) if balance == "11.9800" else ()
    cycle = _Cycle(5, end + 85, end, end + 100, balance, balance, postings=another)
    reopened, result = await _poll(run, cycle, late)
    assert result == MarginCashProcessingResult("opening_recorded")
    await _assert_reopening(run, reopened, head, baseline_id, balance)
    cycle = _Cycle(6, end + 175, end + 100, end + 190, balance, balance)
    _, result = await _poll(run, cycle, reopened)
    assert result.status == "matched", result.reason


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
    refused = await _record_cycle(
        run,
        _Cycle(2, 145, 105, 160, posting=_Posting(deposit_second, "10.0000", "deposit", "")),
        first,
    )
    assert await _process(run, refused.receipt, refused.pending.public_id, 2) == (
        MarginCashProcessingResult("incomplete", "unsupported_posting")
    )
    assert await _fallback(run, refused, "unsupported_posting", refused.receipt.observed_at)
    await _new_looks(run, 112)
    closing = await _record_cycle(run, _Cycle(3, 185, 125, 200), refused)
    assert await _process(run, closing.receipt, closing.pending.public_id, 3) == (
        MarginCashProcessingResult("incomplete", "unsupported_posting")
    )
    await _assert_head(run, first)


@pytest.mark.parametrize("second", [112, 115, 124], ids=["on-first-look", "between", "after"])
@pytest.mark.parametrize(
    ("ledger_type", "subtype", "opens"),
    [("staking", "", True), ("earn", "reward", False), ("margin", "", False)],
    ids=["staking-reward", "earn-reward", "margin"],
)
async def test_only_a_staking_reward_may_follow_the_first_new_look(
    run: _Run, second: int, ledger_type: str, subtype: str, opens: bool
) -> None:
    """Open again although a reward arrives, but not when anything else does.

    Given:
        A deposit before two new looks and another posting on or after the first of them.
    When:
        A clean later capture tries to open again.
    Then:
        Only a staking reward lets it, and any other type keeps the original refusal.
    """
    first = await _open(run)
    refusal = MarginCashProcessingResult("incomplete", "unsupported_posting")
    postings = (
        _Posting(110, "10.9900", "deposit", ""),
        _Posting(second, "11.9800", ledger_type, subtype),
    )
    cycle = _Cycle(2, 150, 105, 165, "11.9800", "11.9800", postings=postings)
    refused, result = await _poll(run, cycle, first)
    assert result == refusal
    assert await _fallback(run, refused, "unsupported_posting", refused.receipt.observed_at)
    baseline_id = await _new_looks(run, 112)
    closing, result = await _poll(run, _Cycle(3, 185, 125, 200, "11.9800", "11.9800"), refused)
    if opens:
        assert result == MarginCashProcessingResult("opening_recorded")
        await _assert_reopening(run, closing, first, baseline_id, "11.9800")
    else:
        assert result == refusal
        await _assert_head(run, first)


async def test_reward_does_not_hide_an_unattributed_fill(run: _Run) -> None:
    """Refuse a trade without a local fill also when a reward is in the same interval.

    Given:
        A reward and a Spot trade with the same reference that no local fill explains.
    When:
        Two new looks start before both of them and a clean later capture follows.
    Then:
        Both polls are refused because of the trade, and the opening is not replaced.
    """
    first = await _open(run)
    refusal = MarginCashProcessingResult("incomplete", "unattributed_trade_legs")
    postings = (_Posting(112, "10.9900", "staking", ""), _Posting(113, "11.9800"))
    cycle = _Cycle(2, 175, 105, 185, "11.9800", "11.9800", postings=postings)
    refused, result = await _poll(run, cycle, first)
    assert result == refusal
    assert await _fallback(run, refused, "unattributed_trade_legs", refused.receipt.observed_at)
    await _new_looks(run, 110)
    _, result = await _poll(run, _Cycle(3, 195, 115, 205, "11.9800", "11.9800"), refused)
    assert result == refusal
    await _assert_head(run, first)


@pytest.mark.parametrize(("first_look", "opens"), [(110, False), (111, True)])
@pytest.mark.parametrize(
    "reason", ["unattributed_trade_legs", "invalid_consolidated_trade_evidence"]
)
async def test_unproven_spot_trade_sets_the_reopening_boundary(
    run: _Run, first_look: int, opens: bool, reason: str
) -> None:
    """Include plain Spot postings without a matching execution in the timing check.

    Given:
        The old interval contains a Spot trade with missing or inconsistent native evidence.
    When:
        The new pair of witnesses starts on the posting instant or one second later.
    Then:
        Only the pair whose first look follows the unmatched posting can open again.
    """
    first = await _open(run)
    window = await _ledger_receipt(
        run, _Cycle(0, 0, 105, 120, posting=_Posting(110, "10.9900")), first
    )
    blocked = await _record_cycle(
        run, _Cycle(2, 175, 111, 185, "10.9900", "10.9900"), _RecordedCycle(first.pending, window)
    )
    refusal = RuntimeError(reason) if reason == "invalid_consolidated_trade_evidence" else None
    with patch.object(
        processing, "_prepare_comparison", wraps=processing._prepare_comparison, side_effect=refusal
    ):
        assert await _process(run, blocked.receipt, blocked.pending.public_id, 2) == (
            MarginCashProcessingResult("incomplete", reason)
        )
    assert await _fallback(run, blocked, reason, blocked.receipt.observed_at)
    await _new_looks(run, first_look)
    closing = await _record_cycle(
        run,
        _Cycle(
            3,
            195,
            112,
            205,
            "10.9900",
            "10.9900",
            posting=_Posting(186, "45.0000", "derivativesfuturestrade", "", "ZUSD"),
        ),
        blocked,
    )
    with patch.object(
        processing, "_prepare_comparison", wraps=processing._prepare_comparison, side_effect=refusal
    ):
        result = await _process(run, closing.receipt, closing.pending.public_id, 3)
    expected = (
        MarginCashProcessingResult("opening_recorded")
        if opens
        else MarginCashProcessingResult("incomplete", reason)
    )
    assert result == expected


@pytest.mark.parametrize("defect", ["old-look", "margin-posting", "deposit-posting"])
async def test_reopen_without_comparison_window_requires_later_clean_looks(
    run: _Run, defect: str
) -> None:
    """Apply the remaining witness and history checks after a missing comparison.

    Given:
        A lasting history gap and a distinct newer baseline.
    When:
        The first look predates the opening cutoff or the new history includes a non-Spot posting.
    Then:
        No replacement is written and the original history gap is returned.
    """
    first = await _open(run)
    if defect == "old-look":
        refused = await _record_cycle(run, _Cycle(2, 145, 105, 160), first)
        await _new_looks(run, 105)
    else:
        ledger_type = "margin" if defect == "margin-posting" else "deposit"
        native = await _ledger_receipt(
            run, _Cycle(0, 0, 105, 125, posting=_Posting(110, "10.0000", ledger_type, "")), first
        )
        refused = await _record_cycle(
            run, _Cycle(2, 145, 111, 160), _RecordedCycle(first.pending, native)
        )
        await _new_looks(run, 107)
    assert await _fallback(run, refused, "cash_history_gap", refused.receipt.observed_at)
    closing = await _record_cycle(run, _Cycle(3, 185, 115, 200), refused)
    with patch.object(
        processing, "_prepare_comparison", side_effect=RuntimeError("cash_history_gap")
    ):
        result = await _process(run, closing.receipt, closing.pending.public_id, 3)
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
    with (
        patch.object(
            SQLAlchemyRepository, "require_margin_cash_reopen_review_clear", return_value=None
        ),
        patch.object(
            SQLAlchemyRepository, "require_margin_cash_reopen_refusal_stored", return_value=None
        ),
    ):
        prepared = await processing._prepare(_request(run, closing, count + 2))
    assert isinstance(prepared, processing._PreparedOpening)
    with pytest.raises(RuntimeError, match="^operator_review_required$"):
        await run.repository.record_certified_margin_cash_opening(prepared.write)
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


async def _assert_promoted_reopening(run: _Run, reopened: _RecordedCycle) -> None:
    """Promote the next match and prove its inherited evidence stops at the new opening.

    Args:
        run: Cash processor with the obsolete checkpoint and a replacement opening.
        reopened: New opening captured independently after an unsupported posting or revocation.
    """
    end = 2 * _SIX_HOURS + 360
    closing = await _record_cycle(run, _Cycle(5, end - 15, _SIX_HOURS + 300, end), reopened)
    with (
        patch.object(processing, "datetime", wraps=datetime) as app_clock,
        patch("snapper.data.repository.datetime", wraps=datetime) as writer_clock,
    ):
        now = closing.receipt.observed_at + timedelta(seconds=1)
        app_clock.now.return_value = writer_clock.now.return_value = now
        result = await _process(run, closing.receipt, closing.pending.public_id, 5)
        assert result.status == "matched", result.reason
        await _assert_head(run, closing)
        next_end = end + _SIX_HOURS + 105
        following = await _record_cycle(run, _Cycle(6, next_end - 15, end, next_end), closing)
        now = following.receipt.observed_at + timedelta(seconds=1)
        app_clock.now.return_value = writer_clock.now.return_value = now
        await _assert_incremental_poll(run, following)
        await _assert_head(run, following)

    async with run.repository.session() as session, session.begin():
        checkpoint = await session.get(PortfolioMarginCashCut, following.pending.public_id)
        assert checkpoint is not None and not checkpoint.is_opening
        _, inherited, cuts = await opening_store._walk_wallet_transitions(session, checkpoint)
        assert inherited == {closing.pending.public_id, following.pending.public_id}
        assert cuts == {reopened.pending.public_id, *inherited}
        assert await margin_cash_checkpoint_sources_are_current(session, checkpoint)


async def _assert_incremental_poll(run: _Run, following: _RecordedCycle) -> None:
    """Check that the fenced writer verifies the promoted checkpoint exactly once.

    Args:
        run: Repository and active wallet.
        following: First poll after promotion of the replacement opening.
    """
    with (
        patch.object(
            run.repository,
            "_require_margin_cash_execution_prefix",
            wraps=run.repository._require_margin_cash_execution_prefix,
        ) as prefix,
        patch.object(
            opening_store,
            "_check_checkpoint_sources",
            wraps=opening_store._check_checkpoint_sources,
        ) as checks,
    ):
        result = await _process(run, following.receipt, following.pending.public_id, 6)
    assert result.status == "matched", result.reason
    (prefix_call,) = prefix.await_args_list
    assert prefix_call.kwargs["check_checkpoint_sources"] is False
    writer = prefix_call.args[0]
    assert sum(call.args[0] is writer for call in checks.await_args_list) == 1


@pytest.mark.parametrize("cause", ["deposit", "revoked"])
async def test_reopening_after_a_promoted_checkpoint(checkpoint: _Checkpoint, cause: str) -> None:
    """Discard blocked checkpoint ancestry when two fresh looks prove a standalone opening.

    Given:
        A checkpoint promoted after six hours of matched comparison.
    When:
        A deposit blocks its next comparison or a late row revokes inherited authority.
    Then:
        A new opening is readable immediately and later promotions stop at that opening.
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
    assert await _fallback(run, blocked, reason, blocked.receipt.observed_at)
    baseline_id = await _new_looks(run, _SIX_HOURS + 243)
    reopened = await _record_cycle(
        run, _Cycle(4, _SIX_HOURS + 285, _SIX_HOURS + 211, _SIX_HOURS + 300), blocked
    )
    assert await _process(run, reopened.receipt, reopened.pending.public_id, 4) == (
        MarginCashProcessingResult("opening_recorded")
    )
    await _assert_reopening(run, reopened, previous, baseline_id, "10.0000")
    await _assert_promoted_reopening(run, reopened)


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
    assert await _fallback(
        rotated, blocked, "cash_opening_scope_changed", blocked.receipt.observed_at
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
    blocked = await _record_cycle(run, _Cycle(2, end - 25, end - 90, end - 10), first)
    now = blocked.receipt.observed_at + timedelta(seconds=1)
    with (
        patch.object(processing, "datetime", wraps=datetime) as app_clock,
        patch("snapper.data.repository.datetime", wraps=datetime) as writer_clock,
    ):
        app_clock.now.return_value = writer_clock.now.return_value = now
        assert await _process(run, blocked.receipt, blocked.pending.public_id, 2) == (
            MarginCashProcessingResult("incomplete", "witness_outside_window")
        )
    assert await _fallback(run, blocked, "witness_outside_window", blocked.receipt.observed_at)
    reopened = await _record_cycle(run, _Cycle(3, end - 15, end - 85, end), blocked)
    now_reopen = reopened.receipt.observed_at + timedelta(seconds=1)
    with (
        patch.object(processing, "datetime", wraps=datetime) as app_clock,
        patch("snapper.data.repository.datetime", wraps=datetime) as writer_clock,
        patch.object(
            processing, "_prepare_reopening", wraps=processing._prepare_reopening
        ) as prepare,
    ):
        app_clock.now.return_value = writer_clock.now.return_value = now_reopen
        assert await _process(run, reopened.receipt, reopened.pending.public_id, 3) == (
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
    refused = await _record_cycle(
        run, _Cycle(2, 150, 105, 165, posting=_Posting(110, "10.0000", "deposit", "")), first
    )
    assert await _process(run, refused.receipt, refused.pending.public_id, 2) == (
        MarginCashProcessingResult("incomplete", "unsupported_posting")
    )
    assert await _fallback(run, refused, "unsupported_posting", refused.receipt.observed_at)
    await _new_looks(run, 120)
    earlier = await _record_cycle(run, _Cycle(3, 175, 111, 185), refused)
    loser = await processing._prepare(_request(run, earlier, 3))
    assert isinstance(loser, processing._PreparedOpening)
    later = await _record_cycle(run, _Cycle(4, 190, 112, 205), earlier)
    winner = await processing._prepare(_request(run, later, 4))
    assert isinstance(winner, processing._PreparedOpening)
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
        return await winner.write.reverify(session, pending, now)

    async def compete(peer: SQLAlchemyRepository) -> None:
        """Try to publish the losing candidate once the winner holds the fence.

        Args:
            peer: Separate repository sharing the same SQLite database.
        """
        await entered.wait()
        with pytest.raises(MarginCashOpeningConflictError, match="^cash_checkpoint_conflict$"):
            await peer.record_certified_margin_cash_opening(loser.write)

    peer = SQLAlchemyRepository(run.repository.db_url, caller_disposes=True)
    try:
        committed, _ = await asyncio.gather(
            run.repository.record_certified_margin_cash_opening(
                replace(winner.write, reverify=verify)
            ),
            compete(peer),
        )
        assert committed == later.pending.public_id
        assert await _fallback(run, later, "awaiting_closing_capture", later.receipt.observed_at)
        assert await peer.record_certified_margin_cash_opening(winner.write) == committed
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
    refused = await _record_cycle(
        run, _Cycle(2, 150, 105, 165, posting=_Posting(110, "10.0000", "deposit", "")), first
    )
    assert await _process(run, refused.receipt, refused.pending.public_id, 2) == (
        MarginCashProcessingResult("incomplete", "unsupported_posting")
    )
    assert await _fallback(run, refused, "unsupported_posting", refused.receipt.observed_at)
    await _new_looks(run, 120)
    closing = await _record_cycle(run, _Cycle(3, 180, 111, 195), refused)
    prepared = await processing._prepare(_request(run, closing, 3))
    assert isinstance(prepared, processing._PreparedOpening)
    await _new_looks(run, 135)
    with (
        patch.object(
            processing,
            "verify_persisted_margin_cash_cut",
            wraps=processing.verify_persisted_margin_cash_cut,
        ) as verify,
        pytest.raises(RuntimeError, match="^unsupported_posting$"),
    ):
        await run.repository.record_certified_margin_cash_opening(prepared.write)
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
    refused = await _record_cycle(run, _Cycle(2, 145, 105, 160), first)
    assert await _fallback(run, refused, "unsupported_posting", refused.receipt.observed_at)
    await _new_looks(run, 120)
    closing = await _record_cycle(run, _Cycle(3, 185, 115, 200), refused)
    proof = NativeWindowProof(
        False, "window_chain_gap", run.scope.wallet_public_id, "kraken", "live"
    )
    real_load = processing.load_margin_receipt_proof

    async def fail_reopen_window(
        session: AsyncSession,
        wallet_public_id: str,
        receipt: MarginLedgerPass,
        *,
        settle_margin_seconds: Decimal,
        cash_since: datetime | None = None,
    ) -> NativeWindowProof:
        """Fail only the full-window reopen loader while letting loan verification pass."""
        if cash_since is not None:
            return proof
        return await real_load(
            session,
            wallet_public_id,
            receipt,
            settle_margin_seconds=settle_margin_seconds,
        )

    with (
        patch.object(
            processing, "_prepare_comparison", side_effect=RuntimeError("unsupported_posting")
        ),
        patch.object(processing, "load_margin_receipt_proof", side_effect=fail_reopen_window),
    ):
        result = await _process(run, closing.receipt, closing.pending.public_id, 3)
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


async def test_first_poll_stores_refusal_before_next_poll_can_reopen(run: _Run) -> None:
    """Require the lasting refusal to be stored before a subsequent poll may reopen.

    Given:
        A healthy opening followed by a deposit and two fresh looks already in place.
    When:
        The first poll runs before any lasting refusal is stored, fallback stores the
        refusal, and a second poll runs afterwards.
    Then:
        The first poll refuses with ``unsupported_posting`` without replacing the opening,
        and only the second poll commits the independent replacement.
    """
    first = await _open(run)
    deposit = await _ledger_receipt(
        run, _Cycle(0, 0, 105, 115, posting=_Posting(110, "11.0000", "deposit", "")), first
    )
    baseline_id = await _new_looks(run, 120)
    poll_one = await _record_cycle(
        run, _Cycle(2, 175, 111, 185, "11.0000", "11.0000"), _RecordedCycle(first.pending, deposit)
    )
    assert await _process(run, poll_one.receipt, poll_one.pending.public_id, 2) == (
        MarginCashProcessingResult("incomplete", "unsupported_posting")
    )
    await _assert_head(run, first)
    assert await _fallback(run, poll_one, "unsupported_posting", poll_one.receipt.observed_at)
    poll_two = await _record_cycle(run, _Cycle(3, 190, 116, 205, "11.0000", "11.0000"), poll_one)
    assert await _process(run, poll_two.receipt, poll_two.pending.public_id, 3) == (
        MarginCashProcessingResult("opening_recorded")
    )
    await _assert_reopening(run, poll_two, first, baseline_id, "11.0000")


async def test_promoted_checkpoint_rejects_pre_cutoff_look_on_window_reopen(
    checkpoint: _Checkpoint,
) -> None:
    """Enforce ``first_look > previous.cutoff`` even on window-backed reopenings.

    Given:
        A promoted checkpoint carrying its ancestor's older baseline, a stored
        ``unattributed_trade_legs`` refusal, and a newer baseline whose first look
        still predates the promoted checkpoint's cutoff.
    When:
        A later clean capture attempts to reopen on the window-backed refusal.
    Then:
        Reopening is refused and the promoted checkpoint stays current.
    """
    run = checkpoint.run
    previous = checkpoint.promoted
    await _new_looks(run, 120)
    blocked = await _record_cycle(
        run,
        _Cycle(
            3,
            _SIX_HOURS + 225,
            _SIX_HOURS + 195,
            _SIX_HOURS + 240,
            "10.0000",
            "10.0000",
            posting=_Posting(_SIX_HOURS + 210, "10.0000"),
        ),
        previous,
    )
    with patch.object(
        processing, "_prepare_comparison", side_effect=RuntimeError("unattributed_trade_legs")
    ):
        assert await _process(run, blocked.receipt, blocked.pending.public_id, 3) == (
            MarginCashProcessingResult("incomplete", "unattributed_trade_legs")
        )
    assert await _fallback(run, blocked, "unattributed_trade_legs", blocked.receipt.observed_at)
    reattempt = await _record_cycle(
        run, _Cycle(4, _SIX_HOURS + 265, _SIX_HOURS + 240, _SIX_HOURS + 280), blocked
    )
    with (
        patch.object(
            processing, "_prepare_comparison", side_effect=RuntimeError("unattributed_trade_legs")
        ),
        patch.object(
            processing,
            "verify_persisted_margin_cash_cut",
            wraps=processing.verify_persisted_margin_cash_cut,
        ),
    ):
        assert await _process(run, reattempt.receipt, reattempt.pending.public_id, 4) == (
            MarginCashProcessingResult("incomplete", "unattributed_trade_legs")
        )
    await _assert_head(run, previous)


@dataclass(frozen=True, slots=True)
class _FillCase:
    """One local fill scenario and its expected reopening outcome."""

    name: str
    leverage: int | None
    second_offset: int | None
    legs: tuple[dict[str, object], ...]
    opens: bool
    refid: str = "TABCDE-12345-678901"
    side: str = "buy"
    scope_sequence: int = 1


async def _seed_local_fill(run: _Run, spec: _FillCase, executed_at: datetime | None) -> None:
    """Seed one committed live Kraken execution with temporal symbol and order lineage."""
    symbol_id, instrument_id, order_id = str(uuid7()), str(uuid7()), str(uuid7())
    seeded_at = run.origin
    async with run.repository.session() as session, session.begin():
        session.add_all(
            [
                Symbol(
                    public_id=symbol_id,
                    native_symbol="BTC-EUR",
                    base="BTC",
                    quote="EUR",
                    created_at=seeded_at,
                    timestamp=seeded_at,
                    known_to=KNOWN_TO_MAX,
                    session_id=run.evaluation_session_id,
                    sequence_id=100 + spec.scope_sequence * 4,
                ),
                Instrument(
                    public_id=instrument_id,
                    symbol_public_id=symbol_id,
                    exchange="kraken",
                    timestamp=seeded_at,
                    known_to=KNOWN_TO_MAX,
                    session_id=run.evaluation_session_id,
                    sequence_id=101 + spec.scope_sequence * 4,
                ),
                Order(
                    public_id=order_id,
                    wallet_public_id=run.scope.wallet_public_id,
                    instrument_public_id=instrument_id,
                    mode="live",
                    side=spec.side,
                    order_type="market",
                    size=1.0,
                    status="filled",
                    leverage=spec.leverage,
                    created_at=seeded_at,
                    timestamp=seeded_at,
                    known_to=KNOWN_TO_MAX,
                    session_id=run.evaluation_session_id,
                    sequence_id=102 + spec.scope_sequence * 4,
                ),
                Execution(
                    public_id=str(uuid7()),
                    order_public_id=order_id,
                    wallet_public_id=run.scope.wallet_public_id,
                    exchange="kraken",
                    mode="live",
                    scope_sequence=spec.scope_sequence,
                    exec_id=spec.refid,
                    trade_id=f"trade-{spec.scope_sequence}",
                    side=spec.side,
                    status="filled",
                    price=10.0,
                    size=0.1,
                    fee=0.0,
                    price_decimal="10.0000",
                    size_decimal="0.10000000",
                    counter_amount_decimal="1.0000",
                    fee_decimal="0.0000",
                    fee_asset="EUR",
                    numeric_provenance="venue_raw",
                    executed_at=executed_at,
                    timestamp=seeded_at,
                    known_to=KNOWN_TO_MAX,
                    session_id=run.evaluation_session_id,
                    sequence_id=103 + spec.scope_sequence * 4,
                ),
            ]
        )


async def _record_cycle_with_watermark(
    run: _Run,
    cycle: _Cycle,
    prior: _RecordedCycle,
    *,
    watermark: int,
    native_entries: tuple[dict[str, object], ...] = (),
) -> _RecordedCycle:
    """Persist a pending capture at ``watermark`` with optional custom native postings."""
    scope = run.scope
    read_at = run.origin + timedelta(seconds=cycle.account_read)
    authority = read_at + _AUTHORITY
    balances = {"ZEUR": {"balance": cycle.native_total, "hold_trade": "0.0000"}}
    if cycle.extra_balances:
        balances.update(cycle.extra_balances)
    async with run.repository.session() as session, session.begin():
        account = await _store_ordinary_account(
            session, cycle.attempt, read_at, cycle.observed_total, prior
        )
        if cycle.extra_balances:
            rows = json.loads(account.balances_json or "[]")
            for asset_code, entry in cycle.extra_balances.items():
                norm = "BTC" if asset_code == "XXBT" else asset_code
                rows.append(
                    {
                        "currency": norm,
                        "total": float(entry["balance"]),
                        "free": float(entry["balance"]),
                        "used": 0.0,
                        "total_decimal": entry["balance"],
                    }
                )
            account.balances_json = json.dumps(rows)
            obs = await session.get(VenueAccountObservation, account.current_attempt_observation_id)
            assert obs is not None
            obs.balances_json = account.balances_json
            await session.flush()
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
            balances_json=json.dumps(balances, sort_keys=True),
            trade_balance=KrakenTradeBalance(
                cycle.native_total, cycle.native_total, "0", "0", "0", "0", None, "0.00"
            ),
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
                authority,
            ),
        )
        assert await append_margin_cash_pending(session, pending)
    if not native_entries:
        return _RecordedCycle(pending, await _ledger_receipt(run, cycle, prior))
    native = VenueLedgerNativeScope(
        scope.account_scope, scope.credential_public_id, scope.credential_timestamp
    )
    started_at = run.origin + timedelta(seconds=cycle.end + 61)
    requested_at = started_at + timedelta(milliseconds=10)
    completed_at = requested_at + timedelta(milliseconds=100)
    terminal_id = str(uuid7())
    logical_start = int(run.origin.timestamp()) + cycle.logical_start
    wire_end = int(run.origin.timestamp()) + cycle.end
    built = []
    for spec in native_entries:
        row = _entry(str(uuid7()), str(spec["amount"]), terminal_id)
        row["wallet_public_id"] = scope.wallet_public_id
        row["refid"] = str(spec["refid"])
        row["ledger_time_text"] = str(int(run.origin.timestamp()) + int(str(spec["second"])))
        row["observed_at"] = completed_at
        row["ledger_type"] = str(spec["ledger_type"])
        row["subtype"] = str(spec["subtype"])
        row["asset"] = str(spec["asset"])
        row["balance_text"] = str(spec["balance"])
        built.append(row)
    entries = tuple(built)
    window = VenueLedgerNativeWindowRead(
        start_second=logical_start - 1,
        end_second=wire_end,
        logical_start_second=logical_start,
        completed_at=completed_at,
        scope=native,
        resume_token=None,
        next_token=None,
        pages=(VenueLedgerNativePageRead(None, None, entries, requested_at, completed_at),),
        expected_previous_observation_id=prior.receipt.observation_id,
    )
    cursor = replace(
        _cursor(second=wire_end, as_of=run.origin, session_id=run.evaluation_session_id),
        wallet_public_id=scope.wallet_public_id,
        boundary_watermark=0,
        reported_count=None,
        ingested_count=len(entries),
        pass_started_at=started_at,
        observed_at=completed_at,
        observation_id=terminal_id,
        trade_balance_json=None,
        trade_balance_observed_at=None,
        window_read=window,
    )
    assert await run.repository.commit_venue_ledger_pass(entries, cursor) == len(entries)
    return _RecordedCycle(
        pending,
        MarginLedgerPass(terminal_id, native, wire_end, None, started_at, completed_at),
    )


@pytest.mark.parametrize(
    "spec",
    [
        _FillCase("leveraged-no-legs", 2, 152, (), False),
        _FillCase("spot-no-legs", None, 152, (), False),
        _FillCase("spot-missing-time", None, None, (), False),
        _FillCase(
            "spot-partial-leg",
            None,
            152,
            (
                {
                    "refid": "TABCDE-12345-678901",
                    "second": 152,
                    "ledger_type": "trade",
                    "subtype": "tradespot",
                    "asset": "ZEUR",
                    "amount": "-1.0000",
                    "balance": "10.0000",
                },
            ),
            False,
        ),
        _FillCase("pre-look-unattributed", 2, 138, (), True),
        _FillCase(
            "post-look-matched-buy",
            None,
            152,
            (
                {
                    "refid": "TABCDE-12345-678901",
                    "second": 152,
                    "ledger_type": "trade",
                    "subtype": "tradespot",
                    "asset": "XXBT",
                    "amount": "0.10000000",
                    "balance": "0.10000000",
                },
                {
                    "refid": "TABCDE-12345-678901",
                    "second": 152,
                    "ledger_type": "trade",
                    "subtype": "tradespot",
                    "asset": "ZEUR",
                    "amount": "-1.0000",
                    "balance": "10.0000",
                },
            ),
            True,
        ),
    ],
    ids=[
        "leveraged-no-legs",
        "spot-no-legs",
        "spot-missing-time",
        "spot-partial-leg",
        "pre-look-unattributed",
        "post-look-matched-buy",
    ],
)
async def test_reopen_requires_matching_native_legs_for_local_fills_since_first_look(
    run: _Run, spec: _FillCase
) -> None:
    """Block reopening on unattributed, partial, unproven-time or leveraged fills since first look.

    Given:
        A stored lasting refusal after a deposit and two fresh looks starting at ``origin + 143s``.
    When:
        A local execution exists in ``(previous.watermark, closing.watermark]`` either after
        the first look (leveraged, missing legs, partial leg, missing timestamp, or fully
        matched plain Spot buy) or strictly before the first look.
    Then:
        Only a strictly pre-look fill or a plain Spot fill with both matching native legs
        reopens; all other cases stay refused.
    """
    catalog = MarginCashAssetCatalog(
        native_assets={
            "ZEUR": {"aclass": "currency", "altname": "EUR", "decimals": 4, "status": "enabled"},
            "XXBT": {"aclass": "currency", "altname": "XBT", "decimals": 8, "status": "enabled"},
        },
        native_pairs={"BTC-EUR": {"base": "XXBT", "quote": "ZEUR"}},
        normalized_currency_codes={"ZEUR": "EUR", "XXBT": "BTC"},
    )
    first = await _open(run)
    refused = await _record_cycle(
        run,
        _Cycle(
            2, 135, 105, 142, "11.0000", "11.0000", posting=_Posting(110, "11.0000", "deposit", "")
        ),
        first,
    )
    assert await _process(run, refused.receipt, refused.pending.public_id, 2) == (
        MarginCashProcessingResult("incomplete", "unsupported_posting")
    )
    assert await _fallback(run, refused, "unsupported_posting", refused.receipt.observed_at)
    await _new_looks(run, 143)
    executed_at = (
        None if spec.second_offset is None else run.origin + timedelta(seconds=spec.second_offset)
    )
    await _seed_local_fill(run, spec, executed_at)
    extra_bal = (
        {"XXBT": {"balance": "0.10000000", "hold_trade": "0.00000000"}}
        if spec.name == "post-look-matched-buy"
        else None
    )
    total_eur = "10.0000" if spec.legs else "11.0000"
    attempt = await _record_cycle_with_watermark(
        run,
        _Cycle(3, 220, 115, 230, total_eur, total_eur, extra_balances=extra_bal),
        refused,
        watermark=1,
        native_entries=spec.legs,
    )
    now = attempt.receipt.observed_at + timedelta(seconds=1)
    with (
        patch.object(processing, "datetime", wraps=datetime) as app_clock,
        patch("snapper.data.repository.datetime", wraps=datetime) as writer_clock,
    ):
        app_clock.now.return_value = writer_clock.now.return_value = now
        result = await process_margin_cash_receipt(
            run.repository,
            run.scope.wallet_public_id,
            attempt.receipt,
            pending_capture_public_id=attempt.pending.public_id,
            evaluated_at=attempt.receipt.observed_at,
            evaluation_session_id=run.evaluation_session_id,
            evaluation_sequence_id=3,
            asset_catalog=catalog,
        )
    if spec.opens:
        assert result == MarginCashProcessingResult("opening_recorded")
    else:
        assert result.status == "incomplete"
        await _assert_head(run, first)


async def test_late_margin_posting_blocks_window_backed_reopening(run: _Run) -> None:
    """Reject a window-backed reopening when a margin posting occurs on or after first look.

    Given:
        A stored window-backed refusal and a native margin posting at ``origin + 112s``.
    When:
        Two fresh looks start at ``origin + 110s`` and a clean later capture tries to reopen.
    Then:
        The late comparison blocker refuses reopening and keeps the previous opening active.
    """
    first = await _open(run)
    native = await _ledger_receipt(
        run, _Cycle(0, 0, 105, 125, posting=_Posting(112, "10.0000", "margin", "")), first
    )
    refused = await _record_cycle(
        run, _Cycle(2, 175, 113, 185), _RecordedCycle(first.pending, native)
    )
    assert await _fallback(run, refused, "unattributed_trade_legs", refused.receipt.observed_at)
    await _new_looks(run, 110)
    closing = await _record_cycle(run, _Cycle(3, 195, 115, 205), refused)
    with patch.object(
        processing, "_prepare_comparison", side_effect=RuntimeError("unattributed_trade_legs")
    ):
        result = await _process(run, closing.receipt, closing.pending.public_id, 3)
    assert result == MarginCashProcessingResult("incomplete", "unattributed_trade_legs")
    await _assert_head(run, first)


def test_reopen_pair_and_spot_leg_helpers_cover_all_mismatch_and_sell_paths() -> None:
    """Verify Spot pair lookup and two-leg validation across sell, time, asset and catalog edges.

    Given:
        Synthetic catalog pairs and native Spot postings with matching sell legs, differing
        timestamps, mismatched assets, or malformed catalog rows.
    When:
        Checked directly via ``_pair_assets`` and ``_spot_legs_match``.
    Then:
        Only exact two-leg same-time opposing base/quote pairs pass; all defects return False.
    """
    catalog = MarginCashAssetCatalog(
        native_assets={},
        native_pairs={
            "BTC-EUR": {"base": "XXBT", "quote": "ZEUR"},
            "BAD-DICT": "not-a-dict",
            "BAD-FIELDS": {"base": 1, "quote": "ZEUR"},
        },
        normalized_currency_codes={},
    )
    assert processing._pair_assets(catalog, None) is None
    assert processing._pair_assets(catalog, "BAD-DICT") is None
    assert processing._pair_assets(catalog, "BAD-FIELDS") is None
    assert processing._pair_assets(catalog, "BTC-EUR") == ("XXBT", "ZEUR")

    now = datetime.now(UTC)

    def _leg(asset: str, amount: str, stamp: str = "150") -> VenueLedgerEntryRecord:
        """Create one minimal native Spot posting for helper verification."""
        return VenueLedgerEntryRecord(
            venue_ledger_id=str(uuid7()),
            wallet_public_id=str(uuid7()),
            exchange="kraken",
            mode="live",
            observation_id=str(uuid7()),
            refid="TABCDE-12345-678901",
            ledger_time_text=stamp,
            ledger_type="trade",
            subtype="tradespot",
            aclass="currency",
            asset=asset,
            amount_text=amount,
            fee_text="0",
            balance_text="1",
            observed_at=now,
        )

    assert processing._spot_legs_match(
        (_leg("ZEUR", "10.0000"), _leg("XXBT", "-0.10000000")), ("XXBT", "ZEUR"), "sell"
    )
    assert not processing._spot_legs_match(
        (_leg("XXBT", "-0.10000000", "150"), _leg("ZEUR", "10.0000", "151")),
        ("XXBT", "ZEUR"),
        "sell",
    )
    assert not processing._spot_legs_match(
        (_leg("XXBT", "-0.10000000"), _leg("ZUSD", "10.0000")), ("XXBT", "ZEUR"), "sell"
    )


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            RuntimeError("The margin cash cut no longer has current certificate authority"),
            "unsupported_posting",
        ),
        (MarginCashOpeningConflictError("cash_checkpoint_conflict"), "cash_checkpoint_conflict"),
        (RuntimeError("operator_review_required"), "operator_review_required"),
    ],
    ids=["stale-prefix", "conflict", "operator-review"],
)
async def test_replacement_write_guard_failure_preserves_original_refusal(
    run: _Run, error: Exception, expected: str
) -> None:
    """Preserve the original refusal on write-side replacement guard races while keeping conflict and review explicit.

    Given:
        A stored lasting deposit refusal and two fresh looks ready to commit a replacement.
    When:
        ``record_certified_margin_cash_opening`` raises a free-text stale-prefix guard error,
        a ``MarginCashOpeningConflictError``, or ``operator_review_required``.
    Then:
        Free-text guard races return ``unsupported_posting`` instead of
        ``cash_receipt_processing_failed``, while conflict and review codes stay explicit.
    """
    first = await _open(run)
    refused = await _record_cycle(
        run,
        _Cycle(
            2, 150, 105, 165, "11.0000", "11.0000", posting=_Posting(110, "11.0000", "deposit", "")
        ),
        first,
    )
    assert await _process(run, refused.receipt, refused.pending.public_id, 2) == (
        MarginCashProcessingResult("incomplete", "unsupported_posting")
    )
    assert await _fallback(run, refused, "unsupported_posting", refused.receipt.observed_at)
    await _new_looks(run, 135)
    reopen_attempt = await _record_cycle(
        run, _Cycle(3, 185, 111, 200, "11.0000", "11.0000"), refused
    )
    with patch.object(
        SQLAlchemyRepository, "record_certified_margin_cash_opening", side_effect=error
    ):
        result = await _process(run, reopen_attempt.receipt, reopen_attempt.pending.public_id, 3)
    assert result == MarginCashProcessingResult("incomplete", expected)
    await _assert_head(run, first)
