"""Test bounded historical proofs from committed Kraken ledger windows."""

import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from decimal import Decimal
from uuid import uuid7

import pytest
from sqlalchemy import Select
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.engine import ScalarResult
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.application.portfolio import margin_receipt_proof
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.application.portfolio.margin_receipt_proof import load_margin_receipt_proof
from snapper.data.models import Base
from snapper.data.models import VenueLedgerCursor
from snapper.data.models import VenueLedgerEntry
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.venue_ledger_store import VenueLedgerInsertRow
from snapper.data.venue_ledger_store import VenueLedgerNativePageRead
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from snapper.data.venue_ledger_store import VenueLedgerNativeWindowRead
from snapper.data.venue_ledger_store import write_ledger_pass
from tests.data.test_venue_ledger_repository import _NATIVE_SCOPE
from tests.data.test_venue_ledger_repository import _WALLET
from tests.data.test_venue_ledger_repository import _cursor
from tests.data.test_venue_ledger_repository import _entry

_ORIGIN = datetime(2026, 12, 1, tzinfo=UTC)
_SECOND = int(_ORIGIN.timestamp())
_MARGIN = Decimal(60)
_WITNESS = _ORIGIN + timedelta(seconds=10, microseconds=123456)


@dataclass(frozen=True)
class _Window:
    """One pass with logical bounds expressed as seconds from the test origin."""

    start: int
    end: int
    entries: tuple[VenueLedgerInsertRow, ...] = ()
    scope: VenueLedgerNativeScope = _NATIVE_SCOPE
    status: str | None = None
    continuation: str | None = None
    resume: str | None = None
    no_pages: bool = False


_EMPTY_ATTEMPT = _Window(0, 60, status="ledger_backlog", no_pages=True)


@pytest.fixture
async def history() -> AsyncIterator[AsyncSession]:
    """Give each test an isolated ledger with real SQLite constraints."""
    engine = create_async_engine("sqlite+aiosqlite://")
    tables = [
        Base.metadata.tables[model.__tablename__]
        for model in (VenueLedgerCursor, VenueLedgerEntry, VenueLedgerWindowObservation)
    ]
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all, tables=tables)
        async with AsyncSession(engine) as session:
            yield session
    finally:
        await engine.dispose()


def _trade(name: str, offset: int) -> VenueLedgerInsertRow:
    """Make one exact Spot posting at an integer second."""
    entry = _entry(name, "1.25")
    entry["ledger_type"] = "trade"
    entry["subtype"] = "tradespot"
    entry["ledger_time_text"] = str(_SECOND + offset)
    return entry


async def _append(
    session: AsyncSession,
    window: _Window,
    previous: MarginLedgerPass | None = None,
    *,
    wallet: str = _WALLET,
) -> MarginLedgerPass:
    """Append a scoped native attempt, preserving the distinction between links and cursors."""
    identifier = str(uuid7())
    prior_id = previous.observation_id if previous else None
    end = _SECOND + window.end
    started = _ORIGIN + timedelta(seconds=window.end + 61)
    if previous:
        started = max(started, previous.observed_at + timedelta(seconds=1))
    requested = started + timedelta(milliseconds=1)
    completed = requested + timedelta(milliseconds=100)
    entries = []
    for entry in window.entries:
        row = entry.copy()
        row["observation_id"] = identifier
        row["observed_at"] = completed
        row["wallet_public_id"] = wallet
        entries.append(row)
    page = VenueLedgerNativePageRead(
        requested_cursor=window.resume,
        next_cursor=window.continuation,
        entries=entries,
        requested_at=requested,
        completed_at=completed,
    )
    native = VenueLedgerNativeWindowRead(
        start_second=_SECOND + window.start - 1,
        end_second=end,
        logical_start_second=_SECOND + window.start,
        completed_at=completed,
        scope=window.scope,
        resume_token=window.resume,
        next_token=window.continuation,
        previous_observation_id=prior_id if window.resume else None,
        expected_previous_observation_id=prior_id,
        pages=() if window.no_pages else (page,),
        seen_tokens=tuple(token for token in (window.resume, window.continuation) if token),
    )
    cursor = replace(
        _cursor(second=end if window.status is None else None, as_of=_ORIGIN, status=window.status),
        wallet_public_id=wallet,
        cursor_ids=tuple(
            row["venue_ledger_id"] for row in entries if row["ledger_time_text"] == str(end)
        ),
        reported_count=None,
        ingested_count=len(entries) if window.status is None else 0,
        pass_started_at=started,
        observed_at=completed,
        observation_id=identifier,
        trade_balance_observed_at=started,
        window_read=native,
    )
    await write_ledger_pass(session, "sqlite", entries, cursor)
    await session.commit()
    return MarginLedgerPass(identifier, window.scope, end, window.status, started, completed)


async def _history(
    session: AsyncSession, closing: MarginLedgerPass, since: datetime = _ORIGIN
) -> NativeWindowProof:
    """Request a proof back to the exact earlier witness."""
    return await load_margin_receipt_proof(
        session, _WALLET, closing, settle_margin_seconds=_MARGIN, since=since
    )


async def test_adjacent_windows_include_resumed_evidence(history: AsyncSession) -> None:
    """Follow a resumed earlier window and deduplicate the shared wire second.

    Given: Two passes to finish one window and a later terminal with a one-second overlap.
    When: The witness is at the first logical second of the earlier window.
    Then: The complete ordered proof includes the first page and each posting exactly once.
    """
    shared = _trade("edge", 60)
    root = await _append(
        history, _Window(0, 60, (_trade("early", 1),), status="ledger_backlog", continuation="more")
    )
    first = await _append(history, _Window(0, 60, (shared,), resume="more"), root)
    last = await _append(history, _Window(60, 120, (shared, _trade("late", 119))), first)
    proof = await _history(history, last)
    assert proof.certified and proof.reason is None
    assert proof.terminal_observation_id == last.observation_id
    assert proof.chain_terminal_ids == (first.observation_id, last.observation_id)
    assert (proof.wire_start_second, proof.logical_start_second) == (_SECOND - 1, _SECOND)
    assert proof.wire_end_second == _SECOND + 120
    assert [row.venue_ledger_id for row in proof.postings] == ["early", "edge", "late"]
    assert proof.postings[0].observation_id == root.observation_id
    assert proof.duplicate_ids == ("edge",)


async def test_cash_history_has_no_witness_classification(history: AsyncSession) -> None:
    """Keep the normal cash proof distinct from a dated witness proof.

    Given: Two complete consecutive windows in the same live Kraken account.
    When: Ordinary replay asks for the first logical second as its opening boundary.
    Then: The entire interval is certified without a dated classification filter.
    """
    first = await _append(history, _Window(0, 60, (_trade("early", 1),)))
    last = await _append(history, _Window(60, 120, (_trade("late", 119),)), first)

    result = await load_margin_receipt_proof(
        history, _WALLET, last, settle_margin_seconds=_MARGIN, cash_since=_ORIGIN
    )
    ambiguous = await load_margin_receipt_proof(
        history, _WALLET, last, settle_margin_seconds=_MARGIN, cash_since=_ORIGIN, since=_ORIGIN
    )

    assert result.certified and result.witness_since is None
    assert result.chain_terminal_ids == (first.observation_id, last.observation_id)
    assert not ambiguous.certified and ambiguous.reason == "ambiguous_native_history_start"


async def test_cash_history_refuses_when_earliest_window_starts_after_opening_cutoff(
    history: AsyncSession,
) -> None:
    """Refuse ordinary cash replay when stored windows do not reach back to the opening cut.

    Given: A single complete window covering seconds 60..120 without an earlier 0..60 window.
    When: Ordinary cash history is requested with ``cash_since`` at second 0.
    Then: The proof is withheld with ``cash_history_gap``.
    """
    later_only = await _append(history, _Window(60, 120, (_trade("late", 119),)))

    result = await load_margin_receipt_proof(
        history, _WALLET, later_only, settle_margin_seconds=_MARGIN, cash_since=_ORIGIN
    )

    assert not result.certified
    assert result.reason == "cash_history_gap"


@pytest.mark.parametrize(
    ("since", "allowed"),
    [
        (_ORIGIN, True),
        (_ORIGIN + timedelta(seconds=60), True),
        (_ORIGIN + timedelta(seconds=60, microseconds=1), False),
        (_ORIGIN - timedelta(microseconds=1), False),
        (_ORIGIN.replace(tzinfo=None), False),
    ],
)
async def test_exact_witness_bounds(history: AsyncSession, since: datetime, allowed: bool) -> None:
    """Compare the full instant against logical coverage without flooring it.

    Given: A settled native window ending at an exact integer second.
    When: The witness is on a boundary, outside by a microsecond, or naive.
    Then: Only aware instants inside the inclusive logical bounds can certify.
    """
    last = await _append(history, _Window(0, 60))
    proof = await _history(history, last, since)
    assert proof.certified is allowed


async def test_history_budget_uses_exact_elapsed_day(history: AsyncSession) -> None:
    """Bound elapsed time even when the data fits in a single receipt.

    Given: A window covering more than one day before the closing receipt.
    When: The witness is exactly a day old and then one microsecond older.
    Then: Only the first witness is within the allowed interval.
    """
    last = await _append(history, _Window(0, 86_460))
    since = _ORIGIN + timedelta(seconds=60)
    assert (await _history(history, last, since)).certified
    assert not (await _history(history, last, since - timedelta(microseconds=1))).certified


@pytest.mark.parametrize("with_failed_bridge", [False, True])
async def test_gap_between_terminal_windows(
    history: AsyncSession, with_failed_bridge: bool
) -> None:
    """A missing interval cannot acquire coverage from a failed pass.

    Given: A gap between successful windows, optionally occupied by a failed pass.
    When: The requested witness precedes the gap.
    Then: The closing receipt cannot certify the interval.
    """
    prior = await _append(history, _Window(0, 45))
    if with_failed_bridge:
        prior = await _append(history, _Window(45, 60, status="ledger_cursor_gap"), prior)
    last = await _append(history, _Window(60, 120), prior)
    assert not (await _history(history, last)).certified


async def test_duplicate_terminal_is_ambiguous(history: AsyncSession) -> None:
    """Refuse two independently completed versions of the same interval.

    Given: Two successful receipts for the same bounds with distinct identities and clocks.
    When: A later receipt asks to extend back across both.
    Then: The loader refuses to pick an arbitrary history.
    """
    one = await _append(history, _Window(0, 60))
    two = await _append(history, _Window(0, 60), one)
    last = await _append(history, _Window(60, 120), two)
    assert not (await _history(history, last)).certified


async def test_previous_terminal_is_stale(history: AsyncSession) -> None:
    """Bind the final window to the supplied receipt and the current cursor.

    Given: Another completed window follows the requested terminal.
    When: Its predecessor is offered as the closing pass.
    Then: The loader cannot replace that choice silently with the latest one.
    """
    first = await _append(history, _Window(0, 60))
    previous = await _append(history, _Window(60, 120), first)
    last = await _append(history, _Window(120, 180), previous)
    assert not (await _history(history, previous)).certified
    assert (await _history(history, last)).certified


@pytest.mark.parametrize(
    "scope",
    [
        replace(
            _NATIVE_SCOPE,
            credential_timestamp=_NATIVE_SCOPE.credential_timestamp + timedelta(seconds=1),
        ),
        replace(_NATIVE_SCOPE, account_id="another-account"),
        replace(_NATIVE_SCOPE, credential_public_id=_WALLET),
    ],
)
async def test_history_cannot_cross_key_or_account(
    history: AsyncSession, scope: VenueLedgerNativeScope
) -> None:
    """Never infer historical identity from the final credential alone.

    Given: An earlier receipt from another account, key or revision of the same key.
    When: Its interval is required to cover the witness.
    Then: The proof refuses credentials that disagree.
    """
    first = await _append(history, _Window(0, 60, scope=scope))
    last = await _append(history, _Window(60, 120), first)
    proof = await _history(history, last)
    assert not proof.certified and proof.reason == "credential_scope_mismatch"


@pytest.mark.parametrize("foreign", [False, True])
async def test_unlinked_failed_attempt_is_scoped(history: AsyncSession, foreign: bool) -> None:
    """Keep stray failures local to the account that produced them.

    Given: A failed independent attempt in the time range of two valid windows.
    When: The failure belongs to this wallet or a different wallet.
    Then: It invalidates only its own wallet's proof.
    """
    first = await _append(history, _Window(0, 60))
    failure = _Window(60, 90, status="ledger_cursor_gap")
    if foreign:
        await _append(history, failure, wallet=str(uuid7()))
    else:
        first = await _append(history, failure, first)
    last = await _append(history, _Window(60, 120), first)
    assert (await _history(history, last)).certified is foreign


@pytest.mark.parametrize(
    ("kind", "reason"),
    [
        ("flexlinetransfer", "flexline_posting_unsupported"),
        ("flexlineinterest", "flexline_posting_unsupported"),
        ("withdrawal", "unsupported_posting"),
        ("staking", None),
    ],
)
async def test_earlier_posting_blocks_both_histories_unless_it_is_a_reward(
    history: AsyncSession, kind: str, reason: str | None
) -> None:
    """A clean final page cannot erase an unsupported historical posting.

    Given: A liability, a withdrawal or a staking reward in the first of two continuous windows.
    When: The cash history or the dated loan history requires both intervals.
    Then: Only the reward leaves both of them certified, and every posting stays in the proof.
    """
    posting = _trade("earlier", 10)
    posting["ledger_type"] = kind
    posting["subtype"] = ""
    first = await _append(history, _Window(0, 60, (posting,)))
    last = await _append(history, _Window(60, 120), first)
    cash = await load_margin_receipt_proof(
        history, _WALLET, last, settle_margin_seconds=_MARGIN, cash_since=_ORIGIN
    )
    for proof in (cash, await _history(history, last)):
        assert (proof.certified, proof.reason) == (reason is None, reason)
        assert [row.venue_ledger_id for row in proof.postings] == ["earlier"]


async def test_overlap_with_different_membership(history: AsyncSession) -> None:
    """Verify the shared boundary even when the stored union is complete.

    Given: A trade at the shared second appears in only the earlier interval.
    When: The closing receipt supplies an empty page.
    Then: A union containing the posting does not prove continuity.
    """
    first = await _append(history, _Window(0, 60, (_trade("edge", 60),)))
    last = await _append(history, _Window(60, 120), first)
    assert not (await _history(history, last)).certified


async def test_fractional_witness_excludes_older_terminal(history: AsyncSession) -> None:
    """Keep earlier unrelated history outside the requested interval.

    Given: A prior account revision whose interval ends at the closing window's start.
    When: The witness is one microsecond after the old terminal.
    Then: The later window alone proves the interval under the current credential.
    """
    old = replace(_NATIVE_SCOPE, account_id="another-account")
    first = await _append(history, _Window(0, 60, scope=old))
    last = await _append(history, _Window(60, 120), first)
    proof = await _history(history, last, _ORIGIN + timedelta(seconds=60, microseconds=1))
    assert proof.certified
    assert proof.chain_terminal_ids == (last.observation_id,)


async def test_historical_chain_must_include_all_links(history: AsyncSession) -> None:
    """Refuse a broken predecessor link in an earlier window.

    Given: A complete closing interval and a native chain with a missing root.
    When: The earlier interval is loaded.
    Then: The final window cannot conceal the broken chain.
    """
    first = await _append(history, _Window(0, 60))
    last = await _append(history, _Window(60, 120), first)
    await history.execute(
        update(VenueLedgerWindowObservation)
        .where(VenueLedgerWindowObservation.observation_id == first.observation_id)
        .values(previous_observation_id=str(uuid7()))
    )
    await history.commit()
    assert not (await _history(history, last)).certified


async def test_aggregate_read_budgets_are_hard_bounds(
    history: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject results that would require truncating the receipt set or payloads.

    Given: Two complete and otherwise valid windows.
    When: The aggregate receipt or character budget falls one unit below the necessary size.
    Then: Neither partially loaded interval can certify.
    """
    first = await _append(history, _Window(0, 60))
    last = await _append(history, _Window(60, 120), first)
    size = await history.scalar(
        select(func.sum(func.length(VenueLedgerWindowObservation.pages_json)))
    )
    assert isinstance(size, int)
    monkeypatch.setattr(margin_receipt_proof, "_MAX_HISTORY_RECEIPTS", 2)
    monkeypatch.setattr(margin_receipt_proof, "_MAX_HISTORY_CHARS", size)
    assert (await _history(history, last)).certified
    with monkeypatch.context() as cap:
        cap.setattr(margin_receipt_proof, "_MAX_HISTORY_RECEIPTS", 1)
        assert not (await _history(history, last)).certified
    with monkeypatch.context() as cap:
        cap.setattr(margin_receipt_proof, "_MAX_RECEIPT_CHARS", 1)
        assert not (await _history(history, last)).certified
    monkeypatch.setattr(margin_receipt_proof, "_MAX_HISTORY_CHARS", size - 1)
    assert not (await _history(history, last)).certified


async def test_history_missing_for_requested_wallet(history: AsyncSession) -> None:
    """Keep the supplied terminal bound to its own wallet.

    Given: The only terminal belongs to a different wallet.
    When: The supplied ID is presented for the expected wallet.
    Then: Empty scoped history cannot provide evidence.
    """
    foreign = await _append(history, _Window(0, 60), wallet=str(uuid7()))
    assert not (await _history(history, foreign)).certified


async def test_single_chain_depth_is_bounded_inside_history(
    history: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A small overall history can still exceed the per-window budget.

    Given: A complete two-pass window followed by a terminal.
    When: The per-window budget allows only a single receipt.
    Then: The entire proof is withheld.
    """
    root = await _append(history, _Window(0, 60, status="ledger_backlog", continuation="more"))
    first = await _append(history, _Window(0, 60, resume="more"), root)
    last = await _append(history, _Window(60, 120), first)
    assert (await _history(history, last)).certified
    monkeypatch.setattr(margin_receipt_proof, "_MAX_RECEIPTS", 1)
    assert not (await _history(history, last)).certified


@pytest.mark.parametrize("clock", ["started", "completed"])
async def test_pass_clocks_cannot_regress_across_windows(history: AsyncSession, clock: str) -> None:
    """Keep pass clocks monotonic independently of page clock checks.

    Given: Two successful windows with coherent page clocks inside each receipt.
    When: The second pass starts or finishes before the corresponding earlier clock.
    Then: The combined timeline cannot certify.
    """
    first = await _append(history, _Window(0, 60))
    last = await _append(history, _Window(60, 120), first)
    if clock == "started":
        started = first.pass_started_at - timedelta(microseconds=1)
        await history.execute(
            update(VenueLedgerWindowObservation)
            .where(VenueLedgerWindowObservation.observation_id == last.observation_id)
            .values(started_at=started)
        )
        await history.execute(update(VenueLedgerCursor).values(pass_started_at=started))
        last = replace(last, pass_started_at=started)
    else:
        await history.execute(
            update(VenueLedgerWindowObservation)
            .where(VenueLedgerWindowObservation.observation_id == first.observation_id)
            .values(completed_at=last.observed_at + timedelta(microseconds=1))
        )
    await history.commit()
    assert not (await _history(history, last)).certified


async def test_history_changed_between_size_and_payload_reads(
    history: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Do not accept payloads that were absent from the budget check.

    Given: Two real terminal receipts which together prove the requested history.
    When: The first query sees one fewer row than the subsequent payload query.
    Then: The proof is withheld even though the final set is individually valid.
    """
    first = await _append(history, _Window(0, 60))
    last = await _append(history, _Window(60, 120), first)
    assert (await _history(history, last)).certified
    read = history.scalars
    reads = 0

    async def earlier_snapshot(statement: Select[tuple[object]]) -> ScalarResult[object]:
        """Expose a smaller committed set only for the size read."""
        nonlocal reads
        reads += 1
        return await read(statement.offset(1) if reads == 1 else statement)

    monkeypatch.setattr(history, "scalars", earlier_snapshot)
    assert not (await _history(history, last)).certified
    assert reads == 2


def _fractional_posting(name: str, kind: str, fraction: str) -> VenueLedgerInsertRow:
    """Keep the original venue precision around the first account witness."""
    row = _trade(name, 10)
    row["ledger_type"] = kind
    row["subtype"] = ""
    row["ledger_time_text"] = f"{_SECOND + 10}.{fraction}"
    return row


@pytest.mark.parametrize("kind", ["flexlinetransfer", "flexlineinterest", "unknown"])
async def test_prior_posting_remains_in_proof_without_a_current_refusal(
    history: AsyncSession, kind: str
) -> None:
    """Scope classification to the earlier witness while retaining the whole native window.

    Given: One unsupported posting ten nanoseconds before a verified account reading.
    When: The exact same page is checked with and without that reading.
    Then: Only the scoped proof succeeds and both proofs retain the original posting.
    """
    prior = _fractional_posting("prior", kind, "12345599")
    receipt = await _append(history, _Window(0, 60, (prior,)))
    ordinary = await load_margin_receipt_proof(
        history, _WALLET, receipt, settle_margin_seconds=_MARGIN
    )
    assert not ordinary.certified and ordinary.witness_since is None
    assert ordinary.unsupported_ids == ("prior",)
    assert ordinary.flexline_ids == (() if kind == "unknown" else ("prior",))
    proof = await _history(history, receipt, _WITNESS)
    assert proof.certified and proof.reason is None
    assert proof.witness_since == _WITNESS
    assert proof.flexline_ids == proof.unsupported_ids == ()
    assert proof.postings == ordinary.postings
    assert proof.postings[0].ledger_time_text == prior["ledger_time_text"]


@pytest.mark.parametrize("fraction", ["123456", "12345600", "12345601"])
@pytest.mark.parametrize("kind", ["flexlineinterest", "unknown"])
async def test_classification_includes_the_witness_instant(
    history: AsyncSession, fraction: str, kind: str
) -> None:
    """Report only unsupported postings at or after the exact witness time.

    Given: A prior loan and a second unsupported posting in the same whole second.
    When: The second is exactly at or ten nanoseconds beyond a non-UTC witness.
    Then: The whole history is refused with only the second posting classified.
    """
    prior = _fractional_posting("prior", "flexlinetransfer", "12345599")
    current = _fractional_posting("current", kind, fraction)
    first = await _append(history, _Window(0, 60, (prior, current)))
    last = await _append(history, _Window(60, 120, (_trade("later", 90),)), first)
    since = _WITNESS.astimezone(timezone(timedelta(hours=5, minutes=30)))
    proof = await _history(history, last, since)
    assert not proof.certified and proof.witness_since == since
    assert proof.unsupported_ids == ("current",)
    assert proof.flexline_ids == (() if kind == "unknown" else ("current",))
    assert [row.venue_ledger_id for row in proof.postings] == ["prior", "current", "later"]


@pytest.mark.parametrize("fault", ["absent", "conflict", "extra"])
async def test_pre_witness_integrity_still_covers_both_directions(
    history: AsyncSession, fault: str
) -> None:
    """A witness limits liability classification only.

    Given: A proven earlier posting in the first window and a later terminal.
    When: The local posting is absent, disagrees in amount or has an unreported companion.
    Then: The same history loses certification despite every discrepancy predating the witness.
    """
    prior = _fractional_posting("prior", "flexlineinterest", "12345599")
    first = await _append(history, _Window(0, 60, (prior,)))
    last = await _append(history, _Window(60, 120), first)
    valid = await _history(history, last, _WITNESS)
    assert valid.certified and valid.witness_since == _WITNESS
    assert [row.venue_ledger_id for row in valid.postings] == ["prior"]
    if fault == "extra":
        extra = _fractional_posting("extra", "unknown", "12345598")
        history.add(VenueLedgerEntry(**extra))
    elif fault == "absent":
        await history.execute(update(VenueLedgerEntry).values(wallet_public_id=str(uuid7())))
    else:
        await history.execute(update(VenueLedgerEntry).values(amount_text="1.26"))
    await history.commit()
    proof = await _history(history, last, _WITNESS)
    assert not proof.certified
    if fault == "conflict":
        assert proof.conflicting_ids == ("prior",)
    else:
        assert proof.missing_stored_ids == (("extra",) if fault == "extra" else ("prior",))


async def test_witness_cannot_skip_a_gap_after_a_prior_loan(history: AsyncSession) -> None:
    """Do not truncate the interval as soon as the first posting is classified.

    Given: A loan before the witness and a later interval missing a full second.
    When: The receipt loader requests the whole period from the witness.
    Then: The proof still detects the gap after the witness.
    """
    prior = _fractional_posting("prior", "flexlinetransfer", "12345599")
    first = await _append(history, _Window(0, 60, (prior,)))
    last = await _append(history, _Window(61, 120), first)
    proof = await _history(history, last, _WITNESS)
    assert not proof.certified and proof.reason == "window_chain_gap"


@pytest.mark.parametrize("attempts", [1, 2])
async def test_empty_backlog_needs_a_complete_fresh_root(
    history: AsyncSession, attempts: int
) -> None:
    """Only an independent complete retry can prove a window after an empty read.

    Given: One or two consecutive backlog attempts without pages, tokens or postings.
    When: A fresh root covers the exact same bounds before a subsequent window.
    Then: Only the successful roots contribute evidence and the posting survives.
    """
    prior = None
    for _ in range(attempts):
        prior = await _append(history, _EMPTY_ATTEMPT, prior)
        assert not (await _history(history, prior)).certified
    root = await _append(history, _Window(0, 60, (_trade("retry", 12),)), prior)
    proof = await _history(history, root)
    assert proof.certified and proof.chain_terminal_ids == (root.observation_id,)
    assert [row.venue_ledger_id for row in proof.postings] == ["retry"]
    last = await _append(history, _Window(60, 120), root)
    proof = await _history(history, last)
    assert proof.certified and proof.chain_terminal_ids == (
        root.observation_id,
        last.observation_id,
    )
    assert [row.observation_id for row in proof.postings] == [root.observation_id]


@pytest.mark.parametrize("unsupported", [False, True])
async def test_empty_backlog_allows_a_complete_resumed_retry(
    history: AsyncSession, unsupported: bool
) -> None:
    """Keep all pages of the genuine retry including duplicate unsupported postings.

    Given: A zero-page attempt and a new root with a continuation cursor.
    When: The resumed terminal repeats a trade or loan from the new root.
    Then: The posting survives once and the loan still prevents certification.
    """
    repeated = _trade("repeated", 12)
    if unsupported:
        repeated["ledger_type"] = "flexlineinterest"
        repeated["subtype"] = ""
    prior = await _append(history, _EMPTY_ATTEMPT)
    root = await _append(
        history, _Window(0, 60, (repeated,), status="ledger_backlog", continuation="more"), prior
    )
    terminal = await _append(
        history, _Window(0, 60, (repeated, _trade("late", 30)), resume="more"), root
    )
    proof = await _history(history, terminal)
    assert proof.certified is not unsupported
    assert proof.chain_terminal_ids == (terminal.observation_id,)
    assert [row.venue_ledger_id for row in proof.postings] == ["repeated", "late"]
    assert proof.postings[0].observation_id == root.observation_id
    assert proof.duplicate_ids == ("repeated",)
    assert proof.unsupported_ids == proof.flexline_ids == (("repeated",) if unsupported else ())


async def test_empty_backlog_cannot_hide_duplicate_terminals(history: AsyncSession) -> None:
    """Only the empty prefix can be superseded.

    Given: A zero-page backlog followed by a successful retry.
    When: Another independent root also completes the same window.
    Then: The history still has two competing terminals and cannot certify.
    """
    prior = await _append(history, _EMPTY_ATTEMPT)
    root = await _append(history, _Window(0, 60), prior)
    duplicate = await _append(history, _Window(0, 60), root)
    assert not (await _history(history, duplicate)).certified


@pytest.mark.parametrize(
    "attempt",
    [
        replace(_EMPTY_ATTEMPT, status="ledger_cursor_gap"),
        replace(_EMPTY_ATTEMPT, status="ledger_permission_missing"),
        replace(_EMPTY_ATTEMPT, no_pages=False),
        replace(_EMPTY_ATTEMPT, no_pages=False, entries=(_trade("orphan", 12),)),
        replace(_EMPTY_ATTEMPT, scope=replace(_NATIVE_SCOPE, account_id="another-account")),
        replace(_EMPTY_ATTEMPT, scope=replace(_NATIVE_SCOPE, credential_public_id=_WALLET)),
        replace(_EMPTY_ATTEMPT, end=59),
    ],
    ids=["gap", "permission", "page", "posting", "account", "credential", "different-end"],
)
async def test_fresh_root_cannot_hide_a_distinct_attempt(
    history: AsyncSession, attempt: _Window
) -> None:
    """Retain refusals for other independent attempts even if a recovery looks complete.

    Given: A failed, nonempty or incompatible attempt followed by a fresh successful root.
    When: Both attempts fall in the requested history.
    Then: The later root cannot discard conflicting evidence.
    """
    prior = await _append(history, attempt)
    root = await _append(history, _Window(0, 60), prior)
    assert not (await _history(history, root)).certified


async def test_empty_attempt_clock_must_follow_previous_window(history: AsyncSession) -> None:
    """Enforce ordering before removing any no-progress attempt.

    Given: A complete earlier window, a stopped pass and a fresh successful read.
    When: The stopped pass overlaps the completion of the earlier window.
    Then: The complete retry cannot erase this clock conflict.
    """
    first = await _append(history, _Window(0, 60))
    empty = await _append(history, replace(_EMPTY_ATTEMPT, start=60, end=120), first)
    last = await _append(history, _Window(60, 120), empty)
    await history.execute(
        update(VenueLedgerWindowObservation)
        .where(VenueLedgerWindowObservation.observation_id == empty.observation_id)
        .values(started_at=first.observed_at - timedelta(microseconds=1))
    )
    await history.commit()
    assert not (await _history(history, last)).certified


async def test_retry_cannot_link_a_child_to_the_dropped_attempt(history: AsyncSession) -> None:
    """Refuse a child of a stopped pass in place of a genuine continuation.

    Given: A stopped attempt, a fresh root with a continuation and a terminal.
    When: The terminal refers to the stopped attempt instead of the fresh root.
    Then: The child cannot be spliced onto the independent replacement proof.
    """
    empty = await _append(history, _EMPTY_ATTEMPT)
    root = await _append(
        history, _Window(0, 60, status="ledger_backlog", continuation="more"), empty
    )
    last = await _append(history, _Window(0, 60, resume="more"), root)
    await history.execute(
        update(VenueLedgerWindowObservation)
        .where(VenueLedgerWindowObservation.observation_id == last.observation_id)
        .values(previous_observation_id=empty.observation_id)
    )
    await history.commit()
    assert not (await _history(history, last)).certified


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("previous_observation_id", _WALLET),
        ("received_count", 1),
        ("reported_count", 0),
        ("reported_count", 1),
        ("first_offset", 1),
        ("next_offset", 1),
        ("window_start", _SECOND - 2),
        ("pages_json", "{"),
        ("pages_json", "[]"),
    ],
)
async def test_empty_backlog_requires_native_zero_read_metadata(
    history: AsyncSession, field: str, value: str | int
) -> None:
    """Check receipt metadata independently of the parsed page envelope.

    Given: An empty backlog followed by an otherwise valid retry.
    When: The stored receipt has a link, count, offset, different start or malformed envelope.
    Then: The proof cannot treat the first attempt as an empty read.
    """
    prior = await _append(history, _EMPTY_ATTEMPT)
    root = await _append(history, _Window(0, 60), prior)
    await history.execute(
        update(VenueLedgerWindowObservation)
        .where(VenueLedgerWindowObservation.observation_id == prior.observation_id)
        .values({field: value})
    )
    await history.commit()
    assert not (await _history(history, root)).certified


@pytest.mark.parametrize(
    "restart",
    [
        _Window(0, 60, resume="orphaned-cursor"),
        _Window(0, 60, status="ledger_backlog", continuation="more"),
        _Window(0, 60, status="ledger_cursor_gap"),
    ],
    ids=["resumed", "pending", "failed"],
)
async def test_empty_backlog_cannot_replace_the_retry_proof(
    history: AsyncSession, restart: _Window
) -> None:
    """Keep the replacement subject to all terminal checks.

    Given: A zero-page attempt whose native metadata is valid.
    When: Its successor resumes a nonexistent cursor, fails or lacks a complete page.
    Then: The later receipt has no authority over the window.
    """
    prior = await _append(history, _EMPTY_ATTEMPT)
    root = await _append(history, restart, prior)
    assert not (await _history(history, root)).certified


@pytest.mark.parametrize(
    ("target", "field", "value"),
    [
        ("attempt", "resume_token", "prior-token"),
        ("attempt", "next_token", "continuation"),
        ("attempt", "seen_tokens", ["seen"]),
        ("attempt", "seen_tokens", None),
        ("attempt", "pages", None),
        ("attempt", "logical_start_second", _SECOND + 1),
        ("attempt", "format", "unknown"),
        ("retry", "pages", []),
        ("retry", "next_token", "unfinished"),
        ("retry", "resume_token", "foreign"),
    ],
)
async def test_empty_backlog_requires_an_unambiguous_payload(
    history: AsyncSession, target: str, field: str, value: object
) -> None:
    """Validate each cursor and logical bound independently of wire metadata.

    Given: A genuine empty native attempt with a matching fresh complete retry.
    When: One payload field contradicts the zero-page attempt or the independent retry.
    Then: No recovery is inferred from that envelope.
    """
    prior = await _append(history, _EMPTY_ATTEMPT)
    root = await _append(history, _Window(0, 60), prior)
    receipt = prior if target == "attempt" else root
    row = await history.get(VenueLedgerWindowObservation, receipt.observation_id)
    assert row is not None
    payload: dict[str, object] = json.loads(row.pages_json)
    payload[field] = value
    row.pages_json = json.dumps(payload)
    await history.commit()
    assert not (await _history(history, root)).certified


@pytest.mark.parametrize("clock", ["backwards", "between-attempts", "before-root"])
async def test_empty_attempts_must_finish_before_a_retry(history: AsyncSession, clock: str) -> None:
    """Ensure every discarded attempt has a coherent and disjoint lifetime.

    Given: Two zero-page reads and a fresh complete retry for the same bounds.
    When: A read ends before it starts or overlaps the next empty or successful attempt.
    Then: A valid terminal cannot erase the clock conflict.
    """
    first = await _append(history, _EMPTY_ATTEMPT)
    second = await _append(history, _EMPTY_ATTEMPT, first)
    root = await _append(history, _Window(0, 60), second)
    change = second if clock == "before-root" else first
    following = root if clock == "before-root" else second
    if clock == "backwards":
        end = change.pass_started_at - timedelta(microseconds=1)
    else:
        end = following.pass_started_at + timedelta(microseconds=1)
    await history.execute(
        update(VenueLedgerWindowObservation)
        .where(VenueLedgerWindowObservation.observation_id == change.observation_id)
        .values(completed_at=end)
    )
    await history.commit()
    assert not (await _history(history, root)).certified
