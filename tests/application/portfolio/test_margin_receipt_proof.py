"""Verify receipt binding against actual SQLite ledger passes and cursor writes."""

from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from uuid import uuid7

import pytest
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import create_async_engine

from snapper.application.portfolio import margin_receipt_proof
from snapper.application.portfolio.kraken_margin_ledger import MarginLedgerPass
from snapper.application.portfolio.kraken_margin_ledger import run_kraken_margin_ledger_observation
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.application.portfolio.margin_receipt_proof import load_margin_receipt_proof
from snapper.data.models import Base
from snapper.data.models import VenueLedgerCursor
from snapper.data.models import VenueLedgerEntry
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.venue_ledger_store import write_ledger_pass
from snapper.infrastructure.exchanges.kraken_ledger import KrakenLedgerCursorPage
from tests.application.portfolio.test_kraken_margin_ledger_observer import _END
from tests.application.portfolio.test_kraken_margin_ledger_observer import _OBSERVATION
from tests.application.portfolio.test_kraken_margin_ledger_observer import _PASS
from tests.application.portfolio.test_kraken_margin_ledger_observer import _SCOPE
from tests.application.portfolio.test_kraken_margin_ledger_observer import _START
from tests.application.portfolio.test_kraken_margin_ledger_observer import _WALLET
from tests.application.portfolio.test_kraken_margin_ledger_observer import _entry
from tests.application.portfolio.test_kraken_margin_ledger_observer import _page
from tests.application.portfolio.test_kraken_margin_ledger_observer import _Reader
from tests.application.portfolio.test_kraken_margin_ledger_observer import _Repo
from tests.application.portfolio.test_kraken_margin_ledger_observer import _request
from tests.data.test_venue_ledger_repository import _entry as _posting


@pytest.fixture
async def session() -> AsyncIterator[AsyncSession]:
    """Create just the three ledger tables, with a separate database per test."""
    engine = create_async_engine("sqlite+aiosqlite://")
    tables = [
        Base.metadata.tables[model.__tablename__]
        for model in (VenueLedgerCursor, VenueLedgerEntry, VenueLedgerWindowObservation)
    ]
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all, tables=tables)
        async with AsyncSession(engine) as active:
            yield active
    finally:
        await engine.dispose()


async def _observe(
    session: AsyncSession,
    pages: list[KrakenLedgerCursorPage],
    *,
    resume: bool = False,
    store_entries: bool = True,
) -> MarginLedgerPass:
    """Persist the exact writes collected from a scripted Kraken client."""
    repo = _Repo("margin_ledger_replay")
    request = _request(repo, _Reader(pages))
    receipt = await run_kraken_margin_ledger_observation(request)
    if resume:
        assert receipt is not None and receipt.evidence_status == "ledger_backlog"
        receipt = await run_kraken_margin_ledger_observation(
            replace(request, pass_started_at=_PASS + timedelta(minutes=1))
        )
    assert receipt is not None
    for entries, cursor in repo.commits:
        await write_ledger_pass(session, "sqlite", entries if store_entries else (), cursor)
    await session.commit()
    return receipt


async def _load(session: AsyncSession, receipt: MarginLedgerPass) -> NativeWindowProof:
    """Use the native observer's minimum ledger settlement interval."""
    return await load_margin_receipt_proof(
        session, _WALLET, receipt, settle_margin_seconds=Decimal(60)
    )


def _resumed_pages() -> list[KrakenLedgerCursorPage]:
    """Build a frozen window requiring two observer passes."""
    return [
        _page(_entry("first", _START), cursor="next"),
        _page(cursor="last"),
        _page(_entry("last", _END)),
    ]


async def test_resumed_pass_proves_exact_linked_postings(session: AsyncSession) -> None:
    """Follow the supplied terminal ID through a real persisted backlog.

    Given: A new pass completing a window that began at an earlier pass time.
    When: Both committed receipts and their postings are checked.
    Then: The proof names the terminal and retains both ends of the original window.
    """
    receipt = await _observe(session, _resumed_pages(), resume=True)
    proof = await _load(session, receipt)
    assert proof.certified and proof.reason is None
    assert proof.terminal_observation_id == receipt.observation_id
    assert (proof.logical_start_second, proof.wire_end_second) == (_START, _END)
    assert proof.scope is not None
    assert proof.scope.credential_timestamp == _SCOPE.credential_timestamp.isoformat()
    assert [row.venue_ledger_id for row in proof.postings] == ["first", "last"]
    assert proof.postings[0].observation_id != receipt.observation_id
    assert proof.postings[1].observation_id == receipt.observation_id


async def test_terminal_empty_page_is_distinct_from_missing_evidence(session: AsyncSession) -> None:
    """Support a proven quiet window while preserving exact time boundaries.

    Given: One empty terminal page and unrelated stored rows, including a later fractional time.
    When: The exact receipt is read, followed by a request for an absent ID.
    Then: The quiet interval certifies only for the existing receipt.
    """
    receipt = await _observe(session, [_page()])
    later = _posting("later", "1")
    later["ledger_time_text"] = f"{_END}.000000000000000001"
    foreign = _posting("foreign", "2")
    foreign["ledger_time_text"] = str(_START)
    foreign["wallet_public_id"] = str(uuid7())
    session.add_all([VenueLedgerEntry(**later), VenueLedgerEntry(**foreign)])
    await session.commit()
    proof = await _load(session, receipt)
    assert proof.certified and not proof.postings
    missing = await _load(session, replace(receipt, observation_id=_OBSERVATION))
    assert not missing.certified and missing.reason == "missing_terminal_observation"


async def test_overfetch_is_evidence_without_a_required_insert(session: AsyncSession) -> None:
    """Keep earlier fractional postings outside the replay.

    Given: The extra second requested to include all of the first logical second.
    When: A posting exists only in that lower overfetch.
    Then: It survives the proof without requiring an insert for this pass.
    """
    prior = replace(_entry("prior", _START - 1), ledger_time=f"{_START - 1}.9")
    receipt = await _observe(session, [_page(prior)])
    proof = await _load(session, receipt)
    assert proof.certified and not proof.postings
    assert [row.venue_ledger_id for row in proof.overfetch_postings] == ["prior"]


@pytest.mark.parametrize(
    ("fraction", "present", "accepted"),
    [
        ("0", False, True),
        ("000000000000000001", False, False),
        ("8", False, False),
        ("8", True, True),
    ],
)
async def test_quiet_band_requires_known_lower_overfetch_postings(
    session: AsyncSession, fraction: str, present: bool, accepted: bool
) -> None:
    """Include the lower overfetch in the comparison without counting it as replay cash.

    Given a stored row at or just above the exclusive lower bound,
    When the page is compared at exact decimal precision inside the publication transaction,
    Then only the boundary itself or a corroborated prior entry permits a quiet-band check.
    """
    stamp = f"{_START - 1}.{fraction}"
    prior = replace(_entry("prior", _START - 1), ledger_time=stamp)
    receipt = await _observe(session, [_page(prior) if present else _page()])
    extra = _posting("prior", prior.amount)
    extra["ledger_time_text"] = stamp
    extra["refid"] = prior.refid
    extra["fee_text"] = prior.fee
    extra["balance_text"] = prior.balance
    session.add(VenueLedgerEntry(**extra))
    await session.commit()
    proof = await load_margin_receipt_proof(
        session, _WALLET, receipt, settle_margin_seconds=Decimal(60), pin=True
    )
    assert proof.certified is accepted
    assert proof.missing_stored_ids == (() if accepted else ("prior",))
    assert not proof.postings


async def test_receipt_requires_even_the_first_stored_posting(session: AsyncSession) -> None:
    """Check receipt membership when there is no corresponding posting in storage.

    Given: Native pages with one covered posting that the store lacks.
    When: The terminal is otherwise real and current.
    Then: Empty storage cannot prove agreement.
    """
    receipt = await _observe(session, [_page(_entry("missing", _START))], store_entries=False)
    proof = await _load(session, receipt)
    assert not proof.certified and proof.reason == "receipt_posting_not_stored"
    assert proof.missing_stored_ids == ("missing",)


@pytest.mark.parametrize("stamp", [str(_START), str(_END), "invalid"])
async def test_storage_requires_covered_postings_in_pages(
    session: AsyncSession, stamp: str
) -> None:
    """Catch missing stored postings in both inclusive edges and malformed times.

    Given: A posting for the same wallet that cannot be excluded from this interval.
    When: The native terminal contains no postings.
    Then: The unexplained row invalidates the apparent quiet window.
    """
    receipt = await _observe(session, [_page()])
    extra = _posting("extra", "1")
    extra["ledger_time_text"] = stamp
    session.add(VenueLedgerEntry(**extra))
    await session.commit()
    proof = await _load(session, receipt)
    assert not proof.certified and proof.reason == "stored_posting_missing"
    assert proof.missing_stored_ids == ("extra",)


async def test_conflict_outside_window_is_detected_by_identity(session: AsyncSession) -> None:
    """Prevent a changed posting time from hiding an earlier version.

    Given: The same ID stored with a timestamp before this window.
    When: A covered version is proved against the stored identity.
    Then: The immutable term conflict is reported.
    """
    receipt = await _observe(session, [_page(_entry("changed", _END))], store_entries=False)
    other = _posting("changed", "1.0000")
    other["ledger_time_text"] = str(_START - 1)
    session.add(VenueLedgerEntry(**other))
    await session.commit()
    proof = await _load(session, receipt)
    assert not proof.certified and proof.reason == "source_version_conflict"
    assert proof.conflicting_ids == ("changed",)


async def test_terminal_identity_and_clocks_are_bound(session: AsyncSession) -> None:
    """Match the exact wallet, key revision and clocks of the returned reference.

    Given: A real terminal and a series of modified references.
    When: Each is presented in turn.
    Then: Only the original reference can establish coverage.
    """
    receipt = await _observe(session, [_page()])
    delta = timedelta(microseconds=1)
    for altered in (
        replace(receipt, pass_started_at=receipt.pass_started_at + delta),
        replace(receipt, observed_at=receipt.observed_at + delta),
        replace(receipt, window_end_second=_END + 1),
        replace(receipt, evidence_status="ledger_cursor_gap"),
    ):
        result = await _load(session, altered)
        assert not result.certified and result.reason == "terminal_receipt_mismatch"
    other = replace(_SCOPE, credential_timestamp=_SCOPE.credential_timestamp + delta)
    result = await _load(session, replace(receipt, scope=other))
    assert not result.certified and result.reason == "credential_scope_mismatch"
    for wallet in ("bad", str(uuid7())):
        result = await load_margin_receipt_proof(
            session, wallet, receipt, settle_margin_seconds=Decimal(60)
        )
        assert not result.certified
    naive = replace(_SCOPE, credential_timestamp=_SCOPE.credential_timestamp.replace(tzinfo=None))
    result = await _load(session, replace(receipt, scope=naive))
    assert not result.certified and result.reason == "invalid_observation_chain"
    assert (await _load(session, receipt)).certified


async def test_backlog_is_not_terminal(session: AsyncSession) -> None:
    """A current receipt with a continuation cannot prove the whole window.

    Given: An unfinished window with the correct cursor identity.
    When: Its receipt is presented before the final page.
    Then: It cannot provide a completed native proof.
    """
    receipt = await _observe(session, _resumed_pages())
    result = await _load(session, receipt)
    assert not result.certified and result.reason == "terminal_evidence_unreconciled"


async def test_quiet_page_cannot_override_a_positive_count(session: AsyncSession) -> None:
    """Refuse apparently empty evidence with contradictory insertion counts.

    Given: A real empty page and no corresponding postings in storage.
    When: Both the cursor and terminal claim a posting was ingested.
    Then: Even matching counts cannot certify the empty interval.
    """
    receipt = await _observe(session, [_page()])
    await session.execute(update(VenueLedgerCursor).values(ingested_count=1))
    await session.execute(update(VenueLedgerWindowObservation).values(received_count=1))
    await session.commit()
    result = await _load(session, receipt)
    assert not result.certified and result.reason == "stale_ledger_receipt"


async def test_superseded_terminal_is_not_current(session: AsyncSession) -> None:
    """Refuse a pass after the wallet cursor has moved.

    Given: A terminal that previously matched its wallet cursor.
    When: The cursor advances to a later observation.
    Then: The old page remains present but cannot certify a new comparison.
    """
    receipt = await _observe(session, [_page()])
    await session.execute(update(VenueLedgerCursor).values(observation_id=str(uuid7())))
    await session.commit()
    result = await _load(session, receipt)
    assert not result.certified and result.reason == "stale_ledger_receipt"


@pytest.mark.parametrize(
    ("fault", "reason"),
    [
        ("cycle", "observation_chain_cycle"),
        ("missing", "missing_previous_observation"),
        ("foreign", "missing_previous_observation"),
        ("malformed", "malformed_pages_json"),
        ("depth", "observation_chain_too_long"),
    ],
)
async def test_invalid_or_unbounded_predecessor(
    session: AsyncSession, monkeypatch: pytest.MonkeyPatch, fault: str, reason: str
) -> None:
    """Walk only the linked pages in the expected wallet and depth budget.

    Given: An otherwise valid resumed window.
    When: A predecessor is cyclic, missing, outside the wallet, malformed or beyond budget.
    Then: The terminal cannot be used by itself.
    """
    receipt = await _observe(session, _resumed_pages(), resume=True)
    root = update(VenueLedgerWindowObservation).where(
        VenueLedgerWindowObservation.observation_id != receipt.observation_id
    )
    if fault == "depth":
        monkeypatch.setattr(margin_receipt_proof, "_MAX_RECEIPTS", 1)
    elif fault == "foreign":
        await session.execute(root.values(wallet_public_id=str(uuid7())))
    elif fault == "malformed":
        await session.execute(root.values(pages_json="{}"))
    else:
        previous = receipt.observation_id if fault == "cycle" else str(uuid7())
        await session.execute(root.values(previous_observation_id=previous))
    await session.commit()
    result = await _load(session, receipt)
    assert not result.certified and result.reason == reason


@pytest.mark.parametrize("on_wire", [True, False])
async def test_posting_budget_is_a_refusal(
    session: AsyncSession, monkeypatch: pytest.MonkeyPatch, on_wire: bool
) -> None:
    """Do not certify a truncated comparison.

    Given: Too many wire postings or same-wallet stored rows.
    When: The proof would have to exceed its read budget.
    Then: It reports which budget was exhausted.
    """
    receipt = await _observe(session, [_page(_entry("first", _END))])
    extra = _posting("extra", "1")
    extra["ledger_time_text"] = str(_END)
    session.add(VenueLedgerEntry(**extra))
    await session.commit()
    monkeypatch.setattr(margin_receipt_proof, "_MAX_POSTINGS", 0 if on_wire else 1)
    result = await _load(session, receipt)
    assert not result.certified
    assert result.reason == (
        "receipt_posting_limit_exceeded" if on_wire else "stored_posting_limit_exceeded"
    )
