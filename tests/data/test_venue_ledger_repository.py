"""Tests for append-only venue ledger persistence."""

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import cast
from unittest.mock import Mock

import pytest
from sqlalchemy import select
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects import sqlite
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.data.models import VenueLedgerCursor
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.venue_ledger_store import VenueLedgerCursorWrite
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from snapper.data.venue_ledger_store import VenueLedgerInsertRow
from snapper.data.venue_ledger_store import VenueLedgerNativePageRead
from snapper.data.venue_ledger_store import VenueLedgerNativeResume
from snapper.data.venue_ledger_store import VenueLedgerNativeScope
from snapper.data.venue_ledger_store import VenueLedgerNativeWindowRead
from snapper.data.venue_ledger_store import VenueLedgerPageRead
from snapper.data.venue_ledger_store import VenueLedgerPostingChangedError
from snapper.data.venue_ledger_store import VenueLedgerWindowRead
from snapper.data.venue_ledger_store import _count_ids
from snapper.data.venue_ledger_store import _load_ids
from snapper.data.venue_ledger_store import _native_resume
from snapper.data.venue_ledger_store import ledger_entry_insert
from snapper.data.venue_ledger_store import write_ledger_pass

_WALLET = "00000000-0000-7000-8000-000000000101"
_SESSION = "00000000-0000-7000-8000-000000000201"
_OBSERVATION = "00000000-0000-7000-8000-000000000301"
_SECOND_OBSERVATION = "00000000-0000-7000-8000-000000000302"
_THIRD_OBSERVATION = "00000000-0000-7000-8000-000000000303"
_NOW = datetime(2026, 11, 23, 18, 0, tzinfo=UTC)
_NATIVE_SCOPE = VenueLedgerNativeScope("account-a", _SESSION, _NOW)


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Create one migrated-by-metadata repository and dispose it afterward."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'ledger.db'}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


def _entry(ledger_id: str, amount: str, observation_id: str = _OBSERVATION) -> VenueLedgerInsertRow:
    """Return one posting insert row."""
    return {
        "wallet_public_id": _WALLET,
        "exchange": "kraken",
        "mode": "live",
        "venue_ledger_id": ledger_id,
        "refid": "R1",
        "ledger_time_text": "1700000000.9",
        "ledger_type": "margin",
        "subtype": "",
        "aclass": "currency",
        "asset": "ZEUR",
        "amount_text": amount,
        "fee_text": "0.0100",
        "balance_text": "8.0000",
        "observed_at": _NOW,
        "observation_id": observation_id,
    }


def _cursor(
    *,
    second: int | None,
    as_of: datetime,
    session_id: str = _SESSION,
    ids: tuple[str, ...] = (),
    status: str | None = None,
) -> VenueLedgerCursorWrite:
    """Return one cursor write."""
    return VenueLedgerCursorWrite(
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        cursor_second=second,
        cursor_ids=ids,
        window_start=None,
        window_end=None,
        next_ofs=None,
        expected_count=None,
        window_cursor_second=None,
        window_cursor_ids=None,
        boundary_as_of=as_of,
        boundary_watermark=4,
        boundary_session_id=session_id,
        boundary_sequence_id=7,
        evidence_status=status,
        reported_count=1,
        ingested_count=1,
        pass_started_at=_NOW,
        observed_at=_NOW,
        observation_id=_OBSERVATION,
        trade_balance_json='{"eb":"1"}',
        trade_balance_observed_at=_NOW,
        api_points_used=5,
    )


@pytest.mark.asyncio
async def test_ledger_insert_is_idempotent_and_ordered(repository: SQLAlchemyRepository) -> None:
    """A repeated venue ledger id does not change the stored posting.

    Given two postings and a second pass that repeats the first id with new text,
    When both passes commit,
    Then the first text and observation stay, the new id is appended, and list
        order follows insertion.
    """
    first = await repository.commit_venue_ledger_pass(
        [_entry("L1", "1.2500"), _entry("L2", "2.0000")],
        _cursor(second=100, as_of=_NOW),
    )
    second = await repository.commit_venue_ledger_pass(
        [_entry("L1", "9.0000", observation_id="00000000-0000-7000-8000-000000000399")],
        _cursor(second=110, as_of=_NOW),
    )
    stored = await repository.list_venue_ledger_entries(_WALLET, "kraken", "live")
    assert first == 2
    assert second == 0
    assert [row.venue_ledger_id for row in stored] == ["L1", "L2"]
    assert stored[0].amount_text == "1.2500"
    assert stored[0].ledger_time_text == "1700000000.9"
    assert stored[0].observation_id == _OBSERVATION


_HEX_WALLET = "00000000-0000-7000-8000-0000000abc01"


@pytest.mark.asyncio
async def test_alias_wallet_spellings_share_one_cursor_and_dedup_postings(
    repository: SQLAlchemyRepository,
) -> None:
    """Alias spellings of one wallet never fork its cursor or duplicate postings.

    Given a pass written under the UPPERCASE spelling of a wallet UUID,
    When a second pass repeats the same venue ledger id under the compact
        no-hyphen spelling and reads use a third spelling,
    Then one cursor row and one posting exist, both stored canonically.
    """
    upper = _HEX_WALLET.upper()
    compact = _HEX_WALLET.replace("-", "")
    first = await repository.commit_venue_ledger_pass(
        [{**_entry("L1", "1.2500"), "wallet_public_id": upper}],
        replace(_cursor(second=100, as_of=_NOW), wallet_public_id=upper),
    )
    second = await repository.commit_venue_ledger_pass(
        [{**_entry("L1", "9.0000"), "wallet_public_id": compact}],
        replace(_cursor(second=110, as_of=_NOW), wallet_public_id=compact),
    )
    stored = await repository.list_venue_ledger_entries(upper, "kraken", "live")
    cursor = await repository.get_venue_ledger_cursor(compact, "kraken", "live")
    canonical_rows = await repository.list_venue_ledger_entries(_HEX_WALLET, "kraken", "live")
    assert first == 1
    assert second == 0
    assert [row.wallet_public_id for row in stored] == [_HEX_WALLET]
    assert [row.amount_text for row in canonical_rows] == ["1.2500"]
    assert cursor is not None
    assert cursor.wallet_public_id == _HEX_WALLET
    assert cursor.cursor_second == 110


@pytest.mark.asyncio
async def test_cursor_boundary_is_written_once(repository: SQLAlchemyRepository) -> None:
    """Later passes keep the reconciliation boundary from the first insert.

    Given a cursor saved at one boundary and a later pass naming another boundary,
    When the later pass commits,
    Then the cursor second moves and the original boundary stays.
    """
    later = _NOW + timedelta(hours=1)
    other_session = "00000000-0000-7000-8000-000000000299"
    await repository.commit_venue_ledger_pass([], _cursor(second=100, as_of=_NOW, ids=("A",)))
    await repository.commit_venue_ledger_pass(
        [],
        _cursor(second=200, as_of=later, session_id=other_session, ids=("B",)),
    )
    stored = await repository.get_venue_ledger_cursor(_WALLET, "kraken", "live")
    assert stored is not None
    assert stored.cursor_second == 200
    assert stored.cursor_ids == ("B",)
    assert stored.boundary_as_of == _NOW
    assert stored.boundary_session_id == _SESSION
    assert stored.boundary_watermark == 4
    assert stored.boundary_sequence_id == 7


async def test_window_observations_keep_resume_bounds_and_posting_versions(
    repository: SQLAlchemyRepository,
) -> None:
    """Retain exact pass evidence after the mutable cursor clears the window.

    Given: A ledger window is read in two passes and a posting ID repeats with changed text.
    When: Both passes commit and the late retry of the first pass arrives.
    Then: The receipt preserves both observations and the current cursor stays advanced.
    """
    original = _entry("L1", "1.2500")
    changed = _entry("L1", "9.0000", _SECOND_OBSERVATION)
    first = replace(
        _cursor(second=100, as_of=_NOW, status="ledger_backlog"),
        window_read=VenueLedgerWindowRead(
            90,
            200,
            0,
            1,
            _NOW + timedelta(seconds=1),
            (VenueLedgerPageRead(0, 2, (original,)),),
        ),
    )
    second = replace(
        _cursor(second=200, as_of=_NOW),
        observation_id=_SECOND_OBSERVATION,
        pass_started_at=_NOW + timedelta(minutes=1),
        window_read=VenueLedgerWindowRead(
            90,
            200,
            1,
            2,
            _NOW + timedelta(minutes=1, seconds=2),
            (VenueLedgerPageRead(1, 2, (changed,)), VenueLedgerPageRead(2, 2, ())),
            previous_observation_id=_OBSERVATION.replace("-", ""),
        ),
    )
    alias_observation_id = _OBSERVATION.replace("-", "")
    alias_entry = _entry("L1", "1.2500", alias_observation_id)
    assert (
        await repository.commit_venue_ledger_pass(
            [alias_entry], replace(first, observation_id=alias_observation_id)
        )
        == 1
    )
    assert await repository.commit_venue_ledger_pass([changed], second) == 0
    assert await repository.commit_venue_ledger_pass([original], first) == 0

    async with repository.session() as session:
        receipts = (
            await session.scalars(
                select(VenueLedgerWindowObservation).order_by(
                    VenueLedgerWindowObservation.started_at
                )
            )
        ).all()
    assert [(row.window_start, row.window_end) for row in receipts] == [(90, 200), (90, 200)]
    assert [(row.first_offset, row.next_offset) for row in receipts] == [(0, 1), (1, 2)]
    assert [row.previous_observation_id for row in receipts] == [None, _OBSERVATION]
    assert [row.observation_id for row in receipts] == [_OBSERVATION, _SECOND_OBSERVATION]
    assert [row.evidence_status for row in receipts] == ["ledger_backlog", None]
    pages = [json.loads(row.pages_json) for row in receipts]
    assert [[(page["offset"], page["count"]) for page in group] for group in pages] == [
        [(0, 2)],
        [(1, 2), (2, 2)],
    ]
    assert [group[0]["entries"][0]["amount_text"] for group in pages] == [
        "1.2500",
        "9.0000",
    ]
    assert pages[1][1]["entries"] == []
    cursor = await repository.get_venue_ledger_cursor(_WALLET, "kraken", "live")
    assert cursor is not None
    assert cursor.observation_id == _SECOND_OBSERVATION
    assert cursor.cursor_second == 200
    assert cursor.native_resume is None and cursor.native_scope is None


async def test_native_receipts_round_trip_resume_and_terminal_scope(
    repository: SQLAlchemyRepository,
) -> None:
    """Keep the original native pages and binding through a terminal receipt.

    Given: A short first page that returns a cursor.
    When: A later pass finishes and an exact old receipt arrives again.
    Then: The receipt preserves opaque tokens and the terminal cursor keeps its account scope.
    """
    original = _entry("N1", "1.2500")
    first_window = VenueLedgerNativeWindowRead(
        89,
        200,
        90,
        _NOW,
        _NATIVE_SCOPE,
        None,
        "cursor: next ",
        (VenueLedgerNativePageRead(None, "cursor: next ", (original,), _NOW, _NOW),),
        seen_tokens=("cursor: next ",),
    )
    first = replace(
        _cursor(second=100, as_of=_NOW, status="ledger_backlog"),
        reported_count=None,
        window_read=first_window,
    )
    assert await repository.commit_venue_ledger_pass([original], first) == 1
    stored = await repository.get_venue_ledger_cursor(_WALLET, "kraken", "live")
    assert stored is not None
    assert stored.native_resume == VenueLedgerNativeResume(
        _NATIVE_SCOPE, 90, 89, 200, "cursor: next ", ("cursor: next ",)
    )
    assert stored.native_scope == _NATIVE_SCOPE
    terminal = replace(
        _cursor(second=200, as_of=_NOW),
        observation_id=_SECOND_OBSERVATION,
        reported_count=None,
        window_read=replace(
            first_window,
            resume_token="cursor: next ",
            next_token=None,
            pages=(VenueLedgerNativePageRead("cursor: next ", None, (), _NOW, _NOW),),
            previous_observation_id=_OBSERVATION,
            expected_previous_observation_id=_OBSERVATION,
        ),
    )
    assert await repository.commit_venue_ledger_pass([], terminal) == 0
    assert await repository.commit_venue_ledger_pass([original], first) == 0
    conflicting_window = replace(
        first_window,
        pages=(
            VenueLedgerNativePageRead(None, "cursor: next ", (_entry("N1", "1.500"),), _NOW, _NOW),
        ),
    )
    with pytest.raises(ValueError, match="Conflicting venue ledger observation"):
        await repository.commit_venue_ledger_pass(
            [], replace(first, window_read=conflicting_window)
        )
    after = await repository.get_venue_ledger_cursor(_WALLET, "kraken", "live")
    assert after is not None and after.observation_id == _SECOND_OBSERVATION
    assert after.cursor_second == 200 and after.native_resume is None
    assert after.native_scope == _NATIVE_SCOPE
    async with repository.session() as session:
        receipts = (
            await session.scalars(
                select(VenueLedgerWindowObservation).order_by(
                    VenueLedgerWindowObservation.observation_id
                )
            )
        ).all()
    initial, final = receipts
    assert initial.reported_count is None and final.previous_observation_id == _OBSERVATION
    page_data = json.loads(initial.pages_json)
    assert page_data["format"] == "kraken_native_cursor_v1"
    assert page_data["resume_token"] is None and page_data["next_token"] == "cursor: next "
    assert page_data["logical_start_second"] == 90
    assert page_data["scope"]["credential_timestamp"] == _NOW.isoformat()
    assert page_data["pages"][0]["entries"][0]["amount_text"] == "1.2500"
    assert json.loads(final.pages_json)["pages"] == [
        {
            "requested_cursor": "cursor: next ",
            "next_cursor": None,
            "requested_at": _NOW.isoformat(),
            "completed_at": _NOW.isoformat(),
            "entries": [],
        }
    ]


async def test_native_restart_keeps_bounds_without_a_token(
    repository: SQLAlchemyRepository,
) -> None:
    """Keep the original bounds when a native cursor has to start again.

    Given: A native read with rejected continuation and unchanged confirmed coverage.
    When: The next pass reloads the cursor from the database.
    Then: The frozen bounds survive without a continuation token.
    """
    cursor = replace(
        _cursor(second=100, as_of=_NOW, status="ledger_cursor_gap"),
        reported_count=None,
        window_read=VenueLedgerNativeWindowRead(89, 200, 90, _NOW, _NATIVE_SCOPE, None, None, ()),
    )
    await repository.commit_venue_ledger_pass([], cursor)
    stored = await repository.get_venue_ledger_cursor(_WALLET, "kraken", "live")
    assert stored is not None
    assert stored.cursor_second == 100
    assert stored.native_resume == VenueLedgerNativeResume(_NATIVE_SCOPE, 90, 89, 200, None, ())


@pytest.mark.parametrize("has_page", [False, True])
async def test_native_completion_requires_a_terminal_page(
    repository: SQLAlchemyRepository, has_page: bool
) -> None:
    """Require evidence of the final native page before advancing coverage.

    Given: A nominally completed pass with a missing page or a short page with a cursor.
    When: The repository attempts to commit the pass.
    Then: The incomplete page evidence cannot publish a cursor.
    """
    pages = (VenueLedgerNativePageRead(None, "next", (), _NOW, _NOW),) if has_page else ()
    window = VenueLedgerNativeWindowRead(89, 200, 90, _NOW, _NATIVE_SCOPE, None, None, pages)
    cursor = replace(_cursor(second=200, as_of=_NOW), reported_count=None, window_read=window)
    with pytest.raises(ValueError, match="requires a terminal page"):
        await repository.commit_venue_ledger_pass([], cursor)
    assert await repository.get_venue_ledger_cursor(_WALLET, "kraken", "live") is None


@pytest.mark.parametrize("repeated_amount", ["1.2500", "1.25", "9.0000"])
@pytest.mark.parametrize("prior_pass", ["resumed", "restarted", "legacy"])
async def test_native_pass_requires_unchanged_provider_postings(
    repository: SQLAlchemyRepository, repeated_amount: str, prior_pass: str
) -> None:
    """Verify exact provider fields across persisted native passes.

    Given: Earlier evidence from a continued walk, a restarted walk, or legacy pagination.
    When: The terminal pass repeats that ID with the same or changed provider text.
    Then: Exact repeats are idempotent and changed text rolls back the entire terminal pass.
    """
    original: VenueLedgerInsertRow = {**_entry("N1", "1.2500"), "ledger_time_text": "150.9"}
    first_window = VenueLedgerNativeWindowRead(
        89,
        200,
        90,
        _NOW,
        _NATIVE_SCOPE,
        None,
        "continue",
        (VenueLedgerNativePageRead(None, "continue", (original,), _NOW, _NOW),),
        seen_tokens=("continue",),
    )
    first = replace(
        _cursor(second=100, as_of=_NOW, status="ledger_backlog"),
        reported_count=None,
        window_read=None if prior_pass == "legacy" else first_window,
    )
    assert await repository.commit_venue_ledger_pass([original], first) == 1
    later = _NOW + timedelta(minutes=1)
    previous_id, observation_id = _OBSERVATION, _SECOND_OBSERVATION
    known_receipts = [] if prior_pass == "legacy" else [_OBSERVATION]
    if prior_pass == "restarted":
        gap = replace(
            first,
            observation_id=_SECOND_OBSERVATION,
            evidence_status="ledger_cursor_gap",
            window_read=replace(
                first_window,
                completed_at=later,
                resume_token="continue",
                next_token=None,
                pages=(),
                previous_observation_id=_OBSERVATION,
                expected_previous_observation_id=_OBSERVATION,
                seen_tokens=(),
            ),
        )
        assert await repository.commit_venue_ledger_pass([], gap) == 0
        previous_id, observation_id = _SECOND_OBSERVATION, _THIRD_OBSERVATION
        known_receipts.append(previous_id)
    token = "continue" if prior_pass == "resumed" else None
    repeat: VenueLedgerInsertRow = {
        **original,
        "observation_id": observation_id,
        "observed_at": later,
        "amount_text": repeated_amount,
    }
    new_posting: VenueLedgerInsertRow = {
        **_entry("N2", "2.0", observation_id),
        "ledger_time_text": "120.0",
    }
    terminal = replace(
        _cursor(second=200, as_of=_NOW),
        observation_id=observation_id,
        pass_started_at=later,
        reported_count=None,
        window_read=replace(
            first_window,
            completed_at=later,
            resume_token=token,
            next_token=None,
            pages=(VenueLedgerNativePageRead(token, None, (repeat, new_posting), later, later),),
            previous_observation_id=previous_id if token is not None else None,
            expected_previous_observation_id=previous_id,
            seen_tokens=first_window.seen_tokens if token is not None else (),
        ),
    )
    entries = [repeat, new_posting]
    same = repeated_amount == original["amount_text"]
    if same:
        assert await repository.commit_venue_ledger_pass(entries, terminal) == 1
    else:
        with pytest.raises(
            VenueLedgerPostingChangedError, match="Stored Kraken ledger posting changed"
        ):
            await repository.commit_venue_ledger_pass(entries, terminal)
    stored = await repository.get_venue_ledger_cursor(_WALLET, "kraken", "live")
    assert stored is not None
    assert stored.cursor_second == (200 if same else 100)
    assert stored.observation_id == (observation_id if same else previous_id)
    postings = await repository.list_venue_ledger_entries(_WALLET, "kraken", "live")
    assert [row.venue_ledger_id for row in postings] == (["N1", "N2"] if same else ["N1"])
    assert postings[0].amount_text == original["amount_text"]
    assert postings[0].observation_id == _OBSERVATION
    async with repository.session() as session:
        receipts = (
            await session.scalars(
                select(VenueLedgerWindowObservation.observation_id).order_by(
                    VenueLedgerWindowObservation.observation_id
                )
            )
        ).all()
    assert receipts == (known_receipts + [observation_id] if same else known_receipts)


@pytest.mark.parametrize("existing", [False, True])
async def test_concurrent_native_receipt_loser_does_not_save_evidence(
    repository: SQLAlchemyRepository, existing: bool
) -> None:
    """Competing writers from the same observation cannot both publish progress.

    Given: Two writers using the same previous cursor, or neither sees a cursor.
    When: Both try to append a different posting and continue the ledger window.
    Then: Only one receipt, posting and cursor update survive the race.
    """
    expected = None
    if existing:
        await repository.commit_venue_ledger_pass([], _cursor(second=100, as_of=_NOW))
        expected = _OBSERVATION

    async def write(observation: str) -> int:
        """Commit a competing observation with its own immutable evidence."""
        posting = _entry(observation, "1.0000", observation)
        cursor = replace(
            _cursor(second=100, as_of=_NOW, status="ledger_backlog"),
            observation_id=observation,
            reported_count=None,
            window_read=VenueLedgerNativeWindowRead(
                89,
                200,
                90,
                _NOW,
                _NATIVE_SCOPE,
                None,
                observation,
                (VenueLedgerNativePageRead(None, observation, (posting,), _NOW, _NOW),),
                expected_previous_observation_id=expected,
            ),
        )
        return await repository.commit_venue_ledger_pass([posting], cursor)

    outcomes = await asyncio.gather(
        write(_SECOND_OBSERVATION), write(_THIRD_OBSERVATION), return_exceptions=True
    )
    assert outcomes.count(1) == 1
    stale = [item for item in outcomes if isinstance(item, ValueError)]
    assert len(stale) == 1 and str(stale[0]) == "Stale venue ledger cursor"
    winner = await repository.get_venue_ledger_cursor(_WALLET, "kraken", "live")
    assert winner is not None and winner.native_resume is not None
    assert winner.native_resume.next_token == winner.observation_id
    postings = await repository.list_venue_ledger_entries(_WALLET, "kraken", "live")
    async with repository.session() as session:
        receipts = (
            await session.scalars(select(VenueLedgerWindowObservation.observation_id))
        ).all()
    assert [row.observation_id for row in postings] == receipts == [winner.observation_id]


async def test_window_observation_refuses_reused_id_and_foreign_postings(
    repository: SQLAlchemyRepository,
) -> None:
    """Reject conflicting or cross-wallet evidence before advancing the cursor.

    Given: One observation has been inserted for a Kraken Spot wallet.
    When: Another payload reuses its identity or a new receipt includes foreign postings.
    Then: Both transactions fail and the original evidence remains the only observation.
    """
    cursor = _cursor(second=100, as_of=_NOW)
    original = _entry("L1", "1.2500")
    window = VenueLedgerWindowRead(90, 200, 0, 1, _NOW, (VenueLedgerPageRead(0, 1, (original,)),))
    await repository.commit_venue_ledger_pass([original], replace(cursor, window_read=window))
    changed = _entry("L1", "9.0000")
    conflict = replace(window, pages=(VenueLedgerPageRead(0, 1, (changed,)),))
    with pytest.raises(ValueError, match="Conflicting venue ledger observation"):
        await repository.commit_venue_ledger_pass([changed], replace(cursor, window_read=conflict))
    foreign: VenueLedgerInsertRow = {
        **_entry("L2", "2.0000"),
        "wallet_public_id": _HEX_WALLET,
    }
    bad_scope = replace(window, pages=(VenueLedgerPageRead(0, 1, (foreign,)),))
    with pytest.raises(ValueError, match="postings from another account"):
        await repository.commit_venue_ledger_pass(
            [foreign], replace(cursor, observation_id=_SECOND_OBSERVATION, window_read=bad_scope)
        )
    async with repository.session() as session:
        observations = (await session.scalars(select(VenueLedgerWindowObservation))).all()
    assert len(observations) == 1
    assert json.loads(observations[0].pages_json)[0]["entries"][0]["amount_text"] == "1.2500"


@pytest.mark.asyncio
async def test_frozen_window_progress_round_trips_and_clears(
    repository: SQLAlchemyRepository,
) -> None:
    """Persist resume state on the cursor row and clear it after a drained window.

    Given an active window with an offset, expected count, and newest-second ids,
    When it is stored, read, and then cleared,
    Then every field survives the restart read and all are null after success.
    """
    active = replace(
        _cursor(second=100, as_of=_NOW),
        window_start=90,
        window_end=200,
        next_ofs=50,
        expected_count=100,
        window_cursor_second=190,
        window_cursor_ids=("A", "B"),
    )
    await repository.commit_venue_ledger_pass([], active)
    stored = await repository.get_venue_ledger_cursor(_WALLET, "kraken", "live")
    assert stored is not None
    assert stored.window_start == 90
    assert stored.window_end == 200
    assert stored.next_ofs == 50
    assert stored.expected_count == 100
    assert stored.window_cursor_second == 190
    assert stored.window_cursor_ids == ("A", "B")
    cleared = replace(
        active,
        window_start=None,
        window_end=None,
        next_ofs=None,
        expected_count=None,
        window_cursor_second=None,
        window_cursor_ids=None,
    )
    await repository.commit_venue_ledger_pass([], cleared)
    after = await repository.get_venue_ledger_cursor(_WALLET, "kraken", "live")
    assert after is not None
    assert after.window_start is None
    assert after.window_end is None
    assert after.next_ofs is None
    assert after.expected_count is None
    assert after.window_cursor_second is None
    assert after.window_cursor_ids is None


@pytest.mark.asyncio
async def test_cursor_is_absent_until_the_first_pass(repository: SQLAlchemyRepository) -> None:
    """No cursor exists before the first ledger pass.

    Given an account with no ledger writes,
    When the cursor and postings are read,
    Then both are empty.
    """
    assert await repository.get_venue_ledger_cursor(_WALLET, "kraken", "live") is None
    assert await repository.list_venue_ledger_entries(_WALLET, "kraken", "live") == []


def test_postgresql_and_sqlite_inserts_ignore_identity_conflicts() -> None:
    """Both dialects compile an idempotent insert on the venue ledger identity.

    Given one posting,
    When the insert is compiled for PostgreSQL and SQLite,
    Then both statements do nothing on the identity conflict.
    """
    row = _entry("L1", "1.2500")
    postgres = str(ledger_entry_insert("postgresql", [row]).compile(dialect=postgresql.dialect()))
    sqlite_sql = str(ledger_entry_insert("sqlite", [row]).compile(dialect=sqlite.dialect()))
    assert "ON CONFLICT" in postgres
    assert "DO NOTHING" in postgres
    assert "ON CONFLICT" in sqlite_sql
    assert "DO NOTHING" in sqlite_sql


@pytest.mark.parametrize(
    ("ledger_type", "subtype", "reward"), [("staking", "", True), ("trade", "tradespot", False)]
)
def test_record_tells_a_staking_reward_from_a_trade(
    ledger_type: str, subtype: str, reward: bool
) -> None:
    """Recognize a staking reward from the fields of one record.

    Given: A currency posting of 1.25 with a fee of 0.01.
    When: Its record is a staking entry without a subtype or a Spot trade.
    Then: Only the staking entry is a reward.
    """
    row = _entry("L1", "1.2500")
    row["ledger_type"] = ledger_type
    row["subtype"] = subtype
    assert VenueLedgerEntryRecord(**row).is_staking_reward is reward


def test_malformed_cursor_ids_are_rejected() -> None:
    """Cursor ids must be a JSON array of strings.

    Given an object payload and an array containing a number,
    When the cursor id loader reads each payload,
    Then both raise ValueError.
    """
    with pytest.raises(ValueError, match="malformed"):
        _load_ids("{}")
    with pytest.raises(ValueError, match="malformed"):
        _load_ids("[1]")


@pytest.mark.asyncio
async def test_non_integer_ledger_count_is_rejected() -> None:
    """A non-integer id count cannot be used to measure new postings.

    Given a session whose count query returns None,
    When the insert counter reads it,
    Then RuntimeError is raised.
    """

    class _Session:
        async def scalar(self, stmt: object) -> object:
            del stmt
            return None

    with pytest.raises(RuntimeError, match="not an integer"):
        await _count_ids(cast(AsyncSession, _Session()), _entry("L1", "1"), ["L1"])


async def test_native_postgresql_pass_locks_the_scoped_cursor_before_updating() -> None:
    """Lock the current PostgreSQL cursor before using its predecessor evidence.

    Given: A native page continuing from an existing cursor in the same wallet.
    When: The store saves the receipt and reads the current cursor for update.
    Then: The captured PostgreSQL query locks exactly the wallet, exchange and mode before flush.
    """
    current = VenueLedgerCursor(observation_id=_OBSERVATION)
    session = Mock(spec=AsyncSession)
    session.scalar.side_effect = [_SECOND_OBSERVATION, current]
    cursor = replace(
        _cursor(second=100, as_of=_NOW, status="ledger_backlog"),
        observation_id=_SECOND_OBSERVATION,
        reported_count=None,
        window_read=VenueLedgerNativeWindowRead(
            89,
            200,
            90,
            _NOW,
            _NATIVE_SCOPE,
            "incoming",
            "next",
            (VenueLedgerNativePageRead("incoming", "next", (), _NOW, _NOW),),
            previous_observation_id=_OBSERVATION,
            expected_previous_observation_id=_OBSERVATION,
        ),
    )
    assert await write_ledger_pass(cast(AsyncSession, session), "postgresql", [], cursor) == 0
    receipt, lock = session.scalar.await_args_list
    receipt_sql = str(receipt.args[0].compile(dialect=postgresql.dialect()))
    compiled = lock.args[0].compile(dialect=postgresql.dialect())
    lock_sql = str(compiled)
    assert "INSERT INTO venue_ledger_window_observations" in receipt_sql
    assert lock_sql.rstrip().endswith("FOR UPDATE")
    assert all(
        f"venue_ledger_cursors.{field} =" in lock_sql
        for field in ("wallet_public_id", "exchange", "mode")
    )
    assert set(compiled.params.values()) == {_WALLET, "kraken", "live"}
    assert current.observation_id == _SECOND_OBSERVATION
    session.flush.assert_awaited_once()
    session.add.assert_not_called()


def _native_observation(
    changes: dict[str, object], *, scope_changes: dict[str, object] | None = None
) -> VenueLedgerWindowObservation:
    """Build an ORM receipt with selected malformed JSON fields and no database I/O."""
    scope: dict[str, object] = {
        "account_id": _NATIVE_SCOPE.account_id,
        "credential_public_id": _NATIVE_SCOPE.credential_public_id,
        "credential_timestamp": _NOW.isoformat(),
        **(scope_changes or {}),
    }
    return VenueLedgerWindowObservation(
        window_start=89,
        window_end=200,
        pages_json=json.dumps(
            {
                "format": "kraken_native_cursor_v1",
                "logical_start_second": 90,
                "next_token": "next",
                "seen_tokens": ["next"],
                "scope": scope,
                **changes,
            }
        ),
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"scope": []},
        {"logical_start_second": True},
        {"logical_start_second": 88},
        {"logical_start_second": 201},
        {"next_token": 17},
        {"next_token": " "},
        {"seen_tokens": "next"},
        {"seen_tokens": ["next", 40]},
        {"seen_tokens": ["next", " "]},
    ],
)
def test_native_receipt_rejects_malformed_resume_fields(changes: dict[str, object]) -> None:
    """Refuse to resume from malformed native receipt data.

    Given: A native receipt with invalid bounds, pagination metadata or a nonobject scope.
    When: The durable resume record is decoded.
    Then: The receipt cannot produce a resume token.
    """
    with pytest.raises(ValueError, match="Malformed native venue ledger receipt"):
        _native_resume(_native_observation(changes))


@pytest.mark.parametrize(
    "scope_changes, message",
    [
        ({"account_id": None}, "Malformed native venue ledger scope"),
        ({"credential_public_id": 17}, "Malformed native venue ledger scope"),
        ({"credential_timestamp": None}, "Malformed native venue ledger scope"),
        ({"account_id": " "}, "Malformed native venue ledger scope"),
        ({"credential_public_id": " "}, "Malformed native venue ledger scope"),
        ({"credential_timestamp": "2026-11-23T18:00:00"}, "Malformed native venue ledger scope"),
        ({"credential_timestamp": "not-a-timestamp"}, "Invalid isoformat string"),
    ],
)
def test_native_receipt_rejects_invalid_scope(
    scope_changes: dict[str, object], message: str
) -> None:
    """Refuse an invalid account, credential or revision on a native continuation.

    Given: A native receipt whose scope contains missing, blank or invalid values.
    When: The durable resume record is decoded.
    Then: No continuation across that invalid scope is accepted.
    """
    with pytest.raises(ValueError, match=message):
        _native_resume(_native_observation({}, scope_changes=scope_changes))
