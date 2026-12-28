"""Tests for append-only venue ledger persistence."""

import json
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import cast

import pytest
from sqlalchemy import select
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects import sqlite
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.venue_ledger_store import VenueLedgerCursorWrite
from snapper.data.venue_ledger_store import VenueLedgerInsertRow
from snapper.data.venue_ledger_store import VenueLedgerPageRead
from snapper.data.venue_ledger_store import VenueLedgerWindowRead
from snapper.data.venue_ledger_store import _count_ids
from snapper.data.venue_ledger_store import _load_ids
from snapper.data.venue_ledger_store import ledger_entry_insert

_WALLET = "00000000-0000-7000-8000-000000000101"
_SESSION = "00000000-0000-7000-8000-000000000201"
_OBSERVATION = "00000000-0000-7000-8000-000000000301"
_SECOND_OBSERVATION = "00000000-0000-7000-8000-000000000302"
_NOW = datetime(2026, 11, 23, 18, 0, tzinfo=UTC)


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
