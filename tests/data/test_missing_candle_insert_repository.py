"""Protect missing-only native candle insertion and historical knowledge cuts."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Iterable
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from datetime import tzinfo
from pathlib import Path
from typing import Literal
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from zoneinfo import ZoneInfo

import pytest
import pytest_asyncio
from sqlalchemy import event
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

import snapper.data.repository as repository_module
from scripts.repair_kraken_candles import archive_instruments
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import CandleUpsertRow

_OPEN = datetime(2026, 1, 10, 12, tzinfo=UTC)
_ACQUIRED = datetime(2026, 7, 1, tzinfo=UTC)
_INSTRUMENT = "00000000-0000-4000-8000-000000000101"
_SESSION = "00000000-0000-4000-8000-000000000102"


def _row(offset: int = 0) -> CandleUpsertRow:
    """Return a complete authoritative native minute with acquisition provenance."""
    return {
        "instrument_public_id": _INSTRUMENT,
        "open_at": _OPEN + timedelta(minutes=offset),
        "timestamp": _ACQUIRED,
        "timeframe": "1m",
        "open": 10.0,
        "high": 12.0,
        "low": 9.0,
        "close": 11.0,
        "volume": 3.0,
        "vwap": 10.75,
        "trades": 7,
        "source": "native",
        "complete": True,
        "price_basis": "last",
        "session_id": _SESSION,
        "sequence_id": offset + 1,
    }


@pytest_asyncio.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide a disposable file-backed repository for real transaction tests."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'missing-candles.db'}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


async def _stored(repo: SQLAlchemyRepository) -> list[tuple[object, ...]]:
    """Snapshot every candle column so existing history cannot change unnoticed."""
    async with repo.session() as session:
        rows = (
            (await session.execute(select(Candle).order_by(Candle.open_at, Candle.timestamp)))
            .scalars()
            .all()
        )
        return [
            tuple(getattr(row, column.name) for column in Candle.__table__.columns) for row in rows
        ]


@pytest.mark.asyncio
async def test_insert_retains_full_fields_without_mutating_input_and_uses_knowledge_time(
    repository: SQLAlchemyRepository,
) -> None:
    """A missing closed minute appears only after acquisition and retains native fields."""
    row = _row()
    original = dict(row)

    inserted = await repository.insert_missing_candles([row])

    assert row == original
    assert len(inserted) == 1
    assert inserted[0] == row | {"public_id": inserted[0]["public_id"], "known_to": KNOWN_TO_MAX}
    async with repository.session() as session:
        before = await session.execute(
            select(Candle).where(Candle.timestamp <= _ACQUIRED - timedelta(microseconds=1))
        )
        assert before.scalars().all() == []
        stored = (await session.execute(select(Candle))).scalars().one()
        assert all(getattr(stored, field) == value for field, value in inserted[0].items())


@pytest.mark.asyncio
async def test_existing_current_future_authored_and_closed_history_are_all_untouched(
    repository: SQLAlchemyRepository,
) -> None:
    """Every historical natural key blocks catchup irrespective of temporal visibility."""
    async with repository.session() as session:
        for offset in range(3):
            row = _row(offset)
            row["timestamp"] = (
                _ACQUIRED + timedelta(days=1) if offset == 1 else _ACQUIRED - timedelta(days=3)
            )
            row["known_to"] = _ACQUIRED - timedelta(days=2) if offset == 2 else KNOWN_TO_MAX
            row["public_id"] = f"00000000-0000-4000-8000-{offset + 200:012d}"
            session.add(Candle(**row))
        await session.commit()
    before = await _stored(repository)
    attempted = [_row(offset) for offset in range(4)]
    attempted[0]["close"] = 10.5

    inserted = await repository.insert_missing_candles(attempted)

    assert [row["open_at"] for row in inserted] == [_OPEN + timedelta(minutes=3)]
    assert (await _stored(repository))[:3] == before


@pytest.mark.asyncio
async def test_caller_transaction_can_rollback_and_repeated_calls_are_true_noops(
    repository: SQLAlchemyRepository,
) -> None:
    """Caller-owned staging never commits and a committed natural key never versions."""
    async with repository.session() as session:
        assert len(await repository.insert_missing_candles([_row()], session=session)) == 1
        await session.rollback()
    assert await _stored(repository) == []
    assert len(await repository.insert_missing_candles([_row()])) == 1
    before = await _stored(repository)
    assert await repository.insert_missing_candles([_row()]) == []
    assert await _stored(repository) == before


@pytest.mark.asyncio
async def test_owned_replay_skips_writer_fence_and_preserves_closed_history(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A fully present replay never acquires a writer fence or changes historical fields."""
    row = _row() | {"known_to": _ACQUIRED + timedelta(days=1), "public_id": _SESSION}
    async with repository.session() as session:
        session.add(Candle(**row))
        await session.commit()
    before = await _stored(repository)
    begin = AsyncMock(wraps=repository._begin_candle_reconciliation_write)
    monkeypatch.setattr(repository, "_begin_candle_reconciliation_write", begin)

    assert await repository.insert_missing_candles([_row()]) == []

    begin.assert_not_awaited()
    assert await _stored(repository) == before


@pytest.mark.asyncio
async def test_preflight_is_read_only_and_retains_original_candidate_identity(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A negative hint neither mints public identities nor enters the writer protocol."""
    await repository.insert_missing_candles([_row()])
    before = await _stored(repository)
    rows = [_row(2), _row(), _row(1)]
    begin = AsyncMock(wraps=repository._begin_candle_reconciliation_write)
    monkeypatch.setattr(repository, "_begin_candle_reconciliation_write", begin)

    missing = await repository.filter_missing_candles(rows)

    assert missing == [rows[0], rows[2]]
    assert missing[0] is not rows[0]
    assert all("public_id" not in row for row in missing)
    begin.assert_not_awaited()
    assert await _stored(repository) == before


@pytest.mark.asyncio
async def test_missing_batch_uses_one_insert_and_returns_input_order(
    repository: SQLAlchemyRepository,
) -> None:
    """One hundred absent keys use one set-based statement under the writer fence."""
    rows = [_row(offset) for offset in reversed(range(100))]
    statements: list[str] = []

    def record(*args: object) -> None:
        """Record physical SQL without changing the real database transaction."""
        statements.append(str(args[2]))

    event.listen(repository.engine.sync_engine, "before_cursor_execute", record)
    try:
        inserted = await repository.insert_missing_candles(rows)
    finally:
        event.remove(repository.engine.sync_engine, "before_cursor_execute", record)

    assert [row["open_at"] for row in inserted] == [row["open_at"] for row in rows]
    assert sum("INSERT INTO candles" in statement for statement in statements) == 1


@pytest.mark.asyncio
async def test_concurrent_live_insert_wins_without_catchup_versioning(
    repository: SQLAlchemyRepository,
) -> None:
    """Catchup waits for a real uncommitted writer and skips its committed natural key."""
    async with repository.session() as live:
        live_row = _row()
        live_row["close"] = 10.5
        await repository.upsert_candles([live_row], session=live)
        await live.flush()
        catchup = asyncio.create_task(repository.insert_missing_candles([_row()]))
        await asyncio.sleep(0.05)
        assert not catchup.done()
        await live.commit()
    assert await catchup == []
    async with repository.session() as session:
        stored = (await session.execute(select(Candle))).scalars().all()
        assert len(stored) == 1
        assert stored[0].close == 10.5
        assert stored[0].known_to == KNOWN_TO_MAX


@pytest.mark.asyncio
async def test_integrity_failure_rolls_back_the_whole_owned_batch(
    repository: SQLAlchemyRepository,
) -> None:
    """An unrelated unique-public-id failure cannot become a silently skipped candle."""
    first, second = _row(), _row(1)
    first["public_id"] = "00000000-0000-4000-8000-000000000300"
    second["public_id"] = first["public_id"]
    with pytest.raises(IntegrityError):
        await repository.insert_missing_candles([first, second])
    assert await _stored(repository) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changes",
    [
        {"timeframe": "5m"},
        {"source": "calculated"},
        {"complete": False},
        {"open_at": _OPEN + timedelta(seconds=1)},
        {"open_at": _ACQUIRED},
        {"open_at": _OPEN.replace(tzinfo=None)},
        {"timestamp": _ACQUIRED.replace(tzinfo=None)},
        {"timestamp": datetime.now(UTC) + timedelta(days=1)},
        {"high": 9.5},
        {"low": 11.5},
        {"volume": -1.0},
        {"volume": float("nan")},
        {"volume": True},
        {"vwap": None},
        {"vwap": float("inf")},
        {"trades": None},
        {"trades": -1},
        {"trades": True},
        {"known_to": _ACQUIRED},
        {"instrument_public_id": ""},
        {"session_id": ""},
        {"sequence_id": 0},
        {"sequence_id": True},
    ],
)
async def test_invalid_native_input_rejects_whole_batch_before_any_insert(
    repository: SQLAlchemyRepository, changes: CandleUpsertRow
) -> None:
    """Invalid closure, precision or provenance never permits partial catchup."""
    invalid = _row(1)
    invalid.update(changes)
    with pytest.raises(ValueError):
        await repository.insert_missing_candles([_row(), invalid])
    assert await _stored(repository) == []


class _UnknownOffset(tzinfo):
    """Represent a datetime whose timezone refuses a concrete UTC offset."""

    def utcoffset(self, dt: datetime | None) -> timedelta | None:
        """Return no UTC offset rather than certifying an acquisition instant."""
        del dt
        return None

    def dst(self, dt: datetime | None) -> timedelta | None:
        """Return no daylight-saving adjustment for the unknown offset."""
        del dt
        return None

    def tzname(self, dt: datetime | None) -> str | None:
        """Name the deliberately unresolved timezone used by the refusal test."""
        del dt
        return "unresolved"


class _PostgresDialectRepository(SQLAlchemyRepository):
    """Exercise PostgreSQL command refusal branches without claiming a physical witness."""

    @property
    def dialect_name(self) -> str:
        """Select the PostgreSQL branch for an explicitly mocked session boundary."""
        return "postgresql"


class _UnsupportedDialectRepository(SQLAlchemyRepository):
    """Select an engine the missing-only protocol deliberately refuses."""

    @property
    def dialect_name(self) -> str:
        """Return an unsupported engine without making a network connection."""
        return "unsupported"


@pytest.mark.asyncio
async def test_normalizes_aware_offsets_preserves_nullable_basis_and_explicit_identity(
    repository: SQLAlchemyRepository,
) -> None:
    """Normalization retains explicit public identity and honest absent price-basis metadata."""
    row = _row()
    row["open_at"] = _OPEN.astimezone(timezone(timedelta(hours=2)))
    row["timestamp"] = _ACQUIRED.astimezone(timezone(timedelta(hours=2)))
    row["public_id"] = "00000000-0000-4000-8000-000000000400"
    row["known_to"] = KNOWN_TO_MAX
    del row["price_basis"]
    inserted = await repository.insert_missing_candles([row])
    assert inserted[0]["open_at"] == _OPEN
    assert inserted[0]["timestamp"] == _ACQUIRED
    assert inserted[0]["price_basis"] is None
    assert inserted[0]["public_id"] == row["public_id"]


@pytest.mark.asyncio
async def test_unknown_offset_and_untyped_extra_fields_are_refused(
    repository: SQLAlchemyRepository,
) -> None:
    """Ambiguous timezone and injected physical identifiers never reach the database."""
    row = _row()
    row["timestamp"] = _ACQUIRED.replace(tzinfo=_UnknownOffset())
    with pytest.raises(ValueError):
        await repository.insert_missing_candles([row])
    extra = cast(CandleUpsertRow, dict(_row(), id=1))
    with pytest.raises(ValueError):
        await repository.insert_missing_candles([extra])
    assert await _stored(repository) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("isolation", ["repeatable read", "serializable"])
async def test_postgres_stale_snapshot_is_refused_before_any_mutation(isolation: str) -> None:
    """A stale snapshot cannot authenticate the absence of concurrent committed history."""
    repo = _PostgresDialectRepository("sqlite+aiosqlite:///:memory:")
    session = AsyncMock(spec=AsyncSession)
    result = MagicMock()
    result.scalar_one.return_value = isolation
    session.execute.return_value = result
    try:
        with pytest.raises(ValueError, match="READ COMMITTED"):
            await repo.insert_missing_candles([_row()], session=cast(AsyncSession, session))
        assert session.execute.await_count == 1
        session.commit.assert_not_awaited()
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_postgres_serialization_commands_precede_insert_receipt_without_committing() -> None:
    """The session boundary must establish its isolation and writer fence before an insert."""
    repo = _PostgresDialectRepository("sqlite+aiosqlite:///:memory:")
    session = AsyncMock(spec=AsyncSession)
    isolation = MagicMock()
    isolation.scalar_one.return_value = "read committed"
    inserted = MagicMock()
    inserted.scalar_one_or_none.return_value = "00000000-0000-4000-8000-000000000401"
    inserted.all.return_value = [(_INSTRUMENT, "1m", _OPEN)]
    session.execute.side_effect = [isolation, MagicMock(), MagicMock(), MagicMock(), inserted]
    try:
        assert (
            len(await repo.insert_missing_candles([_row()], session=cast(AsyncSession, session)))
            == 1
        )
        commands = [str(call.args[0]) for call in session.execute.await_args_list]
        assert commands[0] == "SHOW transaction_isolation"
        assert "current_setting('lock_timeout')" in commands[1]
        assert "set_config('jit', 'off', true)" in commands[1]
        assert "set_config('plan_cache_mode', 'force_custom_plan', true)" in commands[1]
        assert "SHARE ROW EXCLUSIVE" in commands[2]
        assert "pg_advisory_xact_lock(k[1], k[2])" in commands[3]
        assert "INSERT INTO candles" in commands[4] and "NOT (EXISTS" in commands[4]
        assert "UPDATE " not in commands[4]
        session.commit.assert_not_awaited()
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("lookup", ["missing", "zero", "protected"])
async def test_postgres_catchup_binds_one_opening_array_per_lookup(lookup: str) -> None:
    """Keep the SQL size bounded for a single series, including sparse corrections.

    Given: A 719-minute history window for one instrument and timeframe.
    When: PostgreSQL checks presence, current zeros or protected history.
    Then: Each query binds one exact array of openings and retains partition bounds.
    """
    repo = _PostgresDialectRepository("sqlite+aiosqlite:///:memory:")
    rows = [_row(i) for i in range(719)]
    session = AsyncMock(spec=AsyncSession)
    result = MagicMock()
    result.all.return_value = []
    zeros = MagicMock()
    zeros.mappings.return_value.all.return_value = [
        row
        | {
            "timestamp": _OPEN,
            "source": "synthesized",
            "high": 10.0,
            "low": 10.0,
            "close": 10.0,
            "trades": 0,
            "volume": 0.0,
        }
        for row in rows[::2]
    ]
    try:
        if lookup == "missing":
            session.execute.side_effect = [MagicMock(), result]
            await repo._filter_missing_candle_rows(cast(AsyncSession, session), rows)
            index = 1
        else:
            session.execute.side_effect = [zeros, result]
            await repo._false_zero_targets(cast(AsyncSession, session), rows)
            index = 0 if lookup == "zero" else 1
        compiled = (
            session.execute.await_args_list[index]
            .args[0]
            .compile(dialect=postgresql.dialect(), compile_kwargs={"render_postcompile": True})
        )
        sql = str(compiled)
        assert "candles.open_at = ANY" in sql
        assert "candles.open_at BETWEEN" in sql
        assert "candles.instrument_public_id =" in sql and "candles.timeframe =" in sql
        expected = rows[::2] if lookup == "protected" else rows
        assert compiled.params["candle_openings"] == [row["open_at"] for row in expected]
        assert len(compiled.params) < 20
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_postgres_missing_candle_statement_and_preflight_include_pruning_bounds() -> None:
    """Given a Postgres dialect repository, when compiling missing-candle preflight and insert statements across days and instruments, then planner JIT/generic-plan guards precede bounded queries."""
    repo = _PostgresDialectRepository("sqlite+aiosqlite:///:memory:")
    first = _row(0)
    second = _row(1440)
    second["instrument_public_id"] = _OTHER_INSTRUMENT
    second["timeframe"] = "5m"
    session = AsyncMock(spec=AsyncSession)
    existing_result = MagicMock()
    existing_result.all.return_value = [(_INSTRUMENT, "1m", _OPEN)]
    session.execute.side_effect = [MagicMock(), existing_result]
    try:
        compiled_insert = str(
            repo._missing_candle_batch_insert_statement([first, second]).compile(
                dialect=postgresql.dialect()
            )
        )
        assert "INSERT INTO candles" in compiled_insert
        assert "NOT (EXISTS" in compiled_insert
        assert "= ANY (candle_instrument_ids)" in compiled_insert or "ANY" in compiled_insert
        assert "candles.timeframe IN" in compiled_insert
        assert "candles.open_at BETWEEN" in compiled_insert
        missing = await repo._filter_missing_candle_rows(
            cast(AsyncSession, session), [first, second]
        )
        assert missing == [second]
        assert len(session.execute.await_args_list) == 2
        planner_sql = str(session.execute.await_args_list[0].args[0])
        assert "set_config('jit', 'off', true)" in planner_sql
        assert "set_config('plan_cache_mode', 'force_custom_plan', true)" in planner_sql
        compiled_preflight = str(
            session.execute.await_args_list[1].args[0].compile(dialect=postgresql.dialect())
        )
        assert "candles.open_at BETWEEN" in compiled_preflight
        assert "candles.timeframe IN" in compiled_preflight
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_unsupported_dialect_refuses_before_a_database_statement() -> None:
    """An unknown engine cannot silently select an unproven concurrency protocol."""
    repo = _UnsupportedDialectRepository("sqlite+aiosqlite:///:memory:")
    try:
        with pytest.raises(NotImplementedError):
            await repo.insert_missing_candles([_row()])
        with pytest.raises(NotImplementedError):
            await repo.insert_missing_native_candles([_row()])
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_queued_live_rows_skip_newer_current_authors_without_rewriting_payload() -> None:
    """A fresh active-author projection skips stale queued rows while preserving equal/new keys."""
    session = AsyncMock(spec=AsyncSession)
    result = MagicMock()
    result.all.return_value = [
        (_INSTRUMENT, "1m", _OPEN, _ACQUIRED + timedelta(days=1)),
        (_INSTRUMENT, "1m", _OPEN, _ACQUIRED - timedelta(days=1)),
        (_INSTRUMENT, "1m", _OPEN + timedelta(minutes=1), _ACQUIRED),
    ]
    session.execute.return_value = result
    rows = [_row(offset) for offset in range(3)]
    before = [dict(row) for row in rows]
    kept = await SQLAlchemyRepository._retain_nonstale_live_candle_rows(
        cast(AsyncSession, session), rows
    )
    assert kept == rows[1:]
    assert rows == before
    assert (
        await SQLAlchemyRepository._retain_nonstale_live_candle_rows(
            cast(AsyncSession, session), []
        )
        == []
    )


@pytest.mark.asyncio
async def test_empty_ordinary_live_batch_has_no_write_work(
    repository: SQLAlchemyRepository,
) -> None:
    """Empty ordinary writes retain their original no-op behavior."""
    assert await repository.upsert_candles([]) == 0


@pytest.mark.asyncio
async def test_caller_owned_postgres_live_write_fences_before_both_candle_lookups() -> None:
    """A queued caller-managed writer cannot take a tuple lock before the repair fence clears."""
    repo = _PostgresDialectRepository("sqlite+aiosqlite:///:memory:")
    session = AsyncMock(spec=AsyncSession)
    session.add = MagicMock()
    isolation = MagicMock()
    isolation.scalar_one.return_value = "read committed"
    active = MagicMock()
    active.all.return_value = []
    visible = MagicMock()
    visible.scalars.return_value.all.return_value = []
    session.execute.side_effect = [
        isolation,
        MagicMock(),
        MagicMock(),
        MagicMock(),
        active,
        visible,
    ]
    try:
        assert await repo.upsert_candles([_row()], session=cast(AsyncSession, session)) == 1
        commands = [str(call.args[0]) for call in session.execute.await_args_list]
        assert "ROW EXCLUSIVE" in commands[2] and "SHARE ROW" not in commands[2]
        assert "pg_advisory_xact_lock_shared(k[1], k[2])" in commands[3]
        assert "FOR UPDATE" not in commands[4]
        assert "FOR UPDATE" in commands[5]
        session.add.assert_called_once()
        session.commit.assert_not_awaited()
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_empty_duplicate_missing_field_and_over_budget_batches(
    repository: SQLAlchemyRepository,
) -> None:
    """No work stays empty and ambiguous or oversized batches fail before writes."""
    assert await repository.insert_missing_candles([]) == []
    with pytest.raises(ValueError):
        await repository.insert_missing_candles([_row(), _row()])
    invalid = _row()
    del invalid["vwap"]
    with pytest.raises(ValueError):
        await repository.insert_missing_candles([invalid])
    with pytest.raises(ValueError):
        await repository.insert_missing_candles([_row(offset) for offset in range(721)])
    assert await _stored(repository) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("caller_owned", [False, True])
async def test_catchup_first_older_live_batch_keeps_fresh_keys_without_replacing_newer_history(
    repository: SQLAlchemyRepository, caller_owned: bool
) -> None:
    """An older queued live row cannot invalidate unrelated valid writes after catchup wins.

    Given: Missing-only catchup holds a newer native row before committing.
    When: An older live batch waits with that key and a distinct valid key.
    Then: The stale key stays untouched while the other live key commits normally.
    """
    caught_up = _row()
    caught_up["timestamp"] = _ACQUIRED + timedelta(hours=1)
    stale, fresh = _row(), _row(1)
    stale["close"] = 10.5

    async def write_live() -> int:
        """Run the real owned or caller-managed live transaction."""
        if not caller_owned:
            return await repository.upsert_candles([stale, fresh])
        async with repository.session() as live:
            changed = await repository.upsert_candles([stale, fresh], session=live)
            await live.commit()
            return changed

    async with repository.session() as catchup:
        assert len(await repository.insert_missing_candles([caught_up], session=catchup)) == 1
        writer = asyncio.create_task(write_live())
        try:
            await asyncio.sleep(0.05)
            assert not writer.done()
            await catchup.commit()
            assert await writer == 1
        finally:
            if not writer.done():
                writer.cancel()
                await asyncio.gather(writer, return_exceptions=True)
    async with repository.session() as session:
        stored = (await session.execute(select(Candle).order_by(Candle.open_at))).scalars().all()
        assert len(stored) == 2
        assert stored[0].timestamp == caught_up["timestamp"]
        assert stored[0].close == caught_up["close"]
        assert stored[0].known_to == KNOWN_TO_MAX
        assert stored[1].timestamp == fresh["timestamp"]
        assert stored[1].close == fresh["close"]


@pytest.mark.asyncio
async def test_older_live_replay_after_catchup_commit_is_a_true_noop(
    repository: SQLAlchemyRepository,
) -> None:
    """A newer durable catchup author makes an older live replay a harmless exact no-op."""
    caught_up = _row()
    caught_up["timestamp"] = _ACQUIRED + timedelta(hours=1)
    await repository.insert_missing_candles([caught_up])
    before = await _stored(repository)
    stale = _row()
    stale["close"] = 10.5
    assert await repository.upsert_candles([stale]) == 0
    assert await _stored(repository) == before


@pytest.mark.asyncio
async def test_sqlite_live_fence_reuses_an_already_writing_caller_transaction(
    repository: SQLAlchemyRepository,
) -> None:
    """A caller may stage repeated candle writes and roll them all back without nested BEGIN."""
    async with repository.session() as session:
        session.add(Candle(**(_row() | {"public_id": _SESSION, "known_to": KNOWN_TO_MAX})))
        await session.flush()
        assert await repository.upsert_candles([_row(1)], session=session) == 1
        assert await repository.upsert_candles([_row(2)], session=session) == 1
        await session.rollback()
    assert await _stored(repository) == []


@pytest.mark.asyncio
async def test_cancelled_live_wait_does_not_commit_after_catchup_releases_the_writer(
    repository: SQLAlchemyRepository,
) -> None:
    """Cancelling the real SQLite writer wait cannot later persist an abandoned live batch."""
    caught_up = _row()
    caught_up["timestamp"] = _ACQUIRED + timedelta(hours=1)
    async with repository.session() as catchup:
        assert len(await repository.insert_missing_candles([caught_up], session=catchup)) == 1
        writer = asyncio.create_task(repository.upsert_candles([_row(), _row(1)]))
        await asyncio.sleep(0.05)
        assert not writer.done()
        writer.cancel()
        await catchup.commit()
        with pytest.raises(asyncio.CancelledError):
            await writer
    async with repository.session() as session:
        stored = (await session.execute(select(Candle))).scalars().all()
        assert len(stored) == 1
        assert stored[0].timestamp == caught_up["timestamp"]


@pytest.mark.asyncio
async def test_filtered_stale_row_does_not_hide_a_real_live_batch_integrity_failure(
    repository: SQLAlchemyRepository,
) -> None:
    """A stale skip preserves atomic rollback rather than swallowing unrelated integrity errors."""
    caught_up = _row()
    caught_up["timestamp"] = _ACQUIRED + timedelta(hours=1)
    await repository.insert_missing_candles([caught_up])
    before = await _stored(repository)
    first, second = _row(1), _row(2)
    first["public_id"] = _SESSION
    second["public_id"] = _SESSION
    with pytest.raises(IntegrityError):
        await repository.upsert_candles([_row(), first, second])
    assert await _stored(repository) == before


@pytest.mark.asyncio
async def test_canonical_candle_identity_lookup_preserves_all_history(
    repository: SQLAlchemyRepository,
) -> None:
    """One exact key resolves its sole logical identity across closed and future history.

    Given: A closed version and a future-authored current version share one public ID.
    When: A publisher acquires canonical identity before live publication.
    Then: The historical identity is returned without changing any candle column.
    """
    public_id = "00000000-0000-4000-8000-000000000701"
    async with repository.session() as session:
        closed = _row() | {
            "public_id": public_id,
            "timestamp": _ACQUIRED - timedelta(days=2),
            "known_to": _ACQUIRED - timedelta(days=1),
        }
        future = _row() | {
            "public_id": public_id,
            "timestamp": datetime.now(UTC) + timedelta(days=1),
            "known_to": KNOWN_TO_MAX,
        }
        session.add_all([Candle(**closed), Candle(**future)])
        await session.commit()
    before = await _stored(repository)
    assert await repository.get_canonical_candle_public_id(_INSTRUMENT, "1m", _OPEN) == public_id
    assert await _stored(repository) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("committed", [False, True])
async def test_canonical_identity_waits_for_the_native_transaction_outcome(
    repository: SQLAlchemyRepository, committed: bool
) -> None:
    """A pending native transaction must finish before identity absence can be observed."""
    async with repository.session() as native:
        inserted = await repository.insert_missing_candles([_row()], session=native)
        lookup = asyncio.create_task(
            repository.get_canonical_candle_public_id(_INSTRUMENT, "1m", _OPEN)
        )
        try:
            await asyncio.sleep(0.05)
            assert not lookup.done()
            if committed:
                await native.commit()
            else:
                await native.rollback()
            assert await lookup == (inserted[0]["public_id"] if committed else None)
        finally:
            if not lookup.done():
                lookup.cancel()
                await asyncio.gather(lookup, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("version", ["current", "closed", "future"])
async def test_canonical_identity_includes_every_knowledge_version(
    repository: SQLAlchemyRepository, version: str
) -> None:
    """The canonical identity comes from history even when no version is visible now."""
    candidate = _row() | {
        "public_id": "00000000-0000-4000-8000-000000000702",
        "known_to": KNOWN_TO_MAX,
    }
    if version == "closed":
        candidate["known_to"] = _ACQUIRED + timedelta(days=1)
    elif version == "future":
        candidate["timestamp"] = datetime.now(UTC) + timedelta(days=1)
    async with repository.session() as session:
        session.add(Candle(**candidate))
        await session.commit()
    before = await _stored(repository)
    assert (
        await repository.get_canonical_candle_public_id(
            _INSTRUMENT, "1m", _OPEN.astimezone(timezone(timedelta(hours=2)))
        )
        == candidate["public_id"]
    )
    assert await _stored(repository) == before


@pytest.mark.asyncio
async def test_canonical_identity_refuses_conflicting_historical_logical_ids(
    repository: SQLAlchemyRepository,
) -> None:
    """Distinct logical identities across one key's history are ambiguous, never guessed."""
    first = _row() | {
        "public_id": "00000000-0000-4000-8000-000000000703",
        "known_to": _ACQUIRED + timedelta(days=1),
    }
    second = _row() | {
        "public_id": "00000000-0000-4000-8000-000000000704",
        "timestamp": _ACQUIRED + timedelta(days=1),
        "known_to": KNOWN_TO_MAX,
    }
    async with repository.session() as session:
        session.add_all([Candle(**first), Candle(**second)])
        await session.commit()
    before = await _stored(repository)
    with pytest.raises(RuntimeError, match="conflicting public identities"):
        await repository.get_canonical_candle_public_id(_INSTRUMENT, "1m", _OPEN)
    assert await _stored(repository) == before


@pytest.mark.asyncio
async def test_canonical_identity_lookup_matches_the_complete_exact_key(
    repository: SQLAlchemyRepository,
) -> None:
    """Other instruments, intervals and business opens cannot supply a candle identity."""
    first = _row() | {
        "public_id": "00000000-0000-4000-8000-000000000705",
        "known_to": KNOWN_TO_MAX,
    }
    other_timeframe = _row() | {
        "public_id": "00000000-0000-4000-8000-000000000706",
        "timeframe": "5m",
        "known_to": KNOWN_TO_MAX,
    }
    other_instrument = _row() | {
        "public_id": "00000000-0000-4000-8000-000000000707",
        "instrument_public_id": _SESSION,
        "known_to": KNOWN_TO_MAX,
    }
    async with repository.session() as session:
        session.add_all([Candle(**first), Candle(**other_timeframe), Candle(**other_instrument)])
        await session.commit()
    before = await _stored(repository)
    assert (
        await repository.get_canonical_candle_public_id(_INSTRUMENT, "1m", _OPEN)
        == first["public_id"]
    )
    assert (
        await repository.get_canonical_candle_public_id(
            _INSTRUMENT, "1m", _OPEN + timedelta(minutes=1)
        )
        is None
    )
    assert await _stored(repository) == before


@pytest.mark.asyncio
async def test_canonical_identity_retains_caller_transaction_ownership(
    repository: SQLAlchemyRepository,
) -> None:
    """A writing caller can read its staged ID repeatedly and still roll the row back."""
    async with repository.session() as session:
        staged = await repository.insert_missing_candles([_row()], session=session)
        for _ in range(2):
            assert (
                await repository.get_canonical_candle_public_id(
                    _INSTRUMENT, "1m", _OPEN, session=session
                )
                == staged[0]["public_id"]
            )
        await session.rollback()
    assert await repository.get_canonical_candle_public_id(_INSTRUMENT, "1m", _OPEN) is None
    assert await _stored(repository) == []


@pytest.mark.asyncio
async def test_canonical_identity_cancellation_never_reports_uncommitted_absence(
    repository: SQLAlchemyRepository,
) -> None:
    """Cancellation during the writer wait propagates without manufacturing an identity."""
    async with repository.session() as native:
        staged = await repository.insert_missing_candles([_row()], session=native)
        lookup = asyncio.create_task(
            repository.get_canonical_candle_public_id(_INSTRUMENT, "1m", _OPEN)
        )
        await asyncio.sleep(0.05)
        assert not lookup.done()
        lookup.cancel()
        await native.commit()
        with pytest.raises(asyncio.CancelledError):
            await lookup
    before = await _stored(repository)
    assert (
        await repository.get_canonical_candle_public_id(_INSTRUMENT, "1m", _OPEN)
        == staged[0]["public_id"]
    )
    assert await _stored(repository) == before


@pytest.mark.asyncio
async def test_canonical_identity_sqlite_lock_timeout_refuses_instead_of_guessing(
    repository: SQLAlchemyRepository,
) -> None:
    """A caller's short SQLite wait limit remains a refusal, not evidence of absence."""
    async with repository.session() as native:
        staged = await repository.insert_missing_candles([_row()], session=native)
        async with repository.session() as waiter:
            await waiter.execute(text("PRAGMA busy_timeout = 50"))
            with pytest.raises(OperationalError, match="locked"):
                await repository.get_canonical_candle_public_id(
                    _INSTRUMENT, "1m", _OPEN, session=waiter
                )
            await waiter.rollback()
        await native.commit()
    before = await _stored(repository)
    assert (
        await repository.get_canonical_candle_public_id(_INSTRUMENT, "1m", _OPEN)
        == staged[0]["public_id"]
    )
    assert await _stored(repository) == before


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("instrument", "timeframe", "opening"),
    [("", "1m", _OPEN), (_INSTRUMENT, "", _OPEN), (_INSTRUMENT, "1m", _OPEN.replace(tzinfo=None))],
)
async def test_canonical_identity_invalid_key_refuses_before_database_work(
    repository: SQLAlchemyRepository, instrument: str, timeframe: str, opening: datetime
) -> None:
    """An incomplete or naive natural key never acquires a database writer fence."""
    session = AsyncMock(spec=AsyncSession)
    with pytest.raises(ValueError):
        await repository.get_canonical_candle_public_id(
            instrument, timeframe, opening, session=cast(AsyncSession, session)
        )
    session.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_canonical_identity_unsupported_dialect_refuses_without_queries() -> None:
    """Canonical publisher identity cannot fall back to an unreviewed writer protocol."""
    repo = _UnsupportedDialectRepository("sqlite+aiosqlite:///:memory:")
    session = AsyncMock(spec=AsyncSession)
    try:
        with pytest.raises(NotImplementedError):
            await repo.get_canonical_candle_public_id(
                _INSTRUMENT, "1m", _OPEN, session=cast(AsyncSession, session)
            )
        session.execute.assert_not_awaited()
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_canonical_identity_postgres_fence_precedes_bounded_all_history_lookup() -> None:
    """Actual identity SQL follows the existing PG participation fence with no temporal filter."""
    repo = _PostgresDialectRepository("sqlite+aiosqlite:///:memory:")
    session = AsyncMock(spec=AsyncSession)
    isolation = MagicMock()
    isolation.scalar_one.return_value = "read committed"
    identity = MagicMock()
    identity.scalars.return_value.all.return_value = [_SESSION]
    session.execute.side_effect = [isolation, MagicMock(), MagicMock(), MagicMock(), identity]
    try:
        assert (
            await repo.get_canonical_candle_public_id(
                _INSTRUMENT, "1m", _OPEN, session=cast(AsyncSession, session)
            )
            == _SESSION
        )
        commands = [
            str(call.args[0].compile(compile_kwargs={"literal_binds": True}))
            for call in session.execute.await_args_list
        ]
        assert commands[0] == "SHOW transaction_isolation"
        assert "ROW EXCLUSIVE" in commands[2] and "SHARE ROW" not in commands[2]
        assert "pg_advisory_xact_lock_shared(k[1], k[2])" in commands[3]
        assert "SELECT DISTINCT candles.public_id" in commands[4]
        assert "LIMIT 2" in commands[4]
        assert "known_to" not in commands[4] and "timestamp" not in commands[4]
        session.commit.assert_not_awaited()
    finally:
        await repo.engine.dispose()


_OTHER_INSTRUMENT = "00000000-0000-4000-8000-000000000103"
_ABSENT_INSTRUMENT = "00000000-0000-4000-8000-000000000104"


@pytest.mark.asyncio
async def test_batch_identities_read_all_history_and_omit_absent_instruments(
    repository: SQLAlchemyRepository,
) -> None:
    """One window read returns each listed instrument's sole identity across versions.

    Given: One instrument with a closed and a future version under one ID, a
        second with history only at another timeframe, and a third without any.
    When: The window's identities are read for all three, one of them twice.
    Then: Only the first instrument is returned, with its ID, and nothing changes.
    """
    public_id = "00000000-0000-4000-8000-000000000801"
    closed = _row() | {
        "public_id": public_id,
        "timestamp": _ACQUIRED - timedelta(days=2),
        "known_to": _ACQUIRED - timedelta(days=1),
    }
    future = _row() | {
        "public_id": public_id,
        "timestamp": datetime.now(UTC) + timedelta(days=1),
        "known_to": KNOWN_TO_MAX,
    }
    other_timeframe = _row() | {
        "instrument_public_id": _OTHER_INSTRUMENT,
        "timeframe": "5m",
        "public_id": "00000000-0000-4000-8000-000000000802",
        "known_to": KNOWN_TO_MAX,
    }
    async with repository.session() as session:
        session.add_all([Candle(**closed), Candle(**future), Candle(**other_timeframe)])
        await session.commit()
    before = await _stored(repository)
    found = await repository.get_canonical_candle_public_ids(
        [_ABSENT_INSTRUMENT, _INSTRUMENT, _OTHER_INSTRUMENT, _INSTRUMENT],
        "1m",
        _OPEN.astimezone(timezone(timedelta(hours=2))),
    )
    assert found == {_INSTRUMENT: public_id}
    assert await _stored(repository) == before


@pytest.mark.asyncio
async def test_batch_identities_refuse_conflicting_historical_logical_ids(
    repository: SQLAlchemyRepository,
) -> None:
    """Two logical identities in one instrument's history refuse the whole window read.

    Given: One instrument whose history holds two different public IDs.
    When: Its window is read together with another instrument.
    Then: The read refuses with a conflict instead of choosing one.
    """
    first = _row() | {
        "public_id": "00000000-0000-4000-8000-000000000803",
        "known_to": _ACQUIRED + timedelta(days=1),
    }
    second = _row() | {
        "public_id": "00000000-0000-4000-8000-000000000804",
        "timestamp": _ACQUIRED + timedelta(days=1),
        "known_to": KNOWN_TO_MAX,
    }
    async with repository.session() as session:
        session.add_all([Candle(**first), Candle(**second)])
        await session.commit()
    with pytest.raises(RuntimeError, match="conflicting public identities"):
        await repository.get_canonical_candle_public_ids(
            [_INSTRUMENT, _OTHER_INSTRUMENT], "1m", _OPEN
        )


@pytest.mark.asyncio
async def test_batch_identities_read_sqlite_in_bounded_chunks(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SQLite reads a long instrument list in chunks and still returns every identity.

    Given: A lookup chunk size of one and three listed instruments.
    When: Their window is read on SQLite.
    Then: Three reads run and both stored identities are returned.
    """
    monkeypatch.setattr("snapper.data.repository._CANDLE_LOOKUP_CHUNK_SIZE", 1)
    rows = [
        _row() | {"public_id": "00000000-0000-4000-8000-000000000805", "known_to": KNOWN_TO_MAX},
        _row()
        | {
            "instrument_public_id": _OTHER_INSTRUMENT,
            "public_id": "00000000-0000-4000-8000-000000000806",
            "known_to": KNOWN_TO_MAX,
        },
    ]
    async with repository.session() as session:
        session.add_all([Candle(**row) for row in rows])
        await session.commit()
    reads: list[str] = []

    def _record(
        _conn: object,
        _cursor: object,
        statement: str,
        _parameters: object,
        _context: object,
        _executemany: bool,
    ) -> None:
        """Record each candle identity read sent to SQLite."""
        if statement.lstrip().upper().startswith("SELECT DISTINCT"):
            reads.append(statement)

    event.listen(repository.engine.sync_engine, "before_cursor_execute", _record)
    try:
        found = await repository.get_canonical_candle_public_ids(
            [_OTHER_INSTRUMENT, _INSTRUMENT, _ABSENT_INSTRUMENT], "1m", _OPEN
        )
    finally:
        event.remove(repository.engine.sync_engine, "before_cursor_execute", _record)
    assert found == {
        _INSTRUMENT: "00000000-0000-4000-8000-000000000805",
        _OTHER_INSTRUMENT: "00000000-0000-4000-8000-000000000806",
    }
    assert len(reads) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("committed", [False, True])
async def test_batch_identities_wait_for_the_native_transaction_outcome(
    repository: SQLAlchemyRepository, committed: bool
) -> None:
    """A pending native transaction must finish before a window read can report absence.

    Given: A native insert of the key that is not yet committed.
    When: A window read starts and the insert then commits or rolls back.
    Then: The read waits for the outcome and reports exactly that outcome.
    """
    async with repository.session() as native:
        inserted = await repository.insert_missing_candles([_row()], session=native)
        read = asyncio.create_task(
            repository.get_canonical_candle_public_ids([_INSTRUMENT], "1m", _OPEN)
        )
        try:
            await asyncio.sleep(0.05)
            assert not read.done()
            if committed:
                await native.commit()
            else:
                await native.rollback()
            expected = {_INSTRUMENT: inserted[0]["public_id"]} if committed else {}
            assert await read == expected
        finally:
            if not read.done():
                read.cancel()
                await asyncio.gather(read, return_exceptions=True)


@pytest.mark.asyncio
async def test_batch_identities_cancellation_never_reports_uncommitted_absence(
    repository: SQLAlchemyRepository,
) -> None:
    """Cancellation during the writer wait propagates without reporting any window.

    Given: A native insert of the key that is not yet committed.
    When: A window read waiting behind it is cancelled and the insert commits.
    Then: The read raises the cancellation, and a later read finds the commit.
    """
    async with repository.session() as native:
        staged = await repository.insert_missing_candles([_row()], session=native)
        read = asyncio.create_task(
            repository.get_canonical_candle_public_ids([_INSTRUMENT], "1m", _OPEN)
        )
        await asyncio.sleep(0.05)
        assert not read.done()
        read.cancel()
        await native.commit()
        with pytest.raises(asyncio.CancelledError):
            await read
    assert await repository.get_canonical_candle_public_ids([_INSTRUMENT], "1m", _OPEN) == {
        _INSTRUMENT: staged[0]["public_id"]
    }


@pytest.mark.asyncio
async def test_batch_identities_cancellation_in_a_later_chunk_propagates(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancellation raised by a later SQLite chunk propagates with no partial answer.

    Given: A chunk size of one and a caller session whose second chunk is cancelled.
    When: Two instruments' window is read in that session.
    Then: The cancellation propagates after the fence and the first chunk ran.
    """
    monkeypatch.setattr("snapper.data.repository._CANDLE_LOOKUP_CHUNK_SIZE", 1)
    session = AsyncMock(spec=AsyncSession)
    first = MagicMock()
    first.all.return_value = []
    session.execute.side_effect = [MagicMock(), first, asyncio.CancelledError()]
    with pytest.raises(asyncio.CancelledError):
        await repository.get_canonical_candle_public_ids(
            [_INSTRUMENT, _OTHER_INSTRUMENT], "1m", _OPEN, session=cast(AsyncSession, session)
        )
    assert session.execute.await_count == 3


class _CancelledExit:
    """Owned-session stand-in whose transaction exit is cancelled."""

    def __init__(self, session: AsyncMock) -> None:
        """Hold the session the read runs in.

        Args:
            session: Session double answering the read.
        """
        self.session = session

    async def __aenter__(self) -> AsyncMock:
        """Enter the owned transaction.

        Returns:
            The session double.
        """
        return self.session

    async def __aexit__(self, *_exc: object) -> None:
        """Cancel while the owned transaction ends.

        Raises:
            asyncio.CancelledError: Always, as a cancelled commit or close.
        """
        raise asyncio.CancelledError()


@pytest.mark.asyncio
async def test_batch_identities_cancellation_at_transaction_exit_propagates(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancellation while the owned transaction ends propagates instead of answering.

    Given: An owned session whose exit is cancelled after a successful read.
    When: The window is read.
    Then: The cancellation propagates and no answer is returned.
    """
    session = AsyncMock(spec=AsyncSession)
    rows = MagicMock()
    rows.all.return_value = [(_INSTRUMENT, _SESSION)]
    session.execute.side_effect = [MagicMock(), rows]
    monkeypatch.setattr(repository, "session", lambda: _CancelledExit(session))
    with pytest.raises(asyncio.CancelledError):
        await repository.get_canonical_candle_public_ids([_INSTRUMENT], "1m", _OPEN)
    assert session.execute.await_count == 2


@pytest.mark.asyncio
async def test_batch_identities_cancelled_while_holding_the_sqlite_writer_release_it(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A window read cancelled after its fence releases the real SQLite writer lock.

    Given: A window read that has taken the real SQLite writer reservation and is
        stopped right after its fence, and a second writer waiting for that lock.
    When: The read is cancelled.
    Then: The read raises the cancellation, and the waiting writer commits well
        within the 30 s busy timeout, which only a released lock allows.
    """
    fence = SQLAlchemyRepository._prepare_live_candle_write
    fenced = asyncio.Event()
    hold = asyncio.Event()

    async def fence_then_hold(
        repo: SQLAlchemyRepository,
        session: AsyncSession,
        rows: list[CandleUpsertRow],
        *,
        instruments: Iterable[str] | None = None,
    ) -> list[CandleUpsertRow]:
        """Take the real writer fence, then wait while holding it.

        Args:
            repo: Repository under test.
            session: The read's own transaction.
            rows: Rows the fence filters.
            instruments: Optional instrument identities for empty-row identity reads.

        Returns:
            The fenced rows, once released.
        """
        prepared = await fence(repo, session, rows, instruments=instruments)
        fenced.set()
        await hold.wait()
        return prepared

    monkeypatch.setattr(SQLAlchemyRepository, "_prepare_live_candle_write", fence_then_hold)
    read = asyncio.create_task(
        repository.get_canonical_candle_public_ids([_INSTRUMENT], "1m", _OPEN)
    )
    await asyncio.wait_for(fenced.wait(), timeout=5.0)
    monkeypatch.undo()
    writer = asyncio.create_task(repository.insert_missing_candles([_row()]))
    await asyncio.sleep(0.2)
    assert not writer.done()

    read.cancel()
    with pytest.raises(asyncio.CancelledError):
        await read
    inserted = await asyncio.wait_for(writer, timeout=5.0)

    assert len(inserted) == 1
    assert await repository.get_canonical_candle_public_ids([_INSTRUMENT], "1m", _OPEN) == {
        _INSTRUMENT: inserted[0]["public_id"]
    }


@pytest.mark.asyncio
async def test_batch_identities_retain_caller_transaction_ownership(
    repository: SQLAlchemyRepository,
) -> None:
    """A writing caller can read its staged ID through a window read and still roll back.

    Given: A caller transaction that staged a native insert.
    When: The caller reads the window in its own transaction and rolls back.
    Then: The read saw the staged ID, and afterwards the window is empty.
    """
    async with repository.session() as session:
        staged = await repository.insert_missing_candles([_row()], session=session)
        found = await repository.get_canonical_candle_public_ids(
            [_INSTRUMENT], "1m", _OPEN, session=session
        )
        assert found == {_INSTRUMENT: staged[0]["public_id"]}
        await session.rollback()
    assert await repository.get_canonical_candle_public_ids([_INSTRUMENT], "1m", _OPEN) == {}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("instruments", "timeframe", "opening"),
    [
        ([""], "1m", _OPEN),
        ([_INSTRUMENT], "", _OPEN),
        ([_INSTRUMENT], "1m", _OPEN.replace(tzinfo=None)),
    ],
)
async def test_batch_identities_invalid_key_refuses_before_database_work(
    repository: SQLAlchemyRepository, instruments: list[str], timeframe: str, opening: datetime
) -> None:
    """An incomplete or naive window key never acquires a database writer fence.

    Given: An empty instrument, an empty timeframe or a naive opening.
    When: The window read is requested.
    Then: It refuses before any statement is sent.
    """
    session = AsyncMock(spec=AsyncSession)
    with pytest.raises(ValueError):
        await repository.get_canonical_candle_public_ids(
            instruments, timeframe, opening, session=cast(AsyncSession, session)
        )
    session.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_batch_identities_without_instruments_touch_no_database(
    repository: SQLAlchemyRepository,
) -> None:
    """An empty instrument list answers empty without any statement.

    Given: No instruments to read.
    When: The window read is requested.
    Then: It returns an empty mapping and sends nothing.
    """
    session = AsyncMock(spec=AsyncSession)
    assert (
        await repository.get_canonical_candle_public_ids(
            [], "1m", _OPEN, session=cast(AsyncSession, session)
        )
        == {}
    )
    session.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_batch_identities_unsupported_dialect_refuses_without_queries() -> None:
    """A window read cannot fall back to an unreviewed writer protocol.

    Given: An engine outside the reviewed SQLite and PostgreSQL protocols.
    When: The window read is requested.
    Then: It refuses before any statement is sent.
    """
    repo = _UnsupportedDialectRepository("sqlite+aiosqlite:///:memory:")
    session = AsyncMock(spec=AsyncSession)
    try:
        with pytest.raises(NotImplementedError):
            await repo.get_canonical_candle_public_ids(
                [_INSTRUMENT], "1m", _OPEN, session=cast(AsyncSession, session)
            )
        session.execute.assert_not_awaited()
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_batch_identities_postgres_fence_then_jit_off_then_one_bound_array_read() -> None:
    """PostgreSQL waits under the writer protocol, disables JIT and reads one bound array.

    Given: The PostgreSQL protocol over a recorded session.
    When: Two instruments' window is read.
    Then: The fence statements come first, then JIT off, then one read whose
        instrument list is a single bound array, and nothing is committed.
    """
    repo = _PostgresDialectRepository("sqlite+aiosqlite:///:memory:")
    session = AsyncMock(spec=AsyncSession)
    isolation = MagicMock()
    isolation.scalar_one.return_value = "read committed"
    identities = MagicMock()
    identities.all.return_value = [(_INSTRUMENT, _SESSION)]
    session.execute.side_effect = [
        isolation,
        MagicMock(),
        MagicMock(),
        MagicMock(),
        MagicMock(),
        identities,
    ]
    try:
        found = await repo.get_canonical_candle_public_ids(
            [_OTHER_INSTRUMENT, _INSTRUMENT], "1m", _OPEN, session=cast(AsyncSession, session)
        )
        assert found == {_INSTRUMENT: _SESSION}
        statements = [call.args[0] for call in session.execute.await_args_list]
        assert len(statements) == 6
        assert str(statements[0]) == "SHOW transaction_isolation"
        assert "ROW EXCLUSIVE" in str(statements[2])
        assert "pg_advisory_xact_lock_shared(k[1], k[2])" in str(statements[3])
        assert str(statements[4]) == "SET LOCAL jit = off"
        compiled = statements[5].compile(dialect=postgresql.dialect())
        assert "ANY" in str(compiled)
        assert "known_to" not in str(compiled)
        assert compiled.params["candle_instrument_ids"] == [_INSTRUMENT, _OTHER_INSTRUMENT]
        session.commit.assert_not_awaited()
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_native_repair_retains_nulls_and_never_mutates_any_history(
    repository: SQLAlchemyRepository,
) -> None:
    """Preserve exact native payloads and all existing knowledge versions.

    Given current and closed candles plus an absent archive minute,
    When native repair runs in dry-run and write modes twice,
    Then only the absent minute is inserted at actual load time with null VWAP.
    """
    current, closed, absent = _row(), _row(1), _row(2)
    closed["known_to"] = _ACQUIRED + timedelta(days=1)
    async with repository.session() as session:
        session.add_all([Candle(**current), Candle(**closed)])
        await session.commit()
    before = await _stored(repository)
    candidates = [current, closed | {"known_to": KNOWN_TO_MAX}, absent | {"vwap": None}]
    since = datetime.now(UTC)
    preview = await repository.insert_missing_native_candles(candidates, dry_run=True)
    assert [row["open_at"] for row in preview] == [absent["open_at"]]
    assert await _stored(repository) == before
    inserted = await repository.insert_missing_native_candles(candidates)
    assert len(inserted) == 1
    assert inserted[0]["vwap"] is None
    assert inserted[0]["trades"] == 7
    assert inserted[0]["timestamp"] >= since
    assert (await _stored(repository))[:2] == before
    assert await repository.insert_missing_native_candles(candidates) == []
    assert candidates[2]["timestamp"] == _ACQUIRED
    futures = _row(3) | {"vwap": None, "trades": None}
    assert len(await repository.insert_missing_native_candles([futures])) == 1


@pytest.mark.asyncio
async def test_native_repair_rejects_unsafe_batches_and_current_minutes(
    repository: SQLAlchemyRepository,
) -> None:
    """Keep malformed repair batches outside a write transaction.

    Given empty, oversized, still-open-minute and numerically invalid batches,
    When native repair validates them,
    Then empty is a no-op and all unsafe batches raise without inserting.

    The open candle starts at the next UTC minute, so it cannot close during the
    test even if the wall clock rolls over before the repository stamps it.
    """
    assert await repository.insert_missing_native_candles([]) == []
    with pytest.raises(ValueError, match="100"):
        await repository.insert_missing_native_candles([_row()] * 101)
    next_minute = datetime.now(UTC).replace(second=0, microsecond=0) + timedelta(minutes=1)
    current = _row() | {"open_at": next_minute}
    for row in [
        current,
        _row() | {"vwap": float("nan")},
        _row() | {"trades": 1.5},
        _row() | {"trades": 2147483648},
    ]:
        with pytest.raises(ValueError):
            await repository.insert_missing_native_candles([cast(CandleUpsertRow, row)])
    assert await _stored(repository) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("identity", [("DOGE-USD", "XDGUSD"), ("BTC-USD", "XXBTZUSD")])
async def test_archive_alias_join_excludes_active_bitnomial_relays(
    repository: SQLAlchemyRepository,
    identity: tuple[str, str],
) -> None:
    """Require actual active Kraken REST aliases instead of shared underlying currencies.

    Given a REST-mapped spot symbol and an active BTC-USD-BTNL relay without a REST alias,
    When archive pairs are resolved against SQLite metadata,
    Then only the spot instrument receives the direct or normalized pair identity.
    """
    native, alias = identity
    symbol_id = "00000000-0000-4000-8000-000000000901"
    relay_id = "00000000-0000-4000-8000-000000000902"
    common = {"timestamp": _ACQUIRED, "session_id": _SESSION, "sequence_id": 1}
    async with repository.session() as session:
        for public_id, name in [(symbol_id, native), (relay_id, "BTC-USD-BTNL")]:
            session.add(
                Symbol(
                    public_id=public_id,
                    native_symbol=name,
                    base="BTC",
                    quote="USD",
                    created_at=_ACQUIRED,
                    **common,
                )
            )
            session.add(
                Instrument(
                    public_id=_INSTRUMENT if public_id == symbol_id else _SESSION,
                    symbol_public_id=public_id,
                    exchange="kraken",
                    **common,
                )
            )
        session.add(
            SymbolAlias(
                symbol_public_id=symbol_id,
                exchange="kraken",
                channel="rest",
                exchange_symbol=alias,
                created_at=_ACQUIRED,
                **common,
            )
        )
        session.add(
            SymbolAlias(
                symbol_public_id=relay_id,
                exchange="kraken",
                channel="ws",
                exchange_symbol="BTC/USD-BTNL",
                created_at=_ACQUIRED,
                **common,
            )
        )
        await session.commit()
    pair = "XDGUSD" if native == "DOGE-USD" else "XBTUSD"
    assert await archive_instruments(repository, {pair}) == {pair: (native, _INSTRUMENT)}


@pytest.mark.asyncio
async def test_repair_lock_modes_do_not_change_existing_reconciliation_modes(
    repository: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Use nonblocking writer participation only for the closed insert-only repair paths.

    Given native repair, insert-only synthesis and both existing reconciliation methods,
    When their transactions begin,
    Then only the repair paths request ROW EXCLUSIVE while the existing fences stay stronger.
    """
    begin = AsyncMock(wraps=repository._begin_candle_reconciliation_write)
    monkeypatch.setattr(repository, "_begin_candle_reconciliation_write", begin)
    await repository.insert_missing_native_candles([_row()])
    synthesized = _row() | {"timeframe": "5m", "source": "synthesized"}
    await repository.insert_missing_synthesized_candles([synthesized])
    await repository.insert_missing_candles([_row(1)])
    await repository.upsert_historical_synthesized_candles([synthesized])
    assert [
        call.kwargs.get("lock_mode", "SHARE ROW EXCLUSIVE") for call in begin.await_args_list
    ] == [
        "ROW EXCLUSIVE",
        "ROW EXCLUSIVE",
        "SHARE ROW EXCLUSIVE",
        "SHARE ROW EXCLUSIVE",
    ]


@pytest.mark.parametrize(
    ("timeframe", "source", "venue_bars", "seconds"),
    [
        ("1m", "native", False, 60),
        ("1h", "native", True, 3600),
        ("1m", "native", True, 60),
        ("1h", "synthesized", False, 3600),
        ("1h", "synthesized", True, 3600),
    ],
)
def test_reconciled_candle_seconds_accepts_repair_venue_bars(
    timeframe: str,
    source: Literal["native", "synthesized"],
    venue_bars: bool,
    seconds: int,
) -> None:
    """Allow higher native bars only for the bounded repair path.

    Given a timeframe, source and repair mode,
    When the reconciliation size is resolved,
    Then it matches the bar.
    """
    assert (
        SQLAlchemyRepository._reconciled_candle_seconds(timeframe, source, venue_bars=venue_bars)
        == seconds
    )


def test_reconciled_candle_seconds_keeps_live_native_on_minutes() -> None:
    """Keep live catchup restricted to one-minute native candles.

    Given a higher native bar outside the repair path,
    When the reconciliation size is resolved,
    Then it is rejected.
    """
    with pytest.raises(ValueError, match="not supported"):
        SQLAlchemyRepository._reconciled_candle_seconds("1h", "native")


def test_reconciled_candle_seconds_keeps_synthesis_above_minutes() -> None:
    """Refuse synthesized minutes on the repair path as well.

    Given a one-minute synthesized candidate during a repair,
    When the reconciliation size is resolved,
    Then it is rejected.
    """
    with pytest.raises(ValueError, match="not supported"):
        SQLAlchemyRepository._reconciled_candle_seconds("1m", "synthesized", venue_bars=True)


@pytest.mark.asyncio
async def test_preflight_empty_and_invalid_suffix_never_open_a_session(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Read-only admission validates the entire native batch before any database access."""
    session = MagicMock(side_effect=AssertionError("unexpected database access"))
    monkeypatch.setattr(repository, "session", session)
    assert await repository.filter_missing_candles([]) == []
    with pytest.raises(ValueError, match="duplicate natural keys"):
        await repository.filter_missing_candles([_row(offset) for offset in range(100)] + [_row()])
    with pytest.raises(ValueError, match="720"):
        await repository.filter_missing_candles([_row(offset) for offset in range(721)])
    session.assert_not_called()


@pytest.mark.asyncio
async def test_multi_day_missing_insert_and_replay_respects_inclusive_open_at_bounds(
    repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Given multi-day and multi-instrument candles spanning boundary timestamps, when inserting missing candles and replaying the batch, then only missing keys are inserted once and replays skip the write fence."""
    outside_before = _row(-60)
    min_existing = _row(0)
    gap_mid = _row(60)
    max_existing = _row(1440)
    outside_after = _row(2880)
    other_instrument_gap = _row(1440)
    other_instrument_gap["instrument_public_id"] = _OTHER_INSTRUMENT
    await repository.upsert_candles([outside_before, min_existing, max_existing, outside_after])

    inserted = await repository.insert_missing_candles(
        [min_existing, gap_mid, max_existing, other_instrument_gap]
    )
    assert len(inserted) == 2

    def fail_on_fence(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("unexpected writer fence on empty preflight replay")

    monkeypatch.setattr(repository, "_begin_candle_reconciliation_write", fail_on_fence)
    replayed = await repository.insert_missing_candles(
        [min_existing, gap_mid, max_existing, other_instrument_gap]
    )
    assert replayed == []

    async with repository.session() as session:
        active_keys = list(
            (
                await session.execute(
                    select(Candle.instrument_public_id, Candle.timeframe, Candle.open_at).where(
                        Candle.known_to == KNOWN_TO_MAX
                    )
                )
            ).all()
        )
    assert sorted(tuple(key) for key in active_keys) == sorted(
        [
            (_INSTRUMENT, "1m", outside_before["open_at"]),
            (_INSTRUMENT, "1m", min_existing["open_at"]),
            (_INSTRUMENT, "1m", gap_mid["open_at"]),
            (_INSTRUMENT, "1m", max_existing["open_at"]),
            (_INSTRUMENT, "1m", outside_after["open_at"]),
            (_OTHER_INSTRUMENT, "1m", other_instrument_gap["open_at"]),
        ]
    )

    live_batch_second = _row(1500)
    live_batch_second["instrument_public_id"] = _OTHER_INSTRUMENT
    await repository.upsert_candles([min_existing, live_batch_second])
    async with repository.session() as session:
        updated_keys = list(
            (
                await session.execute(
                    select(Candle.instrument_public_id, Candle.open_at).where(
                        Candle.known_to == KNOWN_TO_MAX
                    )
                )
            ).all()
        )
    assert (_OTHER_INSTRUMENT, live_batch_second["open_at"]) in {tuple(key) for key in updated_keys}


def test_instant_span_orders_aware_values_by_instant_across_dst_fall_back() -> None:
    """Bounds derived from a DST-ambiguous batch must cover every key instant.

    Given: Two aware ``open_at`` values sharing one America/New_York tzinfo across the fall-back hour.
    When: The batch span is computed for an inclusive ``BETWEEN`` bound.
    Then: The span runs from the earlier UTC instant to the later one, not by wall time.
    """
    new_york = ZoneInfo("America/New_York")
    first_pass = datetime(2026, 11, 1, 1, 50, tzinfo=new_york, fold=0)
    second_pass = datetime(2026, 11, 1, 1, 10, tzinfo=new_york, fold=1)
    assert min(first_pass, second_pass) == second_pass

    earliest, latest = repository_module._instant_span([second_pass, first_pass])

    assert earliest == datetime(2026, 11, 1, 5, 50, tzinfo=UTC)
    assert latest == datetime(2026, 11, 1, 6, 10, tzinfo=UTC)
    assert earliest <= first_pass.astimezone(UTC) <= latest
    assert earliest <= second_pass.astimezone(UTC) <= latest


def test_instant_span_compares_naive_values_as_given() -> None:
    """Naive SQLite ``open_at`` values keep their plain ordering.

    Given: Two naive ``open_at`` values.
    When: The batch span is computed.
    Then: The earlier and later values are returned unchanged.
    """
    earlier = datetime(2026, 11, 1, 5, 0)
    later = datetime(2026, 11, 1, 6, 0)

    assert repository_module._instant_span([later, earlier]) == (earlier, later)
