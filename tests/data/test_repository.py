"""Tests for Repository pattern implementations."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Generator
from collections.abc import Iterator
from collections.abc import Sequence
from contextlib import AbstractAsyncContextManager
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from types import TracebackType
from typing import Any
from typing import NamedTuple
from typing import Unpack
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import Mock
from unittest.mock import patch

import aiosqlite
import pytest
from sqlalchemy import Select
from sqlalchemy import event as _sa_event
from sqlalchemy import func
from sqlalchemy import select as _sa_select
from sqlalchemy import text
from sqlalchemy import update as sqlalchemy_update
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import async_sessionmaker

import snapper.data.repository
import snapper.data.repository as repo
import snapper.data.repository as repository
from snapper.application.portfolio.fill_booking import PROJECTION_CALC_VERSION
from snapper.application.trade.command_request import order_request_from_command
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_order_risk import LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT
from snapper.core.partitioning import ShardOwnership
from snapper.core.partitioning import ShardOwnershipError
from snapper.core.types import AllExchange
from snapper.core.types import ExchangeEnum
from snapper.data import repository as repo_module
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import ExecutionPlan
from snapper.data.models import ExecutionPlanCheckpoint
from snapper.data.models import ExecutionPlanDecisionOutbox
from snapper.data.models import InstrumentOrderCapability
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import MarketSnapshot
from snapper.data.models import Position
from snapper.data.models import PositionCycle
from snapper.data.models import Setting
from snapper.data.models import Signal
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.models import Tick
from snapper.data.models import Trade
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueFeeSchedule
from snapper.data.models import Wallet
from snapper.data.protective_plan_recovery import PROTECTIVE_DISPATCH_EXPIRED
from snapper.data.protective_plan_recovery import load_protective_retry_source
from snapper.data.protective_plan_recovery import release_refused_protective_reservation
from snapper.data.repository import DatabaseRepository
from snapper.data.repository import InstrumentSpecInput
from snapper.data.repository import OrderIdentityScope
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import dispose_repositories
from snapper.data.repository import get_repository
from snapper.data.repository import venue_event_fill_identity
from snapper.data.repository import where_active
from snapper.data.repository import where_active_now
from snapper.data.repository_types import AccrualLedgerInsertRow
from snapper.data.repository_types import CandleRow
from snapper.data.repository_types import CandleUpsertRow
from snapper.data.repository_types import CandleWindowQuery
from snapper.data.repository_types import ExecutionInsertRow
from snapper.data.repository_types import ExecutionPlanInsertRow
from snapper.data.repository_types import ExecutionPlanRow
from snapper.data.repository_types import FundingRateInsertRow
from snapper.data.repository_types import MarketSnapshotRow
from snapper.data.repository_types import OrderInsertRow
from snapper.data.repository_types import RepairSourceVersion
from snapper.data.repository_types import ShadowCandleUpsertRow
from snapper.data.repository_types import SpotAssetPrecisionEvidenceRow
from snapper.data.repository_types import SpotAssetPrecisionEvidenceUpsertRow
from snapper.data.repository_types import TickRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.data.repository_types import TradeCommandRow
from snapper.data.repository_types import TradeRow
from snapper.data.repository_types import TradeUpsertRow
from snapper.data.repository_types import VenueEventInsertRow
from snapper.data.repository_types import protective_plan_cancel_child
from snapper.infrastructure.symbols.functions import resolve_symbol_public_id
from tests.helpers.order_resolution import skip_resolution_admission


class _DummyAsyncSession:
    def __init__(self, fail_on: int = 0) -> None:
        self.fail_on = fail_on
        self.calls = 0
        self.rollback_called = False
        self.commit_called = False
        self.savepoint_rollbacks = 0

    async def __aenter__(self) -> _DummyAsyncSession:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        return False

    def begin_nested(self) -> _DummyAsyncSavepoint:
        return _DummyAsyncSavepoint(self)

    async def execute(self, stmt: Any, params: Any | None = None) -> Any:
        self.calls += 1
        if self.fail_on and self.calls == self.fail_on:
            raise IntegrityError("stmt", {}, Exception("fail"))
        return SimpleNamespace(rowcount=1)

    async def commit(self) -> None:
        self.commit_called = True

    async def rollback(self) -> None:
        self.rollback_called = True

    async def flush(self) -> None:
        return None


class _DummyAsyncSavepoint:
    def __init__(self, parent: _DummyAsyncSession) -> None:
        self._parent = parent

    async def __aenter__(self) -> _DummyAsyncSavepoint:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        if exc_type is not None:
            self._parent.savepoint_rollbacks += 1
        return False


def _patch_begin_nested(mock_session: AsyncMock) -> None:
    """Configure begin_nested on an AsyncMock session as a sync call returning async CM."""
    mock_session.begin_nested = Mock(return_value=AsyncMock())


@asynccontextmanager
async def _session_factory(session: _DummyAsyncSession) -> AsyncIterator[_DummyAsyncSession]:
    yield session


def _make_repo(session_factory: Callable[[], Any], dialect: str = "other") -> SQLAlchemyRepository:
    repo = SQLAlchemyRepository.__new__(SQLAlchemyRepository)
    repo.db_url = "test"
    repo.engine = cast(
        AsyncEngine,
        SimpleNamespace(url=SimpleNamespace(get_dialect=lambda: SimpleNamespace(name=dialect))),
    )
    repo.session_factory = cast(async_sessionmaker[AsyncSession], session_factory)
    return repo


async def _iter_stream_records(rows: list[SimpleNamespace]) -> AsyncIterator[SimpleNamespace]:
    for row in rows:
        yield row


class _StreamingSession:
    def __init__(self, rows: list[SimpleNamespace]) -> None:
        self.rows = rows
        self.streamed_statements: list[object] = []
        self.rollback_called = False

    async def stream(self, stmt: object) -> AsyncIterator[SimpleNamespace]:
        self.streamed_statements.append(stmt)
        return _iter_stream_records(self.rows)

    async def rollback(self) -> None:
        self.rollback_called = True

    async def flush(self) -> None:
        return None


@asynccontextmanager
async def _streaming_session_factory(
    session: _StreamingSession,
) -> AsyncIterator[_StreamingSession]:
    yield session


def _make_streaming_repo(
    rows: list[SimpleNamespace],
) -> tuple[SQLAlchemyRepository, _StreamingSession]:
    session = _StreamingSession(rows)
    repo = _make_repo(lambda: _streaming_session_factory(session))
    return repo, session


def _stream_sql(session: _StreamingSession) -> str:
    stmt = cast(Select[tuple[object, ...]], session.streamed_statements[0])
    return " ".join(str(stmt).split())


@pytest.mark.asyncio
async def test_session_rolls_back_on_exception() -> None:
    """Test session rolls back on exception.

    Given: A session context manager,
    When: Exception is raised inside session,
    Then: Session rollback is called.
    """
    session = _DummyAsyncSession()
    repo = _make_repo(lambda: _session_factory(session))
    session_context = repo.session()
    with pytest.raises(ValueError):
        async with session_context:
            raise ValueError("boom")
    assert session.rollback_called is True


@pytest.mark.asyncio
async def test_session_skips_generator_exit_without_rollback() -> None:
    """Test session skips rollback on GeneratorExit.

    Given: A session context manager,
    When: GeneratorExit is raised,
    Then: Session rollback is not called.
    """
    session = _DummyAsyncSession()
    repo = _make_repo(lambda: _session_factory(session))
    async with repo.session():
        raise GeneratorExit
    assert session.rollback_called is False


@pytest.mark.asyncio
async def test_session_direct_async_session_skips_generator_exit_without_rollback() -> None:
    """Test direct AsyncSession branch skips rollback on GeneratorExit.

    Given: A repository whose session factory returns AsyncSession directly,
    When: GeneratorExit is raised inside the session context,
    Then: Rollback is skipped and the session is still closed.
    """
    session = MagicMock(spec=AsyncSession)
    session.rollback = AsyncMock()
    session.close = AsyncMock()
    repo = _make_repo(lambda: cast(AsyncSession, session))

    async with repo.session():
        raise GeneratorExit

    session.rollback.assert_not_awaited()
    session.close.assert_awaited_once()


class _DummyInsert:
    def __init__(self) -> None:
        self.values_kwargs: dict[str, Any] | None = None

    def values(self, **kwargs: Any) -> _DummyInsert:
        self.values_kwargs = kwargs
        return self


@pytest.mark.asyncio
async def test_upsert_candles_closes_old_and_inserts_new(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test upsert_candles closes old row and inserts new (SCD Type 2).

    Given: Session where SELECT returns an existing candle,
    When: upsert_candles is called,
    Then: Old row is closed (known_to set) and new row is added.
    """
    ts = datetime(2024, 1, 1, tzinfo=UTC)
    existing_candle = SimpleNamespace(
        id=42,
        public_id="existing-uuid",
        instrument_public_id="00000000-0000-4000-8000-0000000f0004",
        timeframe="1m",
        open_at=ts,
        timestamp=ts,
        known_to=KNOWN_TO_MAX,
        open=90.0,
        high=91.0,
        low=89.0,
        close=90.5,
        volume=900.0,
        vwap=None,
        trades=9,
    )
    call_count = 0
    added_objects: list[Any] = []

    async def _execute(stmt: Any) -> Any:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: [existing_candle]))
        return SimpleNamespace(rowcount=1)

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = lambda obj: added_objects.append(obj)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    rows = [
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0004",
            "open_at": ts,
            "timestamp": ts,
            "timeframe": "1m",
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.5,
            "volume": 1000.0,
            "vwap": None,
            "trades": 10,
            "session_id": "test-session",
            "sequence_id": 1,
        },
    ]
    inserted = await repo.upsert_candles(rows)
    assert inserted == 1
    assert session.commit_called is True
    assert len(added_objects) == 1
    assert rows[0]["public_id"] == "existing-uuid"


@pytest.mark.asyncio
async def test_upsert_trades_other_dialect_skips_duplicates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test upsert_trades skips duplicates in other dialects.

    Given: Session that fails on second execute,
    When: upsert_trades is called with two rows,
    Then: Returns 1 and savepoint rolled back for failed row.
    """
    session = _DummyAsyncSession(fail_on=2)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    monkeypatch.setattr(repository, "insert", lambda table: _DummyInsert())
    base_ts = datetime(2024, 1, 1, tzinfo=UTC)
    rows: list[TradeUpsertRow] = [
        {
            "trade_id": "t1",
            "timestamp": base_ts,
            "executed_at": base_ts,
        },
        {
            "trade_id": "t2",
            "timestamp": base_ts + timedelta(seconds=1),
            "executed_at": base_ts + timedelta(seconds=1),
        },
    ]
    inserted = await repo.upsert_trades(rows)
    assert inserted == 1
    assert session.savepoint_rollbacks == 1
    assert session.commit_called is True


@pytest.mark.asyncio
async def test_upsert_candles_inserts_new_when_no_existing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify upsert_candles inserts new rows when no existing match.

    Given: Session where SELECT returns None (no active candle),
    When: upsert_candles is called,
    Then: New row is added via session.add and count is 1.
    """
    ts = datetime(2024, 1, 1, tzinfo=UTC)
    added_objects: list[Any] = []

    async def _execute(stmt: Any) -> Any:
        return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: []))

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = lambda obj: added_objects.append(obj)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    rows = [
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0004",
            "open_at": ts,
            "timestamp": ts,
            "timeframe": "1m",
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.5,
            "volume": 1000.0,
            "vwap": None,
            "trades": 10,
            "session_id": "test-session",
            "sequence_id": 1,
        },
    ]
    inserted = await repo.upsert_candles(rows)
    assert inserted == 1
    assert session.commit_called is True
    assert len(added_objects) == 1


@pytest.mark.asyncio
async def test_upsert_candles_preserves_caller_supplied_public_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify upsert_candles preserves a caller-supplied public_id.

    Given: A row that already contains a 'public_id' key and no existing match,
    When: upsert_candles is called,
    Then: The existing public_id is passed through, not overwritten.
    """
    ts = datetime(2024, 1, 1, tzinfo=UTC)
    added_objects: list[Any] = []

    async def _execute(stmt: Any) -> Any:
        return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: []))

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = lambda obj: added_objects.append(obj)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    rows = [
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0004",
            "open_at": ts,
            "timestamp": ts,
            "timeframe": "1m",
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.5,
            "volume": 1000.0,
            "vwap": None,
            "trades": 10,
            "public_id": "my-custom-uuid",
        },
    ]
    await repo.upsert_candles(rows)
    assert rows[0]["public_id"] == "my-custom-uuid"


@pytest.mark.asyncio
async def test_upsert_candles_preserves_caller_supplied_known_to(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify upsert_candles preserves a caller-supplied known_to.

    Given: A row that already contains a 'known_to' key,
    When: upsert_candles is called,
    Then: The existing known_to is passed through, not overwritten.
    """
    ts = datetime(2024, 1, 1, tzinfo=UTC)
    added_objects: list[Any] = []

    async def _execute(stmt: Any) -> Any:
        return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: []))

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = lambda obj: added_objects.append(obj)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    rows = [
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0004",
            "open_at": ts,
            "timestamp": ts,
            "timeframe": "1m",
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.5,
            "volume": 1000.0,
            "vwap": None,
            "trades": 10,
            "known_to": KNOWN_TO_MAX,
        },
    ]
    await repo.upsert_candles(rows)
    assert rows[0]["known_to"] == KNOWN_TO_MAX


@pytest.mark.asyncio
async def test_upsert_candles_requires_caller_timestamp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify upsert_candles uses caller-supplied timestamp.

    Given: A row with an explicit 'timestamp' key,
    When: upsert_candles is called,
    Then: The row keeps the caller-supplied timestamp.
    """
    added_objects: list[Any] = []

    async def _execute(stmt: Any) -> Any:
        return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: []))

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = lambda obj: added_objects.append(obj)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    fixed_time = datetime(2024, 1, 1, tzinfo=UTC)
    rows = [
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0004",
            "open_at": datetime(2024, 1, 1, tzinfo=UTC),
            "timeframe": "1m",
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.5,
            "volume": 1000.0,
            "vwap": None,
            "trades": 10,
            "session_id": "test-session",
            "sequence_id": 1,
            "timestamp": fixed_time,
        },
    ]
    await repo.upsert_candles(rows)
    assert rows[0]["timestamp"] == fixed_time


@pytest.mark.asyncio
async def test_upsert_candles_duplicate_keys_use_sequential_path() -> None:
    """Verify duplicate natural keys keep the sequential SCD2 path.

    Given: Two rows in one batch with the same candle natural key,
    When: upsert_candles is called,
    Then: The batch lookup is skipped and each row runs sequential SCD2.
    """
    ts = datetime(2024, 1, 1, tzinfo=UTC)
    existing_candle = SimpleNamespace(
        id=42,
        public_id="existing-uuid",
        open=90.0,
        high=91.0,
        low=89.0,
        close=90.5,
        volume=900.0,
        vwap=None,
        trades=9,
    )
    call_count = 0
    added_objects: list[object] = []

    async def _execute(stmt: object) -> object:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: existing_candle))
        if call_count == 2:
            return SimpleNamespace(rowcount=1)
        return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: None))

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = lambda obj: added_objects.append(obj)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    rows = [
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0004",
            "open_at": ts,
            "timestamp": ts,
            "timeframe": "1m",
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.5,
            "volume": 1000.0,
            "vwap": None,
            "trades": 10,
            "session_id": "test-session",
            "sequence_id": 1,
        },
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0004",
            "open_at": ts,
            "timestamp": ts,
            "timeframe": "1m",
            "open": 101.0,
            "high": 102.0,
            "low": 100.0,
            "close": 101.5,
            "volume": 1200.0,
            "vwap": None,
            "trades": 12,
            "session_id": "test-session",
            "sequence_id": 2,
        },
    ]

    inserted = await repo.upsert_candles(rows)

    assert inserted == 2
    assert session.commit_called is True
    assert len(added_objects) == 2
    assert call_count == 3
    assert rows[0]["public_id"] == "existing-uuid"


@pytest.mark.asyncio
async def test_upsert_candles_with_caller_session_defers_commit() -> None:
    """Verify caller-managed candle upserts use the supplied session only.

    Given: A caller-owned session and a mixed batch of unique and duplicate keys,
    When: upsert_candles is called with that session,
    Then: Unique rows use the batch path, duplicate rows use the sequential path,
        and no repository-owned commit occurs.
    """
    ts = datetime(2024, 1, 1, tzinfo=UTC)
    existing_candle = SimpleNamespace(
        id=42,
        public_id="existing-uuid",
        instrument_public_id="00000000-0000-4000-8000-0000000f0007",
        timeframe="1m",
        open_at=ts,
        timestamp=ts,
        known_to=KNOWN_TO_MAX,
        open=90.0,
        high=91.0,
        low=89.0,
        close=90.5,
        volume=900.0,
        vwap=None,
        trades=9,
    )
    call_count = 0
    added_objects: list[object] = []

    async def _execute(stmt: object) -> object:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: []))
        if call_count == 2:
            return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: existing_candle))
        if call_count == 3:
            return SimpleNamespace(rowcount=1)
        return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: None))

    def _add(obj: object) -> None:
        added_objects.append(obj)

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = _add
    repo = _make_repo(lambda: _session_factory(_DummyAsyncSession()), dialect="custom")
    rows: list[CandleUpsertRow] = [
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0008",
            "open_at": ts,
            "timestamp": ts,
            "timeframe": "1m",
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.5,
            "volume": 1000.0,
            "vwap": None,
            "trades": 10,
            "session_id": "test-session",
            "sequence_id": 1,
        },
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0007",
            "open_at": ts,
            "timestamp": ts,
            "timeframe": "1m",
            "open": 101.0,
            "high": 102.0,
            "low": 100.0,
            "close": 101.5,
            "volume": 1200.0,
            "vwap": None,
            "trades": 12,
            "session_id": "test-session",
            "sequence_id": 2,
        },
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0007",
            "open_at": ts,
            "timestamp": ts + timedelta(minutes=1),
            "timeframe": "1m",
            "open": 102.0,
            "high": 103.0,
            "low": 101.0,
            "close": 102.5,
            "volume": 1300.0,
            "vwap": None,
            "trades": 13,
            "session_id": "test-session",
            "sequence_id": 3,
        },
    ]

    inserted = await repo.upsert_candles(rows, session=cast(AsyncSession, session))

    assert inserted == 3
    assert session.commit_called is False
    assert len(added_objects) == 3
    assert call_count == 4
    assert rows[1]["public_id"] == "existing-uuid"


@pytest.mark.asyncio
async def test_load_existing_candles_filters_timestamp_window() -> None:
    """Verify broad batch lookup candidates are filtered per row timestamp.

    Given: A candidate candle with the same natural key but a future timestamp,
    When: batch existing candles are loaded,
    Then: The candidate is ignored for the earlier upsert row.
    """
    ts = datetime(2024, 1, 1, tzinfo=UTC)
    candidate = SimpleNamespace(
        id=42,
        public_id="future-uuid",
        instrument_public_id="00000000-0000-4000-8000-0000000f0004",
        timeframe="1m",
        open_at=ts,
        timestamp=datetime(2024, 1, 2, tzinfo=UTC),
        known_to=KNOWN_TO_MAX,
    )

    async def _execute(stmt: object) -> object:
        return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: [candidate]))

    session = _DummyAsyncSession()
    session.execute = _execute
    rows = [
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0004",
            "open_at": ts,
            "timestamp": ts,
            "timeframe": "1m",
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.5,
            "volume": 1000.0,
            "vwap": None,
            "trades": 10,
            "session_id": "test-session",
            "sequence_id": 1,
        },
    ]

    existing = await SQLAlchemyRepository._load_existing_candles_for_rows(
        cast(AsyncSession, session),
        rows,
    )

    assert existing == {}


@pytest.mark.asyncio
async def test_load_existing_candles_chunks_large_lookup() -> None:
    """Verify batch candle lookup chunks natural keys below SQL parameter limits.

    Given: More than one lookup chunk worth of unique candle rows,
    When: existing candles are loaded,
    Then: Multiple SELECTs are executed and no row is matched.
    """
    ts = datetime(2024, 1, 1, tzinfo=UTC)
    call_count = 0

    async def _execute(stmt: object) -> object:
        nonlocal call_count
        call_count += 1
        return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: []))

    session = _DummyAsyncSession()
    session.execute = _execute
    rows: list[CandleUpsertRow] = [
        {
            "instrument_public_id": f"fake-inst-{index}",
            "open_at": ts,
            "timestamp": ts,
            "timeframe": "1m",
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.5,
            "volume": 1000.0,
            "vwap": None,
            "trades": 10,
            "session_id": "test-session",
            "sequence_id": index,
        }
        for index in range(301)
    ]

    existing = await SQLAlchemyRepository._load_existing_candles_for_rows(
        cast(AsyncSession, session),
        rows,
    )

    assert existing == {}
    assert call_count == 2


def _candle_match_row(**overrides: Any) -> CandleUpsertRow:
    """Build a candle upsert row with stable business defaults for guard tests."""
    base: dict[str, Any] = {
        "instrument_public_id": "00000000-0000-4000-8000-0000000f0004",
        "open_at": datetime(2024, 1, 1, tzinfo=UTC),
        "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
        "timeframe": "1m",
        "open": 100.0,
        "high": 101.0,
        "low": 99.0,
        "close": 100.5,
        "volume": 1000.0,
        "vwap": 100.25,
        "trades": 10,
        "source": "native",
        "complete": True,
        "session_id": "test-session",
        "sequence_id": 1,
    }
    base.update(overrides)
    return cast(CandleUpsertRow, base)


def test_candle_row_matches_returns_true_when_all_business_columns_equal() -> None:
    """Verify the idempotency guard matches when every business column is equal.

    Given: An existing candle whose business columns equal the incoming row,
    When: _candle_row_matches is called,
    Then: It returns True so the SCD2 close+insert is skipped.
    """
    row = _candle_match_row()
    existing = SimpleNamespace(
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1000.0,
        vwap=100.25,
        trades=10,
        source="native",
        complete=True,
        price_basis=None,
    )

    assert SQLAlchemyRepository._candle_row_matches(cast(Any, existing), row) is True


@pytest.mark.parametrize(
    ("column", "changed"),
    [
        ("open", 100.1),
        ("high", 101.1),
        ("low", 98.9),
        ("close", 100.6),
        ("volume", 1000.1),
        ("vwap", 100.3),
        ("trades", 11),
        ("source", "synthesized"),
        ("complete", False),
        ("price_basis", "quote_mid"),
    ],
)
def test_candle_row_matches_returns_false_when_any_business_column_differs(
    column: str, changed: float | str | bool
) -> None:
    """Verify the guard rejects a match when any single business column differs.

    Given: An existing candle differing from the incoming row in one column
        (OHLCV/vwap/trades OR the provenance source/complete/price_basis),
    When: _candle_row_matches is called,
    Then: It returns False so a real correction (incl. a provenance change such
        as a synthesized re-roll, a completeness flip, or a re-mark that changes
        only which price the numbers were derived from) still creates a new
        version.
    """
    row = _candle_match_row()
    existing_values: dict[str, Any] = {
        "open": 100.0,
        "high": 101.0,
        "low": 99.0,
        "close": 100.5,
        "volume": 1000.0,
        "vwap": 100.25,
        "trades": 10,
        "source": "native",
        "complete": True,
        "price_basis": None,
    }
    existing_values[column] = changed
    existing = SimpleNamespace(**existing_values)

    assert SQLAlchemyRepository._candle_row_matches(cast(Any, existing), row) is False


def test_candle_row_matches_handles_none_vwap() -> None:
    """Verify the guard treats matching None vwap as equal.

    Given: An existing candle and row that both carry vwap=None,
    When: _candle_row_matches is called,
    Then: It returns True.
    """
    row = _candle_match_row(vwap=None)
    existing = SimpleNamespace(
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1000.0,
        vwap=None,
        trades=10,
        source="native",
        complete=True,
        price_basis=None,
    )

    assert SQLAlchemyRepository._candle_row_matches(cast(Any, existing), row) is True


@pytest.mark.asyncio
async def test_upsert_candles_skips_identical_batch_row() -> None:
    """Verify the batch path no-ops when the active version is identical.

    Given: A unique-key row whose business values equal the existing version,
    When: upsert_candles runs the batch path,
    Then: No close-update runs, nothing is added, and the count is zero.
    """
    ts = datetime(2024, 1, 1, tzinfo=UTC)
    existing_candle = SimpleNamespace(
        id=42,
        public_id="existing-uuid",
        instrument_public_id="00000000-0000-4000-8000-0000000f0004",
        timeframe="1m",
        open_at=ts,
        timestamp=ts,
        known_to=KNOWN_TO_MAX,
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1000.0,
        vwap=100.25,
        trades=10,
        source="native",
        complete=True,
        price_basis=None,
    )
    execute_calls = 0
    added_objects: list[Any] = []

    async def _execute(stmt: Any) -> Any:
        nonlocal execute_calls
        execute_calls += 1
        return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: [existing_candle]))

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = lambda obj: added_objects.append(obj)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    rows: list[CandleUpsertRow] = [_candle_match_row()]

    inserted = await repo.upsert_candles(rows)

    assert inserted == 0
    assert execute_calls == 1
    assert added_objects == []
    assert session.commit_called is True


@pytest.mark.asyncio
async def test_upsert_candles_skips_identical_sequential_row() -> None:
    """Verify the sequential path no-ops when the active version is identical.

    Given: Duplicate-key rows where the matched version equals the incoming row,
    When: upsert_candles runs the sequential path for the matched row,
    Then: No close-update runs for it and it is not counted.
    """
    existing_candle = SimpleNamespace(
        id=42,
        public_id="existing-uuid",
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1000.0,
        vwap=100.25,
        trades=10,
        source="native",
        complete=True,
        price_basis=None,
    )
    call_count = 0
    added_objects: list[Any] = []

    async def _execute(stmt: Any) -> Any:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: existing_candle))
        return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: None))

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = lambda obj: added_objects.append(obj)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    rows: list[CandleUpsertRow] = [
        _candle_match_row(sequence_id=1),
        _candle_match_row(sequence_id=2),
    ]

    inserted = await repo.upsert_candles(rows)

    assert inserted == 1
    assert call_count == 2
    assert len(added_objects) == 1
    assert session.commit_called is True


@pytest.mark.asyncio
async def test_upsert_candles_caller_session_skips_identical_sequential_row() -> None:
    """Verify the caller-session sequential path no-ops on an identical row.

    Given: A caller-owned session and duplicate-key rows whose matched version
        equals each incoming row,
    When: upsert_candles runs the sequential path under that session,
    Then: No row is added, the count stays zero, and no repository commit occurs.
    """
    existing_candle = SimpleNamespace(
        id=42,
        public_id="existing-uuid",
        open=100.0,
        high=101.0,
        low=99.0,
        close=100.5,
        volume=1000.0,
        vwap=100.25,
        trades=10,
        source="native",
        complete=True,
        price_basis=None,
    )
    added_objects: list[Any] = []

    async def _execute(stmt: Any) -> Any:
        return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: existing_candle))

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = lambda obj: added_objects.append(obj)
    repo = _make_repo(lambda: _session_factory(_DummyAsyncSession()), dialect="custom")
    rows: list[CandleUpsertRow] = [
        _candle_match_row(sequence_id=1),
        _candle_match_row(sequence_id=2),
    ]

    inserted = await repo.upsert_candles(rows, session=cast(AsyncSession, session))

    assert inserted == 0
    assert added_objects == []
    assert session.commit_called is False


@pytest.mark.asyncio
async def test_upsert_trades_other_dialect_preserves_existing_public_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify _upsert_batch preserves a caller-supplied public_id for trades.

    Given: A trade row that already contains a 'public_id' key,
    When: upsert_trades is called via the fallback dialect path,
    Then: The existing public_id is preserved, not overwritten.
    """
    session = _DummyAsyncSession()
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    monkeypatch.setattr(repository, "insert", lambda table: _DummyInsert())
    occurred_at = datetime(2024, 1, 1, tzinfo=UTC)
    rows: list[TradeUpsertRow] = [
        {
            "trade_id": "t1",
            "public_id": "my-trade-uuid",
            "timestamp": occurred_at,
            "executed_at": occurred_at,
        }
    ]
    await repo.upsert_trades(rows)
    assert rows[0]["public_id"] == "my-trade-uuid"


@pytest.mark.asyncio
async def test_upsert_trades_savepoint_preserves_earlier_inserts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify SAVEPOINT does not roll back previously inserted rows.

    Given: 3-row batch where the second row is a duplicate,
    When: upsert_trades is called via the fallback dialect path,
    Then: First and third rows are counted (inserted == 2).
    """
    session = _DummyAsyncSession(fail_on=2)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    monkeypatch.setattr(repository, "insert", lambda table: _DummyInsert())
    base_ts = datetime(2024, 1, 1, tzinfo=UTC)
    rows: list[TradeUpsertRow] = [
        {
            "trade_id": "t1",
            "timestamp": base_ts,
            "executed_at": base_ts,
        },
        {
            "trade_id": "t2",
            "timestamp": base_ts + timedelta(seconds=1),
            "executed_at": base_ts + timedelta(seconds=1),
        },
        {
            "trade_id": "t3",
            "timestamp": base_ts + timedelta(seconds=2),
            "executed_at": base_ts + timedelta(seconds=2),
        },
    ]
    inserted = await repo.upsert_trades(rows)
    assert inserted == 2
    assert session.savepoint_rollbacks == 1
    assert session.commit_called is True


@pytest.mark.asyncio
@pytest.mark.parametrize("dialect", ["sqlite", "postgresql"])
async def test_upsert_trades_native_dialects_with_caller_session_defer_commit(
    dialect: str,
) -> None:
    """Verify native conflict paths use caller-owned sessions without committing.

    Given: SQLite or PostgreSQL and a caller-owned session,
    When: upsert_trades is called with that session,
    Then: The native ON CONFLICT statement executes and commit remains caller-owned.
    """
    session = _DummyAsyncSession()
    repo = _make_repo(lambda: _session_factory(_DummyAsyncSession()), dialect=dialect)
    rows: list[TradeUpsertRow] = [
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0001",
            "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
            "price": 100.5,
            "size": 1.25,
            "side": "buy",
            "trade_id": "trade-1",
            "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
            "session_id": "s1",
            "sequence_id": 1,
        },
    ]

    inserted = await repo.upsert_trades(rows, session=cast(AsyncSession, session))

    assert inserted == 1
    assert session.calls == 1
    assert session.commit_called is False
    assert "public_id" in rows[0]


@pytest.mark.asyncio
async def test_upsert_trades_other_dialect_with_caller_session_skips_duplicates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify fallback caller-session upserts isolate duplicate rows.

    Given: A non-native dialect session whose second insert raises IntegrityError,
    When: upsert_trades is called with a caller-owned session,
    Then: The duplicate row is skipped and no repository-owned commit occurs.
    """

    def fake_insert(model: object) -> _DummyInsert:
        return _DummyInsert()

    session = _DummyAsyncSession(fail_on=2)
    repo = _make_repo(lambda: _session_factory(_DummyAsyncSession()), dialect="custom")
    monkeypatch.setattr(repository, "insert", fake_insert)
    rows: list[TradeUpsertRow] = [
        {
            "trade_id": "trade-1",
            "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
        },
        {
            "trade_id": "trade-2",
            "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
        },
    ]

    inserted = await repo.upsert_trades(rows, session=cast(AsyncSession, session))

    assert inserted == 1
    assert session.savepoint_rollbacks == 1
    assert session.commit_called is False


@pytest.mark.asyncio
async def test_upsert_market_snapshots_empty_returns_zero() -> None:
    """Return 0 when called with empty list.

    Given: Empty rows list,
    When: upsert_market_snapshots is called,
    Then: Returns 0 without opening session.
    """
    session = _DummyAsyncSession()
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    result = await repo.upsert_market_snapshots([])
    assert result == 0
    assert session.commit_called is False


@pytest.mark.asyncio
async def test_upsert_market_snapshots_inserts_new_row() -> None:
    """Insert new market snapshot when no existing active row.

    Given: Session returning no existing row from the per-row lookup,
    When: upsert_market_snapshots is called,
    Then: New row is added and count is 1.
    """
    added_objects: list[Any] = []

    async def _execute(stmt: Any) -> Any:
        return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: None))

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = lambda obj: added_objects.append(obj)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    ts = datetime(2024, 6, 1, tzinfo=UTC)
    rows = [
        {
            "instrument_public_id": "inst-abc",
            "bid": 100.0,
            "ask": 101.0,
            "timestamp": ts,
            "session_id": "s1",
            "sequence_id": 1,
        },
    ]
    result = await repo.upsert_market_snapshots(rows)
    assert result == 1
    assert session.commit_called is True
    assert len(added_objects) == 1
    assert added_objects[0].instrument_public_id == "inst-abc"


@pytest.mark.asyncio
async def test_upsert_market_snapshots_closes_and_replaces() -> None:
    """Close existing active snapshot and insert new version.

    Given: Per-row lookup returns an existing active row for the same instrument,
    When: upsert_market_snapshots is called,
    Then: Existing row is closed (UPDATE executed), public_id is preserved, new row added.
    """
    ts = datetime(2024, 6, 1, tzinfo=UTC)
    existing = SimpleNamespace(
        id=42,
        public_id="existing-uuid",
        instrument_public_id="inst-abc",
        timestamp=ts - timedelta(seconds=1),
        known_to=KNOWN_TO_MAX,
    )
    call_count = 0
    added_objects: list[Any] = []

    async def _execute(stmt: Any) -> Any:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: existing))
        return SimpleNamespace(rowcount=1)

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = lambda obj: added_objects.append(obj)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    rows = [
        {
            "instrument_public_id": "inst-abc",
            "bid": 100.0,
            "ask": 101.0,
            "timestamp": ts,
            "session_id": "s1",
            "sequence_id": 1,
        },
    ]
    result = await repo.upsert_market_snapshots(rows)
    assert result == 1
    assert rows[0]["public_id"] == "existing-uuid"
    assert session.commit_called is True
    assert len(added_objects) == 1


@pytest.mark.asyncio
async def test_upsert_market_snapshots_generates_defaults() -> None:
    """Generate public_id and known_to when missing; timestamp is required.

    Given: Row dict without public_id or known_to but with timestamp,
    When: upsert_market_snapshots is called,
    Then: Defaults are generated for public_id and known_to.
    """
    added_objects: list[Any] = []

    async def _execute(stmt: Any) -> Any:
        return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: None))

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = lambda obj: added_objects.append(obj)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    fixed_time = datetime(2024, 1, 1, tzinfo=UTC)
    rows: list[dict[str, Any]] = [
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0006",
            "bid": 50.0,
            "ask": 51.0,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": fixed_time,
        },
    ]
    result = await repo.upsert_market_snapshots(rows)
    assert result == 1
    assert "public_id" in rows[0]
    assert len(rows[0]["public_id"]) > 0
    assert rows[0]["known_to"] == KNOWN_TO_MAX
    assert rows[0]["timestamp"] == fixed_time


@pytest.mark.asyncio
async def test_upsert_market_snapshots_preserves_supplied_keys() -> None:
    """Preserve caller-supplied public_id, known_to, and timestamp.

    Given: Row dict with all optional keys pre-populated,
    When: upsert_market_snapshots is called,
    Then: Supplied values are not overwritten by defaults.
    """
    added_objects: list[Any] = []

    async def _execute(stmt: Any) -> Any:
        return SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: None))

    session = _DummyAsyncSession()
    session.execute = _execute
    session.add = lambda obj: added_objects.append(obj)
    repo = _make_repo(lambda: _session_factory(session), dialect="custom")
    ts = datetime(2024, 6, 1, tzinfo=UTC)
    custom_known_to = datetime(2099, 1, 1, tzinfo=UTC)
    rows: list[dict[str, Any]] = [
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0006",
            "bid": 50.0,
            "ask": 51.0,
            "session_id": "s1",
            "sequence_id": 1,
            "public_id": "custom-pid",
            "known_to": custom_known_to,
            "timestamp": ts,
        },
    ]
    result = await repo.upsert_market_snapshots(rows)
    assert result == 1
    assert rows[0]["public_id"] == "custom-pid"
    assert rows[0]["known_to"] == custom_known_to
    assert rows[0]["timestamp"] == ts


def test_get_repository_caches_instances(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test get_repository caches instances.

    Given: Repository factory,
    When: Called twice with same URL,
    Then: Returns same cached instance.
    """
    repo._repository_cache.clear()
    first = get_repository("sqlite+aiosqlite:///:memory:")
    second = get_repository("sqlite+aiosqlite:///:memory:")
    assert first is second
    repo._repository_cache.clear()


@pytest.mark.asyncio
async def test_dispose_repositories_awaits_and_clears_cache() -> None:
    """Test dispose_repositories awaits dispose and clears cache.

    Given: Repository cache with mock repository,
    When: dispose_repositories is called,
    Then: Engine dispose is awaited and cache cleared.
    """
    repo._repository_cache.clear()

    class _Repo:
        def __init__(self) -> None:
            self.called = False
            self.awaited = False
            self.engine = SimpleNamespace(dispose=self._dispose)

        async def _dispose(self) -> None:
            self.called = True
            self.awaited = True

    repo_instance = _Repo()
    repository._repository_cache["db"] = cast(repository.Repository, repo_instance)
    await dispose_repositories()
    assert repo_instance.called is True
    assert repo_instance.awaited is True
    assert repository._repository_cache == {}


async def test_interrupted_opening_leaves_no_connection_to_close(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Close a connection only once when its opening was interrupted (#1478).

    SQLAlchemy closes it then. A second close at the same time would never return.

    Given: A task that is cancelled while SQLite gets the settings of its new connection.
    When: The task has ended, and all repositories are disposed.
    Then: The connection isn't among those that still have to be closed.

    Args:
        tmp_path: Folder of the database file.
        monkeypatch: Replaces the settings by ones that tell when they are sent.
    """
    opening = asyncio.Event()

    class _Pragmas(tuple[str, ...]):
        """The real settings of a connection."""

        def __iter__(self) -> Iterator[str]:
            """Report the moment, and go on as usual."""
            opening.set()
            return super().__iter__()

    settings = _Pragmas(repository._SQLITE_CONNECT_PRAGMAS)
    monkeypatch.setattr(repository, "_SQLITE_CONNECT_PRAGMAS", settings)
    database = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'repo.db').as_posix()}")

    async def read() -> None:
        """Open the first connection."""
        async with database.session() as session:
            await session.execute(text("SELECT 1"))

    reading = asyncio.create_task(read())
    async with asyncio.timeout(20):
        await opening.wait()
        reading.cancel()
        await asyncio.gather(reading, return_exceptions=True)
        assert reading.cancelled()
        assert repository._live_aiosqlite_connections == {}
        await dispose_repositories()


def test_database_repository_convert_to_sync_urls() -> None:
    """Test DatabaseRepository converts async URLs to sync.

    Given: Async database URLs,
    When: _convert_to_sync_url is called,
    Then: Returns sync driver equivalents.
    """
    sqlite_url = DatabaseRepository._convert_to_sync_url("sqlite+aiosqlite:///tmp/db")
    postgres_url = DatabaseRepository._convert_to_sync_url("postgresql+asyncpg://host/db")
    passthrough = DatabaseRepository._convert_to_sync_url("postgresql://host/db")
    assert sqlite_url == "sqlite:///tmp/db"
    assert postgres_url == "postgresql+psycopg2://host/db"
    assert passthrough == "postgresql://host/db"


@pytest.mark.asyncio
async def test_sqlalchemy_repository_sqlite_crud(tmp_path: Path) -> None:
    """Test SQLAlchemyRepository full CRUD operations on SQLite.

    Given: SQLite repository,
    When: All CRUD operations are executed,
    Then: Data is persisted and retrieved correctly.
    """
    db_path = tmp_path / "repo.db"
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await repo.create_all()
    async with repo.session() as s:
        s.add(
            Symbol(
                native_symbol="BTC-USD",
                base="BTC",
                quote="USD",
                asset_type="crypto",
                created_at=datetime.now(UTC),
                timestamp=datetime.now(UTC),
                session_id="test-session",
                sequence_id=1,
            )
        )
        await s.commit()
    spid = await resolve_symbol_public_id(repo, "BTC-USD", as_of=datetime.now(UTC))
    assert spid is not None
    instrument_id, instrument_public_id = await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="kraken",
        session_id="test-session",
        sequence_id=1,
        timestamp=datetime.now(UTC),
    )
    duplicate_id, _ = await repo.ensure_instrument(
        symbol_public_id=spid,
        exchange="kraken",
        session_id="test-session",
        sequence_id=1,
        timestamp=datetime.now(UTC),
    )
    assert duplicate_id == instrument_id
    base_ts = datetime.now(UTC) - timedelta(minutes=10)
    candle_rows = [
        {
            "instrument_public_id": instrument_public_id,
            "timeframe": "1m",
            "open_at": base_ts,
            "timestamp": base_ts,
            "open": 10.0,
            "high": 12.0,
            "low": 9.5,
            "close": 11.0,
            "volume": 100.0,
            "vwap": 10.5,
            "trades": 4,
            "session_id": "test-session",
            "sequence_id": 1,
        },
        {
            "instrument_public_id": instrument_public_id,
            "timeframe": "1m",
            "open_at": base_ts + timedelta(minutes=1),
            "timestamp": base_ts + timedelta(minutes=1),
            "open": 11.0,
            "high": 12.5,
            "low": 10.5,
            "close": 12.0,
            "volume": 80.0,
            "vwap": 11.8,
            "trades": 3,
            "session_id": "test-session",
            "sequence_id": 1,
        },
    ]
    inserted_candles = await repo.upsert_candles(candle_rows)
    assert inserted_candles == 2
    trade_rows = [
        {
            "instrument_public_id": instrument_public_id,
            "timestamp": base_ts,
            "executed_at": base_ts,
            "price": 10.5,
            "size": 0.25,
            "side": "buy",
            "trade_id": "t1",
            "session_id": "test-session",
            "sequence_id": 1,
        },
        {
            "instrument_public_id": instrument_public_id,
            "timestamp": base_ts + timedelta(minutes=1),
            "executed_at": base_ts + timedelta(minutes=1),
            "price": 11.5,
            "size": 0.5,
            "side": "sell",
            "trade_id": "t2",
            "session_id": "test-session",
            "sequence_id": 2,
        },
    ]
    inserted_trades = await repo.upsert_trades(trade_rows)
    assert inserted_trades == 2
    candle_results = await repo.get_candles(
        "BTC-USD",
        "1m",
        base_ts - timedelta(minutes=1),
        base_ts + timedelta(minutes=2),
        exchange="kraken",
        as_of=datetime.now(UTC),
    )
    assert len(candle_results) == 2
    order_id, order_public_id = await repo.insert_order(
        instrument_public_id=instrument_public_id,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="client-1",
        exchange_order_id=None,
        created_at=base_ts,
        side="buy",
        order_type="limit",
        price=10.5,
        size=0.75,
        status="new",
        session_id="",
        sequence_id=0,
        timestamp=base_ts,
    )
    order_v2 = await repo.update_order(
        order_id=order_id,
        status="partially_filled",
        updated_at=base_ts + timedelta(minutes=1),
        session_id="",
        sequence_id=0,
        timestamp=base_ts + timedelta(minutes=1),
        filled_size=0.5,
        average_price=10.55,
    )
    await repo.update_order(
        order_id=order_v2,
        status="filled",
        updated_at=base_ts + timedelta(minutes=2),
        session_id="",
        sequence_id=0,
        timestamp=base_ts + timedelta(minutes=2),
        exchange_order_id="ex-1",
        error=None,
    )
    execution_id = await repo.insert_execution(
        order_public_id=order_public_id,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        timestamp=base_ts + timedelta(minutes=2, seconds=30),
        side="buy",
        status="filled",
        price=10.6,
        size=0.5,
        fee=0.01,
        fee_asset="USD",
        session_id="",
        sequence_id=0,
    )
    assert isinstance(execution_id, int)
    assert execution_id > 0
    snapshot_inst_pid = instrument_public_id
    async with repo.session() as session:
        stored_snapshot = MarketSnapshot(
            instrument_public_id=snapshot_inst_pid,
            bid=10.4,
            bid_volume=1.0,
            ask=10.6,
            ask_volume=1.5,
            last_price=10.5,
            volume_24h=5000.0,
            vwap_24h=10.3,
            low_24h=9.0,
            high_24h=11.5,
            change_24h=1.5,
            spread=0.2,
            spread_pct=0.018,
            timestamp=base_ts,
            session_id="test-session",
            sequence_id=1,
        )
        session.add(stored_snapshot)
        await session.commit()
    snapshots = await repo.get_market_snapshots(
        [snapshot_inst_pid],
        base_ts - timedelta(seconds=1),
        base_ts + timedelta(seconds=1),
        as_of=datetime.now(UTC),
    )
    assert len(snapshots) == 1
    result_snapshot = snapshots[0]
    normalized_ts = (
        result_snapshot["ts"]
        if result_snapshot["ts"].tzinfo
        else result_snapshot["ts"].replace(tzinfo=UTC)
    )
    assert normalized_ts == base_ts
    assert result_snapshot["instrument_public_id"] == snapshot_inst_pid
    assert result_snapshot["bid"] == pytest.approx(10.4)
    assert result_snapshot["bid_volume"] == pytest.approx(1.0)
    assert result_snapshot["ask"] == pytest.approx(10.6)
    assert result_snapshot["ask_volume"] == pytest.approx(1.5)
    assert result_snapshot["last"] == pytest.approx(10.5)
    assert result_snapshot["volume"] == pytest.approx(5000.0)
    assert result_snapshot["vwap"] == pytest.approx(10.3)
    assert result_snapshot["low"] == pytest.approx(9.0)
    assert result_snapshot["high"] == pytest.approx(11.5)


class DummyEngine(SimpleNamespace):
    """Dummy async engine for testing repository disposal."""

    def __init__(self) -> None:
        """Initialize the instance."""
        super().__init__()
        self.dispose = asyncio.create_task


class DummyRepo(SimpleNamespace):
    """Dummy repository for testing cache operations."""

    def __init__(self) -> None:
        """Initialize the instance."""
        super().__init__()
        self.engine = DummyEngine()


def teardown_function() -> None:
    """Clear repository cache after each test function."""
    repo._repository_cache.clear()


@pytest.mark.asyncio
async def test_dispose_repositories_awaits_dispose(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test dispose_repositories awaits engine dispose.

    Given: Repository cache with dummy repo,
    When: dispose_repositories is called,
    Then: Cache is cleared after disposal.
    """
    dummy = DummyRepo()
    repo._repository_cache["test"] = cast(Any, dummy)
    await repo.dispose_repositories()
    assert not repo._repository_cache


def test_sqlalchemy_repository_pool_setup_sqlite_memory() -> None:
    """Test SQLAlchemyRepository handles SQLite memory URL.

    Given: SQLite memory URL,
    When: SQLAlchemyRepository is instantiated,
    Then: URL is preserved.
    """
    sa_repo = repo.SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    assert "sqlite" in sa_repo.db_url


@pytest.mark.asyncio
async def test_sqlalchemy_repository_forgets_closed_aiosqlite_connections(
    tmp_path: Path,
) -> None:
    """Disposing the engine empties the aiosqlite tracker.

    Given: file-backed SQLite now uses a small ``AsyncAdaptedQueuePool``
        so each session checks a connection back to the pool on close
        instead of tearing it down,
    When: ``engine.dispose()`` runs,
    Then: every aiosqlite worker connection ever registered in the
        shutdown tracker is forgotten — the engine close path closes
        every pooled connection, which fires the ``close`` event
        handler and removes the entry. The pool retention during
        normal operation is intentional: the per-commit aiosqlite
        reopen + PRAGMA replay was the dominant publisher write cost
        before this change.
    """
    repo_module._live_aiosqlite_connections.clear()
    db_path = tmp_path / "tracked-connections.db"
    sa_repo = repo.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    try:
        for _ in range(3):
            async with sa_repo.session() as session:
                await session.execute(text("select 1"))
        assert len(repo_module._live_aiosqlite_connections) >= 1
    finally:
        await sa_repo.engine.dispose()
        assert repo_module._live_aiosqlite_connections == {}
        repo_module._live_aiosqlite_connections.clear()


@pytest.mark.asyncio
async def test_sqlalchemy_session_rolls_back_on_exception(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test SQLAlchemyRepository session rolls back on exception.

    Given: Mocked session factory,
    When: RuntimeError raised in session context,
    Then: Session rollback is called.
    """
    sa_repo = repo.SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")

    class DummySession:
        def __init__(self) -> None:
            self.committed = False
            self.rolled = False

        async def __aenter__(self) -> DummySession:
            return self

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc: BaseException | None,
            tb: TracebackType | None,
        ) -> None:
            return None

        async def rollback(self) -> None:
            self.rolled = True

    dummy = DummySession()

    class DummyCtx:
        async def __aenter__(self) -> DummySession:
            return dummy

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc: BaseException | None,
            tb: TracebackType | None,
        ) -> None:
            return None

        async def rollback(self) -> None:
            await dummy.rollback()

    monkeypatch.setattr(sa_repo, "session_factory", lambda: DummyCtx())
    session_context = sa_repo.session()
    with pytest.raises(RuntimeError):
        async with session_context:
            raise RuntimeError("boom")
    assert dummy.rolled


@pytest.mark.asyncio
async def test_sqlalchemy_repository_create_all_runs_metadata() -> None:
    """Test SQLAlchemyRepository.create_all runs model metadata on the engine."""
    called_with: list[Callable[..., object]] = []

    class _Connection:
        async def __aenter__(self) -> _Connection:
            return self

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc: BaseException | None,
            tb: TracebackType | None,
        ) -> None:
            return None

        async def run_sync(self, fn: Callable[..., object]) -> None:
            called_with.append(fn)

    class _Engine:
        def begin(self) -> _Connection:
            return _Connection()

    repo = SQLAlchemyRepository.__new__(SQLAlchemyRepository)
    repo.engine = cast(AsyncEngine, _Engine())

    create_all = cast(
        Callable[[SQLAlchemyRepository], Awaitable[None]],
        repo_module.SQLAlchemyRepository.create_all.__wrapped__,
    )
    await create_all(repo)

    assert called_with == [repo_module.Base.metadata.create_all]


class DummyRepository(Repository):
    """Dummy repository implementing Repository interface for testing."""

    def session(self) -> AbstractAsyncContextManager[AsyncSession]:
        """Raise NotImplementedError as session is not implemented."""
        raise NotImplementedError

    async def create_all(self) -> None:
        """Create all tables - no-op for dummy."""
        return None

    @property
    def dialect_name(self) -> str:
        """Return dummy dialect name."""
        return "dummy"

    async def list_inactive_user_public_ids(self, user_public_ids: list[str]) -> list[str]:
        """Return no inactive users for dummy repository tests."""
        del user_public_ids
        return []

    async def get_active_user_public_id_by_username(
        self, username: str, as_of: datetime
    ) -> str | None:
        """Return no user for dummy repository tests."""
        del username, as_of
        return None

    async def get_latest_fresh_tick_marks(
        self,
        instruments: Sequence[str],
        exchange: AllExchange,
        as_of: datetime,
        max_age: timedelta,
    ) -> dict[str, tuple[float, datetime]]:
        """Return no fresh tick marks for dummy repository tests."""
        del instruments, exchange, as_of, max_age
        return {}

    async def ensure_instrument(
        self,
        symbol_public_id: str,
        exchange: str,
        session_id: str,
        sequence_id: int,
        timestamp: datetime,
    ) -> tuple[int, str]:
        """Ensure instrument - no-op returning (0, stub-public-id)."""
        return (0, "stub-public-id")

    async def revise_instrument(
        self,
        instrument_public_id: str,
        symbol_public_id: str,
        exchange: str,
        session_id: str,
        sequence_id: int,
        timestamp: datetime,
    ) -> int:
        """Revise instrument - no-op returning 0."""
        return 0

    async def revise_instrument_spec(
        self,
        instrument_public_id: str,
        session_id: str,
        sequence_id: int,
        timestamp: datetime,
        spec: InstrumentSpecInput,
    ) -> int:
        """Revise instrument spec - no-op returning 0."""
        return 0

    async def upsert_spot_asset_precision_evidence(
        self,
        row: SpotAssetPrecisionEvidenceUpsertRow,
    ) -> int:
        """Upsert spot precision evidence - no-op returning 0."""
        del row
        return 0

    async def get_spot_asset_precision_evidence(
        self,
        exchange: str,
        assets: Sequence[str],
        as_of: datetime,
    ) -> dict[str, SpotAssetPrecisionEvidenceRow]:
        """Read no spot precision evidence for the dummy repository."""
        del exchange, assets, as_of
        return {}

    async def get_latest_candle_ids(
        self, as_of: datetime
    ) -> dict[tuple[str, str], tuple[datetime, str]]:
        """Load latest candle IDs - returns empty dict for dummy."""
        return {}

    async def filter_missing_candles(self, rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        """Return the original candidates for the nonpersistent repository stub."""
        return rows

    async def insert_missing_candles(
        self, rows: list[CandleUpsertRow], session: AsyncSession | None = None
    ) -> list[CandleUpsertRow]:
        """Return no inserted rows for the dummy repository."""
        del rows, session
        return []

    async def correct_false_zero_candles(
        self, rows: list[CandleUpsertRow], *, dry_run: bool = False
    ) -> list[CandleUpsertRow]:
        """Return no corrected rows for the dummy repository."""
        del rows, dry_run
        return []

    async def upsert_candles(self, rows: list[dict[str, Any]]) -> int:
        """Upsert candles - no-op returning 0."""
        return 0

    async def upsert_historical_synthesized_candles(self, rows: list[CandleUpsertRow]) -> int:
        """Return no historical changes for the dummy repository."""
        del rows
        return 0

    async def commit_repaired_synthesized_candle(
        self, row: CandleUpsertRow, sources: frozenset[RepairSourceVersion]
    ) -> bool:
        """Report unchanged sources without writing for the dummy repository."""
        del row, sources
        return True

    async def upsert_shadow_candles(
        self, rows: list[ShadowCandleUpsertRow], session: AsyncSession | None = None
    ) -> int:
        """Upsert shadow candles - no-op returning 0."""
        del rows, session
        return 0

    async def upsert_trades(self, rows: list[dict[str, Any]]) -> int:
        """Upsert trades - no-op returning 0."""
        return 0

    async def upsert_ticks(self, rows: list[dict[str, Any]]) -> int:
        """Upsert ticks - no-op returning 0."""
        return 0

    async def insert_order(
        self,
        row: OrderInsertRow | None = None,
        **kwargs: Unpack[OrderInsertRow],
    ) -> tuple[int, str]:
        """Insert order - no-op returning (0, stub-public-id)."""
        return (0, "stub-public-id")

    async def update_order(
        self,
        order_id: int,
        status: str,
        updated_at: datetime,
        session_id: str,
        sequence_id: int,
        timestamp: datetime,
        exchange_order_id: str | None = None,
        error: str | None = None,
        filled_size: float | None = None,
        average_price: float | None = None,
    ) -> int:
        """Update order - no-op returning 0."""
        return 0

    async def insert_execution(
        self,
        row: ExecutionInsertRow | None = None,
        **kwargs: Unpack[ExecutionInsertRow],
    ) -> int:
        """Insert execution - no-op returning 0."""
        return 0

    async def get_candles(
        self,
        instrument: str,
        timeframe: str,
        start: datetime | None,
        end: datetime | None,
        exchange: str,
        as_of: datetime,
        limit: int | None = None,
        order: str = "asc",
    ) -> list[dict[str, Any]]:
        """Get candles - returns empty list."""
        return []

    async def get_candle_window_for_active_symbol(
        self,
        query: CandleWindowQuery,
    ) -> list[CandleRow] | None:
        """Return an active target with no candles for the dummy boundary."""
        del query
        return []

    async def iter_trades(
        self,
        instrument: str,
        start: datetime,
        end: datetime,
        exchange: str,
        as_of: datetime,
    ) -> AsyncIterator[dict[str, Any]]:
        """Stream trades - yields nothing (empty stub)."""
        for row in self._empty_stub_iter():
            yield row

    async def iter_exchange_trades(
        self,
        exchange: str,
        start: datetime,
        end: datetime,
        as_of: datetime,
        instrument_public_ids: list[str] | None = None,
    ) -> AsyncIterator[tuple[str, TradeRow]]:
        """Stream exchange trades - yields nothing (empty stub)."""
        del exchange, start, end, as_of, instrument_public_ids
        for row in self._empty_exchange_trade_iter():
            yield row

    async def get_market_snapshots(
        self,
        instrument_public_ids: list[str],
        start: datetime,
        end: datetime,
        as_of: datetime,
    ) -> list[dict[str, Any]]:
        """Get market snapshots - returns empty list."""
        return []

    async def iter_market_snapshots(
        self,
        instrument_public_ids: list[str],
        start: datetime,
        end: datetime,
        as_of: datetime,
    ) -> AsyncIterator[dict[str, Any]]:
        """Stream market snapshots - yields nothing (empty stub)."""
        for row in self._empty_stub_iter():
            yield row

    @staticmethod
    def _empty_stub_iter() -> list[dict[str, Any]]:
        """Return an empty iterable so the streaming stubs are real generators."""
        return []

    @staticmethod
    def _empty_exchange_trade_iter() -> list[tuple[str, TradeRow]]:
        """Return an empty iterable for exchange trade streaming stubs."""
        return []

    async def upsert_market_snapshots(self, rows: list[dict[str, Any]]) -> int:
        """Upsert market snapshots - no-op returning 0."""
        return 0

    async def get_exchanges(self, as_of: datetime) -> list[str]:
        """Get exchanges - returns empty list."""
        return []

    async def get_exchange_instruments(self, exchange: str, as_of: datetime) -> list[str]:
        """Get exchange instruments - returns empty list."""
        return []

    async def get_signals(
        self,
        since: datetime,
        limit: int,
        as_of: datetime,
        instrument: str | None = None,
        strategy: str | None = None,
        exchange: str | None = None,
    ) -> list[dict[str, Any]]:
        """Get signals - returns empty list."""
        return []

    async def get_orders(
        self,
        limit: int,
        offset: int,
        as_of: datetime,
        symbol: str | None = None,
        exchange: str | None = None,
    ) -> list[dict[str, Any]]:
        """Get orders - returns empty list."""
        return []

    async def get_executions(self, limit: int, as_of: datetime) -> list[dict[str, Any]]:
        """Get executions - returns empty list."""
        return []

    async def get_positions(self, as_of: datetime) -> list[dict[str, Any]]:
        """Get positions - returns empty list."""
        return []

    async def get_settings(
        self, as_of: datetime, category: str | None = None
    ) -> list[dict[str, Any]]:
        """Get settings - returns empty list."""
        return []

    async def get_setting_by_key(self, key: str, as_of: datetime) -> dict[str, Any] | None:
        """Get setting by key - returns None."""
        return None

    async def get_setting_categories(self, as_of: datetime) -> list[str]:
        """Get setting categories - returns empty list."""
        return []

    async def get_undispatched_commands(
        self,
        as_of: datetime,
        limit: int = 10,
        offset: int = 0,
        *,
        after: tuple[datetime, str, int] | None = None,
        newest_first: bool = False,
    ) -> list[TradeCommandRow]:
        """Return no undispatched commands for the dummy repository."""
        del as_of, limit, offset, after, newest_first
        return []


@pytest.mark.parametrize(
    ("input_url", "expected"),
    [
        ("sqlite+aiosqlite:///tmp/test.db", "sqlite:///tmp/test.db"),
        ("postgresql+asyncpg://user:pass@host/db", "postgresql+psycopg2://user:pass@host/db"),
        ("mysql://user:pass@host/db", "mysql://user:pass@host/db"),
    ],
)
def test_database_repository_converts_urls(
    monkeypatch: pytest.MonkeyPatch, input_url: str, expected: str
) -> None:
    """Verify DatabaseRepository converts async URLs to sync equivalents."""
    created_urls: list[str] = []

    class DummySyncEngine:
        def __init__(self, url: str) -> None:
            self.url = url

    def fake_create_sync_engine(
        db_url: str, future: bool = True, connect_args: dict[str, Any] | None = None
    ) -> DummySyncEngine:
        del future, connect_args
        created_urls.append(db_url)
        return DummySyncEngine(db_url)

    def fake_sync_sessionmaker(
        engine: Any, expire_on_commit: bool = False, class_: Any = None
    ) -> Callable[[], Any]:
        def factory() -> Any:
            return object()

        return factory

    monkeypatch.setattr(snapper.data.repository, "create_sync_engine", fake_create_sync_engine)
    monkeypatch.setattr(snapper.data.repository, "sync_sessionmaker", fake_sync_sessionmaker)
    repo = DatabaseRepository(input_url)
    assert repo.db_url == expected
    assert created_urls[-1] == expected


def test_database_repository_get_session_and_create_all(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Test DatabaseRepository get_session and create_all.

    Given: SQLite database path,
    When: create_all and get_session are called,
    Then: Database file created and session returned.
    """
    db_file = tmp_path / "test.db"
    repo = DatabaseRepository(f"sqlite:///{db_file}")
    repo.create_all()
    assert db_file.exists()
    session = repo.get_session()
    assert session is not None
    session.close()


def test_database_repository_create_all_delegates_to_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test DatabaseRepository.create_all delegates to SQLAlchemy metadata."""
    captured_engines: list[object] = []

    def fake_create_all(engine: object) -> None:
        captured_engines.append(engine)

    repo = DatabaseRepository.__new__(DatabaseRepository)
    repo.engine = object()
    monkeypatch.setattr(repo_module.Base.metadata, "create_all", fake_create_all)

    create_all = cast(
        Callable[[DatabaseRepository], None],
        repo_module.DatabaseRepository.create_all.__wrapped__,
    )
    create_all(repo)

    assert captured_engines == [repo.engine]


def test_database_repository_del_without_engine() -> None:
    """Test DatabaseRepository.__del__ tolerates missing engine attribute.

    Given: A partially initialized repository without an engine,
    When: __del__ is invoked,
    Then: No exception is raised.
    """
    repo = DatabaseRepository.__new__(DatabaseRepository)
    DatabaseRepository.__del__(repo)


def test_sqlalchemy_repository_has_no_custom_del() -> None:
    """Test SQLAlchemyRepository does not define custom garbage-collection cleanup.

    Given: Async repository cleanup is handled through explicit lifecycle hooks,
    When: Inspecting SQLAlchemyRepository,
    Then: It does not expose a custom ``__del__`` implementation.
    """
    assert "__del__" not in SQLAlchemyRepository.__dict__


def test_get_repository_caches_by_url(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test get_repository caches instances by URL.

    Given: Mocked repository classes,
    When: Called with same URL twice,
    Then: Returns same cached instance.
    """
    repo._repository_cache.clear()

    class _StubRepo:
        def __init__(self, url: str) -> None:
            self.url = url

    monkeypatch.setattr(SQLAlchemyRepository, "__call__", None, raising=False)
    monkeypatch.setattr("snapper.data.repository.SQLAlchemyRepository", lambda url: _StubRepo(url))
    repo1 = get_repository("sqlite:///:memory:")
    repo2 = get_repository("sqlite:///:memory:")
    repo3 = get_repository("postgresql+asyncpg://server/db")
    assert repo1 is repo2
    assert repo3 is not repo1


@pytest.mark.asyncio
async def test_dispose_repositories_handles_mock_engine(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test dispose_repositories handles mock engines.

    Given: Repository with MagicMock engine,
    When: dispose_repositories is called,
    Then: Cache is cleared.
    """
    repo._repository_cache.clear()

    class _StubRepo:
        def __init__(self, url: str) -> None:
            self.url = url
            self.engine = MagicMock()

    monkeypatch.setattr("snapper.data.repository.SQLAlchemyRepository", lambda url: _StubRepo(url))
    get_repository("sqlite:///:memory:")
    await dispose_repositories()
    assert repo_module._repository_cache == {}


@pytest.mark.asyncio
async def test_dispose_repositories_with_sync_dispose(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test dispose_repositories with synchronous dispose.

    Given: Repository with sync dispose method,
    When: dispose_repositories is called,
    Then: Dispose is called and cache cleared.
    """
    repo._repository_cache.clear()
    dispose_called = {"value": False}

    class _SyncEngine:
        def dispose(self) -> None:
            dispose_called["value"] = True
            return None

    class _StubRepo:
        def __init__(self) -> None:
            self.engine = _SyncEngine()

    repo_module._repository_cache["test_sync"] = _StubRepo()
    await dispose_repositories()
    assert dispose_called["value"] is True
    assert repo_module._repository_cache == {}


@pytest.mark.asyncio
async def test_dispose_repositories_includes_live_uncached_repositories() -> None:
    """Test dispose_repositories also disposes uncached live SQLAlchemyRepository instances."""
    repo._repository_cache.clear()
    dispose_called = {"value": False}

    class _SyncEngine:
        def dispose(self) -> None:
            dispose_called["value"] = True
            return None

    class _LiveRepo:
        def __init__(self) -> None:
            self.engine = _SyncEngine()

    live_repo = _LiveRepo()
    repo_module._live_sqlalchemy_repositories.add(live_repo)
    await dispose_repositories()
    assert dispose_called["value"] is True
    assert repo_module._repository_cache == {}


@pytest.mark.asyncio
async def test_dispose_repositories_leaves_an_engine_to_its_caller(tmp_path: Path) -> None:
    """Test dispose_repositories keeps the connections of an engine its caller disposes of.

    Given: Such an engine with an open connection,
    When: dispose_repositories is called,
    Then: The connection still works until the caller disposes of the engine.
    """
    own = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'own.db'}", caller_disposes=True)
    async with own.engine.connect() as connection:
        raw = await connection.get_raw_connection()
        driver = raw.driver_connection
    assert isinstance(driver, aiosqlite.Connection)

    await dispose_repositories()

    async with driver.execute("SELECT 7") as cursor:
        assert await cursor.fetchone() == (7,)
    await own.engine.dispose()
    with pytest.raises(ValueError, match="no active connection"):
        await driver.execute("SELECT 7")


@pytest.mark.asyncio
async def test_dispose_repositories_engine_no_dispose() -> None:
    """Test dispose_repositories logs warning for engine without dispose.

    Given: Repository with engine lacking dispose method,
    When: dispose_repositories is called,
    Then: Logs warning and clears cache.
    """
    repo._repository_cache.clear()

    class _EngineNoDispose:
        pass

    class _StubRepo:
        def __init__(self) -> None:
            self.engine = _EngineNoDispose()

    repo_module._repository_cache["test_no_dispose"] = _StubRepo()
    with patch.object(repo_module, "logger") as mock_logger:
        await dispose_repositories()
    assert repo_module._repository_cache == {}
    mock_logger.warning.assert_called_once()
    assert "Failed to dispose repository engine" in mock_logger.warning.call_args[0][0]


@pytest.mark.asyncio
async def test_dispose_repositories_engine_dispose_not_callable() -> None:
    """Test dispose_repositories handles non-callable dispose.

    Given: Repository with dispose as non-callable,
    When: dispose_repositories is called,
    Then: Logs warning and clears cache.
    """
    repo._repository_cache.clear()

    class _EngineDisposeNotCallable:
        dispose = "not_callable"

    class _StubRepo:
        def __init__(self) -> None:
            self.engine = _EngineDisposeNotCallable()

    repo_module._repository_cache["test_not_callable"] = _StubRepo()
    with patch.object(repo_module, "logger") as mock_logger:
        await dispose_repositories()
    assert repo_module._repository_cache == {}
    mock_logger.warning.assert_called_once()
    assert "Failed to dispose repository engine" in mock_logger.warning.call_args[0][0]


@pytest.mark.asyncio
async def test_dispose_repositories_engine_none(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test dispose_repositories handles None engine.

    Given: Repository with engine set to None,
    When: dispose_repositories is called,
    Then: Cache is cleared without error.
    """
    repo._repository_cache.clear()

    class _StubRepo:
        def __init__(self) -> None:
            self.engine = None

    repo_module._repository_cache["test_engine_none"] = _StubRepo()
    await dispose_repositories()
    assert repo_module._repository_cache == {}


@pytest.mark.asyncio
async def test_dispose_repositories_handles_tracked_aiosqlite_close_paths() -> None:
    """Test dispose_repositories handles sync and failing tracked SQLite closes.

    Given: Tracked SQLite connections with sync close and failing close paths,
    When: dispose_repositories is called,
    Then: Sync closes are accepted, failures are logged, and tracking is cleared.
    """
    repo._repository_cache.clear()
    repo_module._live_sqlalchemy_repositories.clear()
    repo_module._live_sqlalchemy_engines.clear()
    repo_module._live_aiosqlite_connections.clear()

    class _SyncConnection:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True
            return None

    class _FailingConnection:
        def close(self) -> None:
            raise RuntimeError("close boom")

    sync_connection = _SyncConnection()
    repo_module._live_aiosqlite_connections[1] = sync_connection
    repo_module._live_aiosqlite_connections[2] = _FailingConnection()

    with patch.object(repo_module, "logger") as mock_logger:
        await dispose_repositories()

    assert sync_connection.closed is True
    assert repo_module._live_aiosqlite_connections == {}
    mock_logger.warning.assert_called_once_with(
        "Failed to close tracked aiosqlite connection: close boom"
    )


@pytest.mark.asyncio
async def test_dispose_repositories_no_engine_attr(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test dispose_repositories handles missing engine attribute.

    Given: Repository without engine attribute,
    When: dispose_repositories is called,
    Then: Cache is cleared without error.
    """
    repo._repository_cache.clear()

    class _StubRepo:
        pass

    repo_module._repository_cache["test_no_engine"] = _StubRepo()
    await dispose_repositories()
    assert repo_module._repository_cache == {}


def test_collect_repositories_to_dispose_deduplicates_cached_and_live() -> None:
    """Repository collection helper deduplicates shared cached/live instances."""
    repo_module._repository_cache.clear()
    repo_module._live_sqlalchemy_repositories.clear()

    class _StubRepo:
        pass

    shared_repo = _StubRepo()
    repo_module._repository_cache["shared"] = shared_repo
    repo_module._live_sqlalchemy_repositories.add(shared_repo)

    repos = repo_module._collect_repositories_to_dispose()

    assert repos == [shared_repo]


def test_collect_engines_to_dispose_deduplicates_live_and_repo_engines() -> None:
    """Engine collection helper deduplicates engines seen via repo and live tracking."""
    repo_module._repository_cache.clear()
    repo_module._live_sqlalchemy_repositories.clear()
    repo_module._live_sqlalchemy_engines.clear()

    class _Engine:
        def dispose(self) -> None:
            return None

    class _StubRepo:
        def __init__(self, engine: object) -> None:
            self.engine = engine

    shared_engine = _Engine()
    repo_module._repository_cache["shared"] = _StubRepo(shared_engine)
    repo_module._live_sqlalchemy_engines.add(shared_engine)

    engines = repo_module._collect_engines_to_dispose()

    assert engines == [shared_engine]


def test_get_repository_sqlite() -> None:
    """Test get_repository returns SQLAlchemyRepository for SQLite URL.

    Given: SQLite connection URL,
    When: get_repository is called,
    Then: Returns SQLAlchemyRepository instance.
    """
    with patch("snapper.data.repository.create_async_engine"):
        sqlite_url = "sqlite+aiosqlite:///:memory:"
        repo = get_repository(sqlite_url)
        assert isinstance(repo, SQLAlchemyRepository)


class TestSQLAlchemyRepositoryDialects:
    """Tests for SQLAlchemy repository dialect-specific behaviors."""

    @pytest.fixture
    def mock_postgres_repo(self) -> Generator[SQLAlchemyRepository]:
        """Create mocked PostgreSQL repository for testing."""
        with patch("snapper.data.repository.create_async_engine") as mock_engine:
            mock_engine.return_value = Mock()
            repo = SQLAlchemyRepository("postgresql+asyncpg://user:pass@localhost/test")

            async def retain_payload_rows(
                session: AsyncSession, rows: list[CandleUpsertRow]
            ) -> list[CandleUpsertRow]:
                """Keep mocked payload tests separate from independently verified writer fences."""
                del session
                return rows

            with (
                patch.object(type(repo), "dialect_name", new_callable=lambda: "postgresql"),
                patch.object(repo, "_begin_candle_reconciliation_write", new=AsyncMock()),
                patch.object(repo, "_retain_nonstale_live_candle_rows", new=retain_payload_rows),
            ):
                yield repo

    @pytest.fixture
    def mock_other_repo(self) -> Generator[SQLAlchemyRepository]:
        """Create mocked non-PostgreSQL repository for testing."""
        with patch("snapper.data.repository.create_async_engine") as mock_engine:
            mock_engine.return_value = Mock()
            repo = SQLAlchemyRepository("mysql+aiomysql://user:pass@localhost/test")
            with patch.object(type(repo), "dialect_name", new_callable=lambda: "mysql"):
                yield repo

    @pytest.mark.asyncio
    async def test_upsert_candles_postgres_dialect(
        self, mock_postgres_repo: SQLAlchemyRepository
    ) -> None:
        """Verify upsert_candles uses unified close+insert on PostgreSQL.

        Given: PostgreSQL repository with no existing active candle,
        When: upsert_candles is called,
        Then: SELECT finds no match, row is added via session.add.
        """
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        scalars_mock = Mock()
        scalars_mock.all.return_value = []
        select_result = Mock()
        select_result.scalars.return_value = scalars_mock
        mock_session.execute.return_value = select_result
        with patch.object(mock_postgres_repo, "session") as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = mock_session
            mock_session_ctx.return_value.__aexit__.return_value = None
            rows: list[dict[str, Any]] = [
                {
                    "instrument_public_id": "00000000-0000-4000-8000-0000000f0004",
                    "open_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "timeframe": "1m",
                    "open": 100.0,
                    "high": 101.0,
                    "low": 99.0,
                    "close": 100.5,
                    "volume": 1000.0,
                    "vwap": None,
                    "trades": 10,
                    "session_id": "test-session",
                    "sequence_id": 1,
                }
            ]
            result = await mock_postgres_repo.upsert_candles(rows)
            assert result == 1
            mock_session.execute.assert_called_once()
            mock_session.add.assert_called_once()
            mock_session.commit.assert_called_once()

    @pytest.mark.asyncio
    async def test_upsert_candles_inserts_new_rows(
        self, mock_other_repo: SQLAlchemyRepository
    ) -> None:
        """Verify upsert_candles inserts new rows when no active match.

        Given: Repository with no existing active candles,
        When: upsert_candles is called with two rows,
        Then: Each row triggers a SELECT (no match) then session.add.
        """
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        scalars_mock = Mock()
        scalars_mock.all.return_value = []
        select_result = Mock()
        select_result.scalars.return_value = scalars_mock
        mock_session.execute.return_value = select_result
        with patch.object(mock_other_repo, "session") as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = mock_session
            mock_session_ctx.return_value.__aexit__.return_value = None
            rows: list[dict[str, Any]] = [
                {
                    "instrument_public_id": "00000000-0000-4000-8000-0000000f0004",
                    "open_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "timeframe": "1m",
                    "open": 100.0,
                    "high": 101.0,
                    "low": 99.0,
                    "close": 100.5,
                    "volume": 1000.0,
                    "vwap": None,
                    "trades": 10,
                    "session_id": "test-session",
                    "sequence_id": 1,
                },
                {
                    "instrument_public_id": "00000000-0000-4000-8000-0000000f0004",
                    "open_at": datetime(2024, 1, 1, 0, 1, tzinfo=UTC),
                    "timestamp": datetime(2024, 1, 1, 0, 1, tzinfo=UTC),
                    "timeframe": "1m",
                    "open": 100.5,
                    "high": 101.5,
                    "low": 99.5,
                    "close": 101.0,
                    "volume": 1200.0,
                    "vwap": None,
                    "trades": 12,
                    "session_id": "test-session",
                    "sequence_id": 1,
                },
            ]
            result = await mock_other_repo.upsert_candles(rows)
            assert result == 2
            assert mock_session.execute.call_count == 1
            assert mock_session.add.call_count == 2
            mock_session.commit.assert_called_once()

    @pytest.mark.asyncio
    async def test_upsert_candles_closes_old_and_inserts_new(
        self, mock_other_repo: SQLAlchemyRepository
    ) -> None:
        """Verify upsert_candles closes old and inserts new (SCD Type 2).

        Given: Repository with an existing active candle,
        When: upsert_candles is called with matching key,
        Then: SELECT finds existing, UPDATE closes old, session.add inserts new.
        """
        mock_session = AsyncMock()
        mock_session.add = MagicMock()
        existing_candle = SimpleNamespace(
            id=42,
            public_id="old-uuid",
            instrument_public_id="00000000-0000-4000-8000-0000000f0004",
            timeframe="1m",
            open_at=datetime(2024, 1, 1, tzinfo=UTC),
            timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            known_to=KNOWN_TO_MAX,
            open=90.0,
            high=91.0,
            low=89.0,
            close=90.5,
            volume=900.0,
            vwap=None,
            trades=9,
        )
        scalars_mock = Mock()
        scalars_mock.all.return_value = [existing_candle]
        select_result = Mock()
        select_result.scalars.return_value = scalars_mock
        update_result = Mock(rowcount=1)
        mock_session.execute.side_effect = [
            select_result,
            update_result,
        ]
        with patch.object(mock_other_repo, "session") as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = mock_session
            mock_session_ctx.return_value.__aexit__.return_value = None
            rows: list[dict[str, Any]] = [
                {
                    "instrument_public_id": "00000000-0000-4000-8000-0000000f0004",
                    "open_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "timeframe": "1m",
                    "open": 100.0,
                    "high": 101.0,
                    "low": 99.0,
                    "close": 100.5,
                    "volume": 1000.0,
                    "vwap": None,
                    "trades": 10,
                    "session_id": "test-session",
                    "sequence_id": 1,
                },
            ]
            result = await mock_other_repo.upsert_candles(rows)
            assert result == 1
            assert mock_session.execute.call_count == 2
            mock_session.add.assert_called_once()
            mock_session.commit.assert_called_once()

    @pytest.mark.asyncio
    async def test_upsert_trades_postgres_dialect(
        self, mock_postgres_repo: SQLAlchemyRepository
    ) -> None:
        """Verify upsert_trades uses PostgreSQL ON CONFLICT syntax.

        Given: PostgreSQL repository,
        When: upsert_trades is called,
        Then: Uses bulk insert with rowcount.
        """
        mock_session = AsyncMock()
        mock_result = Mock()
        mock_result.rowcount = 3
        mock_session.execute.return_value = mock_result
        with patch.object(mock_postgres_repo, "session") as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = mock_session
            mock_session_ctx.return_value.__aexit__.return_value = None
            rows: list[TradeUpsertRow] = [
                {
                    "trade_id": "trade_1",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "side": "buy",
                    "size": 100.0,
                    "price": 100.5,
                }
            ]
            result = await mock_postgres_repo.upsert_trades(rows)
            assert result == 3
            mock_session.execute.assert_called_once()
            mock_session.commit.assert_called_once()

    @pytest.mark.asyncio
    async def test_upsert_trades_other_dialect(self, mock_other_repo: SQLAlchemyRepository) -> None:
        """Verify upsert_trades uses row-by-row insert for non-PostgreSQL.

        Given: MySQL repository,
        When: upsert_trades is called,
        Then: Inserts rows individually.
        """
        mock_session = AsyncMock()
        _patch_begin_nested(mock_session)
        with patch.object(mock_other_repo, "session") as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = mock_session
            mock_session_ctx.return_value.__aexit__.return_value = None
            rows: list[TradeUpsertRow] = [
                {
                    "trade_id": "trade_1",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "executed_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "side": "buy",
                    "size": 100.0,
                    "price": 100.5,
                }
            ]
            result = await mock_other_repo.upsert_trades(rows)
            assert result == 1
            mock_session.execute.assert_called_once()
            mock_session.commit.assert_called_once()

    @pytest.mark.asyncio
    async def test_upsert_empty_rows(self, mock_postgres_repo: SQLAlchemyRepository) -> None:
        """Verify upsert methods return 0 for empty input.

        Given: Empty row list,
        When: upsert_candles/upsert_trades/upsert_ticks is called,
        Then: Returns 0 without database operation.
        """
        result_candles = await mock_postgres_repo.upsert_candles([])
        assert result_candles == 0
        result_trades = await mock_postgres_repo.upsert_trades([])
        assert result_trades == 0
        result_ticks = await mock_postgres_repo.upsert_ticks([])
        assert result_ticks == 0

    @pytest.mark.asyncio
    async def test_ensure_instrument_with_integrity_error(
        self, mock_postgres_repo: SQLAlchemyRepository
    ) -> None:
        """Verify ensure_instrument handles duplicate key gracefully.

        Given: No active instrument found, insert hits IntegrityError (race),
        When: ensure_instrument is called,
        Then: Retries lookup and returns existing instrument ID.
        """
        mock_session = AsyncMock()
        mock_result = Mock()
        mock_result.scalar_one_or_none.return_value = None
        mock_session.execute.return_value = mock_result
        mock_instrument = Mock()
        mock_instrument.id = 123
        mock_instrument.public_id = "mock-public-id-123"
        mock_session.add = Mock()
        mock_session.commit.side_effect = [IntegrityError("duplicate", "params", Exception()), None]
        mock_result2 = Mock()
        mock_result2.scalar_one_or_none.return_value = mock_instrument
        mock_session.execute.side_effect = [mock_result, mock_result2]
        mock_session.refresh = AsyncMock()
        with patch.object(mock_postgres_repo, "session") as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = mock_session
            mock_session_ctx.return_value.__aexit__.return_value = None
            result = await mock_postgres_repo.ensure_instrument(
                symbol_public_id="fake-spid",
                exchange="kraken",
                session_id="test-session",
                sequence_id=1,
                timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            )
            assert result == (123, "mock-public-id-123")
            mock_session.rollback.assert_called_once()

    @pytest.mark.asyncio
    async def test_ensure_instrument_race_retry_targets_current_row(
        self, mock_postgres_repo: SQLAlchemyRepository
    ) -> None:
        """Retry after IntegrityError targets the CURRENT active row.

        Given: Historical timestamp passed to ensure_instrument,
        When: First INSERT hits IntegrityError (race),
        Then: The retry lookup filters ``known_to == KNOWN_TO_MAX``
            (clock-free), never the caller's possibly-lagging bus time
            — an as-of miss here would fork a duplicate active row.
        """
        historical_time = datetime(2024, 1, 15, tzinfo=UTC)
        mock_session = AsyncMock()
        mock_result = Mock()
        mock_result.scalar_one_or_none.return_value = None
        mock_instrument = Mock()
        mock_instrument.id = 42
        mock_instrument.public_id = "hist-pid"
        mock_instrument.source_exchange = None
        mock_result2 = Mock()
        mock_result2.scalar_one_or_none.return_value = mock_instrument
        mock_session.execute.side_effect = [mock_result, mock_result2]
        mock_session.add = Mock()
        mock_session.commit.side_effect = [
            IntegrityError("dup", "params", Exception()),
            None,
        ]
        with patch.object(mock_postgres_repo, "session") as mock_ctx:
            mock_ctx.return_value.__aenter__.return_value = mock_session
            mock_ctx.return_value.__aexit__.return_value = None
            result = await mock_postgres_repo.ensure_instrument(
                symbol_public_id="fake-spid",
                exchange="kraken",
                session_id="s",
                sequence_id=1,
                timestamp=historical_time,
            )
            assert result == (42, "hist-pid")
            retry_stmt = mock_session.execute.call_args_list[1].args[0]
            compiled = retry_stmt.compile(compile_kwargs={"literal_binds": True})
            compiled_sql = str(compiled)
            assert "9999-12-31" in compiled_sql
            assert "2024-01-15" not in compiled_sql

    @pytest.mark.asyncio
    async def test_ensure_instrument_integrity_error_reraise(
        self, mock_postgres_repo: SQLAlchemyRepository
    ) -> None:
        """Verify ensure_instrument re-raises when retry also finds nothing.

        Given: Instrument not found before or after IntegrityError,
        When: ensure_instrument is called,
        Then: IntegrityError is re-raised.
        """
        mock_session = AsyncMock()
        mock_result = Mock()
        mock_result.scalar_one_or_none.return_value = None
        mock_result2 = Mock()
        mock_result2.scalar_one_or_none.return_value = None
        mock_session.execute.side_effect = [mock_result, mock_result2]
        mock_session.add = Mock()
        mock_session.commit.side_effect = IntegrityError("duplicate", "params", Exception())
        mock_session.refresh = AsyncMock()
        with patch.object(mock_postgres_repo, "session") as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = mock_session
            mock_session_ctx.return_value.__aexit__.return_value = None
            s5778_value_1 = datetime(2024, 1, 1, tzinfo=UTC)
            with pytest.raises(IntegrityError):
                await mock_postgres_repo.ensure_instrument(
                    symbol_public_id="fake-spid",
                    exchange="kraken",
                    session_id="test-session",
                    sequence_id=1,
                    timestamp=s5778_value_1,
                )
            mock_session.rollback.assert_called_once()

    @pytest.mark.asyncio
    async def test_ensure_instrument_existing(
        self, mock_postgres_repo: SQLAlchemyRepository
    ) -> None:
        """Verify ensure_instrument returns existing ID when payload matches.

        Given: Active instrument with identical payload exists,
        When: ensure_instrument is called,
        Then: Returns existing ID, skips add.
        """
        mock_session = AsyncMock()
        mock_result = Mock()
        mock_instrument = Mock()
        mock_instrument.id = 456
        mock_instrument.public_id = "mock-public-id-456"
        mock_instrument.symbol = "ETH-USD"
        mock_instrument.base = "ETH"
        mock_instrument.quote = "USD"
        mock_result.scalar_one_or_none.return_value = mock_instrument
        mock_session.execute.return_value = mock_result
        with patch.object(mock_postgres_repo, "session") as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = mock_session
            mock_session_ctx.return_value.__aexit__.return_value = None
            result = await mock_postgres_repo.ensure_instrument(
                symbol_public_id="fake-spid",
                exchange="kraken",
                session_id="test-session",
                sequence_id=1,
                timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            )
            assert result == (456, "mock-public-id-456")
            mock_session.add.assert_not_called()

    @pytest.mark.asyncio
    async def test_get_candles_symbol_or_instrument_not_found(
        self, mock_postgres_repo: SQLAlchemyRepository
    ) -> None:
        """Verify get_candles returns empty list when Symbol→Instrument JOIN is empty.

        Given: No active Symbol→Instrument pair for the requested native_symbol,
            OR an active Symbol with no matching Instrument on the exchange,
        When: get_candles is called,
        Then: Returns empty list without querying the candles table.
            The batched JOIN collapses Symbol + Instrument resolution into a
            single SELECT, so both legacy "symbol not found" and
            "instrument not found" branches now map to the same JOIN-miss
            (callers never distinguished between them — they both returned
            []), and one test asserts the unified observable behavior.
        """
        mock_session = AsyncMock()
        mock_inst_result = Mock()
        mock_inst_scalars = Mock()
        mock_inst_scalars.first.return_value = None
        mock_inst_result.scalars.return_value = mock_inst_scalars
        mock_session.execute.return_value = mock_inst_result
        with patch.object(mock_postgres_repo, "session") as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = mock_session
            mock_session_ctx.return_value.__aexit__.return_value = None
            start = datetime(2024, 1, 1, tzinfo=UTC)
            end = datetime(2024, 1, 1, 1, 0, tzinfo=UTC)
            result = await mock_postgres_repo.get_candles(
                "NONEXISTENT", "1m", start, end, exchange="kraken", as_of=start
            )
            assert result == []

    @pytest.mark.asyncio
    async def test_get_candles_success(self, mock_postgres_repo: SQLAlchemyRepository) -> None:
        """Verify get_candles returns candle data as dictionaries.

        Given: Instrument with candles (JOIN returns one match),
        When: get_candles is called,
        Then: Returns list of candle dicts.
        """
        mock_session = AsyncMock()
        mock_inst_result = Mock()
        mock_instrument = Mock()
        mock_instrument.id = 1
        mock_inst_scalars = Mock()
        mock_inst_scalars.first.return_value = mock_instrument
        mock_inst_result.scalars.return_value = mock_inst_scalars
        mock_candles_result = Mock()
        mock_row = Mock()
        mock_row.open_at = datetime(2024, 1, 1, tzinfo=UTC)
        mock_row.timeframe = "1m"
        mock_row.open = 100.0
        mock_row.high = 101.0
        mock_row.low = 99.0
        mock_row.close = 100.5
        mock_row.volume = 1000.0
        mock_row.vwap = None
        mock_row.trades = 10
        mock_row.source = "native"
        mock_row.complete = True
        mock_row.public_id = "candle-pub-1"
        mock_row.timestamp = datetime(2024, 1, 1, tzinfo=UTC)
        mock_row.session_id = "sess-1"
        mock_row.sequence_id = 1
        mock_candles_result.all.return_value = [mock_row]
        mock_session.execute.side_effect = [mock_inst_result, mock_candles_result]
        with patch.object(mock_postgres_repo, "session") as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = mock_session
            mock_session_ctx.return_value.__aexit__.return_value = None
            start = datetime(2024, 1, 1, tzinfo=UTC)
            end = datetime(2024, 1, 1, 1, 0, tzinfo=UTC)
            result = await mock_postgres_repo.get_candles(
                "BTC-USD", "1m", start, end, exchange="kraken", as_of=start
            )
            expected: list[dict[str, Any]] = [
                {
                    "open_at": datetime(2024, 1, 1, tzinfo=UTC),
                    "timeframe": "1m",
                    "open": 100.0,
                    "high": 101.0,
                    "low": 99.0,
                    "close": 100.5,
                    "volume": 1000.0,
                    "vwap": None,
                    "trades": 10,
                    "source": "native",
                    "complete": True,
                    "public_id": "candle-pub-1",
                    "timestamp": datetime(2024, 1, 1, tzinfo=UTC),
                    "session_id": "sess-1",
                    "sequence_id": 1,
                }
            ]
            assert result == expected

    @pytest.mark.asyncio
    async def test_get_candles_with_exchange_filter(
        self, mock_postgres_repo: SQLAlchemyRepository
    ) -> None:
        """Verify get_candles filters by exchange when provided.

        Given: Instrument with exchange,
        When: get_candles is called with exchange parameter,
        Then: Filters by both symbol and exchange.
        """
        mock_session = AsyncMock()
        mock_inst_result = Mock()
        mock_inst_scalars = Mock()
        mock_inst_scalars.first.return_value = None
        mock_inst_result.scalars.return_value = mock_inst_scalars
        mock_session.execute.return_value = mock_inst_result
        with patch.object(mock_postgres_repo, "session") as mock_session_ctx:
            mock_session_ctx.return_value.__aenter__.return_value = mock_session
            mock_session_ctx.return_value.__aexit__.return_value = None
            start = datetime(2024, 1, 1, tzinfo=UTC)
            end = datetime(2024, 1, 1, 1, 0, tzinfo=UTC)
            result = await mock_postgres_repo.get_candles(
                "BTC-USD", "1m", start, end, exchange="kraken", as_of=start
            )
            assert result == []

    def test_dialect_name_property(self, mock_postgres_repo: SQLAlchemyRepository) -> None:
        """Verify dialect_name returns correct database dialect.

        Given: PostgreSQL repository,
        When: dialect_name is accessed,
        Then: Returns 'postgresql'.
        """
        assert mock_postgres_repo.dialect_name == "postgresql"


@pytest.mark.asyncio
async def test_dispose_repositories_awaits_coroutine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify dispose_repositories awaits async dispose methods."""
    repo._repository_cache.clear()
    disposed: list[bool] = []

    async def _async_dispose() -> None:
        disposed.append(True)

    class _Repo:
        def __init__(self) -> None:
            self.engine = SimpleNamespace(dispose=_async_dispose)

    repo_module._repository_cache["sqlite:///:memory:"] = cast(repo_module.Repository, _Repo())
    await dispose_repositories()
    assert disposed == [True]
    assert repo_module._repository_cache == {}


class _MinimalRepository(Repository):
    def session(self) -> Any:
        raise NotImplementedError

    async def create_all(self) -> None:
        """Intentionally empty async stub for testing."""
        pass

    @property
    def dialect_name(self) -> str:
        return "sqlite"

    async def list_inactive_user_public_ids(self, user_public_ids: list[str]) -> list[str]:
        del user_public_ids
        return []

    async def get_active_user_public_id_by_username(
        self, username: str, as_of: datetime
    ) -> str | None:
        del username, as_of
        return None

    async def get_latest_candle_ids(
        self, as_of: datetime
    ) -> dict[tuple[str, str], tuple[datetime, str]]:
        return {}

    async def get_latest_fresh_tick_marks(
        self,
        instruments: Sequence[str],
        exchange: AllExchange,
        as_of: datetime,
        max_age: timedelta,
    ) -> dict[str, tuple[float, datetime]]:
        del instruments, exchange, as_of, max_age
        return {}

    async def filter_missing_candles(self, rows: list[CandleUpsertRow]) -> list[CandleUpsertRow]:
        """Return the original candidates for the nonpersistent repository stub."""
        return rows

    async def insert_missing_candles(
        self, rows: list[CandleUpsertRow], session: AsyncSession | None = None
    ) -> list[CandleUpsertRow]:
        """Return no inserted rows for the minimal repository."""
        del rows, session
        return []

    async def correct_false_zero_candles(
        self, rows: list[CandleUpsertRow], *, dry_run: bool = False
    ) -> list[CandleUpsertRow]:
        """Return no corrected rows for the minimal repository."""
        del rows, dry_run
        return []

    async def upsert_historical_synthesized_candles(self, rows: list[CandleUpsertRow]) -> int:
        """Return no historical changes for the minimal repository."""
        del rows
        return 0

    async def commit_repaired_synthesized_candle(
        self, row: CandleUpsertRow, sources: frozenset[RepairSourceVersion]
    ) -> bool:
        """Report unchanged sources without writing for the minimal repository."""
        del row, sources
        return True

    async def upsert_candles(
        self, rows: list[dict[str, Any]], session: AsyncSession | None = None
    ) -> int:
        del session
        return 0

    async def upsert_shadow_candles(
        self, rows: list[ShadowCandleUpsertRow], session: AsyncSession | None = None
    ) -> int:
        del rows, session
        return 0

    async def upsert_trades(
        self, rows: list[dict[str, Any]], session: AsyncSession | None = None
    ) -> int:
        del session
        return 0

    async def upsert_ticks(self, rows: list[dict[str, Any]]) -> int:
        return 0

    async def ensure_instrument(
        self,
        symbol_public_id: str,
        exchange: str,
        session_id: str,
        sequence_id: int,
        timestamp: datetime,
    ) -> tuple[int, str]:
        return (0, "stub-public-id")

    async def revise_instrument(
        self,
        instrument_public_id: str,
        symbol_public_id: str,
        exchange: str,
        session_id: str,
        sequence_id: int,
        timestamp: datetime,
    ) -> int:
        return 0

    async def insert_order(
        self,
        row: OrderInsertRow | None = None,
        **kwargs: Unpack[OrderInsertRow],
    ) -> tuple[int, str]:
        return (0, "stub-public-id")

    async def update_order(
        self,
        order_id: int,
        status: str,
        updated_at: datetime,
        session_id: str,
        sequence_id: int,
        timestamp: datetime,
        exchange_order_id: str | None = None,
        error: str | None = None,
        filled_size: float | None = None,
        average_price: float | None = None,
    ) -> int:
        """Update order - no-op returning 0."""
        return 0

    async def insert_execution(
        self,
        row: ExecutionInsertRow | None = None,
        **kwargs: Unpack[ExecutionInsertRow],
    ) -> int:
        return 0

    async def revise_instrument_spec(
        self,
        instrument_public_id: str,
        session_id: str,
        sequence_id: int,
        timestamp: datetime,
        spec: InstrumentSpecInput,
    ) -> int:
        return 0

    async def upsert_spot_asset_precision_evidence(
        self,
        row: SpotAssetPrecisionEvidenceUpsertRow,
    ) -> int:
        """Upsert no spot precision evidence for the minimal repository."""
        del row
        return 0

    async def get_spot_asset_precision_evidence(
        self,
        exchange: str,
        assets: Sequence[str],
        as_of: datetime,
    ) -> dict[str, SpotAssetPrecisionEvidenceRow]:
        """Read no spot precision evidence for the minimal repository."""
        del exchange, assets, as_of
        return {}

    async def get_candles(
        self,
        instrument: str,
        timeframe: str,
        start: datetime,
        end: datetime,
        exchange: str,
        as_of: datetime,
        limit: int | None = None,
        order: str = "asc",
    ) -> list[dict[str, Any]]:
        return []

    async def get_candle_window_for_active_symbol(
        self,
        query: CandleWindowQuery,
    ) -> list[CandleRow] | None:
        """Return an active target with no candles for the minimal boundary."""
        del query
        return []

    async def iter_trades(
        self,
        instrument: str,
        start: datetime,
        end: datetime,
        exchange: str,
        as_of: datetime,
    ) -> AsyncIterator[dict[str, Any]]:
        for row in self._empty_stub_iter():
            yield row

    async def iter_exchange_trades(
        self,
        exchange: str,
        start: datetime,
        end: datetime,
        as_of: datetime,
        instrument_public_ids: list[str] | None = None,
    ) -> AsyncIterator[tuple[str, TradeRow]]:
        del exchange, start, end, as_of, instrument_public_ids
        for row in self._empty_exchange_trade_iter():
            yield row

    async def get_market_snapshots(
        self,
        instrument_public_ids: list[str],
        start: datetime,
        end: datetime,
        as_of: datetime,
    ) -> list[dict[str, Any]]:
        return []

    async def iter_market_snapshots(
        self,
        instrument_public_ids: list[str],
        start: datetime,
        end: datetime,
        as_of: datetime,
    ) -> AsyncIterator[dict[str, Any]]:
        for row in self._empty_stub_iter():
            yield row

    @staticmethod
    def _empty_stub_iter() -> list[dict[str, Any]]:
        """Return an empty iterable so the streaming stubs are real generators."""
        return []

    @staticmethod
    def _empty_exchange_trade_iter() -> list[tuple[str, TradeRow]]:
        return []

    async def upsert_market_snapshots(self, rows: list[dict[str, Any]]) -> int:
        return 0

    async def get_exchanges(self, as_of: datetime) -> list[str]:
        return []

    async def get_exchange_instruments(self, exchange: str, as_of: datetime) -> list[str]:
        return []

    async def get_signals(
        self,
        since: datetime,
        limit: int,
        as_of: datetime,
        instrument: str | None = None,
        strategy: str | None = None,
        exchange: str | None = None,
    ) -> list[dict[str, Any]]:
        return []

    async def get_orders(
        self,
        limit: int,
        offset: int,
        as_of: datetime,
        symbol: str | None = None,
        exchange: str | None = None,
    ) -> list[dict[str, Any]]:
        return []

    async def get_executions(self, limit: int, as_of: datetime) -> list[dict[str, Any]]:
        return []

    async def get_positions(self, as_of: datetime) -> list[dict[str, Any]]:
        return []

    async def get_settings(
        self, as_of: datetime, category: str | None = None
    ) -> list[dict[str, Any]]:
        return []

    async def get_setting_by_key(self, key: str, as_of: datetime) -> dict[str, Any] | None:
        return None

    async def get_setting_categories(self, as_of: datetime) -> list[str]:
        return []

    async def get_undispatched_commands(
        self,
        as_of: datetime,
        limit: int = 10,
        offset: int = 0,
        *,
        after: tuple[datetime, str, int] | None = None,
        newest_first: bool = False,
    ) -> list[TradeCommandRow]:
        del as_of, limit, offset, after, newest_first
        return []


class TestWhereActive:
    """Tests for the where_active temporal filter helpers."""

    def test_where_active_now_returns_two_clauses(self) -> None:
        """where_active_now returns a tuple of exactly two filter clauses.

        Given: A model with timestamp and known_to columns,
        When: where_active_now is called,
        Then: Returns a tuple of two SQLAlchemy filter expressions.
        """
        clauses = where_active_now(MarketSnapshot)
        assert len(clauses) == 2

    def test_where_active_now_uses_current_time(self) -> None:
        """where_active_now uses current time for filtering.

        Given: A model with temporal columns,
        When: where_active_now is called,
        Then: The filter clauses reference the current UTC time.
        """
        ts_clause, known_to_clause = where_active_now(MarketSnapshot)
        assert ts_clause is not None
        assert known_to_clause is not None

    def test_where_active_with_explicit_time(self) -> None:
        """where_active uses the provided time for filtering.

        Given: A model and a specific point-in-time,
        When: where_active is called with at=some_time,
        Then: The clauses filter using that specific time.
        """
        fixed_time = datetime(2026, 6, 15, 12, 0, 0, tzinfo=UTC)
        ts_clause, known_to_clause = where_active(MarketSnapshot, at=fixed_time)
        assert "timestamp" in str(ts_clause)
        assert "known_to" in str(known_to_clause)


async def _seed_full_repo(tmp_path: Path) -> tuple[SQLAlchemyRepository, str, str]:
    """Seed a repository with symbol, alias, instrument, and related records.

    Returns (repo, symbol_public_id, instrument_public_id).
    """
    db_path = tmp_path / "rest_repo.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime(2024, 1, 1, tzinfo=UTC)
    async with r.session() as s:
        sym = Symbol(
            native_symbol="BTC-USD",
            base="BTC",
            quote="USD",
            asset_type="crypto",
            created_at=now,
            timestamp=now,
            session_id="s1",
            sequence_id=1,
        )
        s.add(sym)
        await s.commit()
        await s.refresh(sym)
        alias = SymbolAlias(
            symbol_public_id=sym.public_id,
            exchange="kraken",
            exchange_symbol="XXBTZUSD",
            channel="ws",
            created_at=now,
            timestamp=now,
            session_id="s1",
            sequence_id=2,
        )
        s.add(alias)
        await s.commit()
    _, inst_pid = await r.ensure_instrument(
        symbol_public_id=sym.public_id,
        exchange="kraken",
        session_id="s1",
        sequence_id=3,
        timestamp=now,
    )
    return r, sym.public_id, inst_pid


async def _seed_duplicate_exchange_alias(
    r: SQLAlchemyRepository,
    symbol_public_id: str,
) -> None:
    """Add a REST alias duplicating the active exchange and symbol projections.

    Args:
        r: Repository already seeded with the symbol's WebSocket alias.
        symbol_public_id: Logical symbol identity shared by both aliases.
    """
    now = datetime(2024, 1, 1, tzinfo=UTC)
    async with r.session() as s:
        s.add(
            SymbolAlias(
                symbol_public_id=symbol_public_id,
                exchange="kraken",
                exchange_symbol="XXBTZUSD",
                channel="rest",
                created_at=now,
                timestamp=now,
                session_id="s1",
                sequence_id=4,
            )
        )
        await s.commit()


async def _collect_exchange_trades(
    r: SQLAlchemyRepository,
    exchange: str,
    start: datetime,
    end: datetime,
    as_of: datetime,
    instrument_public_ids: list[str] | None = None,
) -> list[tuple[str, TradeRow]]:
    """Collect the exchange trade async iterator for assertions."""
    rows: list[tuple[str, TradeRow]] = []
    async for row in r.iter_exchange_trades(
        exchange=exchange,
        start=start,
        end=end,
        as_of=as_of,
        instrument_public_ids=instrument_public_ids,
    ):
        rows.append(row)
    return rows


@pytest.mark.asyncio
async def test_get_exchanges_returns_active(tmp_path: Path) -> None:
    """Verify get_exchanges returns distinct active exchange names.

    Given: Repository with active WebSocket and REST aliases on one exchange,
    When: get_exchanges is called,
    Then: Returns the exchange name once.
    """
    r, symbol_public_id, _ = await _seed_full_repo(tmp_path)
    await _seed_duplicate_exchange_alias(r, symbol_public_id)
    result = await r.get_exchanges(as_of=datetime.now(UTC))
    assert result == ["kraken"]


@pytest.mark.asyncio
async def test_get_exchange_instruments_returns_symbols(tmp_path: Path) -> None:
    """Verify get_exchange_instruments returns native symbols for exchange.

    Given: Repository with WebSocket and REST aliases for one Kraken symbol,
    When: get_exchange_instruments is called for kraken,
    Then: Returns 'BTC-USD' once.
    """
    r, symbol_public_id, _ = await _seed_full_repo(tmp_path)
    await _seed_duplicate_exchange_alias(r, symbol_public_id)
    result = await r.get_exchange_instruments("kraken", as_of=datetime.now(UTC))
    assert result == ["BTC-USD"]


@pytest.mark.asyncio
async def test_get_signals_returns_data(tmp_path: Path) -> None:
    """Verify get_signals returns signal dicts with instrument info.

    Given: Repository with signal record,
    When: get_signals is called,
    Then: Returns denormalized signal dicts.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Signal(
                instrument_public_id=inst_pid,
                wallet_public_id="00000000-0000-7000-8000-000000000001",
                strategy_name="rsi",
                side="buy",
                strength=0.9,
                reason="oversold",
                price=50000.0,
                fired_at=now - timedelta(minutes=5),
                timestamp=now,
                session_id="s1",
                sequence_id=10,
            )
        )
        await s.commit()
    result = await r.get_signals(since=now - timedelta(hours=1), limit=10, as_of=now)
    assert len(result) == 1
    assert result[0]["instrument"] == "BTC-USD"
    assert result[0]["exchange"] == "kraken"
    assert result[0]["strategy_name"] == "rsi"


@pytest.mark.asyncio
async def test_get_signals_filters_by_exchange(tmp_path: Path) -> None:
    """Verify get_signals filters by exchange.

    Given: Repository with signal on kraken,
    When: get_signals is called with exchange='walutomat',
    Then: Returns empty list.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Signal(
                instrument_public_id=inst_pid,
                wallet_public_id="00000000-0000-7000-8000-000000000001",
                strategy_name="rsi",
                side="buy",
                strength=0.9,
                reason="oversold",
                price=50000.0,
                fired_at=now - timedelta(minutes=5),
                timestamp=now,
                session_id="s1",
                sequence_id=10,
            )
        )
        await s.commit()
    result = await r.get_signals(
        since=now - timedelta(hours=1), limit=10, as_of=now, exchange="walutomat"
    )
    assert len(result) == 0


@pytest.mark.asyncio
async def test_get_orders_returns_data(tmp_path: Path) -> None:
    """Verify get_orders returns order dicts with instrument info.

    Given: Repository with order record,
    When: get_orders is called,
    Then: Returns denormalized order dicts.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c1",
        exchange_order_id="e1",
        created_at=now,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status="open",
        session_id="s1",
        sequence_id=20,
        timestamp=now,
    )
    result = await r.get_orders(limit=10, offset=0, as_of=now)
    assert len(result) == 1
    assert result[0]["instrument"] == "BTC-USD"
    assert result[0]["exchange"] == "kraken"
    assert result[0]["side"] == "buy"


@pytest.mark.asyncio
async def test_get_orders_filters_by_exchange(tmp_path: Path) -> None:
    """Verify get_orders filters by exchange.

    Given: Repository with order on kraken,
    When: get_orders is called with exchange='walutomat',
    Then: Returns empty list.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c1",
        exchange_order_id="e1",
        created_at=now,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status="open",
        session_id="s1",
        sequence_id=20,
        timestamp=now,
    )
    result = await r.get_orders(limit=10, offset=0, as_of=now, exchange="walutomat")
    assert len(result) == 0


@pytest.mark.asyncio
async def test_insert_order_persists_leverage_and_reduce_only(tmp_path: Path) -> None:
    """Verify insert_order persists all requested execution modifiers.

    Given: Repository,
    When: insert_order is called with leverage and both order flags,
    Then: get_orders returns those values on the row.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c-lev",
        exchange_order_id="e-lev",
        created_at=now,
        side="sell",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status="open",
        session_id="s1",
        sequence_id=30,
        timestamp=now,
        leverage=3,
        reduce_only=True,
        post_only=True,
    )
    result = await r.get_orders(limit=10, offset=0, as_of=now)
    assert len(result) == 1
    assert result[0]["leverage"] == 3
    assert result[0]["reduce_only"] is True
    assert result[0]["post_only"] is True


@pytest.mark.asyncio
async def test_insert_order_defaults_leverage_and_reduce_only(tmp_path: Path) -> None:
    """Verify insert_order defaults leverage to None and reduce_only to False.

    Given: Repository,
    When: insert_order is called without leverage/reduce_only kwargs,
    Then: get_orders returns leverage=None and reduce_only=False.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c-default",
        exchange_order_id="e-default",
        created_at=now,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status="open",
        session_id="s1",
        sequence_id=31,
        timestamp=now,
    )
    result = await r.get_orders(limit=10, offset=0, as_of=now)
    assert len(result) == 1
    assert result[0]["leverage"] is None
    assert result[0]["reduce_only"] is False
    assert result[0]["post_only"] is False


@pytest.mark.asyncio
async def test_insert_order_rejects_row_and_kwargs_combination(tmp_path: Path) -> None:
    """Verify insert_order rejects passing both row and keyword fields.

    Given: An order payload dict and duplicated keyword fields,
    When: insert_order is called with both forms,
    Then: A ValueError is raised before any database write occurs.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'guard_order.db'}")
    now = datetime.now(UTC)
    row: OrderInsertRow = {
        "instrument_public_id": "inst-guard",
        "wallet_public_id": "00000000-0000-7000-8000-000000000001",
        "client_order_id": "guard-order",
        "exchange_order_id": None,
        "created_at": now,
        "side": "buy",
        "order_type": "limit",
        "price": 50000.0,
        "size": 1.0,
        "status": "open",
        "session_id": "s1",
        "sequence_id": 99,
        "timestamp": now,
    }

    with pytest.raises(
        ValueError, match="insert_order accepts either row or keyword fields, not both"
    ):
        await repo.insert_order(
            row=row,
            instrument_public_id=row["instrument_public_id"],
            wallet_public_id=row["wallet_public_id"],
            client_order_id=row["client_order_id"],
            exchange_order_id=row["exchange_order_id"],
            created_at=row["created_at"],
            side=row["side"],
            order_type=row["order_type"],
            price=row["price"],
            size=row["size"],
            status=row["status"],
            session_id=row["session_id"],
            sequence_id=row["sequence_id"],
            timestamp=row["timestamp"],
        )


@pytest.mark.asyncio
async def test_insert_execution_rejects_row_and_kwargs_combination(tmp_path: Path) -> None:
    """Verify insert_execution rejects passing both row and keyword fields.

    Given: An execution payload dict and duplicated keyword fields,
    When: insert_execution is called with both forms,
    Then: A ValueError is raised before any database write occurs.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'guard_execution.db'}")
    now = datetime.now(UTC)
    row: ExecutionInsertRow = {
        "order_public_id": "order-guard",
        "wallet_public_id": "00000000-0000-7000-8000-000000000001",
        "timestamp": now,
        "side": "buy",
        "status": "filled",
        "price": 50000.0,
        "size": 1.0,
        "fee": 1.0,
        "fee_asset": "USD",
        "session_id": "s1",
        "sequence_id": 100,
    }

    with pytest.raises(
        ValueError,
        match="insert_execution accepts either row or keyword fields, not both",
    ):
        await repo.insert_execution(
            row=row,
            order_public_id=row["order_public_id"],
            wallet_public_id=row["wallet_public_id"],
            timestamp=row["timestamp"],
            side=row["side"],
            status=row["status"],
            price=row["price"],
            size=row["size"],
            fee=row["fee"],
            fee_asset=row["fee_asset"],
            session_id=row["session_id"],
            sequence_id=row["sequence_id"],
        )


@pytest.mark.asyncio
async def test_update_order_carries_forward_leverage_and_reduce_only(tmp_path: Path) -> None:
    """Verify the order history preserves requested execution modifiers.

    Given: A stored order with leverage=5 and both flags requested,
    When: update_order is called twice (first to partially_filled, then to filled),
    Then: After both updates, get_orders still returns leverage=5 and both flags
        because update_order carries forward the immutable margin/intent fields when
        constructing the new SCD2 row.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    base_ts = datetime.now(UTC)
    order_id, _ = await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c-carry",
        exchange_order_id="e-carry",
        created_at=base_ts,
        side="sell",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status="open",
        session_id="s1",
        sequence_id=40,
        timestamp=base_ts,
        leverage=5,
        reduce_only=True,
        post_only=True,
    )
    v2 = await r.update_order(
        order_id=order_id,
        status="partially_filled",
        updated_at=base_ts + timedelta(milliseconds=1),
        session_id="s1",
        sequence_id=41,
        timestamp=base_ts + timedelta(milliseconds=1),
        filled_size=0.5,
        average_price=49999.0,
    )
    await r.update_order(
        order_id=v2,
        status="filled",
        updated_at=base_ts + timedelta(milliseconds=2),
        session_id="s1",
        sequence_id=42,
        timestamp=base_ts + timedelta(milliseconds=2),
        filled_size=1.0,
        average_price=49999.0,
    )
    result = await r.get_orders(limit=10, offset=0, as_of=base_ts + timedelta(milliseconds=3))
    assert len(result) == 1
    assert result[0]["status"] == "filled"
    assert result[0]["leverage"] == 5
    assert result[0]["reduce_only"] is True
    assert result[0]["post_only"] is True


@pytest.mark.asyncio
async def test_get_executions_returns_data(tmp_path: Path) -> None:
    """Verify get_executions returns execution dicts.

    Given: Repository with order and execution records,
    When: get_executions is called,
    Then: Returns denormalized execution dicts.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    _, order_pid = await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c1",
        exchange_order_id="e1",
        created_at=now,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status="filled",
        session_id="s1",
        sequence_id=20,
        timestamp=now,
    )
    await r.insert_execution(
        order_public_id=order_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        timestamp=now,
        side="buy",
        status="filled",
        price=50000.0,
        size=1.0,
        fee=10.0,
        fee_asset="USD",
        session_id="s1",
        sequence_id=21,
    )
    result = await r.get_executions(limit=10, as_of=now)
    assert len(result) == 1
    assert result[0]["instrument"] == "BTC-USD"
    assert result[0]["exchange"] == "kraken"


@pytest.mark.asyncio
async def test_get_active_orders_for_recovery(tmp_path: Path) -> None:
    """Verify get_active_orders_for_recovery returns only active orders.

    Given: Repository with one open and one closed order on kraken,
    When: get_active_orders_for_recovery is called,
    Then: Only the open order is returned.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c-open",
        exchange_order_id="e-open",
        created_at=now,
        side="buy",
        order_type="market",
        price=None,
        size=1.0,
        status="open",
        session_id="s1",
        sequence_id=20,
        timestamp=now,
    )
    await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c-closed",
        exchange_order_id="e-closed",
        created_at=now,
        side="sell",
        order_type="limit",
        price=51000.0,
        size=0.5,
        status="closed",
        session_id="s1",
        sequence_id=21,
        timestamp=now,
    )
    result = await r.get_active_orders_for_recovery(exchange="kraken", as_of=now)
    assert len(result) == 1
    assert result[0]["client_order_id"] == "c-open"
    assert result[0]["status"] == "open"
    row_id = result[0]["id"]
    assert isinstance(row_id, int)
    later = now + timedelta(seconds=1)
    await r.update_order(
        row_id,
        status="canceled",
        updated_at=later,
        session_id="s1",
        sequence_id=22,
        timestamp=later,
    )
    after = await r.get_active_orders_for_recovery(exchange="kraken", as_of=later)
    assert after == []


@pytest.mark.asyncio
async def test_get_active_orders_for_recovery_is_clock_free(tmp_path: Path) -> None:
    """A skew-stamped open order is still discovered at recovery.

    Given: an open order whose row timestamp sits five minutes AHEAD of
        the recovery clock (a skewed writer — the Phase-0 bug class),
    When: get_active_orders_for_recovery runs with the earlier clock,
    Then: the order is returned — recovery reads the current-version
        sentinel, never a caller-clock temporal window, because hiding
        an open order would uninstall its pending route and let its
        later fill scope-route into a sibling shard.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    ahead = now + timedelta(minutes=5)
    await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c-skewed",
        exchange_order_id="e-skewed",
        created_at=ahead,
        side="buy",
        order_type="market",
        price=None,
        size=1.0,
        status="open",
        session_id="s1",
        sequence_id=30,
        timestamp=ahead,
    )
    result = await r.get_active_orders_for_recovery(exchange="kraken", as_of=now)
    assert [row["client_order_id"] for row in result] == ["c-skewed"]


@pytest.mark.asyncio
async def test_get_executions_for_recovery(tmp_path: Path) -> None:
    """Verify get_executions_for_recovery returns all executions in ASC order.

    Given: Repository with two executions,
    When: get_executions_for_recovery is called,
    Then: Both are returned in chronological order.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    _, order_pid = await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c1",
        exchange_order_id="e1",
        created_at=now,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status="filled",
        session_id="s1",
        sequence_id=20,
        timestamp=now,
    )
    await r.insert_execution(
        order_public_id=order_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        timestamp=now,
        side="buy",
        status="partial",
        price=50000.0,
        size=0.5,
        fee=5.0,
        fee_asset="USD",
        session_id="s1",
        sequence_id=21,
    )
    await r.insert_execution(
        order_public_id=order_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        timestamp=now,
        side="buy",
        status="filled",
        price=50100.0,
        size=0.5,
        fee=5.0,
        fee_asset="USD",
        session_id="s1",
        sequence_id=22,
    )
    result = await r.get_executions_for_recovery(as_of=now, exchange="kraken")
    assert len(result) == 2
    assert result[0]["size"] == pytest.approx(0.5)
    assert result[1]["size"] == pytest.approx(0.5)


@pytest.mark.asyncio
async def test_get_executions_for_recovery_filters_instrument(tmp_path: Path) -> None:
    """Verify get_executions_for_recovery filters by instrument.

    Given: Repository with execution for BTC-USD,
    When: get_executions_for_recovery is called with instrument=ETH-USD,
    Then: Returns empty list.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    _, order_pid = await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c1",
        exchange_order_id="e1",
        created_at=now,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status="filled",
        session_id="s1",
        sequence_id=20,
        timestamp=now,
    )
    await r.insert_execution(
        order_public_id=order_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        timestamp=now,
        side="buy",
        status="filled",
        price=50000.0,
        size=1.0,
        fee=10.0,
        fee_asset="USD",
        session_id="s1",
        sequence_id=21,
    )
    result = await r.get_executions_for_recovery(as_of=now, instrument="ETH-USD")
    assert len(result) == 0


@pytest.mark.asyncio
async def test_get_active_orders_for_recovery_filters_by_wallet(tmp_path: Path) -> None:
    """``wallet_public_id`` filter scopes recovery to one wallet.

    Given: Two active orders on the same exchange tagged with two
        different ``wallet_public_id`` values via direct SCD2 update,
    When: ``get_active_orders_for_recovery`` is called with
        ``wallet_public_id=wallet_a``,
    Then: Only the order tagged ``wallet_a`` is returned, exercising
        the new ``Order.wallet_public_id == wallet_public_id`` clause
        added.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    wallet_a = "00000000-0000-7000-8000-0000000000a1"
    wallet_b = "00000000-0000-7000-8000-0000000000b2"
    _, pid_a = await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c-wallet-a",
        exchange_order_id="e-wallet-a",
        created_at=now,
        side="buy",
        order_type="market",
        price=None,
        size=1.0,
        status="open",
        session_id="s1",
        sequence_id=30,
        timestamp=now,
    )
    _, pid_b = await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c-wallet-b",
        exchange_order_id="e-wallet-b",
        created_at=now,
        side="sell",
        order_type="limit",
        price=51000.0,
        size=0.5,
        status="open",
        session_id="s1",
        sequence_id=31,
        timestamp=now,
    )
    async with r.session() as s:
        await s.execute(
            text("UPDATE orders SET wallet_public_id=:w_a WHERE public_id=:pid_a"),
            {"w_a": wallet_a, "pid_a": pid_a},
        )
        await s.execute(
            text("UPDATE orders SET wallet_public_id=:w_b WHERE public_id=:pid_b"),
            {"w_b": wallet_b, "pid_b": pid_b},
        )
        await s.commit()
    filtered = await r.get_active_orders_for_recovery(
        exchange="kraken", as_of=now, wallet_public_id=wallet_a
    )
    assert len(filtered) == 1
    assert filtered[0]["client_order_id"] == "c-wallet-a"
    assert filtered[0]["wallet_public_id"] == wallet_a
    legacy = await r.get_active_orders_for_recovery(exchange="kraken", as_of=now)
    assert len(legacy) == 2
    assert {row["client_order_id"] for row in legacy} == {"c-wallet-a", "c-wallet-b"}
    every_exchange = await r.get_active_orders_for_recovery(exchange=None, as_of=now)
    assert len(every_exchange) == 2
    assert {row["client_order_id"] for row in every_exchange} == {"c-wallet-a", "c-wallet-b"}


@pytest.mark.asyncio
async def test_get_executions_for_recovery_filters_by_wallet(tmp_path: Path) -> None:
    """``wallet_public_id`` filter scopes execution recovery.

    Given: Two executions inserted under two distinct wallet lineages —
        each order carries its own wallet and the fenced ingest stamps the
        matching ``wallet_public_id`` on the fill,
    When: ``get_executions_for_recovery`` is called with
        ``wallet_public_id=wallet_a``,
    Then: Only the execution tagged ``wallet_a`` is returned and the
        legacy default still returns both rows.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    wallet_a = "00000000-0000-7000-8000-0000000000a1"
    wallet_b = "00000000-0000-7000-8000-0000000000b2"
    _, order_a = await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id=wallet_a,
        client_order_id="c-exec-a",
        exchange_order_id="e-exec-a",
        created_at=now,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status="filled",
        session_id="s1",
        sequence_id=40,
        timestamp=now,
    )
    _, order_b = await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id=wallet_b,
        client_order_id="c-exec-b",
        exchange_order_id="e-exec-b",
        created_at=now,
        side="sell",
        order_type="limit",
        price=51000.0,
        size=1.0,
        status="filled",
        session_id="s1",
        sequence_id=41,
        timestamp=now,
    )
    await r.insert_execution(
        order_public_id=order_a,
        wallet_public_id=wallet_a,
        timestamp=now,
        side="buy",
        status="filled",
        price=50000.0,
        size=1.0,
        fee=5.0,
        fee_asset="USD",
        session_id="s1",
        sequence_id=42,
    )
    await r.insert_execution(
        order_public_id=order_b,
        wallet_public_id=wallet_b,
        timestamp=now,
        side="sell",
        status="filled",
        price=51000.0,
        size=1.0,
        fee=5.0,
        fee_asset="USD",
        session_id="s1",
        sequence_id=43,
    )
    filtered = await r.get_executions_for_recovery(
        as_of=now, exchange="kraken", wallet_public_id=wallet_a
    )
    assert len(filtered) == 1
    assert filtered[0]["client_order_id"] == "c-exec-a"
    assert filtered[0]["wallet_public_id"] == wallet_a
    legacy = await r.get_executions_for_recovery(as_of=now, exchange="kraken")
    assert len(legacy) == 2
    assert {row["client_order_id"] for row in legacy} == {"c-exec-a", "c-exec-b"}


@pytest.mark.asyncio
async def test_get_positions_returns_data(tmp_path: Path) -> None:
    """Verify get_positions returns position dicts.

    Given: Repository with position record,
    When: get_positions is called,
    Then: Returns denormalized position dicts.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Position(
                instrument_public_id=inst_pid,
                wallet_public_id="",
                quantity=1.5,
                average_price=48000.0,
                unrealized_pnl=3000.0,
                realized_pnl=500.0,
                timestamp=now,
                session_id="s1",
                sequence_id=30,
            )
        )
        await s.commit()
    result = await r.get_positions(as_of=now)
    assert len(result) == 1
    assert result[0]["instrument"] == "BTC-USD"
    assert result[0]["quantity"] == 1.5


@pytest.mark.asyncio
async def test_get_candles_with_limit_and_order(tmp_path: Path) -> None:
    """Verify get_candles supports limit and order params.

    Given: Repository with multiple candles,
    When: get_candles is called with limit=1 and order='desc',
    Then: Returns only the latest candle.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    base = now - timedelta(hours=2)
    rows = [
        {
            "instrument_public_id": inst_pid,
            "timeframe": "1h",
            "open_at": base,
            "timestamp": now,
            "open": 10.0,
            "high": 12.0,
            "low": 9.0,
            "close": 11.0,
            "volume": 100.0,
            "vwap": 10.5,
            "trades": 5,
            "session_id": "s1",
            "sequence_id": 40,
        },
        {
            "instrument_public_id": inst_pid,
            "timeframe": "1h",
            "open_at": base + timedelta(hours=1),
            "timestamp": now,
            "open": 11.0,
            "high": 13.0,
            "low": 10.0,
            "close": 12.0,
            "volume": 200.0,
            "vwap": 11.5,
            "trades": 8,
            "session_id": "s1",
            "sequence_id": 41,
        },
    ]
    await r.upsert_candles(rows)
    result = await r.get_candles(
        "BTC-USD",
        "1h",
        start=base,
        end=base + timedelta(hours=2),
        exchange="kraken",
        as_of=now,
        limit=1,
        order="desc",
    )
    assert len(result) == 1
    assert result[0]["close"] == 12.0


@pytest.mark.asyncio
async def test_get_candles_latest_mode(tmp_path: Path) -> None:
    """Verify get_candles works without start/end (latest-as-of mode).

    Given: Repository with candles,
    When: get_candles is called with limit only (start/end passed but not used as range),
    Then: Returns up to limit candles.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    rows = [
        {
            "instrument_public_id": inst_pid,
            "timeframe": "1m",
            "open_at": now - timedelta(minutes=i),
            "timestamp": now,
            "open": 10.0,
            "high": 12.0,
            "low": 9.0,
            "close": 11.0,
            "volume": 100.0,
            "vwap": 10.5,
            "trades": 5,
            "session_id": "s1",
            "sequence_id": 50 + i,
        }
        for i in range(5)
    ]
    await r.upsert_candles(rows)
    result = await r.get_candles(
        "BTC-USD",
        "1m",
        start=None,
        end=None,
        exchange="kraken",
        as_of=now,
        limit=3,
        order="desc",
    )
    assert len(result) == 3


@pytest.mark.asyncio
async def test_get_settings_returns_data(tmp_path: Path) -> None:
    """Verify get_settings returns setting dicts.

    Given: Repository with setting records,
    When: get_settings is called,
    Then: Returns setting dicts with all fields.
    """
    r, _, _ = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Setting(
                key="api_key",
                value="secret123",
                category="auth",
                description="API key",
                updated_by="admin",
                timestamp=now,
                session_id="s1",
                sequence_id=60,
            )
        )
        s.add(
            Setting(
                key="theme",
                value="dark",
                category="ui",
                description="UI theme",
                updated_by="admin",
                timestamp=now,
                session_id="s1",
                sequence_id=61,
            )
        )
        await s.commit()
    result = await r.get_settings(as_of=now)
    assert len(result) == 2
    keys = {s["key"] for s in result}
    assert keys == {"api_key", "theme"}


@pytest.mark.asyncio
async def test_get_settings_filters_by_category(tmp_path: Path) -> None:
    """Verify get_settings filters by category.

    Given: Settings in different categories,
    When: get_settings is called with category='auth',
    Then: Returns only auth settings.
    """
    r, _, _ = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Setting(
                key="api_key",
                value="secret",
                category="auth",
                description="key",
                updated_by="admin",
                timestamp=now,
                session_id="s1",
                sequence_id=60,
            )
        )
        s.add(
            Setting(
                key="theme",
                value="dark",
                category="ui",
                description="theme",
                updated_by="admin",
                timestamp=now,
                session_id="s1",
                sequence_id=61,
            )
        )
        await s.commit()
    result = await r.get_settings(as_of=now, category="auth")
    assert len(result) == 1
    assert result[0]["key"] == "api_key"


@pytest.mark.asyncio
async def test_get_setting_by_key_found(tmp_path: Path) -> None:
    """Verify get_setting_by_key returns setting dict when found.

    Given: Repository with a setting,
    When: get_setting_by_key is called with the key,
    Then: Returns the setting dict.
    """
    r, _, _ = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Setting(
                key="api_key",
                value="secret",
                category="auth",
                description="key",
                updated_by="admin",
                timestamp=now,
                session_id="s1",
                sequence_id=60,
            )
        )
        await s.commit()
    result = await r.get_setting_by_key("api_key", as_of=now)
    assert result is not None
    assert result["key"] == "api_key"
    assert result["value"] == "secret"


@pytest.mark.asyncio
async def test_get_setting_by_key_not_found(tmp_path: Path) -> None:
    """Verify get_setting_by_key returns None when not found.

    Given: Repository with no matching setting,
    When: get_setting_by_key is called,
    Then: Returns None.
    """
    r, _, _ = await _seed_full_repo(tmp_path)
    result = await r.get_setting_by_key("nonexistent", as_of=datetime.now(UTC))
    assert result is None


@pytest.mark.asyncio
async def test_get_active_setting_value_plaintext(tmp_path: Path) -> None:
    """Verify get_active_setting_value returns a plaintext value with False flag.

    Given: an active plaintext setting row,
    When: get_active_setting_value is called with the key,
    Then: it returns the stored value paired with is_encrypted False.
    """
    r, _, _ = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Setting(
                key="live_trading_mode",
                value="enabled",
                category="trading",
                description="mode",
                updated_by="admin",
                timestamp=now,
                session_id="s1",
                sequence_id=60,
            )
        )
        await s.commit()
    result = await r.get_active_setting_value("live_trading_mode")
    assert result == ("enabled", False)


@pytest.mark.asyncio
async def test_get_active_setting_value_encrypted_returns_raw_value(tmp_path: Path) -> None:
    """Verify get_active_setting_value returns the raw ciphertext plus the flag.

    Given: an active encrypted setting row (is_encrypted True),
    When: get_active_setting_value is called with the key,
    Then: it returns the RAW stored ciphertext and True — no decryption
        happens at the repository layer.
    """
    r, _, _ = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Setting(
                key="api_key",
                value="ciphertext-blob",
                category="auth",
                description="key",
                updated_by="admin",
                is_encrypted=True,
                timestamp=now,
                session_id="s1",
                sequence_id=60,
            )
        )
        await s.commit()
    result = await r.get_active_setting_value("api_key")
    assert result == ("ciphertext-blob", True)


@pytest.mark.asyncio
async def test_get_active_setting_value_missing_returns_none(tmp_path: Path) -> None:
    """Verify get_active_setting_value returns None when the key is absent.

    Given: a repository with no matching setting,
    When: get_active_setting_value is called,
    Then: it returns None.
    """
    r, _, _ = await _seed_full_repo(tmp_path)
    result = await r.get_active_setting_value("nonexistent")
    assert result is None


@pytest.mark.asyncio
async def test_get_active_setting_value_selects_open_version(tmp_path: Path) -> None:
    """Verify get_active_setting_value reads the OPEN SCD2 version only.

    Given: a closed historical row (known_to != KNOWN_TO_MAX) and an open
        row (known_to == KNOWN_TO_MAX) sharing the same key,
    When: get_active_setting_value is called,
    Then: it returns the open row's value, ignoring the superseded one.
    """
    r, _, _ = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Setting(
                key="live_trading_mode",
                value="halted",
                category="trading",
                description="mode",
                updated_by="admin",
                known_to=datetime(2023, 1, 1, tzinfo=UTC),
                timestamp=now,
                session_id="s1",
                sequence_id=60,
            )
        )
        s.add(
            Setting(
                key="live_trading_mode",
                value="enabled",
                category="trading",
                description="mode",
                updated_by="admin",
                timestamp=now,
                session_id="s1",
                sequence_id=61,
            )
        )
        await s.commit()
    result = await r.get_active_setting_value("live_trading_mode")
    assert result == ("enabled", False)


@pytest.mark.asyncio
async def test_get_setting_categories_returns_sorted(tmp_path: Path) -> None:
    """Verify get_setting_categories returns sorted distinct categories.

    Given: Settings in multiple categories,
    When: get_setting_categories is called,
    Then: Returns sorted list of category names.
    """
    r, _, _ = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Setting(
                key="k1",
                value="v1",
                category="ui",
                description="d",
                updated_by="admin",
                timestamp=now,
                session_id="s1",
                sequence_id=60,
            )
        )
        s.add(
            Setting(
                key="k2",
                value="v2",
                category="auth",
                description="d",
                updated_by="admin",
                timestamp=now,
                session_id="s1",
                sequence_id=61,
            )
        )
        await s.commit()
    result = await r.get_setting_categories(as_of=now)
    assert result == ["auth", "ui"]


@pytest.mark.asyncio
async def test_upsert_ticks_appends_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify upsert_ticks inserts all rows as append-only via Core bulk insert.

    Given: A repository session,
    When: upsert_ticks is called with two rows and no session arg,
    Then: A single ``session.execute`` call carries the parameter list,
        the transaction commits, and missing ``public_id`` values are
        auto-filled.
    """
    executed: list[Any] = []
    session = _DummyAsyncSession()

    async def capture(stmt: Any, params: Any | None = None) -> Any:
        executed.append((stmt, params))
        return SimpleNamespace(rowcount=1)

    session.execute = capture
    repo = _make_repo(lambda: _session_factory(session))
    ts = datetime(2024, 6, 1, tzinfo=UTC)
    rows: list[dict[str, Any]] = [
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0001",
            "timestamp": ts,
            "bid": 100.0,
            "ask": 101.0,
            "last": 100.5,
            "volume": 5.0,
            "session_id": "s1",
            "sequence_id": 1,
            "public_id": "tick-pub-1",
        },
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0001",
            "timestamp": ts,
            "bid": 100.5,
            "ask": 101.5,
            "last": 101.0,
            "volume": 3.0,
            "session_id": "s1",
            "sequence_id": 2,
        },
    ]
    result = await repo.upsert_ticks(rows)
    assert result == 2
    assert len(executed) == 1
    assert executed[0][1] == rows
    assert session.commit_called is True
    assert "public_id" in rows[1]


@pytest.mark.asyncio
async def test_upsert_ticks_with_caller_session_skips_internal_commit() -> None:
    """When a caller passes its own session, ``upsert_ticks`` defers the commit.

    Given: A caller-owned session passed explicitly,
    When: upsert_ticks is called,
    Then: The session is used for ``execute`` but ``commit`` is NOT
        called inside the repository — the caller owns the transaction
        boundary (publisher writer task's hot path).
    """
    executed: list[Any] = []
    session = _DummyAsyncSession()

    async def capture(stmt: Any, params: Any | None = None) -> Any:
        executed.append((stmt, params))
        return SimpleNamespace(rowcount=1)

    session.execute = capture
    repo = _make_repo(lambda: _session_factory(_DummyAsyncSession()))
    rows: list[dict[str, Any]] = [
        {
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0001",
            "timestamp": datetime(2024, 6, 1, tzinfo=UTC),
            "bid": 100.0,
            "ask": 101.0,
            "last": 100.5,
            "volume": 5.0,
            "session_id": "s1",
            "sequence_id": 1,
            "public_id": "tick-pub-1",
        },
    ]
    result = await repo.upsert_ticks(rows, session=cast(AsyncSession, session))
    assert result == 1
    assert len(executed) == 1
    assert session.commit_called is False


@pytest.mark.asyncio
async def test_upsert_ticks_returns_zero_for_empty() -> None:
    """Verify upsert_ticks returns 0 for empty input."""
    session = _DummyAsyncSession()
    repo = _make_repo(lambda: _session_factory(session))
    result = await repo.upsert_ticks([])
    assert result == 0
    assert session.commit_called is False


@pytest.mark.asyncio
async def test_get_ticks_returns_empty_when_instrument_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify get_ticks returns empty list when instrument is not found."""
    with patch("snapper.data.repository.create_async_engine"):
        repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    mock_inst_result = SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: None))

    async def _execute(*_: object, **__: object) -> SimpleNamespace:
        return mock_inst_result

    mock_session = AsyncMock()
    mock_session.execute.side_effect = _execute

    class _Ctx:
        async def __aenter__(self) -> Any:
            return mock_session

        async def __aexit__(self, *_: object) -> None:
            return None

    monkeypatch.setattr(repo, "session", lambda: _Ctx())
    result = await repo.get_ticks(
        "MISSING",
        datetime.now(UTC),
        datetime.now(UTC),
        exchange="kraken",
        as_of=datetime.now(UTC),
    )
    assert result == []


@pytest.mark.asyncio
async def test_get_ticks_returns_rows_when_instrument_found(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify get_ticks returns mapped rows when instrument exists."""
    with patch("snapper.data.repository.create_async_engine"):
        repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    ts = datetime(2024, 6, 1, tzinfo=UTC)
    mock_inst = SimpleNamespace(public_id="00000000-0000-4000-8000-0000000f0001")
    mock_inst_result = SimpleNamespace(scalars=lambda: SimpleNamespace(first=lambda: mock_inst))
    tick_row = SimpleNamespace(
        timestamp=ts,
        bid=100.0,
        ask=101.0,
        last=100.5,
        volume=5.0,
        public_id="tick-pub-1",
        session_id="s1",
        sequence_id=1,
    )
    mock_query_result = SimpleNamespace(all=lambda: [tick_row])
    call_count = 0

    async def _execute(*_: object, **__: object) -> SimpleNamespace:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            return mock_inst_result
        return mock_query_result

    mock_session = AsyncMock()
    mock_session.execute.side_effect = _execute

    class _Ctx:
        async def __aenter__(self) -> Any:
            return mock_session

        async def __aexit__(self, *_: object) -> None:
            return None

    monkeypatch.setattr(repo, "session", lambda: _Ctx())
    result = await repo.get_ticks(
        "BTC-USD",
        ts - timedelta(hours=1),
        ts + timedelta(hours=1),
        exchange="kraken",
        as_of=ts + timedelta(hours=1),
    )
    assert len(result) == 1
    assert result[0]["bid"] == 100.0
    assert result[0]["ask"] == 101.0
    assert result[0]["last"] == 100.5
    assert result[0]["volume"] == 5.0
    assert result[0]["public_id"] == "tick-pub-1"


@pytest.mark.asyncio
async def test_get_latest_fresh_tick_marks_handles_missing_and_valid_marks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep only usable marks from a batch and normalize their evidence times.

    Given: Ticks with a last price, a two-sided quote, an overflow and a missing bid,
    When: The repository resolves marks for the requested symbols,
    Then: It returns only the valid last price and midpoint with UTC timestamps.
    """
    with patch("snapper.data.repository.create_async_engine"):
        repo = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    ts = datetime(2026, 12, 30, 1, 17, tzinfo=UTC)
    max_age = timedelta(seconds=300)
    exchange = ExchangeEnum.KRAKEN_FUTURES
    assert await repo.get_latest_fresh_tick_marks([], exchange, ts, max_age) == {}

    mock_session = AsyncMock(spec=AsyncSession)

    @asynccontextmanager
    async def session() -> AsyncIterator[AsyncMock]:
        yield mock_session

    monkeypatch.setattr(repo, "session", session)
    naive_ts = datetime(2026, 12, 30, 1, 16)
    aware_ts = datetime(2026, 12, 30, 1, 16, 30, tzinfo=UTC)
    rows = [
        SimpleNamespace(
            native_symbol="ETH-USD-PERP", last=1540.25, bid=1540.0, ask=1540.5, timestamp=naive_ts
        ),
        SimpleNamespace(
            native_symbol="BTC-USD-PERP", last=None, bid=60000.0, ask=60002.0, timestamp=aware_ts
        ),
        SimpleNamespace(
            native_symbol="OVERFLOW-USD-PERP", last=None, bid=1e308, ask=1e308, timestamp=aware_ts
        ),
        SimpleNamespace(
            native_symbol="PARTIAL-USD-PERP", last=None, bid=None, ask=1541.0, timestamp=aware_ts
        ),
    ]
    mock_session.execute.return_value = SimpleNamespace(all=lambda: rows)
    observed = await repo.get_latest_fresh_tick_marks(
        ["ETH-USD-PERP", "BTC-USD-PERP", "OVERFLOW-USD-PERP", "PARTIAL-USD-PERP"],
        exchange,
        ts,
        max_age,
    )
    assert observed == {
        "ETH-USD-PERP": (1540.25, naive_ts.replace(tzinfo=UTC)),
        "BTC-USD-PERP": (60001.0, aware_ts),
    }


@pytest.mark.asyncio
async def test_get_latest_fresh_tick_marks_queries_newest_ticks_in_sqlite(tmp_path: Path) -> None:
    """Select the newest tick inside the inclusive five-minute window.

    Given: Two committed SQLite ticks for one instrument fifteen seconds apart,
    When: The observation time moves across both ends of the freshness window,
    Then: Both boundaries count and a tick even one microsecond outside is excluded.
    """
    repo, _sym_pid, inst_pid = await _seed_full_repo(tmp_path)
    first = datetime(2024, 1, 1, 12, tzinfo=UTC)
    latest = first + timedelta(seconds=15)
    max_age = timedelta(seconds=300)
    step = timedelta(microseconds=1)

    async def marks_at(as_of: datetime) -> dict[str, tuple[float, datetime]]:
        return await repo.get_latest_fresh_tick_marks(
            ["BTC-USD"], ExchangeEnum.KRAKEN, as_of, max_age
        )

    try:
        async with repo.session() as session, session.begin():
            for sequence, (timestamp, price) in enumerate(((first, 100.25), (latest, 101.75)), 1):
                session.add(
                    Tick(
                        instrument_public_id=inst_pid,
                        last=price,
                        volume=1.0,
                        timestamp=timestamp,
                        session_id="s1",
                        sequence_id=sequence,
                    )
                )

        assert await marks_at(first - step) == {}
        assert await marks_at(first) == {"BTC-USD": (100.25, first)}
        assert await marks_at(latest - step) == {"BTC-USD": (100.25, first)}
        assert await marks_at(latest) == {"BTC-USD": (101.75, latest)}
        assert await marks_at(latest + max_age) == {"BTC-USD": (101.75, latest)}
        assert await marks_at(latest + max_age + step) == {}
    finally:
        await repo.engine.dispose()


@pytest.mark.asyncio
async def test_get_ticks_respects_limit_and_iter_ticks_streams_all(tmp_path: Path) -> None:
    """Verify ``limit`` caps ``get_ticks`` while ``iter_ticks`` streams the full range.

    Given: A repository with 25 ticks for an instrument across one minute,
    When: ``get_ticks(..., limit=10)`` materialises the result,
    Then: Exactly 10 ticks come back ordered by timestamp ASC; the
        companion ``iter_ticks(...)`` async generator yields all 25
        ticks without materialising the list — proving the bounded
        list path and the unbounded stream path coexist correctly.
    """
    r, _sym_pid, inst_pid = await _seed_full_repo(tmp_path)
    base = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
    async with r.session() as s:
        for i in range(25):
            s.add(
                Tick(
                    instrument_public_id=inst_pid,
                    bid=100.0 + i,
                    ask=101.0 + i,
                    last=100.5 + i,
                    volume=1.0,
                    timestamp=base + timedelta(seconds=i),
                    session_id="s1",
                    sequence_id=100 + i,
                )
            )
        await s.commit()
    capped = await r.get_ticks(
        "BTC-USD",
        base,
        base + timedelta(seconds=30),
        exchange="kraken",
        as_of=base + timedelta(minutes=1),
        limit=10,
    )
    assert len(capped) == 10
    assert capped[0]["timestamp"] == base
    assert capped[-1]["timestamp"] == base + timedelta(seconds=9)
    streamed: list[TickRow] = []
    async for row in r.iter_ticks(
        "BTC-USD",
        base,
        base + timedelta(seconds=30),
        exchange="kraken",
        as_of=base + timedelta(minutes=1),
    ):
        streamed.append(row)
    assert len(streamed) == 25
    assert streamed[0]["timestamp"] == base
    assert streamed[-1]["timestamp"] == base + timedelta(seconds=24)


@pytest.mark.asyncio
async def test_iter_ticks_returns_empty_when_instrument_missing(tmp_path: Path) -> None:
    """``iter_ticks`` short-circuits when ``_resolve_active_instrument`` returns None.

    Given: A repo with no symbols / instruments,
    When: ``iter_ticks`` is called for an unknown instrument,
    Then: Generator yields zero rows (covers the ``inst is None``
        early return on the streaming path).
    """
    db_path = tmp_path / "iter_ticks_empty.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    base = datetime(2024, 1, 1, tzinfo=UTC)
    rows: list[TickRow] = []
    async for row in r.iter_ticks(
        "UNKNOWN-PAIR",
        base,
        base + timedelta(seconds=30),
        exchange="kraken",
        as_of=base + timedelta(minutes=1),
    ):
        rows.append(row)
    assert rows == []


@pytest.mark.asyncio
async def test_iter_market_snapshots_streams_in_timestamp_order(tmp_path: Path) -> None:
    """``iter_market_snapshots`` yields all rows in timestamp ASC without materialising.

    Given: A repository with 12 snapshots across two instruments,
    When: ``iter_market_snapshots`` is awaited for both instruments,
    Then: All 12 rows arrive in ascending ``timestamp`` order via the
        streaming path (covers the H8 paper-replay companion to
        :meth:`iter_ticks` / :meth:`iter_trades`).
    """
    r, _sym_pid, inst_pid = await _seed_full_repo(tmp_path)
    base = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
    sentinel_known_to = base + timedelta(hours=1)
    async with r.session() as s:
        for i in range(12):
            s.add(
                MarketSnapshot(
                    instrument_public_id=inst_pid,
                    bid=100.0 + i,
                    bid_volume=1.0,
                    ask=101.0 + i,
                    ask_volume=1.0,
                    last_price=100.5 + i,
                    volume_24h=10.0,
                    vwap_24h=100.0,
                    low_24h=99.0,
                    high_24h=102.0,
                    timestamp=base + timedelta(seconds=i),
                    known_to=sentinel_known_to,
                    session_id="s1",
                    sequence_id=200 + i,
                )
            )
        await s.commit()
    streamed: list[MarketSnapshotRow] = []
    async for row in r.iter_market_snapshots(
        [inst_pid],
        base,
        base + timedelta(seconds=20),
        as_of=base + timedelta(minutes=1),
    ):
        streamed.append(row)
    assert len(streamed) == 12
    assert streamed[0]["ts"] == base
    assert streamed[-1]["ts"] == base + timedelta(seconds=11)
    assert streamed[0]["instrument_public_id"] == inst_pid


@pytest.mark.asyncio
async def test_iter_market_snapshots_empty_instrument_list_short_circuits() -> None:
    """``iter_market_snapshots`` yields nothing for an empty instrument list.

    Given: A fresh repository instance,
    When: ``iter_market_snapshots`` is called with ``[]``,
    Then: The generator returns without opening a database session
        (covers the ``if not instrument_public_ids`` guard).
    """
    r = SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")
    base = datetime(2024, 1, 1, tzinfo=UTC)
    rows: list[MarketSnapshotRow] = []
    async for row in r.iter_market_snapshots(
        [],
        base,
        base + timedelta(seconds=10),
        as_of=base + timedelta(minutes=1),
    ):
        rows.append(row)
    assert rows == []


@pytest.mark.asyncio
async def test_iter_trades_returns_empty_when_instrument_missing(tmp_path: Path) -> None:
    """``iter_trades`` short-circuits when ``_resolve_active_instrument`` returns None."""
    db_path = tmp_path / "iter_trades_empty.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    base = datetime(2024, 1, 1, tzinfo=UTC)
    rows: list[TradeRow] = []
    async for row in r.iter_trades(
        "UNKNOWN-PAIR",
        base,
        base + timedelta(seconds=30),
        exchange="kraken",
        as_of=base + timedelta(minutes=1),
    ):
        rows.append(row)
    assert rows == []


@pytest.mark.asyncio
async def test_upsert_market_snapshots_duplicate_key_in_batch_uses_sequential_path(
    tmp_path: Path,
) -> None:
    """Rows sharing ``instrument_public_id`` in one batch fall back to per-row SCD2.

    Given: Two upsert rows for the same instrument_public_id in the
        same call (duplicate-key case the bulk path cannot handle —
        the second row needs to close the version inserted by the
        first),
    When: ``upsert_market_snapshots`` is called,
    Then: Both rows commit successfully via the sequential
        ``_upsert_snapshot_row`` fallback, and the active SCD2 row at
        the later bus_time carries the second insert's bid.
    """
    db_path = tmp_path / "snapshot_dup_key.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    base = datetime(2024, 1, 1, tzinfo=UTC)
    ts1 = base + timedelta(seconds=1)
    ts2 = base + timedelta(seconds=2)
    inst_pid = "01975a8b-3c7d-7000-8000-feedfeedfeed"
    inserted = await r.upsert_market_snapshots(
        [
            {
                "instrument_public_id": inst_pid,
                "bid": 100.0,
                "ask": 101.0,
                "last_price": 100.5,
                "timestamp": ts1,
                "session_id": "s1",
                "sequence_id": 1,
            },
            {
                "instrument_public_id": inst_pid,
                "bid": 110.0,
                "ask": 111.0,
                "last_price": 110.5,
                "timestamp": ts2,
                "session_id": "s1",
                "sequence_id": 2,
            },
        ]
    )
    assert inserted == 2
    snapshots = await r.get_market_snapshots(
        instrument_public_ids=[inst_pid],
        start=base,
        end=ts2 + timedelta(seconds=10),
        as_of=ts2 + timedelta(seconds=10),
    )
    actives = [s for s in snapshots if s["ts"] == ts2]
    assert len(actives) == 1
    assert actives[0]["bid"] == pytest.approx(110.0)


@pytest.mark.asyncio
async def test_get_related_instruments_for_symbol_returns_siblings(
    tmp_path: Path,
) -> None:
    """Mapped instrument resolves to its underlying + every sibling instrument.

    Given: A BTC-USD instrument on kraken + a BTC-USD-PERP instrument
        on kraken_futures, both mapped to the BTC underlying asset
        (one exact, one derivative),
    When: ``get_related_instruments_for_symbol("kraken", "BTC-USD",
        as_of)`` is called,
    Then: Returns the BTC underlying + a list of two
        InstrumentRelatedRow rows; the BTC-USD on kraken row carries
        ``is_selected=True``, the BTC-USD-PERP row carries
        ``is_selected=False``.
    """
    r, _sym_pid, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime(2024, 1, 1, tzinfo=UTC)
    ua_pid, _ = await r.upsert_underlying_asset(
        ticker="BTC",
        name="Bitcoin",
        asset_class="crypto",
        session_id="seed",
        sequence_id=1,
        timestamp=now,
    )
    await r.upsert_instrument_underlying_mapping(
        instrument_public_id=inst_pid,
        underlying_public_id=ua_pid,
        relationship_type="exact",
        session_id="seed",
        sequence_id=2,
        timestamp=now,
        contract_family=None,
    )
    async with r.session() as s:
        perp_sym = Symbol(
            native_symbol="BTC-USD-PERP",
            base="BTC",
            quote="USD",
            asset_type="crypto",
            created_at=now,
            timestamp=now,
            session_id="s1",
            sequence_id=10,
        )
        s.add(perp_sym)
        await s.commit()
        await s.refresh(perp_sym)
        perp_alias = SymbolAlias(
            symbol_public_id=perp_sym.public_id,
            exchange="kraken_futures",
            exchange_symbol="PF_XBTUSD",
            channel="ws",
            created_at=now,
            timestamp=now,
            session_id="s1",
            sequence_id=11,
        )
        s.add(perp_alias)
        await s.commit()
    _, perp_inst_pid = await r.ensure_instrument(
        symbol_public_id=perp_sym.public_id,
        exchange="kraken_futures",
        session_id="s1",
        sequence_id=12,
        timestamp=now,
    )
    await r.upsert_instrument_underlying_mapping(
        instrument_public_id=perp_inst_pid,
        underlying_public_id=ua_pid,
        relationship_type="derivative",
        session_id="seed",
        sequence_id=13,
        timestamp=now,
        contract_family=None,
    )
    underlying, related = await r.get_related_instruments_for_symbol(
        "kraken", "BTC-USD", as_of=now + timedelta(seconds=1)
    )
    assert underlying is not None
    assert underlying["ticker"] == "BTC"
    assert len(related) == 2
    selected = [row for row in related if row["is_selected"]]
    assert len(selected) == 1
    assert selected[0]["native_symbol"] == "BTC-USD"
    assert selected[0]["exchange"] == "kraken"
    perp = [row for row in related if row["native_symbol"] == "BTC-USD-PERP"]
    assert len(perp) == 1
    assert perp[0]["is_selected"] is False
    assert perp[0]["relationship_type"] == "derivative"


@pytest.mark.asyncio
async def test_get_related_instruments_for_symbol_unknown_symbol(
    tmp_path: Path,
) -> None:
    """Unknown ``(exchange, native_symbol)`` returns ``(None, [])`` (404 case)."""
    db_path = tmp_path / "related_unknown.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    underlying, related = await r.get_related_instruments_for_symbol(
        "kraken", "NOPE-USD", as_of=datetime(2024, 1, 1, tzinfo=UTC)
    )
    assert underlying is None
    assert related == []


@pytest.mark.asyncio
async def test_get_related_instruments_for_symbol_unprovisioned_instrument(
    tmp_path: Path,
) -> None:
    """Symbol+alias exist but no matching ``Instrument`` row → ``(None, [])``."""
    db_path = tmp_path / "related_no_inst.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime(2024, 1, 1, tzinfo=UTC)
    async with r.session() as s:
        sym = Symbol(
            native_symbol="BTC-USD",
            base="BTC",
            quote="USD",
            asset_type="crypto",
            created_at=now,
            timestamp=now,
            session_id="s1",
            sequence_id=1,
        )
        s.add(sym)
        await s.commit()
        await s.refresh(sym)
        alias = SymbolAlias(
            symbol_public_id=sym.public_id,
            exchange="kraken",
            exchange_symbol="XXBTZUSD",
            channel="ws",
            created_at=now,
            timestamp=now,
            session_id="s1",
            sequence_id=2,
        )
        s.add(alias)
        await s.commit()
    underlying, related = await r.get_related_instruments_for_symbol(
        "kraken", "BTC-USD", as_of=now + timedelta(seconds=1)
    )
    assert underlying is None
    assert related == []


@pytest.mark.asyncio
async def test_get_related_instruments_for_symbol_orphan_no_underlying(
    tmp_path: Path,
) -> None:
    """Instrument exists but no underlying mapping → orphan, returns ``(None, [])``."""
    r, _sym_pid, _inst_pid = await _seed_full_repo(tmp_path)
    underlying, related = await r.get_related_instruments_for_symbol(
        "kraken", "BTC-USD", as_of=datetime(2024, 1, 1, tzinfo=UTC) + timedelta(seconds=1)
    )
    assert underlying is None
    assert related == []


@pytest.mark.asyncio
async def test_get_latest_checkpoints_for_plans_dedups_active_rows(
    tmp_path: Path,
) -> None:
    """Defensive dedup: when same plan yields multiple actives, the first (latest by ORDER BY) wins.

    Given: A plan with two checkpoints both active at ``as_of`` —
        the SCD2 close-on-insert invariant in
        ``insert_execution_plan_checkpoint`` normally prevents this,
        but a future regression could break it,
    When: ``get_latest_checkpoints_for_plans`` is called,
    Then: The result maps the plan to the row with the LATEST
        ``checkpoint_at`` — the ``if row.plan_public_id in
        result_map: continue`` belt-and-braces branch keeps the
        first-seen (most recent) entry.
    """
    db_path = tmp_path / "plans_cp_dedup.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    base_time = datetime(2026, 4, 10, 12, 0, 0, tzinfo=UTC)
    _id, pid = await r.insert_execution_plan(
        {
            "plan_type": "manual_once",
            "created_by_user_id": "user-dedup",
            "created_via": "ui",
            "instrument_public_id": "inst-dedup",
            "exchange": "kraken",
            "mode": "live",
            "shard_key": "kraken:DEDUP:live",
            "wallet_public_id": "wallet-dedup",
            "total_quantity": 1.0,
            "side": "buy",
            "params": {},
            "status": "active",
            "created_at": base_time,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": base_time,
        }
    )
    async with r.session() as s:
        for idx in range(2):
            s.add(
                ExecutionPlanCheckpoint(
                    plan_public_id=pid,
                    state={"version": idx + 1},
                    last_venue_event_id=10 + idx,
                    last_tick_timestamp=None,
                    checkpoint_at=base_time + timedelta(seconds=idx + 1),
                    timestamp=base_time + timedelta(seconds=idx + 1),
                    session_id="s1",
                    sequence_id=100 + idx,
                )
            )
        await s.commit()
    result = await r.get_latest_checkpoints_for_plans([pid])
    assert pid in result
    assert result[pid]["state"]["version"] == 2


@pytest.mark.asyncio
async def test_iter_trades_streams_all(
    tmp_path: Path,
) -> None:
    """Verify ``iter_trades`` streams the full range with executed_at mapping."""
    r, _sym_pid, inst_pid = await _seed_full_repo(tmp_path)
    base = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
    async with r.session() as s:
        for i in range(25):
            s.add(
                Trade(
                    instrument_public_id=inst_pid,
                    price=100.0 + i,
                    size=1.0,
                    side="buy",
                    trade_id=f"trade-{i}",
                    executed_at=base + timedelta(seconds=i),
                    timestamp=base + timedelta(seconds=i),
                    session_id="s1",
                    sequence_id=200 + i,
                )
            )
        await s.commit()
    streamed: list[TradeRow] = []
    async for row in r.iter_trades(
        "BTC-USD",
        base,
        base + timedelta(seconds=30),
        exchange="kraken",
        as_of=base + timedelta(minutes=1),
    ):
        streamed.append(row)
    assert len(streamed) == 25
    assert streamed[0]["executed_at"] == base
    assert streamed[-1]["executed_at"] == base + timedelta(seconds=24)


@pytest.mark.asyncio
async def test_iter_exchange_trades_empty_instrument_filter_short_circuits() -> None:
    """``iter_exchange_trades`` yields nothing for an empty instrument filter."""
    r, session = _make_streaming_repo([])
    base = datetime(2024, 1, 1, tzinfo=UTC)
    rows = await _collect_exchange_trades(
        r,
        "kraken",
        base,
        base + timedelta(seconds=30),
        as_of=base + timedelta(minutes=1),
        instrument_public_ids=[],
    )
    assert rows == []
    assert session.streamed_statements == []


@pytest.mark.asyncio
async def test_iter_exchange_trades_streams_single_instrument() -> None:
    """``iter_exchange_trades`` streams selected instrument trades."""
    base = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
    r, session = _make_streaming_repo(
        [
            SimpleNamespace(
                instrument_public_id="00000000-0000-4000-8000-0000000f0005",
                timestamp=base + timedelta(seconds=5),
                executed_at=base + timedelta(seconds=5),
                price=100.0,
                size=1.5,
                side="buy",
                trade_id="bulk-single-1",
            )
        ]
    )
    rows = await _collect_exchange_trades(
        r,
        "kraken",
        base,
        base + timedelta(seconds=30),
        as_of=base + timedelta(minutes=1),
        instrument_public_ids=["00000000-0000-4000-8000-0000000f0005"],
    )
    assert rows == [
        (
            "00000000-0000-4000-8000-0000000f0005",
            {
                "timestamp": base + timedelta(seconds=5),
                "executed_at": base + timedelta(seconds=5),
                "price": 100.0,
                "size": 1.5,
                "side": "buy",
                "trade_id": "bulk-single-1",
            },
        )
    ]
    sql = _stream_sql(session)
    assert "trades.instrument_public_id IN" in sql


@pytest.mark.asyncio
async def test_iter_exchange_trades_groups_and_stably_orders_multiple_instruments() -> None:
    """``iter_exchange_trades`` orders by instrument, event time, then trade id."""
    base = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
    r, session = _make_streaming_repo(
        [
            SimpleNamespace(
                instrument_public_id="00000000-0000-4000-8000-0000000f0005",
                timestamp=base + timedelta(seconds=5),
                executed_at=base + timedelta(seconds=5),
                price=100.0,
                size=1.0,
                side="buy",
                trade_id="bulk-btc-1",
            ),
            SimpleNamespace(
                instrument_public_id="00000000-0000-4000-8000-0000000f0005",
                timestamp=base + timedelta(seconds=6),
                executed_at=base + timedelta(seconds=5),
                price=101.0,
                size=1.0,
                side="sell",
                trade_id="bulk-btc-2",
            ),
            SimpleNamespace(
                instrument_public_id="inst-eth",
                timestamp=base + timedelta(seconds=1),
                executed_at=base + timedelta(seconds=1),
                price=201.0,
                size=1.0,
                side="sell",
                trade_id="bulk-eth-2",
            ),
        ]
    )
    rows = await _collect_exchange_trades(
        r,
        "kraken",
        base,
        base + timedelta(seconds=30),
        as_of=base + timedelta(minutes=1),
        instrument_public_ids=["inst-eth", "00000000-0000-4000-8000-0000000f0005"],
    )
    sql = _stream_sql(session)
    assert [instrument_public_id for instrument_public_id, _trade in rows] == [
        "00000000-0000-4000-8000-0000000f0005",
        "00000000-0000-4000-8000-0000000f0005",
        "inst-eth",
    ]
    assert "ORDER BY trades.instrument_public_id ASC, trades.executed_at ASC, trades.id ASC" in sql
    assert "coalesce" not in sql.lower()


@pytest.mark.asyncio
async def test_iter_exchange_trades_filters_instrument_public_ids() -> None:
    """``iter_exchange_trades`` restricts rows to preselected instrument IDs."""
    r, session = _make_streaming_repo([])
    base = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
    await _collect_exchange_trades(
        r,
        "kraken",
        base,
        base + timedelta(seconds=30),
        as_of=base + timedelta(minutes=1),
        instrument_public_ids=["inst-eth"],
    )
    sql = _stream_sql(session)
    assert "trades.instrument_public_id IN" in sql
    assert "JOIN instruments" not in sql


@pytest.mark.asyncio
async def test_iter_exchange_trades_filters_exchange_without_instrument_ids() -> None:
    """``iter_exchange_trades`` restricts joined streams to the requested exchange."""
    r, session = _make_streaming_repo([])
    base = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
    await _collect_exchange_trades(
        r,
        "kraken",
        base,
        base + timedelta(seconds=30),
        as_of=base + timedelta(minutes=1),
    )
    sql = _stream_sql(session)
    assert "JOIN instruments ON instruments.public_id = trades.instrument_public_id" in sql
    assert "JOIN symbols ON symbols.public_id = instruments.symbol_public_id" in sql
    assert "instruments.exchange = :exchange_1" in sql


@pytest.mark.asyncio
async def test_insert_trade_command(tmp_path: Path) -> None:
    """Insert trade command persists the row and returns id and public_id.

    Given: an empty database with the schema created,
    When: insert_trade_command is called with valid submit parameters,
    Then: a positive id and a 36-char UUID public_id are returned.
    """
    db_path = tmp_path / "cmd.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    cmd_id, cmd_pid = await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-1",
            "venue_client_id": "vcid-1",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-1",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    assert cmd_id > 0
    assert len(cmd_pid) == 36


@pytest.mark.asyncio
async def test_get_plan_public_id_for_client_order_id_found(tmp_path: Path) -> None:
    """Resolving by client_order_id returns the plan linked on the create command.

    Given: a database with a ``create`` trade command linked to a plan,
    When: get_plan_public_id_for_client_order_id is called with a matching as_of,
    Then: the linked plan public_id is returned.
    """
    db_path = tmp_path / "plan_cid.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    await r.insert_trade_command(
        {
            "command_type": "create",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "manual",
            "client_order_id": "cid-7",
            "venue_client_id": "vcid-7",
            "side": "buy",
            "order_type": "limit",
            "quantity": 0.5,
            "price": 50000.0,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-7",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
            "plan_public_id": "plan-42",
            "wallet_public_id": "wallet-1",
        }
    )
    found = await r.get_plan_public_id_for_client_order_id("cid-7", as_of=now)
    assert found == "plan-42"


@pytest.mark.asyncio
async def test_get_plan_public_id_for_client_order_id_future_as_of(
    tmp_path: Path,
) -> None:
    """Resolving by client_order_id honors an explicit temporal point.

    Given: a plan-linked create command whose bus_time is slightly in the future,
    When: get_plan_public_id_for_client_order_id is called with that future as_of,
    Then: the linked plan public_id is still returned.
    """
    db_path = tmp_path / "plan_cid_future.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    future_time = now + timedelta(seconds=5)
    await r.insert_trade_command(
        {
            "command_type": "create",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "manual",
            "client_order_id": "cid-future-7",
            "venue_client_id": "vcid-future-7",
            "side": "buy",
            "order_type": "limit",
            "quantity": 0.5,
            "price": 50000.0,
            "status": "created",
            "created_at": future_time,
            "correlation_id": "corr-future-7",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": future_time,
            "plan_public_id": "plan-future-42",
            "wallet_public_id": "wallet-1",
        }
    )
    found = await r.get_plan_public_id_for_client_order_id(
        "cid-future-7",
        as_of=future_time,
    )
    assert found == "plan-future-42"


@pytest.mark.asyncio
async def test_get_plan_public_id_for_client_order_id_missing(tmp_path: Path) -> None:
    """Resolving by an unknown client_order_id returns None."""
    db_path = tmp_path / "plan_cid_miss.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    found = await r.get_plan_public_id_for_client_order_id(
        "does-not-exist",
        as_of=datetime.now(UTC),
    )
    assert found is None


@pytest.mark.asyncio
async def test_get_plan_public_ids_for_client_order_ids_batched(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Batched resolver returns one row per known child id.

    Given: three plan-linked create commands plus one unrelated id,
    When: get_plan_public_ids_for_client_order_ids is called with all four,
    Then: the returned dict has exactly the three resolved entries; the
        unknown id is absent.
    """
    skip_resolution_admission(monkeypatch)
    db_path = tmp_path / "plan_cid_batch.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    for seq, (cid, plan_pid) in enumerate(
        [
            ("cid-a", "plan-A"),
            ("cid-b", "plan-B"),
            ("cid-c", "plan-C"),
        ],
        start=1,
    ):
        await r.insert_trade_command(
            {
                "command_type": "create",
                "shard_key": "kraken.BTC-USD.live",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "strategy_id": "manual",
                "client_order_id": cid,
                "venue_client_id": f"vcid-{cid}",
                "side": "buy",
                "order_type": "limit",
                "quantity": 0.5,
                "price": 50000.0,
                "status": "created",
                "created_at": now,
                "correlation_id": f"corr-{cid}",
                "session_id": "s1",
                "sequence_id": seq,
                "timestamp": now,
                "plan_public_id": plan_pid,
                "wallet_public_id": "wallet-1",
            }
        )
    result = await r.get_plan_public_ids_for_client_order_ids(
        ["cid-a", "cid-b", "cid-c", "cid-missing"], as_of=now
    )
    assert result == {"cid-a": "plan-A", "cid-b": "plan-B", "cid-c": "plan-C"}


@pytest.mark.asyncio
async def test_get_plan_public_ids_for_client_order_ids_empty_shortcircuits(
    tmp_path: Path,
) -> None:
    """Empty input returns empty dict without a DB round-trip."""
    db_path = tmp_path / "plan_cid_batch_empty.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    result = await r.get_plan_public_ids_for_client_order_ids([], as_of=datetime.now(UTC))
    assert result == {}


@pytest.mark.asyncio
async def test_get_plan_public_ids_for_client_order_ids_picks_latest_on_duplicate_cid(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When a client_order_id appears on multiple plan-linked create rows, the most recent wins.

    Given: two plan-linked ``create`` commands sharing one client_order_id
        (an unusual but possible bitemporal history — e.g. retry that
        re-stamped the same logical id),
    When: ``get_plan_public_ids_for_client_order_ids`` batches the lookup,
    Then: only the later row's ``plan_public_id`` is returned. The
        duplicate-cid ``continue`` branch in the resolver is exercised
        by the older row.
    """
    skip_resolution_admission(monkeypatch)
    db_path = tmp_path / "plan_cid_batch_dup.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    earlier = datetime(2026, 5, 12, 10, 0, 0, tzinfo=UTC)
    later = earlier + timedelta(seconds=30)
    for seq, (ts, plan_pid) in enumerate(
        [
            (earlier, "plan-OLD"),
            (later, "plan-NEW"),
        ],
        start=1,
    ):
        await r.insert_trade_command(
            {
                "command_type": "create",
                "shard_key": "kraken.BTC-USD.live",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "strategy_id": "manual",
                "client_order_id": "cid-dup",
                "venue_client_id": f"vcid-{seq}",
                "side": "buy",
                "order_type": "limit",
                "quantity": 0.5,
                "price": 50000.0,
                "status": "created",
                "created_at": ts,
                "correlation_id": f"corr-{seq}",
                "session_id": "s1",
                "sequence_id": seq,
                "timestamp": ts,
                "plan_public_id": plan_pid,
                "wallet_public_id": "wallet-1",
            }
        )
    result = await r.get_plan_public_ids_for_client_order_ids(
        ["cid-dup"], as_of=later + timedelta(seconds=1)
    )
    assert result == {"cid-dup": "plan-NEW"}


@pytest.mark.asyncio
async def test_get_exchange_order_id_for_client_order_id_returns_value(
    tmp_path: Path,
) -> None:
    """Resolving by client_order_id returns the venue-assigned exchange id.

    Given: an ``orders`` row with a non-null ``exchange_order_id``,
    When: get_exchange_order_id_for_client_order_id is called,
    Then: the venue-assigned id is returned.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="cid-xo-1",
        exchange_order_id="ex-123",
        created_at=now,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=0.5,
        status="open",
        session_id="s1",
        sequence_id=1,
        timestamp=now,
    )
    found = await r.get_exchange_order_id_for_client_order_id("cid-xo-1", as_of=now)
    assert found == "ex-123"


@pytest.mark.asyncio
async def test_get_exchange_order_id_for_client_order_id_returns_none_without_row(
    tmp_path: Path,
) -> None:
    """Returns None when no active order exists for the client_order_id."""
    r, _, _ = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    found = await r.get_exchange_order_id_for_client_order_id("nope", as_of=now)
    assert found is None


@pytest.mark.asyncio
async def test_has_pending_cancel_command_false_for_unknown(tmp_path: Path) -> None:
    """Returns False when no cancel command exists for the client_order_id."""
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'pend_none.db'}")
    await r.create_all()
    now = datetime.now(UTC)
    result = await r.has_pending_cancel_command("none", as_of=now)
    assert result is False


@pytest.mark.asyncio
async def test_has_pending_cancel_command_true_for_pending(tmp_path: Path) -> None:
    """Returns True when a non-terminal cancel command row is present.

    Given: an active cancel with ``status='created'`` and a venue id,
    When: has_pending_cancel_command is called for that client_order_id,
    Then: True is returned so recovery can dedupe.
    """
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'pend_yes.db'}")
    await r.create_all()
    now = datetime.now(UTC)
    await r.insert_trade_command(
        {
            "command_type": "cancel",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "manual",
            "client_order_id": "cid-pend-1",
            "venue_client_id": "cid-pend-1",
            "exchange_order_id": "ex-pend-1",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-pend",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
            "wallet_public_id": "wallet-1",
        }
    )
    result = await r.has_pending_cancel_command("cid-pend-1", as_of=now)
    assert result is True


@pytest.mark.asyncio
async def test_has_pending_cancel_command_true_for_awaiting_target(tmp_path: Path) -> None:
    """Held awaiting_target cancels count as pending for deduplication.

    Given: an active id-less cancel command persisted in awaiting_target status,
    When: has_pending_cancel_command is queried for that client_order_id,
    Then: it returns True so recovery and API paths do not emit duplicate cancels.
    """
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'pend_awaiting.db'}")
    await r.create_all()
    try:
        now = datetime.now(UTC)
        await r.insert_trade_command(
            {
                "wallet_public_id": "wallet-1",
                "command_type": "cancel",
                "shard_key": "kraken.BTC-USD.live",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "strategy_id": "engine-buy",
                "client_order_id": "cid-pend-awaiting",
                "venue_client_id": "vcid-pend-awaiting",
                "side": "buy",
                "order_type": "market",
                "quantity": 0.5,
                "price": None,
                "status": "awaiting_target",
                "exchange_order_id": None,
                "created_at": now,
                "correlation_id": "corr-awaiting",
                "session_id": "s1",
                "sequence_id": 1,
                "timestamp": now,
            }
        )
        assert await r.has_pending_cancel_command("cid-pend-awaiting", as_of=now) is True
    finally:
        await r.engine.dispose()


@pytest.mark.asyncio
async def test_has_pending_cancel_command_ignores_create_commands(tmp_path: Path) -> None:
    """Only ``command_type='cancel'`` rows are counted."""
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'pend_create.db'}")
    await r.create_all()
    now = datetime.now(UTC)
    await r.insert_trade_command(
        {
            "command_type": "create",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "manual",
            "client_order_id": "cid-pend-2",
            "venue_client_id": "cid-pend-2",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
            "wallet_public_id": "wallet-1",
        }
    )
    result = await r.has_pending_cancel_command("cid-pend-2", as_of=now)
    assert result is False


@pytest.mark.asyncio
async def test_get_plan_public_id_for_client_order_id_skips_null_plan(
    tmp_path: Path,
) -> None:
    """Commands without a plan_public_id do not shadow plan-linked commands."""
    db_path = tmp_path / "plan_cid_null.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    await r.insert_trade_command(
        {
            "command_type": "create",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-8",
            "venue_client_id": "vcid-8",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-8",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
            "wallet_public_id": "wallet-1",
        }
    )
    found = await r.get_plan_public_id_for_client_order_id("cid-8", as_of=now)
    assert found is None


@pytest.mark.asyncio
async def test_get_undispatched_commands(tmp_path: Path) -> None:
    """Get undispatched commands returns only commands with status created.

    Given: a database with one trade command in "created" status,
    When: get_undispatched_commands is called,
    Then: exactly one command is returned with status "created" and exchange "kraken".
    """
    db_path = tmp_path / "cmd2.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-1",
            "venue_client_id": "vcid-1",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-1",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    cmds = await r.get_undispatched_commands(as_of=now, limit=10)
    assert len(cmds) == 1
    assert cmds[0]["status"] == "created"
    assert cmds[0]["exchange"] == "kraken"


@pytest.mark.asyncio
async def test_get_undispatched_commands_never_fetches_awaiting_target(
    tmp_path: Path,
) -> None:
    """Outbox query excludes held awaiting_target cancel rows.

    Given: an awaiting_target cancel inserted before a created submit command,
    When: get_undispatched_commands is queried,
    Then: only awaiting_target yields empty results and with a later created row only
        the created row is returned.
    """
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'cmd_awaiting.db'}")
    await r.create_all()
    try:
        now = datetime.now(UTC)
        await r.insert_trade_command(
            {
                "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
                "command_type": "cancel",
                "shard_key": "kraken.BTC-USD.live",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "strategy_id": "engine-buy",
                "client_order_id": "cid-held-only",
                "venue_client_id": "vcid-held-only",
                "side": "buy",
                "order_type": "market",
                "quantity": 0.5,
                "price": None,
                "status": "awaiting_target",
                "exchange_order_id": None,
                "created_at": now,
                "correlation_id": "corr-held",
                "session_id": "s1",
                "sequence_id": 1,
                "timestamp": now,
            }
        )
        assert await r.get_undispatched_commands(as_of=now, limit=10) == []

        later = now + timedelta(seconds=1)
        await r.insert_trade_command(
            {
                "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
                "command_type": "submit",
                "shard_key": "kraken.BTC-USD.live",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "strategy_id": "engine-buy",
                "client_order_id": "cid-created-after",
                "venue_client_id": "vcid-created-after",
                "side": "buy",
                "order_type": "market",
                "quantity": 0.5,
                "price": None,
                "status": "created",
                "created_at": later,
                "correlation_id": "corr-created",
                "session_id": "s1",
                "sequence_id": 2,
                "timestamp": later,
            }
        )
        cmds = await r.get_undispatched_commands(as_of=later, limit=10)
        assert [c["client_order_id"] for c in cmds] == ["cid-created-after"]
    finally:
        await r.engine.dispose()


@pytest.mark.asyncio
async def test_trade_command_query_projections_carry_leverage_and_reduce_only(
    tmp_path: Path,
) -> None:
    """Verify trade command query projections expose leverage and reduce_only.

    Given: A database with a trade command persisted with leverage=4 and
        reduce_only=True (the durable outbox command path),
    When: get_undispatched_commands, get_active_commands_for_shard, and
        get_active_commands_for_exchange are called,
    Then: All three projections return rows that include the leverage and
        reduce_only fields, so `_outbox_publish` can reconstruct an
        OrderRequestData carrying the correct margin metadata. Without this
        propagation the executor would receive defaults (None / False) on the
        durable path and the frontend / DB would lose the short / margin
        intent.
    """
    db_path = tmp_path / "cmd_lev.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-sell",
            "client_order_id": "cid-lev",
            "venue_client_id": "vcid-lev",
            "side": "sell",
            "order_type": "limit",
            "quantity": 0.5,
            "price": 50000.0,
            "leverage": 4,
            "reduce_only": True,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-lev",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    undispatched = await r.get_undispatched_commands(as_of=now, limit=10)
    assert len(undispatched) == 1
    assert undispatched[0]["leverage"] == 4
    assert undispatched[0]["reduce_only"] is True
    by_shard = await r.get_active_commands_for_shard("kraken.BTC-USD.live", now)
    assert len(by_shard) == 1
    assert by_shard[0]["leverage"] == 4
    assert by_shard[0]["reduce_only"] is True
    by_exchange = await r.get_active_commands_for_exchange("kraken", now)
    assert len(by_exchange) == 1
    assert by_exchange[0]["leverage"] == 4
    assert by_exchange[0]["reduce_only"] is True


@pytest.mark.asyncio
async def test_update_trade_command_status_scd2(tmp_path: Path) -> None:
    """Update trade command status performs SCD2 close-and-insert.

    Given: a database with one trade command in "created" status,
    When: update_trade_command_status is called to transition to "dispatched",
    Then: a new row is created, undispatched returns empty, and active shows "dispatched".
    """
    db_path = tmp_path / "cmd3.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _, cmd_pid = await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-1",
            "venue_client_id": "vcid-1",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-1",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    later = now + timedelta(seconds=1)
    new_id = await r.update_trade_command_status(
        public_id=cmd_pid,
        new_status="dispatched",
        bus_time=later,
        session_id="s1",
        sequence_id=2,
        dispatched_at=later,
    )
    assert new_id is not None
    cmds = await r.get_undispatched_commands(as_of=later, limit=10)
    assert len(cmds) == 0
    active = await r.get_active_commands_for_shard("kraken.BTC-USD.live", later)
    assert len(active) == 1
    assert active[0]["status"] == "dispatched"
    assert active[0]["public_id"] == cmd_pid


@pytest.mark.asyncio
async def test_update_trade_command_status_carries_forward_leverage_and_reduce_only(
    tmp_path: Path,
) -> None:
    """Verify update_trade_command_status SCD2 cycle preserves leverage/reduce_only.

    Given: A trade command persisted with leverage=4/reduce_only=True (the durable
        outbox command path),
    When: update_trade_command_status is called twice to cycle created → dispatched
        → accepted (each call closes the old SCD2 row and inserts a new one),
    Then: After both status transitions get_active_commands_for_shard still returns
        leverage=4 and reduce_only=True because update_trade_command_status carries
        the immutable margin/intent fields forward from the old row when constructing
        the replacement TradeCommand. Without this, the first status transition
        silently zeroes the margin metadata, and any downstream query (outbox
        retry re-read, reconciliation, crash recovery) would see defaults.
    """
    db_path = tmp_path / "cmd_scd2_lev.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _, cmd_pid = await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-sell",
            "client_order_id": "cid-scd2-lev",
            "venue_client_id": "vcid-scd2-lev",
            "side": "sell",
            "order_type": "limit",
            "quantity": 0.5,
            "price": 50000.0,
            "leverage": 4,
            "reduce_only": True,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-scd2-lev",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    after_dispatch = now + timedelta(milliseconds=1)
    await r.update_trade_command_status(
        public_id=cmd_pid,
        new_status="dispatched",
        bus_time=after_dispatch,
        session_id="s1",
        sequence_id=2,
        dispatched_at=after_dispatch,
    )
    after_accept = now + timedelta(milliseconds=2)
    await r.update_trade_command_status(
        public_id=cmd_pid,
        new_status="accepted",
        bus_time=after_accept,
        session_id="s1",
        sequence_id=3,
        acked_at=after_accept,
    )
    active = await r.get_active_commands_for_shard("kraken.BTC-USD.live", after_accept)
    assert len(active) == 1
    assert active[0]["status"] == "accepted"
    assert active[0]["leverage"] == 4
    assert active[0]["reduce_only"] is True


@pytest.mark.asyncio
async def test_bulk_dispatch_trade_commands_transitions_all_to_dispatched(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify bulk_dispatch_trade_commands SCD2-transitions N commands in one session.

    Given: Two trade commands persisted in 'created' status,
    When: bulk_dispatch_trade_commands is called with both public_ids in a single batch,
    Then: Both rows transition created → dispatched via SCD2 close+insert with the
        per-row attempt_count + dispatched_at applied, and a single round-trip
        sequence (one bulk SELECT + per-row UPDATE/INSERT) replaces N calls to
        update_trade_command_status.
    """
    skip_resolution_admission(monkeypatch)
    db_path = tmp_path / "cmd_bulk_dispatch.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    inserted_pids: list[str] = []
    for idx in range(2):
        _, pid = await r.insert_trade_command(
            {
                "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
                "command_type": "submit",
                "shard_key": "kraken.BTC-USD.live",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "strategy_id": "engine-bulk",
                "client_order_id": f"cid-bulk-{idx}",
                "venue_client_id": f"vcid-bulk-{idx}",
                "side": "buy",
                "order_type": "market",
                "quantity": 0.5,
                "price": None,
                "status": "created",
                "created_at": now,
                "correlation_id": f"corr-bulk-{idx}",
                "session_id": "s1",
                "sequence_id": 10 + idx,
                "timestamp": now,
            }
        )
        inserted_pids.append(pid)
    later = now + timedelta(seconds=1)
    applied = await r.bulk_dispatch_trade_commands(
        [
            {
                "public_id": inserted_pids[0],
                "bus_time": later,
                "session_id": "s1",
                "sequence_id": 100,
                "dispatched_at": later,
                "attempt_count": 1,
            },
            {
                "public_id": inserted_pids[1],
                "bus_time": later,
                "session_id": "s1",
                "sequence_id": 101,
                "dispatched_at": later,
                "attempt_count": 1,
            },
        ]
    )
    assert applied == 2
    undispatched = await r.get_undispatched_commands(as_of=later, limit=10)
    assert undispatched == []
    active = await r.get_active_commands_for_shard("kraken.BTC-USD.live", later)
    statuses = sorted(row["status"] for row in active)
    assert statuses == ["dispatched", "dispatched"]
    attempt_counts = sorted(row["attempt_count"] for row in active)
    assert attempt_counts == [1, 1]


@pytest.mark.asyncio
async def test_bulk_dispatch_trade_commands_empty_returns_zero(tmp_path: Path) -> None:
    """Empty input returns 0 without opening a session.

    Given: Empty updates list,
    When: bulk_dispatch_trade_commands is called,
    Then: Returns 0; no DB round-trip.
    """
    db_path = tmp_path / "cmd_bulk_dispatch_empty.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    applied = await r.bulk_dispatch_trade_commands([])
    assert applied == 0


@pytest.mark.asyncio
async def test_bulk_dispatch_trade_commands_skips_missing_public_id(tmp_path: Path) -> None:
    """Unknown public_ids are silently skipped; valid rows still dispatched.

    Given: One persisted command and one update spec referencing an unknown public_id,
    When: bulk_dispatch_trade_commands is called with both,
    Then: Only the existing command transitions to 'dispatched'; the unknown
        public_id is dropped without raising.
    """
    db_path = tmp_path / "cmd_bulk_dispatch_skip.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _, real_pid = await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-skip",
            "client_order_id": "cid-skip-1",
            "venue_client_id": "vcid-skip-1",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-skip",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    later = now + timedelta(seconds=1)
    applied = await r.bulk_dispatch_trade_commands(
        [
            {
                "public_id": real_pid,
                "bus_time": later,
                "session_id": "s1",
                "sequence_id": 100,
                "dispatched_at": later,
                "attempt_count": 1,
            },
            {
                "public_id": "01975a8b-3c7d-7000-8000-ffffffffffff",
                "bus_time": later,
                "session_id": "s1",
                "sequence_id": 101,
                "dispatched_at": later,
                "attempt_count": 1,
            },
        ]
    )
    assert applied == 1
    active = await r.get_active_commands_for_shard("kraken.BTC-USD.live", later)
    assert len(active) == 1
    assert active[0]["status"] == "dispatched"
    assert active[0]["public_id"] == real_pid


@pytest.mark.asyncio
async def test_bulk_dispatch_trade_commands_clamps_stale_clock_spec(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A lagging dispatcher clock cannot strand a published command.

    Given: Two persisted trade commands at ``now`` and a mixed batch of
        dispatch specs — one with ``bus_time < now`` (a dispatcher whose
        clock lags the writer's bus time) and one with ``bus_time > now``,
    When: ``bulk_dispatch_trade_commands`` runs,
    Then: BOTH rows transition — the stale-clock spec's close/successor
        timestamps are clamped to the row's own (later) bus time, so a
        successfully published command can never stay ``created`` and be
        redispatched just because the dispatcher's clock lagged.
    """
    skip_resolution_admission(monkeypatch)
    db_path = tmp_path / "cmd_bulk_dispatch_per_row.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    inserted_pids: list[str] = []
    for idx in range(2):
        _, pid = await r.insert_trade_command(
            {
                "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
                "command_type": "submit",
                "shard_key": "kraken.BTC-USD.live",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "strategy_id": "engine-per-row",
                "client_order_id": f"cid-per-row-{idx}",
                "venue_client_id": f"vcid-per-row-{idx}",
                "side": "buy",
                "order_type": "market",
                "quantity": 0.5,
                "price": None,
                "status": "created",
                "created_at": now,
                "correlation_id": f"corr-per-row-{idx}",
                "session_id": "s1",
                "sequence_id": 10 + idx,
                "timestamp": now,
            }
        )
        inserted_pids.append(pid)
    t_pre = now - timedelta(seconds=1)
    t_post = now + timedelta(seconds=1)
    applied = await r.bulk_dispatch_trade_commands(
        [
            {
                "public_id": inserted_pids[0],
                "bus_time": t_pre,
                "session_id": "s1",
                "sequence_id": 100,
                "dispatched_at": t_pre,
                "attempt_count": 1,
            },
            {
                "public_id": inserted_pids[1],
                "bus_time": t_post,
                "session_id": "s1",
                "sequence_id": 101,
                "dispatched_at": t_post,
                "attempt_count": 1,
            },
        ]
    )
    assert applied == 2
    active = await r.get_active_commands_for_shard("kraken.BTC-USD.live", t_post)
    statuses = {row["public_id"]: row["status"] for row in active}
    timestamps = {row["public_id"]: row["timestamp"] for row in active}
    assert statuses[inserted_pids[0]] == "dispatched"
    assert statuses[inserted_pids[1]] == "dispatched"
    assert timestamps[inserted_pids[0]] == now


@pytest.mark.asyncio
async def test_upsert_market_snapshots_all_unique_stale_row_recovers_active_version(
    tmp_path: Path,
) -> None:
    """An all-unique batch clamps a stale row against the locked active version."""
    db_path = tmp_path / "snapshot_per_row_guard.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    t_mid = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
    inst_x = "01975a8b-3c7d-7000-8000-000000000001"
    inst_y = "01975a8b-3c7d-7000-8000-000000000002"
    seeded = await r.upsert_market_snapshots(
        [
            {
                "instrument_public_id": inst_x,
                "bid": 100.0,
                "ask": 101.0,
                "last_price": 100.5,
                "timestamp": t_mid,
                "session_id": "s0",
                "sequence_id": 1,
            }
        ]
    )
    assert seeded == 1
    t_small = t_mid - timedelta(seconds=5)
    t_large = t_mid + timedelta(seconds=5)
    written = await r.upsert_market_snapshots(
        [
            {
                "instrument_public_id": inst_x,
                "bid": 200.0,
                "ask": 201.0,
                "last_price": 200.5,
                "timestamp": t_small,
                "session_id": "s1",
                "sequence_id": 2,
            },
            {
                "instrument_public_id": inst_y,
                "bid": 300.0,
                "ask": 301.0,
                "last_price": 300.5,
                "timestamp": t_large,
                "session_id": "s1",
                "sequence_id": 3,
            },
        ]
    )
    assert written == 2
    async with r.session() as session:
        active = (
            await session.scalars(
                _sa_select(MarketSnapshot)
                .where(
                    MarketSnapshot.instrument_public_id.in_([inst_x, inst_y]),
                    MarketSnapshot.known_to == KNOWN_TO_MAX,
                )
                .order_by(MarketSnapshot.instrument_public_id)
            )
        ).all()
    assert [(row.instrument_public_id, row.timestamp) for row in active] == [
        (inst_x, t_mid),
        (inst_y, t_large),
    ]
    assert [row.bid for row in active] == [200.0, 300.0]


@pytest.mark.asyncio
async def test_update_trade_command_status_carries_forward_multi_tenant_ids(
    tmp_path: Path,
) -> None:
    """Verify SCD2 cycle preserves wallet/operator/user IDs across multiple transitions.

    Given: A trade command inserted with all three multi-tenant IDs,
    When: update_trade_command_status cycles created → dispatched → accepted,
    Then: After both transitions get_active_commands_for_shard still returns
        the original wallet_public_id / operator_public_id / user_public_id,
        because update_trade_command_status copies them from the locked
        active row when constructing the replacement TradeCommand. Without
        this carry-forward, the very first status transition would silently
        null out the audit identity, breaking the outbox path.
    """
    db_path = tmp_path / "cmd_scd2_mt.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    wallet_pid = "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa"
    operator_pid = "01975a8b-3c7d-7000-8000-bbbbbbbbbbbb"
    user_pid = "01975a8b-3c7d-7000-8000-cccccccccccc"
    _, cmd_pid = await r.insert_trade_command(
        {
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-scd2-mt",
            "venue_client_id": "vcid-scd2-mt",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.25,
            "price": None,
            "leverage": None,
            "reduce_only": False,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-scd2-mt",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
            "wallet_public_id": wallet_pid,
            "operator_public_id": operator_pid,
            "user_public_id": user_pid,
        }
    )
    after_dispatch = now + timedelta(milliseconds=1)
    await r.update_trade_command_status(
        public_id=cmd_pid,
        new_status="dispatched",
        bus_time=after_dispatch,
        session_id="s1",
        sequence_id=2,
        dispatched_at=after_dispatch,
    )
    after_accept = now + timedelta(milliseconds=2)
    await r.update_trade_command_status(
        public_id=cmd_pid,
        new_status="accepted",
        bus_time=after_accept,
        session_id="s1",
        sequence_id=3,
        acked_at=after_accept,
    )
    active = await r.get_active_commands_for_shard("kraken.BTC-USD.live", after_accept)
    assert len(active) == 1
    assert active[0]["status"] == "accepted"
    assert active[0]["wallet_public_id"] == wallet_pid
    assert active[0]["operator_public_id"] == operator_pid
    assert active[0]["user_public_id"] == user_pid


@pytest.mark.asyncio
async def test_update_trade_command_status_clears_last_error_on_success(
    tmp_path: Path,
) -> None:
    """Verify last_error does NOT carry forward across a retry-then-success cycle.

    Given: A trade command persisted, then a failed dispatch attempt that
        rewrites the row to status='created' with last_error='dispatch failed'
        (matching the outbox retry path),
    When: A subsequent successful dispatch transitions to status='dispatched'
        without passing last_error (the outbox success path does not),
    Then: The new active row has last_error=None — the previous attempt's
        error message is wiped instead of being silently carried forward.
        Stale errors carrying through to a successful state would mislead
        operators reading the trade_commands history.
    """
    db_path = tmp_path / "cmd_last_error.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _, cmd_pid = await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-err",
            "venue_client_id": "vcid-err",
            "side": "buy",
            "order_type": "limit",
            "quantity": 0.5,
            "price": 50000.0,
            "leverage": 2,
            "reduce_only": False,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-err",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    after_fail = now + timedelta(milliseconds=1)
    await r.update_trade_command_status(
        public_id=cmd_pid,
        new_status="created",
        bus_time=after_fail,
        session_id="s1",
        sequence_id=2,
        attempt_count=1,
        last_error="dispatch failed",
    )
    after_dispatch = now + timedelta(milliseconds=2)
    await r.update_trade_command_status(
        public_id=cmd_pid,
        new_status="dispatched",
        bus_time=after_dispatch,
        session_id="s1",
        sequence_id=3,
        dispatched_at=after_dispatch,
        attempt_count=2,
    )
    active = await r.get_active_commands_for_shard("kraken.BTC-USD.live", after_dispatch)
    assert len(active) == 1
    assert active[0]["status"] == "dispatched"
    assert active[0]["last_error"] is None
    assert active[0]["attempt_count"] == 2
    assert active[0]["leverage"] == 2


@pytest.mark.asyncio
async def test_insert_venue_event(tmp_path: Path) -> None:
    """Insert venue event persists the row and returns a monotonic local_seq.

    Given: an empty database with the schema created,
    When: two venue events are inserted sequentially,
    Then: both return positive local_seq values with the second greater than the first.
    """
    db_path = tmp_path / "ve.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    seq1 = await r.insert_venue_event(
        {
            "event_type": "order_accepted",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "received_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
            "exchange_order_id": "ex-1",
            "client_order_id": "cid-1",
        }
    )
    seq2 = await r.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "received_at": now,
            "session_id": "s1",
            "sequence_id": 2,
            "timestamp": now,
            "fill_price": 50000.0,
            "fill_size": 0.5,
        }
    )
    assert seq2 > seq1 > 0


@pytest.mark.asyncio
async def test_get_venue_events_after(tmp_path: Path) -> None:
    """Get venue events after watermark returns only newer events.

    Given: a database with two venue events for the same shard,
    When: get_venue_events_after is called with the first event's seq as watermark,
    Then: only the second event is returned.
    """
    db_path = tmp_path / "ve2.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    seq1 = await r.insert_venue_event(
        {
            "event_type": "order_accepted",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "received_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    await r.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "received_at": now,
            "session_id": "s1",
            "sequence_id": 2,
            "timestamp": now,
        }
    )
    events = await r.get_venue_events_after("kraken.BTC-USD.live", seq1)
    assert len(events) == 1
    assert events[0]["event_type"] == "fill_observed"
    events_all = await r.get_venue_events_after("kraken.BTC-USD.live", 0)
    assert len(events_all) == 2


@pytest.mark.asyncio
async def test_insert_venue_event_persists_paired_group_id(tmp_path: Path) -> None:
    """Venue events carry the optional paired-execution group id end to end.

    Given: a database with one venue event inserted with a paired_group_id and
        one inserted without,
    When: get_venue_events_after replays both rows,
    Then: the first row exposes paired_group_id verbatim and the second
        defaults to None (the denormalised guard fast-path column).
    """
    db_path = tmp_path / "ve_paired.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    group_id = "01975a8b-3c7d-7000-8000-dddddddddddd"
    await r.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": "kraken.ETH-USD.live",
            "exchange": "kraken",
            "instrument": "ETH-USD",
            "mode": "live",
            "received_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
            "paired_group_id": group_id,
        }
    )
    await r.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": "kraken.ETH-USD.live",
            "exchange": "kraken",
            "instrument": "ETH-USD",
            "mode": "live",
            "received_at": now,
            "session_id": "s1",
            "sequence_id": 2,
            "timestamp": now,
        }
    )
    events = await r.get_venue_events_after("kraken.ETH-USD.live", 0)
    assert len(events) == 2
    assert events[0]["paired_group_id"] == group_id
    assert events[1]["paired_group_id"] is None


@pytest.mark.asyncio
async def test_upsert_checkpoint_and_get(tmp_path: Path) -> None:
    """Upsert checkpoint creates and updates checkpoint rows via SCD2.

    Given: an empty database with the schema created,
    When: upsert_checkpoint is called twice with updated position and cash values,
    Then: get_checkpoint returns the latest values and the second row has a different id.
    """
    db_path = tmp_path / "cp.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    cp_id = await r.upsert_checkpoint(
        {
            "shard_key": "kraken.BTC-USD.live",
            "projection_calc_version": PROJECTION_CALC_VERSION,
            "wallet_public_id": "00000000-0000-7000-8000-000000000001",
            "position_qty": 0.5,
            "entry_price": 50000.0,
            "position_opened_at": now,
            "cash": 9000.0,
            "peak_equity": 10000.0,
            "realized_pnl": 0.0,
            "turnover": 500.0,
            "last_venue_event_id": 42,
            "last_venue_event_at": now,
            "open_command_ids": '["cmd-1"]',
            "seen_exec_ids": '["t1"]',
            "checkpoint_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "bus_time": now,
        }
    )
    assert cp_id > 0
    cp = await r.get_checkpoint("kraken.BTC-USD.live", now)
    assert cp is not None
    assert cp["position_qty"] == 0.5
    assert cp["projection_calc_version"] == PROJECTION_CALC_VERSION
    assert cp["cash"] == 9000.0
    assert cp["last_venue_event_id"] == 42
    assert cp["position_opened_at"] == now
    later = now + timedelta(seconds=1)
    cp_id2 = await r.upsert_checkpoint(
        {
            "shard_key": "kraken.BTC-USD.live",
            "projection_calc_version": PROJECTION_CALC_VERSION,
            "wallet_public_id": "00000000-0000-7000-8000-000000000001",
            "position_qty": 1.0,
            "entry_price": 50000.0,
            "position_opened_at": now,
            "cash": 8500.0,
            "peak_equity": 10500.0,
            "realized_pnl": 0.0,
            "turnover": 1000.0,
            "last_venue_event_id": 43,
            "last_venue_event_at": later,
            "open_command_ids": None,
            "seen_exec_ids": '["t1", "t2"]',
            "checkpoint_at": later,
            "session_id": "s1",
            "sequence_id": 2,
            "bus_time": later,
        }
    )
    assert cp_id2 != cp_id
    cp2 = await r.get_checkpoint("kraken.BTC-USD.live", later)
    assert cp2 is not None
    assert cp2["position_qty"] == 1.0
    assert cp2["cash"] == 8500.0


@pytest.mark.asyncio
async def test_get_checkpoint_returns_none_when_missing(tmp_path: Path) -> None:
    """Get checkpoint returns None when no checkpoint exists for the shard.

    Given: an empty database with the schema created,
    When: get_checkpoint is called for a non-existent shard key,
    Then: None is returned.
    """
    db_path = tmp_path / "cp2.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    result = await r.get_checkpoint("nonexistent.shard", datetime.now(UTC))
    assert result is None


@pytest.mark.asyncio
async def test_get_all_checkpoints_returns_all_active(tmp_path: Path) -> None:
    """Get all checkpoints returns every active checkpoint row.

    Given: two checkpoints for different shards,
    When: get_all_checkpoints is called,
    Then: both rows are returned ordered by shard_key.
    """
    db_path = tmp_path / "cp_all.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    await r.upsert_checkpoint(
        {
            "shard_key": "kraken.BTC-USD.live",
            "wallet_public_id": "00000000-0000-7000-8000-000000000001",
            "position_qty": 0.5,
            "entry_price": 50000.0,
            "position_opened_at": now,
            "cash": 9000.0,
            "peak_equity": 10000.0,
            "realized_pnl": 0.0,
            "turnover": 500.0,
            "last_venue_event_id": 10,
            "last_venue_event_at": now,
            "open_command_ids": None,
            "seen_exec_ids": '["t1"]',
            "checkpoint_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "bus_time": now,
        }
    )
    await r.upsert_checkpoint(
        {
            "shard_key": "kraken.ETH-USD.live",
            "wallet_public_id": "00000000-0000-7000-8000-000000000001",
            "position_qty": 10.0,
            "entry_price": 3000.0,
            "position_opened_at": None,
            "cash": 5000.0,
            "peak_equity": 8000.0,
            "realized_pnl": 50.0,
            "turnover": 1000.0,
            "last_venue_event_id": 20,
            "last_venue_event_at": now,
            "open_command_ids": None,
            "seen_exec_ids": "[]",
            "checkpoint_at": now,
            "session_id": "s1",
            "sequence_id": 2,
            "bus_time": now,
        }
    )
    rows = await r.get_all_checkpoints(now)
    assert len(rows) == 2
    assert rows[0]["shard_key"] == "kraken.BTC-USD.live"
    assert rows[1]["shard_key"] == "kraken.ETH-USD.live"
    assert rows[0]["seen_exec_ids"] == '["t1"]'


@pytest.mark.asyncio
async def test_retire_trade_projection_checkpoint_preserves_history_and_siblings(
    tmp_path: Path,
) -> None:
    """Retirement closes only the selected version and preserves its evidence.

    Given: Two active checkpoint siblings and an exact preview assertion for one.
    When: The repository retirement closes the selected shard.
    Then: The current read path omits it, its sibling remains unchanged, and the
        historical version still exists and is readable before its close time.
    """
    db_path = tmp_path / "cp_retire.db"
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await repository.create_all()
    created_at = datetime(2026, 7, 28, 1, 0, tzinfo=UTC)
    selected_id = await repository.upsert_checkpoint(
        {
            "shard_key": "walutomat.EUR-PLN.live.example",
            "wallet_public_id": "00000000-0000-7000-8000-000000000001",
            "position_qty": 21.04,
            "entry_price": 4.3,
            "position_opened_at": created_at,
            "cash": 100.0,
            "peak_equity": 110.0,
            "realized_pnl": 0.0,
            "turnover": 92.24084400000001,
            "last_venue_event_id": 2,
            "last_venue_event_at": created_at,
            "open_command_ids": None,
            "seen_exec_ids": "[]",
            "checkpoint_at": created_at,
            "session_id": "session",
            "sequence_id": 1,
            "bus_time": created_at,
        }
    )
    await repository.upsert_checkpoint(
        {
            "shard_key": "paper.BTC-USD.paper.example",
            "wallet_public_id": "00000000-0000-7000-8000-000000000001",
            "position_qty": 0.02,
            "entry_price": 64000.0,
            "position_opened_at": created_at,
            "cash": 50.0,
            "peak_equity": 60.0,
            "realized_pnl": 0.0,
            "turnover": 1283.972,
            "last_venue_event_id": 3,
            "last_venue_event_at": created_at,
            "open_command_ids": None,
            "seen_exec_ids": "[]",
            "checkpoint_at": created_at,
            "session_id": "session",
            "sequence_id": 2,
            "bus_time": created_at,
        }
    )
    candidates = await repository.get_trade_projection_checkpoint_retirement_candidates(
        "walutomat.EUR-PLN.live.example", created_at
    )
    assert len(candidates) == 1
    retired_at = created_at + timedelta(minutes=1)

    closed = await repository.retire_trade_projection_checkpoints(
        "walutomat.EUR-PLN.live.example",
        [candidates[0]["public_id"]],
        retired_at,
    )

    assert closed == 1
    assert await repository.get_checkpoint("walutomat.EUR-PLN.live.example", retired_at) is None
    sibling = await repository.get_checkpoint("paper.BTC-USD.paper.example", retired_at)
    assert sibling is not None
    assert sibling["position_qty"] == 0.02
    historical = await repository.get_checkpoint("walutomat.EUR-PLN.live.example", created_at)
    assert historical is not None
    assert historical["position_qty"] == 21.04
    async with repository.session() as session:
        stored = await session.get(TradeProjectionCheckpoint, selected_id)
        assert stored is not None
        assert stored.known_to == retired_at
        assert stored.position_qty == 21.04


@pytest.mark.asyncio
async def test_retire_trade_projection_checkpoint_rerun_is_a_no_op(
    tmp_path: Path,
) -> None:
    """A retired checkpoint is not closed again.

    Given: One checkpoint already closed through the repository writer.
    When: Current candidates are read and the writer is called with the empty
        preview assertion.
    Then: The second run closes zero rows and history remains one physical row.
    """
    db_path = tmp_path / "cp_retire_rerun.db"
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await repository.create_all()
    created_at = datetime(2026, 7, 28, 1, 0, tzinfo=UTC)
    row = {
        "shard_key": "walutomat.EUR-PLN.live.example",
        "wallet_public_id": "00000000-0000-7000-8000-000000000001",
        "position_qty": 21.04,
        "entry_price": 4.3,
        "position_opened_at": created_at,
        "cash": 100.0,
        "peak_equity": 110.0,
        "realized_pnl": 0.0,
        "turnover": 92.24084400000001,
        "last_venue_event_id": 2,
        "last_venue_event_at": created_at,
        "open_command_ids": None,
        "seen_exec_ids": "[]",
        "checkpoint_at": created_at,
        "session_id": "session",
        "sequence_id": 1,
        "bus_time": created_at,
    }
    await repository.upsert_checkpoint(row)
    preview = await repository.get_all_checkpoints(created_at)
    retired_at = created_at + timedelta(minutes=1)
    await repository.retire_trade_projection_checkpoints(
        None, [preview[0]["public_id"]], retired_at
    )

    current = await repository.get_trade_projection_checkpoint_retirement_candidates(
        None, retired_at
    )
    closed = await repository.retire_trade_projection_checkpoints(
        None, [], retired_at + timedelta(minutes=1)
    )

    assert current == []
    assert closed == 0
    async with repository.session() as session:
        count = await session.scalar(
            _sa_select(func.count()).select_from(TradeProjectionCheckpoint)
        )
    assert count == 1


@pytest.mark.asyncio
async def test_retire_trade_projection_checkpoint_refuses_a_changed_preview(
    tmp_path: Path,
) -> None:
    """A stale preview cannot authorize a different active checkpoint set.

    Given: One active checkpoint and a preview assertion naming another id.
    When: The guarded repository writer reselects the current row.
    Then: It refuses before mutation and leaves the active checkpoint readable.
    """
    db_path = tmp_path / "cp_retire_changed.db"
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await repository.create_all()
    created_at = datetime(2026, 7, 28, 1, 0, tzinfo=UTC)
    await repository.upsert_checkpoint(
        {
            "shard_key": "walutomat.EUR-PLN.live.example",
            "wallet_public_id": "00000000-0000-7000-8000-000000000001",
            "position_qty": 21.04,
            "entry_price": 4.3,
            "position_opened_at": created_at,
            "cash": 100.0,
            "peak_equity": 110.0,
            "realized_pnl": 0.0,
            "turnover": 92.24084400000001,
            "last_venue_event_id": 2,
            "last_venue_event_at": created_at,
            "open_command_ids": None,
            "seen_exec_ids": "[]",
            "checkpoint_at": created_at,
            "session_id": "session",
            "sequence_id": 1,
            "bus_time": created_at,
        }
    )

    s5778_value_1 = timedelta(minutes=1)
    with pytest.raises(ValueError, match="checkpoint set changed after preview"):
        await repository.retire_trade_projection_checkpoints(
            None, ["stale-preview-id"], created_at + s5778_value_1
        )

    active = await repository.get_all_checkpoints(created_at + timedelta(minutes=1))
    assert len(active) == 1
    assert active[0]["position_qty"] == 21.04


@pytest.mark.asyncio
async def test_retire_trade_projection_checkpoint_rolls_back_a_count_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The writer refuses when its conditional update closes fewer rows.

    Given: One locked preview row and a conditional update reporting zero
        affected rows.
    When: The repository performs its guarded close.
    Then: It raises the count mismatch before commit.
    """
    repository = object.__new__(SQLAlchemyRepository)
    session = MagicMock()
    selected = MagicMock()
    selected.all.return_value = [
        SimpleNamespace(id=7, public_id="00000000-0000-7000-8000-000000000007")
    ]
    updated = MagicMock(rowcount=0)
    session.execute = AsyncMock(side_effect=[selected, updated])
    session.commit = AsyncMock()

    @asynccontextmanager
    async def mocked_session(
        current: SQLAlchemyRepository,
    ) -> AsyncIterator[MagicMock]:
        assert current is repository
        yield session

    monkeypatch.setattr(SQLAlchemyRepository, "session", mocked_session)

    s5778_value_1 = datetime(2026, 7, 28, 1, 1, tzinfo=UTC)
    with pytest.raises(ValueError, match="previewed=1 closed=0"):
        await repository.retire_trade_projection_checkpoints(
            None,
            ["00000000-0000-7000-8000-000000000007"],
            s5778_value_1,
        )

    session.commit.assert_not_awaited()


@pytest.mark.asyncio
async def test_update_trade_command_returns_none_for_missing(tmp_path: Path) -> None:
    """Update trade command status returns None for a non-existent public_id.

    Given: an empty database with the schema created,
    When: update_trade_command_status is called with a non-existent public_id,
    Then: None is returned.
    """
    db_path = tmp_path / "cmd4.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    result = await r.update_trade_command_status(
        public_id="nonexistent",
        new_status="dispatched",
        bus_time=datetime.now(UTC),
        session_id="s1",
        sequence_id=1,
    )
    assert result is None


@pytest.mark.asyncio
async def test_get_fill_exec_ids_for_shard(tmp_path: Path) -> None:
    """Get fill exec IDs returns all exec_id and trade_id for fill events.

    Given: a database with two fill_observed events and one order_accepted event,
    When: get_fill_exec_ids_for_shard is called,
    Then: only exec_id and trade_id from fill events are returned.
    """
    db_path = tmp_path / "dedup.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    await r.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "received_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
            "exec_id": "exec-1",
            "trade_id": "trade-1",
        }
    )
    await r.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "received_at": now,
            "session_id": "s1",
            "sequence_id": 2,
            "timestamp": now,
            "exec_id": "exec-2",
        }
    )
    await r.insert_venue_event(
        {
            "event_type": "fill_observed",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "received_at": now,
            "session_id": "s1",
            "sequence_id": 3,
            "timestamp": now,
        }
    )
    await r.insert_venue_event(
        {
            "event_type": "order_accepted",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "received_at": now,
            "session_id": "s1",
            "sequence_id": 4,
            "timestamp": now,
            "exec_id": "should-not-appear",
        }
    )
    ids = await r.get_fill_exec_ids_for_shard("kraken.BTC-USD.live")
    assert ids == {"exec-1", "trade-1", "exec-2"}


@pytest.mark.asyncio
async def test_get_consumed_fill_venue_event_id(tmp_path: Path) -> None:
    """Resolve the durable id of a consumed fill_observed venue event.

    Given: fill_observed venue events for a shard/order, some carrying an
        exec_id and some id-less,
    When: get_consumed_fill_venue_event_id is called,
    Then: it matches by exec_id when present, falls back to the cumulative
        fill size for id-less venues, returns the LOWEST matching id, excludes
        other shards, and returns None when nothing matches.
    """
    db_path = tmp_path / "consumed.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)

    async def _insert(
        client_order_id: str,
        cum: float,
        exec_id: str | None,
        shard: str = "kraken.BTC-USD.live",
    ) -> int:
        row: VenueEventInsertRow = {
            "event_type": "fill_observed",
            "shard_key": shard,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "client_order_id": client_order_id,
            "cum_fill_size": cum,
            "exec_id": exec_id,
            "received_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
        return await r.insert_venue_event(row)

    id_exec = await _insert(client_order_id="c1", cum=0.3, exec_id="exec-7")
    id_idless = await _insert(client_order_id="c2", cum=0.9, exec_id=None)
    await _insert(client_order_id="c1", cum=0.3, exec_id="exec-7", shard="kraken.ETH-USD.live")
    id_low = await _insert(client_order_id="c3", cum=1.5, exec_id=None)
    await _insert(client_order_id="c3", cum=1.5, exec_id=None)

    by_exec = await r.get_consumed_fill_venue_event_id(
        shard_key="kraken.BTC-USD.live", client_order_id="c1", exec_id="exec-7", cum_fill_size=0.3
    )
    assert by_exec == id_exec

    by_cum = await r.get_consumed_fill_venue_event_id(
        shard_key="kraken.BTC-USD.live", client_order_id="c2", exec_id=None, cum_fill_size=0.9
    )
    assert by_cum == id_idless

    lowest = await r.get_consumed_fill_venue_event_id(
        shard_key="kraken.BTC-USD.live", client_order_id="c3", exec_id=None, cum_fill_size=1.5
    )
    assert lowest == id_low

    none_match = await r.get_consumed_fill_venue_event_id(
        shard_key="kraken.BTC-USD.live", client_order_id="c1", exec_id="nope", cum_fill_size=0.3
    )
    assert none_match is None


@pytest.mark.asyncio
async def test_get_latest_venue_event_id(tmp_path: Path) -> None:
    """Get latest venue event ID returns highest id for shard.

    Given: a database with two venue events for the same shard,
    When: get_latest_venue_event_id is called,
    Then: the highest id is returned, and None for an empty shard.
    """
    db_path = tmp_path / "latest.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    base: VenueEventInsertRow = {
        "event_type": "fill_observed",
        "shard_key": "kraken.BTC-USD.live",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "received_at": now,
        "session_id": "s1",
        "sequence_id": 1,
        "timestamp": now,
    }
    await r.insert_venue_event(base)
    await r.insert_venue_event({**base, "sequence_id": 2})
    result = await r.get_latest_venue_event_id("kraken.BTC-USD.live")
    assert result is not None
    assert result >= 2
    empty = await r.get_latest_venue_event_id("nonexistent.shard")
    assert empty is None


@pytest.mark.asyncio
async def test_get_active_commands_for_exchange(tmp_path: Path) -> None:
    """Get active commands for exchange returns non-terminal commands.

    Given: a database with one created and one filled command for kraken,
    When: get_active_commands_for_exchange is called for kraken,
    Then: only the created (non-terminal) command is returned.
    """
    db_path = tmp_path / "exch.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "test",
            "client_order_id": "cid-1",
            "venue_client_id": "vcid-1",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-1",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    _, filled_pid = await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "submit",
            "shard_key": "kraken.ETH-USD.live",
            "exchange": "kraken",
            "instrument": "ETH-USD",
            "mode": "live",
            "strategy_id": "test",
            "client_order_id": "cid-2",
            "venue_client_id": "vcid-2",
            "side": "sell",
            "order_type": "market",
            "quantity": 1.0,
            "price": None,
            "status": "filled",
            "created_at": now,
            "correlation_id": "corr-2",
            "session_id": "s1",
            "sequence_id": 2,
            "timestamp": now,
        }
    )
    cmds = await r.get_active_commands_for_exchange("kraken", now)
    assert len(cmds) == 1
    assert cmds[0]["status"] == "created"
    assert cmds[0]["instrument"] == "BTC-USD"


@pytest.mark.asyncio
async def test_revise_instrument_spec_persists_funding_fields(tmp_path: Path) -> None:
    """revise_instrument_spec round-trips the new funding metadata fields.

    Given: a seeded instrument with no spec,
    When: revise_instrument_spec is called with funding fields populated,
    Then: get_instrument_spec returns the same funding values.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    spec = InstrumentSpecInput(
        tick_size=0.5,
        funding_type="perpetual_funding",
        funding_frequency_hours=1,
        max_funding_rate=0.0025,
    )
    spec_id = await r.revise_instrument_spec(
        instrument_public_id=inst_pid,
        session_id="s1",
        sequence_id=10,
        timestamp=now,
        spec=spec,
    )
    assert spec_id > 0
    row = await r.get_instrument_spec(inst_pid, as_of=now)
    assert row is not None
    assert row["funding_type"] == "perpetual_funding"
    assert row["funding_frequency_hours"] == 1
    assert row["max_funding_rate"] == pytest.approx(0.0025)
    assert row["rollover_rate_long"] is None
    assert row["rollover_rate_short"] is None


@pytest.mark.asyncio
async def test_get_current_instrument_spec_includes_ahead_clock_halt(tmp_path: Path) -> None:
    """A committed instrument halt takes effect for current order checks.

    Given: An online spec superseded by a halted spec stamped two seconds ahead.
    When: Reading the spec at the old cutoff and without a cutoff.
    Then: The historical version is online and the current version is halted.
    """
    repo, _, instrument_id = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    await repo.revise_instrument_spec(
        instrument_id, "online", 10, now, InstrumentSpecInput(status="online")
    )
    await repo.revise_instrument_spec(
        instrument_id,
        "halt",
        11,
        now + timedelta(seconds=2),
        InstrumentSpecInput(status="halted"),
    )
    historical = await repo.get_instrument_spec(instrument_id, as_of=now)
    assert historical is not None and historical["status"] == "online"
    current = await repo.get_instrument_spec(instrument_id, as_of=None)
    assert current is not None and current["status"] == "halted"


@pytest.mark.asyncio
async def test_revise_instrument_spec_funding_type_check_constraint(tmp_path: Path) -> None:
    """Funding type CHECK constraint rejects invalid values.

    Given: a seeded instrument,
    When: revise_instrument_spec is called with funding_type='bogus',
    Then: an IntegrityError is raised by the database CHECK constraint.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    spec = InstrumentSpecInput(funding_type="bogus")
    with pytest.raises(IntegrityError):
        await r.revise_instrument_spec(
            instrument_public_id=inst_pid,
            session_id="s1",
            sequence_id=11,
            timestamp=now,
            spec=spec,
        )


@pytest.mark.asyncio
async def test_insert_funding_rate_round_trip(tmp_path: Path) -> None:
    """insert_funding_rate persists a row that get_funding_rates returns.

    Given: a seeded instrument,
    When: a perpetual_funding rate is inserted with effective_from=t1,
    Then: get_funding_rates with a window covering t1 returns one row
        carrying the original rate, direction, and notional asset.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    effective = datetime(2026, 4, 6, 12, 0, 0, tzinfo=UTC)
    row_id = await r.insert_funding_rate(
        {
            "instrument_public_id": inst_pid,
            "exchange": "kraken",
            "rate_type": "perpetual_funding",
            "direction": "both",
            "rate": 0.0001,
            "notional_asset": "USD",
            "effective_from": effective,
            "source": "exchange_api",
            "session_id": "s1",
            "sequence_id": 100,
            "timestamp": now,
        }
    )
    assert row_id > 0
    rows = await r.get_funding_rates(
        instrument_public_id=inst_pid,
        exchange="kraken",
        rate_type="perpetual_funding",
        direction="both",
        as_of=now,
        range_start=effective - timedelta(hours=1),
        range_end=effective + timedelta(hours=1),
    )
    assert len(rows) == 1
    assert rows[0]["rate"] == pytest.approx(0.0001)
    assert rows[0]["direction"] == "both"
    assert rows[0]["notional_asset"] == "USD"
    assert rows[0]["source"] == "exchange_api"


@pytest.mark.asyncio
async def test_insert_funding_rate_duplicate_raises(tmp_path: Path) -> None:
    """Duplicate funding rate inserts raise IntegrityError on the partial unique index.

    Given: a funding rate already inserted,
    When: a second insert with the same business key is attempted,
    Then: an IntegrityError is raised so the caller can swallow the
        duplicate as an idempotency no-op.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    effective = datetime(2026, 4, 6, 12, 0, 0, tzinfo=UTC)
    row: FundingRateInsertRow = {
        "instrument_public_id": inst_pid,
        "exchange": "kraken",
        "rate_type": "spot_margin_rollover",
        "direction": "long",
        "rate": 0.00025,
        "notional_asset": "USD",
        "effective_from": effective,
        "source": "exchange_docs",
        "session_id": "s1",
        "sequence_id": 200,
        "timestamp": now,
    }
    await r.insert_funding_rate(row)
    with pytest.raises(IntegrityError):
        await r.insert_funding_rate(row)


@pytest.mark.asyncio
async def test_insert_funding_rate_with_caller_session(tmp_path: Path) -> None:
    """insert_funding_rate with caller-managed session does not auto-commit.

    Given: a caller-managed AsyncSession,
    When: insert_funding_rate is called with session=s,
    Then: the row is visible inside the session before commit and
        becomes durable only after the caller commits.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    effective = datetime(2026, 4, 6, 13, 0, 0, tzinfo=UTC)
    row: FundingRateInsertRow = {
        "instrument_public_id": inst_pid,
        "exchange": "kraken",
        "rate_type": "perpetual_funding",
        "direction": "both",
        "rate": 0.0002,
        "notional_asset": "USD",
        "effective_from": effective,
        "source": "exchange_api",
        "session_id": "s1",
        "sequence_id": 300,
        "timestamp": now,
    }
    async with r.session() as s:
        new_id = await r.insert_funding_rate(row, session=s)
        await s.commit()
    assert new_id > 0
    rows = await r.get_funding_rates(
        instrument_public_id=inst_pid,
        exchange="kraken",
        rate_type="perpetual_funding",
        direction="both",
        as_of=now,
        range_start=effective - timedelta(hours=1),
        range_end=effective + timedelta(hours=1),
    )
    assert len(rows) == 1


@pytest.mark.asyncio
async def test_get_funding_rates_filters_by_window(tmp_path: Path) -> None:
    """get_funding_rates honours range_start / range_end on effective_from.

    Given: three funding rates inserted at t1, t2, t3,
    When: get_funding_rates is called with the window [t2, t3],
    Then: only the t2 and t3 rows are returned ordered ascending.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    base = datetime(2026, 4, 6, 0, 0, 0, tzinfo=UTC)
    rates = [
        (base, 0.0001),
        (base + timedelta(hours=1), 0.00015),
        (base + timedelta(hours=2), 0.0002),
    ]
    for idx, (eff, rate) in enumerate(rates):
        await r.insert_funding_rate(
            {
                "instrument_public_id": inst_pid,
                "exchange": "kraken",
                "rate_type": "perpetual_funding",
                "direction": "both",
                "rate": rate,
                "notional_asset": "USD",
                "effective_from": eff,
                "source": "exchange_api",
                "session_id": "s1",
                "sequence_id": 400 + idx,
                "timestamp": now,
            }
        )
    rows = await r.get_funding_rates(
        instrument_public_id=inst_pid,
        exchange="kraken",
        rate_type="perpetual_funding",
        direction="both",
        as_of=now,
        range_start=base + timedelta(hours=1),
        range_end=base + timedelta(hours=2),
    )
    assert [row["rate"] for row in rows] == pytest.approx([0.00015, 0.0002])


@pytest.mark.asyncio
async def test_get_funding_rates_no_window_returns_all(tmp_path: Path) -> None:
    """get_funding_rates returns all matching rows when window bounds are None.

    Given: two funding rates with different effective_from values,
    When: get_funding_rates is called without range_start/range_end,
    Then: both rows are returned ordered by effective_from.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    base = datetime(2026, 4, 6, 0, 0, 0, tzinfo=UTC)
    for idx, eff in enumerate([base, base + timedelta(hours=1)]):
        await r.insert_funding_rate(
            {
                "instrument_public_id": inst_pid,
                "exchange": "kraken",
                "rate_type": "perpetual_funding",
                "direction": "both",
                "rate": 0.0001 * (idx + 1),
                "notional_asset": "USD",
                "effective_from": eff,
                "source": "exchange_api",
                "session_id": "s1",
                "sequence_id": 500 + idx,
                "timestamp": now,
            }
        )
    rows = await r.get_funding_rates(
        instrument_public_id=inst_pid,
        exchange="kraken",
        rate_type="perpetual_funding",
        direction="both",
        as_of=now,
    )
    assert len(rows) == 2


@pytest.mark.asyncio
async def test_insert_accrual_round_trip_and_get_last(tmp_path: Path) -> None:
    """insert_accrual + get_last_accrual round-trip the most recent row.

    Given: two accruals at t1 and t2 with t2 later,
    When: get_last_accrual is queried,
    Then: the t2 row is returned.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    t1 = datetime(2026, 4, 6, 0, 0, 0, tzinfo=UTC)
    t2 = t1 + timedelta(hours=1)
    for idx, (accrued, amount) in enumerate([(t1, -0.50), (t2, -0.75)]):
        await r.insert_accrual(
            {
                "instrument_public_id": inst_pid,
                "wallet_public_id": "00000000-0000-7000-8000-000000000001",
                "mode": "live",
                "accrual_type": "funding",
                "accrued_at": accrued,
                "amount": amount,
                "amount_asset": "USD",
                "rate": 0.0001,
                "notional": 50000.0,
                "position_quantity_at_accrual": 1.0,
                "exchange": "kraken",
                "session_id": "s1",
                "sequence_id": 600 + idx,
                "timestamp": now,
            }
        )
    last = await r.get_last_accrual(inst_pid, mode="live", accrual_type="funding")
    assert last is not None
    assert last["accrued_at"] == t2
    assert last["amount"] == pytest.approx(-0.75)


@pytest.mark.asyncio
async def test_get_last_accrual_returns_none_when_empty(tmp_path: Path) -> None:
    """get_last_accrual returns None when no accruals exist for the key.

    Given: a fresh repository with no accruals,
    When: get_last_accrual is queried,
    Then: None is returned.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    last = await r.get_last_accrual(inst_pid, mode="live", accrual_type="funding")
    assert last is None


@pytest.mark.asyncio
async def test_insert_accrual_duplicate_raises(tmp_path: Path) -> None:
    """Duplicate accrual rows raise IntegrityError on the partial unique index.

    Given: an accrual already inserted,
    When: a second insert with the same business key is attempted,
    Then: an IntegrityError is raised so the caller can swallow the
        duplicate as a "boundary already applied" no-op.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    accrued = datetime(2026, 4, 6, 0, 0, 0, tzinfo=UTC)
    row: AccrualLedgerInsertRow = {
        "instrument_public_id": inst_pid,
        "wallet_public_id": "00000000-0000-7000-8000-000000000001",
        "mode": "live",
        "accrual_type": "funding",
        "accrued_at": accrued,
        "amount": -0.5,
        "amount_asset": "USD",
        "rate": 0.0001,
        "notional": 50000.0,
        "position_quantity_at_accrual": 1.0,
        "exchange": "kraken",
        "session_id": "s1",
        "sequence_id": 700,
        "timestamp": now,
    }
    await r.insert_accrual(row)
    with pytest.raises(IntegrityError):
        await r.insert_accrual(row)


@pytest.mark.asyncio
async def test_insert_accrual_with_caller_session(tmp_path: Path) -> None:
    """insert_accrual with caller-managed session does not auto-commit.

    Given: a caller-managed AsyncSession,
    When: insert_accrual is called with session=s,
    Then: the caller is responsible for the commit before the row is durable.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    accrued = datetime(2026, 4, 6, 1, 0, 0, tzinfo=UTC)
    row: AccrualLedgerInsertRow = {
        "instrument_public_id": inst_pid,
        "wallet_public_id": "00000000-0000-7000-8000-000000000001",
        "mode": "live",
        "accrual_type": "funding",
        "accrued_at": accrued,
        "amount": -1.0,
        "amount_asset": "USD",
        "rate": 0.0001,
        "notional": 100000.0,
        "position_quantity_at_accrual": 2.0,
        "exchange": "kraken",
        "session_id": "s1",
        "sequence_id": 800,
        "timestamp": now,
    }
    async with r.session() as s:
        new_id = await r.insert_accrual(row, session=s)
        await s.commit()
    assert new_id > 0
    rows = await r.get_accruals(
        instrument_public_id=inst_pid,
        mode="live",
        range_start=now - timedelta(hours=1),
        range_end=now + timedelta(hours=1),
    )
    assert len(rows) == 1


@pytest.mark.asyncio
async def test_insert_accrual_savepoint_isolates_duplicate_in_caller_session(
    tmp_path: Path,
) -> None:
    """Caller-managed duplicate accrual rolls back the SAVEPOINT only.

    Given: a caller-managed AsyncSession that already inserted accrual A,
    When: a duplicate insert of A raises IntegrityError but the caller
        catches it and proceeds with a different accrual B in the SAME
        session,
    Then: B is committed alongside A, proving the savepoint isolated
        the duplicate failure from the outer transaction. This is the
        contract that the future B4 funding accrual loop relies on for
        idempotent boundary application.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    accrued_a = datetime(2026, 4, 6, 0, 0, 0, tzinfo=UTC)
    accrued_b = datetime(2026, 4, 6, 1, 0, 0, tzinfo=UTC)
    row_a: AccrualLedgerInsertRow = {
        "instrument_public_id": inst_pid,
        "wallet_public_id": "00000000-0000-7000-8000-000000000001",
        "mode": "live",
        "accrual_type": "funding",
        "accrued_at": accrued_a,
        "amount": -0.5,
        "amount_asset": "USD",
        "rate": 0.0001,
        "notional": 50000.0,
        "position_quantity_at_accrual": 1.0,
        "exchange": "kraken",
        "session_id": "s1",
        "sequence_id": 950,
        "timestamp": now,
    }
    row_b: AccrualLedgerInsertRow = {
        "instrument_public_id": inst_pid,
        "wallet_public_id": "00000000-0000-7000-8000-000000000001",
        "mode": "live",
        "accrual_type": "funding",
        "accrued_at": accrued_b,
        "amount": -0.6,
        "amount_asset": "USD",
        "rate": 0.0001,
        "notional": 60000.0,
        "position_quantity_at_accrual": 1.0,
        "exchange": "kraken",
        "session_id": "s1",
        "sequence_id": 951,
        "timestamp": now,
    }
    await r.insert_accrual(row_a)
    async with r.session() as s:
        with pytest.raises(IntegrityError):
            await r.insert_accrual(row_a, session=s)
        await r.insert_accrual(row_b, session=s)
        await s.commit()
    rows = await r.get_accruals(
        instrument_public_id=inst_pid,
        mode="live",
        range_start=now - timedelta(hours=1),
        range_end=now + timedelta(hours=1),
    )
    assert [row["accrued_at"] for row in rows] == [accrued_a, accrued_b]


@pytest.mark.asyncio
async def test_insert_funding_rate_savepoint_isolates_duplicate_in_caller_session(
    tmp_path: Path,
) -> None:
    """Caller-managed duplicate funding rate rolls back the SAVEPOINT only.

    Mirrors the accrual savepoint test for ``insert_funding_rate`` so a
    future caller that wants to batch a funding-rate seed with another
    write inside the same outer transaction is not poisoned by a
    duplicate insert.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    eff_a = datetime(2026, 4, 6, 0, 0, 0, tzinfo=UTC)
    eff_b = datetime(2026, 4, 6, 1, 0, 0, tzinfo=UTC)
    row_a: FundingRateInsertRow = {
        "instrument_public_id": inst_pid,
        "exchange": "kraken",
        "rate_type": "perpetual_funding",
        "direction": "both",
        "rate": 0.0001,
        "notional_asset": "USD",
        "effective_from": eff_a,
        "source": "exchange_api",
        "session_id": "s1",
        "sequence_id": 960,
        "timestamp": now,
    }
    row_b: FundingRateInsertRow = {
        "instrument_public_id": inst_pid,
        "exchange": "kraken",
        "rate_type": "perpetual_funding",
        "direction": "both",
        "rate": 0.00015,
        "notional_asset": "USD",
        "effective_from": eff_b,
        "source": "exchange_api",
        "session_id": "s1",
        "sequence_id": 961,
        "timestamp": now,
    }
    await r.insert_funding_rate(row_a)
    async with r.session() as s:
        with pytest.raises(IntegrityError):
            await r.insert_funding_rate(row_a, session=s)
        await r.insert_funding_rate(row_b, session=s)
        await s.commit()
    rows = await r.get_funding_rates(
        instrument_public_id=inst_pid,
        exchange="kraken",
        rate_type="perpetual_funding",
        direction="both",
        as_of=now,
        range_start=eff_a - timedelta(hours=1),
        range_end=eff_b + timedelta(hours=1),
    )
    assert [row["effective_from"] for row in rows] == [eff_a, eff_b]


@pytest.mark.asyncio
async def test_get_accruals_strict_lower_bound(tmp_path: Path) -> None:
    """get_accruals uses a STRICT lower bound on accrued_at.

    Given: accruals at t0, t1, t2 with t0 < t1 < t2,
    When: get_accruals is queried with range_start=t1, range_end=t2,
    Then: only the t2 row is returned (the t1 boundary already in a
        prior checkpoint snapshot must NOT be re-applied).
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    t0 = datetime(2026, 4, 6, 0, 0, 0, tzinfo=UTC)
    t1 = t0 + timedelta(hours=1)
    t2 = t0 + timedelta(hours=2)
    for idx, accrued in enumerate([t0, t1, t2]):
        await r.insert_accrual(
            {
                "instrument_public_id": inst_pid,
                "wallet_public_id": "00000000-0000-7000-8000-000000000001",
                "mode": "live",
                "accrual_type": "funding",
                "accrued_at": accrued,
                "amount": -0.1 * (idx + 1),
                "amount_asset": "USD",
                "rate": 0.0001,
                "notional": 10000.0,
                "position_quantity_at_accrual": 1.0,
                "exchange": "kraken",
                "session_id": "s1",
                "sequence_id": 900 + idx,
                "timestamp": now,
            }
        )
    rows = await r.get_accruals(
        instrument_public_id=inst_pid,
        mode="live",
        range_start=now - timedelta(seconds=1),
        range_end=now + timedelta(seconds=1),
    )
    assert len(rows) == 3
    assert [row["accrued_at"] for row in rows] == [t0, t1, t2]


@pytest.mark.asyncio
async def test_get_orders_filters_by_wallet_public_ids(tmp_path: Path) -> None:
    """Verify ``get_orders`` applies the ``wallet_public_ids`` filter.

    Given: An order with ``wallet_public_id='w-1'``,
    When: ``get_orders(wallet_public_ids=['w-other'])`` is called,
    Then: The order is excluded from the result.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c1",
        exchange_order_id="e1",
        created_at=now,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status="open",
        session_id="s1",
        sequence_id=20,
        timestamp=now,
    )
    result = await r.get_orders(
        limit=10,
        offset=0,
        as_of=now,
        wallet_public_ids=["00000000-0000-7000-8000-fffffffffff9"],
    )
    assert len(result) == 0
    result_matching = await r.get_orders(
        limit=10,
        offset=0,
        as_of=now,
        wallet_public_ids=["00000000-0000-7000-8000-000000000001"],
    )
    assert len(result_matching) == 1


@pytest.mark.asyncio
async def test_get_signals_filters_by_wallet_public_ids(tmp_path: Path) -> None:
    """Verify ``get_signals`` applies the ``wallet_public_ids`` filter.

    Given: A signal inserted for a known wallet,
    When: ``get_signals(wallet_public_ids=['other'])`` is called,
    Then: The signal is excluded.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Signal(
                instrument_public_id=inst_pid,
                wallet_public_id="00000000-0000-7000-8000-000000000001",
                strategy_name="test_strategy",
                side="buy",
                strength=0.8,
                reason="test",
                price=50000.0,
                fired_at=now,
                timestamp=now,
                session_id="s1",
                sequence_id=30,
            )
        )
        await s.commit()
    result = await r.get_signals(
        since=now - timedelta(hours=1),
        limit=10,
        as_of=now,
        wallet_public_ids=["00000000-0000-7000-8000-fffffffffff9"],
    )
    assert len(result) == 0
    result_matching = await r.get_signals(
        since=now - timedelta(hours=1),
        limit=10,
        as_of=now,
        wallet_public_ids=["00000000-0000-7000-8000-000000000001"],
    )
    assert len(result_matching) == 1


@pytest.mark.asyncio
async def test_get_executions_filters_by_wallet_public_ids(tmp_path: Path) -> None:
    """Verify ``get_executions`` applies the ``wallet_public_ids`` filter.

    Given: An execution for wallet w-1,
    When: ``get_executions(wallet_public_ids=['other'])`` is called,
    Then: The execution is excluded.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
        client_order_id="c-exec",
        exchange_order_id="e-exec",
        created_at=now,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status="filled",
        session_id="s1",
        sequence_id=40,
        timestamp=now,
    )
    orders = await r.get_orders(limit=1, offset=0, as_of=now)
    order_pid = orders[0]["public_id"]
    await r.insert_execution(
        order_public_id=order_pid,
        trade_id="t1",
        side="buy",
        size=1.0,
        price=50000.0,
        fee=0.1,
        fee_asset="USD",
        status="filled",
        session_id="s1",
        sequence_id=41,
        timestamp=now,
        wallet_public_id="00000000-0000-7000-8000-000000000001",
    )
    result = await r.get_executions(
        limit=10,
        as_of=now,
        wallet_public_ids=["00000000-0000-7000-8000-fffffffffff9"],
    )
    assert len(result) == 0
    result_matching = await r.get_executions(
        limit=10,
        as_of=now,
        wallet_public_ids=["00000000-0000-7000-8000-000000000001"],
    )
    assert len(result_matching) == 1


@pytest.mark.asyncio
async def test_get_positions_filters_by_wallet_public_ids(tmp_path: Path) -> None:
    """Verify ``get_positions`` applies the ``wallet_public_ids`` filter.

    Given: A position for wallet w-1,
    When: ``get_positions(wallet_public_ids=['other'])`` is called,
    Then: The position is excluded.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Position(
                instrument_public_id=inst_pid,
                wallet_public_id="00000000-0000-7000-8000-000000000001",
                quantity=1.0,
                average_price=50000.0,
                unrealized_pnl=0.0,
                realized_pnl=0.0,
                timestamp=now,
                session_id="s1",
                sequence_id=50,
            )
        )
        await s.commit()
    result = await r.get_positions(
        as_of=now,
        wallet_public_ids=["00000000-0000-7000-8000-fffffffffff9"],
    )
    assert len(result) == 0
    result_matching = await r.get_positions(
        as_of=now,
        wallet_public_ids=["00000000-0000-7000-8000-000000000001"],
    )
    assert len(result_matching) == 1


@pytest.mark.asyncio
async def test_get_positions_single_cycle_returns_cycle_pid(tmp_path: Path) -> None:
    """Verify get_positions returns position_cycle_public_id for unambiguous cycle.

    Given: One position and one open cycle for the same instrument/exchange/mode/wallet,
    When: get_positions is called,
    Then: position_cycle_public_id is the cycle's public_id.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Position(
                instrument_public_id=inst_pid,
                wallet_public_id="wallet-1",
                quantity=1.5,
                average_price=48000.0,
                unrealized_pnl=0.0,
                realized_pnl=0.0,
                timestamp=now,
                session_id="s1",
                sequence_id=30,
            )
        )
        await s.commit()
    cycle_row = _make_cycle_row(
        instrument_public_id=inst_pid,
        exchange="kraken",
        mode="live",
        shard_key="kraken.BTC-USD.live",
        wallet_public_id="wallet-1",
        direction="long",
        max_qty=1.5,
        opened_at=now,
        timestamp=now,
        sequence_id=31,
    )
    _, cycle_pid = await r.insert_position_cycle(cycle_row)
    result = await r.get_positions(as_of=now)
    assert len(result) == 1
    assert result[0]["position_cycle_public_id"] == cycle_pid


@pytest.mark.asyncio
async def test_get_positions_multiple_cycles_returns_null(tmp_path: Path) -> None:
    """Verify get_positions returns NULL when multiple cycles match one position.

    Given: One position and two open cycles for the same instrument/exchange/mode/wallet
    (different shard_keys, e.g. paper mode with strategy tags),
    When: get_positions is called,
    Then: position_cycle_public_id is None (fail-closed).
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Position(
                instrument_public_id=inst_pid,
                wallet_public_id="wallet-1",
                mode="paper",
                quantity=2.0,
                average_price=48000.0,
                unrealized_pnl=0.0,
                realized_pnl=0.0,
                timestamp=now,
                session_id="s1",
                sequence_id=30,
            )
        )
        await s.commit()
    cycle_a = _make_cycle_row(
        instrument_public_id=inst_pid,
        exchange="kraken",
        mode="paper",
        shard_key="kraken.BTC-USD.paper.momentum",
        wallet_public_id="wallet-1",
        direction="long",
        max_qty=1.0,
        opened_at=now,
        timestamp=now,
        sequence_id=31,
    )
    cycle_b = _make_cycle_row(
        instrument_public_id=inst_pid,
        exchange="kraken",
        mode="paper",
        shard_key="kraken.BTC-USD.paper.mean_revert",
        wallet_public_id="wallet-1",
        direction="long",
        max_qty=1.0,
        opened_at=now,
        timestamp=now,
        sequence_id=32,
    )
    await r.insert_position_cycle(cycle_a)
    await r.insert_position_cycle(cycle_b)
    result = await r.get_positions(as_of=now)
    assert len(result) == 1
    assert result[0]["position_cycle_public_id"] is None


@pytest.mark.asyncio
async def test_get_positions_compiles_against_postgres_without_uuid_aggregate(
    tmp_path: Path,
) -> None:
    """Verify get_positions SQL is portable to PostgreSQL and free of UUID-ordering assumptions.

    Given:
        - PostgreSQL has no ``min(uuid)`` / ``max(uuid)`` aggregates and
          would raise ``asyncpg.UndefinedFunctionError`` for a bare
          aggregate over the ``UUID``-typed ``public_id`` column.
        - Using ``min(public_id)`` to "pick one" silently assumes uuid7
          time-ordering; if the generator ever changed (uuid4/uuid5),
          the semantics would break without a syntax error — a latent
          landmine.
    When: get_positions builds its SQL for the open-cycle resolution.
    Then: The query uses a NOT-EXISTS anti-join (not an aggregate),
        with self-exclusion via the internal PK ``id`` so no UUID
        comparison or ordering assumption is involved.

    Regression for the live failure observed via /api/positions:
    ``asyncpg.UndefinedFunctionError: function min(uuid) does not exist``.
    """
    captured: list[Any] = []

    class _CaptureSession:
        async def __aenter__(self) -> _CaptureSession:
            return self

        async def __aexit__(
            self,
            exc_type: type[BaseException] | None,
            exc: BaseException | None,
            tb: TracebackType | None,
        ) -> None:
            return None

        async def execute(self, stmt: Any) -> Any:
            captured.append(stmt)
            result = MagicMock()
            result.all.return_value = []
            return result

    r, _, _ = await _seed_full_repo(tmp_path)

    def _session_factory() -> _CaptureSession:
        return _CaptureSession()

    with patch.object(r, "session", _session_factory):
        await r.get_positions(as_of=datetime.now(UTC))

    assert len(captured) == 1
    sql_lower = str(captured[0].compile(dialect=postgresql.dialect())).lower()
    assert "min(position_cycles.public_id" not in sql_lower
    assert "max(position_cycles.public_id" not in sql_lower
    assert "not (exists" in sql_lower or "not exists" in sql_lower


@pytest.mark.asyncio
async def test_get_accruals_wallet_filter(tmp_path: Path) -> None:
    """Verify get_accruals filters by wallet_public_id when provided.

    Given: Two accruals for different wallets on the same instrument,
    When: get_accruals called with wallet_public_id,
    Then: Only the matching wallet's accrual is returned.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    wallet_a = "00000000-0000-7000-8000-000000000001"
    wallet_b = "00000000-0000-7000-8000-000000000002"
    for wallet, seq in [(wallet_a, 901), (wallet_b, 902)]:
        await r.insert_accrual(
            {
                "instrument_public_id": inst_pid,
                "wallet_public_id": wallet,
                "mode": "live",
                "accrual_type": "funding",
                "accrued_at": datetime(2026, 4, 6, 4, 0, 0, tzinfo=UTC),
                "amount": -1.0,
                "amount_asset": "USD",
                "rate": 0.0001,
                "notional": 100000.0,
                "position_quantity_at_accrual": 1.0,
                "exchange": "kraken",
                "session_id": "s1",
                "sequence_id": seq,
                "timestamp": now,
            }
        )
    rows = await r.get_accruals(
        instrument_public_id=inst_pid,
        mode="live",
        range_start=now - timedelta(hours=1),
        range_end=now + timedelta(hours=1),
        wallet_public_id=wallet_a,
    )
    assert len(rows) == 1


@pytest.mark.asyncio
async def test_get_last_accrual_wallet_filter(tmp_path: Path) -> None:
    """Verify get_last_accrual filters by wallet_public_id when provided.

    Given: Two accruals for different wallets on the same instrument,
    When: get_last_accrual called with wallet_public_id,
    Then: Only the matching wallet's accrual is returned.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    wallet_a = "00000000-0000-7000-8000-000000000001"
    wallet_b = "00000000-0000-7000-8000-000000000002"
    for wallet, seq, accrued in [
        (wallet_a, 901, datetime(2026, 4, 6, 4, 0, 0, tzinfo=UTC)),
        (wallet_b, 902, datetime(2026, 4, 6, 8, 0, 0, tzinfo=UTC)),
    ]:
        await r.insert_accrual(
            {
                "instrument_public_id": inst_pid,
                "wallet_public_id": wallet,
                "mode": "live",
                "accrual_type": "funding",
                "accrued_at": accrued,
                "amount": -1.0,
                "amount_asset": "USD",
                "rate": 0.0001,
                "notional": 100000.0,
                "position_quantity_at_accrual": 1.0,
                "exchange": "kraken",
                "session_id": "s1",
                "sequence_id": seq,
                "timestamp": now,
            }
        )
    row = await r.get_last_accrual(
        instrument_public_id=inst_pid,
        mode="live",
        accrual_type="funding",
        wallet_public_id=wallet_a,
    )
    assert row is not None
    assert row["accrued_at"] == datetime(2026, 4, 6, 4, 0, 0, tzinfo=UTC)


@pytest.mark.asyncio
async def test_get_instrument_capabilities_returns_active_rows(tmp_path: Path) -> None:
    """Given seeded capability rows, When querying, Then active rows returned."""
    db_path = tmp_path / "cap.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            InstrumentOrderCapability(
                instrument_public_id="00000000-0000-4000-8000-0000000f0002",
                exchange="kraken",
                supported_order_types=["market", "limit"],
                supports_post_only=True,
                supports_reduce_only=False,
                supports_amend_in_place=False,
                supports_native_stop_loss=True,
                supports_native_take_profit=True,
                supports_trailing_stop_client_side=True,
                supports_market_making=False,
                supports_short_selling=True,
                supports_leverage=True,
                max_leverage_long=5.0,
                max_leverage_short=3.0,
                min_notional=10.0,
                max_order_size=1000.0,
                top_of_book_quality="realtime",
                timestamp=now,
                session_id="s1",
                sequence_id=1,
            )
        )
        s.add(
            InstrumentOrderCapability(
                instrument_public_id="inst-2",
                exchange="walutomat",
                supported_order_types=["limit"],
                supports_post_only=False,
                supports_reduce_only=False,
                supports_amend_in_place=False,
                supports_native_stop_loss=False,
                supports_native_take_profit=False,
                supports_trailing_stop_client_side=True,
                supports_market_making=False,
                supports_short_selling=False,
                supports_leverage=False,
                max_leverage_long=1.0,
                max_leverage_short=0.0,
                min_notional=None,
                max_order_size=None,
                top_of_book_quality="polled",
                timestamp=now,
                session_id="s1",
                sequence_id=2,
            )
        )
        await s.commit()
    rows = await r.get_instrument_capabilities(as_of=now)
    assert len(rows) == 2
    assert rows[0]["exchange"] == "kraken"
    assert rows[0]["supported_order_types"] == ["market", "limit"]
    assert rows[0]["supports_post_only"] is True
    assert rows[0]["max_leverage_long"] == 5.0
    assert rows[1]["exchange"] == "walutomat"


@pytest.mark.asyncio
async def test_get_current_instrument_capabilities_excludes_ahead_clock_revocation(
    tmp_path: Path,
) -> None:
    """Use the current capability even when its predecessor still looks active.

    Given: Reduce-only support revoked by a writer two seconds ahead.
    When: An order gate requests current capabilities.
    Then: The current version disallows reduce-only even at the lagging reader.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'capability_skew.db'}")
    await repo.create_all()
    now = datetime.now(UTC)
    ahead = now + timedelta(seconds=2)
    async with repo.session() as session:
        session.add_all(
            [
                InstrumentOrderCapability(
                    instrument_public_id="inst-1",
                    exchange="kraken",
                    supported_order_types=["market"],
                    supports_reduce_only=True,
                    timestamp=now,
                    known_to=ahead,
                    session_id="s1",
                    sequence_id=1,
                ),
                InstrumentOrderCapability(
                    instrument_public_id="inst-1",
                    exchange="kraken",
                    supported_order_types=["market"],
                    supports_reduce_only=False,
                    timestamp=ahead,
                    session_id="s2",
                    sequence_id=1,
                ),
            ]
        )
        await session.commit()
    historical = await repo.get_instrument_capabilities(now, "kraken", "inst-1")
    current = await repo.get_instrument_capabilities(None, "kraken", "inst-1")
    assert [row["supports_reduce_only"] for row in historical] == [True]
    assert [row["supports_reduce_only"] for row in current] == [False]


@pytest.mark.asyncio
async def test_get_instrument_capabilities_exchange_filter(tmp_path: Path) -> None:
    """Given rows for multiple exchanges, When filtering, Then only matching returned."""
    db_path = tmp_path / "cap_filter.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    async with r.session() as s:
        for ex in ("kraken", "walutomat"):
            s.add(
                InstrumentOrderCapability(
                    instrument_public_id=f"inst-{ex}",
                    exchange=ex,
                    supported_order_types=["limit"],
                    timestamp=now,
                    session_id="s1",
                    sequence_id=1,
                )
            )
        await s.commit()
    rows = await r.get_instrument_capabilities(as_of=now, exchange="kraken")
    assert len(rows) == 1
    assert rows[0]["exchange"] == "kraken"


@pytest.mark.asyncio
async def test_get_instrument_capabilities_instrument_filter(tmp_path: Path) -> None:
    """Given rows, When filtering by instrument, Then only matching returned."""
    db_path = tmp_path / "cap_inst.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    async with r.session() as s:
        for idx in (1, 2):
            s.add(
                InstrumentOrderCapability(
                    instrument_public_id=f"inst-{idx}",
                    exchange="kraken",
                    supported_order_types=["limit"],
                    timestamp=now,
                    session_id="s1",
                    sequence_id=idx,
                )
            )
        await s.commit()
    rows = await r.get_instrument_capabilities(as_of=now, instrument_public_id="inst-2")
    assert len(rows) == 1
    assert rows[0]["instrument_public_id"] == "inst-2"


@pytest.mark.asyncio
async def test_get_instrument_capabilities_empty(tmp_path: Path) -> None:
    """Given no rows, When querying, Then empty list returned."""
    db_path = tmp_path / "cap_empty.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    rows = await r.get_instrument_capabilities(as_of=datetime.now(UTC))
    assert rows == []


@pytest.mark.asyncio
async def test_get_venue_fee_schedules_returns_active_rows(tmp_path: Path) -> None:
    """Given seeded fee schedule rows, When querying, Then active rows returned."""
    db_path = tmp_path / "fees.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            VenueFeeSchedule(
                exchange="kraken",
                instrument_public_id=None,
                fee_tier="default",
                maker_bps=16.0,
                taker_bps=26.0,
                min_volume_30d=None,
                currency="USD",
                timestamp=now,
                session_id="s1",
                sequence_id=1,
            )
        )
        s.add(
            VenueFeeSchedule(
                exchange="kraken",
                instrument_public_id=None,
                fee_tier="vip_1",
                maker_bps=12.0,
                taker_bps=22.0,
                min_volume_30d=50000.0,
                currency="USD",
                timestamp=now,
                session_id="s1",
                sequence_id=2,
            )
        )
        await s.commit()
    rows = await r.get_venue_fee_schedules(as_of=now)
    assert len(rows) == 2
    assert rows[0]["fee_tier"] == "default"
    assert rows[0]["maker_bps"] == 16.0
    assert rows[0]["taker_bps"] == 26.0
    assert rows[1]["fee_tier"] == "vip_1"
    assert rows[1]["min_volume_30d"] == 50000.0


@pytest.mark.asyncio
async def test_get_venue_fee_schedules_exchange_filter(tmp_path: Path) -> None:
    """Given rows for multiple exchanges, When filtering, Then only matching returned."""
    db_path = tmp_path / "fees_filter.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    async with r.session() as s:
        for ex in ("kraken", "walutomat"):
            s.add(
                VenueFeeSchedule(
                    exchange=ex,
                    instrument_public_id=None,
                    fee_tier="default",
                    maker_bps=16.0,
                    taker_bps=26.0,
                    min_volume_30d=None,
                    currency="USD",
                    timestamp=now,
                    session_id="s1",
                    sequence_id=1,
                )
            )
        await s.commit()
    rows = await r.get_venue_fee_schedules(as_of=now, exchange="walutomat")
    assert len(rows) == 1
    assert rows[0]["exchange"] == "walutomat"


@pytest.mark.asyncio
async def test_get_venue_fee_schedules_empty(tmp_path: Path) -> None:
    """Given no rows, When querying, Then empty list returned."""
    db_path = tmp_path / "fees_empty.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    rows = await r.get_venue_fee_schedules(as_of=datetime.now(UTC))
    assert rows == []


@pytest.mark.asyncio
async def test_get_instrument_capabilities_temporal_filter(tmp_path: Path) -> None:
    """Closed rows (known_to <= as_of) are excluded; future rows excluded too."""
    db_path = tmp_path / "cap_temporal.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    t1 = datetime(2026, 1, 1, tzinfo=UTC)
    t2 = datetime(2026, 6, 1, tzinfo=UTC)
    t3 = datetime(2026, 12, 1, tzinfo=UTC)
    async with r.session() as s:
        s.add(
            InstrumentOrderCapability(
                instrument_public_id="inst-closed",
                exchange="kraken",
                supported_order_types=["limit"],
                timestamp=t1,
                known_to=t2,
                session_id="s1",
                sequence_id=1,
            )
        )
        s.add(
            InstrumentOrderCapability(
                instrument_public_id="inst-active",
                exchange="kraken",
                supported_order_types=["market"],
                timestamp=t1,
                known_to=KNOWN_TO_MAX,
                session_id="s1",
                sequence_id=2,
            )
        )
        s.add(
            InstrumentOrderCapability(
                instrument_public_id="inst-future",
                exchange="kraken",
                supported_order_types=["limit"],
                timestamp=t3,
                known_to=KNOWN_TO_MAX,
                session_id="s1",
                sequence_id=3,
            )
        )
        await s.commit()
    rows = await r.get_instrument_capabilities(as_of=t2)
    assert len(rows) == 1
    assert rows[0]["instrument_public_id"] == "inst-active"


@pytest.mark.asyncio
async def test_get_venue_fee_schedules_temporal_filter(tmp_path: Path) -> None:
    """Closed rows excluded; only active-at-as_of rows returned."""
    db_path = tmp_path / "fees_temporal.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    t1 = datetime(2026, 1, 1, tzinfo=UTC)
    t2 = datetime(2026, 6, 1, tzinfo=UTC)
    async with r.session() as s:
        s.add(
            VenueFeeSchedule(
                exchange="kraken",
                instrument_public_id=None,
                fee_tier="old",
                maker_bps=20.0,
                taker_bps=30.0,
                min_volume_30d=None,
                currency="USD",
                timestamp=t1,
                known_to=t2,
                session_id="s1",
                sequence_id=1,
            )
        )
        s.add(
            VenueFeeSchedule(
                exchange="kraken",
                instrument_public_id=None,
                fee_tier="current",
                maker_bps=16.0,
                taker_bps=26.0,
                min_volume_30d=None,
                currency="USD",
                timestamp=t1,
                known_to=KNOWN_TO_MAX,
                session_id="s1",
                sequence_id=2,
            )
        )
        await s.commit()
    rows = await r.get_venue_fee_schedules(as_of=t2)
    assert len(rows) == 1
    assert rows[0]["fee_tier"] == "current"


@pytest.mark.asyncio
async def test_insert_and_get_execution_plan(tmp_path: Path) -> None:
    """Given an inserted plan, When querying by public_id, Then row returned."""
    db_path = tmp_path / "plans.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_execution_plan(
        {
            "plan_type": "manual_once",
            "created_by_user_id": "user-1",
            "created_via": "ui",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "exchange": "kraken",
            "mode": "live",
            "shard_key": "kraken:BTC-USD:live",
            "wallet_public_id": "wallet-1",
            "total_quantity": 0.5,
            "side": "buy",
            "params": {"order_type": "limit", "price": 50000.0},
            "status": "pending",
            "created_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    assert _id > 0
    assert pid
    row = await r.get_execution_plan(pid, as_of=now)
    assert row is not None
    assert row["plan_type"] == "manual_once"
    assert row["status"] == "pending"
    assert row["total_quantity"] == 0.5


@pytest.mark.asyncio
async def test_get_execution_plans_with_filters(tmp_path: Path) -> None:
    """Given multiple plans, When filtering, Then correct subset returned."""
    db_path = tmp_path / "plans_filter.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    for i, status in enumerate(("pending", "active", "completed")):
        await r.insert_execution_plan(
            {
                "plan_type": "manual_once",
                "created_by_user_id": "user-1",
                "created_via": "ui",
                "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
                "exchange": "kraken",
                "mode": "live",
                "shard_key": "kraken:BTC-USD:live",
                "wallet_public_id": "wallet-1",
                "total_quantity": 1.0,
                "side": "buy",
                "params": {},
                "status": status,
                "created_at": now,
                "session_id": "s1",
                "sequence_id": i + 1,
                "timestamp": now,
            }
        )
    rows = await r.get_execution_plans(as_of=now, status="active")
    assert len(rows) == 1
    assert rows[0]["status"] == "active"
    all_rows = await r.get_execution_plans(as_of=now)
    assert len(all_rows) == 3


@pytest.mark.asyncio
async def test_update_execution_plan_status_scd2(tmp_path: Path) -> None:
    """Given an active plan, When updating status, Then SCD2 versioning applied."""
    db_path = tmp_path / "plans_scd2.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_execution_plan(
        {
            "plan_type": "manual_once",
            "created_by_user_id": "user-1",
            "created_via": "ui",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "exchange": "kraken",
            "mode": "live",
            "shard_key": "kraken:BTC-USD:live",
            "wallet_public_id": "wallet-1",
            "total_quantity": 1.0,
            "side": "buy",
            "params": {},
            "status": "pending",
            "created_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    later = now + timedelta(days=1)
    new_id = await r.update_execution_plan_status(
        public_id=pid,
        new_status="active",
        bus_time=later,
        session_id="s2",
        sequence_id=2,
        started_at=later,
    )
    assert new_id is not None
    assert new_id != _id
    row = await r.get_execution_plan(pid, as_of=later)
    assert row is not None
    assert row["status"] == "active"
    assert row["started_at"] == later


@pytest.mark.asyncio
async def test_update_execution_plan_status_not_found(tmp_path: Path) -> None:
    """Given no matching plan, When updating, Then None returned."""
    db_path = tmp_path / "plans_notfound.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    result = await r.update_execution_plan_status(
        public_id="nonexistent",
        new_status="active",
        bus_time=datetime.now(UTC),
        session_id="s1",
        sequence_id=1,
    )
    assert result is None


def _claim_cancel_plan_payload(now: datetime, status: str = "active") -> ExecutionPlanInsertRow:
    """Insert payload for the cancel-claim repo tests."""
    return {
        "plan_type": "manual_once",
        "created_by_user_id": "user-1",
        "created_via": "ui",
        "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
        "exchange": "kraken",
        "mode": "live",
        "shard_key": "kraken:BTC-USD:live",
        "wallet_public_id": "wallet-1",
        "operator_public_id": "op-1",
        "total_quantity": 1.0,
        "side": "buy",
        "params": {},
        "status": status,
        "created_at": now,
        "session_id": "s1",
        "sequence_id": 1,
        "timestamp": now,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("expected_child", "cancelled"),
    [("obsolete", False), ("replacement", True), ("replacement", False)],
)
async def test_guarded_plan_status_requires_current_nonterminal_child(
    tmp_path: Path, expected_child: str, cancelled: bool
) -> None:
    """Apply a protective order-status event to its current parent only.

    Given a replacement or cancellation committed after the event's timestamp,
    When the callback attempts a child-guarded plan status update,
    Then only the current child of a nonterminal plan can advance that revision.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'guarded-plan.db'}")
    await repo.create_all()
    replacement_at = datetime.now(UTC)
    event_at = replacement_at - timedelta(seconds=1)
    payload = _claim_cancel_plan_payload(event_at - timedelta(seconds=1))
    payload["plan_type"] = "bracket"
    payload["params"] = {"child_client_order_id": "obsolete"}
    _, plan_id = await repo.insert_execution_plan(payload)
    await repo.revise_execution_plan_params(
        plan_id,
        {"child_client_order_id": None, "child_client_order_ids": ["replacement"]},
        replacement_at,
        "replace",
        2,
    )
    if cancelled:
        assert await repo.update_execution_plan_status(
            plan_id, "cancelled", replacement_at, "cancel", 3
        )

    updated = await repo.update_execution_plan_status(
        plan_id,
        "failed",
        event_at,
        "status-event",
        4,
        expected_child_client_order_id=expected_child,
    )

    current_plan = await repo.get_execution_plan(plan_id, as_of=None)
    assert current_plan is not None
    assert current_plan["timestamp"] >= replacement_at
    if cancelled:
        assert updated is None
        assert current_plan["status"] == "cancelled"
    elif expected_child == "obsolete":
        assert updated is None
        assert current_plan["status"] == "active"
    else:
        assert updated is not None
        assert current_plan["status"] == "failed"


@pytest.mark.asyncio
async def test_claim_execution_plan_cancel_claims_when_actionable(tmp_path: Path) -> None:
    """Given an active plan, When claiming, Then outcome=claimed + key persisted."""
    db_path = tmp_path / "claim_cancel.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_execution_plan(_claim_cancel_plan_payload(now))
    later = now + timedelta(days=1)
    result = await r.claim_execution_plan_cancel(
        public_id=pid,
        idempotency_key="key-A",
        bus_time=later,
        session_id="s2",
        sequence_id=2,
        cancel_requested_at=later,
    )
    assert result["outcome"] == "claimed"
    assert result["plan"] is not None
    assert result["plan"]["status"] == "cancel_requested"
    assert result["plan"]["cancel_idempotency_key"] == "key-A"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "send_evidence",
    [
        "unsent",
        "closed",
        "failed",
        "started",
        "unreserved",
        "unlinked",
        "initial",
        "venue_id",
        "acked",
    ],
)
async def test_protective_cancel_claim_reads_current_replacement(
    tmp_path: Path, send_evidence: str
) -> None:
    """Claim the latest protective plan revision under the wallet fence.

    Given: A replacement revision newer than the caller's cancel timestamp.
    When: The cancel transaction claims the plan and checks durable evidence.
    Then: Only the proven unsent replacement releases its reservation and cannot dispatch.
    """
    db_path = tmp_path / "protective_cancel.db"
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await repo.create_all()
    replacement_at = datetime.now(UTC)
    requested_at = replacement_at - timedelta(seconds=1)
    _, plan_id = await repo.insert_execution_plan(
        {
            **_claim_cancel_plan_payload(replacement_at - timedelta(seconds=2)),
            "plan_type": "bracket",
            "wallet_public_id": _TEST_WALLET_A,
            "params": {"child_client_order_id": "previous", "native_instrument": "BTC-USD"},
        }
    )
    child_ids: list[JsonValue] = [] if send_evidence == "unlinked" else ["replacement"]
    await repo.revise_execution_plan_params(
        public_id=plan_id,
        param_updates={"child_client_order_id": None, "child_client_order_ids": child_ids},
        bus_time=replacement_at,
        session_id="s2",
        sequence_id=2,
    )
    _, replacement_id = await repo.insert_trade_command(
        {
            "command_type": "create",
            "shard_key": "kraken:BTC-USD:live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "bracket",
            "client_order_id": "replacement",
            "venue_client_id": "replacement",
            "side": "sell",
            "order_type": "market",
            "quantity": 1,
            "reduce_only": True,
            "status": "failed" if send_evidence == "failed" else "dispatched",
            "created_at": replacement_at,
            "session_id": "s2",
            "sequence_id": 2,
            "timestamp": replacement_at,
            "plan_public_id": plan_id,
            "wallet_public_id": _TEST_WALLET_A,
            "supersedes_command_id": (
                None if send_evidence == "initial" else "00000000-0000-4000-8000-0000000f0003"
            ),
            "exchange_order_id": "known-order-id" if send_evidence == "venue_id" else None,
        }
    )
    if send_evidence == "acked":
        await repo.update_trade_command_status(
            replacement_id, "accepted", datetime.now(UTC), "s2", 3, acked_at=replacement_at
        )
    async with repo.live_wallet_writer(_TEST_WALLET_A) as session:
        if send_evidence != "unreserved":
            session.add(
                LiveWalletReservation(
                    wallet_id=_TEST_WALLET_A, client_id="replacement", intent={}, upper_eur="1"
                )
            )
        if send_evidence in ("started", "closed"):
            await session.flush()
            session.add(
                LiveWalletReservationFact(
                    wallet_id=_TEST_WALLET_A,
                    client_id="replacement",
                    fact=send_evidence,
                    recorded_at=replacement_at,
                    detail={"basis": "never_sent"} if send_evidence == "closed" else None,
                )
            )
        await session.commit()

    claimed = await repo.claim_execution_plan_cancel(
        public_id=plan_id,
        idempotency_key="cancel-key",
        bus_time=requested_at,
        session_id="s3",
        sequence_id=3,
        cancel_requested_at=requested_at,
    )

    assert claimed["outcome"] == "claimed"
    unsent = send_evidence in ("unsent", "closed", "failed")
    assert claimed["protective_child_unsent"] is unsent
    current_plan = claimed["plan"]
    assert current_plan is not None
    assert current_plan["timestamp"] >= replacement_at
    assert current_plan["params"]["child_client_order_ids"] == child_ids
    expected_status = "cancelled" if unsent else "cancel_requested"
    assert current_plan["status"] == expected_status
    assert current_plan["completed_at"] == (current_plan["timestamp"] if unsent else None)
    assert await repo.get_execution_plan(plan_id, as_of=current_plan["timestamp"]) == current_plan
    await _assert_protective_cancel_command(repo, current_plan, replacement_id, send_evidence)


async def _assert_protective_cancel_command(
    repo: SQLAlchemyRepository, plan: ExecutionPlanRow, replacement_id: str, send_evidence: str
) -> None:
    """Check the replacement outcome without running an executor or reconciler.

    Args:
        repo: Repository backed by this test's pristine database clone.
        plan: Plan revision returned by the cancellation transaction.
        replacement_id: Durable identity of the replacement command.
        send_evidence: Evidence present before the cancellation raced the send.
    """
    bus_time = plan["timestamp"]
    command = await repo.get_trade_command_by_public_id(replacement_id, as_of=bus_time)
    assert command is not None
    events = await repo.get_order_lifecycle_events(["replacement"])
    async with repo.session() as session:
        key = (_TEST_WALLET_A, "replacement")
        closed = await session.get(LiveWalletReservationFact, (*key, "closed"))
        started = await session.get(LiveWalletReservationFact, (*key, "started"))
        assert (started is not None) == (send_evidence == "started")
    if plan["status"] != "cancelled":
        assert command["status"] == ("accepted" if send_evidence == "acked" else "dispatched")
        if send_evidence == "acked":
            assert command["acked_at"] is not None and command["exchange_order_id"] is None
        assert closed is None
        assert not events
        return
    assert closed is not None
    assert closed.detail == {"basis": "never_sent"}
    assert command["status"] == "failed"
    if send_evidence == "failed":
        assert command["terminal_at"] is None
        assert not events
        return
    assert command["last_error"] == LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT
    assert command["terminal_at"] == bus_time
    historical = await repo.get_trade_command_by_public_id(
        replacement_id, as_of=bus_time - timedelta(microseconds=1)
    )
    assert historical is not None and historical["status"] == "dispatched"
    assert len(events) == 1
    assert events[0]["command_public_id"] == replacement_id
    assert events[0]["event_type"] == "order_interlock_blocked"
    assert events[0]["error"] == LIVE_PROTECTIVE_REPLACEMENT_NOT_CURRENT

    replay = await repo.claim_execution_plan_cancel(
        plan["public_id"], "cancel-key", bus_time, "s3", 4, bus_time
    )
    assert replay["outcome"] == "replay"
    assert replay["plan"] == plan
    assert await repo.get_order_lifecycle_events(["replacement"]) == events


@pytest.mark.asyncio
async def test_protective_cancel_requires_plan_to_still_exist_under_wallet_fence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An archived plan must not be recreated by a pending cancellation.

    Given: The cancellation request scoped a live protective plan to its wallet.
    When: The plan stops being current before cancellation acquires the wallet fence.
    Then: There is no cancel transition and the previous revision remains historical.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'archived-plan.db'}")
    await repo.create_all()
    now = datetime.now(UTC)
    created_at = now - timedelta(seconds=1)
    payload = _claim_cancel_plan_payload(created_at)
    payload["plan_type"] = "bracket"
    payload["wallet_public_id"] = _TEST_WALLET_A
    _, plan_id = await repo.insert_execution_plan(payload)
    find_wallet = repo._live_protective_cancel_wallet

    async def archive_after_wallet_read(public_id: str) -> str | None:
        """Retire the plan after its scope is read, through a competing transaction.

        Args:
            public_id: Protective plan scoping the pending cancel request.

        Returns:
            The wallet observed before the plan was archived.
        """
        wallet_id = await find_wallet(public_id)
        assert wallet_id == _TEST_WALLET_A
        async with repo.live_wallet_writer(wallet_id) as session:
            await session.execute(
                sqlalchemy_update(ExecutionPlan)
                .where(ExecutionPlan.public_id == public_id, ExecutionPlan.known_to == KNOWN_TO_MAX)
                .values(known_to=now)
            )
            await session.commit()
        return wallet_id

    monkeypatch.setattr(repo, "_live_protective_cancel_wallet", archive_after_wallet_read)
    result = await repo.claim_execution_plan_cancel(plan_id, "key", now, "s2", 2, now)

    assert result == {"outcome": "not_found", "plan": None}
    assert await repo.get_execution_plan(plan_id, as_of=None) is None
    historic = await repo.get_execution_plan(plan_id, as_of=created_at)
    assert historic is not None and historic["status"] == "active"


@pytest.mark.asyncio
@pytest.mark.parametrize("stale_child", [False, True], ids=["conflicting-evidence", "stale-child"])
async def test_protective_retry_keeps_reservation_without_current_refusal_proof(
    tmp_path: Path, stale_child: bool
) -> None:
    """Refuse to release a protective reservation on stale or conflicting evidence.

    Given: A fired protective child has a retryable failure and a retained reservation.
    When: Its command stops being current or conflicting lifecycle evidence arrives.
    Then: The fenced retry check preserves the reservation and the plan's child link.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'protective-retry.db'}")
    await repo.create_all()
    happened_at = datetime.now(UTC) - timedelta(seconds=2)
    payload = _claim_cancel_plan_payload(happened_at)
    payload["plan_type"] = "bracket"
    payload["wallet_public_id"] = _TEST_WALLET_A
    payload["params"] = {"child_client_order_ids": ["previous"], "native_instrument": "BTC-USD"}
    _, plan_id = await repo.insert_execution_plan(payload)
    _, command_id = await repo.insert_trade_command(
        {
            "command_type": "create",
            "shard_key": "kraken:BTC-USD:live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "bracket",
            "client_order_id": "previous",
            "venue_client_id": "previous",
            "side": "sell",
            "order_type": "market",
            "quantity": 1,
            "reduce_only": True,
            "status": "dispatched",
            "created_at": happened_at,
            "timestamp": happened_at,
            "session_id": "first-send",
            "sequence_id": 1,
            "plan_public_id": plan_id,
            "wallet_public_id": _TEST_WALLET_A,
        }
    )
    await repo.update_trade_command_status(
        command_id,
        "failed",
        happened_at + timedelta(seconds=1),
        "retire",
        2,
        last_error=PROTECTIVE_DISPATCH_EXPIRED,
    )
    plan = await repo.get_execution_plan(plan_id, as_of=None)
    assert plan is not None
    previous = await load_protective_retry_source(repo, plan, "previous")
    assert previous is not None and previous["public_id"] == command_id
    await _invalidate_protective_retry(repo, command_id, stale_child)

    assert not await release_refused_protective_reservation(repo, plan, previous)

    async with repo.session() as session:
        key = (_TEST_WALLET_A, "previous")
        assert await session.get(LiveWalletReservation, key) is not None
        assert await session.get(LiveWalletReservationFact, (*key, "closed")) is None
    assert await repo.get_execution_plan(plan_id, as_of=None) == plan


async def _invalidate_protective_retry(
    repo: SQLAlchemyRepository, command_id: str, stale_child: bool
) -> None:
    """Insert the retained reservation and change the observed retry evidence.

    Args:
        repo: Repository for the fired protective child.
        command_id: Durable identity read by the preliminary retry lookup.
        stale_child: Whether the command was retired before the fenced read.
    """
    now = datetime.now(UTC)
    async with repo.live_wallet_writer(_TEST_WALLET_A) as session:
        session.add(
            LiveWalletReservation(
                wallet_id=_TEST_WALLET_A, client_id="previous", intent={}, upper_eur="1"
            )
        )
        if stale_child:
            await session.execute(
                sqlalchemy_update(TradeCommand)
                .where(TradeCommand.public_id == command_id, TradeCommand.known_to == KNOWN_TO_MAX)
                .values(known_to=now)
            )
        else:
            await repo.insert_venue_event_in_transaction(
                session,
                {
                    "event_type": "order_rejected",
                    "wallet_public_id": _TEST_WALLET_A,
                    "exchange": "kraken",
                    "instrument": "BTC-USD",
                    "mode": "live",
                    "shard_key": "kraken:BTC-USD:live",
                    "client_order_id": "previous",
                    "command_public_id": command_id,
                    "side": "sell",
                    "session_id": "late-refusal",
                    "sequence_id": 3,
                    "received_at": now,
                    "timestamp": now,
                },
            )
        await session.commit()


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        ({"child_client_order_id": "legacy"}, "legacy"),
        ({"child_client_order_ids": [], "child_client_order_id": "legacy"}, "legacy"),
        ({"child_client_order_ids": ["current"], "child_client_order_id": "current"}, "current"),
        ({"child_client_order_ids": ["current"], "child_client_order_id": "different"}, None),
        ({"child_client_order_ids": ["current", "other"]}, None),
        ({"child_client_order_ids": "current", "child_client_order_id": "legacy"}, None),
        ({"child_client_order_ids": [None]}, None),
        ({"child_client_order_id": ""}, None),
    ],
)
def test_protective_cancel_child_requires_unambiguous_identity(
    params: JsonObject, expected: str | None
) -> None:
    """Read an exact current or legacy protective child for cancellation.

    Given persisted plan params in current, legacy, or malformed form,
    When cancellation looks for exactly one child,
    Then ambiguous or malformed identities never become venue targets.
    """
    assert protective_plan_cancel_child(params) == expected


@pytest.mark.asyncio
async def test_claim_execution_plan_cancel_replay_on_matching_key(tmp_path: Path) -> None:
    """Given a plan already cancelled with a key, When same key claims, Then replay."""
    db_path = tmp_path / "claim_replay.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_execution_plan(_claim_cancel_plan_payload(now))
    later = now + timedelta(days=1)
    await r.claim_execution_plan_cancel(
        public_id=pid,
        idempotency_key="key-A",
        bus_time=later,
        session_id="s2",
        sequence_id=2,
        cancel_requested_at=later,
    )
    even_later = later + timedelta(minutes=1)
    result = await r.claim_execution_plan_cancel(
        public_id=pid,
        idempotency_key="key-A",
        bus_time=even_later,
        session_id="s3",
        sequence_id=3,
        cancel_requested_at=even_later,
    )
    assert result["outcome"] == "replay"
    assert result["plan"] is not None
    assert result["plan"]["cancel_idempotency_key"] == "key-A"


@pytest.mark.asyncio
async def test_claim_execution_plan_cancel_key_mismatch_blocks_overwrite(tmp_path: Path) -> None:
    """Given a plan claimed with key-A, When key-B claims, Then key_mismatch (no overwrite)."""
    db_path = tmp_path / "claim_mismatch.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_execution_plan(_claim_cancel_plan_payload(now))
    later = now + timedelta(days=1)
    await r.claim_execution_plan_cancel(
        public_id=pid,
        idempotency_key="key-A",
        bus_time=later,
        session_id="s2",
        sequence_id=2,
        cancel_requested_at=later,
    )
    even_later = later + timedelta(minutes=2)
    result = await r.claim_execution_plan_cancel(
        public_id=pid,
        idempotency_key="key-B",
        bus_time=even_later,
        session_id="s3",
        sequence_id=3,
        cancel_requested_at=even_later,
    )
    assert result["outcome"] == "key_mismatch"
    current = await r.get_execution_plan(pid, as_of=even_later)
    assert current is not None
    assert current["cancel_idempotency_key"] == "key-A"


@pytest.mark.asyncio
async def test_claim_execution_plan_cancel_key_mismatch_precedence_over_terminal(
    tmp_path: Path,
) -> None:
    """``key_mismatch`` takes precedence over ``terminal``.

    Given: a plan that ran to terminal under key-A,
    When: caller B claims with key-B,
    Then: outcome=``key_mismatch`` (not ``terminal``). Idempotency
        contract: a different cancel key targeting a plan that
        already claimed one MUST surface as
        ``idempotency_key_conflict``, even if the plan has since
        moved to a terminal status.
    """
    db_path = tmp_path / "claim_mismatch_terminal.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_execution_plan(_claim_cancel_plan_payload(now))
    later = now + timedelta(days=1)
    await r.claim_execution_plan_cancel(
        public_id=pid,
        idempotency_key="key-A",
        bus_time=later,
        session_id="s2",
        sequence_id=2,
        cancel_requested_at=later,
    )
    await r.update_execution_plan_status(
        public_id=pid,
        new_status="cancelled",
        bus_time=later + timedelta(seconds=30),
        session_id="s3",
        sequence_id=3,
    )
    even_later = later + timedelta(minutes=1)
    result = await r.claim_execution_plan_cancel(
        public_id=pid,
        idempotency_key="key-B",
        bus_time=even_later,
        session_id="s4",
        sequence_id=4,
        cancel_requested_at=even_later,
    )
    assert result["outcome"] == "key_mismatch"


@pytest.mark.asyncio
async def test_claim_execution_plan_cancel_terminal_outcome(tmp_path: Path) -> None:
    """Given a terminal plan, When claiming, Then outcome=terminal."""
    db_path = tmp_path / "claim_terminal.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_execution_plan(_claim_cancel_plan_payload(now, status="cancelled"))
    later = now + timedelta(days=1)
    result = await r.claim_execution_plan_cancel(
        public_id=pid,
        idempotency_key="key-X",
        bus_time=later,
        session_id="s2",
        sequence_id=2,
        cancel_requested_at=later,
    )
    assert result["outcome"] == "terminal"
    assert result["plan"] is not None
    assert result["plan"]["status"] == "cancelled"


@pytest.mark.asyncio
async def test_claim_execution_plan_cancel_in_progress_outcome(tmp_path: Path) -> None:
    """Given a cancel-requested plan w/ no key, When claiming, Then outcome=in_progress."""
    db_path = tmp_path / "claim_inprog.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_execution_plan(
        _claim_cancel_plan_payload(now, status="cancel_requested")
    )
    later = now + timedelta(days=1)
    result = await r.claim_execution_plan_cancel(
        public_id=pid,
        idempotency_key="key-X",
        bus_time=later,
        session_id="s2",
        sequence_id=2,
        cancel_requested_at=later,
    )
    assert result["outcome"] == "in_progress"


@pytest.mark.asyncio
async def test_claim_execution_plan_cancel_not_found_outcome(tmp_path: Path) -> None:
    """Given no matching plan, When claiming, Then outcome=not_found."""
    db_path = tmp_path / "claim_notfound.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    result = await r.claim_execution_plan_cancel(
        public_id="nonexistent",
        idempotency_key="key-X",
        bus_time=datetime.now(UTC),
        session_id="s1",
        sequence_id=1,
        cancel_requested_at=datetime.now(UTC),
    )
    assert result["outcome"] == "not_found"
    assert result["plan"] is None


@pytest.mark.asyncio
async def test_claim_execution_plan_cancel_admits_keyless_caller(tmp_path: Path) -> None:
    """Given an active plan, When caller passes None key, Then claim succeeds without key."""
    db_path = tmp_path / "claim_keyless.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_execution_plan(_claim_cancel_plan_payload(now))
    later = now + timedelta(days=1)
    result = await r.claim_execution_plan_cancel(
        public_id=pid,
        idempotency_key=None,
        bus_time=later,
        session_id="s2",
        sequence_id=2,
        cancel_requested_at=later,
    )
    assert result["outcome"] == "claimed"
    assert result["plan"] is not None
    assert result["plan"]["status"] == "cancel_requested"
    assert result["plan"]["cancel_idempotency_key"] is None


@pytest.mark.asyncio
async def test_get_active_execution_plans(tmp_path: Path) -> None:
    """Given plans with various statuses, When querying active, Then only actionable returned."""
    db_path = tmp_path / "plans_active.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    for i, status in enumerate(("pending", "active", "completed", "cancelled", "armed")):
        await r.insert_execution_plan(
            {
                "plan_type": "manual_once",
                "created_by_user_id": "user-1",
                "created_via": "ui",
                "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
                "exchange": "kraken",
                "mode": "live",
                "shard_key": "kraken:BTC-USD:live",
                "wallet_public_id": "wallet-1",
                "total_quantity": 1.0,
                "side": "buy",
                "params": {},
                "status": status,
                "created_at": now,
                "session_id": "s1",
                "sequence_id": i + 1,
                "timestamp": now,
            }
        )
    rows = await r.get_active_execution_plans()
    statuses = {row["status"] for row in rows}
    assert statuses == {"pending", "active", "armed"}
    assert "completed" not in statuses
    assert "cancelled" not in statuses


@pytest.mark.asyncio
async def test_insert_and_get_plan_checkpoint(tmp_path: Path) -> None:
    """Given a plan, When inserting checkpoints, Then latest is returned."""
    db_path = tmp_path / "plans_cp.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_execution_plan(
        {
            "plan_type": "manual_once",
            "created_by_user_id": "user-1",
            "created_via": "ui",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "exchange": "kraken",
            "mode": "live",
            "shard_key": "kraken:BTC-USD:live",
            "wallet_public_id": "wallet-1",
            "total_quantity": 1.0,
            "side": "buy",
            "params": {},
            "status": "active",
            "created_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    t1 = datetime(2026, 4, 10, 12, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 4, 10, 12, 0, 10, tzinfo=UTC)
    await r.insert_execution_plan_checkpoint(
        plan_public_id=pid,
        state={"version": 1},
        last_venue_event_id=10,
        checkpoint_at=t1,
        session_id="s1",
        sequence_id=2,
        bus_time=t1,
    )
    await r.insert_execution_plan_checkpoint(
        plan_public_id=pid,
        state={"version": 2},
        last_venue_event_id=20,
        checkpoint_at=t2,
        session_id="s1",
        sequence_id=3,
        bus_time=t2,
    )
    cp = await r.get_latest_plan_checkpoint(pid)
    assert cp is not None
    assert cp["state"]["version"] == 2
    assert cp["last_venue_event_id"] == 20


@pytest.mark.asyncio
async def test_get_latest_plan_checkpoint_none(tmp_path: Path) -> None:
    """Given no checkpoints, When querying, Then None returned."""
    db_path = tmp_path / "plans_cp_none.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    result = await r.get_latest_plan_checkpoint("nonexistent-plan")
    assert result is None


@pytest.mark.asyncio
async def test_get_latest_checkpoints_for_plans_returns_dict_keyed_by_pid(
    tmp_path: Path,
) -> None:
    """Bulk lookup returns latest checkpoint per plan in one round-trip.

    Given: Two plans each with two checkpoints,
    When: get_latest_checkpoints_for_plans is called with both plan public_ids,
    Then: Returned dict maps each plan_public_id to its LATEST checkpoint,
        unknown public_ids are absent (not mapped to None), and the
        SCD2 close-on-insert invariant is honored so the older
        checkpoint row no longer surfaces.
    """
    db_path = tmp_path / "plans_cp_bulk.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    base_time = datetime(2026, 4, 10, 12, 0, 0, tzinfo=UTC)
    plan_pids: list[str] = []
    for idx in range(2):
        _id, pid = await r.insert_execution_plan(
            {
                "plan_type": "manual_once",
                "created_by_user_id": "user-bulk",
                "created_via": "ui",
                "instrument_public_id": f"inst-bulk-{idx}",
                "exchange": "kraken",
                "mode": "live",
                "shard_key": f"kraken:BULK-{idx}:live",
                "wallet_public_id": "wallet-bulk",
                "total_quantity": 1.0,
                "side": "buy",
                "params": {},
                "status": "active",
                "created_at": base_time,
                "session_id": "s1",
                "sequence_id": idx + 1,
                "timestamp": base_time,
            }
        )
        plan_pids.append(pid)
        t1 = base_time + timedelta(seconds=1)
        t2 = base_time + timedelta(seconds=2)
        await r.insert_execution_plan_checkpoint(
            plan_public_id=pid,
            state={"version": 1},
            last_venue_event_id=10 + idx,
            checkpoint_at=t1,
            session_id="s1",
            sequence_id=100 + idx,
            bus_time=t1,
        )
        await r.insert_execution_plan_checkpoint(
            plan_public_id=pid,
            state={"version": 2},
            last_venue_event_id=20 + idx,
            checkpoint_at=t2,
            session_id="s1",
            sequence_id=200 + idx,
            bus_time=t2,
        )
    result = await r.get_latest_checkpoints_for_plans(
        [plan_pids[0], plan_pids[1], "nonexistent-plan"]
    )
    assert set(result) == {plan_pids[0], plan_pids[1]}
    assert result[plan_pids[0]]["state"]["version"] == 2
    assert result[plan_pids[0]]["last_venue_event_id"] == 20
    assert result[plan_pids[1]]["state"]["version"] == 2
    assert result[plan_pids[1]]["last_venue_event_id"] == 21


@pytest.mark.asyncio
async def test_get_latest_checkpoints_for_plans_empty_input(tmp_path: Path) -> None:
    """Empty input list returns empty dict without opening session.

    Given: An empty list,
    When: get_latest_checkpoints_for_plans is called,
    Then: Returns empty dict — no DB round-trip.
    """
    db_path = tmp_path / "plans_cp_bulk_empty.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    result = await r.get_latest_checkpoints_for_plans([])
    assert result == {}


@pytest.mark.asyncio
async def test_get_execution_plan_not_found(tmp_path: Path) -> None:
    """Given no matching plan, When querying by public_id, Then None returned."""
    db_path = tmp_path / "plans_notfound2.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    result = await r.get_execution_plan("nonexistent", as_of=datetime.now(UTC))
    assert result is None


@pytest.mark.asyncio
async def test_get_execution_plans_exchange_mode_wallet_filters(tmp_path: Path) -> None:
    """Given plans, When filtering by exchange/mode/wallet, Then branches covered."""
    db_path = tmp_path / "plans_branches.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    await r.insert_execution_plan(
        {
            "plan_type": "manual_once",
            "created_by_user_id": "user-1",
            "created_via": "ui",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "exchange": "kraken",
            "mode": "live",
            "shard_key": "kraken:BTC-USD:live",
            "wallet_public_id": "wallet-1",
            "total_quantity": 1.0,
            "side": "buy",
            "params": {},
            "status": "active",
            "created_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    rows = await r.get_execution_plans(as_of=now, exchange="kraken")
    assert len(rows) == 1
    rows = await r.get_execution_plans(as_of=now, exchange="walutomat")
    assert len(rows) == 0
    rows = await r.get_execution_plans(as_of=now, mode="live")
    assert len(rows) == 1
    rows = await r.get_execution_plans(as_of=now, mode="paper")
    assert len(rows) == 0
    rows = await r.get_execution_plans(as_of=now, wallet_public_ids=["wallet-1"])
    assert len(rows) == 1
    rows = await r.get_execution_plans(as_of=now, wallet_public_ids=["wallet-other"])
    assert len(rows) == 0


def _make_cycle_row(
    shard_key: str = "kraken.BTC-USD.live.w0000000000aa",
    instrument_public_id: str = "00000000-0000-4000-8000-0000000f0005",
    exchange: str = "kraken",
    mode: str = "live",
    wallet_public_id: str = "wallet-1",
    operator_public_id: str | None = None,
    direction: str = "long",
    max_qty: float = 1.0,
    status: str = "open",
    opened_at: datetime | None = None,
    opening_command_public_id: str | None = None,
    session_id: str = "s1",
    sequence_id: int = 1,
    timestamp: datetime | None = None,
) -> dict[str, Any]:
    """Build a PositionCycleInsertRow dict for repository tests."""
    now = datetime.now(UTC)
    return {
        "instrument_public_id": instrument_public_id,
        "exchange": exchange,
        "mode": mode,
        "shard_key": shard_key,
        "wallet_public_id": wallet_public_id,
        "operator_public_id": operator_public_id,
        "direction": direction,
        "max_qty": max_qty,
        "status": status,
        "opened_at": opened_at or now,
        "opening_command_public_id": opening_command_public_id,
        "session_id": session_id,
        "sequence_id": sequence_id,
        "timestamp": timestamp or now,
    }


@pytest.mark.asyncio
async def test_insert_and_get_open_position_cycle(tmp_path: Path) -> None:
    """Given an open cycle inserted, When queried by shard_key, Then row returned."""
    db_path = tmp_path / "pc_insert.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    row = _make_cycle_row(max_qty=2.5, direction="long", opened_at=now, timestamp=now)
    new_id, pid = await r.insert_position_cycle(row)
    assert new_id > 0
    assert pid
    found = await r.get_open_position_cycle(
        "kraken.BTC-USD.live.w0000000000aa",
        as_of=now + timedelta(seconds=1),
    )
    assert found is not None
    assert found["public_id"] == pid
    assert found["direction"] == "long"
    assert found["max_qty"] == pytest.approx(2.5)
    assert found["status"] == "open"
    assert found["closed_at"] is None
    assert found["opening_command_public_id"] is None


@pytest.mark.asyncio
async def test_get_open_position_cycle_not_found(tmp_path: Path) -> None:
    """Given no cycle, When queried by shard_key, Then None returned."""
    db_path = tmp_path / "pc_missing.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    result = await r.get_open_position_cycle("nonexistent.shard", as_of=now)
    assert result is None


@pytest.mark.asyncio
async def test_get_open_position_cycles_for_shards_empty_shortcircuits(tmp_path: Path) -> None:
    """Given empty shard_keys list, When batched lookup runs, Then empty dict returned."""
    db_path = tmp_path / "pc_batch_empty.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    result = await r.get_open_position_cycles_for_shards([], as_of=now)
    assert result == {}


@pytest.mark.asyncio
async def test_get_open_position_cycles_for_shards_batches_lookups(tmp_path: Path) -> None:
    """Given open cycles for multiple shards, When batched lookup runs, Then map keyed by shard returned.

    Trader reconcile uses this method to collapse a per-engine
    waterfall into one round-trip. Verifies the returned dict is keyed
    by ``shard_key`` and only contains shards with an active open cycle.
    """
    db_path = tmp_path / "pc_batch.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    shard_a = "kraken.BTC-USD.live.w0000000000aa"
    shard_b = "kraken.ETH-USD.live.w0000000000bb"
    shard_no_cycle = "kraken.SOL-USD.live.w0000000000cc"
    _, pid_a = await r.insert_position_cycle(
        _make_cycle_row(shard_key=shard_a, direction="long", opened_at=now, timestamp=now)
    )
    _, pid_b = await r.insert_position_cycle(
        _make_cycle_row(
            shard_key=shard_b,
            direction="short",
            opened_at=now,
            timestamp=now,
            session_id="s2",
            sequence_id=2,
        )
    )
    result = await r.get_open_position_cycles_for_shards(
        [shard_a, shard_b, shard_no_cycle], as_of=now + timedelta(seconds=1)
    )
    assert set(result.keys()) == {shard_a, shard_b}
    assert result[shard_a]["public_id"] == pid_a
    assert result[shard_a]["direction"] == "long"
    assert result[shard_b]["public_id"] == pid_b
    assert result[shard_b]["direction"] == "short"


@pytest.mark.asyncio
async def test_close_position_cycle_scd2(tmp_path: Path) -> None:
    """Given an open cycle, When closed, Then SCD2 transition + closed_at recorded."""
    db_path = tmp_path / "pc_close.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    row = _make_cycle_row(opened_at=now, timestamp=now)
    _id, pid = await r.insert_position_cycle(row)
    close_time = now + timedelta(minutes=5)
    new_row_id = await r.close_position_cycle(
        cycle_public_id=pid,
        closed_at=close_time,
        closing_command_public_id="cmd-close-1",
        bus_time=close_time,
        session_id="s2",
        sequence_id=2,
    )
    assert new_row_id is not None
    after = await r.get_open_position_cycle(
        "kraken.BTC-USD.live.w0000000000aa",
        as_of=close_time + timedelta(seconds=1),
    )
    assert after is None


@pytest.mark.asyncio
async def test_close_position_cycle_noop_on_closed(tmp_path: Path) -> None:
    """Given a closed cycle, When close called again, Then None returned."""
    db_path = tmp_path / "pc_close_noop.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_position_cycle(_make_cycle_row(opened_at=now, timestamp=now))
    close_time = now + timedelta(minutes=5)
    await r.close_position_cycle(pid, close_time, None, close_time, "s1", 2)
    result = await r.close_position_cycle(
        pid, close_time + timedelta(seconds=1), None, close_time + timedelta(seconds=1), "s1", 3
    )
    assert result is None


@pytest.mark.asyncio
async def test_update_position_cycle_max_qty_increases(tmp_path: Path) -> None:
    """Given an open cycle, When max_qty increased, Then SCD2 row carries new peak."""
    db_path = tmp_path / "pc_max_up.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_position_cycle(
        _make_cycle_row(max_qty=1.0, opened_at=now, timestamp=now)
    )
    t1 = now + timedelta(seconds=10)
    new_id = await r.update_position_cycle_max_qty(pid, 2.5, t1, "s1", 2)
    assert new_id is not None
    found = await r.get_open_position_cycle(
        "kraken.BTC-USD.live.w0000000000aa", as_of=t1 + timedelta(seconds=1)
    )
    assert found is not None
    assert found["max_qty"] == pytest.approx(2.5)
    assert found["public_id"] == pid


@pytest.mark.asyncio
async def test_update_position_cycle_max_qty_monotonic_noop(tmp_path: Path) -> None:
    """Given peak of 2.5, When setting equal or lower, Then no-op (None returned)."""
    db_path = tmp_path / "pc_max_noop.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_position_cycle(
        _make_cycle_row(max_qty=2.5, opened_at=now, timestamp=now)
    )
    t1 = now + timedelta(seconds=10)
    equal = await r.update_position_cycle_max_qty(pid, 2.5, t1, "s1", 2)
    assert equal is None
    lower = await r.update_position_cycle_max_qty(pid, 1.0, t1, "s1", 3)
    assert lower is None
    found = await r.get_open_position_cycle(
        "kraken.BTC-USD.live.w0000000000aa", as_of=t1 + timedelta(seconds=1)
    )
    assert found is not None
    assert found["max_qty"] == pytest.approx(2.5)


@pytest.mark.asyncio
async def test_update_position_cycle_max_qty_raises_on_closed(tmp_path: Path) -> None:
    """Given a closed cycle, When update called, Then ValueError raised."""
    db_path = tmp_path / "pc_max_closed.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_position_cycle(_make_cycle_row(opened_at=now, timestamp=now))
    close_time = now + timedelta(seconds=10)
    await r.close_position_cycle(pid, close_time, None, close_time, "s1", 2)
    with pytest.raises(ValueError, match="no active open cycle"):
        await r.update_position_cycle_max_qty(pid, 10.0, close_time, "s1", 3)


@pytest.mark.asyncio
async def test_flip_position_cycle_atomic_close_open(tmp_path: Path) -> None:
    """Given a long cycle, When flipped to short, Then old closed + new open in one txn.

    Also asserts that the closed row's ``closing_command_public_id`` is populated
    from the new_open_row's ``opening_command_public_id`` — a single fill command
    is the cause of both the close and the open, so the lineage field is carried
    through. Without this assertion, a regression at ``flip_position_cycle`` that
    silently dropped the cross-carry would not break any test.
    """
    db_path = tmp_path / "pc_flip.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, long_pid = await r.insert_position_cycle(
        _make_cycle_row(direction="long", max_qty=1.0, opened_at=now, timestamp=now)
    )
    flip_time = now + timedelta(seconds=30)
    new_open = _make_cycle_row(
        direction="short",
        max_qty=0.8,
        opened_at=flip_time,
        timestamp=flip_time,
        opening_command_public_id="cmd-flip-close-1",
    )
    _new_id, short_pid = await r.flip_position_cycle(
        close_cycle_public_id=long_pid,
        new_open_row=new_open,
        bus_time=flip_time,
        session_id="s1",
        sequence_id=2,
    )
    assert short_pid != long_pid
    after = await r.get_open_position_cycle(
        "kraken.BTC-USD.live.w0000000000aa", as_of=flip_time + timedelta(seconds=1)
    )
    assert after is not None
    assert after["public_id"] == short_pid
    assert after["direction"] == "short"
    assert after["max_qty"] == pytest.approx(0.8)
    assert after["opening_command_public_id"] == "cmd-flip-close-1"
    async with r.session() as _s:
        _rows = (
            (
                await _s.execute(
                    _sa_select(PositionCycle).where(
                        PositionCycle.public_id == long_pid,
                        PositionCycle.status == "closed",
                    )
                )
            )
            .scalars()
            .all()
        )
    assert len(_rows) == 1
    closed_row = _rows[0]
    assert closed_row.status == "closed"
    assert closed_row.direction == "long"
    assert closed_row.closing_command_public_id == "cmd-flip-close-1"
    assert closed_row.closed_at == flip_time


@pytest.mark.asyncio
async def test_flip_position_cycle_raises_on_stale_public_id(tmp_path: Path) -> None:
    """Given an already-closed cycle id, When flip called, Then ValueError raised."""
    db_path = tmp_path / "pc_flip_stale.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_position_cycle(_make_cycle_row(opened_at=now, timestamp=now))
    close_time = now + timedelta(seconds=10)
    await r.close_position_cycle(pid, close_time, None, close_time, "s1", 2)
    stale_row = _make_cycle_row(direction="short", opened_at=close_time, timestamp=close_time)
    with pytest.raises(ValueError, match="no active open cycle"):
        await r.flip_position_cycle(pid, stale_row, close_time, "s1", 3)


@pytest.mark.asyncio
async def test_flip_position_cycle_raises_on_shard_mismatch(tmp_path: Path) -> None:
    """Given cycle on shard A, When flip attempted with shard B payload, Then ValueError raised."""
    db_path = tmp_path / "pc_flip_shard.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_position_cycle(
        _make_cycle_row(
            shard_key="kraken.BTC-USD.live.w1111111111aa",
            opened_at=now,
            timestamp=now,
        )
    )
    mismatch = _make_cycle_row(
        shard_key="kraken.ETH-USD.live.w2222222222bb",
        direction="short",
        opened_at=now + timedelta(seconds=5),
        timestamp=now + timedelta(seconds=5),
    )
    s5778_value_1 = timedelta(seconds=5)
    with pytest.raises(ValueError, match="shard_key mismatch"):
        await r.flip_position_cycle(pid, mismatch, now + s5778_value_1, "s1", 2)


@pytest.mark.asyncio
async def test_position_cycle_full_lifecycle(tmp_path: Path) -> None:
    """End-to-end: insert -> update_max -> flip -> close yields expected DB state."""
    db_path = tmp_path / "pc_lifecycle.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    shard = "kraken.BTC-USD.live.w3333333333cc"
    t0 = datetime.now(UTC)
    _id, long_pid = await r.insert_position_cycle(
        _make_cycle_row(
            shard_key=shard,
            direction="long",
            max_qty=1.0,
            opened_at=t0,
            timestamp=t0,
        )
    )
    t1 = t0 + timedelta(seconds=10)
    peak_id = await r.update_position_cycle_max_qty(long_pid, 3.0, t1, "s1", 2)
    assert peak_id is not None
    t2 = t0 + timedelta(seconds=20)
    _flip_id, short_pid = await r.flip_position_cycle(
        long_pid,
        _make_cycle_row(
            shard_key=shard,
            direction="short",
            max_qty=0.5,
            opened_at=t2,
            timestamp=t2,
        ),
        t2,
        "s1",
        3,
    )
    t3 = t0 + timedelta(seconds=30)
    close_id = await r.close_position_cycle(short_pid, t3, None, t3, "s1", 4)
    assert close_id is not None
    final = await r.get_open_position_cycle(shard, as_of=t3 + timedelta(seconds=1))
    assert final is None


@pytest.mark.asyncio
async def test_insert_and_list_execution_plan_decisions(tmp_path: Path) -> None:
    """Given inserted decisions, When listing, Then rows returned with temporal filter."""
    db_path = tmp_path / "decisions.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    pid = await r.insert_execution_plan_decision(
        row={
            "plan_public_id": "plan-1",
            "decision_type": "command_emitted",
            "decided_at": now,
            "trigger_type": "tick",
            "evidence": {"price": 50000.0},
            "emitted_command_public_id": "cmd-1",
            "new_status": None,
            "reason": "SL triggered",
            "decision_importance": "action",
            "source_surface": "strategy",
        },
        bus_time=now,
        session_id="s1",
        sequence_id=1,
    )
    assert pid
    rows = await r.list_execution_plan_decisions("plan-1", as_of=now)
    assert len(rows) == 1
    assert rows[0]["decision_type"] == "command_emitted"
    assert rows[0]["trigger_type"] == "tick"
    assert rows[0]["evidence"] == {"price": 50000.0}
    assert rows[0]["emitted_command_public_id"] == "cmd-1"
    assert rows[0]["decision_importance"] == "action"


@pytest.mark.asyncio
async def test_list_decisions_importance_filter(tmp_path: Path) -> None:
    """Given decisions of different importance, When filtering, Then subset returned."""
    db_path = tmp_path / "decisions_filter.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    for i, imp in enumerate(("action", "transition", "routine")):
        await r.insert_execution_plan_decision(
            row={
                "plan_public_id": "plan-1",
                "decision_type": "test",
                "decided_at": now,
                "trigger_type": "tick",
                "evidence": {},
                "emitted_command_public_id": None,
                "new_status": None,
                "reason": f"test {imp}",
                "decision_importance": imp,
                "source_surface": "strategy",
            },
            bus_time=now,
            session_id="s1",
            sequence_id=i + 1,
        )
    rows = await r.list_execution_plan_decisions("plan-1", as_of=now, importance="action")
    assert len(rows) == 1
    assert rows[0]["decision_importance"] == "action"


@pytest.mark.asyncio
async def test_list_decisions_pagination(tmp_path: Path) -> None:
    """Given multiple decisions, When paginating, Then correct slices returned."""
    db_path = tmp_path / "decisions_page.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    for i in range(5):
        t = now + timedelta(seconds=i)
        await r.insert_execution_plan_decision(
            row={
                "plan_public_id": "plan-1",
                "decision_type": "test",
                "decided_at": t,
                "trigger_type": "tick",
                "evidence": {},
                "emitted_command_public_id": None,
                "new_status": None,
                "reason": f"reason-{i}",
                "decision_importance": "action",
                "source_surface": "strategy",
            },
            bus_time=t,
            session_id="s1",
            sequence_id=i + 1,
        )
    page1 = await r.list_execution_plan_decisions(
        "plan-1", as_of=now + timedelta(seconds=10), limit=2
    )
    assert len(page1) == 2
    page2 = await r.list_execution_plan_decisions(
        "plan-1", as_of=now + timedelta(seconds=10), limit=2, offset=2
    )
    assert len(page2) == 2
    page3 = await r.list_execution_plan_decisions(
        "plan-1", as_of=now + timedelta(seconds=10), limit=2, offset=4
    )
    assert len(page3) == 1


@pytest.mark.asyncio
async def test_insert_decision_persists_source_surface(tmp_path: Path) -> None:
    """``source_surface`` is threaded from DTO to the persisted row.

    Given: an :class:`ExecutionPlanDecisionInsertRow` with
        ``source_surface='mcp'`` (the provenance value only an MCP
        caller would pick),
    When: the repository inserts the decision,
    Then: the persisted row carries ``source_surface='mcp'``
        verbatim — guards against regressions where the DTO drops
        the field and callers silently fall back to the column's
        ``server_default='strategy'``.
    """
    db_path = tmp_path / "decision_source_surface.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    await r.insert_execution_plan_decision(
        row={
            "plan_public_id": "plan-mcp",
            "decision_type": "command_emitted",
            "decided_at": now,
            "trigger_type": "mcp",
            "evidence": {},
            "emitted_command_public_id": None,
            "new_status": None,
            "reason": "MCP-originated decision",
            "decision_importance": "action",
            "source_surface": "mcp",
        },
        bus_time=now,
        session_id="mcp-session",
        sequence_id=1,
    )
    rows = await r.list_execution_plan_decisions("plan-mcp", as_of=now)
    assert len(rows) == 1
    assert rows[0].get("source_surface") == "mcp"


@pytest.mark.asyncio
async def test_insert_execution_plan_decision_with_outbox(tmp_path: Path) -> None:
    """Decision insert and publish outbox row commit atomically."""
    db_path = tmp_path / "decision_outbox.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    decision_public_id = "019dbb34-f439-77bd-afa8-ee5321d60307"
    outbox_public_id = "019dbb34-f439-77bd-afa8-ee5321d60308"
    returned = await r.insert_execution_plan_decision(
        row={
            "public_id": decision_public_id,
            "plan_public_id": "019dbb34-f439-77bd-afa8-ee5321d60309",
            "decision_type": "evaluator",
            "decided_at": now,
            "trigger_type": "tick",
            "evidence": {},
            "emitted_command_public_id": None,
            "new_status": None,
            "reason": "sl_hit",
            "decision_importance": "action",
            "source_surface": "strategy",
        },
        bus_time=now,
        session_id="s1",
        sequence_id=1,
        outbox_event={
            "public_id": outbox_public_id,
            "decision_public_id": decision_public_id,
            "plan_public_id": "019dbb34-f439-77bd-afa8-ee5321d60309",
            "topic": "plans.decisions.019dbb34-f439-77bd-afa8-ee5321d60309",
            "payload_json": '{"type":"execution_plan_decision_event"}',
            "status": "pending",
            "attempt_count": 0,
            "last_attempt_at": None,
            "next_attempt_at": None,
            "sent_at": None,
            "error_reason": None,
            "created_at": now,
        },
    )
    assert returned == decision_public_id
    outbox_rows = await r.list_execution_plan_decision_outbox_ready(now)
    assert len(outbox_rows) == 1
    assert outbox_rows[0]["public_id"] == outbox_public_id
    assert outbox_rows[0]["decision_public_id"] == decision_public_id
    assert outbox_rows[0]["status"] == "pending"


@pytest.mark.asyncio
async def test_execution_plan_decision_outbox_sent_transition(tmp_path: Path) -> None:
    """A sent transition removes the row from retry-ready queries."""
    db_path = tmp_path / "decision_outbox_sent.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    outbox_public_id = "019dbb34-f439-77bd-afa8-ee5321d60318"
    decision_public_id = "019dbb34-f439-77bd-afa8-ee5321d60317"
    await r.insert_execution_plan_decision(
        row={
            "public_id": decision_public_id,
            "plan_public_id": "019dbb34-f439-77bd-afa8-ee5321d60319",
            "decision_type": "evaluator",
            "decided_at": now,
            "trigger_type": "tick",
            "evidence": {},
            "emitted_command_public_id": None,
            "new_status": None,
            "reason": "sl_hit",
            "decision_importance": "action",
            "source_surface": "strategy",
        },
        bus_time=now,
        session_id="s1",
        sequence_id=1,
        outbox_event={
            "public_id": outbox_public_id,
            "decision_public_id": decision_public_id,
            "plan_public_id": "019dbb34-f439-77bd-afa8-ee5321d60319",
            "topic": "plans.decisions.019dbb34-f439-77bd-afa8-ee5321d60319",
            "payload_json": '{"type":"execution_plan_decision_event"}',
            "status": "pending",
            "attempt_count": 0,
            "last_attempt_at": None,
            "next_attempt_at": None,
            "sent_at": None,
            "error_reason": None,
            "created_at": now,
        },
    )
    sent_at = now + timedelta(seconds=1)
    applied = await r.mark_execution_plan_decision_outbox_sent(
        outbox_public_id,
        transition_at=sent_at,
        session_id="s1",
        sequence_id=2,
    )
    assert applied is True
    duplicate = await r.mark_execution_plan_decision_outbox_sent(
        outbox_public_id,
        transition_at=sent_at + timedelta(seconds=1),
        session_id="s1",
        sequence_id=3,
    )
    assert duplicate is False
    assert await r.list_execution_plan_decision_outbox_ready(sent_at) == []
    async with r.session() as session:
        row = (
            await session.execute(
                _sa_select(ExecutionPlanDecisionOutbox).where(
                    ExecutionPlanDecisionOutbox.public_id == outbox_public_id,
                    ExecutionPlanDecisionOutbox.known_to == KNOWN_TO_MAX,
                )
            )
        ).scalar_one()
    assert row.status == "sent"
    assert row.attempt_count == 1
    assert row.sent_at == sent_at


@pytest.mark.asyncio
async def test_insert_execution_plan_decision_outbox_requires_matching_decision(
    tmp_path: Path,
) -> None:
    """Outbox rows must reference the decision inserted in the same transaction."""
    db_path = tmp_path / "decision_outbox_mismatch.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    with pytest.raises(ValueError, match="decision outbox row"):
        await r.insert_execution_plan_decision(
            row={
                "public_id": "019dbb34-f439-77bd-afa8-ee5321d60417",
                "plan_public_id": "019dbb34-f439-77bd-afa8-ee5321d60419",
                "decision_type": "evaluator",
                "decided_at": now,
                "trigger_type": "tick",
                "evidence": {},
                "emitted_command_public_id": None,
                "new_status": None,
                "reason": "sl_hit",
                "decision_importance": "action",
                "source_surface": "strategy",
            },
            bus_time=now,
            session_id="s1",
            sequence_id=1,
            outbox_event={
                "public_id": "019dbb34-f439-77bd-afa8-ee5321d60418",
                "decision_public_id": "019dbb34-f439-77bd-afa8-ee5321d60420",
                "plan_public_id": "019dbb34-f439-77bd-afa8-ee5321d60419",
                "topic": "plans.decisions.019dbb34-f439-77bd-afa8-ee5321d60419",
                "payload_json": '{"type":"execution_plan_decision_event"}',
                "status": "pending",
                "attempt_count": 0,
                "last_attempt_at": None,
                "next_attempt_at": None,
                "sent_at": None,
                "error_reason": None,
                "created_at": now,
            },
        )


@pytest.mark.asyncio
async def test_execution_plan_decision_outbox_missing_transition_returns_false(
    tmp_path: Path,
) -> None:
    """Transition methods return False when no active pending row exists."""
    db_path = tmp_path / "decision_outbox_missing.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    applied = await r.mark_execution_plan_decision_outbox_sent(
        "019dbb34-f439-77bd-afa8-ee5321d60428",
        transition_at=now,
        session_id="s1",
        sequence_id=1,
    )
    assert applied is False


@pytest.mark.asyncio
async def test_execution_plan_decision_outbox_retry_and_failed(tmp_path: Path) -> None:
    """Retry scheduling hides a row until due and failed terminalizes it."""
    db_path = tmp_path / "decision_outbox_retry.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    outbox_public_id = "019dbb34-f439-77bd-afa8-ee5321d60328"
    decision_public_id = "019dbb34-f439-77bd-afa8-ee5321d60327"
    await r.insert_execution_plan_decision(
        row={
            "public_id": decision_public_id,
            "plan_public_id": "019dbb34-f439-77bd-afa8-ee5321d60329",
            "decision_type": "evaluator",
            "decided_at": now,
            "trigger_type": "tick",
            "evidence": {},
            "emitted_command_public_id": None,
            "new_status": None,
            "reason": "sl_hit",
            "decision_importance": "action",
            "source_surface": "strategy",
        },
        bus_time=now,
        session_id="s1",
        sequence_id=1,
        outbox_event={
            "public_id": outbox_public_id,
            "decision_public_id": decision_public_id,
            "plan_public_id": "019dbb34-f439-77bd-afa8-ee5321d60329",
            "topic": "plans.decisions.019dbb34-f439-77bd-afa8-ee5321d60329",
            "payload_json": '{"type":"execution_plan_decision_event"}',
            "status": "pending",
            "attempt_count": 0,
            "last_attempt_at": None,
            "next_attempt_at": None,
            "sent_at": None,
            "error_reason": None,
            "created_at": now,
        },
    )
    retry_at = now + timedelta(seconds=30)
    applied = await r.schedule_execution_plan_decision_outbox_retry(
        outbox_public_id,
        transition_at=now + timedelta(seconds=1),
        session_id="s1",
        sequence_id=2,
        next_attempt_at=retry_at,
        error_reason="broker down",
    )
    assert applied is True
    assert await r.list_execution_plan_decision_outbox_ready(retry_at - timedelta(seconds=1)) == []
    ready = await r.list_execution_plan_decision_outbox_ready(retry_at)
    assert len(ready) == 1
    assert ready[0]["attempt_count"] == 1
    assert ready[0]["error_reason"] == "broker down"
    failed = await r.mark_execution_plan_decision_outbox_failed(
        outbox_public_id,
        transition_at=retry_at + timedelta(seconds=1),
        session_id="s1",
        sequence_id=3,
        error_reason="exhausted",
    )
    assert failed is True
    assert await r.list_execution_plan_decision_outbox_ready(retry_at + timedelta(seconds=2)) == []
    async with r.session() as session:
        row = (
            await session.execute(
                _sa_select(ExecutionPlanDecisionOutbox).where(
                    ExecutionPlanDecisionOutbox.public_id == outbox_public_id,
                    ExecutionPlanDecisionOutbox.known_to == KNOWN_TO_MAX,
                )
            )
        ).scalar_one()
    assert row.status == "failed"
    assert row.attempt_count == 2
    assert row.error_reason == "exhausted"


@pytest.mark.asyncio
async def test_revise_execution_plan_params(tmp_path: Path) -> None:
    """Given a plan, When revising params, Then SCD2 close-and-insert preserves other fields."""
    db_path = tmp_path / "params_rev.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_execution_plan(
        {
            "plan_type": "manual_once",
            "created_by_user_id": "user-1",
            "created_via": "ui",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "exchange": "kraken",
            "mode": "live",
            "shard_key": "kraken:BTC-USD:live",
            "wallet_public_id": "wallet-1",
            "total_quantity": 1.0,
            "side": "buy",
            "params": {"order_type": "limit", "price": 50000.0},
            "status": "active",
            "created_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    t2 = now + timedelta(seconds=5)
    await r.revise_execution_plan_params(
        public_id=pid,
        param_updates={"child_client_order_id": "cid-99"},
        bus_time=t2,
        session_id="s1",
        sequence_id=2,
    )
    row = await r.get_execution_plan(pid, as_of=t2)
    assert row is not None
    assert row["params"]["child_client_order_id"] == "cid-99"
    assert row["params"]["order_type"] == "limit"
    assert row["params"]["price"] == 50000.0
    assert row["status"] == "active"
    assert row["total_quantity"] == 1.0


@pytest.mark.asyncio
async def test_revise_params_multiple_revisions(tmp_path: Path) -> None:
    """Given sequential param revisions, Then each produces correct lineage."""
    db_path = tmp_path / "params_multi.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_execution_plan(
        {
            "plan_type": "manual_once",
            "created_by_user_id": "user-1",
            "created_via": "ui",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "exchange": "kraken",
            "mode": "live",
            "shard_key": "kraken:BTC-USD:live",
            "wallet_public_id": "wallet-1",
            "total_quantity": 1.0,
            "side": "buy",
            "params": {"a": 1},
            "status": "active",
            "created_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    t2 = now + timedelta(seconds=5)
    await r.revise_execution_plan_params(pid, {"b": 2}, t2, "s1", 2)
    t3 = now + timedelta(seconds=10)
    await r.revise_execution_plan_params(pid, {"c": 3}, t3, "s1", 3)
    row = await r.get_execution_plan(pid, as_of=t3)
    assert row is not None
    assert row["params"] == {"a": 1, "b": 2, "c": 3}


@pytest.mark.asyncio
async def test_revise_params_shallow_merge(tmp_path: Path) -> None:
    """Param merge is shallow — nested dicts are replaced, not deep-merged."""
    db_path = tmp_path / "params_shallow.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _id, pid = await r.insert_execution_plan(
        {
            "plan_type": "manual_once",
            "created_by_user_id": "user-1",
            "created_via": "ui",
            "instrument_public_id": "00000000-0000-4000-8000-0000000f0002",
            "exchange": "kraken",
            "mode": "live",
            "shard_key": "kraken:BTC-USD:live",
            "wallet_public_id": "wallet-1",
            "total_quantity": 1.0,
            "side": "buy",
            "params": {"nested": {"x": 1, "y": 2}},
            "status": "active",
            "created_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    t2 = now + timedelta(seconds=5)
    await r.revise_execution_plan_params(pid, {"nested": {"z": 3}}, t2, "s1", 2)
    row = await r.get_execution_plan(pid, as_of=t2)
    assert row is not None
    assert row["params"]["nested"] == {"z": 3}


@pytest.mark.asyncio
async def test_revise_params_no_active_row_noop(tmp_path: Path) -> None:
    """Given a nonexistent plan, When revising params, Then nothing happens."""
    db_path = tmp_path / "params_noop.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    await r.revise_execution_plan_params("nonexistent-id", {"a": 1}, now, "s1", 1)


@pytest.mark.asyncio
async def test_get_position_cycle_by_public_id(tmp_path: Path) -> None:
    """Read a cycle historically or by its current status for dispatch.

    Given: An open cycle closed by a clock two seconds ahead.
    When: Fetching the cycle by public ID at the old cutoff and as current.
    Then: The historical lookup returns open and the current lookup returns closed.
    """
    db_path = tmp_path / "pc_by_pid.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    row = _make_cycle_row(opened_at=now, timestamp=now)
    _id, pid = await r.insert_position_cycle(row)
    closed_at = now + timedelta(seconds=2)
    assert await r.close_position_cycle(pid, closed_at, None, closed_at, "s2", 2) is not None
    cycle = await r.get_position_cycle_by_public_id(pid, as_of=now)
    assert cycle is not None
    assert cycle["public_id"] == pid
    assert cycle["status"] == "open"
    assert cycle["direction"] == "long"
    current = await r.get_position_cycle_by_public_id(pid, as_of=None)
    assert current is not None
    assert current["status"] == "closed"


@pytest.mark.asyncio
async def test_get_position_cycle_by_public_id_not_found(tmp_path: Path) -> None:
    """Given nonexistent public_id, When queried, Then None returned."""
    db_path = tmp_path / "pc_by_pid_nf.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    cycle = await r.get_position_cycle_by_public_id("nonexistent", as_of=now)
    assert cycle is None


@pytest.mark.asyncio
async def test_get_all_open_position_cycles_returns_open_only(tmp_path: Path) -> None:
    """Only open cycles are returned, closed cycles excluded.

    Given: one open cycle and one closed cycle,
    When: get_all_open_position_cycles is called,
    Then: only the open cycle is returned.
    """
    db_path = tmp_path / "pc_all_open.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    open_row = _make_cycle_row(
        shard_key="kraken.BTC-USD.live.waaaa",
        opened_at=now - timedelta(hours=48),
        timestamp=now - timedelta(hours=48),
    )
    _, open_pid = await r.insert_position_cycle(open_row)
    closed_row = _make_cycle_row(
        shard_key="kraken.ETH-USD.live.wbbbb",
        opened_at=now - timedelta(hours=96),
        timestamp=now - timedelta(hours=96),
        sequence_id=2,
    )
    _, closed_pid = await r.insert_position_cycle(closed_row)
    await r.close_position_cycle(
        cycle_public_id=closed_pid,
        closed_at=now - timedelta(hours=24),
        closing_command_public_id=None,
        bus_time=now,
        session_id="s1",
        sequence_id=10,
    )
    cycles = await r.get_all_open_position_cycles(as_of=now + timedelta(seconds=1))
    assert len(cycles) == 1
    assert cycles[0]["public_id"] == open_pid


@pytest.mark.asyncio
async def test_get_all_open_position_cycles_age_filter(tmp_path: Path) -> None:
    """Opened_before filter excludes recent cycles.

    Given: one cycle opened 5 days ago, one opened 1 hour ago,
    When: get_all_open_position_cycles is called with opened_before=3 days ago,
    Then: only the old cycle is returned.
    """
    db_path = tmp_path / "pc_age_filter.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    old_row = _make_cycle_row(
        shard_key="kraken.BTC-USD.live.wold1",
        opened_at=now - timedelta(days=5),
        timestamp=now - timedelta(days=5),
    )
    _, old_pid = await r.insert_position_cycle(old_row)
    recent_row = _make_cycle_row(
        shard_key="kraken.ETH-USD.live.wnew1",
        opened_at=now - timedelta(hours=1),
        timestamp=now - timedelta(hours=1),
        sequence_id=2,
    )
    await r.insert_position_cycle(recent_row)
    cycles = await r.get_all_open_position_cycles(
        as_of=now + timedelta(seconds=1),
        opened_before=now - timedelta(days=3),
    )
    assert len(cycles) == 1
    assert cycles[0]["public_id"] == old_pid


@pytest.mark.asyncio
async def test_get_all_open_position_cycles_empty(tmp_path: Path) -> None:
    """Empty result when no open cycles exist.

    Given: no position cycles in the database,
    When: get_all_open_position_cycles is called,
    Then: empty list returned.
    """
    db_path = tmp_path / "pc_empty.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    cycles = await r.get_all_open_position_cycles(as_of=now)
    assert cycles == []


@pytest.mark.asyncio
async def test_insert_trade_command_raises_on_foreign_shard(tmp_path: Path) -> None:
    """Insert raises :class:`ShardOwnershipError` for a foreign-shard row.

    Defense-in-depth guard: when ``ownership`` is provided and the
    row's ``shard_key`` is not owned by it, the repository raises
    BEFORE any DB write happens.
    """
    db_path = tmp_path / "guard_foreign.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    shard = "kraken.FOREIGN.live"
    owner_id = ShardOwnership._hash(shard) % 2
    foreign = ShardOwnership(instance_id=(owner_id + 1) % 2, instance_count=2)
    with pytest.raises(ShardOwnershipError) as exc_info:
        await r.insert_trade_command(
            {
                "command_type": "submit",
                "shard_key": shard,
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "strategy_id": "engine-buy",
                "client_order_id": "cid-g1",
                "venue_client_id": "vcid-g1",
                "side": "buy",
                "order_type": "market",
                "quantity": 0.5,
                "price": None,
                "status": "created",
                "created_at": now,
                "correlation_id": "corr-g1",
                "session_id": "s1",
                "sequence_id": 1,
                "timestamp": now,
            },
            ownership=foreign,
        )
    assert exc_info.value.shard_key == shard
    assert exc_info.value.instance_id == foreign.instance_id


@pytest.mark.asyncio
async def test_insert_trade_command_passes_with_owned_shard(tmp_path: Path) -> None:
    """Insert succeeds when ownership covers the row's shard_key."""
    db_path = tmp_path / "guard_owned.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    shard = "kraken.BTC-USD.live"
    owner_id = ShardOwnership._hash(shard) % 2
    owner = ShardOwnership(instance_id=owner_id, instance_count=2)
    cmd_id, cmd_pid = await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "submit",
            "shard_key": shard,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-g2",
            "venue_client_id": "vcid-g2",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-g2",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        },
        ownership=owner,
    )
    assert cmd_id > 0
    assert len(cmd_pid) == 36


@pytest.mark.asyncio
async def test_insert_trade_command_ownership_none_skips_ownership_guard(
    tmp_path: Path,
) -> None:
    """Passing ``ownership=None`` (or omitting it) skips the guard entirely."""
    db_path = tmp_path / "guard_none.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    cmd_id, _ = await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "submit",
            "shard_key": "any.shard.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-g3",
            "venue_client_id": "vcid-g3",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-g3",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        },
        ownership=None,
    )
    assert cmd_id > 0


@pytest.mark.asyncio
async def test_get_undispatched_commands_stable_across_same_created_at(
    tmp_path: Path,
) -> None:
    """OFFSET pagination is stable when multiple rows share ``created_at``.

    The plan-service dispatch inserts multiple commands under a
    single ``now`` tick, so ties on ``created_at`` are realistic.
    Without the ``id`` tie-breaker in ``ORDER BY``, paginating with
    OFFSET could skip or duplicate rows → double-dispatch. The fix
    adds ``TradeCommand.id`` as a deterministic secondary key.
    """
    db_path = tmp_path / "stable_offset.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    tied_now = datetime.now(UTC)
    for i in range(6):
        await r.insert_trade_command(
            {
                "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
                "command_type": "submit",
                "shard_key": f"kraken.TIE-{i}.live",
                "exchange": "kraken",
                "instrument": f"TIE-{i}",
                "mode": "live",
                "strategy_id": "engine-buy",
                "client_order_id": f"cid-t{i}",
                "venue_client_id": f"vcid-t{i}",
                "side": "buy",
                "order_type": "market",
                "quantity": 0.5,
                "price": None,
                "status": "created",
                "created_at": tied_now,
                "correlation_id": f"corr-t{i}",
                "session_id": "s1",
                "sequence_id": i + 1,
                "timestamp": tied_now,
            }
        )
    as_of = tied_now + timedelta(seconds=1)
    page1 = await r.get_undispatched_commands(as_of=as_of, limit=2, offset=0)
    page2 = await r.get_undispatched_commands(as_of=as_of, limit=2, offset=2)
    page3 = await r.get_undispatched_commands(as_of=as_of, limit=2, offset=4)
    all_ids = [row["public_id"] for row in page1 + page2 + page3]
    assert len(all_ids) == 6
    assert len(set(all_ids)) == 6, "pages must not duplicate any row"


@pytest.mark.asyncio
async def test_get_undispatched_commands_preserves_order_after_failure_version(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retry failure SCD2 versions keep the original enqueue order on tied created_at.

    Given: Two same-shard commands A then B inserted with equal ``created_at`` in SQLite,
    When: Command A records a publish failure via ``cas_trade_command_status`` (creating
        a new physical SCD2 row whose autoincrement ``id`` exceeds B's),
    Then: ``get_undispatched_commands`` still returns A before B and reflects A's
        bumped ``attempt_count`` and ``last_error``.
    """
    skip_resolution_admission(monkeypatch)
    db_path = tmp_path / "stable_retry_order.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    try:
        tied_now = datetime.now(UTC)
        id_a, pid_a = await r.insert_trade_command(
            {
                "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
                "command_type": "submit",
                "shard_key": "kraken.BTC-USD.live",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "strategy_id": "engine-buy",
                "client_order_id": "cid-retry-a",
                "venue_client_id": "vcid-retry-a",
                "side": "buy",
                "order_type": "market",
                "quantity": 0.5,
                "price": None,
                "status": "created",
                "created_at": tied_now,
                "correlation_id": "corr-retry-a",
                "session_id": "s1",
                "sequence_id": 1,
                "timestamp": tied_now,
            }
        )
        id_b, pid_b = await r.insert_trade_command(
            {
                "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
                "command_type": "submit",
                "shard_key": "kraken.BTC-USD.live",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "strategy_id": "engine-buy",
                "client_order_id": "cid-retry-b",
                "venue_client_id": "vcid-retry-b",
                "side": "buy",
                "order_type": "market",
                "quantity": 0.5,
                "price": None,
                "status": "created",
                "created_at": tied_now,
                "correlation_id": "corr-retry-b",
                "session_id": "s1",
                "sequence_id": 2,
                "timestamp": tied_now,
            }
        )
        assert id_a < id_b
        assert pid_a < pid_b

        t1 = tied_now + timedelta(milliseconds=100)
        won = await r.cas_trade_command_status(
            public_id=pid_a,
            expected_status="created",
            new_status="created",
            bus_time=t1,
            session_id="s1",
            sequence_id=3,
            attempt_count=1,
            last_error="dispatch failed",
        )
        assert won is True

        async with r.session() as session:
            active_id_a = (
                await session.execute(
                    _sa_select(TradeCommand.id).where(
                        TradeCommand.public_id == pid_a,
                        TradeCommand.known_to == KNOWN_TO_MAX,
                    )
                )
            ).scalar_one()
        assert active_id_a > id_b

        rows = await r.get_undispatched_commands(as_of=t1, limit=10)
        assert [row["public_id"] for row in rows] == [pid_a, pid_b]
        assert rows[0]["attempt_count"] == 1
        assert rows[0]["last_error"] == "dispatch failed"
    finally:
        await r.engine.dispose()


@pytest.mark.asyncio
async def test_get_undispatched_commands_keyset_after_strictly_advances_including_tied_created_at(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keyset ``after`` returns strictly later rows in ``(created_at, public_id, id)`` order.

    Given: Four undispatched commands in SQLite where three share ``created_at`` (and
        the first carries a newer SCD2 failure row id) followed by a later command,
    When: ``get_undispatched_commands`` paginates with ``after=(created_at, public_id, id)``,
    Then: Each page returns strictly greater keys in ``(created_at, public_id, id)``
        order without skipping or repeating rows across the ``created_at`` tie.
    """
    skip_resolution_admission(monkeypatch)
    db_path = tmp_path / "keyset_after.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    try:
        tied_now = datetime.now(UTC)
        pids: list[str] = []
        for idx in range(3):
            _, pid = await r.insert_trade_command(
                {
                    "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
                    "command_type": "submit",
                    "shard_key": "kraken.BTC-USD.live",
                    "exchange": "kraken",
                    "instrument": "BTC-USD",
                    "mode": "live",
                    "strategy_id": "engine-buy",
                    "client_order_id": f"cid-ks-{idx}",
                    "venue_client_id": f"vcid-ks-{idx}",
                    "side": "buy",
                    "order_type": "market",
                    "quantity": 0.5,
                    "price": None,
                    "status": "created",
                    "created_at": tied_now,
                    "correlation_id": f"corr-ks-{idx}",
                    "session_id": "s1",
                    "sequence_id": idx + 1,
                    "timestamp": tied_now,
                }
            )
            pids.append(pid)

        later = tied_now + timedelta(seconds=1)
        _, pid_later = await r.insert_trade_command(
            {
                "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
                "command_type": "submit",
                "shard_key": "kraken.BTC-USD.live",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "strategy_id": "engine-buy",
                "client_order_id": "cid-ks-later",
                "venue_client_id": "vcid-ks-later",
                "side": "buy",
                "order_type": "market",
                "quantity": 0.5,
                "price": None,
                "status": "created",
                "created_at": later,
                "correlation_id": "corr-ks-later",
                "session_id": "s1",
                "sequence_id": 4,
                "timestamp": later,
            }
        )

        t1 = tied_now + timedelta(milliseconds=100)
        assert (
            await r.cas_trade_command_status(
                public_id=pids[0],
                expected_status="created",
                new_status="created",
                bus_time=t1,
                session_id="s1",
                sequence_id=5,
                attempt_count=1,
                last_error="dispatch failed",
            )
            is True
        )

        as_of = later + timedelta(seconds=1)
        page1 = await r.get_undispatched_commands(as_of=as_of, limit=2)
        assert [row["public_id"] for row in page1] == pids[:2]
        assert "id" in page1[-1]

        cursor1 = (page1[-1]["created_at"], page1[-1]["public_id"], page1[-1]["id"])
        page2 = await r.get_undispatched_commands(as_of=as_of, limit=2, after=cursor1)
        assert [row["public_id"] for row in page2] == [pids[2], pid_later]

        tail = await r.get_undispatched_commands(as_of=as_of, limit=2, newest_first=True)
        assert [row["public_id"] for row in tail] == [pid_later, pids[2]]

        cursor2 = (page2[-1]["created_at"], page2[-1]["public_id"], page2[-1]["id"])
        page3 = await r.get_undispatched_commands(as_of=as_of, limit=2, after=cursor2)
        assert page3 == []
    finally:
        await r.engine.dispose()


@pytest.mark.asyncio
async def test_get_undispatched_commands_offset_skips_rows(tmp_path: Path) -> None:
    """``offset=N`` skips the first N ``status='created'`` rows."""
    db_path = tmp_path / "offset.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    for i in range(5):
        await r.insert_trade_command(
            {
                "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
                "command_type": "submit",
                "shard_key": f"kraken.INST-{i}.live",
                "exchange": "kraken",
                "instrument": f"INST-{i}",
                "mode": "live",
                "strategy_id": "engine-buy",
                "client_order_id": f"cid-o{i}",
                "venue_client_id": f"vcid-o{i}",
                "side": "buy",
                "order_type": "market",
                "quantity": 0.5,
                "price": None,
                "status": "created",
                "created_at": now + timedelta(seconds=i),
                "correlation_id": f"corr-o{i}",
                "session_id": "s1",
                "sequence_id": i + 1,
                "timestamp": now,
            }
        )
    page1 = await r.get_undispatched_commands(as_of=datetime.now(UTC), limit=2, offset=0)
    page2 = await r.get_undispatched_commands(as_of=datetime.now(UTC), limit=2, offset=2)
    assert [row["client_order_id"] for row in page1] == ["cid-o0", "cid-o1"]
    assert [row["client_order_id"] for row in page2] == ["cid-o2", "cid-o3"]


_TEST_WALLET_A = "00000000-0000-7000-8000-000000000001"
_TEST_WALLET_B = "00000000-0000-7000-8000-000000000002"


async def _insert_order_with_status(
    r: SQLAlchemyRepository,
    *,
    inst_pid: str,
    status: str,
    seq: int,
    wallet_public_id: str = _TEST_WALLET_A,
    plan_public_id: str | None = None,
    now: datetime | None = None,
) -> str:
    """Insert an order with the given status + plan link; return public_id."""
    inserted_at = now if now is not None else datetime.now(UTC)
    _, order_pid = await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id=wallet_public_id,
        client_order_id=f"cid-{seq}",
        exchange_order_id=f"ex-{seq}",
        created_at=inserted_at,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status=status,
        session_id="s-test",
        sequence_id=seq,
        timestamp=inserted_at,
        plan_public_id=plan_public_id,
    )
    return order_pid


@pytest.mark.asyncio
async def test_get_orders_filters_by_status_via_sql(tmp_path: Path) -> None:
    """``get_orders(status=...)`` pushes the filter into SQL.

    Given: 3 orders inserted with statuses ['open', 'open', 'filled'],
    When: ``get_orders(limit=10, status='filled', ...)`` is called,
    Then: only the single 'filled' row comes back.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    inserted_at = datetime(2026, 1, 1, tzinfo=UTC)
    as_of = inserted_at + timedelta(seconds=1)
    await _insert_order_with_status(r, inst_pid=inst_pid, status="open", seq=10, now=inserted_at)
    await _insert_order_with_status(r, inst_pid=inst_pid, status="open", seq=11, now=inserted_at)
    await _insert_order_with_status(r, inst_pid=inst_pid, status="filled", seq=12, now=inserted_at)
    rows = await r.get_orders(limit=10, offset=0, as_of=as_of, status="filled")
    assert [row["status"] for row in rows] == ["filled"]


@pytest.mark.asyncio
async def test_get_orders_total_count_mirrors_filter_shape(tmp_path: Path) -> None:
    """``get_orders_total_count`` matches the ``get_orders`` filter set.

    Given: 4 orders across two wallets and two statuses,
    When: ``get_orders_total_count(status='open', wallet_public_ids=[A])`` is called,
    Then: returns the pre-pagination cardinality (here: 2).
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    inserted_at = datetime(2026, 1, 1, tzinfo=UTC)
    as_of = inserted_at + timedelta(seconds=1)
    await _insert_order_with_status(r, inst_pid=inst_pid, status="open", seq=20, now=inserted_at)
    await _insert_order_with_status(r, inst_pid=inst_pid, status="open", seq=21, now=inserted_at)
    await _insert_order_with_status(r, inst_pid=inst_pid, status="filled", seq=22, now=inserted_at)
    await _insert_order_with_status(
        r,
        inst_pid=inst_pid,
        status="open",
        seq=23,
        wallet_public_id=_TEST_WALLET_B,
        now=inserted_at,
    )
    total = await r.get_orders_total_count(
        as_of=as_of,
        status="open",
        wallet_public_ids=[_TEST_WALLET_A],
    )
    assert total == 2


@pytest.mark.asyncio
async def test_get_orders_total_count_unfiltered_counts_everything(tmp_path: Path) -> None:
    """No-filter call counts every active order (no wallet narrowing)."""
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    inserted_at = datetime(2026, 1, 1, tzinfo=UTC)
    as_of = inserted_at + timedelta(seconds=1)
    await _insert_order_with_status(r, inst_pid=inst_pid, status="open", seq=30, now=inserted_at)
    await _insert_order_with_status(r, inst_pid=inst_pid, status="filled", seq=31, now=inserted_at)
    total = await r.get_orders_total_count(as_of=as_of)
    assert total == 2


@pytest.mark.asyncio
async def test_get_orders_total_count_filters_by_symbol_and_exchange(tmp_path: Path) -> None:
    """Symbol + exchange filters narrow the count via SQL JOIN subquery."""
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    inserted_at = datetime(2026, 1, 1, tzinfo=UTC)
    as_of = inserted_at + timedelta(seconds=1)
    await _insert_order_with_status(r, inst_pid=inst_pid, status="open", seq=50, now=inserted_at)
    total_match = await r.get_orders_total_count(as_of=as_of, symbol="BTC-USD", exchange="kraken")
    assert total_match == 1
    total_miss = await r.get_orders_total_count(as_of=as_of, exchange="walutomat")
    assert total_miss == 0


@pytest.mark.asyncio
async def test_get_orders_returns_plan_public_id(tmp_path: Path) -> None:
    """``OrderRow`` carries ``plan_public_id``.

    Used by MCP ``get_order_status`` to resolve the parent execution
    plan without a second round-trip.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    plan_pid = "00000000-0000-7000-8000-0000000a0001"
    inserted_at = datetime(2026, 1, 1, tzinfo=UTC)
    await _insert_order_with_status(
        r,
        inst_pid=inst_pid,
        status="open",
        seq=40,
        plan_public_id=plan_pid,
        now=inserted_at,
    )
    rows = await r.get_orders(limit=10, offset=0, as_of=inserted_at + timedelta(seconds=1))
    assert rows[0]["plan_public_id"] == plan_pid


@pytest.mark.asyncio
async def test_get_order_by_command_public_id_returns_matching_order(tmp_path: Path) -> None:
    """Lookup by ``trade_commands.public_id`` resolves the linked order.

    Given: a manual-style command (plan-linked) whose scoped
        ``client_order_id`` was echoed onto an orders row with the same
        wallet, mode, and instrument exchange,
    When: ``get_order_by_command_public_id`` runs,
    Then: the order resolves via the cid join.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    plan_pid = "00000000-0000-7000-8000-0000000b0001"
    now = datetime.now(UTC)
    _, cmd_pid = await r.insert_trade_command(
        {
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-101",
            "venue_client_id": "cid-101",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-100",
            "session_id": "s-test",
            "sequence_id": 100,
            "timestamp": now,
            "wallet_public_id": _TEST_WALLET_A,
            "plan_public_id": plan_pid,
        }
    )
    await _insert_order_with_status(
        r, inst_pid=inst_pid, status="open", seq=101, plan_public_id=plan_pid, now=now
    )
    found = await r.get_order_by_command_public_id(cmd_pid, as_of=datetime.now(UTC))
    assert found is not None
    assert found["plan_public_id"] == plan_pid
    assert found["status"] == "open"


@pytest.mark.asyncio
async def test_get_order_by_paper_mcp_command_scope_finds_order(tmp_path: Path) -> None:
    """Paper MCP command scope matches the executor-written paper order."""
    r, symbol_pid, _ = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    wallet_pid = "00000000-0000-7000-8000-000000000099"
    async with r.session() as session:
        session.add(
            Wallet(
                public_id=wallet_pid,
                label="paper-mcp",
                is_paper=True,
                timestamp=now,
                session_id="s-paper",
                sequence_id=1,
            )
        )
        await session.commit()
    _, paper_inst_pid = await r.ensure_instrument(
        symbol_public_id=symbol_pid,
        exchange="paper",
        session_id="s-paper",
        sequence_id=2,
        timestamp=now,
    )
    _, command_pid = await r.insert_trade_command(
        {
            "command_type": "submit",
            "shard_key": "paper.BTC-USD.paper.wpaper",
            "exchange": "paper",
            "instrument": "BTC-USD",
            "mode": "paper",
            "strategy_id": "manual",
            "client_order_id": "cid-901",
            "venue_client_id": "cid-901",
            "side": "buy",
            "order_type": "limit",
            "quantity": 0.5,
            "price": 50000.0,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-901",
            "session_id": "s-paper",
            "sequence_id": 3,
            "timestamp": now,
            "wallet_public_id": wallet_pid,
            "plan_public_id": "00000000-0000-7000-8000-0000000b0901",
            "source_surface": "mcp",
        }
    )
    await r.insert_order(
        instrument_public_id=paper_inst_pid,
        wallet_public_id=wallet_pid,
        client_order_id="cid-901",
        exchange_order_id="ex-901",
        created_at=now,
        side="buy",
        order_type="limit",
        price=50000.0,
        size=1.0,
        status="filled",
        session_id="s-paper",
        sequence_id=4,
        timestamp=now,
        plan_public_id="00000000-0000-7000-8000-0000000b0901",
        mode="paper",
    )
    found = await r.get_order_by_command_public_id(command_pid, as_of=datetime.now(UTC))
    assert found is not None
    assert found["mode"] == "paper"
    assert found["exchange"] == "paper"


@pytest.mark.asyncio
async def test_get_order_by_command_public_id_resolves_plan_less_strategy_command(
    tmp_path: Path,
) -> None:
    """A strategy command (NULL plan) resolves its order via the cid.

    Given: a strategy emit whose command carries NO ``plan_public_id``
        (the historical plan join could never match NULL == NULL) but
        whose cid was echoed onto the executor-written orders row,
    When: ``get_order_by_command_public_id`` runs,
    Then: the order resolves — no more perpetual ``pending_dispatch``.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    _, cmd_pid = await r.insert_trade_command(
        {
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-201",
            "venue_client_id": "cid-201",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-201",
            "session_id": "s-test",
            "sequence_id": 200,
            "timestamp": now,
            "wallet_public_id": _TEST_WALLET_A,
        }
    )
    await _insert_order_with_status(r, inst_pid=inst_pid, status="open", seq=201, now=now)
    found = await r.get_order_by_command_public_id(cmd_pid, as_of=datetime.now(UTC))
    assert found is not None
    assert found["status"] == "open"
    assert found["plan_public_id"] is None


@pytest.mark.asyncio
async def test_get_order_by_command_public_id_scopes_by_wallet(tmp_path: Path) -> None:
    """A cid collision across wallets never resolves the wrong order.

    Given: a command and an orders row sharing a ``client_order_id``
        but owned by DIFFERENT wallets,
    When: ``get_order_by_command_public_id`` runs,
    Then: the lookup returns None (defence-in-depth scoping).
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    _, cmd_pid = await r.insert_trade_command(
        {
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-301",
            "venue_client_id": "cid-301",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-301",
            "session_id": "s-test",
            "sequence_id": 300,
            "timestamp": now,
            "wallet_public_id": "00000000-0000-7000-8000-00000000dead",
        }
    )
    await _insert_order_with_status(r, inst_pid=inst_pid, status="open", seq=301, now=now)
    found = await r.get_order_by_command_public_id(cmd_pid, as_of=datetime.now(UTC))
    assert found is None


@pytest.mark.asyncio
async def test_get_order_by_command_public_id_cancel_resolves_original_order(
    tmp_path: Path,
) -> None:
    """A cancel command's public_id resolves the ORIGINAL order.

    Given: a cancel command deliberately reusing the original order's
        ``client_order_id`` (the cancel-command convention),
    When: ``get_order_by_command_public_id`` runs with the CANCEL
        command's public_id,
    Then: the original order resolves — documented, expected behaviour.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    _, cancel_pid = await r.insert_trade_command(
        {
            "command_type": "cancel",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "manual",
            "client_order_id": "cid-401",
            "venue_client_id": "cid-401",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-401",
            "session_id": "s-test",
            "sequence_id": 400,
            "timestamp": now,
            "wallet_public_id": _TEST_WALLET_A,
        }
    )
    await _insert_order_with_status(r, inst_pid=inst_pid, status="open", seq=401, now=now)
    found = await r.get_order_by_command_public_id(cancel_pid, as_of=datetime.now(UTC))
    assert found is not None
    assert found["client_order_id"] == "cid-401"


@pytest.mark.asyncio
async def test_get_order_by_command_public_id_returns_none_when_unknown(tmp_path: Path) -> None:
    """Unknown command_public_id returns None (caller surfaces order_not_found)."""
    r, _, _ = await _seed_full_repo(tmp_path)
    found = await r.get_order_by_command_public_id(
        "00000000-0000-7000-8000-fffffffff999", as_of=datetime.now(UTC)
    )
    assert found is None


@pytest.mark.asyncio
async def test_get_order_by_command_public_id_returns_none_when_not_acked(tmp_path: Path) -> None:
    """Command exists but no order yet → returns None (pending_dispatch case)."""
    r, _, _ = await _seed_full_repo(tmp_path)
    plan_pid = "00000000-0000-7000-8000-0000000b9999"
    now = datetime.now(UTC)
    _, cmd_pid = await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-pending",
            "venue_client_id": "vcid-pending",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-pending",
            "session_id": "s-test",
            "sequence_id": 200,
            "timestamp": now,
            "plan_public_id": plan_pid,
        }
    )
    found = await r.get_order_by_command_public_id(cmd_pid, as_of=now)
    assert found is None


@pytest.mark.asyncio
async def test_get_trade_command_by_public_id_returns_row(tmp_path: Path) -> None:
    """Direct command lookup carries plan_public_id for synthetic envelopes."""
    r, _, _ = await _seed_full_repo(tmp_path)
    plan_pid = "00000000-0000-7000-8000-0000000c0001"
    now = datetime.now(UTC)
    _, cmd_pid = await r.insert_trade_command(
        {
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-cmd",
            "venue_client_id": "vcid-cmd",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-cmd",
            "session_id": "s-test",
            "sequence_id": 300,
            "timestamp": now,
            "plan_public_id": plan_pid,
            "wallet_public_id": _TEST_WALLET_A,
        }
    )
    row = await r.get_trade_command_by_public_id(cmd_pid, as_of=now)
    assert row is not None
    assert row["plan_public_id"] == plan_pid
    assert row["wallet_public_id"] == _TEST_WALLET_A


@pytest.mark.asyncio
async def test_get_trade_command_by_public_id_returns_none_when_unknown(tmp_path: Path) -> None:
    """Unknown command_public_id returns None."""
    r, _, _ = await _seed_full_repo(tmp_path)
    row = await r.get_trade_command_by_public_id(
        "00000000-0000-7000-8000-ffffffff0000", as_of=datetime.now(UTC)
    )
    assert row is None


@pytest.mark.asyncio
async def test_get_executions_for_order_filters_in_sql(tmp_path: Path) -> None:
    """Order-scoped executions query: SQL-side filter, oldest-first.

    Given: 3 executions on order A and 2 on order B,
    When: ``get_executions_for_order(order_A_pid)`` is called,
    Then: only order A's 3 executions return, oldest-first.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    order_a_pid = await _insert_order_with_status(
        r, inst_pid=inst_pid, status="filled", seq=400, now=now
    )
    order_b_pid = await _insert_order_with_status(
        r, inst_pid=inst_pid, status="filled", seq=401, now=now
    )
    for i, oid in enumerate([order_a_pid, order_a_pid, order_a_pid, order_b_pid, order_b_pid]):
        await r.insert_execution(
            order_public_id=oid,
            wallet_public_id=_TEST_WALLET_A,
            side="buy",
            size=0.1,
            price=50000.0,
            fee=0.0,
            fee_asset="USD",
            status="filled",
            session_id="s-test",
            sequence_id=500 + i,
            timestamp=now + timedelta(seconds=i),
            exec_id=f"exec-{i}",
        )
    rows = await r.get_executions_for_order(order_a_pid, as_of=now + timedelta(seconds=10))
    assert len(rows) == 3
    timestamps = [row["timestamp"] for row in rows]
    assert timestamps == sorted(timestamps)


class TestPostgresPoolClamp:
    """Per-process pool clamp via DB_POOL_SIZE / DB_MAX_OVERFLOW env vars.

    The feed container runs each market-data publisher as its own OS
    process; get_repository caches one engine per process, so without a
    clamp the default pool (5 + 10 overflow) multiplies across processes
    toward Postgres max_connections. These pin the env-gated override on
    the PostgreSQL engine branch.
    """

    def test_pool_env_applied_to_postgres_engine(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Set env vars clamp pool_size and max_overflow on the PG engine."""
        monkeypatch.setenv("DB_POOL_SIZE", "2")
        monkeypatch.setenv("DB_MAX_OVERFLOW", "3")
        with patch("snapper.data.repository.create_async_engine") as mock_engine:
            mock_engine.return_value = Mock()
            SQLAlchemyRepository("postgresql+asyncpg://u:p@h/db")
        kwargs = mock_engine.call_args.kwargs
        assert kwargs["pool_size"] == 2
        assert kwargs["max_overflow"] == 3

    def test_pool_env_absent_leaves_sqlalchemy_defaults(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Unset env leaves the engine without explicit pool kwargs."""
        monkeypatch.delenv("DB_POOL_SIZE", raising=False)
        monkeypatch.delenv("DB_MAX_OVERFLOW", raising=False)
        with patch("snapper.data.repository.create_async_engine") as mock_engine:
            mock_engine.return_value = Mock()
            SQLAlchemyRepository("postgresql+asyncpg://u:p@h/db")
        kwargs = mock_engine.call_args.kwargs
        assert "pool_size" not in kwargs
        assert "max_overflow" not in kwargs


_READINESS_HANG_GUARD_S = 5.0
"""Outer hang guard for ``wait_until_ready`` tests, far above every inner deadline.

The guard only proves the readiness gate terminates. It must not expire near the
gate's own short deadline: under event-loop starvation both timeouts can become due
in the same iteration, the task is cancelled twice, and the inner ``asyncio.timeout``
then leaves ``CancelledError`` unconverted instead of raising ``TimeoutError``. The
retry-sleep test keeps a 10 s interval, so interruption is still proven.
"""


class _ReadinessProbeSession:
    """Async session for wait_until_ready tests.

    ``execute`` raises a queued sequence of errors, then succeeds; tracks the
    call count so tests can assert how many probes ran.
    """

    def __init__(self, errors: list[Exception]) -> None:
        self._errors = list(errors)
        self.execute_calls = 0
        self.rollback_called = False

    async def execute(self, stmt: Any, params: Any | None = None) -> Any:
        self.execute_calls += 1
        if self._errors:
            raise self._errors.pop(0)
        return SimpleNamespace(rowcount=1)

    async def commit(self) -> None:
        """No-op commit for the readiness probe."""

    async def rollback(self) -> None:
        self.rollback_called = True

    async def flush(self) -> None:
        return None


@asynccontextmanager
async def _readiness_factory(
    session: _ReadinessProbeSession,
) -> AsyncIterator[_ReadinessProbeSession]:
    yield session


class _FakePgError(Exception):
    """asyncpg-style error carrying a PostgreSQL SQLSTATE for readiness tests."""

    def __init__(self, sqlstate: str) -> None:
        super().__init__(f"postgres error {sqlstate}")
        self.sqlstate = sqlstate


def _dbapi_error(orig: Exception) -> DBAPIError:
    """Wrap an underlying error in a SQLAlchemy DBAPIError like the driver does."""
    return DBAPIError("SELECT 1", {}, orig)


class TestRepositoryWaitUntilReady:
    """Tests for the Repository.wait_until_ready startup gate."""

    @pytest.mark.asyncio
    async def test_successful_probe_awaits_cleanup_beyond_deadline(self) -> None:
        """A successful query completes cleanup even when cleanup exceeds the budget."""
        cleaned = asyncio.Event()
        session = _ReadinessProbeSession([])

        @asynccontextmanager
        async def factory() -> AsyncIterator[_ReadinessProbeSession]:
            try:
                yield session
            finally:
                await asyncio.sleep(0.04)
                cleaned.set()

        repository = _make_repo(factory)
        await asyncio.wait_for(repository.wait_until_ready(timeout_s=0.01), _READINESS_HANG_GUARD_S)
        assert cleaned.is_set()
        assert session.execute_calls == 1

    @pytest.mark.asyncio
    async def test_transient_probe_cleanup_uses_original_retry_deadline(self) -> None:
        """Cleanup finishes after the deadline, then no fresh probe gets another budget."""
        cleaned = asyncio.Event()
        failure = ConnectionRefusedError("offline")
        session = _ReadinessProbeSession([failure])

        @asynccontextmanager
        async def factory() -> AsyncIterator[_ReadinessProbeSession]:
            try:
                yield session
            finally:
                await asyncio.sleep(0.04)
                cleaned.set()

        repository = _make_repo(factory)
        async with asyncio.timeout(_READINESS_HANG_GUARD_S):
            with pytest.raises(RuntimeError, match="database not ready") as raised:
                await repository.wait_until_ready(timeout_s=0.01, interval_s=0)
        assert cleaned.is_set()
        assert session.execute_calls == 1
        assert raised.value.__cause__ is failure

    @pytest.mark.asyncio
    async def test_permanent_probe_error_survives_cleanup_beyond_deadline(self) -> None:
        """Slow cleanup preserves the original permanent error without retrying."""
        cleaned = asyncio.Event()
        failure = _dbapi_error(_FakePgError("28P01"))
        session = _ReadinessProbeSession([failure])

        @asynccontextmanager
        async def factory() -> AsyncIterator[_ReadinessProbeSession]:
            try:
                yield session
            finally:
                await asyncio.sleep(0.04)
                cleaned.set()

        repository = _make_repo(factory)
        async with asyncio.timeout(_READINESS_HANG_GUARD_S):
            with pytest.raises(DBAPIError) as raised:
                await repository.wait_until_ready(timeout_s=0.01)
        assert cleaned.is_set()
        assert session.execute_calls == 1
        assert raised.value is failure

    @pytest.mark.asyncio
    async def test_cleanup_connection_error_after_deadline_retains_cause(self) -> None:
        """Cleanup replacing deadline cancellation cannot rearm an expired timer."""
        cleaned = asyncio.Event()
        failure = ConnectionResetError("cleanup failed")
        session = _ReadinessProbeSession([])

        async def execute(statement: object) -> None:
            await asyncio.Event().wait()

        @asynccontextmanager
        async def factory() -> AsyncIterator[_ReadinessProbeSession]:
            try:
                yield session
            finally:
                await asyncio.sleep(0)
                cleaned.set()
                raise failure

        repository = _make_repo(factory)
        async with asyncio.timeout(_READINESS_HANG_GUARD_S):
            with (
                patch.object(session, "execute", execute),
                pytest.raises(RuntimeError, match="database not ready") as raised,
            ):
                await repository.wait_until_ready(timeout_s=0.01)
        assert cleaned.is_set()
        assert raised.value.__cause__ is failure

    @pytest.mark.asyncio
    @pytest.mark.parametrize("phase", ["checkout", "query"])
    async def test_deadline_cancels_pending_probe_and_awaits_cleanup(self, phase: str) -> None:
        """Given a stuck checkout/query, when time expires, then cleanup completes."""
        entered = asyncio.Event()
        cleaned = asyncio.Event()
        pending = asyncio.Event()
        session = _ReadinessProbeSession([])

        async def execute(statement: object) -> None:
            entered.set()
            await pending.wait()

        @asynccontextmanager
        async def factory() -> AsyncIterator[_ReadinessProbeSession]:
            try:
                if phase == "checkout":
                    entered.set()
                    await pending.wait()
                yield session
            finally:
                await asyncio.sleep(0)
                cleaned.set()

        repository = _make_repo(factory)
        async with asyncio.timeout(_READINESS_HANG_GUARD_S):
            with (
                patch.object(session, "execute", execute),
                pytest.raises(RuntimeError, match="database not ready") as raised,
            ):
                await repository.wait_until_ready(timeout_s=0.02)
        assert entered.is_set()
        assert cleaned.is_set()
        assert isinstance(raised.value.__cause__, TimeoutError)

    @pytest.mark.asyncio
    async def test_deadline_interrupts_retry_sleep(self) -> None:
        """Given a transient failure, when a long retry sleep expires, then no retry runs."""
        failure = ConnectionRefusedError("offline")
        session = _ReadinessProbeSession([failure])
        repository = _make_repo(lambda: _readiness_factory(session))
        async with asyncio.timeout(_READINESS_HANG_GUARD_S):
            with pytest.raises(RuntimeError, match="database not ready") as raised:
                await repository.wait_until_ready(timeout_s=0.02, interval_s=10.0)
        assert session.execute_calls == 1
        assert raised.value.__cause__ is failure

    @pytest.mark.asyncio
    async def test_late_success_is_cancelled_before_return(self) -> None:
        """Given a slow successful query, when the deadline expires, then success is rejected."""
        session = _ReadinessProbeSession([])
        completed = asyncio.Event()

        async def execute(statement: object) -> None:
            await asyncio.sleep(0.1)
            completed.set()

        repository = _make_repo(lambda: _readiness_factory(session))
        async with asyncio.timeout(_READINESS_HANG_GUARD_S):
            with (
                patch.object(session, "execute", execute),
                pytest.raises(RuntimeError, match="database not ready"),
            ):
                await repository.wait_until_ready(timeout_s=0.02)
        assert not completed.is_set()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("suppressed_by", ["query", "context"])
    async def test_suppressed_deadline_cancellation_cannot_report_ready(
        self, suppressed_by: str
    ) -> None:
        """Suppressed deadline cancellation still rejects readiness after cleanup."""
        cancelled = asyncio.Event()
        cleaned = asyncio.Event()
        session = _ReadinessProbeSession([])

        async def execute(statement: object) -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                if suppressed_by != "query":
                    raise

        @asynccontextmanager
        async def factory() -> AsyncIterator[_ReadinessProbeSession]:
            try:
                yield session
            except asyncio.CancelledError:
                if suppressed_by != "context":
                    raise
            finally:
                await asyncio.sleep(0)
                cleaned.set()

        repository = _make_repo(factory)
        async with asyncio.timeout(_READINESS_HANG_GUARD_S):
            with (
                patch.object(session, "execute", execute),
                pytest.raises(RuntimeError, match="database not ready") as raised,
            ):
                await repository.wait_until_ready(timeout_s=0.01)
        assert cancelled.is_set()
        assert cleaned.is_set()
        assert isinstance(raised.value.__cause__, TimeoutError)

    @pytest.mark.asyncio
    async def test_external_cancellation_propagates_after_cleanup(self) -> None:
        """Given a pending query, when its caller cancels, then cleanup precedes cancellation."""
        entered = asyncio.Event()
        cleaned = asyncio.Event()
        session = _ReadinessProbeSession([])

        async def execute(statement: object) -> None:
            entered.set()
            await asyncio.Event().wait()

        @asynccontextmanager
        async def factory() -> AsyncIterator[_ReadinessProbeSession]:
            try:
                yield session
            finally:
                await asyncio.sleep(0)
                cleaned.set()

        repository = _make_repo(factory)
        with patch.object(session, "execute", execute):
            async with asyncio.timeout(_READINESS_HANG_GUARD_S):
                task = asyncio.create_task(repository.wait_until_ready(timeout_s=10.0))
                await entered.wait()
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
        assert cleaned.is_set()
        assert task.cancelled()

    @pytest.mark.asyncio
    async def test_ready_on_first_attempt_returns_after_one_probe(self) -> None:
        """A reachable DB returns after a single SELECT 1.

        Given: A repository whose probe succeeds immediately,
        When: wait_until_ready is awaited,
        Then: it returns after exactly one execute, with no retry.
        """
        sess = _ReadinessProbeSession([])
        repo = _make_repo(lambda: _readiness_factory(sess))
        await repo.wait_until_ready(timeout_s=1.0, interval_s=0.001)
        assert sess.execute_calls == 1

    @pytest.mark.asyncio
    async def test_retries_connection_refused_then_succeeds(self) -> None:
        """Transient ConnectionRefusedError is retried until the DB answers.

        Given: The probe raises ConnectionRefusedError twice then succeeds,
        When: wait_until_ready is awaited,
        Then: it retries and returns after the probe succeeds (3 calls).
        """
        sess = _ReadinessProbeSession([ConnectionRefusedError(), ConnectionRefusedError()])
        repo = _make_repo(lambda: _readiness_factory(sess))
        await repo.wait_until_ready(timeout_s=1.0, interval_s=0.001)
        assert sess.execute_calls == 3

    @pytest.mark.asyncio
    async def test_dbapi_error_without_sqlstate_is_retried(self) -> None:
        """A DBAPIError wrapping a bare connection error (no SQLSTATE) retries.

        Given: The probe raises a DBAPIError whose orig has no SQLSTATE once
            then succeeds,
        When: wait_until_ready is awaited,
        Then: it retries and returns (2 calls).
        """
        sess = _ReadinessProbeSession([_dbapi_error(OSError("connection refused"))])
        repo = _make_repo(lambda: _readiness_factory(sess))
        await repo.wait_until_ready(timeout_s=1.0, interval_s=0.001)
        assert sess.execute_calls == 2

    @pytest.mark.asyncio
    async def test_db_starting_up_57P03_is_retried(self) -> None:
        """SQLSTATE 57P03 (server starting up) is retried.

        Given: The probe raises a DBAPIError with SQLSTATE 57P03 once then
            succeeds,
        When: wait_until_ready is awaited,
        Then: it retries and returns (2 calls).
        """
        sess = _ReadinessProbeSession([_dbapi_error(_FakePgError("57P03"))])
        repo = _make_repo(lambda: _readiness_factory(sess))
        await repo.wait_until_ready(timeout_s=1.0, interval_s=0.001)
        assert sess.execute_calls == 2

    @pytest.mark.asyncio
    async def test_connection_exception_class_08_is_retried(self) -> None:
        """SQLSTATE class 08 (connection exception) is retried.

        Given: The probe raises a DBAPIError with SQLSTATE 08006 once then
            succeeds,
        When: wait_until_ready is awaited,
        Then: it retries and returns (2 calls).
        """
        sess = _ReadinessProbeSession([_dbapi_error(_FakePgError("08006"))])
        repo = _make_repo(lambda: _readiness_factory(sess))
        await repo.wait_until_ready(timeout_s=1.0, interval_s=0.001)
        assert sess.execute_calls == 2

    @pytest.mark.asyncio
    async def test_auth_error_propagates_without_retry(self) -> None:
        """A permanent DBAPIError (bad credentials) is re-raised immediately.

        Given: The probe raises a DBAPIError with SQLSTATE 28P01
            (invalid_password),
        When: wait_until_ready is awaited,
        Then: the DBAPIError propagates immediately with no retry (1 call) —
            a misconfiguration is not hidden behind a "not ready" wait.
        """
        sess = _ReadinessProbeSession([_dbapi_error(_FakePgError("28P01"))])
        repo = _make_repo(lambda: _readiness_factory(sess))
        with pytest.raises(DBAPIError):
            await repo.wait_until_ready(timeout_s=1.0, interval_s=0.001)
        assert sess.execute_calls == 1

    @pytest.mark.asyncio
    async def test_raises_runtimeerror_after_timeout(self) -> None:
        """A DB that never answers raises RuntimeError once the deadline passes.

        Given: The probe always raises ConnectionRefusedError,
        When: wait_until_ready is awaited with a short timeout,
        Then: RuntimeError is raised.
        """
        sess = _ReadinessProbeSession([ConnectionRefusedError() for _ in range(100000)])
        repo = _make_repo(lambda: _readiness_factory(sess))
        with pytest.raises(RuntimeError, match="database not ready"):
            await repo.wait_until_ready(timeout_s=0.02, interval_s=0.001)

    @pytest.mark.asyncio
    async def test_non_connection_error_propagates_immediately(self) -> None:
        """A non-connection error is not masked as "not ready".

        Given: The probe raises ValueError,
        When: wait_until_ready is awaited,
        Then: the ValueError propagates immediately with no retry.
        """
        sess = _ReadinessProbeSession([ValueError("boom")])
        repo = _make_repo(lambda: _readiness_factory(sess))
        with pytest.raises(ValueError, match="boom"):
            await repo.wait_until_ready(timeout_s=1.0, interval_s=0.001)
        assert sess.execute_calls == 1


@pytest.mark.asyncio
async def test_bulk_dispatch_skips_concurrently_expired_command(tmp_path: Path) -> None:
    """A command another writer moved past CREATED is never resurrected.

    Given: A created command CAS-transitioned to EXPIRED (the outbox
        dispatch TTL racing a dispatcher that already published it),
    When: bulk_dispatch_trade_commands later runs for that public_id,
    Then: The row is SKIPPED — the command stays terminally EXPIRED and
        no DISPATCHED successor forks the SCD2 history.
    """
    db_path = tmp_path / "cmd_bulk_cas_race.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _, pid = await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-race",
            "client_order_id": "cid-race-1",
            "venue_client_id": "vcid-race-1",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-race-1",
            "session_id": "s1",
            "sequence_id": 10,
            "timestamp": now,
        }
    )
    expired_at = now + timedelta(seconds=1)
    won = await r.cas_trade_command_status(
        public_id=pid,
        expected_status="created",
        new_status="expired",
        bus_time=expired_at,
        session_id="s1",
        sequence_id=11,
        terminal_at=expired_at,
        last_error="expired by outbox dispatch TTL",
    )
    assert won is True
    later = now + timedelta(seconds=2)
    applied = await r.bulk_dispatch_trade_commands(
        [
            {
                "public_id": pid,
                "bus_time": later,
                "session_id": "s1",
                "sequence_id": 12,
                "dispatched_at": later,
                "attempt_count": 1,
            }
        ]
    )
    assert applied == 0
    active = await r.get_active_commands_for_shard("kraken.BTC-USD.live", later)
    assert active == []
    assert await r.get_undispatched_commands(as_of=later, limit=10) == []


@pytest.mark.asyncio
async def test_cas_trade_command_status_updates_attempt_and_refuses_moved_row(
    tmp_path: Path,
) -> None:
    """CAS created->created bumps attempt_count and refuses to resurrect moved rows.

    Given: A created trade command in SQLite,
    When: cas_trade_command_status runs created->created with attempt_count=2, then
        the command expires and another created->created CAS runs,
    Then: The first CAS updates attempt_count and last_error while keeping status
        created, and the second CAS returns False without resurrecting expired state.
    """
    db_path = tmp_path / "cmd_cas_attempt.db"
    r = repo_module.SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    try:
        now = datetime.now(UTC)
        _, pid = await r.insert_trade_command(
            {
                "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
                "command_type": "submit",
                "shard_key": "kraken.BTC-USD.live",
                "exchange": "kraken",
                "instrument": "BTC-USD",
                "mode": "live",
                "strategy_id": "engine-buy",
                "client_order_id": "cid-cas-attempt",
                "venue_client_id": "cid-cas-attempt",
                "side": "buy",
                "order_type": "market",
                "quantity": 0.5,
                "price": None,
                "status": "created",
                "created_at": now,
                "correlation_id": "corr-cas-attempt",
                "session_id": "s1",
                "sequence_id": 1,
                "timestamp": now,
            }
        )
        t1 = now + timedelta(milliseconds=250)
        assert (
            await r.cas_trade_command_status(
                public_id=pid,
                expected_status="created",
                new_status="created",
                bus_time=t1,
                session_id="s1",
                sequence_id=2,
                attempt_count=2,
                last_error="dispatch failed",
            )
            is True
        )
        row = await r.get_trade_command_by_public_id(pid, as_of=t1)
        assert row is not None
        assert row["status"] == "created"
        assert row["attempt_count"] == 2
        assert row["last_error"] == "dispatch failed"

        t2 = now + timedelta(seconds=1)
        assert (
            await r.cas_trade_command_status(
                public_id=pid,
                expected_status="created",
                new_status="expired",
                bus_time=t2,
                session_id="s1",
                sequence_id=3,
                terminal_at=t2,
                last_error="expired",
            )
            is True
        )
        t3 = now + timedelta(seconds=2)
        assert (
            await r.cas_trade_command_status(
                public_id=pid,
                expected_status="created",
                new_status="created",
                bus_time=t3,
                session_id="s1",
                sequence_id=4,
                attempt_count=3,
                last_error="dispatch failed",
            )
            is False
        )
        final_row = await r.get_trade_command_by_public_id(pid, as_of=t3)
        assert final_row is not None
        assert final_row["status"] == "expired"
        assert final_row["attempt_count"] == 2
    finally:
        await r.engine.dispose()


@pytest.mark.asyncio
async def test_advance_trade_command_lifecycle_carries_ack_fields(tmp_path: Path) -> None:
    """The lifecycle CAS advances a dispatched command with ack metadata.

    Given: A dispatched create command and venue acceptance knowledge,
    When: advance_trade_command_lifecycle moves dispatched -> accepted with
        acked_at and exchange_order_id,
    Then: The CAS applies, the active row carries the ack fields, and a
        second advance expecting the stale dispatched status loses.
    """
    db_path = tmp_path / "cmd_lifecycle_adv.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _, pid = await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "create",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-fold",
            "client_order_id": "cid-fold-1",
            "venue_client_id": "cid-fold-1",
            "side": "buy",
            "order_type": "limit",
            "quantity": 1.0,
            "price": 100.0,
            "status": "dispatched",
            "created_at": now,
            "correlation_id": "corr-fold-1",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    acked = now + timedelta(seconds=2)
    applied = await r.advance_trade_command_lifecycle(
        public_id=pid,
        expected_status="dispatched",
        new_status="accepted",
        bus_time=acked,
        session_id="s1",
        sequence_id=1,
        acked_at=acked,
        exchange_order_id="ex-fold-1",
    )
    assert applied is True
    later = now + timedelta(seconds=5)
    active = await r.get_active_commands_for_exchange(exchange="kraken", as_of=later)
    row = next(cmd for cmd in active if cmd["public_id"] == pid)
    assert row["status"] == "accepted"
    assert row["acked_at"] == acked
    assert row["exchange_order_id"] == "ex-fold-1"
    lost = await r.advance_trade_command_lifecycle(
        public_id=pid,
        expected_status="dispatched",
        new_status="accepted",
        bus_time=later,
        session_id="s1",
        sequence_id=1,
    )
    assert lost is False
    missing = await r.advance_trade_command_lifecycle(
        public_id="no-such-command",
        expected_status="dispatched",
        new_status="accepted",
        bus_time=later,
        session_id="s1",
        sequence_id=1,
    )
    assert missing is False


@pytest.mark.asyncio
async def test_has_venue_event_probes_exact_type(tmp_path: Path) -> None:
    """The single-type venue event probe matches cid AND event type.

    Given: One order_accepted event for cid-A,
    When: has_venue_event is probed for matching and non-matching keys,
    Then: Only the exact (cid, event_type) pair returns True.
    """
    db_path = tmp_path / "ve_probe.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    await r.insert_venue_event(
        {
            "event_type": "order_accepted",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "received_at": now,
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
            "client_order_id": "cid-A",
        }
    )
    assert await r.has_venue_event("cid-A", "order_accepted") is True
    assert await r.has_venue_event("cid-A", "order_rejected") is False
    assert await r.has_venue_event("cid-B", "order_accepted") is False


@pytest.mark.asyncio
async def test_get_order_lifecycle_events_filters_and_orders(tmp_path: Path) -> None:
    """The lifecycle batch read returns only fold-relevant rows in id order.

    Given: Lifecycle and non-lifecycle events across two client order ids,
    When: get_order_lifecycle_events is called for one cid,
    Then: Only that cid's lifecycle-type rows return, ordered by id, and an
        empty id list short-circuits to an empty result.
    """
    db_path = tmp_path / "ve_lifecycle.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)

    def _event(event_type: str, cid: str, sequence_id: int) -> VenueEventInsertRow:
        return {
            "event_type": event_type,
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "received_at": now,
            "session_id": "s1",
            "sequence_id": sequence_id,
            "timestamp": now,
            "client_order_id": cid,
        }

    first = await r.insert_venue_event(_event("order_accepted", "cid-A", 1))
    await r.insert_venue_event(_event("order_accepted", "cid-B", 2))
    await r.insert_venue_event(_event("balance_mismatch", "cid-A", 3))
    second = await r.insert_venue_event(_event("fill_observed", "cid-A", 4))
    rows = await r.get_order_lifecycle_events(["cid-A"])
    assert [row["id"] for row in rows] == [first, second]
    assert [row["event_type"] for row in rows] == ["order_accepted", "fill_observed"]
    assert await r.get_order_lifecycle_events([]) == []


def _phase_e_command(
    public_id: str,
    cid: str,
    *,
    status: str = "dispatched",
    command_type: str = "create",
    wallet: str = "wallet-1",
    created_at: datetime | None = None,
) -> TradeCommandInsertRow:
    """Build a trade-command insert row for Phase E sweep tests."""
    now = created_at or datetime.now(UTC)
    return cast(
        TradeCommandInsertRow,
        {
            "command_type": command_type,
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-e2",
            "client_order_id": cid,
            "venue_client_id": cid,
            "side": "buy",
            "order_type": "limit",
            "quantity": 1.0,
            "price": 100.0,
            "status": status,
            "created_at": now,
            "correlation_id": f"corr-{public_id}",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
            "wallet_public_id": wallet,
        },
    )


def _phase_e_event(cid: str, event_type: str, sequence_id: int) -> VenueEventInsertRow:
    """Build a venue-event insert row for Phase E sweep tests."""
    now = datetime.now(UTC)
    return {
        "wallet_public_id": "wallet-1",
        "event_type": event_type,
        "shard_key": "kraken.BTC-USD.live",
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "received_at": now,
        "session_id": "s1",
        "sequence_id": sequence_id,
        "timestamp": now,
        "client_order_id": cid,
    }


@pytest.mark.asyncio
async def test_get_active_create_command_by_cid_ignores_cancels(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The strict lookup targets create/submit rows only, fail-closed on >1.

    Given: a create command and a cancel command sharing the same cid,
    When: get_active_create_command_by_client_order_id runs,
    Then: the create row returns; an unknown cid returns None; a second
        active create with the same cid raises (broken idempotency must
        never be adopted ambiguously).
    """
    skip_resolution_admission(monkeypatch)
    db_path = tmp_path / "cmd_strict_lookup.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    await r.insert_trade_command(_phase_e_command("cmd-create", "cid-shared"))
    await r.insert_trade_command(
        _phase_e_command("cmd-cancel", "cid-shared", command_type="cancel")
    )
    row = await r.get_active_create_command_by_client_order_id("cid-shared", "kraken")
    assert row is not None
    assert row["command_type"] == "create"
    assert await r.get_active_create_command_by_client_order_id("cid-none", "kraken") is None
    await r.insert_trade_command(_phase_e_command("cmd-create-2", "cid-shared"))
    with pytest.raises(RuntimeError, match="multiple active create/submit"):
        await r.get_active_create_command_by_client_order_id("cid-shared", "kraken")


@pytest.mark.asyncio
async def test_get_unresolved_dispatched_commands_evidence_rules(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sweep queue applies the any-resolving-evidence exemption.

    Given: dispatched commands with no evidence, unknown-only evidence,
        accepted evidence, fill evidence, plus a created row, a cancel
        row, a fresh row and another wallet's row,
    When: get_unresolved_dispatched_commands runs,
    Then: only the evidence-less and unknown-only dispatched rows of the
        requested wallet older than the cutoff return, in created order.
    """
    skip_resolution_admission(monkeypatch)
    db_path = tmp_path / "cmd_unresolved.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    old = datetime.now(UTC) - timedelta(seconds=600)
    await r.insert_trade_command(_phase_e_command("cmd-bare", "cid-bare", created_at=old))
    foreign = _phase_e_event("cid-bare", "order_accepted", 4)
    foreign["wallet_public_id"] = "wallet-2"
    await r.insert_venue_event(foreign)
    stale = _phase_e_event("cid-bare", "fill_observed", 5)
    stale["received_at"] = old - timedelta(seconds=1)
    await r.insert_venue_event(stale)
    superseded = _phase_e_event("cid-bare", "order_accepted", 6)
    superseded["command_public_id"] = "different-command"
    await r.insert_venue_event(superseded)
    await r.insert_trade_command(
        _phase_e_command("cmd-unknown", "cid-unknown", created_at=old + timedelta(seconds=1))
    )
    await r.insert_venue_event(_phase_e_event("cid-unknown", "order_submit_unknown", 1))
    await r.insert_trade_command(_phase_e_command("cmd-acked", "cid-acked", created_at=old))
    await r.insert_venue_event(_phase_e_event("cid-acked", "order_accepted", 2))
    await r.insert_trade_command(_phase_e_command("cmd-filled", "cid-filled", created_at=old))
    await r.insert_venue_event(_phase_e_event("cid-filled", "fill_observed", 3))
    await r.insert_trade_command(
        _phase_e_command("cmd-created", "cid-created", status="created", created_at=old)
    )
    await r.insert_trade_command(
        _phase_e_command("cmd-cancel", "cid-bare", command_type="cancel", created_at=old)
    )
    await r.insert_trade_command(_phase_e_command("cmd-fresh", "cid-fresh"))
    await r.insert_trade_command(
        _phase_e_command("cmd-other", "cid-other", wallet="wallet-2", created_at=old)
    )
    cutoff = datetime.now(UTC) - timedelta(seconds=120)
    rows = await r.get_unresolved_dispatched_commands("kraken", "wallet-1", cutoff)
    assert [row["client_order_id"] for row in rows] == ["cid-bare", "cid-unknown"]


@pytest.mark.asyncio
async def test_rejection_permanently_removes_a_command_from_the_sweep(tmp_path: Path) -> None:
    """An ``order_rejected`` row is the terminal that ends sweep revisits (#103).

    Given: a dispatched command old enough for the sweep, first with
        only a non-resolving ``order_submit_unknown`` row and then with
        the ``order_rejected`` row a verified-absent ambiguous submit
        writes,
    When: get_unresolved_dispatched_commands runs before and after,
    Then: the command is queued while merely UNKNOWN and disappears
        permanently once rejected.

    This is the durable half of the #103 outcome. A blank venue order id
    parks as UNKNOWN, and an UNKNOWN row deliberately does NOT exempt —
    that is what keeps the order being re-verified instead of stranded.
    Only the rejection, once venue truth authorizes it, takes the
    command out of the queue for good, so the sweep can neither loop on
    it forever nor reject it twice on stale absence evidence.
    """
    db_path = tmp_path / "cmd_rejected_exempt.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    old = datetime.now(UTC) - timedelta(seconds=600)
    await r.insert_trade_command(_phase_e_command("cmd-blank", "cid-blank", created_at=old))
    await r.insert_venue_event(_phase_e_event("cid-blank", "order_submit_unknown", 1))
    cutoff = datetime.now(UTC) - timedelta(seconds=120)
    queued = await r.get_unresolved_dispatched_commands("kraken", "wallet-1", cutoff)
    assert [row["client_order_id"] for row in queued] == ["cid-blank"]
    await r.insert_venue_event(_phase_e_event("cid-blank", "order_rejected", 2))
    after = await r.get_unresolved_dispatched_commands("kraken", "wallet-1", cutoff)
    assert after == []


@pytest.mark.asyncio
async def test_advance_trade_command_lifecycle_clears_terminal_at(tmp_path: Path) -> None:
    """The restore path can NULL a stale terminal stamp.

    Given: a rejected command with terminal_at set,
    When: advance_trade_command_lifecycle restores it to accepted with
        clear_terminal_at,
    Then: the active row reads accepted with terminal_at None.
    """
    db_path = tmp_path / "cmd_restore.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _, pid = await r.insert_trade_command(_phase_e_command("cmd-restore", "cid-restore"))
    rejected_at = now + timedelta(seconds=1)
    assert await r.advance_trade_command_lifecycle(
        public_id=pid,
        expected_status="dispatched",
        new_status="rejected",
        bus_time=rejected_at,
        session_id="s1",
        sequence_id=1,
        terminal_at=rejected_at,
        last_error="false absence",
    )
    restored_at = now + timedelta(seconds=2)
    assert await r.advance_trade_command_lifecycle(
        public_id=pid,
        expected_status="rejected",
        new_status="accepted",
        bus_time=restored_at,
        session_id="s1",
        sequence_id=1,
        acked_at=restored_at,
        exchange_order_id="ex-r",
        clear_terminal_at=True,
    )
    later = now + timedelta(seconds=5)
    active = await r.get_active_commands_for_exchange(exchange="kraken", as_of=later)
    row = next(cmd for cmd in active if cmd["public_id"] == pid)
    assert row["status"] == "accepted"
    assert row["terminal_at"] is None
    assert row["exchange_order_id"] == "ex-r"


@pytest.mark.asyncio
async def test_get_rejected_commands_with_later_live_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Resurrection candidates require live evidence AFTER the rejection.

    Given: three rejected commands — one with accepted evidence after its
        rejection event, one whose accepted evidence PRECEDES the
        rejection, one with fill evidence and no rejection event at all —
        plus a dispatched command,
    When: get_rejected_commands_with_later_live_evidence runs,
    Then: only the postdated-evidence and no-rejection-event rows return.
    """
    skip_resolution_admission(monkeypatch)
    db_path = tmp_path / "cmd_resurrect.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    old = datetime.now(UTC) - timedelta(seconds=600)
    await r.insert_trade_command(
        _phase_e_command("cmd-res", "cid-res", status="rejected", created_at=old)
    )
    await r.insert_venue_event(_phase_e_event("cid-res", "order_rejected", 1))
    await r.insert_venue_event(_phase_e_event("cid-res", "order_accepted", 2))
    await r.insert_trade_command(
        _phase_e_command(
            "cmd-stale", "cid-stale", status="rejected", created_at=old + timedelta(seconds=1)
        )
    )
    await r.insert_venue_event(_phase_e_event("cid-stale", "order_accepted", 3))
    await r.insert_venue_event(_phase_e_event("cid-stale", "order_rejected", 4))
    await r.insert_trade_command(
        _phase_e_command(
            "cmd-norej", "cid-norej", status="rejected", created_at=old + timedelta(seconds=2)
        )
    )
    await r.insert_venue_event(_phase_e_event("cid-norej", "fill_observed", 5))
    await r.insert_trade_command(_phase_e_command("cmd-live", "cid-live", created_at=old))
    rows = await r.get_rejected_commands_with_later_live_evidence("kraken")
    assert [row["client_order_id"] for row in rows] == ["cid-res", "cid-norej"]


@pytest.mark.asyncio
async def test_get_order_identity_for_client_order_id(tmp_path: Path) -> None:
    """The identity lookup returns the newest active row's identity and filled size.

    Given: an active orders row for the cid,
    When: get_order_identity_for_client_order_id runs,
    Then: (id, public_id, exchange_order_id, filled_size) returns; an unknown cid
        returns None.
    """
    db_path = tmp_path / "order_identity.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    async with r.session() as s:
        s.add(
            Symbol(
                native_symbol="BTC-USD",
                base="BTC",
                quote="USD",
                asset_type="crypto",
                created_at=now,
                timestamp=now,
                session_id="s1",
                sequence_id=1,
            )
        )
        await s.commit()
    spid = await resolve_symbol_public_id(r, "BTC-USD", as_of=now)
    assert spid is not None
    _iid, ipid = await r.ensure_instrument(
        symbol_public_id=spid, exchange="kraken", session_id="s1", sequence_id=2, timestamp=now
    )
    oid, opid = await r.insert_order(
        instrument_public_id=ipid,
        client_order_id="cid-ident",
        exchange_order_id="ex-ident",
        created_at=now,
        side="buy",
        order_type="limit",
        price=100.0,
        size=1.0,
        status="open",
        time_in_force=None,
        session_id="s1",
        sequence_id=3,
        timestamp=now,
        wallet_public_id="wallet-1",
    )
    identity = await r.get_order_identity_for_client_order_id("cid-ident", now)
    assert identity == (oid, opid, "ex-ident", 0.0, "open", None)
    assert await r.get_order_identity_for_client_order_id("cid-none", now) is None
    ahead = now + timedelta(hours=1)
    oid_ahead, opid_ahead = await r.insert_order(
        instrument_public_id=ipid,
        client_order_id="cid-ahead",
        exchange_order_id="ex-ahead",
        created_at=ahead,
        side="buy",
        order_type="limit",
        price=100.0,
        size=1.0,
        status="open",
        time_in_force=None,
        session_id="s1",
        sequence_id=4,
        timestamp=ahead,
        wallet_public_id="wallet-1",
    )
    oid_ahead_v2 = await r.update_order(
        order_id=oid_ahead,
        status="partially_filled",
        updated_at=ahead,
        session_id="s1",
        sequence_id=5,
        timestamp=ahead,
        filled_size=0.4,
        average_price=100.0,
    )
    assert await r.get_order_identity_for_client_order_id("cid-ahead", now) == (
        oid_ahead_v2,
        opid_ahead,
        "ex-ahead",
        0.4,
        "partially_filled",
        None,
    )

    async with r.session() as s:
        s.add(
            Symbol(
                native_symbol="ETH-USD",
                base="ETH",
                quote="USD",
                asset_type="crypto",
                created_at=now,
                timestamp=now,
                session_id="s1",
                sequence_id=6,
            )
        )
        await s.commit()
    eth_spid = await resolve_symbol_public_id(r, "ETH-USD", as_of=now)
    assert eth_spid is not None
    _eth_iid, eth_ipid = await r.ensure_instrument(
        symbol_public_id=eth_spid, exchange="kraken", session_id="s1", sequence_id=7, timestamp=now
    )
    target_oid, target_opid = await r.insert_order(
        instrument_public_id=ipid,
        client_order_id="cid-shared",
        exchange_order_id="   ",
        created_at=now,
        side="buy",
        order_type="limit",
        price=100.0,
        size=1.0,
        status="open",
        time_in_force=None,
        session_id="s1",
        sequence_id=8,
        timestamp=now,
        mode="live",
        wallet_public_id="wallet-1",
    )
    target_oid = await r.update_order(
        order_id=target_oid,
        status="canceled",
        updated_at=now,
        error="venue canceled",
        session_id="s1",
        sequence_id=12,
        timestamp=now,
    )
    later = now + timedelta(minutes=5)
    await r.insert_order(
        instrument_public_id=eth_ipid,
        client_order_id="cid-shared",
        exchange_order_id="   ",
        created_at=later,
        side="buy",
        order_type="limit",
        price=200.0,
        size=1.0,
        status="pending",
        time_in_force=None,
        session_id="s1",
        sequence_id=9,
        timestamp=later,
        mode="live",
        wallet_public_id="wallet-1",
    )
    await r.insert_order(
        instrument_public_id=ipid,
        client_order_id="cid-shared",
        exchange_order_id="   ",
        created_at=later + timedelta(minutes=1),
        side="buy",
        order_type="limit",
        price=100.0,
        size=1.0,
        status="pending",
        time_in_force=None,
        session_id="s1",
        sequence_id=10,
        timestamp=later + timedelta(minutes=1),
        mode="paper",
        wallet_public_id="wallet-1",
    )
    btc_scope = OrderIdentityScope(
        exchange="kraken", instrument="BTC-USD", mode="live", wallet_public_id="wallet-1"
    )
    assert await r.get_order_identity_for_client_order_id("cid-shared", now, scope=btc_scope) == (
        target_oid,
        target_opid,
        "   ",
        0.0,
        "canceled",
        "venue canceled",
    )
    other_wallet_scope = OrderIdentityScope(
        exchange="kraken", instrument="BTC-USD", mode="live", wallet_public_id="wallet-other"
    )
    assert (
        await r.get_order_identity_for_client_order_id("cid-shared", now, scope=other_wallet_scope)
        is None
    )
    assert await r.get_exchange_order_id_for_client_order_id("cid-shared", later) is None
    await r.update_order(
        order_id=target_oid,
        status="canceled",
        updated_at=later + timedelta(minutes=2),
        exchange_order_id="ex-usable",
        session_id="s1",
        sequence_id=11,
        timestamp=later + timedelta(minutes=2),
    )
    assert (
        await r.get_exchange_order_id_for_client_order_id(
            "cid-shared", later + timedelta(minutes=3)
        )
        == "ex-usable"
    )


@pytest.mark.asyncio
async def test_stop_command_round_trip_preserves_trigger_through_pipeline(
    tmp_path: Path,
) -> None:
    """The stop trigger survives insert, outbox read, and every SCD2 successor (#156).

    Given: a stop_limit command persisted with CORE vocabulary and a
        stop_price trigger,
    When: the row cycles through every SCD2 writer — the outbox revert
        (update_trade_command_status, created -> created), the bulk
        dispatch (created -> dispatched) and the lifecycle CAS
        (dispatched -> accepted) — with outbox reads in between,
    Then: order_type stays the CORE value, OrderRequestData validates
        (the pre-fix wire value failed pydantic and stranded the row
        CREATED), and stop_price is intact after EVERY transition — a
        missed successor constructor or row projection would NULL the
        trigger exactly on the publish path.
    """
    db_path = tmp_path / "cmd_stop_trip.db"
    r = SQLAlchemyRepository(f"sqlite+aiosqlite:///{db_path}")
    await r.create_all()
    now = datetime.now(UTC)
    _, cmd_pid = await r.insert_trade_command(
        {
            "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
            "command_type": "create",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "manual",
            "client_order_id": "cid-stop-1",
            "venue_client_id": "cid-stop-1",
            "side": "sell",
            "order_type": "stop_limit",
            "quantity": 0.25,
            "price": 47900.0,
            "stop_price": 48000.0,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-stop-1",
            "session_id": "s1",
            "sequence_id": 1,
            "timestamp": now,
        }
    )
    t0 = now + timedelta(milliseconds=500)
    reverted_id = await r.update_trade_command_status(
        public_id=cmd_pid,
        new_status="created",
        bus_time=t0,
        session_id="s1",
        sequence_id=2,
        last_error="publish failed",
        attempt_count=2,
    )
    assert reverted_id is not None
    undispatched = await r.get_undispatched_commands(as_of=t0, limit=10)
    assert len(undispatched) == 1
    outbox_row = undispatched[0]
    assert outbox_row["order_type"] == "stop_limit"
    assert outbox_row["stop_price"] == 48000.0
    request = order_request_from_command(outbox_row)
    assert request.order_type == "stop_limit"
    assert request.stop_price == 48000.0
    assert request.price == 47900.0
    t1 = now + timedelta(seconds=1)
    applied = await r.bulk_dispatch_trade_commands(
        [
            {
                "public_id": cmd_pid,
                "bus_time": t1,
                "session_id": "s1",
                "sequence_id": 3,
                "dispatched_at": t1,
                "attempt_count": 1,
            }
        ]
    )
    assert applied == 1
    active = await r.get_active_commands_for_shard("kraken.BTC-USD.live", t1)
    assert active[0]["status"] == "dispatched"
    assert active[0]["stop_price"] == 48000.0
    t2 = now + timedelta(seconds=2)
    advanced = await r.advance_trade_command_lifecycle(
        public_id=cmd_pid,
        expected_status="dispatched",
        new_status="accepted",
        bus_time=t2,
        session_id="s1",
        sequence_id=4,
        acked_at=t2,
        exchange_order_id="OID-1",
    )
    assert advanced is True
    active = await r.get_active_commands_for_shard("kraken.BTC-USD.live", t2)
    assert active[0]["status"] == "accepted"
    assert active[0]["stop_price"] == 48000.0
    assert active[0]["order_type"] == "stop_limit"


_GAP_WALLET = "00000000-0000-7000-8000-000000000001"


def _gap_venue_row(
    *,
    shard_key: str,
    client_order_id: str | None,
    fill_size: float,
    cum_fill_size: float,
    exec_id: str | None,
    trade_id: str | None,
    event_type: str = "fill_observed",
) -> VenueEventInsertRow:
    """Build a venue event insert row for gap-detection tests."""
    now = datetime(2024, 1, 1, tzinfo=UTC)
    return {
        "event_type": event_type,
        "shard_key": shard_key,
        "wallet_public_id": _GAP_WALLET,
        "exchange": "kraken",
        "instrument": "BTC-USD",
        "mode": "live",
        "received_at": now,
        "session_id": "s1",
        "sequence_id": 0,
        "timestamp": now,
        "client_order_id": client_order_id,
        "side": "buy",
        "status": "filled",
        "fill_price": 100.0,
        "fill_size": fill_size,
        "cum_fill_size": cum_fill_size,
        "exec_id": exec_id,
        "trade_id": trade_id,
        "liquidity_role": "taker",
    }


async def _insert_gap_order(r: SQLAlchemyRepository, inst_pid: str, client_order_id: str) -> str:
    """Insert an order for the gap-detection wallet and return its public id."""
    now = datetime(2024, 1, 1, tzinfo=UTC)
    _, opid = await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id=_GAP_WALLET,
        client_order_id=client_order_id,
        exchange_order_id=None,
        created_at=now,
        side="buy",
        order_type="limit",
        price=100.0,
        size=100.0,
        status="new",
        session_id="s1",
        sequence_id=0,
        timestamp=now,
    )
    return opid


async def _insert_gap_execution(
    r: SQLAlchemyRepository, order_public_id: str, size: float, exec_id: str
) -> None:
    """Insert a consumed execution row under an order."""
    now = datetime(2024, 1, 1, tzinfo=UTC)
    await r.insert_execution(
        order_public_id=order_public_id,
        wallet_public_id=_GAP_WALLET,
        timestamp=now,
        side="buy",
        status="filled",
        price=100.0,
        size=size,
        fee=0.0,
        fee_asset="USD",
        session_id="s1",
        sequence_id=0,
        exec_id=exec_id,
        trade_id=exec_id,
    )


@pytest.mark.asyncio
async def test_shard_has_fill_gap_false_on_absorption(tmp_path: Path) -> None:
    """Cum-absorption (recorded == consumed) is not a fill gap.

    Given: two recorded venue fills (10 + 5) whose quantity was consumed under a
        single execution row of size 15 (a later cumulative fill absorbing an
        earlier unpublished one), so the earlier venue row has no execution row,
    When: shard_has_fill_gap runs,
    Then: it returns False because recorded gross equals consumed gross.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime(2024, 1, 1, tzinfo=UTC)
    opid = await _insert_gap_order(r, inst_pid, "c-abs")
    await _insert_gap_execution(r, opid, 15.0, "eC")
    shard = "kraken.BTC-USD.live"
    await r.insert_venue_event(
        _gap_venue_row(
            shard_key=shard,
            client_order_id="c-abs",
            fill_size=10.0,
            cum_fill_size=10.0,
            exec_id="eB",
            trade_id="eB",
        )
    )
    await r.insert_venue_event(
        _gap_venue_row(
            shard_key=shard,
            client_order_id="c-abs",
            fill_size=5.0,
            cum_fill_size=15.0,
            exec_id="eC",
            trade_id="eC",
        )
    )
    assert await r.shard_has_fill_gap(shard, now) is False


@pytest.mark.asyncio
async def test_shard_has_fill_gap_true_when_recorded_exceeds_consumed(
    tmp_path: Path,
) -> None:
    """A recorded fill with no matching execution row is a gap.

    Given: a venue fill of size 10 recorded for an order that has NO execution
        row (its publish/execution-insert never completed),
    When: shard_has_fill_gap runs,
    Then: it returns True (recorded 10 > consumed 0).
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime(2024, 1, 1, tzinfo=UTC)
    await _insert_gap_order(r, inst_pid, "c-gap")
    shard = "kraken.BTC-USD.live"
    await r.insert_venue_event(
        _gap_venue_row(
            shard_key=shard,
            client_order_id="c-gap",
            fill_size=10.0,
            cum_fill_size=10.0,
            exec_id="eB",
            trade_id="eB",
        )
    )
    assert await r.shard_has_fill_gap(shard, now) is True


@pytest.mark.asyncio
async def test_shard_has_fill_gap_dedups_redelivered_rows(tmp_path: Path) -> None:
    """Redelivered duplicate venue rows do not inflate the recorded total.

    Given: the same fill (exec_id eB, size 10) recorded twice and one matching
        execution row of size 10,
    When: shard_has_fill_gap runs,
    Then: it returns False because the duplicate collapses by identity (a naive
        sum would read 20 > 10 and wrongly report a gap).
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime(2024, 1, 1, tzinfo=UTC)
    opid = await _insert_gap_order(r, inst_pid, "c-dup")
    await _insert_gap_execution(r, opid, 10.0, "eB")
    shard = "kraken.BTC-USD.live"
    for _ in range(2):
        await r.insert_venue_event(
            _gap_venue_row(
                shard_key=shard,
                client_order_id="c-dup",
                fill_size=10.0,
                cum_fill_size=10.0,
                exec_id="eB",
                trade_id="eB",
            )
        )
    assert await r.shard_has_fill_gap(shard, now) is False


@pytest.mark.asyncio
async def test_shard_has_fill_gap_same_exec_id_across_wallets_not_collapsed(
    tmp_path: Path,
) -> None:
    """Suffix-twin fills sharing a venue exec_id both count as recorded.

    Given: two fills with the SAME exec_id on one shard string but
        DIFFERENT full wallets (venue execution ids are only unique per
        venue account), and one consumed execution matching the sampled
        wallet's fill,
    When: shard_has_fill_gap runs,
    Then: it returns True — the identity dedup is wallet-scoped, so the
        twin wallet's unconsumed quantity is not collapsed away (a
        wallet-blind MAX would read 10 == 10 and hide the dropped fill).
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime(2024, 1, 1, tzinfo=UTC)
    opid = await _insert_gap_order(r, inst_pid, "c-twin")
    await _insert_gap_execution(r, opid, 10.0, "eT")
    shard = "kraken.BTC-USD.live"
    await r.insert_venue_event(
        _gap_venue_row(
            shard_key=shard,
            client_order_id="c-twin",
            fill_size=10.0,
            cum_fill_size=10.0,
            exec_id="eT",
            trade_id="eT",
        )
    )
    twin_row = dict(
        _gap_venue_row(
            shard_key=shard,
            client_order_id="c-twin",
            fill_size=10.0,
            cum_fill_size=10.0,
            exec_id="eT",
            trade_id="eT",
        )
    )
    twin_row["wallet_public_id"] = "00000000-0000-7000-8000-000000000002"
    await r.insert_venue_event(cast(VenueEventInsertRow, twin_row))
    assert await r.shard_has_fill_gap(shard, now) is True


@pytest.mark.asyncio
async def test_shard_has_fill_gap_unresolved_client_order_id_counts_zero(
    tmp_path: Path,
) -> None:
    """A fill whose client order id resolves to no order counts as consumed zero.

    Given: a venue fill for a client_order_id with no matching orders row,
    When: shard_has_fill_gap runs,
    Then: it returns True (the unresolved order contributes consumed 0).
    """
    r, _, _ = await _seed_full_repo(tmp_path)
    now = datetime(2024, 1, 1, tzinfo=UTC)
    shard = "kraken.BTC-USD.live"
    await r.insert_venue_event(
        _gap_venue_row(
            shard_key=shard,
            client_order_id="c-orphan",
            fill_size=10.0,
            cum_fill_size=10.0,
            exec_id="eX",
            trade_id="eX",
        )
    )
    assert await r.shard_has_fill_gap(shard, now) is True


def test_venue_event_fill_identity_casts_all_operands_to_text_on_postgresql() -> None:
    """The fill dedup identity is type-unified for the PostgreSQL backend.

    Given: the venue-event fill dedup identity expression,
    When: it is compiled with the PostgreSQL dialect,
    Then: it is one COALESCE whose identifiers are cast to TEXT and whose
        public UUID fallback passes through the strict canonical CASE.
    """
    sql = str(venue_event_fill_identity().compile(dialect=postgresql.dialect()))
    assert sql.lower().startswith("coalesce(")
    assert sql.count("CAST(venue_events.exec_id AS TEXT)") == 1
    assert sql.count("CAST(venue_events.trade_id AS TEXT)") == 1
    assert sql.count("CAST(venue_events.public_id AS TEXT)") >= 1
    assert "CASE WHEN" in sql
    assert "replace(" in sql


@pytest.mark.asyncio
async def test_shard_has_fill_gap_emits_text_cast_identity_grouping(tmp_path: Path) -> None:
    """The gap query itself groups by the cast-unified fill identity.

    Given: a shard with one recorded venue fill and a statement-capture hook
        on the repository engine,
    When: shard_has_fill_gap executes,
    Then: every emitted venue-event GROUP BY statement groups by the COALESCE
        of the three identity columns each CAST AS TEXT — pinning that the
        method routes through venue_event_fill_identity, since the un-cast
        column mix raises DatatypeMismatchError (42804) on PostgreSQL.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime(2024, 1, 1, tzinfo=UTC)
    await _insert_gap_order(r, inst_pid, "c-cast")
    shard = "kraken.BTC-USD.live"
    await r.insert_venue_event(
        _gap_venue_row(
            shard_key=shard,
            client_order_id="c-cast",
            fill_size=10.0,
            cum_fill_size=10.0,
            exec_id="eB",
            trade_id="eB",
        )
    )
    captured: list[str] = []

    def _capture(
        conn: object,
        cursor: object,
        statement: str,
        parameters: object,
        context: object,
        executemany: bool,
    ) -> None:
        """Record every SQL statement the engine emits during the gap check.

        Args:
            conn: DBAPI connection (unused).
            cursor: DBAPI cursor (unused).
            statement: The SQL string about to execute.
            parameters: Bound parameters (unused).
            context: Execution context (unused).
            executemany: Whether this is an executemany call (unused).
        """
        captured.append(statement)

    _sa_event.listen(r.engine.sync_engine, "before_cursor_execute", _capture)
    try:
        assert await r.shard_has_fill_gap(shard, now) is True
    finally:
        _sa_event.remove(r.engine.sync_engine, "before_cursor_execute", _capture)
    grouped = [s for s in captured if "GROUP BY" in s and "venue_events" in s]
    assert grouped
    assert all(
        s.count("CAST(") >= 3 and s.count("AS TEXT)") >= 3 and "coalesce" in s.lower()
        for s in grouped
    )


@pytest.mark.asyncio
async def test_get_shard_keys_with_fills_distinct(tmp_path: Path) -> None:
    """Distinct shard keys bearing fill_observed events are returned.

    Given: fill_observed events on shards A and B and a non-fill event on C,
    When: get_shard_keys_with_fills runs,
    Then: it returns exactly {A, B} (C has no fill_observed event).
    """
    r, _, _ = await _seed_full_repo(tmp_path)
    await r.insert_venue_event(
        _gap_venue_row(
            shard_key="shardA",
            client_order_id="c-a",
            fill_size=1.0,
            cum_fill_size=1.0,
            exec_id="a1",
            trade_id="a1",
        )
    )
    await r.insert_venue_event(
        _gap_venue_row(
            shard_key="shardB",
            client_order_id="c-b",
            fill_size=1.0,
            cum_fill_size=1.0,
            exec_id="b1",
            trade_id="b1",
        )
    )
    await r.insert_venue_event(
        _gap_venue_row(
            shard_key="shardC",
            client_order_id="c-c",
            fill_size=1.0,
            cum_fill_size=1.0,
            exec_id="c1",
            trade_id="c1",
            event_type="order_accepted",
        )
    )
    result = await r.get_shard_keys_with_fills()
    assert set(result) == {"shardA", "shardB"}


@pytest.mark.asyncio
async def test_shard_has_accruals_true_false(tmp_path: Path) -> None:
    """Accruals are detected per (wallet, exchange, mode).

    Given: one funding accrual for wallet W on kraken/live,
    When: shard_has_accruals is queried,
    Then: True for the matching scope and False for a different mode or wallet.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime(2024, 1, 1, tzinfo=UTC)
    accrual: AccrualLedgerInsertRow = {
        "instrument_public_id": inst_pid,
        "mode": "live",
        "accrual_type": "funding",
        "accrued_at": now,
        "amount": -1.5,
        "amount_asset": "USD",
        "rate": 0.0001,
        "notional": 15000.0,
        "position_quantity_at_accrual": 0.3,
        "exchange": "kraken",
        "session_id": "s1",
        "sequence_id": 0,
        "timestamp": now,
        "wallet_public_id": "W",
    }
    await r.insert_accrual(accrual)
    assert await r.shard_has_accruals("W", "kraken", "live", now) is True
    assert await r.shard_has_accruals("W", "kraken", "paper", now) is False
    assert await r.shard_has_accruals("OTHER", "kraken", "live", now) is False


@pytest.mark.asyncio
async def test_shard_has_fill_gap_no_fills_returns_false(tmp_path: Path) -> None:
    """A shard with no fill_observed events has no gap.

    Given: a shard key with no recorded fills,
    When: shard_has_fill_gap runs,
    Then: it returns False (the scope lookup finds nothing).
    """
    r, _, _ = await _seed_full_repo(tmp_path)
    assert (
        await r.shard_has_fill_gap("kraken.BTC-USD.live", datetime(2024, 1, 1, tzinfo=UTC)) is False
    )


@pytest.mark.asyncio
async def test_shard_has_fill_gap_foreign_mode_not_consumed(tmp_path: Path) -> None:
    """Consumed is scoped to the shard's mode, not bare client_order_id.

    Given: a live shard with a recorded fill of size 10 and no live execution,
        and a same-id order in PAPER mode (allowed by the (instrument, mode,
        client_order_id) uniqueness) that has an execution of 10,
    When: shard_has_fill_gap runs for the live shard,
    Then: it still reports a gap because the paper execution is out of scope
        (without mode scoping the paper fill would mask the live gap).
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime(2024, 1, 1, tzinfo=UTC)
    _, paper_opid = await r.insert_order(
        instrument_public_id=inst_pid,
        wallet_public_id=_GAP_WALLET,
        mode="paper",
        client_order_id="c-shared",
        exchange_order_id=None,
        created_at=now,
        side="buy",
        order_type="limit",
        price=100.0,
        size=100.0,
        status="new",
        session_id="s1",
        sequence_id=0,
        timestamp=now,
    )
    await r.insert_execution(
        order_public_id=paper_opid,
        wallet_public_id=_GAP_WALLET,
        timestamp=now,
        side="buy",
        status="filled",
        price=100.0,
        size=10.0,
        fee=0.0,
        fee_asset="USD",
        session_id="s1",
        sequence_id=0,
        exec_id="ep",
        trade_id="ep",
    )
    await _insert_gap_order(r, inst_pid, "c-shared")
    shard = "kraken.BTC-USD.live"
    await r.insert_venue_event(
        _gap_venue_row(
            shard_key=shard,
            client_order_id="c-shared",
            fill_size=10.0,
            cum_fill_size=10.0,
            exec_id="eB",
            trade_id="eB",
        )
    )
    assert await r.shard_has_fill_gap(shard, now) is True


@pytest.mark.asyncio
async def test_get_position_cycle_statuses_by_public_ids(tmp_path: Path) -> None:
    """Batch cycle-status lookup returns active status per id; missing ids omitted.

    Given: an open cycle and a closed cycle persisted on distinct shards,
    When: get_position_cycle_statuses_by_public_ids is queried for both plus a
        non-existent id,
    Then: it returns the two statuses and omits the non-existent id.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime(2024, 1, 1, tzinfo=UTC)
    _, open_pid = await r.insert_position_cycle(
        _make_cycle_row(
            instrument_public_id=inst_pid,
            shard_key="kraken.BTC-USD.live.s1",
            status="open",
            opened_at=now,
            timestamp=now,
            sequence_id=1,
        )
    )
    _, closed_pid = await r.insert_position_cycle(
        _make_cycle_row(
            instrument_public_id=inst_pid,
            shard_key="kraken.BTC-USD.live.s2",
            status="closed",
            opened_at=now,
            timestamp=now,
            sequence_id=2,
        )
    )
    result = await r.get_position_cycle_statuses_by_public_ids(
        [open_pid, closed_pid, "nonexistent"], as_of=now
    )
    assert result == {open_pid: "open", closed_pid: "closed"}


@pytest.mark.asyncio
async def test_get_position_cycle_statuses_empty_returns_empty(tmp_path: Path) -> None:
    """An empty id list short-circuits to an empty mapping.

    Given: a seeded repository,
    When: get_position_cycle_statuses_by_public_ids is called with no ids,
    Then: it returns an empty dict.
    """
    r, _, _ = await _seed_full_repo(tmp_path)
    result = await r.get_position_cycle_statuses_by_public_ids(
        [], as_of=datetime(2024, 1, 1, tzinfo=UTC)
    )
    assert result == {}


@pytest.mark.asyncio
async def test_get_position_cycle_statuses_chunks_merge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Results merge correctly across IN-list chunks.

    Given: a chunk size of 1 and two open cycles on distinct shards,
    When: get_position_cycle_statuses_by_public_ids resolves both ids,
    Then: both appear in the merged result (the chunking loop iterates twice).
    """
    monkeypatch.setattr("snapper.data.repository._POSITION_CYCLE_LOOKUP_CHUNK_SIZE", 1)
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime(2024, 1, 1, tzinfo=UTC)
    _, pid_a = await r.insert_position_cycle(
        _make_cycle_row(
            instrument_public_id=inst_pid,
            shard_key="kraken.BTC-USD.live.a",
            status="open",
            opened_at=now,
            timestamp=now,
            sequence_id=1,
        )
    )
    _, pid_b = await r.insert_position_cycle(
        _make_cycle_row(
            instrument_public_id=inst_pid,
            shard_key="kraken.BTC-USD.live.b",
            status="open",
            opened_at=now,
            timestamp=now,
            sequence_id=2,
        )
    )
    result = await r.get_position_cycle_statuses_by_public_ids([pid_a, pid_b], as_of=now)
    assert result == {pid_a: "open", pid_b: "open"}


@pytest.mark.asyncio
async def test_upsert_candles_persists_and_returns_provenance(tmp_path: Path) -> None:
    """upsert_candles persists source/complete and get_candles returns them.

    Given: a synthesized higher-TF candle (source='synthesized', complete=False),
    When: it is upserted and then read back via get_candles,
    Then: the returned row carries the same provenance.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime(2026, 1, 1, tzinfo=UTC)
    inserted = await r.upsert_candles(
        [
            {
                "instrument_public_id": inst_pid,
                "open_at": now,
                "timestamp": now,
                "timeframe": "5m",
                "open": 1.0,
                "high": 2.0,
                "low": 0.5,
                "close": 1.5,
                "volume": 10.0,
                "vwap": 1.2,
                "trades": 5,
                "source": "synthesized",
                "complete": False,
                "session_id": "s1",
                "sequence_id": 1,
            }
        ]
    )
    assert inserted == 1
    rows = await r.get_candles("BTC-USD", "5m", now, now, exchange="kraken", as_of=now)
    assert len(rows) == 1
    assert rows[0]["source"] == "synthesized"
    assert rows[0]["complete"] is False


@pytest.mark.asyncio
async def test_get_order_by_command_public_id_scopes_by_mode(tmp_path: Path) -> None:
    """A cid collision across modes never resolves the wrong order.

    Given: a PAPER command and a LIVE orders row sharing a
        ``client_order_id``,
    When: ``get_order_by_command_public_id`` runs,
    Then: the lookup returns None — mode is part of the join scope.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    _, cmd_pid = await r.insert_trade_command(
        {
            "command_type": "submit",
            "shard_key": "paper.BTC-USD.paper",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "paper",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-501",
            "venue_client_id": "cid-501",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-501",
            "session_id": "s-test",
            "sequence_id": 500,
            "timestamp": now,
            "wallet_public_id": _TEST_WALLET_A,
        }
    )
    await _insert_order_with_status(r, inst_pid=inst_pid, status="open", seq=501, now=now)
    found = await r.get_order_by_command_public_id(cmd_pid, as_of=datetime.now(UTC))
    assert found is None


@pytest.mark.asyncio
async def test_get_order_by_command_public_id_survives_symbol_rename(tmp_path: Path) -> None:
    """The lookup survives a symbol rename (identity, not spelling).

    Given: a resolvable command/order pair whose SYMBOL row is then
        SCD2-renamed to a new native spelling,
    When: ``get_order_by_command_public_id`` runs after the rename,
    Then: the order still resolves — the join never compares the
        current symbol spelling to the command's frozen instrument
        string.
    """
    r, sym_pid, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime.now(UTC)
    _, cmd_pid = await r.insert_trade_command(
        {
            "command_type": "submit",
            "shard_key": "kraken.BTC-USD.live",
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "mode": "live",
            "strategy_id": "engine-buy",
            "client_order_id": "cid-601",
            "venue_client_id": "cid-601",
            "side": "buy",
            "order_type": "market",
            "quantity": 0.5,
            "price": None,
            "status": "created",
            "created_at": now,
            "correlation_id": "corr-601",
            "session_id": "s-test",
            "sequence_id": 600,
            "timestamp": now,
            "wallet_public_id": _TEST_WALLET_A,
        }
    )
    await _insert_order_with_status(r, inst_pid=inst_pid, status="open", seq=601, now=now)
    rename_at = now + timedelta(seconds=1)
    async with r.session() as s:
        await s.execute(
            sqlalchemy_update(Symbol)
            .where(Symbol.public_id == sym_pid, Symbol.known_to == KNOWN_TO_MAX)
            .values(known_to=rename_at)
        )
        s.add(
            Symbol(
                public_id=sym_pid,
                native_symbol="XBT-USD",
                base="XBT",
                quote="USD",
                asset_type="crypto",
                created_at=now,
                timestamp=rename_at,
                session_id="s-test",
                sequence_id=602,
            )
        )
        await s.commit()
    found = await r.get_order_by_command_public_id(cmd_pid, as_of=rename_at + timedelta(seconds=1))
    assert found is not None
    assert found["instrument"] == "XBT-USD"


@pytest.mark.asyncio
async def test_upsert_candles_round_trips_price_basis(tmp_path: Path) -> None:
    """Verify the price-basis label survives a real persist and read back.

    Given: Two candles — one tagged ``quote_mid`` and one omitting the key,
    When: They are upserted and read back from the candles table,
    Then: The tagged row carries its label and the untagged row is NULL, which
        is the F6-honest encoding of a bar written before the convention was
        named. No history is rewritten to give it a value.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    ts = datetime(2024, 1, 1, tzinfo=UTC)
    labelled: CandleUpsertRow = {
        "instrument_public_id": inst_pid,
        "open_at": ts,
        "timestamp": ts,
        "timeframe": "1m",
        "open": 4.3132,
        "high": 4.3145,
        "low": 4.3121,
        "close": 4.3138,
        "volume": 0.0,
        "vwap": 4.3134,
        "trades": 0,
        "source": "calculated",
        "session_id": "s1",
        "sequence_id": 10,
        "price_basis": "quote_mid",
    }
    unlabelled: CandleUpsertRow = {
        "instrument_public_id": inst_pid,
        "open_at": ts + timedelta(minutes=1),
        "timestamp": ts + timedelta(minutes=1),
        "timeframe": "1m",
        "open": 4.3132,
        "high": 4.3145,
        "low": 4.3121,
        "close": 4.3138,
        "volume": 0.0,
        "vwap": 4.3134,
        "trades": 0,
        "source": "calculated",
        "session_id": "s1",
        "sequence_id": 11,
    }
    assert await r.upsert_candles([labelled, unlabelled]) == 2
    async with r.session() as s:
        stored = (await s.execute(_sa_select(Candle).order_by(Candle.open_at))).scalars().all()
    assert [row.price_basis for row in stored] == ["quote_mid", None]


_KEY_OWNER = "0194f000-0000-7000-8000-00000000a001"
_KEY_OTHER = "0194f000-0000-7000-8000-00000000b002"


async def _insert_keyed_plan(
    r: SQLAlchemyRepository, *, creator: str | None, key: str | None, seq: int, at: datetime
) -> str:
    """Insert a manual plan with an optional creator and key; return its public ID."""
    _, pid = await r.insert_execution_plan(
        {
            "plan_type": "manual_once",
            "created_by_user_id": creator,
            "created_via": "ui",
            "instrument_public_id": "inst-keys",
            "exchange": "kraken",
            "mode": "live",
            "shard_key": "kraken:KEYS:live",
            "wallet_public_id": _TEST_WALLET_A,
            "total_quantity": 1.0,
            "side": "buy",
            "params": {},
            "status": "active",
            "created_at": at,
            "session_id": "s1",
            "sequence_id": seq,
            "timestamp": at,
            "idempotency_key": key,
        }
    )
    return pid


class _CommandShape(NamedTuple):
    """Routing fields of a seeded trade command; defaults match the seeded order."""

    command_type: str = "create"
    mode: str = "live"
    exchange: str = "kraken"
    wallet_public_id: str = _TEST_WALLET_A


async def _insert_create_command(
    r: SQLAlchemyRepository,
    *,
    client_order_id: str,
    plan_public_id: str,
    at: datetime,
    shape: _CommandShape = _CommandShape(),
) -> None:
    """Insert a trade command that links an order's client ID to a plan."""
    command_type, mode, exchange, wallet_public_id = shape
    async with r.session() as s:
        s.add(
            TradeCommand(
                timestamp=at,
                known_to=KNOWN_TO_MAX,
                session_id="s1",
                sequence_id=1,
                command_type=command_type,
                shard_key=f"{exchange}:KEYS:{mode}",
                wallet_public_id=wallet_public_id,
                operator_public_id=None,
                user_public_id=_KEY_OWNER,
                exchange=exchange,
                instrument="BTC/USD",
                mode=mode,
                strategy_id="manual",
                client_order_id=client_order_id,
                venue_client_id=client_order_id,
                side="buy",
                order_type="limit",
                quantity=1.0,
                price=50000.0,
                status="dispatched",
                created_at=at,
                correlation_id=f"corr-{client_order_id}",
                plan_public_id=plan_public_id,
            )
        )
        await s.commit()


@pytest.mark.asyncio
async def test_get_owned_idempotency_keys_resolves_through_the_create_command(
    tmp_path: Path,
) -> None:
    """Only orders whose plan the caller created, and that has a key, get one (#533).

    The executor never stamps ``orders.plan_public_id``, so each order is
    linked to its plan only through its ``create`` command.

    Given: Six executor-style orders (no ``plan_public_id``), each with a
        create command: on the owner's keyed plan; on another user's keyed
        plan; on the owner's unkeyed plan; on a creatorless keyed plan; on
        the owner's keyed plan whose version is closed; and one whose
        command sits on a different wallet,
    When: ``get_owned_idempotency_keys`` is called for the owner with every
        order, and separately with no orders,
    Then: Only the first order maps to its key, and no orders returns {}.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    at = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
    plans = {
        "own": await _insert_keyed_plan(r, creator=_KEY_OWNER, key="key-own", seq=1, at=at),
        "other": await _insert_keyed_plan(r, creator=_KEY_OTHER, key="key-other", seq=2, at=at),
        "unkeyed": await _insert_keyed_plan(r, creator=_KEY_OWNER, key=None, seq=3, at=at),
        "nocreator": await _insert_keyed_plan(r, creator=None, key="key-none", seq=4, at=at),
        "closed": await _insert_keyed_plan(r, creator=_KEY_OWNER, key="key-closed", seq=5, at=at),
    }
    async with r.session() as s:
        await s.execute(
            sqlalchemy_update(ExecutionPlan)
            .where(ExecutionPlan.public_id == plans["closed"])
            .values(known_to=at + timedelta(milliseconds=500))
        )
        await s.commit()
    orders: dict[str, str] = {}
    for seq, name in enumerate([*plans, "foreign"], start=40):
        orders[name] = await _insert_order_with_status(
            r, inst_pid=inst_pid, status="open", seq=seq, now=at
        )
        await _insert_create_command(
            r,
            client_order_id=f"cid-{seq}",
            plan_public_id=plans.get(name, plans["own"]),
            at=at,
            shape=_CommandShape(
                wallet_public_id=_TEST_WALLET_B if name == "foreign" else _TEST_WALLET_A
            ),
        )
    as_of = at + timedelta(seconds=1)

    keys = await r.get_owned_idempotency_keys([*orders.values(), orders["own"]], _KEY_OWNER, as_of)

    assert keys == {orders["own"]: "key-own"}
    assert await r.get_owned_idempotency_keys([], _KEY_OWNER, as_of) == {}


@pytest.mark.asyncio
async def test_get_owned_idempotency_keys_takes_the_newest_matching_create_command(
    tmp_path: Path,
) -> None:
    """Only a live create on the order's exchange links it, and the newest wins.

    Given: One live kraken order, and on its client order ID: an older and a
        newer live kraken ``create`` (different keyed plans), plus a paper
        create, a create on another exchange, a cancel and a replace, each
        newer still and on its own keyed plan of the same owner,
    When: ``get_owned_idempotency_keys`` resolves the order,
    Then: It returns the newer live kraken create's key, so dropping the
        mode, exchange or command-type match, or preferring the oldest row,
        fails.
    """
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    at = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
    order = await _insert_order_with_status(r, inst_pid=inst_pid, status="open", seq=60, now=at)
    decoys = [
        ("old", "create", "live", "kraken"),
        ("new", "create", "live", "kraken"),
        ("paper", "create", "paper", "kraken"),
        ("venue", "create", "live", "binance"),
        ("cancel", "cancel", "live", "kraken"),
        ("replace", "replace", "live", "kraken"),
    ]
    for offset, (name, command_type, mode, exchange) in enumerate(decoys):
        plan = await _insert_keyed_plan(
            r, creator=_KEY_OWNER, key=f"key-{name}", seq=70 + offset, at=at
        )
        await _insert_create_command(
            r,
            client_order_id="cid-60",
            plan_public_id=plan,
            at=at + timedelta(milliseconds=offset),
            shape=_CommandShape(command_type=command_type, mode=mode, exchange=exchange),
        )

    keys = await r.get_owned_idempotency_keys([order], _KEY_OWNER, at + timedelta(seconds=1))

    assert keys == {order: "key-new"}


@pytest.mark.asyncio
async def test_get_position_cycle_scopes_by_public_ids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Batch scope lookup returns each current cycle's status, wallet and operator.

    Given: an open and a closed cycle, a chunk size of 1, and a duplicate and
        an unknown id in the request,
    When: get_position_cycle_scopes_by_public_ids resolves them, and is also
        called with no ids,
    Then: both cycles come back with their stored scope across two chunks,
        the unknown id is omitted, no ids returns {}, and a read before the
        version's timestamp sees nothing, as ``where_active`` requires.
    """
    monkeypatch.setattr("snapper.data.repository._POSITION_CYCLE_LOOKUP_CHUNK_SIZE", 1)
    r, _, inst_pid = await _seed_full_repo(tmp_path)
    now = datetime(2024, 1, 1, tzinfo=UTC)
    pids: dict[str, str] = {}
    for seq, cycle_status in enumerate(("open", "closed"), start=1):
        _, pids[cycle_status] = await r.insert_position_cycle(
            _make_cycle_row(
                instrument_public_id=inst_pid,
                shard_key=f"kraken.BTC-USD.live.scope{seq}",
                status=cycle_status,
                opened_at=now,
                timestamp=now,
                sequence_id=seq,
            )
        )
    stored = await r.get_position_cycle_by_public_id(pids["open"], as_of=now)
    assert stored is not None

    result = await r.get_position_cycle_scopes_by_public_ids(
        [pids["open"], pids["closed"], pids["open"], "nonexistent"], now
    )

    assert set(result) == {pids["open"], pids["closed"]}
    assert result[pids["open"]] == {
        "status": "open",
        "wallet_public_id": stored["wallet_public_id"],
        "operator_public_id": stored["operator_public_id"],
    }
    assert result[pids["closed"]]["status"] == "closed"
    assert await r.get_position_cycle_scopes_by_public_ids([], now) == {}
    before = await r.get_position_cycle_scopes_by_public_ids(
        [pids["open"]], now - timedelta(seconds=1)
    )
    assert before == {}
