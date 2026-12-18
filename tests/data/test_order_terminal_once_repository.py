"""Repository tests for the record-once order terminal and the venue end time (item G)."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import PropertyMock
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.data.models import VenueEvent
from snapper.data.order_resolution_store import GuardKey
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueEventInsertRow

_WALLET = "00000000-0000-7000-8000-000000000001"
_SESSION = "00000000-0000-7000-8000-0000000000a1"
_NOW = datetime(2026, 11, 11, 12, 0, tzinfo=UTC)


def _event(
    *,
    event_type: str = "order_terminal",
    client_order_id: str | None = "cid-1",
    status: str | None = "canceled",
    received_at: datetime = _NOW,
    sequence_id: int = 1,
) -> VenueEventInsertRow:
    """Build one complete venue event row.

    Args:
        event_type: Venue event type.
        client_order_id: Order the event belongs to.
        status: Event status as the executor writes it.
        received_at: Observation time.
        sequence_id: Provenance sequence of the row.

    Returns:
        The insert row.
    """
    return VenueEventInsertRow(
        event_type=event_type,
        shard_key="kraken.BTC-USD.live",
        exchange="kraken",
        instrument="BTC-USD",
        mode="live",
        received_at=received_at,
        session_id=_SESSION,
        sequence_id=sequence_id,
        timestamp=received_at,
        client_order_id=client_order_id,
        exchange_order_id="ex-1",
        status=status,
        wallet_public_id=_WALLET,
        liquidity_role="unknown",
    )


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an empty SQLite repository owned by one test."""
    created = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'terminals.db'}")
    await created.create_all()
    try:
        yield created
    finally:
        await created.engine.dispose()


async def _terminal_count(repository: SQLAlchemyRepository, client_order_id: str = "cid-1") -> int:
    """Count the stored order_terminal rows of one order.

    Args:
        repository: Repository to read.
        client_order_id: Order whose terminals are counted.

    Returns:
        The number of order_terminal rows.
    """
    async with repository.session() as s:
        result = await s.execute(
            sa.select(sa.func.count())
            .select_from(VenueEvent)
            .where(
                VenueEvent.client_order_id == client_order_id,
                VenueEvent.event_type == "order_terminal",
            )
        )
        return int(result.scalar_one())


@pytest.mark.asyncio
async def test_second_call_finds_the_recorded_terminal(repository: SQLAlchemyRepository) -> None:
    """Record an order's terminal once, whoever calls again.

    Given: an order without a terminal row,
    When: the record-once insert runs twice for it,
    Then: the first call inserts, the second finds the row, and one row exists.
    """
    first = await repository.insert_order_terminal_once(_event())
    second = await repository.insert_order_terminal_once(_event(sequence_id=2))

    assert (first, second) == (True, False)
    assert await _terminal_count(repository) == 1


@pytest.mark.asyncio
async def test_terminal_quantity_increases_without_repeating_terminal(
    repository: SQLAlchemyRepository,
) -> None:
    """Retain the highest cumulative across REST, stream and retry.

    Given: REST recorded a terminal without fill information,
    When: The stream reports successively higher quantities and retries,
    Then: Recovery sees each distinct quantity once, also a lower one that must hold the
        order guard, and the original terminal remains unique.
    """
    assert await repository.insert_order_terminal_once(_event())
    for sequence, amount in enumerate((0.25, 0.5, 0.5, 0.3, None), start=2):
        observation = _event(sequence_id=sequence)
        observation["cum_fill_size"] = amount
        assert not await repository.insert_order_terminal_once(observation)
    events = await repository.get_order_lifecycle_events(["cid-1"])
    assert [(row["event_type"], row["cum_fill_size"]) for row in events] == [
        ("order_terminal", None),
        ("order_terminal_quantity", 0.25),
        ("order_terminal_quantity", 0.5),
        ("order_terminal_quantity", 0.3),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("first_id", "later_id"), [("", "ex-1"), ("ex-1", ""), (None, "ex-1"), ("ex-1", None)]
)
async def test_terminal_quantity_preserves_known_exchange_order_id(
    repository: SQLAlchemyRepository, first_id: str | None, later_id: str | None
) -> None:
    """Keep the higher quantity visible to recovery in either arrival order.

    Given: Only the stream knows the venue order ID,
    When: REST and the stream report increasing fills for one client order,
    Then: The higher quantity carries the known ID and raises no warning.
    """
    first = _event()
    first["exchange_order_id"] = first_id
    first["cum_fill_size"] = 0.25
    later = _event(sequence_id=2)
    later["exchange_order_id"] = later_id
    later["cum_fill_size"] = 0.5
    assert await repository.insert_order_terminal_once(first)
    with patch("snapper.data.repository.logger.warning") as warning:
        assert not await repository.insert_order_terminal_once(later)
    warning.assert_not_called()
    events = await repository.get_order_lifecycle_events(["cid-1"])
    assert [
        (row["event_type"], row["exchange_order_id"], row["cum_fill_size"]) for row in events
    ] == [
        ("order_terminal", first_id, 0.25),
        ("order_terminal_quantity", "ex-1", 0.5),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("conflict", ["exchange_order_id", "shard_key", "instrument"])
async def test_terminal_quantity_warns_for_conflicting_reports(
    repository: SQLAlchemyRepository, conflict: str
) -> None:
    """Refuse conflicting venue or ownership evidence.

    Given: A terminal with a known venue ID and cumulative fill,
    When: A conflicting source reports a lower and then a higher fill,
    Then: Neither is stored and each refusal emits a warning.
    """
    first = _event()
    first["cum_fill_size"] = 0.25
    assert await repository.insert_order_terminal_once(first)
    foreign = _event(sequence_id=2)
    foreign["exchange_order_id"] = "other" if conflict == "exchange_order_id" else ""
    if conflict == "shard_key":
        foreign["shard_key"] = "other"
    if conflict == "instrument":
        foreign["instrument"] = "ETH-USD"
    with patch("snapper.data.repository.logger.warning") as warning:
        foreign["cum_fill_size"] = 0.1
        assert not await repository.insert_order_terminal_once(foreign)
        warning.assert_called_once()
        foreign["cum_fill_size"] = 0.5
        assert not await repository.insert_order_terminal_once(foreign)
    assert warning.call_count == 2
    assert "cid-1" in warning.call_args.args
    assert conflict in warning.call_args.args
    events = await repository.get_order_lifecycle_events(["cid-1"])
    assert [row["cum_fill_size"] for row in events] == [0.25]


@pytest.mark.asyncio
@pytest.mark.parametrize("amount", [-0.1, float("inf"), float("nan")])
async def test_terminal_quantity_refuses_an_impossible_amount(
    repository: SQLAlchemyRepository, amount: float
) -> None:
    """Keep an amount no order can have out of the evidence.

    Given: A terminal with a cumulative fill,
    When: A later report carries a negative or non-finite cumulative,
    Then: It is not stored and the refusal emits one warning.
    """
    first = _event()
    first["cum_fill_size"] = 0.25
    assert await repository.insert_order_terminal_once(first)
    later = _event(sequence_id=2)
    later["cum_fill_size"] = amount
    with patch("snapper.data.repository.logger.warning") as warning:
        assert not await repository.insert_order_terminal_once(later)
    warning.assert_called_once()
    events = await repository.get_order_lifecycle_events(["cid-1"])
    assert [row["cum_fill_size"] for row in events] == [0.25]


@pytest.mark.asyncio
async def test_paper_terminal_quantity_is_stored_without_touching_guards(
    repository: SQLAlchemyRepository,
) -> None:
    """Order guards belong to live orders only.

    Given: A paper order with a recorded terminal,
    When: A later report raises its cumulative fill,
    Then: The quantity is stored and no guard is looked up or reopened.
    """
    first = _event()
    first["mode"] = "paper"
    first["cum_fill_size"] = 0.25
    later = _event(sequence_id=2)
    later["mode"] = "paper"
    later["cum_fill_size"] = 0.5
    with patch("snapper.data.repository.reopen_released_guard", AsyncMock()) as reopen:
        assert await repository.insert_order_terminal_once(first)
        assert not await repository.insert_order_terminal_once(later)
    reopen.assert_not_called()
    events = await repository.get_order_lifecycle_events(["cid-1"])
    assert [(row["event_type"], row["cum_fill_size"]) for row in events] == [
        ("order_terminal", 0.25),
        ("order_terminal_quantity", 0.5),
    ]


@pytest.mark.asyncio
async def test_another_wallet_keeps_its_own_terminal(repository: SQLAlchemyRepository) -> None:
    """Scope terminal evidence to the wallet that owns the order.

    Given: A terminal with a cumulative fill for one wallet,
    When: Another wallet reports a higher fill under the same client order id,
    Then: It gets its own terminal and the first wallet's quantity is unchanged.
    """
    first = _event()
    first["cum_fill_size"] = 0.25
    foreign = _event(sequence_id=2)
    foreign["wallet_public_id"] = _SESSION
    foreign["cum_fill_size"] = 0.5
    assert await repository.insert_order_terminal_once(first)
    assert await repository.insert_order_terminal_once(foreign)
    events = await repository.get_order_lifecycle_events(["cid-1"])
    assert [
        (row["event_type"], row["wallet_public_id"], row["cum_fill_size"]) for row in events
    ] == [
        ("order_terminal", first["wallet_public_id"], 0.25),
        ("order_terminal", _SESSION, 0.5),
    ]


@pytest.mark.asyncio
async def test_independent_engines_race_on_one_file(
    repository: SQLAlchemyRepository, tmp_path: Path
) -> None:
    """Serialise two engines on one SQLite file through the write reservation.

    Given: two independent repositories on one database file, the first held
        inside its record-once transaction after BEGIN IMMEDIATE,
    When: the second calls the record-once insert for the same order,
    Then: it cannot finish while the first holds the reservation, it finds the
        row once the first commits, and one row exists.
    """
    other = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'terminals.db'}")
    entered = asyncio.Event()
    release = asyncio.Event()
    begin = repository._begin_order_terminal_transaction

    async def held_begin(
        session: AsyncSession, wallet: str, client_order_id: str, *, fence: bool
    ) -> None:
        """Open the transaction, then wait inside it until released."""
        await begin(session, wallet, client_order_id, fence=fence)
        entered.set()
        await release.wait()

    try:
        with patch.object(repository, "_begin_order_terminal_transaction", side_effect=held_begin):
            first = asyncio.create_task(repository.insert_order_terminal_once(_event()))
            await entered.wait()
            second = asyncio.create_task(other.insert_order_terminal_once(_event(sequence_id=2)))
            await asyncio.sleep(0.2)
            assert not second.done()
            release.set()
            results = await asyncio.gather(first, second)
    finally:
        await other.engine.dispose()

    assert results == [True, False]
    assert await _terminal_count(repository) == 1


@pytest.mark.asyncio
async def test_commit_that_raises_afterwards_is_resolved_by_a_second_call(
    repository: SQLAlchemyRepository,
) -> None:
    """Resolve an ambiguous commit by calling the record-once insert again.

    Given: a commit that reaches the database and then raises,
    When: the caller calls the record-once insert a second time,
    Then: the second call finds the committed row and one row exists.
    """
    commit = AsyncSession.commit
    commits: list[int] = []

    async def commit_then_raise(session: AsyncSession) -> None:
        """Commit for real, then report a lost acknowledgement once."""
        await commit(session)
        commits.append(1)
        if len(commits) == 1:
            raise ConnectionError("commit reached the database, acknowledgement lost")

    with patch.object(AsyncSession, "commit", commit_then_raise):
        with pytest.raises(ConnectionError):
            await repository.insert_order_terminal_once(_event())
        again = await repository.insert_order_terminal_once(_event(sequence_id=2))

    assert again is False
    assert await _terminal_count(repository) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "row",
    [_event(event_type="order_accepted"), _event(client_order_id=None), _event(client_order_id="")],
)
async def test_refuses_a_row_that_is_not_an_order_terminal(
    repository: SQLAlchemyRepository, row: VenueEventInsertRow
) -> None:
    """Refuse rows the record-once path cannot key.

    Given: a row of another event type, or one without a client order id,
    When: the record-once insert is called,
    Then: it raises before opening any transaction.
    """
    with pytest.raises(ValueError, match="order_terminal row with a client order id"):
        await repository.insert_order_terminal_once(row)


@pytest.mark.asyncio
async def test_postgresql_forces_read_committed_then_locks_the_order() -> None:
    """Open the PostgreSQL record-once transaction in the safe order.

    Given: a PostgreSQL repository and a fresh session,
    When: the record-once transaction is opened for an order,
    Then: READ COMMITTED is set first and the advisory lock is the shared
        order lock, keyed by the wallet and the full client order id.
    """
    repository = SQLAlchemyRepository.__new__(SQLAlchemyRepository)
    session = AsyncMock(spec=AsyncSession)
    with patch.object(
        SQLAlchemyRepository, "dialect_name", new_callable=PropertyMock, return_value="postgresql"
    ):
        await repository._begin_order_terminal_transaction(session, "wallet-1", "cid-7")

    statements = [str(call.args[0]) for call in session.execute.await_args_list]
    assert statements[0] == "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
    assert "hashtextextended(:name, 0)" in statements[1]
    assert session.execute.await_args_list[1].args[1] == {"name": "order_resolution:wallet-1:cid-7"}


@pytest.mark.parametrize(
    ("event_type", "exchange", "mode", "fenced"),
    [
        ("fill_observed", "kraken", "live", True),
        ("order_terminal", "kraken", "live", True),
        ("order_terminal", "kraken", "paper", False),
        ("order_terminal", "kraken-futures", "live", True),
        ("order_accepted", "kraken", "live", False),
        ("fill_observed", "kraken_futures", "live", True),
        ("fill_observed", "kraken", "paper", False),
    ],
)
async def test_kraken_execution_evidence_serializes_with_the_wallet_send_claim(
    event_type: str, exchange: str, mode: str, fenced: bool
) -> None:
    """Acquire the wallet fence before publishing evidence that can restore a claim."""
    repository = SQLAlchemyRepository.__new__(SQLAlchemyRepository)
    session = AsyncMock(spec=AsyncSession, add=MagicMock())
    session.execute.return_value.first = MagicMock(return_value=None)
    session.scalars.return_value.all = MagicMock(return_value=[])
    session.scalar.return_value = None

    @asynccontextmanager
    async def open_session() -> AsyncIterator[AsyncSession]:
        """Return the captured transaction without opening a PostgreSQL connection."""
        yield session

    calls = MagicMock()
    calls.attach_mock(session.execute, "execute")
    calls.attach_mock(session.add, "add")
    row = _event(event_type=event_type)
    row["exchange"] = exchange
    row["mode"] = mode
    with (
        patch.object(
            SQLAlchemyRepository,
            "dialect_name",
            new_callable=PropertyMock,
            return_value="postgresql",
        ),
        patch.object(repository, "session", open_session),
    ):
        if event_type == "order_terminal":
            await repository.insert_order_terminal_once(row)
        else:
            await repository.insert_venue_event(row)

    sql = [str(call.args[0]) for call in session.execute.await_args_list]
    wallet_locks = [i for i, statement in enumerate(sql) if "execution_fence" in statement]
    assert len(wallet_locks) == int(fenced)
    if fenced:
        wallet_index = wallet_locks[0]
        assert session.execute.await_args_list[wallet_index].args[1] == {"wid": _WALLET}
        assert [call[0] for call in calls.mock_calls].index("add") > wallet_index
    if event_type == "order_terminal" or (event_type == "fill_observed" and mode == "live"):
        assert sql[0] == "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
        assert "hashtextextended(:name, 0)" in sql[1 + int(fenced)]


async def test_live_fill_without_client_id_still_fences_kraken_inventory() -> None:
    """Preserve wallet serialization for fills without an order identity.

    Given: a live Kraken observation with a wallet but no client order ID,
    When: the writer cannot choose an order lock,
    Then: it still takes the original wallet fence before the insert.
    """
    repository = SQLAlchemyRepository.__new__(SQLAlchemyRepository)
    session = AsyncMock(spec=AsyncSession, add=MagicMock())
    row = _event(event_type="fill_observed", client_order_id=None)
    with patch.object(
        SQLAlchemyRepository, "dialect_name", new_callable=PropertyMock, return_value="postgresql"
    ):
        await repository._stage_venue_event(session, row, caller_fenced=False)
    session.execute.assert_awaited_once()
    assert "execution_fence" in str(session.execute.await_args.args[0])
    session.scalar.assert_not_awaited()
    session.add.assert_called_once()


@pytest.mark.asyncio
async def test_unsupported_dialect_fails_closed() -> None:
    """Refuse a dialect the record-once transaction has no guarantee for.

    Given: a repository whose dialect is neither PostgreSQL nor SQLite,
    When: the record-once transaction is opened,
    Then: it raises without executing anything.
    """
    repository = SQLAlchemyRepository.__new__(SQLAlchemyRepository)
    session = AsyncMock(spec=AsyncSession)
    with (
        patch.object(
            SQLAlchemyRepository, "dialect_name", new_callable=PropertyMock, return_value="oracle"
        ),
        pytest.raises(NotImplementedError, match="dialect=oracle"),
    ):
        await repository._begin_order_terminal_transaction(session, "wallet-1", "cid-7")
    session.execute.assert_not_awaited()


@pytest.mark.asyncio
async def test_latest_received_at_filters_types_and_statuses(
    repository: SQLAlchemyRepository,
) -> None:
    """Return the newest qualifying observation time of an order's events.

    Given: an order with an accept, two fills and terminals in mixed-case
        statuses, and another order's later terminal,
    When: the newest received_at is read for several type and status filters,
    Then: each answer is the newest matching row of that order, and an
        unmatched filter answers None.
    """
    times = [_NOW + timedelta(minutes=minute) for minute in range(6)]
    rows = [
        _event(event_type="order_accepted", status=None, received_at=times[0], sequence_id=1),
        _event(event_type="fill_observed", status="partial", received_at=times[1], sequence_id=2),
        _event(event_type="fill_observed", status="filled", received_at=times[2], sequence_id=3),
        _event(event_type="order_terminal", status="CANCELED", received_at=times[3], sequence_id=4),
        _event(event_type="order_terminal", status="Expired", received_at=times[4], sequence_id=5),
        _event(
            event_type="order_terminal",
            client_order_id="cid-other",
            received_at=times[5],
            sequence_id=6,
        ),
    ]
    for row in rows:
        await repository.insert_venue_event(row)

    read = repository.get_latest_venue_event_received_at
    assert await read("cid-1", ("fill_observed",)) == times[2]
    assert await read("cid-1", ("order_terminal",), ("canceled", "cancelled")) == times[3]
    assert await read("cid-1", ("order_terminal",), ("EXPIRED",)) == times[4]
    assert await read("cid-1", ("order_terminal",)) == times[4]
    assert await read("cid-1", ("order_terminal",), ("filled", "closed")) is None
    assert await read("cid-missing", ("order_terminal",)) is None


@pytest.mark.asyncio
async def test_same_client_id_does_not_hide_another_wallet_terminal(
    repository: SQLAlchemyRepository,
) -> None:
    """Track retry evidence separately for each live wallet.

    Given: A different wallet recorded a terminal for the same client order ID.
    When: The local executor retries its own terminal after a restart.
    Then: The foreign event cannot suppress it and the retry remains idempotent.
    """
    foreign = _event()
    foreign["wallet_public_id"] = "01976e5a-7123-4555-8000-bbbbbbbbbbbb"
    assert await repository.insert_order_terminal_once(foreign)
    identity = GuardKey(_WALLET, "kraken", "cid-1")
    assert not await repository.has_venue_event(identity, "order_terminal")
    assert await repository.insert_order_terminal_once(_event(sequence_id=2))
    assert await repository.has_venue_event(identity, "order_terminal")
    assert not await repository.insert_order_terminal_once(_event(sequence_id=3))
    assert await _terminal_count(repository, "cid-1") == 2
