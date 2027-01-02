"""Verify the database side of the futures target keeper on a real SQLite file."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import Mock
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.dialects import postgresql
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.schema import CreateSchema
from sqlalchemy.schema import DropSchema

from snapper.application.futures_keeper import database
from snapper.application.futures_keeper.database import KeeperLossResetError
from snapper.application.futures_keeper.database import KeeperLossState
from snapper.application.futures_keeper.database import KeeperLossTrip
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.loop import RECORDS_UNSAVED
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REHEARSAL
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REQUEST
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import read_request
from snapper.application.futures_keeper.settings import read_target
from snapper.application.pricing.usd_converter import PriceUnavailableError
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import read_fenced_live_halt
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import NEWS_TIME
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.json_types import JsonValue
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_loss_store import KeeperLossNotice
from snapper.data.futures_keeper_loss_store import KeeperLossObservation
from snapper.data.futures_keeper_loss_store import KeeperLossResetRequest
from snapper.data.futures_keeper_loss_store import insert_keeper_loss_trip
from snapper.data.futures_keeper_loss_store import list_keeper_loss_notices
from snapper.data.futures_keeper_loss_store import lock_keeper_loss_scope
from snapper.data.futures_target_keeper_store import insert_keeper_records
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Base
from snapper.data.models import Control
from snapper.data.models import FuturesKeeperForeignPosition
from snapper.data.models import FuturesKeeperLossRound
from snapper.data.models import FuturesKeeperLossTrip
from snapper.data.models import FuturesKeeperLossUnknown
from snapper.data.models import FuturesKeeperRecord
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Setting
from snapper.data.models import Signal
from snapper.data.models import Symbol
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import close_and_insert
from tests.application.futures_keeper.fakes import ACCOUNT_DIGEST
from tests.application.futures_keeper.fakes import BTC
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import MIDNIGHT
from tests.application.futures_keeper.fakes import NOTHING
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeSettings
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import scope_of
from tests.data.test_apns_admission_pg_witness import _SKIP_REASON
from tests.data.test_apns_admission_pg_witness import _WITNESS_URL
from tests.helpers.live_admission import live_halt_row

BUY, SELL = TradeSideEnum.BUY, TradeSideEnum.SELL
SESSION = "01975a8b-3c7d-7000-8000-bbbbbbbbbbbb"


@pytest.fixture
def reset_lock_session() -> AsyncMock:
    """Capture PostgreSQL reset SQL at the session boundary without a database connection."""
    session = AsyncMock(spec=AsyncSession)
    dialect = postgresql.dialect()
    session.get_bind.return_value.dialect = dialect
    connection = Mock(spec=Connection, dialect=dialect)
    connection.schema_for_object.return_value = "Keeper Reset"
    session.connection.return_value.sync_connection = connection
    session.scalar.return_value = Setting(value="off", is_encrypted=False)
    return session


async def test_loss_reset_postgresql_statements_follow_lock_order(
    reset_lock_session: AsyncMock,
) -> None:
    """Set a finite timeout and lock the scope, switch and journal in order.

    Given: A disabled live mode with its journal in a quoted schema.
    When: The reset locks its inputs.
    Then: The exact PostgreSQL lock statements run in order with the canonical scope.
    """
    await database._lock_loss_reset(reset_lock_session, SESSION.upper(), "live")

    calls = [call for call in reset_lock_session.method_calls if call[0] in {"execute", "scalar"}]
    assert [call[0] for call in calls] == ["execute", "execute", "scalar", "execute"]
    timeout, scope, switch, journal = calls
    assert str(timeout.args[0]) == "SET LOCAL lock_timeout = '1s'"
    assert str(scope.args[0]) == (
        "SELECT pg_advisory_xact_lock(hashtext('futures_keeper_loss'), hashtext(:scope))"
    )
    assert scope.args[1] == {"scope": f"{SESSION}:live"}
    query = switch.args[0]
    assert query.column_descriptions[0]["entity"] is Setting
    compiled = query.compile(dialect=postgresql.dialect())
    assert " ".join(str(compiled).split("\nFROM ", 1)[1].split()) == (
        "settings WHERE settings.key = %(key_1)s::VARCHAR AND "
        "settings.known_to = %(known_to_1)s::TIMESTAMP WITH TIME ZONE FOR UPDATE"
    )
    assert compiled.params == {"key_1": FUTURES_KEEPER_SWITCH, "known_to_1": KNOWN_TO_MAX}
    assert str(journal.args[0]) == (
        'LOCK TABLE "Keeper Reset".futures_keeper_records IN SHARE MODE NOWAIT'
    )
    connection = reset_lock_session.connection.return_value.sync_connection
    connection.schema_for_object.assert_called_once_with(FuturesKeeperRecord.__table__)


class _PostgresLockError(Exception):
    """Synthetic driver error carrying the SQLSTATE inspected by the reset."""

    def __init__(self, sqlstate: str) -> None:
        """Expose the driver SQLSTATE."""
        super().__init__(sqlstate)
        self.sqlstate = sqlstate


@pytest.mark.parametrize("sqlstate", ["55P03", "42501"])
async def test_loss_reset_postgresql_only_translates_lock_contention(
    reset_lock_session: AsyncMock, sqlstate: str
) -> None:
    """Translate database lock contention and preserve any unrelated error.

    Given: The PostgreSQL journal lock raises a driver error.
    When: The reset attempts to fence the journal.
    Then: Lock contention becomes an operator retry message and other errors pass through.
    """
    error = DBAPIError(None, None, _PostgresLockError(sqlstate))
    reset_lock_session.execute.side_effect = [None, None, error]

    if sqlstate == "55P03":
        with pytest.raises(
            KeeperLossResetError, match=r"^The keeper journal or guard is busy\. Retry the reset$"
        ) as caught:
            await database._lock_loss_reset(reset_lock_session, SESSION, "live")
        assert caught.value.__cause__ is error
    else:
        with pytest.raises(DBAPIError) as original:
            await database._lock_loss_reset(reset_lock_session, SESSION, "live")
        assert original.value is error
    assert str(reset_lock_session.execute.await_args.args[0]) == (
        'LOCK TABLE "Keeper Reset".futures_keeper_records IN SHARE MODE NOWAIT'
    )


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an empty database whose stop is released."""
    opened = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'tables.db').as_posix()}")
    await opened.create_all()
    try:
        yield opened
    finally:
        await opened.engine.dispose()


@pytest.fixture
def settings() -> FakeSettings:
    """Provide settings with live trading enabled."""
    service = FakeSettings()
    service.values[LIVE_TRADING_MODE] = "enabled"
    return service


@pytest.fixture
def tables(repository: SQLAlchemyRepository, settings: FakeSettings) -> KeeperTables:
    """Provide the object under test."""
    return KeeperTables(repository, settings)


def _target() -> KeeperTarget:
    """Return the target for ETH that all tests of the loop use."""
    target = read_target({ETH: TARGET}, scope_of())
    assert target is not None
    return target


async def _market(repository: SQLAlchemyRepository, contract: str = ETH) -> tuple[str, str]:
    """Create a contract on paper and at Kraken, and return the IDs of both instruments."""
    symbol = Symbol(
        native_symbol=contract,
        base=contract[:3],
        quote="USD",
        created_at=MIDNIGHT,
        timestamp=MIDNIGHT,
        session_id=SESSION,
        sequence_id=1,
    )
    async with repository.session() as session:
        session.add(symbol)
        await session.commit()
    _, paper = await repository.ensure_instrument(
        symbol.public_id, ExchangeEnum.PAPER, SESSION, 2, MIDNIGHT
    )
    _, kraken = await repository.ensure_instrument(
        symbol.public_id, ExchangeEnum.KRAKEN_FUTURES, SESSION, 3, MIDNIGHT
    )
    return paper, kraken


def _signal(
    instrument: str,
    clock: str,
    side: TradeSideEnum = SELL,
    strength: float = 1.0,
    strategy: str = "example",
) -> Signal:
    """Return a signal whose reason is its time."""
    fired_at = at(clock)
    return Signal(
        instrument_public_id=instrument,
        wallet_public_id=scope_of().wallet_public_id,
        fired_at=fired_at,
        timestamp=fired_at,
        side=side.value,
        strength=strength,
        reason=clock,
        strategy_name=strategy,
        session_id=SESSION,
        sequence_id=4,
    )


async def _store(repository: SQLAlchemyRepository, *signals: Signal) -> None:
    """Store signals."""
    async with repository.session() as session:
        session.add_all(signals)
        await session.commit()


async def test_instructions_come_from_the_database(
    tables: KeeperTables, settings: FakeSettings
) -> None:
    """Read the three settings as they are, without the cache.

    Given: A switch, targets and a request in the database, and a platform that is ready.
    When: The instructions are read.
    Then: They have the raw values, and nothing speaks against a live order.
    """
    settings.values |= {
        FUTURES_KEEPER_SWITCH: "on",
        FUTURES_KEEPER_TARGETS: {ETH: TARGET},
        FUTURES_KEEPER_REQUEST: {"side": "buy"},
    }
    expected = KeeperInstructions("on", {ETH: TARGET}, {"side": "buy"}, None)
    assert await tables.read_instructions() == expected


async def test_startup_mismatch_requires_an_executor_selection(
    tables: KeeperTables, repository: SQLAlchemyRepository
) -> None:
    """Keep operator-only tables from publishing an account identity notice.

    Given: A keeper desk with access to the settings and journal but no startup credential selection.
    When: The startup mismatch notifier is invoked for this desk.
    Then: The desk has no account proof and publishes no notice.
    """
    assert await tables.read_account_digest() is None
    await tables.note_startup_account_mismatch(MIDNIGHT)
    assert await list_keeper_loss_notices(repository, MIDNIGHT) == ()


async def test_empty_database_switches_nothing_on(
    tables: KeeperTables, settings: FakeSettings
) -> None:
    """Do nothing in an installation that has never heard of the keeper.

    Given: No setting at all.
    When: The instructions are read.
    Then: The switch is off, and live trading isn't enabled either.
    """
    settings.values.clear()
    expected = KeeperInstructions("off", None, None, "live trading is not enabled")
    assert await tables.read_instructions() == expected


@pytest.mark.parametrize("mode", ["halted", "reduce_only", "ENABLED", True, None])
async def test_other_trading_modes_are_an_obstacle(
    tables: KeeperTables, settings: FakeSettings, mode: JsonValue
) -> None:
    """Open live positions only in the mode ``enabled``.

    Given: Another trading mode, a wrong value or none.
    When: The instructions are read.
    Then: They name the obstacle.
    """
    settings.values[LIVE_TRADING_MODE] = mode
    assert (await tables.read_instructions()).obstacle == "live trading is not enabled"


async def test_stop_is_an_obstacle(tables: KeeperTables, repository: SQLAlchemyRepository) -> None:
    """Open nothing while the stop is set.

    Given: Live trading is enabled, and then somebody sets the stop.
    When: The instructions are read.
    Then: They name the stop.
    """
    async with repository.session() as session:
        await latch_live_halt(session, "a test", LiveHaltActor("operator", "test", "cli"))
        await session.commit()
    assert (await tables.read_instructions()).obstacle == "the stop is set"


async def test_instruction_cancellation_propagates_after_partial_read(
    tables: KeeperTables, settings: FakeSettings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Propagate cancellation even after an independent instruction read succeeds.

    Given: The switch read succeeds and the target read is cancelled.
    When: The keeper reads its instructions concurrently.
    Then: The caller receives the cancellation.
    """
    switch_read = asyncio.Event()
    fresh = settings.get_setting_fresh

    async def cancel_target_read(key: str) -> JsonValue:
        """Cancel only the target read after the switch has been read."""
        if key == FUTURES_KEEPER_TARGETS:
            await switch_read.wait()
            raise asyncio.CancelledError
        value = await fresh(key)
        if key == FUTURES_KEEPER_SWITCH:
            switch_read.set()
        return value

    monkeypatch.setattr(settings, "get_setting_fresh", cancel_target_read)
    with pytest.raises(asyncio.CancelledError):
        await tables.read_instructions()


async def test_newest_signal_of_the_strategy_counts(
    tables: KeeperTables, repository: SQLAlchemyRepository
) -> None:
    """Follow the newest signal that the strategy had given at the time of the look.

    Given: Two signals of the strategy on one day.
    When: The wish is read before the first, at both, and after the second.
    Then: It is the newest one of that moment, with its side, time and reason.
    """
    paper, _ = await _market(repository)
    await _store(repository, _signal(paper, "9:02", SELL))
    await _store(repository, _signal(paper, "9:40", BUY))
    first = KeeperWish(SELL, at("9:02"), "9:02")
    second = KeeperWish(BUY, at("9:40"), "9:40")
    wishes = {"9:01:59": None, "9:02": first, "9:39:59": first, "9:40": second, "14:00": second}
    for clock, wish in wishes.items():
        assert await tables.read_wish(_target(), at(clock)) == wish


@pytest.mark.parametrize("strength", [0.0, -1.0])
async def test_signal_without_strength_wants_no_position(
    tables: KeeperTables, repository: SQLAlchemyRepository, strength: float
) -> None:
    """Close the position when the strategy leaves its own.

    Given: An entry of the strategy and then its exit, which has a side but no strength.
    When: The wish is read.
    Then: It is no position, although the exit is a buy.
    """
    paper, _ = await _market(repository)
    await _store(repository, _signal(paper, "9:02", SELL))
    await _store(repository, _signal(paper, "11:30", BUY, strength))
    wish = await tables.read_wish(_target(), at("11:31"))
    assert wish == KeeperWish(None, at("11:30"), "11:30")


async def test_foreign_signals_are_not_heard(
    tables: KeeperTables, repository: SQLAlchemyRepository
) -> None:
    """Follow exactly one strategy in exactly one contract, on paper.

    Given: Signals of another strategy, for another contract, from a real venue, and from
        before the opening time, but none of the strategy itself.
    When: The wish is read.
    Then: There is none.
    """
    paper, kraken = await _market(repository)
    other, _ = await _market(repository, BTC)
    await _store(repository, _signal(paper, "9:10", strategy="another"))
    await _store(repository, _signal(paper, "8:59:59"))
    await _store(repository, _signal(other, "9:10"))
    await _store(repository, _signal(kraken, "9:10"))
    assert await tables.read_wish(_target(), at("9:20")) is None
    await _store(repository, _signal(paper, "9:00"))
    wish = await tables.read_wish(_target(), at("9:20"))
    assert wish is not None
    assert wish.reason == "9:00"


def _opening() -> KeeperRecord:
    """Return the sent record of a live opening."""
    order = KeeperOrder(scope_of(), MIDNIGHT.date(), 0, "open", 1)
    return KeeperRecord(order, SENT, BUY, LOT, at("9:03"), ends_at=at("15:00"))


async def test_records_are_stored_once(tables: KeeperTables) -> None:
    """Tell a new record from one that is known.

    Given: The first record of a round.
    When: It is saved twice and loaded.
    Then: Only the first time it is new, and only its own mode has it.
    """
    record = _opening()
    assert await tables.save([record]) == 1
    assert await tables.save([record]) == 0
    assert await tables.load("live") == {scope_of(): [record]}
    assert await tables.load("dry_run") == {}


async def test_live_opening_claim_is_committed_once(tables: KeeperTables) -> None:
    """Commit each live opening claim once.

    Given: A released stop and a new live opening record.
    When: Two successive claims submit the same record.
    Then: The first claim succeeds, the duplicate is refused, and one record is stored.
    """
    record = _opening()
    assert await tables.claim_live_opening(record)
    assert not await tables.claim_live_opening(record)
    assert await tables.load("live") == {scope_of(): [record]}


async def test_live_opening_claim_refuses_another_event(tables: KeeperTables) -> None:
    """Reject journal events that cannot claim an opening.

    Given: A live opening record marked expired.
    When: The keeper submits it as a live opening claim.
    Then: The claim raises a validation error.
    """
    with pytest.raises(ValueError, match="needs its sent record"):
        await tables.claim_live_opening(replace(_opening(), event=EXPIRED))


async def test_live_opening_claim_refuses_a_latched_stop(
    tables: KeeperTables, repository: SQLAlchemyRepository
) -> None:
    """Keep the journal unchanged when the live stop is latched.

    Given: A committed live stop and an empty journal.
    When: The keeper attempts to claim a live opening.
    Then: The claim is refused and the live journal stays empty.
    """
    async with repository.session() as session:
        await latch_live_halt(session, "stop", LiveHaltActor("system", "test", "system"))
        await session.commit()
    assert not await tables.claim_live_opening(_opening())
    assert await tables.load("live") == {}


def _loss_trip(mode: KeeperMode = "live") -> KeeperLossTrip:
    """Make a first-trip candidate for the test wallet.

    Args:
        mode: Keeper mode, either live or dry run.

    Returns:
        The synthetic loss evidence.
    """
    wallet = scope_of().wallet_public_id
    return KeeperLossTrip(
        wallet, mode, at("9:04"), Decimal("-10.03"), Decimal("10"), ACCOUNT_DIGEST
    )


async def test_loss_trip_is_persistent_first_writer_wins(
    tables: KeeperTables, repository: SQLAlchemyRepository, settings: FakeSettings
) -> None:
    """Retain the first trip across retries and keeper restarts.

    Given a clear live scope and two measured loss events,
    When both are submitted and a new database facade reads the scope,
    Then the first event wins, rehearsal remains independent and settings remain unchanged.
    """
    trip = _loss_trip()
    assert await tables.read_loss_state(trip.wallet_public_id, trip.mode) == KeeperLossState(None)
    assert await tables.trip_loss(trip) == trip
    retry = replace(trip, tripped_at=at("9:05"), result_usd=Decimal("-25.00"))
    assert await tables.trip_loss(retry) == trip
    restarted = KeeperTables(repository, settings)
    assert await restarted.read_loss_state(trip.wallet_public_id, trip.mode) == KeeperLossState(
        trip, last_trip_at=trip.tripped_at, account_digest=ACCOUNT_DIGEST
    )
    assert await restarted.read_loss_state(trip.wallet_public_id, "dry_run") == KeeperLossState(
        None
    )
    assert settings.writers == {}


async def test_loss_trip_blocks_openings_only_in_its_wallet_and_mode(tables: KeeperTables) -> None:
    """Fence one wallet and mode without affecting the others.

    Given a rehearsal trip for one wallet,
    When claiming openings across modes and wallets,
    Then only this wallet's rehearsal opening is refused.
    """
    live = _opening()
    trip = _loss_trip("dry_run")
    rehearsal_order = replace(live.order, scope=replace(live.order.scope, mode="dry_run"))
    rehearsal = replace(live, order=rehearsal_order)
    other_wallet_scope = replace(rehearsal.order.scope, wallet_public_id=str(uuid4()))
    other_wallet = replace(rehearsal, order=replace(rehearsal.order, scope=other_wallet_scope))
    assert await tables.trip_loss(trip) == trip
    assert not await tables.claim_rehearsal_opening(rehearsal)
    assert await tables.claim_rehearsal_opening(other_wallet)
    assert await tables.claim_live_opening(live)
    assert await tables.load("dry_run") == {other_wallet_scope: [other_wallet]}

    live_trip = replace(trip, mode="live", tripped_at=at("9:05"))
    assert await tables.trip_loss(live_trip) == live_trip
    other_contract = replace(live.order.scope, instrument=BTC)
    resent = replace(live, order=replace(live.order, scope=other_contract))
    assert not await tables.claim_live_opening(resent)
    assert await tables.load("live") == {live.order.scope: [live]}


async def test_rehearsal_claim_does_not_depend_on_the_global_stop(
    tables: KeeperTables, repository: SQLAlchemyRepository
) -> None:
    """Keep rehearsal independent of the global live stop.

    Given an active platform live halt and a clear rehearsal loss state,
    When the rehearsal claims its simulated opening,
    Then the claim remains possible without changing the platform stop.
    """
    async with repository.session() as session:
        await latch_live_halt(session, "stop", LiveHaltActor("system", "test", "system"))
        await session.commit()
    live = _opening()
    scope = replace(live.order.scope, mode="dry_run")
    rehearsal = replace(live, order=replace(live.order, scope=scope))
    assert await tables.claim_rehearsal_opening(rehearsal)
    assert not await tables.claim_live_opening(live)


async def test_loss_state_read_failure_never_admits_an_opening(
    tables: KeeperTables, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Propagate loss-state read faults to the calling keeper.

    Given a database error while reading the loss scope,
    When issuing an explicit read or attempting a live opening claim,
    Then both report the error and the journal stays empty.
    """

    async def unavailable(
        session: AsyncSession, wallet_public_id: str, mode: KeeperMode
    ) -> KeeperLossState:
        """Simulate a failed query in the transaction."""
        raise RuntimeError("loss state unreadable")

    monkeypatch.setattr(database, "read_keeper_loss_state", unavailable)
    trip = _loss_trip()
    with pytest.raises(RuntimeError, match="loss state unreadable"):
        await tables.read_loss_state(trip.wallet_public_id, trip.mode)
    with pytest.raises(RuntimeError, match="loss state unreadable"):
        await tables.claim_live_opening(_opening())
    assert await tables.load("live") == {}


async def test_uncommitted_trip_rolls_back_on_database_error(
    tables: KeeperTables, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Distinguish a failed trip transaction from its eventual retry.

    Given a failure after inserting the uncommitted trip,
    When that transaction fails and is then retried,
    Then the failed transaction left no row and the retry stores the trip exactly once.
    """

    async def interrupted(
        session: AsyncSession, trip: KeeperLossTrip, *, observed_reset_at: datetime | None = None
    ) -> KeeperLossTrip:
        """Write the trip in the open transaction and simulate a failure."""
        await insert_keeper_loss_trip(session, trip, observed_reset_at=observed_reset_at)
        raise RuntimeError("loss write interrupted")

    trip = _loss_trip()
    with monkeypatch.context() as patch:
        patch.setattr(database, "insert_keeper_loss_trip", interrupted)
        with pytest.raises(RuntimeError, match="loss write interrupted"):
            await tables.trip_loss(trip)
    assert await tables.read_loss_state(trip.wallet_public_id, trip.mode) == KeeperLossState(None)
    assert await tables.trip_loss(trip) == trip


async def test_sqlite_claim_waits_for_trip_and_refuses_after_commit(
    tables: KeeperTables, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Order the losing opening claim after a pending SQLite trip.

    Given a trip transaction holding SQLite's write reservation,
    When a live claim starts before the writer commits,
    Then that claim reads the committed trip and does not store a sent record.
    """
    entered = asyncio.Event()

    async def enter_claim(session: AsyncSession) -> None:
        """Signal that the claim is about to wait for the trip writer."""
        entered.set()
        await begin_scd2_write(session)

    monkeypatch.setattr(database, "begin_scd2_write", enter_claim)
    trip = _loss_trip()
    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks, repository.session() as writer:
        await begin_scd2_write(writer)
        await lock_keeper_loss_scope(writer, trip.wallet_public_id, trip.mode)
        await insert_keeper_loss_trip(writer, trip)
        claim = tasks.create_task(tables.claim_live_opening(_opening()))
        await entered.wait()
        assert not claim.done()
        await writer.commit()
    assert not claim.result()
    assert await tables.load("live") == {}


@pytest.fixture
async def postgres_repository() -> AsyncIterator[SQLAlchemyRepository]:
    """Put the synthetic latch and journal in a private PostgreSQL schema."""
    assert _WITNESS_URL is not None
    repository = SQLAlchemyRepository(_WITNESS_URL.render_as_string(hide_password=False))
    schema = f"keeper_halt_{uuid4().hex}"
    repository.engine.update_execution_options(schema_translate_map={None: schema})
    try:
        async with repository.engine.begin() as connection:
            await connection.execute(CreateSchema(schema))
            await connection.run_sync(
                Base.metadata.create_all,
                tables=[
                    Base.metadata.tables[model.__tablename__]
                    for model in (
                        Control,
                        FuturesKeeperRecord,
                        FuturesKeeperForeignPosition,
                        FuturesKeeperLossRound,
                        FuturesKeeperLossTrip,
                        FuturesKeeperLossUnknown,
                        LiveHaltLatch,
                        Setting,
                    )
                ],
            )
        async with repository.session() as session:
            session.add(live_halt_row(latched=False))
            await session.commit()
        yield repository
    finally:
        try:
            async with repository.engine.begin() as connection:
                await connection.execute(DropSchema(schema, cascade=True, if_exists=True))
        finally:
            await repository.engine.dispose()


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_postgres_stop_commits_before_the_waiting_live_claim(
    postgres_repository: SQLAlchemyRepository,
    settings: FakeSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A claim waiting for the actual stop transaction sees the committed latch.

    Given: The writer has taken the latch lock and has yet to commit.
    When: PostgreSQL reports that the claim is waiting for that writer, and the writer commits.
    Then: The later claim refuses without inserting a sent record.
    """
    tables = KeeperTables(postgres_repository, settings)
    claim_pid: asyncio.Future[int] = asyncio.get_running_loop().create_future()

    async def identify_claim(session: AsyncSession) -> LiveHaltState:
        """Report the backend holding the claim session before taking the shared lock."""
        pid = await session.scalar(text("SELECT pg_backend_pid()"))
        assert isinstance(pid, int)
        claim_pid.set_result(pid)
        return await read_fenced_live_halt(session)

    monkeypatch.setattr(database, "read_fenced_live_halt", identify_claim)
    blocking = text("SELECT pg_backend_pid() = ANY(pg_blocking_pids(:claim_pid))")
    async with (
        asyncio.timeout(4),
        asyncio.TaskGroup() as tasks,
        postgres_repository.session() as writer,
    ):
        await latch_live_halt(writer, "stop", LiveHaltActor("system", "test", "system"))
        claim = tasks.create_task(tables.claim_live_opening(_opening()))
        pid = await claim_pid
        while not await writer.scalar(blocking, {"claim_pid": pid}):
            assert not claim.done()
            await asyncio.sleep(0.01)
        await writer.commit()
    assert not claim.result()
    assert await tables.load("live") == {}


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
@pytest.mark.parametrize("mode", ["live", "dry_run"])
async def test_postgres_trip_commits_before_waiting_opening_claim(
    postgres_repository: SQLAlchemyRepository,
    settings: FakeSettings,
    monkeypatch: pytest.MonkeyPatch,
    mode: KeeperMode,
) -> None:
    """Order live and rehearsal claims after a trip on PostgreSQL.

    Given a trip transaction holding the wallet and mode advisory lock,
    When PostgreSQL reports that the claim is waiting and the writer commits,
    Then the later claim sees the trip and refuses without storing a sent record.
    """
    tables = KeeperTables(postgres_repository, settings)
    trip = replace(_loss_trip(mode), wallet_public_id=str(uuid4()))
    opening = _opening()
    scope = replace(opening.order.scope, wallet_public_id=trip.wallet_public_id, mode=mode)
    record = replace(opening, order=replace(opening.order, scope=scope))
    claim_opening = tables.claim_live_opening if mode == "live" else tables.claim_rehearsal_opening
    claim_pid: asyncio.Future[int] = asyncio.get_running_loop().create_future()

    async def identify_claim(session: AsyncSession, wallet_id: str, mode: KeeperMode) -> None:
        """Report the claim's backend ID just before taking the shared scope fence."""
        pid = await session.scalar(text("SELECT pg_backend_pid()"))
        assert isinstance(pid, int)
        claim_pid.set_result(pid)
        await lock_keeper_loss_scope(session, wallet_id, mode)

    monkeypatch.setattr(database, "lock_keeper_loss_scope", identify_claim)
    blocking = text("SELECT pg_backend_pid() = ANY(pg_blocking_pids(:claim_pid))")
    async with (
        asyncio.timeout(4),
        asyncio.TaskGroup() as tasks,
        postgres_repository.session() as writer,
    ):
        await begin_scd2_write(writer)
        await lock_keeper_loss_scope(writer, trip.wallet_public_id, mode)
        await insert_keeper_loss_trip(writer, trip)
        claim = tasks.create_task(claim_opening(record))
        pid = await claim_pid
        while not await writer.scalar(blocking, {"claim_pid": pid}):
            assert not claim.done()
            await asyncio.sleep(0.01)
        await writer.commit()
    assert not claim.result()
    assert await tables.read_loss_state(trip.wallet_public_id, mode) == KeeperLossState(
        trip, last_trip_at=trip.tripped_at, account_digest=ACCOUNT_DIGEST
    )
    assert await tables.load(mode) == {}


async def test_keeper_can_only_turn_itself_off(
    tables: KeeperTables, settings: FakeSettings
) -> None:
    """Set the switch to off and say who did it.

    Given: A keeper that is on.
    When: It turns itself off.
    Then: The setting is off, and its writer is the keeper.
    """
    settings.values[FUTURES_KEEPER_SWITCH] = "on"
    await tables.turn_off()
    assert (await tables.read_instructions()).switch == "off"
    assert settings.writers == {FUTURES_KEEPER_SWITCH: "futures_keeper"}


def _request() -> KeeperRequest:
    """Return a test by hand."""
    return KeeperRequest(
        instrument=ETH, mode="dry_run", side=BUY, size=LOT, asked_at=at("9:20"), asked_by="desk"
    )


async def test_request_can_be_read_again(tables: KeeperTables, settings: FakeSettings) -> None:
    """Store a request in the form that the loop reads.

    Given: No request.
    When: An operator's test is stored.
    Then: The instructions have the same request, and the setting names the operator. A
        request with real money gets a setting of its own.
    """
    await tables.save_request(_request())
    stored = (await tables.read_instructions()).rehearsal
    assert read_request(stored, scope_of(mode="dry_run")) == _request()
    assert settings.writers == {FUTURES_KEEPER_REHEARSAL: "desk"}
    real = _request().model_copy(update={"mode": "live"})
    await tables.save_request(real)
    assert read_request((await tables.read_instructions()).request, scope_of()) == real
    assert (await tables.read_instructions()).rehearsal == stored


@pytest.mark.parametrize(
    "call",
    [
        lambda tables: tables.read_instructions(),
        lambda tables: tables.read_wish(_target(), at("9:20")),
        lambda tables: tables.load("live"),
        lambda tables: tables.save([]),
        lambda tables: tables.save_request(_request()),
        lambda tables: tables.turn_off(),
    ],
    ids=["read_instructions", "read_wish", "load", "save", "save_request", "turn_off"],
)
async def test_hanging_database_costs_little_time(
    tables: KeeperTables,
    repository: SQLAlchemyRepository,
    settings: FakeSettings,
    monkeypatch: pytest.MonkeyPatch,
    call: Callable[[KeeperTables], Awaitable[object]],
) -> None:
    """Give up on a database that doesn't answer.

    The loop has to go on, because it may have a position to close.

    Given: Settings, signals and records that never come.
    When: Any of the calls is made.
    Then: It ends with a TimeoutError after its patience.
    """

    async def hang(*_: object, **__: object) -> None:
        """Wait for ever."""
        await asyncio.Event().wait()

    monkeypatch.setattr(database, "DATABASE_PATIENCE", 0.05)
    monkeypatch.setattr(database, "load_records", hang)
    monkeypatch.setattr(database, "store_records", hang)
    monkeypatch.setattr(repository, "get_signals", hang)
    monkeypatch.setattr(settings, "get_setting_fresh", hang)
    monkeypatch.setattr(settings, "update_setting", hang)
    async with asyncio.timeout(5) as patience:
        with pytest.raises(TimeoutError):
            await call(tables)
    assert not patience.expired()


async def _store_keeper_switch(
    repository: SQLAlchemyRepository,
    value: str,
    *,
    is_encrypted: bool = False,
    now: datetime = MIDNIGHT,
) -> None:
    """Version the persisted switch used by the reset transaction.

    Args:
        repository: Disposable database.
        value: Switch value to persist.
        is_encrypted: Whether this revision is marked as encrypted.
        now: Clock of the new setting revision.
    """
    async with repository.session() as session:
        await begin_scd2_write(session)
        await close_and_insert(
            session,
            Setting,
            [Setting.key == FUTURES_KEEPER_SWITCH],
            {
                "key": FUTURES_KEEPER_SWITCH,
                "value": value,
                "category": "system",
                "is_encrypted": is_encrypted,
                "session_id": SESSION,
                "sequence_id": 1,
            },
            now,
        )
        await session.commit()


def _previous_settled_round() -> tuple[KeeperRecord, ...]:
    """Build a flat keeper round whose settled result is exactly minus USD 1.52325."""
    opening = _opening()
    accepted = replace(opening, event=ACCEPTED, price=Decimal(1600), ends_at=None)
    close_instructions = replace(opening.order, purpose="close")
    closing = KeeperRecord(close_instructions, SENT, SELL, LOT, at("09:05"))
    closed = replace(closing, event=ACCEPTED, price=Decimal(1500))
    finished = KeeperRecord(opening.order, FINISHED, BUY, NOTHING, at("09:06"))
    return opening, accepted, closing, closed, finished


async def test_loss_reset_audits_scoped_baseline_and_allows_only_a_new_episode(
    tables: KeeperTables, repository: SQLAlchemyRepository
) -> None:
    """Reset one audited episode without erasing its original loss or touching other scopes.

    Given a live loss trip, settled scoped records and unrelated unresolved records,
    When the stopped mode is reset and then later trips again,
    Then the baseline is scoped, the first trip stays audited and only a later trip can arm.
    """
    trip = _loss_trip()
    await tables.trip_loss(trip)
    await _store_keeper_switch(repository, "off")
    other_wallet_scope = replace(_opening().order.scope, wallet_public_id=str(uuid4()))
    other_wallet = replace(_opening(), order=replace(_opening().order, scope=other_wallet_scope))
    rehearsal_scope = replace(_opening().order.scope, mode="dry_run")
    rehearsal = replace(_opening(), order=replace(_opening().order, scope=rehearsal_scope))
    await tables.save([*_previous_settled_round(), other_wallet, rehearsal])
    operator = str(uuid4())
    reset = await tables.reset_loss(
        trip.wallet_public_id,
        trip.mode,
        KeeperLossResetRequest(operator.upper(), " verified flat ", trip.tripped_at),
        now=at("09:07"),
    )
    assert (reset.operator_public_id, reset.reason, reset.baseline_usd) == (
        operator,
        "verified flat",
        Decimal("-1.52325"),
    )
    state = await tables.read_loss_state(trip.wallet_public_id, trip.mode)
    assert state == KeeperLossState(
        None, trip.tripped_at, reset.reset_at, reset.baseline_usd, account_digest=ACCOUNT_DIGEST
    )
    with pytest.raises(KeeperLossResetError, match="predates"):
        await tables.trip_loss(trip)
    subsequent = replace(trip, tripped_at=at("09:08"), result_usd=Decimal("-13.00"))
    with pytest.raises(KeeperLossResetError, match="baseline changed"):
        await tables.trip_loss(subsequent)
    assert await tables.read_loss_state(trip.wallet_public_id, trip.mode) == state
    assert await tables.trip_loss(subsequent, observed_reset_at=reset.reset_at) == subsequent
    assert await tables.trip_loss(replace(subsequent, tripped_at=at("09:09"))) == subsequent
    assert await tables.read_loss_state(trip.wallet_public_id, trip.mode) == replace(
        state, trip=subsequent, last_trip_at=subsequent.tripped_at
    )
    async with repository.session() as session:
        row = await session.get(
            FuturesKeeperLossTrip, (trip.wallet_public_id, trip.mode, trip.tripped_at)
        )
        assert row is not None
        assert (row.reset_at, row.reset_operator_public_id, row.reset_reason, row.baseline_usd) == (
            reset.reset_at,
            operator,
            "verified flat",
            str(reset.baseline_usd),
        )
        persisted_switch = await session.scalar(
            text(
                "SELECT value FROM settings WHERE key='futures_keeper_switch' ORDER BY id DESC LIMIT 1"
            )
        )
    assert persisted_switch == "off"


async def test_loss_trip_rejects_an_observation_based_on_an_earlier_reset(
    tables: KeeperTables, repository: SQLAlchemyRepository
) -> None:
    """Prevent a loss from the previous episode from relatching a cleared scope.

    Given a worker using the baseline of the first operator reset,
    When the operator resets a second episode before the pending loss is stored,
    Then a late observation with a newer wall clock still cannot trip on the old baseline.
    """
    trip = _loss_trip()
    await tables.trip_loss(trip)
    await _store_keeper_switch(repository, "off")
    operator = str(uuid4())
    first = await tables.reset_loss(
        trip.wallet_public_id,
        trip.mode,
        KeeperLossResetRequest(operator, "verified", trip.tripped_at),
        now=at("09:07"),
    )
    next_trip = replace(trip, tripped_at=at("09:08"))
    await tables.trip_loss(next_trip, observed_reset_at=first.reset_at)
    second = await tables.reset_loss(
        trip.wallet_public_id,
        trip.mode,
        KeeperLossResetRequest(operator, "verified again", next_trip.tripped_at),
        now=at("09:09"),
    )
    stale = replace(trip, tripped_at=at("09:10"))
    with pytest.raises(KeeperLossResetError, match="baseline changed"):
        await tables.trip_loss(stale, observed_reset_at=first.reset_at)
    state = await tables.read_loss_state(trip.wallet_public_id, trip.mode)
    assert state == KeeperLossState(
        None,
        next_trip.tripped_at,
        second.reset_at,
        second.baseline_usd,
        account_digest=ACCOUNT_DIGEST,
    )
    assert await tables.trip_loss(stale, observed_reset_at=second.reset_at) == stale


async def test_loss_trip_switch_off_does_not_override_a_reset_and_reenable(
    tables: KeeperTables, repository: SQLAlchemyRepository
) -> None:
    """Version the switch only while a matching live trip owns it.

    Given loss observations from both modes and successive keeper switch revisions,
    When the keeper asks to turn off live and an operator later resets and re-enables it,
    Then only the current live trip can change the active switch.
    """
    trip = _loss_trip()
    rehearsal_trip = await tables.trip_loss(_loss_trip("dry_run"))
    assert not await tables.turn_off_for_loss(rehearsal_trip)
    assert not await tables.turn_off_for_loss(trip)
    await tables.trip_loss(trip)
    assert not await tables.turn_off_for_loss(trip)
    await _store_keeper_switch(repository, "on", is_encrypted=True)
    assert not await tables.turn_off_for_loss(trip)
    await _store_keeper_switch(repository, "dry_run")
    assert not await tables.turn_off_for_loss(trip)
    await _store_keeper_switch(repository, "on")
    assert await tables.turn_off_for_loss(trip)
    assert not await tables.turn_off_for_loss(trip)
    async with repository.session() as session:
        written = await session.execute(
            text("SELECT value, updated_by FROM settings WHERE key=:key ORDER BY id DESC LIMIT 1"),
            {"key": FUTURES_KEEPER_SWITCH},
        )
        assert tuple(written.one()) == ("off", "futures_keeper")
    await tables.reset_loss(
        trip.wallet_public_id,
        trip.mode,
        KeeperLossResetRequest(str(uuid4()), "verified flat", trip.tripped_at),
        now=at("09:07"),
    )
    await _store_keeper_switch(repository, "on", now=datetime.now(UTC))
    assert not await tables.turn_off_for_loss(trip)
    async with repository.session() as session:
        assert (
            await session.scalar(
                text("SELECT value FROM settings WHERE key=:key ORDER BY id DESC LIMIT 1"),
                {"key": FUTURES_KEEPER_SWITCH},
            )
            == "on"
        )


@pytest.mark.parametrize(
    ("switch", "journal", "message"),
    [
        (None, "settled", "explicitly"),
        ("on", "settled", "Switch the selected"),
        ("off", "sent", "unresolved round or order"),
        ("off", "held", "unresolved round or order"),
        ("off", "uncertain_close", "unresolved round or order"),
        ("off", "unanswered_retry", "unresolved round or order"),
        ("off", "future_finished", "unresolved round or order"),
    ],
)
async def test_loss_reset_requires_disabled_mode_and_conclusive_own_journal(
    tables: KeeperTables,
    repository: SQLAlchemyRepository,
    switch: str | None,
    journal: str,
    message: str,
) -> None:
    """Refuse reset while live trading or unresolved keeper exposure still exists.

    Given a latched scope whose switch or keeper records fail reset admission,
    When the owner requests a reset,
    Then the request is refused and the original trip remains current.
    """
    if switch is not None:
        await _store_keeper_switch(repository, switch)
    records = _previous_settled_round()
    if journal == "sent":
        records = records[:1]
    elif journal == "held":
        records = records[:2]
    elif journal == "uncertain_close":
        records = (*records[:3], records[-1])
    elif journal == "unanswered_retry":
        original = records[2]
        retry = replace(original, order=replace(original.order, attempt=2), happened_at=at("09:07"))
        records = (*records, retry)
    elif journal == "future_finished":
        records = (*records[:-1], replace(records[-1], happened_at=at("09:09")))
    await tables.save(records)
    trip = _loss_trip()
    await tables.trip_loss(trip)
    with pytest.raises(KeeperLossResetError, match=message):
        await tables.reset_loss(
            trip.wallet_public_id,
            trip.mode,
            KeeperLossResetRequest(str(uuid4()), "reviewed", trip.tripped_at),
            now=at("09:08"),
        )
    assert (await tables.read_loss_state(trip.wallet_public_id, trip.mode)).trip == trip


@pytest.mark.parametrize("old_enough", [False, True])
async def test_loss_reset_ignores_only_old_lost_closes_in_known_finished_rounds(
    tables: KeeperTables, repository: SQLAlchemyRepository, old_enough: bool
) -> None:
    """Use the same age boundary as the keeper's search for late fills.

    Given: One unanswered close and a later close that fully settled the round's P&L.
    When: An operator resets a trip just before or exactly at NEWS_TIME after the finish.
    Then: The recent missing outcome blocks the reset and the old one permits it.
    """
    opening, accepted, sent, closed, finished = _previous_settled_round()
    retry = replace(sent, order=replace(sent.order, attempt=2), happened_at=at("09:05:15"))
    await tables.save(
        [opening, accepted, sent, retry, replace(closed, order=retry.order), finished]
    )
    trip = await tables.trip_loss(_loss_trip())
    await _store_keeper_switch(repository, "off")
    reset_at = finished.happened_at + NEWS_TIME - timedelta(seconds=0 if old_enough else 1)
    request = KeeperLossResetRequest(str(uuid4()), "verified fills", trip.tripped_at)
    if not old_enough:
        with pytest.raises(KeeperLossResetError, match="unresolved round or order"):
            await tables.reset_loss(trip.wallet_public_id, trip.mode, request, now=reset_at)
        assert (await tables.read_loss_state(trip.wallet_public_id, trip.mode)).trip == trip
    else:
        reset = await tables.reset_loss(trip.wallet_public_id, trip.mode, request, now=reset_at)
        assert reset.baseline_usd == Decimal("-1.52325")


async def test_loss_reset_does_not_report_unrelated_database_errors_as_contention(
    tables: KeeperTables, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the retry message specific to the PostgreSQL lock error.

    Given: The scope-lock call raises an unrelated database error.
    When: An operator tries to reset the active trip.
    Then: The original error is propagated and the trip is preserved.
    """
    trip = await tables.trip_loss(_loss_trip())
    await _store_keeper_switch(repository, "off")
    error = DBAPIError(None, None, ValueError("a different database error"))
    monkeypatch.setattr(database, "lock_keeper_loss_scope", AsyncMock(side_effect=error))
    request = KeeperLossResetRequest(str(uuid4()), "verified fills", trip.tripped_at)
    with pytest.raises(DBAPIError) as caught:
        await tables.reset_loss(trip.wallet_public_id, trip.mode, request, now=at("09:10"))
    assert caught.value is error
    assert (await tables.read_loss_state(trip.wallet_public_id, trip.mode)).trip == trip


async def test_loss_reset_requires_an_active_trip_valid_reason_identity_and_clock(
    tables: KeeperTables, repository: SQLAlchemyRepository
) -> None:
    """Identify stale or invalid operator reset requests before writing audit fields.

    Given the switch is off and a reset is missing evidence or arrives before its trip,
    When trying to reset the selected scope,
    Then each invalid request is refused without modifying its state.
    """
    await _store_keeper_switch(repository, "off")
    trip = _loss_trip()
    operator = str(uuid4())
    with pytest.raises(KeeperLossResetError, match="no active loss trip"):
        await tables.reset_loss(
            trip.wallet_public_id,
            trip.mode,
            KeeperLossResetRequest(operator, "reviewed", trip.tripped_at),
            now=at("09:08"),
        )
    await tables.trip_loss(trip)
    with pytest.raises(KeeperLossResetError, match="valid public IDs"):
        await tables.reset_loss(
            trip.wallet_public_id,
            trip.mode,
            KeeperLossResetRequest("not-a-uuid", "reviewed", trip.tripped_at),
            now=at("09:08"),
        )
    with pytest.raises(KeeperLossResetError, match="reason and an aware clock"):
        await tables.reset_loss(
            trip.wallet_public_id,
            trip.mode,
            KeeperLossResetRequest(operator, " ", trip.tripped_at),
            now=at("09:08"),
        )
    with pytest.raises(KeeperLossResetError, match="clock must be later"):
        await tables.reset_loss(
            trip.wallet_public_id,
            trip.mode,
            KeeperLossResetRequest(operator, "reviewed", trip.tripped_at),
            now=trip.tripped_at,
        )
    assert (await tables.read_loss_state(trip.wallet_public_id, trip.mode)).trip == trip


async def test_unknown_risk_onset_persists_and_due_notices_are_projected(
    tables: KeeperTables, repository: SQLAlchemyRepository, settings: FakeSettings
) -> None:
    """Persist the original unknown-risk time through rereads and the five-minute boundary.

    Given unknown observations in both modes and a separate active live trip,
    When reloading state and checking notices at four minutes and at five minutes,
    Then each mode gets one notice at its original onset until recovery clears it.
    """
    trip = replace(_loss_trip(), wallet_public_id=str(uuid4()))
    await tables.trip_loss(trip)
    wallet = scope_of().wallet_public_id
    since = at("09:00")
    assert await tables.set_loss_unknown(wallet, "live", since)
    assert not await tables.set_loss_unknown(wallet, "live", at("09:01"))
    assert await tables.set_loss_unknown(wallet, "dry_run", since)
    restarted = KeeperTables(repository, settings)
    assert await restarted.read_loss_state(wallet, "live") == KeeperLossState(
        None, unknown_since=since
    )
    assert await list_keeper_loss_notices(repository, at("09:04")) == (
        KeeperLossNotice(trip.wallet_public_id, "trip", trip.tripped_at),
    )
    assert set(await list_keeper_loss_notices(repository, at("09:05"))) == {
        KeeperLossNotice(trip.wallet_public_id, "trip", trip.tripped_at),
        KeeperLossNotice(wallet, "unknown", since),
        KeeperLossNotice(wallet, "unknown", since, "dry_run"),
    }
    assert await restarted.set_loss_unknown(wallet, "live", None)
    assert not await restarted.set_loss_unknown(wallet, "live", None)
    assert await tables.read_loss_state(wallet, "live") == KeeperLossState(None)
    assert set(await list_keeper_loss_notices(repository, at("10:00"))) == {
        KeeperLossNotice(trip.wallet_public_id, "trip", trip.tripped_at),
        KeeperLossNotice(wallet, "unknown", since, "dry_run"),
    }


async def test_loss_rate_returns_none_for_unusable_fx_and_propagates_database_errors(
    tables: KeeperTables, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Limit the fallback to known unusable FX evidence.

    Given a fresh EUR/USD rate followed by missing evidence and a database failure,
    When querying the keeper rate,
    Then only missing evidence maps to None and the database failure propagates.
    """
    reader = AsyncMock(
        side_effect=[
            Decimal("1.12"),
            PriceUnavailableError("fx_snapshot_missing", "EUR/USD"),
            RuntimeError("db unavailable"),
        ]
    )
    monkeypatch.setattr(database, "stored_usd_fx_rate", reader)
    assert await tables.read_loss_usd_rate(MIDNIGHT) == Decimal("1.12")
    assert await tables.read_loss_usd_rate(MIDNIGHT) is None
    with pytest.raises(RuntimeError, match="db unavailable"):
        await tables.read_loss_usd_rate(MIDNIGHT)
    reader.assert_awaited_with(repository, "EUR", MIDNIGHT)


async def test_active_keeper_wallets_are_distinct_and_futures_only(
    tables: KeeperTables, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Project only eligible wallet identities from existing credential discovery.

    Given active Futures and Spot credentials with a duplicated Futures wallet,
    When discovering keeper wallet identities,
    Then the result is sorted, distinct and scoped to Futures.
    """
    credentials = AsyncMock(
        return_value=[
            {"wallet_public_id": "b", "exchange": ExchangeEnum.KRAKEN_FUTURES},
            {"wallet_public_id": "c", "exchange": ExchangeEnum.KRAKEN},
            {"wallet_public_id": "a", "exchange": ExchangeEnum.KRAKEN_FUTURES},
            {"wallet_public_id": "a", "exchange": ExchangeEnum.KRAKEN_FUTURES},
        ]
    )
    monkeypatch.setattr(repository, "list_active_wallet_credentials", credentials)
    assert await tables.active_keeper_wallets(MIDNIGHT) == ("a", "b")
    credentials.assert_awaited_once_with(MIDNIGHT)


async def test_loss_reset_waits_for_newly_committed_unresolved_order(
    tables: KeeperTables, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Check settled baseline against the journal after the prior writer commits.

    Given an unresolved live sent record being stored under the loss scope's write fence,
    When the stopped keeper's reset waits for that transaction,
    Then the reset sees the record, refuses, and leaves the original trip active.
    """
    trip = _loss_trip()
    await tables.trip_loss(trip)
    await _store_keeper_switch(repository, "off")
    entered = asyncio.Event()

    async def begin_reset(session: AsyncSession) -> None:
        """Signal that the reset asks for the writer's reservation."""
        entered.set()
        await begin_scd2_write(session)

    async def reset_attempt() -> None:
        """Require the completed older write to prevent admission."""
        with pytest.raises(KeeperLossResetError, match="unresolved round or order"):
            await tables.reset_loss(
                trip.wallet_public_id,
                trip.mode,
                KeeperLossResetRequest(str(uuid4()), "verified", trip.tripped_at),
                now=at("09:10"),
            )

    monkeypatch.setattr(database, "begin_scd2_write", begin_reset)
    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks, repository.session() as writer:
        await begin_scd2_write(writer)
        await lock_keeper_loss_scope(writer, trip.wallet_public_id, trip.mode)
        await insert_keeper_records(writer, [_opening()])
        waiting = tasks.create_task(reset_attempt())
        await entered.wait()
        assert not waiting.done()
        await writer.commit()
    assert (await tables.read_loss_state(trip.wallet_public_id, trip.mode)).trip == trip


async def test_old_reset_replay_keeps_new_trip_and_current_unknown_interval(
    tables: KeeperTables, repository: SQLAlchemyRepository
) -> None:
    """Clear unknown risk atomically while refusing resets aimed at earlier trips.

    Given: A disabled wallet with a trip and an unknown-risk row.
    When: The exact trip is reset, a new one is stored, and the old command is repeated.
    Then: The first reset clears the unknown row and the replay preserves the newer evidence.
    """
    trip = await tables.trip_loss(_loss_trip())
    await _store_keeper_switch(repository, "off")
    await tables.set_loss_unknown(trip.wallet_public_id, trip.mode, at("09:05"))
    request = KeeperLossResetRequest(str(uuid4()), "verified flat", trip.tripped_at)
    reset = await tables.reset_loss(trip.wallet_public_id, trip.mode, request, now=at("09:06"))
    cleared = await tables.read_loss_state(trip.wallet_public_id, trip.mode)
    assert cleared.unknown_since is None
    with pytest.raises(KeeperLossResetError, match="another account"):
        await tables.trip_loss(
            replace(trip, tripped_at=at("09:07"), account_digest="2" * 64),
            observed_reset_at=reset.reset_at,
        )
    newer = replace(trip, tripped_at=at("09:07"))
    await tables.trip_loss(newer, observed_reset_at=reset.reset_at)
    await tables.set_loss_unknown(trip.wallet_public_id, trip.mode, at("09:08"))
    with pytest.raises(KeeperLossResetError, match="expected keeper loss trip"):
        await tables.reset_loss(trip.wallet_public_id, trip.mode, request, now=at("09:09"))
    current = await tables.read_loss_state(trip.wallet_public_id, trip.mode)
    assert (current.trip, current.unknown_since) == (newer, at("09:08"))


@pytest.mark.parametrize("has_active_trip", [False, True])
async def test_unknown_finished_round_requires_explicit_audited_acceptance(
    tables: KeeperTables, repository: SQLAlchemyRepository, has_active_trip: bool
) -> None:
    """Audit the unknown P&L exception even when no loss trip could be measured.

    Given: A finished round with missing fills and no proven last open loss.
    When: The operator disables its mode and explicitly names this round with a reason.
    Then: Future evidence can use zero P&L plus its known fees, with a durable audit and no replay.
    """
    opening, accepted, _, _, finished = _previous_settled_round()
    await tables.save([opening, accepted, finished])
    wallet = opening.order.scope.wallet_public_id
    round_id = opening.order.client_order_id
    await _store_keeper_switch(repository, "off")
    observation = KeeperLossObservation(
        wallet, "live", ACCOUNT_DIGEST, at("09:07"), {}, (round_id,)
    )
    assert await tables.record_loss_rounds(observation) == {}
    different_account = replace(observation, account_digest="2" * 64)
    assert await tables.record_loss_rounds(different_account) == {}
    trip = await tables.trip_loss(_loss_trip()) if has_active_trip else None
    expected_trip = None if trip is None else trip.tripped_at
    request = KeeperLossResetRequest(
        str(uuid4()), "verified flat at venue", expected_trip, (round_id,)
    )
    wrong_round = replace(request, accept_unknown_rounds=(str(uuid4()),))
    with pytest.raises(KeeperLossResetError, match="no longer has unknown"):
        await tables.reset_loss(wallet, "live", wrong_round, now=at("09:08"))
    await tables.reset_loss(wallet, "live", request, now=at("09:08"))
    assert await tables.record_loss_rounds(observation) == {round_id: Decimal(0)}
    with pytest.raises(KeeperLossResetError, match="already accepted|no active loss trip"):
        await tables.reset_loss(wallet, "live", request, now=at("09:09"))
    async with repository.session() as session:
        persisted = await session.get(FuturesKeeperLossRound, (wallet, "live", round_id))
        assert persisted is not None
        assert (persisted.accepted_at, persisted.accepted_by, persisted.acceptance_reason) == (
            at("09:08"),
            request.operator_public_id,
            request.reason,
        )


async def test_old_unknown_round_is_discovered_by_one_pass_with_switch_off(
    tables: KeeperTables, repository: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Explain why journals carried over from before 0098 need one keeper pass.

    Given: An unknown historical round and no stored loss observation for it.
    When: Acceptance is requested before and after the disabled keeper runs one pass.
    Then: The initial refusal tells the operator to run a pass, and the same request then works.
    """
    opening, accepted, _, _, finished = _previous_settled_round()
    await tables.save([opening, accepted, finished])
    await _store_keeper_switch(repository, "off")
    wallet = opening.order.scope.wallet_public_id
    round_id = opening.order.client_order_id
    request = KeeperLossResetRequest(str(uuid4()), "checked the venue", None, (round_id,))
    with pytest.raises(KeeperLossResetError, match="one pass before accepting"):
        await tables.reset_loss(wallet, "live", request, now=at("09:07"))

    clock = FakeClock(at("09:08"))
    venue = FakeKraken(FakeTables(), clock)
    monkeypatch.setattr(tables, "read_account_digest", AsyncMock(return_value=ACCOUNT_DIGEST))
    keeper = FuturesTargetKeeper(tables, venue, wallet, clock)
    await keeper.make_pass()
    assert not venue.sent and not venue.accounts_read
    await tables.reset_loss(wallet, "live", request, now=at("09:09"))


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_postgres_loss_store_reset_and_switch_use_the_same_episode(
    postgres_repository: SQLAlchemyRepository, settings: FakeSettings
) -> None:
    """Exercise native PostgreSQL trip, notice, switch and reset transactions.

    Given: A committed trip, unknown interval, settled result and a switch selecting rehearsal.
    When: The keeper attempts a switch change and an operator resets the exact trip.
    Then: Rehearsal is preserved, the matching live switch disables, and reset clears unknown risk.
    """
    tables = KeeperTables(postgres_repository, settings)
    trip = await tables.trip_loss(_loss_trip())
    await tables.save(_previous_settled_round())
    await tables.set_loss_unknown(trip.wallet_public_id, trip.mode, at("09:05"))
    assert {
        notice.kind for notice in await list_keeper_loss_notices(postgres_repository, at("09:10"))
    } == {"trip", "unknown"}
    await _store_keeper_switch(postgres_repository, "dry_run")
    assert not await tables.turn_off_for_loss(trip)
    await _store_keeper_switch(postgres_repository, "on")
    assert await tables.turn_off_for_loss(trip)
    reset = await tables.reset_loss(
        trip.wallet_public_id,
        trip.mode,
        KeeperLossResetRequest(str(uuid4()), "verified ledger", trip.tripped_at),
        now=at("09:11"),
    )
    state = await tables.read_loss_state(trip.wallet_public_id, trip.mode)
    assert (state.trip, state.unknown_since, state.baseline_usd) == (
        None,
        None,
        Decimal("-1.52325"),
    )
    assert reset.tripped_at == trip.tripped_at
    assert await list_keeper_loss_notices(postgres_repository, at("09:11")) == ()
    async with postgres_repository.session() as session:
        assert (
            await session.scalar(
                select(Setting.value)
                .where(Setting.key == FUTURES_KEEPER_SWITCH)
                .order_by(Setting.id.desc())
                .limit(1)
            )
            == "off"
        )

    opening = _opening()
    opening = replace(opening, order=replace(opening.order, round_number=1))
    await tables.set_foreign_position(trip.wallet_public_id, at("09:12"), present=True)
    assert not await tables.claim_live_opening(opening)
    assert await list_keeper_loss_notices(postgres_repository, at("09:12")) == (
        KeeperLossNotice(trip.wallet_public_id, "foreign_position", at("09:12")),
    )
    await tables.set_foreign_position(trip.wallet_public_id, at("09:13"), present=False)
    assert (
        await tables.read_loss_state(trip.wallet_public_id, "live")
    ).foreign_position_since is None
    assert await list_keeper_loss_notices(postgres_repository, at("09:13")) == (
        KeeperLossNotice(trip.wallet_public_id, "foreign_position", at("09:12")),
    )
    assert await tables.claim_live_opening(opening)


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_postgres_reset_fences_late_fill_without_holding_a_close(
    postgres_repository: SQLAlchemyRepository,
    settings: FakeSettings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Hold the reset snapshot stable while an ordinary close can still go out.

    Given: A reset that read a settled round, and another wallet with a due close.
    When: A late fill and the other wallet's close records contend before the reset commits.
    Then: The fill waits, the close leaves with records in memory, and both can persist later.
    """
    tables = KeeperTables(postgres_repository, settings)
    trip = await tables.trip_loss(_loss_trip())
    await _store_keeper_switch(postgres_repository, "off")
    settled = _previous_settled_round()
    late = replace(settled[3], event=f"{FILL_PREFIX}late", fee=Decimal("0.10"))
    other_wallet = str(uuid4())
    other_open = tuple(
        replace(
            record,
            order=replace(
                record.order, scope=replace(record.order.scope, wallet_public_id=other_wallet)
            ),
        )
        for record in settled[:2]
    )
    await tables.save([*settled, *other_open])
    clock = FakeClock(at("15:00"))
    venue = FakeKraken(FakeTables(), clock)
    venue.sizes[ETH] = LOT
    keeper = FuturesTargetKeeper(tables, venue, other_wallet, clock)
    read, resume = asyncio.Event(), asyncio.Event()
    baseline = database._loss_reset_baseline

    async def pause_after_read(
        session: AsyncSession,
        rounds: Sequence[KeeperRound],
        state: KeeperLossState,
        accepted: set[str],
        now: datetime,
    ) -> Decimal:
        """Hold the lock after computing the baseline and before auditing it."""
        value = await baseline(session, rounds, state, accepted, now)
        read.set()
        await resume.wait()
        return value

    monkeypatch.setattr(database, "_loss_reset_baseline", pause_after_read)
    request = KeeperLossResetRequest(str(uuid4()), "verified flat", trip.tripped_at)
    reset = asyncio.create_task(
        tables.reset_loss(trip.wallet_public_id, trip.mode, request, now=at("09:10"))
    )
    try:
        await asyncio.wait_for(read.wait(), 1)
        async with postgres_repository.session() as writer:
            await writer.execute(text("SET LOCAL lock_timeout = '100ms'"))
            with pytest.raises(DBAPIError) as blocked:
                await insert_keeper_records(writer, [late])
            assert getattr(blocked.value.orig, "sqlstate", None) == "55P03"
        await asyncio.wait_for(keeper.make_pass(), 1)
        [sent] = venue.sent
        assert (sent.order.purpose, sent.happened_at) == ("close", at("15:00"))
        assert any(RECORDS_UNSAVED in status.troubles for status in keeper.statuses)
    finally:
        resume.set()
        assert (await reset).baseline_usd == Decimal("-1.52325")
    assert await tables.save([late]) == 1
    await keeper.make_pass()
    records = (await tables.load("live"))[sent.order.scope]
    assert [record.event for record in records if record.order == sent.order] == [SENT, ACCEPTED]


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_postgres_busy_journal_refuses_reset_without_changing_trip(
    postgres_repository: SQLAlchemyRepository, settings: FakeSettings
) -> None:
    """Give an in-flight journal write priority over an operator reset.

    Given: A journal writer that holds its transaction open.
    When: The operator attempts to reset a scoped trip.
    Then: The attempt fails promptly and the trip remains active.
    """
    tables = KeeperTables(postgres_repository, settings)
    trip = await tables.trip_loss(_loss_trip())
    await _store_keeper_switch(postgres_repository, "off")
    request = KeeperLossResetRequest(str(uuid4()), "checked the venue", trip.tripped_at)
    async with postgres_repository.session() as writer:
        await insert_keeper_records(writer, _previous_settled_round())
        with pytest.raises(KeeperLossResetError, match="busy. Retry the reset"):
            await asyncio.wait_for(
                tables.reset_loss(trip.wallet_public_id, trip.mode, request, now=at("09:10")), 1
            )
        await writer.commit()
    assert (await tables.read_loss_state(trip.wallet_public_id, trip.mode)).trip == trip
    assert (
        await tables.reset_loss(trip.wallet_public_id, trip.mode, request, now=at("09:10"))
    ).baseline_usd == Decimal("-1.52325")


async def test_last_open_loss_survives_stale_marks_and_finished_round_replays(
    tables: KeeperTables,
) -> None:
    """Preserve the latest proven open loss as the basis for an unknown finish.

    Given: A round with a current mark followed by a stale observation.
    When: The finish becomes unknown and another open mark arrives afterwards.
    Then: The stored fallback remains the last proven loss before the finish.
    """
    opening = _opening()
    scope = opening.order.scope
    round_id = opening.order.client_order_id
    mark = KeeperLossObservation(
        scope.wallet_public_id, scope.mode, ACCOUNT_DIGEST, at("09:04"), {round_id: Decimal(-3)}, ()
    )
    assert await tables.record_loss_rounds(mark) == {}
    older = replace(mark, at=at("09:03"), open_losses={round_id: Decimal(-1)})
    assert await tables.record_loss_rounds(older) == {}
    finished = replace(mark, at=at("09:05"), open_losses={}, unknown_rounds=(round_id,))
    assert await tables.record_loss_rounds(finished) == {round_id: Decimal(-3)}
    late = replace(mark, at=at("09:06"), open_losses={round_id: Decimal(-7)})
    assert await tables.record_loss_rounds(late) == {}
    assert await tables.record_loss_rounds(finished) == {round_id: Decimal(-3)}


@pytest.mark.parametrize("account_mismatch", [False, True], ids=["unknown", "account"])
@pytest.mark.parametrize("mode", ["live", "dry_run"])
async def test_stored_loss_flag_fences_claims_until_it_clears(
    tables: KeeperTables, mode: KeeperMode, account_mismatch: bool
) -> None:
    """Accept no opening while the store says that nobody knows the loss.

    Given: A stored unknown loss or wrong account of one wallet and mode.
    When: An opening is claimed before and after a later look clears that flag.
    Then: The first claim is refused without a record, and the second one is accepted.
    """
    opening = _opening()
    scope = replace(opening.order.scope, mode=mode)
    record = replace(opening, order=replace(opening.order, scope=scope))
    claim = tables.claim_live_opening if mode == "live" else tables.claim_rehearsal_opening
    await tables.set_loss_unknown(
        scope.wallet_public_id, mode, at("09:02"), account_mismatch=account_mismatch
    )
    assert not await claim(record)
    assert await tables.load(mode) == {}
    await tables.set_loss_unknown(scope.wallet_public_id, mode, None)
    assert await claim(record)


async def test_outside_position_episode_fences_live_claim_until_it_clears(
    tables: KeeperTables,
) -> None:
    """Keep the outside-position fence independent of mode and loss trips.

    Given: A live keeper wallet with a durable outside-position observation.
    When: The same episode is observed again and later clears.
    Then: New live claims wait for clearing and the episode retains its first timestamp.
    """
    opening = _opening()
    wallet = opening.order.scope.wallet_public_id
    first = at("09:03")
    await tables.set_foreign_position(wallet, first, present=True)
    await tables.set_foreign_position(wallet, at("09:04"), present=True)
    live = await tables.read_loss_state(wallet, "live")
    assert live.trip is None and live.foreign_position_since == first
    assert (await tables.read_loss_state(wallet, "dry_run")).foreign_position_since is None
    assert not await tables.claim_live_opening(opening)
    await tables.set_foreign_position(wallet, at("09:02"), present=False)
    assert not await tables.claim_live_opening(opening)
    await tables.set_foreign_position(wallet, at("09:05"), present=False)
    assert await tables.claim_live_opening(opening)
