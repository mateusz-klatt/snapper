"""Verify the database side of the futures target keeper on a real SQLite file."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.schema import CreateSchema
from sqlalchemy.schema import DropSchema

from snapper.application.futures_keeper import database
from snapper.application.futures_keeper.database import KeeperTables
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_LIVE_EXIT
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REHEARSAL
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_REQUEST
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import LiveExitIntent
from snapper.application.futures_keeper.settings import read_live_exit
from snapper.application.futures_keeper.settings import read_request
from snapper.application.futures_keeper.settings import read_target
from snapper.application.services.settings import SettingsService
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import read_fenced_live_halt
from snapper.core.futures_keeper_requests import KeeperRequestEnvironment
from snapper.core.futures_keeper_requests import KeeperVerifiedAccount
from snapper.core.futures_keeper_requests import NewKeeperCloseRequest
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_order_risk import LIVE_TRADING_MODE
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSideEnum
from snapper.data.models import Base
from snapper.data.models import Control
from snapper.data.models import FuturesKeeperRecord
from snapper.data.models import LiveHaltLatch
from snapper.data.models import Signal
from snapper.data.models import Symbol
from snapper.data.repository import SQLAlchemyRepository
from tests.application.futures_keeper.fakes import BTC
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import MIDNIGHT
from tests.application.futures_keeper.fakes import OWNER_ACTOR
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import FakeSettings
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import default_live_binding
from tests.application.futures_keeper.fakes import scope_of
from tests.data.test_apns_admission_pg_witness import _SKIP_REASON
from tests.data.test_apns_admission_pg_witness import _WITNESS_URL
from tests.helpers.live_admission import live_halt_row

BUY, SELL = TradeSideEnum.BUY, TradeSideEnum.SELL
SESSION = "01975a8b-3c7d-7000-8000-bbbbbbbbbbbb"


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
    """Read active settings from the database while ignoring retired ``futures_keeper_request``.

    Given: Switch, targets, rehearsal, and a legacy ``futures_keeper_request`` in settings.
    When: The instructions are read.
    Then: Switch, targets, and rehearsal are returned, and the legacy live request is ignored.
    """
    settings.values |= {
        FUTURES_KEEPER_SWITCH: "on",
        FUTURES_KEEPER_TARGETS: {ETH: TARGET},
        FUTURES_KEEPER_REQUEST: {"side": "buy"},
        FUTURES_KEEPER_REHEARSAL: {"side": "sell"},
    }
    expected = KeeperInstructions("on", {ETH: TARGET}, None, None, {"side": "sell"})
    assert await tables.read_instructions() == expected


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
                    for model in (Control, FuturesKeeperRecord, LiveHaltLatch)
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
    """Store rehearsal requests in settings and refuse live writes to the retired setting.

    Given: No request.
    When: A dry-run rehearsal request is stored, followed by a live request via ``save_request``.
    Then: The rehearsal persists in ``futures_keeper_rehearsal`` and the live write raises ValueError.
    """
    await tables.save_request(_request())
    stored = (await tables.read_instructions()).rehearsal
    assert read_request(stored, scope_of(mode="dry_run")) == _request()
    assert settings.writers == {FUTURES_KEEPER_REHEARSAL: "desk"}
    real = _request().model_copy(update={"mode": "live"})
    with pytest.raises(ValueError, match="durable request store"):
        await tables.save_request(real)
    assert FUTURES_KEEPER_REQUEST not in settings.values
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


async def test_legacy_live_close_carries_through_and_live_exit_persists(
    tables: KeeperTables, settings: FakeSettings
) -> None:
    """Carry pre-cutover close-only live requests across upgrade and persist scoped exits.

    Given: A legacy ``futures_keeper_request`` holding a close-only live ``flat`` (``side=None``),
        and a validated :class:`LiveExitIntent`.
    When: ``read_instructions`` and ``save_live_exit`` run.
    Then: The legacy close-only live request is preserved in ``instructions.request``, while
        ``save_live_exit`` writes and merges per-contract entries in ``futures_keeper_live_exit``.
    """
    legacy_close = {
        "instrument": ETH,
        "mode": "live",
        "side": None,
        "size": None,
        "asked_at": at("10:00").isoformat(),
        "asked_by": "pre-upgrade-operator",
    }
    settings.values[FUTURES_KEEPER_REQUEST] = legacy_close
    instructions = await tables.read_instructions()
    assert instructions.request == legacy_close
    assert instructions.request_for("live") == legacy_close

    settings.values[FUTURES_KEEPER_REQUEST] = {
        "instrument": ETH,
        "mode": "live",
        "asked_at": at("10:00").isoformat(),
        "asked_by": "missing-side",
    }
    assert (await tables.read_instructions()).request is None

    legacy_rehearsal_close = {
        "instrument": ETH,
        "mode": "dry_run",
        "side": None,
        "size": None,
        "asked_at": at("10:00").isoformat(),
        "asked_by": "pre-upgrade-rehearsal",
    }
    settings.values[FUTURES_KEEPER_REQUEST] = legacy_rehearsal_close
    rehearsal_instructions = await tables.read_instructions()
    assert rehearsal_instructions.request == legacy_rehearsal_close
    assert rehearsal_instructions.request_for("dry_run") == legacy_rehearsal_close
    assert rehearsal_instructions.request_for("live") is None

    intent = LiveExitIntent(
        wallet_public_id=scope_of().wallet_public_id,
        native_account_id="acc-live",
        environment="production",
        instrument=ETH,
        trading_day=at("10:00").date(),
        round_number=0,
        first_sent_client_order_id="cid-strat-0",
        asked_at=at("10:05"),
        asked_by="operator",
    )
    await tables.save_live_exit(intent)
    after = await tables.read_instructions()
    assert FUTURES_KEEPER_LIVE_EXIT in settings.values
    assert read_live_exit(after.live_exits, scope_of()) == intent


async def test_enqueue_live_close_persists_child_and_exit_intent_atomically(
    repository: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Commit child close request and ``futures_keeper_live_exit`` inside one transaction.

    Given: A real ``SettingsService`` backed by ``repository`` and an open manual request
        with a committed opening ``SENT`` record.
    When: ``enqueue_live_close`` rolls back on commit failure, and then succeeds on retry.
    Then: The failed commit persists neither the child close nor ``futures_keeper_live_exit``,
        and the succeeding commit persists both atomically.
    """
    real_settings = SettingsService(repository.db_url, "")
    real_tables = KeeperTables(repository, real_settings)
    binding = default_live_binding()
    now = at("10:00")
    opened = await real_tables.enqueue_live_open(
        NewKeeperOpenRequest(
            binding=binding,
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            instrument=ETH,
            side=TradeSideEnum.BUY,
            size=Decimal("0.005"),
            reference_price=Decimal(1600),
            reference_price_at=now,
            idempotency_key="atomic-open-1",
        ),
        now=now,
    )
    claimed = await real_tables.claim_live_request(
        binding.account_slot("live"), binding.wallet_public_id, now=now
    )
    assert claimed is not None and claimed.public_id == opened.public_id
    order = KeeperOrder(
        KeeperScope(binding.wallet_public_id, "live", ETH), now.date(), 1, "open", 1
    )
    sent = KeeperRecord(
        order, SENT, TradeSideEnum.BUY, Decimal("0.005"), now, Decimal(1600), ends_at=at("11:00")
    )
    assert await real_tables.claim_live_opening(
        sent, manual_request_id=opened.public_id, key=binding, now=now
    )
    await real_tables.mark_live_open(opened.public_id, now=now)

    close_req = NewKeeperCloseRequest(
        binding=binding,
        requested_by_user_public_id=OWNER_ACTOR,
        mode="live",
        parent_open_public_id=opened.public_id,
        idempotency_key="atomic-close-1",
    )

    async def fail_stage(*args: object, **kwargs: object) -> tuple[JsonObject, str]:
        """Inject a failure after ``enqueue_close_request`` flushed, before commit."""
        _ = (args, kwargs)
        raise RuntimeError("stage failed before commit")

    monkeypatch.setattr(real_settings, "stage_futures_keeper_live_exit", fail_stage)
    with pytest.raises(RuntimeError, match="stage failed before commit"):
        await real_tables.enqueue_live_close(close_req, now=at("10:05"))
    assert (
        await real_tables.find_live_request_by_idempotency_key(OWNER_ACTOR, "atomic-close-1")
        is None
    )
    assert await real_settings.get_setting_fresh(FUTURES_KEEPER_LIVE_EXIT) is None

    monkeypatch.undo()
    stored = await real_tables.enqueue_live_close(close_req, now=at("10:05"))
    assert stored.action == "close"
    replayed = await real_tables.enqueue_live_close(close_req, now=at("10:05"))
    assert replayed.public_id == stored.public_id
    persisted = await real_settings.get_setting_fresh(FUTURES_KEEPER_LIVE_EXIT)
    parsed = read_live_exit(persisted, KeeperScope(binding.wallet_public_id, "live", ETH))
    assert parsed is not None
    assert parsed.first_sent_client_order_id == order.client_order_id
    assert await real_tables.replace_rehearsal(_request(), None) is True


async def test_concurrent_flat_preserves_other_contract_exit_and_monotonic_repair(
    repository: SQLAlchemyRepository,
) -> None:
    """Preserve competing contract exits under locked merge and prevent stale same-key overwrite.

    Given: A real ``SettingsService`` and ``KeeperTables`` with an ETH live exit at 10:05.
    When: A competing BTC cutoff writes via ``save_live_exit`` at 10:06 and a delayed ETH
        repair tries to write an older 10:02 intent.
    Then: Both ETH (10:05) and BTC (10:06) intents remain stored and the stale 10:02 ETH
        write does not regress the newer 10:05 ETH exit.
    """
    real_settings = SettingsService(repository.db_url, "")
    real_tables = KeeperTables(repository, real_settings)
    binding = default_live_binding()
    eth_new = LiveExitIntent(
        wallet_public_id=binding.wallet_public_id,
        native_account_id=binding.native_account_id,
        environment="production",
        instrument=ETH,
        asked_at=at("10:05"),
        asked_by=OWNER_ACTOR,
    )
    btc_cut = LiveExitIntent(
        wallet_public_id=binding.wallet_public_id,
        native_account_id=binding.native_account_id,
        environment="production",
        instrument=BTC,
        asked_at=at("10:06"),
        asked_by=OWNER_ACTOR,
    )
    eth_old = eth_new.model_copy(update={"asked_at": at("10:02")})
    await asyncio.gather(
        real_tables.save_live_exit(eth_new),
        real_tables.save_live_exit(btc_cut),
    )
    await real_tables.save_live_exit(eth_old)
    raw = await real_settings.get_setting_fresh(FUTURES_KEEPER_LIVE_EXIT)
    assert read_live_exit(raw, KeeperScope(binding.wallet_public_id, "live", ETH)) == eth_new
    assert read_live_exit(raw, KeeperScope(binding.wallet_public_id, "live", BTC)) == btc_cut


async def test_resolve_live_running_account_supports_custom_and_direct_verification(
    repository: SQLAlchemyRepository,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify running-account fallback via custom resolver and direct Kraken key verification.

    Given: A ``KeeperTables`` instance with (1) an injected custom resolver and (2) the
        default direct credential + venue ``read_account_uid`` path across valid, mismatched,
        invalid-environment, missing-secret, and failing venue responses.
    When: ``resolve_live_running_account`` runs for each case.
    Then: Valid verifications return ``KeeperVerifiedAccount`` and every invalid or failing
        case degrades cleanly to None without raising.
    """
    binding = default_live_binding()
    expected = KeeperVerifiedAccount(
        binding.wallet_public_id, binding.native_account_id, "production"
    )

    async def custom_resolver(
        _wallet: str | None, _env: KeeperRequestEnvironment | None
    ) -> KeeperVerifiedAccount | None:
        """Return a fixed verified running account."""
        return expected

    tables_custom = KeeperTables(
        repository, FakeSettings(), running_account_resolver=custom_resolver
    )
    assert await tables_custom.resolve_live_running_account() == expected

    tables_direct = KeeperTables(repository, FakeSettings())
    monkeypatch.setattr(
        database,
        "resolve_single_live_wallet_id",
        lambda _session, _wallet: asyncio.sleep(0, result=binding.wallet_public_id),
    )
    creds_box: list[dict[str, str]] = [
        {"api_key": "k", "api_secret": "s", "environment": "production"}
    ]

    class _FakeCredResolver:
        """Stub credential resolver returning controlled envelopes."""

        def __init__(self, _repo: object) -> None:
            """Ignore repository."""

        async def get_credentials(self, **_kwargs: object) -> dict[str, str]:
            """Return the current test credential dict."""
            return creds_box[0]

    uid_box: list[str | Exception] = [binding.native_account_id]

    class _FakeVenue:
        """Stub Kraken Futures keeper venue for direct key verification."""

        def __init__(self, _k: str, _s: str, *, sandbox: bool = False) -> None:
            """Ignore API keys."""
            _ = sandbox

        async def read_account_uid(self) -> str:
            """Return the configured UID or raise the configured error."""
            outcome = uid_box[0]
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

        def close(self) -> None:
            """No-op close."""

    monkeypatch.setattr(database, "CredentialResolver", _FakeCredResolver)
    monkeypatch.setattr(database, "KrakenFuturesKeeperVenue", _FakeVenue)
    assert await tables_direct.resolve_live_running_account() == expected
    assert await tables_direct.resolve_live_running_account(environment="demo") is None

    creds_box[0] = {"api_key": "k", "api_secret": "s", "environment": "staging"}
    assert await tables_direct.resolve_live_running_account() is None

    creds_box[0] = {"api_key": "", "api_secret": "s", "environment": "production"}
    assert await tables_direct.resolve_live_running_account() is None

    creds_box[0] = {"api_key": "k", "api_secret": "s", "environment": "production"}
    uid_box[0] = RuntimeError("network down")
    assert await tables_direct.resolve_live_running_account() is None
