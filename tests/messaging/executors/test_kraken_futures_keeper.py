"""Verify that the futures executor runs the loop of the futures target keeper."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from loguru import logger

from snapper.application.futures_keeper.funding import KeeperFundingReader
from snapper.application.futures_keeper.funding import KrakenFundingSource
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.core.execution_route_authority import client_selection_digest
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.types import OrderExchange
from snapper.core.types import TradeSideEnum
from snapper.data import futures_keeper_loss_store
from snapper.data.futures_keeper_loss_store import KeeperLossTrip
from snapper.data.futures_keeper_loss_store import list_keeper_loss_notices
from snapper.data.futures_target_keeper_store import load_records
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.errors import VenueUnavailableError
from snapper.infrastructure.exchanges.implementations.kraken_futures import (
    KrakenFuturesExchangeClient,
)
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryCredential
from snapper.infrastructure.exchanges.kraken_futures_keeper_history import KrakenHistoryEnvironment
from snapper.infrastructure.network.egress_context import EgressIdentity
from snapper.infrastructure.network.egress_context import current_egress_identity
from snapper.infrastructure.network.egress_context import executor_egress_scope
from snapper.messaging.executors import kraken_futures as module
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.executors.kraken_futures import KrakenFuturesOrderExecutor
from tests.application.futures_keeper.fakes import ACCOUNT_DIGEST
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import WALLET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeSettings
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import at
from tests.helpers.native_account_authority import capture_native_account_read
from tests.helpers.native_account_authority import native_authority_scenario
from tests.helpers.native_account_authority import native_authority_uuid
from tests.helpers.native_account_authority import rotate_native_credential

KEY, SECRET = "a key", "a secret"


class _Kraken(FakeKraken):
    """The connection of the loop, with everything that the executor does to it."""

    def __init__(self, clock: FakeClock) -> None:
        """Start without a request."""
        super().__init__(FakeTables(), clock)
        self.identities: set[EgressIdentity | None] = set()
        self.made_with: list[tuple[str, str, bool]] = []
        self.closings = 0

    def connect(self, key: str, secret: str, *, sandbox: bool) -> _Kraken:
        """Stand in for the class of the real connection."""
        self.made_with.append((key, secret, sandbox))
        return self

    async def read_position(self, instrument: str) -> KeeperPosition:
        """Remember who asked."""
        self.identities.add(current_egress_identity())
        return await super().read_position(instrument)

    def close(self) -> None:
        """Count the calls."""
        self.closings += 1


class _Funding(KeeperFundingReader):
    """The reader of the funding, which never asks Kraken here."""

    passes: int = 0

    async def make_pass(self) -> None:
        """Count the passes."""
        self.passes += 1


class _Desk:
    """A futures executor with a real database, whose other loops don't run."""

    def __init__(self, repository: SQLAlchemyRepository) -> None:
        """Prepare everything that ``start()`` prepares before it starts the loops."""
        self.clock = FakeClock(at("09:03"))
        self.kraken = _Kraken(self.clock)
        self.repository = repository
        self.settings = FakeSettings()
        self.settings.values = {FUTURES_KEEPER_SWITCH: "off", FUTURES_KEEPER_TARGETS: {ETH: TARGET}}
        self.executor = KrakenFuturesOrderExecutor(wallet_public_id=WALLET)
        self.executor.running = True
        self.executor.repository = repository
        self.executor._settings_service = self.settings
        self.executor._credentials = {"api_key": KEY, "api_secret": SECRET}

    @property
    def keeper(self) -> FuturesTargetKeeper:
        """Return the loop that the executor has made."""
        assert self.executor._futures_keeper is not None
        return self.executor._futures_keeper

    @property
    def funding(self) -> _Funding:
        """Return the reader of the funding that the executor has made."""
        assert isinstance(self.executor._futures_funding, _Funding)
        return self.executor._futures_funding

    def has_passed(self) -> bool:
        """Move the clock, and report whether the loop has ended a pass since."""
        self.clock.move_to("09:04")
        return self.keeper.passed_at == at("09:04")

    async def run_until(self, is_done: Callable[[], bool]) -> None:
        """Run the executor's loops inside its identity until something is true."""
        with executor_egress_scope(
            exchange="kraken_futures", operation="client_lifecycle", prefer_vpn=False
        ):
            tasks = self.executor._create_supervised_tasks(True)
        try:
            async with asyncio.timeout(20):
                while not is_done():
                    await asyncio.sleep(0.01)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


@pytest.fixture
async def desk(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Desk]:
    """Provide the executor. No test may end with an order at Kraken."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'desk.db').as_posix()}")
    await repository.create_all()
    created = _Desk(repository)
    monkeypatch.setattr(module, "KrakenFuturesKeeperVenue", created.kraken.connect)
    monkeypatch.setattr(module, "KeeperFundingReader", _Funding)
    monkeypatch.setattr(module, "_our_clock", created.clock)
    monkeypatch.setattr(
        ExchangeExecutorService, "_create_supervised_tasks", MagicMock(side_effect=lambda _: [])
    )
    try:
        yield created
        assert created.kraken.sent == []
    finally:
        await repository.engine.dispose()


async def test_executor_rehearses_what_the_strategy_wants(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Connect the loop to the executor's account, database, settings and route.

    Given: The switch on ``dry_run`` and a strategy that wants a position.
    When: The executor runs its loops until the loop has made a pass, and stops.
    Then: The rehearsed order is in the database, and Kraken got none. Every request ran
        inside the private identity of the executor, and the connection is closed.
    """
    desk.settings.values[FUTURES_KEEPER_SWITCH] = "dry_run"
    wish = KeeperWish(TradeSideEnum.BUY, at("09:02"), "the strategy wants a position")
    monkeypatch.setattr(module.KeeperTables, "read_wish", AsyncMock(return_value=wish))
    monkeypatch.setattr(
        module.KeeperTables, "read_account_digest", AsyncMock(return_value=ACCOUNT_DIGEST)
    )
    await desk.run_until(lambda: bool(desk.keeper.statuses))
    [records] = (await load_records(desk.repository, "dry_run")).values()
    assert [(record.event, record.order.scope.wallet_public_id) for record in records] == [
        (SENT, WALLET),
        (ACCEPTED, WALLET),
    ]
    assert desk.kraken.identities == {
        EgressIdentity("kraken_futures", "private", "executor", "client_lifecycle")
    }
    assert desk.kraken.made_with == [(KEY, SECRET, False)]
    assert desk.kraken.closings == 1


async def test_nothing_reaches_kraken_while_the_switch_is_off(desk: _Desk) -> None:
    """Ask the database only, as long as nobody has turned the loop on.

    Given: The switch off and nothing open.
    When: The executor runs its loops until the loop has made a pass.
    Then: Kraken got no request, and the heartbeat has nothing to say.
    """
    desk.executor._credentials = {"api_key": KEY, "api_secret": SECRET, "environment": "demo"}
    await desk.run_until(desk.has_passed)
    assert desk.kraken.identities == set()
    assert desk.kraken.made_with == [(KEY, SECRET, True)]
    assert desk.executor._heartbeat_warning_reasons(0.0, 0.0, {}) == []


@pytest.mark.parametrize("missing", ["wallet", "credentials", "database", "settings"])
def test_executor_without_an_account_has_no_loop(desk: _Desk, missing: str) -> None:
    """Start the loop only if the executor belongs to a wallet and can read its switch.

    Given: An executor without a wallet, a key, a database or settings.
    When: It creates its loops.
    Then: The futures loop isn't among them, and nobody has made a connection for it.
    """
    executor = desk.executor
    if missing == "wallet":
        executor.wallet_public_id = ""
    elif missing == "credentials":
        executor._credentials = None
    elif missing == "database":
        executor.repository = None
    else:
        executor._settings_service = None
    assert executor._create_supervised_tasks(True) == []
    assert executor._futures_keeper is None
    assert executor._futures_funding is None
    assert desk.kraken.made_with == []


async def test_the_same_loop_goes_on_after_an_error(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep what the loop remembers when it is started again.

    Given: A loop whose first pass ends with an unknown error.
    When: The executor starts it again.
    Then: The same object makes the next pass with the same connection.
    """
    passes: list[FuturesTargetKeeper] = []

    async def make_pass(keeper: FuturesTargetKeeper) -> bool:
        """Fail once."""
        passes.append(keeper)
        if len(passes) == 1:
            raise RuntimeError("a mistake in the loop")
        return False

    monkeypatch.setattr(FuturesTargetKeeper, "make_pass", make_pass)
    monkeypatch.setattr(desk.executor, "_sleep_with_jitter", AsyncMock())
    await desk.run_until(lambda: len(passes) == 2)
    assert passes == [desk.keeper, desk.keeper]
    assert desk.executor._task_restarts == {"futures_keeper": 1}
    assert len(desk.kraken.made_with) == desk.kraken.closings == 1


async def test_stopped_executor_ends_its_loop_without_a_cancelled_task(desk: _Desk) -> None:
    """End the loop also when the launcher can't cancel the executor's task any more.

    Given: An executor whose loop and whose reader of the funding run.
    When: Only ``stop()`` is called.
    Then: Both tasks end by themselves, and the connection is closed.
    """
    tasks = desk.executor._create_supervised_tasks(True)
    await asyncio.sleep(0)
    await desk.executor.stop()
    async with asyncio.timeout(20):
        await asyncio.gather(*tasks)
    assert len(tasks) == 2
    assert desk.kraken.closings == 1


@pytest.mark.parametrize(
    ("named", "environment"),
    [({}, KrakenHistoryEnvironment.PRODUCTION), ({"environment": "demo"}, "demo")],
)
async def test_funding_is_read_with_the_same_account(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, named: dict[str, str], environment: str
) -> None:
    """Read the funding of the account that the executor trades with.

    Given: A key for the real or the demo environment.
    When: The executor runs its tasks until each has made a pass.
    Then: The reader has this key, this environment, the wallet, and the account that the
        executor has proved.
    """
    monkeypatch.setattr(
        module.KeeperTables, "read_account_digest", AsyncMock(return_value=ACCOUNT_DIGEST)
    )
    desk.executor._credentials = {"api_key": KEY, "api_secret": SECRET, **named}

    await desk.run_until(lambda: desk.has_passed() and bool(desk.funding.passes))

    source = desk.funding._source
    assert isinstance(source, KrakenFundingSource)
    assert source.credential == KrakenHistoryCredential(
        KrakenHistoryEnvironment(environment), KEY, SECRET
    )
    assert await source.read_account() == ACCOUNT_DIGEST
    assert desk.funding._wallet == WALLET


async def test_executor_without_a_loop_stops_as_well(desk: _Desk) -> None:
    """Stop an executor that never made a futures loop.

    Given: An executor that hasn't created its loops.
    When: ``stop()`` is called.
    Then: It's no longer running, and nobody made a connection for a loop.
    """
    await desk.executor.stop()
    assert desk.executor.running is False
    assert desk.kraken.made_with == []


async def test_heartbeat_shows_what_keeps_the_loop_from_its_work(desk: _Desk) -> None:
    """Warn about every trouble of the last pass, and about a loop that stands still.

    Given: A loop whose last pass ended with a trouble in one contract.
    When: The heartbeat is built right away, after five minutes less a second, and after five.
    Then: It always names the trouble, and in the last case the age of the pass as well.
    """
    await desk.run_until(lambda: True)
    desk.keeper.problems = ("ETH-USD-PERP (live): records_unsaved",)
    desk.keeper.passed_at = at("09:03")

    def reasons(clock: str) -> list[str]:
        """Return what the heartbeat says about the loop at a time."""
        desk.clock.move_to(clock)
        found = desk.executor._heartbeat_warning_reasons(0.0, 0.0, {})
        return [reason for reason in found if reason.startswith("futures keeper")]

    trouble = "futures keeper: ETH-USD-PERP (live): records_unsaved"
    assert reasons("09:03") == reasons("09:07:59") == [trouble]
    assert reasons("09:08") == ["futures keeper: last pass 300s ago", trouble]
    desk.executor._futures_keeper = None
    assert reasons("09:08") == []


@pytest.mark.parametrize(
    ("ours", "is_running", "left"),
    [
        (("own",), True, []),
        (("own", "foreign", None), True, ["foreign", None]),
        (("own", "foreign"), False, ["own", "foreign"]),
    ],
    ids=["own", "mixed", "no-loop"],
)
def test_fill_of_the_loop_is_no_unknown_order(
    desk: _Desk,
    monkeypatch: pytest.MonkeyPatch,
    ours: tuple[str | None, ...],
    is_running: bool,
    left: list[str | None],
) -> None:
    """Alert the owners about foreign orders only.

    Given: Dropped fills of an order of the loop, of a foreign one, and of one without an ID.
    When: The executor decides whom to tell.
    Then: The fills of the loop's own order are left out. Without a loop nothing is left out.
    """
    page = MagicMock()
    monkeypatch.setattr(ExchangeExecutorService, "_schedule_unmatched_fill_page", page)
    keeper = MagicMock(spec=FuturesTargetKeeper)
    keeper.knows.side_effect = lambda name: name == "own"
    desk.executor._futures_keeper = keeper if is_running else None
    reports = [
        ExecutionUpdate(
            order_id="an order",
            exec_type="trade",
            symbol=ETH,
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.MARKET,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=at("09:03"),
            last_qty=0.015,
            cl_ord_id=name,
        )
        for name in ours
    ]
    desk.executor._schedule_unmatched_fill_page("an order", reports)
    [call] = page.call_args_list
    assert [report.cl_ord_id for report in call.args[1]] == left


def test_clock_is_the_real_one_with_a_zone() -> None:
    """Use the current time outside of tests.

    Given: Two looks at the computer's clock.
    When: The module's clock is read between them.
    Then: Its time lies between them, in UTC.
    """
    before = datetime.now(UTC)
    assert before <= module._our_clock() <= datetime.now(UTC)


async def test_keeper_reuses_startup_identity_through_rotation_and_refuses_new_account(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bind a trip to the verified account through actual local startup proof writes.

    Given: A stored loss trip using an existing signed key-check proof.
    When: A key rotates on the same account and later a different account presents itself.
    Then: The same account keeps its trip, and normal startup refusal records an owner notice.
    """
    async with native_authority_scenario(tmp_path, monkeypatch) as scenario:
        original_selection = scenario.selection
        wallet = original_selection.wallet_public_id
        settings = FakeSettings()
        tables = module.KeeperTables(scenario.repository, settings, selection=scenario.selection)
        assert await tables.read_account_digest() is None
        await tables.note_startup_account_mismatch(scenario.clock.current)
        assert not scenario.adapter.calls
        await capture_native_account_read(scenario)
        original_calls = len(scenario.adapter.calls)
        digest = await tables.read_account_digest()
        assert digest is not None and len(digest) == 64
        assert scenario.adapter.account_uid not in digest
        assert len(scenario.adapter.calls) == original_calls
        trip = KeeperLossTrip(
            wallet, "live", scenario.clock.current, Decimal(-10), Decimal(8), digest
        )
        await tables.trip_loss(trip)

        await rotate_native_credential(scenario)
        await capture_native_account_read(scenario)
        same = module.KeeperTables(scenario.repository, settings, selection=scenario.selection)
        await same.note_startup_account_mismatch(scenario.clock.current)
        assert await same.read_account_digest() == digest
        with monkeypatch.context() as damaged_index:
            damaged_index.setattr(
                futures_keeper_loss_store,
                "client_selection_digest",
                lambda _: client_selection_digest(original_selection),
            )
            assert await same.read_account_digest() is None
        assert (await same.read_loss_state(wallet, "live")).trip == trip
        assert {
            notice.kind
            for notice in await list_keeper_loss_notices(
                scenario.repository, scenario.clock.current
            )
        } == {"trip"}

        await rotate_native_credential(scenario)
        scenario.adapter.account_uid = native_authority_uuid(81)
        executor = KrakenFuturesOrderExecutor(wallet_public_id=wallet)
        executor.repository = scenario.repository
        executor._settings_service = settings
        executor.exchange_client = scenario.client
        monkeypatch.setattr(module, "_our_clock", lambda: scenario.clock.current)

        async def original_startup(
            executor: ExchangeExecutorService[KrakenFuturesExchangeClient],
            exchange_name: OrderExchange,
        ) -> None:
            """Reproduce master's startup refusal after its normal local account proof."""
            await capture_native_account_read(scenario)
            raise ValueError("private_owner_preparation_unsuccessful")

        monkeypatch.setattr(
            ExchangeExecutorService, "_prepare_connected_execution_source", original_startup
        )
        with pytest.raises(ValueError, match="private_owner_preparation_unsuccessful"):
            await executor._prepare_connected_execution_source("kraken_futures")
        changed = module.KeeperTables(scenario.repository, settings, selection=scenario.selection)
        assert await changed.read_account_digest() != digest
        assert (await changed.read_loss_state(wallet, "live")).trip == trip
        assert {
            notice.kind
            for notice in await list_keeper_loss_notices(
                scenario.repository, scenario.clock.current
            )
        } == {"trip", "account"}


async def test_a_venue_that_is_away_says_nothing_about_the_account(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Leave the owners alone while the start only waits for the venue.

    Given: An executor with a database, settings and a connection.
    When: Its preparation ends because the venue is away, and later because of a refusal.
    Then: Only the refusal makes the executor look for a changed account. Both errors go on.
    """
    notify = AsyncMock()
    away = VenueUnavailableError("read failed", "timeout")
    prepare = AsyncMock(side_effect=[away, ValueError("refused")])
    monkeypatch.setattr(ExchangeExecutorService, "_prepare_connected_execution_source", prepare)
    monkeypatch.setattr(module.KeeperTables, "note_startup_account_mismatch", notify)
    desk.executor.exchange_client = KrakenFuturesExchangeClient()
    with pytest.raises(VenueUnavailableError):
        await desk.executor._prepare_connected_execution_source("kraken_futures")
    notify.assert_not_awaited()
    with pytest.raises(ValueError, match="refused"):
        await desk.executor._prepare_connected_execution_source("kraken_futures")
    notify.assert_awaited_once()


async def test_an_overdue_close_goes_before_any_waiting_command(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Close first what should have been closed while the executor was away.

    Given: A rehearsed position that ends at 15:00, and an executor that is away from 09:03
        to 15:05.
    When: The next executor starts its loops and its command handler at the same moment.
    Then: The loop has ended its pass and stored the close before the handler begins.
    """
    desk.settings.values[FUTURES_KEEPER_SWITCH] = "dry_run"
    wish = KeeperWish(TradeSideEnum.BUY, at("09:02"), "the strategy wants a position")
    monkeypatch.setattr(module.KeeperTables, "read_wish", AsyncMock(return_value=wish))
    monkeypatch.setattr(
        module.KeeperTables, "read_account_digest", AsyncMock(return_value=ACCOUNT_DIGEST)
    )
    await desk.run_until(lambda: bool(desk.keeper.statuses))
    desk.clock.move_to("15:05")
    found: list[str] = []
    done = asyncio.Event()

    async def handle_commands(_: ExchangeExecutorService[KrakenFuturesExchangeClient]) -> None:
        """Note what the loop has done by the time of the first command."""
        assert desk.keeper.has_made_a_pass
        [records] = (await load_records(desk.repository, "dry_run")).values()
        found.extend(f"{record.order.purpose} {record.event}" for record in records)
        done.set()

    monkeypatch.setattr(ExchangeExecutorService, "_order_handler", handle_commands)

    def create_tasks(_: bool) -> list[asyncio.Task[None]]:
        """Start the handler before the loop, as the real executor does."""
        return [asyncio.create_task(handler_after_loop())]

    async def handler_after_loop() -> None:
        """Run the executor's own handler."""
        await desk.executor._order_handler()

    monkeypatch.setattr(
        ExchangeExecutorService, "_create_supervised_tasks", MagicMock(side_effect=create_tasks)
    )
    await desk.run_until(done.is_set)
    assert found[:3] == [f"open {SENT}", f"open {ACCEPTED}", f"close {SENT}"]


@pytest.mark.parametrize("has_loop", [True, False], ids=["stuck-loop", "no-loop"])
async def test_commands_do_not_wait_for_ever_for_the_loop(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, has_loop: bool
) -> None:
    """Let an exit go although the loop gets no answer, or although there is no loop.

    Given: An executor whose loop can't end its first pass, or that has none.
    When: The command handler starts.
    Then: It begins its work, at the latest when the patience is over.
    """
    monkeypatch.setattr(module, "_FIRST_PASS_PATIENCE_S", 0.02)
    handle = AsyncMock()
    monkeypatch.setattr(ExchangeExecutorService, "_order_handler", handle)
    if has_loop:
        desk.executor._futures_keeper = FuturesTargetKeeper(
            FakeTables(), desk.kraken, WALLET, desk.clock
        )
    async with asyncio.timeout(20):
        await desk.executor._order_handler()
    handle.assert_awaited_once()


async def test_commands_that_overtake_the_loop_are_reported(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tell the operator that an overdue close may not go first any more.

    Given: A loop that hasn't ended its first pass when the patience of the commands is over.
    When: The command handler begins. Later the pass ends, and the handler begins once more.
    Then: The log says it once. The heartbeat warns from the handler's begin to the end of
        the pass.
    """
    monkeypatch.setattr(module, "_FIRST_PASS_PATIENCE_S", 0.02)
    monkeypatch.setattr(ExchangeExecutorService, "_order_handler", AsyncMock())
    executor = desk.executor
    executor._futures_keeper = FuturesTargetKeeper(FakeTables(), desk.kraken, WALLET, desk.clock)

    def has_warning() -> bool:
        """Look for the warning in the reasons of the next heartbeat."""
        reasons = executor._heartbeat_warning_reasons(0.0, 0.0, {})
        return "futures keeper: no complete pass yet, commands don't wait for it" in reasons

    lines: list[str] = []
    sink = logger.add(lines.append, format="{message}", level="WARNING")
    found = [has_warning()]
    try:
        async with asyncio.timeout(20):
            await executor._order_handler()
            found.append(has_warning())
            loop = asyncio.create_task(desk.keeper.run())
            while not desk.keeper.has_made_a_pass:
                await asyncio.sleep(0)
            found.append(has_warning())
            await executor._order_handler()
            desk.keeper.stop()
            await loop
    finally:
        logger.remove(sink)
    assert found == [False, True, False]
    assert sum("After 0.02s the futures loop has not made" in line for line in lines) == 1


async def test_native_startup_failure_without_context_retains_the_original_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Leave startup errors alone when there is no keeper account context.

    Given: The native startup preparation fails before a keeper database is installed.
    When: The futures executor handles the error.
    Then: It preserves the failure and never attempts to publish a mismatch.
    """
    executor = KrakenFuturesOrderExecutor()
    prepare = AsyncMock(side_effect=RuntimeError("startup refused"))
    notify = AsyncMock()
    monkeypatch.setattr(ExchangeExecutorService, "_prepare_connected_execution_source", prepare)
    monkeypatch.setattr(module.KeeperTables, "note_startup_account_mismatch", notify)
    with pytest.raises(RuntimeError, match="startup refused"):
        await executor._prepare_connected_execution_source("kraken_futures")
    notify.assert_not_awaited()
