"""Verify the loop of the futures target keeper, one promise at a time."""

import asyncio
from collections.abc import Callable
from collections.abc import Iterator
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest
from loguru import logger

import snapper.infrastructure.exchanges.kraken_futures_keeper_venue as connection
from snapper.application.futures_keeper import loop
from snapper.application.futures_keeper.database import DATABASE_PATIENCE
from snapper.application.futures_keeper.database import KeeperLossState
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import ManualKeeperRequest
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import SEND_WINDOW
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperLook
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPlan
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWait
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import decide
from snapper.core.futures_target_keeper_venue import MANUAL_DISPATCH_REFUSED
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import REDUCE_ONLY_IGNORED
from snapper.core.json_types import JsonValue
from snapper.core.types import TradeSideEnum
from tests.application.futures_keeper.fakes import BTC
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import MIDNIGHT
from tests.application.futures_keeper.fakes import NOTHING
from tests.application.futures_keeper.fakes import PRICE
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import WALLET
from tests.application.futures_keeper.fakes import ZONE
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import scope_of

BUY, SELL = TradeSideEnum.BUY, TradeSideEnum.SELL
LONG = KeeperWish(BUY, at("09:02"), "the strategy wants a position")


@dataclass
class _World:
    """One loop with everything around it."""

    clock: FakeClock = field(default_factory=FakeClock)
    tables: FakeTables = field(default_factory=FakeTables)
    kraken: FakeKraken = field(init=False)
    keeper: FuturesTargetKeeper = field(init=False)

    def __post_init__(self) -> None:
        """Connect the parts."""
        self.kraken = FakeKraken(self.tables, self.clock)
        self.restart()

    def restart(self) -> None:
        """Forget what the loop has in memory."""
        self.keeper = FuturesTargetKeeper(self.tables, self.kraken, WALLET, self.clock)

    async def passes(self, *moments: str) -> list[str]:
        """Make a pass at each of these times and return what each did with ETH."""
        notes: list[str] = []
        for moment in moments:
            self.clock.move_to(moment)
            await self.keeper.make_pass()
            notes.extend(
                status.note for status in self.keeper.statuses if status.scope.instrument == ETH
            )
        return notes

    def troubles(self, instrument: str = ETH) -> tuple[str, ...]:
        """Return the troubles that the last pass found in a contract."""
        [status] = [item for item in self.keeper.statuses if item.scope.instrument == instrument]
        return status.troubles

    def events(self) -> list[tuple[str, int, str]]:
        """Return the stored records in short form."""
        return [
            (record.order.purpose, record.order.attempt, record.event)
            for record in self.tables.records
        ]


@pytest.fixture
def world() -> Iterator[_World]:
    """Provide a loop with the switch on and a strategy that wants a long position.

    No test may end with an order that should never have arrived.
    """
    created = _World()
    created.tables.signal = LONG
    yield created
    assert created.kraken.forbidden == []


def _opened(
    number: int = 0, sent_at: datetime = at("09:03"), ends_at: datetime = at("15:00")
) -> list[KeeperRecord]:
    """Return the records of a round that is open."""
    order = KeeperOrder(scope_of(), MIDNIGHT.astimezone(ZONE).date(), number, "open", 1)
    sent = KeeperRecord(order, SENT, BUY, LOT, sent_at, PRICE, reason="test", ends_at=ends_at)
    return [sent, replace(sent, event=ACCEPTED, ends_at=None)]


async def _seconds_until_released(world: _World, patience: float) -> float:
    """Return how long somebody waits for the first pass, on the clock of the event loop."""
    clock = asyncio.get_running_loop()
    began = clock.time()
    await world.keeper.wait_for_first_pass(patience)
    return clock.time() - began


@pytest.mark.parametrize("ending", ["pass", "stop"])
async def test_first_pass_or_stop_releases_who_waits_for_it(
    world: _World, monkeypatch: pytest.MonkeyPatch, ending: str
) -> None:
    """Let the executor's commands go as soon as the overdue closes are done.

    Given: A loop whose first pass takes its time, because the database does, and somebody
        who waits for it.
    When: The pass ends, or the loop is stopped.
    Then: Nobody was released before, and now nobody has to wait any more. Only after the
        pass may the commands begin.
    """
    may_end = asyncio.Event()

    async def read_instructions() -> KeeperInstructions:
        """Take as long as the test wants."""
        await may_end.wait()
        return world.tables.instructions

    monkeypatch.setattr(world.tables, "read_instructions", read_instructions)
    loop = asyncio.create_task(world.keeper.run())
    waiting = asyncio.create_task(world.keeper.wait_for_first_pass(30))
    for _ in range(10):
        await asyncio.sleep(0)
    assert not waiting.done()
    if ending == "pass":
        may_end.set()
    else:
        world.keeper.stop()
    async with asyncio.timeout(20):
        assert await waiting is (ending == "pass")
        assert await _seconds_until_released(world, 30) < 1
        may_end.set()
        world.keeper.stop()
        await loop


@pytest.mark.parametrize("missing", ["read_position", "read_instructions", "load", "a step"])
async def test_pass_that_could_not_close_releases_nobody(
    world: _World, monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    """Keep the executor's commands waiting until every overdue close could go.

    Given: A live position that should have been closed five minutes ago. The first pass can't
        read the position, the settings or the records, or its step for the contract fails.
    When: That pass ends, and the next one reads everything.
    Then: The first pass releases nobody. It sends the close only if just the settings are
        missing, because the end is stored with the order. But the settings could hold another
        wish to close. After the second pass the close has been sent once, and the commands may
        begin.
    """
    world.tables.records = _opened()
    world.kraken.sizes[ETH] = LOT
    look = AsyncMock(side_effect=ValueError("unreadable"))
    with monkeypatch.context() as patched:
        if missing == "a step":
            patched.setattr(world.keeper, "_look", look)
        failures = {missing}
        patched.setattr(world.kraken, "failures", failures)
        patched.setattr(world.tables, "failures", failures)
        await world.passes("15:05")
    assert len(world.kraken.sent) == (missing == "read_instructions")
    assert not world.keeper.has_made_a_pass

    await world.passes("15:05:15")
    assert [(item.side, item.size) for item in world.kraken.sent] == [(SELL, LOT)]
    assert world.keeper.has_made_a_pass


@pytest.mark.parametrize("rehearsed", [False, True], ids=["flat", "rehearsed-position"])
async def test_pass_without_a_real_position_releases_who_waits(
    world: _World, rehearsed: bool
) -> None:
    """Hold up no command for a position that nobody has.

    Given: No open live position, and a venue that doesn't tell any position. Either nothing is
        open at all, or only a rehearsed position, which is overdue.
    When: The first pass ends.
    Then: The commands may begin.
    """
    if rehearsed:
        world.tables.records = [
            replace(
                record,
                order=replace(record.order, scope=replace(record.order.scope, mode="dry_run")),
            )
            for record in _opened()
        ]
    world.kraken.failures = {"read_position"}
    await world.passes("15:05")
    assert world.keeper.has_made_a_pass


async def test_patience_for_the_first_pass_has_an_end(world: _World) -> None:
    """Don't hold up an exit because the loop gets no answer.

    Given: A loop that never ends its first pass.
    When: Somebody waits for it with a little patience.
    Then: The waiting ends without an error.
    """
    assert await _seconds_until_released(world, 0.02) >= 0.02


def _browser_close(world: _World) -> tuple[ManualKeeperRequest, ManualKeeperRequest]:
    """Set up an open browser round and its later durable close request."""
    records = _opened(number=1)
    opening = records[0].order
    records[0] = replace(records[0], reason=loop._BROWSER_OPEN_REASON)
    world.tables.records.extend(records)
    world.kraken.sizes[ETH] = LOT
    parent = ManualKeeperRequest(
        public_id="browser-open",
        parent_open_public_id=None,
        wallet_public_id=opening.scope.wallet_public_id,
        instrument=opening.scope.instrument,
        action="open",
        status="open",
        side=BUY,
        size=LOT,
        asked_at=at("09:02"),
        asked_by="owner",
        expires_at=None,
        round_number=opening.round_number,
        first_sent_client_order_id=opening.client_order_id,
        trading_day=opening.trading_day,
        native_account_id="original-futures-account",
        environment="production",
        browser_open=True,
    )
    child = replace(
        parent,
        public_id="browser-close",
        parent_open_public_id=parent.public_id,
        action="close",
        status="queued",
        side=None,
        size=None,
        asked_at=at("10:00"),
        browser_open=False,
    )
    return parent, child


async def test_active_close_child_owns_binding_refusal_and_guarded_retry(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the original close request as the owner of the guarded retry.

    Given: The older browser opening and the active close child share an exact round.
    When: Account verification is first unavailable and then restored.
    Then: Only the child is marked blocked, and its own guard allows the eventual close.
    """
    parent, child = _browser_close(world)
    world.tables.manual_requests.update({parent.public_id: parent, child.public_id: child})
    checked: list[str] = []
    current = False

    async def verify(request: ManualKeeperRequest) -> bool:
        """Record the checked row and simulate its recoverable binding status."""
        checked.append(request.public_id)
        row = world.tables.manual_requests[request.public_id]
        world.tables.manual_requests[request.public_id] = replace(row, close_blocked=not current)
        return current

    monkeypatch.setattr(world.tables, "manual_close_is_current", verify)
    await world.passes("10:00")

    assert checked == [child.public_id]
    assert world.tables.manual_requests[child.public_id].close_blocked
    assert not world.tables.manual_requests[parent.public_id].close_blocked
    assert MANUAL_DISPATCH_REFUSED in world.troubles()
    assert world.kraken.sent == []

    current = True
    await world.passes("10:01")

    assert checked == [child.public_id, child.public_id, child.public_id]
    assert not world.tables.manual_requests[child.public_id].close_blocked
    assert [row.order.purpose for row in world.kraken.sent] == ["close"]


@pytest.mark.parametrize(
    "change_child",
    [
        pytest.param(lambda row: replace(row, parent_open_public_id="another-open"), id="parent"),
        pytest.param(lambda row: replace(row, wallet_public_id="another-wallet"), id="wallet"),
        pytest.param(lambda row: replace(row, instrument=BTC), id="contract"),
        pytest.param(
            lambda row: replace(row, native_account_id="another-account"), id="native-account"
        ),
        pytest.param(lambda row: replace(row, environment="demo"), id="environment"),
        pytest.param(
            lambda row: replace(row, trading_day=at("10:00").date().replace(day=15)), id="day"
        ),
        pytest.param(lambda row: replace(row, round_number=2), id="round"),
        pytest.param(
            lambda row: replace(row, first_sent_client_order_id="another-opening"), id="opening"
        ),
        pytest.param(lambda row: replace(row, status="refused"), id="terminal"),
    ],
)
async def test_invalid_close_child_leaves_the_automatic_browser_close_intact(
    world: _World,
    monkeypatch: pytest.MonkeyPatch,
    change_child: Callable[[ManualKeeperRequest], ManualKeeperRequest],
) -> None:
    """Keep automatic close authority with the browser opening.

    Given: A close child is terminal or differs from its opening's scope or identity.
    When: The keeper first looks before the normal close, then reaches the close time.
    Then: The child cannot cause a close, and the original parent guards the timed close.
    """
    parent, child = _browser_close(world)
    world.tables.instructions = replace(
        world.tables.instructions, manual_requests=(parent, change_child(child))
    )
    verify = AsyncMock(return_value=True)
    monkeypatch.setattr(world.tables, "manual_close_is_current", verify)
    await world.passes("10:00")
    assert world.kraken.sent == []
    verify.assert_awaited_once_with(parent)

    await world.passes("15:00")

    assert [row.order.purpose for row in world.kraken.sent] == ["close"]
    assert [call.args[0] for call in verify.await_args_list] == [parent, parent, parent]


def test_close_child_cannot_supersede_a_different_rounds_authority(world: _World) -> None:
    """Keep the original account priority when choosing a child's close authority.

    Given: Two unfinished browser rounds on one book but different native accounts.
    When: Only the later opening has an active close child.
    Then: The later child cannot take over verification of the older round.
    """
    parent, child = _browser_close(world)
    later_records = _opened(number=2, sent_at=at("09:05"))
    opening = later_records[0].order
    later = replace(
        parent,
        public_id="second-browser-open",
        asked_at=at("09:04"),
        native_account_id="second-futures-account",
        round_number=opening.round_number,
        first_sent_client_order_id=opening.client_order_id,
    )
    later_close = replace(
        child,
        parent_open_public_id=later.public_id,
        native_account_id=later.native_account_id,
        round_number=later.round_number,
        first_sent_client_order_id=later.first_sent_client_order_id,
    )
    book = loop._Book(scope_of(), stored=[*world.tables.records, *later_records])
    instructions = replace(world.tables.instructions, manual_requests=(parent, later, later_close))

    assert loop._durable_close(instructions, book) == parent


async def test_day_with_one_position(world: _World) -> None:
    """Open once, hold, close at the end and finish the round.

    Given: A strategy that wants a long position all day, and a Kraken without faults.
    When: The loop makes its passes.
    Then: One order opens and one closes, every record is stored, and nothing is reported.
        The account is read once, before the opening order.
    """
    notes = await world.passes("08:59", "09:03", "09:04", "14:59", "15:00", "15:01", "15:01:15")

    assert notes == [
        "it is not the time for opening orders",
        LONG.reason,
        "holding until 2026-12-16 15:00 CET",
        "holding until 2026-12-16 15:00 CET",
        "the time of the position is over",
        "the position is closed, one more look has to confirm it",
        "the time of the position is over",
    ]
    assert [(item.side, item.size) for item in world.kraken.sent] == [(BUY, LOT), (SELL, LOT)]
    assert world.events() == [
        ("open", 1, SENT),
        ("open", 1, ACCEPTED),
        ("close", 1, SENT),
        ("close", 1, ACCEPTED),
        ("open", 1, FINISHED),
    ]
    assert world.troubles() == ()
    assert (world.kraken.asked, world.kraken.accounts_read) == ([], 1)


async def test_status_shows_position_and_result(world: _World) -> None:
    """Tell the size and the result of the keeper.

    Given: An open long position.
    When: It is closed and the round is finished.
    Then: The status shows its size until then, and afterwards the fees as a loss.
    """
    await world.passes("09:03")
    [eth, btc] = sorted(world.keeper.statuses, key=lambda item: item.scope.instrument != ETH)
    assert (eth.scope, eth.looked_at, eth.size, eth.result_usd) == (
        scope_of(),
        at("09:03"),
        LOT,
        NOTHING,
    )
    assert (btc.scope, btc.note, btc.size) == (scope_of(BTC), "there is no plan", NOTHING)

    await world.passes("15:00", "15:01", "15:01:15", "15:02")

    [eth, _] = sorted(world.keeper.statuses, key=lambda item: item.scope.instrument != ETH)
    assert (eth.size, eth.result_usd) == (NOTHING, Decimal("-0.024"))


async def test_short_position_is_shown_below_zero(world: _World) -> None:
    """Show a short position with a minus sign.

    Given: A strategy that wants a short position.
    When: The loop has opened it.
    Then: Status and Kraken agree.
    """
    world.tables.signal = replace(LONG, side=SELL)
    await world.passes("09:03")
    assert world.keeper.statuses[1].size == world.kraken.sizes[ETH] == -LOT


async def test_nothing_happens_while_the_switch_is_off(world: _World) -> None:
    """Leave Kraken alone when there is nothing to do.

    Given: The switch is off and nothing is open.
    When: The loop makes a pass.
    Then: It asks Kraken nothing, and the next pass may come late.
    """
    world.tables.instructions = replace(world.tables.instructions, switch="off")
    world.kraken.failures = {"read_position"}
    world.clock.move_to("09:03")
    assert not await world.keeper.make_pass()
    assert world.keeper.statuses == ()


async def test_nothing_is_opened_while_the_stop_is_set(world: _World) -> None:
    """Respect the reason that the settings give against an opening order.

    Given: A strategy that wants a position, and a stop that was set long ago.
    When: The loop makes a pass, and another one after the stop was released.
    Then: Only the second one opens.
    """
    allowed = world.tables.instructions
    world.tables.instructions = replace(allowed, obstacle="the stop is set")
    assert await world.passes("09:03") == ["the stop is set"]
    assert (world.kraken.sent, world.tables.records) == ([], [])
    world.tables.instructions = allowed
    assert await world.passes("09:03:15") == [LONG.reason]
    assert len(world.kraken.sent) == 1


async def test_stop_after_the_instructions_refuses_the_live_claim(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse the live claim when a stop arrives after the loop's first read.

    Given: The strategy and the instructions allow an opening.
    When: The stop gets set while the loop is reading the exchange account.
    Then: The loop neither stores a sent record nor calls the exchange to open.
    """
    read_account = world.kraken.read_account

    async def stop_and_read(instrument: str) -> KeeperAccount:
        """Set the stop independently of the instructions the loop reads."""
        world.tables.stop_latched = True
        return await read_account(instrument)

    monkeypatch.setattr(world.kraken, "read_account", stop_and_read)
    await world.passes("09:03")
    assert (world.kraken.sent, world.tables.records) == ([], [])


async def test_open_position_is_closed_although_the_switch_is_off(world: _World) -> None:
    """Close a position whatever the switch says.

    Given: An open position, a restart, and no settings at all.
    When: Its end comes.
    Then: It is closed and finished. After that the loop rests.
    """
    await world.passes("09:03")
    world.tables.stop_latched = True
    world.tables.instructions = KeeperInstructions("off", None, None, "the stop is set")
    world.restart()
    await world.passes("15:00", "15:01", "15:01:15")
    assert world.kraken.sizes[ETH] == 0
    assert world.events()[-1] == ("open", 1, FINISHED)
    assert not await world.keeper.make_pass()


@pytest.mark.parametrize("method", ["read_instructions", "load"])
async def test_nothing_is_opened_without_the_database(world: _World, method: str) -> None:
    """Try again soon if settings or records can't be read.

    Given: A strategy that wants a position.
    When: The settings or the records can't be read.
    Then: Nothing is sent, and the next pass comes soon.
    """
    world.tables.failures = {method}
    world.clock.move_to("09:03")
    assert await world.keeper.make_pass()
    assert (world.kraken.sent, world.keeper.statuses) == ([], ())


async def test_unreadable_signal_changes_nothing(world: _World) -> None:
    """Take a signal that can't be read as "nobody has said anything".

    Given: A signal that can't be read, once before the opening and once with a position.
    When: The loop makes a pass.
    Then: Nothing is opened, and an open position is held.
    """
    world.tables.failures = {"read_wish"}
    assert await world.passes("09:03") == ["no position is wanted"]
    world.tables.failures = set()
    await world.passes("09:04")
    world.tables.failures = {"read_wish"}
    assert await world.passes("09:05") == ["holding until 2026-12-16 15:00 CET"]


async def test_order_stays_here_if_its_record_is_not_stored(world: _World) -> None:
    """Send no opening order without a committed record.

    Given: A database that can be read but not written.
    When: The strategy wants a position.
    Then: Nothing is sent. Once the database works again, the same order leaves.
    """
    world.tables.failures = {"save"}
    await world.passes("09:03")
    assert (world.kraken.sent, world.tables.records) == ([], [])
    world.tables.failures = set()
    await world.passes("09:03:15")
    assert [item.order.attempt for item in world.kraken.sent] == [1]


def _after_save(monkeypatch: pytest.MonkeyPatch, world: _World, change: Callable[[], None]) -> None:
    """Let something happen right after the next record is stored."""
    save = world.tables.save

    async def save_once(records: Sequence[KeeperRecord]) -> int:
        """Store the records, and then change the world."""
        monkeypatch.setattr(world.tables, "save", save)
        count = await save(records)
        change()
        return count

    monkeypatch.setattr(world.tables, "save", save_once)


async def test_only_one_of_two_loops_opens(world: _World, monkeypatch: pytest.MonkeyPatch) -> None:
    """Send an opening order only if its record is new.

    Given: Two loops that both decided to open, and the other one was faster.
    When: This loop stores the same record.
    Then: It sends nothing, and it knows the position with its next pass.
    """
    save = world.tables.save

    async def save_late(records: Sequence[KeeperRecord]) -> int:
        """Let the other loop store and send its order first."""
        monkeypatch.setattr(world.tables, "save", save)
        world.tables.records.extend(_opened())
        world.kraken.sizes[ETH] = LOT
        return await save(records)

    monkeypatch.setattr(world.tables, "save", save_late)
    await world.passes("09:03")
    assert world.kraken.sent == []
    assert await world.passes("09:03:15") == ["holding until 2026-12-16 14:00 UTC"]


async def test_order_stays_here_if_another_round_is_open(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Look for the rounds of another loop after the own record is stored.

    Given: Another loop that has just started a test by hand.
    When: This loop has stored its opening order and reads the records again.
    Then: Its order stays here and counts as expired. The other round is closed at its end.
    """
    other = _opened(5, ends_at=at("10:03"))
    _after_save(monkeypatch, world, lambda: world.tables.records.extend(other))
    await world.passes("09:03")
    assert world.kraken.sent == []
    assert world.events()[-1] == ("open", 1, EXPIRED)
    world.kraken.sizes[ETH] = LOT
    await world.passes("10:03", "10:04", "10:04:15")
    assert [item.order.round_number for item in world.kraken.sent] == [5]


async def test_order_stays_here_if_the_records_cannot_be_read_again(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Send no opening order if nobody can say whether another round is open.

    Given: A database that breaks down right after the opening order was stored.
    When: The loop wants to read the records again.
    Then: The order stays here. Later it is stored as expired, and a second attempt opens.
    """
    _after_save(monkeypatch, world, lambda: world.tables.failures.update({"load", "save"}))
    await world.passes("09:03")
    assert world.events() == [("open", 1, SENT)]
    assert world.troubles() == (loop.RECORDS_UNSAVED, loop.RECORDS_UNREAD)
    world.tables.failures = set()
    await world.passes("09:03:15", "09:03:30")
    assert world.events()[:3] == [("open", 1, SENT), ("open", 1, EXPIRED), ("open", 2, SENT)]
    assert [item.order.attempt for item in world.kraken.sent] == [2]


@pytest.mark.parametrize(("wait", "attempts"), [("09:03:11", [1]), ("09:03:21", [])])
async def test_order_that_waited_too_long_stays_here(
    world: _World, monkeypatch: pytest.MonkeyPatch, wait: str, attempts: list[int]
) -> None:
    """Drop an opening order whose position observation expires.

    Given: A database that needs a long time to store the order.
    When: The order can leave eleven or twenty-one seconds after the observation.
    Then: It leaves in the first case only.
    """
    _after_save(monkeypatch, world, lambda: world.clock.move_to(wait))
    await world.passes("09:03")
    assert [item.order.attempt for item in world.kraken.sent] == attempts


async def test_position_is_closed_without_the_database(world: _World) -> None:
    """Close from memory, and write everything down later.

    Given: An open position, and a database that goes away before the end.
    When: The end comes, and the database returns much later.
    Then: The position is closed in time. Afterwards all records are stored.
    """
    await world.passes("09:03")
    world.tables.failures = {"read_instructions", "read_wish", "load", "save"}
    await world.passes("14:50", "15:00", "15:01", "15:01:15")
    assert world.kraken.sizes[ETH] == 0
    assert world.troubles() == (loop.RECORDS_UNSAVED, loop.RECORDS_UNREAD)
    assert world.keeper.problems == (
        "the database doesn't answer",
        "BTC-USD-PERP (live): records_unread",
        "ETH-USD-PERP (live): records_unsaved, records_unread",
    )
    assert len(world.events()) == 2
    world.tables.failures = set()
    world.tables.instructions = replace(world.tables.instructions, switch="off")
    assert await world.passes("16:00") == ["there is no plan"] or world.keeper.statuses
    assert world.events()[2:] == [
        ("close", 1, SENT),
        ("close", 1, ACCEPTED),
        ("open", 1, FINISHED),
    ]
    assert not await world.keeper.make_pass()


async def test_loop_says_when_it_passed_and_what_is_wrong(world: _World) -> None:
    """Tell the heartbeat how the last pass went, without any amount.

    Given: A new loop with a wrong target for BTC.
    When: It makes a pass, then one after the setting was repaired.
    Then: It knows the time of the last pass. The problem is named and disappears again.
    """
    assert world.keeper.passed_at == MIDNIGHT
    assert world.keeper.problems == ()
    world.tables.instructions = replace(
        world.tables.instructions, targets={ETH: TARGET, BTC: {"value_usd": "25"}}
    )
    await world.passes("08:00")
    assert world.keeper.passed_at == at("08:00")
    assert world.keeper.problems == (
        "BTC-USD-PERP (live): bad_settings (remove an invalid target entry or set it to null)",
    )
    world.tables.instructions = replace(world.tables.instructions, targets={ETH: TARGET})
    await world.passes("08:01")
    assert world.keeper.problems == ()


async def test_loop_knows_its_own_live_orders(world: _World) -> None:
    """Tell the executor which fills belong to the loop.

    Given: A round whose closing order can't be stored, and a rehearsed order in the table.
    When: The executor asks for the orders of both, for a foreign one and for none.
    Then: The loop knows the two live ones only, also after a restart if they are stored.
    """
    played = KeeperOrder(scope_of(mode="dry_run"), MIDNIGHT.date(), 0, "open", 1)
    world.tables.records.append(KeeperRecord(played, SENT, BUY, LOT, at("08:00"), PRICE))
    await world.passes("09:03")
    world.tables.failures = {"save"}
    await world.passes("15:00")
    opening, closing = (item.order.client_order_id for item in world.kraken.sent)
    strangers = (played.client_order_id, "somebody else's", None)
    assert [world.keeper.knows(name) for name in (opening, closing, *strangers)] == [
        True,
        True,
        False,
        False,
        False,
    ]
    world.restart()
    assert not world.keeper.knows(opening)
    await world.keeper.make_pass()
    assert world.keeper.knows(opening)


async def test_fill_replaces_a_lost_answer(world: _World) -> None:
    """Ask for the fills of an order that got no answer.

    Given: An opening order that is executed, but its answer gets lost.
    When: The next pass comes.
    Then: The fill proves the execution. The loop asks only as long as an answer is missing.
    """
    world.kraken.problem = NO_REPLY
    await world.passes("09:03")
    assert world.keeper.statuses[1].size == 0
    world.kraken.problem = None
    await world.passes("09:03:15")
    assert world.keeper.statuses[1].size == LOT
    [order] = [item.order for item in world.kraken.sent]
    assert world.kraken.asked == [[order]]
    assert world.events()[-1] == ("open", 1, "fill:0")


async def test_fill_is_known_before_the_next_closing_order(world: _World) -> None:
    """Don't close the part of another round after a lost answer.

    Given: Two open rounds on the same side with different ends. The closing order of the
        first one is executed, but its answer gets lost.
    When: The next pass comes.
    Then: The fill shows that the first round is closed, so its order isn't repeated. The
        second round is held until its own end.
    """
    world.tables.records = [*_opened(), *_opened(5, at("09:10"), at("10:10"))]
    world.kraken.sizes[ETH] = 2 * LOT
    world.kraken.problem = NO_REPLY
    await world.passes("10:10")
    world.kraken.problem = None
    await world.passes("10:10:15", "10:10:30", "10:11:15", "10:11:30", "10:12")
    assert [(item.order.round_number, item.size) for item in world.kraken.sent] == [(5, LOT)]
    assert world.kraken.sizes[ETH] == LOT
    await world.passes("15:00", "15:01", "15:01:15")
    assert world.kraken.sizes[ETH] == 0


async def test_unreadable_fills_do_not_stop_the_closing(world: _World) -> None:
    """Go on closing if the list of fills can't be read.

    Given: A closing order without an answer that was not executed.
    When: The fills can't be read either.
    Then: The next closing order leaves after the pause.
    """
    await world.passes("09:03")
    world.kraken.failures = {"read_fills", "send"}
    await world.passes("15:00")
    assert world.kraken.sizes[ETH] == LOT
    world.kraken.failures = {"read_fills"}
    await world.passes("15:00:14", "15:00:15")
    assert [item.order.attempt for item in world.kraken.sent] == [1, 1, 2]
    assert world.kraken.sizes[ETH] == 0


async def test_unreadable_position_is_reported_and_closed(world: _World) -> None:
    """Close from the records if Kraken shows nothing.

    Given: An open position that can't be read any more.
    When: Its end comes.
    Then: The second look in a row closes it from the records, and the owner is told.
    """
    await world.passes("09:03")
    world.kraken.failures = {"read_position"}
    await world.passes("15:00")
    assert (world.troubles(), len(world.kraken.sent)) == ((), 1)
    await world.passes("15:00:15")
    assert (world.troubles(), len(world.kraken.sent)) == ((loop.KRAKEN_UNREADABLE,), 2)
    assert world.kraken.sizes[ETH] == 0


async def test_looks_are_counted_in_a_row(world: _World) -> None:
    """Start to count again after a look that showed something else.

    Given: A closed position, and a look in between that shows nothing.
    When: The position is empty again after that.
    Then: One more look has to confirm it before the round is finished.
    """
    await world.passes("09:03", "15:00")
    assert await world.passes("15:01") != [LONG.reason]
    world.kraken.failures = {"read_position"}
    await world.passes("15:01:15")
    world.kraken.failures = set()
    await world.passes("15:01:30")
    assert world.events()[-1] == ("close", 1, ACCEPTED)
    await world.passes("15:01:45")
    assert world.events()[-1] == ("open", 1, FINISHED)


async def test_one_good_look_ends_the_count_of_blind_ones(world: _World) -> None:
    """Tell the owner only about looks in a row that showed nothing.

    Given: An open position.
    When: Every second look can't read it.
    Then: Nobody is told.
    """
    await world.passes("09:03")
    for moment, failures in (
        ("09:04", {"read_position"}),
        ("09:04:15", set[str]()),
        ("09:04:30", {"read_position"}),
    ):
        world.kraken.failures = failures
        await world.passes(moment)
        assert world.troubles() == ()


async def test_position_that_somebody_else_closed_is_forgotten(world: _World) -> None:
    """Show no position once nothing is left of it.

    Given: A position that the owner has closed at Kraken.
    When: Its end comes, and Kraken says that there is nothing to close.
    Then: The round is finished, and the status shows no position any more.
    """
    await world.passes("09:03")
    world.kraken.sizes[ETH] = NOTHING
    await world.passes("15:00", "15:01", "15:01:15")
    assert world.events()[-2:] == [("close", 1, EMPTY), ("open", 1, FINISHED)]
    assert world.keeper.statuses[1].size == 0


async def test_late_fills_are_looked_for_during_an_hour(world: _World) -> None:
    """Ask for a missing answer a while longer than the round lasts, but not for ever.

    Given: A closing order that got no answer, and a second one that closed the position.
    When: Passes come less than an hour after the end of the round, and exactly an hour after.
    Then: Only the first one asks for the fills of the order without an answer.
    """
    await world.passes("09:03")
    world.kraken.failures = {"send"}
    await world.passes("15:00")
    world.kraken.failures = set()
    await world.passes("15:00:15", "15:01:15", "15:01:30")
    assert world.events()[-1] == ("open", 1, FINISHED)
    world.kraken.asked.clear()
    await world.passes("16:01:29")
    assert world.kraken.asked == [[world.kraken.sent[1].order]]
    await world.passes("16:01:30")
    assert len(world.kraken.asked) == 1


async def test_log_quotes_only_errors_that_are_safe(world: _World) -> None:
    """Never write down the text of an unknown error, because it can quote amounts.

    Given: A signal and a position that can't be read.
    When: A pass meets both errors.
    Then: The log has only the type of the database's error, and the text of the venue's.
    """
    world.tables.failures = {"read_wish"}
    world.kraken.failures = {"read_position"}
    lines: list[str] = []
    sink = logger.add(lines.append, format="{message}")
    await world.passes("09:03")
    logger.remove(sink)
    assert "Futures keeper: reading the signal failed: TimeoutError\n" in lines
    assert "Futures keeper: reading the position failed: read_position has no reply\n" in lines


async def test_unreadable_account_opens_nothing(world: _World) -> None:
    """Send nothing if price and account are unknown.

    Given: An account that can't be read.
    When: The strategy wants a position.
    Then: Nothing is sent.
    """
    world.kraken.failures = {"read_account"}
    assert await world.passes("09:03") == ["Kraken could not be read"]
    world.kraken.failures = {"read_position", "read_account"}
    assert await world.passes("09:03:15") == ["Kraken could not be read"]
    assert world.kraken.sent == []


async def test_ignored_reduce_only_stops_everything(world: _World) -> None:
    """Send nothing more once Kraken ignores that an order may only reduce.

    Given: A closing order whose answer doesn't confirm reduce-only.
    When: The answer arrives, and later passes follow.
    Then: The switch goes to off for good, the owner is told, and no order leaves any more.
    """
    await world.passes("09:03")
    world.kraken.problem = REDUCE_ONLY_IGNORED
    await world.passes("15:00")
    assert world.tables.is_turned_off
    assert world.events()[-1] == ("close", 1, ACCEPTED)
    world.kraken.sizes[ETH] = LOT
    notes = await world.passes("15:01")
    assert notes == ["the keeper has stopped, because Kraken ignored reduce-only"]
    assert REDUCE_ONLY_IGNORED in world.troubles()
    assert len(world.kraken.sent) == 2


@pytest.mark.parametrize(
    "instructions",
    [
        KeeperInstructions("on", {ETH: {**TARGET, "value_usd": "26"}}, None, None),
        KeeperInstructions("on", {ETH: TARGET}, "close everything", None),
    ],
    ids=["target", "request"],
)
async def test_wrong_settings_are_reported(world: _World, instructions: KeeperInstructions) -> None:
    """Tell the owner about a wrong setting, and still close.

    Given: An open position, and then a target or a request that isn't valid.
    When: The position's end comes.
    Then: It is closed, and the setting is reported.
    """
    await world.passes("09:03")
    world.tables.instructions = instructions
    await world.passes("15:00")
    assert world.troubles() == (loop.BAD_SETTINGS,)
    assert world.kraken.sizes[ETH] == 0


async def test_no_setting_can_keep_a_position_open(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Close at the end, whatever error the settings cause.

    Given: An open position, and settings whose reading ends with an error that nobody expects.
    When: The end comes.
    Then: The position is closed, and the owner hears about the settings.
    """
    await world.passes("09:03")

    def fail(raw: JsonValue, scope: KeeperScope) -> None:
        """Fail like a broken library."""
        raise RuntimeError(f"nobody expects this for {scope.instrument}")

    monkeypatch.setattr(loop, "read_target", fail)
    monkeypatch.setattr(loop, "read_request", fail)
    await world.passes("15:00")
    assert world.troubles() == (loop.BAD_SETTINGS,)
    assert world.kraken.sizes[ETH] == 0


@pytest.mark.parametrize(
    "newest",
    [
        pytest.param(KeeperInstructions("off", {ETH: TARGET}, None, None), id="switch"),
        pytest.param(KeeperInstructions("on", {ETH: TARGET}, None, "the stop is set"), id="stop"),
        pytest.param(KeeperInstructions("on", {}, None, None), id="target"),
        pytest.param(KeeperInstructions("on", {ETH: TARGET}, "close", None), id="request"),
        pytest.param(None, id="unreadable"),
    ],
)
async def test_order_stays_here_if_somebody_steps_in(
    world: _World, monkeypatch: pytest.MonkeyPatch, newest: KeeperInstructions | None
) -> None:
    """Drop an opening order if the settings changed while the pass was under way.

    Given: A strategy that wants a position.
    When: The settings change, or can't be read any more, while the pass still reads Kraken.
    Then: The order doesn't leave, and its record says so.
    """
    read_account = world.kraken.read_account

    async def change_and_read(instrument: str) -> KeeperAccount:
        """Change the settings in the middle of the pass."""
        if newest is None:
            world.tables.failures = {"read_instructions"}
        else:
            world.tables.instructions = newest
        return await read_account(instrument)

    monkeypatch.setattr(world.kraken, "read_account", change_and_read)
    await world.passes("09:03")
    assert world.kraken.sent == []
    assert world.events() == [("open", 1, SENT), ("open", 1, EXPIRED)]


async def test_rehearsal_does_not_hold_up_a_real_order(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Send a real order although somebody asks for a rehearsal at the same moment.

    Given: A strategy that wants a position with real money.
    When: A rehearsal is asked for while the pass still reads Kraken, even one that can't
        be read.
    Then: The order leaves, and the loop reports no wrong setting.
    """
    read_account = world.kraken.read_account

    async def ask_and_read(instrument: str) -> KeeperAccount:
        """Store a rehearsal in the middle of the pass."""
        world.tables.instructions = replace(world.tables.instructions, rehearsal="play")
        return await read_account(instrument)

    monkeypatch.setattr(world.kraken, "read_account", ask_and_read)
    await world.passes("09:03", "09:04")
    assert len(world.kraken.sent) == 1
    assert world.events() == [("open", 1, SENT), ("open", 1, ACCEPTED)]


async def test_hanging_call_does_not_stop_the_other_contract(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Give up on a call that never ends.

    Given: An open position, and a signal lookup that hangs for the other contract.
    When: The end comes.
    Then: The pass goes on and closes the position.
    """
    await world.passes("09:03")
    world.tables.instructions = replace(
        world.tables.instructions, targets={BTC: TARGET, ETH: TARGET}
    )
    read_wish = world.tables.read_wish

    async def hang(target: KeeperTarget, now: datetime) -> KeeperWish | None:
        """Wait for ever in one of the contracts."""
        if target.plan.scope.instrument == BTC:
            await asyncio.Event().wait()
        return await read_wish(target, now)

    monkeypatch.setattr(world.tables, "read_wish", hang)
    monkeypatch.setattr(loop, "CALL_PATIENCE", 0.01)
    await world.passes("15:00")
    assert world.kraken.sizes[ETH] == 0


def test_waiting_times_fit_together() -> None:
    """Keep the limits in the order that the loop relies on.

    Given: Four calls to the database between the decision and an opening order, and a
        connection to Kraken with a limit of its own.
    When: Each call takes as long as it may.
    Then: The order can still leave in time, and the connection answers before the loop
        gives up on it.
    """
    assert SEND_WINDOW.total_seconds() >= 4 * DATABASE_PATIENCE
    assert connection._TIME_LIMIT.total_seconds() < loop.CALL_PATIENCE


async def test_wrong_request_opens_nothing(world: _World) -> None:
    """Don't open a position while nobody knows what the operator wanted.

    Given: A strategy that wants a position, and a request that can't be read.
    When: A pass looks in the opening time, and again after the request was corrected.
    Then: The first one opens nothing and says why. The second one opens.
    """
    allowed = world.tables.instructions
    world.tables.instructions = replace(allowed, request={"side": "close"})
    assert await world.passes("09:03") == ["a setting is wrong"]
    assert world.troubles() == (loop.BAD_SETTINGS,)
    assert world.kraken.sent == []
    world.tables.instructions = allowed
    await world.passes("09:04")
    assert len(world.kraken.sent) == 1


async def test_switch_is_turned_off_until_it_works(world: _World) -> None:
    """Try again to turn the switch off, because it has to survive a restart.

    Given: A Kraken that ignores reduce-only, while the database can't write the switch.
    When: The next passes find the switch still on, then off.
    Then: Each one tries it again until it is off, and none after that.
    """
    await world.passes("09:03")
    world.kraken.problem = REDUCE_ONLY_IGNORED
    world.tables.failures = {"turn_off"}
    await world.passes("15:00", "15:01")
    assert not world.tables.is_turned_off
    world.tables.failures = set()
    await world.passes("15:02")
    assert world.tables.is_turned_off
    world.tables.is_turned_off = False
    world.tables.instructions = replace(world.tables.instructions, switch="off")
    await world.passes("15:03")
    assert not world.tables.is_turned_off


def _lost() -> list[KeeperRecord]:
    """Return the records of a finished round in the other contract that lost 20 USD."""
    [sent, accepted] = _opened(sent_at=at("08:00"))
    order = replace(sent.order, scope=scope_of(BTC))
    closing = replace(accepted, order=replace(order, purpose="close"), side=SELL)
    return [
        replace(sent, order=order),
        replace(accepted, order=order, size=Decimal("0.1")),
        replace(closing, size=Decimal("0.1"), price=PRICE - 200),
        replace(accepted, order=order, event=FINISHED, size=NOTHING),
    ]


async def test_loss_limit_is_reported(world: _World) -> None:
    """Block openings at the first qualifying loss observation.

    Given: A finished round of the other contract that lost 20 USD.
    When: The strategy wants a position at the first qualifying loss look.
    Then: Nothing is opened until the limit has been checked again.
    """
    world.tables.records = _lost()
    assert await world.passes("09:03") == ["the futures loss limit awaits confirmation"]
    assert world.troubles() == (loop.LOSS_LIMIT_REACHED,)
    assert world.kraken.sent == []


async def test_loss_trip_is_rearmed_by_a_later_audited_reset(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the live latch until a later reset and settled baseline are read.

    Given: A durable trip caused by a finished round in the other contract,
    When: A newer episode is audited and reset while this process still remembers the first trip,
    Then: The switch alone opens nothing, and the explicit baseline permits a new round.
    """
    world.tables.records = _lost()
    await world.passes("09:03", "09:03:15", "09:04")
    trip = world.tables.loss_trips.pop((WALLET, "live"))
    assert world.kraken.sent == []

    async def reset_state(wallet: str, mode: str) -> KeeperLossState:
        """Return the exact scope's reset without affecting the other mode."""
        if (wallet, mode) != (WALLET, "live"):
            return KeeperLossState(None)
        return KeeperLossState(
            None,
            last_trip_at=at("09:04:15"),
            reset_at=at("09:05"),
            baseline_usd=trip.result_usd,
        )

    world.tables.instructions = replace(world.tables.instructions, switch="off")
    monkeypatch.setattr(world.tables, "read_loss_state", reset_state)
    await world.passes("09:05")
    world.tables.instructions = replace(world.tables.instructions, switch="on")
    await world.passes("09:06")
    assert len(world.kraken.sent) == 1
    assert world.kraken.sent[0].order.purpose == "open"


@pytest.mark.parametrize(
    ("eur_usd", "trip_limit"),
    [(None, Decimal(8)), (Decimal("1.2"), None), (Decimal("0.8"), Decimal(8))],
)
async def test_loss_guard_uses_the_owner_converted_ceiling(
    world: _World, eur_usd: Decimal | None, trip_limit: Decimal | None
) -> None:
    """Use the stored conversion or the conservative USD fallback.

    Given: The configured USD cap is above the owner ceiling and own marked losses are between $10 and $12.
    When: Two successive looks use a stored EUR/USD rate or the USD 8 fallback.
    Then: The converted owner ceiling or the fallback governs the trip.
    """
    await world.passes("09:03")
    world.tables.loss_usd_rate = eur_usd
    world.kraken.marks[ETH] = Decimal(850)
    await world.passes("09:03:15", "09:03:30")
    trip = world.tables.loss_trips.get((WALLET, "live"))
    assert (trip is not None) is (trip_limit is not None)
    assert len(world.kraken.sent) == 1
    if trip is not None:
        assert trip.limit_usd == trip_limit


async def test_unknown_held_loss_keeps_one_episode_until_marks_return(world: _World) -> None:
    """Keep unknown risk visible and preserve the original onset until recovery.

    Given: The keeper owns a position but Kraken stops supplying a usable mark.
    When: Five minutes pass and the keeper later observes a usable mark.
    Then: One onset survives across passes, no loss-driven close is sent, and recovery clears it.
    """
    await world.passes("09:03")
    world.kraken.marks[ETH] = None
    await world.passes("09:04", "09:08:59")
    assert world.tables.loss_unknown_since[(WALLET, "live")] == at("09:04")
    assert loop.LOSS_RESULT_UNREADABLE not in world.troubles()
    world.restart()
    await world.passes("09:09")
    assert world.tables.loss_unknown_since[(WALLET, "live")] == at("09:04")
    assert loop.LOSS_RESULT_UNREADABLE in world.troubles()
    assert len(world.kraken.sent) == 1
    world.kraken.marks[ETH] = PRICE
    await world.passes("09:09:15")
    assert (WALLET, "live") not in world.tables.loss_unknown_since
    assert loop.LOSS_RESULT_UNREADABLE not in world.troubles()


async def test_owned_book_uses_a_fresh_ticker_mark_when_position_has_none(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Use only the separate mark reader when the owned position has no native mark.

    Given: An open keeper round whose wallet snapshot carries no mark for ETH,
    When: The ticker mark can be read at the same clock,
    Then: The pass appraises the open risk and leaves the round in place.
    """
    await world.passes("09:03")
    read_position = world.kraken.read_position

    async def without_mark(instrument: str) -> KeeperPosition:
        """Return a position with no embedded mark."""
        shown = await read_position(instrument)
        return replace(shown, mark_price=None, mark_at=None)

    monkeypatch.setattr(world.kraken, "read_position", without_mark)
    await world.passes("09:04")
    assert world.kraken.sizes[ETH] == LOT
    assert len(world.kraken.sent) == 1


async def test_loss_limit_counts_to_the_cent(world: _World) -> None:
    """Stop at the limit, not only behind it.

    Given: A finished round of the other contract, whose loss includes fees.
    When: The limit is exactly that loss, and then one cent more.
    Then: The first limit is reported and opens nothing. The second one allows the order.
    """
    world.tables.records = _lost()
    await world.passes("09:02")
    result = world.keeper.statuses[0].result_usd
    assert result is not None
    loss = -result
    assert loss > 20
    for limit, troubles in ((loss, (loop.LOSS_LIMIT_REACHED,)), (loss + Decimal("0.01"), ())):
        target = {**TARGET, "loss_limit_usd": str(limit)}
        world.tables.instructions = replace(world.tables.instructions, targets={ETH: target})
        await world.passes("09:03:15")
        assert world.troubles() == troubles
    assert len(world.kraken.sent) == 1


async def test_error_in_one_contract_blocks_other_openings(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Block ETH openings when the step for BTC fails.

    Given: Rules that fail for every contract without a plan.
    When: The loop makes a pass.
    Then: BTC reports the error and the common evidence blocks the ETH opening.
    """

    def decide_or_fail(
        plan: KeeperPlan | None, rounds: Sequence[KeeperRound], look: KeeperLook
    ) -> KeeperRecord | KeeperWait:
        """Fail without a plan."""
        assert plan is not None
        return decide(plan, rounds, look)

    monkeypatch.setattr(loop, "decide", decide_or_fail)
    assert await world.passes("09:03") == ["the futures loss result is unknown"]
    assert world.troubles(BTC) == (loop.STEP_FAILED,)
    assert world.kraken.sizes[ETH] == NOTHING


async def test_bad_ledger_preparation_does_not_block_another_contract_close(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Isolate a contract whose ledger cannot be prepared.

    Given: ETH is already held and BTC reconciliation raises an unexpected error.
    When: ETH reaches its scheduled close.
    Then: The BTC failure is visible and the ordinary ETH close still goes out.
    """
    await world.passes("09:03")
    collect = world.keeper._collect_fills

    async def broken_collect(desk: loop._Desk, book: loop._Book) -> None:
        """Raise while preparing only the BTC ledger."""
        if book.scope.instrument == BTC:
            raise ValueError("unreadable BTC records")
        await collect(desk, book)

    monkeypatch.setattr(world.keeper, "_collect_fills", broken_collect)
    await world.passes("15:00")
    assert world.troubles(BTC) == (loop.STEP_FAILED,)
    assert world.kraken.sizes[ETH] == NOTHING


async def test_bad_position_observation_does_not_block_another_contract_close(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Isolate a failed contract observation.

    Given: ETH is held and the per-contract observation code cannot read the BTC entry.
    When: ETH reaches its scheduled close.
    Then: The BTC failure is visible and the ordinary ETH close still goes out.
    """
    await world.passes("09:03")
    observe = world.keeper._look

    async def broken_look(
        desk: loop._Desk,
        book: loop._Book,
        instructions: KeeperInstructions,
        brief: loop._Brief,
        positions: dict[str, KeeperPosition] | None,
    ) -> tuple[tuple[KeeperRound, ...], KeeperLook]:
        """Raise when reading the BTC position."""
        if book.scope.instrument == BTC:
            raise ValueError("unreadable BTC position")
        return await observe(desk, book, instructions, brief, positions)

    monkeypatch.setattr(world.keeper, "_look", broken_look)
    await world.passes("15:00")
    assert world.troubles(BTC) == (loop.STEP_FAILED,)
    assert world.kraken.sizes[ETH] == NOTHING


async def test_rehearsal_sends_nothing(world: _World) -> None:
    """Play the whole day without an order.

    Given: The switch on ``dry_run``, a set stop, and a real position of somebody else.
    When: The day passes, with a restart in between.
    Then: A round is opened, closed and finished in the records of the rehearsal only.
    """
    world.tables.instructions = replace(
        world.tables.instructions, switch="dry_run", obstacle="the stop is set"
    )
    world.kraken.sizes[ETH] = Decimal(1)
    await world.passes("09:03", "09:04")
    assert [(item.scope.mode, item.size) for item in world.keeper.statuses][1] == ("dry_run", LOT)
    world.restart()
    await world.passes("15:00", "15:01", "15:01:15")
    assert world.kraken.sent == []
    assert [event for _, _, event in world.events()] == [SENT, ACCEPTED, SENT, ACCEPTED, FINISHED]
    assert {record.order.scope.mode for record in world.tables.records} == {"dry_run"}
    assert world.troubles() == ()


async def test_request_to_close_ends_the_round(world: _World) -> None:
    """Close at once when an operator asks for no position.

    Given: An open position that the strategy wants to keep.
    When: An operator asks for no position.
    Then: It is closed, and nothing is opened again on that day.
    """
    await world.passes("09:03", "09:30")
    world.tables.instructions = replace(
        world.tables.instructions,
        request={
            "instrument": ETH,
            "mode": "live",
            "side": None,
            "size": None,
            "asked_at": at("09:31").isoformat(),
            "asked_by": "operator",
        },
    )
    notes = await world.passes("09:31", "09:32", "09:32:15", "09:33")
    assert notes[0] == "operator asked for no position"
    assert notes[-1] == "no position is wanted"
    world.tables.signal = KeeperWish(BUY, at("09:33"), "a newer signal")
    notes = await world.passes("09:34")
    assert notes == ["the opening order of this round has already been sent"]
    assert world.kraken.sizes[ETH] == 0


@pytest.mark.parametrize(("switch", "pause"), [("on", 15.0), ("off", 60.0)])
async def test_loop_sleeps_between_two_passes(
    world: _World, monkeypatch: pytest.MonkeyPatch, switch: str, pause: float
) -> None:
    """Make passes for ever, quickly only when there is something to do.

    Given: The switch on or off.
    When: The loop runs until its task is cancelled in the second pause.
    Then: It has made two passes and slept as long as it should.
    """
    world.tables.instructions = replace(
        world.tables.instructions, switch="on" if switch == "on" else "off"
    )
    rest = AsyncMock(side_effect=[None, asyncio.CancelledError])
    monkeypatch.setattr(world.keeper, "_rest", rest)
    with pytest.raises(asyncio.CancelledError):
        await world.keeper.run()
    assert [call.args for call in rest.await_args_list] == [(pause,), (pause,)]


async def test_rest_ends_by_time_or_with_the_loop(world: _World) -> None:
    """Wait only as long as there is a next pass to wait for.

    Given: A loop that goes on, and later one that was asked to end.
    When: It rests, for a moment and then for an hour.
    Then: The first rest ends by its time, the second at once.
    """
    async with asyncio.timeout(5):
        await world.keeper._rest(0.01)
        world.keeper.stop()
        await world.keeper._rest(3600)


async def test_stopped_loop_ends_and_opens_nothing(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Leave the position to the next loop of the wallet.

    Given: A wanted position, and a stop that arrives while the opening order is being stored.
    When: The loop runs.
    Then: It ends after this pass. The order stayed here and is written down as expired.
    """
    world.clock.move_to("09:03")
    save = world.tables.save

    async def save_and_stop(records: Sequence[KeeperRecord]) -> int:
        """Stop the loop between its decision and its order."""
        world.keeper.stop()
        return await save(records)

    monkeypatch.setattr(world.tables, "save", save_and_stop)
    async with asyncio.timeout(5):
        await world.keeper.run()
    assert world.kraken.sent == []
    assert world.events() == [("open", 1, SENT), ("open", 1, EXPIRED)]
