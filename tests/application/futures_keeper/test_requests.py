"""Verify that an operator learns what the futures target keeper makes of a request.

The real loop answers here. It makes one pass whenever the operator waits.
"""

from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from snapper.application.futures_keeper import requests
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.requests import KeeperDesk
from snapper.application.futures_keeper.requests import KeeperRequestError
from snapper.application.futures_keeper.requests import KeeperRequestUnknownError
from snapper.application.futures_keeper.requests import describe
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_loss_store import KeeperLossReset
from snapper.data.futures_keeper_loss_store import KeeperLossResetError
from snapper.data.futures_keeper_loss_store import KeeperLossResetRequest
from snapper.data.futures_keeper_loss_store import KeeperLossState
from snapper.data.futures_keeper_loss_store import KeeperLossTrip
from tests.application.futures_keeper.fakes import ACCOUNT_DIGEST
from tests.application.futures_keeper.fakes import BTC
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import PRICE
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import WALLET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import scope_of

BUY, SELL = TradeSideEnum.BUY, TradeSideEnum.SELL
SIZE = Decimal("0.005")
_OPERATOR = "01975a8b-3c7d-7000-8000-aaaaaaaaaa01"
_OTHER_WALLET = "01975a8b-3c7d-7000-8000-aaaaaaaaaa02"


class Office:
    """An operator, the loop and everything between them."""

    def __init__(self) -> None:
        """Start at half past nine with the switch on and a running loop."""
        self.clock = FakeClock(at("09:30"))
        self.tables = FakeTables()
        self.kraken = FakeKraken(self.tables, self.clock)
        self.loop = FuturesTargetKeeper(self.tables, self.kraken, WALLET, self.clock)
        self.is_alive = True
        self.lines: list[str] = []
        self.desk = KeeperDesk(self.tables, self.clock, self.wait, self.lines.append)

    async def wait(self, seconds: float) -> None:
        """Let some time pass, with one pass of the loop in it."""
        assert seconds == 5
        self.clock.now += timedelta(seconds=16)
        if self.is_alive:
            await self.loop.make_pass()

    def request(
        self,
        side: TradeSideEnum | None = BUY,
        *,
        mode: KeeperMode = "live",
        instrument: str = ETH,
    ) -> KeeperRequest:
        """Return a request of this moment."""
        return KeeperRequest(
            instrument=instrument,
            mode=mode,
            side=side,
            size=None if side is None else SIZE,
            asked_at=self.clock(),
            asked_by="desk",
        )

    def book(
        self,
        clock: str,
        *,
        result: Decimal | None = None,
        instrument: str = ETH,
        mode: KeeperMode = "live",
    ) -> None:
        """Store a strategy's round that is open, or that is over with a result per unit."""
        scope, day, moment = scope_of(instrument, mode), at(clock).date(), at(clock)
        opening = KeeperOrder(scope, day, 0, "open", 1)
        self.tables.records += [
            KeeperRecord(opening, SENT, BUY, LOT, moment, PRICE, ends_at=at("15:00")),
            KeeperRecord(opening, ACCEPTED, BUY, LOT, moment, PRICE),
        ]
        self.kraken.sizes[instrument] = LOT
        if result is not None:
            closing = KeeperOrder(scope, day, 0, "close", 1)
            self.tables.records += [
                KeeperRecord(closing, SENT, SELL, LOT, moment, PRICE),
                KeeperRecord(closing, ACCEPTED, SELL, LOT, moment, PRICE + result),
                KeeperRecord(opening, FINISHED, BUY, Decimal(0), moment),
            ]
            self.kraken.sizes[instrument] = Decimal(0)


@pytest.fixture
def office() -> Office:
    """Provide an operator with a running loop."""
    return Office()


@pytest.mark.parametrize("mode", ["live", "dry_run"])
async def test_test_begins_and_closes_on_request(office: Office, mode: KeeperMode) -> None:
    """Follow a test by hand from the request to its early end.

    Given: A switch for the mode of the test, and nothing open.
    When: An operator asks for the test and later for no position.
    Then: Both answers come after the loop has done it, and a played test sends nothing.
    """
    switch = "on" if mode == "live" else "dry_run"
    office.tables.instructions = replace(office.tables.instructions, switch=switch)
    answer = await office.desk.start_test(office.request(mode=mode))
    assert answer.startswith("The test holds 0.005 ETH-USD-PERP (buy). It ends by itself at ")
    assert len(office.kraken.sent) == (1 if mode == "live" else 0)
    office.clock.now += timedelta(minutes=2)
    assert await office.desk.close(office.request(None, mode=mode)) == "The position is closed."
    assert office.kraken.sizes[ETH] == 0
    assert not office.kraken.forbidden
    assert len([line for line in office.lines if line.startswith("Waiting until")]) == 1


async def test_closing_works_while_the_switch_is_off(office: Office) -> None:
    """Close the strategy's position although nothing may be opened.

    Given: An open round of the strategy, and the switch off.
    When: An operator asks for no position.
    Then: The loop closes it. Asked again, it says that nothing is open.
    """
    office.book("09:10")
    office.tables.instructions = replace(office.tables.instructions, switch="off")
    assert await office.desk.close(office.request(None)) == "The position is closed."
    assert await office.desk.close(office.request(None)) == "Nothing was open."


async def test_closing_reports_a_position_that_stays_open(office: Office) -> None:
    """Don't claim success while the loop stands still.

    Given: An open round and a loop that doesn't run.
    When: An operator asks for no position.
    Then: The command fails after five and a half minutes, and the request stays.
    """
    office.book("09:10")
    office.is_alive = False
    with pytest.raises(KeeperRequestError, match="Nobody knows whether the position is closed"):
        await office.desk.close(office.request(None))
    assert office.tables.instructions.request is not None


@pytest.mark.parametrize("late", [False, True])
async def test_closing_during_an_opening_order_is_final(office: Office, late: bool) -> None:
    """Don't let a second opening order follow a request to close.

    Given: A strategy whose opening order is stored but may not have left yet.
    When: An operator asks for no position in just that moment.
    Then: Nothing is open at the end, and the strategy's old signal opens nothing more.
    """
    office.tables.signal = KeeperWish(BUY, at("09:20"), "strategy")
    save = office.tables.save
    answers: list[str] = []

    async def ask_meanwhile(records: Sequence[KeeperRecord]) -> int:
        """Store the opening order, and let the operator ask before or after it leaves."""
        new = await save(records)
        if records[0].event == (ACCEPTED if late else SENT) and not answers:
            answers.append("asked")
            await office.tables.save_request(office.request(None))
        return new

    office.tables.save = ask_meanwhile
    await office.loop.make_pass()
    assert answers and len(office.kraken.sent) == late
    answer = await office.desk.close(office.request(None))
    assert answer == ("The position is closed." if late else "Nothing was open.")
    for _ in range(10):
        await office.wait(5)
    assert office.kraken.sizes[ETH] == 0
    assert len(office.kraken.sent) == 2 * late
    office.tables.signal = KeeperWish(BUY, office.clock(), "strategy")
    await office.wait(5)
    assert len(office.kraken.sent) == (2 if late else 1)


async def test_closing_asks_again_for_a_newer_round(office: Office) -> None:
    """Close a round that was opened just after the request, too.

    Given: A loop that opens the strategy's round after the time of the request.
    When: The operator waits for the end of the position.
    Then: The command asks again with a newer time, and the position is closed.
    """
    look = office.tables.load

    async def open_once(mode: KeeperMode) -> dict[KeeperScope, list[KeeperRecord]]:
        """Open the round between the request and the first look at the records."""
        if office.tables.instructions.request is not None and not office.tables.records:
            office.clock.now += timedelta(seconds=30)
            office.book("09:30:10")
        return await look(mode)

    office.tables.load = open_once
    assert await office.desk.close(office.request(None)) == "The position is closed."
    assert office.kraken.sizes[ETH] == 0


async def test_database_that_stumbles_does_not_end_the_wait(office: Office) -> None:
    """Go on after a failed look, because the loop has the request already.

    Given: A database that fails once while the operator waits, for a test and for its end.
    When: The operator asks for both.
    Then: Both commands say so and end with the right answer.
    """
    look, wait = office.tables.load, office.wait
    fail_next: list[str] = []

    async def stumble(mode: KeeperMode) -> dict[KeeperScope, list[KeeperRecord]]:
        """Fail once whenever the test wants it."""
        if fail_next:
            raise TimeoutError(fail_next.pop())
        return await look(mode)

    async def wait_and_stumble(seconds: float) -> None:
        """Let the loop work, and make the next look fail the first time."""
        await wait(seconds)
        if len(office.lines) < 2:
            fail_next.append("look")

    office.tables.load = stumble
    desk = replace(office.desk, sleep=wait_and_stumble)
    assert (await desk.start_test(office.request())).startswith("The test holds")
    assert "The records can't be read (TimeoutError). Trying again." in office.lines
    office.clock.now += timedelta(minutes=2)
    office.lines.clear()
    assert await desk.close(office.request(None)) == "The position is closed."
    assert "The records can't be read (TimeoutError). Trying again." in office.lines


async def test_failed_write_leaves_the_request_unknown(office: Office) -> None:
    """Don't claim that nothing was asked for when the write has no answer.

    Given: A database that doesn't confirm the request.
    When: An operator asks for a test.
    Then: The command says that nobody knows, and doesn't show the text of the error.
    """
    office.tables.failures.add("save_request")
    with pytest.raises(KeeperRequestError, match="Nobody knows whether the request is stored"):
        await office.desk.start_test(office.request())


async def test_strategy_that_opens_first_drops_the_test(office: Office) -> None:
    """Tell the operator that the strategy was faster.

    Given: A test that the loop hasn't seen yet.
    When: The strategy's round is opened before it.
    Then: The command says that the test is dropped.
    """
    office.is_alive = False
    request = office.request()

    async def strategy_opens(seconds: float) -> None:
        """Open the strategy's round while the operator waits."""
        office.clock.now += timedelta(seconds=seconds)
        office.book("09:31")

    desk = replace(office.desk, sleep=strategy_opens)
    with pytest.raises(KeeperRequestError, match="the strategy opened a position first"):
        await desk.start_test(request)


@pytest.mark.parametrize(
    ("problem", "message"),
    [("dead loop", "the loop has not begun it"), ("no fill", "got the answer empty")],
)
async def test_test_without_a_position_is_no_success(
    office: Office, problem: str, message: str
) -> None:
    """Say why a test holds nothing.

    Given: A loop that stands still, or a Kraken that executes nothing.
    When: An operator asks for a test.
    Then: The command fails at the end of its patience and names the reason.
    """
    office.is_alive = problem != "dead loop"
    if problem == "no fill":
        office.kraken._execute = lambda record: Decimal(0)
    with pytest.raises(KeeperRequestError, match=message):
        await office.desk.start_test(office.request())


async def test_unanswered_opening_order_is_named(office: Office) -> None:
    """Don't call an order without an answer a success or a failure of Kraken.

    Given: An opening order whose answer and fills are missing.
    When: The operator waits for the test.
    Then: The command says that there is no answer so far.
    """
    office.kraken.failures |= {"send", "read_fills"}
    with pytest.raises(KeeperRequestError, match="got the answer none so far"):
        await office.desk.start_test(office.request())


@pytest.mark.parametrize(
    ("case", "message"),
    [
        ("off", "the switch is off"),
        ("halted", "the stop is set"),
        ("no target", "the contract has no target"),
        ("wrong target", "the target is wrong"),
        ("open", "already has a position"),
        ("loss", "the loss limit is reached"),
        ("waiting test", "the loop still has the test of BTC-USD-PERP"),
        ("waiting close", "the loop still has the request to close BTC-USD-PERP"),
    ],
)
async def test_test_that_cannot_begin_is_refused_at_once(
    office: Office, case: str, message: str
) -> None:
    """Refuse a test before anything is stored if the database already speaks against it.

    Given: Settings, records or another request that forbid the test.
    When: An operator asks for it.
    Then: The command names the obstacle, and the stored request doesn't change.
    """
    before = office.tables.instructions
    changed = {
        "off": replace(before, switch="off"),
        "halted": replace(before, obstacle="the stop is set"),
        "no target": replace(before, targets=None),
        "wrong target": replace(before, targets={ETH: {**TARGET, "value_usd": "nothing"}}),
    }
    office.tables.instructions = changed.get(case, before)
    if case == "open":
        office.book("09:10")
    if case == "loss":
        office.book("09:10", result=Decimal(-1400), instrument=BTC)
    if case == "waiting test":
        await office.tables.save_request(office.request(instrument=BTC))
    if case == "waiting close":
        office.book("09:10", instrument=BTC)
        await office.tables.save_request(office.request(None, instrument=BTC))
    stored = office.tables.instructions.request
    with pytest.raises(KeeperRequestError, match=f"Nothing was asked for: .*{message}"):
        await office.desk.start_test(office.request())
    assert office.tables.instructions.request == stored


@pytest.mark.parametrize("past", ["late", "begun", "closed"])
async def test_finished_request_does_not_block(office: Office, past: str) -> None:
    """Take a new test when nothing is left of the last request.

    Given: A request that is too old, begun, or done.
    When: An operator asks for a test.
    Then: The test begins.
    """
    side = None if past == "closed" else BUY
    await office.tables.save_request(office.request(side, instrument=BTC))
    if past == "late":
        office.clock.now += timedelta(minutes=5)
    if past == "begun":
        office.book("09:31", result=Decimal(0), instrument=BTC)
    answer = await office.desk.start_test(office.request())
    assert answer.startswith("The test holds")


async def test_unreadable_flat_setting_blocks_manual_open(office: Office) -> None:
    """Keep opening risk fail closed when a legacy singleton cannot be interpreted.

    Given: A malformed singleton that a durable manual request does not replace.
    When: An operator waits for the manual test.
    Then: The request expires without sending and the singleton remains available for inspection.
    """
    malformed = {"mode": "x"}
    office.tables.instructions = replace(office.tables.instructions, request=malformed)
    with pytest.raises(KeeperRequestError, match="request expired"):
        await office.desk.start_test(office.request())
    assert not office.kraken.sent
    assert office.tables.instructions.request == malformed


async def test_closing_names_the_request_that_it_replaces(office: Office) -> None:
    """Warn the operator, because the loop knows only the last request.

    Given: A request to close BTC that the loop hasn't finished.
    When: An operator asks for no position in ETH.
    Then: The command says which request it replaces.
    """
    office.book("09:10", instrument=BTC)
    await office.tables.save_request(office.request(None, instrument=BTC))
    assert await office.desk.close(office.request(None)) == "Nothing was open."
    assert office.lines == [
        "This replaces the request to close BTC-USD-PERP (live), which the loop has not finished."
    ]


async def test_status_describes_settings_and_records(office: Office) -> None:
    """Show everything that the database knows.

    Given: A round that is over in one contract, an open one in the other, and a wrong target.
    When: The status is read.
    Then: It has the switch, both targets, the request, the open round and the result.
    """
    office.book("09:10")
    office.book("09:12", result=Decimal(100), instrument=BTC)
    targets = {ETH: TARGET, BTC: {"strategy_name": "example"}}
    office.tables.instructions = replace(
        office.tables.instructions, targets=targets, obstacle="the stop is set"
    )
    shown = describe(await office.desk.read(), office.clock())
    assert (shown["switch"], shown["live_obstacle"]) == ("on", "the stop is set")
    assert shown["last_request"] is None
    described = shown["targets"]
    assert isinstance(described, dict)
    eth, btc = described[ETH], described[BTC]
    assert isinstance(eth, dict) and isinstance(btc, dict)
    assert (eth["strategy_name"], eth["value_usd"], eth["close_at"]) == (
        "example",
        "25",
        "15:00:00",
    )
    assert "Field required" in str(btc["error"])
    assert shown["contracts"] == [
        {
            "wallet_public_id": WALLET,
            "mode": "live",
            "instrument": ETH,
            "open": [
                {
                    "round_number": 0,
                    "is_test": False,
                    "side": "buy",
                    "held": "0.015",
                    "possible": "0.015",
                    "sent_at": at("09:10").isoformat(),
                    "ends_at": at("15:00").isoformat(),
                    "is_overdue": False,
                    "closing_orders": 0,
                }
            ],
            "rounds": 1,
            "result_usd": "0",
        },
        {
            "wallet_public_id": WALLET,
            "mode": "live",
            "instrument": BTC,
            "open": [],
            "rounds": 1,
            "result_usd": str((Decimal(3200) + 100) * LOT * Decimal("-0.0005") + 100 * LOT),
        },
    ]
    office.tables.instructions = replace(office.tables.instructions, targets=None)
    assert describe(await office.desk.read(), office.clock())["targets"] == {BTC: None, ETH: None}


def _rehearse(office: Office, clock: str = "12:00") -> None:
    """Set the switch to rehearsals and the time to one without the strategy."""
    office.clock.move_to(clock)
    office.tables.instructions = replace(office.tables.instructions, switch="dry_run")


async def test_handed_in_requests_do_not_wait_for_the_loop(office: Office) -> None:
    """Hand in a test and its end, and let the loop do both later.

    Given: A switch for rehearsals and the strategy's hours over.
    When: Somebody hands in a test, the loop runs, and then the end of the test.
    Then: Nothing is printed or waited for, the loop plays both, and Kraken hears nothing.
    """
    _rehearse(office)
    stored = await office.desk.hand_in_test(office.request(mode="dry_run"))
    assert office.tables.instructions.rehearsal == stored.document
    assert not office.tables.records
    await office.wait(5)
    (played,) = (await office.desk.read()).of("dry_run", ETH)
    assert (played.first.round_number, played.is_over) == (stored.round_number, False)
    await office.desk.hand_in_end(office.request(None))
    for _ in range(10):
        await office.wait(5)
    (played,) = (await office.desk.read()).of("dry_run", ETH)
    assert played.is_over
    assert not office.kraken.sent
    assert not office.lines


@pytest.mark.parametrize(
    ("clock", "is_refused"),
    [("07:40", False), ("07:41", True), ("09:59", True), ("10:00", False), ("23:30", False)],
)
async def test_handed_in_test_leaves_the_strategy_its_hours(
    office: Office, clock: str, is_refused: bool
) -> None:
    """Refuse a test that could still be open when the strategy wants to open.

    Given: A strategy that opens between nine and ten, and a test of an hour that may begin
        five minutes late and needs time to close.
    When: Somebody hands in a test at different times.
    Then: It is refused from 80 minutes before nine until ten.
    """
    _rehearse(office, clock)
    if is_refused:
        with pytest.raises(KeeperRequestError, match="the strategy may open a position"):
            await office.desk.hand_in_test(office.request(mode="dry_run"))
    else:
        await office.desk.hand_in_test(office.request(mode="dry_run"))
    assert (office.tables.instructions.rehearsal is None) is is_refused


async def test_handed_in_test_needs_what_every_test_needs(office: Office) -> None:
    """Keep the checks of the command.

    Given: A switch that is off.
    When: Somebody hands in a test.
    Then: It is refused and nothing is stored.
    """
    _rehearse(office)
    office.tables.instructions = replace(office.tables.instructions, switch="off")
    with pytest.raises(KeeperRequestError, match="Nothing was asked for: the switch is off"):
        await office.desk.hand_in_test(office.request(mode="dry_run"))
    assert office.tables.instructions.rehearsal is None


@pytest.mark.parametrize(
    ("case", "message"),
    [
        ("nothing", "nothing is open"),
        ("strategy", "the position belongs to the strategy"),
        ("waiting", "the loop still has the"),
    ],
)
async def test_handed_in_end_is_only_for_tests(office: Office, case: str, message: str) -> None:
    """Never end what isn't a test, and never replace a request that waits.

    Given: No position, one of the strategy, or a request that the loop hasn't seen.
    When: Somebody hands in the end of a test.
    Then: It is refused and the stored request stays.
    """
    _rehearse(office)
    if case == "strategy":
        office.book("09:10", mode="dry_run")
    if case == "waiting":
        await office.tables.save_request(office.request(instrument=BTC, mode="dry_run"))
    stored = office.tables.instructions.rehearsal
    with pytest.raises(KeeperRequestError, match=f"Nothing was asked for: {message}"):
        await office.desk.hand_in_end(office.request(None))
    assert office.tables.instructions.rehearsal == stored


async def test_handed_in_request_never_replaces_a_faster_one(
    office: Office, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Lose against an operator who asks at the same moment.

    Given: An operator whose request arrives after the look at the settings.
    When: Somebody hands in a test.
    Then: It is refused, and the operator's request stays.
    """
    _rehearse(office)
    faster = office.request(None, instrument=BTC, mode="dry_run")
    replace_rehearsal = office.tables.replace_rehearsal

    async def arrive_late(request: KeeperRequest, expected: JsonValue) -> bool:
        """Let the operator be faster."""
        await office.tables.save_request(faster)
        return await replace_rehearsal(request, expected)

    monkeypatch.setattr(office.tables, "replace_rehearsal", arrive_late)
    with pytest.raises(KeeperRequestError, match="another request arrived first"):
        await office.desk.hand_in_test(office.request(mode="dry_run"))
    assert office.tables.instructions.rehearsal == faster.document


async def test_handed_in_request_without_an_answer_is_unknown(office: Office) -> None:
    """Don't call a request refused that may be stored.

    Given: A database that doesn't answer the write.
    When: Somebody hands in a test.
    Then: The error says that nobody knows.
    """
    _rehearse(office)
    office.tables.failures.add("replace_rehearsal")
    with pytest.raises(KeeperRequestUnknownError, match="Nobody knows whether"):
        await office.desk.hand_in_test(office.request(mode="dry_run"))


async def test_handed_in_requests_never_touch_real_money(office: Office) -> None:
    """Leave the live request alone, whatever the caller writes into the mode.

    Given: An operator's request to close with real money.
    When: Somebody hands in a test and its end, both marked as live.
    Then: Both are rehearsals, and the operator's request is still the last live one.
    """
    _rehearse(office)
    await office.tables.save_request(office.request(None))
    real = office.tables.instructions.request
    test = await office.desk.hand_in_test(office.request())
    await office.wait(5)
    end = await office.desk.hand_in_end(office.request(None))
    assert (test.mode, end.mode) == ("dry_run", "dry_run")
    assert end.ends_round == test.round_number
    assert office.tables.instructions.request == real
    assert not office.kraken.sent


async def test_a_second_end_is_refused_while_the_first_waits(office: Office) -> None:
    """Make a repeated end harmless.

    Given: A played test whose end was handed in, and a loop that hasn't seen it.
    When: Somebody hands in the end again.
    Then: It is refused, until the test is over. Then nothing is open any more.
    """
    _rehearse(office)
    await office.desk.hand_in_test(office.request())
    await office.wait(5)
    await office.desk.hand_in_end(office.request(None))
    with pytest.raises(KeeperRequestError, match="the loop still has the request to close"):
        await office.desk.hand_in_end(office.request(None))
    for _ in range(10):
        await office.wait(5)
    with pytest.raises(KeeperRequestError, match="nothing is open"):
        await office.desk.hand_in_end(office.request(None))


@pytest.mark.parametrize(
    ("clock", "targets", "is_refused"),
    [
        (
            "09:30",
            {ETH: TARGET, BTC: {**TARGET, "open_from": "08:00", "open_until": "08:01"}},
            True,
        ),
        ("10:00", {ETH: TARGET, BTC: TARGET}, False),
        ("09:30", {BTC: {**TARGET, "open_from": "08:00", "open_until": "08:01"}}, False),
        (
            "09:30",
            {ETH: "wrong", BTC: {**TARGET, "open_from": "08:00", "open_until": "08:01"}},
            True,
        ),
    ],
)
async def test_an_operators_rehearsal_to_close_stays_as_long_as_it_counts(
    office: Office, clock: str, targets: JsonObject, is_refused: bool
) -> None:
    """Don't bring back a wish of the strategy that an operator has ended.

    Given: An operator who closed ETH in a rehearsal, while its strategy may still open.
    When: Somebody hands in a test of BTC, whose own opening hours are over.
    Then: It is refused until the strategy for ETH may not open any more. Without a valid
        target for ETH nothing could open anyway.
    """
    _rehearse(office, clock)
    office.tables.instructions = replace(office.tables.instructions, targets=targets)
    closing = office.request(None, mode="dry_run").model_copy(update={"asked_at": at("09:20")})
    await office.tables.save_request(closing)
    if is_refused:
        with pytest.raises(
            KeeperRequestError, match="still holds the strategy back|loss guard could not be read"
        ):
            await office.desk.hand_in_test(office.request(instrument=BTC))
        assert office.tables.instructions.rehearsal == closing.document
    else:
        await office.desk.hand_in_test(office.request(instrument=BTC))


async def test_older_rehearsal_to_close_is_not_replaced(office: Office) -> None:
    """Protect an operator's request that an older version has stored.

    Given: A rehearsal to close ETH in the place for real money, and nothing open.
    When: Somebody hands in a test of BTC while the strategy for ETH may still open.
    Then: It is refused, and the status shows the old request.
    """
    _rehearse(office, "09:30")
    closing = office.request(None, mode="dry_run").document
    early = {**TARGET, "open_from": "08:00", "open_until": "08:01"}
    office.tables.instructions = replace(
        office.tables.instructions, request=closing, targets={ETH: TARGET, BTC: early}
    )
    with pytest.raises(KeeperRequestError, match="still holds the strategy back"):
        await office.desk.hand_in_test(office.request(instrument=BTC))
    assert office.tables.instructions.rehearsal is None
    assert describe(await office.desk.read(), office.clock())["last_rehearsal"] == closing


@pytest.mark.parametrize(("minutes", "is_refused"), [(81, False), (79, True), (30, True)])
async def test_clock_change_does_not_shorten_the_time_before_the_strategy(
    office: Office, minutes: int, is_refused: bool
) -> None:
    """Count real minutes when the clocks go forward.

    Given: A strategy that opens at 3:10 on the night in which 2:00 becomes 3:00.
    When: Somebody hands in a test some minutes before that.
    Then: It is refused from 80 real minutes before.
    """
    _rehearse(office)
    target = {**TARGET, "open_from": "03:10", "open_until": "04:00"}
    office.tables.instructions = replace(office.tables.instructions, targets={ETH: target})
    office.clock.now = datetime(2026, 3, 29, 1, 10, tzinfo=UTC) - timedelta(minutes=minutes)
    if is_refused:
        with pytest.raises(KeeperRequestError, match="the strategy may open a position"):
            await office.desk.hand_in_test(office.request())
    else:
        await office.desk.hand_in_test(office.request())


async def test_desk_resets_only_the_explicit_wallet_and_mode(
    office: Office, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Audit the reset without enqueuing a request or enabling the mode.

    Given: The backend approves an audited reset and returns a settled baseline.
    When: The administrator resets the wallet's rehearsal loss.
    Then: The exact scope, operator, reason and UTC time reach the audit boundary.
    """
    office.tables.instructions = replace(office.tables.instructions, switch="off")
    now = office.clock()
    baseline = Decimal("-12.50")
    reset = KeeperLossReset(
        WALLET, "dry_run", now - timedelta(minutes=5), now, _OPERATOR, "flat", baseline
    )
    persist = AsyncMock(return_value=reset)
    monkeypatch.setattr(office.tables, "reset_loss", persist)

    answer = await office.desk.reset_loss(
        WALLET, "dry_run", KeeperLossResetRequest(_OPERATOR, "flat", reset.tripped_at)
    )

    persist.assert_awaited_once_with(
        WALLET, "dry_run", KeeperLossResetRequest(_OPERATOR, "flat", reset.tripped_at), now=now
    )
    assert WALLET in answer and "(dry_run)" in answer
    assert "Mode is disabled" in answer and "-12.50 USD excludes funding" in answer
    assert office.tables.instructions.switch == "off"
    assert office.tables.instructions.request is None


async def test_desk_reports_a_known_reset_refusal(
    office: Office, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Report a refused audited reset through the normal operator error path.

    Given: The scope has an unresolved round and the backend refuses the reset.
    When: An administrator asks the desk to reset the scope.
    Then: The command reports a refusal and records no ordinary keeper request.
    """
    persist = AsyncMock(side_effect=KeeperLossResetError("unresolved round"))
    monkeypatch.setattr(office.tables, "reset_loss", persist)
    with pytest.raises(KeeperRequestError, match="Reset refused: unresolved round"):
        await office.desk.reset_loss(
            WALLET, "live", KeeperLossResetRequest(_OPERATOR, "reason", office.clock())
        )
    assert office.tables.instructions.request is None


async def test_reading_trip_then_reset_baseline_restores_only_that_mode(
    office: Office, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Use the settled reset baseline instead of making old losses permanently veto tests.

    Given: Closing losses in both modes and a durable trip in the rehearsal wallet.
    When: The durable trip is explicitly reset with the rehearsal ledger baseline.
    Then: Only the rehearsal precheck resumes and the live trip still blocks tests.
    """
    office.clock.now = at("16:00")
    office.tables.instructions = replace(office.tables.instructions, switch="dry_run")
    office.book("09:10", result=Decimal(-1400), instrument=BTC, mode="dry_run")
    office.book("09:12", result=Decimal(-1500), instrument=BTC, mode="live")
    now = office.clock()
    trip = KeeperLossTrip(WALLET, "dry_run", now, Decimal("-25"), Decimal(20), ACCOUNT_DIGEST)
    live_trip = KeeperLossTrip(WALLET, "live", now, Decimal("-25"), Decimal(20), ACCOUNT_DIGEST)
    office.tables.loss_trips.update({(WALLET, "dry_run"): trip, (WALLET, "live"): live_trip})
    request = office.request(mode="dry_run")

    with pytest.raises(KeeperRequestError, match="the loss limit is reached"):
        await office.desk.hand_in_test(request)

    baseline = (await office.desk.read()).result_usd(WALLET, "dry_run")
    assert baseline < -20
    state = AsyncMock(
        side_effect=[
            KeeperLossState(None, last_trip_at=now, reset_at=now, baseline_usd=baseline),
            KeeperLossState(live_trip, last_trip_at=now),
        ]
    )
    monkeypatch.setattr(office.tables, "read_loss_state", state)
    stored = await office.desk.hand_in_test(request)
    assert stored.mode == "dry_run"
    office.tables.instructions = replace(office.tables.instructions, switch="on")
    with pytest.raises(KeeperRequestError, match="the loss limit is reached"):
        await office.desk.start_test(office.request(mode="live"))
    assert [call.args for call in state.await_args_list] == [(WALLET, "dry_run"), (WALLET, "live")]


@pytest.mark.parametrize("other_wallet_active", [False, True])
async def test_other_wallet_loss_cannot_veto_a_healthy_active_rehearsal(
    office: Office, other_wallet_active: bool
) -> None:
    """Keep global request prechecks independent of other wallets' losses.

    Given: A healthy wallet and another wallet with a finished loss and a durable trip.
    When: The same dry-run request is checked with the other wallet active or inactive.
    Then: The healthy wallet remains eligible and the request is stored.
    """
    office.clock.now = at("16:00")
    office.tables.instructions = replace(office.tables.instructions, switch="dry_run")
    office.book("09:10", result=Decimal(-1400), instrument=BTC, mode="dry_run")
    office.tables.records = [
        replace(
            record,
            order=replace(
                record.order, scope=replace(record.order.scope, wallet_public_id=_OTHER_WALLET)
            ),
        )
        for record in office.tables.records
    ]
    mode: KeeperMode = "dry_run"
    trip = KeeperLossTrip(
        _OTHER_WALLET, mode, office.clock(), Decimal("-25"), Decimal(20), ACCOUNT_DIGEST
    )
    office.tables.loss_trips[(_OTHER_WALLET, mode)] = trip
    office.tables.active_wallets = (_OTHER_WALLET, WALLET) if other_wallet_active else (WALLET,)
    answer = await office.desk.hand_in_test(office.request(mode=mode))
    assert answer.mode == mode
    assert office.tables.instructions.rehearsal == answer.document


@pytest.mark.parametrize("obstacle", ["unreadable", "unknown", "outside", "account_mismatch"])
async def test_unavailable_scoped_loss_evidence_refuses_test_precheck(
    office: Office, obstacle: str
) -> None:
    """Keep an unverified active wallet from passing the preliminary gate.

    Given: The only active wallet has unavailable or unresolved durable loss evidence.
    When: An administrator asks for a test.
    Then: The desk refuses it and keeps the mode request empty.
    """
    if obstacle == "unreadable":
        office.tables.failures.add("read_loss_state")
        reason = "the wallet's loss guard could not be read"
    elif obstacle == "account_mismatch":
        office.tables.loss_account_mismatch.add((WALLET, "live"))
        reason = "the wallet's loss guard belongs to a different account"
    elif obstacle == "outside":
        observed_at = office.clock()
        await office.tables.set_foreign_position(WALLET, observed_at, present=True)
        reason = "a futures position was opened outside the keeper"
        assert {
            "wallet_public_id": WALLET,
            "mode": "live",
            "active_trip_at": None,
            "account_mismatch": False,
            "foreign_position_since": observed_at.isoformat(),
            "unknown_rounds": [],
        } in await office.desk.loss_status(await office.desk.read())
    else:
        await office.tables.set_loss_unknown(WALLET, "live", office.clock())
        reason = "the wallet's loss result is unknown"
    with pytest.raises(KeeperRequestError, match=reason):
        await office.desk.start_test(office.request())
    assert office.tables.instructions.request is None


@pytest.mark.parametrize("owner_is_stricter", [False, True])
async def test_test_precheck_uses_the_strictest_contract_and_owner_limits(
    office: Office, owner_is_stricter: bool
) -> None:
    """Refuse the test immediately when the common ceiling is already breached.

    Given: An ETH target with a higher loss cap than the shared owner or BTC ceiling.
    When: The finished BTC loss is above eight dollars and the operator requests an ETH test.
    Then: The preliminary check refuses before putting a request in the journal.
    """
    office.clock.now = at("16:00")
    btc_limit = "20" if owner_is_stricter else "8"
    office.tables.instructions = replace(
        office.tables.instructions,
        switch="dry_run",
        targets={ETH: TARGET, BTC: {**TARGET, "loss_limit_usd": btc_limit}},
    )
    office.tables.loss_usd_rate = None if owner_is_stricter else Decimal(10)
    office.book("09:10", result=Decimal(-600), instrument=BTC, mode="dry_run")
    with pytest.raises(KeeperRequestError, match="the loss limit is reached"):
        await office.desk.hand_in_test(office.request(mode="dry_run"))
    assert office.tables.instructions.rehearsal is None


async def test_status_names_old_unknown_round_before_enabling_keeper(office: Office) -> None:
    """Expose the exact historical round the operator may accept while the mode is off.

    Given: A disabled mode and an old journal entry marked finished without a closing fill.
    When: The operator reads the keeper's loss scopes before enabling it.
    Then: The scope names the round ID and leaves the active trip empty.
    """
    office.tables.instructions = replace(office.tables.instructions, switch="off")
    office.book("09:10")
    opening = office.tables.records[0]
    office.tables.records.append(
        replace(
            opening,
            event=FINISHED,
            size=Decimal(0),
            happened_at=at("15:00"),
            ends_at=None,
        )
    )
    office.clock.now = at("16:00")
    state = await office.desk.read()
    assert {
        "wallet_public_id": WALLET,
        "mode": "live",
        "active_trip_at": None,
        "account_mismatch": False,
        "foreign_position_since": None,
        "unknown_rounds": [opening.order.client_order_id],
    } in await office.desk.loss_status(state)


async def test_obsolete_close_request_has_no_strategy_window_with_invalid_target(
    office: Office,
) -> None:
    """Leave a malformed legacy target out of a rehearsal close request's window.

    Given: An older close request for ETH and a now invalid ETH target.
    When: The desk checks whether the close still silences opening signals.
    Then: The request supplies no strategy window.
    """
    _rehearse(office, "09:30")
    office.tables.instructions = replace(office.tables.instructions, targets={ETH: "wrong"})
    await office.tables.save_request(office.request(None, mode="dry_run"))
    assert requests._find_ban(await office.desk.read(), office.clock()) is None
