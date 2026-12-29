"""Verify that an operator learns what the futures target keeper makes of a request.

The real loop answers here. Live manual open and close requests go through the
durable ``futures_keeper_requests`` store (with strategy priority and scoped close
handles), while ``dry_run`` rehearsals continue to use ``futures_keeper_rehearsal``.
"""

from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from functools import partial
from uuid import uuid7

import pytest

from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.requests import KeeperDesk
from snapper.application.futures_keeper.requests import KeeperRequestError
from snapper.application.futures_keeper.requests import KeeperRequestUnknownError
from snapper.application.futures_keeper.requests import describe
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.core.futures_keeper_requests import OPENING_UNKNOWN_REASON
from snapper.core.futures_keeper_requests import OPERATOR_FLAT_REASON
from snapper.core.futures_keeper_requests import KeeperAccountBinding
from snapper.core.futures_keeper_requests import KeeperVerifiedAccount
from snapper.core.futures_keeper_requests import NewKeeperOpenRequest
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.json_types import JsonObject
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_request_store import KeeperNow
from tests.application.futures_keeper.fakes import BTC
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOADED
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import OWNER_ACTOR
from tests.application.futures_keeper.fakes import PRICE
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import WALLET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import default_live_binding
from tests.application.futures_keeper.fakes import scope_of

BUY, SELL = TradeSideEnum.BUY, TradeSideEnum.SELL
SIZE = Decimal("0.005")


class Office:
    """An operator, the loop and everything between them."""

    def __init__(self) -> None:
        """Start after the strategy window with the switch on and a running loop."""
        self.clock = FakeClock(at("12:00"))
        self.tables = FakeTables()
        self.kraken = FakeKraken(self.tables, self.clock)
        self.loop = FuturesTargetKeeper(
            self.tables, self.kraken, WALLET, self.clock, credential=LOADED
        )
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
            asked_by=OWNER_ACTOR,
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
    When: An operator asks for the test and later for its scoped close.
    Then: Both answers come after the loop has done it, live uses the durable store,
        and a played test sends nothing.
    """
    switch = "on" if mode == "live" else "dry_run"
    office.tables.instructions = replace(office.tables.instructions, switch=switch)
    if mode == "live":
        answer = await office.desk.start_test(office.request(mode="live"), reference_price=PRICE)
    else:
        answer = await office.desk.start_test(office.request(mode="dry_run"))
    assert answer.startswith("The test holds 0.005 ETH-USD-PERP (buy). It ends by itself at ")
    assert len(office.kraken.sent) == (1 if mode == "live" else 0)
    office.clock.now += timedelta(minutes=2)
    assert await office.desk.close(office.request(None, mode=mode)) == "The position is closed."
    assert office.kraken.sizes[ETH] == 0
    assert not office.kraken.forbidden
    assert len([line for line in office.lines if line.startswith("Waiting until")]) == 1
    if mode == "live":
        assert office.tables.instructions.request is None
        assert len(office.tables.manual_requests) == 2


async def test_closing_manual_live_works_while_switch_is_off_and_halt_set(
    office: Office,
) -> None:
    """Close an open manual live round although the switch is off and live halt is set.

    Given: An open live manual round, followed by switch off and stop latched.
    When: An operator asks to close it via its durable handle.
    Then: The loop closes it with reduce-only; asking again says nothing was open.
    """
    await office.desk.start_test(office.request(mode="live"), reference_price=PRICE)
    office.tables.stop_latched = True
    office.tables.instructions = replace(
        office.tables.instructions, switch="off", obstacle="the stop is set"
    )
    office.clock.now += timedelta(minutes=2)
    assert await office.desk.close(office.request(None, mode="live")) == "The position is closed."
    assert await office.desk.close(office.request(None, mode="live")) == "Nothing was open."


async def test_live_close_flattens_strategy_and_pre_cutover_manual_rounds_scoped(
    office: Office,
) -> None:
    """Allow wallet- and round-scoped early ``flat`` for strategy and pre-cutover manual rounds.

    Given: (1) An open live strategy round (round 0) without a durable manual handle,
        (2) an open pre-cutover manual round (positive round number) without a durable handle,
        (3) a pending pre-cutover close-only legacy ``futures_keeper_request`` carried across
        upgrade, and (4) ``save_live_exit`` failure / dead-loop timeout / malformed live_exits.
    When: Operators invoke ``flat`` or the loop runs after cutover.
    Then: Each open round closes cleanly with reduce-only, malformed ``live_exits`` sets
        ``bad_settings`` without blocking closes, and save/timeout failures surface cleanly.
    """
    office.book("09:10")
    assert await office.desk.close(office.request(None, mode="live")) == "The position is closed."
    assert office.kraken.sizes[ETH] == 0
    assert await office.desk.close(office.request(None, mode="live")) == "Nothing was open."

    pre_cutover = KeeperOrder(scope_of(), at("11:00").date(), 39601, "open", 1)
    office.tables.records += [
        KeeperRecord(pre_cutover, SENT, BUY, SIZE, at("11:00"), PRICE, ends_at=at("13:00")),
        KeeperRecord(pre_cutover, ACCEPTED, BUY, SIZE, at("11:00"), PRICE),
    ]
    office.kraken.sizes[ETH] = SIZE
    assert await office.desk.close(office.request(None, mode="live")) == "The position is closed."
    assert office.kraken.sizes[ETH] == 0

    legacy_open = KeeperOrder(scope_of(), at("11:30").date(), 41401, "open", 1)
    office.tables.records += [
        KeeperRecord(legacy_open, SENT, BUY, SIZE, at("11:30"), PRICE, ends_at=at("13:30")),
        KeeperRecord(legacy_open, ACCEPTED, BUY, SIZE, at("11:30"), PRICE),
    ]
    office.kraken.sizes[ETH] = SIZE
    office.tables.instructions = replace(
        office.tables.instructions,
        request={
            "instrument": ETH,
            "mode": "live",
            "side": None,
            "size": None,
            "asked_at": at("11:35").isoformat(),
            "asked_by": "pre-upgrade",
        },
        live_exits="malformed",
    )
    for _ in range(8):
        office.clock.now += timedelta(seconds=20)
        await office.loop.make_pass()
    assert office.kraken.sizes[ETH] == 0

    office.tables.instructions = replace(office.tables.instructions, request=None, live_exits=None)
    pre_err = KeeperOrder(scope_of(), at("12:30").date(), 45001, "open", 1)
    office.tables.records += [
        KeeperRecord(pre_err, SENT, BUY, SIZE, at("12:30"), PRICE, ends_at=at("14:30")),
        KeeperRecord(pre_err, ACCEPTED, BUY, SIZE, at("12:30"), PRICE),
    ]
    office.kraken.sizes[ETH] = SIZE
    office.tables.failures.add("save_live_exit")
    with pytest.raises(KeeperRequestUnknownError):
        await office.desk.close(office.request(None, mode="live"))
    office.tables.failures.clear()

    office.is_alive = False
    failed_once = False

    async def fail_load_once(seconds: float) -> None:
        """Fail ``load`` on the first poll inside ``_wait_live_round_exit``."""
        nonlocal failed_once
        if not failed_once:
            failed_once = True
            office.tables.failures.add("load")
        else:
            office.tables.failures.discard("load")
        await office.wait(seconds)

    flaky_desk = replace(office.desk, sleep=fail_load_once)
    with pytest.raises(KeeperRequestError, match="Nobody knows whether"):
        await flaky_desk.close(office.request(None, mode="live"))
    office.tables.failures.clear()
    with pytest.raises(KeeperRequestError, match="Nobody knows whether"):
        await office.desk.close(office.request(None, mode="live"))


async def test_close_needs_the_id_of_a_test_of_the_same_contract(office: Office) -> None:
    """Never close the position in one contract with a command for another one.

    Given: An open test of ETH that was asked to close once before.
    When: An operator asks to close BTC with the ID of this test, then to close ETH with an
        unknown ID, with something that isn't an ID, and with the ID of a request to close.
    Then: Every command is refused with its reason, nothing is stored, and the position stays.
        With the right contract and ID it is closed.
    """
    await office.desk.start_test(office.request(), reference_price=PRICE)
    [opening] = office.tables.manual_requests
    office.is_alive = False
    with pytest.raises(KeeperRequestError, match="Nobody knows whether"):
        await office.desk.close(office.request(None))
    [_, waiting] = office.tables.manual_requests
    of_eth = "this request ID is a test of ETH-USD-PERP"
    unknown = "no test has this request ID"
    for instrument, request_id, message in (
        (BTC, opening, of_eth),
        (ETH, str(uuid7()), unknown),
        (ETH, "an old note", unknown),
        (ETH, waiting, unknown),
    ):
        with pytest.raises(KeeperRequestError, match=f"^Nothing was asked for: {message}$"):
            await office.desk.close(
                office.request(None, instrument=instrument), request_id=request_id
            )
    assert list(office.tables.manual_requests) == [opening, waiting]
    assert office.kraken.sizes[ETH] == SIZE
    office.tables.manual_requests.pop(waiting)
    office.is_alive = True
    assert await office.desk.close(office.request(None), request_id=opening) == (
        "The position is closed."
    )


async def test_repeated_opening_answers_for_its_first_request(office: Office) -> None:
    """Say what became of the first request instead of calling it an obstacle.

    Given: An open test that was asked for with a key.
    When: An operator repeats the same command, while the test holds its position, while the
        switch is off, and after the end of the test.
    Then: Each time the answer is about the first request, and no order follows.
    """
    ask = partial(
        office.desk.start_test, reference_price=PRICE, wallet_public_id=WALLET, idempotency_key="k"
    )
    first = await ask(office.request())
    [stored] = office.tables.manual_requests
    office.lines.clear()
    assert await ask(office.request()) == first
    assert office.lines[0] == (
        f"This key has the request {stored} already. Nothing new is asked for."
    )
    office.tables.instructions = replace(office.tables.instructions, switch="off")
    assert await ask(office.request()) == first
    office.clock.now += timedelta(minutes=2)
    assert await office.desk.close(office.request(None)) == "The position is closed."
    assert await ask(office.request()) == "The test is already closed."
    assert len([record for record in office.kraken.sent if record.order.purpose == "open"]) == 1


async def test_repeated_close_answers_for_its_first_request(office: Office) -> None:
    """Say what became of the first request to close, also after the test is over.

    Given: A test that was closed with a key.
    When: An operator repeats the command, with the ID of the test and without.
    Then: The answer is about the first request, and nothing new is stored.
    """
    await office.desk.start_test(office.request(), reference_price=PRICE)
    [opening] = office.tables.manual_requests
    office.clock.now += timedelta(minutes=2)
    close = partial(office.desk.close, idempotency_key="c")
    assert await close(office.request(None), request_id=opening) == "The position is closed."
    stored = dict(office.tables.manual_requests)
    assert await close(office.request(None), request_id=opening) == "The position is closed."
    assert await close(office.request(None)) == "The position is closed."
    with pytest.raises(KeeperRequestError, match="belongs to a different request"):
        await close(office.request(None), request_id=str(uuid7()))
    assert office.tables.manual_requests == stored


async def test_key_of_another_request_is_refused(office: Office) -> None:
    """Don't answer for a request that isn't the one of the command.

    Given: An open test that was asked for with a key.
    When: An operator uses the key for another size, side, contract or wallet, for a request
        to close, or with something that isn't a wallet.
    Then: Every command is refused, and nothing is stored.
    """
    await office.desk.start_test(office.request(), reference_price=PRICE, idempotency_key="k")
    stored = dict(office.tables.manual_requests)
    same = office.request()
    different = "^Nothing was asked for: this idempotency key belongs to a different request$"
    for request, wallet, message in (
        (same.model_copy(update={"size": SIZE * 2}), None, different),
        (office.request(SELL), None, different),
        (office.request(instrument=BTC), None, different),
        (same, str(uuid7()), different),
        (same, "my wallet", "^Nothing was asked for: "),
    ):
        with pytest.raises(KeeperRequestError, match=message):
            await office.desk.start_test(
                request, reference_price=PRICE, wallet_public_id=wallet, idempotency_key="k"
            )
    with pytest.raises(KeeperRequestError, match=different):
        await office.desk.close(office.request(None), idempotency_key="k")
    assert office.tables.manual_requests == stored
    assert len(office.kraken.sent) == 1


async def test_opening_without_an_answer_is_not_called_refused(office: Office) -> None:
    """Tell an operator that nobody knows the outcome, not that Kraken said no.

    Given: A request that ended with an unknown outcome.
    When: An operator repeats the command with its key.
    Then: The answer says that nobody knows it, and that nothing is left.
    """
    await office.desk.start_test(office.request(), reference_price=PRICE, idempotency_key="k")
    [stored] = office.tables.manual_requests
    office.tables.manual_requests[stored] = replace(
        office.tables.manual_requests[stored],
        status="refused",
        refusal_code=OPENING_UNKNOWN_REASON,
        opened_at=None,
    )
    with pytest.raises(KeeperRequestError, match="Nobody knows whether Kraken executed"):
        await office.desk.start_test(office.request(), idempotency_key="k")


async def test_closing_reports_a_position_that_stays_open(office: Office) -> None:
    """Don't claim success while the loop stands still.

    Given: An open live manual round and a loop that stops running.
    When: An operator asks to close it.
    Then: The command fails after five and a half minutes and the close request stays durable.
    """
    await office.desk.start_test(office.request(mode="live"), reference_price=PRICE)
    office.is_alive = False
    with pytest.raises(KeeperRequestError, match="Nobody knows whether the position is closed"):
        await office.desk.close(office.request(None, mode="live"))
    assert any(row.action == "close" for row in office.tables.manual_requests.values())


@pytest.mark.parametrize("late", [False, True])
async def test_closing_during_an_opening_order_is_final_in_rehearsal(
    office: Office, late: bool
) -> None:
    """Don't let a second rehearsal opening order follow a request to close.

    Given: A dry-run strategy whose opening order is stored before or after execution.
    When: An operator asks for no position in just that moment.
    Then: Nothing is open at the end, and the strategy's old signal opens nothing more.
    """
    office.clock.move_to("09:30")
    office.tables.instructions = replace(office.tables.instructions, switch="dry_run")
    office.tables.signal = KeeperWish(BUY, at("09:20"), "strategy")
    save = office.tables.save
    answers: list[str] = []

    async def ask_meanwhile(records: Sequence[KeeperRecord]) -> int:
        """Store the opening order, and let the operator ask before or after it executes."""
        new = await save(records)
        if records[0].event == (ACCEPTED if late else SENT) and not answers:
            answers.append("asked")
            await office.tables.save_request(office.request(None, mode="dry_run"))
        return new

    office.tables.save = ask_meanwhile
    await office.loop.make_pass()
    assert answers
    answer = await office.desk.close(office.request(None, mode="dry_run"))
    assert answer == ("The position is closed." if late else "Nothing was open.")
    for _ in range(10):
        await office.wait(5)
    assert all(item.is_over for item in (await office.desk.read()).of("dry_run", ETH))


@pytest.mark.parametrize("during_fence", [False, True], ids=["before-open", "at-send-fence"])
async def test_live_flat_persists_cutoff_and_suppresses_older_strategy_signal(
    office: Office, monkeypatch: pytest.MonkeyPatch, during_fence: bool
) -> None:
    """Persist an account-scoped cutoff on live ``flat`` even when no round is open yet.

    Given: A live strategy signal from 09:20 before its opening ``SENT`` is visible (either
        before the pass starts or racing at the final ``_may_open`` send fence), and a
        rotated-credential scenario where ``resolve_live_binding`` fails while
        ``resolve_live_exit_binding`` succeeds.
    When: An operator runs ``KeeperDesk.close`` in live mode, and subsequent passes run
        with the 09:20 signal and later with a fresh 09:35 signal.
    Then: ``close`` succeeds across credential rotation, returns ``Nothing was open.`` while
        persisting a cutoff-only ``LiveExitIntent`` that blocks the 09:20 signal (even across
        the send fence), and allows a newer 09:35 signal to open normally.
    """
    office.clock.move_to("09:30")
    office.tables.signal = KeeperWish(BUY, at("09:20"), "older strategy")
    office.tables.failures.add("resolve_live_binding")
    if during_fence:
        real_claim = office.tables.claim_live_opening
        fired = False

        async def click_flat_at_fence(
            record: KeeperRecord,
            *,
            manual_request_id: str | None = None,
            key: KeeperAccountBinding | KeeperVerifiedAccount | None = None,
            now: KeeperNow | None = None,
            decided_at: datetime | None = None,
        ) -> bool:
            """Click live ``flat`` right before the opening ``SENT`` commits, then let fence run."""
            nonlocal fired
            if not fired:
                fired = True
                office.clock.move_to("09:30:01")
                assert (
                    await office.desk.close(office.request(None, mode="live"))
                    == "Nothing was open."
                )
            return await real_claim(
                record,
                manual_request_id=manual_request_id,
                key=key,
                now=now,
                decided_at=decided_at,
            )

        monkeypatch.setattr(office.tables, "claim_live_opening", click_flat_at_fence)
        await office.loop.make_pass()
        assert not office.kraken.sent
        assert office.kraken.sizes[ETH] == 0
    else:
        assert await office.desk.close(office.request(None, mode="live")) == "Nothing was open."
        await office.loop.make_pass()
        assert not office.kraken.sent

    office.clock.move_to("09:31")
    await office.loop.make_pass()
    assert office.kraken.sizes[ETH] == 0

    office.clock.move_to("09:36")
    office.tables.signal = KeeperWish(BUY, at("09:35"), "newer strategy")
    await office.loop.make_pass()
    assert office.kraken.sizes[ETH] > 0


async def test_closing_asks_again_for_a_newer_round_in_rehearsal(office: Office) -> None:
    """Close a rehearsal round that was opened just after the request, too.

    Given: A dry-run loop that opens the strategy's round after the time of the request.
    When: The operator waits for the end of the position.
    Then: The command asks again with a newer time, and the position is closed.
    """
    office.clock.move_to("09:30")
    office.tables.instructions = replace(office.tables.instructions, switch="dry_run")
    look = office.tables.load

    async def open_once(mode: KeeperMode) -> dict[KeeperScope, list[KeeperRecord]]:
        """Open the round between the request and the first look at the records."""
        if office.tables.instructions.rehearsal is not None and not office.tables.records:
            office.clock.now += timedelta(seconds=30)
            office.book("09:30:10", mode="dry_run")
        return await look(mode)

    office.tables.load = open_once
    assert (
        await office.desk.close(office.request(None, mode="dry_run")) == "The position is closed."
    )


async def test_database_that_stumbles_does_not_end_the_wait(
    office: Office, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Go on after a failed look, because the durable request is stored already.

    Given: A database that fails once while the operator waits, for a live test and its close.
    When: The operator asks for both.
    Then: Both commands report the transient error and complete with the right answer.
    """
    get_req, wait = office.tables.get_live_request, office.wait
    fail_next: list[str] = []

    async def stumble(public_id: str) -> object:
        """Fail once whenever the test wants it."""
        if fail_next:
            raise TimeoutError(fail_next.pop())
        return await get_req(public_id)

    async def wait_and_stumble(seconds: float) -> None:
        """Let the loop work, and make the next request poll fail the first time."""
        await wait(seconds)
        if len(office.lines) < 2:
            fail_next.append("look")

    monkeypatch.setattr(office.tables, "get_live_request", stumble)
    desk = replace(office.desk, sleep=wait_and_stumble)
    assert (await desk.start_test(office.request(), reference_price=PRICE)).startswith(
        "The test holds"
    )
    assert "The request can't be read (TimeoutError). Trying again." in office.lines
    office.clock.now += timedelta(minutes=2)
    office.lines.clear()
    assert await desk.close(office.request(None)) == "The position is closed."
    assert "The request can't be read (TimeoutError). Trying again." in office.lines


async def test_failed_write_leaves_the_request_unknown(office: Office) -> None:
    """Don't claim that nothing was asked for when the durable enqueue has no answer.

    Given: A database that fails to confirm ``enqueue_live_open``.
    When: An operator asks for a live test.
    Then: The command raises ``KeeperRequestUnknownError`` without leaking internals.
    """
    office.tables.failures.add("enqueue_live_open")
    with pytest.raises(
        KeeperRequestUnknownError, match="Nobody knows whether the request is stored"
    ):
        await office.desk.start_test(office.request(), reference_price=PRICE)


async def test_live_test_refused_during_strategy_window_and_on_strategy_race(
    office: Office,
) -> None:
    """Refuse live tests that overlap strategy hours or lose a race to the strategy.

    Given: A live test asked during strategy hours, and a dry-run test raced by the strategy.
    When: Both are submitted.
    Then: Live enqueue refuses on strategy window; dry-run drops if the strategy opens first.
    """
    office.clock.move_to("09:30")
    with pytest.raises(KeeperRequestError, match="the strategy may open a position"):
        await office.desk.start_test(office.request(mode="live"), reference_price=PRICE)
    assert not office.tables.manual_requests

    office.tables.instructions = replace(office.tables.instructions, switch="dry_run")
    office.is_alive = False
    request = office.request(mode="dry_run")

    async def strategy_opens(seconds: float) -> None:
        """Open the strategy's round while the operator waits."""
        office.clock.now += timedelta(seconds=seconds)
        office.book("09:31", mode="dry_run")

    desk = replace(office.desk, sleep=strategy_opens)
    with pytest.raises(KeeperRequestError, match="the strategy opened a position first"):
        await desk.start_test(request)


@pytest.mark.parametrize(
    ("problem", "message"),
    [
        ("dead loop", "the loop has not begun it"),
        ("no fill", "The test is refused: empty"),
    ],
)
async def test_test_without_a_position_is_no_success(
    office: Office, problem: str, message: str
) -> None:
    """Say why a live test holds nothing.

    Given: A loop that stands still, or a Kraken that executes nothing.
    When: An operator asks for a live test.
    Then: The command fails with the durable refusal or timeout reason.
    """
    office.is_alive = problem != "dead loop"
    if problem == "no fill":
        office.kraken._execute = lambda record: Decimal(0)
    with pytest.raises(KeeperRequestError, match=message):
        await office.desk.start_test(office.request(), reference_price=PRICE)


async def test_unanswered_opening_order_is_named(office: Office) -> None:
    """Surface venue_unknown cleanly when an opening order gets no reply.

    Given: An opening order whose answer and fills are missing.
    When: The operator waits for the live test.
    Then: The command reports that the venue outcome is unknown and never claims refusal.
    """
    office.kraken.failures |= {"send", "read_fills"}
    with pytest.raises(KeeperRequestError, match="outcome is unknown at Kraken"):
        await office.desk.start_test(office.request(), reference_price=PRICE)


@pytest.mark.parametrize(
    ("case", "message"),
    [
        ("off", "the switch is off"),
        ("halted", "the stop is set"),
        ("no target", "the contract has no target"),
        ("wrong target", "the target is wrong"),
        ("open", "already has a position"),
        ("loss", "the loss limit is reached"),
        ("missing price", "--reference-price"),
    ],
)
async def test_test_that_cannot_begin_is_refused_at_once(
    office: Office, case: str, message: str
) -> None:
    """Refuse a live test before anything is stored if the database already speaks against it.

    Given: Settings, records, or missing reference price that forbid the test.
    When: An operator asks for it.
    Then: The command names the obstacle and enqueues no durable request.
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
    price = None if case == "missing price" else PRICE
    with pytest.raises(KeeperRequestError, match=f"Nothing was asked for: .*{message}"):
        await office.desk.start_test(office.request(), reference_price=price)
    assert not office.tables.manual_requests


@pytest.mark.parametrize("past", ["late", "begun", "closed", "wrong"])
async def test_finished_or_unreadable_request_does_not_block(office: Office, past: str) -> None:
    """Take a new rehearsal test when nothing is left of the last rehearsal request.

    Given: A rehearsal request that is too old, done, or not valid.
    When: An operator asks for a rehearsal test.
    Then: The rehearsal begins.
    """
    office.tables.instructions = replace(office.tables.instructions, switch="dry_run")
    if past == "wrong":
        office.tables.instructions = replace(office.tables.instructions, rehearsal={"mode": "x"})
    else:
        side = None if past == "closed" else BUY
        await office.tables.save_request(office.request(side, mode="dry_run", instrument=BTC))
    if past == "late":
        office.clock.now += timedelta(minutes=5)
    if past == "begun":
        office.book("12:01", result=Decimal(0), instrument=BTC, mode="dry_run")
    answer = await office.desk.start_test(office.request(mode="dry_run"))
    assert answer.startswith("The test holds")


async def test_closing_names_the_request_that_it_replaces_in_rehearsal(office: Office) -> None:
    """Warn the operator when a dry-run close replaces an unfinished rehearsal request.

    Given: A rehearsal request to close BTC that the loop hasn't finished.
    When: An operator asks for no position in ETH in dry-run.
    Then: The command says which rehearsal request it replaces.
    """
    office.tables.instructions = replace(office.tables.instructions, switch="dry_run")
    office.book("09:10", instrument=BTC, mode="dry_run")
    await office.tables.save_request(office.request(None, instrument=BTC, mode="dry_run"))
    assert await office.desk.close(office.request(None, mode="dry_run")) == "Nothing was open."
    assert office.lines == [
        "This replaces the request to close BTC-USD-PERP (dry_run), which the loop has not finished."
    ]


async def test_status_describes_settings_and_records(office: Office) -> None:
    """Show everything that the database knows, with durable live request summary.

    Given: A round that is over in one contract, an open one in the other, and a wrong target.
    When: The status is read.
    Then: It has the switch, both targets, the durable request, the open round, and the result.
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

    async def arrive_late(request: KeeperRequest, expected: object) -> bool:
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
    """Leave live manual requests alone, whatever the caller writes into the mode.

    Given: A rehearsal mode switch and a live-marked request passed to ``hand_in_test``.
    When: Somebody hands in a test and its end, both marked as live.
    Then: Both are rehearsals, durable live requests remain empty, and Kraken hears nothing.
    """
    _rehearse(office)
    test = await office.desk.hand_in_test(office.request())
    await office.wait(5)
    end = await office.desk.hand_in_end(office.request(None))
    assert (test.mode, end.mode) == ("dry_run", "dry_run")
    assert end.ends_round == test.round_number
    assert not office.tables.manual_requests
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
            False,
        ),
    ],
)
async def test_an_operators_rehearsal_to_close_stays_as_long_as_it_counts(
    office: Office, clock: str, targets: JsonObject, is_refused: bool
) -> None:
    """Don't bring back a wish of the strategy that an operator has ended.

    Given: An operator who closed ETH in a rehearsal, while its strategy may still open.
    When: Somebody hands in a test of BTC, whose own opening hours are over.
    Then: It is refused until the strategy for ETH may not open any more.
    """
    _rehearse(office, clock)
    office.tables.instructions = replace(office.tables.instructions, targets=targets)
    closing = office.request(None, mode="dry_run").model_copy(update={"asked_at": at("09:20")})
    await office.tables.save_request(closing)
    if is_refused:
        with pytest.raises(KeeperRequestError, match="still holds the strategy back"):
            await office.desk.hand_in_test(office.request(instrument=BTC))
        assert office.tables.instructions.rehearsal == closing.document
    else:
        await office.desk.hand_in_test(office.request(instrument=BTC))


async def test_older_rehearsal_to_close_is_not_replaced(office: Office) -> None:
    """Protect an operator's rehearsal that an older version has stored.

    Given: A rehearsal to close ETH in the legacy field, and nothing open.
    When: Somebody hands in a test of BTC while the strategy for ETH may still open.
    Then: It is refused, and the status shows the old rehearsal.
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


async def test_live_flat_cancels_queued_and_fences_raced_manual_open(
    office: Office, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Block unsent queued and fence-raced live manual opens after operator ``flat``.

    Given: First, a queued real-money manual open followed by ``KeeperDesk.close`` before
        the loop claims it; second, a claimed manual open racing against ``flat`` right
        at the ``_may_open`` send fence.
    When: ``KeeperDesk.close`` and ``FuturesTargetKeeper.make_pass`` run.
    Then: Both unsent opens are refused with ``operator_flat`` and zero orders reach Kraken.
    """
    office.clock.move_to("12:00")
    queued = await office.tables.enqueue_live_open(
        NewKeeperOpenRequest(
            binding=default_live_binding(),
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            instrument=ETH,
            side=BUY,
            size=SIZE,
            reference_price=PRICE,
            reference_price_at=at("12:00"),
            idempotency_key="flat-cancels-queued-1",
        ),
        now=at("12:00"),
    )
    office.clock.move_to("12:00:05")
    assert await office.desk.close(office.request(None, mode="live")) == "Nothing was open."
    refused = await office.tables.get_live_request(queued.public_id)
    assert refused is not None and refused.status == "refused"
    assert refused.refusal_code == OPERATOR_FLAT_REASON
    await office.loop.make_pass()
    assert office.kraken.sent == []

    office.clock.move_to("12:01:00")
    raced = await office.tables.enqueue_live_open(
        NewKeeperOpenRequest(
            binding=default_live_binding(),
            requested_by_user_public_id=OWNER_ACTOR,
            mode="live",
            instrument=ETH,
            side=BUY,
            size=SIZE,
            reference_price=PRICE,
            reference_price_at=at("12:01:00"),
            idempotency_key="flat-fences-raced-2",
        ),
        now=at("12:01:00"),
    )
    real_claim = office.tables.claim_live_opening
    raced_flat = False

    async def flat_at_manual_fence(
        record: KeeperRecord,
        *,
        manual_request_id: str | None = None,
        key: KeeperAccountBinding | KeeperVerifiedAccount | None = None,
        now: KeeperNow | None = None,
        decided_at: datetime | None = None,
    ) -> bool:
        """Click ``flat`` right before manual opening ``SENT`` commits, then let send fence run."""
        nonlocal raced_flat
        if not raced_flat:
            raced_flat = True
            office.clock.move_to("12:01:02")
            office.tables.failures.add("list_active_live_requests")
            assert await office.desk.close(office.request(None, mode="live")) == "Nothing was open."
            office.tables.failures.discard("list_active_live_requests")
        return await real_claim(
            record,
            manual_request_id=manual_request_id,
            key=key,
            now=now,
            decided_at=decided_at,
        )

    monkeypatch.setattr(office.tables, "claim_live_opening", flat_at_manual_fence)
    await office.loop.make_pass()
    assert office.kraken.sent == []
    settled = await office.tables.get_live_request(raced.public_id)
    assert settled is not None and settled.status == "refused"
    assert settled.refusal_code == OPERATOR_FLAT_REASON


async def test_live_flat_closes_strategy_round_without_stored_proof_or_request_table(
    office: Office,
) -> None:
    """Close an open strategy round via verified running account when proof and request tables fail.

    Given: An open live strategy round (``round_number=0``) while ``resolve_live_exit_binding``,
        ``list_active_live_requests``, and ``latest_live_request`` all fail, and
        ``tables.running_account`` verifies the active production account directly.
    When: An operator runs ``KeeperDesk.close`` in live mode.
    Then: ``close`` falls back to ``resolve_live_running_account``, persists the round-scoped
        ``LiveExitIntent``, polls ``futures_keeper_records`` directly, and closes the position.
    """
    office.clock.move_to("09:05")
    office.book("09:05", mode="live")
    office.tables.running_account = KeeperVerifiedAccount(
        WALLET, default_live_binding().native_account_id, "production"
    )
    office.tables.failures.update(
        {"resolve_live_exit_binding", "list_active_live_requests", "latest_live_request"}
    )
    assert await office.desk.close(office.request(None, mode="live")) == "The position is closed."
    assert office.kraken.sizes[ETH] == 0
