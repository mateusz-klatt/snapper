"""Exercise the keeper loss guard with complete passes and a fake venue and database."""

from collections.abc import Iterator
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final

import pytest

from snapper.application.futures_keeper.database import KeeperLossTrip
from snapper.application.futures_keeper.loop import LOSS_LIMIT_REACHED
from snapper.application.futures_keeper.loop import LOSS_RESULT_UNREADABLE
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.loop import KeeperStatus
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import MAX_LOOK_AGE
from snapper.core.futures_target_keeper import MAX_PRICE_AGE
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.types import TradeSideEnum
from tests.application.futures_keeper.fakes import BTC
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOT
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

_BUY = TradeSideEnum.BUY
_SELL = TradeSideEnum.SELL
_BTC_SIZE: Final = Decimal("0.0002")
_BTC_ENTRY: Final = Decimal(100_000)
_LOSS_CEILING: Final = Decimal(10)
_LOSS_TARGET = {**TARGET, "loss_limit_usd": str(_LOSS_CEILING)}


class _Harness:
    """One wallet with a database, deterministic venue and full keeper loop."""

    def __init__(self) -> None:
        """Configure both contracts with the same loss limit."""
        self.clock = FakeClock()
        self.tables = FakeTables()
        self.tables.instructions = replace(
            self.tables.instructions, targets={BTC: _LOSS_TARGET, ETH: _LOSS_TARGET}
        )
        self.kraken = FakeKraken(self.tables, self.clock)
        self.keeper = FuturesTargetKeeper(self.tables, self.kraken, WALLET, self.clock)

    async def step(self, moment: str) -> None:
        """Run one complete keeper observation and decision pass.

        Args:
            moment: Time on the fixture's trading day.
        """
        self.clock.move_to(moment)
        await self.keeper.make_pass()

    def restart(self) -> None:
        """Replace only the keeper so no previous in-memory trip can survive."""
        self.keeper = FuturesTargetKeeper(self.tables, self.kraken, WALLET, self.clock)

    def reports(self, mode: KeeperMode = "live") -> dict[str, KeeperStatus]:
        """Get the current contract statuses in one mode.

        Args:
            mode: Keeper mode whose statuses to return.

        Returns:
            Last status per contract.
        """
        return {
            status.scope.instrument: status
            for status in self.keeper.statuses
            if status.scope.mode == mode
        }


@pytest.fixture
def harness() -> Iterator[_Harness]:
    """Supply a keeper harness and reject any forbidden exchange order."""
    world = _Harness()
    yield world
    assert not world.kraken.forbidden


def _opened(
    scope: KeeperScope,
    size: Decimal,
    entry: Decimal,
    *,
    opened_at: datetime = at("09:01"),
    ends_at: datetime = at("15:00"),
) -> tuple[KeeperRecord, KeeperRecord]:
    """Build the journal of a confirmed owned long.

    Args:
        scope: Wallet, mode and instrument.
        size: Filled base size.
        entry: Average execution price.
        opened_at: Clock of the opening fill.
        ends_at: Scheduled close clock recorded at the opening.

    Returns:
        The sent and accepted records.
    """
    day = opened_at.astimezone(ZONE).date()
    order = KeeperOrder(scope, day, 0, "open", 1)
    sent = KeeperRecord(order, SENT, _BUY, size, opened_at, entry, ends_at=ends_at)
    return sent, replace(sent, event=ACCEPTED, ends_at=None)


def _live_btc(harness: _Harness) -> None:
    """Seed an owned BTC long whose mark alone loses less than the ceiling.

    Args:
        harness: Fake venue and journal to seed.
    """
    harness.tables.records.extend(_opened(scope_of(BTC), _BTC_SIZE, _BTC_ENTRY))
    harness.kraken.sizes[BTC] = _BTC_SIZE
    harness.kraken.marks[BTC] = Decimal(70_000)


def _live_eth(harness: _Harness) -> None:
    """Seed an owned ETH long whose mark alone loses less than the ceiling.

    Args:
        harness: Fake venue and journal to seed.
    """
    harness.tables.records.extend(_opened(scope_of(ETH), LOT, PRICE))
    harness.kraken.sizes[ETH] = LOT
    harness.kraken.marks[ETH] = Decimal(1200)


def _saved_live_trip(harness: _Harness) -> KeeperLossTrip:
    """Put durable live trip evidence in the database before the next keeper starts.

    Args:
        harness: The persistent fake database and its associated venue.

    Returns:
        The recorded first trip.
    """
    trip = KeeperLossTrip(WALLET, "live", at("09:09"), Decimal("-12.038"), _LOSS_CEILING)
    harness.tables.loss_trips[WALLET, "live"] = trip
    return trip


async def test_joint_loss_waits_for_confirmation_then_closes_both_books(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Trip on the joint open loss only after two observations.

    Given two owned rounds that each lose less than the USD limit,
    When two complete looks see their joint marked loss exceed the limit,
    Then the first holds both books and the second closes both after observing both contracts.
    """
    _live_btc(harness)
    _live_eth(harness)
    calls: list[tuple[str, str]] = []
    read_position = harness.kraken.read_position
    send = harness.kraken.send

    async def observe(instrument: str) -> KeeperPosition:
        """Observe one contract and preserve the call order."""
        calls.append(("look", instrument))
        return await read_position(instrument)

    async def send_with_receipt(
        record: KeeperRecord, *, send_before: datetime | None = None
    ) -> KeeperAnswer:
        """Record an order solely after the preceding venue reads."""
        calls.append((record.order.purpose, record.order.scope.instrument))
        return await send(record, send_before=send_before)

    monkeypatch.setattr(harness.kraken, "read_position", observe)
    monkeypatch.setattr(harness.kraken, "send", send_with_receipt)
    await harness.step("09:10")
    assert set(calls) == {("look", BTC), ("look", ETH)}
    assert not harness.kraken.sent
    assert not harness.tables.loss_trips
    assert all(LOSS_LIMIT_REACHED in status.troubles for status in harness.reports().values())

    calls.clear()
    await harness.step("09:11")
    assert set(calls[:2]) == {("look", BTC), ("look", ETH)}
    assert set(calls[2:]) == {("close", BTC), ("close", ETH)}
    assert {
        (item.order.scope.instrument, item.side, item.size) for item in harness.kraken.sent
    } == {
        (BTC, _SELL, _BTC_SIZE),
        (ETH, _SELL, LOT),
    }
    trip = harness.tables.loss_trips[WALLET, "live"]
    assert (trip.tripped_at, trip.result_usd, trip.limit_usd) == (
        at("09:11"),
        Decimal("-12.038"),
        _LOSS_CEILING,
    )
    assert harness.kraken.sizes == {ETH: NOTHING, BTC: NOTHING}
    assert harness.tables.is_turned_off
    assert all(LOSS_LIMIT_REACHED in status.troubles for status in harness.reports().values())
    assert any(LOSS_LIMIT_REACHED in reason for reason in harness.keeper.problems)


async def test_first_breach_blocks_a_flat_contract_from_opening(harness: _Harness) -> None:
    """Block exposure on the first complete look even before the trip is durable.

    Given a BTC open loss and a prior realized ETH loss that together cross the limit,
    When a fresh opening signal is available for the flat ETH book,
    Then the first wallet-wide breach leaves both the order journal and durable latch unchanged.
    """
    _live_btc(harness)
    day = timedelta(days=1)
    prior_open = at("09:01") - day
    prior_close = at("14:59") - day
    opening, filled = _opened(scope_of(ETH), LOT, PRICE, opened_at=prior_open, ends_at=prior_close)
    close_order = replace(opening.order, purpose="close")
    sent = KeeperRecord(close_order, SENT, _SELL, LOT, prior_close)
    executed = replace(sent, event=ACCEPTED, price=Decimal(1200))
    finished = KeeperRecord(
        opening.order, FINISHED, _BUY, NOTHING, prior_close + timedelta(minutes=1)
    )
    harness.tables.records.extend([opening, filled, sent, executed, finished])
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "the strategy wants more exposure")
    stored_before = list(harness.tables.records)

    await harness.step("09:10")

    assert not harness.kraken.sent
    assert not harness.tables.loss_trips
    assert harness.tables.records == stored_before
    assert "confirmation" in harness.reports()[ETH].note
    assert LOSS_LIMIT_REACHED in harness.reports()[ETH].troubles


async def test_restarted_latched_keeper_finishes_the_owned_remainder_off(
    harness: _Harness,
) -> None:
    """Recover a latched partial close even when opening is switched off.

    Given a persisted live trip and a journal with an outstanding owned remainder,
    When a cold keeper starts with the switch off and no target,
    Then it closes only the remainder and retains the loss indication after the round finishes.
    """
    _live_eth(harness)
    trip = _saved_live_trip(harness)
    original = harness.tables.records[0]
    size = Decimal("0.005")
    prior = KeeperRecord(replace(original.order, purpose="close"), SENT, _SELL, size, at("09:09"))
    harness.tables.records.extend([prior, replace(prior, event=ACCEPTED, price=PRICE)])
    harness.kraken.sizes[ETH] = LOT - size
    harness.kraken.marks[ETH] = None
    harness.tables.instructions = replace(harness.tables.instructions, switch="off", targets=None)
    harness.restart()

    for moment in ("09:10", "09:11", "09:12", "09:13"):
        await harness.step(moment)

    [close] = harness.kraken.sent
    assert (close.order.scope, close.order.purpose, close.size) == (
        scope_of(ETH),
        "close",
        LOT - size,
    )
    assert close.order.attempt == 2
    assert harness.kraken.sizes[ETH] == NOTHING
    assert any(
        row.order == original.order and row.event == FINISHED for row in harness.tables.records
    )
    assert harness.tables.loss_trips[WALLET, "live"] == trip
    assert LOSS_LIMIT_REACHED in harness.reports()[ETH].troubles


@pytest.mark.parametrize("missing", ["mark", "position", "stale_mark", "stale_position"])
async def test_unusable_risk_read_blocks_new_exposure_without_forcing_a_close(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    """Refuse openings when wallet risk is unknown and keep normal exits available.

    Given an owned ETH long and a flat BTC book with a fresh opening signal,
    When position or mark evidence for ETH is unavailable or stale,
    Then BTC cannot open, the risk guard cannot close ETH, and its scheduled exit still works.
    """
    _live_eth(harness)
    harness.kraken.marks[ETH] = None if missing == "mark" else Decimal(600)
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open when risk is known")
    read_position = harness.kraken.read_position

    async def unreadable(instrument: str) -> KeeperPosition:
        """Remove one kind of ETH risk evidence without touching the other scope."""
        if instrument == ETH and missing == "position":
            raise KeeperVenueError("position unavailable")
        position = await read_position(instrument)
        if instrument != ETH:
            return position
        if missing == "mark":
            return replace(position, mark_price=None, mark_at=None)
        if missing == "stale_mark":
            return replace(position, mark_at=harness.clock() - MAX_PRICE_AGE - timedelta(seconds=1))
        return replace(position, read_at=harness.clock() - MAX_LOOK_AGE - timedelta(seconds=1))

    read_mark = harness.kraken.read_mark

    async def supplemental(instrument: str) -> tuple[Decimal, datetime] | None:
        """Keep a stale mark stale when the keeper checks its supplemental source."""
        mark = await read_mark(instrument)
        if instrument == ETH and missing == "stale_mark" and mark is not None:
            return mark[0], harness.clock() - MAX_PRICE_AGE - timedelta(seconds=1)
        return mark

    monkeypatch.setattr(harness.kraken, "read_mark", supplemental)
    monkeypatch.setattr(harness.kraken, "read_position", unreadable)
    await harness.step("09:10")
    assert "unknown" in harness.reports()[BTC].note
    assert LOSS_RESULT_UNREADABLE not in harness.reports()[BTC].troubles
    await harness.step("09:15")
    assert not harness.kraken.sent
    assert not harness.tables.loss_trips
    assert LOSS_RESULT_UNREADABLE in harness.reports()[BTC].troubles
    assert any(LOSS_RESULT_UNREADABLE in reason for reason in harness.keeper.problems)

    if missing == "position":
        harness.kraken.marks[ETH] = None
        monkeypatch.setattr(harness.kraken, "read_position", read_position)
    await harness.step("15:00")
    [close] = harness.kraken.sent
    assert (close.order.scope, close.order.purpose, close.size) == (scope_of(ETH), "close", LOT)
    assert not harness.tables.loss_trips


async def test_unstored_loss_trip_survives_database_outage_and_retries(
    harness: _Harness,
) -> None:
    """Keep the live latch in memory until its original trip can be persisted.

    Given: A confirmed ETH breach and a database that cannot save the trip or turn the switch off.
    When: The database later recovers.
    Then: The keeper never opens BTC, and closes ETH after persisting the original trip.
    """
    _live_eth(harness)
    harness.kraken.marks[ETH] = Decimal(600)
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "a still valid BTC opening")
    await harness.step("09:10")
    harness.tables.failures.update({"trip_loss", "turn_off"})
    await harness.step("09:11")
    assert not harness.tables.loss_trips
    assert not harness.tables.is_turned_off
    assert not harness.kraken.sent

    harness.tables.failures.add("read_loss_state")
    await harness.step("09:12")
    assert not harness.kraken.sent
    assert LOSS_LIMIT_REACHED in harness.reports()[BTC].troubles
    harness.tables.failures.clear()
    await harness.step("09:13")

    trip = harness.tables.loss_trips[WALLET, "live"]
    assert trip.tripped_at == at("09:11")
    assert trip.result_usd < -_LOSS_CEILING
    assert harness.tables.is_turned_off
    [only_close] = harness.kraken.sent
    assert (only_close.order.scope, only_close.order.purpose) == (scope_of(ETH), "close")


async def test_unreadable_baseline_cannot_trip_an_open_position(harness: _Harness) -> None:
    """Leave risk unknown until the scoped baseline is available.

    Given: Existing inventory and current market marks below the loss threshold.
    When: Two successive observations cannot read the scoped loss state.
    Then: The risk outage is recorded and no trip is created or sent to the venue.
    """
    _live_eth(harness)
    harness.kraken.marks[ETH] = Decimal(600)
    harness.tables.failures.add("read_loss_state")
    await harness.step("09:10")
    await harness.step("09:11")
    assert not harness.tables.loss_trips
    assert not harness.kraken.sent
    assert harness.tables.loss_unknown_since[(WALLET, "live")] == at("09:10")
    harness.tables.failures.clear()
    await harness.step("09:12")
    assert not harness.tables.loss_trips
    await harness.step("09:13")
    assert harness.tables.loss_trips[(WALLET, "live")].tripped_at == at("09:13")


async def test_loss_close_waits_for_a_current_durable_claim(harness: _Harness) -> None:
    """Apply the loss latch without sending an unclaimed close.

    Given: A confirmed loss trip and an open keeper position.
    When: Claim persistence times out and then recovers.
    Then: Only the successful later claim sends a close.
    """
    _live_eth(harness)
    harness.kraken.marks[ETH] = Decimal(600)
    harness.tables.failures.add("claim_loss_close")
    await harness.step("09:10")
    await harness.step("09:11")
    assert harness.tables.loss_trips[(WALLET, "live")].tripped_at == at("09:11")
    assert not harness.kraken.sent
    harness.tables.failures.clear()
    await harness.step("09:12")
    [close] = harness.kraken.sent
    assert (close.order.scope, close.order.purpose) == (scope_of(ETH), "close")


async def test_loss_close_expires_when_its_claim_takes_too_long(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Use a fresh wallet position for the next loss-only close attempt.

    Given: A valid loss close and a slow journal claim that outlives the position snapshot.
    When: The claim finishes and another pass gets a new snapshot.
    Then: The first attempt is marked unsent and exactly one later close reaches the venue.
    """
    _live_eth(harness)
    harness.kraken.marks[ETH] = Decimal(600)
    claim = harness.tables.claim_loss_close

    async def slow_claim(trip: KeeperLossTrip, record: KeeperRecord) -> bool:
        """Advance the clock only after the durable claim."""
        answer = await claim(trip, record)
        harness.clock.move_to("09:11:12")
        return answer

    await harness.step("09:10")
    monkeypatch.setattr(harness.tables, "claim_loss_close", slow_claim)
    await harness.step("09:11")
    assert not harness.kraken.sent
    assert [item.event for item in harness.tables.records if item.order.purpose == "close"] == [
        SENT,
        EXPIRED,
    ]
    monkeypatch.setattr(harness.tables, "claim_loss_close", claim)
    await harness.step("09:12")
    [close] = harness.kraken.sent
    assert close.order.attempt == 2


async def test_rehearsal_loss_latches_only_rehearsal_while_live_switch_stays_on(
    harness: _Harness,
) -> None:
    """Keep a dry-run trip and all its effects within rehearsal.

    Given an existing dry-run ETH round losing money and the live switch selected,
    When the rehearsal confirms its loss and closes,
    Then only dry-run records change, the live switch stays on, and no order reaches the venue.
    """
    scope = scope_of(ETH, "dry_run")
    harness.tables.records.extend(_opened(scope, LOT, PRICE))
    harness.kraken.marks[ETH] = Decimal(600)
    await harness.step("09:10")
    await harness.step("09:11")

    assert set(harness.tables.loss_trips) == {(WALLET, "dry_run")}
    record = next(
        item
        for item in harness.tables.records
        if item.order.purpose == "close" and item.event == ACCEPTED
    )
    assert (record.order.scope, record.size) == (scope, LOT)
    assert not harness.kraken.sent
    assert not harness.tables.is_turned_off
    assert harness.tables.instructions.switch == "on"
    assert LOSS_LIMIT_REACHED in harness.reports("dry_run")[ETH].troubles


async def test_latched_guard_never_liquidates_a_mixed_book(
    harness: _Harness,
) -> None:
    """Refuse a guard close when the venue position includes foreign inventory.

    Given one owned BTC lot mixed with foreign BTC and unambiguous keeper ETH,
    When a latched guard tries to close both contract books,
    Then it closes the unambiguous ETH and protects all BTC until the ordinary scheduled exit.
    """
    _live_btc(harness)
    _live_eth(harness)
    _saved_live_trip(harness)
    foreign = Decimal("0.0001")
    harness.kraken.sizes[BTC] += foreign

    await harness.step("09:10")
    await harness.step("09:11")
    [eth_close] = harness.kraken.sent
    assert (eth_close.order.scope, eth_close.size) == (scope_of(ETH), LOT)
    assert harness.kraken.sizes[BTC] == _BTC_SIZE + foreign
    assert "foreign_position" in harness.reports()[BTC].troubles
    assert "own position could not be confirmed" in harness.reports()[BTC].note

    await harness.step("15:00")
    [_, scheduled] = harness.kraken.sent
    assert (scheduled.order.scope, scheduled.size) == (scope_of(BTC), _BTC_SIZE)
    assert "time of the position is over" in scheduled.reason
    assert harness.kraken.sizes[BTC] == foreign
