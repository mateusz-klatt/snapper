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
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.types import TradeSideEnum
from tests.application.futures_keeper.fakes import ACCOUNT_DIGEST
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
    trip = KeeperLossTrip(
        WALLET, "live", at("09:09"), Decimal("-12.038"), _LOSS_CEILING, ACCOUNT_DIGEST
    )
    harness.tables.loss_trips[WALLET, "live"] = trip
    return trip


async def test_joint_loss_latches_both_contracts_without_closing(harness: _Harness) -> None:
    """Latch the wallet-wide loss after two reads without placing any order.

    Given: Two owned rounds that each lose less than the USD limit.
    When: Two complete looks see their joint marked loss exceed the limit.
    Then: The common latch and switch block openings and both positions stay held.
    """
    _live_btc(harness)
    _live_eth(harness)
    await harness.step("09:10")
    assert not harness.kraken.sent
    assert not harness.tables.loss_trips
    assert all(LOSS_LIMIT_REACHED in status.troubles for status in harness.reports().values())

    await harness.step("09:11")
    trip = harness.tables.loss_trips[WALLET, "live"]
    assert (trip.tripped_at, trip.result_usd, trip.limit_usd) == (
        at("09:11"),
        Decimal("-12.038"),
        _LOSS_CEILING,
    )
    assert harness.kraken.sizes == {ETH: LOT, BTC: _BTC_SIZE}
    assert not harness.kraken.sent
    assert harness.tables.is_turned_off
    assert all(LOSS_LIMIT_REACHED in status.troubles for status in harness.reports().values())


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
    Then: The keeper blocks opening orders and persists the original trip when it can.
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
    assert not harness.kraken.sent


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


async def test_rehearsal_loss_latches_only_rehearsal_while_live_switch_stays_on(
    harness: _Harness,
) -> None:
    """Keep a dry-run trip and all its effects within rehearsal.

    Given an existing dry-run ETH round losing money and the live switch selected,
    When the rehearsal confirms its loss,
    Then only dry-run records change, the live switch stays on, and no order reaches the venue.
    """
    scope = scope_of(ETH, "dry_run")
    harness.tables.records.extend(_opened(scope, LOT, PRICE))
    harness.kraken.marks[ETH] = Decimal(600)
    await harness.step("09:10")
    await harness.step("09:11")

    assert set(harness.tables.loss_trips) == {(WALLET, "dry_run")}
    assert all(item.order.purpose == "open" for item in harness.tables.records)
    assert not harness.kraken.sent
    assert not harness.tables.is_turned_off
    assert harness.tables.instructions.switch == "on"
    assert LOSS_LIMIT_REACHED in harness.reports("dry_run")[ETH].troubles


@pytest.mark.parametrize("breached", [False, True])
async def test_timed_close_preserves_master_send_during_database_outage(
    harness: _Harness, breached: bool
) -> None:
    """Send the same scheduled reduction from memory even while the database is down.

    Given: An open keeper position and a clear or already latched loss guard.
    When: Settings, records and all writes fail at the end of the trade.
    Then: The ordinary reduce-only close leaves with the original quantity and scheduling reason.
    """
    _live_eth(harness)
    if breached:
        _saved_live_trip(harness)
    await harness.step("09:10")
    assert not harness.kraken.sent
    harness.tables.failures.update({"load", "read_instructions", "save", "read_loss_state"})
    await harness.step("15:00")
    [sent] = harness.kraken.sent
    assert sent.happened_at == at("15:00")
    assert (sent.order.scope, sent.order.purpose, sent.side, sent.size) == (
        scope_of(ETH),
        "close",
        _SELL,
        LOT,
    )
    assert "time of the position is over" in sent.reason
    assert harness.kraken.sizes[ETH] == NOTHING


@pytest.mark.parametrize(("next_time", "tripped"), [("09:12", True), ("09:12:01", False)])
async def test_failed_read_does_not_restart_the_two_minute_breach_window(
    harness: _Harness, next_time: str, tripped: bool
) -> None:
    """Track a breach across failed reads while bounding its confirmation window.

    Given: A first complete breaching read followed by a failed guard read.
    When: The next complete read still breaches at or after the two-minute boundary.
    Then: Only the read within the original window confirms the trip.
    """
    _live_eth(harness)
    harness.kraken.marks[ETH] = Decimal(600)
    await harness.step("09:10")
    harness.tables.failures.add("read_loss_state")
    await harness.step("09:11")
    assert not harness.tables.loss_trips
    harness.tables.failures.clear()
    await harness.step(next_time)
    assert bool(harness.tables.loss_trips) is tripped
    assert not harness.kraken.sent


@pytest.mark.parametrize("invalid", [True, False])
async def test_unusable_sibling_plan_blocks_openings(harness: _Harness, invalid: bool) -> None:
    """Keep unknown target evidence from widening the wallet-wide limit.

    Given: A flat ETH with a valid entry and a held BTC with an invalid or absent target.
    When: Both venue reads are current and the signal calls for an opening.
    Then: The common risk is unknown and ETH stays flat.
    """
    _live_btc(harness)
    targets = {ETH: _LOSS_TARGET}
    if invalid:
        targets[BTC] = {**_LOSS_TARGET, "loss_limit_usd": "invalid"}
    harness.tables.instructions = replace(harness.tables.instructions, targets=targets)
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open ETH")
    await harness.step("09:10")
    assert not harness.kraken.sent
    assert "unknown" in harness.reports()[ETH].note


async def test_stale_fx_uses_eight_dollar_ceiling(harness: _Harness) -> None:
    """Latch a breach between eight and ten USD when conversion is unavailable.

    Given: No usable euro rate and a marked loss between eight and ten dollars.
    When: The loss is observed twice.
    Then: The owner ceiling used for the latch is exactly eight USD.
    """
    _live_eth(harness)
    harness.kraken.marks[ETH] = Decimal(1000)
    harness.tables.loss_usd_rate = None
    await harness.step("09:10")
    assert Decimal(-10) < harness.reports()[ETH].result_usd < Decimal(-8)
    await harness.step("09:11")
    assert harness.tables.loss_trips[WALLET, "live"].limit_usd == Decimal(8)


@pytest.mark.parametrize("answer_unknown", [True, False])
async def test_an_opening_that_may_change_position_ends_openings_for_that_pass(
    harness: _Harness, answer_unknown: bool
) -> None:
    """Stop using the original wallet snapshot after a send may change the account.

    Given: Simultaneous signals and valid opening evidence for two flat contracts.
    When: The first opening executes or its answer is lost.
    Then: The second waits for another pass and another account read.
    """
    harness.kraken.problem = NO_REPLY if answer_unknown else None
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open both targets")
    await harness.step("09:10")
    assert len(harness.kraken.sent) == 1
    assert harness.kraken.accounts_read == 1
    harness.kraken.problem = None
    await harness.step("09:11")
    assert harness.kraken.accounts_read == 2
    assert {record.order.scope.instrument for record in harness.kraken.sent} == {BTC, ETH}


@pytest.mark.parametrize("slow", ["claim", "account"])
async def test_opening_rechecks_wallet_freshness_after_slow_reads(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, slow: str
) -> None:
    """Discard a wallet observation that expires before an opening leaves.

    Given: A fresh position snapshot at first and a delayed account read or durable claim.
    When: That delay exceeds the wallet observation window.
    Then: The venue sees no order and any successful claim is expired in the journal.
    """
    claim = harness.tables.claim_live_opening
    read_account = harness.kraken.read_account

    async def slow_claim(record: KeeperRecord) -> bool:
        """Advance the clock after the claim commits."""
        accepted = await claim(record)
        harness.clock.now += MAX_LOOK_AGE + timedelta(seconds=1)
        return accepted

    async def slow_account(instrument: str) -> KeeperAccount:
        """Advance the clock after the account has been read."""
        result = await read_account(instrument)
        harness.clock.now += MAX_LOOK_AGE + timedelta(seconds=1)
        return result

    if slow == "claim":
        monkeypatch.setattr(harness.tables, "claim_live_opening", slow_claim)
    else:
        monkeypatch.setattr(harness.kraken, "read_account", slow_account)
    harness.tables.instructions = replace(harness.tables.instructions, targets={ETH: _LOSS_TARGET})
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open ETH")
    await harness.step("09:10")
    assert not harness.kraken.sent
    assert [record.event for record in harness.tables.records] == (
        [SENT, EXPIRED] if slow == "claim" else []
    )


async def test_healthy_eth_only_uses_the_existing_order(harness: _Harness) -> None:
    """Open ETH as before with the existing ETH-only configuration and healthy evidence.

    Given: Today's ETH target, a healthy wallet and no loss latch.
    When: The existing strategy wishes to buy during the opening window.
    Then: The same ETH order leaves at the same price and size.
    """
    harness.tables.instructions = replace(harness.tables.instructions, targets={ETH: TARGET})
    harness.tables.signal = KeeperWish(_BUY, at("09:02"), "open ETH")
    await harness.step("09:03")
    [sent] = harness.kraken.sent
    assert (sent.order.scope, sent.order.purpose, sent.side, sent.size, sent.price) == (
        scope_of(ETH),
        "open",
        _BUY,
        LOT,
        PRICE,
    )
    assert sent.happened_at == at("09:03")


async def test_changed_bound_account_blocks_flat_wallet_and_keeps_latch_visible(
    harness: _Harness,
) -> None:
    """Refuse openings and retain the notice when a different account starts flat.

    Given: A stored trip for the original account and a verified different account.
    When: The keeper visits the selected live mode and then the operator disables it.
    Then: The stored trip remains and the account mismatch is visible in both passes.
    """
    trip = _saved_live_trip(harness)
    harness.tables.account_digest = "2" * 64
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open ETH")
    await harness.step("09:10")
    assert not harness.kraken.sent
    assert "does not match" in harness.reports()[ETH].note
    assert (WALLET, "live") in harness.tables.loss_account_mismatch
    harness.tables.instructions = replace(harness.tables.instructions, switch="off")
    await harness.step("09:11")
    assert harness.tables.loss_trips[WALLET, "live"] == trip
    assert "loss_account_mismatch" in harness.reports()[ETH].troubles


async def test_same_clock_read_cannot_confirm_a_breach(harness: _Harness) -> None:
    """Require two distinct observation times before latching a breach.

    Given: A held ETH position in breach.
    When: Two visits share one timestamp and another occurs 15 seconds later.
    Then: Only the later distinct observation persists the trip.
    """
    _live_eth(harness)
    harness.kraken.marks[ETH] = Decimal(600)
    await harness.step("09:10")
    await harness.step("09:10")
    assert not harness.tables.loss_trips
    await harness.step("09:10:15")
    assert harness.tables.loss_trips[WALLET, "live"].tripped_at == at("09:10:15")
