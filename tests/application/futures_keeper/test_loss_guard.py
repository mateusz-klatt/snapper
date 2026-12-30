"""Exercise the keeper loss guard with complete passes and a fake venue and database."""

import asyncio
from collections.abc import Iterator
from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest

from snapper.application.futures_keeper import loop
from snapper.application.futures_keeper.database import KeeperLossState
from snapper.application.futures_keeper.database import KeeperLossTrip
from snapper.application.futures_keeper.loop import LOSS_LIMIT_REACHED
from snapper.application.futures_keeper.loop import LOSS_RESULT_UNREADABLE
from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.loop import KeeperStatus
from snapper.application.futures_keeper.settings import KeeperSwitch
from snapper.core.futures_keeper_loss import FOREIGN_POSITION_CODE
from snapper.core.futures_keeper_loss import FOREIGN_POSITION_REASON
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import MAX_LOOK_AGE
from snapper.core.futures_target_keeper import MAX_OPENING_ATTEMPTS
from snapper.core.futures_target_keeper import MAX_PRICE_AGE
from snapper.core.futures_target_keeper import OPENING_EVIDENCE_EXPIRED
from snapper.core.futures_target_keeper import OPENING_JOURNAL_CHANGED
from snapper.core.futures_target_keeper import SEND_WINDOW
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperLook
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPlan
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import KeeperWait
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.futures_target_keeper_venue import OpeningEvidence
from snapper.core.types import TradeSideEnum
from snapper.data.futures_keeper_loss_store import KeeperLossObservation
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
    Then: The keeper holds the outage in memory, skips further database calls and sends nothing.
    """
    _live_eth(harness)
    harness.kraken.marks[ETH] = Decimal(600)
    harness.tables.failures.add("read_loss_state")
    await harness.step("09:10")
    await harness.step("09:11")
    assert not harness.tables.loss_trips
    assert not harness.kraken.sent
    assert not harness.tables.loss_unknown_since
    assert harness.keeper._desks["live"].loss_unreadable_since == at("09:10")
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
    result = harness.reports()[ETH].result_usd
    assert result is not None and Decimal(-10) < result < Decimal(-8)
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
        harness.clock.now += SEND_WINDOW + timedelta(seconds=1)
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


@pytest.mark.parametrize("after_claim", [False, True])
async def test_expired_evidence_never_consumes_the_round_or_attempt_budget(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, after_claim: bool
) -> None:
    """Keep a healthy opening available after repeated evidence-only stops and a restart.

    Given: Evidence that expires before a decision or after a committed claim.
    When: More than the ordinary maximum number of stops occur before a healthy pass.
    Then: One order leaves, using a distinct id for every prior claim that was stored.
    """
    harness.tables.instructions = replace(harness.tables.instructions, targets={ETH: _LOSS_TARGET})
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open ETH")
    claim, read_account = harness.tables.claim_live_opening, harness.kraken.read_account

    async def slow_claim(record: KeeperRecord) -> bool:
        """Let the opening evidence expire while the claim commits."""
        answer = await claim(record)
        harness.clock.now += SEND_WINDOW + timedelta(seconds=1)
        return answer

    async def slow_account(instrument: str) -> KeeperAccount:
        """Use up the decision window without reserving any attempt."""
        account = await read_account(instrument)
        harness.clock.now += MAX_LOOK_AGE + timedelta(seconds=1)
        return account

    stops = MAX_OPENING_ATTEMPTS + 1
    with monkeypatch.context() as patch:
        if after_claim:
            patch.setattr(harness.tables, "claim_live_opening", slow_claim)
        else:
            patch.setattr(harness.kraken, "read_account", slow_account)
        for offset in range(stops):
            await harness.step(f"09:{10 + offset}")
            harness.restart()
    assert not harness.kraken.sent
    expired = [record for record in harness.tables.records if record.event == EXPIRED]
    assert [record.reason for record in expired] == [OPENING_EVIDENCE_EXPIRED] * (
        stops if after_claim else 0
    )
    await harness.step("09:20")
    [sent] = harness.kraken.sent
    assert sent.order.attempt == (stops + 1 if after_claim else 1)
    assert sent.order.client_order_id not in {record.order.client_order_id for record in expired}


@pytest.mark.parametrize("close_price", [Decimal(70_000), Decimal(40_000)])
async def test_sibling_close_after_claim_forces_fresh_wallet_valuation(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, close_price: Decimal
) -> None:
    """Revalue a sibling fill that a second keeper stores during the ETH claim.

    Given: A held BTC long marked below the loss limit and a flat ETH contract.
    When: Another keeper closes BTC after ETH reserves its opening.
    Then: ETH waits, and the next observation opens only if the new loss is within the limit.
    """
    _live_btc(harness)
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open ETH")
    claim = harness.tables.claim_live_opening
    opened = harness.tables.records[0]
    sent = KeeperRecord(replace(opened.order, purpose="close"), SENT, _SELL, _BTC_SIZE, at("09:10"))
    fill = replace(sent, event=ACCEPTED, price=close_price)
    finished = replace(opened, event=FINISHED, size=NOTHING, happened_at=at("09:10"), ends_at=None)

    async def close_after_claim(record: KeeperRecord) -> bool:
        """Publish the sibling close only after the opening has been reserved."""
        assert record.order.scope.instrument == ETH
        claimed = await claim(record)
        harness.tables.records.extend((sent, fill, finished))
        harness.kraken.sizes[BTC] = NOTHING
        return claimed

    with monkeypatch.context() as patch:
        patch.setattr(harness.tables, "claim_live_opening", close_after_claim)
        await harness.step("09:10")
    assert not harness.kraken.sent
    eth_journal = [
        record for record in harness.tables.records if record.order.scope.instrument == ETH
    ]
    assert [record.event for record in eth_journal] == [SENT, EXPIRED]
    assert eth_journal[-1].reason == OPENING_JOURNAL_CHANGED
    assert read_rounds(eth_journal)[0].openings[0].admission_expired
    harness.restart()
    await harness.step("09:11")
    if close_price == Decimal(70_000):
        [opening] = harness.kraken.sent
        assert (opening.order.scope.instrument, opening.order.attempt) == (ETH, 2)
    else:
        assert not harness.kraken.sent
        assert LOSS_LIMIT_REACHED in harness.reports()[ETH].troubles


async def test_saving_already_valued_pending_record_keeps_opening_valid(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Do not treat an unchanged pending record as new evidence when it is stored.

    Given: A BTC round finished in memory with its known close already in the journal.
    When: That exact pending record is saved during an ETH opening claim.
    Then: The reload represents the same wallet evidence and the opening leaves.
    """
    _live_btc(harness)
    opened = harness.tables.records[0]
    sent = KeeperRecord(replace(opened.order, purpose="close"), SENT, _SELL, _BTC_SIZE, at("09:08"))
    harness.tables.records.extend((sent, replace(sent, event=ACCEPTED, price=Decimal(70_000))))
    pending = replace(opened, event=FINISHED, size=NOTHING, happened_at=at("09:09"), ends_at=None)
    btc = harness.keeper._desks["live"].books[BTC]
    btc.unsaved.append(pending)
    harness.kraken.sizes[BTC] = NOTHING
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open ETH")
    collect = harness.keeper._collect_fills
    claim = harness.tables.claim_live_opening

    async def defer_flush(desk: loop._Desk, book: loop._Book) -> None:
        """Leave the already known BTC record pending until the claim."""
        if book is not btc:
            await collect(desk, book)

    async def flush_after_claim(record: KeeperRecord) -> bool:
        """Move the identical record to durable storage."""
        claimed = await claim(record)
        await harness.keeper._store(btc, ())
        return claimed

    monkeypatch.setattr(harness.keeper, "_collect_fills", defer_flush)
    monkeypatch.setattr(harness.tables, "claim_live_opening", flush_after_claim)
    await harness.step("09:10")
    [opening] = harness.kraken.sent
    assert opening.order.scope.instrument == ETH
    assert pending in harness.tables.records and not btc.unsaved


async def test_trade_price_expires_during_claim_without_charging_attempt(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Apply the trade's own expiry even with a newly read ticker.

    Given: A ticker whose last trade is one second from the maximum age.
    When: Two seconds pass before the claim can be rechecked.
    Then: The order stays unsent and its expiry does not charge an attempt.
    """
    harness.tables.instructions = replace(harness.tables.instructions, targets={ETH: _LOSS_TARGET})
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open ETH")
    normal_account = harness.kraken.read_account
    claim = harness.tables.claim_live_opening

    async def old_trade(instrument: str) -> KeeperAccount:
        """Return a fresh ticker observation containing an old last trade."""
        account = await normal_account(instrument)
        price_at = account.read_at - MAX_PRICE_AGE + timedelta(seconds=1)
        return replace(account, price_at=price_at, ticker_read_at=account.read_at)

    async def slow_claim(record: KeeperRecord) -> bool:
        """Advance the clock by two seconds."""
        claimed = await claim(record)
        harness.clock.now += timedelta(seconds=2)
        return claimed

    monkeypatch.setattr(harness.kraken, "read_account", old_trade)
    monkeypatch.setattr(harness.tables, "claim_live_opening", slow_claim)
    await harness.step("09:10")
    assert not harness.kraken.sent
    assert harness.tables.records[-1].reason == OPENING_EVIDENCE_EXPIRED
    assert read_rounds(harness.tables.records)[0].openings[0].admission_expired


@pytest.mark.parametrize("delay", [0, 0.5, 1, 1.5, 1.8, 2, 2.2, 2.5, 3])
async def test_eth_opening_matches_master_at_each_venue_latency(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, delay: float
) -> None:
    """Retain the ETH-only opening boundary measured on master 8aaa69a39.

    Given: One ETH target, one position snapshot and three calls to read the account.
    When: Each venue call takes the same simulated time.
    Then: The keeper and master agree on whether to send, with the same side and size.
    """
    harness.tables.instructions = replace(harness.tables.instructions, targets={ETH: _LOSS_TARGET})
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open ETH")
    kraken = harness.kraken
    read_account = kraken.read_account
    read_loss = harness.tables.read_loss_state

    async def positions() -> dict[str, KeeperPosition]:
        """Read both contract sizes from one request."""
        result = {name: await kraken.read_position(name) for name in (BTC, ETH)}
        harness.clock.now += timedelta(seconds=delay)
        return result

    async def account(instrument: str) -> KeeperAccount:
        """Spend one call each on open orders, account balance and ticker."""
        values = await read_account(instrument)
        harness.clock.now += timedelta(seconds=3 * delay)
        return replace(values, ticker_read_at=values.read_at + timedelta(seconds=2 * delay))

    async def database_read(wallet: str, mode: KeeperMode) -> KeeperLossState:
        """Include a small database delay so the boundary also exercises a fresh reread."""
        harness.clock.now += timedelta(seconds=0.02)
        return await read_loss(wallet, mode)

    monkeypatch.setattr(kraken, "read_positions", positions, raising=False)
    monkeypatch.setattr(kraken, "read_account", account)
    monkeypatch.setattr(harness.tables, "read_loss_state", database_read)
    await harness.step("09:10")
    expected = [(_BUY, LOT)] if delay <= 2.5 else []
    assert [(record.side, record.size) for record in kraken.sent] == expected


@pytest.mark.parametrize("delay", [0, 0.5, 1, 1.5, 1.8, 2, 2.2, 2.5, 3])
async def test_two_contract_openings_match_master_at_each_venue_latency(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, delay: float
) -> None:
    """Keep both contracts eligible at the measured master 75d61ceaf latency boundary.

    Given: Buy signals on flat BTC and ETH contracts and healthy wallet evidence.
    When: Each venue request takes the specified time and the keeper runs four passes.
    Then: The same orders as master leave once each with an intervening fresh observation.
    """
    kraken = harness.kraken
    kraken.marks[BTC] = Decimal(80_000)
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open both")
    read_position = kraken.read_position
    read_account = kraken.read_account
    send = kraken.send
    read_loss = harness.tables.read_loss_state

    async def position(instrument: str) -> KeeperPosition:
        """Charge one venue call for a single-contract read."""
        snapshot = await read_position(instrument)
        harness.clock.now += timedelta(seconds=delay)
        return snapshot

    async def positions() -> dict[str, KeeperPosition]:
        """Charge one venue call for the shared wallet read."""
        observed = {name: await read_position(name) for name in (BTC, ETH)}
        harness.clock.now += timedelta(seconds=delay)
        return observed

    async def account(instrument: str) -> KeeperAccount:
        """Charge the open orders, account balance and ticker requests separately."""
        values = await read_account(instrument)
        harness.clock.now += timedelta(seconds=3 * delay)
        return replace(
            values,
            last_price=Decimal(80_000) if instrument == BTC else PRICE,
            ticker_read_at=values.read_at + timedelta(seconds=2 * delay),
        )

    async def delayed_send(
        record: KeeperRecord, *, evidence: OpeningEvidence | None = None
    ) -> KeeperAnswer:
        """Advance the clock for the POST and return a fill priced at the current mark."""
        assert evidence is not None and harness.clock() <= evidence.valid_until
        if record.order.scope.instrument == ETH and delay >= 2:
            assert evidence.mark_at is not None and evidence.position_at is not None
            assert evidence.mark_at < evidence.position_at
            assert evidence.valid_until == evidence.mark_at + SEND_WINDOW
        harness.clock.now += timedelta(seconds=delay)
        answer = await send(record, evidence=evidence)
        assert answer.record is not None
        price = kraken.marks[record.order.scope.instrument]
        return replace(answer, record=replace(answer.record, price=price))

    async def database_read(wallet: str, mode: KeeperMode) -> KeeperLossState:
        """Add small database latency around the guard and final check."""
        harness.clock.now += timedelta(seconds=0.02)
        return await read_loss(wallet, mode)

    monkeypatch.setattr(kraken, "read_position", position)
    monkeypatch.setattr(kraken, "read_positions", positions, raising=False)
    monkeypatch.setattr(kraken, "read_account", account)
    monkeypatch.setattr(kraken, "send", delayed_send)
    monkeypatch.setattr(harness.tables, "read_loss_state", database_read)
    harness.clock.move_to("09:10")
    counts = []
    for _ in range(4):
        await harness.keeper.make_pass()
        counts.append(len(kraken.sent))
        harness.clock.now += timedelta(seconds=15)
    assert counts == ([1, 2, 2, 2] if delay <= 2.5 else [0, 0, 0, 0])
    expected = [(BTC, _BUY, Decimal("0.0003")), (ETH, _BUY, LOT)] if delay <= 2.5 else []
    assert [
        (order.order.scope.instrument, order.side, order.size) for order in kraken.sent
    ] == expected


@pytest.mark.parametrize("missing", [False, True])
async def test_refresh_requires_the_wallet_to_still_be_flat(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, missing: bool
) -> None:
    """Block the opening if a renewed wallet snapshot can no longer prove its risk.

    Given: An initially flat wallet whose first snapshot becomes stale during admission.
    When: The renewed snapshot shows a new position or fails to arrive.
    Then: The result is unknown and no order is claimed.
    """
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open ETH")
    positioned = False
    read_account = harness.kraken.read_account

    async def positions() -> dict[str, KeeperPosition]:
        """Read the initial flat wallet and then a changed or unavailable wallet."""
        if positioned and missing:
            raise KeeperVenueError("wallet unavailable")
        return {name: await harness.kraken.read_position(name) for name in (BTC, ETH)}

    async def slow_account(instrument: str) -> KeeperAccount:
        """Allow the position observation to expire without aging the new account."""
        nonlocal positioned
        harness.clock.now += MAX_LOOK_AGE + timedelta(seconds=1)
        positioned = True
        harness.kraken.sizes[BTC] = _BTC_SIZE
        return await read_account(instrument)

    monkeypatch.setattr(harness.kraken, "read_positions", positions, raising=False)
    monkeypatch.setattr(harness.kraken, "read_account", slow_account)
    await harness.step("09:10")
    assert not harness.tables.records and not harness.kraken.sent
    assert harness.reports()[ETH].result_usd is None


@pytest.mark.parametrize("switch", ["off", "on"])
async def test_loss_status_keeps_trip_account_and_guard_trouble_together(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, switch: KeeperSwitch
) -> None:
    """Keep all concurrent guard causes visible even when the scope is idle.

    Given: A stored trip, a different account and an unexpected guard error.
    When: The keeper reports an active or idle wallet.
    Then: Every reason appears and there is no numeric result.
    """
    _saved_live_trip(harness)
    harness.tables.instructions = replace(harness.tables.instructions, switch=switch)
    harness.tables.account_digest = "2" * 64
    monkeypatch.setattr(harness.keeper, "_remember_unknown_loss", AsyncMock(side_effect=ValueError))
    await harness.step("09:10")
    status = harness.reports()[ETH]
    assert status.result_usd is None
    assert {LOSS_LIMIT_REACHED, loop.LOSS_ACCOUNT_MISMATCH, loop.LOSS_GUARD_FAILED} <= set(
        status.troubles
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


async def test_hanging_guard_shares_one_budget_and_next_pass_closes(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bound additional pass latency and send the ordinary close once it is due.

    Given: The live guard takes most of the budget and the rehearsal guard hangs.
    When: The loop makes a pass and the scheduled exit becomes due before the next pass.
    Then: One shared budget bounds added latency and the first subsequent pass sends the close.
    """
    _live_eth(harness)
    clock = asyncio.get_running_loop()
    read_loss = harness.tables.read_loss_state
    guard_calls: list[KeeperMode] = []
    pass_times: list[float] = []

    async def delayed_loss(wallet: str, mode: KeeperMode) -> KeeperLossState:
        """Consume the same deadline from two different guard scopes."""
        guard_calls.append(mode)
        if mode == "dry_run":
            await asyncio.Event().wait()
        await asyncio.sleep(0.17)
        return await read_loss(wallet, mode)

    async def advance(seconds: float) -> None:
        """Advance directly to the next pass, as if the normal sleep had elapsed."""
        assert seconds == loop.BUSY_PAUSE
        pass_times.append(clock.time())
        if len(pass_times) == 1:
            assert not harness.kraken.sent
            assert loop.LOSS_GUARD_TIMEOUT in harness.reports()[ETH].troubles
            harness.clock.move_to("15:00")
        else:
            harness.keeper.stop()

    baseline = clock.time()
    await harness.keeper._visit(harness.keeper._desks["live"], harness.tables.instructions)
    await harness.keeper._visit(harness.keeper._desks["dry_run"], harness.tables.instructions)
    closing_only = clock.time() - baseline
    start = clock.time()
    harness.clock.move_to("14:59:59")
    monkeypatch.setattr(loop, "LOSS_GUARD_PATIENCE", 0.25)
    monkeypatch.setattr(harness.tables, "read_loss_state", delayed_loss)
    monkeypatch.setattr(harness.keeper, "_rest", advance)
    await harness.keeper.run()
    assert guard_calls[:2] == ["live", "dry_run"]
    assert 0.24 <= pass_times[0] - start - closing_only < 0.36
    [sent] = harness.kraken.sent
    assert (sent.order.purpose, sent.happened_at) == ("close", at("15:00"))


async def test_database_failure_skips_guard_calls_for_both_modes(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep normal close handling available after an earlier database failure.

    Given: The keeper knows its position but the settings read fails on the next pass.
    When: The end of the held round arrives.
    Then: The ordinary close leaves and neither mode starts a guard database read.
    """
    _live_eth(harness)
    await harness.step("09:10")
    harness.tables.failures.add("read_instructions")
    guard = AsyncMock(side_effect=AssertionError("guard started after database failure"))
    monkeypatch.setattr(harness.tables, "read_loss_state", guard)
    await harness.step("15:00")
    guard.assert_not_awaited()
    [sent] = harness.kraken.sent
    assert sent.order.purpose == "close"


async def test_guard_exception_blocks_openings_and_next_pass_still_closes(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Contain a guard programming failure and retain ordinary handling in later passes.

    Given: An open ETH round and a new BTC opening signal.
    When: Unexpected risk calculation errors break both passes.
    Then: The first pass reports unknown P&L and blocks openings, and the next still closes ETH.
    """
    _live_eth(harness)
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open BTC")
    monkeypatch.setattr(
        harness.keeper, "_assess_loss", Mock(side_effect=ValueError("broken risk calculation"))
    )
    await harness.step("09:10")
    assert not harness.kraken.sent
    status = harness.reports()[ETH]
    assert loop.LOSS_GUARD_FAILED in status.troubles
    assert (status.size, status.result_usd) == (LOT, None)
    await harness.step("15:00")
    [sent] = harness.kraken.sent
    assert sent.order.purpose == "close"


async def test_failed_contract_step_reports_the_last_held_size(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Retain the last position on a contract step failure without inventing P&L.

    Given: A held ETH round and a successful position status.
    When: The next attempt to reconstruct that contract's journal raises.
    Then: The failure status reports the previously known size and an unknown result.
    """
    _live_eth(harness)
    await harness.step("09:10")
    decide = loop.decide

    def failing_decide(
        plan: KeeperPlan | None, rounds: Sequence[KeeperRound], look: KeeperLook
    ) -> KeeperRecord | KeeperWait:
        """Fail the held contract's decision while leaving the other contract readable."""
        if rounds:
            raise ValueError("unusable round")
        return decide(plan, rounds, look)

    monkeypatch.setattr(loop, "decide", failing_decide)
    await harness.step("09:11")
    status = harness.reports()[ETH]
    assert status.troubles == (loop.STEP_FAILED,)
    assert (status.size, status.result_usd) == (LOT, None)


@pytest.mark.parametrize(("stopped", "open_orders"), [(True, 0), (False, 1)])
async def test_ready_risk_evidence_still_respects_ordinary_opening_refusals(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, stopped: bool, open_orders: int
) -> None:
    """Preserve ordinary opening refusals after the shared evidence is ready.

    Given: Opening signals on a healthy wallet with an open order or a stopped keeper.
    When: The keeper reads fresh account evidence after passing the loss check.
    Then: The existing refusal prevents a claim and leaves both positions flat.
    """
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open ETH")
    harness.keeper._desks["live"].is_stopped = stopped
    read_account = harness.kraken.read_account

    async def account_with_orders(instrument: str) -> KeeperAccount:
        """Show the venue's current open order count."""
        return replace(await read_account(instrument), open_orders=open_orders)

    monkeypatch.setattr(harness.kraken, "read_account", account_with_orders)
    await harness.step("09:10")
    assert not harness.kraken.sent
    assert not harness.tables.records
    expected = "keeper has stopped" if stopped else "an open order"
    assert expected in harness.reports()[ETH].note


async def test_opening_step_failure_keeps_known_risk_and_blocks_the_other_contract(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Contain an unexpected opening decision failure with a valid marked result.

    Given: Both targets want to open and the guard has completed successfully.
    When: The first contract's opening decision raises unexpectedly.
    Then: Its status includes a failure and the other contract sends nothing.
    """
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open both targets")
    decide = loop.decide

    def fail_with_account(
        plan: KeeperPlan | None, rounds: Sequence[KeeperRound], look: KeeperLook
    ) -> KeeperRecord | KeeperWait:
        """Raise only after the account has been read for an opening."""
        if look.account is not None:
            raise ValueError("opening decision failed")
        return decide(plan, rounds, look)

    monkeypatch.setattr(loop, "decide", fail_with_account)
    await harness.step("09:10")
    assert not harness.kraken.sent
    assert (harness.reports()[BTC].troubles, harness.reports()[BTC].result_usd) == (
        (loop.STEP_FAILED,),
        NOTHING,
    )
    assert "fresh observation" in harness.reports()[ETH].note


@pytest.mark.parametrize("unsupported", [False, True])
async def test_outside_position_blocks_wallet_until_attribution_is_restored(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, unsupported: bool
) -> None:
    """Hold the live opening gate during one outside-position episode.

    Given: A position outside the keeper in BTC or an unsupported contract and a new ETH signal.
    When: The keeper observes it, restarts during a venue outage, and later sees a flat wallet.
    Then: The risk is unknown until attribution recovers and no breach or close is created.
    """
    harness.tables.instructions = replace(harness.tables.instructions, targets={ETH: _LOSS_TARGET})
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open ETH")
    outside = True
    stale = False
    read_position = harness.kraken.read_position

    async def positions(instrument: str) -> KeeperPosition:
        """Show exposure with or without a tracked contract name."""
        observed = await read_position(instrument)
        if outside and unsupported:
            return replace(observed, other_contract_present=True)
        if outside and instrument == BTC:
            return replace(observed, size=_BTC_SIZE)
        if stale:
            return replace(observed, read_at=at("09:10:14"), server_time=at("09:10:14"))
        return observed

    monkeypatch.setattr(harness.kraken, "read_position", positions)
    if unsupported:
        harness.tables.failures.add("set_foreign_position")
    await harness.step("09:10")
    assert not harness.kraken.sent
    assert not harness.tables.loss_trips
    assert not harness.tables.foreign_positions
    assert FOREIGN_POSITION_CODE not in harness.reports()[ETH].troubles
    assert "loss result is unknown" in harness.reports()[ETH].note

    await harness.step("09:10:15")
    assert not harness.kraken.sent
    assert harness.reports()[ETH].result_usd is None
    assert FOREIGN_POSITION_CODE in harness.reports()[ETH].troubles
    assert any(FOREIGN_POSITION_REASON in reason for reason in harness.keeper.problems)
    if unsupported:
        assert not harness.tables.foreign_positions
        harness.tables.failures.clear()
        await harness.step("09:10:16")
    assert FOREIGN_POSITION_REASON in harness.reports()[ETH].note
    assert harness.tables.foreign_positions == {WALLET: at("09:10:15")}

    harness.restart()
    outside = False
    stale = True
    await harness.step("09:10:17")
    assert not harness.kraken.sent
    assert harness.tables.foreign_positions == {WALLET: at("09:10:15")}

    harness.kraken.failures.add("read_position")
    await harness.step("09:11")
    assert not harness.kraken.sent
    assert harness.tables.foreign_positions == {WALLET: at("09:10:15")}
    assert FOREIGN_POSITION_CODE in harness.reports()[ETH].troubles

    stale = False
    harness.kraken.failures.clear()
    await harness.step("09:12")
    [opening] = harness.kraken.sent
    assert opening.order.scope.instrument == ETH and opening.order.purpose == "open"
    assert not harness.tables.foreign_positions
    assert FOREIGN_POSITION_CODE not in harness.reports()[ETH].troubles


async def test_slow_healthy_opening_gets_a_new_post_claim_budget(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the live claim usable after ordinary proxy latency consumes the first deadline.

    Given: Guard work takes four seconds and the ordinary account read takes two seconds.
    When: The post-claim recheck is healthy and market evidence is still current.
    Then: The keeper sends exactly once and persists no expiry.
    """
    harness.tables.instructions = replace(harness.tables.instructions, targets={ETH: _LOSS_TARGET})
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open ETH")
    record_loss = harness.tables.record_loss_rounds
    read_account = harness.kraken.read_account

    async def delayed_guard(observation: KeeperLossObservation) -> dict[str, Decimal]:
        """Spend most of the guard deadline in the live loss read."""
        if observation.mode == "live":
            await asyncio.sleep(4)
            harness.clock.now += timedelta(seconds=4)
        return await record_loss(observation)

    async def delayed_account(instrument: str) -> KeeperAccount:
        """Finish account evidence after the earlier guard deadline."""
        account = await read_account(instrument)
        await asyncio.sleep(2)
        harness.clock.now += timedelta(seconds=2)
        return account

    monkeypatch.setattr(harness.tables, "record_loss_rounds", delayed_guard)
    monkeypatch.setattr(harness.kraken, "read_account", delayed_account)
    await harness.step("09:10")
    assert len(harness.kraken.sent) == 1
    assert [record.event for record in harness.tables.records] == [SENT, ACCEPTED]


@pytest.mark.parametrize("blocked", ["state", "expiry"])
async def test_hanging_database_after_opening_claim_is_bounded_and_retry_safe(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, blocked: str
) -> None:
    """Keep a claimed order unsent if the database hangs during the final verification.

    Given: A new live opening claim and a database that stalls while checking or expiring it.
    When: The final opening budget expires.
    Then: Nothing reaches Kraken and the queued expiry is persisted on the next healthy pass.
    """
    harness.tables.instructions = replace(harness.tables.instructions, targets={ETH: _LOSS_TARGET})
    harness.tables.signal = KeeperWish(_BUY, at("09:09"), "open ETH")
    read_loss = harness.tables.read_loss_state
    save = harness.tables.save

    async def delayed_loss(wallet: str, mode: KeeperMode) -> KeeperLossState:
        """Stall only the latest read after the claim or simulate a conflicting trip."""
        if harness.tables.records:
            if blocked == "state":
                await asyncio.Event().wait()
            return KeeperLossState(
                KeeperLossTrip(
                    wallet, mode, at("09:10"), Decimal("-10"), Decimal("8"), ACCOUNT_DIGEST
                )
            )
        return await read_loss(wallet, mode)

    async def delayed_save(records: Sequence[KeeperRecord]) -> int:
        """Stall an attempted expiry write without delaying the claim."""
        if blocked == "expiry" and any(record.event == EXPIRED for record in records):
            await asyncio.Event().wait()
        return await save(records)

    monkeypatch.setattr(loop, "OPENING_RECHECK_PATIENCE", 0.06)
    monkeypatch.setattr(harness.tables, "read_loss_state", delayed_loss)
    monkeypatch.setattr(harness.tables, "save", delayed_save)
    clock = asyncio.get_running_loop()
    started = clock.time()
    await harness.step("09:10")
    assert clock.time() - started < 0.25
    assert not harness.kraken.sent
    assert [record.event for record in harness.tables.records] == [SENT]
    assert harness.keeper._desks["live"].books[ETH].unsaved[0].event == EXPIRED

    monkeypatch.setattr(harness.tables, "read_loss_state", read_loss)
    monkeypatch.setattr(harness.tables, "save", save)
    harness.tables.signal = None
    await harness.step("09:11")
    assert [record.event for record in harness.tables.records] == [SENT, EXPIRED]
