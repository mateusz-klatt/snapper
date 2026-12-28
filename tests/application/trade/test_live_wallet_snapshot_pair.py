"""Check when the wallet is read, and which two readings may confirm each other (#1155)."""

import asyncio
import contextlib
from collections.abc import AsyncIterator
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import tzinfo
from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy import update

from snapper.application.trade import live_wallet_reconciliation
from snapper.core.json_types import JsonObject
from snapper.core.live_wallet_risk import WalletEvidence
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.data.live_wallet_inventory import operator_releases
from snapper.data.models import LiveWalletObservation
from snapper.infrastructure.exchanges.implementations import kraken as kr
from snapper.infrastructure.exchanges.kraken_call_counter import ACCOUNT_READING
from snapper.infrastructure.exchanges.kraken_call_counter import STARTER
from snapper.infrastructure.exchanges.kraken_call_counter import KrakenCallCounter
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_live_wallet_admission import _Clock
from tests.application.trade.test_live_wallet_admission import wallet_case as _wallet_case
from tests.application.trade.test_live_wallet_admission import wallet_clock as _wallet_clock


@pytest.fixture(autouse=True)
def standing_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give the wallet modules a clock that only the test moves."""
    _wallet_clock.__wrapped__(monkeypatch)
    start = datetime.now(UTC)

    def now(cls: type[_Clock], tz: tzinfo | None = None) -> _Clock:
        """Return the start of the test plus the simulated offset."""
        return cls.fromisoformat((start.astimezone(tz) + cls.offset).isoformat())

    monkeypatch.setattr(_Clock, "now", classmethod(now))


@pytest.fixture
async def wallet_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[WalletCase]:
    """Provide an isolated SQLite live wallet fixture with BTC-EUR at 100 EUR."""
    async for case in _wallet_case.__wrapped__(tmp_path, monkeypatch):
        yield case


@pytest.fixture
def reads(wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, bool]]:
    """Let every read of the account take 0.4 seconds and note whether it skips its pause."""
    seen: list[tuple[str, bool]] = []

    async def answer(
        operation: str, params: dict[str, object], *, queue: bool = True
    ) -> dict[str, object]:
        """Note the read, let time pass and answer it."""
        seen.append((operation, kr._ACCOUNT_READING.get()))
        _Clock.offset += timedelta(seconds=0.4)
        return await wallet_case.venue.answer(operation, params, queue=queue)

    monkeypatch.setattr(wallet_case.client, "_read_oneshot_private_result", answer)
    return seen


async def _observations(wallet_case: WalletCase) -> list[LiveWalletObservation]:
    """Return the stored readings, the oldest first."""
    async with wallet_case.primary.session() as session:
        rows = await session.scalars(
            select(LiveWalletObservation).order_by(LiveWalletObservation.id)
        )
        return list(rows)


async def _released(wallet_case: WalletCase) -> bool:
    """Return whether the one release of an operator is confirmed, seen by a new process."""
    async with wallet_case.rival.session() as session:
        releases = await operator_releases(session, wallet_case.credential.wallet_public_id)
        ((_, confirmed),) = releases
        return confirmed


@contextlib.contextmanager
def _earlier_version(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Let Snapper store and pair readings as it did before answers had a time.

    It stores the evidence and the mark for a spent reading and knows nothing
    else. Any two readings in a row without that mark are a pair.
    """

    def decode(
        requested_at: datetime, account_id: str, document: JsonObject, *, spent: bool = False
    ) -> WalletSnapshot:
        """Take the evidence and the mark from a row, and nothing else."""
        return WalletSnapshot(
            requested_at, account_id, WalletEvidence.from_document(document), spent
        )

    with monkeypatch.context() as patch:
        patch.setattr(WalletSnapshot, "from_document", staticmethod(decode))
        patch.setattr(WalletSnapshot, "document", lambda self: self.evidence.document())
        patch.setattr(WalletSnapshot, "stored_as_spent", property(lambda self: self.spent))
        patch.setattr(WalletSnapshot, "can_confirm", lambda self, previous: previous is not None)
        yield


async def _fill_a_buy(wallet_case: WalletCase) -> str:
    """Fill an order, let its settlement delay pass, and return its client ID."""
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    txid = await wallet_case.place(request)
    wallet_case.venue.finish(txid, "0.2")
    wallet_case.venue.balances["XXBT"] = "0.2"
    await wallet_case.refresh_after(11)
    _Clock.offset += timedelta(seconds=50)
    return request.client_order_id


async def _release_a_queued_buy(wallet_case: WalletCase) -> None:
    """Let the operator release an order that never left."""
    await wallet_case.observation("0")
    request = wallet_case.request(0.1)
    await wallet_case.command(request)
    async with wallet_case.primary.live_wallet_writer(request.wallet_public_id) as session:
        await wallet_case.gate().release(session, request.client_order_id)
        await session.commit()


@pytest.mark.parametrize(("seconds", "closed"), [(11.1, False), (11.2, True)])
async def test_fill_closes_only_with_ten_seconds_between_two_readings(
    wallet_case: WalletCase, reads: list[tuple[str, bool]], seconds: float, closed: bool
) -> None:
    """Two quick readings can hold the same outdated answer, so they prove no more than one.

    Given: A filled order whose settlement delay is over, and a first reading that agrees and
        takes 1.2 seconds.
    When: The second reading is asked for just before or exactly ten seconds after the last
        answer of the first.
    Then: The reservation closes only in the second case.
    """
    order = await _fill_a_buy(wallet_case)
    _Clock.offset += timedelta(seconds=11)
    asked = _Clock.offset
    await wallet_case.gate().refresh()
    assert "settled" in await wallet_case.facts(order)
    _Clock.offset = asked + timedelta(seconds=seconds)
    await wallet_case.gate().refresh()
    assert ("closed" in await wallet_case.facts(order)) is closed
    assert reads


@pytest.mark.parametrize(("seconds", "confirmed"), [(9.9, False), (10, True)])
async def test_release_is_confirmed_by_two_readings_ten_seconds_apart(
    wallet_case: WalletCase, seconds: float, confirmed: bool
) -> None:
    """The release of an operator follows the same rule and is never taken back.

    Given: An order that an operator released before it was sent, and one reading after that.
    When: A second reading follows, and a third one a second later.
    Then: The release is confirmed only by a second reading ten seconds after the first, and
        the quick third one changes nothing.
    """
    await _release_a_queued_buy(wallet_case)
    await wallet_case.refresh_after(11)
    _Clock.offset += timedelta(seconds=seconds)
    await wallet_case.gate().refresh()
    assert await _released(wallet_case) is confirmed
    await wallet_case.refresh_after(1)
    assert await _released(wallet_case) is confirmed


async def test_reading_that_came_too_soon_can_be_confirmed_by_the_next(
    wallet_case: WalletCase,
) -> None:
    """An order right after the regular reading doesn't delay a release by another minute.

    Given: A release, one reading after it, and a second one a second later.
    When: The next regular reading follows.
    Then: It confirms the quick one before it.
    """
    await _release_a_queued_buy(wallet_case)
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(1)
    assert not await _released(wallet_case)
    await wallet_case.refresh_after(60)
    assert await _released(wallet_case)


async def test_release_accepted_before_the_rule_stays_accepted(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An update of Snapper doesn't put a finished release in doubt.

    Given: A release that an earlier version confirmed with two readings two seconds apart.
    When: The present version looks at the same rows.
    Then: The release still counts as confirmed.
    """
    await _release_a_queued_buy(wallet_case)
    with _earlier_version(monkeypatch):
        await wallet_case.refresh_after(11)
        await wallet_case.refresh_after(2)
        assert await _released(wallet_case)
    assert await _released(wallet_case)


async def test_release_across_an_update_needs_two_new_readings(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Nobody knows how long ago an earlier version got its last answer.

    Given: A release, and one reading of an earlier version after it.
    When: The present version reads the account twice.
    Then: Its first reading proves nothing, however late it comes. The second one confirms the
        release.
    """
    await _release_a_queued_buy(wallet_case)
    with _earlier_version(monkeypatch):
        await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(30)
    assert not await _released(wallet_case)
    await wallet_case.refresh_after(11)
    assert await _released(wallet_case)


async def test_fill_across_an_update_closes_with_two_new_readings(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A filled order follows the same rule across an update.

    Given: A filled order whose settlement delay is over, and an agreeing reading of an
        earlier version.
    When: The present version reads the account twice.
    Then: Only the second of its readings closes the reservation, and only that one is spent.
    """
    order = await _fill_a_buy(wallet_case)
    with _earlier_version(monkeypatch):
        await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(30)
    assert "closed" not in await wallet_case.facts(order)
    await wallet_case.refresh_after(11)
    assert "closed" in await wallet_case.facts(order)
    *_, first, second = await _observations(wallet_case)
    assert first.evidence is not None
    assert second.evidence is not None
    assert (first.evidence["closed_fill"], second.evidence["closed_fill"]) == (False, True)


async def test_release_after_a_rollback_needs_two_readings_of_the_earlier_version(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The earlier version doesn't check the time, so it never gets half a pair from this one.

    Given: A release that two readings of the present version have confirmed.
    When: An earlier version takes over and reads the account one second later, and again.
    Then: For the earlier version, the release is open until its own two readings agree. The
        present version keeps its confirmation all the time.
    """
    await _release_a_queued_buy(wallet_case)
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(11)
    assert await _released(wallet_case)
    with _earlier_version(monkeypatch):
        assert not await _released(wallet_case)
        await wallet_case.refresh_after(1)
        assert not await _released(wallet_case)
        await wallet_case.refresh_after(9)
        assert await _released(wallet_case)
    assert await _released(wallet_case)


async def test_fill_after_a_rollback_closes_with_two_readings_of_the_earlier_version(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A filled order stays reserved across a rollback until the earlier version has a pair.

    Given: A filled order whose settlement delay is over, and an agreeing reading of the
        present version.
    When: An earlier version takes over and reads the account one second later, and again.
    Then: Only its second reading closes the reservation.
    """
    order = await _fill_a_buy(wallet_case)
    await wallet_case.refresh_after(11)
    assert "settled" in await wallet_case.facts(order)
    with _earlier_version(monkeypatch):
        await wallet_case.refresh_after(1)
        assert "closed" not in await wallet_case.facts(order)
        await wallet_case.refresh_after(9)
    assert "closed" in await wallet_case.facts(order)


@pytest.mark.parametrize(("seconds", "confirmed"), [(9, False), (10, True)])
async def test_second_update_checks_the_time_across_the_rollback(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, seconds: int, confirmed: bool
) -> None:
    """A reading of an earlier version can confirm one of this version if its time proves it.

    Given: A release, one reading of the present version, and one of an earlier version after
        a rollback.
    When: The present version is back and looks at both, then reads the account twice.
    Then: The pair counts only with ten seconds in between. Otherwise the two new readings
        confirm the release.
    """
    await _release_a_queued_buy(wallet_case)
    await wallet_case.refresh_after(11)
    with _earlier_version(monkeypatch):
        await wallet_case.refresh_after(seconds)
        assert not await _released(wallet_case)
    assert await _released(wallet_case) is confirmed
    await wallet_case.refresh_after(30)
    assert await _released(wallet_case) is confirmed
    await wallet_case.refresh_after(10)
    assert await _released(wallet_case)


@pytest.mark.parametrize(
    ("damage", "spent"),
    [
        ({"answered_at": "2026-12-28T12:00:00"}, True),
        ({"closed_fill": None}, True),
        ({}, False),
    ],
)
async def test_damaged_reading_breaks_the_pair_and_nothing_else(
    wallet_case: WalletCase, damage: JsonObject, spent: bool
) -> None:
    """One damaged reading delays a release, but never stops the wallet.

    Given: A release, and one reading after it whose time has lost its time zone, or whose
        marks contradict each other.
    When: The account is read again and again.
    Then: Every reading is stored. The damaged one confirms nothing, the two after it do.
    """
    await _release_a_queued_buy(wallet_case)
    await wallet_case.refresh_after(11)
    async with wallet_case.primary.session() as session:
        damaged = (await _observations(wallet_case))[-1]
        assert damaged.evidence is not None
        await session.execute(
            update(LiveWalletObservation)
            .where(LiveWalletObservation.id == damaged.id)
            .values(evidence=damaged.evidence | damage, spent=spent)
        )
        await session.commit()
    await wallet_case.refresh_after(30)
    assert not await _released(wallet_case)
    await wallet_case.refresh_after(30)
    assert await _released(wallet_case)
    assert [row.id for row in await _observations(wallet_case)][-2:] == [
        damaged.id + 1,
        damaged.id + 2,
    ]


async def test_clock_that_goes_back_during_a_reading_leaves_it_readable(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A corrected clock can't make a reading end before it began.

    Given: A release, and a clock that is set back by five seconds during the next reading.
    When: The account is read again ten seconds later, by the new time and by the old one.
    Then: The reading counts from its own request on, so only the later one confirms it.
    """
    await _release_a_queued_buy(wallet_case)
    answer = wallet_case.client._read_oneshot_private_result

    async def set_back(
        operation: str, params: dict[str, object], *, queue: bool = True
    ) -> dict[str, object]:
        """Correct the clock while Kraken answers."""
        if operation == "Balance":
            _Clock.offset -= timedelta(seconds=5)
        return await answer(operation, params, queue=queue)

    with monkeypatch.context() as patch:
        patch.setattr(wallet_case.client, "_read_oneshot_private_result", set_back)
        await wallet_case.refresh_after(11)
    newest = (await _observations(wallet_case))[-1]
    assert newest.evidence is not None
    answered_at = datetime.fromisoformat(str(newest.evidence["answered_at"]))
    assert answered_at == newest.observed_at
    await wallet_case.refresh_after(10)
    assert not await _released(wallet_case)
    await wallet_case.refresh_after(15)
    assert await _released(wallet_case)


async def test_regular_reading_waits_for_room_before_it_takes_the_wallet(
    wallet_case: WalletCase, reads: list[tuple[str, bool]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Orders, fills and other readers wait for the reads alone, never for Kraken's counter.

    Given: A counter that has no room for half a minute, and an order that has just ended.
    When: The regular reading of the account runs.
    Then: Somebody else can take the wallet during the wait. The three reads follow without a
        pause, and the stored times show that they held the wallet for 1.2 seconds. The
        lookup of the ended order comes later and keeps its pause.
    """
    await wallet_case.observation("0")
    txid = await wallet_case.place(wallet_case.request(0.2))
    wallet_case.venue.finish(txid, "0.2")
    reads.clear()
    waited: list[bool] = []

    async def wait_for_room() -> None:
        """Take the wallet in another process while the reading waits."""
        wallet_id = wallet_case.credential.wallet_public_id
        async with wallet_case.rival.live_wallet_writer(wallet_id) as session:
            await session.commit()
        waited.append(not reads)
        _Clock.offset += timedelta(seconds=30)

    monkeypatch.setattr(wallet_case.client, "wait_for_account_reading", wait_for_room)
    await wallet_case.gate().refresh()
    assert waited == [True]
    assert reads[:3] == [("OpenOrders", True), ("Balance", True), ("OpenPositions", True)]
    assert reads[3:] == [("OpenOrders", False), ("ClosedOrders", False)]
    newest = (await _observations(wallet_case))[-1]
    assert newest.evidence is not None
    answered_at = datetime.fromisoformat(str(newest.evidence["answered_at"]))
    held = answered_at - newest.observed_at.replace(tzinfo=UTC)
    assert held.total_seconds() == pytest.approx(1.2)


async def test_reading_before_an_order_skips_the_pause(
    wallet_case: WalletCase, reads: list[tuple[str, bool]]
) -> None:
    """The reading that an order waits for doesn't wait itself.

    Given: A wallet whose account has been read before.
    When: An order is sent.
    Then: Each read under the wallet fence is marked as part of an account reading, and the
        mark is gone afterwards.
    """
    await wallet_case.observation("0")
    reads.clear()
    await wallet_case.place(wallet_case.request(0.2))
    assert reads == [("OpenOrders", True), ("Balance", True), ("OpenPositions", True)]
    assert kr._ACCOUNT_READING.get() is False


async def test_regular_reading_goes_back_when_an_order_took_its_room(
    wallet_case: WalletCase, reads: list[tuple[str, bool]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """The regular reading leaves the room for one reading to the next order.

    Given: A counter at Kraken's lowest level with room for two readings of the account, and an
        order that uses one of them while the regular reading waits for the wallet.
    When: The regular reading gets the wallet.
    Then: It gives the wallet back without a request, although its own reads would fit. It
        waits until there is room for two again, and then reads the account.
    """
    await wallet_case.observation("0")
    reads.clear()
    stored = len(await _observations(wallet_case))
    waits: list[float] = []
    counter = KrakenCallCounter(STARTER, lambda: sum(waits))
    wait_for_room = wallet_case.client.wait_for_account_reading

    async def sleep(seconds: float) -> None:
        """Take the wallet in another process, which is possible only outside the lock."""
        async with wallet_case.rival.live_wallet_writer(
            wallet_case.credential.wallet_public_id
        ) as session:
            await session.commit()
        assert not reads
        waits.append(seconds)

    async def wait_behind_an_order() -> None:
        """Let an order read the account between the first wait and the lock."""
        await wait_for_room()
        if len(waits) == 1:
            counter.add(ACCOUNT_READING)

    monkeypatch.setattr(kr, "_turn_sleep", sleep)
    monkeypatch.setattr(wallet_case.client, "_call_counter", counter)
    monkeypatch.setattr(wallet_case.client, "wait_for_account_reading", wait_behind_an_order)
    await wallet_case.gate().refresh()
    three_points = pytest.approx(ACCOUNT_READING / STARTER.fall_per_second)
    assert waits == [three_points, three_points]
    assert [operation for operation, _ in reads] == ["OpenOrders", "Balance", "OpenPositions"]
    assert len(await _observations(wallet_case)) == stored + 1


async def test_reading_that_kraken_holds_up_gives_the_wallet_back(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """After a refusal the reads wait under the wallet lock, but never longer than the limit.

    Given: A regular reading whose second read waits for room again and again.
    When: The limit of one account reading is over.
    Then: The attempt is stored as failed, and somebody else can take the wallet.
    """
    assert live_wallet_reconciliation._VENUE_READ_TIMEOUT_S == 25
    await wallet_case.observation("0")
    answer = wallet_case.client._read_oneshot_private_result

    async def hold_up(
        operation: str, params: dict[str, object], *, queue: bool = True
    ) -> dict[str, object]:
        """Let the balances wait for room that never comes."""
        if operation == "Balance":
            await asyncio.Event().wait()
        return await answer(operation, params, queue=queue)

    monkeypatch.setattr(wallet_case.client, "_read_oneshot_private_result", hold_up)
    monkeypatch.setattr(live_wallet_reconciliation, "_VENUE_READ_TIMEOUT_S", 0.05)
    async with asyncio.timeout(20):
        await wallet_case.gate().refresh()
        async with wallet_case.rival.live_wallet_writer(
            wallet_case.credential.wallet_public_id
        ) as session:
            await session.commit()
    assert (await _observations(wallet_case))[-1].evidence is None
