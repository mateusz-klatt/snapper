"""Check when the wallet is read, and which two readings may confirm each other (#1155)."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import tzinfo
from itertools import pairwise
from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy import update

from snapper.core.live_wallet_risk import WalletEvidence
from snapper.data.live_wallet_inventory import operator_releases
from snapper.data.models import LiveWalletObservation
from snapper.infrastructure.exchanges.implementations import kraken as kr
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


async def _released_by_an_earlier_version(wallet_case: WalletCase, since: int) -> bool:
    """Apply the rule of earlier versions: two unspent neighbors with equal evidence are enough.

    Args:
        wallet_case: Wallet with one released order.
        since: Number of readings from before the release.
    """
    rows = (await _observations(wallet_case))[since:]
    return any(
        not first.spent
        and not second.spent
        and first.evidence is not None
        and second.evidence is not None
        and WalletEvidence.from_document(first.evidence)
        == WalletEvidence.from_document(second.evidence)
        for first, second in pairwise(rows)
    )


async def _store_as_an_earlier_version(wallet_case: WalletCase, ids: slice) -> None:
    """Take out of some readings, the oldest first, what earlier versions don't store."""
    chosen = {row.id for row in (await _observations(wallet_case))[ids]}
    async with wallet_case.primary.session() as session:
        for row in await session.scalars(
            select(LiveWalletObservation).where(LiveWalletObservation.id.in_(chosen))
        ):
            assert row.evidence is not None
            row.spent = row.spent and "first_half_only" not in row.evidence
            row.evidence = WalletEvidence.from_document(row.evidence).document()
        await session.commit()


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
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    txid = await wallet_case.place(request)
    wallet_case.venue.finish(txid, "0.2")
    wallet_case.venue.balances["XXBT"] = "0.2"
    await wallet_case.refresh_after(11)
    _Clock.offset += timedelta(seconds=61)
    asked = _Clock.offset
    await wallet_case.gate().refresh()
    assert "settled" in await wallet_case.facts(request.client_order_id)
    _Clock.offset = asked + timedelta(seconds=seconds)
    await wallet_case.gate().refresh()
    assert ("closed" in await wallet_case.facts(request.client_order_id)) is closed
    assert reads


@pytest.mark.parametrize(("seconds", "confirmed"), [(9.9, False), (10, True)])
async def test_release_is_confirmed_by_two_readings_ten_seconds_apart(
    wallet_case: WalletCase, seconds: float, confirmed: bool
) -> None:
    """The release of an operator follows the same rule and is never taken back.

    Given: An order that an operator released before it was sent, and one reading after that.
    When: A second reading follows, and a third one a second later.
    Then: The release is confirmed only by a second reading ten seconds after the first, and
        the quick third one changes nothing. An earlier version of Snapper would come to the
        same result after a rollback.
    """
    await _release_a_queued_buy(wallet_case)
    since = len(await _observations(wallet_case))
    await wallet_case.refresh_after(11)
    _Clock.offset += timedelta(seconds=seconds)
    await wallet_case.gate().refresh()
    assert await _released(wallet_case) is confirmed
    await wallet_case.refresh_after(1)
    assert await _released(wallet_case) is confirmed
    assert await _released_by_an_earlier_version(wallet_case, since) is confirmed


async def test_reading_that_came_too_soon_can_be_confirmed_by_the_next(
    wallet_case: WalletCase,
) -> None:
    """An order right after the regular reading doesn't delay a release by another minute.

    Given: A release, one reading after it, and a second one a second later.
    When: The next regular reading follows.
    Then: It confirms the quick one before it. An earlier version would wait for one more.
    """
    await _release_a_queued_buy(wallet_case)
    since = len(await _observations(wallet_case))
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(1)
    assert not await _released(wallet_case)
    await wallet_case.refresh_after(60)
    assert await _released(wallet_case)
    assert not await _released_by_an_earlier_version(wallet_case, since)
    await wallet_case.refresh_after(60)
    assert await _released_by_an_earlier_version(wallet_case, since)


async def test_release_accepted_before_the_rule_stays_accepted(wallet_case: WalletCase) -> None:
    """An update of Snapper doesn't put a finished release in doubt.

    Given: A release with two readings two seconds apart. The present version doesn't take
        them as a confirmation.
    When: The same readings look as an earlier version stored them.
    Then: The release counts as confirmed, as it did when they were stored.
    """
    await _release_a_queued_buy(wallet_case)
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(2)
    assert not await _released(wallet_case)
    await _store_as_an_earlier_version(wallet_case, slice(-2, None))
    assert await _released(wallet_case)


async def test_release_across_an_update_needs_two_new_readings(wallet_case: WalletCase) -> None:
    """Nobody knows how long ago an earlier version got its last answer.

    Given: A release, and one reading of an earlier version after it.
    When: The present version reads the account twice.
    Then: Its first reading proves nothing, however late it comes. The second one confirms the
        release.
    """
    await _release_a_queued_buy(wallet_case)
    await wallet_case.refresh_after(11)
    await _store_as_an_earlier_version(wallet_case, slice(-1, None))
    await wallet_case.refresh_after(30)
    assert not await _released(wallet_case)
    await wallet_case.refresh_after(11)
    assert await _released(wallet_case)


async def test_fill_across_an_update_closes_with_two_new_readings(wallet_case: WalletCase) -> None:
    """A filled order follows the same rule across an update.

    Given: A filled order whose settlement delay is over, and an agreeing reading of an
        earlier version.
    When: The present version reads the account twice.
    Then: Only the second of its readings closes the reservation, and only that one is spent.
    """
    await wallet_case.observation("0")
    request = wallet_case.request(0.2)
    txid = await wallet_case.place(request)
    wallet_case.venue.finish(txid, "0.2")
    wallet_case.venue.balances["XXBT"] = "0.2"
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(61)
    await _store_as_an_earlier_version(wallet_case, slice(-1, None))
    await wallet_case.refresh_after(30)
    assert "closed" not in await wallet_case.facts(request.client_order_id)
    await wallet_case.refresh_after(11)
    assert "closed" in await wallet_case.facts(request.client_order_id)
    *_, first, second = await _observations(wallet_case)
    assert first.evidence is not None
    assert second.evidence is not None
    assert "first_half_only" in first.evidence
    assert "first_half_only" not in second.evidence
    assert second.spent


async def test_damaged_time_breaks_the_pair_and_nothing_else(wallet_case: WalletCase) -> None:
    """One damaged reading delays a release, but never stops the wallet.

    Given: A release, and one reading after it whose time has lost its time zone.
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
            .values(evidence=damaged.evidence | {"answered_at": "2026-12-28T12:00:00"})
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
    """The regular reading never waits for Kraken's counter while it holds the wallet.

    Given: Room in the counter, which is gone when the regular reading gets the wallet.
    When: The regular reading runs.
    Then: It gives the wallet back without a request, waits for new room, and reads the
        account the second time.
    """
    await wallet_case.observation("0")
    reads.clear()
    stored = len(await _observations(wallet_case))
    waits: list[int] = []
    room = iter([False, True])

    async def wait_for_room() -> None:
        """Take the wallet in another process, which is possible only outside the lock."""
        async with wallet_case.rival.live_wallet_writer(
            wallet_case.credential.wallet_public_id
        ) as session:
            await session.commit()
        waits.append(len(reads))

    monkeypatch.setattr(wallet_case.client, "wait_for_account_reading", wait_for_room)
    monkeypatch.setattr(wallet_case.client, "has_room_for_account_reading", lambda: next(room))
    await wallet_case.gate().refresh()
    assert waits == [0, 0]
    assert [operation for operation, _ in reads] == ["OpenOrders", "Balance", "OpenPositions"]
    assert len(await _observations(wallet_case)) == stored + 1
