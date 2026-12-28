"""Check when the wallet is read, and which two readings may confirm each other (#1155)."""

from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import tzinfo
from pathlib import Path

import pytest
from sqlalchemy import select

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
        the quick third one changes nothing.
    """
    await _release_a_queued_buy(wallet_case)
    await wallet_case.refresh_after(11)
    _Clock.offset += timedelta(seconds=seconds)
    await wallet_case.gate().refresh()
    assert await _released(wallet_case) is confirmed
    await wallet_case.refresh_after(1)
    assert await _released(wallet_case) is confirmed


async def test_release_accepted_before_the_rule_stays_accepted(wallet_case: WalletCase) -> None:
    """An update of Snapper doesn't put a finished release in doubt.

    Given: A release with two readings two seconds apart. The present version doesn't take
        them as a confirmation.
    When: The same readings carry no time of their last answer, as earlier versions stored them.
    Then: The release counts as confirmed, as it did when they were stored.
    """
    await _release_a_queued_buy(wallet_case)
    await wallet_case.refresh_after(11)
    await wallet_case.refresh_after(2)
    assert not await _released(wallet_case)
    async with wallet_case.primary.session() as session:
        for row in await session.scalars(select(LiveWalletObservation)):
            assert row.evidence is not None
            row.evidence = {
                name: value for name, value in row.evidence.items() if name != "answered_at"
            }
        await session.commit()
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
