"""Check when the private requests of the Kraken client go out.

The real client signs and queues every request. Only the venue and the time are
replaced: seconds pass when everybody in the test waits for them.
"""

import asyncio
import base64
import contextlib
import heapq
import itertools
import time
from collections.abc import Awaitable
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from typing import Final

import ccxt
import httpx
import pytest

from snapper.application.portfolio import margin_cut_capture
from snapper.application.portfolio.margin_cut_capture import MarginCutRequest
from snapper.application.portfolio.margin_cut_capture import capture_margin_cut
from snapper.config.credentials import CredentialVersion
from snapper.infrastructure.exchanges.implementations import kraken as kr
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.kraken_call_counter import ACCOUNT_READING
from snapper.infrastructure.exchanges.kraken_call_counter import STARTER
from snapper.infrastructure.exchanges.kraken_call_counter import CallLimit
from snapper.infrastructure.exchanges.kraken_call_counter import KrakenCallCounter
from snapper.infrastructure.exchanges.kraken_call_counter import call_limit
from snapper.infrastructure.rest.tracker import RestCallTracker

_LOWEST: Final = STARTER
"""The real limits. The test suite replaces the name in its module, not this value."""
_POINT_S: Final = 1 / 0.33
"""Seconds in which the counter of the lowest level loses one point."""
_ROUND_TRIP_S: Final = 0.2
_ORDER_READS: Final = ["OpenOrders", "Balance", "OpenPositions"]
_CAPTURE_READS: Final = [
    "GetApiKeyInfo",
    "BalanceEx",
    "TradeBalance",
    "OpenPositions",
    "OpenOrders",
]
_CREDENTIAL: Final = CredentialVersion(
    public_id="22222222-2222-4222-8222-222222222222",
    wallet_public_id="11111111-1111-4111-8111-111111111111",
    exchange="kraken",
    credential_type="api_key_secret",
    timestamp=datetime(2026, 12, 1, tzinfo=UTC),
)
_REFUSAL: Final = 'kraken {"error":["EAPI:Rate limit exceeded"]}'
_CANCELED: Final[dict[str, object]] = {
    "id": "O1",
    "symbol": "BTC/EUR",
    "status": "canceled",
    "side": "buy",
    "type": "limit",
    "amount": 1.0,
    "filled": 0.0,
    "price": 100.0,
}
_ANSWERS: Final[dict[str, dict[str, object]]] = {
    "OpenOrders": {"open": {}},
    "OpenPositions": {},
    "Balance": {},
    "BalanceEx": {"ZEUR": {"balance": "41.9475", "hold_trade": "0.0000"}},
    "TradeBalance": dict.fromkeys(("eb", "tb", "m", "n", "c", "v", "e", "mf"), "0"),
    "Ledgers": {"ledger": {}, "count": 0},
    "GetApiKeyInfo": {"iban": "AA11 N84G WOW6 WQ7Z"},
}


class _Venue:
    """Kraken and the clock behind one real client.

    Attributes:
        now: Seconds since the start of the test.
        sent: Time and endpoint of each request.
        refused: Endpoints that Kraken refuses once each.
        client: The client under test.
    """

    def __init__(self, monkeypatch: pytest.MonkeyPatch, limit: CallLimit = _LOWEST) -> None:
        """Build a client that knows its account and put the clock under all its waits."""
        self.now = 0.0
        self.sent: list[tuple[float, str]] = []
        self.refused: list[str] = []
        self.delays: dict[str, float] = {}
        self._order = itertools.count()
        self._due: list[tuple[float, int, asyncio.Future[None]]] = []
        self.client = KrakenExchangeClient("key", base64.b64encode(b"secret").decode())
        self.client._wallet_account_id = "account"
        self.client._call_counter = KrakenCallCounter(limit, lambda: self.now)
        monkeypatch.setattr(kr, "_turn_sleep", self.sleep)
        monkeypatch.setattr(kr, "_wall_clock_ms", self._milliseconds)
        monkeypatch.setattr(time, "sleep", self._block)
        monkeypatch.setattr(self.client, "_dispatch_blocking", self._dispatch)
        monkeypatch.setattr(httpx.AsyncClient, "send", self._cut_answer)
        for connection in (self.client._ccxt_client, self.client._get_ledger_ccxt_client()):
            monkeypatch.setattr(connection, "milliseconds", self._milliseconds)
            monkeypatch.setattr(connection, "fetch", self._answer)
        monkeypatch.setattr(self.client._ccxt_client, "cancel_order", self._cancel)
        monkeypatch.setattr(self.client._ccxt_client, "fetch_order", self._fetch_order)

    def _milliseconds(self) -> int:
        """Return a wall clock that starts long after the epoch."""
        return round((1_800_000_000 + self.now) * 1000)

    def _block(self, seconds: float) -> None:
        """Let time pass inside a request, as the pause of CCXT does."""
        self.now += seconds

    async def sleep(self, seconds: float) -> None:
        """Wait until the test has moved the clock this far."""
        wake: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        heapq.heappush(self._due, (self.now + seconds, next(self._order), wake))
        await wake

    async def _dispatch[ResultT](
        self, func: Callable[..., ResultT], *args: object, **kwargs: object
    ) -> ResultT:
        """Send one request and wait for its answer without a worker thread."""
        try:
            return func(*args, **kwargs)
        finally:
            await self.sleep(_ROUND_TRIP_S)

    async def _cut_answer(self, request: httpx.Request, **kwargs: object) -> httpx.Response:
        """Let the real signer send a cut query to the same fake exchange."""
        assert kwargs["stream"] and request.headers["API-Sign"] and request.content
        endpoint = request.url.path.rsplit("/", 1)[1]
        answer = self._answer(str(request.url))
        await self.sleep(self.delays.get(endpoint, _ROUND_TRIP_S))
        return httpx.Response(200, request=request, json=answer)

    def _note(self, endpoint: str) -> None:
        """Remember a request."""
        self.sent.append((self.now, endpoint))

    def _answer(self, url: str, *_: object) -> dict[str, object]:
        """Answer one signed request, or refuse it."""
        endpoint = url.rsplit("/", 1)[1]
        self._note(endpoint)
        if endpoint in self.refused:
            self.refused.remove(endpoint)
            raise ccxt.DDoSProtection(_REFUSAL)
        return {"error": [], "result": _ANSWERS[endpoint]}

    def _cancel(self, *_: object) -> dict[str, object]:
        """Accept a cancel."""
        self._note("CancelOrder")
        return {}

    def _fetch_order(self, *_: object) -> dict[str, object]:
        """Report the canceled order."""
        self._note("QueryOrders")
        return dict(_CANCELED)

    @staticmethod
    async def _settle() -> None:
        """Let every task run until it has to wait."""
        for _ in range(60):
            await asyncio.sleep(0)

    def _wake_next(self, end: float) -> bool:
        """Move the clock to the next wait that ends in time, and tell whether there was one."""
        if not self._due or self._due[0][0] > end:
            return False
        self.now, _, wake = heapq.heappop(self._due)
        if not wake.done():
            wake.set_result(None)
        return True

    async def pass_time(self, seconds: float) -> None:
        """Let everybody work for exactly this long."""
        end = self.now + seconds
        await self._settle()
        while self._wake_next(end):
            await self._settle()
        self.now = end

    async def finish[ResultT](self, work: Awaitable[ResultT]) -> ResultT:
        """Let time pass until some work is done, at most ten minutes."""
        task = asyncio.ensure_future(work)
        end = self.now + 600
        await self._settle()
        while not task.done():
            assert self._wake_next(end), "nobody waits for time to pass"
            await self._settle()
        return task.result()

    async def read_for_order(self) -> None:
        """Read the account as the wallet fence does."""
        with self.client.account_reading():
            await self.client.read_wallet_account_id()
            await self.client.read_wallet_working_orders()
            await self.client.read_wallet_spot_totals()
            await self.client.read_wallet_margin_sizes()

    async def read_unpaced(self) -> None:
        """Send one read through the native SDK, which has no pause of its own."""

        async def native_read() -> None:
            self._note("native")
            await self.sleep(_ROUND_TRIP_S)

        await self.client._with_retry(native_read)

    def times(self, *endpoints: str) -> list[float]:
        """Return when requests to these endpoints went out."""
        return [at for at, endpoint in self.sent if endpoint in endpoints]

    def endpoints(self) -> list[str]:
        """Return the requests in the order in which they went out."""
        return [endpoint for _, endpoint in self.sent]


@pytest.fixture(autouse=True)
def unlimited_local_slots(monkeypatch: pytest.MonkeyPatch) -> None:
    """Take Snapper's own request limit out of the way, because it runs on the real clock."""

    async def acquire(self: RestCallTracker, exchange: str) -> None:
        """Let every request pass."""
        del self, exchange

    monkeypatch.setattr(RestCallTracker, "acquire", acquire)


@pytest.fixture
def venue(monkeypatch: pytest.MonkeyPatch) -> _Venue:
    """Provide a client at the lowest level, as a restart leaves it."""
    return _Venue(monkeypatch)


@pytest.fixture
def rested(venue: _Venue) -> _Venue:
    """Provide the same client after a long time without requests."""
    venue.now += 600
    return venue


async def test_reads_of_an_order_follow_at_once_when_the_counter_is_low(rested: _Venue) -> None:
    """An order doesn't pay for a pause that Kraken doesn't ask for.

    Given: A counter that has fallen to zero.
    When: An order reads the account twice in a row.
    Then: All six requests go out one after another, without any pause.
    """
    await rested.finish(rested.read_for_order())
    await rested.finish(rested.read_for_order())
    assert rested.endpoints() == _ORDER_READS * 2
    assert rested.times(*_ORDER_READS) == pytest.approx([600 + _ROUND_TRIP_S * n for n in range(6)])


async def test_reads_of_an_order_wait_when_the_counter_is_nearly_full(rested: _Venue) -> None:
    """A burst ends before Kraken refuses anything.

    Given: A counter that stands at the highest value an order may leave behind.
    When: An order reads the account.
    Then: Each of its requests waits until the counter has lost one point.
    """
    rested.client._call_counter.add(round(_LOWEST.order_ceiling))
    await rested.finish(rested.read_for_order())
    first, second, third = rested.times(*_ORDER_READS)
    assert first == pytest.approx(600 + _POINT_S)
    assert [second - first, third - second] == pytest.approx([_POINT_S, _POINT_S])


async def test_background_reads_leave_an_order_its_room(rested: _Venue) -> None:
    """Whatever the background does, the next order can read the account at once.

    Given: Forty reads without a pause of their own, which have used up all their points.
    When: An order reads the account while most of them still wait.
    Then: Its three requests go out at once, behind at most one request that is under way.
    """
    background = [asyncio.create_task(rested.read_unpaced()) for _ in range(40)]
    await rested.pass_time(30)
    waiting = sum(not task.done() for task in background)
    assert waiting > 20
    started = rested.now
    await rested.finish(rested.read_for_order())
    assert rested.times(*_ORDER_READS)[0] - started <= _ROUND_TRIP_S
    assert rested.now - started <= 5 * _ROUND_TRIP_S
    await rested.finish(asyncio.gather(*background))


async def test_order_after_a_restart_reads_at_once(venue: _Venue) -> None:
    """The estimate starts high, and an order still doesn't wait.

    Given: A client that has just started and doesn't know what the last one has used.
    When: An order and a background read come at the same moment.
    Then: The three requests of the order go out at once. The background read waits until the
        counter has room below the points that are kept for an order.
    """
    background = asyncio.create_task(venue.read_unpaced())
    await venue.finish(venue.read_for_order())
    assert venue.times(*_ORDER_READS) == pytest.approx([0, _ROUND_TRIP_S, 2 * _ROUND_TRIP_S])
    await venue.finish(background)
    assert venue.times("native") == [pytest.approx((1 + ACCOUNT_READING) * _POINT_S)]


async def test_room_for_one_read_lets_only_one_out(rested: _Venue) -> None:
    """Two reads can't both take the last free point.

    Given: A request under way, and room for one more background read.
    When: Two reads queue behind it, and each has seen the free point.
    Then: One goes out as soon as the connection is free. The other one waits for a new point.
    """
    limit = _LOWEST.read_ceiling
    rested.client._call_counter.add(round(limit) - 2)
    reads = [asyncio.create_task(rested.read_unpaced()) for _ in range(3)]
    await rested.pass_time(_ROUND_TRIP_S / 2)
    assert rested.client._private_rest_waiters == 2
    await rested.finish(asyncio.gather(*reads))
    under_way, first, second = rested.times("native")
    assert first - under_way == pytest.approx(_ROUND_TRIP_S)
    assert second - under_way == pytest.approx(_POINT_S)


async def test_refused_read_of_an_order_is_sent_once_more(rested: _Venue) -> None:
    """A level that is set too high costs one request, not the order.

    Given: An estimate far below Kraken's real counter.
    When: Kraken refuses the second of an order's reads because of too many requests.
    Then: The estimate counts as full, the read is repeated when there is room again, and the
        whole reading still fits into the time that the wallet fence gives it.
    """
    rested.refused = ["Balance"]
    await rested.finish(rested.read_for_order())
    assert rested.endpoints() == ["OpenOrders", "Balance", "Balance", "OpenPositions"]
    refused, repeated = rested.times("Balance")
    assert repeated - refused == pytest.approx(4 * _POINT_S + _ROUND_TRIP_S)
    assert rested.now - 600 < 20


async def test_read_that_is_refused_twice_fails(rested: _Venue) -> None:
    """The client doesn't go on asking when Kraken keeps refusing.

    Given: A Kraken that refuses the same read of an order twice.
    When: The order reads the account.
    Then: The refusal reaches the order after the second try.
    """
    rested.refused = ["OpenOrders"] * 2
    with pytest.raises(ccxt.DDoSProtection, match="EAPI:Rate limit exceeded"):
        await rested.finish(rested.read_for_order())
    assert rested.endpoints() == ["OpenOrders"] * 2


async def test_refused_background_read_makes_the_next_one_wait(rested: _Venue) -> None:
    """The loss guard tries again at its next sample, not at once.

    Given: A Kraken that refuses the balances of the loss guard.
    When: The loss guard reads them, and then reads again.
    Then: The refused read isn't repeated, and the next one waits for free points.
    """
    rested.refused = ["Balance"]
    with pytest.raises(ccxt.DDoSProtection):
        await rested.finish(rested.client.read_account_balances())
    assert rested.endpoints() == ["Balance"]
    await rested.finish(rested.client.read_account_balances())
    refused, following = rested.times("Balance")
    assert following - refused == pytest.approx(7 * _POINT_S + _ROUND_TRIP_S)


async def test_cancel_waits_for_neither_the_counter_nor_a_pause(venue: _Venue) -> None:
    """An order in the market can always be taken back at once.

    Given: A full counter, and a queue of reads that wait for room and for their pause.
    When: An order is canceled.
    Then: The cancel goes out at once. The read that proves it waits for its turn.
    """
    venue.client._call_counter.fill()
    reads = [asyncio.create_task(venue.read_unpaced()) for _ in range(3)]
    reads.append(asyncio.create_task(_ignore_busy(venue.client.read_trade_balance)))
    await venue.pass_time(1)
    assert venue.sent == []
    canceled = await venue.finish(venue.client.cancel_order("O1"))
    assert canceled.id == "O1"
    assert venue.times("CancelOrder") == [pytest.approx(1)]
    assert venue.times("QueryOrders")[0] == pytest.approx(7 * _POINT_S)
    await venue.finish(asyncio.gather(*reads))


async def test_background_reads_keep_their_pause_without_blocking_an_order(
    rested: _Venue,
) -> None:
    """The pause of one reader never becomes the wait of another.

    Given: The loss guard, which reads balances twice and then a page of the ledger.
    When: An order reads the account during the last pause.
    Then: The loss guard keeps three seconds before a balance and six before the ledger, and
        the order's reads go out at once in between.
    """

    async def sample() -> None:
        """Read what the loss guard reads."""
        await rested.client.read_account_balances()
        await rested.client.read_trade_balance()
        await rested.client.read_venue_ledger_page(1, 2, 0)

    guard = asyncio.create_task(sample())
    await rested.pass_time(4)
    started = rested.now
    await rested.finish(rested.read_for_order())
    assert rested.now - started == pytest.approx(3 * _ROUND_TRIP_S)
    await rested.finish(guard)
    balances, totals, ledger = (
        rested.times("Balance")[0],
        *rested.times("TradeBalance", "Ledgers"),
    )
    last_read_for_order = rested.times("OpenPositions")[0]
    assert totals - balances == pytest.approx(3, abs=0.01)
    assert ledger - last_read_for_order == pytest.approx(6, abs=0.01)


async def test_pause_is_checked_again_when_the_connection_is_free(rested: _Venue) -> None:
    """Two waiting reads of one connection don't go out together.

    Given: A request under way, and two reads whose pause has already passed.
    When: The connection gets free.
    Then: The first goes out at once, and the second three seconds after the first.
    """
    under_way = asyncio.create_task(rested.read_unpaced())
    await rested.pass_time(_ROUND_TRIP_S / 2)
    reads = [
        asyncio.create_task(rested.client.read_wallet_working_orders()),
        asyncio.create_task(rested.client.read_wallet_margin_sizes()),
    ]
    await rested.finish(asyncio.gather(under_way, *reads))
    first, second = rested.times("OpenOrders", "OpenPositions")
    assert first == pytest.approx(600 + _ROUND_TRIP_S)
    assert second - first == pytest.approx(3, abs=0.01)


async def test_background_account_reading_leaves_room_for_the_next_order(venue: _Venue) -> None:
    """The regular account reading waits first, so that nobody waits for it afterwards.

    Given: A client that has just started, with little room in the counter.
    When: The regular reading waits for its turn, and an order comes right behind it.
    Then: The loss guard stands back during the wait. After it, the regular reading and the
        one of the order go out without a single pause.
    """
    waiting = asyncio.create_task(venue.client.wait_for_account_reading())
    await venue.pass_time(1)
    assert venue.client.private_rest_busy()
    with pytest.raises(PrivateRestBusyError):
        await venue.client.read_account_balances()
    await venue.finish(waiting)
    assert venue.now == pytest.approx(3 * _POINT_S)
    assert not venue.client.private_rest_busy()
    started = venue.now
    await venue.finish(venue.read_for_order())
    await venue.finish(venue.read_for_order())
    assert venue.now - started == pytest.approx(6 * _ROUND_TRIP_S)


async def test_first_account_reading_also_finds_room_for_the_account(venue: _Venue) -> None:
    """The first reading of a client also asks which account its key belongs to.

    Given: A client that has just started and doesn't know its account.
    When: The regular reading waits for its turn, and an order comes right behind it.
    Then: The reading waits for one point more, and all seven requests go out without a pause.
    """
    venue.client._wallet_account_id = None
    assert not venue.client.has_room_for_account_reading()
    await venue.finish(venue.client.wait_for_account_reading())
    assert venue.now == pytest.approx(4 * _POINT_S)
    assert venue.client.has_room_for_account_reading()
    started = venue.now
    with venue.client.account_reading():
        assert await venue.finish(venue.client.read_wallet_account_id()) == "AA11 N84G WOW6 WQ7Z"
    await venue.finish(venue.read_for_order())
    await venue.finish(venue.read_for_order())
    assert venue.endpoints() == ["GetApiKeyInfo", *_ORDER_READS, *_ORDER_READS]
    assert venue.now - started == pytest.approx(7 * _ROUND_TRIP_S)


async def test_regular_reading_leaves_the_last_room_to_a_second_order(venue: _Venue) -> None:
    """A regular reading that comes between two orders never makes the second one wait.

    Given: A regular reading that has found room, and an order that reads the account before it.
    When: The regular reading asks for its room again, and the second order comes.
    Then: The regular reading has to wait, although its own three reads would fit. So the second
        order reads the account at once, and the regular reading finds new room later.
    """
    await venue.finish(venue.client.wait_for_account_reading())
    assert venue.client.has_room_for_account_reading()
    await venue.finish(venue.read_for_order())
    counter = venue.client._call_counter
    assert not counter.seconds_until_room(ACCOUNT_READING, _LOWEST.order_ceiling)
    assert not venue.client.has_room_for_account_reading()
    started = venue.now
    await venue.finish(venue.read_for_order())
    assert venue.now - started == pytest.approx(3 * _ROUND_TRIP_S)
    await venue.finish(venue.client.wait_for_account_reading())
    assert venue.client.has_room_for_account_reading()


class _Executions:
    """An account without local executions."""

    async def get_spot_execution_watermark(
        self, wallet_public_id: str, exchange: str, mode: str, as_of: datetime
    ) -> tuple[int, datetime]:
        """Return the start of the history."""
        del wallet_public_id, exchange, mode
        return 0, as_of


@pytest.fixture
def capture(rested: _Venue, monkeypatch: pytest.MonkeyPatch) -> MarginCutRequest:
    """Ask for one account capture with the key of the client under test."""
    monkeypatch.setattr(margin_cut_capture, "_wait", rested.sleep)
    client = rested.client
    client._wallet_account_id = None
    client.bind_execution_identity(_CREDENTIAL.wallet_public_id, _CREDENTIAL)
    return MarginCutRequest(client, _Executions(), _CREDENTIAL, client.private_rest_busy)


async def test_an_order_overtakes_an_account_capture(
    rested: _Venue, capture: MarginCutRequest
) -> None:
    """An order waits for one answer of a capture at most, and never for its pauses.

    Given: A capture whose second request is under way.
    When: An order reads the account.
    Then: Its reads follow that one answer at once, and the capture finishes behind them.
    """
    work = asyncio.create_task(capture_margin_cut(capture))
    while rested.endpoints() != _CAPTURE_READS[:2]:
        await rested.pass_time(_ROUND_TRIP_S / 2)
    arrived = rested.now
    await rested.finish(rested.read_for_order())
    assert rested.now - arrived <= 4 * _ROUND_TRIP_S
    result = await rested.finish(work)
    assert (result.reason, result.capture is not None) == (None, True)
    assert rested.endpoints() == [*_CAPTURE_READS[:2], *_ORDER_READS, *_CAPTURE_READS[2:]]


async def test_slow_capture_cannot_delay_an_order_for_a_socket_timeout(
    rested: _Venue, capture: MarginCutRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the wait of an order short even when the exchange stops answering.

    Given: The second background request stalls for the ledger socket timeout.
    When: An order starts reading the same account.
    Then: The capture fails, and the order starts within two seconds with no overlapping calls.
    """
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: rested.now)
    rested.delays["BalanceEx"] = rested.client._get_ledger_ccxt_client().timeout / 1000
    work = asyncio.create_task(capture_margin_cut(capture))
    await rested.pass_time(3.1)
    assert rested.endpoints() == _CAPTURE_READS[:2]
    arrived = rested.now
    order = asyncio.create_task(rested.read_for_order())
    await rested.pass_time(1.5)
    assert not order.done()
    assert rested.endpoints() == _CAPTURE_READS[:2]
    await rested.pass_time(0.35)
    await rested.finish(order)
    result = await rested.finish(work)
    assert rested.times("OpenOrders")[0] - arrived <= 2
    assert (result.reason, result.capture) == ("balances_unavailable", None)
    assert rested.endpoints() == [*_CAPTURE_READS[:2], *_ORDER_READS]


async def test_an_account_capture_takes_turns_with_the_loss_guard(
    rested: _Venue, capture: MarginCutRequest
) -> None:
    """Two background readers don't lock each other out.

    Given: The loss guard, which has just begun to read balances and totals.
    When: A capture starts, and the guard tries again as soon as the capture pauses.
    Then: The capture waits for the guard's request, and both get all their answers.
    """

    async def sample() -> None:
        """Read like the loss guard, which looks again four times a second."""
        for read in (rested.client.read_account_balances, rested.client.read_trade_balance) * 2:
            while True:
                with contextlib.suppress(PrivateRestBusyError):
                    await read()
                    break
                await rested.sleep(0.25)

    guard = asyncio.create_task(sample())
    await rested.pass_time(_ROUND_TRIP_S / 2)
    started = rested.now
    result = await rested.finish(capture_margin_cut(capture))
    assert result.capture is not None
    assert rested.now - started < 45
    await rested.finish(guard)
    assert sorted(rested.endpoints()) == sorted(
        [*_CAPTURE_READS, "Balance", "TradeBalance", "Balance", "TradeBalance"]
    )


async def test_room_for_an_order_stays_until_it_is_used(rested: _Venue) -> None:
    """No background read takes the room that an order needs.

    Given: A counter with one point too many for an order, and five background reads that wait.
    When: The point has fallen, and an order reads the account.
    Then: Its three requests follow each other at once.
    """
    rested.client._call_counter.add(round(_LOWEST.read_ceiling) + 1)
    background = [asyncio.create_task(rested.read_unpaced()) for _ in range(5)]
    await rested.pass_time(_POINT_S)
    started = rested.now
    await rested.finish(rested.read_for_order())
    assert rested.now - started == pytest.approx(3 * _ROUND_TRIP_S)
    await rested.finish(asyncio.gather(*background))


async def test_confirmed_level_replaces_the_limits(venue: _Venue) -> None:
    """A wallet with a confirmed level gets the limits of that level.

    Given: A new client, which counts as the lowest level.
    When: The confirmed level of its account is set.
    Then: It counts with the limits of that level.
    """
    venue.client.use_api_level("pro")
    assert venue.client._call_counter.limit == call_limit("pro")


async def _ignore_busy(read: Callable[[], Awaitable[object]]) -> None:
    """Run a background read that gives up when the connection is busy."""
    with contextlib.suppress(PrivateRestBusyError):
        await read()


@pytest.mark.parametrize("pacing", [True, False])
async def test_cut_does_not_spend_the_point_for_a_cold_order(
    rested: _Venue, capture: MarginCutRequest, pacing: bool
) -> None:
    """Even a cold order can read the whole account at once.

    Given: The key has room for exactly the four reads of a cold order.
    When: A cut tries to discover the account and an order follows.
    Then: The order takes all four points immediately and the capture waits.
    """
    client = rested.client
    client._ccxt_kwargs["enableRateLimit"] = pacing
    client._call_counter.add(round(_LOWEST.read_ceiling) - 1)
    work = asyncio.create_task(capture_margin_cut(capture))
    await rested.pass_time(0.1)
    assert not rested.sent
    arrived = rested.now
    await rested.finish(rested.read_for_order())
    assert rested.now - arrived == pytest.approx(4 * _ROUND_TRIP_S)
    assert rested.endpoints() == ["GetApiKeyInfo", *_ORDER_READS]
    assert (await rested.finish(work)).capture is not None
    assert await client.read_cut_account_id() == _ANSWERS["GetApiKeyInfo"]["iban"]


async def test_cancelled_cut_keeps_nonce_until_request_ends(
    rested: _Venue, capture: MarginCutRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancel the observer while its first query is still on the wire.

    Given: A stalled account lookup and room for that lookup and one cold order.
    When: The observer is cancelled and an order needs the same key.
    Then: The in-flight request ends first and the order starts within its allowance.
    """
    monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: rested.now)
    rested.client._call_counter.add(round(_LOWEST.read_ceiling) - 2)
    rested.delays["GetApiKeyInfo"] = 10
    work = asyncio.create_task(capture_margin_cut(capture))
    await rested.pass_time(0.1)
    work.cancel()
    with pytest.raises(asyncio.CancelledError):
        await work
    assert rested.client.private_rest_busy()
    arrived = rested.now
    order = asyncio.create_task(rested.read_for_order())
    await rested.pass_time(1.5)
    assert rested.endpoints() == ["GetApiKeyInfo"]
    await rested.pass_time(0.3)
    await rested.finish(order)
    assert rested.endpoints() == ["GetApiKeyInfo", "GetApiKeyInfo", *_ORDER_READS]
    assert rested.now - arrived <= 2 + 4 * _ROUND_TRIP_S
    assert not rested.client.private_rest_busy()


async def test_cut_refusal_fills_counter_before_next_order(
    rested: _Venue, capture: MarginCutRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the exchange's own rate limit in force.

    Given: A capture that the exchange refuses because the key exhausted its allowance.
    When: An order follows on that key.
    Then: The capture does not retry and the order respects the full counter.
    """

    async def refuse(request: httpx.Request, **kwargs: object) -> httpx.Response:
        """Reject the account lookup using Kraken's API error."""
        del kwargs
        return httpx.Response(200, request=request, json={"error": ["EAPI:Rate limit exceeded"]})

    monkeypatch.setattr(httpx.AsyncClient, "send", staticmethod(refuse))
    result = await rested.finish(capture_margin_cut(capture))
    assert result.reason == "account_identity_unavailable"
    assert rested.client._call_counter.level == _LOWEST.maximum
    started = rested.now
    await rested.finish(rested.read_for_order())
    assert rested.times("GetApiKeyInfo") == pytest.approx([started + 4 * _POINT_S])
    assert rested.client._circuit_failures == 0
