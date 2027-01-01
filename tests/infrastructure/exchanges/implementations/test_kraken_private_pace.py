"""Check when the private requests of the Kraken client go out.

The real client signs and queues every request. Only the venue and the time are
replaced: seconds pass when everybody in the test waits for them.
"""

import asyncio
import base64
import contextlib
import heapq
import itertools
import statistics
import time
from collections.abc import AsyncIterator
from collections.abc import Awaitable
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

import ccxt
import httpx
import pytest

from snapper.application.portfolio import margin_cut_capture
from snapper.application.portfolio.margin_cut_capture import MarginCutRequest
from snapper.application.portfolio.margin_cut_capture import capture_margin_cut
from snapper.application.trade.live_loss_account import LedgerWalker
from snapper.application.trade.live_loss_account import PatientReader
from snapper.application.trade.live_loss_account import read_account
from snapper.config.credentials import CredentialVersion
from snapper.infrastructure.exchanges import kraken_call_counter
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.errors import AmbiguousOrderCancelError
from snapper.infrastructure.exchanges.implementations import kraken as kr
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.kraken_call_counter import ACCOUNT_READING
from snapper.infrastructure.exchanges.kraken_call_counter import STARTER
from snapper.infrastructure.exchanges.kraken_call_counter import CallLimit
from snapper.infrastructure.exchanges.kraken_call_counter import KrakenCallCounter
from snapper.infrastructure.exchanges.kraken_call_counter import call_limit
from snapper.infrastructure.exchanges.kraken_cancel_client import KRAKEN_CANCEL_READ_BACK_S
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
    "status": "canceled",
    "opentm": 1_800_000_000.0,
    "vol": "1.0",
    "vol_exec": "0.0",
    "cost": "0.0",
    "fee": "0.0",
    "price": "0.0",
    "descr": {"pair": "XBTEUR", "type": "buy", "ordertype": "limit", "price": "100.0"},
}
_ANSWERS: Final[dict[str, dict[str, object]]] = {
    "OpenOrders": {"open": {}},
    "ClosedOrders": {"closed": {}, "count": 0},
    "OpenPositions": {},
    "Balance": {},
    "BalanceEx": {"ZEUR": {"balance": "41.9475", "hold_trade": "0.0000"}},
    "TradeBalance": dict.fromkeys(("eb", "tb", "m", "n", "c", "v", "e", "mf"), "0"),
    "Ledgers": {"ledger": {}, "count": 0},
    "GetApiKeyInfo": {"iban": "AA11 N84G WOW6 WQ7Z"},
    "CancelOrder": {"count": 1},
    "QueryOrders": {"O1": _CANCELED},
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
        market = {
            "id": "XXBTZEUR",
            "altname": "XBTEUR",
            "symbol": "BTC/EUR",
            "base": "BTC",
            "quote": "EUR",
            "spot": True,
        }
        self.client._ccxt_client.set_markets([market])
        self.client._ccxt_client.options["marketsByAltname"] = {"XBTEUR": market}
        self.client._call_counter = KrakenCallCounter(limit, lambda: self.now)
        monkeypatch.setattr(kr, "_turn_sleep", self.sleep)
        monkeypatch.setattr(kr, "_turn_timeout", self._timeout)
        monkeypatch.setattr(kr, "_wall_clock_ms", self._milliseconds)
        monkeypatch.setattr(time, "sleep", self._block)
        monkeypatch.setattr(self.client, "_dispatch_blocking", self._dispatch)
        monkeypatch.setattr(httpx.AsyncClient, "send", self._cut_answer)
        for connection in (self.client._ccxt_client, self.client._get_ledger_ccxt_client()):
            monkeypatch.setattr(connection, "milliseconds", self._milliseconds)
            monkeypatch.setattr(connection, "fetch", self._answer)

    def _milliseconds(self) -> int:
        """Return a wall clock that starts long after the epoch."""
        return round((1_800_000_000 + self.now) * 1000)

    def _block(self, seconds: float) -> None:
        """Let time pass inside a request, as the pause of CCXT does."""
        self.now += seconds

    @contextlib.asynccontextmanager
    async def _timeout(self, seconds: float) -> AsyncIterator[None]:
        """End the work inside when the clock has moved this far, as ``asyncio.timeout`` does."""
        async with asyncio.timeout(None) as limit:
            expiry = asyncio.create_task(self._expire(limit, seconds))
            try:
                yield
            finally:
                expiry.cancel()

    async def _expire(self, limit: asyncio.Timeout, seconds: float) -> None:
        """Let one time limit run out."""
        await self.sleep(seconds)
        limit.reschedule(asyncio.get_running_loop().time())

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
        answer = self._answer(str(request.url), "POST", {}, request.content.decode())
        await self.sleep(self.delays.get(endpoint, _ROUND_TRIP_S))
        return httpx.Response(200, request=request, json=answer)

    def _note(self, endpoint: str) -> None:
        """Remember a request."""
        self.sent.append((self.now, endpoint))

    def _answer(self, url: str, *args: object) -> dict[str, object]:
        """Answer one signed request, or refuse it."""
        endpoint = url.rsplit("/", 1)[1]
        self._note(endpoint)
        if endpoint in self.refused:
            self.refused.remove(endpoint)
            raise ccxt.DDoSProtection(_REFUSAL)
        if endpoint == "Ledgers" and any(
            isinstance(arg, str) and "with_cursor=true" in arg for arg in args
        ):
            return {"error": [], "result": {"ledger": {}, "count": None}}
        if endpoint == "OpenPositions" and any(
            isinstance(arg, str) and "consolidation=market" in arg for arg in args
        ):
            return {"error": [], "result": []}
        return {"error": [], "result": _ANSWERS[endpoint]}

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

    rested.sent.clear()
    rested.now += 600
    rested.client._call_counter.add(round(_LOWEST.order_ceiling) - 2)
    concurrent = [asyncio.create_task(rested.read_for_order()) for _ in range(3)]
    await rested.finish(asyncio.gather(*concurrent))
    assert len(rested.times(*_ORDER_READS)) == 9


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
    When: An order, an unmarked read, and a background read come at the same moment.
    Then: The three requests of the order go out at once, the unmarked read waits for room
        below ``read_ceiling``, and the marked background read leaves three more points free.
    """
    unmarked = asyncio.create_task(venue.read_unpaced())

    async def marked_background() -> None:
        with kr.background_private_reads():
            await venue.read_unpaced()

    marked = asyncio.create_task(marked_background())
    await venue.finish(venue.read_for_order())
    assert venue.times(*_ORDER_READS) == pytest.approx([0, _ROUND_TRIP_S, 2 * _ROUND_TRIP_S])
    await venue.finish(unmarked)
    assert venue.times("native") == [pytest.approx((1 + ACCOUNT_READING) * _POINT_S)]
    await venue.finish(marked)
    assert venue.times("native")[1] == pytest.approx((2 + 2 * ACCOUNT_READING) * _POINT_S)


async def test_room_for_one_read_lets_only_one_out(rested: _Venue) -> None:
    """Two reads can't both take the last free point.

    Given: A request under way, and room for one more unmarked read.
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
    Then: The cancel goes out at once. The counter has no room for the read that would prove
        it before the time for that read is over. So the outcome is unknown, and the read
        is never sent.
    """
    venue.client._call_counter.fill()
    reads = [asyncio.create_task(venue.read_unpaced()) for _ in range(3)]
    reads.append(asyncio.create_task(_ignore_busy(venue.client.read_trade_balance)))
    await venue.pass_time(1)
    assert venue.sent == []
    with pytest.raises(AmbiguousOrderCancelError, match="could not be verified"):
        await venue.finish(venue.client.cancel_order("O1"))
    assert venue.times("CancelOrder") == [pytest.approx(1)]
    assert venue.now == pytest.approx(1 + _ROUND_TRIP_S + KRAKEN_CANCEL_READ_BACK_S)
    await venue.finish(asyncio.gather(*reads))
    assert not venue.times("QueryOrders")


async def test_exit_behind_a_cancel_waits_only_for_requests(rested: _Venue) -> None:
    """The check of a cancel doesn't cost the next order a pause.

    Given: A counter that has fallen to zero, and an exit that waits behind a cancel.
    When: The order is canceled, and then the exit reads the account.
    Then: The five requests go out one after another, without any pause.
    """
    await rested.finish(rested.client.cancel_order("O1"))
    await rested.finish(rested.read_for_order())
    assert rested.endpoints() == ["CancelOrder", "QueryOrders", *_ORDER_READS]
    assert [at for at, _ in rested.sent] == pytest.approx(
        [600 + _ROUND_TRIP_S * n for n in range(5)]
    )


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
    """The regular account reading waits for room without holding back the loss guard.

    Given: A client that has just started, with little room in the counter.
    When: The regular reading waits for its turn, and an order comes right behind it.
    Then: ``private_rest_busy()`` stays False during the wait, and after three points fall
        both the regular reading and the order reading go out without a single pause.
    """
    waiting = asyncio.create_task(venue.client.wait_for_account_reading())
    await venue.pass_time(1)
    assert not venue.client.private_rest_busy()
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
    rested.client._call_counter.add(round(_LOWEST.read_ceiling - ACCOUNT_READING) - 2)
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


async def _sample_loss(venue: _Venue, *, with_ledger: bool = False) -> None:
    """Run one real loss-guard equity sample and optional ledger cursor page."""
    deadline = asyncio.get_running_loop().time() + 120.0
    reader = PatientReader(venue.client.private_rest_busy, deadline)
    await reader.read(venue.client.read_wallet_account_id)
    await read_account(venue.client, reader)
    if with_ledger:
        walker = LedgerWalker(venue.client)
        await walker.advance(reader, datetime(2026, 12, 29, tzinfo=UTC))


async def _reconcile_cut(
    capture: MarginCutRequest,
    order_changed: Callable[[], bool] = lambda: False,
) -> margin_cut_capture.MarginCutResult:
    """Run capture_margin_cut under the account observer's background guard."""
    with kr.background_ledger_reads(order_changed):
        return await capture_margin_cut(capture)


async def test_loss_reading_goes_in_one_go_as_soon_as_there_is_room_while_others_wait(
    rested: _Venue, capture: MarginCutRequest
) -> None:
    """While background readers wait, the three loss reads go out back-to-back once room exists.

    Given: A call counter at ``order_ceiling`` with periodic balance, position,
        open-order, and cash-reconciliation background readers all waiting.
    When: The loss guard asks for an equity sample and then a ledger page.
    Then: As soon as three points fall below ``read_ceiling``, ``Balance``,
        ``TradeBalance``, and ``Balance`` go out one after another without a
        pause while every background reader still waits, and the ledger page
        goes out without a six-second CCXT pause once its own room arrives.
    """
    rested.client._wallet_account_id = "account"
    rested.client._call_counter.add(round(_LOWEST.order_ceiling))
    started = rested.now

    async def periodic_open_orders() -> None:
        with kr.background_private_reads():
            await rested.client.get_orders(status=ExchangeOrderStatusEnum.OPEN)

    other_readers = [
        asyncio.create_task(rested.client.read_native_balance_observation()),
        asyncio.create_task(rested.client.read_native_positions()),
        asyncio.create_task(periodic_open_orders()),
        asyncio.create_task(_reconcile_cut(capture)),
    ]
    await rested.pass_time(0.1)
    assert not rested.sent
    assert not rested.client.private_rest_busy()

    await rested.finish(_sample_loss(rested))
    first_room = started + 2 * ACCOUNT_READING * _POINT_S
    assert rested.endpoints()[:3] == ["Balance", "TradeBalance", "Balance"]
    assert rested.times("Balance", "TradeBalance") == pytest.approx(
        [
            first_room,
            first_room + _ROUND_TRIP_S,
            first_room + 2 * _ROUND_TRIP_S,
        ]
    )
    assert all(not task.done() for task in other_readers)

    walker = LedgerWalker(rested.client)
    reader = PatientReader(
        rested.client.private_rest_busy, asyncio.get_running_loop().time() + 120.0
    )
    ledger_pass = await rested.finish(walker.advance(reader, datetime(2026, 12, 29, tzinfo=UTC)))
    assert ledger_pass.complete
    ledger_time = rested.times("Ledgers")[0]
    assert ledger_time == pytest.approx(first_room + 3 * _POINT_S)

    await rested.finish(asyncio.gather(*other_readers))
    rested.now += 600
    immediate_started = rested.now
    await rested.finish(_sample_loss(rested, with_ledger=True))
    assert rested.times("Ledgers")[-1] == pytest.approx(immediate_started + 3 * _ROUND_TRIP_S)


async def test_order_between_two_loss_reads_goes_first_then_reading_carries_on(
    rested: _Venue,
) -> None:
    """An order arriving between two reads of the loss guard goes next, then the sample resumes.

    Given: A loss-guard sample whose opening ``Balance`` request is in flight.
    When: An order arrives before the second loss read starts.
    Then: The order's three reads go out immediately after the opening ``Balance``,
        and ``TradeBalance`` and the closing ``Balance`` follow back-to-back.
    """
    loss_task = asyncio.create_task(_sample_loss(rested))
    await rested.pass_time(_ROUND_TRIP_S / 2)
    assert rested.endpoints() == ["Balance"]

    order = asyncio.create_task(rested.read_for_order())
    await rested.finish(order)
    assert rested.endpoints() == ["Balance", *_ORDER_READS]

    await rested.finish(loss_task)
    assert rested.endpoints() == ["Balance", *_ORDER_READS, "TradeBalance", "Balance"]
    trade_at, closing_at = rested.times("TradeBalance")[0], rested.times("Balance")[-1]
    assert closing_at - trade_at == pytest.approx(_ROUND_TRIP_S)


async def test_lookup_of_inflight_order_finishes_at_once_while_loss_guard_waits(
    rested: _Venue,
) -> None:
    """An ambiguous-submit lookup of an order in flight never waits on the loss guard.

    Given: A loss-guard bracket whose opening ``Balance`` finished and which now
        stands back because ``order_inflight`` is set on the executor.
    When: The order handler looks up the order via ``find_order_by_client_id``.
    Then: The lookup's ``OpenOrders`` and ``ClosedOrders`` requests finish without
        waiting on the loss guard, and once ``order_inflight`` clears the loss
        reading finishes its remaining ``TradeBalance`` and ``Balance`` reads.
    """
    rested.client._ccxt_client.set_markets([])
    order_inflight = False
    deadline = asyncio.get_running_loop().time() + 120.0
    reader = PatientReader(
        lambda: order_inflight or rested.client.private_rest_busy(),
        deadline,
    )
    loss_task = asyncio.create_task(read_account(rested.client, reader))
    await rested.pass_time(_ROUND_TRIP_S / 2)
    assert rested.endpoints() == ["Balance"]
    order_inflight = True
    await rested.pass_time(_ROUND_TRIP_S)
    assert not loss_task.done()

    lookup_started = rested.now
    found = await rested.finish(rested.client.find_order_by_client_id("cid-1"))
    assert found is None
    assert rested.endpoints() == ["Balance", "OpenOrders", "ClosedOrders"]
    assert rested.now - lookup_started <= 3.0 + 2 * _ROUND_TRIP_S
    assert not loss_task.done()

    order_inflight = False
    await rested.finish(loss_task)
    assert rested.endpoints() == [
        "Balance",
        "OpenOrders",
        "ClosedOrders",
        "TradeBalance",
        "Balance",
    ]


async def test_cancelling_any_waiting_reader_leaves_the_lock_free(
    rested: _Venue, capture: MarginCutRequest
) -> None:
    """Cancelling waiting readers across every wait path leaves the lock and counters clean.

    Given: Readers waiting for counter room (order, loss guard, regular reader,
        ``wait_for_account_reading``, and observer reconciliation) and readers
        queued directly on the held private REST lock.
    When: Every waiting reader task is cancelled and any in-flight request ends.
    Then: The nonce lock is free, all waiter counters stand at zero, and a
        subsequent order and loss reading run immediately.
    """
    rested.client._call_counter.fill()
    room_waiters = [
        asyncio.create_task(rested.read_for_order()),
        asyncio.create_task(_sample_loss(rested)),
        asyncio.create_task(rested.read_unpaced()),
        asyncio.create_task(rested.client.wait_for_account_reading()),
        asyncio.create_task(_reconcile_cut(capture)),
    ]
    await rested.pass_time(0.1)
    assert not rested.sent
    for waiter in room_waiters:
        waiter.cancel()
    await asyncio.gather(*room_waiters, return_exceptions=True)
    assert not rested.client._private_rest_lock.locked()
    assert rested.client._private_rest_waiters == 0
    assert rested.client._order_turn_waiters == 0
    assert rested.client._room_rest_waiters == 0
    assert not rested.client.private_rest_busy()

    rested.now += 600
    in_flight = asyncio.create_task(rested.read_unpaced())
    await rested.pass_time(_ROUND_TRIP_S / 2)
    assert rested.client._private_rest_lock.locked()
    lock_waiters = [
        asyncio.create_task(rested.read_for_order()),
        asyncio.create_task(rested.read_unpaced()),
        asyncio.create_task(_reconcile_cut(capture)),
    ]
    await rested.pass_time(_ROUND_TRIP_S / 4)
    for waiter in lock_waiters:
        waiter.cancel()
    await asyncio.gather(*lock_waiters, return_exceptions=True)
    await rested.finish(in_flight)

    assert not rested.client._private_rest_lock.locked()
    assert rested.client._private_rest_waiters == 0
    assert rested.client._order_turn_waiters == 0
    assert rested.client._room_rest_waiters == 0
    assert not rested.client.private_rest_busy()

    rested.client._wallet_account_id = "account"
    started = rested.now
    await rested.finish(rested.read_for_order())
    await rested.finish(_sample_loss(rested))
    assert rested.now - started == pytest.approx(6 * _ROUND_TRIP_S)


@pytest.mark.parametrize("level", ["starter", "pro"])
async def test_order_and_cancel_lookups_match_baseline_at_every_level(
    monkeypatch: pytest.MonkeyPatch, level: str
) -> None:
    """Order and cancel lookups and order account readings match 652c3cd5 at starter and pro.

    Given: A client configured at ``starter`` or ``pro``, with a cold counter for each path.
    When: Cancel read-back, both client-ID lookups (``find_order_by_client_id`` and
        ``read_wallet_order_report``), ``get_order``, and order account readings
        (``read_for_order`` and ``wait_for_account_reading``) run.
    Then: Every one of the four paths finishes at the exact ``read_ceiling`` /
        ``order_ceiling`` timing of ``652c3cd5``, without paying the three-point
        background reserve.
    """
    monkeypatch.setattr(kraken_call_counter, "STARTER", _LOWEST)
    limit = call_limit(level)
    point_s = 1.0 / limit.fall_per_second

    cancel_venue = _Venue(monkeypatch, limit)
    canceled = await cancel_venue.finish(cancel_venue.client.cancel_order("O1"))
    assert canceled.id == "O1"
    assert cancel_venue.times("CancelOrder") == [pytest.approx(0.0)]
    assert cancel_venue.times("QueryOrders") == [pytest.approx(1 * point_s)]

    ccxt_lookup = _Venue(monkeypatch, limit)
    assert await ccxt_lookup.finish(ccxt_lookup.client.find_order_by_client_id("cid-1")) is None
    assert ccxt_lookup.times("OpenOrders") == [pytest.approx(1 * point_s)]
    assert ccxt_lookup.times("ClosedOrders") == [
        pytest.approx((1 + limit.history_points) * point_s)
    ]

    wallet_lookup = _Venue(monkeypatch, limit)
    assert (
        await wallet_lookup.finish(wallet_lookup.client.read_wallet_order_report("cid-1")) is None
    )
    assert wallet_lookup.times("OpenOrders") == [pytest.approx(1 * point_s)]
    assert wallet_lookup.times("ClosedOrders") == [
        pytest.approx((1 + limit.history_points) * point_s)
    ]

    order_get = _Venue(monkeypatch, limit)
    fetched = await order_get.finish(order_get.client.get_order("O1"))
    assert fetched.id == "O1"
    assert order_get.times("QueryOrders") == [pytest.approx(1 * point_s)]

    native_get = _Venue(monkeypatch, limit)

    def get_orders_info(txid: str) -> dict[str, object]:
        native_get._note("NativeQueryOrders")
        return {
            txid: {
                "status": "canceled",
                "vol": "1.0",
                "vol_exec": "0.0",
                "cost": "0.0",
                "fee": "0.0",
                "price": "100.0",
                "opentm": 1_800_000_000.0,
                "descr": {
                    "pair": "XBTEUR",
                    "type": "buy",
                    "ordertype": "limit",
                    "price": "100.0",
                },
            }
        }

    monkeypatch.setattr(native_get.client._get_user_client(), "get_orders_info", get_orders_info)
    native_fetched = await native_get.finish(native_get.client._get_order_native("O1", "BTC-EUR"))
    assert native_fetched.id == "O1"
    assert native_get.times("NativeQueryOrders") == [pytest.approx(1 * point_s)]

    order_read = _Venue(monkeypatch, limit)
    await order_read.finish(order_read.read_for_order())
    assert order_read.times(*_ORDER_READS) == pytest.approx([0.0, _ROUND_TRIP_S, 2 * _ROUND_TRIP_S])

    wait_read = _Venue(monkeypatch, limit)
    await wait_read.finish(wait_read.client.wait_for_account_reading())
    assert wait_read.now == pytest.approx(ACCOUNT_READING * point_s)


class _TenMinuteSimulation:
    """Run all periodic Kraken Spot readers and four live orders for ten simulated minutes."""

    def __init__(self, venue: _Venue) -> None:
        """Prepare metric recorders for one simulated executor session."""
        self.venue = venue
        self.client = venue.client
        self.client._wallet_account_id = None
        self.client.bind_execution_identity(_CREDENTIAL.wallet_public_id, _CREDENTIAL)
        self.loss_durations: list[float] = []
        self.loss_bracket_durations: list[float] = []
        self.recon_waits: list[float] = []
        self.observer_waits: list[float] = []
        self.reconciliation_waits: list[float] = []
        self.order_waits: list[float] = []

    async def run(self, horizon_s: float = 600.0) -> None:
        """Advance virtual time for ``horizon_s`` seconds across all reader loops."""
        tasks = [
            asyncio.create_task(self._loss_guard_loop()),
            asyncio.create_task(self._order_recon_loop()),
            asyncio.create_task(self._observer_and_cash_loop()),
            asyncio.create_task(self._periodic_orders_loop()),
        ]
        await self.venue.pass_time(horizon_s)
        for task in tasks:
            task.cancel()
        outcomes = await asyncio.gather(*tasks, return_exceptions=True)
        for outcome in outcomes:
            if isinstance(outcome, BaseException) and not isinstance(
                outcome, asyncio.CancelledError
            ):
                raise outcome

    async def _loss_guard_loop(self) -> None:
        """Sample equity every 20 s and walk ledgers every 35 s."""
        last_ledger_at = -35.0
        while True:
            started = self.venue.now
            deadline = asyncio.get_running_loop().time() + 120.0
            reader = PatientReader(self.client.private_rest_busy, deadline)
            await reader.read(self.client.read_wallet_account_id)
            bracket_started = self.venue.now
            await read_account(self.client, reader)
            self.loss_bracket_durations.append(self.venue.now - bracket_started)
            if self.venue.now - last_ledger_at >= 35.0:
                last_ledger_at = self.venue.now
                await LedgerWalker(self.client).advance(reader, datetime(2026, 12, 29, tzinfo=UTC))
            elapsed = self.venue.now - started
            self.loss_durations.append(elapsed)
            await self.venue.sleep(max(0.0, 20.0 - elapsed))

    async def _order_recon_loop(self) -> None:
        """Run the 60-second order reconciliation, wallet snapshot, and balance check."""
        while True:
            await self.venue.sleep(60.0)
            started = self.venue.now
            with kr.background_private_reads():
                await self.client.get_orders(status=ExchangeOrderStatusEnum.OPEN)
            while not self.client.has_room_for_account_reading():
                await self.client.wait_for_account_reading()
            await self.venue.read_for_order()
            with kr.background_private_reads():
                await self.client.get_balance()
            self.recon_waits.append(self.venue.now - started)

    async def _observer_read(self, call: Callable[[], Awaitable[object]]) -> None:
        """Run one observer-guarded ledger read once the connection is free."""
        while True:
            if not self.client.private_rest_busy():
                with contextlib.suppress(PrivateRestBusyError):
                    await call()
                    return
            await self.venue.sleep(0.25)

    async def _observer_and_cash_loop(self) -> None:
        """Run the 200-second account observer, margin-cash capture, and margin ledger pass."""
        while True:
            cycle_started = self.venue.now
            await self.client.read_native_balance_observation()
            await self.client.read_native_positions()
            self.observer_waits.append(self.venue.now - cycle_started)

            cut_started = self.venue.now
            cut_req = MarginCutRequest(
                self.client,
                _Executions(),
                _CREDENTIAL,
                self.client.private_rest_busy,
                time_limit=timedelta(seconds=90),
            )
            cut_res = await _reconcile_cut(cut_req)
            assert cut_res.capture is not None
            cut_wait = self.venue.now - cut_started

            await self.venue.sleep(65.0)
            ledger_started = self.venue.now
            with kr.background_ledger_reads(lambda: False):
                await self._observer_read(self.client.read_trade_balance)
                await self._observer_read(
                    lambda: self.client.read_venue_ledger_cursor_page(1, 2, None)
                )
            self.reconciliation_waits.append(max(cut_wait, self.venue.now - ledger_started))
            elapsed = self.venue.now - cycle_started
            await self.venue.sleep(max(5.0, 200.0 - elapsed))

    async def _periodic_orders_loop(self) -> None:
        """Place four live orders spaced 150 seconds apart."""
        for delay in (75.0, 150.0, 150.0, 150.0):
            await self.venue.sleep(delay)
            started = self.venue.now
            await self.venue.read_for_order()
            self.order_waits.append(self.venue.now - started)


@pytest.mark.parametrize("level", ["starter", "pro"])
async def test_ten_simulated_minutes_with_all_readers_starves_nobody(
    monkeypatch: pytest.MonkeyPatch, level: str
) -> None:
    """Ten simulated minutes with all readers at their real intervals starve nobody.

    Over 600 simulated seconds with a cold counter start, 20 s loss samples,
    35 s loss-ledger walks, 60 s order reconciliation, 200 s account observer
    and margin-cash reconciliation (with 65 s settlement and margin ledger),
    and four live orders every 150 s:

    - ``pro`` completes 30 loss samples (median bracket 0.60 s, longest 3.40 s
      cold and 0.60 s thereafter across all 29 remaining samples; median full
      sample 0.80 s, longest 8.20 s cold and 1.60 s thereafter), 4 orders
      (0.60 s to 1.20 s), 9 order reconciliations (longest 3.20 s), 3 observer
      snapshots (longest 15.20 s), and 3 cash reconciliations (longest 11.40 s).
    - ``starter`` completes 30 loss samples (median bracket 0.60 s, longest
      9.49 s, 18 instant 0.60 s brackets; median full sample 6.56 s, longest
      26.67 s), 4 orders (all 0.60 s), 5 order reconciliations (longest
      76.36 s), 3 observer snapshots (longest 54.75 s), and 2 full cash
      reconciliations plus a third cut capture (longest 90.91 s).

    Given: A client at ``starter`` or ``pro`` running all periodic readers and
        four live orders at their production intervals.
    When: Ten simulated minutes pass against the real lock and call counter.
    Then: Every reader completes its expected passes without starvation and
        the loss guard stays far below 12 s in the median at ``pro``.
    """
    monkeypatch.setattr(kraken_call_counter, "STARTER", _LOWEST)
    venue = _Venue(monkeypatch, call_limit(level))
    monkeypatch.setattr(margin_cut_capture, "_wait", venue.sleep)
    sim = _TenMinuteSimulation(venue)
    await sim.run()

    assert len(sim.loss_durations) == 30
    assert len(sim.order_waits) == 4
    assert max(sim.order_waits) <= 1.5
    assert len(sim.recon_waits) >= 5
    assert len(sim.observer_waits) >= 3
    assert len(sim.reconciliation_waits) >= 2
    instant_brackets = sum(
        duration == pytest.approx(3 * _ROUND_TRIP_S) for duration in sim.loss_bracket_durations
    )
    if level == "pro":
        assert statistics.median(sim.loss_bracket_durations) == pytest.approx(3 * _ROUND_TRIP_S)
        assert statistics.median(sim.loss_durations) <= 1.0
        assert instant_brackets == 29
        assert max(sim.loss_bracket_durations) <= 4.0
        assert max(sim.loss_bracket_durations[1:]) == pytest.approx(3 * _ROUND_TRIP_S)
        assert max(sim.loss_durations) <= 9.0
        assert max(sim.loss_durations[1:]) <= 2.0
        assert len(sim.recon_waits) == 9
        assert max(sim.recon_waits) <= 4.0
        assert max(sim.observer_waits) <= 16.0
        assert len(sim.reconciliation_waits) == 3
        assert max(sim.reconciliation_waits) <= 12.0
    else:
        assert statistics.median(sim.loss_bracket_durations) == pytest.approx(3 * _ROUND_TRIP_S)
        assert statistics.median(sim.loss_durations) <= 7.0
        assert instant_brackets >= 18
        assert max(sim.loss_bracket_durations) <= 10.0
        assert max(sim.loss_durations) <= 27.0
        assert max(sim.recon_waits) <= 80.0
        assert max(sim.observer_waits) <= 60.0
        assert max(sim.reconciliation_waits) <= 95.0


async def test_new_order_ends_observer_waiting_within_quarter_second(
    rested: _Venue,
) -> None:
    """A new order stops observer counter-room, pause, and yield waits within 0.25 seconds.

    Given: Observer-guarded reads waiting first on a full call counter, second in
        the three-second CCXT pause after ``GetApiKeyInfo``, and third while a
        higher-priority reader holds the connection.
    When: An order flips the sticky ``order_changed`` guard during each wait.
    Then: Each waiting read raises ``PrivateRestBusyError`` within 0.25 seconds
        without sending the request.
    """
    order_arrived = False
    rested.client._wallet_account_id = None
    rested.client._call_counter.fill()

    async def read_when_counter_full() -> str:
        with kr.background_ledger_reads(lambda: order_arrived):
            return await rested.client.read_cut_account_id()

    waiting_for_room = asyncio.create_task(read_when_counter_full())
    await rested.pass_time(0.1)
    assert not rested.sent
    order_at = rested.now
    order_arrived = True
    with pytest.raises(PrivateRestBusyError, match="Order interrupted"):
        await rested.finish(waiting_for_room)
    assert rested.now - order_at <= 0.25
    assert not rested.sent

    rested.now += 600
    order_arrived = False
    with kr.background_ledger_reads(lambda: order_arrived):
        assert (
            await rested.finish(rested.client.read_cut_account_id())
            == _ANSWERS["GetApiKeyInfo"]["iban"]
        )

    async def read_in_ccxt_pause() -> dict[str, object]:
        with kr.background_ledger_reads(lambda: order_arrived):
            return await rested.client.read_account_reply("BalanceEx")

    waiting_in_pause = asyncio.create_task(read_in_ccxt_pause())
    await rested.pass_time(0.1)
    assert rested.endpoints() == ["GetApiKeyInfo"]
    order_at = rested.now
    order_arrived = True
    with pytest.raises(PrivateRestBusyError, match="Order interrupted"):
        await rested.finish(waiting_in_pause)
    assert rested.now - order_at <= 0.25
    assert rested.endpoints() == ["GetApiKeyInfo"]

    rested.now += 600
    order_arrived = False
    async with rested.client._private_rest_lock:
        waiting_on_lock = asyncio.create_task(read_in_ccxt_pause())
        await rested.pass_time(0.1)
        order_at = rested.now
        order_arrived = True
        with pytest.raises(PrivateRestBusyError, match="Order interrupted"):
            await rested.finish(waiting_on_lock)
    assert rested.now - order_at <= 0.25
    assert rested.endpoints() == ["GetApiKeyInfo"]
