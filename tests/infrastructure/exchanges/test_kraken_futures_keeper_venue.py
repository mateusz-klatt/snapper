"""Tests for the connection between the futures target keeper and Kraken.

The real library signs and sends every request. Only the last step is replaced by an adapter
that answers from memory, and the adapter that would open a connection is switched off. So no
test can reach Kraken. All numbers are invented.
"""

import asyncio
import base64
import hashlib
import hmac
import json
import threading
from asyncio import Task
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Coroutine
from collections.abc import Iterator
from contextlib import AbstractContextManager
from contextlib import nullcontext
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from decimal import Decimal
from io import BytesIO
from threading import Event
from threading import Thread
from typing import Literal

import pytest
from kraken.base_api import FuturesClient
from loguru import logger
from requests import PreparedRequest
from requests import Response
from requests import Session
from requests.adapters import BaseAdapter
from requests.adapters import HTTPAdapter
from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import ConnectTimeout
from requests.exceptions import ReadTimeout
from urllib3.response import HTTPResponse

import snapper.infrastructure.exchanges.kraken_futures_keeper_venue as module
import snapper.infrastructure.exchanges.kraken_rest_egress as routing
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import CLOSE_DEADLINE
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import MAX_EVENT_LENGTH
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import SETTLE_TIME
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.core.futures_target_keeper import with_close_deadline
from snapper.core.futures_target_keeper_venue import ID_IN_USE
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import REDUCE_ONLY_IGNORED
from snapper.core.futures_target_keeper_venue import UNCLEAR_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperVenue
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import TradeSideEnum
from snapper.infrastructure.exchanges.kraken_futures_keeper_venue import KrakenFuturesKeeperVenue
from snapper.infrastructure.network.egress_context import EgressIdentity
from snapper.infrastructure.network.egress_context import current_egress_identity
from snapper.infrastructure.network.egress_context import egress_identity
from snapper.infrastructure.network.egress_context import executor_egress_scope

_KEY = "synthetic-keeper-key"
_SECRET = "c3ludGhldGljLWtlZXBlci1zZWNyZXQ="
_NOW = datetime(2026, 1, 5, 8, 30, 15, 250000, tzinfo=UTC)
_SERVER_TEXT = "2026-01-05T08:30:15.500Z"
_SERVER_TIME = datetime(2026, 1, 5, 8, 30, 15, 500000, tzinfo=UTC)
_BALANCE = 98765.4321

_ETH = "ETH-USD-PERP"
_BTC = "BTC-USD-PERP"
_SCOPE = KeeperScope("01975a8b-3c7d-7000-8000-000000000001", "live", _ETH)
_OPEN = KeeperOrder(_SCOPE, _NOW.date(), 0, "open", 1)
_CLOSE = replace(_OPEN, purpose="close")

_TICKER = "tickers/PF_ETHUSD"

type _Answer = JsonValue | bytes | Exception | tuple[int, JsonValue | bytes]


def _ok(**fields: JsonValue) -> JsonObject:
    """Return a reply that reports a success."""
    return {"result": "success", "serverTime": _SERVER_TEXT, **fields}


def _position(**fields: JsonValue) -> JsonObject:
    """Return a row of the open positions."""
    row: JsonObject = {
        "symbol": "PF_ETHUSD",
        "side": "long",
        "size": 0.018,
        "price": 3000.5,
        "markPrice": 3001.5,
        "unrealizedPnl": 0.018,
        "unrealizedFunding": None,
    }
    return row | fields


def _ticker(**fields: JsonValue) -> JsonObject:
    """Return the prices of a contract. Kraken writes its name in small letters here."""
    row: JsonObject = {
        "symbol": "pf_ethusd",
        "last": 3000.5,
        "lastTime": "2026-01-05T08:29:58.125Z",
        "markPrice": 3001.5,
        "suspended": False,
    }
    return row | fields


def _fill(**fields: JsonValue) -> JsonObject:
    """Return a row of the fills that belongs to the opening order."""
    row: JsonObject = {
        "fill_id": "fill-a",
        "symbol": "PF_ETHUSD",
        "side": "buy",
        "order_id": "order-a",
        "cliOrdId": _OPEN.client_order_id,
        "size": 0.012,
        "price": 3000.5,
        "fillTime": "2026-01-05T08:30:16.750Z",
        "fillType": "taker",
    }
    return row | fields


def _execution(amount: JsonValue, price: JsonValue, reduce_only: JsonValue = False) -> JsonObject:
    """Return the event of one execution."""
    order: JsonObject = {"quantity": 0.018, "filled": 0, "reduceOnly": reduce_only}
    return {
        "type": "EXECUTION",
        "executionId": "execution-a",
        "price": price,
        "amount": amount,
        "orderPriorEdit": None,
        "orderPriorExecution": order,
        "takerReducedQuantity": None,
    }


def _status(word: JsonValue, *events: JsonValue) -> JsonObject:
    """Return the reply to an order. Without events, Kraken leaves the list out."""
    status: JsonObject = {"order_id": "order-a", "receivedTime": _SERVER_TEXT, "status": word}
    if events:
        status["orderEvents"] = list(events)
    return _ok(sendStatus=status)


def _sent(order: KeeperOrder = _OPEN, size: str = "0.018") -> KeeperRecord:
    """Return the record of an order that is about to leave."""
    is_open = order.purpose == "open"
    return KeeperRecord(
        order,
        SENT,
        TradeSideEnum.BUY if is_open else TradeSideEnum.SELL,
        Decimal(size),
        _NOW,
        Decimal("3000.5"),
        reason="a wish",
        ends_at=_NOW + timedelta(hours=1) if is_open else None,
    )


def _nothing(event: str, reason: str, order: KeeperOrder = _OPEN) -> KeeperRecord:
    """Return the record of an order that was certainly not executed."""
    return KeeperRecord(order, event, _sent(order).side, Decimal(0), _NOW, reason=reason)


def _refuse_network(*_: object, **__: object) -> Response:
    """Fail instead of opening a connection."""
    raise AssertionError("a test tried to reach the network")


@dataclass
class _Clock:
    """Our clock, which moves only when a test says so."""

    now: datetime = _NOW

    def __call__(self) -> datetime:
        """Return the time that the test has set."""
        return self.now

    def advance(self, seconds: float) -> None:
        """Let some time pass."""
        self.now += timedelta(seconds=seconds)


class _LocalKraken(BaseAdapter):
    """Answers the signed requests of the real library from memory."""

    def __init__(self) -> None:
        """Start with an account that has no position, no order and no fill."""
        super().__init__()
        self.replies: dict[str, list[_Answer]] = {
            "openpositions": [_ok(openPositions=[])],
            "openorders": [_ok(openOrders=[])],
            "accounts": [_ok(accounts={"cash": {}, "flex": {"portfolioValue": 123.45}})],
            _TICKER: [_ok(ticker=_ticker())],
            "fills": [_ok(fills=[])],
            "sendorder": [_status("filled", _execution(0.018, 3000.5))],
        }
        self.requests: list[PreparedRequest] = []
        self.proxies: list[object] = []
        self.identities: list[EgressIdentity | None] = []
        self.threads: list[Thread] = []
        self.on_request: Callable[[], None] = lambda: None
        self.held = ""
        self.started = Event()
        self.release = Event()

    @property
    def paths(self) -> list[str]:
        """Return the names of the requests so far."""
        return [self._name(request) for request in self.requests]

    def send(self, request: PreparedRequest, *args: object, **kwargs: object) -> Response:
        """Take the next reply for this path. The last one is repeated."""
        name = self._name(request)
        self.requests.append(request)
        self.proxies.append(kwargs["proxies"])
        self.identities.append(current_egress_identity())
        self.threads.append(threading.current_thread())
        if name == self.held:
            self.started.set()
            assert self.release.wait(10)
        self.on_request()
        replies = self.replies[name]
        reply = replies.pop(0) if len(replies) > 1 else replies[0]
        if isinstance(reply, Exception):
            raise reply
        status, body = reply if isinstance(reply, tuple) else (200, reply)
        content = body if isinstance(body, bytes) else json.dumps(body).encode()
        response = Response()
        response.status_code = status
        response.url = str(request.url)
        response.request = request
        response.raw = HTTPResponse(body=BytesIO(content), status=status, preload_content=False)
        return response

    def close(self) -> None:
        """Have nothing to close."""

    @staticmethod
    def _name(request: PreparedRequest) -> str:
        """Return the path behind the version of the interface."""
        return request.path_url.split("?")[0].removeprefix("/derivatives/api/v3/")


@dataclass
class _Scene:
    """The connection under test, what it talks to, and its clock."""

    venue: KrakenFuturesKeeperVenue
    kraken: _LocalKraken
    clock: _Clock

    def reply(self, path: str, *replies: _Answer) -> None:
        """Set the replies to one request."""
        self.kraken.replies[path] = list(replies)


@pytest.fixture
def scene(monkeypatch: pytest.MonkeyPatch) -> Iterator[_Scene]:
    """Connect the real library to a local Kraken."""
    monkeypatch.setattr(HTTPAdapter, "send", _refuse_network)
    monkeypatch.setattr(routing, "get_egress_pool", lambda: None)
    clock, kraken = _Clock(), _LocalKraken()

    def connect(key: str, secret: str, **options: bool) -> FuturesClient:
        """Make a client as the venue wants it, and lead it to the local Kraken."""
        client = FuturesClient(key, secret, **options)
        session = getattr(client, "_FuturesClient__session")
        assert isinstance(session, Session)
        session.mount("https://", kraken)
        client.MAX_SESSION_AGE = 10**9
        return client

    monkeypatch.setattr(module, "FuturesClient", connect)
    venue = KrakenFuturesKeeperVenue(_KEY, _SECRET, sandbox=True, clock=clock)
    yield _Scene(venue, kraken, clock)
    kraken.release.set()
    venue.close()


@pytest.fixture
def log() -> Iterator[list[str]]:
    """Collect everything that is logged."""
    lines: list[str] = []
    handler = logger.add(lambda message: lines.append(str(message)), level=0)
    yield lines
    logger.remove(handler)


def _as_executor() -> AbstractContextManager[None]:
    """Enter the private egress identity of an executor."""
    return egress_identity(
        exchange="kraken_futures", traffic_class="private", owner="executor", operation="keeper"
    )


async def _send(scene: _Scene, record: KeeperRecord) -> KeeperAnswer:
    """Send an order as the executor does it."""
    with _as_executor():
        return await scene.venue.send(record)


_READERS: dict[str, Callable[[KeeperVenue], Awaitable[object]]] = {
    "openpositions": lambda venue: venue.read_position(_ETH),
    "openorders": lambda venue: venue.read_account(_ETH),
    "accounts": lambda venue: venue.read_account(_ETH),
    _TICKER: lambda venue: venue.read_account(_ETH),
    "fills": lambda venue: venue.read_fills([_OPEN]),
}


async def _read_error(scene: _Scene, path: str) -> str:
    """Read what needs this request, and return the text of the error.

    No error may hold a part of the reply. So it has no digit, and it isn't chained to an
    exception that could hold the reply or the signed request.
    """
    with _as_executor(), pytest.raises(KeeperVenueError) as caught:
        await _READERS[path](scene.venue)
    text = str(caught.value)
    assert text.startswith(f"{path.partition('/')[0]}: ")
    assert not any(character.isdigit() for character in text)
    assert caught.value.__cause__ is None
    assert caught.value.__context__ is None
    return text


@pytest.mark.parametrize(
    ("instrument", "rows", "size"),
    [
        (_ETH, [_position()], "0.018"),
        (_ETH, [_position(side="short")], "-0.018"),
        (_ETH, [_position(symbol="pf_ethusd")], "0.018"),
        (_ETH, [_position(symbol="PF_XBTUSD", size=0.0004), _position()], "0.018"),
        (_BTC, [_position(symbol="PF_XBTUSD", size=0.0004), _position()], "0.0004"),
        (_ETH, [_position(symbol="PF_XBTUSD", side="flat", size="?")], "0"),
        (_ETH, [_position(size=0)], "0"),
        (_ETH, [], "0"),
    ],
)
async def test_reads_the_position_of_one_contract(
    scene: _Scene, instrument: str, rows: list[JsonValue], size: str
) -> None:
    """The one row of the contract is the position, whatever else the account holds.

    Given: A list with or without a row of the contract, in either case of its name.
    When: The position is read.
    Then: It has the size of that row, below zero for a short one, and both clocks.
    """
    scene.reply("openpositions", _ok(openPositions=rows))

    position = await scene.venue.read_position(instrument)

    assert position == KeeperPosition(Decimal(size), _NOW, _SERVER_TIME, repeats=1)


@pytest.mark.parametrize("extra", [{}, {"greeks": {"delta": 1}, "maxFixedLeverage": None}])
async def test_a_position_needs_only_three_fields(scene: _Scene, extra: JsonObject) -> None:
    """Older and newer replies are read as well.

    Given: A row without prices and results, and one with fields that nobody knows.
    When: The position is read.
    Then: It is the same as ever.
    """
    row: JsonObject = {"symbol": "PF_ETHUSD", "side": "short", "size": 0.007, **extra}
    scene.reply("openpositions", _ok(openPositions=[row], news=[1, None], **extra))

    assert (await scene.venue.read_position(_ETH)).size == Decimal("-0.007")


@pytest.mark.parametrize(
    ("rows", "problem"),
    [
        ([_position(), _position()], "the contract has more than one position"),
        ([_position(), _position(symbol="pf_ethusd", side="short")], "more than one position"),
        ([_position(side="buy")], "side is neither long nor short"),
        ([_position(side="Long")], "side is neither long nor short"),
        ([_position(side=None)], "side is missing or not a text"),
        ([_position(size=-0.018)], "size is below zero"),
        ([_position(size=None)], "size is missing or not a number"),
        ([_position(size="0.018")], "size is missing or not a number"),
        ([_position(size=True)], "size is missing or not a number"),
        ([_position(symbol=None)], "symbol is missing or not a text"),
        ([_position(symbol="")], "symbol is missing or not a text"),
        ([_position(), ["PF_ETHUSD", 5]], "openPositions has a row that is not an object"),
        (None, "openPositions is missing or not a list"),
        ({"PF_ETHUSD": _position()}, "openPositions is missing or not a list"),
    ],
)
async def test_a_strange_position_is_an_error(scene: _Scene, rows: JsonValue, problem: str) -> None:
    """A position that can't be understood is never read as no position.

    Given: Two rows for the contract, a wrong or missing value, or no list.
    When: The position is read.
    Then: The error names the field and what is wrong with it.
    """
    scene.reply("openpositions", _ok(openPositions=rows))

    assert problem in await _read_error(scene, "openpositions")


async def test_a_reply_without_the_list_is_an_error(scene: _Scene) -> None:
    """An account without positions still has an empty list.

    Given: A successful reply that doesn't name the positions at all.
    When: The position is read.
    Then: That is an error, not a flat account.
    """
    scene.reply("openpositions", _ok())

    assert "openPositions is missing" in await _read_error(scene, "openpositions")


_BROKEN: dict[str, tuple[_Answer, str]] = {
    "error word": (
        {"result": "error", "serverTime": _SERVER_TEXT, "error": "apiLimitExceeded"},
        "Kraken says 'apiLimitExceeded'",
    ),
    "error word with spaces": ({"result": "error", "error": "Json Parse Error"}, "Parse Error'"),
    "error in a success": (_ok(error="Server Error"), "Kraken says 'Server Error'"),
    "error with a number": (
        {"result": "error", "error": f"balance {_BALANCE}"},
        "Kraken says something that can't be quoted",
    ),
    "error with plain digits": (
        {"result": "error", "error": "balance 98765"},
        "Kraken says something that can't be quoted",
    ),
    "error with signs": (
        {"result": "error", "error": "invalidArgument: size"},
        "Kraken says something that can't be quoted",
    ),
    "error with a line break": (
        {"result": "error", "error": "Unavailable\n"},
        "Kraken says something that can't be quoted",
    ),
    "error that is no text": (
        {"result": "error", "error": {"balance": _BALANCE}},
        "Kraken says something that can't be quoted",
    ),
    "forbidden": (
        (
            403,
            {
                "result": "error",
                "serverTime": _SERVER_TEXT,
                "errors": [{"code": 95, "message": "Contract access forbidden"}],
            },
        ),
        "Kraken says 'Contract access forbidden'",
    ),
    "forbidden without a message": (
        (403, {"result": "error", "errors": [{"code": 95}]}),
        "Kraken says something that can't be quoted",
    ),
    "errors in an unknown form": (_ok(errors={"code": 95}), "something that can't be quoted"),
    "errors as words": (_ok(errors=["Unavailable"]), "something that can't be quoted"),
    "other result": ({"result": "partial", "serverTime": _SERVER_TEXT}, "result is not success"),
    "no result": ({"serverTime": _SERVER_TEXT, "balance": _BALANCE}, "result is not success"),
    "bad gateway": ((502, b"<html>98765</html>"), "the HTTP status is not OK"),
    "cancel-only": ((409, b""), "the HTTP status is not OK"),
    "no JSON": (b"<html>98765</html>", "the reply is empty or not a JSON object"),
    "half of a reply": (b'{"result":"success","balance":98765', "not a JSON object"),
    "no text": (b"\xff\xfe\xfd", "not a JSON object"),
    "list": ([_ok()], "not a JSON object"),
    "null": (None, "not a JSON object"),
    "too deep": (b"[" * 200_000, "not a JSON object"),
    "not a number": (_ok(balance=float("nan")), "not a JSON object"),
    "infinity": (_ok(balance=float("-inf")), "not a JSON object"),
    "too large a number": (b'{"balance":1e99999999999999999999}', "not a JSON object"),
    "no server time": ({"result": "success"}, "serverTime is missing or not a text"),
    "server time without a zone": (
        {"result": "success", "serverTime": "2026-01-05T08:30:15.500"},
        "serverTime is not a time with a zone",
    ),
    "strange server time": (
        {"result": "success", "serverTime": "yesterday"},
        "serverTime is not a time with a zone",
    ),
}


@pytest.mark.parametrize("fault", _BROKEN)
async def test_no_reading_survives_a_broken_reply(scene: _Scene, fault: str) -> None:
    """Whatever Kraken sends instead of a success, the reading fails with a harmless text.

    Given: Each request in turn gets an error, a page that is no JSON or an incomplete reply.
    When: The numbers that need this request are read.
    Then: The error names the request and the problem, but nothing else from the reply.
    """
    reply, problem = _BROKEN[fault]
    for path in _READERS:
        [good] = scene.kraken.replies[path]
        scene.reply(path, reply)

        assert problem in await _read_error(scene, path)
        scene.reply(path, good)


@pytest.mark.parametrize("path", _READERS)
@pytest.mark.parametrize("error", [ReadTimeout(), RequestsConnectionError("98765")])
async def test_no_reading_survives_a_lost_reply(scene: _Scene, path: str, error: Exception) -> None:
    """A lost reply is an error too.

    Given: A timeout or a broken connection on one of the requests.
    When: The numbers that need this request are read.
    Then: The error names the request and the kind of failure, and isn't chained to it.
    """
    scene.reply(path, error)

    assert await _read_error(scene, path) == (
        f"{path.partition('/')[0]}: no reply, {type(error).__name__}"
    )


async def test_reads_what_an_opening_order_has_to_know(scene: _Scene) -> None:
    """Three requests become one picture of the account.

    Given: Two open orders on the contract and one on another, an account and a last price.
    When: The account is read, while each request takes a second.
    Then: Only the orders of the contract count, and the time is that of the first request.
    """
    scene.kraken.on_request = lambda: scene.clock.advance(1)
    orders: list[JsonValue] = [
        {"symbol": symbol} for symbol in ("PF_ETHUSD", "PF_XBTUSD", "pf_ethusd")
    ]
    scene.reply("openorders", _ok(openOrders=orders))

    with _as_executor():
        account = await scene.venue.read_account(_ETH)

    assert account == KeeperAccount(
        read_at=_NOW,
        open_orders=2,
        equity_usd=Decimal("123.45"),
        last_price=Decimal("3000.5"),
        price_at=datetime(2026, 1, 5, 8, 29, 58, 125000, tzinfo=UTC),
    )
    assert scene.kraken.paths == ["openorders", "accounts", _TICKER]


@pytest.mark.parametrize("value", [0, -12.5])
async def test_an_empty_account_is_no_error(scene: _Scene, value: float) -> None:
    """An account without money is a normal state, and the rules decide what follows from it.

    Given: An account that is worth nothing, or less than nothing.
    When: It is read.
    Then: The reading has exactly that value.
    """
    scene.reply("accounts", _ok(accounts={"flex": {"portfolioValue": value}}))

    with _as_executor():
        account = await scene.venue.read_account(_ETH)

    assert account.equity_usd == Decimal(str(value))


@pytest.mark.parametrize(
    ("path", "fields", "problem"),
    [
        ("openorders", {"openOrders": None}, "openOrders is missing or not a list"),
        ("openorders", {"openOrders": [{}]}, "symbol is missing or not a text"),
        ("openorders", {"openOrders": ["PF_ETHUSD"]}, "openOrders has a row that is not"),
        ("accounts", {}, "accounts is missing or not an object"),
        ("accounts", {"accounts": {"cash": {}}}, "flex is missing or not an object"),
        ("accounts", {"accounts": {"flex": {}}}, "portfolioValue is missing or not a number"),
        (
            "accounts",
            {"accounts": {"flex": {"portfolioValue": str(_BALANCE)}}},
            "portfolioValue is missing or not a number",
        ),
        (_TICKER, {}, "ticker is missing or not an object"),
        (_TICKER, {"ticker": _ticker(symbol="PF_XBTUSD")}, "belongs to another contract"),
        (_TICKER, {"ticker": _ticker(symbol=None)}, "symbol is missing or not a text"),
        (_TICKER, {"ticker": _ticker(last=None)}, "last is missing or not a number"),
        (_TICKER, {"ticker": _ticker(last=0)}, "last is not above zero"),
        (_TICKER, {"ticker": _ticker(last=-3000.5)}, "last is not above zero"),
        (_TICKER, {"ticker": _ticker(lastTime=None)}, "lastTime is missing or not a text"),
        (_TICKER, {"ticker": _ticker(lastTime="2026-01-05")}, "lastTime is not a time with a"),
    ],
)
async def test_an_incomplete_account_is_an_error(
    scene: _Scene, path: str, fields: JsonObject, problem: str
) -> None:
    """Nothing is opened with a number that is missing or strange.

    Given: One field of the three replies is missing or makes no sense.
    When: The account is read.
    Then: The error names the request and the field.
    """
    scene.reply(path, _ok(**fields))

    assert problem in await _read_error(scene, path)


async def test_an_unknown_contract_can_not_be_read(scene: _Scene) -> None:
    """The names of the contracts are fixed.

    Given: A contract that the keeper doesn't trade, and the right one in small letters.
    When: Its position or the account is read.
    Then: Both readings fail before anything is asked.
    """
    for instrument in ("SOL-USD-PERP", _ETH.lower()):
        with pytest.raises(KeeperVenueError, match="openpositions: .* is not a contract"):
            await scene.venue.read_position(instrument)
        with pytest.raises(KeeperVenueError, match="openorders: .* is not a contract"):
            await scene.venue.read_account(instrument)
    assert scene.kraken.requests == []


def test_every_contract_of_the_rules_has_a_name() -> None:
    """The rules and the connection know the same contracts.

    Given: The contracts of the rules.
    When: Their names at Kraken are looked up.
    Then: Each one has the documented name.
    """
    assert module._SYMBOLS == {_BTC: "PF_XBTUSD", _ETH: "PF_ETHUSD"}
    assert module._SYMBOLS.keys() == KEEPER_CONTRACTS.keys()


async def test_reads_the_fills_of_our_orders(scene: _Scene) -> None:
    """Only rows with one of our IDs become records.

    Given: Fills of both orders, of somebody else and without any or with a strange ID.
    When: The fills of the two orders are read.
    Then: There is one record for each of our rows, with Kraken's time and without a fee.
    """
    names: list[JsonValue] = ["other", None, 7, ["x"], {}]
    strangers = [_fill(cliOrdId=name, size=None) for name in names]
    without_id = {name: value for name, value in _fill(side="?").items() if name != "cliOrdId"}
    closing = _fill(
        fill_id="fill-b",
        side="sell",
        cliOrdId=_CLOSE.client_order_id,
        size=0.018,
        price=2990.25,
        fillTime="2026-01-05T09:00:00+01:00",
    )
    scene.reply("fills", _ok(fills=[closing, *strangers, without_id, _fill()]))

    fills = await scene.venue.read_fills([_OPEN, _CLOSE])

    assert fills == (
        KeeperRecord(
            _CLOSE,
            "fill:fill-b",
            TradeSideEnum.SELL,
            Decimal("0.018"),
            datetime(2026, 1, 5, 8, 0, tzinfo=UTC),
            Decimal("2990.25"),
        ),
        KeeperRecord(
            _OPEN,
            "fill:fill-a",
            TradeSideEnum.BUY,
            Decimal("0.012"),
            datetime(2026, 1, 5, 8, 30, 16, 750000, tzinfo=UTC),
            Decimal("3000.5"),
        ),
    )
    assert all(fill.fee is None for fill in fills)


@pytest.mark.parametrize(
    ("fields", "problem"),
    [
        ({"fill_id": None}, "fill_id is missing or not a text"),
        ({"fill_id": ""}, "fill_id is missing or not a text"),
        ({"fill_id": "x" * (MAX_EVENT_LENGTH - 4)}, "fill_id is too long to be stored"),
        ({"symbol": "PF_XBTUSD"}, "a fill of our order belongs to another contract"),
        ({"symbol": None}, "symbol is missing or not a text"),
        ({"side": "long"}, "side is neither buy nor sell"),
        ({"side": None}, "side is missing or not a text"),
        ({"size": 0}, "size is not above zero"),
        ({"size": -0.012}, "size is not above zero"),
        ({"size": None}, "size is missing or not a number"),
        ({"price": 0}, "price is not above zero"),
        ({"price": None}, "price is missing or not a number"),
        ({"fillTime": None}, "fillTime is missing or not a text"),
        ({"fillTime": "2026-01-05T08:30:16"}, "fillTime is not a time with a zone"),
    ],
)
async def test_a_strange_fill_of_ours_is_an_error(
    scene: _Scene, fields: JsonObject, problem: str
) -> None:
    """A fill of ours that makes no sense is never skipped.

    Given: A row with our ID and one value that is missing, wrong or too long.
    When: The fills are read.
    Then: The error names the field.
    """
    scene.reply("fills", _ok(fills=[_fill(**fields)]))

    assert problem in await _read_error(scene, "fills")


async def test_the_longest_fill_id_still_fits(scene: _Scene) -> None:
    """The limit is that of the table.

    Given: A fill whose event is as long as the table allows.
    When: The fills are read.
    Then: It becomes a record.
    """
    fill_id = "x" * (MAX_EVENT_LENGTH - 5)
    scene.reply("fills", _ok(fills=[_fill(fill_id=fill_id)]))

    assert [fill.event for fill in await scene.venue.read_fills([_OPEN])] == [f"fill:{fill_id}"]


async def test_a_reply_without_fills_is_an_error(scene: _Scene) -> None:
    """A missing list is not the same as no fill.

    Given: A successful reply without the list of fills.
    When: The fills are read.
    Then: That is an error.
    """
    scene.reply("fills", _ok())

    assert "fills is missing or not a list" in await _read_error(scene, "fills")


def _signature(request: PreparedRequest) -> str:
    """Sign a request as Kraken's documentation describes it, without the library."""
    path = request.path_url.partition("?")[0].removeprefix("/derivatives")
    body, nonce = request.body or "", request.headers["Nonce"]
    assert isinstance(body, str) and isinstance(nonce, str)
    message = f"{body}{nonce}{path}"
    digest = hashlib.sha256(message.encode()).digest()
    signature = hmac.new(base64.b64decode(_SECRET), digest, hashlib.sha512).digest()
    return base64.b64encode(signature).decode()


async def test_readings_are_signed_like_orders(scene: _Scene) -> None:
    """Every private reading carries a signature that Kraken can verify.

    Given: A connection with a known secret.
    When: Position, account and fills are read.
    Then: Each signature fits its request, and the public price has none.
    """
    with _as_executor():
        await scene.venue.read_position(_ETH)
        await scene.venue.read_account(_ETH)
        await scene.venue.read_fills([_OPEN])

    *_, price, fills = scene.kraken.requests
    signed = [item for item in scene.kraken.requests if item is not price]
    assert len(signed) == 4 and fills in signed
    assert [item.headers["Authent"] for item in signed] == [_signature(item) for item in signed]
    assert "Authent" not in price.headers


async def test_an_opening_order_has_a_deadline(scene: _Scene) -> None:
    """The texts of an opening order are exactly these.

    Given: A clock with another zone that stands at a full second.
    When: An opening order is sent.
    Then: Kraken gets a signed market order that it has to refuse after ten seconds in UTC.
    """
    scene.clock.now = datetime(2026, 1, 5, 9, 30, 20, tzinfo=timezone(timedelta(hours=1)))

    await _send(scene, _sent())

    [request] = scene.kraken.requests
    assert request.method == "POST"
    assert request.url == "https://demo-futures.kraken.com/derivatives/api/v3/sendorder"
    assert request.headers["APIKey"] == _KEY
    assert request.headers["Authent"] == _signature(request)
    assert request.body == (
        "orderType=mkt&symbol=PF_ETHUSD&side=buy&size=0.018"
        f"&cliOrdId={_OPEN.client_order_id}"
        "&processBefore=2026-01-05T08%3A30%3A30.000000Z"
    )


async def test_opening_order_clamps_deadline_to_request_expiry(scene: _Scene) -> None:
    """Carry manual request expiry into ``processBefore`` and refuse sends past expiry.

    Given: A manual opening order whose request expires in three seconds, and another
        whose expiry has already passed.
    When: Both are sent through ``KrakenFuturesKeeperVenue.send``.
    Then: The first clamps ``processBefore`` to the three-second request expiry, and the
        second returns ``EXPIRED`` without invoking HTTP ``sendorder``.
    """
    scene.clock.now = _NOW
    early_expiry = _NOW + timedelta(seconds=3)
    with _as_executor():
        await scene.venue.send(_sent(), expires_at=early_expiry)
    [request] = scene.kraken.requests
    assert "processBefore=2026-01-05T08%3A30%3A18.250000Z" in str(request.body)

    scene.kraken.requests.clear()
    with _as_executor():
        dropped = await scene.venue.send(_sent(), expires_at=_NOW)
    assert scene.kraken.requests == []
    assert dropped.record is not None
    assert dropped.record.event == EXPIRED


async def test_a_closing_order_can_only_reduce(scene: _Scene) -> None:
    """The texts of a closing order are exactly these.

    Given: Two closing orders for the other contract, one larger than we may open and a tiny one.
    When: They are sent.
    Then: Both are reduce-only in small letters, without a deadline and without an exponent.
    """
    order = replace(_CLOSE, scope=replace(_SCOPE, instrument=_BTC))
    scene.reply("sendorder", _status("filled", _execution(0.001, 60000.5, reduce_only=True)))

    await _send(scene, _sent(order, "1E+1"))
    await _send(scene, _sent(order, "1E-7"))

    assert [request.body for request in scene.kraken.requests] == [
        f"orderType=mkt&symbol=PF_XBTUSD&side=sell&size={size}"
        f"&cliOrdId={order.client_order_id}&reduceOnly=true"
        for size in ("10", "0.0000001")
    ]


@pytest.mark.parametrize(
    ("record", "problem"),
    [
        (replace(_sent(), event=FINISHED), "only a sent record"),
        (_nothing(EXPIRED, ""), "only a sent record"),
        (_sent(replace(_OPEN, scope=replace(_SCOPE, mode="dry_run"))), "only a live order"),
        (_sent(replace(_CLOSE, scope=replace(_SCOPE, mode="dry_run"))), "only a live order"),
        (_sent(replace(_CLOSE, scope=replace(_SCOPE, instrument="X"))), "X is not a contract"),
        (_sent(size="0.031"), "larger than the contract allows"),
        (
            _sent(replace(_OPEN, scope=replace(_SCOPE, instrument=_BTC)), "0.0009"),
            "larger than the contract allows",
        ),
    ],
)
async def test_a_record_that_must_not_be_sent_is_a_mistake(
    scene: _Scene, record: KeeperRecord, problem: str
) -> None:
    """What the caller should never ask for doesn't leave.

    Given: A record that is no order, not live, for an unknown contract or too large.
    When: The caller wants to send it.
    Then: That raises, and Kraken gets nothing.
    """
    with pytest.raises(ValueError, match=problem):
        await _send(scene, record)
    assert scene.kraken.requests == []


@pytest.mark.parametrize("order", [_OPEN, _CLOSE])
@pytest.mark.parametrize("identity", [None, "public"])
async def test_an_order_without_a_private_identity_never_leaves(
    scene: _Scene, order: KeeperOrder, identity: Literal["public"] | None
) -> None:
    """Nobody has chosen a route for such an order, so it stays here.

    Given: A caller outside of every egress identity, or inside a public one.
    When: The caller wants to send an order.
    Then: That raises, and Kraken gets nothing.
    """
    scope = (
        nullcontext()
        if identity is None
        else egress_identity(
            exchange="kraken_futures", traffic_class=identity, owner="other", operation="keeper"
        )
    )
    with scope, pytest.raises(ValueError, match="inside a private egress identity"):
        await scene.venue.send(_sent(order))
    assert scene.kraken.requests == []


@pytest.mark.parametrize(("instrument", "size"), [(_ETH, "0.03"), (_BTC, "0.0008")])
async def test_the_largest_opening_order_may_leave(
    scene: _Scene, instrument: str, size: str
) -> None:
    """The maximum itself is allowed.

    Given: An opening order of exactly the largest size.
    When: It is sent.
    Then: It leaves.
    """
    await _send(scene, _sent(replace(_OPEN, scope=replace(_SCOPE, instrument=instrument)), size))

    assert scene.kraken.paths == ["sendorder"]


@pytest.mark.parametrize("word", ["placed", "partiallyFilled", "filled"])
@pytest.mark.parametrize("order", [_OPEN, _CLOSE])
async def test_executions_are_added_up(scene: _Scene, word: str, order: KeeperOrder) -> None:
    """An executed order has the sum of its executions and their average price.

    Given: Two executions of different size, and the rest of the order cancelled.
    When: Kraken replies with one of the three words for an order that it took.
    Then: The answer has the sum, the average weighted by size, and Kraken's word.
    """
    parts = [_execution(0.004, 3000, reduce_only=True), _execution(0.012, 3002, reduce_only=True)]
    rest: JsonObject = {"type": "CANCEL", "uid": "order-a", "order": {"filled": 0.016}}
    scene.reply("sendorder", _status(word, *parts, rest))
    scene.kraken.on_request = lambda: scene.clock.advance(2)

    answer = await _send(scene, _sent(order))

    assert answer == KeeperAnswer(
        KeeperRecord(
            order,
            ACCEPTED,
            _sent(order).side,
            Decimal("0.016"),
            _NOW + timedelta(seconds=2),
            Decimal("3001.5"),
            reason=word,
        )
    )


@pytest.mark.parametrize("confirmation", [False, "true", 1, None])
async def test_a_closing_order_that_was_not_reduce_only_is_a_problem(
    scene: _Scene, confirmation: JsonValue
) -> None:
    """Kraken has to confirm every execution of a closing order as reduce-only.

    Given: Two executions of a closing order, of which one isn't confirmed.
    When: The order is sent.
    Then: The execution counts, but the owner hears about it.
    """
    parts = [_execution(0.009, 3000.5, reduce_only=True), _execution(0.009, 3000.5, confirmation)]
    scene.reply("sendorder", _status("placed", *parts))

    answer = await _send(scene, _sent(_CLOSE))

    assert answer.problem == REDUCE_ONLY_IGNORED
    assert answer.record is not None
    assert (answer.record.event, answer.record.size) == (ACCEPTED, Decimal("0.018"))


async def test_a_closing_order_without_its_details_is_a_problem(scene: _Scene) -> None:
    """A missing confirmation is no confirmation.

    Given: The execution of a closing order without the order that it belongs to.
    When: The order is sent.
    Then: The execution counts, but the owner hears about it.
    """
    part = _execution(0.018, 3000.5, reduce_only=True) | {"orderPriorExecution": None}
    scene.reply("sendorder", _status("placed", part))

    answer = await _send(scene, _sent(_CLOSE))

    assert answer.problem == REDUCE_ONLY_IGNORED
    assert answer.record is not None


@pytest.mark.parametrize(
    ("details", "is_ours"),
    [
        ({"symbol": "PF_ETHUSD", "side": "buy"}, True),
        ({"symbol": "pf_ethusd"}, True),
        ({"symbol": "PF_XBTUSD", "side": "buy"}, False),
        ({"symbol": 7}, False),
        ({"symbol": "PF_ETHUSD", "side": "sell"}, False),
        ({"side": ["buy"]}, False),
    ],
)
async def test_an_execution_of_something_else_is_no_answer(
    scene: _Scene, details: JsonObject, is_ours: bool
) -> None:
    """Contract and side of every execution have to fit the order.

    Given: Two executions, of which the second one names a contract or a side.
    When: An opening order gets them as its answer.
    Then: They count only if nothing contradicts the order. Otherwise nobody knows.
    """
    named = _execution(0.009, 3000.5) | {"orderPriorExecution": details}
    scene.reply("sendorder", _status("filled", _execution(0.009, 3000.5), named))

    answer = await _send(scene, _sent())

    assert (answer.record is not None) is is_ours
    assert answer.problem == (None if is_ours else UNCLEAR_REPLY)


async def test_the_replies_in_the_documentation_are_understood(scene: _Scene) -> None:
    """Complete replies in the form that Kraken documents have the documented meaning.

    Given: The documented replies to an executed, a refused and a resting order.
    When: An opening order gets each of them.
    Then: It was executed, refused, and possibly executed.
    """
    order: JsonObject = {
        "orderId": "order-a",
        "cliOrdId": _OPEN.client_order_id,
        "type": "ioc",
        "symbol": "PF_ETHUSD",
        "side": "buy",
        "quantity": 0.018,
        "filled": 0,
        "limitPrice": 3030.5,
        "reduceOnly": False,
        "timestamp": _SERVER_TEXT,
        "lastUpdateTimestamp": _SERVER_TEXT,
    }
    executed = _execution(0.018, 3000.5) | {"orderPriorExecution": order}
    refused: JsonObject = {
        "type": "REJECT",
        "uid": "order-a",
        "reason": "IOC_WOULD_NOT_EXECUTE",
        "order": order,
    }
    placed: JsonObject = {"type": "PLACE", "order": order, "reducedQuantity": None}
    scene.reply(
        "sendorder",
        _status("placed", executed),
        _status("iocWouldNotExecute", refused),
        _status("placed", placed),
    )

    answers = [await _send(scene, _sent()) for _ in range(3)]

    events = [None if item.record is None else item.record.event for item in answers]
    assert events == [ACCEPTED, REFUSED, None]
    assert [item.problem for item in answers] == [None, None, UNCLEAR_REPLY]


@pytest.mark.parametrize(
    "reply",
    [
        _status("filled", _execution(0.018, 3000.5)),
        _status("marketSuspended"),
        _status("wouldNotReducePosition"),
        _status("clientOrderIdAlreadyExist"),
    ],
)
async def test_the_reply_to_another_order_is_no_answer(scene: _Scene, reply: JsonObject) -> None:
    """A mixed-up reply says nothing about our order.

    Given: A clear reply that names our order, and the same one with the name of another.
    When: The order is sent.
    Then: Only the first reply counts.
    """
    status = reply["sendStatus"]
    assert isinstance(status, dict)
    names = (_OPEN.client_order_id, _CLOSE.client_order_id, 7)
    scene.reply("sendorder", *(_ok(sendStatus=status | {"cliOrdId": name}) for name in names))

    ours, others, strange = [await _send(scene, _sent()) for _ in names]

    assert ours.problem != UNCLEAR_REPLY
    assert others == strange == KeeperAnswer(None, UNCLEAR_REPLY)


@pytest.mark.parametrize(
    "fields",
    [
        {"orderPriorExecution": {"cliOrdId": _CLOSE.client_order_id}},
        {"orderPriorExecution": {"orderId": "order-b"}},
        {"orderPriorExecution": {"cliOrdId": 7}},
        {"orderPriorExecution": {"orderId": ["order-a"]}},
        {"orderPriorExecution": "order-a"},
        {"orderPriorEdit": {"cliOrdId": _CLOSE.client_order_id}},
    ],
)
async def test_a_conflicting_execution_invalidates_the_whole_reply(
    scene: _Scene, fields: JsonObject
) -> None:
    """A matching outer ID cannot vouch for a contradictory execution.

    Given: Two fills and a contradiction in the second, with or without the outer client ID.
    When: Kraken returns both fills for the opening order.
    Then: Neither fill counts and the order remains uncertain.
    """
    reply = _status("filled", _execution(0.009, 3000), _execution(0.009, 3001) | fields)
    status = reply["sendStatus"]
    assert isinstance(status, dict)
    scene.reply("sendorder", reply, _ok(sendStatus=status | {"cliOrdId": _OPEN.client_order_id}))

    assert await _send(scene, _sent()) == KeeperAnswer(None, UNCLEAR_REPLY)
    assert await _send(scene, _sent()) == KeeperAnswer(None, UNCLEAR_REPLY)


@pytest.mark.parametrize(
    "fields",
    [
        {"order": {"cliOrdId": _OPEN.client_order_id}},
        {"order": {"orderId": "order-b"}},
        {"order": {"orderId": False}},
        {"uid": "order-b"},
        {"orderTrigger": {"uid": "order-a"}},
    ],
)
async def test_an_unrelated_ending_proves_neither_refusal_nor_partial_close(
    scene: _Scene, fields: JsonObject
) -> None:
    """The final event must refer to the same order as the status and any fills.

    Given: A refusal and a partial reduce-only fill with an unrelated final event.
    When: The keeper reads each reply for the closing order.
    Then: Neither a definite refusal nor a partial close is recorded.
    """
    rejection: JsonObject = {"type": "REJECT", **fields}
    cancellation: JsonObject = {"type": "CANCEL", **fields}
    fill = _execution(0.009, 3000, reduce_only=True)
    scene.reply(
        "sendorder",
        _status("iocWouldNotExecute", rejection),
        _status("partiallyFilled", fill, cancellation),
    )

    assert await _send(scene, _sent(_CLOSE)) == KeeperAnswer(None, UNCLEAR_REPLY)
    assert await _send(scene, _sent(_CLOSE)) == KeeperAnswer(None, UNCLEAR_REPLY)


async def test_venue_ids_must_agree_even_without_an_outer_order_id(scene: _Scene) -> None:
    """A sparse status can still name the order through its events.

    Given: A fill with a null client ID followed by a matching or conflicting cancel.
    When: Neither status names the venue order at the top level.
    Then: Only the consistent reply proves a partial fill.
    """
    fill: JsonObject = _execution(0.009, 3000) | {
        "orderPriorExecution": {"orderId": "order-a", "cliOrdId": None}
    }
    replies: list[JsonObject] = []
    for uid in ("order-a", "order-b"):
        events: list[JsonValue] = [fill, {"type": "CANCEL", "uid": uid}]
        replies.append(_ok(sendStatus={"status": "placed", "orderEvents": events}))
    scene.reply("sendorder", *replies)

    accepted = await _send(scene, _sent())

    assert accepted.record is not None
    assert (accepted.record.event, accepted.record.size) == (ACCEPTED, Decimal("0.009"))
    assert await _send(scene, _sent()) == KeeperAnswer(None, UNCLEAR_REPLY)


async def test_an_opening_order_needs_no_confirmation(scene: _Scene) -> None:
    """Only a closing order has to be reduce-only.

    Given: An opening order that was executed and isn't reduce-only.
    When: The answer is read.
    Then: There is no problem.
    """
    answer = await _send(scene, _sent())

    assert answer.problem is None
    assert answer.record is not None
    assert answer.record.event == ACCEPTED


_REFUSALS = (
    "iocWouldNotExecute",
    "insufficientAvailableFunds",
    "invalidDomainConfiguration",
    "invalidOrderType",
    "invalidPrice",
    "invalidSide",
    "invalidSize",
    "makerProtectionOrderLimitExceeded",
    "marketInactive",
    "marketIsCancelOnly",
    "marketSuspended",
    "tooManyOrders",
    "tooManySmallOrders",
)

_CERTAIN = {
    **dict.fromkeys(_REFUSALS, REFUSED),
    "wouldProcessAfterSpecifiedTime": EXPIRED,
    "wouldNotReducePosition": EMPTY,
}

_DOUBTFUL = (
    "selfFill",
    "outsidePriceCollar",
    "wouldCauseLiquidation",
    "maxPositionViolation",
    "wouldIncreasePriceDislocation",
    "fixedLeverageTooHigh",
    "clientOrderIdInvalid",
    "clientOrderIdTooBig",
    "clientOrderIdTooLong",
    "cancelled",
    "edited",
    "notFound",
    "postWouldExecute",
    "marketIsPostOnly",
    "orderForEditNotAStop",
    "orderForEditNotFound",
    "editAlreadyHeld",
    "cannotEditTriggerPriceOfTrailingStop",
    "cannotEditLimitPriceOfTrailingStop",
    "somethingNew",
    "Filled",
    "",
)


@pytest.mark.parametrize("order", [_OPEN, _CLOSE])
@pytest.mark.parametrize("word", _CERTAIN)
async def test_a_clear_refusal_is_an_answer(scene: _Scene, word: str, order: KeeperOrder) -> None:
    """A word that rules out every execution becomes a record of size zero.

    Given: Kraken refuses an order with such a word, with or without the matching event.
    When: The order is sent.
    Then: The answer has the event of that word, the word as its reason, and no problem.
    """
    rejected: JsonObject = {"type": "REJECT", "reason": "ANY", "order": {"filled": 0}}
    unnamed: JsonObject = {"type": "REJECT", "reason": "ANY", "order": None}
    scene.reply(
        "sendorder",
        _status(word),
        _status(word, rejected),
        _status(word, unnamed),
        _ok(sendStatus={"status": word, "orderEvents": None}),
        _ok(sendStatus={"status": word, "orderEvents": []}),
    )

    answers = [await _send(scene, _sent(order)) for _ in range(5)]

    assert answers == [KeeperAnswer(_nothing(_CERTAIN[word], word, order))] * 5


@pytest.mark.parametrize("word", _DOUBTFUL)
async def test_any_other_word_leaves_a_doubt(scene: _Scene, word: str, log: list[str]) -> None:
    """A word that doesn't rule out an execution is no answer.

    Given: Kraken uses a word that depends on the book, isn't explained or is new.
    When: An order is sent.
    Then: There is no record, so the order counts as possibly executed, and the log says why.
    """
    scene.reply("sendorder", _status(word))

    assert await _send(scene, _sent()) == KeeperAnswer(None, UNCLEAR_REPLY)
    assert f"'{word}'" in "".join(log) or not word


@pytest.mark.parametrize("events", [(), (_execution(0.018, 3000.5),)])
async def test_a_known_order_id_is_no_answer(scene: _Scene, events: tuple[JsonObject]) -> None:
    """An order with our ID may have been sent before.

    Given: Kraken already knows the ID.
    When: The order is sent.
    Then: There is no record, and the problem has its own code.
    """
    scene.reply("sendorder", _status("clientOrderIdAlreadyExist", *events))

    assert await _send(scene, _sent()) == KeeperAnswer(None, ID_IN_USE)


@pytest.mark.parametrize(
    "event",
    [
        _execution(0.001, 3000.5),
        {"type": "REJECT", "reason": "ANY", "order": {"filled": 0.001}},
        {"type": "CANCEL", "order": {"filled": 0.001}},
        {"type": "CANCEL", "order": {"filled": -0.001}},
        {"type": "CANCEL", "order": {"filled": "0"}},
        {"type": "CANCEL", "order": {"filled": False}},
        {"type": "CANCEL", "order": {"filled": True}},
        {"type": "REJECT", "reason": "REJECTED_AFTER_EXECUTION", "order": None},
        {"type": "PLACE", "order": {"filled": 0}},
        {"type": "SOMETHING_NEW"},
        {"order": {"filled": 0}},
        {"type": ["REJECT"]},
        "REJECT",
    ],
)
async def test_a_refusal_with_a_sign_of_an_execution_is_no_answer(
    scene: _Scene, event: JsonValue
) -> None:
    """The word alone isn't enough when the events tell another story.

    Given: Each refusal, with events that show an execution, a resting order or something new.
    When: The order is sent.
    Then: Nobody says that nothing was executed.
    """
    refusal: JsonObject = {"type": "REJECT", "reason": "ANY", "order": {"filled": 0}}
    for word in _CERTAIN:
        scene.reply("sendorder", _status(word, refusal, event))

        assert await _send(scene, _sent()) == KeeperAnswer(None, UNCLEAR_REPLY)


@pytest.mark.parametrize(
    "reply",
    [
        _status("placed"),
        _status("placed", {"type": "PLACE", "order": {"filled": 0}}),
        _status("filled", {"type": "CANCEL"}),
        _status("filled", _execution(0.018, 3000.5), _execution(0.001, 3000.5)),
        _status("filled", _execution(0.0181, 3000.5)),
        _status("filled", _execution(0, 3000.5)),
        _status("filled", _execution(0.018, 3000.5), _execution(-0.001, 3000.5)),
        _status("filled", _execution("0.018", 3000.5)),
        _status("filled", _execution(0.018, 0)),
        _status("filled", _execution(0.018, None)),
        _status("placed", _execution(0.009, 3000.5), {"type": "PLACE"}),
        _status("placed", _execution(0.009, 3000.5), {"type": "SOMETHING_NEW"}),
        _status("placed", _execution(0.009, 3000.5), {}),
        _status("placed", _execution(0.009, 3000.5), "EXECUTION"),
        _status(None, _execution(0.018, 3000.5)),
        _ok(sendStatus="filled"),
        _ok(),
        (
            b'{"result":"success","serverTime":"2026-01-05T08:30:15Z","sendStatus":{"status":'
            b'"filled","orderEvents":[{"type":"EXECUTION","amount":0.018,"price":1e999999999}]}}'
        ),
        *(
            {"result": "error", "serverTime": _SERVER_TEXT, "error": word}
            for word in ("Server Error", "Unavailable", "unknownError", "invalidArgument")
        ),
        *(reply for reply, _ in _BROKEN.values()),
    ],
)
async def test_an_unclear_reply_is_no_answer(scene: _Scene, reply: _Answer, log: list[str]) -> None:
    """Whatever Kraken says without a clear word, the order counts as possibly executed.

    Given: No execution, more than wanted, a strange number, an error or no JSON.
    When: An opening and a closing order are sent.
    Then: There is no record. The log names the request, but no number except the HTTP status.
    """
    scene.reply("sendorder", reply)

    assert await _send(scene, _sent()) == KeeperAnswer(None, UNCLEAR_REPLY)
    assert await _send(scene, _sent(_CLOSE)) == KeeperAnswer(None, UNCLEAR_REPLY)
    text = log[-1].partition(" - ")[2]
    status = reply[0] if isinstance(reply, tuple) else 200
    assert text.endswith(f"(HTTP status {status})\n")
    assert not any(character.isdigit() for character in text.rpartition("(")[0])


@pytest.mark.parametrize(
    "error",
    [ReadTimeout("98765"), ConnectTimeout(), RequestsConnectionError(), OSError(), KeyError()],
)
@pytest.mark.parametrize("order", [_OPEN, _CLOSE])
async def test_a_lost_reply_is_no_answer(
    scene: _Scene, error: Exception, order: KeeperOrder, log: list[str]
) -> None:
    """Without a reply nobody knows what became of the order.

    Given: A timeout, a failed connection or any other exception.
    When: An order is sent.
    Then: Nothing raises, there is no record, and the log has only the name of the exception.
    """
    scene.reply("sendorder", error)

    assert await _send(scene, _sent(order)) == KeeperAnswer(None, NO_REPLY)
    assert log[-1].endswith(f"sendorder: no reply, {type(error).__name__}\n")


async def _queue[ResultT](
    scene: _Scene, wish: Coroutine[None, None, ResultT]
) -> tuple[Task[KeeperPosition], Task[ResultT]]:
    """Let a request wait for its turn behind a reading that doesn't get its reply yet."""
    scene.kraken.held = "openpositions"
    reading = asyncio.create_task(scene.venue.read_position(_ETH))
    assert await asyncio.to_thread(scene.kraken.started.wait, 10)
    waiting = asyncio.create_task(wish)
    await asyncio.sleep(0.05)
    assert scene.kraken.paths == ["openpositions"]
    return reading, waiting


async def _send_after_waiting(scene: _Scene, record: KeeperRecord, seconds: float) -> KeeperAnswer:
    """Send an order while another request runs for so many seconds."""
    reading, sending = await _queue(scene, _send(scene, record))
    scene.clock.advance(seconds)
    scene.kraken.release.set()
    assert (await reading).read_at == _NOW
    return await sending


async def test_an_opening_order_that_waited_too_long_is_dropped(scene: _Scene) -> None:
    """An opening order doesn't leave later than twenty seconds after its decision.

    Given: Another request keeps the thread busy for 21 seconds.
    When: The turn of an opening order comes.
    Then: Kraken never sees it, and it counts as expired.
    """
    answer = await _send_after_waiting(scene, _sent(), 21)

    assert scene.kraken.paths == ["openpositions"]
    assert answer.problem is None
    assert answer.record is not None
    assert (answer.record.event, answer.record.size) == (EXPIRED, 0)
    assert answer.record.happened_at == _NOW + timedelta(seconds=21)
    assert "waited too long" in answer.record.reason
    assert answer.record.ends_at is None


async def test_an_opening_order_may_wait_for_twenty_seconds(scene: _Scene) -> None:
    """The deadline starts when the order leaves, not when it was decided.

    Given: Another request keeps the thread busy for exactly twenty seconds.
    When: The turn of an opening order comes.
    Then: It leaves, and Kraken has ten seconds from that moment.
    """
    answer = await _send_after_waiting(scene, _sent(), 20)

    assert answer.record is not None
    assert answer.record.event == ACCEPTED
    assert str(scene.kraken.requests[-1].body).endswith(
        "&processBefore=2026-01-05T08%3A30%3A45.250000Z"
    )


async def test_a_closing_order_leaves_at_any_age(scene: _Scene) -> None:
    """Late is better than never.

    Given: A closing order that waits 21 seconds for its turn, and one decided an hour ago.
    When: Their turn comes.
    Then: Both leave without a deadline.
    """
    scene.reply("sendorder", _status("filled", _execution(0.018, 3000.5, reduce_only=True)))

    answer = await _send_after_waiting(scene, _sent(_CLOSE), 21)
    scene.clock.advance(3600)
    late = await _send(scene, _sent(_CLOSE))

    assert scene.kraken.paths == ["openpositions", "sendorder", "sendorder"]
    assert all("processBefore" not in str(item.body) for item in scene.kraken.requests[1:])
    for item in (answer, late):
        assert item.record is not None
        assert item.record.event == ACCEPTED


async def test_the_time_of_a_reading_is_when_its_request_left(scene: _Scene) -> None:
    """A reading isn't as old as its place in the queue.

    Given: A reading that waits five seconds behind another one.
    When: Both are done.
    Then: Each has the time at which its own request left.
    """
    first, second = await _queue(scene, scene.venue.read_position(_ETH))
    scene.clock.advance(5)
    scene.kraken.release.set()

    assert (await first).read_at == _NOW
    assert (await second).read_at == _NOW + timedelta(seconds=5)


@dataclass
class _VpnRoute:
    """A VPN route that the router can reserve."""

    proxy_url: str = "socks5h://vpn.invalid:1080"
    events: list[str] = field(default_factory=list)

    def quarantine(self, _: float, *, reason: str) -> None:
        """Note that the route is blamed."""
        self.events.append(reason)

    def release(self) -> None:
        """Note that the route is given back."""
        self.events.append("released")


@pytest.fixture
def vpn(monkeypatch: pytest.MonkeyPatch) -> _VpnRoute:
    """Offer one VPN route to the executor."""
    route = _VpnRoute()
    monkeypatch.setattr(routing, "reserve_executor_vpn", lambda *_: route)
    return route


def _as_vpn_executor() -> AbstractContextManager[None]:
    """Enter the identity of an executor that prefers the VPN."""
    return executor_egress_scope(exchange="kraken_futures", operation="keeper", prefer_vpn=True)


async def test_a_second_route_gets_a_fresh_clock(scene: _Scene, vpn: _VpnRoute) -> None:
    """When the VPN fails before anything was sent, the direct try starts over.

    Given: An executor whose VPN needs six seconds to fail with each request.
    When: It reads the position and sends an opening order.
    Then: The time of the reading and the deadline of the order are those of the second try.
    """
    scene.kraken.on_request = lambda: scene.clock.advance(6)
    scene.reply("openpositions", ConnectTimeout(), _ok(openPositions=[]))
    scene.reply("sendorder", ConnectTimeout(), _status("filled", _execution(0.018, 3000.5)))

    with _as_vpn_executor():
        position = await scene.venue.read_position(_ETH)
        scene.clock.now = _NOW
        answer = await scene.venue.send(_sent())

    assert position.read_at == _NOW + timedelta(seconds=6)
    assert answer.record is not None
    assert answer.record.event == ACCEPTED
    assert [str(item.body).rpartition("=")[2] for item in scene.kraken.requests[2:]] == [
        "2026-01-05T08%3A30%3A25.250000Z",
        "2026-01-05T08%3A30%3A31.250000Z",
    ]
    assert (
        scene.kraken.proxies
        == [
            {"http": vpn.proxy_url, "https": vpn.proxy_url},
            {},
        ]
        * 2
    )


async def test_a_running_closing_order_may_leave_after_the_limit(
    scene: _Scene, vpn: _VpnRoute, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The limit ends the waiting, not a request that is already running.

    Given: A closing order that is running on a VPN route when the time is over.
    When: The VPN fails afterwards, before anything was sent.
    Then: The order still leaves on the direct route. The answer promised nothing else.
    """
    scene.reply("sendorder", ConnectTimeout(), _status("filled", _execution(0.018, 3000.5)))
    monkeypatch.setattr(module, "_TIME_LIMIT", timedelta(seconds=0.2))
    scene.kraken.held = "sendorder"

    with _as_vpn_executor():
        answer = await scene.venue.send(_sent(_CLOSE))
    assert scene.kraken.paths == ["sendorder"]
    scene.kraken.release.set()
    old = scene.kraken.threads[0]
    await asyncio.to_thread(old.join, 10)

    assert not old.is_alive()
    assert answer == KeeperAnswer(None, NO_REPLY)
    assert scene.kraken.paths == ["sendorder", "sendorder"]
    assert vpn.events[-1] == "released"


async def test_an_old_order_and_the_next_request_keep_their_own_routes(
    scene: _Scene, vpn: _VpnRoute, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A request that still runs can change only the route of its own client.

    Given: A closing order that hangs on a VPN route until its time is over.
    When: The next request leaves on the VPN, and the old order fails there while Kraken
        still has the new request.
    Then: The old order goes on without a proxy. The new request keeps the one it left with.
    """
    scene.reply("sendorder", ConnectTimeout(), _status("filled", _execution(0.018, 3000.5)))
    seen: list[object] = []

    def let_the_old_order_go() -> None:
        """Wait inside the new request until the old order has left."""
        old = scene.kraken.threads[0]
        if threading.current_thread() is not old:
            scene.kraken.release.set()
            old.join(10)
            session = getattr(scene.venue._client, "_FuturesClient__session")
            seen.append(dict(session.proxies))

    scene.kraken.on_request = let_the_old_order_go
    scene.kraken.held = "sendorder"
    with _as_vpn_executor():
        with monkeypatch.context() as patch:
            patch.setattr(module, "_TIME_LIMIT", timedelta(seconds=0.2))
            answer = await scene.venue.send(_sent(_CLOSE))
        await scene.venue.read_fills([_CLOSE])

    on_vpn = {"http": vpn.proxy_url, "https": vpn.proxy_url}
    assert answer == KeeperAnswer(None, NO_REPLY)
    assert scene.kraken.paths == ["sendorder", "fills", "sendorder"]
    assert scene.kraken.proxies == [on_vpn, on_vpn, {}]
    assert seen == [on_vpn]


async def test_a_second_try_can_come_too_late(scene: _Scene, vpn: _VpnRoute) -> None:
    """The time is checked for every try.

    Given: A VPN that needs 21 seconds to fail before anything was sent.
    When: An opening and a closing order are sent.
    Then: Only the closing one is tried again. The opening one counts as possibly executed,
        because its first try only seems to have failed before anything was sent.
    """
    scene.kraken.on_request = lambda: scene.clock.advance(21)
    scene.reply("sendorder", ConnectTimeout())

    with _as_vpn_executor():
        opening = await scene.venue.send(_sent())
        assert scene.kraken.paths == ["sendorder"]
        closing = await scene.venue.send(_sent(_CLOSE))

    assert opening == closing == KeeperAnswer(None, NO_REPLY)
    assert scene.kraken.paths == ["sendorder"] * 3
    assert "released" in vpn.events


async def test_an_order_that_may_have_left_is_not_sent_again(scene: _Scene, vpn: _VpnRoute) -> None:
    """Only an error from before the sending allows a second try.

    Given: A VPN on which the reply gets lost.
    When: A closing order is sent.
    Then: Kraken gets it once, and nobody claims to know what became of it.
    """
    scene.reply("sendorder", ReadTimeout(), _status("filled", _execution(0.018, 3000.5)))

    with _as_vpn_executor():
        answer = await scene.venue.send(_sent(_CLOSE))

    assert answer == KeeperAnswer(None, NO_REPLY)
    assert scene.kraken.paths == ["sendorder"]
    assert vpn.events == ["released"]


async def test_every_request_is_routed_with_its_kind(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The router decides about VPN and second tries, so it has to know what a request is.

    Given: A router that notes what it is asked for.
    When: Everything is read and one order is sent.
    Then: Every request went through it, with the right kind, our client and one lock.
    """
    calls: list[tuple[object, ...]] = []
    seen: list[dict[str, object]] = []
    route = module.route_kraken_rest_sync_call

    def note(**call: object) -> object:
        """Note the call and pass it on."""
        calls.append((call["exchange"], call["operation"], call["kind"]))
        seen.append(call)
        before = len(scene.kraken.requests)
        result: object = route(**call)
        assert len(scene.kraken.requests) == before + 1
        return result

    monkeypatch.setattr(module, "route_kraken_rest_sync_call", note)
    with _as_executor():
        await scene.venue.read_position(_ETH)
        await scene.venue.read_account(_ETH)
        await scene.venue.read_fills([_OPEN])
        await scene.venue.send(_sent())

    assert calls == [
        ("kraken_futures", "openpositions", "private_idempotent_read"),
        ("kraken_futures", "openorders", "private_idempotent_read"),
        ("kraken_futures", "accounts", "private_idempotent_read"),
        ("kraken_futures", "tickers", "public_read"),
        ("kraken_futures", "fills", "private_idempotent_read"),
        ("kraken_futures", "sendorder", "private_mutation"),
    ]
    assert len(scene.kraken.requests) == len(calls)
    assert {id(call["proxy_lock"]) for call in seen} == {id(scene.venue._lock)}
    assert all(
        call["target"] == routing.futures_sdk_proxy_target(scene.venue._client) for call in seen
    )
    signed = ["Authent" in request.headers for request in scene.kraken.requests]
    assert signed == [True, True, True, False, True, True]


async def test_the_identity_of_the_caller_reaches_the_thread(scene: _Scene) -> None:
    """The egress identity is a context variable, which a thread doesn't inherit by itself.

    Given: A caller inside the private identity of its executor, and one without any.
    When: Both read the position.
    Then: The first request runs under that identity, always in the same thread of the venue.
    """
    with _as_executor():
        await scene.venue.read_position(_ETH)
    await scene.venue.read_position(_ETH)

    assert scene.kraken.identities == [
        EgressIdentity("kraken_futures", "private", "executor", "keeper"),
        EgressIdentity("kraken_futures", "private", "kraken_rest", "openpositions"),
    ]
    first, second = scene.kraken.threads
    assert first is second
    assert first is not threading.current_thread()


async def test_a_cancelled_order_does_not_leave_later(scene: _Scene) -> None:
    """A cancellation reaches the caller, and takes a waiting order with it.

    Given: An order that waits for its turn.
    When: The caller is cancelled before the turn comes.
    Then: The cancellation passes through, and Kraken never sees the order.
    """
    reading, sending = await _queue(scene, _send(scene, _sent(_CLOSE)))

    sending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await sending
    scene.kraken.release.set()
    await reading
    await scene.venue.read_fills([_CLOSE])

    assert scene.kraken.paths == ["openpositions", "fills"]


async def _reach_kraken[ResultT](
    scene: _Scene, path: str, wish: Coroutine[None, None, ResultT]
) -> Task[ResultT]:
    """Start a request that gets no reply, and hold the event loop until Kraken has it.

    No time runs out while the loop stands still, so the request has always left before.
    """
    scene.kraken.held = path
    task = asyncio.create_task(wish)
    await asyncio.sleep(0)
    assert scene.kraken.started.wait(10)
    return task


async def test_a_reading_that_never_comes_back_is_an_error(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Nobody waits for a reply without a limit.

    Given: Kraken has a request and never replies.
    When: The time is over.
    Then: The reading fails like any other one without a reply.
    """
    monkeypatch.setattr(module, "_TIME_LIMIT", timedelta(0))
    reading = await _reach_kraken(scene, "openpositions", scene.venue.read_position(_ETH))

    async with asyncio.timeout(5):
        with pytest.raises(KeeperVenueError) as caught:
            await reading

    assert str(caught.value) == "openpositions: no reply, TimeoutError"
    assert caught.value.__cause__ is None
    assert caught.value.__context__ is None


@pytest.mark.parametrize("is_cancelled", [False, True], ids=["late", "cancelled"])
async def test_a_hanging_request_does_not_hold_up_the_next_one(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, is_cancelled: bool
) -> None:
    """Close the other positions although one request never ends.

    Given: Kraken has a request and never replies.
    When: Its time is over or its caller stops waiting, and a closing order comes next.
    Then: The order leaves at once, with a client and a thread of its own. The third request
        uses these again.
    """
    with monkeypatch.context() as patch:
        patch.setattr(
            module, "_TIME_LIMIT", timedelta(seconds=40) if is_cancelled else timedelta(0)
        )
        reading = await _reach_kraken(scene, "openpositions", scene.venue.read_position(_ETH))
        first = scene.venue._client
        if is_cancelled:
            reading.cancel()
        async with asyncio.timeout(5):
            with pytest.raises(asyncio.CancelledError if is_cancelled else KeeperVenueError):
                await reading
    async with asyncio.timeout(5):
        answer = await _send(scene, _sent(_CLOSE))
        await scene.venue.read_fills([_CLOSE])

    assert answer.record is not None
    assert scene.kraken.paths == ["openpositions", "sendorder", "fills"]
    old, new, last = scene.kraken.threads
    assert old is not new
    assert new is last
    assert scene.venue._client is not first


@pytest.mark.parametrize("order", [_OPEN, _CLOSE])
async def test_an_order_that_never_comes_back_is_no_answer(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, order: KeeperOrder
) -> None:
    """An order without a reply counts as possibly executed, however long Kraken takes.

    Given: Kraken has an order and never replies.
    When: The time is over.
    Then: Nothing raises, and there is no record.
    """
    monkeypatch.setattr(module, "_TIME_LIMIT", timedelta(0))
    sending = await _reach_kraken(scene, "sendorder", _send(scene, _sent(order)))

    async with asyncio.timeout(5):
        assert await sending == KeeperAnswer(None, NO_REPLY)
    assert scene.kraken.paths == ["sendorder"]


@pytest.mark.parametrize("order", [_OPEN, _CLOSE])
async def test_an_order_whose_time_is_over_never_leaves(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, order: KeeperOrder
) -> None:
    """No order leaves after the keeper has given it up.

    Given: An order that waits for its turn until its time is over.
    When: The thread is free again and makes the next request.
    Then: Kraken never sees the order.
    """
    reading = await _reach_kraken(scene, "openpositions", scene.venue.read_position(_ETH))
    with monkeypatch.context() as patch:
        patch.setattr(module, "_TIME_LIMIT", timedelta(0))
        async with asyncio.timeout(5):
            assert await _send(scene, _sent(order)) == KeeperAnswer(None, NO_REPLY)

    scene.kraken.release.set()
    assert (await reading).size == 0
    await scene.venue.read_fills([order])

    assert scene.kraken.paths == ["openpositions", "fills"]


@pytest.mark.parametrize("limit", [module._TIME_LIMIT, timedelta(0)])
async def test_the_time_limit_does_not_swallow_a_cancellation(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch, limit: timedelta
) -> None:
    """A cancelled caller stops, also when the time is over at the same moment.

    Given: Kraken has a closing order and hasn't replied. There is time left, or there is none.
    When: The caller is cancelled.
    Then: The cancellation passes through and doesn't become an answer.
    """
    monkeypatch.setattr(module, "_TIME_LIMIT", limit)
    sending = await _reach_kraken(scene, "sendorder", _send(scene, _sent(_CLOSE)))

    sending.cancel()

    async with asyncio.timeout(5):
        with pytest.raises(asyncio.CancelledError):
            await sending
    assert sending.cancelled()


def test_the_time_limit_fits_the_library_and_the_rules(scene: _Scene) -> None:
    """The limit cuts off no usual request, and it is over before the rules move on.

    Given: The library's own limit for each step of a request.
    When: A request needs a second route, so it takes two connections and a reply.
    Then: It has more time than that, but less than an order gets to settle.
    """
    steps = 3 * timedelta(seconds=scene.venue._client.TIMEOUT)

    assert steps < module._TIME_LIMIT < SETTLE_TIME


async def test_closing_gives_the_thread_back(scene: _Scene) -> None:
    """After closing, the thread ends as soon as it has nothing left to do.

    Given: A running request and a closing order that waits for its turn.
    When: The venue is closed twice.
    Then: The order still leaves, the thread ends, and later calls get no reply.
    """
    scene.reply("sendorder", _status("filled", _execution(0.018, 3000.5, reduce_only=True)))
    reading, sending = await _queue(scene, _send(scene, _sent(_CLOSE)))

    scene.venue.close()
    scene.venue.close()
    scene.kraken.release.set()

    await reading
    answer = await sending
    assert answer.record is not None
    assert answer.record.event == ACCEPTED
    thread = scene.kraken.threads[0]
    await asyncio.to_thread(thread.join, 10)
    assert not thread.is_alive()
    assert await _send(scene, _sent(_CLOSE)) == KeeperAnswer(None, NO_REPLY)
    assert await _read_error(scene, "openpositions") == "openpositions: no reply, RuntimeError"
    assert scene.kraken.paths == ["openpositions", "sendorder"]


async def test_a_hanging_request_does_not_open_a_closed_venue(scene: _Scene) -> None:
    """A closed venue stays closed, also when its last request never ends.

    Given: A request that Kraken doesn't answer.
    When: The venue is closed, and then the caller stops waiting.
    Then: There is no new client, and a closing order gets no reply and never leaves.
    """
    reading = await _reach_kraken(scene, "openpositions", scene.venue.read_position(_ETH))
    client = scene.venue._client

    scene.venue.close()
    reading.cancel()
    with pytest.raises(asyncio.CancelledError):
        await reading

    assert scene.venue._client is client
    assert await _send(scene, _sent(_CLOSE)) == KeeperAnswer(None, NO_REPLY)
    assert scene.kraken.paths == ["openpositions"]


async def test_nothing_private_is_logged(
    scene: _Scene, log: list[str], capsys: pytest.CaptureFixture[str]
) -> None:
    """Key, secret and balances stay out of the log.

    Given: Replies with a balance, both good and broken.
    When: Everything is read and orders are sent.
    Then: Neither the log nor the console has the key, the secret or the balance.
    """
    scene.reply("sendorder", _status("placed", {"balance": _BALANCE}), ReadTimeout(str(_BALANCE)))
    scene.reply("accounts", _ok(accounts={"flex": {"portfolioValue": _BALANCE}}))
    with _as_executor():
        account = await scene.venue.read_account(_ETH)
    await _send(scene, _sent())
    await _send(scene, _sent())

    printed = capsys.readouterr()
    text = "".join([*log, printed.out, printed.err, repr(scene.venue)])
    assert account.equity_usd == Decimal(str(_BALANCE))
    assert len(log) == 2
    assert not any(secret in text for secret in (_KEY, _SECRET, str(_BALANCE)))


async def test_the_real_system_and_the_real_clock_are_the_default() -> None:
    """A venue without further arguments talks to the real Kraken at the real time.

    Given: Only a key and its secret.
    When: The venue is made.
    Then: It has the address of the real system and a clock with a zone. Nothing is sent.
    """
    venue = KrakenFuturesKeeperVenue(_KEY, _SECRET)
    before = datetime.now(UTC)

    assert venue._client.url == "https://futures.kraken.com"
    assert before <= venue._clock() <= datetime.now(UTC)
    venue.close()


async def test_read_account_uid_verifies_echoed_key_and_fails_closed(
    scene: _Scene, log: list[str]
) -> None:
    """Verify loaded signing key identity directly with Kraken without logging secrets.

    Given: Kraken ``/api/auth/v1/api-keys/v3/check`` replies covering a matching key, a
        mismatched echoed key, HTTP 500, non-object JSON, missing/invalid UUID, and timeout.
    When: ``KrakenFuturesKeeperVenue.read_account_uid`` runs.
    Then: Only the matching key returns the canonical account UUID, every other shape raises
        ``KeeperVenueError``, and the signing key never appears in logs.
    """
    uid = "01975a8b-3c7d-7000-8000-bbbbbbbbbbbb"
    path = "/api/auth/v1/api-keys/v3/check"
    scene.reply(path, {"apiKey": _KEY, "accountUid": uid.upper()})
    with _as_executor():
        assert await scene.venue.read_account_uid() == uid

    for bad_reply in (
        {"apiKey": "other-key", "accountUid": uid},
        (500, {"apiKey": _KEY, "accountUid": uid}),
        b"[]",
        {"apiKey": _KEY},
        {"apiKey": _KEY, "accountUid": "not-a-uuid"},
        ReadTimeout("timeout"),
    ):
        scene.reply(path, bad_reply)
        with _as_executor(), pytest.raises(KeeperVenueError):
            await scene.venue.read_account_uid()

    assert _KEY not in "".join(log)


async def test_closing_order_with_expires_at_and_reconcile_closings(scene: _Scene) -> None:
    """Attach venue-enforced expiry to live closes and reconcile unanswered closings safely.

    Given: A closing order sent with ``expires_at``, plus unanswered closing orders queried
        against ``fills`` and ``orders/status`` across terminal zero-fill, pre-deadline
        absence, post-deadline absence with complete vs truncated fill history, matching
        fills, working status, and transport errors.
    When: ``send(..., expires_at=...)`` and ``reconcile_closings(...)`` run.
    Then: Live closes send both ``reduceOnly=true`` and ``processBefore`` (or expire before
        send if already past ``expires_at``), ``orders/status`` runs before ``fills``, and
        ``reconcile_closings`` maps ``wouldNotReducePosition`` to ``EMPTY``, ``cancelled``
        to ``REFUSED``, and post-deadline absence to ``EXPIRED``.
    """
    scene.reply("sendorder", _status("filled", _execution(0.018, 3000.5, reduce_only=True)))
    deadline = _NOW + CLOSE_DEADLINE
    with _as_executor():
        sent_ok = await scene.venue.send(_sent(_CLOSE), expires_at=deadline)
    assert sent_ok.record is not None and sent_ok.record.event == ACCEPTED
    body = str(scene.kraken.requests[-1].body)
    assert "reduceOnly=true" in body and "processBefore=2026-01-05T08%3A32%3A15.250000Z" in body

    scene.kraken.requests.clear()
    with _as_executor():
        expired = await scene.venue.send(_sent(_CLOSE), expires_at=_NOW)
    assert expired.record is not None and expired.record.event == EXPIRED
    assert not scene.kraken.requests

    sent_close = replace(_sent(_CLOSE), reason=with_close_deadline("close", deadline))
    cid = sent_close.order.client_order_id
    with _as_executor():
        assert await scene.venue.reconcile_closings(()) == ()

    for status_word, expected_event in (
        ("wouldNotReducePosition", EMPTY),
        ("cancelled", REFUSED),
        ("expired", EXPIRED),
    ):
        scene.reply(
            "orders/status",
            _ok(
                orders=[
                    {
                        "status": status_word,
                        "order": {"cliOrdId": cid, "symbol": "PF_ETHUSD", "filled": 0},
                    }
                ]
            ),
        )
        with _as_executor():
            [term] = await scene.venue.reconcile_closings([sent_close])
        assert (term.order, term.event, term.size, term.reason) == (
            _CLOSE,
            expected_event,
            Decimal(0),
            status_word,
        )

    after_deadline = (deadline + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    scene.kraken.requests.clear()
    scene.reply(
        "orders/status",
        {"result": "success", "serverTime": after_deadline, "orders": [{"status": "notFound"}]},
    )
    scene.reply("fills", {"result": "success", "serverTime": after_deadline, "fills": []})
    with _as_executor():
        [absent] = await scene.venue.reconcile_closings([sent_close])
    assert (absent.order, absent.event, absent.reason) == (
        _CLOSE,
        EXPIRED,
        "not_found_after_deadline",
    )
    assert scene.kraken.paths == ["orders/status", "fills"]

    scene.reply(
        "fills",
        {
            "result": "success",
            "serverTime": after_deadline,
            "fills": [_fill(fill_id="close-fill", cliOrdId=cid, side="sell", size=0.018)],
        },
    )
    with _as_executor():
        [filled] = await scene.venue.reconcile_closings([sent_close])
    assert filled.event == "fill:close-fill"


async def test_reconcile_closings_enforces_persisted_deadline_and_paginates_fills(
    scene: _Scene,
) -> None:
    """Keep master-era and pre-deadline closes unsettled and paginate older fill history.

    Given: A master-era closing record without ``processBefore``, a closing record with a
        persisted deadline facing a pre-deadline ``fills`` snapshot, and >100 newer fills
        followed by a second historical ``lastFillTime`` page.
    When: ``reconcile_closings`` runs against each sequence of replies.
    Then: Master-era and pre-deadline ``fills`` snapshots stay unsettled, historical
        pagination recovers an older fill or proves absence past ``sent_at``, and a failed
        or stagnant historical page fails closed.
    """
    deadline = _NOW + CLOSE_DEADLINE
    after_deadline = (deadline + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    master_era = _sent(_CLOSE)
    bounded = replace(master_era, reason=with_close_deadline("close", deadline))
    cid = bounded.order.client_order_id

    scene.reply(
        "orders/status",
        {"result": "success", "serverTime": after_deadline, "orders": [{"status": "notFound"}]},
    )
    scene.reply("fills", {"result": "success", "serverTime": after_deadline, "fills": []})
    with _as_executor():
        assert await scene.venue.reconcile_closings([master_era]) == ()

    scene.reply("fills", _ok(fills=[]))
    with _as_executor():
        assert await scene.venue.reconcile_closings([bounded]) == ()

    page_one: list[JsonValue] = [
        _fill(
            fill_id=f"p1-{idx}",
            cliOrdId=f"other-1-{idx}",
            fillTime="2026-01-05T08:31:00.000Z",
        )
        for idx in range(100)
    ]
    page_two_with_fill: list[JsonValue] = [
        _fill(
            fill_id="p1-99",
            cliOrdId="other-1-99",
            fillTime="2026-01-05T08:31:00.000Z",
        ),
        _fill(
            fill_id="older-close-fill",
            cliOrdId=cid,
            side="sell",
            size=0.018,
            fillTime="2026-01-05T08:30:20.000Z",
        ),
    ]
    scene.reply(
        "fills",
        {"result": "success", "serverTime": after_deadline, "fills": page_one},
        {"result": "success", "serverTime": after_deadline, "fills": page_two_with_fill},
    )
    scene.kraken.requests.clear()
    with _as_executor():
        [recovered] = await scene.venue.reconcile_closings([bounded])
    assert recovered.event == "fill:older-close-fill"
    assert "lastFillTime=2026-01-05T08%3A31%3A00.000Z" in (scene.kraken.requests[-1].url or "")

    scene.reply(
        "fills",
        {"result": "success", "serverTime": after_deadline, "fills": page_one},
        {
            "result": "success",
            "serverTime": after_deadline,
            "fills": [
                _fill(
                    fill_id=f"p2-{idx}",
                    cliOrdId=f"other-2-{idx}",
                    fillTime="2026-01-05T08:20:00.000Z",
                )
                for idx in range(100)
            ],
        },
    )
    with _as_executor():
        [expired_after_pages] = await scene.venue.reconcile_closings([bounded])
    assert expired_after_pages.event == EXPIRED

    scene.reply(
        "fills",
        {"result": "success", "serverTime": after_deadline, "fills": page_one},
        {"result": "success", "serverTime": after_deadline, "fills": page_one},
    )
    with _as_executor():
        assert await scene.venue.reconcile_closings([bounded]) == ()

    scene.reply(
        "fills",
        {"result": "success", "serverTime": after_deadline, "fills": page_one},
        {"result": "error", "error": "unavailable"},
    )
    with _as_executor():
        assert await scene.venue.reconcile_closings([bounded]) == ()


async def test_reconcile_closings_stops_at_page_cap_and_handles_page_transport_failure(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail closed when historical fill pagination hits the page cap or a transport error.

    Given: An unanswered closing order with a persisted deadline and either an endless
        stream of newer full fills pages or a transport exception on page two.
    When: ``reconcile_closings`` runs with ``_MAX_FILL_HISTORY_PAGES`` capped at 2.
    Then: Neither path records ``EXPIRED`` when history did not reach ``sent_at``.
    """
    deadline = _NOW + CLOSE_DEADLINE
    after_deadline = (deadline + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    bounded = replace(_sent(_CLOSE), reason=with_close_deadline("close", deadline))
    scene.reply(
        "orders/status",
        {"result": "success", "serverTime": after_deadline, "orders": [{"status": "notFound"}]},
    )
    monkeypatch.setattr(module, "_MAX_FILL_HISTORY_PAGES", 2)
    page_1: JsonObject = {
        "result": "success",
        "serverTime": after_deadline,
        "fills": [
            _fill(fill_id=None, cliOrdId="x", fillTime="2026-01-05T08:31:49.000Z"),
            *(
                _fill(fill_id=f"c-1-{idx}", cliOrdId="x", fillTime="2026-01-05T08:31:49.000Z")
                for idx in range(99)
            ),
        ],
    }
    page_2: JsonObject = {
        "result": "success",
        "serverTime": after_deadline,
        "fills": [
            _fill(fill_id=f"c-2-{idx}", cliOrdId="x", fillTime="2026-01-05T08:31:48.000Z")
            for idx in range(100)
        ],
    }
    scene.reply("fills", page_1, page_2)
    with _as_executor():
        assert await scene.venue.reconcile_closings([bounded]) == ()

    scene.reply("fills", page_1, RequestsConnectionError("page two failed"))
    with _as_executor():
        assert await scene.venue.reconcile_closings([bounded]) == ()


async def test_reconcile_closings_fails_closed_on_ambiguous_replies(scene: _Scene) -> None:
    """Keep unanswered closing orders unsettled on ambiguous, incomplete, or errored replies.

    Given: An unanswered closing order facing malformed fill timestamps, non-terminal or
        partially-filled order statuses, mismatched IDs or symbols, populated not-found
        entries, and transport errors.
    When: ``reconcile_closings`` inspects each reply.
    Then: Every ambiguous reply returns no settled outcome.
    """
    sent_close = replace(_sent(_CLOSE), reason=with_close_deadline("close", _NOW + CLOSE_DEADLINE))
    cid = sent_close.order.client_order_id
    after_deadline = (_NOW + CLOSE_DEADLINE + timedelta(seconds=1)).strftime(
        "%Y-%m-%dT%H:%M:%S.%fZ"
    )
    malformed_fills: list[JsonValue] = [
        *[
            _fill(
                fill_id=f"other-{idx}",
                cliOrdId=f"other-cid-{idx}",
                fillTime="2026-01-05T08:31:00.000Z",
            )
            for idx in range(99)
        ],
        _fill(fill_id="bad-99", cliOrdId="bad-cid", fillTime="not-a-timestamp"),
    ]
    scene.reply(
        "fills", {"result": "success", "serverTime": after_deadline, "fills": malformed_fills}
    )
    scene.reply("orders/status", {"result": "success", "serverTime": after_deadline, "orders": []})
    with _as_executor():
        assert await scene.venue.reconcile_closings([sent_close]) == ()

    non_str_fills: list[JsonValue] = [
        *malformed_fills[:-1],
        _fill(fill_id="none-99", cliOrdId="bad-cid", fillTime=None),
    ]
    scene.reply(
        "fills", {"result": "success", "serverTime": after_deadline, "fills": non_str_fills}
    )
    with _as_executor():
        assert await scene.venue.reconcile_closings([sent_close]) == ()

    unknown_scope = KeeperScope(sent_close.order.scope.wallet_public_id, "live", "UNKNOWN-USD-PERP")
    unknown_close = replace(sent_close, order=replace(sent_close.order, scope=unknown_scope))
    with _as_executor():
        assert await scene.venue.reconcile_closings([unknown_close]) == ()

    scene.reply("fills", {"result": "success", "serverTime": after_deadline, "fills": []})
    for ambiguous in (
        {"result": "success", "serverTime": after_deadline, "orders": [{"status": 123}]},
        {
            "result": "success",
            "serverTime": after_deadline,
            "orders": [
                {
                    "status": "untouched",
                    "order": {"cliOrdId": cid, "symbol": "PF_ETHUSD", "filled": 0},
                }
            ],
        },
        {
            "result": "success",
            "serverTime": after_deadline,
            "orders": [
                {
                    "status": "cancelled",
                    "order": {},
                }
            ],
        },
        {
            "result": "success",
            "serverTime": after_deadline,
            "orders": [
                {
                    "status": "cancelled",
                    "order": {"cliOrdId": "other", "symbol": "PF_ETHUSD", "filled": 0},
                }
            ],
        },
        {
            "result": "success",
            "serverTime": after_deadline,
            "orders": [
                {
                    "status": "cancelled",
                    "order": {"cliOrdId": cid, "symbol": "PF_XBTUSD", "filled": 0},
                }
            ],
        },
        {
            "result": "success",
            "serverTime": after_deadline,
            "orders": [
                {
                    "status": "cancelled",
                    "order": {"cliOrdId": cid, "symbol": "PF_ETHUSD", "filled": 0.01},
                }
            ],
        },
        {
            "result": "success",
            "serverTime": after_deadline,
            "orders": [{"status": "notFound", "order": {"cliOrdId": cid}}],
        },
        {
            "result": "success",
            "serverTime": after_deadline,
            "orders": [{"status": "notFound", "cliOrdId": "other"}],
        },
        (500, {"error": "down"}),
        ReadTimeout("timeout"),
    ):
        scene.reply("orders/status", ambiguous)
        with _as_executor():
            assert await scene.venue.reconcile_closings([sent_close]) == ()


async def test_reconcile_closings_short_invalid_page_partial_terminal_resumable_and_absent(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject short malformed/newer pages, settle confirmed partial cancels, resume >cap, verify absent.

    Given: Post-deadline closing orders facing (1) short historical pages with malformed
        timestamps or rows newer than the cursor, (2) a cancelled partial fill whose fill
        appears in ``fills``, (3) a 3-page history under a 2-page cap resumed across two
        passes, and (4) ``verify_order_absent`` against present and absent venue replies.
    When: ``reconcile_closings`` and ``verify_order_absent`` execute.
    Then: Short invalid/newer pages fail closed; partial cancelled orders emit both fill and
        ``REFUSED`` only when fills match reported filled size; pass two resumes from page
        two's cursor to emit ``EXPIRED``; and ``verify_order_absent`` requires absence across
        ``orders/status``, ``openorders``, and ``fills``.
    """
    deadline = _NOW + CLOSE_DEADLINE
    after_deadline = (deadline + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    bounded = replace(_sent(_CLOSE), reason=with_close_deadline("close", deadline))
    cid = bounded.order.client_order_id
    full_page_1: JsonObject = {
        "result": "success",
        "serverTime": after_deadline,
        "fills": [
            _fill(
                fill_id=f"fp1-{idx}",
                cliOrdId=f"other-fp1-{idx}",
                fillTime="2026-01-05T08:31:50.000Z",
            )
            for idx in range(100)
        ],
    }
    scene.reply(
        "orders/status",
        {"result": "success", "serverTime": after_deadline, "orders": [{"status": "notFound"}]},
    )
    scene.reply(
        "fills",
        full_page_1,
        {
            "result": "success",
            "serverTime": after_deadline,
            "fills": [_fill(fill_id="bad-short", cliOrdId="x", fillTime="corrupt")],
        },
    )
    with _as_executor():
        assert await scene.venue.reconcile_closings([bounded]) == ()

    scene.reply(
        "fills",
        full_page_1,
        {
            "result": "success",
            "serverTime": after_deadline,
            "fills": [
                _fill(fill_id="newer-short", cliOrdId="x", fillTime="2026-01-05T08:31:55.000Z")
            ],
        },
    )
    with _as_executor():
        assert await scene.venue.reconcile_closings([bounded]) == ()

    scene.reply(
        "orders/status",
        {
            "result": "success",
            "serverTime": after_deadline,
            "orders": [
                {
                    "status": "cancelled",
                    "order": {"cliOrdId": cid, "symbol": "PF_ETHUSD", "filled": 0.005},
                }
            ],
        },
    )
    scene.reply(
        "fills",
        {
            "result": "success",
            "serverTime": after_deadline,
            "fills": [
                _fill(
                    fill_id="partial-f1",
                    cliOrdId=cid,
                    size=0.005,
                    price=1600,
                    fillTime="2026-01-05T08:30:10.000Z",
                )
            ],
        },
    )
    with _as_executor():
        partial_settled = await scene.venue.reconcile_closings([bounded])
    assert [rec.event for rec in partial_settled] == ["fill:partial-f1", REFUSED]

    monkeypatch.setattr(module, "_MAX_FILL_HISTORY_PAGES", 2)
    scene.reply(
        "orders/status",
        {"result": "success", "serverTime": after_deadline, "orders": [{"status": "notFound"}]},
    )
    page_2: JsonObject = {
        "result": "success",
        "serverTime": after_deadline,
        "fills": [
            _fill(
                fill_id=f"fp2-{idx}",
                cliOrdId=f"other-fp2-{idx}",
                fillTime="2026-01-05T08:31:40.000Z",
            )
            for idx in range(100)
        ],
    }
    page_3: JsonObject = {
        "result": "success",
        "serverTime": after_deadline,
        "fills": [
            _fill(fill_id="fp3-0", cliOrdId="other-fp3", fillTime="2026-01-05T08:25:00.000Z")
        ],
    }
    scene.reply("fills", full_page_1, page_2, page_3)
    with _as_executor():
        assert await scene.venue.reconcile_closings([bounded]) == ()
        [resumed_expired] = await scene.venue.reconcile_closings([bounded])
    assert resumed_expired.event == EXPIRED
    assert resumed_expired.reason == "not_found_after_deadline"
    assert any(
        "lastFillTime=2026-01-05T08%3A31%3A40.000Z" in str(req.url)
        or "lastFillTime=2026-01-05T08:31:40.000Z" in str(req.url)
        for req in scene.kraken.requests
    )

    scene.reply(
        "orders/status",
        {
            "result": "success",
            "serverTime": after_deadline,
            "orders": [
                {
                    "status": "cancelled",
                    "order": {"cliOrdId": cid, "symbol": "PF_ETHUSD", "filled": True},
                }
            ],
        },
    )
    scene.reply("fills", {"result": "success", "serverTime": after_deadline, "fills": []})
    with _as_executor():
        assert await scene.venue.reconcile_closings([bounded]) == ()

    scene.reply(
        "orders/status",
        {"result": "success", "serverTime": after_deadline, "orders": [{"status": "notFound"}]},
    )
    scene.reply("fills", full_page_1, ConnectionError("transient page 2"))
    with _as_executor():
        assert await scene.venue.reconcile_closings([bounded]) == ()
    scene.reply("fills", ConnectionError("resume failed"))
    with _as_executor():
        assert await scene.venue.reconcile_closings([bounded]) == ()
    scene.reply("fills", page_3)
    with _as_executor():
        [resumed_after_retry] = await scene.venue.reconcile_closings([bounded])
    assert resumed_after_retry.event == EXPIRED


async def test_verify_order_absent_checks_status_openorders_and_fills(scene: _Scene) -> None:
    """Authoritatively confirm order absence only when status, openorders, and fills all agree.

    Given: A Kraken Futures venue scene and a closing client order ID.
    When: ``verify_order_absent`` encounters empty status/other open orders/other fills, status
        outage, listed open order, matching open order, matching fill, or unknown contract.
    Then: Only complete absence across all three endpoints returns ``(True, server_time)``.
    """
    cid = _CLOSE.client_order_id
    after_deadline = "2026-01-05T08:33:00.000Z"
    scene.reply("orders/status", {"result": "success", "serverTime": after_deadline, "orders": []})
    scene.reply(
        "openorders",
        {
            "result": "success",
            "serverTime": after_deadline,
            "openOrders": [{"cliOrdId": "other-open"}],
        },
    )
    scene.reply(
        "fills",
        {"result": "success", "serverTime": after_deadline, "fills": [_fill(cliOrdId="other")]},
    )
    with _as_executor():
        absent, verified_at = await scene.venue.verify_order_absent(cid, "ETH-USD-PERP")
    assert absent is True and verified_at is not None

    scene.reply("orders/status", ConnectionError("status unreachable"))
    with _as_executor():
        assert await scene.venue.verify_order_absent(cid, "ETH-USD-PERP") == (False, None)

    scene.reply(
        "orders/status",
        {
            "result": "success",
            "serverTime": after_deadline,
            "orders": [{"status": "open", "order": {"cliOrdId": cid, "symbol": "PF_ETHUSD"}}],
        },
    )
    with _as_executor():
        assert await scene.venue.verify_order_absent(cid, "ETH-USD-PERP") == (False, None)

    scene.reply("orders/status", {"result": "success", "serverTime": after_deadline, "orders": []})
    scene.reply(
        "openorders",
        {"result": "success", "serverTime": after_deadline, "openOrders": [{"cliOrdId": cid}]},
    )
    with _as_executor():
        assert await scene.venue.verify_order_absent(cid, "ETH-USD-PERP") == (False, None)

    scene.reply("openorders", {"result": "success", "serverTime": after_deadline, "openOrders": []})
    scene.reply(
        "fills",
        {"result": "success", "serverTime": after_deadline, "fills": [_fill(cliOrdId=cid)]},
    )
    with _as_executor():
        assert await scene.venue.verify_order_absent(cid, "ETH-USD-PERP") == (False, None)
    with _as_executor():
        assert await scene.venue.verify_order_absent(cid, "UNKNOWN-USD-PERP") == (False, None)
