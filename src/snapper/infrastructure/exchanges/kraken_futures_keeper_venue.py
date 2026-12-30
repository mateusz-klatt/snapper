"""Kraken Futures for the futures target keeper.

The keeper reads Kraken and sends its orders only through :class:`KrakenFuturesKeeperVenue`.
What every venue owes to the keeper is described in
:mod:`snapper.core.futures_target_keeper_venue`. This module decides what a reply of Kraken
means, and it resolves every doubt the same way:

- A reading is complete or it raises. An error that is read as "no position" would look like
  a flat account.
- An order counts as not executed only if Kraken says so with a word that rules out every
  execution, and nothing else in the reply speaks against it. Everything else gets no record,
  so the keeper treats the order as possibly executed.

Errors and log lines name the request, the field and Kraken's error word, but no other content
of a reply, because replies hold balances. Exceptions of the HTTP library are reduced to their
names, because they hold the signed request with the API key.

The requests have a client, a lock and a thread of their own, so the keeper never waits behind
other requests of the executor. They take the same route as all others, inside the egress
identity of the caller. Nobody waits for one of them without a limit, and one that hangs
doesn't hold up the next one.
"""

import asyncio
import json
import re
from collections.abc import Callable
from collections.abc import Collection
from collections.abc import Mapping
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from http import HTTPStatus
from threading import Lock
from typing import Final
from typing import cast

from kraken.base_api import FuturesClient
from loguru import logger
from requests import Response

from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import MAX_CLOCK_GAP
from snapper.core.futures_target_keeper import MAX_EVENT_LENGTH
from snapper.core.futures_target_keeper import OPENING_EVIDENCE_EXPIRED
from snapper.core.futures_target_keeper import ORDER_DEADLINE
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import SEND_WINDOW
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper_venue import ID_IN_USE
from snapper.core.futures_target_keeper_venue import MANUAL_DISPATCH_REFUSED
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import REDUCE_ONLY_IGNORED
from snapper.core.futures_target_keeper_venue import UNCLEAR_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperDispatchCheck
from snapper.core.futures_target_keeper_venue import KeeperVenue
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.futures_target_keeper_venue import OpeningEvidence
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSide
from snapper.core.types import TradeSideEnum
from snapper.infrastructure.exchanges.kraken_rest_egress import KrakenRestOperationKind
from snapper.infrastructure.exchanges.kraken_rest_egress import futures_sdk_proxy_target
from snapper.infrastructure.exchanges.kraken_rest_egress import route_kraken_rest_sync_call
from snapper.infrastructure.network.egress_context import current_egress_identity

type _Json = dict[str, _Json] | list[_Json] | str | Decimal | bool | None

_API: Final[str] = "/derivatives/api/v3/"

_TIME_LIMIT: Final[timedelta] = timedelta(seconds=40)
"""Longest wait for one request, from the call to the reply, with the wait for its turn.

The library has no such limit. It allows 10 seconds for each connection and for each piece of
a reply. A request can take three of these steps: a connection that fails on the first route,
one on the second route, and the reply. The limit has room for one more. It is shorter than
the time after which the keeper counts an order as settled.
"""

_SYMBOLS: Final[Mapping[str, str]] = {
    "BTC-USD-PERP": "PF_XBTUSD",
    "ETH-USD-PERP": "PF_ETHUSD",
}
"""Kraken's names of the contracts. They are fixed, so closing works without the database."""

_ID_KNOWN: Final[str] = "clientOrderIdAlreadyExist"

_EXECUTING: Final[frozenset[str]] = frozenset({"placed", "partiallyFilled", "filled"})
"""Status words of an order that Kraken took. Only its executions say how much was done."""

_NOT_EXECUTED: Final[Mapping[str, str]] = {
    "wouldProcessAfterSpecifiedTime": EXPIRED,
    "wouldNotReducePosition": EMPTY,
    "iocWouldNotExecute": REFUSED,
    "insufficientAvailableFunds": REFUSED,
    "invalidDomainConfiguration": REFUSED,
    "invalidOrderType": REFUSED,
    "invalidPrice": REFUSED,
    "invalidSide": REFUSED,
    "invalidSize": REFUSED,
    "makerProtectionOrderLimitExceeded": REFUSED,
    "marketInactive": REFUSED,
    "marketIsCancelOnly": REFUSED,
    "marketSuspended": REFUSED,
    "tooManyOrders": REFUSED,
    "tooManySmallOrders": REFUSED,
}
"""Status words that rule out every execution, and the event that each one becomes.

Kraken's documentation of 23 December 2026 says about each refusal that the order "was not
placed", that the request "was refused" or that the order "would not execute". For
``tooManyOrders`` it says so only under batch orders. The word alone isn't enough, though: an
edited order gets ``iocWouldNotExecute`` even after a part of it was filled. So the events of
the reply must not show an execution either.

These words are left out on purpose. An order that gets one of them counts as possibly executed:

- ``selfFill``, ``outsidePriceCollar``, ``wouldCauseLiquidation`` and ``maxPositionViolation``
  depend on what the order meets in the book, so a part may have been executed before. Kraken
  knows the error ``REJECTED_AFTER_EXECUTION``, but doesn't say which status word it gets.
- ``wouldIncreasePriceDislocation`` and ``fixedLeverageTooHigh`` are not explained at all.
- ``clientOrderIdInvalid`` and ``clientOrderIdTooBig`` are not explained either. The first one
  could mean that an earlier order had the ID. ``clientOrderIdTooLong`` can't be true, because
  our IDs are always equally long.
"""

_EXECUTION: Final[str] = "EXECUTION"

_ENDINGS: Final[frozenset[str]] = frozenset({"REJECT", "CANCEL"})
"""Order events after which nothing more can happen. A ``PLACE`` would leave a rest that may
still be executed."""

_AFTER_EXECUTION: Final[str] = "REJECTED_AFTER_EXECUTION"

_PLAIN_WORDS: Final[re.Pattern[str]] = re.compile(r"[A-Za-z_ ]{1,64}")
"""Error words that may be quoted. A word with a digit isn't one, it could be an amount."""

_SIDES: Final[Mapping[str, TradeSide]] = {"buy": TradeSideEnum.BUY, "sell": TradeSideEnum.SELL}

_NOTHING: Final[Decimal] = Decimal(0)

_TOO_LATE: Final[str] = "not sent, the order waited too long for its turn"


def _our_clock() -> datetime:
    """Return the current time."""
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class _NoReply:
    """What came instead of a reply.

    Attributes:
        error: Name of the exception.
        cancelled_in_queue: The worker was cancelled before it could start the request.
    """

    error: str
    cancelled_in_queue: bool = False


@dataclass(frozen=True, slots=True)
class _Part:
    """One JSON object of a reply.

    Every method returns a value that makes sense or raises. The error names the request and
    the field, never the value.

    Attributes:
        request: Name of the request, for the errors.
        fields: The fields of the object.
    """

    request: str
    fields: Mapping[str, _Json]

    def error(self, problem: str) -> KeeperVenueError:
        """Return the error for something that is wrong with the reply."""
        return KeeperVenueError(f"{self.request}: {problem}")

    def text(self, name: str) -> str:
        """Return a text that isn't empty."""
        value = self.fields.get(name)
        if not isinstance(value, str) or not value:
            raise self.error(f"{name} is missing or not a text")
        return value

    def number(self, name: str) -> Decimal:
        """Return a number."""
        value = self.fields.get(name)
        if not isinstance(value, Decimal):
            raise self.error(f"{name} is missing or not a number")
        return value

    def amount(self, name: str) -> Decimal:
        """Return a number above zero."""
        value = self.number(name)
        if value <= 0:
            raise self.error(f"{name} is not above zero")
        return value

    def time(self, name: str) -> datetime:
        """Return a time with a zone."""
        moment = _read_time(self.text(name))
        if moment is None:
            raise self.error(f"{name} is not a time with a zone")
        return moment

    def part(self, name: str) -> _Part:
        """Return an object inside of this one."""
        value = self.fields.get(name)
        if not isinstance(value, dict):
            raise self.error(f"{name} is missing or not an object")
        return _Part(self.request, value)

    def rows(self, name: str) -> list[_Part]:
        """Return a list of objects."""
        value = self.fields.get(name)
        if not isinstance(value, list):
            raise self.error(f"{name} is missing or not a list")
        rows = [_Part(self.request, row) for row in value if isinstance(row, dict)]
        if len(rows) != len(value):
            raise self.error(f"{name} has a row that is not an object")
        return rows

    def rows_of(self, name: str, symbol: str) -> list[_Part]:
        """Return the rows of a list that belong to one contract."""
        return [row for row in self.rows(name) if row.is_about(symbol)]

    def is_about(self, symbol: str) -> bool:
        """Report whether this object names the contract. Kraken uses both cases."""
        return self.text("symbol").upper() == symbol


def _read_time(text: str) -> datetime | None:
    """Return a time with a zone, or None if the text is something else."""
    try:
        moment = datetime.fromisoformat(text)
    except ValueError:
        return None
    return None if moment.tzinfo is None else moment


def _refuse_constant(name: str) -> _Json:
    """Refuse NaN and infinity, which are no JSON but which Python would read."""
    raise ValueError(f"{name} is not a number")


def _decode(content: bytes) -> _Json:
    """Read JSON with exact numbers, or return None if it can't be read."""
    try:
        reply: _Json = json.loads(
            content, parse_float=Decimal, parse_int=Decimal, parse_constant=_refuse_constant
        )
    except ValueError, ArithmeticError, RecursionError:
        return None
    return reply


def _quote(word: _Json) -> str:
    """Return a word of Kraken if it can't hold anything private."""
    is_plain = isinstance(word, str) and _PLAIN_WORDS.fullmatch(word) is not None
    return f"'{word}'" if is_plain else "something that can't be quoted"


def _find_error(reply: Mapping[str, _Json]) -> str | None:
    """Quote the error of a reply in either form that Kraken uses, or return None without one."""
    error, errors = reply.get("error"), reply.get("errors")
    if not error and not errors:
        return None
    first = errors[0] if isinstance(errors, list) and errors else None
    return _quote(error or (first.get("message") if isinstance(first, dict) else None))


def _open_reply(request: str, response: Response) -> _Part:
    """Check that Kraken reports a success, and return the reply."""
    content = _decode(response.content)
    reply = _Part(request, content if isinstance(content, dict) else {})
    error = _find_error(reply.fields)
    if error is not None:
        raise reply.error(f"Kraken says {error}")
    if response.status_code != HTTPStatus.OK:
        raise reply.error("the HTTP status is not OK")
    if not reply.fields:
        raise reply.error("the reply is empty or not a JSON object")
    if reply.fields.get("result") != "success":
        raise reply.error("result is not success")
    reply.time("serverTime")
    return reply


def _symbol_of(request: str, instrument: str) -> str:
    """Return Kraken's name of a contract that is about to be read."""
    if instrument not in _SYMBOLS:
        raise KeeperVenueError(f"{request}: {instrument} is not a contract of the target keeper")
    return _SYMBOLS[instrument]


def _signed_size(row: _Part) -> Decimal:
    """Return the size of a position, below zero for a short one."""
    size, side = row.number("size"), row.text("side")
    if size < 0:
        raise row.error("size is below zero")
    if side not in {"long", "short"}:
        raise row.error("side is neither long nor short")
    return size if side == "long" else size.copy_negate()


def _other_position_flags(rows: Sequence[_Part]) -> tuple[bool, bool]:
    """Report proven nonzero exposure and unreadable sizes in unsupported contracts."""
    sizes = [
        row.fields.get("size")
        for row in rows
        if row.text("symbol").upper() not in _SYMBOLS.values()
    ]
    known = [size for size in sizes if isinstance(size, Decimal) and size.is_finite() and size >= 0]
    return any(known), len(known) < len(sizes)


def _read_position_reply(reply: _Part, read_at: datetime, symbol: str) -> KeeperPosition:
    """Decode the requested contract without relying on other contracts' quantities."""
    wallet_rows = reply.rows("openPositions")
    rows = [row for row in wallet_rows if row.is_about(symbol)]
    if len(rows) > 1:
        raise reply.error("the contract has more than one position")
    row = rows[0] if rows else None
    size = _signed_size(row) if row is not None else _NOTHING
    server_time = reply.time("serverTime")
    mark = _mark_observation(row, read_at, server_time)
    mark_price, mark_at = mark if mark is not None else (None, None)
    outside, unreadable = _other_position_flags(wallet_rows)
    return KeeperPosition(
        size,
        read_at,
        server_time,
        repeats=1,
        mark_price=mark_price,
        mark_at=mark_at,
        other_contract_present=outside,
        other_contract_unreadable=unreadable,
    )


def _mark_observation(
    row: _Part | None, read_at: datetime, server_time: datetime
) -> tuple[Decimal, datetime] | None:
    """Bound the observation time of a positive native mark by both valid clocks.

    The earlier of the request send time and the response's server clock is
    conservative under tolerated clock skew. The last trade time is unrelated
    to the mark observation.
    """
    mark = None if row is None else row.fields.get("markPrice")
    if not isinstance(mark, Decimal) or not mark.is_finite() or mark <= _NOTHING:
        return None
    if abs(server_time - read_at) > MAX_CLOCK_GAP:
        return None
    return mark, min(server_time, read_at)


def _read_fill(row: _Part, order: KeeperOrder) -> KeeperRecord:
    """Return the record of one fill. Kraken's list doesn't name the fee."""
    if not row.is_about(_SYMBOLS[order.scope.instrument]):
        raise row.error("a fill of our order belongs to another contract")
    event = f"{FILL_PREFIX}{row.text('fill_id')}"
    if len(event) > MAX_EVENT_LENGTH:
        raise row.error("fill_id is too long to be stored")
    side = _SIDES.get(row.text("side"))
    if side is None:
        raise row.error("side is neither buy nor sell")
    return KeeperRecord(
        order, event, side, row.amount("size"), row.time("fillTime"), row.amount("price")
    )


def _check_sendable(record: KeeperRecord) -> str:
    """Return Kraken's name of the contract, or refuse a record that must not be sent."""
    order = record.order
    instrument = order.scope.instrument
    if record.event != SENT:
        raise ValueError("only a sent record is an order that can leave")
    if order.scope.mode != "live":
        raise ValueError("only a live order may leave")
    if instrument not in _SYMBOLS:
        raise ValueError(f"{instrument} is not a contract of the target keeper")
    if order.purpose == "open" and record.size > KEEPER_CONTRACTS[instrument].max_size:
        raise ValueError("an opening order is larger than the contract allows")
    return _SYMBOLS[instrument]


def _check_identity() -> None:
    """Refuse an order whose route nobody has chosen.

    The executor's private identity says which way an order takes to Kraken. Without it the
    order could leave from an address that the API key doesn't allow.
    """
    identity = current_egress_identity()
    if identity is None or identity.traffic_class != "private":
        raise ValueError("an order may only leave inside a private egress identity")


def _order_form(
    record: KeeperRecord, symbol: str, now: datetime, valid_until: datetime | None = None
) -> dict[str, str]:
    """Return the texts that Kraken gets with an order.

    Everything is written here, because the library would send ``True`` with a capital letter
    and small sizes with an exponent. An order without a deadline is always reduce-only.
    """
    form = {
        "orderType": "mkt",
        "symbol": symbol,
        "side": str(record.side),
        "size": format(record.size, "f"),
        "cliOrdId": record.order.client_order_id,
    }
    if record.order.purpose == "open":
        deadline = now + ORDER_DEADLINE
        if valid_until is not None:
            deadline = min(deadline, valid_until)
        deadline = deadline.astimezone(UTC)
        return form | {"processBefore": f"{deadline:%Y-%m-%dT%H:%M:%S.%fZ}"}
    return form | {"reduceOnly": "true"}


def _evidence_expired(now: datetime, evidence: OpeningEvidence) -> bool:
    """Apply the strict browser deadline and the ordinary observation windows."""
    manual = evidence.request_expires_at
    return now > evidence.valid_until or (manual is not None and now >= manual)


def _expired_opening(
    record: KeeperRecord, evidence: OpeningEvidence, now: datetime
) -> KeeperAnswer:
    """Record an evidence-specific expiry when no POST could have left."""
    evidence.log(now, "evidence expired before POST")
    return KeeperAnswer(
        KeeperRecord(
            record.order, EXPIRED, record.side, _NOTHING, now, reason=OPENING_EVIDENCE_EXPIRED
        )
    )


def _is_harmless(event: _Part) -> bool:
    """Report whether an order event ends the order without a sign of an execution."""
    order = event.fields.get("order")
    filled = order.get("filled") if isinstance(order, dict) else None
    is_unfilled = filled is None or (not isinstance(filled, bool) and filled == 0)
    is_ending = event.text("type") in _ENDINGS
    return is_ending and is_unfilled and event.fields.get("reason") != _AFTER_EXECUTION


def _is_reduce_only(execution: _Part) -> bool:
    """Report whether Kraken confirms that an executed order could only reduce."""
    order = execution.fields.get("orderPriorExecution")
    return isinstance(order, dict) and order.get("reduceOnly") is True


def _is_ours(execution: _Part, record: KeeperRecord) -> bool:
    """Report whether nothing in an execution speaks against contract and side of our order.

    A missing value proves nothing, because Kraken may leave the details out.
    """
    order = execution.fields.get("orderPriorExecution")
    details = order if isinstance(order, dict) else {}
    symbol, side = details.get("symbol"), details.get("side")
    is_same_contract = symbol is None or (
        isinstance(symbol, str) and symbol.upper() == _SYMBOLS[record.order.scope.instrument]
    )
    return is_same_contract and side in (None, str(record.side))


def _order_events(status: _Part, client_id: str) -> list[_Part]:
    """Return events only if all supplied order IDs agree with the request and each other.

    The request fixes the client ID. Kraken assigns the venue ID, so even without an
    outer order_id the events must agree on one value. Execution IDs identify fills,
    not orders. A market order from the keeper cannot be a trigger order.
    """
    events = status.rows("orderEvents") if status.fields.get("orderEvents") is not None else []
    venue_ids: set[str] = set()
    if status.fields.get("order_id") is not None:
        venue_ids.add(status.text("order_id"))
    for event in events:
        if event.fields.get("orderTrigger") is not None:
            raise status.error("the reply describes a trigger order")
        if event.fields.get("uid") is not None:
            venue_ids.add(event.text("uid"))
        for field in ("orderPriorExecution", "orderPriorEdit", "order"):
            if event.fields.get(field) is None:
                continue
            order = event.part(field)
            if order.fields.get("cliOrdId") not in (None, client_id):
                raise status.error("an event belongs to another client order")
            if order.fields.get("orderId") is not None:
                venue_ids.add(order.text("orderId"))
    if len(venue_ids) > 1:
        raise status.error("the reply names more than one venue order")
    return events


def _judge(record: KeeperRecord, reply: _Part, now: datetime) -> KeeperAnswer:
    """Say what Kraken did with an order, or raise if the reply leaves a doubt."""
    status = reply.part("sendStatus")
    if status.fields.get("cliOrdId") not in (None, record.order.client_order_id):
        raise status.error("the reply belongs to another order")
    events = _order_events(status, record.order.client_order_id)
    word = status.text("status")
    if word == _ID_KNOWN:
        return KeeperAnswer(None, ID_IN_USE)
    if word in _EXECUTING:
        return _add_up(record, status, events, now)
    event = _NOT_EXECUTED.get(word)
    if event is None:
        raise status.error(f"the status {_quote(word)} doesn't rule out an execution")
    if not all(_is_harmless(item) for item in events):
        raise status.error(f"the events don't fit the status {_quote(word)}")
    return KeeperAnswer(KeeperRecord(record.order, event, record.side, _NOTHING, now, reason=word))


def _add_up(record: KeeperRecord, status: _Part, rows: list[_Part], now: datetime) -> KeeperAnswer:
    """Add up what Kraken executed of an order, or raise if that isn't certain."""
    events = [(event.text("type"), event) for event in rows]
    executions = [event for kind, event in events if kind == _EXECUTION]
    if not executions:
        raise status.error("Kraken took the order, but shows no execution")
    if not all(_is_ours(execution, record) for execution in executions):
        raise status.error("an execution has another contract or side than the order")
    if any(kind not in _ENDINGS for kind, _ in events if kind != _EXECUTION):
        raise status.error("a rest of the order may still be executed")
    parts = [(event.amount("amount"), event.amount("price")) for event in executions]
    size = sum((amount for amount, _ in parts), _NOTHING)
    if size > record.size:
        raise status.error("more was executed than wanted")
    price = sum((amount * price for amount, price in parts), _NOTHING) / size
    word = status.text("status")
    accepted = KeeperRecord(record.order, ACCEPTED, record.side, size, now, price, reason=word)
    if record.order.purpose == "close" and not all(map(_is_reduce_only, executions)):
        return KeeperAnswer(accepted, REDUCE_ONLY_IGNORED)
    return KeeperAnswer(accepted)


def _request(
    client: FuturesClient,
    method: str,
    path: str,
    form: dict[str, str] | None = None,
    *,
    is_private: bool = True,
) -> Response:
    """Make one request with the library, which returns every reply as it is."""
    reply = client.request(method, f"{_API}{path}", post_params=form, auth=is_private)
    return cast(Response, reply)


class KrakenFuturesKeeperVenue(KeeperVenue):
    """Kraken Futures, as far as the target keeper needs it.

    Every method has to be called inside the executor's private egress identity. All requests
    share one thread and leave in the order in which they were asked for.

    Nobody waits longer than the time limit for a request. If it still waits for its turn then,
    it never leaves. If it is running, it can't be stopped and keeps its thread until it ends.
    The next request then gets a new client and a new thread. A closing order that failed on its
    first route before anything was sent may still leave on the second one.
    """

    def __init__(
        self,
        api_key: str,
        api_secret: str,
        *,
        sandbox: bool = False,
        clock: Callable[[], datetime] = _our_clock,
    ) -> None:
        """Prepare the client without sending anything.

        Args:
            api_key: Public part of the futures API key.
            api_secret: Private part of the futures API key.
            sandbox: Whether to use Kraken's demo system.
            clock: Returns the current time with a zone.
        """

        def make_client() -> FuturesClient:
            """Make a client. Unlike a partial, this function doesn't show the key in a log."""
            return FuturesClient(api_key, api_secret, sandbox=sandbox, use_custom_exceptions=False)

        self._clock = clock
        self._make_client = make_client
        self._is_closed = False
        self._connect()

    def _connect(self) -> None:
        """Take a new client, lock and thread. Whatever still runs keeps the old ones."""
        self._client = self._make_client()
        self._lock = Lock()
        self._thread = ThreadPoolExecutor(max_workers=1, thread_name_prefix="futures-keeper")

    def close(self) -> None:
        """Give the thread back.

        Requests that wait for their turn still leave, so a closing order isn't lost. Later
        calls fail like requests without a reply. A request that hangs doesn't bring a new
        connection any more.
        """
        self._is_closed = True
        self._thread.shutdown(wait=False)

    async def read_position(self, instrument: str) -> KeeperPosition:
        """Read the position in one contract.

        Args:
            instrument: Canonical name of the contract.

        Returns:
            The position, with size zero if Kraken shows none.

        Raises:
            KeeperVenueError: The contract is unknown, or no complete reply arrived.
        """
        symbol = _symbol_of("openpositions", instrument)
        read_at, reply = await self._read("openpositions")
        return _read_position_reply(reply, read_at, symbol)

    async def read_positions(self) -> dict[str, KeeperPosition]:
        """Use a single venue snapshot for read-only wallet admission.

        Returns:
            Both keeper contract positions read at the same time.
        """
        read_at, reply = await self._read("openpositions")
        return {
            name: _read_position_reply(reply, read_at, symbol) for name, symbol in _SYMBOLS.items()
        }

    async def read_account(self, instrument: str) -> KeeperAccount:
        """Read open orders, the value of the account and the last price.

        Args:
            instrument: Canonical name of the contract.

        Returns:
            The numbers of three requests, with the time of the first one.

        Raises:
            KeeperVenueError: The contract is unknown, or one of the replies is missing or not
                complete.
        """
        symbol = _symbol_of("openorders", instrument)
        read_at, orders = await self._read("openorders")
        _, accounts = await self._read("accounts")
        ticker_read_at, tickers = await self._read("tickers", symbol)
        ticker = tickers.part("ticker")
        if not ticker.is_about(symbol):
            raise ticker.error("the price belongs to another contract")
        return KeeperAccount(
            read_at=read_at,
            open_orders=len(orders.rows_of("openOrders", symbol)),
            equity_usd=accounts.part("accounts").part("flex").number("portfolioValue"),
            last_price=ticker.amount("last"),
            price_at=ticker.time("lastTime"),
            ticker_read_at=ticker_read_at,
        )

    async def read_mark(self, instrument: str) -> tuple[Decimal, datetime] | None:
        """Read the mark using only the contract's public ticker.

        Args:
            instrument: Canonical name of the contract.

        Returns:
            The native mark and its observation time, or ``None`` when unavailable.
        """
        symbol = _symbol_of("tickers", instrument)
        _, mark = await self._read_ticker_with_mark(symbol)
        return mark

    async def _read_ticker_with_mark(
        self, symbol: str
    ) -> tuple[_Part, tuple[Decimal, datetime] | None]:
        """Validate the public ticker identity and keep its mark separate from trade prices."""
        read_at, reply = await self._read("tickers", symbol)
        ticker = reply.part("ticker")
        if not ticker.is_about(symbol):
            raise ticker.error("the price belongs to another contract")
        return ticker, _mark_observation(ticker, read_at, reply.time("serverTime"))

    async def read_fills(self, orders: Collection[KeeperOrder]) -> tuple[KeeperRecord, ...]:
        """Look for executions of some orders in Kraken's list of the last 100 fills.

        Args:
            orders: Orders whose fills are wanted.

        Returns:
            One record for each fill, without a fee. No record is no proof that nothing was
            executed.

        Raises:
            KeeperVenueError: No complete reply arrived, or a fill of one of the orders makes
                no sense.
        """
        wanted = {order.client_order_id: order for order in orders}
        _, reply = await self._read("fills")
        rows = [(row.fields.get("cliOrdId"), row) for row in reply.rows("fills")]
        return tuple(
            _read_fill(row, wanted[name])
            for name, row in rows
            if isinstance(name, str) and name in wanted
        )

    async def send(
        self, record: KeeperRecord, *, evidence: OpeningEvidence | None = None
    ) -> KeeperAnswer:
        """Send one live order and wait for Kraken's reply.

        An opening order that couldn't leave within the send window is dropped. If a first try
        failed before that, the order doesn't count as dropped but as unknown. A closing order
        leaves at any age, as long as its turn comes within the time limit. After that limit or
        a cancellation nobody knows whether the order has left.

        Args:
            record: The ``sent`` record of the order.
            evidence: Live opening clocks and absolute cutoff, absent for closes.

        Returns:
            What Kraken did with the order, as far as that is certain.

        Raises:
            ValueError: The record must not be sent. It isn't ``sent`` or not ``live``, its
                contract is unknown, or it opens more than the contract allows. Or there is
                no private egress identity.
        """
        return await self._send(record, evidence, None)

    async def send_guarded(
        self,
        record: KeeperRecord,
        authorize: KeeperDispatchCheck,
        *,
        evidence: OpeningEvidence | None,
    ) -> KeeperAnswer:
        """Revalidate the guarded request on the event loop for every egress attempt.

        Args:
            record: The order already recorded by the keeper.
            authorize: Async check run on the owning event loop before every transport attempt.
            evidence: Opening-read evidence and deadlines, if applicable.

        Returns:
            The current state of the attempt, including an unknown outcome after a lost reply.
        """
        loop = asyncio.get_running_loop()

        def validate() -> bool:
            """Check async executable authority on the owning event loop from the route thread."""
            check = authorize()
            try:
                future = asyncio.run_coroutine_threadsafe(check, loop)
            except RuntimeError:
                check.close()
                return False
            try:
                return future.result(timeout=5.0)
            except Exception:
                future.cancel()
                return False

        return await self._send(record, evidence, validate)

    async def _send(
        self,
        record: KeeperRecord,
        evidence: OpeningEvidence | None,
        validate: Callable[[], bool] | None,
    ) -> KeeperAnswer:
        """Keep the routed request and its per-attempt decision in the same worker."""
        symbol = _check_sendable(record)
        _check_identity()
        tries: list[datetime] = []

        def post(client: FuturesClient) -> Response | KeeperAnswer | None:
            """Count the try and send the order."""
            tries.append(self._clock())
            if validate is not None and not validate():
                refused = KeeperRecord(
                    record.order,
                    EXPIRED,
                    record.side,
                    _NOTHING,
                    self._clock(),
                    reason=MANUAL_DISPATCH_REFUSED,
                )
                return KeeperAnswer(refused, MANUAL_DISPATCH_REFUSED)
            return self._post_order(client, record, symbol, evidence)

        response = await self._call("sendorder", "private_mutation", post)
        now = self._clock()
        if isinstance(response, _NoReply):
            if (
                response.cancelled_in_queue
                and record.order.purpose == "open"
                and evidence is not None
                and _evidence_expired(now, evidence)
            ):
                return _expired_opening(record, evidence, now)
            logger.warning("sendorder: no reply, {}", response.error)
            return KeeperAnswer(None, NO_REPLY)
        if (response is None or isinstance(response, KeeperAnswer)) and len(tries) > 1:
            logger.warning("sendorder: the first route failed, and it was too late for another")
            return KeeperAnswer(None, NO_REPLY)
        if isinstance(response, KeeperAnswer):
            return response
        if response is None:
            dropped = KeeperRecord(
                record.order, EXPIRED, record.side, _NOTHING, now, reason=_TOO_LATE
            )
            return KeeperAnswer(dropped)
        try:
            return _judge(record, _open_reply("sendorder", response), now)
        except Exception as error:
            problem = error if isinstance(error, KeeperVenueError) else type(error).__name__
            logger.warning("{} (HTTP status {})", problem, response.status_code)
            return KeeperAnswer(None, UNCLEAR_REPLY)

    def _post_order(
        self,
        client: FuturesClient,
        record: KeeperRecord,
        symbol: str,
        evidence: OpeningEvidence | None,
    ) -> Response | KeeperAnswer | None:
        """Send an order now, or return None if its turn came too late.

        This runs once more when the first route failed before anything was sent, so the time
        is checked for every try and each one gets its own deadline.
        """
        now = self._clock()
        if record.order.purpose == "close":
            return _request(client, "POST", "sendorder", _order_form(record, symbol, now))
        deadline = evidence.valid_until if evidence is not None else None
        if evidence is not None and _evidence_expired(now, evidence):
            return _expired_opening(record, evidence, now)
        if now - record.happened_at > SEND_WINDOW:
            return None
        try:
            return _request(client, "POST", "sendorder", _order_form(record, symbol, now, deadline))
        finally:
            if evidence is not None:
                evidence.log(now, "POST")

    async def _read(self, request: str, symbol: str | None = None) -> tuple[datetime, _Part]:
        """Return a complete reply, and our clock right before its request left.

        Only the price of a contract is public. Everything else is signed.
        """

        def ask(client: FuturesClient) -> tuple[datetime, Response]:
            """Note the time and send the request."""
            path = request if symbol is None else f"{request}/{symbol}"
            return self._clock(), _request(client, "GET", path, is_private=symbol is None)

        kind: KrakenRestOperationKind = (
            "private_idempotent_read" if symbol is None else "public_read"
        )
        answer = await self._call(request, kind, ask)
        if isinstance(answer, _NoReply):
            raise KeeperVenueError(f"{request}: no reply, {answer.error}")
        read_at, response = answer
        return read_at, _open_reply(request, response)

    async def _call[ResultT](
        self,
        request: str,
        kind: KrakenRestOperationKind,
        call: Callable[[FuturesClient], ResultT],
    ) -> ResultT | _NoReply:
        """Run one request in the thread, on the route that the caller's identity asks for.

        When the time is over, a request that still waits for its turn is taken back. One
        that is running gets left alone with its client, whose route it may still change,
        and the next request takes a new connection. The same happens when the caller stops
        waiting.
        """
        client, lock, thread = self._client, self._lock, self._thread

        def route() -> ResultT:
            """Choose the route, and take another one if nothing could be sent on the first."""
            return route_kraken_rest_sync_call(
                exchange=ExchangeEnum.KRAKEN_FUTURES,
                operation=request,
                kind=kind,
                target=futures_sdk_proxy_target(client),
                proxy_lock=lock,
                sync_call=lambda: call(client),
            )

        try:
            running = thread.submit(copy_context().run, route)
        except RuntimeError as error:
            return _NoReply(type(error).__name__)
        try:
            async with asyncio.timeout(_TIME_LIMIT.total_seconds()):
                return await asyncio.wrap_future(running)
        except Exception as error:
            return _NoReply(type(error).__name__, cancelled_in_queue=running.cancel())
        finally:
            if running.running() and thread is self._thread:
                thread.shutdown(wait=False)
                if not self._is_closed:
                    self._connect()
