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
from hmac import compare_digest
from http import HTTPStatus
from threading import Lock
from typing import Final
from typing import cast
from uuid import UUID

from kraken.base_api import FuturesClient
from loguru import logger
from requests import Response

from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import EMPTY
from snapper.core.futures_target_keeper import EXPIRED
from snapper.core.futures_target_keeper import FILL_PREFIX
from snapper.core.futures_target_keeper import KEEPER_CONTRACTS
from snapper.core.futures_target_keeper import MAX_EVENT_LENGTH
from snapper.core.futures_target_keeper import ORDER_DEADLINE
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import SEND_WINDOW
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import SETTLE_TIME
from snapper.core.futures_target_keeper import KeeperAccount
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import parse_close_deadline
from snapper.core.futures_target_keeper_venue import ID_IN_USE
from snapper.core.futures_target_keeper_venue import NO_REPLY
from snapper.core.futures_target_keeper_venue import REDUCE_ONLY_IGNORED
from snapper.core.futures_target_keeper_venue import UNCLEAR_REPLY
from snapper.core.futures_target_keeper_venue import KeeperAnswer
from snapper.core.futures_target_keeper_venue import KeeperVenue
from snapper.core.futures_target_keeper_venue import KeeperVenueError
from snapper.core.types import ExchangeEnum
from snapper.core.types import TradeSide
from snapper.core.types import TradeSideEnum
from snapper.infrastructure.exchanges.kraken_rest_egress import KrakenRestOperationKind
from snapper.infrastructure.exchanges.kraken_rest_egress import futures_sdk_proxy_target
from snapper.infrastructure.exchanges.kraken_rest_egress import route_kraken_rest_sync_call
from snapper.infrastructure.network.egress_context import current_egress_identity

type _Json = dict[str, _Json] | list[_Json] | str | Decimal | bool | None

_API: Final[str] = "/derivatives/api/v3/"
_KEY_CHECK_PATH: Final[str] = "/api/auth/v1/api-keys/v3/check"
_FILLS_PAGE_SIZE: Final[int] = 100
_MAX_FILL_HISTORY_PAGES: Final[int] = 10
_NOT_LISTED_STATUSES: Final[frozenset[str]] = frozenset({"notfound", "invalidorderid"})
_TERMINAL_PARTIAL_OUTCOMES: Final[Mapping[str, str]] = {
    "expired": EXPIRED,
    "wouldprocessafterspecifiedtime": EXPIRED,
    "cancelled": REFUSED,
    "canceled": REFUSED,
    "rejected": REFUSED,
}
_TERMINAL_UNFILLED_OUTCOMES: Final[Mapping[str, str]] = {
    "wouldnotreduceposition": EMPTY,
    **_TERMINAL_PARTIAL_OUTCOMES,
}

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
    """

    error: str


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
    record: KeeperRecord,
    symbol: str,
    now: datetime,
    *,
    expires_at: datetime | None = None,
) -> dict[str, str]:
    """Return the texts that Kraken gets with an order.

    Everything is written here, because the library would send ``True`` with a capital letter
    and small sizes with an exponent. An order without a deadline is always reduce-only; a
    closing order with an explicit ``expires_at`` sends both ``reduceOnly`` and
    ``processBefore`` so post-deadline reconciliation can prove absence.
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
        if expires_at is not None:
            deadline = min(deadline, expires_at.astimezone(UTC))
        deadline = deadline.astimezone(UTC)
        return form | {"processBefore": f"{deadline:%Y-%m-%dT%H:%M:%S.%fZ}"}
    closing_form = form | {"reduceOnly": "true"}
    if expires_at is not None:
        deadline = expires_at.astimezone(UTC)
        return closing_form | {"processBefore": f"{deadline:%Y-%m-%dT%H:%M:%S.%fZ}"}
    return closing_form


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
    form: dict[str, str] | dict[str, list[str]] | None = None,
    *,
    is_private: bool = True,
) -> Response:
    """Make one request with the library, which returns every reply as it is."""
    uri = path if path.startswith("/") else f"{_API}{path}"
    reply = client.request(method, uri, post_params=form, auth=is_private)
    return cast(Response, reply)


def _request_with_query(
    client: FuturesClient,
    path: str,
    query: dict[str, str],
) -> Response:
    """Make one authenticated GET request with explicit URL query parameters."""
    uri = path if path.startswith("/") else f"{_API}{path}"
    reply = client.request("GET", uri, query_params=query, auth=True)
    return cast(Response, reply)


def _append_unique_fills(
    page_rows: Sequence[_Part], collected: list[_Part], seen_ids: set[str]
) -> None:
    """Append fill rows deduplicated by ``fill_id`` when present."""
    for row in page_rows:
        fill_id = row.fields.get("fill_id")
        if isinstance(fill_id, str):
            if fill_id in seen_ids:
                continue
            seen_ids.add(fill_id)
        collected.append(row)


def _validate_fills_page(
    fill_rows: Sequence[_Part], cursor_dt: datetime | None
) -> tuple[bool, datetime | None, str | None]:
    """Validate every row timestamp and cursor bound of one historical fills page.

    Rejects pages containing malformed ``fillTime`` values, rows strictly newer than
    the requested ``lastFillTime`` cursor, or full pages that fail to advance past
    ``cursor_dt``. Never trusts a short page as the beginning of history unless every
    row on the page passes validation.
    """
    if not fill_rows:
        return True, None, None
    oldest_dt: datetime | None = None
    oldest_raw = ""
    for row in fill_rows:
        text = row.fields.get("fillTime")
        if not isinstance(text, str):
            return False, None, None
        parsed = _read_time(text)
        if parsed is None:
            return False, None, None
        if cursor_dt is not None and parsed > cursor_dt:
            return False, None, None
        if oldest_dt is None or parsed < oldest_dt:
            oldest_dt = parsed
            oldest_raw = text
    assert oldest_dt is not None
    if cursor_dt is not None and len(fill_rows) >= _FILLS_PAGE_SIZE and oldest_dt >= cursor_dt:
        return False, None, None
    return True, oldest_dt, oldest_raw


def _fills_cover_sent_at(
    oldest_time: datetime | None, reached_beginning: bool, sent_at: datetime
) -> bool:
    """Report whether the audited fill history reaches back past ``sent_at``."""
    if reached_beginning:
        return True
    if oldest_time is None:
        return False
    return oldest_time + SETTLE_TIME <= sent_at.astimezone(UTC)


def _is_not_listed_entry(entry: _Part, client_id: str, symbol: str) -> bool:
    """Report whether an ``orders/status`` entry validly states Kraken does not list the order."""
    status = entry.fields.get("status")
    if not isinstance(status, str) or status.strip().lower() not in _NOT_LISTED_STATUSES:
        return False
    nested = entry.fields.get("order")
    if nested is not None and (not isinstance(nested, dict) or bool(nested)):
        return False
    echoed_cid = entry.fields.get("cliOrdId")
    if echoed_cid is not None and echoed_cid != client_id:
        return False
    echoed_symbol = entry.fields.get("symbol")
    return echoed_symbol is None or (
        isinstance(echoed_symbol, str) and echoed_symbol.upper() == symbol
    )


def _order_identity_matches(entry: _Part, client_id: str, symbol: str) -> Decimal | None:
    """Verify ``entry`` names ``(client_id, symbol)`` and return its valid ``filled`` size."""
    raw_order = entry.fields.get("order")
    if not isinstance(raw_order, dict) or not raw_order:
        return None
    if raw_order.get("cliOrdId") != client_id:
        return None
    raw_symbol = raw_order.get("symbol")
    if not isinstance(raw_symbol, str) or raw_symbol.upper() != symbol:
        return None
    filled = raw_order.get("filled")
    if isinstance(filled, bool) or not isinstance(filled, Decimal) or not filled.is_finite():
        return None
    return filled


def _terminal_unfilled_outcome(entry: _Part, client_id: str, symbol: str) -> tuple[str, str] | None:
    """Return ``(event, reason)`` if ``entry`` proves terminal zero-fill status for ``client_id``.

    Reserves ``EMPTY`` exclusively for Kraken's ``wouldNotReducePosition`` evidence that
    nothing remained to reduce; maps other terminal zero-execution statuses to ``EXPIRED``
    or ``REFUSED`` so blind journal close retries continue while a position may remain open.
    """
    status = entry.fields.get("status")
    if not isinstance(status, str):
        return None
    event = _TERMINAL_UNFILLED_OUTCOMES.get(status.strip().lower())
    if event is None:
        return None
    filled = _order_identity_matches(entry, client_id, symbol)
    return None if filled != 0 else (event, status.strip())


def _terminal_partial_outcome(
    entry: _Part, client_id: str, symbol: str
) -> tuple[str, str, Decimal] | None:
    """Return ``(event, reason, filled)`` when a partially filled order reached terminal status."""
    status = entry.fields.get("status")
    if not isinstance(status, str):
        return None
    event = _TERMINAL_PARTIAL_OUTCOMES.get(status.strip().lower())
    if event is None:
        return None
    filled = _order_identity_matches(entry, client_id, symbol)
    return None if filled is None or filled <= 0 else (event, status.strip(), filled)


def _inspect_closing_status(
    sent: KeeperRecord, reply: _Part
) -> tuple[KeeperRecord | None, datetime, bool, tuple[str, str, Decimal] | None]:
    """Extract an immediate terminal record, partial-terminal status, or not-listed flag."""
    symbol = _SYMBOLS[sent.order.scope.instrument]
    client_id = sent.order.client_order_id
    server_time = reply.time("serverTime")
    orders = reply.rows("orders")
    if len(orders) == 1:
        terminal = _terminal_unfilled_outcome(orders[0], client_id, symbol)
        if terminal is not None:
            event, reason = terminal
            return (
                KeeperRecord(sent.order, event, sent.side, _NOTHING, server_time, reason=reason),
                server_time,
                False,
                None,
            )
        partial = _terminal_partial_outcome(orders[0], client_id, symbol)
        if partial is not None:
            return None, server_time, False, partial
    is_absent = not orders or (
        len(orders) == 1 and _is_not_listed_entry(orders[0], client_id, symbol)
    )
    return None, server_time, is_absent, None


@dataclass(frozen=True, slots=True)
class _FillHistoryScan:
    """Result of one bounded historical ``fills`` pagination pass."""

    server_time: datetime
    rows: list[_Part]
    oldest_covered: datetime | None
    reached_beginning: bool
    next_cursor: tuple[datetime, str, datetime] | None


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

        def matches_key(returned: str) -> bool:
            """Compare an echoed key against this venue's signing key without storing secrets."""
            return compare_digest(returned.encode("utf-8"), api_key.encode("utf-8"))

        self._clock = clock
        self._make_client = make_client
        self._matches_key = matches_key
        self._is_closed = False
        self._fill_scan_cursors: dict[str, tuple[datetime, str, datetime]] = {}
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
        rows = reply.rows_of("openPositions", symbol)
        if len(rows) > 1:
            raise reply.error("the contract has more than one position")
        size = _signed_size(rows[0]) if rows else _NOTHING
        return KeeperPosition(size, read_at, reply.time("serverTime"), repeats=1)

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
        _, tickers = await self._read("tickers", symbol)
        ticker = tickers.part("ticker")
        if not ticker.is_about(symbol):
            raise ticker.error("the price belongs to another contract")
        return KeeperAccount(
            read_at=read_at,
            open_orders=len(orders.rows_of("openOrders", symbol)),
            equity_usd=accounts.part("accounts").part("flex").number("portfolioValue"),
            last_price=ticker.amount("last"),
            price_at=ticker.time("lastTime"),
        )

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

    async def reconcile_closings(
        self, closings: Collection[KeeperRecord]
    ) -> tuple[KeeperRecord, ...]:
        """Seek exact terminal venue evidence for unanswered or partially filled closings.

        Queries ``orders/status`` first and ``fills`` (with bounded resumable ``lastFillTime``
        historical pagination) strictly afterward so a fill arriving between the two reads
        cannot be missed. Emits ``EMPTY`` only on explicit ``wouldNotReducePosition``; emits
        ``REFUSED``/``EXPIRED`` on other explicit terminal statuses (including partial-fill
        cancellations after collecting fills); and emits ``EXPIRED`` on not-listed absence
        only when the closing record persisted an explicit ``processBefore`` deadline, both
        status and fills server timestamps passed that deadline, and validated fill history
        reached back past the order's send timestamp.

        Args:
            closings: Unanswered or partially filled closing ``SENT`` records to reconcile.

        Returns:
            Proven fill, ``EMPTY``, ``REFUSED``, or ``EXPIRED`` records.

        Raises:
            KeeperVenueError: When the initial fills query fails.
        """
        if not closings:
            return ()
        settled, pending = await self._check_closing_statuses(closings)
        if not pending:
            return tuple(settled)
        resume_from = (
            self._fill_scan_cursors.get(pending[0][0].order.client_order_id)
            if len(pending) == 1
            else None
        )
        earliest_sent = min(item[0].happened_at for item in pending)
        scan = await self._read_fills_history(earliest_sent, resume_from=resume_from)
        by_cid = {sent.order.client_order_id: sent for sent, _, _, _ in pending}
        found_fills = [
            _read_fill(row, by_cid[name].order)
            for row in scan.rows
            if isinstance((name := row.fields.get("cliOrdId")), str) and name in by_cid
        ]
        settled.extend(found_fills)
        settled.extend(self._settle_pending_closings(pending, found_fills, scan))
        return tuple(settled)

    async def _check_closing_statuses(self, closings: Collection[KeeperRecord]) -> tuple[
        list[KeeperRecord],
        list[tuple[KeeperRecord, datetime | None, bool, tuple[str, str, Decimal] | None]],
    ]:
        """Query ``orders/status`` for every closing order and separate immediate terminals."""
        settled: list[KeeperRecord] = []
        pending: list[
            tuple[KeeperRecord, datetime | None, bool, tuple[str, str, Decimal] | None]
        ] = []
        for sent in closings:
            if sent.order.scope.instrument not in _SYMBOLS:
                continue
            status_reply = await self._read_order_status(sent.order.client_order_id)
            if status_reply is None:
                pending.append((sent, None, False, None))
                continue
            terminal, status_time, is_absent, partial = _inspect_closing_status(sent, status_reply)
            if terminal is not None:
                self._fill_scan_cursors.pop(sent.order.client_order_id, None)
                settled.append(terminal)
            else:
                pending.append((sent, status_time, is_absent, partial))
        return settled, pending

    def _settle_pending_closings(
        self,
        pending: Sequence[
            tuple[KeeperRecord, datetime | None, bool, tuple[str, str, Decimal] | None]
        ],
        found_fills: Sequence[KeeperRecord],
        scan: _FillHistoryScan,
    ) -> list[KeeperRecord]:
        """Emit terminal partial/absence records and advance or clear resumable cursors."""
        filled_by_cid: dict[str, Decimal] = {}
        for fill in found_fills:
            cid = fill.order.client_order_id
            filled_by_cid[cid] = filled_by_cid.get(cid, _NOTHING) + fill.size
        settled: list[KeeperRecord] = []
        for sent, checked_at, is_absent, partial in pending:
            cid = sent.order.client_order_id
            observed_filled = filled_by_cid.get(cid, _NOTHING)
            if partial is not None and checked_at is not None:
                if observed_filled >= partial[2]:
                    self._fill_scan_cursors.pop(cid, None)
                    settled.append(
                        KeeperRecord(
                            sent.order,
                            partial[0],
                            sent.side,
                            _NOTHING,
                            checked_at,
                            reason=partial[1],
                        )
                    )
                continue
            if observed_filled >= sent.size:
                self._fill_scan_cursors.pop(cid, None)
                continue
            if not is_absent or checked_at is None:
                continue
            deadline = parse_close_deadline(sent.reason)
            if deadline is None or checked_at <= deadline or scan.server_time <= deadline:
                continue
            if _fills_cover_sent_at(scan.oldest_covered, scan.reached_beginning, sent.happened_at):
                self._fill_scan_cursors.pop(cid, None)
                settled.append(
                    KeeperRecord(
                        sent.order,
                        EXPIRED,
                        sent.side,
                        _NOTHING,
                        checked_at,
                        reason="not_found_after_deadline",
                    )
                )
            elif scan.next_cursor is not None:
                self._fill_scan_cursors[cid] = scan.next_cursor
        return settled

    async def _read_fills_history(
        self,
        earliest_sent: datetime,
        *,
        resume_from: tuple[datetime, str, datetime] | None = None,
    ) -> _FillHistoryScan:
        """Read fills and paginate backwards via ``lastFillTime``, resuming across passes."""
        collected: list[_Part] = []
        seen_ids: set[str] = set()
        if resume_from is not None:
            cursor_dt: datetime | None = resume_from[0]
            fills_server_time = resume_from[2]
            oldest_covered: datetime | None = cursor_dt
            resumed = await self._read_fills_page(resume_from[1])
            if resumed is None:
                return _FillHistoryScan(
                    fills_server_time, collected, oldest_covered, False, resume_from
                )
            page_rows = resumed.rows("fills")
            last_cursor: tuple[datetime, str, datetime] | None = resume_from
        else:
            _, first_reply = await self._read("fills")
            fills_server_time = first_reply.time("serverTime")
            page_rows = first_reply.rows("fills")
            cursor_dt = None
            oldest_covered = None
            last_cursor = None
        for page_index in range(_MAX_FILL_HISTORY_PAGES):
            valid, page_oldest_dt, page_oldest_raw = _validate_fills_page(page_rows, cursor_dt)
            if not valid:
                return _FillHistoryScan(fills_server_time, collected, None, False, None)
            _append_unique_fills(page_rows, collected, seen_ids)
            if len(page_rows) < _FILLS_PAGE_SIZE:
                covered = page_oldest_dt if page_oldest_dt is not None else oldest_covered
                return _FillHistoryScan(fills_server_time, collected, covered, True, None)
            assert page_oldest_dt is not None and page_oldest_raw is not None
            cursor_dt = page_oldest_dt
            oldest_covered = page_oldest_dt
            last_cursor = (page_oldest_dt, page_oldest_raw, fills_server_time)
            if page_oldest_dt + SETTLE_TIME <= earliest_sent.astimezone(UTC):
                return _FillHistoryScan(fills_server_time, collected, oldest_covered, False, None)
            if page_index + 1 < _MAX_FILL_HISTORY_PAGES:
                next_reply = await self._read_fills_page(page_oldest_raw)
                if next_reply is None:
                    return _FillHistoryScan(
                        fills_server_time, collected, oldest_covered, False, last_cursor
                    )
                page_rows = next_reply.rows("fills")
        return _FillHistoryScan(fills_server_time, collected, oldest_covered, False, last_cursor)

    async def verify_order_absent(
        self, client_order_id: str, instrument: str
    ) -> tuple[bool, datetime | None]:
        """Authoritatively verify ``client_order_id`` is absent from Kraken status, open orders, and fills.

        Used exclusively for operator cutover recovery of legacy unbounded closing orders.

        Args:
            client_order_id: Client order UUID to verify absent at Kraken.
            instrument: Canonical keeper perpetual contract.

        Returns:
            Tuple of ``(True, server_time)`` only when ``orders/status`` confirms not listed,
            ``openorders`` does not contain ``client_order_id``, and ``fills`` has no match.
        """
        if instrument not in _SYMBOLS:
            return False, None
        symbol = _SYMBOLS[instrument]
        status_reply = await self._read_order_status(client_order_id)
        if status_reply is None:
            return False, None
        server_time = status_reply.time("serverTime")
        orders = status_reply.rows("orders")
        is_absent = not orders or (
            len(orders) == 1 and _is_not_listed_entry(orders[0], client_order_id, symbol)
        )
        if not is_absent:
            return False, None
        _, open_reply = await self._read("openorders")
        for row in open_reply.rows("openOrders"):
            if row.fields.get("cliOrdId") == client_order_id:
                return False, None
        _, fills_reply = await self._read("fills")
        for row in fills_reply.rows("fills"):
            if row.fields.get("cliOrdId") == client_order_id:
                return False, None
        return True, server_time

    async def _read_fills_page(self, last_fill_time: str) -> _Part | None:
        """Fetch one historical ``fills`` page before ``last_fill_time``, returning None on error."""

        def ask(client: FuturesClient) -> Response:
            """Request one historical Kraken Futures fills page."""
            return _request_with_query(client, "fills", {"lastFillTime": last_fill_time})

        response = await self._call("fills", "private_idempotent_read", ask)
        if isinstance(response, _NoReply):
            return None
        try:
            return _open_reply("fills", response)
        except KeeperVenueError:
            return None

    async def _read_order_status(self, client_order_id: str) -> _Part | None:
        """Query ``orders/status`` for one client order ID, returning None on any error."""

        def post(client: FuturesClient) -> Response:
            """Query Kraken Futures order status for one client order ID."""
            return _request(client, "POST", "orders/status", {"cliOrdIds": [client_order_id]})

        response = await self._call("orders/status", "private_idempotent_read", post)
        if isinstance(response, _NoReply):
            return None
        try:
            return _open_reply("orders/status", response)
        except KeeperVenueError:
            return None

    async def read_account_uid(self) -> str:
        """Verify the loaded API key directly with Kraken and return its native account UID.

        Verifies the echoed ``apiKey`` in memory with constant-time comparison before
        extracting ``accountUid`` and never logs or quotes the response body.

        Returns:
            Canonical Kraken Futures native account UUID belonging to the signing key.

        Raises:
            KeeperVenueError: If the key check fails, echoes another key, or lacks a valid UUID.
        """

        def ask(client: FuturesClient) -> Response:
            """Request the signed key identity check from Kraken Futures."""
            return _request(client, "GET", _KEY_CHECK_PATH, is_private=True)

        response = await self._call("api-keys/check", "private_idempotent_read", ask)
        if isinstance(response, _NoReply):
            raise KeeperVenueError(f"api-keys/check: no reply, {response.error}")
        if response.status_code != HTTPStatus.OK:
            raise KeeperVenueError("api-keys/check: the HTTP status is not OK")
        decoded = _decode(response.content)
        if not isinstance(decoded, dict):
            raise KeeperVenueError("api-keys/check: the reply is not a JSON object")
        returned_key = decoded.get("apiKey")
        if not isinstance(returned_key, str) or not self._matches_key(returned_key):
            raise KeeperVenueError("api-keys/check: echoed key does not match the loaded key")
        account_uid = decoded.get("accountUid")
        if not isinstance(account_uid, str):
            raise KeeperVenueError("api-keys/check: accountUid is missing")
        try:
            return str(UUID(account_uid))
        except ValueError:
            raise KeeperVenueError("api-keys/check: accountUid is not a UUID") from None

    async def send(
        self, record: KeeperRecord, *, expires_at: datetime | None = None
    ) -> KeeperAnswer:
        """Send one live order and wait for Kraken's reply.

        An opening order that couldn't leave within the send window or before its request
        expiry is dropped. If a first try failed before that, the order doesn't count as
        dropped but as unknown. A closing order leaves at any age, as long as its turn comes
        within the time limit. After that limit or a cancellation nobody knows whether the
        order has left.

        Args:
            record: The ``sent`` record of the order.
            expires_at: Optional hard request expiry clamping an opening order's deadline.

        Returns:
            What Kraken did with the order, as far as that is certain.

        Raises:
            ValueError: The record must not be sent. It isn't ``sent`` or not ``live``, its
                contract is unknown, or it opens more than the contract allows. Or there is
                no private egress identity.
        """
        symbol = _check_sendable(record)
        _check_identity()
        tries: list[datetime] = []

        def post(client: FuturesClient) -> Response | None:
            """Count the try and send the order."""
            tries.append(self._clock())
            return self._post_order(client, record, symbol, expires_at=expires_at)

        response = await self._call("sendorder", "private_mutation", post)
        if isinstance(response, _NoReply):
            logger.warning("sendorder: no reply, {}", response.error)
            return KeeperAnswer(None, NO_REPLY)
        now = self._clock()
        if response is None and len(tries) > 1:
            logger.warning("sendorder: the first route failed, and it was too late for another")
            return KeeperAnswer(None, NO_REPLY)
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
        *,
        expires_at: datetime | None = None,
    ) -> Response | None:
        """Send an order now, or return None if its turn came too late.

        This runs once more when the first route failed before anything was sent, so the time
        is checked for every try and each one gets its own deadline.
        """
        now = self._clock()
        if record.order.purpose == "open" and (
            now - record.happened_at > SEND_WINDOW
            or (expires_at is not None and now.astimezone(UTC) >= expires_at.astimezone(UTC))
        ):
            return None
        if (
            record.order.purpose == "close"
            and expires_at is not None
            and now.astimezone(UTC) >= expires_at.astimezone(UTC)
        ):
            return None
        return _request(
            client, "POST", "sendorder", _order_form(record, symbol, now, expires_at=expires_at)
        )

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
            return _NoReply(type(error).__name__)
        finally:
            if running.running() and thread is self._thread:
                thread.shutdown(wait=False)
                if not self._is_closed:
                    self._connect()
