"""Read fee evidence on Kraken Futures' separate history budget.

The documented execution response nests the execution UID, quantity, order and fee
under ``event.execution.execution``. The order has an account UID, tradeable, direction
and client ID. The execution example shows no fee currency.
https://docs.kraken.com/api-reference/account-history/get-execution-events

The REST account log example shows ``execution``, ``fee`` and ``collateral``; the
account-log feed documents ``collateral`` as the entry's currency and ``execution``
as the associated execution UID. Require corroborating USD futures trade entries.
https://docs.kraken.com/api-reference/account-history/get-account-log
https://docs.kraken.com/exchange/api-reference/futures-websocket/account_log

The history connection sends no nonce, which Kraken documents as optional. Its
limited GET requests use a separate private egress transport and history budget.
https://docs.kraken.com/exchange/guides/futures/rest
https://docs.kraken.com/exchange/guides/futures/ratelimits
"""

import asyncio
import json
from base64 import b64decode
from base64 import b64encode
from dataclasses import dataclass
from dataclasses import field
from datetime import timedelta
from decimal import Decimal
from decimal import DecimalException
from enum import StrEnum
from hashlib import sha256
from hmac import digest
from http import HTTPStatus
from typing import cast
from urllib.parse import quote
from urllib.parse import urlencode

from httpx import HTTPError
from httpx import Request

from snapper.core.futures_target_keeper import MAX_CLOCK_GAP
from snapper.core.futures_target_keeper import SETTLE_TIME
from snapper.core.futures_target_keeper import KeeperOrderState
from snapper.core.futures_target_keeper import KeeperRound
from snapper.data.futures_keeper_loss_store import keeper_account_digest
from snapper.infrastructure.network.egress_exceptions import AllRoutesQuarantinedError
from snapper.infrastructure.network.pooled_httpx_transport import PooledAsyncTransport

_HOST = {"production": "futures.kraken.com", "demo": "demo-futures.kraken.com"}
_SYMBOL = {"BTC-USD-PERP": "PF_XBTUSD", "ETH-USD-PERP": "PF_ETHUSD"}
_EXECUTION_COUNT = 100
_MAX_EXECUTION_PAGES = 4
_LOG_COUNT = 50
_MAX_WINDOW = timedelta(hours=48)
_PADDING = SETTLE_TIME + MAX_CLOCK_GAP
_LOOKUP_TIMEOUT = 15.0
_ZERO = Decimal(0)


class KrakenHistoryEnvironment(StrEnum):
    """Kraken Futures hosts supported by the history command."""

    PRODUCTION = "production"
    DEMO = "demo"


@dataclass(frozen=True, slots=True)
class KrakenHistoryCredential:
    """The wallet's credential with its key and secret excluded from representations."""

    environment: KrakenHistoryEnvironment
    key: str = field(repr=False)
    secret: str = field(repr=False)


class HistoryAccessDeniedError(Exception):
    """Kraken refused authentication or permission to read account history."""


class _IncompleteHistoryError(ValueError):
    """The bounded lookup cannot establish a real fee."""


@dataclass(frozen=True, slots=True)
class _Window:
    """Execution bounds in Kraken's milliseconds and the native contract symbol."""

    since: int
    before: int
    symbol: str


@dataclass(frozen=True, slots=True)
class _Execution:
    """The fee and filled quantity attributed to one keeper client order ID."""

    client_id: str
    quantity: Decimal
    fee: Decimal


def _object(raw: object) -> dict[str, object]:
    """Require a JSON object at the next level of the response."""
    if not isinstance(raw, dict):
        raise _IncompleteHistoryError
    return cast(dict[str, object], raw)


def _text(raw: object) -> str:
    """Require a nonempty string from the response."""
    if not isinstance(raw, str) or not raw:
        raise _IncompleteHistoryError
    return raw


def _decimal(raw: object) -> Decimal:
    """Read a finite Kraken decimal without passing through a binary float."""
    if type(raw) not in (str, int, Decimal):
        raise _IncompleteHistoryError
    value = Decimal(cast(str | int | Decimal, raw))
    if not value.is_finite():
        raise _IncompleteHistoryError
    return value


def _rows(page: dict[str, object], field: str) -> list[object]:
    """Require an array even on an empty page."""
    raw = page.get(field)
    if not isinstance(raw, list):
        raise _IncompleteHistoryError
    return cast(list[object], raw)


def _continuation(page: dict[str, object], header: str | None) -> str | None:
    """Resolve Kraken's documented header and body tokens consistently."""
    body = page.get("continuationToken")
    if body is None:
        return header
    token = _text(body)
    if header is not None and header != token:
        raise _IncompleteHistoryError
    return token


class _History:
    """One read-only HTTPS session for a single bound account and environment."""

    def __init__(
        self,
        transport: PooledAsyncTransport,
        environment: KrakenHistoryEnvironment,
        api_key: str,
        secret: bytes,
        account_digest: str,
    ) -> None:
        """Keep credentials and the expected account binding inside the read."""
        self.transport = transport
        self.environment = environment
        self.api_key = api_key
        self.secret = secret
        self.account_digest = account_digest

    async def get(
        self, endpoint: str, params: dict[str, str | int]
    ) -> tuple[dict[str, object], str, str | None]:
        """Sign the exact encoded query, then check the account and continuation evidence."""
        path = f"/api/history/v3/{endpoint}"
        query = urlencode(params, quote_via=quote)
        checksum = sha256(f"{query}{path}".encode()).digest()
        signature = b64encode(digest(self.secret, checksum, "sha512")).decode()
        url = f"https://{_HOST[self.environment]}{path}?{query}"
        headers = {"APIKey": self.api_key, "Authent": signature}
        response = await self.transport.handle_async_request(Request("GET", url, headers=headers))
        try:
            if response.status_code in {HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN}:
                raise HistoryAccessDeniedError
            if response.status_code not in {HTTPStatus.OK, HTTPStatus.BAD_REQUEST}:
                raise _IncompleteHistoryError
            page = _object(
                json.loads(await response.aread(), parse_float=Decimal, parse_constant=Decimal)
            )
            if page.get("error") == "authenticationError":
                raise HistoryAccessDeniedError
            if response.status_code != HTTPStatus.OK:
                raise _IncompleteHistoryError
            account = _text(page.get("accountUid"))
            if keeper_account_digest(account, self.environment) != self.account_digest:
                raise _IncompleteHistoryError
            token = _continuation(page, response.headers.get("Next-Continuation-Token"))
        finally:
            await response.aclose()
        return page, account, token


def _matching_execution(
    row: object, account: str, window: _Window, orders: dict[str, KeeperOrderState]
) -> tuple[str, _Execution] | None:
    """Return a matching execution UID and fill, omitting other accounts and orders."""
    event = _object(_object(row).get("event"))
    execution = _object(_object(event.get("execution")).get("execution"))
    order = _object(execution.get("order"))
    client_id = order.get("clientId")
    if not isinstance(client_id, str) or client_id not in orders:
        return None
    if (order.get("accountUid"), str(order.get("tradeable")).upper()) != (account, window.symbol):
        return None
    if order.get("direction") != orders[client_id].side.value.capitalize():
        return None
    stamp = execution.get("timestamp")
    quantity = _decimal(execution.get("quantity"))
    if type(stamp) is not int or not window.since <= stamp < window.before or quantity <= 0:
        raise _IncompleteHistoryError
    fee = _decimal(_object(execution.get("orderData")).get("fee"))
    return _text(execution.get("uid")), _Execution(client_id, quantity, fee)


def _collect_executions(
    rows: list[object],
    account: str,
    window: _Window,
    orders: dict[str, KeeperOrderState],
    found: dict[str, _Execution],
) -> None:
    """Merge Kraken execution IDs across pages and reject contradictory duplicates."""
    for row in rows:
        match = _matching_execution(row, account, window, orders)
        if match is not None:
            uid, fill = match
            if found.setdefault(uid, fill) != fill:
                raise _IncompleteHistoryError


async def _executions(
    history: _History, window: _Window, orders: dict[str, KeeperOrderState]
) -> dict[str, _Execution]:
    """Read a bounded sequence of execution pages and fail if it cannot be exhausted."""
    params: dict[str, str | int] = {
        "since": window.since,
        "before": window.before,
        "sort": "asc",
        "tradeable": window.symbol,
        "count": _EXECUTION_COUNT,
    }
    found: dict[str, _Execution] = {}
    tokens: set[str] = set()
    for _ in range(_MAX_EXECUTION_PAGES):
        page, account, token = await history.get("executions", params)
        rows = _rows(page, "elements")
        if (
            type(page.get("len")) is not int
            or page["len"] != len(rows)
            or len(rows) > _EXECUTION_COUNT
        ):
            raise _IncompleteHistoryError
        _collect_executions(rows, account, window, orders, found)
        if token is None and len(rows) < _EXECUTION_COUNT:
            return found
        if not token or token in tokens or not rows:
            raise _IncompleteHistoryError
        tokens.add(token)
        params["continuation_token"] = token
    raise _IncompleteHistoryError


def _covers_orders(found: dict[str, _Execution], orders: dict[str, KeeperOrderState]) -> bool:
    """Require each order's full recorded fill, including explicit zero-fill outcomes."""
    totals = dict.fromkeys(orders, _ZERO)
    for fill in found.values():
        totals[fill.client_id] += fill.quantity
    return bool(found) and all(totals[key] == order.executed for key, order in orders.items())


async def _usd_fees(history: _History, window: _Window, found: dict[str, _Execution]) -> Decimal:
    """Verify the currency of every execution fee using a complete futures trade log page."""
    page, _, token = await history.get(
        "account-log",
        {
            "since": window.since,
            "before": window.before,
            "count": _LOG_COUNT,
            "info": "futures trade",
        },
    )
    rows = _rows(page, "logs")
    if token is not None or len(rows) >= _LOG_COUNT:
        raise _IncompleteHistoryError
    confirmed: set[str] = set()
    for raw in rows:
        row = _object(raw)
        uid = row.get("execution")
        if not isinstance(uid, str) or uid not in found:
            continue
        if row.get("info") != "futures trade" or str(row.get("contract")).upper() != window.symbol:
            continue
        fee = row.get("fee")
        if fee is None:
            continue
        if str(row.get("collateral")).upper() != "USD" or _decimal(fee) != found[uid].fee:
            raise _IncompleteHistoryError
        confirmed.add(uid)
    if confirmed != found.keys():
        raise _IncompleteHistoryError
    return sum((fill.fee for fill in found.values()), _ZERO)


async def read_round_fee(
    round_: KeeperRound,
    account_digest: str,
    credential: KrakenHistoryCredential,
) -> Decimal | None:
    """Return a proven USD fee for a finished live keeper round.

    Args:
        round_: The journal snapshot for one finished live round.
        account_digest: Existing binding for the round's Kraken account and environment.
        credential: Stored Kraken Futures credential and its selected environment.

    Returns:
        The signed fee total in USD, or None when complete evidence is unavailable.

    Raises:
        HistoryAccessDeniedError: Kraken rejected authentication or access to history.
    """
    finished = round_.finished_at
    if finished is None or round_.first.scope.mode != "live":
        return None
    orders = {state.order.client_order_id: state for state in (*round_.openings, *round_.closings)}
    since = min(state.sent_at for state in orders.values()) - _PADDING
    before = max(finished, round_.last_sent_at) + _PADDING
    if before - since > _MAX_WINDOW:
        return None
    if any(order.outcome is None and order.executed != order.size for order in orders.values()):
        return None
    if round_.has_unknown_result:
        return None
    symbol = _SYMBOL[round_.first.scope.instrument]
    window = _Window(int(since.timestamp() * 1000), int(before.timestamp() * 1000) + 1, symbol)
    try:
        secret = b64decode(credential.secret, validate=True)
        async with (
            asyncio.timeout(_LOOKUP_TIMEOUT),
            PooledAsyncTransport(
                default_exchange_tag="kraken_futures", traffic_class="private"
            ) as transport,
        ):
            history = _History(
                transport, credential.environment, credential.key, secret, account_digest
            )
            found = await _executions(history, window, orders)
            return (
                await _usd_fees(history, window, found) if _covers_orders(found, orders) else None
            )
    except AllRoutesQuarantinedError, HTTPError, DecimalException, TimeoutError, ValueError:
        return None
