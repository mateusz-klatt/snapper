"""Read fee and funding evidence on Kraken Futures' separate history budget.

The documented execution response nests the execution UID, quantity, price, order and fee
under ``event.execution.execution``. The order has an account UID, tradeable, direction
and client ID. The execution example shows no fee currency.
https://docs.kraken.com/api-reference/account-history/get-execution-events

The REST account log example shows ``execution``, ``fee`` and ``collateral``; the
account-log feed documents ``collateral`` as the entry's currency and ``execution``
as the associated execution UID. Require corroborating USD futures trade entries.
Entries of the account log that Kraken sent us named the currency as ``asset`` instead.
:mod:`snapper.infrastructure.exchanges.kraken_futures_funding_log` judges the funding.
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
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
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
from loguru import logger

from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.core.futures_keeper_funding import RoundFunding
from snapper.core.futures_target_keeper import MAX_CLOCK_GAP
from snapper.core.futures_target_keeper import SETTLE_TIME
from snapper.core.futures_target_keeper import KeeperOrderState
from snapper.core.futures_target_keeper import KeeperRound
from snapper.data.futures_keeper_loss_store import keeper_account_digest
from snapper.infrastructure.exchanges.kraken_futures_funding_log import BOOKING_DELAY
from snapper.infrastructure.exchanges.kraken_futures_funding_log import FundingLogEntry
from snapper.infrastructure.exchanges.kraken_futures_funding_log import FundingLogError
from snapper.infrastructure.exchanges.kraken_futures_funding_log import OwnExecution
from snapper.infrastructure.exchanges.kraken_futures_funding_log import RoundTrades
from snapper.infrastructure.exchanges.kraken_futures_funding_log import full_hour_from
from snapper.infrastructure.exchanges.kraken_futures_funding_log import is_contract
from snapper.infrastructure.exchanges.kraken_futures_funding_log import judge_round_funding
from snapper.infrastructure.network.egress_exceptions import AllRoutesQuarantinedError
from snapper.infrastructure.network.pooled_httpx_transport import PooledAsyncTransport

_HOST = {"production": "futures.kraken.com", "demo": "demo-futures.kraken.com"}
_SYMBOL = {"BTC-USD-PERP": "PF_XBTUSD", "ETH-USD-PERP": "PF_ETHUSD"}
_EXECUTION_COUNT = 100
_MAX_EXECUTION_PAGES = 4
_LOG_COUNT = 50
_FUNDING_LOG_COUNT = 500
_MAX_FUNDING_LOG_PAGES = 10
_BALANCE_DECIMALS = 8
_REFUSALS = frozenset(
    {
        "accountInactive",
        "apiLimitExceeded",
        "nonceBelowThreshold",
        "nonceDuplicate",
        "requiredArgumentMissing",
        "Server Error",
        "Unavailable",
        "unknownError",
    }
)
_MAX_WINDOW = timedelta(hours=48)
_PADDING = SETTLE_TIME + MAX_CLOCK_GAP
_LOOKUP_TIMEOUT = 15.0
_HOUR = timedelta(hours=1)
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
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
    """Kraken's answer doesn't prove what was asked. The text names no private value."""


@dataclass(frozen=True, slots=True)
class _Window:
    """Execution bounds in Kraken's milliseconds and the native contract symbol."""

    since: int
    before: int
    symbol: str


def _object(raw: object) -> dict[str, object]:
    """Require a JSON object at the next level of the response."""
    if not isinstance(raw, dict):
        raise _IncompleteHistoryError("an object is missing")
    return cast(dict[str, object], raw)


def _text(raw: object) -> str:
    """Require a nonempty string from the response."""
    if not isinstance(raw, str) or not raw:
        raise _IncompleteHistoryError("a text is missing")
    return raw


def _refusal(raw: object) -> str:
    """Repeat only a documented code, because any other text can hold private values."""
    return raw if isinstance(raw, str) and raw in _REFUSALS else "another reason"


def _decimal(raw: object) -> Decimal:
    """Read a finite Kraken decimal without passing through a binary float."""
    if type(raw) not in (str, int, Decimal):
        raise _IncompleteHistoryError("a number is missing")
    value = Decimal(cast(str | int | Decimal, raw))
    if not value.is_finite():
        raise _IncompleteHistoryError("a number isn't finite")
    return value


def _rows(page: dict[str, object], field: str) -> list[object]:
    """Require an array even on an empty page."""
    raw = page.get(field)
    if not isinstance(raw, list):
        raise _IncompleteHistoryError(f"the list of {field} is missing")
    return cast(list[object], raw)


def _continuation(page: dict[str, object], header: str | None) -> str | None:
    """Resolve Kraken's documented header and body tokens consistently."""
    body = page.get("continuationToken")
    if body is None:
        return header
    token = _text(body)
    if header is not None and header != token:
        raise _IncompleteHistoryError("the next page has two names")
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
                raise _IncompleteHistoryError(f"Kraken answered HTTP {response.status_code}")
            page = _object(
                json.loads(await response.aread(), parse_float=Decimal, parse_constant=Decimal)
            )
            if page.get("error") == "authenticationError":
                raise HistoryAccessDeniedError
            if response.status_code != HTTPStatus.OK:
                raise _IncompleteHistoryError(f"Kraken refused: {_refusal(page.get('error'))}")
            account = _text(page.get("accountUid"))
            if keeper_account_digest(account, self.environment) != self.account_digest:
                raise _IncompleteHistoryError("another account answered")
            token = _continuation(page, response.headers.get("Next-Continuation-Token"))
        finally:
            await response.aclose()
        return page, account, token


@asynccontextmanager
async def _open_history(
    credential: KrakenHistoryCredential, account_digest: str
) -> AsyncIterator[_History]:
    """Open the read-only session, with one time limit for everything that it reads."""
    secret = b64decode(credential.secret, validate=True)
    async with (
        asyncio.timeout(_LOOKUP_TIMEOUT),
        PooledAsyncTransport(
            default_exchange_tag="kraken_futures", traffic_class="private"
        ) as transport,
    ):
        yield _History(transport, credential.environment, credential.key, secret, account_digest)


def _window(since: datetime, until: datetime, round_: KeeperRound) -> _Window:
    """Write the bounds in Kraken's milliseconds, including the last one."""
    symbol = _SYMBOL[round_.first.scope.instrument]
    return _Window(int(since.timestamp() * 1000), int(until.timestamp() * 1000) + 1, symbol)


def _orders(round_: KeeperRound) -> dict[str, KeeperOrderState]:
    """Return every order of a round by the ID that Kraken got with it."""
    return {state.order.client_order_id: state for state in (*round_.openings, *round_.closings)}


def _matching_execution(
    row: object, account: str, window: _Window, orders: dict[str, KeeperOrderState]
) -> tuple[str, OwnExecution] | None:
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
    size, price = (_decimal(execution.get(key)) for key in ("quantity", "price"))
    if type(stamp) is not int or not window.since <= stamp < window.before:
        raise _IncompleteHistoryError("an execution has a wrong time")
    if size <= 0 or price <= 0:
        raise _IncompleteHistoryError("an execution has a wrong size or price")
    return _text(execution.get("uid")), OwnExecution(
        order_id=client_id,
        side=orders[client_id].side,
        executed_at=_EPOCH + timedelta(milliseconds=stamp),
        size=size,
        price=price,
        fee=_decimal(_object(execution.get("orderData")).get("fee")),
    )


def _collect_executions(
    rows: list[object],
    account: str,
    window: _Window,
    orders: dict[str, KeeperOrderState],
    found: dict[str, OwnExecution],
) -> None:
    """Merge Kraken execution IDs across pages and reject contradictory duplicates."""
    for row in rows:
        match = _matching_execution(row, account, window, orders)
        if match is not None:
            uid, fill = match
            if found.setdefault(uid, fill) != fill:
                raise _IncompleteHistoryError("one execution came with different values")


async def _executions(
    history: _History, window: _Window, orders: dict[str, KeeperOrderState]
) -> dict[str, OwnExecution]:
    """Read a bounded sequence of execution pages and fail if it cannot be exhausted."""
    params: dict[str, str | int] = {
        "since": window.since,
        "before": window.before,
        "sort": "asc",
        "tradeable": window.symbol,
        "count": _EXECUTION_COUNT,
    }
    found: dict[str, OwnExecution] = {}
    tokens: set[str] = set()
    for _ in range(_MAX_EXECUTION_PAGES):
        page, account, token = await history.get("executions", params)
        rows = _rows(page, "elements")
        if (
            type(page.get("len")) is not int
            or page["len"] != len(rows)
            or len(rows) > _EXECUTION_COUNT
        ):
            raise _IncompleteHistoryError("a page of executions has a wrong length")
        _collect_executions(rows, account, window, orders, found)
        if token is None and len(rows) < _EXECUTION_COUNT:
            return found
        if not token or token in tokens or not rows:
            raise _IncompleteHistoryError("the executions have no next page")
        tokens.add(token)
        params["continuation_token"] = token
    raise _IncompleteHistoryError("there are too many executions")


def _covers_orders(found: dict[str, OwnExecution], orders: dict[str, KeeperOrderState]) -> bool:
    """Require each order's full recorded fill, including explicit zero-fill outcomes."""
    totals = dict.fromkeys(orders, _ZERO)
    for fill in found.values():
        totals[fill.order_id] += fill.size
    return bool(found) and all(totals[key] == order.executed for key, order in orders.items())


async def _usd_fees(history: _History, window: _Window, found: dict[str, OwnExecution]) -> Decimal:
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
    orders = _orders(round_)
    since = min(state.sent_at for state in orders.values()) - _PADDING
    before = max(finished, round_.last_sent_at) + _PADDING
    if before - since > _MAX_WINDOW:
        return None
    if any(order.outcome is None and order.executed != order.size for order in orders.values()):
        return None
    if round_.has_unknown_result:
        return None
    window = _window(since, before, round_)
    try:
        async with _open_history(credential, account_digest) as history:
            found = await _executions(history, window, orders)
            return (
                await _usd_fees(history, window, found) if _covers_orders(found, orders) else None
            )
    except AllRoutesQuarantinedError, HTTPError, DecimalException, TimeoutError, ValueError:
        return None


def _name(raw: object) -> str:
    """Read an optional name in capital letters, empty without one."""
    return _text(raw).upper() if raw else ""


def _amount(raw: object) -> Decimal:
    """Read an optional amount, zero without one."""
    return _ZERO if raw is None else _decimal(raw)


def _balance(raw: object, asset: str) -> Decimal:
    """Read a balance, or the size of a position, without the noise of a binary fraction.

    Only a position has to name it in every entry. Money without it stays unexplained.
    """
    return round(_decimal(raw) if is_contract(asset) else _amount(raw), _BALANCE_DECIMALS)


def _log_entry(raw: object) -> FundingLogEntry:
    """Read the fields of one account log entry that tell its funding and its owner."""
    row = _object(raw)
    entry_id, execution, funding = (row.get(key) for key in ("id", "execution", "realized_funding"))
    booked_at = datetime.fromisoformat(_text(row.get("date")))
    if type(entry_id) is not int or booked_at.tzinfo is None:
        raise _IncompleteHistoryError("an entry has no ID or no time zone")
    asset = _name(row.get("asset"))
    return FundingLogEntry(
        entry_id=entry_id,
        booked_at=booked_at.astimezone(UTC),
        kind=_text(row.get("info")).lower(),
        contract=_name(row.get("contract")),
        asset=asset,
        collateral=_name(row.get("collateral")),
        execution=_text(execution) if execution else "",
        old_balance=_balance(row.get("old_balance"), asset),
        new_balance=_balance(row.get("new_balance"), asset),
        profit=_amount(row.get("realized_pnl")),
        fee=_amount(row.get("fee")),
        funding=None if funding is None else _decimal(funding),
    )


async def _account_log(history: _History, window: _Window) -> list[FundingLogEntry]:
    """Read the whole account log of a window and fail if it can't be exhausted.

    Kraken names no continuation for it, so the next page begins after the last ID. That
    needs a full page in rising order, and a next page that doesn't go back behind it.
    """
    params: dict[str, str | int] = {
        "since": window.since,
        "before": window.before,
        "sort": "asc",
        "count": _FUNDING_LOG_COUNT,
    }
    found: list[FundingLogEntry] = []
    cursor = 0
    for _ in range(_MAX_FUNDING_LOG_PAGES):
        page, _, token = await history.get("account-log", params)
        rows = [_log_entry(raw) for raw in _rows(page, "logs")]
        ids = [row.entry_id for row in rows]
        if token is not None:
            raise _IncompleteHistoryError("the account log has pages of another kind")
        if min(ids, default=cursor) < cursor:
            raise _IncompleteHistoryError("the account log goes back")
        found.extend(rows)
        if len(rows) < _FUNDING_LOG_COUNT:
            return found
        if ids != sorted(ids):
            raise _IncompleteHistoryError("a full page of the account log isn't in order")
        cursor = ids[-1] + 1
        params["from"] = cursor
    raise _IncompleteHistoryError("the account log is too long")


async def _judge_funding(
    history: _History, round_: KeeperRound, since: datetime, until: datetime
) -> FundingVerdict:
    """Read the round's executions and the account log, and judge what they prove."""
    window, orders = _window(since, until, round_), _orders(round_)
    executions = await _executions(history, window, orders)
    if not _covers_orders(executions, orders):
        return FundingVerdict("partial", "execution_missing")
    trades = RoundTrades(window.symbol, executions, round_.finished_at is not None)
    return judge_round_funding(await _account_log(history, window), trades, until)


async def read_round_funding(
    round_: KeeperRound, account_digest: str, credential: KrakenHistoryCredential, now: datetime
) -> RoundFunding | None:
    """Read the funding that Kraken has booked for a live round so far.

    The log is read from the full hour before the first order on, and for a finished round
    until the first full hour after its end. Another round or somebody else can have traded
    the contract in these hours.

    Args:
        round_: The round as the journal knows it. At least one order executed something.
        account_digest: Existing binding of the executor's Kraken account and environment.
        credential: Stored Kraken Futures credential and its selected environment.
        now: Our clock before the first request.

    Returns:
        What the log proves, or None when Kraken didn't answer, answered for another account,
        or contradicted itself.

    Raises:
        HistoryAccessDeniedError: Kraken rejected authentication or access to history.
    """
    first, finished = round_.first, round_.finished_at
    begin = min(state.sent_at for state in round_.openings) - MAX_CLOCK_GAP
    since = full_hour_from(begin) - _HOUR
    until = now if finished is None else min(now, full_hour_from(finished) + BOOKING_DELAY)
    try:
        async with _open_history(credential, account_digest) as history:
            verdict = await _judge_funding(history, round_, since, until)
    except (
        AllRoutesQuarantinedError,
        HTTPError,
        DecimalException,
        TimeoutError,
        ValueError,
    ) as error:
        is_ours = isinstance(error, (FundingLogError, _IncompleteHistoryError))
        detail = str(error) if is_ours else type(error).__name__
        logger.warning("Futures funding: reading {} failed: {}", first.client_order_id, detail)
        return None
    return RoundFunding(
        round_public_id=first.client_order_id,
        wallet_public_id=first.scope.wallet_public_id,
        instrument=first.scope.instrument,
        account_digest=account_digest,
        verdict=verdict,
        covered_from=since,
        covered_until=until,
        observed_at=now,
    )
