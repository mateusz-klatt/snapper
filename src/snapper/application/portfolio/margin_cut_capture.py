"""Read what a Kraken Spot account holds, as the raw material of one cash cut.

The cash comparison needs the account at one moment: every balance in Kraken's own
words, and proof that no margin position and no open order is involved. The stored
account snapshot can't serve for this. It keeps converted numbers under Snapper's
names, and says nothing about open orders.

One attempt reads strictly one thing after the other: which account the key belongs
to, the local execution watermark, the extended balances, the trade balance, the open
margin positions, the open orders, and the watermark again. The first read that fails
ends the attempt with a reason, and nothing half read is kept.

Every attempt belongs to one key. The client has to prove that it uses the expected
revision of a live Spot key, and the watermark is read for exactly that wallet.

Trading goes first. A read starts only while no order and no other private call needs
the connection, and the pauses between the reads hold nobody up. Kraken takes the
requests of a key one at a time, though. So an order that arrives while a read is
under way waits for that one answer, as it does behind every other background read.
The client gives each of these five reads one 1.75-second network deadline,
including connection setup and the response body. The order never waits for a retry
of that read. The separate deadline for the whole attempt includes pacing and waits
for other users of the key.

A capture proves nothing alone, because something can move between two reads. The
ledger has to show that nothing was posted in that time
(:func:`~snapper.application.portfolio.margin_native_window.check_cut_timing`).
"""

import asyncio
import json
import re
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from math import isfinite
from typing import Protocol

from loguru import logger

from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.config.credentials import CredentialVersion
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenAccountReply
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance

_AMOUNT = re.compile(r"[0-9]+(?:\.[0-9]+)?")
_TIME_LIMIT = timedelta(seconds=45)
"""Longest attempt. Beside the loss guard and frequent orders, none took over 37 in a simulation."""
_LOOK_AGAIN_SECONDS = 0.25
_LIVE_SPOT = ("kraken", "live", "production")
_wait = asyncio.sleep
_MAX_OPEN_INVENTORY_BYTES = 64 * 1024
_POSITION_FIELDS = frozenset(
    {
        "ordertxid",
        "posstatus",
        "pair",
        "type",
        "ordertype",
        "time",
        "vol",
        "vol_closed",
        "cost",
        "fee",
        "margin",
        "terms",
        "rollovertm",
        "oflags",
    }
)
_ORDER_FIELDS = frozenset(
    {
        "status",
        "opentm",
        "starttm",
        "expiretm",
        "vol",
        "vol_exec",
        "cost",
        "fee",
        "price",
        "stopprice",
        "limitprice",
        "oflags",
        "timeinforce",
    }
)
_ORDER_TERMS = frozenset({"pair", "type", "ordertype", "price", "price2", "leverage"})


class MarginCutReader(Protocol):
    """Background reads with one Kraken key. The executor's client provides them."""

    def execution_client_selection(self) -> ExecutionClientSelection | None:
        """Name the wallet and the credential revision that the client really uses.

        Returns:
            The selection, or None when the client can't prove it.
        """
        ...

    async def read_cut_account_id(self) -> str:
        """Name the account that the key belongs to.

        Returns:
            Kraken's internal account identifier.
        """
        ...

    async def read_account_reply(self, reply: KrakenAccountReply) -> dict[str, object]:
        """Read one reply about the account, or give up if the connection is busy.

        Args:
            reply: Name of the private endpoint.

        Returns:
            The result object, as Kraken sent it.
        """
        ...

    async def read_cut_trade_balance(self) -> KrakenTradeBalance:
        """Read the margin summary, or give up if the connection is busy.

        Returns:
            Amounts in Kraken's own words.
        """
        ...


class ExecutionWatermarks(Protocol):
    """Reads how far the local executions of one account reach."""

    async def get_spot_execution_watermark(
        self, wallet_public_id: str, exchange: str, mode: str, as_of: datetime
    ) -> tuple[int, datetime]:
        """Read the highest committed execution sequence of one account.

        Args:
            wallet_public_id: Wallet of the account.
            exchange: Venue of the account.
            mode: Live or paper.
            as_of: Moment that is handed back with the answer.

        Returns:
            The sequence, zero without executions, and the given moment.
        """
        ...


def _now() -> datetime:
    """Read this machine's clock."""
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class MarginCutRequest:
    """Whose account to read, with which client, and when to stand back.

    ``credential`` is the revision that the caller expects. ``busy`` tells whether an
    order or another private call needs the connection.
    """

    client: MarginCutReader
    executions: ExecutionWatermarks
    credential: CredentialVersion
    busy: Callable[[], bool]
    time_limit: timedelta = _TIME_LIMIT
    clock: Callable[[], datetime] = _now


def _plain(value: JsonValue) -> bool:
    """Accept only a plain decimal text without a sign."""
    return isinstance(value, str) and _AMOUNT.fullmatch(value) is not None


def _zero(value: JsonValue) -> bool:
    """Accept only a plain decimal text that says zero."""
    return isinstance(value, str) and _plain(value) and Decimal(value) == 0


@dataclass(frozen=True, slots=True)
class MarginCutCapture:
    """One complete reading of one account, all from the same attempt.

    ``started_at`` was taken before the balances were asked for, ``completed_at``
    after the last answer about the account. The three findings are true only if every
    row says so in a form that is understood. A reply without any row proves nothing.
    """

    wallet_public_id: str
    scope: NativeLedgerScope
    watermark_before: int
    watermark_after: int
    started_at: datetime
    completed_at: datetime
    balances_json: str
    trade_balance: KrakenTradeBalance
    position_ids: tuple[str, ...]
    order_ids: tuple[str, ...]
    open_inventory_json: str | None = None

    def balances(self) -> JsonObject:
        """Return a fresh copy of the extended balances.

        Returns:
            Kraken's rows by raw asset code.
        """
        rows: JsonObject = json.loads(self.balances_json)
        return rows

    def quiet_refusal(self) -> str | None:
        """Check the account findings required for a quiet cash cut.

        Returns:
            The first refusal reason or None when all findings support a quiet cut.
        """
        if not self.flat_confirmed:
            return "account_capture_position_not_flat"
        if not self.open_orders_absent:
            return "account_capture_open_orders_not_excluded"
        if not self.credit_absent:
            return "account_capture_credit_not_excluded"
        return None

    @property
    def flat_confirmed(self) -> bool:
        """Tell whether no margin position was open.

        Returns:
            True if Kraken listed no position and counted no margin in use.
        """
        summary = self.trade_balance
        amounts = (summary.m, summary.n, summary.c, summary.v)
        return (
            not self.position_ids
            and summary.ml is None
            and all(Decimal(amount) == 0 for amount in amounts)
        )

    @property
    def open_orders_absent(self) -> bool:
        """Tell whether no order was open.

        Returns:
            True if Kraken listed no order and held no balance back for one.
        """
        rows = self.balances()
        return (
            bool(rows)
            and not self.order_ids
            and all(isinstance(row, dict) and _zero(row.get("hold_trade")) for row in rows.values())
        )

    @property
    def credit_absent(self) -> bool:
        """Check the balances and any credit liability reported by TradeBalance.

        Flexline proceeds can appear in the ordinary balance. A missing or
        zero liability alone cannot establish a loan-free opening.

        Returns:
            True if the available fields show no negative balance or credit.
        """
        if self.trade_balance.cl is not None and not _zero(self.trade_balance.cl):
            return False
        rows = self.balances()
        return bool(rows) and all(
            isinstance(row, dict)
            and _plain(row.get("balance"))
            and all(_zero(row[field]) for field in ("credit", "credit_used") if field in row)
            for row in rows.values()
        )


@dataclass(frozen=True, slots=True)
class MarginCutResult:
    """The capture, or the reason why the attempt ended without one."""

    capture: MarginCutCapture | None
    reason: str | None


class _EndedError(Exception):
    """One read failed, so the attempt has no complete reading."""


async def _finish[ResultT](read: Awaitable[ResultT], reason: str) -> ResultT:
    """Wait for one read and give its failure a stable name."""
    try:
        return await read
    except PrivateRestBusyError:
        raise
    except CircuitBreakerOpenError as exc:
        raise _EndedError("account_reads_paused") from exc
    except Exception as exc:
        logger.warning("Kraken cut capture ended: {} ({})", reason, type(exc).__name__)
        raise _EndedError(reason) from exc


async def _read[ResultT](
    request: MarginCutRequest, call: Callable[[], Awaitable[ResultT]], reason: str
) -> ResultT:
    """Send one read as soon as nobody else needs the connection."""
    while True:
        if not request.busy():
            try:
                return await _finish(call(), reason)
            except PrivateRestBusyError:
                logger.debug("Kraken cut capture yields to another private call")
        await _wait(_LOOK_AGAIN_SECONDS)


def _selection(request: MarginCutRequest) -> ExecutionClientSelection:
    """Require that the client uses the expected revision of a live Spot key."""
    selection = request.client.execution_client_selection()
    expected = request.credential
    if (
        selection is None
        or (selection.exchange, selection.mode, selection.environment) != _LIVE_SPOT
        or (
            selection.exchange,
            selection.wallet_public_id,
            selection.credential_public_id,
            selection.credential_timestamp,
        )
        != (expected.exchange, expected.wallet_public_id, expected.public_id, expected.timestamp)
    ):
        raise _EndedError("credential_scope_mismatch")
    return selection


async def _watermark(request: MarginCutRequest, selection: ExecutionClientSelection) -> int:
    """Read how far the executions of exactly the selected account reach. Zero is a valid start."""
    value, _ = await _finish(
        request.executions.get_spot_execution_watermark(
            selection.wallet_public_id, selection.exchange, selection.mode, _now()
        ),
        "watermark_unavailable",
    )
    if type(value) is not int or value < 0:
        raise _EndedError("watermark_unavailable")
    return value


def _evidence_fields(row: object, fields: frozenset[str]) -> JsonObject:
    """Keep the original scalar values of known fields in a venue row."""
    if not isinstance(row, dict):
        return {}
    return {
        name: value
        for name, value in row.items()
        if name in fields
        and (
            isinstance(value, str)
            and len(value) <= 128
            or type(value) is int
            or isinstance(value, float)
            and isfinite(value)
        )
    }


def _open_inventory_json(positions: dict[str, object], orders: dict[str, object]) -> str | None:
    """Preserve native IDs and the evidence fields used to explain open activity."""
    order_rows: JsonObject = {}
    for order_id, row in orders.items():
        evidence = _evidence_fields(row, _ORDER_FIELDS)
        if isinstance(row, dict) and isinstance(row.get("descr"), dict):
            evidence["descr"] = _evidence_fields(row["descr"], _ORDER_TERMS)
        order_rows[order_id] = evidence
    payload = json.dumps(
        {
            "positions": {
                trade_id: _evidence_fields(row, _POSITION_FIELDS)
                for trade_id, row in positions.items()
            },
            "orders": order_rows,
        },
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return payload if len(payload) <= _MAX_OPEN_INVENTORY_BYTES else None


async def _capture(request: MarginCutRequest) -> MarginCutCapture:
    """Read everything once, in the documented order."""
    client, credential, selection = request.client, request.credential, _selection(request)
    account_id = await _read(
        request,
        client.read_cut_account_id,
        "account_identity_unavailable",
    )
    watermark_before = await _watermark(request, selection)
    started_at = request.clock()
    balances = await _read(
        request, lambda: client.read_account_reply("BalanceEx"), "balances_unavailable"
    )
    trade_balance = await _read(request, client.read_cut_trade_balance, "trade_balance_unavailable")
    positions = await _read(
        request, lambda: client.read_account_reply("OpenPositions"), "positions_unavailable"
    )
    orders = await _read(
        request, lambda: client.read_account_reply("OpenOrders"), "open_orders_unavailable"
    )
    completed_at = request.clock()
    watermark_after = await _watermark(request, selection)
    open_orders = orders.get("open")
    if not isinstance(open_orders, dict):
        raise _EndedError("open_orders_unavailable")
    return MarginCutCapture(
        wallet_public_id=credential.wallet_public_id,
        scope=NativeLedgerScope(account_id, credential.public_id, credential.timestamp.isoformat()),
        watermark_before=watermark_before,
        watermark_after=watermark_after,
        started_at=started_at,
        completed_at=completed_at,
        balances_json=json.dumps(balances, sort_keys=True, separators=(",", ":")),
        trade_balance=trade_balance,
        position_ids=tuple(sorted(positions)),
        order_ids=tuple(sorted(open_orders)),
        open_inventory_json=_open_inventory_json(positions, open_orders),
    )


async def capture_margin_cut(request: MarginCutRequest) -> MarginCutResult:
    """Read one account for a cash cut, or say why this attempt has to be repeated.

    Args:
        request: Client, expected credential revision, watermarks, and when to stand back.

    Returns:
        The complete capture, or a reason. ``time_limit_reached`` means that the
        connection was needed elsewhere for too long, or that an answer didn't come.
    """
    try:
        async with asyncio.timeout(request.time_limit.total_seconds()):
            return MarginCutResult(await _capture(request), None)
    except _EndedError as exc:
        return MarginCutResult(None, str(exc))
    except TimeoutError:
        return MarginCutResult(None, "time_limit_reached")
