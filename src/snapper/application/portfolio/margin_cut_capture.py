"""Read what a Kraken Spot account holds, as the raw material of one cash cut.

The cash comparison needs the account at one moment: every balance in Kraken's own
words, and proof that no margin position, open order or credit is involved. The
stored account snapshot can't serve for this. It keeps converted numbers under
Snapper's names, and says nothing about open orders.

One attempt reads strictly one thing after the other: which account the key belongs
to, the local execution watermark, the extended balances, the trade balance, the open
margin positions, the open orders, and the watermark again. No read waits for a busy
connection, so an order is never held up. The first read that fails ends the attempt
with a reason, and nothing half read is kept.

A capture proves nothing alone, because something can move between two reads. The
ledger has to show that nothing was posted in that time
(:func:`~snapper.application.portfolio.margin_native_window.check_cut_timing`).
"""

import json
import re
from collections.abc import Awaitable
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Protocol

from loguru import logger

from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.config.credentials import CredentialVersion
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.infrastructure.exchanges.errors import CircuitBreakerOpenError
from snapper.infrastructure.exchanges.implementations.kraken import PrivateRestBusyError
from snapper.infrastructure.exchanges.kraken_ledger import KrakenAccountReply
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance

_AMOUNT = re.compile(r"[0-9]+(?:\.[0-9]+)?")


class MarginCutReader(Protocol):
    """Background reads with one Kraken key. The executor's client provides them."""

    async def read_wallet_account_id(self, *, queue: bool = True) -> str:
        """Name the account that the key belongs to.

        Args:
            queue: Whether the read may wait for a busy connection.

        Returns:
            Kraken's internal account identifier.
        """
        ...

    async def read_account_reply(self, reply: KrakenAccountReply) -> dict[str, object]:
        """Read one reply about the account without waiting for a busy connection.

        Args:
            reply: Name of the private endpoint.

        Returns:
            The result object, as Kraken sent it.
        """
        ...

    async def read_trade_balance(self) -> KrakenTradeBalance:
        """Read the margin summary without waiting for a busy connection.

        Returns:
            Amounts in Kraken's own words.
        """
        ...


def _now() -> datetime:
    """Read this machine's clock."""
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class MarginCutRequest:
    """Whose account to read, with which client, and how to ask for the watermark.

    ``read_watermark`` returns the highest local execution sequence of the same
    account, or None when it can't be read.
    """

    client: MarginCutReader
    credential: CredentialVersion
    read_watermark: Callable[[], Awaitable[int | None]]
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
    after the last answer about the account. The three proofs are true only if every
    row says so in a form that is understood.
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

    def balances(self) -> JsonObject:
        """Return a fresh copy of the extended balances.

        Returns:
            Kraken's rows by raw asset code.
        """
        rows: JsonObject = json.loads(self.balances_json)
        return rows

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
        return not self.order_ids and all(
            isinstance(row, dict) and _zero(row.get("hold_trade"))
            for row in self.balances().values()
        )

    @property
    def liabilities_absent(self) -> bool:
        """Tell whether the account owed nothing.

        Returns:
            True if no balance was negative and no credit was granted or used.
        """
        return all(
            isinstance(row, dict)
            and _plain(row.get("balance"))
            and all(
                row.get(field) is None or _zero(row.get(field))
                for field in ("credit", "credit_used")
            )
            for row in self.balances().values()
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
    except (PrivateRestBusyError, CircuitBreakerOpenError) as exc:
        raise _EndedError("account_reads_paused") from exc
    except Exception as exc:
        logger.warning("Kraken cut capture ended: {} ({})", reason, type(exc).__name__)
        raise _EndedError(reason) from exc


async def _watermark(request: MarginCutRequest) -> int:
    """Read the highest local execution sequence, which may be zero."""
    value = await _finish(request.read_watermark(), "watermark_unavailable")
    if value is None:
        raise _EndedError("watermark_unavailable")
    return value


async def _capture(request: MarginCutRequest) -> MarginCutCapture:
    """Read everything once, in the documented order."""
    client, credential = request.client, request.credential
    if credential.exchange != "kraken" or credential.timestamp.utcoffset() is None:
        raise _EndedError("credential_scope_mismatch")
    account_id = await _finish(
        client.read_wallet_account_id(queue=False), "account_identity_unavailable"
    )
    watermark_before = await _watermark(request)
    started_at = request.clock()
    balances = await _finish(client.read_account_reply("BalanceEx"), "balances_unavailable")
    trade_balance = await _finish(client.read_trade_balance(), "trade_balance_unavailable")
    positions = await _finish(client.read_account_reply("OpenPositions"), "positions_unavailable")
    orders = await _finish(client.read_account_reply("OpenOrders"), "open_orders_unavailable")
    completed_at = request.clock()
    watermark_after = await _watermark(request)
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
    )


async def capture_margin_cut(request: MarginCutRequest) -> MarginCutResult:
    """Read one account for a cash cut, or say why this attempt has to be repeated.

    Args:
        request: Client, credential revision, watermark read and clock of the attempt.

    Returns:
        The complete capture, or a reason. ``account_reads_paused`` means that an order
        or another private read had the connection.
    """
    try:
        return MarginCutResult(await _capture(request), None)
    except _EndedError as exc:
        return MarginCutResult(None, str(exc))
