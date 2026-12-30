"""Kraken spot ledger and trade-balance parsing, paging, and pass budget.

Ledgers calls cost 2 Kraken API-counter points at the lowest account level.
TradeBalance costs 1. One account-observer pass may spend at most
``KRAKEN_LEDGER_PASS_BUDGET_POINTS`` by these costs. The Kraken client counts
every request once more and waits when its own estimate has no room.

Legacy offset paging keeps ``end`` fixed and reconciles unique ledger ids with Kraken's
``count``. Full pages may carry Kraken's ``KRAKEN_LEDGER_PLACEHOLDER_COUNT``
instead of an exact total, so the exact count is recorded only from a
non-placeholder page and a placeholder on a short terminal page fails closed.
A budget-stopped walk can resume at its persisted offset. The cursor is the
newest second in a reconciled window plus the ids at that second, so the next
pass overlaps that second.

Native paging keeps both wire bounds fixed. Only a valid page without a
continuation proves that the requested window was drained.
"""

import json
import math
import re
from collections.abc import Awaitable
from collections.abc import Callable
from collections.abc import Mapping
from contextlib import AbstractContextManager
from contextlib import nullcontext
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import ROUND_FLOOR
from decimal import ROUND_HALF_UP
from decimal import Context
from decimal import Decimal
from decimal import Inexact
from decimal import InvalidOperation
from decimal import localcontext
from itertools import batched
from typing import Final
from typing import Literal
from typing import cast

from snapper.infrastructure.exchanges.contracts import ExecutionFeeBreakdown
from snapper.infrastructure.exchanges.contracts import LiquidityIndicator
from snapper.infrastructure.exchanges.contracts import VenueOrderFill
from snapper.infrastructure.symbols.functions import kraken_rest_to_native

KRAKEN_LEDGER_PASS_BUDGET_POINTS: Final = 6
KRAKEN_LEDGER_CALL_COST: Final = 2
KRAKEN_TRADE_BALANCE_CALL_COST: Final = 1
KRAKEN_LEDGER_PAGE_SIZE: Final = 50
KRAKEN_LEDGER_PLACEHOLDER_COUNT: Final = 250_000

type LedgerPassStatus = Literal[
    "ok",
    "ledger_cursor_gap",
    "ledger_backlog",
    "ledger_permission_missing",
]
type KrakenPrivateLookupOperation = Literal[
    "OpenOrders",
    "ClosedOrders",
    "QueryOrders",
    "QueryTrades",
    "QueryLedgers",
    "Balance",
    "BalanceEx",
    "OpenPositions",
    "GetApiKeyInfo",
]
type KrakenAccountReply = Literal["BalanceEx", "OpenPositions", "OpenOrders"]
type KrakenPrivateLookup = Callable[
    [KrakenPrivateLookupOperation, dict[str, object]], Awaitable[dict[str, object]]
]

_MALFORMED_ENVELOPE = "Kraken ledgers envelope is malformed"
_MALFORMED_TRADE_BALANCE = "Kraken trade balance envelope is malformed"
_PERMISSION_MARKERS: Final = (
    "EAPI:Invalid permissions",
    "Invalid permissions",
    "Permission denied",
)
_TRADE_BALANCE_FIELDS: Final = ("eb", "tb", "m", "n", "c", "v")
_TRADE_BALANCE_OPTIONAL_MARGIN_LEVEL: Final = "ml"
_MALFORMED_LOOKUP: Final = "Kraken private lookup envelope is malformed"
_LOOKUP_BATCH_SIZE: Final = 20
_UNIX_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)
_MAX_UNIX_DELTA: Final = datetime.max.replace(tzinfo=UTC) - _UNIX_EPOCH
_MAX_UNIX_TIMESTAMP_EXCLUSIVE: Final = Decimal(
    _MAX_UNIX_DELTA.days * 86_400 + _MAX_UNIX_DELTA.seconds + 1
)


class KrakenLedgerPermissionMissingError(RuntimeError):
    """The Kraken key cannot query ledger entries."""


class KrakenLedgerReadPausedError(RuntimeError):
    """In-flight private REST activity suspended a budgeted observation window."""


class KrakenLedgerRequestTimeoutError(TimeoutError):
    """A native ledger read did not return before its request deadline."""


@dataclass(frozen=True)
class KrakenLedgerEntry:
    """One Kraken ledger posting retained with the venue's decimal text."""

    venue_ledger_id: str
    refid: str
    ledger_time: str
    ledger_second: int
    ledger_type: str
    subtype: str
    aclass: str
    asset: str
    amount: str
    fee: str
    balance: str


@dataclass(frozen=True)
class KrakenLedgerPage:
    """One Ledgers response page and the window ``count`` Kraken reported."""

    entries: tuple[KrakenLedgerEntry, ...]
    count: int


@dataclass(frozen=True)
class KrakenLedgerCursorPage:
    """One native cursor page. Only the next token determines whether to continue."""

    entries: tuple[KrakenLedgerEntry, ...]
    next_cursor: str | None


@dataclass(frozen=True)
class KrakenTradeLedgerRefs:
    """The precise fill quantity and linked ledger postings for one Kraken trade."""

    trade_id: str
    quantity: Decimal
    ledger_ids: tuple[str, ...]


@dataclass(frozen=True)
class _KrakenOrderTradeDetail:
    """Parsed Kraken QueryTrades entry with exact decimal fields and ledger references."""

    txid: str
    quantity: Decimal
    price_text: str
    size_text: str
    cost_text: str | None
    timestamp: datetime
    trade_number: int | None
    liquidity_ind: LiquidityIndicator | None
    ledger_ids: tuple[str, ...]
    pair: str | None
    nominal_fee_text: str | None


@dataclass(frozen=True)
class KrakenTradeBalance:
    """Keep the original amounts reported by TradeBalance.

    The margin level (ml) can be absent. Unified accounts can also report
    credit line and Flexline borrowing (cl) in the requested valuation asset.
    None means the venue supplied no liability amount.
    """

    eb: str
    tb: str
    m: str
    n: str
    c: str
    v: str
    ml: str | None
    cl: str | None = None


@dataclass(frozen=True)
class LedgerPageQuery:
    """One Ledgers request under a frozen ``[start, end]`` second window."""

    start: int
    end: int
    offset: int


@dataclass(frozen=True)
class LedgerCollectRequest:
    """Budget, frozen window, and prior progress for one Ledgers paging walk."""

    start: int
    end: int
    budget_points: int
    call_cost: int
    page_size: int
    offset: int = 0
    expected_count: int | None = None
    received_count: int = 0
    window_cursor_second: int | None = None
    window_cursor_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class LedgerPageRead:
    """A parsed Kraken response and the offset that requested it."""

    offset: int
    page: KrakenLedgerPage


@dataclass(frozen=True)
class LedgerWindowOutcome:
    """Paging result. ``cursor_second`` is set only when ``status`` is ``ok``."""

    status: LedgerPassStatus
    entries: tuple[KrakenLedgerEntry, ...]
    reported_count: int | None
    points_used: int
    calls: int
    cursor_second: int | None
    cursor_ids: tuple[str, ...]
    next_ofs: int
    expected_count: int | None
    received_count: int
    window_cursor_second: int | None
    window_cursor_ids: tuple[str, ...]
    pages: tuple[LedgerPageRead, ...]


@dataclass(frozen=True)
class NativeLedgerPageQuery:
    """One native Ledgers request with frozen wire bounds and its opaque token."""

    start: int
    end: int
    cursor: str | None


@dataclass(frozen=True)
class NativeLedgerCollectRequest:
    """Frozen wire bounds, budget and tokens already seen in this walk."""

    start: int
    end: int
    budget_points: int
    call_cost: int
    cursor: str | None = None
    seen_cursors: frozenset[str] = frozenset()
    retry_timeout: Callable[[], Awaitable[bool]] | None = None
    retry_scope: Callable[[], AbstractContextManager[None]] = nullcontext
    clock: Callable[[], datetime] | None = None


@dataclass(frozen=True)
class NativeLedgerPageRead:
    """A parsed response and the exact query that produced it."""

    query: NativeLedgerPageQuery
    page: KrakenLedgerCursorPage
    requested_at: datetime
    completed_at: datetime


@dataclass(frozen=True)
class NativeLedgerWindowOutcome:
    """Validated postings, parsed page evidence and the next token, if resumable."""

    status: LedgerPassStatus
    entries: tuple[KrakenLedgerEntry, ...]
    points_used: int
    calls: int
    next_cursor: str | None
    pages: tuple[NativeLedgerPageRead, ...]


@dataclass
class _Absorb:
    """Unique in-window entries and whether the page was unfaithful."""

    entries: dict[str, KrakenLedgerEntry] = field(default_factory=dict)
    unfaithful: bool = False


@dataclass
class _Collect:
    """Mutable walk state for one frozen Ledgers window."""

    absorb: _Absorb = field(default_factory=_Absorb)
    pages: list[LedgerPageRead] = field(default_factory=list)
    reported: int | None = None
    points: int = 0
    calls: int = 0
    offset: int = 0
    exhausted: bool = False
    permission: bool = False
    paused: bool = False
    timed_out: bool = False


def ledger_unix_second(value: datetime) -> int:
    """Return the unix second of an aware timestamp.

    Args:
        value: Timezone-aware instant.

    Returns:
        The second containing ``value``.

    Raises:
        ValueError: When ``value`` is naive.
    """
    if value.utcoffset() is None:
        raise ValueError("ledger timestamp must be timezone-aware")
    return int(value.timestamp())


def is_kraken_ledger_permission_error(exc: BaseException) -> bool:
    """Return whether an exception is a missing ledger-query permission.

    Args:
        exc: Error raised by the private Kraken call.

    Returns:
        True when the key lacks Query Ledger Entries permission.
    """
    if any(item.__name__ == "PermissionDenied" for item in type(exc).mro()):
        return True
    return is_permission_message(str(exc))


def is_permission_message(message: str) -> bool:
    """Return whether Kraken error text reports a missing permission.

    Args:
        message: Joined Kraken ``error`` text or exception string.

    Returns:
        True when the text names a permission failure.
    """
    return any(marker in message for marker in _PERMISSION_MARKERS)


def parse_ledgers_payload(payload: object) -> KrakenLedgerPage:
    """Parse one raw Kraken Ledgers envelope.

    Args:
        payload: JSON object returned by the private Ledgers call.

    Returns:
        Entries in response order and the reported window count.

    Raises:
        KrakenLedgerPermissionMissingError: When the envelope denies ledger reads.
        ValueError: When the envelope or a row is malformed.
    """
    result, entries = _parse_ledgers_result(payload)
    return KrakenLedgerPage(entries=entries, count=_parse_count(result.get("count")))


def parse_ledger_cursor_token(value: object) -> str | None:
    """Accept an absent token or preserve a non-blank opaque token exactly.

    Args:
        value: Continuation token supplied by Kraken or passed back to it.

    Returns:
        The original token, or None without a continuation.

    Raises:
        ValueError: When a token is present but is not a non-blank string.
    """
    return None if value is None else _text_field(value, "cursor", allow_empty=False)


def parse_ledgers_cursor_payload(payload: object) -> KrakenLedgerCursorPage:
    """Parse a native Kraken Ledgers cursor page with its required null count.

    Args:
        payload: JSON object returned by Ledgers with cursor pagination enabled.

    Returns:
        Parsed entries in response order and the optional continuation token.

    Raises:
        KrakenLedgerPermissionMissingError: When the envelope denies ledger reads.
        ValueError: When the envelope, count, a row, or the cursor is malformed.
    """
    result, entries = _parse_ledgers_result(payload)
    if "count" not in result or result["count"] is not None:
        raise ValueError("Kraken ledger cursor response must contain a null count")
    raw_cursor = result.get("cursor")
    next_cursor = None
    if raw_cursor is not None:
        cursor = _as_mapping(raw_cursor, "Kraken ledger cursor is malformed")
        next_cursor = parse_ledger_cursor_token(cursor.get("next"))
    return KrakenLedgerCursorPage(entries=entries, next_cursor=next_cursor)


def _parse_ledgers_result(
    payload: object,
) -> tuple[dict[str, object], tuple[KrakenLedgerEntry, ...]]:
    """Read the common Ledgers envelope and its ordered postings."""
    body = _as_mapping(payload, _MALFORMED_ENVELOPE)
    _raise_for_kraken_errors(body, _MALFORMED_ENVELOPE)
    result = _as_mapping(body.get("result"), _MALFORMED_ENVELOPE)
    ledger = _as_mapping(result.get("ledger"), _MALFORMED_ENVELOPE)
    entries = tuple(_parse_ledger_entry(ledger_id, raw) for ledger_id, raw in _ledger_items(ledger))
    return result, entries


def parse_kraken_private_result(payload: object) -> dict[str, object]:
    """Read the result object of an authenticated Kraken lookup.

    Args:
        payload: Kraken JSON response.

    Returns:
        The result object keyed by venue identifier.

    Raises:
        KrakenLedgerPermissionMissingError: The key cannot query the endpoint.
        ValueError: Kraken returned an error or the result is malformed.
    """
    body = _as_mapping(payload, _MALFORMED_LOOKUP)
    _raise_for_kraken_errors(body, _MALFORMED_LOOKUP)
    return _as_mapping(body.get("result"), _MALFORMED_LOOKUP)


def _lookup_ids(value: object) -> tuple[str, ...]:
    """Read a list of unique venue IDs safe to send as a comma-separated parameter."""
    if not isinstance(value, list):
        return ()
    ids = tuple(value)
    if any(not isinstance(item, str) or not item or "," in item for item in ids):
        return ()
    if len(set(ids)) != len(ids):
        return ()
    return cast(tuple[str, ...], ids)


def oneshot_order_trade_ids(
    orders: Mapping[str, object], order_id: str, quantity: Decimal
) -> tuple[str, ...]:
    """Read the fill IDs of the exact closed order at the required volume.

    Args:
        orders: Authenticated QueryOrders result with trades included.
        order_id: Venue order identifier of the journaled leg.
        quantity: Required filled base quantity.

    Returns:
        The trade IDs, or an empty tuple when the full order is not yet visible.
    """
    raw = orders.get(order_id)
    if raw is None:
        return ()
    order = _as_mapping(raw, "Kraken order details are malformed")
    if (
        order.get("status") != "closed"
        or Decimal(_decimal_text(order.get("vol_exec"), "vol_exec")) != quantity
    ):
        return ()
    return _lookup_ids(order.get("trades"))


def oneshot_trade_ledger_refs(
    trades: Mapping[str, object], order_id: str, trade_ids: tuple[str, ...]
) -> list[KrakenTradeLedgerRefs]:
    """Read linked ledger IDs for each exact fill of the order.

    Args:
        trades: Authenticated QueryTrades result with ledger references included.
        order_id: Venue order identifier of the journaled leg.
        trade_ids: Trade IDs requested in this batch.

    Returns:
        The linked ledger IDs for each fill, or an empty list for incomplete evidence.
    """
    if set(trades) != set(trade_ids):
        return []
    refs: list[KrakenTradeLedgerRefs] = []
    for trade_id in trade_ids:
        trade = _as_mapping(trades[trade_id], "Kraken trade details are malformed")
        if trade.get("ordertxid") != order_id:
            return []
        ledger_ids = _lookup_ids(trade.get("ledgers"))
        quantity = Decimal(_decimal_text(trade.get("vol"), "vol"))
        if len(ledger_ids) < 2 or quantity <= 0:
            return []
        refs.append(KrakenTradeLedgerRefs(trade_id, quantity, ledger_ids))
    return refs


def oneshot_trade_fee_is_quote(
    ledgers: Mapping[str, object],
    trade: KrakenTradeLedgerRefs,
    base: str,
    quote: str,
    canonical_asset: Callable[[str], str],
) -> bool | None:
    """Verify actual balance fees against complete linked trade postings.

    Args:
        ledgers: Authenticated QueryLedgers results keyed by ledger ID.
        trade: Trade identity, volume, and linked ledger IDs.
        base: Canonical base asset.
        quote: Canonical quote asset.
        canonical_asset: Kraken asset-code decoder.

    Returns:
        True when all fees are quote-only, False for a non-quote fee, or None
        while the matched base and quote postings do not form complete evidence.
    """
    assets: set[str] = set()
    for ledger_id in trade.ledger_ids:
        raw = ledgers.get(ledger_id)
        if raw is None:
            return None
        entry = _parse_ledger_entry(ledger_id, raw)
        if entry.refid != trade.trade_id or entry.ledger_type != "trade":
            return None
        asset = canonical_asset(entry.asset)
        if asset != quote and Decimal(entry.fee) != 0:
            return False
        if asset in assets or (asset == base and abs(Decimal(entry.amount)) != trade.quantity):
            return None
        assets.add(asset)
    return True if assets == {base, quote} else None


async def _read_oneshot_ledger_refs(
    read: KrakenPrivateLookup, order_id: str, trade_ids: tuple[str, ...]
) -> list[KrakenTradeLedgerRefs]:
    """Collect authoritative ledger references for every trade in the closed order."""
    refs: list[KrakenTradeLedgerRefs] = []
    for batch in batched(trade_ids, _LOOKUP_BATCH_SIZE, strict=False):
        response = await read("QueryTrades", {"txid": ",".join(batch), "ledgers": True})
        entries = oneshot_trade_ledger_refs(response, order_id, batch)
        if not entries:
            return []
        refs.extend(entries)
    return refs


async def _read_oneshot_ledger_postings(
    read: KrakenPrivateLookup, refs: list[KrakenTradeLedgerRefs]
) -> dict[str, object]:
    """Read exact ledger rows in Kraken's bounded private lookup batches."""
    ids = tuple(ledger_id for trade in refs for ledger_id in trade.ledger_ids)
    if len(set(ids)) != len(ids):
        return {}
    postings: dict[str, object] = {}
    for batch in batched(ids, _LOOKUP_BATCH_SIZE, strict=False):
        response = await read("QueryLedgers", {"id": ",".join(batch)})
        if set(response) != set(batch):
            return {}
        postings.update(response)
    return postings


async def read_oneshot_quote_fee_evidence(
    read: KrakenPrivateLookup,
    order_id: str,
    instrument: str,
    quantity: Decimal,
    canonical_asset: Callable[[str], str],
) -> bool | None:
    """Verify fee debits from the authenticated Kraken ledger for a closed order.

    Args:
        read: Executor client's authenticated native lookup.
        order_id: Venue order identifier of one journaled leg.
        instrument: Native spot pair, such as ``BTC-EUR``.
        quantity: Exact filled base quantity of the leg.
        canonical_asset: Kraken asset-code decoder.

    Returns:
        True when every fill verifies, False for a non-quote fee, or None
        when complete evidence is not yet visible.
    """
    base, separator, quote = instrument.partition("-")
    if not separator or not base or not quote or "-" in quote:
        return None
    orders = await read(
        "QueryOrders", {"txid": order_id, "trades": True, "consolidate_taker": False}
    )
    trade_ids = oneshot_order_trade_ids(orders, order_id, quantity)
    if not trade_ids:
        return None
    refs = await _read_oneshot_ledger_refs(read, order_id, trade_ids)
    if not refs or sum((trade.quantity for trade in refs), Decimal(0)) != quantity:
        return None
    postings = await _read_oneshot_ledger_postings(read, refs)
    verdicts = [
        oneshot_trade_fee_is_quote(postings, trade, base, quote, canonical_asset) for trade in refs
    ]
    if False in verdicts:
        return False
    return None if None in verdicts else True


def _order_executed_trade_ids(
    orders: Mapping[str, object], order_id: str, *, confirmed_margin_close: bool
) -> tuple[Decimal, tuple[str, ...], bool] | None:
    """Read the executed quantity, unique trade IDs, and explicit margin status."""
    raw = orders.get(order_id)
    if raw is None:
        return None
    order = _as_mapping(raw, "Kraken order details are malformed")
    vol_exec = Decimal(_decimal_text(order.get("vol_exec"), "vol_exec"))
    trade_ids = _lookup_ids(order.get("trades"))
    if vol_exec <= 0 or not trade_ids:
        return None
    description = order.get("descr")
    leverage = description.get("leverage") if isinstance(description, Mapping) else None
    return vol_exec, trade_ids, confirmed_margin_close or _explicit_margin_leverage(leverage)


def _explicit_margin_leverage(leverage: object) -> bool:
    """Only a whole Kraken margin ratio unlocks margin-ledger recovery."""
    if not isinstance(leverage, str):
        return False
    numerator, _, denominator = leverage.partition(":")
    return (
        denominator == "1"
        and len(numerator) <= 3
        and numerator.isascii()
        and numerator.isdecimal()
        and int(numerator) >= 2
    )


def _parse_optional_trade_number(raw: object) -> int | None:
    """Parse Kraken's integer per-pair trade sequence number when present."""
    if isinstance(raw, bool) or raw is None:
        return None
    if isinstance(raw, int):
        return raw if raw > 0 else None
    if isinstance(raw, str) and raw.strip().isdigit():
        parsed = int(raw.strip())
        return parsed if parsed > 0 else None
    return None


def _parse_maker_flag(raw: object) -> LiquidityIndicator | None:
    """Map Kraken's boolean maker flag onto the internal liquidity indicator."""
    if raw is True:
        return "m"
    if raw is False:
        return "t"
    return None


def _unix_decimal_to_utc(time_dec: Decimal) -> datetime | None:
    """Convert a positive Unix epoch Decimal to UTC by exact microsecond truncation."""
    if time_dec >= _MAX_UNIX_TIMESTAMP_EXCLUSIVE:
        return None
    _, digits, exponent = time_dec.as_tuple()
    assert isinstance(exponent, int)
    shift = exponent + 6
    if shift >= 0:
        total_microseconds = int("".join(map(str, digits))) * (10**shift)
    else:
        kept = digits[:shift]
        total_microseconds = int("".join(map(str, kept))) if kept else 0
    seconds, microseconds = divmod(total_microseconds, 1_000_000)
    return _UNIX_EPOCH + timedelta(seconds=seconds, microseconds=microseconds)


def _parse_kraken_order_trade(
    txid: str, raw: object, order_id: str, *, margin_order: bool
) -> _KrakenOrderTradeDetail | None:
    """Validate one QueryTrades payload for ``order_id``."""
    trade = _as_mapping(raw, "Kraken trade details are malformed")
    if trade.get("ordertxid") != order_id:
        return None
    ledger_ids = _lookup_ids(trade.get("ledgers"))
    size_text = _decimal_text(trade.get("vol"), "vol")
    price_text = _decimal_text(trade.get("price"), "price")
    time_text = _decimal_text(trade.get("time"), "time")
    quantity = Decimal(size_text)
    price_dec = Decimal(price_text)
    time_dec = Decimal(time_text)
    ledger_count = len(ledger_ids)
    valid_ledger_count = ledger_count not in (0, 2) if margin_order else ledger_count >= 2
    if not valid_ledger_count or quantity <= 0 or price_dec <= 0 or time_dec <= 0:
        return None
    timestamp = _unix_decimal_to_utc(time_dec)
    if timestamp is None:
        return None
    raw_cost = trade.get("cost")
    cost_text = _decimal_text(raw_cost, "cost") if raw_cost is not None else None
    if cost_text is not None and Decimal(cost_text) < 0:
        return None
    pair = trade.get("pair")
    raw_fee = trade.get("fee")
    return _KrakenOrderTradeDetail(
        txid=txid,
        quantity=quantity,
        price_text=price_text,
        size_text=size_text,
        cost_text=cost_text,
        timestamp=timestamp,
        trade_number=_parse_optional_trade_number(trade.get("trade_id")),
        liquidity_ind=_parse_maker_flag(trade.get("maker")),
        ledger_ids=ledger_ids,
        pair=pair if isinstance(pair, str) else None,
        nominal_fee_text=(
            _decimal_text(raw_fee, "fee") if margin_order and raw_fee is not None else None
        ),
    )


async def _read_kraken_order_trades(
    read: KrakenPrivateLookup, order_id: str, trade_ids: tuple[str, ...], *, margin_order: bool
) -> list[_KrakenOrderTradeDetail]:
    """Read and validate QueryTrades batches with ledger references for ``order_id``."""
    details: list[_KrakenOrderTradeDetail] = []
    for batch in batched(trade_ids, _LOOKUP_BATCH_SIZE, strict=False):
        response = await read("QueryTrades", {"txid": ",".join(batch), "ledgers": True})
        if set(response) != set(batch):
            return []
        for txid in batch:
            parsed = _parse_kraken_order_trade(
                txid, response[txid], order_id, margin_order=margin_order
            )
            if parsed is None:
                return []
            details.append(parsed)
    return details


def _resolve_trade_fee_breakdown(
    ledgers: Mapping[str, object],
    detail: _KrakenOrderTradeDetail,
    canonical_asset: Callable[[str], str],
) -> tuple[ExecutionFeeBreakdown, ...] | None:
    """Resolve authoritative per-asset fee entries from a trade's linked ledger postings."""
    seen_assets: set[str] = set()
    fees: list[ExecutionFeeBreakdown] = []
    for ledger_id in detail.ledger_ids:
        raw = ledgers.get(ledger_id)
        if raw is None:
            return None
        entry = _parse_ledger_entry(ledger_id, raw)
        if entry.refid != detail.txid or entry.ledger_type != "trade":
            return None
        asset = canonical_asset(entry.asset).strip()
        fee_dec = Decimal(entry.fee)
        if not asset or asset in seen_assets or fee_dec < 0:
            return None
        seen_assets.add(asset)
        if fee_dec > 0:
            fees.append(
                ExecutionFeeBreakdown(
                    asset=asset,
                    quantity=float(fee_dec),
                    quantity_decimal=entry.fee,
                )
            )
    return tuple(fees) if len(seen_assets) >= 2 else None


def _resolve_margin_trade_fee_breakdown(
    ledgers: Mapping[str, object],
    detail: _KrakenOrderTradeDetail,
    canonical_asset: Callable[[str], str],
    quote_asset: str,
) -> tuple[ExecutionFeeBreakdown, ...] | None:
    """Verify native postings and book the same nominal quote fee as the live fill."""
    margin_postings: list[tuple[str, KrakenLedgerEntry]] = []
    conversions: list[tuple[str, Decimal]] = []
    for ledger_id in detail.ledger_ids:
        raw = ledgers.get(ledger_id)
        if raw is None:
            return None
        entry = _parse_ledger_entry(ledger_id, raw)
        asset = canonical_asset(entry.asset).strip()
        if not asset or entry.refid != detail.txid or entry.aclass != "currency" or entry.subtype:
            return None
        if entry.ledger_type == "margin":
            margin_postings.append((asset, entry))
        elif entry.ledger_type == "collateralconversion" and Decimal(entry.fee) == 0:
            conversions.append((asset, Decimal(entry.amount)))
        else:
            return None
    if len(margin_postings) != 1:
        return None
    asset, margin = margin_postings[0]
    fee = Decimal(margin.fee)
    if conversions and not _margin_conversion_matches(
        conversions, asset, fee, Decimal(margin.amount)
    ):
        return None
    return _book_nominal_margin_fee(
        margin, detail.nominal_fee_text, asset, quote_asset, bool(conversions)
    )


def _book_nominal_margin_fee(
    margin: KrakenLedgerEntry,
    nominal_fee_text: str | None,
    asset: str,
    quote_asset: str,
    has_conversion: bool,
) -> tuple[ExecutionFeeBreakdown, ...] | None:
    """Use the nominal fee once the native posting corroborates it."""
    if nominal_fee_text is None or Decimal(margin.fee) < 0:
        return None
    nominal_fee = Decimal(nominal_fee_text)
    quantity = float(nominal_fee)
    if nominal_fee < 0 or not math.isfinite(quantity) or (quantity == 0 and nominal_fee != 0):
        return None
    if not _margin_fee_matches_nominal(margin, nominal_fee, asset, quote_asset, has_conversion):
        return None
    if nominal_fee == 0:
        return ()
    return (
        ExecutionFeeBreakdown(
            asset=quote_asset, quantity=quantity, quantity_decimal=nominal_fee_text
        ),
    )


def _margin_fee_matches_nominal(
    margin: KrakenLedgerEntry,
    nominal_fee: Decimal,
    asset: str,
    quote_asset: str,
    has_conversion: bool,
) -> bool:
    """Accept exact same-asset evidence or the witnessed Kraken EUR posting rule.

    The comparison corroborates the reported fee for the same execution. The
    collateral ledger retains the actual debit and its currency.
    """
    fee = Decimal(margin.fee)
    if asset == quote_asset and fee == nominal_fee:
        return True
    if quote_asset != "EUR":
        return False
    if margin.asset == "ZEUR" and asset == "EUR":
        quantum = Decimal("0.0001")
    elif margin.asset == "EURC" and asset == "EURC" and has_conversion:
        quantum = Decimal("0.000001")
    else:
        return False
    try:
        with localcontext(Context(prec=160, traps=[InvalidOperation])):
            return fee == nominal_fee.quantize(quantum, rounding=ROUND_HALF_UP)
    except InvalidOperation:
        return False


def _margin_quote_asset(
    trades: list[_KrakenOrderTradeDetail],
    resolve_pair: Callable[[str], str | None],
) -> str | None:
    """Identify the same quote asset for every fill from Kraken's spot symbol aliases."""
    expected_pair = ""
    for trade in trades:
        if not trade.pair:
            return None
        try:
            pair = resolve_pair(trade.pair)
        except ValueError:
            return None
        if not pair or (expected_pair and pair != expected_pair):
            return None
        expected_pair = pair
    base, separator, quote = expected_pair.partition("-")
    return quote if base and separator and quote and "-" not in quote else None


def _margin_conversion_matches(
    conversions: list[tuple[str, Decimal]], asset: str, fee: Decimal, settlement: Decimal
) -> bool:
    """Verify one settlement credit funded by debits in distinct collateral assets."""
    debits = dict(conversions)
    credit = debits.pop(asset, Decimal(0))
    if (
        credit <= 0
        or len(debits) + 1 != len(conversions)
        or any(amount >= 0 for amount in debits.values())
    ):
        return False
    try:
        with localcontext(Context(prec=160, traps=[Inexact])):
            return credit == fee - settlement
    except Inexact:
        return False


async def read_kraken_order_fills(
    read: KrakenPrivateLookup,
    order_id: str,
    canonical_asset: Callable[[str], str],
    *,
    resolve_pair: Callable[[str], str | None] = kraken_rest_to_native,
    confirmed_margin_close: bool = False,
) -> list[VenueOrderFill] | None:
    """Read complete per-fill records and ledger-backed fees for ``order_id``.

    Fails closed (returns ``None``) whenever Kraken's order, trade, or ledger
    views have not yet materialized the complete executed volume and every
    linked trade ledger posting. A margin posting can prove fees only when the
    order reports leverage or is already tracked as a leveraged reduce-only
    order. The ledger verifies the charge, while the fill carries the
    quote-denominated fee reported in QueryTrades.

    Args:
        read: Authenticated private Kraken REST lookup function.
        order_id: Exchange order identifier (``txid``).
        canonical_asset: Kraken currency code normalizer.
        resolve_pair: Resolver for Kraken REST spot pair aliases in this order.
        confirmed_margin_close: Local tracked request was leveraged and reduce-only.

    Returns:
        Chronologically ordered :class:`VenueOrderFill` records, or ``None``
        when complete native fill and fee evidence is unavailable.
    """
    orders = await read(
        "QueryOrders", {"txid": order_id, "trades": True, "consolidate_taker": False}
    )
    executed = _order_executed_trade_ids(
        orders, order_id, confirmed_margin_close=confirmed_margin_close
    )
    if executed is None:
        return None
    vol_exec, trade_ids, margin_order = executed
    details = await _read_kraken_order_trades(read, order_id, trade_ids, margin_order=margin_order)
    if not details or sum((item.quantity for item in details), Decimal(0)) != vol_exec:
        return None
    refs = [KrakenTradeLedgerRefs(item.txid, item.quantity, item.ledger_ids) for item in details]
    postings = await _read_oneshot_ledger_postings(read, refs)
    if not postings:
        return None
    quote_asset = _margin_quote_asset(details, resolve_pair) if margin_order else None
    if margin_order and quote_asset is None:
        return None
    indexed_fills: list[tuple[datetime, int, VenueOrderFill]] = []
    for idx, item in enumerate(details):
        fees = (
            _resolve_margin_trade_fee_breakdown(postings, item, canonical_asset, quote_asset)
            if quote_asset is not None
            else _resolve_trade_fee_breakdown(postings, item, canonical_asset)
        )
        if fees is None:
            return None
        indexed_fills.append(
            (
                item.timestamp,
                idx,
                VenueOrderFill(
                    exec_id=item.txid,
                    order_id=order_id,
                    price=float(Decimal(item.price_text)),
                    size=float(item.quantity),
                    timestamp=item.timestamp,
                    trade_id=item.trade_number,
                    fees=fees,
                    liquidity_ind=item.liquidity_ind,
                    price_decimal=item.price_text,
                    size_decimal=item.size_text,
                    counter_amount_decimal=item.cost_text,
                ),
            )
        )
    indexed_fills.sort(key=lambda entry: (entry[0], entry[1]))
    return [entry[2] for entry in indexed_fills]


def _credit_liability(value: object) -> str:
    """Require the exact unsigned decimal string supplied by the unified account."""
    if not isinstance(value, str) or re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", value) is None:
        raise ValueError("Kraken ledger field cl is invalid")
    return value


def parse_trade_balance_payload(payload: object) -> KrakenTradeBalance:
    """Parse one raw Kraken TradeBalance envelope.

    Args:
        payload: JSON object returned by the private TradeBalance call.

    Returns:
        The balances and position amounts with optional margin level and
        credit liability. An explicit null is valid only for the margin level.

    Raises:
        KrakenLedgerPermissionMissingError: When the envelope denies the read.
        ValueError: When the envelope or any supplied evidence field is malformed.
    """
    body = _as_mapping(payload, _MALFORMED_TRADE_BALANCE)
    _raise_for_kraken_errors(body, _MALFORMED_TRADE_BALANCE)
    result = _as_mapping(body.get("result"), _MALFORMED_TRADE_BALANCE)
    values = {
        field_name: _decimal_text(result.get(field_name), field_name)
        for field_name in _TRADE_BALANCE_FIELDS
    }
    raw_margin_level = result.get(_TRADE_BALANCE_OPTIONAL_MARGIN_LEVEL)
    margin_level = (
        None
        if raw_margin_level is None
        else _decimal_text(raw_margin_level, _TRADE_BALANCE_OPTIONAL_MARGIN_LEVEL)
    )
    return KrakenTradeBalance(
        eb=values["eb"],
        tb=values["tb"],
        m=values["m"],
        n=values["n"],
        c=values["c"],
        v=values["v"],
        ml=margin_level,
        cl=_credit_liability(result["cl"]) if "cl" in result else None,
    )


def trade_balance_text(balance: KrakenTradeBalance) -> str:
    """Encode trade-balance evidence as stable JSON text.

    Args:
        balance: Parsed TradeBalance fields.

    Returns:
        Sorted JSON with the original seven fields plus cl only when reported.
    """
    payload = {
        "c": balance.c,
        "eb": balance.eb,
        "m": balance.m,
        "ml": balance.ml,
        "n": balance.n,
        "tb": balance.tb,
        "v": balance.v,
    }
    if balance.cl is not None:
        payload["cl"] = _credit_liability(balance.cl)
    return json.dumps(payload, separators=(",", ":"), sort_keys=True)


def classify_ledger_window(
    seen: int,
    reported: int | None,
    exhausted: bool,
    unfaithful: bool,
) -> LedgerPassStatus:
    """Classify a finished or budget-stopped window.

    Args:
        seen: Unique in-window ledger ids.
        reported: Kraken ``count`` for the frozen window, if a page returned one.
        exhausted: Whether another page would exceed the counter budget.
        unfaithful: Whether a row was outside the window or contradicted an earlier row.

    Returns:
        ``ok`` when a finished faithful walk collected at least ``count`` unique ids,
        ``ledger_backlog`` when no unfaithful row was seen and either no exact count
        was reported yet or the budget stopped the walk before a short page,
        otherwise ``ledger_cursor_gap``.
    """
    if unfaithful:
        return "ledger_cursor_gap"
    if reported is None or exhausted:
        return "ledger_backlog"
    if seen < reported:
        return "ledger_cursor_gap"
    return "ok"


def cursor_after_success(
    entries: tuple[KrakenLedgerEntry, ...],
    end: int,
) -> tuple[int, tuple[str, ...]]:
    """Return the overlap cursor for a reconciled window.

    Args:
        entries: Unique in-window entries.
        end: Inclusive end second of the window. Used when the window is empty.

    Returns:
        The newest ledger second and the sorted ids at that second.
    """
    if not entries:
        return end, ()
    newest = max(entry.ledger_second for entry in entries)
    ids = tuple(sorted(entry.venue_ledger_id for entry in entries if entry.ledger_second == newest))
    return newest, ids


async def collect_ledger_window(
    request: LedgerCollectRequest,
    fetch_page: Callable[[LedgerPageQuery], Awaitable[KrakenLedgerPage]],
) -> LedgerWindowOutcome:
    """Page Ledgers under a fixed end until a short or empty page or budget stop.

    Matches the Spot ``LedgerWalker`` contract for full pages: paging never stops
    early when a full page merely meets ``count``, so an undercounted full page
    still reads to the short or empty page. Kraken's
    ``KRAKEN_LEDGER_PLACEHOLDER_COUNT`` on a full page is treated as non-exact
    (including when carried in ``request.expected_count`` from an older cursor)
    and is never stored as ``reported_count`` or ``expected_count``. Because
    this collector does not retain entry ids across separate passes, resuming
    at a positive offset without a prior exact count fails closed as
    ``ledger_cursor_gap`` (restarting at offset zero), a resumed pass that sees
    ``KRAKEN_LEDGER_PLACEHOLDER_COUNT`` on any page also fails closed as
    ``ledger_cursor_gap`` (even when carrying an earlier exact count, closing
    mixed-generation duplicate swaps), and a budget-stopped pass that saw only
    placeholder counts (even if another page in that pass returned an exact
    count) resets its resume offset, received count, and cursor candidate to
    zero/None so a late older-timestamp posting or tied-timestamp swap cannot
    hide behind a cross-pass duplicate. With the
    Margin observer's ``KRAKEN_LEDGER_PASS_BUDGET_POINTS`` (6) minus
    ``KRAKEN_TRADE_BALANCE_CALL_COST`` (1), two Ledgers calls fit per pass, so
    stable placeholder windows up to 99 entries drain in one pass while windows
    of 100 or more entries (including exact 100 needing an empty tail page)
    stay ``ledger_backlog`` until cross-pass distinct-id proof is wired.
    A placeholder on a short or empty terminal page, or two differing exact
    counts between pages or resumed passes, also returns ``ledger_cursor_gap``.

    Args:
        request: Frozen window and remaining API-counter points.
        fetch_page: Calls the executor's Kraken client. Offset is newest-first.

    Returns:
        Entries, evidence status, points used, and the success cursor.

    Raises:
        ValueError: When the call cost is not positive, which would not spend budget.
    """
    if request.call_cost <= 0:
        raise ValueError("ledger call cost must be positive")
    initial_reported = (
        None
        if request.expected_count == KRAKEN_LEDGER_PLACEHOLDER_COUNT
        else request.expected_count
    )
    state = _Collect(
        reported=initial_reported,
        offset=request.offset,
    )
    if request.offset > 0 and state.reported is None:
        return _outcome(state, request, forced="ledger_cursor_gap")
    resumed = request.offset > 0
    saw_placeholder = False
    while state.points + request.call_cost <= request.budget_points:
        page = await _fetch_page(request, fetch_page, state)
        if page is None:
            return _outcome(state, request, single_pass_only=saw_placeholder)
        if not _record_page_count(state, page, request.page_size, resumed=resumed):
            return _outcome(state, request, forced="ledger_cursor_gap")
        if page.count == KRAKEN_LEDGER_PLACEHOLDER_COUNT:
            saw_placeholder = True
        _absorb_page(state.absorb, page, request)
        if len(page.entries) < request.page_size:
            return _outcome(state, request, single_pass_only=saw_placeholder)
    state.exhausted = True
    return _outcome(state, request, single_pass_only=saw_placeholder)


async def collect_native_ledger_window(
    request: NativeLedgerCollectRequest,
    fetch_page: Callable[[NativeLedgerPageQuery], Awaitable[KrakenLedgerCursorPage]],
) -> NativeLedgerWindowOutcome:
    """Read a bounded batch of a native cursor walk, returning its exact page evidence.

    A gap clears the continuation so the caller can restart the same window.
    A budget stop, timeout or pause preserves the last accepted continuation.
    Permission failures are reported separately and a pause does not spend budget.
    The caller may allow one extra attempt at the same timed-out page within
    the existing call budget.

    Args:
        request: Fixed wire bounds and remaining API budget, with earlier tokens.
        fetch_page: Read one parsed page. Rejections and malformed replies raise ValueError.

    Returns:
        This batch's unique validated entries, its status and its raw parsed pages.

    Raises:
        ValueError: When the call cost is not positive.
    """
    if request.call_cost <= 0:
        raise ValueError("ledger call cost must be positive")
    if not 0 <= request.start <= request.end:
        return NativeLedgerWindowOutcome("ledger_cursor_gap", (), 0, 0, None, ())
    try:
        cursor = parse_ledger_cursor_token(request.cursor)
    except ValueError:
        return NativeLedgerWindowOutcome("ledger_cursor_gap", (), 0, 0, None, ())
    return await _walk_native_ledger_pages(request, fetch_page, cursor)


async def _walk_native_ledger_pages(
    request: NativeLedgerCollectRequest,
    fetch_page: Callable[[NativeLedgerPageQuery], Awaitable[KrakenLedgerCursorPage]],
    cursor: str | None,
) -> NativeLedgerWindowOutcome:
    """Spend the window's remaining points and keep only accepted page progress."""
    seen = set(request.seen_cursors)
    entries: dict[str, KrakenLedgerEntry] = {}
    pages: list[NativeLedgerPageRead] = []
    status: LedgerPassStatus = "ledger_backlog"
    calls = 0
    max_calls = request.budget_points // request.call_cost
    retried = False
    attempt_scope: Callable[[], AbstractContextManager[None]] = nullcontext
    clock = request.clock or _native_page_clock
    for _ in range(max_calls):
        query = NativeLedgerPageQuery(request.start, request.end, cursor)
        calls += 1
        try:
            requested_at = clock()
            with attempt_scope():
                page = await fetch_page(query)
            attempt_scope = nullcontext
            pages.append(NativeLedgerPageRead(query, page, requested_at, clock()))
            cursor = _accept_native_page(query, page, entries, seen)
        except KrakenLedgerReadPausedError:
            calls -= 1
            break
        except KrakenLedgerPermissionMissingError:
            status = "ledger_permission_missing"
            break
        except KrakenLedgerRequestTimeoutError:
            if (
                not retried
                and calls < max_calls
                and request.retry_timeout is not None
                and await request.retry_timeout()
            ):
                retried = True
                attempt_scope = request.retry_scope
                continue
            break
        except TimeoutError:
            break
        except ValueError:
            status, cursor = "ledger_cursor_gap", None
            break
        if cursor is None:
            status = "ok"
            break
    return NativeLedgerWindowOutcome(
        status,
        tuple(sorted(entries.values(), key=_entry_sort_key)),
        calls * request.call_cost,
        calls,
        cursor,
        tuple(pages),
    )


def _native_page_clock() -> datetime:
    """Sample UTC at the native page request and completion boundaries."""
    return datetime.now(UTC)


def _accept_native_page(
    query: NativeLedgerPageQuery,
    page: KrakenLedgerCursorPage,
    entries: dict[str, KrakenLedgerEntry],
    seen: set[str],
) -> str | None:
    """Validate the entire page before counting any of its entries as accepted."""
    accepted: dict[str, KrakenLedgerEntry] = {}
    faithful = True
    for entry in page.entries:
        key = entry.venue_ledger_id
        previous = accepted.get(key, entries.get(key))
        if previous is not None and previous != entry:
            entries.pop(key, None)
            faithful = False
        if not _native_entry_in_wire_window(entry, query):
            faithful = False
        accepted[key] = entry
    next_cursor = parse_ledger_cursor_token(page.next_cursor)
    if query.cursor is not None:
        seen.add(query.cursor)
    if not faithful or (next_cursor is not None and next_cursor in seen):
        raise ValueError("Kraken ledger cursor page is inconsistent")
    if next_cursor is not None:
        seen.add(next_cursor)
    entries.update(accepted)
    return next_cursor


def _native_entry_in_wire_window(entry: KrakenLedgerEntry, query: NativeLedgerPageQuery) -> bool:
    """Validate the exact timestamp against Kraken's exclusive start and inclusive end."""
    try:
        timestamp = Decimal(entry.ledger_time)
    except InvalidOperation:
        return False
    return timestamp.is_finite() and query.start < timestamp <= query.end


def entry_in_window(entry: KrakenLedgerEntry, start: int, end: int) -> bool:
    """Return whether a ledger time falls in the inclusive second window.

    Args:
        entry: Parsed ledger row.
        start: Inclusive start second.
        end: Inclusive end second.

    Returns:
        True when the venue time is inside ``[start, end + 1)``.
    """
    value = Decimal(entry.ledger_time)
    return Decimal(start) <= value < Decimal(end + 1)


def _as_mapping(value: object, message: str) -> dict[str, object]:
    """Return a string-keyed object or raise the caller's envelope error."""
    if not isinstance(value, dict):
        raise ValueError(message)
    return cast(dict[str, object], value)


def _raise_for_kraken_errors(body: Mapping[str, object], malformed: str) -> None:
    """Raise when Kraken's ``error`` list is present and non-empty."""
    errors = body.get("error", [])
    if errors is None or errors == []:
        return
    if not isinstance(errors, list):
        raise ValueError(malformed)
    message = " ".join(str(item) for item in errors)
    if is_permission_message(message):
        raise KrakenLedgerPermissionMissingError(message)
    raise ValueError(message or malformed)


def _ledger_items(ledger: Mapping[str, object]) -> tuple[tuple[str, object], ...]:
    """Return ledger id and raw row pairs, rejecting blank ids."""
    items: list[tuple[str, object]] = []
    for ledger_id, raw in ledger.items():
        if not isinstance(ledger_id, str) or not ledger_id.strip():
            raise ValueError("Kraken ledger id is invalid")
        items.append((ledger_id, raw))
    return tuple(items)


def _parse_count(value: object) -> int:
    """Return a non-negative Kraken ``count``."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError("Kraken ledger count is invalid")
    return value


def _parse_ledger_entry(ledger_id: str, raw: object) -> KrakenLedgerEntry:
    """Parse one ledger object keyed by its venue id."""
    row = _as_mapping(raw, "Kraken ledger row is malformed")
    ledger_time = _decimal_text(row.get("time"), "time")
    return KrakenLedgerEntry(
        venue_ledger_id=ledger_id,
        refid=_text_field(row.get("refid"), "refid", allow_empty=True),
        ledger_time=ledger_time,
        ledger_second=_floor_second(ledger_time),
        ledger_type=_text_field(row.get("type"), "type", allow_empty=False),
        subtype=_text_field(row.get("subtype"), "subtype", allow_empty=True),
        aclass=_text_field(row.get("aclass"), "aclass", allow_empty=False),
        asset=_text_field(row.get("asset"), "asset", allow_empty=False),
        amount=_decimal_text(row.get("amount"), "amount"),
        fee=_decimal_text(row.get("fee"), "fee"),
        balance=_decimal_text(row.get("balance"), "balance"),
    )


def _text_field(value: object, field_name: str, *, allow_empty: bool) -> str:
    """Return a venue string field."""
    if not isinstance(value, str) or (not allow_empty and not value.strip()):
        raise ValueError(f"Kraken ledger field {field_name} is invalid")
    return value


def _decimal_text(value: object, field_name: str) -> str:
    """Return exact decimal text, preserving a venue string unchanged."""
    rendered = _render_decimal(value, field_name)
    try:
        parsed = Decimal(rendered)
    except InvalidOperation as exc:
        raise ValueError(f"Kraken ledger field {field_name} is invalid") from exc
    if not parsed.is_finite() or _negative_time(parsed, field_name):
        raise ValueError(f"Kraken ledger field {field_name} is invalid")
    return rendered


def _render_decimal(value: object, field_name: str) -> str:
    """Render a JSON decimal without changing a venue string."""
    if isinstance(value, str):
        return value
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(f"Kraken ledger field {field_name} is invalid")
    if isinstance(value, float):
        return _float_decimal_text(value, field_name)
    return str(value)


def _float_decimal_text(value: float, field_name: str) -> str:
    """Render a finite JSON number through its shortest decimal text."""
    if not math.isfinite(value):
        raise ValueError(f"Kraken ledger field {field_name} is invalid")
    return format(Decimal(str(value)), "f")


def _negative_time(parsed: Decimal, field_name: str) -> bool:
    """Return whether a ledger time is negative."""
    return parsed < 0 and field_name == "time"


def _floor_second(ledger_time: str) -> int:
    """Return the unix second containing a non-negative ledger time."""
    return int(Decimal(ledger_time).to_integral_value(rounding=ROUND_FLOOR))


def _record_page_count(
    state: _Collect,
    page: KrakenLedgerPage,
    page_size: int,
    *,
    resumed: bool,
) -> bool:
    """Record an exact page count and return whether paging may proceed.

    Kraken returns ``KRAKEN_LEDGER_PLACEHOLDER_COUNT`` on full Ledgers pages and
    may also emit it on a short page if its count times out. A placeholder on a
    full page is ignored only on a fresh pass starting at offset zero (where all
    ids stay in memory for deduplication); any placeholder on a resumed pass, on
    a short or empty terminal page, or a mismatch between exact counts fails
    closed.
    """
    is_short = len(page.entries) < page_size
    if page.count == KRAKEN_LEDGER_PLACEHOLDER_COUNT:
        return not is_short and not resumed
    if state.reported is not None and page.count != state.reported:
        return False
    state.reported = page.count
    return True


def _absorb_page(absorb: _Absorb, page: KrakenLedgerPage, request: LedgerCollectRequest) -> None:
    """Keep unique in-window rows and flag contradictory or outside rows."""
    for entry in page.entries:
        if not entry_in_window(entry, request.start, request.end):
            absorb.unfaithful = True
            continue
        current = absorb.entries.get(entry.venue_ledger_id)
        if current is None:
            absorb.entries[entry.venue_ledger_id] = entry
            continue
        if current != entry:
            absorb.unfaithful = True


async def _fetch_page(
    request: LedgerCollectRequest,
    fetch_page: Callable[[LedgerPageQuery], Awaitable[KrakenLedgerPage]],
    state: _Collect,
) -> KrakenLedgerPage | None:
    """Fetch one page, charging permission and timeout failures but not a pause."""
    query = LedgerPageQuery(start=request.start, end=request.end, offset=state.offset)
    page: KrakenLedgerPage | None
    try:
        page = await fetch_page(query)
    except KrakenLedgerPermissionMissingError:
        state.permission = True
        page = None
    except KrakenLedgerReadPausedError:
        state.paused = True
        return None
    except TimeoutError:
        state.timed_out = True
        page = None
    state.points += request.call_cost
    state.calls += 1
    if page is not None:
        state.pages.append(LedgerPageRead(query.offset, page))
        state.offset += len(page.entries)
    return page


def _received_count(state: _Collect, request: LedgerCollectRequest) -> int:
    """Return unique in-window rows received in prior and current passes."""
    return request.received_count + len(state.absorb.entries)


def _window_cursor(
    state: _Collect,
    request: LedgerCollectRequest,
) -> tuple[int | None, tuple[str, ...]]:
    """Keep the newest second and all ids observed there across passes."""
    previous_second = request.window_cursor_second
    previous_ids = request.window_cursor_ids
    if not state.absorb.entries:
        return previous_second, previous_ids
    current_second, current_ids = cursor_after_success(
        tuple(state.absorb.entries.values()),
        request.end,
    )
    if previous_second is None or current_second > previous_second:
        return current_second, current_ids
    if current_second < previous_second:
        return previous_second, previous_ids
    return previous_second, tuple(sorted(set(previous_ids) | set(current_ids)))


def _outcome(
    state: _Collect,
    request: LedgerCollectRequest,
    *,
    forced: LedgerPassStatus | None = None,
    single_pass_only: bool = False,
) -> LedgerWindowOutcome:
    """Project walk state into paging progress and a possible success cursor."""
    received = _received_count(state, request)
    status = _status(state, received, forced)
    entries = tuple(sorted(state.absorb.entries.values(), key=_entry_sort_key))
    window_second, window_ids = _window_cursor(state, request)
    next_ofs = state.offset
    expected_count = state.reported
    cursor_second: int | None = None
    cursor_ids: tuple[str, ...] = ()
    reset_progress = status == "ledger_cursor_gap" or (
        status == "ledger_backlog" and (state.reported is None or single_pass_only)
    )
    if reset_progress:
        next_ofs = 0
        expected_count = None
        received = 0
        window_second = None
        window_ids = ()
    if status == "ok":
        cursor_second = request.end if received == 0 else window_second
        cursor_ids = () if received == 0 else window_ids
    return LedgerWindowOutcome(
        status=status,
        entries=entries,
        reported_count=state.reported,
        points_used=state.points,
        calls=state.calls,
        cursor_second=cursor_second,
        cursor_ids=cursor_ids,
        next_ofs=next_ofs,
        expected_count=expected_count,
        received_count=received,
        window_cursor_second=window_second,
        window_cursor_ids=window_ids,
        pages=tuple(state.pages),
    )


def _status(
    state: _Collect,
    received: int,
    forced: LedgerPassStatus | None,
) -> LedgerPassStatus:
    """Resolve permission, interruption, a forced gap, or count classification."""
    if state.permission:
        return "ledger_permission_missing"
    if state.paused or state.timed_out:
        return "ledger_backlog"
    if forced is not None:
        return forced
    return classify_ledger_window(
        received,
        state.reported,
        state.exhausted,
        state.absorb.unfaithful,
    )


def _entry_sort_key(entry: KrakenLedgerEntry) -> tuple[Decimal, str]:
    """Sort retained rows by exact numeric venue time then id."""
    return (Decimal(entry.ledger_time), entry.venue_ledger_id)
