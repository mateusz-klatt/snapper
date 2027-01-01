"""Prove native Kraken Spot taker trade consolidation with authenticated reads."""

from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Context
from decimal import Decimal
from decimal import DecimalException
from decimal import Inexact
from decimal import InvalidOperation
from decimal import Overflow
from decimal import localcontext
from itertools import batched
from typing import Final
from typing import Literal
from typing import cast

from snapper.infrastructure.exchanges.kraken_ledger import KrakenPrivateLookup

_QUERY_TRADE_LIMIT: Final = 20
_EXACT_SUM: Final = Context(prec=160, traps=[Inexact, InvalidOperation, Overflow])
_DESCRIPTIVE_FIELDS: Final = ("aclass", "ordertype", "tradeordertype", "misc")

type _Side = Literal["buy", "sell"]


@dataclass(frozen=True, slots=True)
class KrakenSpotTradeMember:
    """One native fill, with its independent precision and execution identity."""

    trade_id: str
    trade_number: int
    time: Decimal
    volume: Decimal
    cost: Decimal
    fee: Decimal
    margin: Decimal
    price: Decimal | None
    maker: bool | None


@dataclass(frozen=True, slots=True)
class KrakenSpotTradeGroup:
    """One venue-certified ledger identity and its independently booked fills."""

    order_id: str
    aggregate_trade_id: str
    pair: str
    side: _Side
    time: Decimal
    position_id: str
    leverage: int
    volume: Decimal
    cost: Decimal
    fee: Decimal
    margin: Decimal
    ledger_ids: tuple[str, ...]
    members: tuple[KrakenSpotTradeMember, ...]


@dataclass(frozen=True, slots=True)
class _OrderView:
    """The executed order state visible with a single consolidation setting."""

    volume: Decimal
    cost: Decimal | None
    fee: Decimal | None
    trade_ids: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _TradeBucket:
    """The native identity used to compare trades without timestamp truncation."""

    pair: str
    side: _Side
    time: Decimal
    position_id: str


@dataclass(frozen=True, slots=True)
class _Trade:
    """One exact QueryTrades entry, before constituent or aggregate classification."""

    bucket: _TradeBucket
    member: KrakenSpotTradeMember
    ledger_ids: tuple[str, ...] | None
    leverage: int | None
    descriptive_fields: tuple[object, ...]


def _identifier(value: object) -> str:
    """Require one nonempty native identifier safe to send in an exact lookup."""
    if not isinstance(value, str) or not value or "," in value or any(map(str.isspace, value)):
        raise ValueError("Invalid Kraken identifier")
    return value


def _identifiers(value: object) -> tuple[str, ...]:
    """Require a nonempty array of unique native identifiers."""
    if not isinstance(value, list) or not value:
        raise ValueError("Missing Kraken identifiers")
    identifiers = tuple(_identifier(item) for item in value)
    if len(set(identifiers)) != len(identifiers):
        raise ValueError("Duplicate Kraken identifier")
    return identifiers


def _object(raw: object) -> dict[str, object]:
    """Require a native JSON object before parsing named fields."""
    if not isinstance(raw, dict):
        raise ValueError("Invalid Kraken object")
    return cast(dict[str, object], raw)


def _decimal(value: object) -> Decimal:
    """Parse exact wire numbers without accepting binary float round trips."""
    if isinstance(value, bool) or not isinstance(value, Decimal | int | str):
        raise ValueError("Invalid exact Kraken decimal")
    number = Decimal(value)
    if not number.is_finite():
        raise ValueError("Nonfinite Kraken decimal")
    return number


def _optional_decimal(raw: dict[str, object], field: str) -> Decimal | None:
    """Parse a numeric field when Kraken reported it explicitly."""
    return _decimal(raw[field]) if field in raw else None


def _nonnegative_integer(value: object) -> int:
    """Require an explicit nonnegative native sequence number or leverage."""
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        return int(value)
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    raise ValueError("Invalid Kraken integer")


async def _read_order(read: KrakenPrivateLookup, order_id: str, *, consolidate: bool) -> _OrderView:
    """Read exactly one order without requiring the execution to be terminal."""
    response = await read(
        "QueryOrders",
        {"txid": order_id, "trades": True, "consolidate_taker": consolidate},
    )
    if set(response) != {order_id}:
        raise ValueError("Unexpected Kraken order identifiers")
    raw = _object(response[order_id])
    volume = _decimal(raw.get("vol_exec"))
    if volume <= 0:
        raise ValueError("Missing executed Kraken order volume")
    return _OrderView(
        volume,
        _optional_decimal(raw, "cost"),
        _optional_decimal(raw, "fee"),
        _identifiers(raw.get("trades")),
    )


def _parse_trade(trade_id: str, raw: dict[str, object], order_id: str) -> _Trade:
    """Bind the returned trade to its exact order and parse native quantities."""
    if raw.get("ordertxid") != order_id:
        raise ValueError("Kraken trade has a different order")
    side = raw.get("type")
    if side not in ("buy", "sell"):
        raise ValueError("Missing Kraken trade side")
    maker = raw.get("maker")
    if maker is not None and not isinstance(maker, bool):
        raise ValueError("Invalid Kraken liquidity indicator")
    member = KrakenSpotTradeMember(
        trade_id=trade_id,
        trade_number=_nonnegative_integer(raw.get("trade_id")),
        time=_decimal(raw.get("time")),
        volume=_decimal(raw.get("vol")),
        cost=_decimal(raw.get("cost")),
        fee=_decimal(raw.get("fee")),
        margin=_decimal(raw.get("margin")),
        price=_optional_decimal(raw, "price"),
        maker=maker,
    )
    if member.time <= 0 or member.volume <= 0 or member.cost < 0 or member.margin < 0:
        raise ValueError("Invalid Kraken trade quantities")
    return _Trade(
        _TradeBucket(
            _identifier(raw.get("pair")),
            side,
            member.time,
            _identifier(raw.get("postxid")),
        ),
        member,
        _identifiers(raw["ledgers"]) if "ledgers" in raw else None,
        _nonnegative_integer(raw["leverage"]) if "leverage" in raw else None,
        tuple(raw.get(field) for field in _DESCRIPTIVE_FIELDS),
    )


async def _read_trade_rows(
    read: KrakenPrivateLookup, trade_ids: tuple[str, ...], order_id: str
) -> dict[str, _Trade]:
    """Read each unique trade exactly once in bounded, fully witnessed batches."""
    trades: dict[str, _Trade] = {}
    for batch in batched(trade_ids, _QUERY_TRADE_LIMIT, strict=False):
        response = await read("QueryTrades", {"txid": ",".join(batch), "ledgers": True})
        if set(response) != set(batch):
            raise ValueError("Unexpected Kraken trade identifiers")
        for trade_id in batch:
            trades[trade_id] = _parse_trade(trade_id, _object(response[trade_id]), order_id)
    return trades


def _sum_matches(values: Iterable[Decimal], total: Decimal) -> bool:
    """Compare exact sums and let unsupported arithmetic fail closed."""
    with localcontext(_EXACT_SUM):
        return sum(values, Decimal(0)) == total


def _validate_retained_member(member: KrakenSpotTradeMember, time: Decimal) -> None:
    """Check independent execution fields that remain available after capture."""
    _identifier(member.trade_id)
    for amount in (member.time, member.volume, member.cost, member.fee, member.margin):
        _decimal(amount)
    if member.price is not None and _decimal(member.price) <= 0:
        raise ValueError("Invalid Kraken member price")
    if (
        member.trade_number <= 0
        or member.time != time
        or member.volume <= 0
        or member.cost < 0
        or member.margin < 0
        or member.maker is True
    ):
        raise ValueError("Invalid Kraken constituent evidence")


def validate_spot_trade_group(group: KrakenSpotTradeGroup) -> None:
    """Validate intrinsic membership again before retaining or restoring a group.

    Args:
        group: Evidence from authenticated native reads or immutable storage.

    Raises:
        ValueError: If the retained identifiers, execution fields or totals disagree.
    """
    for identifier in (group.order_id, group.aggregate_trade_id, group.pair, group.position_id):
        _identifier(identifier)
    ledger_ids = _identifiers(list(group.ledger_ids))
    members = group.members
    identities = (group.aggregate_trade_id, *ledger_ids, *(part.trade_id for part in members))
    if (
        len(members) < 2
        or len(set(identities)) != len(identities)
        or len({part.trade_number for part in members}) != len(members)
        or _decimal(group.time) <= 0
        or group.leverage == 1
        or group.leverage < 0
    ):
        raise ValueError("Invalid Kraken group identities or scope")
    for part in members:
        _validate_retained_member(part, group.time)
    try:
        exact = (
            _sum_matches((part.volume for part in members), _decimal(group.volume))
            and _sum_matches((part.cost for part in members), _decimal(group.cost))
            and _sum_matches((part.fee for part in members), _decimal(group.fee))
            and _sum_matches((part.margin for part in members), _decimal(group.margin))
        )
    except DecimalException as exc:
        raise ValueError("Invalid Kraken group arithmetic") from exc
    if not exact:
        raise ValueError("Kraken aggregate totals do not match its constituents")


def _constituents(
    individuals: _OrderView, shared: set[str], trades: dict[str, _Trade]
) -> dict[_TradeBucket, list[_Trade]]:
    """Partition only replacement members into native buckets, keeping singles independent."""
    buckets: dict[_TradeBucket, list[_Trade]] = {}
    trade_numbers: set[int] = set()
    for trade_id in individuals.trade_ids:
        trade = trades[trade_id]
        number = trade.member.trade_number
        has_ledgers = trade.ledger_ids is not None
        if number <= 0 or number in trade_numbers or has_ledgers != (trade_id in shared):
            raise ValueError("Invalid Kraken constituent identity")
        trade_numbers.add(number)
        if trade_id not in shared:
            buckets.setdefault(trade.bucket, []).append(trade)
    return buckets


def _group(aggregate: _Trade, members: list[_Trade], order_id: str) -> KrakenSpotTradeGroup:
    """Check that the only possible membership equals the venue aggregate."""
    total = aggregate.member
    ledger_ids = aggregate.ledger_ids
    leverage = aggregate.leverage
    if len(members) < 2 or total.trade_number != 0 or ledger_ids is None or leverage is None:
        raise ValueError("Missing Kraken aggregate evidence")
    if total.maker is True or any(
        item.leverage != leverage
        or item.member.maker is True
        or item.descriptive_fields != aggregate.descriptive_fields
        for item in members
    ):
        raise ValueError("Conflicting Kraken group attributes")
    group = KrakenSpotTradeGroup(
        order_id=order_id,
        aggregate_trade_id=total.trade_id,
        pair=aggregate.bucket.pair,
        side=aggregate.bucket.side,
        time=total.time,
        position_id=aggregate.bucket.position_id,
        leverage=leverage,
        volume=total.volume,
        cost=total.cost,
        fee=total.fee,
        margin=total.margin,
        ledger_ids=ledger_ids,
        members=tuple(item.member for item in members),
    )
    validate_spot_trade_group(group)
    return group


def _partition(
    individuals: _OrderView,
    consolidated: _OrderView,
    trades: dict[str, _Trade],
    order_id: str,
) -> tuple[KrakenSpotTradeGroup, ...]:
    """Require a unique full partition of the order into native groups and ordinary trades."""
    shared = set(individuals.trade_ids).intersection(consolidated.trade_ids)
    buckets = _constituents(individuals, shared, trades)
    ledger_ids = [ledger for trade in trades.values() for ledger in trade.ledger_ids or ()]
    if len(ledger_ids) != len(set(ledger_ids)):
        raise ValueError("Kraken reused a ledger identifier")
    if len({(trade.bucket.pair, trade.bucket.side) for trade in trades.values()}) != 1:
        raise ValueError("Conflicting Kraken order pair or side")
    groups = tuple(
        _group(trades[trade_id], buckets.pop(trades[trade_id].bucket, []), order_id)
        for trade_id in consolidated.trade_ids
        if trade_id not in shared
    )
    if buckets or any(
        not _sum_matches(
            (trades[trade_id].member.volume for trade_id in view.trade_ids), view.volume
        )
        for view in (individuals, consolidated)
    ):
        raise ValueError("Unaccounted Kraken executed volume")
    return groups


async def read_kraken_spot_trade_groups(
    read: KrakenPrivateLookup, order_id: str
) -> tuple[KrakenSpotTradeGroup, ...] | None:
    """Resolve consolidated native trade memberships for one Kraken Spot order.

    Args:
        read: Authenticated Kraken REST lookup preserving wire decimal precision.
        order_id: Venue order identifier whose executed trades are being reconciled.

    Returns:
        Native groups in consolidated venue order, an empty tuple for independently
        posted trades, or None when the evidence is incomplete or contradictory.
    """
    try:
        _identifier(order_id)
        individuals = await _read_order(read, order_id, consolidate=False)
        consolidated = await _read_order(read, order_id, consolidate=True)
        if (individuals.volume, individuals.cost, individuals.fee) != (
            consolidated.volume,
            consolidated.cost,
            consolidated.fee,
        ):
            return None
        trade_ids = tuple(dict.fromkeys((*individuals.trade_ids, *consolidated.trade_ids)))
        trades = await _read_trade_rows(read, trade_ids, order_id)
        return _partition(individuals, consolidated, trades, order_id)
    except (ValueError, DecimalException):
        return None


async def read_kraken_spot_trade_order_id(read: KrakenPrivateLookup, trade_id: str) -> str | None:
    """Read the order identity directly from one exact authenticated QueryTrades row.

    Args:
        read: Authenticated private Kraken REST lookup.
        trade_id: The native trade identifier found on a fill or a ledger refid.

    Returns:
        The returned trade's native order identifier, or None without exact evidence.
    """
    try:
        _identifier(trade_id)
        response = await read("QueryTrades", {"txid": trade_id, "ledgers": True})
        if set(response) != {trade_id}:
            return None
        return _identifier(_object(response[trade_id]).get("ordertxid"))
    except ValueError:
        return None
