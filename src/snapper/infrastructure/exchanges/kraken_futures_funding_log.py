"""Find the funding of one keeper round in Kraken's futures account log.

Everything here is pure. It gets entries that were read already and asks nobody.

What the log looks like
-----------------------
- A trade has an entry in money and an entry for the position. Both carry the ID of the
  execution. The position's entry names the contract as its asset, and its balances are the
  signed size before and after the trade.
- At every full hour Kraken books the funding of an open position in an entry of its own,
  without an execution but with the contract.
- Kraken also documents a booking whenever the position changes, in the entry of that trade.
  Whatever carries an amount is counted, each booking once.

https://docs.kraken.com/api-reference/account-history/get-account-log
https://support.kraken.com/articles/4844359082772-linear-multi-collateral-derivatives-contract-specifications

When a booking belongs to a round
---------------------------------
The entries of the position have to begin at zero, follow each other without a gap, and
belong to the round's own executions with the same side and size. Then nobody else held the
contract at that time, and every booking in between belongs to the round. Anything else ends
without an amount, because Kraken books the funding of a whole position and not of an order.
"""

from collections.abc import Iterable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from itertools import pairwise
from typing import Final

from snapper.core.futures_keeper_funding import FundingPosting
from snapper.core.futures_keeper_funding import FundingVerdict

BOOKING_DELAY: Final[timedelta] = timedelta(minutes=2)
"""Time after a full hour until its booking has to be in the log. Kraken took half a second."""

_HOUR: Final[timedelta] = timedelta(hours=1)
_EDGE: Final[timedelta] = timedelta(seconds=5)
"""An order so close to a full hour can come before or after the booking of that hour."""

_CURRENCY: Final[str] = "USD"
_NOTHING: Final[Decimal] = Decimal(0)


class FundingLogError(ValueError):
    """Two entries contradict each other, so the log proves nothing."""


@dataclass(frozen=True, slots=True)
class FundingLogEntry:
    """The fields of one account log entry that matter here. Names are in capital letters.

    Attributes:
        entry_id: Kraken's ID. A later entry has a higher one.
        booked_at: Kraken's time.
        contract: Contract that the entry names, or empty.
        asset: The contract for a change of the position, else the currency.
        collateral: Currency that Kraken may name in addition, or empty.
        execution: ID of the execution, or empty.
        old_size: Signed size of the position before the entry. Zero in an entry for money.
        new_size: Signed size of the position after the entry. Zero in an entry for money.
        funding: Funding that the entry books, or None without any.
    """

    entry_id: int
    booked_at: datetime
    contract: str
    asset: str
    collateral: str
    execution: str
    old_size: Decimal
    new_size: Decimal
    funding: Decimal | None


@dataclass(frozen=True, slots=True)
class RoundTrades:
    """What the round itself executed at Kraken.

    Attributes:
        symbol: Kraken's name of the contract, in capital letters.
        executed: Signed size by execution ID, below zero for a sale.
        is_finished: Whether the round is over.
    """

    symbol: str
    executed: Mapping[str, Decimal]
    is_finished: bool


@dataclass(frozen=True, slots=True)
class _Booking:
    """One amount of funding, with the currency of its money entry."""

    posting: FundingPosting
    execution: str
    currency: str


def is_contract(name: str) -> bool:
    """Tell a contract from a currency by Kraken's way of naming them.

    Args:
        name: Asset or contract of an entry.

    Returns:
        True for a name like ``PF_XBTUSD``.
    """
    return "_" in name


def full_hour_from(moment: datetime) -> datetime:
    """Return the next full hour, or the moment itself if it is one.

    Args:
        moment: Any time.

    Returns:
        The full hour.
    """
    hour = moment.replace(minute=0, second=0, microsecond=0)
    return hour if hour == moment else hour + _HOUR


def _unique(entries: Iterable[FundingLogEntry]) -> list[FundingLogEntry]:
    """Count a repeated entry once, and refuse two different ones with the same ID."""
    found: dict[int, FundingLogEntry] = {}
    for entry in entries:
        if found.setdefault(entry.entry_id, entry) != entry:
            raise FundingLogError("one log entry came with different values")
    return [found[entry_id] for entry_id in sorted(found)]


def _has_every_trade(changes: Iterable[FundingLogEntry], trades: RoundTrades) -> bool:
    """Report whether the log has every execution of the round.

    Raises:
        FundingLogError: An execution changed the position by another size or side.
    """
    moved: dict[str, Decimal] = {}
    for entry in changes:
        if entry.execution in trades.executed:
            change = entry.new_size - entry.old_size
            moved[entry.execution] = moved.get(entry.execution, _NOTHING) + change
    if any(trades.executed[execution] != size for execution, size in moved.items()):
        raise FundingLogError("an execution has another size in the account log")
    return moved.keys() == trades.executed.keys()


def _doubt(held: Sequence[FundingLogEntry], trades: RoundTrades) -> FundingVerdict | None:
    """Say why the position wasn't the round's alone, or None if it was."""
    if held[0].old_size:
        return FundingVerdict("unassigned", "position_before")
    if any(entry.execution not in trades.executed for entry in held):
        return FundingVerdict("unassigned", "foreign_trade")
    if any(before.new_size != after.old_size for before, after in pairwise(held)):
        return FundingVerdict("partial", "entry_missing")
    if trades.is_finished and held[-1].new_size:
        return FundingVerdict("unassigned", "position_left")
    return None


def _booking(group: Sequence[FundingLogEntry], symbol: str) -> _Booking | None:
    """Read the funding of one trade or of one hour, or None if nothing was booked.

    An hour can be booked with zero. In a trade zero only means that the field isn't used.
    """
    amounts = {entry.funding for entry in group if entry.funding is not None}
    booked = amounts - {_NOTHING}
    if len(booked) > 1:
        raise FundingLogError("the entries of one trade book different funding")
    money = next((entry for entry in group if entry.asset != symbol), None)
    named = money or group[0]
    if not (amounts if not named.execution else booked):
        return None
    return _Booking(
        FundingPosting(named.entry_id, named.booked_at, booked.pop() if booked else _NOTHING),
        named.execution,
        "" if money is None else money.collateral or money.asset,
    )


def _bookings(log: Iterable[FundingLogEntry], symbol: str) -> list[_Booking]:
    """Read every booking of the contract. Both entries of a trade are one booking."""
    entries = list(log)
    traded = {entry.execution for entry in entries if entry.asset == symbol} - {""}
    groups: dict[str, list[FundingLogEntry]] = {}
    for entry in entries:
        is_hour = not entry.execution and entry.contract == symbol != entry.asset
        if is_hour or entry.execution in traded:
            groups.setdefault(entry.execution or str(entry.entry_id), []).append(entry)
    found = (_booking(group, symbol) for group in groups.values())
    return [booking for booking in found if booking is not None]


def _names_no_contract(entry: FundingLogEntry) -> bool:
    """Report whether nothing tells which contract a booking belongs to."""
    return bool(entry.funding) and not (
        entry.contract or entry.execution or is_contract(entry.asset)
    )


def _leftovers(
    later: Iterable[_Booking], changes: Iterable[FundingLogEntry], trades: RoundTrades
) -> list[_Booking] | None:
    """Return bookings that follow the round's end and still belong to it.

    Kraken books an hour for the position that is open at its end. Without one, the amount is
    left over from that hour. Then it belongs to the round if nobody else traded in it, and
    None says that somebody did.
    """
    found = []
    for booking in later:
        posting = booking.posting
        earlier = [entry for entry in changes if entry.entry_id < posting.posting_id]
        if earlier[-1].new_size:
            continue
        since = posting.booked_at - _HOUR - _EDGE
        if any(
            entry.execution not in trades.executed for entry in earlier if entry.booked_at > since
        ):
            return None
        found.append(booking)
    return found


def _misses_an_hour(held: Sequence[FundingLogEntry], bookings: Iterable[_Booking]) -> bool:
    """Report whether a full hour of the open position has no booking."""
    half = _HOUR / 2
    booked = {full_hour_from(booking.posting.booked_at - half) for booking in bookings}
    hour = full_hour_from(held[0].booked_at + _EDGE)
    while hour < held[-1].booked_at - _EDGE:
        if hour not in booked:
            return True
        hour += _HOUR
    return False


def _conclude(
    held: Sequence[FundingLogEntry],
    bookings: Iterable[_Booking],
    trades: RoundTrades,
    read_until: datetime,
) -> FundingVerdict:
    """Add up the round's bookings and say whether another one can follow."""
    own = sorted(bookings, key=lambda booking: booking.posting.posting_id)
    if any(booking.currency != _CURRENCY for booking in own):
        return FundingVerdict("unassigned", "other_currency")
    postings = tuple(booking.posting for booking in own)
    if not trades.is_finished:
        return FundingVerdict("partial", "round_open", postings)
    if read_until < full_hour_from(held[-1].booked_at) + BOOKING_DELAY:
        return FundingVerdict("partial", "hour_open", postings)
    if _misses_an_hour(held, (booking for booking in own if not booking.execution)):
        return FundingVerdict("partial", "hour_missing", postings)
    return FundingVerdict("complete", "", postings)


def judge_round_funding(
    entries: Iterable[FundingLogEntry], trades: RoundTrades, read_until: datetime
) -> FundingVerdict:
    """Find the bookings of a round, and say whether they are all there.

    Args:
        entries: The account log from the full hour before the round's first order on.
        trades: What the round executed, at least one execution.
        read_until: End of the part of the log that was read.

    Returns:
        The bookings and how much they prove.

    Raises:
        FundingLogError: Two entries contradict each other.
    """
    log = _unique(entries)
    changes = [
        entry for entry in log if entry.asset == trades.symbol and entry.new_size != entry.old_size
    ]
    if not _has_every_trade(changes, trades):
        return FundingVerdict("partial", "entry_missing")
    own = [entry.entry_id for entry in log if entry.execution in trades.executed]
    first, last = own[0], own[-1] if trades.is_finished else log[-1].entry_id
    held = [entry for entry in changes if first <= entry.entry_id <= last]
    doubt = _doubt(held, trades)
    if doubt is not None:
        return doubt
    limit = read_until
    if trades.is_finished:
        limit = full_hour_from(held[-1].booked_at) + BOOKING_DELAY
    since = [entry for entry in log if entry.entry_id > first and entry.booked_at <= limit]
    if any(_names_no_contract(entry) for entry in since):
        return FundingVerdict("unassigned", "contract_missing")
    bookings = _bookings(log, trades.symbol)
    inside = [item for item in bookings if first <= item.posting.posting_id <= last]
    later = [
        item
        for item in bookings
        if item.posting.posting_id > last and not item.execution and item.posting.booked_at <= limit
    ]
    left = _leftovers(later, changes, trades)
    if left is None:
        return FundingVerdict("unassigned", "shared_hour")
    return _conclude(held, inside + left, trades, read_until)
