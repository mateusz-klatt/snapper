"""Find the funding of one keeper round in Kraken's futures account log.

Everything here is pure. It gets executions and entries that were read already and asks
nobody.

What the log looks like
-----------------------
- A trade has an entry in money and an entry for the position. Both carry the ID of the
  execution. The position's entry names the contract as its asset, and its balances are the
  signed size before and after the trade.
- At every full hour Kraken books the funding of an open position in an entry of its own,
  without an execution but with the contract.
- A trade that changes the position books the funding since the last full hour.
- Kraken rounds every amount to four decimals. Funding that rounds to zero isn't booked. A
  small position can be open over a full hour without any entry for it, and a trade then
  names no funding. Nothing was paid, so nothing is missing.

https://docs.kraken.com/api-reference/account-history/get-account-log
https://support.kraken.com/articles/360057072571-interpreting-the-logs-derivatives
https://support.kraken.com/articles/4844359082772-linear-multi-collateral-derivatives-contract-specifications

When a booking belongs to a round
---------------------------------
Kraken books the funding of a whole position and not of an order. So nobody else may have
held or traded the contract while the round was open. The position has to begin at zero, and
each of its entries has to follow the one before without a gap and belong to an execution of
the round.

The booking of a full hour is for whoever held the position at that hour, and not for whoever
holds it when Kraken writes the entry. If nobody held it then, the amount is left over from the
hour before. It belongs to a round that ended in that hour, but only if nobody else has traded
the contract since the hour began.

Kraken can't know the funding of an hour before the hour is over. So an entry from shortly
before a full hour isn't the booking of that hour.

When a reading is complete
--------------------------
A complete reading is final, so nothing in it may be a guess:

- The round is over, and the log was read past the next full hour.
- Every execution of the round has exactly its two entries. They name the contract, the
  executed size, US dollars and the fee of the execution, and they don't contradict each
  other. A fee that Kraken doesn't name is no fee of zero.
- Profit, fee and funding explain every change of the balance, also with the profit that the
  prices give. So no entry hides an amount that Kraken could book without naming it.
- All money of the round is in one margin account. From the opening on, every entry there in
  US dollars begins with the balance that the one before left. So no booking is missing. An
  account, a currency or a balance that Kraken doesn't name proves nothing.
- Every other amount for the contract is the booking of a full hour. It was made at that hour
  or at most two minutes later, the round was open at the hour, and the funding alone explains
  it. A booking at another time, or for an hour before the opening, may be late and belong to
  an earlier round.

Everything else ends as ``partial`` or ``unassigned``, with the reason.

What can't be seen
------------------
- Kraken rounds the profit and the fee of a trade one by one. Each of them may be off by less
  than 0.0001 US dollars, so one trade can hide less than 0.0002. An hour can hide less than
  0.0001.
- A booking that Kraken writes later than two minutes after the first full hour that follows
  the end of the round, or so late that it looks like the one of another hour.
- A booking that names another contract than the one that it is for.
- Two mistakes of the log that cancel each other, like two missing bookings that add up to
  zero.

What confirms the fee
---------------------
The fee needs less than the funding. Both histories have to name it for every execution, and
both entries of each trade have to fit. Then the executions come with their booked fees, also
while an hour is still open or the funding can't be given to the round.
"""

from collections.abc import Iterable
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from itertools import pairwise
from typing import Final

from snapper.core.futures_keeper_funding import FundingPosting
from snapper.core.futures_keeper_funding import FundingVerdict
from snapper.core.futures_keeper_funding import RoundExecution
from snapper.core.types import TradeSideEnum

BOOKING_DELAY: Final[timedelta] = timedelta(minutes=2)
"""Time after a full hour until its booking has to be in the log. Kraken took half a second."""

_HOUR: Final[timedelta] = timedelta(hours=1)
_EDGE: Final[timedelta] = timedelta(seconds=5)
"""An order so close to a full hour can come before or after the booking of that hour."""

_TRADE: Final[str] = "futures trade"
_HOURLY: Final[str] = "funding rate change"
_CURRENCY: Final[str] = "USD"
_NOTHING: Final[Decimal] = Decimal(0)
_STEP: Final[Decimal] = Decimal("0.0001")
"""The smallest amount that Kraken books in US dollars. Rounding is off by less than that."""


class FundingLogError(ValueError):
    """The log contradicts itself or leaves out the size of a position, so it proves nothing."""


@dataclass(frozen=True, slots=True)
class FundingLogEntry:
    """The fields of one account log entry that matter here.

    Attributes:
        entry_id: Kraken's ID. A later entry has a higher one.
        booked_at: Kraken's time.
        kind: Kraken's description, for example ``futures trade``.
        contract: Contract that the entry names, in capital letters, or empty.
        asset: The contract for a change of the position, else the currency.
        collateral: Currency that Kraken may name in addition, or empty.
        execution: ID of the execution, or empty.
        account: Kraken's name of the margin account that has the balance, or empty.
        old_balance: Signed size of the position, or balance of the currency, before the entry.
            None if Kraken doesn't name it. Only an entry in money may leave it out.
        new_balance: The same after the entry.
        profit: Profit that the entry books, zero without any.
        fee: Fee that the entry names, or None without any.
        funding: Funding that the entry names, or None without any.
    """

    entry_id: int
    booked_at: datetime
    kind: str
    contract: str
    asset: str
    collateral: str
    execution: str
    account: str
    old_balance: Decimal | None
    new_balance: Decimal | None
    profit: Decimal
    fee: Decimal | None
    funding: Decimal | None

    def __post_init__(self) -> None:
        """Refuse a position without its size.

        Raises:
            FundingLogError: The entry is about a position, and a balance is missing.
        """
        if is_contract(self.asset) and self.change is None:
            raise FundingLogError("an entry for a position has no size")

    @property
    def change(self) -> Decimal | None:
        """Compare the two balances.

        Returns:
            What the entry did to the position or to the money, below zero if it got less, or
            None if a balance is missing. That is not the same as no change.
        """
        if self.old_balance is None or self.new_balance is None:
            return None
        return self.new_balance - self.old_balance


@dataclass(frozen=True, slots=True)
class OwnExecution:
    """An execution of one of the round's orders, from Kraken's history of executions.

    Attributes:
        order_id: Client order ID, which names the order in the keeper's journal.
        side: Side of the order.
        executed_at: Kraken's time.
        size: Executed size, above zero.
        price: Price in US dollars.
        fee: Fee in a currency that this history doesn't name.
    """

    order_id: str
    side: TradeSideEnum
    executed_at: datetime
    size: Decimal
    price: Decimal
    fee: Decimal

    @property
    def change(self) -> Decimal:
        """Give the size its sign.

        Returns:
            What the execution did to the position, below zero for a sale.
        """
        return self.size if self.side == TradeSideEnum.BUY else -self.size


@dataclass(frozen=True, slots=True)
class RoundTrades:
    """What the round itself executed at Kraken.

    Attributes:
        symbol: Kraken's name of the contract, in capital letters.
        executions: Every execution of its orders by Kraken's ID.
        is_finished: Whether the round is over.
    """

    symbol: str
    executions: Mapping[str, OwnExecution]
    is_finished: bool


@dataclass(frozen=True, slots=True)
class _Trade:
    """One execution of the round with both of its entries and the fee that the money names."""

    execution_id: str
    execution: OwnExecution
    money: FundingLogEntry
    position: FundingLogEntry
    fee: Decimal

    @property
    def times(self) -> tuple[datetime, datetime, datetime]:
        """Return all of Kraken's times, because one of them alone could be wrong."""
        return self.execution.executed_at, self.money.booked_at, self.position.booked_at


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


def _booked_hour(moment: datetime) -> datetime | None:
    """Return the full hour that a booking of this time stands for, or None without one."""
    hour = moment.replace(minute=0, second=0, microsecond=0)
    return hour if moment - hour <= BOOKING_DELAY else None


def _unique(entries: Iterable[FundingLogEntry]) -> list[FundingLogEntry]:
    """Count a repeated entry once, and refuse two different ones with the same ID."""
    found: dict[int, FundingLogEntry] = {}
    for entry in entries:
        if found.setdefault(entry.entry_id, entry) != entry:
            raise FundingLogError("one log entry came with different values")
    return [found[entry_id] for entry_id in sorted(found)]


def _is_in_dollars(entry: FundingLogEntry) -> bool:
    """Report whether the entry changed a balance in US dollars.

    Only the asset says so. A collateral may repeat it, but it can't stand in for it.
    """
    return entry.asset == _CURRENCY and entry.collateral in {"", _CURRENCY}


def _is_explained(entry: FundingLogEntry, profit: Decimal) -> bool:
    """Report whether this profit and the entry's fee and funding are all that it booked.

    One allowance is for everything: what is left has to be less than Kraken can book.
    """
    named = profit - (entry.fee or _NOTHING) + (entry.funding or _NOTHING)
    return entry.change is not None and abs(entry.change - named) < _STEP


def _contradicts(trade: _Trade, symbol: str) -> bool:
    """Report whether the two entries can't belong to the execution.

    The money entry says what was booked. Its fee is the one of the execution, which Kraken
    has rounded. The entry of the position may repeat the funding, but it can't say something
    else. Either of them may leave out the contract.
    """
    money, position = trade.money, trade.position
    return (
        money.kind != _TRADE
        or position.kind != _TRADE
        or money.contract not in {"", symbol}
        or position.contract not in {"", symbol}
        or position.change != trade.execution.change
        or abs(trade.fee - trade.execution.fee) >= _STEP
        or bool(position.funding and position.funding != money.funding)
        or not _is_explained(money, money.profit)
    )


def _find_trades(
    log: Iterable[FundingLogEntry], trades: RoundTrades
) -> tuple[_Trade, ...] | FundingVerdict:
    """Find both entries of every execution, or say why they don't prove the trades."""
    groups: dict[str, list[FundingLogEntry]] = {uid: [] for uid in trades.executions}
    for entry in log:
        if entry.execution in groups:
            groups[entry.execution].append(entry)
    if any(len(group) < 2 for group in groups.values()):
        return FundingVerdict("partial", "entry_missing")
    found: list[_Trade] = []
    for uid, group in groups.items():
        money = [entry for entry in group if entry.asset != trades.symbol]
        position = [entry for entry in group if entry.asset == trades.symbol]
        if (len(money), len(position)) != (1, 1) or (fee := money[0].fee) is None:
            return FundingVerdict("unassigned", "trade_unclear")
        found.append(_Trade(uid, trades.executions[uid], money[0], position[0], fee))
    if not all(_is_in_dollars(trade.money) for trade in found):
        return FundingVerdict("unassigned", "other_currency")
    if any(_contradicts(trade, trades.symbol) for trade in found):
        return FundingVerdict("unassigned", "trade_unclear")
    return tuple(sorted(found, key=lambda trade: trade.position.entry_id))


def _foreign(log: Iterable[FundingLogEntry], trades: RoundTrades) -> list[FundingLogEntry]:
    """Return what somebody else, or Kraken itself, traded in the contract."""
    return [
        entry
        for entry in log
        if trades.symbol in {entry.asset, entry.contract}
        and entry.execution not in trades.executions
        and (entry.execution or (entry.asset == trades.symbol and entry.change))
    ]


def _doubt(
    own: Sequence[_Trade], foreign: Iterable[FundingLogEntry], ids: range, *, is_finished: bool
) -> FundingVerdict | None:
    """Say why the position wasn't the round's alone, or None if it was."""
    positions = [trade.position for trade in own]
    if positions[0].old_balance:
        return FundingVerdict("unassigned", "position_before")
    if any(entry.entry_id in ids for entry in foreign):
        return FundingVerdict("unassigned", "foreign_trade")
    if any(before.new_balance != after.old_balance for before, after in pairwise(positions)):
        return FundingVerdict("partial", "entry_missing")
    if is_finished and positions[-1].new_balance:
        return FundingVerdict("unassigned", "position_left")
    return None


def _names_contract(entry: FundingLogEntry) -> bool:
    """Report whether the entry says which contract it is about."""
    return is_contract(entry.contract) or is_contract(entry.asset)


def _has_nameless_funding(log: Sequence[FundingLogEntry]) -> bool:
    """Report whether nothing tells which contract some funding belongs to.

    The other entry of a trade can tell it. The booking of an hour has no other entry.
    """
    named = {entry.execution for entry in log if _names_contract(entry)} - {""}
    nameless = [entry for entry in log if not _names_contract(entry)]
    hours = [entry for entry in nameless if entry.kind == _HOURLY]
    return any(entry.funding or entry.change != 0 for entry in hours) or any(
        entry.funding and entry.execution not in named for entry in nameless
    )


def _has_amount(entry: FundingLogEntry) -> bool:
    """Report whether an entry without a trade may have booked funding.

    Money that it doesn't explain counts too, and so does a balance that Kraken doesn't name.
    """
    return bool(entry.funding) or (not is_contract(entry.asset) and entry.change != 0)


def _is_hourly(entry: FundingLogEntry, opened_at: datetime) -> bool:
    """Report whether an entry without a trade is the booking of a full hour of the round.

    The round has to be open at that hour already. Only the funding may explain the entry. The
    funding of an hour can be less than Kraken can book. Then the balance stays the same, and
    the entry may leave the amount out.
    """
    hour = _booked_hour(entry.booked_at)
    return (
        entry.kind == _HOURLY
        and not is_contract(entry.asset)
        and not (entry.profit or entry.fee)
        and (entry.change == 0 if entry.funding is None else _is_explained(entry, _NOTHING))
        and hour is not None
        and opened_at < hour
    )


def _is_held(foreign: Iterable[FundingLogEntry], symbol: str, hour: datetime) -> bool:
    """Report whether somebody else held the position through a full hour."""
    sizes = [item for item in foreign if item.asset == symbol and item.booked_at <= hour]
    return bool(sizes) and sizes[-1].booked_at < hour and bool(sizes[-1].new_balance)


def _follows(
    entry: FundingLogEntry, closing: _Trade, foreign: Iterable[FundingLogEntry], symbol: str
) -> bool | None:
    """Report whether an entry that follows the round's end still belongs to it.

    Kraken books an hour for the position that is open at its end. If the round held one then,
    the amount is the round's, and if somebody else did, it is theirs. Otherwise it is left
    over from that hour. It belongs to the round if nobody else has traded since the hour
    began. None says that somebody else has traded, so that nobody can tell. An entry whose
    time stands for no full hour can't be somebody else's for certain either.
    """
    earlier = [other for other in foreign if other.entry_id < entry.entry_id]
    hour = _booked_hour(entry.booked_at)
    if hour is not None and min(closing.times) > hour:
        earlier = [other for other in earlier if other.entry_id > closing.position.entry_id]
    elif hour is not None and _is_held(earlier, symbol, hour):
        return False
    since = (hour or full_hour_from(entry.booked_at)) - _HOUR - _EDGE
    return None if any(other.booked_at > since for other in earlier) else True


def _without_trade(
    log: Iterable[FundingLogEntry],
    closing: _Trade,
    foreign: Sequence[FundingLogEntry],
    symbol: str,
    last_id: int,
) -> list[FundingLogEntry] | None:
    """Return the round's entries that belong to no trade, or None if it shares an amount."""
    found = []
    for entry in log:
        if entry.execution or symbol not in {entry.asset, entry.contract}:
            continue
        is_ours = entry.entry_id <= last_id or _follows(entry, closing, foreign, symbol)
        if is_ours is None and _has_amount(entry):
            return None
        if is_ours:
            found.append(entry)
    return found


def _hides_an_amount(own: Iterable[_Trade]) -> bool:
    """Report whether a trade books another profit than the prices give.

    Kraken names the funding of a trade apart from its profit. If the profit ever contained it,
    the entry would still explain its balance, and only the prices could tell.
    """
    size, cost = _NOTHING, _NOTHING
    for trade in own:
        change, profit = trade.execution.change, _NOTHING
        value = change * trade.execution.price
        if size * change < 0:
            released = change * cost / size
            profit, value = released - value, released
        if not _is_explained(trade.money, profit):
            return True
        size, cost = size + change, cost + value
    return False


def _has_a_gap(log: Iterable[FundingLogEntry], booked: Iterable[FundingLogEntry]) -> bool:
    """Report whether the round's balance in US dollars can have changed without an entry.

    An hour without a booking can't tell whether it is missing or rounds to zero. The balance
    can: without a gap nothing was booked that the log doesn't show. But that is only true for
    one account, so everything that was ``booked`` for the round has to name the same one.
    """
    account, *others = {entry.account for entry in booked}
    if others or not account:
        return True
    chain = [entry for entry in log if (entry.account, entry.asset) == (account, _CURRENCY)]
    return any(entry.change is None for entry in chain) or any(
        before.new_balance != after.old_balance for before, after in pairwise(chain)
    )


def _conclude(
    own: Sequence[_Trade],
    hourly: Sequence[FundingLogEntry],
    others: Iterable[FundingLogEntry],
    pending: str,
) -> FundingVerdict:
    """Add up what was booked for the round, and say whether that is proven to be everything.

    ``hourly`` has the entries of its full hours. One without an amount is no booking.
    ``others`` has every other entry that belongs to no trade. Those are never counted, but an
    amount among them keeps the reading from being complete. ``pending`` is the reason why
    another booking can still follow, or empty.
    """
    if not all(map(_is_in_dollars, hourly)):
        return FundingVerdict("unassigned", "other_currency")
    booked = [*(trade.money for trade in own), *hourly]
    postings = tuple(
        FundingPosting(entry.entry_id, entry.booked_at, entry.funding)
        for entry in sorted(booked, key=lambda entry: entry.entry_id)
        if entry.funding
    )
    if pending:
        return FundingVerdict("partial", pending, postings)
    if any(map(_has_amount, others)) or _hides_an_amount(own):
        return FundingVerdict("partial", "entry_unclear", postings)
    return FundingVerdict("complete", "", postings)


def _judge_position(
    log: Sequence[FundingLogEntry],
    own: Sequence[_Trade],
    trades: RoundTrades,
    read_until: datetime,
) -> FundingVerdict:
    """Judge whose position the funding was booked for, and what belongs to the round.

    Kraken's IDs say what was booked during the round. Its times only say how long after the
    end another booking can follow, and there the latest time of the last trade counts. So a
    wrong time can't hide a booking.
    """
    symbol, foreign = trades.symbol, _foreign(log, trades)
    legs = [leg.entry_id for trade in own for leg in (trade.money, trade.position)]
    last_id, limit, pending = log[-1].entry_id, read_until, "round_open"
    if trades.is_finished:
        last_id, limit = max(legs), full_hour_from(max(own[-1].times)) + BOOKING_DELAY
        pending = "hour_open" if read_until < limit else ""
    ids = range(min(legs), last_id + 1)
    doubt = _doubt(own, foreign, ids, is_finished=trades.is_finished)
    if doubt is not None:
        return doubt
    after = (entry for entry in log if entry.entry_id > last_id and entry.booked_at <= limit)
    since = [*(entry for entry in log if entry.entry_id in ids), *after]
    if _has_nameless_funding(since):
        return FundingVerdict("unassigned", "contract_missing")
    alone = _without_trade(since, own[-1], foreign, symbol, last_id)
    if alone is None:
        return FundingVerdict("unassigned", "shared_hour")
    hourly = [entry for entry in alone if _is_hourly(entry, max(own[0].times))]
    verdict = _conclude(own, hourly, (entry for entry in alone if entry not in hourly), pending)
    booked = [*(trade.money for trade in own), *hourly]
    if verdict.status == "complete" and _has_a_gap(since, booked):
        return replace(verdict, status="partial", reason="balance_gap")
    return verdict


def judge_round_funding(
    entries: Iterable[FundingLogEntry], trades: RoundTrades, read_until: datetime
) -> FundingVerdict:
    """Find the bookings of a round, and say whether they are all there.

    Args:
        entries: The account log from the full hour before the round's first order on.
        trades: What the round executed, at least one execution.
        read_until: End of the part of the log that was read.

    Returns:
        The bookings and how much they prove, with the executions that the log confirms.

    Raises:
        FundingLogError: One entry came with two different contents.
    """
    log = _unique(entries)
    own = _find_trades(log, trades)
    if isinstance(own, FundingVerdict):
        return own
    executions = tuple(
        RoundExecution(
            execution_id=trade.execution_id,
            order_id=trade.execution.order_id,
            side=trade.execution.side,
            executed_at=trade.execution.executed_at,
            size=trade.execution.size,
            price_usd=trade.execution.price,
            fee_usd=trade.fee,
        )
        for trade in own
    )
    return replace(_judge_position(log, own, trades, read_until), executions=executions)
